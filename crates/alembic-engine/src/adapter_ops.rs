use crate::mapping::{supports_feature, tags_from_value};
use crate::StateStore;
use alembic_adapter_sdk::{AdapterApplyError, BackendId, Op};
use alembic_core::{Fields, Key, Ref, TypeName, Uid, Value};
use anyhow::{anyhow, Result};
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};

/// collect the distinct tag names referenced by a batch of ops, erroring if a
/// type is unknown or does not support tags. `features_for` returns a type's
/// backend feature set (`None` = unknown type), keeping the adapter's registry
/// type out of the engine.
pub fn collect_tag_names(
    ops: &[Op],
    features_for: impl Fn(&TypeName) -> Option<BTreeSet<String>>,
) -> Result<BTreeSet<String>> {
    let mut tags = BTreeSet::new();
    for op in ops {
        let (type_name, desired) = match op {
            Op::Create {
                type_name, desired, ..
            } => (type_name, desired),
            Op::Update {
                type_name, desired, ..
            } => (type_name, desired),
            Op::Delete { .. } => continue,
        };
        if let Some(tag_value) = desired.fields.get("tags") {
            let features =
                features_for(type_name).ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            if !supports_feature(&features, &["tags"]) {
                return Err(anyhow!("{} does not support tags", type_name));
            }
            for tag in tags_from_value(&tag_value.to_json())? {
                tags.insert(tag);
            }
        }
    }
    Ok(tags)
}

/// `fields` as the backend holds them: each ref as the backend id `ids` binds its
/// target to. a ref `ids` does not bind is a `MissingRef`.
pub(crate) fn lower(fields: &Fields, ids: &Ids) -> Result<Fields<BackendId>> {
    fields
        .iter()
        .map(|(field, value)| {
            let held = value.clone().try_map_refs(&mut |reference: Ref| {
                let id = ids.require(reference.target.as_str(), &reference.id)?;
                anyhow::Ok(Value::Ref(Ref {
                    target: reference.target,
                    id: id.clone(),
                }))
            })?;
            Ok((field.clone(), held))
        })
        .collect()
}

/// the query filters that select the object holding `key`: one `(field, value)`
/// pair per key field, a ref as the backend id of its target.
pub fn query_filters_from_key(key: &Key<BackendId>) -> Result<Vec<(String, String)>> {
    let mut filters = Vec::new();
    for (field, value) in key.iter() {
        let filter = match value {
            Value::Ref(reference) => reference.id.to_string(),
            Value::Str(raw) => raw.clone(),
            Value::Int(number) => number.to_string(),
            Value::Float(number) => number.to_string(),
            Value::Bool(flag) => flag.to_string(),
            Value::Null => return Err(anyhow!("key value is null")),
            // validation refuses a composite key type, and a `json` key holding
            // one has no query form.
            Value::Json(Json::String(raw)) => raw.clone(),
            Value::Json(Json::Number(number)) => number.to_string(),
            Value::Json(Json::Bool(flag)) => flag.to_string(),
            Value::Json(_) | Value::List(_) | Value::Map(_) => {
                return Err(anyhow!("key value must be scalar"))
            }
        };
        filters.push((field.clone(), filter));
    }
    Ok(filters)
}

/// the backend ids an apply writes refs with, per type and uid. state binds a
/// uid per type, and a retype leaves it bound under its old and its new type.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Ids {
    by_type: BTreeMap<String, BTreeMap<Uid, BackendId>>,
}

impl Ids {
    /// every binding `state` holds.
    pub(crate) fn from_state(state: &StateStore) -> Self {
        let mut ids = Self::default();
        for (type_name, mapping) in state.all_mappings() {
            for (uid, backend_id) in mapping {
                ids.insert(type_name.as_str(), *uid, backend_id.clone());
            }
        }
        ids
    }

    /// the backend id `uid` is bound to under `type_name`, if known.
    pub(crate) fn get(&self, type_name: &str, uid: &Uid) -> Option<&BackendId> {
        self.by_type.get(type_name).and_then(|ids| ids.get(uid))
    }

    /// [`Ids::get`], or the `MissingRef` an apply retries on.
    pub(crate) fn require(&self, type_name: &str, uid: &Uid) -> Result<&BackendId> {
        self.get(type_name, uid)
            .ok_or_else(|| AdapterApplyError::MissingRef { uid: *uid }.into())
    }

    /// bind `uid` to `id` under `type_name`.
    pub(crate) fn insert(&mut self, type_name: &str, uid: Uid, id: BackendId) {
        self.by_type
            .entry(type_name.to_string())
            .or_default()
            .insert(uid, id);
    }

    /// drop the binding of `uid` under `type_name`.
    pub(crate) fn remove(&mut self, type_name: &str, uid: &Uid) -> Option<BackendId> {
        self.by_type
            .get_mut(type_name)
            .and_then(|ids| ids.remove(uid))
    }

    /// comma-joined uids the refs of `ops` point at that nothing binds under the
    /// ref's target type.
    pub(crate) fn missing_refs(&self, ops: &[Op]) -> String {
        let mut missing = BTreeSet::new();
        for op in ops {
            let (Op::Create { desired, .. } | Op::Update { desired, .. }) = op else {
                continue;
            };
            missing.extend(
                desired
                    .refs()
                    .filter(|reference| {
                        self.get(reference.target.as_str(), &reference.id).is_none()
                    })
                    .map(|reference| reference.id),
            );
        }
        missing
            .into_iter()
            .map(|uid| uid.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::StateData;
    use alembic_core::{Key, Node, Type};
    use serde_json::json;
    use std::sync::Arc;
    use uuid::Uuid;

    fn fields<I>(pairs: Vec<(&str, Value<I>)>) -> Fields<I> {
        pairs
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }

    fn to(target: &str, uid: u128) -> Value {
        Value::Ref(Ref::new(target, Uuid::from_u128(uid)))
    }

    fn held(target: &str, id: u64) -> Value<BackendId> {
        Value::Ref(Ref::new(target, BackendId::Int(id)))
    }

    fn ids(entries: &[(&str, u128, u64)]) -> Ids {
        let mut ids = Ids::default();
        for &(type_name, n, id) in entries {
            ids.insert(type_name, Uuid::from_u128(n), BackendId::Int(id));
        }
        ids
    }

    // --- lower ---

    #[test]
    fn lowering_keeps_every_value_that_is_not_a_ref() {
        let authored = fields(vec![
            ("name", Value::str("FRA1")),
            ("count", Value::int(42)),
            ("gone", Value::Null),
            // a json value is sent as written, whatever it looks like.
            (
                "raw",
                Value::Json(json!({ "ref": Uuid::from_u128(1).to_string() })),
            ),
        ]);
        let lowered = lower(&authored, &Ids::default()).unwrap();
        let plain: BTreeMap<_, _> = lowered
            .iter()
            .map(|(field, value)| (field.as_str(), value.to_json()))
            .collect();
        assert_eq!(
            json!(plain),
            json!({
                "name": "FRA1",
                "count": 42,
                "gone": null,
                "raw": { "ref": Uuid::from_u128(1).to_string() },
            })
        );
    }

    #[test]
    fn lowering_names_each_ref_by_its_backend_id_at_any_depth() {
        let bound = ids(&[("t", 1, 10), ("t", 2, 20), ("t", 3, 7)]);
        let authored = fields(vec![
            ("one", to("t", 1)),
            ("many", Value::List(vec![to("t", 1), to("t", 2)])),
            (
                "nested",
                Value::List(vec![Value::Map(BTreeMap::from([(
                    "x".to_string(),
                    to("t", 3),
                )]))]),
            ),
        ]);
        assert_eq!(
            lower(&authored, &bound).unwrap(),
            fields(vec![
                ("one", held("t", 10)),
                ("many", Value::List(vec![held("t", 10), held("t", 20)])),
                (
                    "nested",
                    Value::List(vec![Value::Map(BTreeMap::from([(
                        "x".to_string(),
                        held("t", 7),
                    )]))]),
                ),
            ])
        );
    }

    #[test]
    fn a_ref_nothing_binds_is_a_missing_ref() {
        let err = lower(&fields(vec![("site", to("t", 99))]), &Ids::default()).unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<AdapterApplyError>(),
                Some(AdapterApplyError::MissingRef { uid }) if *uid == Uuid::from_u128(99)
            ),
            "{err:#}"
        );
        assert!(
            err.to_string().contains("missing referenced uid"),
            "{err:#}"
        );
    }

    // --- query_filters_from_key ---

    #[test]
    fn query_filters_follow_the_key_value() {
        let filter = |field: &str, value: &str| (field.to_string(), value.to_string());
        type Filters = Result<Vec<(String, String)>, &'static str>;
        let cases: Vec<(&str, Value<BackendId>, Filters)> = vec![
            ("slug", Value::str("fra1"), Ok(vec![filter("slug", "fra1")])),
            ("id", Value::int(42), Ok(vec![filter("id", "42")])),
            ("ratio", Value::Float(0.5), Ok(vec![filter("ratio", "0.5")])),
            (
                "active",
                Value::Bool(true),
                Ok(vec![filter("active", "true")]),
            ),
            (
                "site",
                held("dcim.site", 77),
                Ok(vec![filter("site", "77")]),
            ),
            ("raw", Value::Json(json!("x")), Ok(vec![filter("raw", "x")])),
            ("raw", Value::Json(json!(7)), Ok(vec![filter("raw", "7")])),
            ("slug", Value::Null, Err("key value is null")),
            (
                "tags",
                Value::List(vec![held("dcim.site", 77)]),
                Err("key value must be scalar"),
            ),
            (
                "raw",
                Value::Json(json!({ "a": 1 })),
                Err("key value must be scalar"),
            ),
        ];
        for (field, value, expected) in cases {
            let key = Key(fields(vec![(field, value.clone())]));
            match expected {
                Ok(filters) => assert_eq!(
                    query_filters_from_key(&key).unwrap(),
                    filters,
                    "{field} {value}"
                ),
                Err(message) => {
                    let err = query_filters_from_key(&key).unwrap_err();
                    assert!(err.to_string().contains(message), "{field}: {err:#}");
                }
            }
        }
    }

    #[test]
    fn query_filters_cover_every_key_field() {
        let key = Key(fields(vec![
            ("site", held("dcim.site", 77)),
            ("name", Value::str("leaf01")),
        ]));
        assert_eq!(
            query_filters_from_key(&key).unwrap(),
            vec![
                ("name".to_string(), "leaf01".to_string()),
                ("site".to_string(), "77".to_string()),
            ]
        );
    }

    // --- ids ---

    #[test]
    fn ids_from_state_keep_every_binding() {
        let mut data = StateData::default();
        data.mappings
            .entry(TypeName::new("dcim.site"))
            .or_default()
            .extend([
                (Uid::from_u128(1), BackendId::Int(5)),
                (Uid::from_u128(2), BackendId::String("uuid-2".to_string())),
            ]);
        let bound = Ids::from_state(&StateStore::new(None, data));
        assert_eq!(
            bound.get("dcim.site", &Uid::from_u128(1)),
            Some(&BackendId::Int(5))
        );
        assert_eq!(
            bound.get("dcim.site", &Uid::from_u128(2)),
            Some(&BackendId::String("uuid-2".to_string()))
        );
    }

    #[test]
    fn ids_bind_per_type() {
        let mut bound = ids(&[("a", 1, 4), ("b", 1, 9)]);
        let uid = Uid::from_u128(1);
        assert_eq!(bound.get("a", &uid), Some(&BackendId::Int(4)));
        assert_eq!(bound.get("c", &uid), None);
        assert_eq!(bound.remove("a", &uid), Some(BackendId::Int(4)));
        assert_eq!(bound.get("a", &uid), None);
        assert_eq!(bound.require("b", &uid).unwrap(), &BackendId::Int(9));
        assert!(bound.require("a", &uid).is_err());
    }

    #[test]
    fn ref_resolves_through_the_binding_of_its_target_type() {
        // a retype that has not deleted its old row leaves the uid bound under
        // both types, with the stale binding sorting after the live one.
        let uid = Uid::from_u128(1);
        let mut data = StateData::default();
        for (type_name, id) in [("aa.site", 4), ("zz.site", 1)] {
            data.mappings
                .entry(TypeName::new(type_name))
                .or_default()
                .insert(uid, BackendId::Int(id));
        }
        let bound = Ids::from_state(&StateStore::new(None, data));

        for (target, expected) in [("aa.site", 4), ("zz.site", 1)] {
            let out = lower(&fields(vec![("site", to(target, 1))]), &bound).unwrap();
            assert_eq!(out["site"], held(target, expected), "ref to {target}");
        }
    }

    fn create(uid: u128, ty: Type, fields: Fields) -> Op {
        let uid = Uid::from_u128(uid);
        Op::Create {
            uid,
            type_name: ty.name.clone(),
            desired: Node::new(uid, Arc::new(ty), fields),
        }
    }

    #[test]
    fn missing_refs_names_refs_unbound_under_their_target() {
        let uid = |n| Uuid::from_u128(n);
        let op = create(
            1,
            Type::new("dcim.interface", ["device"]),
            fields(vec![
                ("device", to("dcim.device", 2)),
                (
                    "tags",
                    Value::List(vec![to("extras.tag", 3), to("extras.tag", 4)]),
                ),
                ("peer", to("dcim.interface", 5)),
            ]),
        );
        // 5 is bound, but under another type than the ref targets.
        let bound = ids(&[("extras.tag", 3, 1), ("dcim.site", 5, 9)]);
        assert_eq!(
            bound.missing_refs(&[op]),
            [uid(2), uid(4), uid(5)]
                .map(|uid| uid.to_string())
                .join(", ")
        );
    }

    #[test]
    fn missing_refs_skips_deletes() {
        let op = Op::Delete {
            uid: Uid::from_u128(1),
            type_name: TypeName::new("dcim.interface"),
            key: Key(fields(vec![("device", to("dcim.device", 2))])),
            backend_id: None,
            refs: Default::default(),
        };
        assert_eq!(Ids::default().missing_refs(&[op]), "");
    }

    // --- collect_tag_names ---

    fn tagged_create(uid: u128, type_name: &str, tags: &[&str]) -> Op {
        let tags = Value::List(tags.iter().map(|tag| Value::str(*tag)).collect());
        create(
            uid,
            Type::new(type_name, ["name"]),
            fields(vec![("name", Value::str("leaf01")), ("tags", tags)]),
        )
    }

    #[test]
    fn collect_tag_names_dedups_across_ops() {
        let ops = vec![
            tagged_create(1, "dcim.device", &["red", "blue"]),
            tagged_create(2, "dcim.device", &["blue", "green"]),
        ];
        let tags = collect_tag_names(&ops, |_| Some(BTreeSet::from(["tags".to_string()]))).unwrap();
        assert_eq!(
            tags,
            BTreeSet::from(["blue".to_string(), "green".to_string(), "red".to_string()])
        );
    }

    #[test]
    fn collect_tag_names_errors_on_unknown_type() {
        let ops = vec![tagged_create(1, "dcim.device", &["red"])];
        let err = collect_tag_names(&ops, |_| None).unwrap_err();
        assert!(err.to_string().contains("unsupported type"));
    }

    #[test]
    fn collect_tag_names_errors_when_tags_unsupported() {
        let ops = vec![tagged_create(1, "dcim.device", &["red"])];
        let err = collect_tag_names(&ops, |_| Some(BTreeSet::new())).unwrap_err();
        assert!(err.to_string().contains("does not support tags"));
    }
}
