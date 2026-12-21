use crate::mapping::{supports_feature, tags_from_value};
use crate::StateStore;
use alembic_adapter_sdk::{AdapterApplyError, BackendId, Op};
use alembic_core::{Fields, Key, TypeName, Uid, Value};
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

/// the body of a write: `fields` as a plain json map, each ref replaced by the
/// backend id `resolved` binds its target to, spelled by `encode_ref`. a ref
/// `resolved` does not bind is a `MissingRef`.
pub fn build_request_body<Id, F>(
    fields: &Fields,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Json>
where
    F: Fn(&Id) -> Json + Copy,
{
    let mut map = serde_json::Map::new();
    for (field, value) in fields {
        map.insert(field.clone(), resolve_value(value, resolved, encode_ref)?);
    }
    Ok(Json::Object(map))
}

/// one value of [`build_request_body`].
pub fn resolve_value<Id, F>(
    value: &Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Json>
where
    F: Fn(&Id) -> Json + Copy,
{
    Ok(match value {
        Value::Ref(reference) => {
            encode_ref(resolved.require(reference.target.as_str(), &reference.id)?)
        }
        Value::List(items) => Json::Array(
            items
                .iter()
                .map(|item| resolve_value(item, resolved, encode_ref))
                .collect::<Result<_>>()?,
        ),
        Value::Map(entries) => Json::Object(
            entries
                .iter()
                .map(|(name, item)| Ok((name.clone(), resolve_value(item, resolved, encode_ref)?)))
                .collect::<Result<_>>()?,
        ),
        Value::Null
        | Value::Bool(_)
        | Value::Int(_)
        | Value::Float(_)
        | Value::Str(_)
        | Value::Json(_) => value.to_json(),
    })
}

/// the query filters that select the object `key` names: one `(field, value)`
/// pair per key field, a ref as the backend id `resolved` binds its target to.
pub fn query_filters_from_key<Id>(
    key: &Key,
    resolved: &ResolvedIds<Id>,
) -> Result<Vec<(String, String)>>
where
    Id: ToString,
{
    let mut filters = Vec::new();
    for (field, value) in key.iter() {
        let filter = match value {
            Value::Ref(reference) => resolved
                .require(reference.target.as_str(), &reference.id)?
                .to_string(),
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedIds<Id> {
    by_type: BTreeMap<String, BTreeMap<Uid, Id>>,
}

impl<Id> Default for ResolvedIds<Id> {
    fn default() -> Self {
        Self {
            by_type: BTreeMap::new(),
        }
    }
}

impl<Id> ResolvedIds<Id> {
    /// the backend id `uid` is bound to under `type_name`, if known.
    pub fn get(&self, type_name: &str, uid: &Uid) -> Option<&Id> {
        self.by_type.get(type_name).and_then(|ids| ids.get(uid))
    }

    /// [`ResolvedIds::get`], or the `MissingRef` an apply retries on.
    pub fn require(&self, type_name: &str, uid: &Uid) -> Result<&Id> {
        self.get(type_name, uid)
            .ok_or_else(|| AdapterApplyError::MissingRef { uid: *uid }.into())
    }

    /// bind `uid` to `id` under `type_name`.
    pub fn insert(&mut self, type_name: &str, uid: Uid, id: Id) {
        self.by_type
            .entry(type_name.to_string())
            .or_default()
            .insert(uid, id);
    }

    /// drop the binding of `uid` under `type_name`.
    pub fn remove(&mut self, type_name: &str, uid: &Uid) -> Option<Id> {
        self.by_type
            .get_mut(type_name)
            .and_then(|ids| ids.remove(uid))
    }
}

/// comma-joined uids the refs of `ops` point at that `resolved` does not bind
/// under the ref's target type.
pub fn describe_missing_refs<Id>(ops: &[Op], resolved: &ResolvedIds<Id>) -> String {
    let mut missing = BTreeSet::new();
    for op in ops {
        let (Op::Create { desired, .. } | Op::Update { desired, .. }) = op else {
            continue;
        };
        missing.extend(
            desired
                .refs()
                .filter(|reference| {
                    resolved
                        .get(reference.target.as_str(), &reference.id)
                        .is_none()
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

/// project the state store into per-type `uid -> backend-id` bindings, keeping
/// only the backend ids `extract` accepts.
pub fn resolved_ids_from_state<I>(
    state: &StateStore,
    extract: impl Fn(&BackendId) -> Option<I>,
) -> ResolvedIds<I> {
    let mut resolved = ResolvedIds::default();
    for (type_name, mapping) in state.all_mappings() {
        for (uid, backend_id) in mapping {
            if let Some(id) = extract(backend_id) {
                resolved.insert(type_name.as_str(), *uid, id);
            }
        }
    }
    resolved
}

/// project the state store into per-type `uid -> backend-id` bindings, keeping
/// every mapping. identity companion to [`resolved_ids_from_state`].
pub fn resolved_ids_identity(state: &StateStore) -> ResolvedIds<BackendId> {
    resolved_ids_from_state(state, |b| Some(b.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::StateData;
    use alembic_core::{Node, Ref, Type};
    use serde_json::json;
    use std::sync::Arc;
    use uuid::Uuid;

    fn fields(pairs: Vec<(&str, Value)>) -> Fields {
        pairs
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }

    fn to(target: &str, uid: u128) -> Value {
        Value::Ref(Ref::new(target, Uuid::from_u128(uid)))
    }

    fn empty_resolved() -> ResolvedIds<i64> {
        ResolvedIds::default()
    }

    fn ids<Id: Copy>(entries: &[(&str, u128, Id)]) -> ResolvedIds<Id> {
        let mut resolved = ResolvedIds::default();
        for &(type_name, n, id) in entries {
            resolved.insert(type_name, Uuid::from_u128(n), id);
        }
        resolved
    }

    fn encode_ref(id: &i64) -> Json {
        json!(id)
    }

    // --- build_request_body ---

    #[test]
    fn build_request_body_scalar_fields() {
        let a = fields(vec![
            ("name", Value::str("FRA1")),
            ("count", Value::int(42)),
        ]);
        let body = build_request_body(&a, &empty_resolved(), encode_ref).unwrap();
        assert_eq!(body, json!({ "name": "FRA1", "count": 42 }));
    }

    #[test]
    fn build_request_body_null_value_passes_through() {
        let a = fields(vec![("name", Value::Null)]);
        let body = build_request_body(&a, &empty_resolved(), encode_ref).unwrap();
        assert_eq!(body.as_object().unwrap().get("name"), Some(&Json::Null));
    }

    #[test]
    fn build_request_body_resolves_ref() {
        let a = fields(vec![("site", to("dcim.site", 1))]);
        let resolved = ids(&[("dcim.site", 1, 99_i64)]);
        let body = build_request_body(&a, &resolved, encode_ref).unwrap();
        assert_eq!(body.as_object().unwrap().get("site"), Some(&json!(99)));
    }

    // --- resolve_value ---

    #[test]
    fn resolve_value_resolves_refs_at_any_depth() {
        let resolved = ids(&[("t", 1, 10_i64), ("t", 2, 20), ("t", 3, 7), ("t", 4, 50)]);
        let cases = [
            (Value::List(vec![to("t", 1), to("t", 2)]), json!([10, 20])),
            (
                Value::List(vec![Value::str("a"), Value::str("b")]),
                json!(["a", "b"]),
            ),
            (
                Value::Map(BTreeMap::from([
                    ("a".to_string(), Value::int(1)),
                    ("b".to_string(), Value::int(2)),
                ])),
                json!({"a": 1, "b": 2}),
            ),
            (
                Value::Map(BTreeMap::from([("x".to_string(), to("t", 4))])),
                json!({"x": 50}),
            ),
            (
                Value::List(vec![Value::Map(BTreeMap::from([(
                    "x".to_string(),
                    to("t", 3),
                )]))]),
                json!([{"x": 7}]),
            ),
            // a json value is sent as written, whatever it looks like.
            (
                Value::Json(json!({ "ref": Uuid::from_u128(1).to_string() })),
                json!({ "ref": Uuid::from_u128(1).to_string() }),
            ),
        ];
        for (input, expected) in cases {
            let result = resolve_value(&input, &resolved, encode_ref).unwrap();
            assert_eq!(result, expected, "{input:?}");
        }
    }

    #[test]
    fn a_ref_nothing_binds_is_a_missing_ref() {
        let err = resolve_value(&to("t", 99), &empty_resolved(), encode_ref).unwrap_err();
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
        let resolved = ids(&[("dcim.site", 10, 77_i64)]);
        type Filters = Result<Vec<(String, String)>, &'static str>;
        let cases: Vec<(&str, Value, Filters)> = vec![
            ("slug", Value::str("fra1"), Ok(vec![filter("slug", "fra1")])),
            ("id", Value::int(42), Ok(vec![filter("id", "42")])),
            ("ratio", Value::Float(0.5), Ok(vec![filter("ratio", "0.5")])),
            (
                "active",
                Value::Bool(true),
                Ok(vec![filter("active", "true")]),
            ),
            ("site", to("dcim.site", 10), Ok(vec![filter("site", "77")])),
            ("raw", Value::Json(json!("x")), Ok(vec![filter("raw", "x")])),
            ("raw", Value::Json(json!(7)), Ok(vec![filter("raw", "7")])),
            ("slug", Value::Null, Err("key value is null")),
            (
                "tags",
                Value::List(vec![to("dcim.site", 10)]),
                Err("key value must be scalar"),
            ),
            (
                "raw",
                Value::Json(json!({ "a": 1 })),
                Err("key value must be scalar"),
            ),
            // a ref nothing binds.
            ("site", to("dcim.site", 11), Err("missing referenced uid")),
        ];
        for (field, value, expected) in cases {
            let key = Key(fields(vec![(field, value.clone())]));
            match expected {
                Ok(filters) => assert_eq!(
                    query_filters_from_key(&key, &resolved).unwrap(),
                    filters,
                    "{field} {value}"
                ),
                Err(message) => {
                    let err = query_filters_from_key(&key, &resolved).unwrap_err();
                    assert!(err.to_string().contains(message), "{field}: {err:#}");
                }
            }
        }
    }

    #[test]
    fn query_filters_cover_every_key_field() {
        let key = Key(fields(vec![
            ("site", to("dcim.site", 10)),
            ("name", Value::str("leaf01")),
        ]));
        let resolved = ids(&[("dcim.site", 10, 77_i64)]);
        assert_eq!(
            query_filters_from_key(&key, &resolved).unwrap(),
            vec![
                ("name".to_string(), "leaf01".to_string()),
                ("site".to_string(), "77".to_string()),
            ]
        );
    }

    // --- state projection helpers ---

    fn store_with_mixed_ids(type_name: &str) -> StateStore {
        let mut data = StateData::default();
        data.mappings
            .entry(TypeName::new(type_name))
            .or_default()
            .extend([
                (Uid::from_u128(1), BackendId::Int(5)),
                (Uid::from_u128(2), BackendId::String("uuid-2".to_string())),
            ]);
        StateStore::new(None, data)
    }

    fn keep_int(b: &BackendId) -> Option<u64> {
        match b {
            BackendId::Int(i) => Some(*i),
            BackendId::String(_) => None,
        }
    }

    fn keep_string(b: &BackendId) -> Option<String> {
        match b {
            BackendId::String(s) => Some(s.clone()),
            BackendId::Int(_) => None,
        }
    }

    #[test]
    fn resolved_ids_from_state_filters_by_variant() {
        let store = store_with_mixed_ids("t");

        let ints = resolved_ids_from_state(&store, keep_int);
        assert_eq!(ints, ids(&[("t", 1, 5u64)]));

        let strings = resolved_ids_from_state(&store, keep_string);
        let mut expected = ResolvedIds::default();
        expected.insert("t", Uid::from_u128(2), "uuid-2".to_string());
        assert_eq!(strings, expected);
    }

    #[test]
    fn resolved_ids_identity_keeps_every_binding() {
        let store = store_with_mixed_ids("dcim.site");
        let resolved = resolved_ids_identity(&store);
        assert_eq!(
            resolved.get("dcim.site", &Uid::from_u128(1)),
            Some(&BackendId::Int(5))
        );
        assert_eq!(
            resolved.get("dcim.site", &Uid::from_u128(2)),
            Some(&BackendId::String("uuid-2".to_string()))
        );
    }

    #[test]
    fn resolved_ids_bind_per_type() {
        let mut resolved = ids(&[("a", 1, 4_i64), ("b", 1, 9)]);
        let uid = Uid::from_u128(1);
        assert_eq!(resolved.get("a", &uid), Some(&4));
        assert_eq!(resolved.get("c", &uid), None);
        assert_eq!(resolved.remove("a", &uid), Some(4));
        assert_eq!(resolved.get("a", &uid), None);
        assert_eq!(resolved.require("b", &uid).unwrap(), &9);
        assert!(resolved.require("a", &uid).is_err());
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
        let store = StateStore::new(None, data);
        let resolved = resolved_ids_from_state(&store, keep_int);

        let encode = |id: &u64| json!(id);
        for (target, expected) in [("aa.site", 4), ("zz.site", 1)] {
            let out = resolve_value(&to(target, 1), &resolved, encode).unwrap();
            assert_eq!(out, json!(expected), "ref to {target}");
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
    fn describe_missing_refs_names_refs_unbound_under_their_target() {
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
        let resolved = ids(&[("extras.tag", 3, 1_i64), ("dcim.site", 5, 9)]);
        assert_eq!(
            describe_missing_refs(&[op], &resolved),
            [uid(2), uid(4), uid(5)]
                .map(|uid| uid.to_string())
                .join(", ")
        );
    }

    #[test]
    fn describe_missing_refs_skips_deletes() {
        let op = Op::Delete {
            uid: Uid::from_u128(1),
            type_name: TypeName::new("dcim.interface"),
            key: Key(fields(vec![("device", to("dcim.device", 2))])),
            backend_id: None,
            refs: Default::default(),
        };
        assert_eq!(describe_missing_refs(&[op], &empty_resolved()), "");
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
