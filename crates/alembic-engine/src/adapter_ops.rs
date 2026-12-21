use crate::mapping::{supports_feature, tags_from_value};
use alembic_adapter_sdk::{BackendId, Op};
use alembic_core::{Key, TypeName, Value};
use anyhow::{anyhow, Result};
use serde_json::Value as Json;
use std::collections::BTreeSet;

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

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{Fields, Key, Node, Ref, Type, Uid};
    use serde_json::json;
    use std::sync::Arc;

    fn fields<I>(pairs: Vec<(&str, Value<I>)>) -> Fields<I> {
        pairs
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }

    fn held(target: &str, id: u64) -> Value<BackendId> {
        Value::Ref(Ref::new(target, BackendId::Int(id)))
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

    fn create(uid: u128, ty: Type, fields: Fields) -> Op {
        let uid = Uid::from_u128(uid);
        Op::Create {
            uid,
            type_name: ty.name.clone(),
            desired: Node::new(uid, Arc::new(ty), fields),
        }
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
