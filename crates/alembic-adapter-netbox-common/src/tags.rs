use crate::mapping::{supports_feature, tags_from_value};
use alembic_adapter_sdk::Op;
use alembic_core::TypeName;
use anyhow::{anyhow, Result};
use std::collections::BTreeSet;

/// collect the distinct tag names referenced by a batch of ops, erroring if a
/// type is unknown or does not support tags. `features_for` returns a type's
/// backend feature set (`None` = unknown type), keeping the adapter's registry
/// type out of this crate.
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
        if let Some(tag_value) = desired.attrs.get("tags") {
            let features =
                features_for(type_name).ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            if !supports_feature(&features, &["tags"]) {
                return Err(anyhow!("{} does not support tags", type_name));
            }
            for tag in tags_from_value(tag_value)? {
                tags.insert(tag);
            }
        }
    }
    Ok(tags)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{JsonMap, Object, Uid};
    use serde_json::{json, Value};
    use std::collections::BTreeMap;

    fn attrs(pairs: Vec<(&str, Value)>) -> JsonMap {
        JsonMap::from(
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<BTreeMap<_, _>>(),
        )
    }

    fn tagged_create(uid: u128, type_name: &str, tags: Value) -> Op {
        Op::Create {
            uid: Uid::from_u128(uid),
            type_name: TypeName::new(type_name),
            desired: Object {
                uid: Uid::from_u128(uid),
                type_name: TypeName::new(type_name),
                key: Default::default(),
                attrs: attrs(vec![("tags", tags)]),
                source: None,
            },
        }
    }

    #[test]
    fn collect_tag_names_dedups_across_ops() {
        let ops = vec![
            tagged_create(1, "dcim.device", json!(["red", "blue"])),
            tagged_create(2, "dcim.device", json!(["blue", "green"])),
        ];
        let tags = collect_tag_names(&ops, |_| Some(BTreeSet::from(["tags".to_string()]))).unwrap();
        assert_eq!(
            tags,
            BTreeSet::from(["blue".to_string(), "green".to_string(), "red".to_string()])
        );
    }

    #[test]
    fn collect_tag_names_errors_on_unknown_type() {
        let ops = vec![tagged_create(1, "dcim.device", json!(["red"]))];
        let err = collect_tag_names(&ops, |_| None).unwrap_err();
        assert!(err.to_string().contains("unsupported type"));
    }

    #[test]
    fn collect_tag_names_errors_when_tags_unsupported() {
        let ops = vec![tagged_create(1, "dcim.device", json!(["red"]))];
        let err = collect_tag_names(&ops, |_| Some(BTreeSet::new())).unwrap_err();
        assert!(err.to_string().contains("does not support tags"));
    }
}
