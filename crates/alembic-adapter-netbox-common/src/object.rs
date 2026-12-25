use crate::mapping::tags_from_value;
use alembic_core::JsonMap;
use anyhow::{anyhow, Result};
use serde_json::{json, Value};

/// a listed object's id, as `read_id` takes it, and its attributes: all it holds but its id, url
/// and display, with its tags as names. a custom field stands beside the native ones, and one
/// with the name of a native field is left out.
pub fn listed_object<Id>(
    object: Value,
    read_id: impl FnOnce(&Value) -> Option<Id>,
) -> Result<(Id, JsonMap)> {
    let Value::Object(mut map) = object else {
        return Err(anyhow!("expected object payload"));
    };
    let id = map
        .get("id")
        .and_then(read_id)
        .ok_or_else(|| anyhow!("missing id in payload"))?;
    let custom_fields = map.remove("custom_fields");
    let tags = map.remove("tags");
    for name in ["id", "url", "display"] {
        map.remove(name);
    }
    let mut attrs = JsonMap(map.into_iter().collect());
    if let Some(Value::Object(fields)) = custom_fields {
        for (name, value) in fields {
            attrs.entry(name).or_insert(value);
        }
    }
    if let Some(tags) = tags {
        attrs.insert("tags".to_string(), json!(tags_from_value(&tags)?));
    }
    Ok((id, attrs))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(object: Value) -> Value {
        json!(listed_object(object, Value::as_u64).unwrap().1)
    }

    #[test]
    fn an_object_is_its_id_and_the_attributes_beside_it() {
        let object = json!({
            "id": 7,
            "url": "/api/dcim/sites/7/",
            "display": "FRA1",
            "slug": "fra1",
            "status": { "value": "active", "label": "Active" },
        });
        let (id, attrs) = listed_object(object, Value::as_u64).unwrap();
        assert_eq!(id, 7);
        assert_eq!(
            json!(attrs),
            json!({ "slug": "fra1", "status": { "value": "active", "label": "Active" } })
        );
    }

    #[test]
    fn a_native_field_wins_over_a_custom_field_of_its_name() {
        let object = json!({
            "id": 7,
            "display": "FRA1",
            "slug": "fra1",
            "custom_fields": { "tier": "gold", "slug": "custom", "display": "custom" },
        });
        assert_eq!(
            attrs(object),
            json!({ "slug": "fra1", "tier": "gold", "display": "custom" })
        );
        assert_eq!(attrs(json!({ "id": 7, "custom_fields": null })), json!({}));
    }

    #[test]
    fn tags_are_names_whatever_a_custom_field_holds() {
        let object = json!({
            "id": 7,
            "tags": [{ "id": 1, "name": "core" }, "edge"],
            "custom_fields": { "tags": ["custom"] },
        });
        assert_eq!(attrs(object), json!({ "tags": ["core", "edge"] }));
        assert_eq!(
            attrs(json!({ "id": 7, "tags": null })),
            json!({ "tags": [] })
        );
    }

    #[test]
    fn an_object_without_an_id_or_with_other_tags_is_refused() {
        for (object, expected) in [
            (json!("oops"), "expected object payload"),
            (json!({ "slug": "fra1" }), "missing id in payload"),
            (json!({ "id": "7" }), "missing id in payload"),
            (json!({ "id": 7, "tags": "core" }), "tags must be an array"),
        ] {
            let err = listed_object(object, Value::as_u64).unwrap_err();
            assert_eq!(err.to_string(), expected);
        }
    }
}
