pub(super) use alembic_adapter_netbox_common::mapping::{
    custom_field_type_for_schema, custom_field_update_payload, describe_custom_field_update,
    merge_shared_field_properties, tags_from_value, validation_regex_for_schema,
    ExistingCustomField,
};
pub(super) use alembic_engine::slugify;
use serde_json::Value;

/// nautobot tags have no slug: an input names the tag.
pub(super) fn build_tag_inputs(tags: &[String]) -> Vec<Value> {
    tags.iter()
        .map(|tag| serde_json::json!({ "name": tag }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_build_tag_inputs() {
        let tags = vec!["Alembic Test".to_string()];
        let inputs = build_tag_inputs(&tags);
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0], json!({"name": "Alembic Test"}));
    }
}
