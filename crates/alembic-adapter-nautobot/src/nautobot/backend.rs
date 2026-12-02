use super::mapping::build_tag_inputs;
use super::ops::nautobot_custom_field_type;
use super::registry::ObjectTypeInfo;
use alembic_adapter_netbox_common::Backend;
use alembic_core::FieldSchema;
use anyhow::Result;
use serde_json::Value;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Nautobot;

impl Backend for Nautobot {
    type Id = String;
    type Info = ObjectTypeInfo;

    const NAME: &'static str = "nautobot";
    // nautobot 2.x identifies a custom field by `key`, not `name`: the writable
    // serializer has no `name`, so sending it lets nautobot derive `key` from
    // `label` (slugified), and a non-slug field name then never matches the
    // `field.key` the read/detect/write paths key on. set `key` = field name.
    const FIELD_KEY: &'static str = "key";
    const CONTENT_TYPES: &'static str = "content_types";
    const BRIEF_KEYS: [&'static str; 2] = ["url", "object_type"];
    const DROPPED_ATTRS: &'static [&'static str] = &["id", "url", "display"];

    fn is_id_segment(segment: &str) -> bool {
        segment.chars().all(|c| c.is_ascii_digit()) || uuid::Uuid::parse_str(segment).is_ok()
    }

    fn custom_field_type(field_schema: &FieldSchema) -> String {
        nautobot_custom_field_type(field_schema)
    }

    fn tag_inputs(tags: &[String]) -> Result<Value> {
        Ok(Value::Array(build_tag_inputs(tags)))
    }
}
