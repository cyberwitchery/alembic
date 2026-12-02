use super::mapping::build_tag_inputs;
use super::ops::{as_u64, native_custom_field_type};
use super::registry::ObjectTypeInfo;
use alembic_adapter_netbox_common::Backend;
use alembic_core::FieldSchema;
use anyhow::Result;
use serde_json::Value;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NetBox;

impl Backend for NetBox {
    type Id = u64;
    type Info = ObjectTypeInfo;

    const NAME: &'static str = "netbox";
    const FIELD_KEY: &'static str = "name";
    // netbox keys a custom field's object_types by the django content type
    // (`ipam.ipaddress`).
    const CONTENT_TYPES: &'static str = "object_types";
    const BRIEF_KEYS: [&'static str; 2] = ["url", "display"];
    const DROPPED_ATTRS: &'static [&'static str] = &["id", "url", "display", "custom_object_type"];

    fn is_id_segment(segment: &str) -> bool {
        segment.chars().all(|c| c.is_ascii_digit())
    }

    fn brief_id(value: &Value) -> Option<u64> {
        as_u64(value)
    }

    fn custom_field_type(field_schema: &FieldSchema) -> String {
        native_custom_field_type(field_schema)
    }

    fn tag_inputs(tags: &[String]) -> Result<Value> {
        Ok(serde_json::to_value(build_tag_inputs(tags))?)
    }
}
