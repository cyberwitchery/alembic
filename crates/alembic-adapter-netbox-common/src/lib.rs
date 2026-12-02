//! support shared by the netbox and nautobot adapters.

mod apply;
mod body;
mod client;
mod fields;
mod id;
mod observe;
mod registry;
mod state;

pub use apply::{apply_non_deletes, NonDeletes, Writer};
pub use body::{build_request_body, resolve_value_for_type};
pub use client::{
    create_or_adopt, create_tags, find_backend_id, is_conflict, lookup_backend_id, op_backend_id,
    post_fields, update, RestClient, ID_CHUNK, PAGE_SIZE,
};
pub use fields::{
    check_declared_refs, custom_field_payload, declared_choices, describe_added_choices,
    merge_shared_field_choices, native_fields_for_type, refuse_unjudged_fields, NativeFields,
};
pub use id::BackendKey;
pub use observe::{
    extract_attrs, has_unnamed_tag, name_tag_briefs, normalize_attrs, normalize_value, observe,
    requested_types, resolve_ref_uid,
};
pub use registry::{ObjectTypeRegistry, TypeInfo};
pub use state::{bound_ids, resolved_from_state, state_mappings, StateMappings};

use alembic_core::FieldSchema;
use anyhow::Result;
use serde_json::Value;
use std::fmt::Debug;

pub trait Backend: Clone + Copy + Debug + Default + Send + Sync + 'static {
    type Id: BackendKey;
    type Info: TypeInfo;

    const NAME: &'static str;
    const FIELD_KEY: &'static str;
    const CONTENT_TYPES: &'static str;
    const BRIEF_KEYS: [&'static str; 2];
    const DROPPED_ATTRS: &'static [&'static str];

    fn is_id_segment(segment: &str) -> bool;

    fn brief_id(value: &Value) -> Option<Self::Id> {
        Self::Id::from_value(value)
    }

    fn custom_field_type(field_schema: &FieldSchema) -> String;

    fn tag_inputs(tags: &[String]) -> Result<Value>;
}
