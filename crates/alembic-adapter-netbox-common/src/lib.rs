//! support shared by the netbox and nautobot adapters.

mod bulk;
pub mod custom_fields;
mod endpoint;
pub mod mapping;
mod tags;

pub use bulk::{applied_op, created_ids, known_id};
pub use endpoint::normalize_endpoint;
pub use tags::collect_tag_names;
