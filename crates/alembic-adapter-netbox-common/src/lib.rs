//! support shared by the netbox and nautobot adapters.

mod bulk;
pub mod custom_fields;
mod endpoint;
pub mod mapping;
mod registry;
mod tags;

pub use bulk::{applied_op, known_id};
pub use endpoint::normalize_endpoint;
pub use registry::ObjectTypeRegistry;
pub use tags::collect_tag_names;
