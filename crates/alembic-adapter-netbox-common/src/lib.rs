//! support shared by the netbox and nautobot adapters.

pub mod custom_fields;
mod endpoint;
pub mod mapping;
mod tags;

pub use endpoint::normalize_endpoint;
pub use tags::collect_tag_names;
