//! support shared by the netbox and nautobot adapters.

mod bulk;
mod conflict;
pub mod custom_fields;
mod endpoint;
pub mod mapping;
mod object;
mod registry;
mod tags;
mod unanswered;

pub use bulk::{applied_op, known_id};
pub use conflict::{conflict_not_looked_up, is_conflict};
pub use endpoint::normalize_endpoint;
pub use object::listed_object;
pub use registry::ObjectTypeRegistry;
pub use tags::collect_tag_names;
pub use unanswered::{Sent, Unanswered};
