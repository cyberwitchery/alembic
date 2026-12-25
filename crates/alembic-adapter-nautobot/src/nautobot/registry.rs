use alembic_core::TypeName;
use anyhow::{anyhow, Result};
use nautobot::ObjectTypes;

pub(super) type ObjectTypeRegistry =
    alembic_adapter_netbox_common::ObjectTypeRegistry<ObjectTypeInfo>;

#[derive(Debug, Clone)]
pub(super) struct ObjectTypeInfo {
    pub(super) type_name: TypeName,
    pub(super) endpoint: String,
}

fn is_object_id(segment: &str) -> bool {
    segment.chars().all(|c| c.is_ascii_digit()) || uuid::Uuid::parse_str(segment).is_ok()
}

/// every object type nautobot serves over rest, named `app_label.model` at
/// the route nautobot.rs paired it with. a type no route serves is left out.
pub(super) fn from_object_types(types: &ObjectTypes) -> Result<ObjectTypeRegistry> {
    let mut registry = ObjectTypeRegistry::new(is_object_id);
    for object_type in types.iter() {
        let Some(route) = object_type.route() else {
            continue;
        };
        let info = ObjectTypeInfo {
            type_name: TypeName::new(object_type.name()),
            endpoint: route.to_string(),
        };
        registry.insert(info.type_name.clone(), info.endpoint.clone(), info);
    }

    if registry.is_empty() {
        return Err(anyhow!("nautobot returned no object types with a route"));
    }

    Ok(registry)
}
