use super::backend::Nautobot;
use alembic_adapter_netbox_common::TypeInfo;
use alembic_core::TypeName;
use anyhow::{anyhow, Result};
use nautobot::ObjectTypes;

#[derive(Debug, Clone)]
pub(super) struct ObjectTypeInfo {
    pub(super) type_name: TypeName,
    pub(super) endpoint: String,
}

impl TypeInfo for ObjectTypeInfo {
    fn type_name(&self) -> &TypeName {
        &self.type_name
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

pub(super) type ObjectTypeRegistry = alembic_adapter_netbox_common::ObjectTypeRegistry<Nautobot>;

/// every object type nautobot serves over rest, named `app_label.model` at
/// the route nautobot.rs paired it with. a type no route serves is left out.
pub(super) fn registry_from_object_types(types: &ObjectTypes) -> Result<ObjectTypeRegistry> {
    let mut registry = ObjectTypeRegistry::default();
    for object_type in types.iter() {
        let Some(route) = object_type.route() else {
            continue;
        };
        registry.insert(ObjectTypeInfo {
            type_name: TypeName::new(object_type.name()),
            endpoint: route.to_string(),
        });
    }

    if registry.is_empty() {
        return Err(anyhow!("nautobot returned no object types with a route"));
    }

    Ok(registry)
}
