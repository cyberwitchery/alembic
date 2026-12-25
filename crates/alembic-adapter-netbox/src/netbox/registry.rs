use alembic_adapter_netbox_common::normalize_endpoint;
use alembic_core::TypeName;
use anyhow::{anyhow, Result};
use netbox::models::ObjectType;
use std::collections::BTreeSet;

pub(super) type ObjectTypeRegistry =
    alembic_adapter_netbox_common::ObjectTypeRegistry<ObjectTypeInfo>;

#[derive(Debug, Clone)]
pub(super) struct ObjectTypeInfo {
    pub(super) type_name: TypeName,
    pub(super) endpoint: String,
    pub(super) features: BTreeSet<String>,
    pub(super) app_label: String,
    pub(super) model: String,
}

fn is_object_id(segment: &str) -> bool {
    segment.chars().all(|c| c.is_ascii_digit())
}

/// every object type netbox reports a rest endpoint for, named `app_label.model`.
pub(super) fn from_object_types(types: Vec<ObjectType>) -> Result<ObjectTypeRegistry> {
    let mut registry = ObjectTypeRegistry::new(is_object_id);
    for object_type in types {
        let Some(endpoint) = object_type
            .rest_api_endpoint
            .as_deref()
            .and_then(|e| normalize_endpoint(e, is_object_id))
        else {
            continue;
        };
        let info = ObjectTypeInfo {
            type_name: TypeName::new(format!("{}.{}", object_type.app_label, object_type.model)),
            endpoint,
            // netbox names features with underscores (`custom_fields`); the
            // adapters check the hyphenated spelling nautobot's registry uses.
            features: object_type
                .features
                .unwrap_or_default()
                .into_iter()
                .map(|feature| feature.replace('_', "-"))
                .collect(),
            app_label: object_type.app_label,
            model: object_type.model,
        };
        registry.insert(info.type_name.clone(), info.endpoint.clone(), info);
    }

    if registry.is_empty() {
        return Err(anyhow!(
            "netbox returned no object types with rest_api_endpoint"
        ));
    }

    Ok(registry)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object_type(app_label: &str, model: &str, endpoint: &str) -> ObjectType {
        ObjectType {
            app_label: app_label.to_string(),
            model: model.to_string(),
            rest_api_endpoint: Some(endpoint.to_string()),
            ..Default::default()
        }
    }

    /// the name and the endpoint are what netbox reports; nothing is derived.
    #[test]
    fn a_type_is_its_app_label_and_model_at_its_reported_endpoint() {
        let registry = from_object_types(vec![
            object_type("ipam", "ipaddress", "/api/ipam/ip-addresses/"),
            object_type(
                "virtualization",
                "vminterface",
                "/api/virtualization/interfaces/",
            ),
            object_type(
                "netbox_custom_objects",
                "customobjecttype",
                "/api/plugins/custom-objects/custom-object-types/",
            ),
        ])
        .unwrap();

        for (name, endpoint) in [
            ("ipam.ipaddress", "ipam/ip-addresses/"),
            ("virtualization.vminterface", "virtualization/interfaces/"),
            (
                "netbox_custom_objects.customobjecttype",
                "plugins/custom-objects/custom-object-types/",
            ),
        ] {
            let info = registry.info_for(&TypeName::new(name)).unwrap();
            assert_eq!(info.endpoint, endpoint);
            assert_eq!(
                registry.type_name_for_endpoint(&format!(
                    "https://netbox.example.com/api/{endpoint}7/"
                )),
                Some(name)
            );
        }
    }

    #[test]
    fn an_object_id_is_digits() {
        assert!(is_object_id("7"));
        assert!(!is_object_id("11111111-1111-1111-1111-111111111111"));
        assert!(!is_object_id("sites"));
    }

    #[test]
    fn a_netbox_that_serves_no_type_is_refused() {
        let unserved = ObjectType {
            rest_api_endpoint: None,
            ..object_type("core", "job", "")
        };
        let err = from_object_types(vec![unserved]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "netbox returned no object types with rest_api_endpoint"
        );
    }
}
