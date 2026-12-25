//! the object types a backend serves, by name and by rest endpoint.

use crate::normalize_endpoint;
use alembic_core::{Schema, TypeName, TypeSchema};
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet};

/// the object types a backend serves. `T` is what its adapter keeps of each.
#[derive(Debug, Clone)]
pub struct ObjectTypeRegistry<T> {
    by_type: BTreeMap<TypeName, T>,
    by_endpoint: BTreeMap<String, TypeName>,
    is_object_id: fn(&str) -> bool,
}

impl<T> Default for ObjectTypeRegistry<T> {
    fn default() -> Self {
        Self::new(|_| false)
    }
}

impl<T> ObjectTypeRegistry<T> {
    /// an empty registry. `is_object_id` tells an object's url from its type's endpoint, as
    /// `normalize_endpoint` takes it.
    pub fn new(is_object_id: fn(&str) -> bool) -> Self {
        Self {
            by_type: BTreeMap::new(),
            by_endpoint: BTreeMap::new(),
            is_object_id,
        }
    }

    pub fn insert(&mut self, type_name: TypeName, endpoint: String, info: T) {
        self.by_endpoint.insert(endpoint, type_name.clone());
        self.by_type.insert(type_name, info);
    }

    pub fn is_empty(&self) -> bool {
        self.by_type.is_empty()
    }

    /// the type whose endpoint `url` is, or whose object it names.
    pub fn type_name_for_endpoint(&self, url: &str) -> Option<&str> {
        let endpoint = normalize_endpoint(url, self.is_object_id)?;
        self.by_endpoint.get(&endpoint).map(TypeName::as_str)
    }
}

impl<T: Clone> ObjectTypeRegistry<T> {
    pub fn info_for(&self, type_name: &TypeName) -> Option<T> {
        self.by_type.get(type_name).cloned()
    }

    /// what a read of `types` goes over, in the order of their names: each type with its entry
    /// and its schema. no `types` means every one `schema` declares and the backend serves.
    pub fn requested<'a>(
        &self,
        schema: &'a Schema,
        types: &[TypeName],
    ) -> Result<Vec<(TypeName, T, &'a TypeSchema)>> {
        let requested: BTreeSet<TypeName> = if types.is_empty() {
            let declared = schema.types.keys().map(TypeName::new);
            declared
                .filter(|name| self.by_type.contains_key(name))
                .collect()
        } else {
            types.iter().cloned().collect()
        };
        let resolve = |type_name: TypeName| {
            let info = self
                .info_for(&type_name)
                .ok_or_else(|| anyhow!("unsupported type {type_name}"))?;
            let type_schema = schema
                .types
                .get(type_name.as_str())
                .ok_or_else(|| anyhow!("missing schema for {type_name}"))?;
            Ok((type_name, info, type_schema))
        };
        requested.into_iter().map(resolve).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_digits(segment: &str) -> bool {
        segment.chars().all(|c| c.is_ascii_digit())
    }

    /// dcim.region and dcim.site, each with a number.
    fn registry() -> ObjectTypeRegistry<u8> {
        let mut registry = ObjectTypeRegistry::new(is_digits);
        for (name, endpoint, info) in [
            ("dcim.site", "dcim/sites/", 1),
            ("dcim.region", "dcim/regions/", 2),
        ] {
            registry.insert(TypeName::new(name), endpoint.to_string(), info);
        }
        registry
    }

    #[test]
    fn a_type_is_found_by_its_name() {
        let registry = registry();
        assert_eq!(registry.info_for(&TypeName::new("dcim.site")), Some(1));
        assert_eq!(registry.info_for(&TypeName::new("dcim.rack")), None);
        assert!(!registry.is_empty());
        assert!(ObjectTypeRegistry::<u8>::default().is_empty());
    }

    #[test]
    fn a_url_names_the_type_whose_endpoint_or_object_it_is() {
        let registry = registry();
        for (url, expected) in [
            (
                "https://netbox.example.com/api/dcim/sites/7/",
                Some("dcim.site"),
            ),
            ("/api/dcim/regions/", Some("dcim.region")),
            // an id is what the adapter says it is
            ("/api/dcim/sites/fra1/", None),
            ("/api/dcim/racks/7/", None),
            ("", None),
        ] {
            assert_eq!(registry.type_name_for_endpoint(url), expected, "{url}");
        }
    }

    /// a schema that declares `types`, each without a field.
    fn schema(types: &[&str]) -> Schema {
        let empty = TypeSchema {
            key: Default::default(),
            fields: Default::default(),
        };
        Schema {
            types: types
                .iter()
                .map(|name| (name.to_string(), empty.clone()))
                .collect(),
        }
    }

    #[test]
    fn a_read_of_no_types_goes_over_the_declared_ones_the_backend_serves() {
        let schema = schema(&["dcim.rack", "dcim.site"]);
        let requested = registry().requested(&schema, &[]).unwrap();
        let site = &schema.types["dcim.site"];
        assert_eq!(requested, [(TypeName::new("dcim.site"), 1, site)]);
    }

    #[test]
    fn a_read_of_some_types_goes_over_each_once_in_order() {
        let schema = schema(&["dcim.region", "dcim.site"]);
        let requested = |types: &[&str]| {
            let types: Vec<TypeName> = types.iter().copied().map(TypeName::new).collect();
            registry().requested(&schema, &types)
        };
        let infos: Vec<u8> = requested(&["dcim.site", "dcim.region", "dcim.site"])
            .unwrap()
            .into_iter()
            .map(|(_, info, _)| info)
            .collect();
        assert_eq!(infos, [2, 1]);
        assert_eq!(requested(&["dcim.site"]).unwrap().len(), 1);
    }

    #[test]
    fn a_read_refuses_a_type_the_backend_or_the_schema_lacks() {
        for (name, declared, expected) in [
            ("dcim.rack", "dcim.rack", "unsupported type dcim.rack"),
            ("dcim.site", "dcim.region", "missing schema for dcim.site"),
            ("dcim.rack", "dcim.region", "unsupported type dcim.rack"),
        ] {
            let schema = schema(&[declared]);
            let err = registry()
                .requested(&schema, &[TypeName::new(name)])
                .unwrap_err();
            assert_eq!(err.to_string(), expected);
        }
    }
}
