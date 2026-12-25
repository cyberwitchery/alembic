//! the object types a backend serves, by name and by rest endpoint.

use crate::normalize_endpoint;
use alembic_core::TypeName;
use std::collections::BTreeMap;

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

    pub fn type_names(&self) -> Vec<TypeName> {
        self.by_type.keys().cloned().collect()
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
}
