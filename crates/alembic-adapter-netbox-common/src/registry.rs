use crate::Backend;
use alembic_core::TypeName;
use alembic_engine::normalize_endpoint;
use std::collections::BTreeMap;
use std::fmt::Debug;

pub trait TypeInfo: Clone + Debug + Send + Sync + 'static {
    fn type_name(&self) -> &TypeName;

    fn endpoint(&self) -> &str;
}

#[derive(Debug, Clone)]
pub struct ObjectTypeRegistry<B: Backend> {
    by_type: BTreeMap<String, B::Info>,
    by_endpoint: BTreeMap<String, String>,
}

impl<B: Backend> Default for ObjectTypeRegistry<B> {
    fn default() -> Self {
        Self {
            by_type: BTreeMap::new(),
            by_endpoint: BTreeMap::new(),
        }
    }
}

impl<B: Backend> ObjectTypeRegistry<B> {
    pub fn insert(&mut self, info: B::Info) {
        let type_name = info.type_name().as_str().to_string();
        self.by_endpoint
            .insert(info.endpoint().to_string(), type_name.clone());
        self.by_type.insert(type_name, info);
    }

    pub fn is_empty(&self) -> bool {
        self.by_type.is_empty()
    }

    pub fn info_for(&self, type_name: &TypeName) -> Option<B::Info> {
        self.by_type.get(type_name.as_str()).cloned()
    }

    pub fn contains_type(&self, type_name: &TypeName) -> bool {
        self.by_type.contains_key(type_name.as_str())
    }

    pub fn type_names(&self) -> Vec<TypeName> {
        self.by_type
            .values()
            .map(|info| info.type_name().clone())
            .collect()
    }

    pub fn type_name_for_endpoint(&self, endpoint: &str) -> Option<&str> {
        let normalized = normalize_endpoint(endpoint, B::is_id_segment)?;
        self.by_endpoint.get(&normalized).map(|name| name.as_str())
    }
}
