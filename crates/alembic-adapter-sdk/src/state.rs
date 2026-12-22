use alembic_core::{BackendId, TypeName, Uid};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// the uid -> backend id mappings. this is also the shape external adapters
/// receive in read/write requests, so the backend stamp lives in `alembic_engine::StateFile`,
/// never here.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct StateData {
    #[serde(default)]
    pub mappings: BTreeMap<TypeName, BTreeMap<Uid, BackendId>>,
}

impl StateData {
    /// the uid each backend id answers to, by type. an id mapped to several uids
    /// answers to the first in uid order until the desired set claims one, which is
    /// the only place there is anything to choose by.
    pub fn by_backend_id(&self) -> BTreeMap<TypeName, BTreeMap<BackendId, Uid>> {
        let mut by_type: BTreeMap<TypeName, BTreeMap<BackendId, Uid>> = BTreeMap::new();
        for (type_name, bound) in &self.mappings {
            let index = by_type.entry(type_name.clone()).or_default();
            for (uid, backend_id) in bound {
                match index.get(backend_id) {
                    Some(kept) => tracing::warn!(
                        "state: {type_name} backend id {backend_id} answers to both {kept} and {uid}; using {kept} until the inventory claims one"
                    ),
                    None => {
                        index.insert(backend_id.clone(), *uid);
                    }
                }
            }
        }
        by_type
    }
}
