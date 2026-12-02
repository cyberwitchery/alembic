use crate::BackendKey;
use alembic_adapter_sdk::BackendId;
use alembic_core::{TypeName, Uid};
use alembic_engine::{resolved_ids_from_state, state_mappings_by_id, RefMappings, StateStore};
use std::borrow::Borrow;
use std::collections::BTreeMap;

#[derive(Debug, Default, Clone)]
pub struct StateMappings<K: BackendKey> {
    pub by_type: BTreeMap<String, BTreeMap<K, Uid>>,
}

impl<K: BackendKey + Borrow<K::Lookup>> StateMappings<K> {
    pub fn uid_for<Q: Borrow<K::Lookup>>(&self, type_name: &str, backend_id: Q) -> Option<Uid> {
        self.by_type
            .get(type_name)
            .and_then(|mapping| mapping.get(backend_id.borrow()).copied())
    }
}

impl<K: BackendKey> RefMappings for StateMappings<K> {
    fn uid_of(&self, type_name: &str, backend_id: &BackendId) -> Option<Uid> {
        let id = K::from_backend(backend_id)?;
        self.by_type
            .get(type_name)
            .and_then(|mapping| mapping.get(&id).copied())
    }

    fn learn(&mut self, type_name: &str, backend_id: BackendId, uid: Uid) {
        if let Some(id) = K::from_backend(&backend_id) {
            self.by_type
                .entry(type_name.to_string())
                .or_default()
                .insert(id, uid);
        }
    }
}

pub fn state_mappings<K: BackendKey>(state: &StateStore) -> StateMappings<K> {
    StateMappings {
        by_type: state_mappings_by_id(state, K::from_backend),
    }
}

pub fn resolved_from_state<K: BackendKey>(state: &StateStore) -> BTreeMap<Uid, K> {
    resolved_ids_from_state(state, K::from_backend)
}

/// the ids bound in state for one type. an empty vec means the type has no
/// bindings and can be skipped. `None` means at least one binding is not of this
/// backend's id kind, so the caller must fall back to the full listing.
pub fn bound_ids<K: BackendKey>(state_store: &StateStore, type_name: &TypeName) -> Option<Vec<K>> {
    let Some(bound) = state_store.backend_ids().get(type_name) else {
        return Some(Vec::new());
    };
    bound.keys().map(K::from_backend).collect()
}
