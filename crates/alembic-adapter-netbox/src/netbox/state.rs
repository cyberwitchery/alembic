use alembic_adapter_sdk::BackendId;
use alembic_core::Uid;
use alembic_engine::{
    resolved_ids_from_state, state_mappings_by_id, RefMappings, ResolvedIds, StateStore,
};
use std::collections::BTreeMap;

#[derive(Debug, Default, Clone)]
pub(super) struct StateMappings {
    pub(super) by_type: BTreeMap<String, BTreeMap<u64, Uid>>,
}

impl StateMappings {
    pub(super) fn uid_for(&self, type_name: &str, backend_id: u64) -> Option<Uid> {
        self.by_type
            .get(type_name)
            .and_then(|mapping| mapping.get(&backend_id).copied())
    }
}

impl RefMappings for StateMappings {
    fn uid_of(&self, type_name: &str, backend_id: &BackendId) -> Option<Uid> {
        match backend_id {
            BackendId::Int(id) => self.uid_for(type_name, *id),
            _ => None,
        }
    }

    fn learn(&mut self, type_name: &str, backend_id: BackendId, uid: Uid) {
        if let BackendId::Int(id) = backend_id {
            self.by_type
                .entry(type_name.to_string())
                .or_default()
                .insert(id, uid);
        }
    }
}

pub(super) fn state_mappings(state: &StateStore) -> StateMappings {
    StateMappings {
        by_type: state_mappings_by_id(state, |b| match b {
            BackendId::Int(id) => Some(*id),
            _ => None,
        }),
    }
}

pub(super) fn resolved_from_state(state: &StateStore) -> ResolvedIds<u64> {
    resolved_ids_from_state(state, |b| match b {
        BackendId::Int(id) => Some(*id),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::TypeName;
    use tempfile::tempdir;

    #[test]
    fn test_state_mappings() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut store = StateStore::load(path).unwrap();
        let uid = Uid::from_u128(1);
        let type_name = TypeName::new("dcim.site");
        store.set_backend_id(type_name.clone(), uid, BackendId::Int(5));

        let mappings = state_mappings(&store);
        assert_eq!(mappings.uid_for("dcim.site", 5), Some(uid));
        assert_eq!(mappings.uid_for("dcim.site", 0), None);
    }

    #[test]
    fn test_resolved_from_state() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut store = StateStore::load(path).unwrap();
        let uid = Uid::from_u128(1);
        store.set_backend_id(TypeName::new("t"), uid, BackendId::Int(5));

        let resolved = resolved_from_state(&store);
        assert_eq!(resolved.get("t", &uid).copied().unwrap(), 5);
    }
}
