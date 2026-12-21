use alembic_adapter_sdk::BackendId;
use alembic_engine::{resolved_ids_from_state, ResolvedIds, StateStore};

pub(super) fn resolved_from_state(state: &StateStore) -> ResolvedIds<String> {
    resolved_ids_from_state(state, |b| match b {
        BackendId::String(id) => Some(id.clone()),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{TypeName, Uid};
    use tempfile::tempdir;

    #[test]
    fn test_resolved_from_state() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut store = StateStore::load(path).unwrap();
        let uid = Uid::from_u128(1);
        store.set_backend_id(
            TypeName::new("t"),
            uid,
            BackendId::String("uuid-1".to_string()),
        );

        let resolved = resolved_from_state(&store);
        assert_eq!(resolved.get("t", &uid).unwrap(), "uuid-1");
    }
}
