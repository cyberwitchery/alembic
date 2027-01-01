use crate::types::BackendId;
use alembic_core::{key_string, uid_v5, Key, Uid};
use std::collections::{BTreeMap, BTreeSet};

/// per-type `backend-id -> uid` map for read-side ref normalization.
#[derive(Debug, Default, Clone)]
pub struct StateMappings {
    by_type: BTreeMap<String, BTreeMap<BackendId, Uid>>,
    /// the object that state binds each uid to, per type.
    owners: BTreeMap<String, BTreeMap<Uid, BackendId>>,
}

impl StateMappings {
    /// wrap the per-type `backend-id -> uid` map of a state. these are bindings: `derive_uid`
    /// gives none of these uids to another object.
    pub fn from_by_type(by_type: BTreeMap<String, BTreeMap<BackendId, Uid>>) -> Self {
        let owners = by_type
            .iter()
            .map(|(type_name, uids)| {
                let ids = uids.iter().map(|(id, uid)| (*uid, id.clone())).collect();
                (type_name.clone(), ids)
            })
            .collect();
        StateMappings { by_type, owners }
    }

    /// the canonical uid a backend id maps to for `type_name`, if known.
    pub fn uid_for(&self, type_name: &str, backend_id: &BackendId) -> Option<Uid> {
        self.by_type
            .get(type_name)
            .and_then(|mapping| mapping.get(backend_id).copied())
    }

    /// record the uid that a `type_name` object reads as. it binds nothing, so start from
    /// `from_by_type` for what state holds.
    pub fn insert(&mut self, type_name: &str, backend_id: BackendId, uid: Uid) {
        self.by_type
            .entry(type_name.to_string())
            .or_default()
            .insert(backend_id, uid);
    }

    /// the uid that a `type_name` object reads as if state does not bind it: the one its key
    /// derives. if state binds that one to another object, the backend id goes in as well, so a
    /// ref to the one is not taken for a ref to the other.
    pub fn derive_uid(&self, type_name: &str, key: &Key, backend_id: Option<&BackendId>) -> Uid {
        let key = key_string(key);
        let uid = uid_v5(type_name, &key);
        let owner = self.owners.get(type_name).and_then(|ids| ids.get(&uid));
        match (owner, backend_id) {
            (Some(owner), Some(id)) if owner != id => uid_v5(type_name, &format!("{key}#{id}")),
            _ => uid,
        }
    }

    /// free the uids of the `type_name` objects that are gone, which are those not in `listed`,
    /// the ids of a whole listing. an object made again under a new id then reads as its old uid.
    pub fn release_missing(&mut self, type_name: &str, listed: &BTreeSet<&BackendId>) {
        if let Some(ids) = self.owners.get_mut(type_name) {
            ids.retain(|_, id| listed.contains(id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_bound_uid_is_derived_for_its_own_object_only() {
        let key = Key::from(BTreeMap::from([("name".to_string(), json!("acme"))]));
        let plain = uid_v5("tenant", &key_string(&key));
        let one = BTreeMap::from([(BackendId::Int(1), plain)]);
        let mut mappings =
            StateMappings::from_by_type(BTreeMap::from([("tenant".to_string(), one)]));
        // what a read learns is no binding
        mappings.insert("site", BackendId::Int(1), uid_v5("site", &key_string(&key)));
        let derive = |mappings: &StateMappings, type_name: &str, id: Option<u64>| {
            mappings.derive_uid(type_name, &key, id.map(BackendId::Int).as_ref())
        };
        assert_eq!(derive(&mappings, "tenant", Some(1)), plain);
        assert_eq!(derive(&mappings, "tenant", None), plain);
        let (second, third) = (
            derive(&mappings, "tenant", Some(2)),
            derive(&mappings, "tenant", Some(3)),
        );
        assert!(second != plain && third != plain && second != third);
        let site = uid_v5("site", &key_string(&key));
        assert_eq!(derive(&mappings, "site", Some(2)), site);

        mappings.release_missing("tenant", &BTreeSet::from([&BackendId::Int(1)]));
        assert_eq!(derive(&mappings, "tenant", Some(2)), second);
        mappings.release_missing("tenant", &BTreeSet::from([&BackendId::Int(2)]));
        assert_eq!(derive(&mappings, "tenant", Some(2)), plain);
    }
}
