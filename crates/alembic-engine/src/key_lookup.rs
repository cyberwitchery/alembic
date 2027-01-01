use crate::refs::visit_key_ref_leaves;
use crate::{ObservedState, Observer, ResolvedIds, StateStore};
use alembic_adapter_sdk::{BackendId, StateData};
use alembic_core::{key_string, Key, Schema, TypeName, Uid};
use anyhow::Result;
use std::collections::BTreeMap;

/// finds objects by key while a plan is applied, as planning does: the type is read and whole
/// keys are compared, which the filters of a backend need not do. a type is kept once read.
#[derive(Default)]
pub struct KeyLookup {
    /// what was read of each type, and what was bound then.
    observed: BTreeMap<TypeName, (ObservedState, ResolvedIds)>,
}

impl KeyLookup {
    /// read `type_name` as it is now, with the refs to what `resolved` binds as uids.
    pub async fn read(
        &mut self,
        backend: &dyn Observer,
        schema: &Schema,
        type_name: &TypeName,
        resolved: &ResolvedIds,
    ) -> Result<&ObservedState> {
        let mappings = resolved.mappings();
        let bindings = StateStore::new(None, StateData { mappings });
        let types = std::slice::from_ref(type_name);
        let observed = backend.read(schema, types, &bindings).await?;
        self.forget(type_name);
        let read = (observed, resolved.clone());
        Ok(&self.observed.entry(type_name.clone()).or_insert(read).0)
    }

    /// the backend id of the `type_name` object under `key`, if there is one. several are an
    /// error that names them.
    pub async fn find(
        &mut self,
        backend: &dyn Observer,
        schema: &Schema,
        type_name: &TypeName,
        key: &Key,
        resolved: &ResolvedIds,
    ) -> Result<Option<BackendId>> {
        let text = key_string(key);
        let id_in = |observed: &ObservedState| {
            let object = observed.unique_by_key(type_name, &text)?;
            anyhow::Ok(object.and_then(|object| object.backend_id.clone()))
        };
        // an object can be missing from an earlier read because it is newer, so only a fresh
        // read says that it is not there. and until a parent in its key was bound, another
        // object with that parent's key may have read as the parent.
        let earlier = self.observed.get(type_name);
        let earlier = earlier.filter(|(_, bound)| binds_parents(bound, schema, type_name, key));
        if let Some(Ok(Some(id))) = earlier.map(|(observed, _)| id_in(observed)) {
            return Ok(Some(id));
        }
        id_in(self.read(backend, schema, type_name, resolved).await?)
    }

    /// drop what was read of `type_name`, for when a write since may have changed what has a key.
    pub fn forget(&mut self, type_name: &TypeName) {
        self.observed.remove(type_name);
    }
}

/// whether `bound` holds every object that the `type_name` key `key` refers to.
fn binds_parents(bound: &ResolvedIds, schema: &Schema, type_name: &TypeName, key: &Key) -> bool {
    let Some(type_schema) = schema.types.get(type_name.as_str()) else {
        return true;
    };
    let mut all = true;
    visit_key_ref_leaves(type_schema, key, &mut |_, target, value| {
        let uid = value.as_str().and_then(|raw| Uid::parse_str(raw).ok());
        all &= uid.is_none_or(|uid| bound.get(target, &uid).is_some());
    });
    all
}
