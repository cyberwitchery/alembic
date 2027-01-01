use crate::{ObservedState, Observer, ResolvedIds, StateStore};
use alembic_adapter_sdk::{BackendId, StateData};
use alembic_core::{key_string, Key, Schema, TypeName};
use anyhow::Result;
use std::collections::BTreeMap;

/// finds objects by key while a plan is applied, as planning does: the type is read and whole
/// keys are compared, which the filters of a backend need not do. a type is kept once read.
#[derive(Default)]
pub struct KeyLookup {
    observed: BTreeMap<TypeName, ObservedState>,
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
        Ok(self.observed.entry(type_name.clone()).or_insert(observed))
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
        let key = key_string(key);
        let id_in = |observed: &ObservedState| {
            let object = observed.unique_by_key(type_name, &key)?;
            anyhow::Ok(object.and_then(|object| object.backend_id.clone()))
        };
        // an object can be missing from an earlier read because it is newer, or because a
        // parent in its key was not bound yet, so only a fresh read says that it is not there.
        if let Some(Ok(Some(id))) = self.observed.get(type_name).map(id_in) {
            return Ok(Some(id));
        }
        id_in(self.read(backend, schema, type_name, resolved).await?)
    }

    /// drop what was read of `type_name`, for when a write since may have changed what has a key.
    pub fn forget(&mut self, type_name: &TypeName) {
        self.observed.remove(type_name);
    }
}
