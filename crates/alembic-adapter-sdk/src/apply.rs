//! a whole apply over a backend's writes: creates and updates through the journaled
//! retry loop, then the deletes.

use crate::apply_retry::{
    apply_non_delete_with_journal, apply_non_delete_with_requested_journal, JournalGuard,
    RetryApplyDriver, RetryApplyError, RetryApplyResult,
};
use crate::errors::AdapterApplyError;
use crate::journal::{JournalSpec, JournalStorageLocation};
use crate::state::StateData;
use crate::types::{AppliedOp, ApplyReport, BackendId, Op};
use alembic_core::{Fields, Key, Ref, TypeName, Uid, Value};
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt;
use thiserror::Error;

/// what a create answered.
#[derive(Debug)]
pub enum Created<E> {
    /// the new object's backend id.
    New(BackendId),
    /// the backend refused the create in a way an object already holding the key would
    /// explain; holds the backend's error, for when no such object is found.
    Conflict(E),
}

/// the writes a backend performs for [`apply_with_journal`]. every object arrives as the
/// backend holds it: a ref is the backend id of its target.
#[async_trait]
pub trait Writer: Send {
    /// error the writes fail with. the loop's own failures convert into it, and one that
    /// says what the loop was doing keeps the writer's error as its source.
    type Error: From<RetryApplyError>
        + From<WriteError>
        + AsRef<dyn StdError + Send + Sync>
        + Into<Box<dyn StdError + Send + Sync>>
        + Send
        + Sync
        + 'static;

    async fn create(
        &mut self,
        type_name: &TypeName,
        fields: &Fields<BackendId>,
    ) -> Result<Created<Self::Error>, Self::Error>;

    async fn update(
        &mut self,
        type_name: &TypeName,
        id: &BackendId,
        fields: &Fields<BackendId>,
    ) -> Result<(), Self::Error>;

    /// delete the object `id` names. one that is gone already is deleted.
    async fn delete(&mut self, type_name: &TypeName, id: &BackendId) -> Result<(), Self::Error>;

    /// the backend id of the object holding `key`, `None` when there is none. several
    /// objects holding it is an error: alembic never picks among them.
    async fn find(
        &mut self,
        type_name: &TypeName,
        key: &Key<BackendId>,
    ) -> Result<Option<BackendId>, Self::Error>;

    /// how many consecutive creates, updates or deletes of one type the batch methods
    /// take at once. 1, the default, sends every object on its own.
    fn batch_size(&self) -> usize {
        1
    }

    /// create `objects`, all or nothing, and return their backend ids in order. called
    /// only by a writer raising `batch_size`.
    async fn create_batch(
        &mut self,
        type_name: &TypeName,
        _objects: &[Fields<BackendId>],
    ) -> Result<Vec<BackendId>, Self::Error> {
        Err(WriteError::Batch(format!("{type_name} takes no batch of creates")).into())
    }

    /// update `objects`, all or nothing. called only by a writer raising `batch_size`.
    async fn update_batch(
        &mut self,
        type_name: &TypeName,
        _objects: &[(BackendId, Fields<BackendId>)],
    ) -> Result<(), Self::Error> {
        Err(WriteError::Batch(format!("{type_name} takes no batch of updates")).into())
    }

    /// delete `ids`, all or nothing. called only by a writer raising `batch_size`.
    async fn delete_batch(
        &mut self,
        type_name: &TypeName,
        _ids: &[BackendId],
    ) -> Result<(), Self::Error> {
        Err(WriteError::Batch(format!("{type_name} takes no batch of deletes")).into())
    }
}

/// a failure of the write loop itself, as opposed to one of the writer's.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WriteError {
    /// creates or updates reference uids that never got a backend id.
    #[error("unresolved references: {0}")]
    UnresolvedReferences(String),
    /// the lookup of the object a refused create collides with failed. `refusal` is the
    /// create's error, the lookup's is the source.
    #[error("look up the existing {type_name} after its create failed: {refusal}")]
    ConflictLookup {
        type_name: TypeName,
        refusal: String,
        source: Cause,
    },
    /// the backend id of an update or delete could not be looked up. `of` is the
    /// update's type, or `delete: ` and the delete's key.
    #[error("resolve backend id for {of}")]
    Resolve { of: String, source: Cause },
    /// an update has no backend id and no object holds its key.
    #[error("{type_name} not found for key {key}")]
    NotFound { type_name: TypeName, key: String },
    /// a batch was not sent, so its objects go one at a time.
    #[error("{0}")]
    Batch(String),
    /// the retry loop handed over a delete, which it never applies.
    #[error("a delete is not part of the retry loop")]
    DeleteInRetryLoop,
}

/// the error behind a [`WriteError`], whole: a caller walking the source chain finds the
/// writer's own error in it, not a copy of its text.
pub struct Cause(Box<dyn Kept>);

trait Kept: Send + Sync {
    fn error(&self) -> &(dyn StdError + Send + Sync + 'static);
}

impl<E: AsRef<dyn StdError + Send + Sync> + Send + Sync> Kept for E {
    fn error(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self.as_ref()
    }
}

impl Cause {
    fn new(err: impl AsRef<dyn StdError + Send + Sync> + Send + Sync + 'static) -> Self {
        Self(Box::new(err))
    }

    fn missing_ref(uid: Uid) -> Self {
        let err: Box<dyn StdError + Send + Sync> = AdapterApplyError::MissingRef { uid }.into();
        Self::new(err)
    }
}

impl std::ops::Deref for Cause {
    type Target = dyn StdError + Send + Sync;

    fn deref(&self) -> &Self::Target {
        self.0.error()
    }
}

impl fmt::Debug for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.0.error(), f)
    }
}

/// `err` and every error behind it, as `anyhow` prints a chain.
fn chain(err: &(dyn StdError + 'static)) -> String {
    std::iter::successors(Some(err), |&err| err.source())
        .map(|err| err.to_string())
        .collect::<Vec<_>>()
        .join(": ")
}

/// a whole apply of `ops` over `writer`: creates and updates through the journaled retry
/// loop, then the deletes in plan order. the loop keeps the backend id of every uid,
/// starting from the ones `state` binds, hands `writer` each object with its refs as
/// those ids, and finds by key what has no id. a create the backend refuses is bound to
/// the object already holding its key when `adopt_by_key` is set, and fails the apply
/// before the next op when it is not. the journal is the one
/// [`apply_non_delete_with_journal`] loads, finished after the deletes.
pub async fn apply_with_journal<W: Writer>(
    journal_storage: &JournalStorageLocation,
    scope: &str,
    ops: &[Op],
    state: &StateData,
    adopt_by_key: bool,
    writer: &mut W,
) -> Result<ApplyReport, W::Error> {
    let mut write = WriteLoop::new(writer, state, ops, adopt_by_key);
    let retried =
        apply_non_delete_with_journal(journal_storage, scope, &creates_updates(ops), &mut write)
            .await;
    write.finish(ops, retried).await
}

/// [`apply_with_journal`] over the journal a write request names, or none.
pub async fn apply_with_requested_journal<W: Writer>(
    journal: Option<&JournalSpec>,
    ops: &[Op],
    state: &StateData,
    adopt_by_key: bool,
    writer: &mut W,
) -> Result<ApplyReport, W::Error> {
    let mut write = WriteLoop::new(writer, state, ops, adopt_by_key);
    let retried =
        apply_non_delete_with_requested_journal(journal, &creates_updates(ops), &mut write).await;
    write.finish(ops, retried).await
}

fn creates_updates(ops: &[Op]) -> Vec<Op> {
    ops.iter()
        .filter(|op| !matches!(op, Op::Delete { .. }))
        .cloned()
        .collect()
}

/// what the retry loop hands back: its result, the resumed count and the journal.
type Retried = (RetryApplyResult, Option<usize>, JournalGuard<'static>);

/// why a create or update did not go through.
enum Failure<E> {
    /// a ref it holds has no backend id yet, so the op waits for a later pass.
    Unbound(Uid),
    Failed(E),
}

impl<E: From<WriteError>> Failure<E> {
    fn into_error(self) -> E {
        match self {
            Self::Unbound(uid) => WriteError::UnresolvedReferences(uid.to_string()).into(),
            Self::Failed(err) => err,
        }
    }
}

impl<E> From<Unbound> for Failure<E> {
    fn from(unbound: Unbound) -> Self {
        Self::Unbound(unbound.0)
    }
}

impl<E: From<WriteError>> From<WriteError> for Failure<E> {
    fn from(err: WriteError) -> Self {
        Self::Failed(err.into())
    }
}

impl<E: From<RetryApplyError>> From<RetryApplyError> for Failure<E> {
    fn from(err: RetryApplyError) -> Self {
        Self::Failed(err.into())
    }
}

impl<E: Into<Box<dyn StdError + Send + Sync>>> From<Failure<E>>
    for Box<dyn StdError + Send + Sync>
{
    fn from(failure: Failure<E>) -> Self {
        match failure {
            Failure::Unbound(uid) => AdapterApplyError::MissingRef { uid }.into(),
            Failure::Failed(err) => err.into(),
        }
    }
}

impl<E: AsRef<dyn StdError + Send + Sync> + Send + Sync + 'static> From<Failure<E>> for Cause {
    fn from(failure: Failure<E>) -> Self {
        match failure {
            Failure::Unbound(uid) => Cause::missing_ref(uid),
            Failure::Failed(err) => Cause::new(err),
        }
    }
}

/// the retry loop's driver: the id map, and each op as calls on the writer.
struct WriteLoop<'a, W> {
    writer: &'a mut W,
    ids: Ids,
    adopt_by_key: bool,
}

impl<'a, W: Writer> WriteLoop<'a, W> {
    fn new(writer: &'a mut W, state: &StateData, ops: &[Op], adopt_by_key: bool) -> Self {
        let mut ids = Ids(state.mappings.clone());
        // a create's uid may still be bound to the object it replaces.
        for op in ops {
            if let Op::Create { uid, type_name, .. } = op {
                ids.remove(type_name, uid);
            }
        }
        Self {
            writer,
            ids,
            adopt_by_key,
        }
    }

    /// the backend id an update or delete addresses: the op's own, the one this run or
    /// state bound, or the object holding `key`.
    async fn id_of(
        &mut self,
        op: &Op,
        backend_id: Option<&BackendId>,
        key: &Key,
    ) -> Result<Option<BackendId>, Failure<W::Error>> {
        let type_name = op.type_name();
        if let Some(id) = backend_id.or_else(|| self.ids.get(type_name, &op.uid())) {
            return Ok(Some(id.clone()));
        }
        let key = Key(lower(&key.0, &self.ids)?);
        self.writer
            .find(type_name, &key)
            .await
            .map_err(Failure::Failed)
    }

    /// the backend id of an op in a batch, which is never looked up by key.
    fn known_id(&self, op: &Op, backend_id: Option<&BackendId>) -> Result<BackendId, WriteError> {
        backend_id
            .or_else(|| self.ids.get(op.type_name(), &op.uid()))
            .cloned()
            .ok_or_else(|| WriteError::Batch(format!("{} has no known backend id", op.type_name())))
    }

    fn bind(&mut self, op: &Op, id: BackendId, adopted: bool) -> AppliedOp {
        self.ids.insert(op.type_name(), op.uid(), id.clone());
        AppliedOp {
            uid: op.uid(),
            type_name: op.type_name().clone(),
            backend_id: Some(id),
            adopted,
        }
    }

    /// what follows the retry loop: every create and update has to be through, then the
    /// deletes run, and only then is the journal finished, so a failed delete leaves it
    /// for a re-run to resume from.
    async fn finish(
        mut self,
        ops: &[Op],
        retried: Result<Retried, Failure<W::Error>>,
    ) -> Result<ApplyReport, W::Error> {
        let (result, previously_applied_count, journal) = retried.map_err(Failure::into_error)?;
        if !result.pending.is_empty() {
            let missing = self.ids.missing_refs(&result.pending);
            return Err(WriteError::UnresolvedReferences(missing).into());
        }
        let mut applied = result.applied;
        self.delete(&deletes(ops), &mut applied).await?;
        journal.finish().await.map_err(RetryApplyError::from)?;
        Ok(ApplyReport {
            applied,
            resumed: result.resumed,
            previously_applied_count,
            ..Default::default()
        })
    }

    /// `deletes` in plan order: a run of one type goes to the writer's `delete_batch` in
    /// chunks of its `batch_size`, and a chunk that fails goes again one delete at a time.
    async fn delete(
        &mut self,
        deletes: &[Delete<'_>],
        applied: &mut Vec<AppliedOp>,
    ) -> Result<(), W::Error> {
        let size = self.writer.batch_size().max(1);
        for run in deletes.chunk_by(|a, b| a.type_name == b.type_name) {
            for batch in run.chunks(size) {
                if batch.len() > 1 {
                    match self.delete_batch(batch).await {
                        Ok(()) => {
                            applied.extend(batch.iter().map(Delete::applied));
                            continue;
                        }
                        Err(err) => {
                            let err: &(dyn StdError + Send + Sync) = err.as_ref();
                            tracing::warn!(
                                "apply: a batch of {} {} deletes failed ({err}); deleting them one at a time",
                                batch.len(),
                                batch[0].type_name
                            );
                        }
                    }
                }
                for delete in batch {
                    self.delete_one(delete).await?;
                    applied.push(delete.applied());
                }
            }
        }
        Ok(())
    }

    async fn delete_one(&mut self, delete: &Delete<'_>) -> Result<(), W::Error> {
        let id = self
            .id_of(delete.op, delete.backend_id, delete.key)
            .await
            .map_err(|failure| WriteError::Resolve {
                of: format!("delete: {}", delete.key),
                source: failure.into(),
            })?;
        match id {
            Some(id) => self.writer.delete(delete.type_name, &id).await?,
            // nothing holds the key, so there is nothing left to delete.
            None => tracing::warn!(type_name = %delete.type_name, "delete target already gone"),
        }
        Ok(())
    }

    /// `batch`, deletes of one type, in one call. one without a known id fails the batch.
    async fn delete_batch(&mut self, batch: &[Delete<'_>]) -> Result<(), W::Error> {
        let Some(first) = batch.first() else {
            return Ok(());
        };
        let ids = batch
            .iter()
            .map(|delete| self.known_id(delete.op, delete.backend_id))
            .collect::<Result<Vec<_>, _>>()?;
        self.writer.delete_batch(first.type_name, &ids).await
    }
}

/// a delete op and its parts.
struct Delete<'a> {
    op: &'a Op,
    type_name: &'a TypeName,
    key: &'a Key,
    backend_id: Option<&'a BackendId>,
}

impl Delete<'_> {
    /// the report entry of the delete.
    fn applied(&self) -> AppliedOp {
        AppliedOp {
            uid: self.op.uid(),
            type_name: self.type_name.clone(),
            backend_id: None,
            adopted: false,
        }
    }
}

fn deletes(ops: &[Op]) -> Vec<Delete<'_>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Delete {
                type_name,
                key,
                backend_id,
                ..
            } => Some(Delete {
                op,
                type_name,
                key,
                backend_id: backend_id.as_ref(),
            }),
            Op::Create { .. } | Op::Update { .. } => None,
        })
        .collect()
}

#[async_trait]
impl<W: Writer> RetryApplyDriver for WriteLoop<'_, W> {
    type Error = Failure<W::Error>;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp, Self::Error> {
        match op {
            Op::Create {
                type_name, desired, ..
            } => {
                let fields = lower(&desired.fields, &self.ids)?;
                let created = self.writer.create(type_name, &fields).await;
                let refusal = match created.map_err(Failure::Failed)? {
                    Created::New(id) => return Ok(self.bind(op, id, false)),
                    Created::Conflict(refusal) => refusal,
                };
                let key = Key(lower(&desired.key().0, &self.ids)?);
                let existing = match self.writer.find(type_name, &key).await {
                    Ok(Some(existing)) => existing,
                    Ok(None) => return Err(Failure::Failed(refusal)),
                    // the lookup failing says more than the refusal it followed.
                    Err(lookup) => {
                        let refusal: &(dyn StdError + Send + Sync) = refusal.as_ref();
                        return Err(WriteError::ConflictLookup {
                            type_name: type_name.clone(),
                            refusal: chain(refusal),
                            source: Cause::new(lookup),
                        }
                        .into());
                    }
                };
                // whether the binding stands is the plan's call, made before the retry
                // loop journals the op or applies the next one.
                if !self.adopt_by_key {
                    return Err(RetryApplyError::AdoptionRefused {
                        type_name: type_name.clone(),
                        key: desired.key().to_string(),
                        backend_id: Some(existing),
                    }
                    .into());
                }
                Ok(self.bind(op, existing, true))
            }
            Op::Update {
                type_name,
                desired,
                backend_id,
                ..
            } => {
                let fields = lower(&desired.fields, &self.ids)?;
                let key = desired.key();
                let id = self
                    .id_of(op, backend_id.as_ref(), &key)
                    .await
                    .map_err(|failure| match failure {
                        Failure::Unbound(_) => failure,
                        Failure::Failed(err) => WriteError::Resolve {
                            of: type_name.to_string(),
                            source: Cause::new(err),
                        }
                        .into(),
                    })?
                    .ok_or_else(|| WriteError::NotFound {
                        type_name: type_name.clone(),
                        key: key.to_string(),
                    })?;
                let updated = self.writer.update(type_name, &id, &fields).await;
                updated.map_err(Failure::Failed)?;
                Ok(self.bind(op, id, false))
            }
            Op::Delete { .. } => Err(WriteError::DeleteInRetryLoop.into()),
        }
    }

    fn is_retryable(&self, err: &Self::Error) -> bool {
        match err {
            Failure::Unbound(_) => true,
            Failure::Failed(_) => false,
        }
    }

    fn batch_size(&self) -> usize {
        self.writer.batch_size()
    }

    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, Self::Error> {
        let Some(first) = ops.first() else {
            return Ok(Vec::new());
        };
        let type_name = first.type_name();
        let mixed = || WriteError::Batch("a batch holds creates or updates".to_string());
        let mut creates = Vec::new();
        let mut updates = Vec::new();
        for op in ops {
            match op {
                Op::Create { desired, .. } => creates.push(lower(&desired.fields, &self.ids)?),
                Op::Update {
                    desired,
                    backend_id,
                    ..
                } => updates.push((
                    self.known_id(op, backend_id.as_ref())?,
                    lower(&desired.fields, &self.ids)?,
                )),
                Op::Delete { .. } => return Err(mixed().into()),
            }
        }
        let ids = match (creates.is_empty(), updates.is_empty()) {
            (false, true) => {
                let created = self.writer.create_batch(type_name, &creates).await;
                let ids = created.map_err(Failure::Failed)?;
                if ids.len() != ops.len() {
                    return Err(WriteError::Batch(format!(
                        "{type_name}: created {} objects for {} creates",
                        ids.len(),
                        ops.len()
                    ))
                    .into());
                }
                ids
            }
            (true, false) => {
                let updated = self.writer.update_batch(type_name, &updates).await;
                updated.map_err(Failure::Failed)?;
                updates.into_iter().map(|(id, _)| id).collect()
            }
            (true, true) | (false, false) => return Err(mixed().into()),
        };
        Ok(ops
            .iter()
            .zip(ids)
            .map(|(op, id)| self.bind(op, id, false))
            .collect())
    }

    fn resume(&mut self, resumed: &[AppliedOp]) {
        for op in resumed {
            if let Some(id) = &op.backend_id {
                self.ids.insert(&op.type_name, op.uid, id.clone());
            }
        }
    }
}

/// a ref whose target no backend id is bound to.
#[derive(Debug, PartialEq, Eq)]
struct Unbound(Uid);

/// `fields` as the backend holds them: each ref as the backend id `ids` binds its
/// target to, or the first ref `ids` does not bind.
fn lower(fields: &Fields, ids: &Ids) -> Result<Fields<BackendId>, Unbound> {
    fields
        .iter()
        .map(|(field, value)| {
            let held = value.clone().try_map_refs(&mut |reference: Ref| {
                let id = ids
                    .get(&reference.target, &reference.id)
                    .ok_or(Unbound(reference.id))?;
                Ok(Value::Ref(Ref {
                    target: reference.target,
                    id: id.clone(),
                }))
            })?;
            Ok((field.clone(), held))
        })
        .collect()
}

/// the backend ids an apply writes refs with, per type and uid. state binds a uid per
/// type, and a retype leaves it bound under its old and its new type.
#[derive(Debug, Default)]
struct Ids(BTreeMap<TypeName, BTreeMap<Uid, BackendId>>);

impl Ids {
    /// the backend id `uid` is bound to under `type_name`, if known.
    fn get(&self, type_name: &TypeName, uid: &Uid) -> Option<&BackendId> {
        self.0.get(type_name).and_then(|ids| ids.get(uid))
    }

    /// bind `uid` to `id` under `type_name`.
    fn insert(&mut self, type_name: &TypeName, uid: Uid, id: BackendId) {
        self.0.entry(type_name.clone()).or_default().insert(uid, id);
    }

    /// drop the binding of `uid` under `type_name`.
    fn remove(&mut self, type_name: &TypeName, uid: &Uid) -> Option<BackendId> {
        self.0.get_mut(type_name).and_then(|ids| ids.remove(uid))
    }

    /// comma-joined uids the refs of `ops` point at that nothing binds under the ref's
    /// target type.
    fn missing_refs(&self, ops: &[Op]) -> String {
        let mut missing = BTreeSet::new();
        for op in ops {
            let (Op::Create { desired, .. } | Op::Update { desired, .. }) = op else {
                continue;
            };
            missing.extend(
                desired
                    .refs()
                    .filter(|reference| self.get(&reference.target, &reference.id).is_none())
                    .map(|reference| reference.id),
            );
        }
        missing
            .into_iter()
            .map(|uid| uid.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{Node, Type};
    use anyhow::{anyhow, Result};
    use serde_json::json;
    use std::sync::Arc;
    use tempfile::tempdir;

    fn fields<I>(pairs: Vec<(&str, Value<I>)>) -> Fields<I> {
        pairs
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }

    fn to(target: &str, uid: u128) -> Value {
        Value::Ref(Ref::new(target, Uid::from_u128(uid)))
    }

    fn held(target: &str, id: u64) -> Value<BackendId> {
        Value::Ref(Ref::new(target, BackendId::Int(id)))
    }

    /// a state binding each `(type, uid)` to a backend id.
    fn state_binding(bound: &[(&str, u128, u64)]) -> StateData {
        let mut data = StateData::default();
        for &(type_name, uid, id) in bound {
            data.mappings
                .entry(TypeName::new(type_name))
                .or_default()
                .insert(Uid::from_u128(uid), BackendId::Int(id));
        }
        data
    }

    fn ids(bound: &[(&str, u128, u64)]) -> Ids {
        Ids(state_binding(bound).mappings)
    }

    fn plain(fields: &Fields<BackendId>) -> serde_json::Value {
        let plain: BTreeMap<_, _> = fields
            .iter()
            .map(|(field, value)| (field.as_str(), value.to_json()))
            .collect();
        json!(plain)
    }

    // --- lower ---

    #[test]
    fn lowering_keeps_every_value_that_is_not_a_ref() {
        let authored = fields(vec![
            ("name", Value::str("FRA1")),
            ("count", Value::int(42)),
            ("gone", Value::Null),
            // a json value is sent as written, whatever it looks like.
            (
                "raw",
                Value::Json(json!({ "ref": Uid::from_u128(1).to_string() })),
            ),
        ]);
        let lowered = lower(&authored, &Ids::default()).unwrap();
        assert_eq!(
            plain(&lowered),
            json!({
                "name": "FRA1",
                "count": 42,
                "gone": null,
                "raw": { "ref": Uid::from_u128(1).to_string() },
            })
        );
    }

    #[test]
    fn lowering_names_each_ref_by_its_backend_id_at_any_depth() {
        let bound = ids(&[("t", 1, 10), ("t", 2, 20), ("t", 3, 7)]);
        let authored = fields(vec![
            ("one", to("t", 1)),
            ("many", Value::List(vec![to("t", 1), to("t", 2)])),
            (
                "nested",
                Value::List(vec![Value::Map(BTreeMap::from([(
                    "x".to_string(),
                    to("t", 3),
                )]))]),
            ),
        ]);
        assert_eq!(
            lower(&authored, &bound).unwrap(),
            fields(vec![
                ("one", held("t", 10)),
                ("many", Value::List(vec![held("t", 10), held("t", 20)])),
                (
                    "nested",
                    Value::List(vec![Value::Map(BTreeMap::from([(
                        "x".to_string(),
                        held("t", 7),
                    )]))]),
                ),
            ])
        );
    }

    #[test]
    fn a_ref_nothing_binds_is_unbound() {
        let err = lower(&fields(vec![("site", to("t", 99))]), &Ids::default()).unwrap_err();
        assert_eq!(err, Unbound(Uid::from_u128(99)));
    }

    #[test]
    fn ref_resolves_through_the_binding_of_its_target_type() {
        // a retype that has not deleted its old row leaves the uid bound under
        // both types, with the stale binding sorting after the live one.
        let bound = ids(&[("aa.site", 1, 4), ("zz.site", 1, 1)]);

        for (target, expected) in [("aa.site", 4), ("zz.site", 1)] {
            let out = lower(&fields(vec![("site", to(target, 1))]), &bound).unwrap();
            assert_eq!(out["site"], held(target, expected), "ref to {target}");
        }
    }

    // --- ids ---

    #[test]
    fn ids_bind_per_type() {
        let mut bound = ids(&[("a", 1, 4), ("b", 1, 9)]);
        let uid = Uid::from_u128(1);
        let (a, b, c) = (TypeName::new("a"), TypeName::new("b"), TypeName::new("c"));
        assert_eq!(bound.get(&a, &uid), Some(&BackendId::Int(4)));
        assert_eq!(bound.get(&c, &uid), None);
        assert_eq!(bound.remove(&a, &uid), Some(BackendId::Int(4)));
        assert_eq!(bound.get(&a, &uid), None);
        assert_eq!(bound.get(&b, &uid), Some(&BackendId::Int(9)));
        bound.insert(&c, uid, BackendId::String("uuid-1".to_string()));
        assert_eq!(
            bound.get(&c, &uid),
            Some(&BackendId::String("uuid-1".to_string()))
        );
    }

    #[test]
    fn missing_refs_names_refs_unbound_under_their_target() {
        let op = create(Node::new(
            Uid::from_u128(1),
            Arc::new(Type::new("dcim.interface", ["device"])),
            fields(vec![
                ("device", to("dcim.device", 2)),
                (
                    "tags",
                    Value::List(vec![to("extras.tag", 3), to("extras.tag", 4)]),
                ),
                ("peer", to("dcim.interface", 5)),
            ]),
        ));
        // 5 is bound, but under another type than the ref targets.
        let bound = ids(&[("extras.tag", 3, 1), ("dcim.site", 5, 9)]);
        assert_eq!(
            bound.missing_refs(&[op]),
            [2, 4, 5]
                .map(|uid| Uid::from_u128(uid).to_string())
                .join(", ")
        );
    }

    #[test]
    fn missing_refs_skips_deletes() {
        let op = Op::Delete {
            uid: Uid::from_u128(1),
            type_name: TypeName::new("dcim.interface"),
            key: Key(fields(vec![("device", to("dcim.device", 2))])),
            backend_id: None,
            refs: Default::default(),
        };
        assert_eq!(Ids::default().missing_refs(&[op]), "");
    }

    // --- the loop ---

    #[derive(Debug, Error)]
    #[error("the listing timed out")]
    struct ListingTimedOut;

    /// a writer that records each call, an object as the json a backend would be sent.
    #[derive(Default)]
    struct Recorder {
        calls: Vec<String>,
        next_id: u64,
        refuse_creates: bool,
        // a type whose creates fail outright
        down_for: Option<&'static str>,
        // what `find` answers, or an error when it is to fail
        found: Option<BackendId>,
        find_fails: bool,
        batch_size: usize,
    }

    #[async_trait]
    impl Writer for Recorder {
        type Error = anyhow::Error;

        async fn create(
            &mut self,
            type_name: &TypeName,
            fields: &Fields<BackendId>,
        ) -> Result<Created<anyhow::Error>> {
            self.calls
                .push(format!("create {type_name} {}", plain(fields)));
            if self.refuse_creates {
                return Ok(Created::Conflict(
                    anyhow!("name is taken").context("the backend refused the create"),
                ));
            }
            if self.down_for == Some(type_name.as_str()) {
                return Err(anyhow!("the backend went away"));
            }
            self.next_id += 1;
            Ok(Created::New(BackendId::Int(self.next_id)))
        }

        async fn update(
            &mut self,
            type_name: &TypeName,
            id: &BackendId,
            fields: &Fields<BackendId>,
        ) -> Result<()> {
            self.calls
                .push(format!("update {type_name} {id} {}", plain(fields)));
            Ok(())
        }

        async fn delete(&mut self, type_name: &TypeName, id: &BackendId) -> Result<()> {
            self.calls.push(format!("delete {type_name} {id}"));
            Ok(())
        }

        async fn find(
            &mut self,
            type_name: &TypeName,
            key: &Key<BackendId>,
        ) -> Result<Option<BackendId>> {
            self.calls.push(format!("find {type_name} {key}"));
            if self.find_fails {
                return Err(ListingTimedOut.into());
            }
            Ok(self.found.clone())
        }

        fn batch_size(&self) -> usize {
            self.batch_size.max(1)
        }

        async fn create_batch(
            &mut self,
            type_name: &TypeName,
            objects: &[Fields<BackendId>],
        ) -> Result<Vec<BackendId>> {
            let sent: Vec<_> = objects.iter().map(plain).collect();
            self.calls
                .push(format!("create_batch {type_name} {}", json!(sent)));
            Ok(objects
                .iter()
                .map(|_| {
                    self.next_id += 1;
                    BackendId::Int(self.next_id)
                })
                .collect())
        }

        async fn update_batch(
            &mut self,
            type_name: &TypeName,
            objects: &[(BackendId, Fields<BackendId>)],
        ) -> Result<()> {
            let ids: Vec<_> = objects.iter().map(|(id, _)| id.to_string()).collect();
            self.calls
                .push(format!("update_batch {type_name} {}", ids.join(",")));
            Ok(())
        }

        async fn delete_batch(&mut self, type_name: &TypeName, ids: &[BackendId]) -> Result<()> {
            let ids: Vec<_> = ids.iter().map(BackendId::to_string).collect();
            self.calls
                .push(format!("delete_batch {type_name} {}", ids.join(",")));
            Ok(())
        }
    }

    /// a `dcim.site` keyed on `name`.
    fn site(uid: u128, name: &str) -> Node {
        Node::new(
            Uid::from_u128(uid),
            Arc::new(Type::new("dcim.site", ["name"])),
            fields(vec![("name", Value::str(name))]),
        )
    }

    /// a `dcim.device` keyed on `site` and `name`.
    fn device(uid: u128, name: &str, site: u128) -> Node {
        Node::new(
            Uid::from_u128(uid),
            Arc::new(Type::new("dcim.device", ["site", "name"])),
            fields(vec![
                ("name", Value::str(name)),
                ("site", to("dcim.site", site)),
            ]),
        )
    }

    fn create(desired: Node) -> Op {
        Op::Create {
            uid: desired.uid,
            type_name: desired.type_name().clone(),
            desired,
        }
    }

    fn update(desired: Node, backend_id: Option<u64>) -> Op {
        Op::Update {
            uid: desired.uid,
            type_name: desired.type_name().clone(),
            desired,
            changes: vec![],
            backend_id: backend_id.map(BackendId::Int),
        }
    }

    fn delete(node: &Node, backend_id: Option<u64>) -> Op {
        Op::Delete {
            uid: node.uid,
            type_name: node.type_name().clone(),
            key: node.key(),
            backend_id: backend_id.map(BackendId::Int),
            refs: Default::default(),
        }
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    /// `ops` over `writer` with no journal, adopting by key.
    fn write<W: Writer>(
        state: &StateData,
        ops: &[Op],
        writer: &mut W,
    ) -> Result<ApplyReport, W::Error> {
        let journal = JournalStorageLocation::None;
        block_on(apply_with_journal(
            &journal, "test", ops, state, true, writer,
        ))
    }

    #[test]
    fn a_writer_gets_each_ref_as_the_backend_id_state_binds() {
        let state = state_binding(&[("dcim.site", 1, 7)]);
        let mut writer = Recorder::default();

        let report = write(&state, &[create(device(2, "leaf01", 1))], &mut writer).unwrap();

        assert_eq!(
            writer.calls,
            [r#"create dcim.device {"name":"leaf01","site":7}"#]
        );
        assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(1)));
        assert!(!report.applied[0].adopted);
    }

    #[test]
    fn a_ref_to_an_object_this_run_creates_waits_for_its_id() {
        // the device is planned first, so its first attempt has no id for the site.
        let mut writer = Recorder::default();

        write(
            &state_binding(&[]),
            &[create(device(2, "leaf01", 1)), create(site(1, "FRA1"))],
            &mut writer,
        )
        .unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"create dcim.site {"name":"FRA1"}"#,
                r#"create dcim.device {"name":"leaf01","site":1}"#,
            ]
        );
    }

    #[test]
    fn a_resumed_apply_writes_refs_into_what_the_interrupted_run_created() {
        let dir = tempdir().unwrap();
        let journal = JournalStorageLocation::File(dir.path().to_path_buf());
        let state = state_binding(&[]);
        let ops = [create(site(1, "FRA1")), create(device(2, "leaf01", 1))];
        let run = |writer: &mut Recorder| {
            block_on(apply_with_journal(
                &journal, "test", &ops, &state, true, writer,
            ))
        };

        // run 1 creates the site as 1, then dies on the device.
        let mut first = Recorder {
            down_for: Some("dcim.device"),
            ..Recorder::default()
        };
        run(&mut first).expect_err("the device fails");

        // run 2 starts cold and state was never saved, so the site's id comes
        // from the journal alone.
        let mut second = Recorder::default();
        let report = run(&mut second).unwrap();

        assert_eq!(
            second.calls,
            [r#"create dcim.device {"name":"leaf01","site":1}"#]
        );
        assert_eq!(
            report
                .resumed
                .iter()
                .map(|op| (op.uid, op.backend_id.clone()))
                .collect::<Vec<_>>(),
            [(Uid::from_u128(1), Some(BackendId::Int(1)))]
        );
        assert_eq!(report.previously_applied_count, Some(1));
    }

    #[test]
    fn a_journal_a_write_request_names_resumes_the_same_way() {
        let dir = tempdir().unwrap();
        let state = state_binding(&[]);
        let ops = [create(site(1, "FRA1")), create(device(2, "leaf01", 1))];
        let journal = JournalStorageLocation::File(dir.path().to_path_buf())
            .spec("test", &ops)
            .unwrap();
        let run = |writer: &mut Recorder| {
            block_on(apply_with_requested_journal(
                journal.as_ref(),
                &ops,
                &state,
                true,
                writer,
            ))
        };

        let mut first = Recorder {
            down_for: Some("dcim.device"),
            ..Recorder::default()
        };
        run(&mut first).expect_err("the device fails");
        let mut second = Recorder::default();
        let report = run(&mut second).unwrap();

        assert_eq!(
            second.calls,
            [r#"create dcim.device {"name":"leaf01","site":1}"#]
        );
        assert_eq!(report.previously_applied_count, Some(1));
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "the journal is finished"
        );
    }

    #[test]
    fn a_create_does_not_resolve_through_the_binding_it_replaces() {
        // state still binds the site's uid to the object the create replaces.
        let state = state_binding(&[("dcim.site", 1, 99)]);
        let mut writer = Recorder::default();

        write(
            &state,
            &[create(site(1, "FRA1")), create(device(2, "leaf01", 1))],
            &mut writer,
        )
        .unwrap();

        assert_eq!(
            writer.calls[1],
            r#"create dcim.device {"name":"leaf01","site":1}"#
        );
    }

    #[test]
    fn a_ref_nothing_ever_binds_fails_the_apply_naming_it() {
        let mut writer = Recorder::default();
        let ops = [
            create(device(2, "leaf01", 1)),
            delete(&site(3, "FRA3"), Some(3)),
        ];

        let err = write(&state_binding(&[]), &ops, &mut writer).unwrap_err();

        assert_eq!(
            err.to_string(),
            format!("unresolved references: {}", Uid::from_u128(1))
        );
        assert!(matches!(
            err.downcast_ref::<WriteError>(),
            Some(WriteError::UnresolvedReferences(_))
        ));
        assert!(
            writer.calls.is_empty(),
            "no delete either: {:?}",
            writer.calls
        );
    }

    #[test]
    fn a_refused_create_binds_the_object_holding_its_key() {
        let state = state_binding(&[("dcim.site", 1, 7)]);
        let mut writer = Recorder {
            refuse_creates: true,
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };

        let report = write(&state, &[create(device(2, "leaf01", 1))], &mut writer).unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"create dcim.device {"name":"leaf01","site":7}"#,
                r#"find dcim.device {"name":"leaf01","site":7}"#,
            ]
        );
        assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(40)));
        assert!(report.applied[0].adopted);
    }

    #[test]
    fn without_key_adoption_a_refused_create_fails_before_the_next_op() {
        let mut writer = Recorder {
            refuse_creates: true,
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };
        let ops = [create(site(1, "FRA1")), create(site(2, "FRA2"))];
        let (journal, state) = (JournalStorageLocation::None, state_binding(&[]));

        let err = block_on(apply_with_journal(
            &journal,
            "test",
            &ops,
            &state,
            false,
            &mut writer,
        ))
        .unwrap_err();

        assert!(
            matches!(
                err.downcast_ref::<RetryApplyError>(),
                Some(RetryApplyError::AdoptionRefused { .. })
            ),
            "{err:#}"
        );
        assert_eq!(
            err.to_string(),
            "create dcim.site {\"name\":\"FRA1\"} conflicts with an existing object of the \
             same key (backend id 40); the plan was made with --no-adopt, so apply does not \
             adopt it"
        );
        assert_eq!(
            writer.calls,
            [
                r#"create dcim.site {"name":"FRA1"}"#,
                r#"find dcim.site {"name":"FRA1"}"#,
            ]
        );
    }

    #[test]
    fn a_refused_create_no_object_explains_fails_with_the_refusal() {
        let mut writer = Recorder {
            refuse_creates: true,
            ..Default::default()
        };

        let err = write(&state_binding(&[]), &[create(site(1, "FRA1"))], &mut writer).unwrap_err();

        assert_eq!(
            format!("{err:#}"),
            "the backend refused the create: name is taken"
        );
    }

    #[test]
    fn a_lookup_that_fails_after_a_refused_create_reports_both() {
        let mut writer = Recorder {
            refuse_creates: true,
            find_fails: true,
            ..Default::default()
        };

        let err = write(&state_binding(&[]), &[create(site(1, "FRA1"))], &mut writer).unwrap_err();

        assert_eq!(
            format!("{err:#}"),
            "look up the existing dcim.site after its create failed: the backend refused \
             the create: name is taken: the listing timed out"
        );
        assert!(
            err.chain()
                .any(|cause| cause.downcast_ref::<ListingTimedOut>().is_some()),
            "the lookup's own error is in the chain"
        );
    }

    #[test]
    fn an_update_addresses_the_id_its_op_carries() {
        let state = state_binding(&[("dcim.site", 1, 7)]);
        let mut writer = Recorder::default();

        let report = write(&state, &[update(site(1, "FRA1"), Some(8))], &mut writer).unwrap();

        assert_eq!(writer.calls, [r#"update dcim.site 8 {"name":"FRA1"}"#]);
        assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(8)));
    }

    #[test]
    fn an_update_without_an_id_addresses_what_the_run_created() {
        // a ref deferred to break a cycle: the create, then an update of the same object.
        let mut writer = Recorder::default();

        write(
            &state_binding(&[]),
            &[create(site(1, "FRA1")), update(site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap();

        assert_eq!(writer.calls[1], r#"update dcim.site 1 {"name":"FRA1"}"#);
    }

    #[test]
    fn an_update_nothing_binds_finds_its_object_by_key() {
        let mut writer = Recorder {
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };

        write(
            &state_binding(&[]),
            &[update(site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"find dcim.site {"name":"FRA1"}"#,
                r#"update dcim.site 40 {"name":"FRA1"}"#,
            ]
        );
    }

    #[test]
    fn an_update_of_an_object_no_key_finds_fails() {
        let mut writer = Recorder::default();

        let err = write(
            &state_binding(&[]),
            &[update(site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap_err();

        assert_eq!(
            err.to_string(),
            r#"dcim.site not found for key {"name":"FRA1"}"#
        );
    }

    #[test]
    fn an_update_whose_lookup_fails_says_what_was_looked_up_and_keeps_the_error() {
        let mut writer = Recorder {
            find_fails: true,
            ..Default::default()
        };

        let err = write(
            &state_binding(&[]),
            &[update(site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap_err();

        assert_eq!(
            format!("{err:#}"),
            "resolve backend id for dcim.site: the listing timed out"
        );
        assert!(err
            .chain()
            .any(|cause| cause.downcast_ref::<ListingTimedOut>().is_some()));
    }

    #[test]
    fn an_update_whose_key_holds_an_unbound_ref_waits_for_it() {
        // the device's key names a site this run creates after it.
        let mut writer = Recorder {
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };

        write(
            &state_binding(&[]),
            &[
                update(device(2, "leaf01", 1), None),
                create(site(1, "FRA1")),
            ],
            &mut writer,
        )
        .unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"create dcim.site {"name":"FRA1"}"#,
                r#"find dcim.device {"name":"leaf01","site":1}"#,
                r#"update dcim.device 40 {"name":"leaf01","site":1}"#,
            ]
        );
    }

    #[test]
    fn a_delete_without_an_id_finds_its_object_by_key() {
        let state = state_binding(&[("dcim.site", 1, 7)]);
        let mut writer = Recorder {
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };

        let report = write(
            &state,
            &[delete(&device(2, "leaf01", 1), None)],
            &mut writer,
        )
        .unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"find dcim.device {"name":"leaf01","site":7}"#,
                "delete dcim.device 40",
            ]
        );
        assert_eq!(report.applied[0].backend_id, None);
    }

    #[test]
    fn a_delete_of_an_object_no_key_finds_is_done() {
        let mut writer = Recorder::default();

        let report = write(
            &state_binding(&[]),
            &[delete(&site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap();

        assert_eq!(writer.calls, [r#"find dcim.site {"name":"FRA1"}"#]);
        assert_eq!(report.applied.len(), 1);
    }

    #[test]
    fn a_delete_whose_lookup_fails_names_its_key_and_keeps_the_error() {
        let mut writer = Recorder {
            find_fails: true,
            ..Default::default()
        };

        let err = write(
            &state_binding(&[]),
            &[delete(&site(1, "FRA1"), None)],
            &mut writer,
        )
        .unwrap_err();

        assert_eq!(
            format!("{err:#}"),
            "resolve backend id for delete: {\"name\":\"FRA1\"}: the listing timed out"
        );
        assert!(err
            .chain()
            .any(|cause| cause.downcast_ref::<ListingTimedOut>().is_some()));
    }

    #[test]
    fn a_delete_whose_key_holds_an_unbound_ref_fails_naming_the_ref() {
        let mut writer = Recorder::default();

        let err = write(
            &state_binding(&[]),
            &[delete(&device(2, "leaf01", 1), None)],
            &mut writer,
        )
        .unwrap_err();

        assert!(
            format!("{err:#}").ends_with(&format!("missing referenced uid {}", Uid::from_u128(1))),
            "{err:#}"
        );
        assert!(err.chain().any(|cause| matches!(
            cause.downcast_ref::<AdapterApplyError>(),
            Some(AdapterApplyError::MissingRef { .. })
        )));
        assert!(writer.calls.is_empty(), "{:?}", writer.calls);
    }

    #[test]
    fn a_writer_with_a_batch_size_gets_runs_of_one_type_at_once() {
        let state = state_binding(&[("dcim.site", 3, 30), ("dcim.site", 4, 40)]);
        let mut writer = Recorder {
            batch_size: 10,
            ..Default::default()
        };
        let ops = [
            create(site(1, "FRA1")),
            create(site(2, "FRA2")),
            update(site(3, "FRA3"), Some(30)),
            update(site(4, "FRA4"), None),
            delete(&site(5, "FRA5"), Some(50)),
            delete(&site(6, "FRA6"), Some(60)),
        ];

        let report = write(&state, &ops, &mut writer).unwrap();

        assert_eq!(
            writer.calls,
            [
                r#"create_batch dcim.site [{"name":"FRA1"},{"name":"FRA2"}]"#,
                "update_batch dcim.site 30,40",
                "delete_batch dcim.site 50,60",
            ]
        );
        let ids: Vec<_> = report
            .applied
            .iter()
            .map(|op| op.backend_id.clone())
            .collect();
        assert_eq!(
            ids,
            [
                Some(BackendId::Int(1)),
                Some(BackendId::Int(2)),
                Some(BackendId::Int(30)),
                Some(BackendId::Int(40)),
                None,
                None,
            ]
        );
    }

    #[test]
    fn a_batch_holding_an_object_without_an_id_goes_one_at_a_time() {
        let mut writer = Recorder {
            batch_size: 10,
            found: Some(BackendId::Int(40)),
            ..Default::default()
        };
        let ops = [
            delete(&site(5, "FRA5"), Some(50)),
            delete(&site(6, "FRA6"), None),
        ];

        write(&state_binding(&[]), &ops, &mut writer).unwrap();

        assert_eq!(
            writer.calls,
            [
                "delete dcim.site 50",
                r#"find dcim.site {"name":"FRA6"}"#,
                "delete dcim.site 40",
            ]
        );
    }

    /// a writer whose error is not `anyhow`, and which takes no batches though it asks
    /// for them.
    #[derive(Default)]
    struct Plain {
        created: Vec<String>,
        // every update and delete, by the id it names
        changed: Vec<String>,
        refuses: Option<&'static str>,
    }

    #[derive(Debug, Error)]
    enum PlainError {
        #[error(transparent)]
        Retry(#[from] RetryApplyError),
        #[error(transparent)]
        Write(#[from] WriteError),
        #[error("the backend refused {0}")]
        Refused(String),
    }

    impl AsRef<dyn StdError + Send + Sync> for PlainError {
        fn as_ref(&self) -> &(dyn StdError + Send + Sync + 'static) {
            self
        }
    }

    #[async_trait]
    impl Writer for Plain {
        type Error = PlainError;

        async fn create(
            &mut self,
            type_name: &TypeName,
            _fields: &Fields<BackendId>,
        ) -> Result<Created<PlainError>, PlainError> {
            if self.refuses == Some(type_name.as_str()) {
                return Err(PlainError::Refused(type_name.to_string()));
            }
            self.created.push(type_name.to_string());
            Ok(Created::New(BackendId::Int(self.created.len() as u64)))
        }

        async fn update(
            &mut self,
            _type_name: &TypeName,
            id: &BackendId,
            _fields: &Fields<BackendId>,
        ) -> Result<(), PlainError> {
            self.changed.push(format!("update {id}"));
            Ok(())
        }

        async fn delete(
            &mut self,
            _type_name: &TypeName,
            id: &BackendId,
        ) -> Result<(), PlainError> {
            self.changed.push(format!("delete {id}"));
            Ok(())
        }

        async fn find(
            &mut self,
            _type_name: &TypeName,
            _key: &Key<BackendId>,
        ) -> Result<Option<BackendId>, PlainError> {
            Ok(None)
        }

        fn batch_size(&self) -> usize {
            10
        }
    }

    #[test]
    fn a_writer_with_an_error_type_of_its_own_gets_its_errors_back_and_the_loops() {
        let state = state_binding(&[]);

        // an unbound ref waits whatever the error type is.
        let mut writer = Plain::default();
        let ops = [create(device(2, "leaf01", 1)), create(site(1, "FRA1"))];
        write(&state, &ops, &mut writer).unwrap();
        assert_eq!(writer.created, ["dcim.site", "dcim.device"]);

        let mut writer = Plain {
            refuses: Some("dcim.site"),
            ..Default::default()
        };
        let err = write(&state, &[create(site(1, "FRA1"))], &mut writer).unwrap_err();
        assert!(matches!(err, PlainError::Refused(_)), "{err}");

        let mut writer = Plain::default();
        let err = write(&state, &[create(device(2, "leaf01", 1))], &mut writer).unwrap_err();
        assert!(
            matches!(err, PlainError::Write(WriteError::UnresolvedReferences(_))),
            "{err}"
        );
    }

    #[test]
    fn a_writer_asking_for_batches_it_does_not_take_gets_each_object_on_its_own() {
        let mut writer = Plain::default();
        let ops = [
            create(site(1, "FRA1")),
            create(site(2, "FRA2")),
            update(site(3, "FRA3"), Some(30)),
            update(site(4, "FRA4"), Some(40)),
            delete(&site(5, "FRA5"), Some(50)),
            delete(&site(6, "FRA6"), Some(60)),
        ];

        let report = write(&state_binding(&[]), &ops, &mut writer).unwrap();

        assert_eq!(writer.created, ["dcim.site", "dcim.site"]);
        assert_eq!(
            writer.changed,
            ["update 30", "update 40", "delete 50", "delete 60"]
        );
        assert_eq!(report.applied.len(), 6);
    }

    #[test]
    fn a_write_error_prints_the_error_behind_it_when_debugged() {
        let lookup: Box<dyn StdError + Send + Sync> = "the backend went away".into();
        let err = WriteError::Resolve {
            of: "dcim.site".to_string(),
            source: Cause::new(lookup),
        };
        assert!(
            format!("{err:?}").contains("the backend went away"),
            "{err:?}"
        );
    }
}
