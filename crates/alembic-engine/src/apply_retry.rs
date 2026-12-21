use crate::adapter_ops::{lower, Ids};
use alembic_adapter_sdk::apply_retry::{
    apply_non_delete_with_journal, is_missing_ref_error, JournalGuard, RetryApplyDriver,
    RetryApplyError, RetryApplyResult,
};
use alembic_adapter_sdk::{AppliedOp, ApplyReport, BackendId, Op};
use alembic_core::{Fields, Key, TypeName};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;

/// what a create answered.
#[derive(Debug)]
pub enum Created {
    /// the new object's backend id.
    New(BackendId),
    /// the backend refused the create in a way an object already holding the key would
    /// explain; holds the backend's error, for when no such object is found.
    Conflict(anyhow::Error),
}

/// the writes a backend performs for [`apply_journaled`]. every object arrives as the
/// backend holds it: a ref is the backend id of its target.
#[async_trait]
pub trait Writer: Send {
    async fn create(&mut self, type_name: &TypeName, fields: &Fields<BackendId>)
        -> Result<Created>;

    async fn update(
        &mut self,
        type_name: &TypeName,
        id: &BackendId,
        fields: &Fields<BackendId>,
    ) -> Result<()>;

    /// delete the object `id` names. one that is gone already is deleted.
    async fn delete(&mut self, type_name: &TypeName, id: &BackendId) -> Result<()>;

    /// the backend id of the object holding `key`, `None` when there is none. several
    /// objects holding it is an error: alembic never picks among them.
    async fn find(
        &mut self,
        type_name: &TypeName,
        key: &Key<BackendId>,
    ) -> Result<Option<BackendId>>;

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
    ) -> Result<Vec<BackendId>> {
        Err(anyhow!("{type_name} takes no batch of creates"))
    }

    /// update `objects`, all or nothing. called only by a writer raising `batch_size`.
    async fn update_batch(
        &mut self,
        type_name: &TypeName,
        _objects: &[(BackendId, Fields<BackendId>)],
    ) -> Result<()> {
        Err(anyhow!("{type_name} takes no batch of updates"))
    }

    /// delete `ids`, all or nothing. called only by a writer raising `batch_size`.
    async fn delete_batch(&mut self, type_name: &TypeName, _ids: &[BackendId]) -> Result<()> {
        Err(anyhow!("{type_name} takes no batch of deletes"))
    }
}

/// an internal adapter's whole apply: creates and updates through the journaled retry
/// loop, then the deletes in plan order. the loop keeps the backend id of every uid,
/// hands `writer` each object with its refs as those ids, binds a create the backend
/// refuses to the object already holding its key, and finds by key what has no id.
pub async fn apply_journaled<W: Writer>(
    state: &crate::StateStore,
    adapter_name: &str,
    ops: &[Op],
    writer: &mut W,
) -> Result<ApplyReport> {
    let mut ids = Ids::from_state(state);
    // a create's uid may still be bound to the object it replaces.
    for op in ops {
        if let Op::Create { uid, type_name, .. } = op {
            ids.remove(type_name.as_str(), uid);
        }
    }
    drive(state, adapter_name, ops, &mut WriteLoop { writer, ids }).await
}

/// [`apply_journaled`]'s driver: the id map, and each op as calls on the writer.
struct WriteLoop<'a, W> {
    writer: &'a mut W,
    ids: Ids,
}

impl<W: Writer> WriteLoop<'_, W> {
    /// the backend id an update or delete addresses: the op's own, the one this run or
    /// state bound, or the object holding `key`.
    async fn id_of(
        &mut self,
        op: &Op,
        backend_id: Option<&BackendId>,
        key: &Key,
    ) -> Result<Option<BackendId>> {
        let type_name = op.type_name();
        if let Some(id) = backend_id.or_else(|| self.ids.get(type_name.as_str(), &op.uid())) {
            return Ok(Some(id.clone()));
        }
        let key = Key(lower(&key.0, &self.ids)?);
        self.writer.find(type_name, &key).await
    }

    /// the backend id of an op in a batch, which is never looked up by key.
    fn known_id(&self, op: &Op, backend_id: Option<&BackendId>) -> Result<BackendId> {
        backend_id
            .or_else(|| self.ids.get(op.type_name().as_str(), &op.uid()))
            .cloned()
            .ok_or_else(|| anyhow!("{} has no known backend id", op.type_name()))
    }

    fn bind(&mut self, op: &Op, id: BackendId, adopted: bool) -> AppliedOp {
        self.ids
            .insert(op.type_name().as_str(), op.uid(), id.clone());
        AppliedOp {
            uid: op.uid(),
            type_name: op.type_name().clone(),
            backend_id: Some(id),
            adopted,
        }
    }
}

/// the report entry of a delete.
fn deleted(op: &Op) -> AppliedOp {
    AppliedOp {
        uid: op.uid(),
        type_name: op.type_name().clone(),
        backend_id: None,
        adopted: false,
    }
}

#[async_trait]
impl<W: Writer> RetryApplyDriver for WriteLoop<'_, W> {
    type Error = anyhow::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
        match op {
            Op::Create {
                type_name, desired, ..
            } => {
                let fields = lower(&desired.fields, &self.ids)?;
                let id = match self.writer.create(type_name, &fields).await? {
                    Created::New(id) => return Ok(self.bind(op, id, false)),
                    Created::Conflict(refusal) => {
                        let key = Key(lower(&desired.key().0, &self.ids)?);
                        match self.writer.find(type_name, &key).await {
                            Ok(Some(existing)) => existing,
                            Ok(None) => return Err(refusal),
                            // the lookup failing says more than the refusal it followed.
                            Err(lookup) => {
                                return Err(lookup.context(format!(
                                    "look up the existing {type_name} after its create failed: {refusal:#}"
                                )))
                            }
                        }
                    }
                };
                Ok(self.bind(op, id, true))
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
                    .with_context(|| format!("resolve backend id for {type_name}"))?
                    .ok_or_else(|| anyhow!("{type_name} not found for key {key}"))?;
                self.writer.update(type_name, &id, &fields).await?;
                Ok(self.bind(op, id, false))
            }
            Op::Delete { .. } => Err(anyhow!("a delete is not part of the retry loop")),
        }
    }

    fn is_retryable(&self, err: &anyhow::Error) -> bool {
        is_missing_ref_error(err.as_ref())
    }

    fn batch_size(&self) -> usize {
        self.writer.batch_size()
    }

    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
        let Some(first) = ops.first() else {
            return Ok(Vec::new());
        };
        let type_name = first.type_name();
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
                Op::Delete { .. } => return Err(anyhow!("a batch holds creates or updates")),
            }
        }
        let ids = match (creates.is_empty(), updates.is_empty()) {
            (false, true) => {
                let ids = self.writer.create_batch(type_name, &creates).await?;
                if ids.len() != ops.len() {
                    return Err(anyhow!(
                        "{type_name}: created {} objects for {} creates",
                        ids.len(),
                        ops.len()
                    ));
                }
                ids
            }
            (true, false) => {
                self.writer.update_batch(type_name, &updates).await?;
                updates.into_iter().map(|(id, _)| id).collect()
            }
            (true, true) | (false, false) => {
                return Err(anyhow!("a batch holds creates or updates"))
            }
        };
        Ok(ops
            .iter()
            .zip(ids)
            .map(|(op, id)| self.bind(op, id, false))
            .collect())
    }
}

#[async_trait]
impl<W: Writer> ApplyDriver for WriteLoop<'_, W> {
    fn record_applied(&mut self, applied: &[AppliedOp]) {
        for op in applied {
            if let Some(id) = &op.backend_id {
                self.ids.insert(op.type_name.as_str(), op.uid, id.clone());
            }
        }
    }

    fn missing_refs(&self, pending: &[Op]) -> String {
        self.ids.missing_refs(pending)
    }

    async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp> {
        let Op::Delete {
            type_name,
            key,
            backend_id,
            ..
        } = op
        else {
            return Err(anyhow!("expected a delete"));
        };
        let id = self
            .id_of(op, backend_id.as_ref(), key)
            .await
            .with_context(|| format!("resolve backend id for delete: {key}"))?;
        match id {
            Some(id) => self.writer.delete(type_name, &id).await?,
            // nothing holds the key, so there is nothing left to delete.
            None => tracing::warn!(type_name = %type_name, "delete target already gone"),
        }
        Ok(deleted(op))
    }

    fn delete_batch_size(&self) -> usize {
        self.writer.batch_size()
    }

    async fn apply_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
        let Some(first) = ops.first() else {
            return Ok(Vec::new());
        };
        let ids = ops
            .iter()
            .map(|op| match op {
                Op::Delete { backend_id, .. } => self.known_id(op, backend_id.as_ref()),
                Op::Create { .. } | Op::Update { .. } => Err(anyhow!("expected a delete")),
            })
            .collect::<Result<Vec<_>>>()?;
        self.writer.delete_batch(first.type_name(), &ids).await?;
        Ok(ops.iter().map(deleted).collect())
    }
}

/// what [`drive`] needs beyond the retry loop.
#[async_trait]
trait ApplyDriver: RetryApplyDriver {
    /// add applied ops to the id map. `drive` calls it with the ops a journal hands
    /// back, in place of `resume`, and with this run's before the deletes.
    fn record_applied(&mut self, applied: &[AppliedOp]);

    /// the uids `pending` references that the id map lacks, comma-joined.
    fn missing_refs(&self, pending: &[Op]) -> String;

    /// apply one `Op::Delete`. deletes run in plan order after every create and update,
    /// and are not journaled.
    async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp, Self::Error>;

    /// how many consecutive deletes of one type `apply_delete_batch` takes at once. 1, the
    /// default, applies every delete on its own.
    fn delete_batch_size(&self) -> usize {
        1
    }

    /// apply `ops`, consecutive deletes of one type, all or nothing: on an error none of
    /// them is deleted, and `drive` applies each on its own instead. the default
    /// applies them in turn, so a driver raising `delete_batch_size` overrides this too.
    async fn apply_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, Self::Error> {
        let mut applied = Vec::with_capacity(ops.len());
        for op in ops {
            applied.push(self.apply_delete(op).await?);
        }
        Ok(applied)
    }
}

/// the error that ends an apply when creates or updates reference uids that never resolved.
#[derive(Debug, thiserror::Error)]
#[error("unresolved references: {0}")]
pub struct UnresolvedReferences(pub String);

/// creates and updates through the journaled retry loop, then the deletes in plan
/// order. the journal is finished only after the deletes, so a failed delete leaves it
/// for a re-run to resume from.
async fn drive<D: ApplyDriver>(
    state: &crate::StateStore,
    adapter_name: &str,
    ops: &[Op],
    driver: &mut D,
) -> Result<ApplyReport, D::Error>
where
    D::Error: From<UnresolvedReferences>,
{
    let creates_updates: Vec<Op> = ops
        .iter()
        .filter(|op| !matches!(op, Op::Delete { .. }))
        .cloned()
        .collect();
    let (result, previously_applied_count, journal) = run_journaled(
        state,
        adapter_name,
        &creates_updates,
        driver,
        D::record_applied,
    )
    .await?;
    if !result.pending.is_empty() {
        return Err(UnresolvedReferences(driver.missing_refs(&result.pending)).into());
    }
    driver.record_applied(&result.applied);
    let mut applied = result.applied;
    let deletes: Vec<Op> = ops
        .iter()
        .filter(|op| matches!(op, Op::Delete { .. }))
        .cloned()
        .collect();
    apply_deletes(&deletes, driver, &mut applied).await?;
    journal.finish().await.map_err(RetryApplyError::from)?;
    Ok(ApplyReport {
        applied,
        resumed: result.resumed,
        previously_applied_count,
        ..Default::default()
    })
}

/// `deletes` in plan order: a run of one type goes to `apply_delete_batch` in chunks of
/// `delete_batch_size`, and a chunk the driver refuses, or answers for a different number
/// of deletes, goes again one delete at a time.
async fn apply_deletes<D: ApplyDriver>(
    deletes: &[Op],
    driver: &mut D,
    applied: &mut Vec<AppliedOp>,
) -> Result<(), D::Error> {
    let size = driver.delete_batch_size().max(1);
    for run in deletes.chunk_by(|a, b| a.type_name() == b.type_name()) {
        for batch in run.chunks(size) {
            if batch.len() > 1 {
                match driver.apply_delete_batch(batch).await {
                    Ok(deleted) if deleted.len() == batch.len() => {
                        applied.extend(deleted);
                        continue;
                    }
                    Ok(deleted) => tracing::warn!(
                        "apply: a batch of {} {} deletes answered for {}; deleting them one at a time",
                        batch.len(),
                        batch[0].type_name(),
                        deleted.len()
                    ),
                    Err(err) => {
                        let err: Box<dyn std::error::Error + Send + Sync> = err.into();
                        tracing::warn!(
                            "apply: a batch of {} {} deletes failed ({err}); deleting them one at a time",
                            batch.len(),
                            batch[0].type_name()
                        );
                    }
                }
            }
            for op in batch {
                applied.push(driver.apply_delete(op).await?);
            }
        }
    }
    Ok(())
}

/// journal-wiring shared by the internal apply-adapters: build the journal from `state`,
/// run the retry loop, and return the result, the resumed count (`None` when none) ready
/// for `ApplyReport::previously_applied_count`, and the journal to `finish` after the
/// caller's delete phase.
pub async fn apply_non_delete_journaled<D: RetryApplyDriver>(
    state: &crate::StateStore,
    adapter_name: &str,
    creates_updates: &[Op],
    driver: &mut D,
) -> Result<(RetryApplyResult, Option<usize>, JournalGuard<'static>), D::Error> {
    run_journaled(state, adapter_name, creates_updates, driver, D::resume).await
}

async fn run_journaled<D: RetryApplyDriver>(
    state: &crate::StateStore,
    adapter_name: &str,
    creates_updates: &[Op],
    driver: &mut D,
    resume: fn(&mut D, &[AppliedOp]),
) -> Result<(RetryApplyResult, Option<usize>, JournalGuard<'static>), D::Error> {
    // the journal name carries the backend instance, not just the adapter kind,
    // so two instances of one backend applied from one directory cannot resume
    // into each other's runs.
    let scope = state.journal_scope(adapter_name);
    let mut gate = AdoptionGate {
        driver,
        adopt_by_key: state.adopt_by_key(),
        resume,
    };
    apply_non_delete_with_journal(state.journal_storage(), &scope, creates_updates, &mut gate).await
}

/// adapters report a create that met a same-key object as `adopted`; whether the
/// binding stands is the plan's call, made here before the loop journals the op or
/// applies the next one, so nothing proceeds against a twin the plan did not adopt.
struct AdoptionGate<'a, D> {
    driver: &'a mut D,
    adopt_by_key: bool,
    // where the ops a journal hands back go: the driver's `resume`, or its
    // `record_applied` under `apply_journaled`
    resume: fn(&mut D, &[AppliedOp]),
}

impl<D: RetryApplyDriver> AdoptionGate<'_, D> {
    fn admit(&self, op: &Op, applied: AppliedOp) -> Result<AppliedOp, D::Error> {
        if !applied.adopted || self.adopt_by_key {
            return Ok(applied);
        }
        let key = match op {
            Op::Create { desired, .. } | Op::Update { desired, .. } => desired.key().to_string(),
            Op::Delete { key, .. } => key.to_string(),
        };
        Err(RetryApplyError::AdoptionRefused {
            type_name: applied.type_name,
            key,
            backend_id: applied.backend_id,
        }
        .into())
    }
}

#[async_trait]
impl<D: RetryApplyDriver> RetryApplyDriver for AdoptionGate<'_, D> {
    type Error = D::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp, D::Error> {
        let applied = self.driver.apply_non_delete(op).await?;
        self.admit(op, applied)
    }

    fn is_retryable(&self, err: &D::Error) -> bool {
        self.driver.is_retryable(err)
    }

    fn batch_size(&self) -> usize {
        self.driver.batch_size()
    }

    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, D::Error> {
        // no writer's batch adopts: a conflict fails the whole batch, and each op then
        // goes on its own through `apply_non_delete`, where it is admitted or refused.
        let applied = self.driver.apply_non_delete_batch(ops).await?;
        ops.iter()
            .zip(applied)
            .map(|(op, applied)| self.admit(op, applied))
            .collect()
    }

    fn resume(&mut self, resumed: &[AppliedOp]) {
        (self.resume)(self.driver, resumed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::apply_retry::{
        apply_non_delete_with_retries, describe_missing_refs, is_missing_ref_error, RetryApplyError,
    };
    use alembic_adapter_sdk::journal::Journal;
    use alembic_adapter_sdk::{AdapterApplyError, AppliedOp, ApplyReport, BackendId, StateData};
    use alembic_core::{Fields, Key, Node, Ref, Type, TypeName, Uid, Value};
    use anyhow::anyhow;
    use anyhow::Result;
    use async_trait::async_trait;
    use futures::executor::block_on;
    use rand::rng;
    use rand::seq::SliceRandom;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use tempfile::tempdir;

    // the resume notice is a single tracing callsite, and callsite interest is global: a
    // journaled run on another thread with no subscriber caches it as `never` and the
    // capturing test then sees nothing. serialize every journaled run.
    static JOURNAL_LOCK: Mutex<()> = Mutex::new(());

    fn journal_guard() -> std::sync::MutexGuard<'static, ()> {
        JOURNAL_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// a node of a type without key fields: the loop reads only uid and type.
    fn node(uid: Uid, type_name: &str, fields: Fields) -> Node {
        Node::new(
            uid,
            Arc::new(Type::new(type_name, Vec::<String>::new())),
            fields,
        )
    }

    fn to(target: &str, uid: Uid) -> Value {
        Value::Ref(Ref::new(target, uid))
    }

    #[test]
    fn is_missing_ref_error_matches_only_missing_ref() {
        let err = anyhow::Error::from(AdapterApplyError::MissingRef {
            uid: Uid::from_u128(1),
        });
        assert!(is_missing_ref_error(err.as_ref()));
        assert!(!is_missing_ref_error(anyhow!("some other error").as_ref()));
    }

    #[test]
    fn is_missing_ref_error_looks_behind_context() {
        let err = anyhow::Error::from(AdapterApplyError::MissingRef {
            uid: Uid::from_u128(1),
        })
        .context("applying test.item");
        assert!(is_missing_ref_error(err.as_ref()));
    }

    #[test]
    fn describe_missing_refs_reports_unresolved_nested_refs() {
        let present = Uid::from_u128(1);
        let missing = Uid::from_u128(2);

        let nested = Value::Map(BTreeMap::from([(
            "list".to_string(),
            Value::List(vec![to("test.item", missing)]),
        )]));
        let fields = Fields::from([
            ("resolved_ref".to_string(), to("test.item", present)),
            ("nested".to_string(), nested),
        ]);
        let op = Op::Create {
            uid: present,
            type_name: TypeName::new("test.item"),
            desired: node(present, "test.item", fields),
        };

        let mut resolved = BTreeMap::new();
        resolved.insert(present, BackendId::Int(1));

        let described = describe_missing_refs(&[op], &resolved);
        assert!(described.contains(&missing.to_string()));
        assert!(!described.contains(&present.to_string()));
    }

    #[test]
    fn describe_missing_refs_reports_unresolved_key_refs() {
        let present = Uid::from_u128(1);
        let missing = Uid::from_u128(3);
        let fields = Fields::from([("device".to_string(), to("test.item", missing))]);
        let op = Op::Create {
            uid: present,
            type_name: TypeName::new("test.item"),
            desired: Node::new(
                present,
                Arc::new(Type::new("test.item", ["device"])),
                fields,
            ),
        };
        let resolved: BTreeMap<Uid, BackendId> = BTreeMap::new();
        let described = describe_missing_refs(&[op], &resolved);
        assert!(described.contains(&missing.to_string()));
    }

    fn create_op(uid: Uid) -> Op {
        Op::Create {
            uid,
            type_name: TypeName::new("test.item"),
            desired: node(uid, "test.item", Fields::new()),
        }
    }

    #[derive(Clone, Copy)]
    enum Mode {
        RetryThenOk,
        AlwaysRetryUid(Uid),
        Fatal,
    }

    struct TestDriver {
        attempts: usize,
        mode: Mode,
    }

    #[async_trait]
    impl RetryApplyDriver for TestDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            self.attempts += 1;
            match self.mode {
                Mode::RetryThenOk if self.attempts == 1 => {
                    Err(anyhow!("missing referenced uid {}", op.uid()))
                }
                Mode::AlwaysRetryUid(uid) if op.uid() == uid => {
                    Err(anyhow!("missing referenced uid {uid}"))
                }
                Mode::Fatal => Err(anyhow!("boom")),
                Mode::AlwaysRetryUid(_) | Mode::RetryThenOk => Ok(AppliedOp {
                    uid: op.uid(),
                    type_name: op.type_name().clone(),
                    backend_id: Some(BackendId::Int(1)),
                    adopted: false,
                }),
            }
        }

        fn is_retryable(&self, err: &anyhow::Error) -> bool {
            err.to_string().contains("missing referenced uid")
        }
    }

    /// a driver whose error is not `anyhow`: the loop's own failures arrive through `From`.
    #[derive(Debug, thiserror::Error)]
    enum OwnDriverError {
        #[error(transparent)]
        Retry(#[from] RetryApplyError),
        #[error("backend refused {0}")]
        Refused(Uid),
    }

    struct OwnErrorDriver;

    #[async_trait]
    impl RetryApplyDriver for OwnErrorDriver {
        type Error = OwnDriverError;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp, OwnDriverError> {
            Err(OwnDriverError::Refused(op.uid()))
        }

        fn is_retryable(&self, _err: &OwnDriverError) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn a_drivers_own_error_is_returned_unchanged() {
        let uid = Uid::from_u128(1);
        let err = apply_non_delete_with_retries(&[create_op(uid)], None, &mut OwnErrorDriver)
            .await
            .unwrap_err();
        assert!(matches!(err, OwnDriverError::Refused(refused) if refused == uid));
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // the guard only serializes tests; each has its own runtime
    async fn a_loop_failure_converts_into_the_drivers_own_error() {
        let _guard = journal_guard();
        let done = create_op(Uid::from_u128(1));
        let dir = tempdir().unwrap();
        let mut journal =
            Journal::load_or_create_with_file(dir.path(), "test", std::slice::from_ref(&done))
                .await
                .unwrap();
        journal.mark_op_as_done(&done, None).await.unwrap();

        // the journal records an op this run was not given
        let err = block_on(apply_non_delete_with_retries(
            &[],
            Some(&mut journal),
            &mut OwnErrorDriver,
        ))
        .unwrap_err();
        assert!(matches!(
            err,
            OwnDriverError::Retry(RetryApplyError::UnplannedJournalOps)
        ));
    }

    #[tokio::test]
    async fn retries_then_applies() {
        let uid1 = Uid::from_u128(1);
        let uid2 = Uid::from_u128(2);
        let ops = vec![create_op(uid1), create_op(uid2)];
        let mut driver = TestDriver {
            attempts: 0,
            mode: Mode::RetryThenOk,
        };

        let (result, _) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.attempts, 3);
        assert_eq!(result.applied.len(), 2);
        assert!(result.pending.is_empty());
    }

    #[tokio::test]
    async fn ignores_delete_ops() {
        let uid = Uid::from_u128(1);
        let ops = vec![Op::Delete {
            uid,
            type_name: TypeName::new("test.item"),
            key: Key::default(),
            backend_id: None,
            refs: Default::default(),
        }];
        let mut driver = TestDriver {
            attempts: 0,
            mode: Mode::Fatal,
        };

        let (result, _) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.attempts, 0);
        assert!(result.pending.is_empty());
        assert!(result.applied.is_empty());
    }

    struct ErraticDriver {
        countdown_to_crash: u32,
        applied_ops: Vec<AppliedOp>,
    }

    #[async_trait]
    impl RetryApplyDriver for ErraticDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            self.countdown_to_crash -= 1;

            if self.countdown_to_crash == 0 {
                return Err(anyhow!("planned error"));
            }

            let applied_op = AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: None,
                adopted: false,
            };
            self.applied_ops.push(applied_op.clone());

            Ok(applied_op)
        }

        fn is_retryable(&self, _err: &anyhow::Error) -> bool {
            false
        }
    }
    #[test]
    fn erratic_driver_with_shuffled_ops() {
        let _guard = journal_guard();
        let mut ops = Vec::new();
        for i in 1..10 {
            ops.push(create_op(Uid::from_u128(i)));
        }

        let mut rng = rng();
        ops.shuffle(&mut rng);

        let mut driver = ErraticDriver {
            countdown_to_crash: 5,
            applied_ops: vec![],
        };
        let dir = tempdir().unwrap();
        let mut journal = block_on(Journal::load_or_create_with_file(
            dir.path(),
            "erratic_driver",
            &ops,
        ))
        .unwrap();

        block_on(apply_non_delete_with_retries(
            &ops,
            Some(&mut journal),
            &mut driver,
        ))
        .expect_err("should fail (on fifth op applied this run)");
        assert_eq!(driver.applied_ops.len(), 4);
        assert!(!journal.is_completed());

        ops.shuffle(&mut rng);

        // turn off crashing
        driver.countdown_to_crash = 99999;
        _ = block_on(apply_non_delete_with_retries(
            &ops,
            Some(&mut journal),
            &mut driver,
        ))
        .unwrap();

        let mut applied_uids = driver.applied_ops.iter().map(|a| a.uid).collect::<Vec<_>>();
        applied_uids.sort();
        let mut op_uids = ops.iter().map(|op| op.uid()).collect::<Vec<_>>();
        op_uids.sort();
        assert_eq!(applied_uids, op_uids,);
        assert!(journal.is_completed());
    }

    /// the apply the generic and infrahub adapters run, under the adapter name "test".
    async fn run_journaled_apply(
        state: &crate::StateStore,
        ops: &[Op],
        driver: &mut RefDriver,
    ) -> Result<ApplyReport> {
        drive(state, "test", ops, driver).await
    }

    /// creates that carry a `site` ref, which must already resolve or the op comes
    /// back as a retryable missing-ref: the plan shape resume exists for. as in the
    /// adapters, a create adds itself to `resolved` and an update leaves it alone.
    /// `calls` records every op applied or deleted, and every delete batch, in order.
    struct RefDriver {
        resolved: BTreeMap<Uid, BackendId>,
        next_id: u64,
        // fails this op, a delete included, and any delete batch holding it
        fatal_on: Option<Uid>,
        // dies without unwinding to the apply's exits, the way a sigkill does
        kill_on: Option<Uid>,
        seen_refs: Vec<(Uid, BackendId)>,
        calls: Vec<String>,
        delete_batch_size: usize,
        refuse_delete_batches: bool,
        // a delete batch answers for one op fewer than it was given
        short_delete_batches: bool,
    }

    impl RefDriver {
        fn new(fatal_on: Option<Uid>) -> Self {
            Self {
                resolved: BTreeMap::new(),
                next_id: 100,
                fatal_on,
                kill_on: None,
                seen_refs: Vec::new(),
                calls: Vec::new(),
                delete_batch_size: 1,
                refuse_delete_batches: false,
                short_delete_batches: false,
            }
        }
    }

    #[async_trait]
    impl RetryApplyDriver for RefDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            assert_ne!(self.kill_on, Some(op.uid()), "killed mid-apply");
            if self.fatal_on == Some(op.uid()) {
                return Err(anyhow!("planned error"));
            }
            if let Op::Create { desired, .. } = op {
                if let Some(referenced) = desired
                    .fields
                    .get("site")
                    .and_then(|value| value.as_ref())
                    .map(|reference| reference.id)
                {
                    let id = self
                        .resolved
                        .get(&referenced)
                        .ok_or(AdapterApplyError::MissingRef { uid: referenced })?;
                    self.seen_refs.push((op.uid(), id.clone()));
                }
            }
            let backend_id = match op {
                // the journaling adapters hand back the id of the object they updated
                Op::Update {
                    backend_id: Some(id),
                    ..
                } => id.clone(),
                _ => {
                    let id = BackendId::Int(self.next_id);
                    self.next_id += 1;
                    self.resolved.insert(op.uid(), id.clone());
                    id
                }
            };
            self.calls.push(format!("apply {}", op.uid()));
            Ok(AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: Some(backend_id),
                adopted: false,
            })
        }

        fn is_retryable(&self, err: &anyhow::Error) -> bool {
            is_missing_ref_error(err.as_ref())
        }
    }

    #[async_trait]
    impl ApplyDriver for RefDriver {
        fn record_applied(&mut self, applied: &[AppliedOp]) {
            for op in applied {
                if let Some(backend_id) = &op.backend_id {
                    self.resolved.insert(op.uid, backend_id.clone());
                }
            }
        }

        fn missing_refs(&self, pending: &[Op]) -> String {
            describe_missing_refs(pending, &self.resolved)
        }

        async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            if self.fatal_on == Some(op.uid()) {
                return Err(anyhow!("the backend refused the delete"));
            }
            self.calls.push(format!("delete {}", op.uid()));
            Ok(AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: None,
                adopted: false,
            })
        }

        fn delete_batch_size(&self) -> usize {
            self.delete_batch_size
        }

        async fn apply_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
            let uids: Vec<String> = ops.iter().map(|op| op.uid().to_string()).collect();
            self.calls.push(format!("delete batch {}", uids.join(",")));
            if self.refuse_delete_batches || ops.iter().any(|op| self.fatal_on == Some(op.uid())) {
                return Err(anyhow!("the backend refused the batch"));
            }
            let mut deleted: Vec<AppliedOp> = ops
                .iter()
                .map(|op| AppliedOp {
                    uid: op.uid(),
                    type_name: op.type_name().clone(),
                    backend_id: None,
                    adopted: false,
                })
                .collect();
            if self.short_delete_batches {
                deleted.pop();
            }
            Ok(deleted)
        }
    }

    fn update_op(uid: Uid, backend_id: u64) -> Op {
        Op::Update {
            uid,
            type_name: TypeName::new("test.item"),
            desired: node(uid, "test.item", Fields::new()),
            changes: vec![],
            backend_id: Some(BackendId::Int(backend_id)),
        }
    }

    fn create_op_referencing(uid: Uid, site: Uid) -> Op {
        let fields = Fields::from([("site".to_string(), to("test.item", site))]);
        Op::Create {
            uid,
            type_name: TypeName::new("test.item"),
            desired: node(uid, "test.item", fields),
        }
    }

    #[test]
    fn a_resumed_run_resolves_refs_into_what_the_interrupted_run_created() {
        let _guard = journal_guard();
        let site = Uid::from_u128(1);
        let device = Uid::from_u128(2);
        let ops = vec![create_op(site), create_op_referencing(device, site)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        // run 1 creates the site, then dies on the device that references it.
        let mut first = RefDriver::new(Some(device));
        block_on(run_journaled_apply(&state, &ops, &mut first))
            .expect_err("should fail on the device");
        assert_eq!(first.resolved.get(&site), Some(&BackendId::Int(100)));

        // run 2 starts cold: nothing in memory, and run 1 never reached a state save,
        // so the device's ref resolves only if the journal handed the site's id back.
        let mut second = RefDriver::new(None);
        let report = block_on(run_journaled_apply(&state, &ops, &mut second)).unwrap();
        assert_eq!(second.seen_refs, vec![(device, BackendId::Int(100))]);
        assert_eq!(
            report.applied.iter().map(|a| a.uid).collect::<Vec<_>>(),
            vec![device],
            "`applied` stays this run's ops"
        );
        assert_eq!(
            report
                .resumed
                .iter()
                .map(|a| (a.uid, a.backend_id.clone()))
                .collect::<Vec<_>>(),
            vec![(site, Some(BackendId::Int(100)))],
            "the interrupted run's op comes back with the id it created"
        );
        assert_eq!(report.previously_applied_count, Some(1));
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // the guard only serializes tests; each has its own runtime
    async fn a_postgres_journal_resumes_a_failed_run_when_configured() {
        let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
            return;
        };
        let _guard = journal_guard();
        let site = Uid::from_u128(1);
        let device = Uid::from_u128(2);
        let ops = vec![create_op(site), create_op_referencing(device, site)];
        let state = crate::StateStore::new(None, StateData::default())
            .with_postgres_backed_journal(
                url,
                format!("alembic-test-{}", uuid::Uuid::new_v4()),
                crate::PostgresTlsMode::Disable,
            );

        let mut first = RefDriver::new(Some(device));
        run_journaled_apply(&state, &ops, &mut first)
            .await
            .expect_err("should fail on the device");

        let mut second = RefDriver::new(None);
        let report = run_journaled_apply(&state, &ops, &mut second)
            .await
            .unwrap();
        assert_eq!(second.seen_refs, vec![(device, BackendId::Int(100))]);
        assert_eq!(report.previously_applied_count, Some(1));

        // finish removed the rows, so a third run starts over
        let mut third = RefDriver::new(None);
        let report = run_journaled_apply(&state, &ops, &mut third).await.unwrap();
        assert_eq!(report.previously_applied_count, None);
    }

    #[test]
    fn a_run_killed_mid_apply_resumes_from_what_it_had_applied() {
        let _guard = journal_guard();
        // #46's headline, and the case an error-only resume never covered: the run
        // dies instead of returning, so neither exit of the retry loop runs. the ops
        // it applied are on disk anyway, because marking one is what writes it.
        let site = Uid::from_u128(1);
        let device = Uid::from_u128(2);
        let ops = vec![create_op(site), create_op_referencing(device, site)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = crate::Journal::stable_file_name(dir.path(), "test", &ops);

        let mut first = RefDriver::new(None);
        first.kill_on = Some(device);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(run_journaled_apply(&state, &ops, &mut first))
        }));
        assert!(outcome.is_err(), "the run must have died on the device");
        assert!(journal_path.exists());

        let mut second = RefDriver::new(None);
        let report = block_on(run_journaled_apply(&state, &ops, &mut second)).unwrap();
        assert_eq!(
            second.seen_refs,
            vec![(device, BackendId::Int(100))],
            "the device resolves its ref into the site the killed run created"
        );
        assert_eq!(
            report.applied.iter().map(|a| a.uid).collect::<Vec<_>>(),
            vec![device],
            "the site is not created a second time"
        );
        assert_eq!(report.previously_applied_count, Some(1));
        assert!(!journal_path.exists());
    }

    #[test]
    fn a_resumed_run_resolves_refs_into_what_the_interrupted_run_updated() {
        let _guard = journal_guard();
        // same shape as the create case: nothing about the journal is per op kind, and
        // an update's id is the one thing a ref into an existing object can resolve to.
        let site = Uid::from_u128(1);
        let device = Uid::from_u128(2);
        let ops = vec![update_op(site, 55), create_op_referencing(device, site)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let mut first = RefDriver::new(Some(device));
        block_on(run_journaled_apply(&state, &ops, &mut first))
            .expect_err("should fail on the device");

        let mut second = RefDriver::new(None);
        let report = block_on(run_journaled_apply(&state, &ops, &mut second)).unwrap();
        assert_eq!(
            second.seen_refs,
            vec![(device, BackendId::Int(55))],
            "the device resolves its ref into the object run 1 updated"
        );
        assert_eq!(
            report
                .resumed
                .iter()
                .map(|a| (a.uid, a.backend_id.clone()))
                .collect::<Vec<_>>(),
            vec![(site, Some(BackendId::Int(55)))],
            "an update's id is journaled and recovered like a create's"
        );
    }

    #[test]
    fn journaled_apply_via_state_store_resumes_and_reports() {
        let _guard = journal_guard();
        let uid1 = Uid::from_u128(1);
        let uid2 = Uid::from_u128(2);
        let uid3 = Uid::from_u128(3);
        let ops = vec![create_op(uid1), create_op(uid2), create_op(uid3)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops);

        // first run crashes after applying the first op; the journal persists progress.
        {
            let mut driver = RefDriver::new(Some(uid2));
            block_on(run_journaled_apply(&state, &ops, &mut driver))
                .expect_err("should crash on the second op");
            assert_eq!(driver.calls, [format!("apply {uid1}")]);
            assert!(journal_path.exists());
        }

        // second run resumes: only the remaining ops apply, the report notes the
        // resumed count, and the completed journal is cleaned up.
        {
            let mut driver = RefDriver::new(None);
            let report = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();
            assert_eq!(
                driver.calls,
                [format!("apply {uid2}"), format!("apply {uid3}")]
            );
            assert_eq!(report.applied.len(), 2);
            assert_eq!(report.previously_applied_count, Some(1));
            assert!(!journal_path.exists());
        }
    }

    #[test]
    fn fatal_error_reports_the_journal_and_that_a_re_run_resumes() {
        let _guard = journal_guard();
        let ops = vec![
            create_op(Uid::from_u128(1)),
            create_op(Uid::from_u128(2)),
            create_op(Uid::from_u128(3)),
        ];
        let dir = tempdir().unwrap();
        let journal_path = Journal::stable_file_name(dir.path(), "notice", &ops);

        let (err, logged) = crate::test_log::capture(|| {
            let mut driver = ErraticDriver {
                countdown_to_crash: 2,
                applied_ops: vec![],
            };
            let mut journal = block_on(Journal::load_or_create_with_file(
                dir.path(),
                "notice",
                &ops,
            ))
            .unwrap();
            block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .expect_err("should fail on the second op")
        });

        // the error says it, typed so a caller can tell a resumable apply apart, and
        // the op's own failure stays underneath
        assert!(matches!(
            err.downcast_ref::<RetryApplyError>(),
            Some(RetryApplyError::Interrupted {
                applied: 1,
                total: 3,
                ..
            })
        ));
        let message = format!("{err:#}");
        assert!(
            message.contains("apply stopped after 1 of 3 create/update operations"),
            "got: {message}"
        );
        assert!(
            message.contains(&journal_path.display().to_string()),
            "the message names the journal file, got: {message}"
        );
        assert!(message.contains("resumes from there"), "got: {message}");
        assert!(
            message.contains("planned error"),
            "the cause stays: {message}"
        );
        assert!(!logged.contains("apply stopped"), "said once: {logged}");
    }

    #[test]
    fn stuck_with_no_progress_reports_the_journal_too() {
        let _guard = journal_guard();
        // the retry loop exits without an error here, but the adapters turn leftover
        // pending ops into one, so the user is in the same failed-apply spot.
        let stuck = Uid::from_u128(2);
        let ops = vec![create_op(Uid::from_u128(1)), create_op(stuck)];
        let dir = tempdir().unwrap();

        let (result, logged) = crate::test_log::capture(|| {
            let mut driver = TestDriver {
                attempts: 0,
                mode: Mode::AlwaysRetryUid(stuck),
            };
            let mut journal =
                block_on(Journal::load_or_create_with_file(dir.path(), "stuck", &ops)).unwrap();
            let (result, _) = block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .unwrap();
            result
        });

        assert_eq!(result.pending.len(), 1);
        assert!(
            logged.contains("apply stopped after 1 of 2 create/update operations"),
            "got: {logged}"
        );
    }

    #[test]
    fn a_failure_before_any_op_applied_says_nothing_about_the_journal() {
        let _guard = journal_guard();
        // an unreachable backend fails on the first op: there is no progress to describe.
        let ops = vec![create_op(Uid::from_u128(1)), create_op(Uid::from_u128(2))];
        let dir = tempdir().unwrap();

        let logged = crate::test_log::capture(|| {
            let mut driver = TestDriver {
                attempts: 0,
                mode: Mode::Fatal,
            };
            let mut journal =
                block_on(Journal::load_or_create_with_file(dir.path(), "cold", &ops)).unwrap();
            block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .expect_err("should fail on the first op");
        })
        .1;

        assert!(!logged.contains("apply stopped"), "got: {logged}");
    }

    #[tokio::test]
    async fn a_successful_apply_says_nothing_about_the_journal() {
        let _guard = journal_guard();
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();

        let logged = crate::test_log::capture(|| {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            let mut journal =
                block_on(Journal::load_or_create_with_file(dir.path(), "clean", &ops)).unwrap();
            let (_, journal) = block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .unwrap();
            block_on(journal.finish()).unwrap();
        })
        .1;

        assert!(!logged.contains("apply stopped"), "got: {logged}");
    }

    #[test]
    fn a_successful_journaled_apply_says_nothing_about_the_journal() {
        let _guard = journal_guard();
        // the same rule through the other entry point: the borrow guard covers the engine's
        // local journal only, so on the success path the owned one is all that may speak.
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let logged = crate::test_log::capture(|| {
            let mut driver = RefDriver::new(None);
            block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();
        })
        .1;

        assert!(!logged.contains("apply stopped"), "got: {logged}");
    }

    #[test]
    fn the_journal_outlives_a_completed_create_update_phase() {
        let _guard = journal_guard();
        // the deletes still have to run, and they are not journaled: unlinking the file
        // as the last create landed is what left a delete-phase crash with no record.
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops);

        let mut driver = ErraticDriver {
            countdown_to_crash: 99999,
            applied_ops: vec![],
        };
        let (result, _, journal) = block_on(apply_non_delete_journaled(
            &state,
            "test",
            &ops,
            &mut driver,
        ))
        .unwrap();

        assert_eq!(result.applied.len(), 1);
        assert!(journal_path.exists(), "the retry loop must not unlink it");
        block_on(journal.finish()).unwrap();
        assert!(!journal_path.exists(), "finish is what unlinks it");
    }

    #[test]
    fn a_delete_phase_that_never_finished_leaves_the_journal_and_says_so() {
        let _guard = journal_guard();
        let gone = Uid::from_u128(3);
        let ops = vec![
            create_op(Uid::from_u128(1)),
            create_op(Uid::from_u128(2)),
            delete_op(gone, 3),
        ];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops[..2]);

        let logged = crate::test_log::capture(|| {
            let mut driver = RefDriver::new(Some(gone));
            block_on(run_journaled_apply(&state, &ops, &mut driver))
                .expect_err("the delete phase fails");
        })
        .1;

        assert!(journal_path.exists(), "a re-run has to find it");
        assert!(
            logged.contains("apply stopped during the delete phase"),
            "got: {logged}"
        );
        assert!(
            logged.contains(&journal_path.display().to_string()),
            "the message names the journal file, got: {logged}"
        );
        assert!(logged.contains("re-issues the deletes"), "got: {logged}");
    }

    #[test]
    fn an_unfinished_create_update_phase_is_not_reported_twice() {
        let _guard = journal_guard();
        // the retry loop reports this case itself, and the journal reaches the guard
        // dropped rather than finished, so the notice must not come out twice.
        let ops = vec![
            create_op(Uid::from_u128(1)),
            create_op_referencing(Uid::from_u128(2), Uid::from_u128(3)),
        ];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let logged = crate::test_log::capture(|| {
            let mut driver = RefDriver::new(None);
            block_on(run_journaled_apply(&state, &ops, &mut driver))
                .expect_err("leftover pending ops end the apply");
        })
        .1;

        assert_eq!(logged.matches("apply stopped").count(), 1, "got: {logged}");
        assert!(!logged.contains("delete phase"), "got: {logged}");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)] // the guard only serializes tests; each has its own runtime
    async fn an_external_caller_driving_the_retry_loop_leaves_nothing_to_resume() {
        let _guard = journal_guard();
        // the sdk surface an out-of-tree adapter builds against: its own journal, no
        // `apply_non_delete_journaled`. the file is this caller's to clean up too.
        let ops = vec![create_op(Uid::from_u128(1)), create_op(Uid::from_u128(2))];
        let dir = tempdir().unwrap();
        let journal_path = Journal::stable_file_name(dir.path(), "external", &ops);

        {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            let mut journal = Journal::load_or_create_with_file(dir.path(), "external", &ops)
                .await
                .unwrap();
            block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .unwrap()
            .1
            .finish()
            .await
            .unwrap();
        }
        assert!(
            !journal_path.exists(),
            "an apply through with its deletes leaves nothing to resume"
        );

        // the same plan again: it has to be applied, not resumed off a run that finished.
        let mut driver = ErraticDriver {
            countdown_to_crash: 99999,
            applied_ops: vec![],
        };
        let mut journal = Journal::load_or_create_with_file(dir.path(), "external", &ops)
            .await
            .unwrap();
        let (result, _) = block_on(apply_non_delete_with_retries(
            &ops,
            Some(&mut journal),
            &mut driver,
        ))
        .unwrap();

        assert_eq!(
            driver.applied_ops.len(),
            2,
            "the backend is written to again"
        );
        assert!(result.resumed.is_empty(), "nothing was resumed");
    }

    #[test]
    fn a_retry_loop_journal_dropped_without_finish_stays_for_the_re_run() {
        let _guard = journal_guard();
        // the same caller, its deletes not through: one rule, so the notice and the file
        // left behind are the ones `apply_non_delete_journaled` gives its own adapters.
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();
        let journal_path = Journal::stable_file_name(dir.path(), "external", &ops);

        let logged = crate::test_log::capture(|| {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            let mut journal = block_on(Journal::load_or_create_with_file(
                dir.path(),
                "external",
                &ops,
            ))
            .unwrap();
            drop(
                block_on(apply_non_delete_with_retries(
                    &ops,
                    Some(&mut journal),
                    &mut driver,
                ))
                .unwrap(),
            );
        })
        .1;

        assert!(journal_path.exists(), "a re-run has to find it");
        assert!(
            logged.contains("apply stopped during the delete phase"),
            "got: {logged}"
        );
    }

    #[tokio::test]
    async fn journaled_apply_without_journal_dir_reports_no_resume() {
        let ops = vec![create_op(Uid::from_u128(1))];
        let state = crate::StateStore::new(None, StateData::default());
        let mut driver = RefDriver::new(None);
        let report = run_journaled_apply(&state, &ops, &mut driver)
            .await
            .unwrap();
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.previously_applied_count, None);
    }

    /// reports op 1 as a create that met a same-key object, and records each op.
    struct TwinDriver {
        calls: Vec<u128>,
    }

    #[async_trait]
    impl RetryApplyDriver for TwinDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            self.calls.push(op.uid().as_u128());
            Ok(AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: Some(BackendId::Int(7)),
                adopted: op.uid().as_u128() == 1,
            })
        }

        fn is_retryable(&self, _err: &anyhow::Error) -> bool {
            false
        }
    }

    #[test]
    fn a_plan_without_key_adoption_refuses_an_adopted_create_before_the_next_op() {
        let ops = vec![create_of(1, "a"), create_of(2, "b")];
        let mut state = crate::StateStore::new(None, StateData::default());
        state.set_adopt_by_key(false);
        let mut driver = TwinDriver { calls: vec![] };
        let err = block_on(apply_non_delete_journaled(
            &state,
            "test",
            &ops,
            &mut driver,
        ))
        .unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<RetryApplyError>(),
                Some(RetryApplyError::AdoptionRefused { .. })
            ),
            "{err:#}"
        );
        assert_eq!(driver.calls, vec![1]);
    }

    #[test]
    fn a_plan_with_key_adoption_keeps_an_adopted_create() {
        let ops = vec![create_of(1, "a"), create_of(2, "b")];
        let state = crate::StateStore::new(None, StateData::default());
        let mut driver = TwinDriver { calls: vec![] };
        let (result, _, journal) = block_on(apply_non_delete_journaled(
            &state,
            "test",
            &ops,
            &mut driver,
        ))
        .unwrap();
        block_on(journal.finish()).unwrap();
        assert_eq!(driver.calls, vec![1, 2]);
        assert!(result.applied[0].adopted);
        assert!(!result.applied[1].adopted);
    }

    fn create_of(uid: u128, type_name: &str) -> Op {
        let uid = Uid::from_u128(uid);
        Op::Create {
            uid,
            type_name: TypeName::new(type_name),
            desired: node(uid, type_name, Fields::new()),
        }
    }

    /// records each call: `batch:<uids>` or `op:<uid>`.
    struct BatchDriver {
        size: usize,
        refuse_batches: bool,
        calls: Vec<String>,
    }

    impl BatchDriver {
        fn applied(op: &Op) -> AppliedOp {
            AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: Some(BackendId::Int(op.uid().as_u128() as u64)),
                adopted: false,
            }
        }
    }

    #[async_trait]
    impl RetryApplyDriver for BatchDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            self.calls.push(format!("op:{}", op.uid().as_u128()));
            Ok(Self::applied(op))
        }

        fn is_retryable(&self, _err: &anyhow::Error) -> bool {
            false
        }

        fn batch_size(&self) -> usize {
            self.size
        }

        async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
            let uids: Vec<String> = ops
                .iter()
                .map(|op| op.uid().as_u128().to_string())
                .collect();
            self.calls.push(format!("batch:{}", uids.join(",")));
            if self.refuse_batches {
                return Err(anyhow!("batch refused"));
            }
            Ok(ops.iter().map(Self::applied).collect())
        }
    }

    #[test]
    fn runs_of_one_type_and_kind_go_in_batches_and_are_journaled() {
        let _guard = journal_guard();
        let ops = vec![
            create_of(1, "a"),
            create_of(2, "a"),
            create_of(3, "a"),
            create_of(4, "b"),
            create_of(5, "a"),
            create_of(6, "a"),
        ];
        let dir = tempdir().unwrap();
        let mut journal = block_on(Journal::load_or_create_with_file(
            dir.path(),
            "batches",
            &ops,
        ))
        .unwrap();
        let mut driver = BatchDriver {
            size: 2,
            refuse_batches: false,
            calls: vec![],
        };

        let (result, _) = block_on(apply_non_delete_with_retries(
            &ops,
            Some(&mut journal),
            &mut driver,
        ))
        .unwrap();

        assert_eq!(
            driver.calls,
            ["batch:1,2", "op:3", "op:4", "batch:5,6"],
            "plan order holds: a run longer than the batch size splits, and a run of one goes on its own"
        );
        assert_eq!(result.applied.len(), 6);
        assert_eq!(journal.done_ops_count(), 6);
    }

    #[test]
    fn a_failed_batch_applies_each_of_its_ops_on_its_own() {
        let _guard = journal_guard();
        let ops = vec![create_of(1, "a"), create_of(2, "a")];
        let mut driver = BatchDriver {
            size: 10,
            refuse_batches: true,
            calls: vec![],
        };

        let (result, _) = block_on(apply_non_delete_with_retries(&ops, None, &mut driver)).unwrap();

        assert_eq!(driver.calls, ["batch:1,2", "op:1", "op:2"]);
        assert_eq!(result.applied.len(), 2);
    }

    #[test]
    fn a_create_and_an_update_of_one_type_are_not_batched_together() {
        let _guard = journal_guard();
        let uid = Uid::from_u128(2);
        let update = Op::Update {
            uid,
            type_name: TypeName::new("a"),
            desired: node(uid, "a", Fields::new()),
            changes: vec![],
            backend_id: None,
        };
        let ops = vec![create_of(1, "a"), update];
        let mut driver = BatchDriver {
            size: 10,
            refuse_batches: false,
            calls: vec![],
        };

        // no journal was given, so the guard holds none to finish.
        let (_, _journal) =
            block_on(apply_non_delete_with_retries(&ops, None, &mut driver)).unwrap();

        assert_eq!(driver.calls, ["op:1", "op:2"]);
    }

    fn delete_op(uid: Uid, backend_id: u64) -> Op {
        Op::Delete {
            uid,
            type_name: TypeName::new("test.item"),
            key: Key::default(),
            backend_id: Some(BackendId::Int(backend_id)),
            refs: Default::default(),
        }
    }

    #[test]
    fn the_deletes_run_after_the_creates_and_updates_in_plan_order() {
        let _guard = journal_guard();
        let (gone, created, also_gone, updated) = (
            Uid::from_u128(1),
            Uid::from_u128(2),
            Uid::from_u128(3),
            Uid::from_u128(4),
        );
        let ops = vec![
            delete_op(gone, 1),
            create_op(created),
            delete_op(also_gone, 3),
            update_op(updated, 7),
        ];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let mut driver = RefDriver::new(None);
        let report = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();

        assert_eq!(
            driver.calls,
            [
                format!("apply {created}"),
                format!("apply {updated}"),
                format!("delete {gone}"),
                format!("delete {also_gone}"),
            ]
        );
        assert_eq!(
            report.applied.iter().map(|op| op.uid).collect::<Vec<_>>(),
            [created, updated, gone, also_gone]
        );
        assert_eq!(
            driver.resolved.get(&updated),
            Some(&BackendId::Int(7)),
            "what the run applied is recorded in the map, updates included"
        );
    }

    #[test]
    fn references_that_never_resolve_fail_the_apply_before_any_delete() {
        let _guard = journal_guard();
        let (ghost, device, gone) = (Uid::from_u128(1), Uid::from_u128(2), Uid::from_u128(3));
        let ops = vec![create_op_referencing(device, ghost), delete_op(gone, 3)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let mut driver = RefDriver::new(None);
        let err = block_on(run_journaled_apply(&state, &ops, &mut driver))
            .expect_err("the device's site never resolves");

        assert_eq!(err.to_string(), format!("unresolved references: {ghost}"));
        assert!(err.downcast_ref::<UnresolvedReferences>().is_some());
        assert!(driver.calls.is_empty(), "got: {:?}", driver.calls);
    }

    fn delete_of(uid: u128, type_name: &str) -> Op {
        Op::Delete {
            uid: Uid::from_u128(uid),
            type_name: TypeName::new(type_name),
            key: Key::default(),
            backend_id: Some(BackendId::Int(uid as u64)),
            refs: Default::default(),
        }
    }

    fn batch_call(uids: &[u128]) -> String {
        let uids: Vec<String> = uids
            .iter()
            .map(|uid| Uid::from_u128(*uid).to_string())
            .collect();
        format!("delete batch {}", uids.join(","))
    }

    fn single_call(uid: u128) -> String {
        format!("delete {}", Uid::from_u128(uid))
    }

    /// `ops` through `drive` with a driver taking up to `size` deletes per batch.
    fn run_with_delete_batches(
        ops: &[Op],
        size: usize,
        configure: impl FnOnce(&mut RefDriver),
    ) -> (Result<ApplyReport>, RefDriver, String) {
        let _guard = journal_guard();
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let mut driver = RefDriver::new(None);
        driver.delete_batch_size = size;
        configure(&mut driver);
        let (report, logged) =
            crate::test_log::capture(|| block_on(run_journaled_apply(&state, ops, &mut driver)));
        (report, driver, logged)
    }

    fn uids_of(report: &ApplyReport) -> Vec<Uid> {
        report.applied.iter().map(|op| op.uid).collect()
    }

    #[test]
    fn a_run_of_deletes_of_one_type_goes_in_batches_of_the_drivers_size_in_plan_order() {
        let ops: Vec<Op> = (1..=5).map(|uid| delete_of(uid, "a")).collect();

        let (report, driver, _) = run_with_delete_batches(&ops, 2, |_| {});

        assert_eq!(
            driver.calls,
            [batch_call(&[1, 2]), batch_call(&[3, 4]), single_call(5)]
        );
        assert_eq!(
            uids_of(&report.unwrap()),
            (1..=5).map(Uid::from_u128).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_delete_of_another_type_splits_the_run() {
        let ops = vec![
            delete_of(1, "a"),
            delete_of(2, "a"),
            delete_of(3, "b"),
            delete_of(4, "a"),
            delete_of(5, "a"),
        ];

        let (report, driver, _) = run_with_delete_batches(&ops, 10, |_| {});

        assert_eq!(
            driver.calls,
            [batch_call(&[1, 2]), single_call(3), batch_call(&[4, 5])]
        );
        assert_eq!(report.unwrap().applied.len(), 5);
    }

    #[test]
    fn a_lone_delete_never_goes_through_the_batch() {
        let (report, driver, _) = run_with_delete_batches(&[delete_of(1, "a")], 10, |_| {});

        assert_eq!(driver.calls, [single_call(1)]);
        assert_eq!(report.unwrap().applied.len(), 1);
    }

    #[test]
    fn a_refused_delete_batch_goes_again_one_delete_at_a_time_and_says_why() {
        let ops = vec![delete_of(1, "a"), delete_of(2, "a")];

        let (report, driver, logged) = run_with_delete_batches(&ops, 10, |driver| {
            driver.refuse_delete_batches = true;
        });

        assert_eq!(
            driver.calls,
            [batch_call(&[1, 2]), single_call(1), single_call(2)]
        );
        assert_eq!(
            uids_of(&report.unwrap()),
            [Uid::from_u128(1), Uid::from_u128(2)]
        );
        assert!(
            logged.contains("the backend refused the batch"),
            "the batch's error is logged, got: {logged}"
        );
    }

    #[test]
    fn a_delete_batch_answering_for_fewer_ops_goes_again_one_delete_at_a_time() {
        let ops = vec![delete_of(1, "a"), delete_of(2, "a")];

        let (report, driver, _) = run_with_delete_batches(&ops, 10, |driver| {
            driver.short_delete_batches = true;
        });

        assert_eq!(
            driver.calls,
            [batch_call(&[1, 2]), single_call(1), single_call(2)]
        );
        assert_eq!(report.unwrap().applied.len(), 2);
    }

    #[test]
    fn a_failed_delete_batch_leaves_the_journal_for_the_re_run() {
        let _guard = journal_guard();
        let ops = vec![create_of(1, "a"), delete_of(2, "b"), delete_of(3, "b")];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops[..1]);
        let mut driver = RefDriver::new(Some(Uid::from_u128(3)));
        driver.delete_batch_size = 10;

        block_on(run_journaled_apply(&state, &ops, &mut driver))
            .expect_err("the second delete fails, in the batch and on its own");

        assert_eq!(
            driver.calls,
            [
                format!("apply {}", Uid::from_u128(1)),
                batch_call(&[2, 3]),
                single_call(2),
            ]
        );
        assert!(journal_path.exists(), "a re-run has to find it");
    }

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

    fn plain(fields: &Fields<BackendId>) -> serde_json::Value {
        let plain: BTreeMap<_, _> = fields
            .iter()
            .map(|(field, value)| (field.as_str(), value.to_json()))
            .collect();
        serde_json::json!(plain)
    }

    #[async_trait]
    impl Writer for Recorder {
        async fn create(
            &mut self,
            type_name: &TypeName,
            fields: &Fields<BackendId>,
        ) -> Result<Created> {
            self.calls
                .push(format!("create {type_name} {}", plain(fields)));
            if self.refuse_creates {
                return Ok(Created::Conflict(anyhow!("the key is taken")));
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
                return Err(anyhow!("the listing timed out"));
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
            self.calls.push(format!(
                "create_batch {type_name} {}",
                serde_json::json!(sent)
            ));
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
            Fields::from([("name".to_string(), Value::str(name))]),
        )
    }

    /// a `dcim.device` keyed on `site` and `name`.
    fn device(uid: u128, name: &str, site: u128) -> Node {
        Node::new(
            Uid::from_u128(uid),
            Arc::new(Type::new("dcim.device", ["site", "name"])),
            Fields::from([
                ("name".to_string(), Value::str(name)),
                ("site".to_string(), to("dcim.site", Uid::from_u128(site))),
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

    /// a state binding each `(type, uid)` to a backend id.
    fn state_binding(bound: &[(&str, u128, u64)]) -> crate::StateStore {
        let mut data = StateData::default();
        for &(type_name, uid, id) in bound {
            data.mappings
                .entry(TypeName::new(type_name))
                .or_default()
                .insert(Uid::from_u128(uid), BackendId::Int(id));
        }
        crate::StateStore::new(None, data)
    }

    fn write(state: &crate::StateStore, ops: &[Op], writer: &mut Recorder) -> Result<ApplyReport> {
        block_on(apply_journaled(state, "test", ops, writer))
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
        let state = state_binding(&[]);
        let mut writer = Recorder::default();

        write(
            &state,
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
        let _guard = journal_guard();
        let dir = tempdir().unwrap();
        let state = state_binding(&[]).with_journal_dir(dir.path().to_path_buf());
        let ops = [create(site(1, "FRA1")), create(device(2, "leaf01", 1))];

        // run 1 creates the site as 1, then dies on the device.
        let mut first = Recorder {
            down_for: Some("dcim.device"),
            ..Recorder::default()
        };
        write(&state, &ops, &mut first).expect_err("the device fails");

        // run 2 starts cold and state was never saved, so the site's id comes
        // from the journal alone.
        let mut second = Recorder::default();
        let report = write(&state, &ops, &mut second).unwrap();

        assert_eq!(
            second.calls,
            [r#"create dcim.device {"name":"leaf01","site":1}"#]
        );
        assert_eq!(report.previously_applied_count, Some(1));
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
        let state = state_binding(&[]);
        let mut writer = Recorder::default();

        let err = write(&state, &[create(device(2, "leaf01", 1))], &mut writer).unwrap_err();

        assert_eq!(
            err.to_string(),
            format!("unresolved references: {}", Uid::from_u128(1))
        );
        assert!(writer.calls.is_empty(), "{:?}", writer.calls);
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
    fn a_refused_create_no_object_explains_fails_with_the_refusal() {
        let mut writer = Recorder {
            refuse_creates: true,
            ..Default::default()
        };

        let err = write(&state_binding(&[]), &[create(site(1, "FRA1"))], &mut writer).unwrap_err();

        assert_eq!(err.to_string(), "the key is taken");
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
            "look up the existing dcim.site after its create failed: the key is taken: \
             the listing timed out"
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
}
