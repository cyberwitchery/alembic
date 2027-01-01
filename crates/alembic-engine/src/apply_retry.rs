use alembic_adapter_sdk::apply_retry::{
    apply_non_delete_with_journal, RetryApplyDriver, RetryApplyError,
};
use alembic_adapter_sdk::{AppliedOp, ApplyReport, Op};
use async_trait::async_trait;

/// what `apply_journaled` needs from an adapter beyond the retry loop. the map its ops
/// resolve references through stays the driver's.
#[async_trait]
pub trait ApplyDriver: RetryApplyDriver {
    /// add applied ops to the resolved map. `apply_journaled` calls it with the ops a
    /// journal hands back, in place of `resume`, and with this run's before the deletes.
    fn record_applied(&mut self, applied: &[AppliedOp]);

    /// the uids `pending` references that the resolved map lacks, comma-joined.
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
    /// them is deleted, and `apply_journaled` applies each on its own instead. the default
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

/// an internal adapter's whole apply: creates and updates through the journaled retry
/// loop, then the deletes in plan order. the journal is finished only after the deletes,
/// so a failed delete leaves it for a re-run to resume from.
pub async fn apply_journaled<D: ApplyDriver>(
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
    // the journal name carries the backend instance, not just the adapter kind,
    // so two instances of one backend applied from one directory cannot resume
    // into each other's runs.
    let scope = state.journal_scope(adapter_name);
    let mut gate = AdoptionGate { driver, state };
    let (result, previously_applied_count, journal) =
        apply_non_delete_with_journal(state.journal_storage(), &scope, &creates_updates, &mut gate)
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

/// adapters report a create that met a same-key object as `adopted`; whether the
/// binding stands is the plan's call, made here before the loop journals the op or
/// applies the next one, so nothing proceeds against a twin the plan did not adopt.
struct AdoptionGate<'a, D> {
    driver: &'a mut D,
    state: &'a crate::StateStore,
}

impl<D: ApplyDriver> AdoptionGate<'_, D> {
    /// a create the stale check found on the backend already, bound to its object. that
    /// is an adoption unless state binds the two, as it does once the plan has applied.
    fn found(&self, op: &Op) -> Option<AppliedOp> {
        let Op::Create { uid, type_name, .. } = op else {
            return None;
        };
        let in_place = self.state.in_place()?.get(&(*uid, type_name.clone()))?;
        let bound = self.state.backend_id(type_name.clone(), *uid);
        Some(AppliedOp {
            uid: *uid,
            type_name: type_name.clone(),
            adopted: bound.as_ref() != Some(in_place),
            backend_id: Some(in_place.clone()),
        })
    }

    fn admit(&self, op: &Op, applied: AppliedOp) -> Result<AppliedOp, D::Error> {
        if !applied.adopted || self.state.adopt_by_key() {
            return Ok(applied);
        }
        let key = match op {
            Op::Create { desired, .. } | Op::Update { desired, .. } => {
                alembic_core::key_string(&desired.key)
            }
            Op::Delete { key, .. } => alembic_core::key_string(key),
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
impl<D: ApplyDriver> RetryApplyDriver for AdoptionGate<'_, D> {
    type Error = D::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp, D::Error> {
        if let Some(found) = self.found(op) {
            self.driver.record_applied(std::slice::from_ref(&found));
            return Ok(found);
        }
        let applied = self.driver.apply_non_delete(op).await?;
        self.admit(op, applied)
    }

    fn is_retryable(&self, err: &D::Error) -> bool {
        self.driver.is_retryable(err)
    }

    fn batch_size(&self) -> usize {
        self.driver.batch_size()
    }

    /// one at a time, where the stale check has looked for the objects by key and some are
    /// not there. elsewhere nobody knows whether they are by now, and the batch goes as it
    /// did before.
    fn batch_size_after_unanswered(&self, pending: &[Op]) -> usize {
        let looked_for = self.state.in_place().is_some() && self.state.adopt_by_key();
        let to_send = |op: &Op| matches!(op, Op::Create { .. }) && self.found(op).is_none();
        if looked_for && pending.iter().any(to_send) {
            1
        } else {
            self.driver.batch_size()
        }
    }

    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, D::Error> {
        let found: Vec<AppliedOp> = ops.iter().filter_map(|op| self.found(op)).collect();
        self.driver.record_applied(&found);
        let missing: Vec<Op> = ops
            .iter()
            .filter(|op| self.found(op).is_none())
            .cloned()
            .collect();
        // a writer's batch adopts only what it may have made itself, and only under a plan
        // that adopts by key. a conflict fails the whole batch, and each op then goes on its
        // own through `apply_non_delete`, where it is admitted or refused.
        let sent = match missing.as_slice() {
            [] => Vec::new(),
            missing => self.driver.apply_non_delete_batch(missing).await?,
        };
        let mut sent = sent.into_iter();
        ops.iter()
            .filter_map(|op| match self.found(op) {
                Some(found) => Some(Ok(found)),
                None => sent.next().map(|applied| self.admit(op, applied)),
            })
            .collect()
    }

    fn outcome_unknown(&self, err: &D::Error) -> bool {
        self.driver.outcome_unknown(err)
    }

    fn adopts_by_key(&self) -> bool {
        self.state.adopt_by_key()
    }

    fn resume(&mut self, resumed: &[AppliedOp]) {
        self.driver.record_applied(resumed);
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
    use alembic_core::{JsonMap, Key, Object, TypeName, Uid};
    use anyhow::anyhow;
    use anyhow::Result;
    use async_trait::async_trait;
    use futures::executor::block_on;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use tempfile::tempdir;

    // the resume notice is a single tracing callsite, and callsite interest is global: a
    // journaled run on another thread with no subscriber caches it as `never` and the
    // capturing test then sees nothing. serialize every journaled run.
    static JOURNAL_LOCK: Mutex<()> = Mutex::new(());

    fn journal_guard() -> std::sync::MutexGuard<'static, ()> {
        JOURNAL_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn create_op(uid: Uid) -> Op {
        Op::Create {
            uid,
            type_name: TypeName::new("test.item"),
            desired: Object {
                uid,
                type_name: TypeName::new("test.item"),
                key: Key::default(),
                attrs: JsonMap::default(),
                source: None,
            },
        }
    }

    /// the apply an internal adapter runs, under the adapter name "test".
    async fn run_journaled_apply(
        state: &crate::StateStore,
        ops: &[Op],
        driver: &mut RefDriver,
    ) -> Result<ApplyReport> {
        apply_journaled(state, "test", ops, driver).await
    }

    /// creates that carry a `site` ref, which must already resolve or the op comes
    /// back as a retryable missing-ref: the plan shape resume exists for. as in the
    /// adapters, a create adds itself to `resolved` and an update leaves it alone.
    /// `calls` records every op applied or deleted, and every delete batch, in order.
    struct RefDriver {
        resolved: BTreeMap<Uid, BackendId>,
        // the map as the first delete found it
        resolved_at_delete: Option<BTreeMap<Uid, BackendId>>,
        next_id: u64,
        // fails this op, a delete on its own included
        fatal_on: Option<Uid>,
        // dies without unwinding to the apply's exits, the way a sigkill does
        kill_on: Option<Uid>,
        // gets no answer to this op
        unanswered: Option<Uid>,
        // reports this op as a create that met a same-key object
        adopts: Option<Uid>,
        seen_refs: Vec<(Uid, BackendId)>,
        calls: Vec<String>,
        batch_size: usize,
        delete_batch_size: usize,
        refuse_delete_batches: bool,
        // a delete batch answers for one op fewer than it was given
        short_delete_batches: bool,
    }

    impl RefDriver {
        fn new(fatal_on: Option<Uid>) -> Self {
            Self {
                resolved: BTreeMap::new(),
                resolved_at_delete: None,
                next_id: 100,
                fatal_on,
                kill_on: None,
                unanswered: None,
                adopts: None,
                seen_refs: Vec::new(),
                calls: Vec::new(),
                batch_size: 1,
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
            if self.unanswered == Some(op.uid()) {
                return Err(anyhow!("no answer"));
            }
            if let Op::Create { desired, .. } = op {
                if let Some(referenced) = desired
                    .attrs
                    .get("site")
                    .and_then(|value| value.as_str())
                    .and_then(|value| value.parse::<Uid>().ok())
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
                adopted: self.adopts == Some(op.uid()),
            })
        }

        fn batch_size(&self) -> usize {
            self.batch_size
        }

        fn is_retryable(&self, err: &anyhow::Error) -> bool {
            is_missing_ref_error(err.as_ref())
        }

        fn outcome_unknown(&self, err: &anyhow::Error) -> bool {
            err.to_string() == "no answer"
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
            self.resolved_at_delete
                .get_or_insert_with(|| self.resolved.clone());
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
            if self.refuse_delete_batches {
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
            desired: Object {
                uid,
                type_name: TypeName::new("test.item"),
                key: Key::default(),
                attrs: JsonMap::default(),
                source: None,
            },
            changes: vec![],
            backend_id: Some(BackendId::Int(backend_id)),
        }
    }

    fn create_op_referencing(uid: Uid, site: Uid) -> Op {
        let attrs = JsonMap::from(BTreeMap::from([(
            "site".to_string(),
            json!(site.to_string()),
        )]));
        Op::Create {
            uid,
            type_name: TypeName::new("test.item"),
            desired: Object {
                uid,
                type_name: TypeName::new("test.item"),
                key: Key::default(),
                attrs,
                source: None,
            },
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

    /// two sites landed, but no journal says so: only the stale check found them.
    #[test]
    fn creates_the_stale_check_found_are_not_sent_and_refs_to_them_resolve() {
        let _guard = journal_guard();
        let [site, other, device] = [1, 2, 3].map(Uid::from_u128);
        let ops = vec![
            create_op(site),
            create_op(other),
            create_op_referencing(device, site),
        ];
        let mut state = crate::StateStore::new(None, StateData::default());
        let found = |uid, id| ((uid, TypeName::new("test.item")), BackendId::Int(id));
        state.set_in_place(Some(BTreeMap::from([found(site, 7), found(other, 8)])));

        // each on its own, the two found ones in one batch, and all three in one
        for batch_size in [1, 2, 3] {
            let mut driver = RefDriver::new(None);
            driver.batch_size = batch_size;
            let report = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();

            assert_eq!(driver.calls, [format!("apply {device}")]);
            assert_eq!(driver.seen_refs, [(device, BackendId::Int(7))]);
            let applied: Vec<_> = report
                .applied
                .into_iter()
                .map(|op| (op.uid, op.backend_id, op.adopted))
                .collect();
            assert_eq!(
                applied,
                [
                    (site, Some(BackendId::Int(7)), true),
                    (other, Some(BackendId::Int(8)), true),
                    (device, Some(BackendId::Int(100)), false)
                ]
            );
        }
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
    fn a_run_against_another_instance_does_not_resume_from_this_ones_journal() {
        let _guard = journal_guard();
        let (site, device) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(site), create_op(device)];
        let dir = tempdir().unwrap();
        let state_for = |instance: &str| {
            let mut state = crate::StateStore::new(None, StateData::default())
                .with_journal_dir(dir.path().to_path_buf());
            state
                .ensure_backend(&crate::BackendIdentity::new("test", instance))
                .unwrap();
            state
        };

        let mut first = RefDriver::new(Some(device));
        block_on(run_journaled_apply(
            &state_for("https://a.example"),
            &ops,
            &mut first,
        ))
        .expect_err("should fail on the device");

        let mut second = RefDriver::new(None);
        let report = block_on(run_journaled_apply(
            &state_for("https://b.example"),
            &ops,
            &mut second,
        ))
        .unwrap();
        assert_eq!(
            second.calls,
            [format!("apply {site}"), format!("apply {device}")],
            "the other instance has neither object yet"
        );
        assert_eq!(report.previously_applied_count, None);
    }

    #[test]
    fn a_failed_create_says_so_in_its_error_and_not_in_the_log() {
        let _guard = journal_guard();
        let (site, device) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(site), create_op(device)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let (err, logged) = crate::test_log::capture(|| {
            let mut driver = RefDriver::new(Some(device));
            block_on(run_journaled_apply(&state, &ops, &mut driver))
                .expect_err("should fail on the device")
        });

        assert!(err.to_string().contains("apply stopped"), "got: {err:#}");
        assert!(!logged.contains("apply stopped"), "said once: {logged}");
    }

    #[test]
    fn a_failure_before_any_op_applied_says_nothing_about_the_journal() {
        let _guard = journal_guard();
        // there is no progress to describe, whether the backend refuses the first op or
        // that op's reference never resolves.
        let (device, ghost) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op_referencing(device, ghost)];
        for fatal_on in [Some(device), None] {
            let dir = tempdir().unwrap();
            let state = crate::StateStore::new(None, StateData::default())
                .with_journal_dir(dir.path().to_path_buf());

            let (err, logged) = crate::test_log::capture(|| {
                let mut driver = RefDriver::new(fatal_on);
                block_on(run_journaled_apply(&state, &ops, &mut driver))
                    .expect_err("should fail on the first op")
            });

            assert!(!err.to_string().contains("apply stopped"), "got: {err:#}");
            assert!(!logged.contains("apply stopped"), "got: {logged}");
        }
    }

    #[test]
    fn a_successful_apply_says_nothing_about_the_journal() {
        let _guard = journal_guard();
        // a caller driving the sdk's loop with its own journal finishes a borrowed one.
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();

        let logged = crate::test_log::capture(|| {
            let mut driver = RefDriver::new(None);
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
        // the sdk's borrow guard covers its local journal only, so on the success path the
        // owned one is all that may speak.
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
        assert!(
            logged.contains("apply stopped after 1 of 2 create/update operations"),
            "got: {logged}"
        );
        assert!(!logged.contains("delete phase"), "got: {logged}");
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

    #[test]
    fn a_plan_without_key_adoption_refuses_an_adopted_create_before_the_next_op() {
        let twin = Uid::from_u128(1);
        let ops = vec![create_op(twin), create_op(Uid::from_u128(2))];
        let mut state = crate::StateStore::new(None, StateData::default());
        state.set_adopt_by_key(false);
        let mut driver = RefDriver::new(None);
        driver.adopts = Some(twin);
        let err = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<RetryApplyError>(),
                Some(RetryApplyError::AdoptionRefused { .. })
            ),
            "{err:#}"
        );
        assert_eq!(driver.calls, [format!("apply {twin}")]);
    }

    #[test]
    fn creates_go_alone_after_an_unanswered_batch_where_the_stale_check_has_looked_for_them() {
        let (first, second) = (Uid::from_u128(1), Uid::from_u128(2));
        let pending = [create_op(first), create_op(second), update_op(first, 1)];
        let found = |uids: &[Uid]| {
            let found = |uid: &Uid| ((*uid, TypeName::new("test.item")), BackendId::Int(1));
            Some(uids.iter().map(found).collect::<BTreeMap<_, _>>())
        };
        for (in_place, adopts, expected) in [
            (found(&[]), true, 1),
            (found(&[first]), true, 1),
            // no create is sent
            (found(&[first, second]), true, 5),
            (None, true, 5),
            (found(&[]), false, 5),
        ] {
            let mut state = crate::StateStore::new(None, StateData::default());
            state.set_in_place(in_place.clone());
            state.set_adopt_by_key(adopts);
            let mut driver = RefDriver::new(None);
            driver.batch_size = 5;
            let gate = AdoptionGate {
                driver: &mut driver,
                state: &state,
            };
            assert_eq!(
                (
                    gate.batch_size(),
                    gate.batch_size_after_unanswered(&pending)
                ),
                (5, expected),
                "{in_place:?}, adopts by key: {adopts}"
            );
        }
    }

    #[test]
    fn a_run_says_that_creates_go_one_at_a_time_only_if_it_sends_some() {
        let _guard = journal_guard();
        let [first, second, gone] = [1, 2, 3].map(Uid::from_u128);
        let ops = [create_op(first), create_op(second), delete_op(gone, 3)];
        let found = |uid, id| ((uid, TypeName::new("test.item")), BackendId::Int(id));
        // what the stale check finds after the run that got no answer
        for in_place in [
            BTreeMap::new(),
            BTreeMap::from([found(first, 1), found(second, 2)]),
        ] {
            let dir = tempdir().unwrap();
            let mut state = crate::StateStore::new(None, StateData::default())
                .with_journal_dir(dir.path().to_path_buf());

            // the first run stops at the creates, the others at the delete
            let sends = in_place.is_empty();
            for (unanswered, in_place, says_so) in [
                (Some(first), BTreeMap::new(), false),
                (None, in_place.clone(), sends),
                (None, in_place, false),
            ] {
                state.set_in_place(Some(in_place));
                let mut driver = RefDriver::new(Some(gone));
                driver.batch_size = 2;
                driver.unanswered = unanswered;
                let (stopped, logged) = crate::test_log::capture(|| {
                    block_on(run_journaled_apply(&state, &ops, &mut driver))
                });
                stopped.unwrap_err();
                assert_eq!(logged.contains("creates now go"), says_so, "{logged}");
            }
        }
    }

    #[test]
    fn only_a_plan_with_key_adoption_is_to_be_run_again_after_an_unanswered_create() {
        let (first, unanswered) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(first), create_op(unanswered)];
        let _guard = journal_guard();
        for adopts in [true, false] {
            let dir = tempdir().unwrap();
            let mut state = crate::StateStore::new(None, StateData::default())
                .with_journal_dir(dir.path().to_path_buf());
            state.set_adopt_by_key(adopts);
            let mut driver = RefDriver::new(None);
            driver.unanswered = Some(unanswered);
            let err = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap_err();
            let resumes = match err.downcast_ref::<RetryApplyError>() {
                Some(RetryApplyError::Interrupted { .. }) => true,
                Some(RetryApplyError::Unrepeatable { .. }) => false,
                other => panic!("{other:?}"),
            };
            assert_eq!(resumes, adopts, "{err:#}");
        }
    }

    #[test]
    fn a_plan_with_key_adoption_keeps_an_adopted_create() {
        let (twin, other) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(twin), create_op(other)];
        let state = crate::StateStore::new(None, StateData::default());
        let mut driver = RefDriver::new(None);
        driver.adopts = Some(twin);
        let report = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();
        assert_eq!(
            driver.calls,
            [format!("apply {twin}"), format!("apply {other}")]
        );
        assert!(report.applied[0].adopted);
        assert!(!report.applied[1].adopted);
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
            driver.resolved_at_delete.unwrap().get(&updated),
            Some(&BackendId::Int(7)),
            "what the run applied is in the map before the deletes, updates included"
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

    /// `ops` through `apply_journaled` with a driver taking up to `size` deletes per batch.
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
}
