use alembic_adapter_sdk::apply_retry::{
    apply_non_delete_with_journal, JournalGuard, RetryApplyDriver, RetryApplyError,
    RetryApplyResult,
};
use alembic_adapter_sdk::{AppliedOp, ApplyReport, Op};
use async_trait::async_trait;

/// what `apply_journaled` needs from an adapter beyond the retry loop. the map its ops
/// resolve references through stays the driver's, keyed in its backend's own id type.
#[async_trait]
pub trait ApplyDriver: RetryApplyDriver {
    /// record the ops this run applied in the resolved map, as `resume` does for an
    /// earlier run's, before the deletes run.
    fn record_applied(&mut self, applied: &[AppliedOp]);

    /// the uids `pending` references that the resolved map lacks, comma-joined.
    fn missing_refs(&self, pending: &[Op]) -> String;

    /// apply one `Op::Delete`. deletes run in plan order after every create and update,
    /// and are not journaled.
    async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp, Self::Error>;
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
    let (result, previously_applied_count, journal) =
        apply_non_delete_journaled(state, adapter_name, &creates_updates, driver).await?;
    if !result.pending.is_empty() {
        return Err(UnresolvedReferences(driver.missing_refs(&result.pending)).into());
    }
    driver.record_applied(&result.applied);
    let mut applied = result.applied;
    for op in ops.iter().filter(|op| matches!(op, Op::Delete { .. })) {
        applied.push(driver.apply_delete(op).await?);
    }
    journal.finish().await.map_err(RetryApplyError::from)?;
    Ok(ApplyReport {
        applied,
        resumed: result.resumed,
        previously_applied_count,
        ..Default::default()
    })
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
    // the journal name carries the backend instance, not just the adapter kind,
    // so two instances of one backend applied from one directory cannot resume
    // into each other's runs.
    let scope = state.journal_scope(adapter_name);
    let mut gate = AdoptionGate {
        driver,
        adopt_by_key: state.adopt_by_key(),
    };
    apply_non_delete_with_journal(state.journal_storage(), &scope, creates_updates, &mut gate).await
}

/// adapters report a create that met a same-key object as `adopted`; whether the
/// binding stands is the plan's call, made here before the loop journals the op or
/// applies the next one, so nothing proceeds against a twin the plan did not adopt.
struct AdoptionGate<'a, D> {
    driver: &'a mut D,
    adopt_by_key: bool,
}

impl<D: RetryApplyDriver> AdoptionGate<'_, D> {
    fn admit(&self, op: &Op, applied: AppliedOp) -> Result<AppliedOp, D::Error> {
        if !applied.adopted || self.adopt_by_key {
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
        self.driver.resume(resumed)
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
    use rand::rng;
    use rand::seq::SliceRandom;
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

        let attrs = JsonMap::from(BTreeMap::from([
            ("resolved_ref".to_string(), json!(present.to_string())),
            (
                "nested".to_string(),
                json!({ "list": [missing.to_string()] }),
            ),
        ]));
        let op = Op::Create {
            uid: present,
            type_name: TypeName::new("test.item"),
            desired: Object {
                uid: present,
                type_name: TypeName::new("test.item"),
                key: Key::default(),
                attrs,
                source: None,
            },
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
        let mut key = Key::default();
        key.insert("device".to_string(), json!(missing.to_string()));
        let op = Op::Create {
            uid: present,
            type_name: TypeName::new("test.item"),
            desired: Object {
                uid: present,
                type_name: TypeName::new("test.item"),
                key,
                attrs: JsonMap::default(),
                source: None,
            },
        };
        let resolved: BTreeMap<Uid, BackendId> = BTreeMap::new();
        let described = describe_missing_refs(&[op], &resolved);
        assert!(described.contains(&missing.to_string()));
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

    #[derive(Clone, Copy)]
    enum Mode {
        RetryThenOk,
        AlwaysRetry,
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
                Mode::AlwaysRetry => Err(anyhow!("missing referenced uid {}", op.uid())),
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
    async fn returns_pending_when_stuck() {
        let uid = Uid::from_u128(1);
        let ops = vec![create_op(uid)];
        let mut driver = TestDriver {
            attempts: 0,
            mode: Mode::AlwaysRetry,
        };

        let (result, _) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert!(result.applied.is_empty());
        assert_eq!(result.pending.len(), 1);
    }

    #[tokio::test]
    async fn returns_non_retryable_error() {
        let uid = Uid::from_u128(1);
        let ops = vec![create_op(uid)];
        let mut driver = TestDriver {
            attempts: 0,
            mode: Mode::Fatal,
        };

        let err = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("boom"));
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
    fn resumes_from_disk_after_error() {
        let _guard = journal_guard();
        let uid1 = Uid::from_u128(1);
        let uid2 = Uid::from_u128(2);
        let uid3 = Uid::from_u128(3);
        let ops = vec![create_op(uid1), create_op(uid2), create_op(uid3)];
        let dir = tempdir().unwrap();

        // first run crashes after applying the first op; the journal is dropped to
        // simulate the process exiting, so resume must rely on what was flushed to disk.
        {
            let mut driver = ErraticDriver {
                countdown_to_crash: 2,
                applied_ops: vec![],
            };
            let mut journal = block_on(Journal::load_or_create_with_file(
                dir.path(),
                "resume_test",
                &ops,
            ))
            .unwrap();
            block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .expect_err("should fail on the second op");
            assert_eq!(driver.applied_ops.len(), 1);
        }

        // second run reloads the journal from disk and applies only the remaining ops.
        {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            let mut journal = block_on(Journal::load_or_create_with_file(
                dir.path(),
                "resume_test",
                &ops,
            ))
            .unwrap();
            let (result, _) = block_on(apply_non_delete_with_retries(
                &ops,
                Some(&mut journal),
                &mut driver,
            ))
            .unwrap();
            assert_eq!(
                driver.applied_ops.iter().map(|a| a.uid).collect::<Vec<_>>(),
                vec![uid2, uid3]
            );
            assert_eq!(result.applied.len(), 2);
            assert!(result.pending.is_empty());
            assert!(journal.is_completed());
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

    /// exercises the same `apply_non_delete_journaled` wiring the adapters use:
    /// filter to non-delete ops, run the journaled retry loop, and surface the
    /// resumed count on the report.
    async fn run_journaled_apply(
        state: &crate::StateStore,
        ops: &[Op],
        driver: &mut impl RetryApplyDriver<Error = anyhow::Error>,
    ) -> Result<ApplyReport> {
        run_journaled_apply_with_deletes(state, ops, driver, Ok(())).await
    }

    /// the adapters' shape down to the order: retry loop, early return on leftover
    /// pending ops, the unjournaled delete phase (`deletes` stands in for it), then
    /// `finish` on the success path only.
    async fn run_journaled_apply_with_deletes(
        state: &crate::StateStore,
        ops: &[Op],
        driver: &mut impl RetryApplyDriver<Error = anyhow::Error>,
        deletes: Result<()>,
    ) -> Result<ApplyReport> {
        let creates_updates: Vec<Op> = ops
            .iter()
            .filter(|op| !matches!(op, Op::Delete { .. }))
            .cloned()
            .collect();
        let (result, previously_applied_count, journal) =
            apply_non_delete_journaled(state, "test", &creates_updates, driver).await?;
        if !result.pending.is_empty() {
            let resolved: BTreeMap<Uid, BackendId> = BTreeMap::new();
            return Err(anyhow!(
                "unresolved references: {}",
                describe_missing_refs(&result.pending, &resolved)
            ));
        }
        deletes?;
        journal.finish().await?;
        Ok(ApplyReport {
            applied: result.applied,
            resumed: result.resumed,
            previously_applied_count,
            ..Default::default()
        })
    }

    /// creates that carry a `site` ref, which must already resolve or the op comes
    /// back as a retryable missing-ref: the plan shape resume exists for.
    struct RefDriver {
        resolved: BTreeMap<Uid, BackendId>,
        next_id: u64,
        fatal_on: Option<Uid>,
        // dies without unwinding to the apply's exits, the way a sigkill does
        kill_on: Option<Uid>,
        seen_refs: Vec<(Uid, BackendId)>,
    }

    impl RefDriver {
        fn new(fatal_on: Option<Uid>) -> Self {
            Self {
                resolved: BTreeMap::new(),
                next_id: 100,
                fatal_on,
                kill_on: None,
                seen_refs: Vec::new(),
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
                    id
                }
            };
            self.resolved.insert(op.uid(), backend_id.clone());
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

        fn resume(&mut self, resumed: &[AppliedOp]) {
            for op in resumed {
                if let Some(backend_id) = &op.backend_id {
                    self.resolved.insert(op.uid, backend_id.clone());
                }
            }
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
            let mut driver = ErraticDriver {
                countdown_to_crash: 2,
                applied_ops: vec![],
            };
            block_on(run_journaled_apply(&state, &ops, &mut driver))
                .expect_err("should crash on the second op");
            assert_eq!(driver.applied_ops.len(), 1);
            assert!(journal_path.exists());
        }

        // second run resumes: only the remaining ops apply, the report notes the
        // resumed count, and the completed journal is cleaned up.
        {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            let report = block_on(run_journaled_apply(&state, &ops, &mut driver)).unwrap();
            assert_eq!(
                driver.applied_ops.iter().map(|a| a.uid).collect::<Vec<_>>(),
                vec![uid2, uid3]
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
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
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
        let ops = vec![create_op(Uid::from_u128(1)), create_op(Uid::from_u128(2))];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops);

        let logged = crate::test_log::capture(|| {
            let mut driver = ErraticDriver {
                countdown_to_crash: 99999,
                applied_ops: vec![],
            };
            block_on(run_journaled_apply_with_deletes(
                &state,
                &ops,
                &mut driver,
                Err(anyhow!("the backend refused the delete")),
            ))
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
        let stuck = Uid::from_u128(2);
        let ops = vec![create_op(Uid::from_u128(1)), create_op(stuck)];
        let dir = tempdir().unwrap();
        let state = crate::StateStore::new(None, StateData::default())
            .with_journal_dir(dir.path().to_path_buf());

        let logged = crate::test_log::capture(|| {
            let mut driver = TestDriver {
                attempts: 0,
                mode: Mode::AlwaysRetryUid(stuck),
            };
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
        let mut driver = ErraticDriver {
            countdown_to_crash: 99999,
            applied_ops: vec![],
        };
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
            desired: Object {
                uid,
                type_name: TypeName::new(type_name),
                key: Key::default(),
                attrs: JsonMap::default(),
                source: None,
            },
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
            desired: Object {
                uid,
                type_name: TypeName::new("a"),
                key: Key::default(),
                attrs: JsonMap::default(),
                source: None,
            },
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

    /// an internal adapter as `apply_journaled` sees it: creates resolve their `site` ref
    /// through `resolved` and add themselves to it, updates leave it alone, and `calls`
    /// records every op applied or deleted, in order.
    struct LoopDriver {
        resolved: BTreeMap<Uid, BackendId>,
        next_id: u64,
        calls: Vec<String>,
        fatal_on: Option<Uid>,
        failing_delete: Option<Uid>,
        // what each delete saw: whether the journal was still there, and the map
        journal: Option<std::path::PathBuf>,
        seen_by_deletes: Vec<(bool, BTreeMap<Uid, BackendId>)>,
    }

    impl LoopDriver {
        fn new() -> Self {
            Self {
                resolved: BTreeMap::new(),
                next_id: 100,
                calls: Vec::new(),
                fatal_on: None,
                failing_delete: None,
                journal: None,
                seen_by_deletes: Vec::new(),
            }
        }
    }

    #[async_trait]
    impl RetryApplyDriver for LoopDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
            if self.fatal_on == Some(op.uid()) {
                return Err(anyhow!("planned error"));
            }
            let backend_id = match op {
                Op::Create { desired, .. } => {
                    if let Some(site) = desired
                        .attrs
                        .get("site")
                        .and_then(|value| value.as_str())
                        .and_then(|value| value.parse::<Uid>().ok())
                    {
                        self.resolved
                            .get(&site)
                            .ok_or(AdapterApplyError::MissingRef { uid: site })?;
                    }
                    let id = BackendId::Int(self.next_id);
                    self.next_id += 1;
                    self.resolved.insert(op.uid(), id.clone());
                    id
                }
                Op::Update { backend_id, .. } => backend_id.clone().expect("updates carry an id"),
                Op::Delete { .. } => unreachable!("deletes go through apply_delete"),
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

        fn resume(&mut self, resumed: &[AppliedOp]) {
            self.record_applied(resumed);
        }
    }

    #[async_trait]
    impl ApplyDriver for LoopDriver {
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
            let journal_exists = self.journal.as_ref().is_some_and(|path| path.exists());
            self.seen_by_deletes
                .push((journal_exists, self.resolved.clone()));
            if self.failing_delete == Some(op.uid()) {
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

    fn journaled_state(dir: &std::path::Path) -> crate::StateStore {
        crate::StateStore::new(None, StateData::default()).with_journal_dir(dir.to_path_buf())
    }

    fn uids(applied: &[AppliedOp]) -> Vec<Uid> {
        applied.iter().map(|op| op.uid).collect()
    }

    #[test]
    fn apply_journaled_runs_creates_and_updates_before_the_deletes_in_plan_order() {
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
        let state = journaled_state(dir.path());

        let mut driver = LoopDriver::new();
        let report = block_on(apply_journaled(&state, "test", &ops, &mut driver)).unwrap();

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
            uids(&report.applied),
            [created, updated, gone, also_gone],
            "the report lists the deletes after what the retry loop applied"
        );
        let (_, resolved) = &driver.seen_by_deletes[0];
        assert_eq!(
            resolved.get(&updated),
            Some(&BackendId::Int(7)),
            "the deletes resolve through every op the run applied, updates included"
        );
        assert!(report.resumed.is_empty());
        assert_eq!(report.previously_applied_count, None);
    }

    #[test]
    fn apply_journaled_retries_an_op_whose_reference_resolves_later() {
        let _guard = journal_guard();
        let (site, device) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op_referencing(device, site), create_op(site)];
        let dir = tempdir().unwrap();
        let state = journaled_state(dir.path());

        let mut driver = LoopDriver::new();
        let report = block_on(apply_journaled(&state, "test", &ops, &mut driver)).unwrap();

        assert_eq!(
            driver.calls,
            [format!("apply {site}"), format!("apply {device}")]
        );
        assert_eq!(uids(&report.applied), [site, device]);
    }

    #[test]
    fn apply_journaled_fails_on_references_that_never_resolve_and_deletes_nothing() {
        let _guard = journal_guard();
        let (ghost, device, gone) = (Uid::from_u128(1), Uid::from_u128(2), Uid::from_u128(3));
        let ops = vec![create_op_referencing(device, ghost), delete_op(gone, 3)];
        let dir = tempdir().unwrap();
        let state = journaled_state(dir.path());

        let mut driver = LoopDriver::new();
        let err = block_on(apply_journaled(&state, "test", &ops, &mut driver))
            .expect_err("the device's site never resolves");

        assert_eq!(err.to_string(), format!("unresolved references: {ghost}"));
        assert!(err.downcast_ref::<UnresolvedReferences>().is_some());
        assert!(driver.calls.is_empty(), "got: {:?}", driver.calls);
        assert!(driver.seen_by_deletes.is_empty(), "no delete may run");
    }

    #[test]
    fn apply_journaled_resumes_from_what_an_interrupted_run_applied() {
        let _guard = journal_guard();
        let (site, device, gone) = (Uid::from_u128(1), Uid::from_u128(2), Uid::from_u128(3));
        let ops = vec![
            create_op(site),
            create_op_referencing(device, site),
            delete_op(gone, 3),
        ];
        let dir = tempdir().unwrap();
        let state = journaled_state(dir.path());

        let mut first = LoopDriver::new();
        first.fatal_on = Some(device);
        block_on(apply_journaled(&state, "test", &ops, &mut first))
            .expect_err("run 1 dies on the device");

        // run 2 starts cold, so the device's site resolves only through the journal.
        let mut second = LoopDriver::new();
        second.next_id = 200;
        let report = block_on(apply_journaled(&state, "test", &ops, &mut second)).unwrap();

        assert_eq!(
            second.calls,
            [format!("apply {device}"), format!("delete {gone}")]
        );
        assert_eq!(uids(&report.applied), [device, gone]);
        assert_eq!(
            report
                .resumed
                .iter()
                .map(|op| (op.uid, op.backend_id.clone()))
                .collect::<Vec<_>>(),
            [(site, Some(BackendId::Int(100)))]
        );
        assert_eq!(report.previously_applied_count, Some(1));
    }

    #[test]
    fn apply_journaled_finishes_the_journal_only_after_the_deletes() {
        let _guard = journal_guard();
        let (created, gone) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(created), delete_op(gone, 2)];
        let dir = tempdir().unwrap();
        let state = journaled_state(dir.path());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops[..1]);

        let mut driver = LoopDriver::new();
        driver.journal = Some(journal_path.clone());
        block_on(apply_journaled(&state, "test", &ops, &mut driver)).unwrap();

        assert_eq!(
            driver
                .seen_by_deletes
                .iter()
                .map(|(journal_exists, _)| *journal_exists)
                .collect::<Vec<_>>(),
            [true],
            "the delete ran while the journal was still there"
        );
        assert!(!journal_path.exists(), "a completed apply finishes it");
    }

    #[test]
    fn a_failed_delete_leaves_the_journal_and_a_re_run_resumes_from_it() {
        let _guard = journal_guard();
        let (created, gone) = (Uid::from_u128(1), Uid::from_u128(2));
        let ops = vec![create_op(created), delete_op(gone, 2)];
        let dir = tempdir().unwrap();
        let state = journaled_state(dir.path());
        let journal_path = Journal::stable_file_name(dir.path(), "test", &ops[..1]);

        let mut first = LoopDriver::new();
        first.failing_delete = Some(gone);
        let err = block_on(apply_journaled(&state, "test", &ops, &mut first))
            .expect_err("the delete fails");
        assert_eq!(err.to_string(), "the backend refused the delete");
        assert!(journal_path.exists(), "a re-run has to find it");

        let mut second = LoopDriver::new();
        let report = block_on(apply_journaled(&state, "test", &ops, &mut second)).unwrap();

        assert_eq!(
            second.calls,
            [format!("delete {gone}")],
            "the create is resumed, not applied again"
        );
        assert_eq!(uids(&report.resumed), [created]);
        assert_eq!(report.previously_applied_count, Some(1));
        assert_eq!(uids(&report.applied), [gone]);
        assert!(!journal_path.exists());
    }
}
