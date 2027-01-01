use crate::errors::AdapterApplyError;
use crate::journal::{Journal, JournalError, JournalSpec, JournalStorageLocation};
use crate::types::{AppliedOp, BackendId, Op};
use alembic_core::{TypeName, Uid};
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use thiserror::Error;

#[derive(Debug)]
pub struct RetryApplyResult {
    pub applied: Vec<AppliedOp>,
    pub pending: Vec<Op>,
    /// ops earlier runs of this plan applied, recovered from the journal in plan order.
    pub resumed: Vec<AppliedOp>,
}

/// a failure the retry loop reports: its own, or an op's after earlier ops were applied.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RetryApplyError {
    /// an op failed after others were applied and journaled, so re-running the same
    /// plan resumes; the op's own error is the source.
    #[error("{}", stopped_after(*applied, *total, journal))]
    Interrupted {
        applied: usize,
        total: usize,
        journal: String,
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },
    /// an op may have been applied without an answer, and the plan does not adopt by key, so
    /// running it again could make an object twice; the op's own error is the source.
    #[error("{}", stopped_for_good(progress.as_ref()))]
    Unrepeatable {
        /// ops applied, ops planned and where the journal is, once an op was applied.
        progress: Option<(usize, usize, String)>,
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(
        "journal contained duplicated ops (same uid, typename and hash) which is not supported"
    )]
    DuplicateJournalOps,
    #[error("journal contains done ops that are not present in the provided ops")]
    UnplannedJournalOps,
    /// a create met an existing object with its key, and the plan does not adopt by key.
    #[error(
        "create {type_name} {key} conflicts with an existing object of the same key{}; the plan was made with --no-adopt, so apply does not adopt it",
        backend_id.as_ref().map(|id| format!(" (backend id {id})")).unwrap_or_default()
    )]
    AdoptionRefused {
        type_name: TypeName,
        key: String,
        backend_id: Option<BackendId>,
    },
}

#[async_trait]
pub trait RetryApplyDriver: Send {
    /// error `apply_non_delete` fails with; the retry loop's own failures convert into
    /// it, and an op's failure after progress is boxed as the source of one.
    type Error: From<RetryApplyError> + Into<Box<dyn StdError + Send + Sync>>;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp, Self::Error>;
    fn is_retryable(&self, err: &Self::Error) -> bool;
    /// how many consecutive ops of one type and kind `apply_non_delete_batch` takes at
    /// once. 1, the default, applies every op on its own.
    fn batch_size(&self) -> usize {
        1
    }
    /// how many creates to send at once if the journal says that a batch got no answer
    /// before, as the same batch may get none again. `pending` is what this run has left to
    /// apply. `batch_size` by default: a driver that lowers it has to know that it is going
    /// to send creates from `pending`, and that none of those was made by then.
    fn batch_size_after_unanswered(&self, _pending: &[Op]) -> usize {
        self.batch_size()
    }
    /// apply `ops`, of one type and kind, all or nothing: on an error none of them is
    /// applied, and the loop applies each on its own instead, unless `outcome_unknown`.
    /// the default applies them in turn, so a driver raising `batch_size` overrides this
    /// too.
    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, Self::Error> {
        let mut applied = Vec::with_capacity(ops.len());
        for op in ops {
            applied.push(self.apply_non_delete(op).await?);
        }
        Ok(applied)
    }
    /// whether `err`, which an op or a batch failed with, leaves open if it was applied: the
    /// request went out and no usable answer came back. the loop then stops, since a create
    /// sent again could be made twice. no by default.
    fn outcome_unknown(&self, _err: &Self::Error) -> bool {
        false
    }
    /// whether a re-run of the plan finds an object by its key and adopts it. if not, the loop
    /// fails with `Unrepeatable` where the outcome is unknown. yes by default.
    fn adopts_by_key(&self) -> bool {
        true
    }
    /// handed the ops an earlier run applied, before this run's first op, so the
    /// driver can resolve references into objects it is not going to create again.
    fn resume(&mut self, _resumed: &[AppliedOp]) {}
}

pub async fn apply_non_delete_with_retries<'a, D: RetryApplyDriver>(
    ops: &[Op],
    mut journal: Option<&'a mut Journal>,
    driver: &mut D,
) -> Result<(RetryApplyResult, JournalGuard<'a>), D::Error> {
    let mut applied = Vec::new();
    let mut resumed = Vec::new();
    let mut pending: Vec<Op> = ops
        .iter()
        .filter(|op| !matches!(op, Op::Delete { .. }))
        .cloned()
        .collect();

    if let Some(journal) = journal.as_mut() {
        let done_ops = journal.done_ops();
        let done_ops_len = done_ops.len();

        let mut done = done_ops
            .into_iter()
            .collect::<std::collections::HashSet<_>>();

        if done.len() != done_ops_len {
            // the use of a hash set here is an optimization, but it rules out ops with
            // exactly the same uid, typename and hash.
            return Err(RetryApplyError::DuplicateJournalOps.into());
        }

        pending.retain(|op| !done.remove(&(op.uid(), op.type_name().clone(), op.hashed())));

        if !done.is_empty() {
            return Err(RetryApplyError::UnplannedJournalOps.into());
        }

        resumed = journal.done_applied_ops();
        report_resuming(journal, resumed.len());
        driver.resume(&resumed);
    }

    let batch_size = driver.batch_size();
    let create_batch_size = match journal.as_deref() {
        Some(journal) if journal.has_unanswered_ops() => {
            driver.batch_size_after_unanswered(&pending)
        }
        _ => batch_size,
    };
    if create_batch_size < batch_size {
        tracing::warn!(
            "an earlier run got no answer to a batch of creates, so creates now go {create_batch_size} at a time instead of {batch_size}"
        );
    }

    while !pending.is_empty() {
        let current = std::mem::take(&mut pending);
        let applied_before = applied.len();

        let size = |op: &Op| match op {
            Op::Create { .. } => create_batch_size,
            Op::Update { .. } | Op::Delete { .. } => batch_size,
        };
        for batch in batches(current, size) {
            if batch.len() > 1 {
                match driver.apply_non_delete_batch(&batch).await {
                    Ok(applied_ops) if applied_ops.len() == batch.len() => {
                        for (op, applied_op) in batch.iter().zip(applied_ops) {
                            mark_done(journal.as_deref_mut(), op, &applied_op).await?;
                            applied.push(applied_op);
                        }
                        continue;
                    }
                    Err(err) if driver.outcome_unknown(&err) => {
                        mark_unanswered(journal.as_deref_mut(), &batch).await;
                        return Err(stopped(driver, journal.as_deref(), err));
                    }
                    // nothing in the batch was applied: each op goes on its own, which names
                    // the one that failed and lets a missing ref wait for the next pass
                    _ => {}
                }
            }
            for op in batch {
                match driver.apply_non_delete(&op).await {
                    Ok(applied_op) => {
                        mark_done(journal.as_deref_mut(), &op, &applied_op).await?;
                        applied.push(applied_op);
                    }
                    Err(err) if driver.is_retryable(&err) => pending.push(op),
                    Err(err) => return Err(stopped(driver, journal.as_deref(), err)),
                }
            }
        }

        if applied.len() == applied_before {
            break;
        }
    }

    // the backing file outlives this loop either way: the deletes still have to run,
    // and they are what a re-run must not lose the creates and updates to
    if let Some(journal) = journal.as_deref() {
        if !journal.is_completed() {
            // ops remain pending (stuck with no progress): a re-run resumes from what
            // is already on disk
            report_resumable(journal);
        }
    }

    Ok((
        RetryApplyResult {
            applied,
            pending,
            resumed,
        },
        JournalGuard::borrowed(journal),
    ))
}

/// what the loop fails with when `err` stops it: `err` itself, or `Interrupted` around it
/// once the journal holds something to resume from. `Unrepeatable` if a re-run is no way on.
fn stopped<D: RetryApplyDriver>(driver: &D, journal: Option<&Journal>, err: D::Error) -> D::Error {
    let progress = journal.and_then(resumable);
    if driver.outcome_unknown(&err) && !driver.adopts_by_key() {
        let source = err.into();
        return RetryApplyError::Unrepeatable { progress, source }.into();
    }
    match progress {
        Some((applied, total, journal)) => RetryApplyError::Interrupted {
            applied,
            total,
            journal,
            source: err.into(),
        }
        .into(),
        None => err,
    }
}

/// the journal is append-only, so marking is the persist: the record is on disk before
/// the next op is applied against it.
async fn mark_done(
    journal: Option<&mut Journal>,
    op: &Op,
    applied_op: &AppliedOp,
) -> Result<(), RetryApplyError> {
    if let Some(journal) = journal {
        journal
            .mark_op_as_done(op, applied_op.backend_id.as_ref())
            .await?;
    }
    Ok(())
}

/// a journal that cannot take the record does not hide what the run failed with.
async fn mark_unanswered(journal: Option<&mut Journal>, batch: &[Op]) {
    let Some(journal) = journal else {
        return;
    };
    if let Err(err) = journal.mark_ops_as_unanswered(batch).await {
        let causes: String = std::iter::successors(err.source(), |&cause| cause.source())
            .map(|cause| format!(": {cause}"))
            .collect();
        tracing::warn!(
            "the journal does not record that a batch got no answer, so a re-run sends it the same way again: {err}{causes}"
        );
    }
}

/// `ops` in order, cut into runs of one type and kind of at most `size` ops each.
fn batches(ops: Vec<Op>, size: impl Fn(&Op) -> usize) -> Vec<Vec<Op>> {
    let mut batches: Vec<Vec<Op>> = Vec::new();
    for op in ops {
        match batches.last_mut() {
            Some(batch)
                if batch.len() < size(&op).max(1)
                    && batch[0].type_name() == op.type_name()
                    && std::mem::discriminant(&batch[0]) == std::mem::discriminant(&op) =>
            {
                batch.push(op)
            }
            _ => batches.push(vec![op]),
        }
    }
    batches
}

/// run the retry loop over a journal loaded from `journal_storage` under `scope` (none
/// for `JournalStorageLocation::None`), returning the result, the resumed count (`None`
/// when none) ready for `ApplyReport::previously_applied_count`, and the journal to
/// `finish` after the deletes.
pub async fn apply_non_delete_with_journal<D: RetryApplyDriver>(
    journal_storage: &JournalStorageLocation,
    scope: &str,
    creates_updates: &[Op],
    driver: &mut D,
) -> Result<(RetryApplyResult, Option<usize>, JournalGuard<'static>), D::Error> {
    let journal = match journal_storage {
        JournalStorageLocation::File(dir) => Some(
            Journal::load_or_create_with_file(dir, scope, creates_updates)
                .await
                .map_err(RetryApplyError::from)?,
        ),
        JournalStorageLocation::Backend(factory) => Some(
            Journal::load_or_create_with_backend(factory.open(), scope, creates_updates)
                .await
                .map_err(RetryApplyError::from)?,
        ),
        JournalStorageLocation::None => None,
    };
    apply_non_delete_with_owned_journal(journal, creates_updates, driver).await
}

pub async fn apply_non_delete_with_requested_journal<D: RetryApplyDriver>(
    journal: Option<&JournalSpec>,
    creates_updates: &[Op],
    driver: &mut D,
) -> Result<(RetryApplyResult, Option<usize>, JournalGuard<'static>), D::Error> {
    let journal = match journal {
        Some(spec) => {
            let (backend, key) = spec.open().map_err(RetryApplyError::from)?;
            Some(
                Journal::load_or_create_with_key(backend, &key, creates_updates)
                    .await
                    .map_err(RetryApplyError::from)?,
            )
        }
        None => None,
    };
    apply_non_delete_with_owned_journal(journal, creates_updates, driver).await
}

async fn apply_non_delete_with_owned_journal<D: RetryApplyDriver>(
    mut journal: Option<Journal>,
    creates_updates: &[Op],
    driver: &mut D,
) -> Result<(RetryApplyResult, Option<usize>, JournalGuard<'static>), D::Error> {
    let (result, borrowed) =
        apply_non_delete_with_retries(creates_updates, journal.as_mut(), driver).await?;
    // the borrow guard covers the local only; the owned one below is what the caller keeps
    borrowed.disarm();
    let previously_applied = result.resumed.len();
    Ok((
        result,
        (previously_applied > 0).then_some(previously_applied),
        JournalGuard::owned(journal),
    ))
}

/// a run picking up an earlier one's journal says so before applying anything, naming
/// it like `report_resumable` does; a fresh journal (nothing done) says nothing.
fn report_resuming(journal: &Journal, done: usize) {
    let Some(journal_location) = journal.journal_storage_description().filter(|_| done > 0) else {
        return;
    };
    tracing::warn!(
        "resuming from the journal at {}: {} of {} create/update operations were already applied and are skipped",
        journal_location,
        done,
        journal.op_count(),
    );
}

/// what an interrupted apply left behind: ops applied, ops planned, where the journal is.
/// the count is cumulative across runs, and nothing applied means nothing to resume
/// from: a backend unreachable on the first op leaves the error as the whole story.
fn resumable(journal: &Journal) -> Option<(usize, usize, String)> {
    let done = journal.done_ops_count();
    let location = journal.journal_storage_description().filter(|_| done > 0)?;
    Some((done, journal.op_count(), location))
}

/// tell the user what a stuck apply left behind; a failed one says it in its error.
fn report_resumable(journal: &Journal) {
    let Some((applied, total, journal)) = resumable(journal) else {
        return;
    };
    tracing::warn!("{}", stopped_after(applied, total, &journal));
}

fn stopped_after(applied: usize, total: usize, journal: &str) -> String {
    format!(
        "apply stopped after {applied} of {total} create/update operations; the journal at {journal} records what was applied, and re-running the same plan resumes from there"
    )
}

fn stopped_for_good(progress: Option<&(usize, usize, String)>) -> String {
    let twice = "running the same plan again could create objects twice";
    match progress {
        Some((applied, total, journal)) => format!(
            "apply stopped after {applied} of {total} create/update operations, and {twice}; the journal at {journal} records what was applied"
        ),
        None => format!("apply stopped, and {twice}"),
    }
}

/// the journal, handed back to the caller so it outlives the whole apply. deletes are
/// not journaled but still have to run, and until they do the file is what a re-run
/// recovers the creates and updates from; `finish` drops it once the apply is through.
///
/// `must_use` only catches discarding the whole returned tuple; a caller that binds the
/// guard and never `finish`es it compiles, and the `Drop` notice is what reports that.
#[derive(Debug)]
#[must_use = "the deletes still have to run: `finish` the journal once they are through, or the file stays behind"]
pub struct JournalGuard<'a>(Option<JournalRef<'a>>);

/// `apply_non_delete_with_journal` and `apply_non_delete_with_requested_journal` build the
/// journal themselves and hand it back owned; a caller driving the retry loop with its own
/// journal gets a guard over the borrow, so there is one rule for both.
#[derive(Debug)]
enum JournalRef<'a> {
    Owned(Journal),
    Borrowed(&'a mut Journal),
}

impl JournalRef<'_> {
    fn get(&self) -> &Journal {
        match self {
            Self::Owned(journal) => journal,
            Self::Borrowed(journal) => journal,
        }
    }

    fn get_mut(&mut self) -> &mut Journal {
        match self {
            Self::Owned(journal) => journal,
            Self::Borrowed(journal) => journal,
        }
    }
}

impl<'a> JournalGuard<'a> {
    fn borrowed(journal: Option<&'a mut Journal>) -> Self {
        Self(journal.map(JournalRef::Borrowed))
    }

    fn owned(journal: Option<Journal>) -> Self {
        Self(journal.map(JournalRef::Owned))
    }

    /// the apply is through, deletes included: there is nothing left to resume.
    pub async fn finish(mut self) -> Result<(), JournalError> {
        match self.0.take() {
            Some(mut journal) => journal.get_mut().delete_backing_storage().await,
            None => Ok(()),
        }
    }

    /// this guard is not the one that outlives the apply: give it up without reporting,
    /// leaving that to the caller's own guard. also ends the borrow it held.
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for JournalGuard<'_> {
    fn drop(&mut self) {
        // the retry loop reports its own exits, so the only case left here is a delete
        // phase that never finished, and `finish` takes the journal so it says nothing
        if let Some(journal) = self
            .0
            .as_ref()
            .map(JournalRef::get)
            .filter(|journal| journal.is_completed())
        {
            report_unfinished_deletes(journal);
        }
    }
}

/// every create and update applied, then the delete phase failed or died. warn-level
/// like `report_resumable`, and for the same reason: the file left behind is the
/// difference between a re-run that skips them and one that re-applies them all.
fn report_unfinished_deletes(journal: &Journal) {
    let Some(journal_location) = journal
        .journal_storage_description()
        .filter(|_| journal.op_count() > 0)
    else {
        return;
    };
    tracing::warn!(
        "apply stopped during the delete phase; the journal at {} records all {} create/update operations as applied, and re-running the same plan skips them and re-issues the deletes",
        journal_location,
        journal.op_count()
    );
}

/// true when `err`, or an error in its source chain, is a retryable missing-ref apply error.
pub fn is_missing_ref_error(err: &(dyn StdError + 'static)) -> bool {
    std::iter::successors(Some(err), |&err| err.source()).any(|err| {
        err.downcast_ref::<AdapterApplyError>()
            .is_some_and(|e| matches!(e, AdapterApplyError::MissingRef { .. }))
    })
}

/// comma-joined referenced uids in `ops` that are absent from `resolved`.
pub fn describe_missing_refs<V>(ops: &[Op], resolved: &BTreeMap<Uid, V>) -> String {
    let mut missing = BTreeSet::new();
    for op in ops {
        if let Op::Create { desired, .. } | Op::Update { desired, .. } = op {
            for value in desired.attrs.values() {
                collect_missing_refs(value, resolved, &mut missing);
            }
            for value in desired.key.values() {
                collect_missing_refs(value, resolved, &mut missing);
            }
        }
    }
    missing
        .into_iter()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn collect_missing_refs<V>(
    value: &Value,
    resolved: &BTreeMap<Uid, V>,
    missing: &mut BTreeSet<Uid>,
) {
    match value {
        Value::String(raw) => {
            if let Ok(uid) = Uid::parse_str(raw) {
                if !resolved.contains_key(&uid) {
                    missing.insert(uid);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_missing_refs(item, resolved, missing);
            }
        }
        Value::Object(map) => {
            for value in map.values() {
                collect_missing_refs(value, resolved, missing);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{JournalBackend, OpWithMeta};
    use alembic_core::{JsonMap, Key, Object};
    use anyhow::anyhow;
    use anyhow::Result;
    use serde_json::json;
    use tempfile::tempdir;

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
                Mode::Fatal => Err(anyhow!("boom")),
                Mode::RetryThenOk => Ok(AppliedOp {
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
    async fn a_loop_failure_converts_into_the_drivers_own_error() {
        let done = create_op(Uid::from_u128(1));
        let dir = tempdir().unwrap();
        let mut journal =
            Journal::load_or_create_with_file(dir.path(), "test", std::slice::from_ref(&done))
                .await
                .unwrap();
        journal.mark_op_as_done(&done, None).await.unwrap();

        // the journal records an op this run was not given
        let err = apply_non_delete_with_retries(&[], Some(&mut journal), &mut OwnErrorDriver)
            .await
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

    #[tokio::test]
    async fn erratic_driver_with_shuffled_ops() {
        let mut ops = Vec::new();
        for i in 1..10 {
            ops.push(create_op(Uid::from_u128(i)));
        }

        ops.reverse();

        let mut driver = ErraticDriver {
            countdown_to_crash: 5,
            applied_ops: vec![],
        };
        let dir = tempdir().unwrap();
        let mut journal = Journal::load_or_create_with_file(dir.path(), "erratic_driver", &ops)
            .await
            .unwrap();

        apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .expect_err("should fail (on fifth op applied this run)");
        assert_eq!(driver.applied_ops.len(), 4);
        assert!(!journal.is_completed());

        ops.rotate_left(2);

        // turn off crashing
        driver.countdown_to_crash = 99999;
        _ = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap();

        let mut applied_uids = driver.applied_ops.iter().map(|a| a.uid).collect::<Vec<_>>();
        applied_uids.sort();
        let mut op_uids = ops.iter().map(|op| op.uid()).collect::<Vec<_>>();
        op_uids.sort();
        assert_eq!(applied_uids, op_uids,);
        assert!(journal.is_completed());
    }

    #[tokio::test]
    async fn fatal_error_reports_the_journal_and_that_a_re_run_resumes() {
        let ops = vec![
            create_op(Uid::from_u128(1)),
            create_op(Uid::from_u128(2)),
            create_op(Uid::from_u128(3)),
        ];
        let dir = tempdir().unwrap();
        let journal_path = Journal::stable_file_name(dir.path(), "notice", &ops);
        let mut driver = ErraticDriver {
            countdown_to_crash: 2,
            applied_ops: vec![],
        };
        let mut journal = Journal::load_or_create_with_file(dir.path(), "notice", &ops)
            .await
            .unwrap();

        let err = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .expect_err("should fail on the second op");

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
    }

    #[tokio::test]
    async fn a_failure_before_any_op_applied_is_returned_unchanged() {
        // an unreachable backend fails on the first op: there is no progress to describe.
        let ops = vec![create_op(Uid::from_u128(1)), create_op(Uid::from_u128(2))];
        let dir = tempdir().unwrap();
        let mut driver = TestDriver {
            attempts: 0,
            mode: Mode::Fatal,
        };
        let mut journal = Journal::load_or_create_with_file(dir.path(), "cold", &ops)
            .await
            .unwrap();

        let err = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .expect_err("should fail on the first op");

        assert_eq!(format!("{err:#}"), "boom");
    }

    #[tokio::test]
    async fn an_external_caller_driving_the_retry_loop_leaves_nothing_to_resume() {
        // the sdk surface an out-of-tree adapter builds against, with its own journal: the
        // file is this caller's to clean up.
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
            apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
                .await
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
        let (result, _) = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap();

        assert_eq!(
            driver.applied_ops.len(),
            2,
            "the backend is written to again"
        );
        assert!(result.resumed.is_empty(), "nothing was resumed");
    }

    #[tokio::test]
    async fn a_retry_loop_journal_dropped_without_finish_stays_for_the_re_run() {
        // the same caller, its deletes not through.
        let ops = vec![create_op(Uid::from_u128(1))];
        let dir = tempdir().unwrap();
        let journal_path = Journal::stable_file_name(dir.path(), "external", &ops);
        let mut driver = ErraticDriver {
            countdown_to_crash: 99999,
            applied_ops: vec![],
        };
        let mut journal = Journal::load_or_create_with_file(dir.path(), "external", &ops)
            .await
            .unwrap();

        drop(
            apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
                .await
                .unwrap(),
        );

        assert!(journal_path.exists(), "a re-run has to find it");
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

    /// records each call: `batch:<uids>`, `op:<uid>`, or `resume:<uid>` per op handed back.
    struct BatchDriver {
        size: usize,
        // the size for creates once a batch got no answer
        after_unanswered: usize,
        refuse_batches: bool,
        // a batch answers for one op fewer than it was given
        short_batches: bool,
        // the batch holding this op gets no answer, nor does the op on its own
        unanswered: Option<u128>,
        adopts_by_key: bool,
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
            if Some(op.uid().as_u128()) == self.unanswered {
                return Err(anyhow!("no answer"));
            }
            Ok(Self::applied(op))
        }

        fn is_retryable(&self, _err: &anyhow::Error) -> bool {
            false
        }

        fn batch_size(&self) -> usize {
            self.size
        }

        fn batch_size_after_unanswered(&self, _pending: &[Op]) -> usize {
            self.after_unanswered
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
            if ops
                .iter()
                .any(|op| Some(op.uid().as_u128()) == self.unanswered)
            {
                return Err(anyhow!("no answer"));
            }
            let answered = ops.len() - usize::from(self.short_batches);
            Ok(ops[..answered].iter().map(Self::applied).collect())
        }

        fn outcome_unknown(&self, err: &anyhow::Error) -> bool {
            err.to_string() == "no answer"
        }

        fn adopts_by_key(&self) -> bool {
            self.adopts_by_key
        }

        fn resume(&mut self, resumed: &[AppliedOp]) {
            self.calls.extend(
                resumed
                    .iter()
                    .map(|op| format!("resume:{}", op.uid.as_u128())),
            );
        }
    }

    #[tokio::test]
    async fn runs_of_one_type_and_kind_go_in_batches_and_are_journaled() {
        let ops = vec![
            create_of(1, "a"),
            create_of(2, "a"),
            create_of(3, "a"),
            create_of(4, "b"),
            create_of(5, "a"),
            create_of(6, "a"),
        ];
        let dir = tempdir().unwrap();
        let mut journal = Journal::load_or_create_with_file(dir.path(), "batches", &ops)
            .await
            .unwrap();
        let mut driver = BatchDriver {
            size: 2,
            after_unanswered: 2,
            refuse_batches: false,
            short_batches: false,
            unanswered: None,
            adopts_by_key: true,
            calls: vec![],
        };

        let (result, _) = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap();

        assert_eq!(
            driver.calls,
            ["batch:1,2", "op:3", "op:4", "batch:5,6"],
            "plan order holds: a run longer than the batch size splits, and a run of one goes on its own"
        );
        assert_eq!(result.applied.len(), 6);
        assert_eq!(journal.done_ops_count(), 6);
    }

    #[tokio::test]
    async fn the_driver_is_handed_what_an_earlier_run_applied_before_the_first_op() {
        let ops = vec![create_of(1, "a"), create_of(2, "a")];
        let dir = tempdir().unwrap();
        let mut journal = Journal::load_or_create_with_file(dir.path(), "handed", &ops)
            .await
            .unwrap();
        journal
            .mark_op_as_done(&ops[0], Some(&BackendId::Int(1)))
            .await
            .unwrap();
        let mut driver = BatchDriver {
            size: 1,
            after_unanswered: 1,
            refuse_batches: false,
            short_batches: false,
            unanswered: None,
            adopts_by_key: true,
            calls: vec![],
        };

        let (_, _journal) = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.calls, ["resume:1", "op:2"]);
    }

    #[tokio::test]
    async fn a_failed_batch_applies_each_of_its_ops_on_its_own() {
        let ops = vec![create_of(1, "a"), create_of(2, "a")];
        let mut driver = BatchDriver {
            size: 10,
            after_unanswered: 10,
            refuse_batches: true,
            short_batches: false,
            unanswered: None,
            adopts_by_key: true,
            calls: vec![],
        };

        let (result, _) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.calls, ["batch:1,2", "op:1", "op:2"]);
        assert_eq!(result.applied.len(), 2);
    }

    #[tokio::test]
    async fn an_unanswered_batch_stops_the_loop() {
        let ops: Vec<Op> = (1..=5).map(|uid| create_of(uid, "a")).collect();
        let dir = tempdir().unwrap();
        let mut journal = Journal::load_or_create_with_file(dir.path(), "unanswered", &ops)
            .await
            .unwrap();
        let mut driver = BatchDriver {
            size: 2,
            after_unanswered: 2,
            refuse_batches: false,
            short_batches: false,
            unanswered: Some(3),
            adopts_by_key: true,
            calls: vec![],
        };

        let err = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap_err();

        assert_eq!(driver.calls, ["batch:1,2", "batch:3,4"]);
        assert!(matches!(
            err.downcast_ref::<RetryApplyError>(),
            Some(RetryApplyError::Interrupted {
                applied: 2,
                total: 5,
                ..
            })
        ));
        assert!(format!("{err:#}").contains("no answer"), "{err:#}");
    }

    /// the run that stopped at a batch, then one of a driver that lowers the size for it,
    /// and one of a driver that does not.
    #[tokio::test]
    async fn creates_go_in_smaller_batches_once_one_got_no_answer() {
        let update = |uid| match create_of(uid, "a") {
            Op::Create {
                uid,
                type_name,
                desired,
            } => Op::Update {
                uid,
                type_name,
                desired,
                changes: vec![],
                backend_id: None,
            },
            _ => unreachable!(),
        };
        let mut ops: Vec<Op> = (1..=6).map(|uid| create_of(uid, "a")).collect();
        ops.extend([update(7), update(8)]);
        for (after_unanswered, expected) in [
            (
                1,
                vec![
                    "resume:1",
                    "resume:2",
                    "op:3",
                    "op:4",
                    "op:5",
                    "op:6",
                    "batch:7,8",
                ],
            ),
            (
                2,
                vec![
                    "resume:1",
                    "resume:2",
                    "batch:3,4",
                    "batch:5,6",
                    "batch:7,8",
                ],
            ),
        ] {
            let dir = tempdir().unwrap();
            let run = |unanswered| {
                let (dir, ops) = (dir.path().to_owned(), ops.clone());
                async move {
                    let mut journal = Journal::load_or_create_with_file(&dir, "smaller", &ops)
                        .await
                        .unwrap();
                    let mut driver = BatchDriver {
                        size: 2,
                        after_unanswered,
                        refuse_batches: false,
                        short_batches: false,
                        unanswered,
                        adopts_by_key: true,
                        calls: vec![],
                    };
                    let applied =
                        apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
                            .await
                            .is_ok();
                    (applied, driver.calls)
                }
            };

            let (applied, calls) = run(Some(3)).await;
            assert!(!applied);
            assert_eq!(calls, ["batch:1,2", "batch:3,4"]);
            let (applied, calls) = run(None).await;
            assert!(applied);
            assert_eq!(calls, expected);
        }
    }

    /// keeps nothing, and refuses a record of an unanswered batch.
    #[derive(Debug)]
    struct RefusingBackend;

    #[async_trait]
    impl JournalBackend for RefusingBackend {
        async fn load(&mut self, _key: &str) -> Result<Option<Vec<OpWithMeta>>, JournalError> {
            Ok(None)
        }

        async fn write_all(&mut self, _key: &str, _ops: &[OpWithMeta]) -> Result<(), JournalError> {
            Ok(())
        }

        async fn append_done(
            &mut self,
            _index: usize,
            _backend_id: Option<&BackendId>,
        ) -> Result<(), JournalError> {
            Ok(())
        }

        async fn append_unanswered(&mut self, _indexes: &[usize]) -> Result<(), JournalError> {
            Err(JournalError::NotOpen)
        }

        async fn delete(self: Box<Self>) -> Result<(), JournalError> {
            Ok(())
        }

        fn description(&self) -> String {
            "nowhere".to_owned()
        }
    }

    #[tokio::test]
    async fn a_journal_that_refuses_the_record_does_not_hide_why_the_run_stopped() {
        let ops = vec![create_of(1, "a"), create_of(2, "a")];
        let mut journal =
            Journal::load_or_create_with_key(Box::new(RefusingBackend), "refusing", &ops)
                .await
                .unwrap();
        let mut driver = BatchDriver {
            size: 2,
            after_unanswered: 2,
            refuse_batches: false,
            short_batches: false,
            unanswered: Some(1),
            adopts_by_key: true,
            calls: vec![],
        };
        let err = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "no answer");
    }

    /// in a batch or alone, as the first op or after others.
    #[tokio::test]
    async fn without_adoption_an_unanswered_op_promises_no_resume() {
        let ops: Vec<Op> = (1..=3).map(|uid| create_of(uid, "a")).collect();
        for (size, unanswered, done) in [(2, 1, 0), (1, 1, 0), (2, 3, 2), (1, 2, 1)] {
            let dir = tempdir().unwrap();
            let path = Journal::stable_file_name(dir.path(), "twins", &ops);
            let mut journal = Journal::load_or_create_with_file(dir.path(), "twins", &ops)
                .await
                .unwrap();
            let mut driver = BatchDriver {
                size,
                after_unanswered: size,
                refuse_batches: false,
                short_batches: false,
                unanswered: Some(unanswered),
                adopts_by_key: false,
                calls: vec![],
            };

            let err = apply_non_delete_with_retries(&ops, Some(&mut journal), &mut driver)
                .await
                .unwrap_err();

            let expected = match done {
                0 => "apply stopped, and running the same plan again could create objects twice: \
                      no answer"
                    .to_string(),
                done => format!(
                    "apply stopped after {done} of 3 create/update operations, and running the \
                     same plan again could create objects twice; the journal at {} records what \
                     was applied: no answer",
                    path.display()
                ),
            };
            assert_eq!(format!("{err:#}"), expected);
            assert!(matches!(
                err.downcast_ref::<RetryApplyError>(),
                Some(RetryApplyError::Unrepeatable { .. })
            ));
        }
    }

    #[tokio::test]
    async fn a_batch_answering_for_fewer_ops_applies_each_of_its_ops_on_its_own() {
        let ops = vec![create_of(1, "a"), create_of(2, "a")];
        let mut driver = BatchDriver {
            size: 10,
            after_unanswered: 10,
            refuse_batches: false,
            short_batches: true,
            unanswered: None,
            adopts_by_key: true,
            calls: vec![],
        };

        let (result, _) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.calls, ["batch:1,2", "op:1", "op:2"]);
        assert_eq!(result.applied.len(), 2);
    }

    #[tokio::test]
    async fn a_create_and_an_update_of_one_type_are_not_batched_together() {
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
            after_unanswered: 10,
            refuse_batches: false,
            short_batches: false,
            unanswered: None,
            adopts_by_key: true,
            calls: vec![],
        };

        // no journal was given, so the guard holds none to finish.
        let (_, _journal) = apply_non_delete_with_retries(&ops, None, &mut driver)
            .await
            .unwrap();

        assert_eq!(driver.calls, ["op:1", "op:2"]);
    }
}
