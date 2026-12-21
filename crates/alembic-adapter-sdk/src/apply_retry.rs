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
    /// apply `ops`, of one type and kind, all or nothing: on an error none of them is
    /// applied, and the loop applies each on its own instead. the default applies them
    /// in turn, so a driver raising `batch_size` overrides this too.
    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>, Self::Error> {
        let mut applied = Vec::with_capacity(ops.len());
        for op in ops {
            applied.push(self.apply_non_delete(op).await?);
        }
        Ok(applied)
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

    while !pending.is_empty() {
        let current = std::mem::take(&mut pending);
        let applied_before = applied.len();

        for batch in batches(current, driver.batch_size()) {
            if batch.len() > 1 {
                if let Ok(applied_ops) = driver.apply_non_delete_batch(&batch).await {
                    if applied_ops.len() == batch.len() {
                        for (op, applied_op) in batch.iter().zip(applied_ops) {
                            mark_done(journal.as_deref_mut(), op, &applied_op).await?;
                            applied.push(applied_op);
                        }
                        continue;
                    }
                }
                // nothing in the batch was applied: each op goes on its own, which names
                // the one that failed and lets a missing ref wait for the next pass
            }
            for op in batch {
                match driver.apply_non_delete(&op).await {
                    Ok(applied_op) => {
                        mark_done(journal.as_deref_mut(), &op, &applied_op).await?;
                        applied.push(applied_op);
                    }
                    Err(err) if driver.is_retryable(&err) => pending.push(op),
                    Err(err) => {
                        return Err(match journal.as_deref().and_then(resumable) {
                            Some((applied, total, journal)) => RetryApplyError::Interrupted {
                                applied,
                                total,
                                journal,
                                source: err.into(),
                            }
                            .into(),
                            None => err,
                        });
                    }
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

/// `ops` in order, cut into runs of one type and kind of at most `size` ops each.
fn batches(ops: Vec<Op>, size: usize) -> Vec<Vec<Op>> {
    let mut batches: Vec<Vec<Op>> = Vec::new();
    for op in ops {
        match batches.last_mut() {
            Some(batch)
                if batch.len() < size.max(1)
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
