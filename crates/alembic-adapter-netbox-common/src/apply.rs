use crate::{Backend, BackendKey};
use alembic_adapter_sdk::apply_retry::{
    describe_missing_refs, is_missing_ref_error, JournalGuard, RetryApplyDriver,
};
use alembic_adapter_sdk::{AppliedOp, Op};
use alembic_core::Uid;
use alembic_engine::{apply_non_delete_journaled, StateStore};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use std::collections::BTreeMap;

type Id<W> = <<W as Writer>::Backend as Backend>::Id;

#[async_trait]
pub trait Writer: Send + Sync {
    type Backend: Backend;

    async fn create(
        &self,
        op: &Op,
        resolved: &mut BTreeMap<Uid, Id<Self>>,
    ) -> Result<(Id<Self>, bool)>;

    async fn update(&self, op: &Op, resolved: &BTreeMap<Uid, Id<Self>>) -> Result<Id<Self>>;

    fn batch_size(&self) -> usize {
        1
    }

    async fn create_batch(
        &self,
        ops: &[Op],
        resolved: &mut BTreeMap<Uid, Id<Self>>,
    ) -> Result<Vec<Id<Self>>> {
        let mut ids = Vec::with_capacity(ops.len());
        for op in ops {
            ids.push(self.create(op, resolved).await?.0);
        }
        Ok(ids)
    }

    async fn update_batch(
        &self,
        ops: &[Op],
        resolved: &BTreeMap<Uid, Id<Self>>,
    ) -> Result<Vec<Id<Self>>> {
        let mut ids = Vec::with_capacity(ops.len());
        for op in ops {
            ids.push(self.update(op, resolved).await?);
        }
        Ok(ids)
    }
}

struct ApplyDriver<'a, W: Writer> {
    writer: &'a W,
    resolved: &'a mut BTreeMap<Uid, Id<W>>,
}

fn applied(op: &Op, backend_id: Option<impl BackendKey>, adopted: bool) -> AppliedOp {
    AppliedOp {
        uid: op.uid(),
        type_name: op.type_name().clone(),
        backend_id: backend_id.map(BackendKey::into_backend),
        adopted,
    }
}

#[async_trait]
impl<W: Writer> RetryApplyDriver for ApplyDriver<'_, W> {
    type Error = anyhow::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
        match op {
            Op::Create { .. } => self
                .writer
                .create(op, self.resolved)
                .await
                .map(|(backend_id, adopted)| applied(op, Some(backend_id), adopted)),
            Op::Update { .. } => self
                .writer
                .update(op, self.resolved)
                .await
                .map(|backend_id| applied(op, Some(backend_id), false)),
            Op::Delete { .. } => unreachable!("delete ops filtered before retry"),
        }
    }

    fn is_retryable(&self, err: &anyhow::Error) -> bool {
        is_missing_ref_error(err.as_ref())
    }

    fn batch_size(&self) -> usize {
        self.writer.batch_size()
    }

    async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
        let ids = match ops.first() {
            Some(Op::Create { .. }) => self.writer.create_batch(ops, self.resolved).await?,
            Some(Op::Update { .. }) => self.writer.update_batch(ops, self.resolved).await?,
            _ => return Err(anyhow!("a batch holds creates or updates")),
        };
        Ok(ops
            .iter()
            .zip(ids)
            .map(|(op, id)| applied(op, Some(id), false))
            .collect())
    }

    fn resume(&mut self, resumed: &[AppliedOp]) {
        for op in resumed {
            if let Some(id) = op.backend_id.as_ref().and_then(Id::<W>::from_backend) {
                self.resolved.insert(op.uid, id);
            }
        }
    }
}

pub struct NonDeletes {
    pub applied: Vec<AppliedOp>,
    pub resumed: Vec<AppliedOp>,
    pub previously_applied_count: Option<usize>,
    pub journal: JournalGuard<'static>,
    pub deletes: Vec<Op>,
}

pub async fn apply_non_deletes<W: Writer>(
    state: &StateStore,
    writer: &W,
    ops: &[Op],
    resolved: &mut BTreeMap<Uid, Id<W>>,
) -> Result<NonDeletes> {
    let mut creates_updates = Vec::new();
    let mut deletes = Vec::new();
    for op in ops {
        if let Op::Create { uid, .. } = op {
            resolved.remove(uid);
        }
        match op {
            Op::Delete { .. } => deletes.push(op.clone()),
            _ => creates_updates.push(op.clone()),
        }
    }

    let mut driver = ApplyDriver { writer, resolved };
    let (retry_result, previously_applied_count, journal) =
        apply_non_delete_journaled(state, W::Backend::NAME, &creates_updates, &mut driver).await?;

    if !retry_result.pending.is_empty() {
        let missing = describe_missing_refs(&retry_result.pending, resolved);
        return Err(anyhow!("unresolved references: {missing}"));
    }

    let mut applied = Vec::new();
    for applied_op in retry_result.applied {
        if let Some(backend_id) = applied_op
            .backend_id
            .as_ref()
            .and_then(Id::<W>::from_backend)
        {
            resolved.insert(applied_op.uid, backend_id);
        }
        applied.push(applied_op);
    }

    Ok(NonDeletes {
        applied,
        resumed: retry_result.resumed,
        previously_applied_count,
        journal,
        deletes,
    })
}
