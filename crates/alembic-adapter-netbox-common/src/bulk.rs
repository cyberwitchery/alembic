use alembic_adapter_sdk::{AppliedOp, BackendId, Op};

/// the backend id of an update's or delete's object, as `read` takes it: the one `op`
/// names, or else `mapped`, the one held for the object. `None` when neither reads.
pub fn known_id<'a, T>(
    op: &'a Op,
    mapped: Option<&'a BackendId>,
    read: impl Fn(&'a BackendId) -> Option<T>,
) -> Option<T> {
    let (Op::Update { backend_id, .. } | Op::Delete { backend_id, .. }) = op else {
        return None;
    };
    let named = backend_id.as_ref().and_then(&read);
    named.or_else(|| mapped.and_then(&read))
}

/// the report entry for an op that adopted nothing. a delete has no `backend_id`.
pub fn applied_op(op: &Op, backend_id: Option<BackendId>) -> AppliedOp {
    AppliedOp {
        uid: op.uid(),
        type_name: op.type_name().clone(),
        backend_id,
        adopted: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{TypeName, Uid};

    fn delete(backend_id: Option<BackendId>) -> Op {
        Op::Delete {
            uid: Uid::from_u128(1),
            type_name: TypeName::new("dcim.site"),
            key: Default::default(),
            backend_id,
            refs: Default::default(),
        }
    }

    fn int(id: &BackendId) -> Option<u64> {
        match id {
            BackendId::Int(id) => Some(*id),
            BackendId::String(_) => None,
        }
    }

    #[test]
    fn known_id_prefers_the_id_the_op_names() {
        let mapped = BackendId::Int(2);
        let id = |named| known_id(&delete(named), Some(&mapped), int);

        assert_eq!(id(Some(BackendId::Int(1))), Some(1));
        assert_eq!(id(None), Some(2));
        assert_eq!(id(Some(BackendId::String("1".to_string()))), Some(2));
        assert_eq!(known_id(&delete(None), None, int), None);
    }
}
