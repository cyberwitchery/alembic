use alembic_adapter_sdk::{AppliedOp, BackendId, Op};
use anyhow::{anyhow, Result};
use serde_json::Value;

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

/// the ids a bulk create answered with, as `read` takes them. an answer that does not hold
/// one object with an id per create is an error.
pub fn created_ids<'a, T>(
    created: &'a [Value],
    creates: usize,
    read: impl Fn(&'a Value) -> Option<T>,
) -> Result<Vec<T>> {
    if created.len() != creates {
        let created = created.len();
        return Err(anyhow!("created {created} objects for {creates} creates"));
    }
    created
        .iter()
        .map(|object| {
            let id = object.get("id").and_then(&read);
            id.ok_or_else(|| anyhow!("create returned no id"))
        })
        .collect()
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
    use serde_json::json;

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

    #[test]
    fn created_ids_refuses_an_answer_without_one_id_per_create() {
        let [first, second] = [json!({ "id": 1 }), json!({ "id": 2 })];
        let ids = |created: &[Value]| created_ids(created, 2, Value::as_u64).ok();

        assert_eq!(ids(&[first.clone(), second]), Some(vec![1, 2]));
        assert_eq!(ids(std::slice::from_ref(&first)), None);
        assert_eq!(ids(&[first, json!({ "name": "s2" })]), None);
    }
}
