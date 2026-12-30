//! apply's check that the backend still holds what a plan was diffed against.

use crate::state::StateStore;
use crate::types::{Backend, Plan};
use alembic_adapter_sdk::{BackendId, FieldChange, Op, StateData, Tense};
use alembic_core::{key_string, Inventory, Key, Object, TypeName, Uid};
use anyhow::Result;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use thiserror::Error;

/// the backend moved since the plan was made: applying it would overwrite or
/// collide with what changed. each line names an object and what moved, or a schema
/// change the plan does not list.
#[derive(Debug, Error)]
pub struct StalePlan {
    pub changed: Vec<String>,
}

impl fmt::Display for StalePlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "the backend changed since the plan was made; re-run `alembic plan` and review it again:"
        )?;
        write!(f, "{}", crate::bullet_list(&self.changed))
    }
}

/// refuse a plan the backend has moved away from. the plan's objects are
/// diffed again against the backend as it is now, on a copy of the state and
/// with the plan's key adoption. every op that diff needs must be in the plan,
/// with the same `from` values.
///
/// an op the diff no longer needs was applied already (an interrupted run, or
/// the same edit made by hand), which is not a conflict, unless it updates an
/// object since recreated under another backend id (`recreated`). deletes and the objects
/// of a write-only backend are not checked. the schema comes first, see
/// [`guard_unlisted_schema`].
pub async fn guard_stale_plan(backend: &Backend, plan: &Plan, state: &StateStore) -> Result<()> {
    creates_in_place(backend, plan, state).await.map(drop)
}

/// refuse a plan when provisioning its schema would now do something its schema preview
/// does not list, since nobody was shown that. a listed change that is no longer needed is
/// not a conflict. a plan without a preview has no list to hold the backend to, and a
/// backend that cannot preview is left to apply's own gates.
pub async fn guard_unlisted_schema(backend: &Backend, plan: &Plan) -> Result<()> {
    let (Some(listed), Ok(emitter)) = (&plan.schema_preview, backend.emitter()) else {
        return Ok(());
    };
    let Some(needed) = emitter.preview_schema(&plan.schema).await? else {
        return Ok(());
    };
    let listed = listed.named_changes(Tense::Would);
    let changed: Vec<String> = needed
        .named_changes(Tense::Would)
        .into_iter()
        .filter(|change| !listed.contains(change))
        .map(|(label, name)| format!("provisioning {label} {name}, which the plan does not list"))
        .collect();
    if changed.is_empty() {
        Ok(())
    } else {
        Err(StalePlan { changed }.into())
    }
}

/// `guard_stale_plan`, handing back what it found out on the way: the plan's creates
/// whose objects are on the backend already, with their backend ids.
pub(crate) async fn creates_in_place(
    backend: &Backend,
    plan: &Plan,
    state: &StateStore,
) -> Result<BTreeMap<(Uid, TypeName), BackendId>> {
    guard_unlisted_schema(backend, plan).await?;
    let Ok(observer) = backend.observer() else {
        return Ok(BTreeMap::new());
    };
    let planned = planned_objects(&plan.ops);
    if planned.is_empty() {
        return Ok(BTreeMap::new());
    }
    let objects: Vec<Object> = planned.values().map(|&object| object.clone()).collect();
    let inventory = Inventory {
        schema: plan.schema.clone(),
        scope: None,
        objects,
    };
    let mut scratch = StateStore::new(
        None,
        StateData {
            mappings: state.all_mappings().clone(),
        },
    );
    // adopt by key only if the plan did. bound objects re-diff either way.
    // a plan without the field predates it and adopted.
    let adopt_by_key = plan.adopt_by_key.unwrap_or(true);
    let (observed, bootstrap) =
        crate::pipeline::observe_validated(observer, &inventory, &mut scratch, false, adopt_by_key)
            .await?;
    let now = crate::planner::plan_with_bootstrap(
        &inventory.objects,
        &observed,
        &scratch,
        &inventory.schema,
        None,
        false,
        adopt_by_key,
        &bootstrap,
    )?;

    let needed: BTreeSet<_> = now
        .ops
        .iter()
        .map(|op| (op.uid(), op.type_name()))
        .collect();
    let unneeded = plan
        .ops
        .iter()
        .filter(|op| !needed.contains(&(op.uid(), op.type_name())));
    let changed: Vec<String> = now
        .ops
        .iter()
        .filter_map(|op| moved(op, &plan.ops))
        .chain(unneeded.filter_map(|op| recreated(op, &scratch)))
        .collect();
    if !changed.is_empty() {
        return Err(StalePlan { changed }.into());
    }
    let missing: BTreeSet<_> = creates(&now.ops).collect();
    Ok(creates(&plan.ops)
        .filter(|create| !missing.contains(create))
        .filter_map(|(uid, type_name)| {
            let backend_id = scratch.backend_id(type_name.clone(), uid)?;
            Some(((uid, type_name.clone()), backend_id))
        })
        .collect())
}

/// the uid and type of each create in `ops`.
fn creates(ops: &[Op]) -> impl Iterator<Item = (Uid, &TypeName)> {
    ops.iter()
        .filter(|op| matches!(op, Op::Create { .. }))
        .map(|op| (op.uid(), op.type_name()))
}

/// the object each create or update writes, by uid and type. a uid created and
/// then updated (a deferred ref) writes the update's, which carries every field.
fn planned_objects(ops: &[Op]) -> BTreeMap<(Uid, TypeName), &Object> {
    let mut objects = BTreeMap::new();
    for op in ops {
        match op {
            Op::Create {
                uid,
                type_name,
                desired,
            } => {
                objects.entry((*uid, type_name.clone())).or_insert(desired);
            }
            Op::Update {
                uid,
                type_name,
                desired,
                ..
            } => {
                objects.insert((*uid, type_name.clone()), desired);
            }
            Op::Delete { .. } => {}
        }
    }
    objects
}

/// what moved, when the plan holds no op covering `needed`.
fn moved(needed: &Op, planned: &[Op]) -> Option<String> {
    let same_object = |op: &&Op| op.uid() == needed.uid() && op.type_name() == needed.type_name();
    let create = planned
        .iter()
        .filter(same_object)
        .find(|op| matches!(op, Op::Create { .. }));
    let update = planned.iter().filter(same_object).find_map(|op| match op {
        Op::Update {
            changes,
            backend_id,
            ..
        } => Some((changes, backend_id)),
        _ => None,
    });
    match needed {
        Op::Create {
            type_name, desired, ..
        } => match create {
            Some(_) => None,
            None => Some(format!(
                "{type_name} {} no longer exists on the backend",
                key_string(&desired.key)
            )),
        },
        Op::Update {
            type_name,
            desired,
            changes,
            backend_id,
            ..
        } => {
            let object = format!("{type_name} {}", key_string(&desired.key));
            let Some((planned_changes, planned_id)) = update else {
                return Some(match create {
                    Some(_) => format!("{object} did not exist when planned and now does"),
                    None => format!("{object} changed on the backend"),
                });
            };
            // a deferred ref's update is planned without an id, before its object exists
            if planned_id.is_some() && planned_id != backend_id {
                return Some(different_object(type_name, &desired.key));
            }
            let fields: Vec<String> = changes
                .iter()
                .filter(|change| {
                    !planned_changes.contains(change)
                        && !(planned_id.is_none() && left_out(change, planned_changes))
                })
                .map(|change| describe_field(change, planned_changes))
                .collect();
            (!fields.is_empty()).then(|| format!("{object}: {}", fields.join(", ")))
        }
        // deletes are never re-planned here
        Op::Delete { .. } => None,
    }
}

/// whether the create left this list or map of refs to the update, and the backend
/// holds nothing in it but what the plan puts there.
fn left_out(now: &FieldChange, planned: &[FieldChange]) -> bool {
    let only_wanted = match (&now.from, &now.to) {
        (Value::Array(held), Value::Array(wanted)) => held.iter().all(|item| wanted.contains(item)),
        (Value::Object(held), Value::Object(wanted)) => held
            .iter()
            .all(|(name, item)| wanted.get(name) == Some(item)),
        _ => false,
    };
    only_wanted
        && planned
            .iter()
            .any(|change| change.field == now.field && change.from.is_null())
}

/// what moved, when the diff needs nothing for an update because its object came
/// back under another id: the update still writes to the id it was planned for.
/// an update of a key field is let through, since that moves the id itself where
/// the backend's ids are the names.
fn recreated(planned: &Op, now: &StateStore) -> Option<String> {
    match planned {
        Op::Update {
            uid,
            type_name,
            desired,
            changes,
            backend_id: Some(planned_id),
        } => {
            if changes
                .iter()
                .any(|change| desired.key.contains_key(&change.field))
            {
                return None;
            }
            let bound = now.backend_id(type_name.clone(), *uid)?;
            (bound != *planned_id).then(|| different_object(type_name, &desired.key))
        }
        Op::Update {
            backend_id: None, ..
        }
        | Op::Create { .. }
        | Op::Delete { .. } => None,
    }
}

fn different_object(type_name: &TypeName, key: &Key) -> String {
    format!(
        "{type_name} {} is now a different backend object",
        key_string(key)
    )
}

fn describe_field(now: &FieldChange, planned: &[FieldChange]) -> String {
    let was = planned
        .iter()
        .find(|change| change.field == now.field)
        .map_or(&now.to, |change| &change.from);
    format!("`{}` is {}, planned against {}", now.field, now.from, was)
}
