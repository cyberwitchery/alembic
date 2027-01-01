use crate::pretty_printing::bullet_list;
use crate::sort_ops_for_apply;
use crate::types::{Backend, Effects, ObservedState, Observer, Plan, CANNOT_OBSERVE};
use crate::StateStore;
use alembic_adapter_sdk::{ApplyReport, BackendId, Op, ProvisionReport, Tense};
use alembic_core::{Inventory, TypeName, Uid};
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet};

/// whether state has a backend binding for every declared object.
fn every_declared_object_is_bound(inventory: &Inventory, state: &StateStore) -> bool {
    inventory.objects.iter().all(|object| {
        state
            .backend_id(object.type_name.clone(), object.uid)
            .is_some()
    })
}

/// whether the observation holds every declared object under the id state binds.
fn every_declared_object_was_read(
    inventory: &Inventory,
    state: &StateStore,
    observed: &ObservedState,
) -> bool {
    inventory.objects.iter().all(|object| {
        state
            .backend_id(object.type_name.clone(), object.uid)
            .is_some_and(|id| observed.by_backend_id(&object.type_name, &id).is_some())
    })
}

pub(crate) async fn observe(
    adapter: &(dyn Observer + '_),
    inventory: &Inventory,
    state: &mut StateStore,
    detect_deletes: bool,
    adopt_by_key: bool,
) -> Result<(ObservedState, crate::types::BootstrapReport)> {
    crate::report_to_result(crate::validate(inventory))?;
    observe_validated(adapter, inventory, state, detect_deletes, adopt_by_key).await
}

/// [`observe`] for objects validated earlier, such as a plan's, whose refs may
/// point at objects the plan does not carry.
pub(crate) async fn observe_validated(
    adapter: &(dyn Observer + '_),
    inventory: &Inventory,
    state: &mut StateStore,
    detect_deletes: bool,
    adopt_by_key: bool,
) -> Result<(ObservedState, crate::types::BootstrapReport)> {
    let mut types: BTreeSet<TypeName> = inventory
        .objects
        .iter()
        .map(|o| o.type_name.clone())
        .collect();
    for type_name in inventory.schema.types.keys() {
        types.insert(TypeName::new(type_name));
    }
    let types_vec: Vec<_> = types.into_iter().collect();

    // Delete detection needs the full listing. Key adoption does too while any
    // declared object is unbound. Otherwise only bound objects affect the plan.
    let bound_is_enough =
        !detect_deletes && (!adopt_by_key || every_declared_object_is_bound(inventory, state));
    let mut observed = if bound_is_enough {
        adapter
            .read_bound(&inventory.schema, &types_vec, state)
            .await?
    } else {
        adapter.read(&inventory.schema, &types_vec, state).await?
    };
    // an id that is gone may be an object recreated under another, which only the
    // full listing shows. before the guard: a ref to that object can still be a
    // backend id in the bound read.
    if bound_is_enough
        && adopt_by_key
        && !every_declared_object_was_read(inventory, state, &observed)
    {
        observed = adapter.read(&inventory.schema, &types_vec, state).await?;
    }
    guard_observation(&observed, &inventory.schema)?;

    // refs to an object unbound at read time carry the uid its key derives.
    // adoption binds declared uids, so point those refs at them, and adopt again
    // while that re-keys objects: a ref-keyed child only matches its declared key
    // once its parent's ref does.
    let read_uids = crate::refs::read_uids(&observed, state);
    let mut bootstrap =
        crate::bootstrap_state_from_observed(state, &inventory.objects, &observed, adopt_by_key)?;
    // the uid adoption gave to one object can be the one another was read as, so every
    // round starts from the refs as they were read. moved twice, a ref names the other one.
    let read = observed.clone();
    loop {
        let rebound =
            crate::refs::rebind_adopted_refs(&read, &read_uids, &inventory.schema, state)?;
        let keys_changed = rebound
            .objects()
            .zip(observed.objects())
            .any(|(now, before)| now.key != before.key);
        observed = rebound;
        if !keys_changed {
            break;
        }
        let more = crate::bootstrap_state_from_observed(
            state,
            &inventory.objects,
            &observed,
            adopt_by_key,
        )?;
        if more.adoptions.is_empty() {
            break;
        }
        bootstrap.adoptions.extend(more.adoptions);
        bootstrap.superseded.extend(more.superseded);
    }
    Ok((observed, bootstrap))
}

/// refuse a read plan and apply cannot take: a ref-typed field holding a backend
/// id. an [`ObservedState`] holds one object per type and backend id by
/// construction; key ambiguity, refs to objects the read left out, and types or
/// fields the schema does not declare are data. the conformance runner holds
/// adapter reads to this too.
pub fn guard_observation(observed: &ObservedState, schema: &alembic_core::Schema) -> Result<()> {
    crate::refs::refuse_backend_id_refs(observed, schema)
}

/// gate provisioning on the adapter's schema preview, for `apply`. `None` is the adapter reporting
/// it cannot preview, which refuses: an unpreviewable delete is the case the gate exists for.
pub fn guard_schema_provisioning(
    preview: Option<ProvisionReport>,
    allow_delete: bool,
) -> Result<()> {
    match preview {
        Some(preview) => guard_schema_deletes(&preview, allow_delete),
        None if allow_delete => Ok(()),
        None => Err(anyhow!(
            "this backend cannot preview schema, so the --allow-delete gate cannot run; \
             implement preview_schema, or re-run with --allow-delete to provision unpreviewed"
        )),
    }
}

/// refuse destructive schema provisioning (deleting custom object types/fields
/// the inventory no longer declares) unless `allow_delete` is set. these deletes
/// cascade to their objects on the backend, so they are gated behind the same
/// flag as object deletes. `preview` is the read-only schema preview that `apply`
/// computes.
pub(crate) fn guard_schema_deletes(preview: &ProvisionReport, allow_delete: bool) -> Result<()> {
    if allow_delete {
        return Ok(());
    }
    // destructured without `..`, like the folds on the type: a category added
    // later has to be classified as destructive or not, rather than default to
    // not and provision past this gate in silence.
    let ProvisionReport {
        created_fields: _,
        // not destructive: an update only writes properties the schema declares,
        // and never blanks one it does not.
        updated_fields: _,
        created_tags: _,
        created_object_types: _,
        created_object_fields: _,
        updated_object_fields: _,
        deprecated_object_types: _,
        deprecated_object_fields: _,
        deleted_object_types,
        deleted_object_fields,
    } = preview;
    // named, not counted: a delete cascades, and the count alone leaves no way
    // to find out what it took short of running it.
    let doomed: Vec<String> = deleted_object_types
        .iter()
        .map(|name| format!("type {name}"))
        .chain(
            deleted_object_fields
                .iter()
                .map(|name| format!("field {name}")),
        )
        .collect();
    if !doomed.is_empty() {
        return Err(anyhow!(
            "provisioning would delete schema; re-run with --allow-delete:\n{}",
            bullet_list(&doomed)
        ));
    }
    Ok(())
}

/// refuse an apply without `--provision` when the backend's schema preview has
/// changes, or cannot be given: its ops would be written against unchecked schema.
pub fn guard_unprovisioned_schema(preview: Option<ProvisionReport>) -> Result<()> {
    let Some(preview) = preview else {
        return Err(anyhow!(
            "this backend cannot preview schema, so apply cannot tell whether the plan \
             needs provisioning; re-run with --provision --allow-delete to provision unpreviewed"
        ));
    };
    if preview.is_empty() {
        return Ok(());
    }
    let pending: Vec<String> = preview
        .named_changes(Tense::Would)
        .into_iter()
        .map(|(label, name)| format!("{label} {name}"))
        .collect();
    Err(anyhow!(
        "plan needs schema provisioning; re-run with --provision:\n{}",
        bullet_list(&pending)
    ))
}

/// refuse a plan made for the other kind of backend: an `emit` plan creates
/// every declared object without having observed any, and a `drive` plan diffs
/// against an observation a write-only backend cannot make. a plan without
/// `effects` predates the field and is applied as before.
fn guard_effects(backend: &Backend, plan: &Plan) -> Result<()> {
    let (Some(planned), Some(actual)) = (plan.effects, backend.effects()) else {
        return Ok(());
    };
    if planned == actual {
        return Ok(());
    }
    let describe = |effects| match effects {
        Effects::Emit => "a write-only backend (`effects: emit`)",
        Effects::Drive => "a read+write backend (`effects: drive`)",
    };
    Err(anyhow!(
        "plan was made against {}, but this is {}; re-run `alembic plan` against this backend",
        describe(planned),
        describe(actual)
    ))
}

/// refuse a drift report over a backend that cannot observe. the report asserts
/// what the backend holds, and a write-only backend is planned against an empty
/// observation, so every declared object would be reported absent from a backend
/// nothing ever read. `import` refuses the same situation for the same reason.
pub fn guard_drift_report(backend: &Backend) -> Result<()> {
    match backend {
        Backend::Observer(_) | Backend::Adapter(_) => Ok(()),
        Backend::Emitter(_) => Err(anyhow!(
            "{CANNOT_OBSERVE}, so there is no drift to report. run `alembic plan` \
             without --report to see what apply would emit"
        )),
    }
}

/// refuse a write report naming an op the write was not handed. every entry goes
/// into state, so one outside the plan would rebind an object nothing planned.
fn guard_report_ops(report: &ApplyReport, ops: &[Op]) -> Result<()> {
    let planned: BTreeSet<(&TypeName, Uid)> =
        ops.iter().map(|op| (op.type_name(), op.uid())).collect();
    let stray: Vec<String> = report
        .resumed
        .iter()
        .chain(&report.applied)
        .filter(|applied| !planned.contains(&(&applied.type_name, applied.uid)))
        .map(|applied| format!("{} {}", applied.type_name, applied.uid))
        .collect();
    if stray.is_empty() {
        return Ok(());
    }
    Err(anyhow!(
        "the backend reported ops this plan does not hold, so apply binds nothing from \
         this write:\n{}",
        bullet_list(&stray)
    ))
}

/// refuse a write that bound a create to an existing object of the same key when
/// the plan does not adopt by key. the built-in writers are refused at that create
/// (`AdoptionGate`); an external adapter runs its whole write first, so its report
/// is checked here, before anything in it is bound.
fn guard_key_adoption(report: &ApplyReport, ops: &[Op], adopt_by_key: bool) -> Result<()> {
    if adopt_by_key {
        return Ok(());
    }
    let refused: Vec<String> = report
        .resumed
        .iter()
        .chain(&report.applied)
        .filter(|applied| applied.adopted)
        .map(|applied| {
            let key = ops
                .iter()
                .find_map(|op| match op {
                    Op::Create { uid, desired, .. } if *uid == applied.uid => {
                        Some(alembic_core::key_string(&desired.key))
                    }
                    _ => None,
                })
                .unwrap_or_else(|| applied.uid.to_string());
            let backend_id = applied
                .backend_id
                .as_ref()
                .map_or_else(|| "unknown".to_string(), ToString::to_string);
            format!("{} {key} -> backend id {backend_id}", applied.type_name)
        })
        .collect();
    if refused.is_empty() {
        return Ok(());
    }
    Err(anyhow!(
        "the write met an existing object of the same key for these creates, and the plan \
         was made with --no-adopt, so apply binds nothing from this write:\n{}",
        bullet_list(&refused)
    ))
}

pub(crate) async fn apply(
    backend: &Backend,
    plan: &Plan,
    state: &mut StateStore,
    allow_delete: bool,
    provision: bool,
    in_place: Option<BTreeMap<(Uid, TypeName), BackendId>>,
) -> Result<ApplyReport> {
    guard_effects(backend, plan)?;
    if !allow_delete {
        let has_delete = plan.ops.iter().any(|op| matches!(op, Op::Delete { .. }));
        if has_delete {
            return Err(anyhow!(
                "plan contains delete operations; re-run with --allow-delete"
            ));
        }
    }

    let emitter = backend.emitter()?;

    let provision_report = if provision {
        // schema provisioning can delete custom object types/fields the inventory no
        // longer declares, cascading to their objects on the backend; gate it behind
        // the same flag as object deletes. the plan's schema_preview is only a cheap
        // early gate when a caller populated it: planner::plan hard-codes None and a
        // library caller may apply with None, so it cannot be the authoritative
        // gate. the self-preview below is.
        if let Some(preview) = &plan.schema_preview {
            guard_schema_deletes(preview, allow_delete)?;
        }

        // authoritative gate: self-preview at the chokepoint before ensure_schema, so
        // no caller can forget. an Err fails closed rather than provision blind, and
        // so does a `None` preview.
        if !allow_delete {
            guard_schema_provisioning(emitter.preview_schema(&plan.schema).await?, allow_delete)?;
        }
        Some(emitter.ensure_schema(&plan.schema).await?)
    } else {
        guard_unprovisioned_schema(emitter.preview_schema(&plan.schema).await?)?;
        None
    };

    let ordered = sort_ops_for_apply(&plan.ops, &plan.schema);
    // a plan without the field predates it and adopted.
    let adopt_by_key = plan.adopt_by_key.unwrap_or(true);
    state.set_adopt_by_key(adopt_by_key);
    state.set_in_place(in_place);
    let written = emitter.write(&plan.schema, &ordered, state).await;
    state.set_in_place(None);
    let mut apply_report = written?;
    guard_report_ops(&apply_report, &ordered)?;
    guard_key_adoption(&apply_report, &ordered, adopt_by_key)?;

    if let Some(provision_report) = provision_report {
        // write provisions too: tags come from the plan's ops, so only the write pass
        // knows them. merging keeps both passes instead of the schema pass winning.
        apply_report.provision.merge(provision_report);
    }

    // ops an interrupted run applied: their mappings exist nowhere else, since it
    // never reached a state save. only ever set one, never clear on a `None` -- a
    // journal written before ids were recorded has `None` throughout.
    for applied in &apply_report.resumed {
        if let Some(backend_id) = &applied.backend_id {
            state.set_backend_id(applied.type_name.clone(), applied.uid, backend_id.clone());
        }
    }

    for applied in &apply_report.applied {
        if let Some(backend_id) = &applied.backend_id {
            state.set_backend_id(applied.type_name.clone(), applied.uid, backend_id.clone());
        } else {
            state.remove_backend_id(applied.type_name.clone(), applied.uid);
        }
    }

    Ok(apply_report)
}
