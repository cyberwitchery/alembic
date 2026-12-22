use crate::lift::{lift, UnresolvedRef};
use crate::pretty_printing::bullet_list;
use crate::sort_ops_for_apply;
use crate::types::{Backend, Effects, Observation, ObservedState, Observer, Plan, CANNOT_OBSERVE};
use crate::StateStore;
use alembic_adapter_sdk::{ApplyReport, Op, ProvisionReport, Tense};
use alembic_core::{Node, Schema, TypeName, Uid};
use anyhow::{anyhow, Result};
use std::collections::BTreeSet;

/// whether state has a backend binding for every declared object.
fn every_declared_object_is_bound(desired: &[Node], state: &StateStore) -> bool {
    desired.iter().all(|node| {
        state
            .backend_id(node.type_name().clone(), node.uid)
            .is_some()
    })
}

/// read the backend and bring what it returned into uid space, adopting
/// declared objects by key on the way when `adopt_by_key` is set.
pub(crate) async fn observe(
    adapter: &(dyn Observer + '_),
    schema: &Schema,
    desired: &[Node],
    state: &mut StateStore,
    detect_deletes: bool,
    adopt_by_key: bool,
) -> Result<(ObservedState, crate::types::BootstrapReport)> {
    let mut types: BTreeSet<TypeName> = desired.iter().map(|o| o.type_name().clone()).collect();
    for type_name in schema.types.keys() {
        types.insert(TypeName::new(type_name));
    }
    let types_vec: Vec<_> = types.into_iter().collect();

    // Delete detection needs the full listing. Key adoption does too while any
    // declared object is unbound. Otherwise only bound objects affect the plan.
    let bound_is_enough =
        !detect_deletes && (!adopt_by_key || every_declared_object_is_bound(desired, state));
    let observation = if bound_is_enough {
        adapter.read_bound(schema, &types_vec, state).await?
    } else {
        adapter.read(schema, &types_vec, state).await?
    };

    // an object unbound at read time answers to the uid its key derives, and so
    // does every ref to it. adoption binds declared uids, so lift again after
    // each round that adopted: a ref-keyed child only matches its declared key
    // once its parent's ref names the declared parent.
    let (mut observed, mut unresolved) = identified(&observation, state)?;
    let mut bootstrap =
        crate::bootstrap_state_from_observed(state, desired, &observed, adopt_by_key)?;
    let mut adopted = !bootstrap.adoptions.is_empty();
    let mut rebound = !bootstrap.is_empty();
    while adopted {
        (observed, unresolved) = identified(&observation, state)?;
        let more = crate::bootstrap_state_from_observed(state, desired, &observed, adopt_by_key)?;
        adopted = !more.adoptions.is_empty();
        rebound = !more.is_empty();
        bootstrap.adoptions.extend(more.adoptions);
        bootstrap.superseded.extend(more.superseded);
    }
    // the last round adopted nothing, but settling a backend id two uids were
    // bound to moves the uid it answers to.
    if rebound {
        (observed, unresolved) = identified(&observation, state)?;
    }
    // such a field equals no declared value, and the plan alone does not say why.
    for entry in &unresolved {
        tracing::warn!("plan: a reference the read returned has no uid, so its field differs from any declared value: {entry}");
    }
    Ok((observed, bootstrap))
}

/// `observation` in uid space, with the refs outside a key that have no uid.
fn identified(
    observation: &Observation,
    state: &StateStore,
) -> Result<(ObservedState, Vec<UnresolvedRef>)> {
    let lifted = lift(observation, state)?;
    let unresolved = lifted.unresolved.clone();
    Ok((lifted.identified()?, unresolved))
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
/// (`apply_journaled`); an external adapter runs its whole write first, so its report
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
                        Some(desired.key().to_string())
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

    let ordered = sort_ops_for_apply(&plan.ops);
    // a plan without the field predates it and adopted.
    let adopt_by_key = plan.adopt_by_key.unwrap_or(true);
    state.set_adopt_by_key(adopt_by_key);
    let mut apply_report = emitter.write(&plan.schema, &ordered, state).await?;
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
