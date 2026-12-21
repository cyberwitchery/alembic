//! engine orchestration: load, validate, plan, apply.
//!
//! [`run_plan`] and [`run_apply`] are the engine side of `alembic plan` and
//! `alembic apply`: every plan field set, every apply guard run.

mod adapter_ops;
mod apply_retry;
mod document;
mod drift;
mod endpoint;
mod extract;
mod inflect;
mod input_error;
mod lift;
mod loader;
pub mod mapping;
mod pipeline;
mod plan_view;
mod planner;
mod predicate;
mod pretty_printing;
mod render;
mod stale;
#[cfg(feature = "starlark")]
mod starlark_transforms;
mod state;
mod state_location;
#[cfg(test)]
mod test_log;
mod transform;
mod types;
pub use alembic_adapter_sdk::yaml;
use alembic_adapter_sdk::ApplyReport;
use alembic_core::{validate_inventory, Inventory, Node, Tree, ValidationReport};
use anyhow::{Context, Result};

#[cfg(test)]
mod tests;

pub use adapter_ops::{collect_tag_names, query_filters_from_key};
pub use alembic_adapter_sdk::journal::Journal;
pub use apply_retry::{
    apply_journaled, apply_non_delete_journaled, Created, UnresolvedReferences, Writer,
};
pub use document::{explain_parse_error, DocumentKind};
pub use drift::{ChangedEntry, DriftEntry, DriftReport};
pub use endpoint::normalize_endpoint;
pub use extract::{import_inventory, ImportReport};
pub use inflect::pluralize;
pub use input_error::InputError;
pub use lift::{lift, Lifted, UnresolvedCause, UnresolvedRef};
pub use loader::{load_inventory, load_inventory_unvalidated, load_tree};
pub use pipeline::{guard_drift_report, guard_schema_provisioning, guard_unprovisioned_schema};
pub use plan_view::render_plan;
pub use planner::{select_ops, sort_ops_for_apply};
pub use pretty_printing::bullet_list;
pub use stale::{guard_stale_plan, StalePlan};
pub use state::{BackendIdentity, PostgresTlsMode, StateFile, StateLock, StateStore};
pub use state_location::{load_state, StateLocation, StateSettings};
pub use transform::{compile_map, eval_map_transform, load_map_spec, MapSpec, TransformsSpec};
pub use types::{
    Adapter, Adoption, Backend, BootstrapReport, Effects, Emitter, MatchSummary, Observation,
    ObservedObject, ObservedState, Observer, Plan, PlanSummary, SchemaPreview, StateContext,
    SupersededBinding,
};

/// validate an inventory and return the report.
pub fn validate(inventory: &Inventory) -> ValidationReport {
    validate_inventory(inventory)
}

/// helper to format a validation report into a Result.
pub fn report_to_result(report: ValidationReport) -> Result<()> {
    located_to_result(
        report
            .errors
            .into_iter()
            .map(alembic_core::LocatedError::new),
    )
}

/// helper to format a validation report into a Result, each error with the
/// place its object was written.
pub fn report_to_result_with_sources(
    report: ValidationReport,
    inventory: &Inventory,
) -> Result<()> {
    located_to_result(report.with_sources(inventory).into_iter())
}

fn located_to_result(errors: impl Iterator<Item = alembic_core::LocatedError>) -> Result<()> {
    let mut message = String::from("validation failed:\n");
    let mut failed = false;
    for error in errors {
        failed = true;
        message.push_str(&format!("- {error}\n"));
    }
    if failed {
        Err(InputError::Invalid(message).into())
    } else {
        Ok(())
    }
}

/// join an inventory with its schema into the tree the engine works on, or
/// fail with what validation reports.
pub fn join(inventory: &Inventory) -> Result<Tree> {
    match Tree::join(inventory) {
        Ok(tree) => Ok(tree),
        Err(report) => {
            report_to_result_with_sources(report, inventory)?;
            Err(InputError::Invalid("validation failed".to_string()).into())
        }
    }
}

/// `inventory` with every ref written as the uid `tree`, its join, read it as.
/// every other value stays as it is written.
pub(crate) fn with_refs_as_joined(mut inventory: Inventory, tree: &Tree) -> Inventory {
    for object in &mut inventory.objects {
        let Some(node) = tree.get(object.uid) else {
            continue;
        };
        for (field, value) in &node.fields {
            let mut holds_ref = false;
            value.for_each_ref(&mut |_| holds_ref = true);
            if holds_ref {
                object.fields.insert(field.clone(), value.to_json());
            }
        }
    }
    inventory
}

/// observe backend state and produce a deterministic plan, plus the report of
/// what bootstrapping wrote into identity memory. `adopt_by_key` gates
/// brownfield adoption: off, only state-known objects match and everything
/// else plans as a create.
pub async fn build_plan(
    adapter: &(dyn Observer + '_),
    tree: &Tree,
    state: &mut StateStore,
    allow_delete: bool,
    adopt_by_key: bool,
) -> Result<(Plan, types::BootstrapReport)> {
    let (observed, bootstrap) = pipeline::observe(
        adapter,
        tree.schema(),
        tree.nodes(),
        state,
        allow_delete,
        adopt_by_key,
    )
    .await?;
    let mut plan = planner::plan_with_bootstrap(
        tree.nodes(),
        &observed,
        state,
        tree.schema(),
        tree.scope(),
        allow_delete,
        adopt_by_key,
        &bootstrap,
    )?;
    plan.adopt_by_key = Some(adopt_by_key);
    Ok((plan, bootstrap))
}

/// produce a plan for a write-only backend, which cannot report existing state.
/// the tree is planned against an empty observation, so
/// every declared object becomes a create (and nothing is updated or deleted).
pub fn plan_write_only(tree: &Tree, state: &StateStore) -> Result<Plan> {
    planner::plan_whole_creates(tree.nodes(), state, tree.schema(), tree.scope())
}

/// adopt existing backend objects by matching declared keys against an
/// observation, reporting every binding written into identity memory. with
/// `adopt_by_key` off, state-known objects still settle but nothing new is
/// adopted, so unmatched declared objects plan as creates. adoption binds
/// identity, so a key several backend objects share is an error naming every
/// candidate, never a choice among them.
pub(crate) fn bootstrap_state_from_observed(
    state: &mut StateStore,
    desired: &[Node],
    observed: &ObservedState,
    adopt_by_key: bool,
) -> Result<types::BootstrapReport> {
    let mut report = types::BootstrapReport::default();
    for object in desired {
        let type_name = object.type_name();
        if let Some(backend_id) = state.backend_id(type_name.clone(), object.uid) {
            // the desired set is the only place a superseded uid can be settled
            // with information rather than by uid ordering: it says which uid the
            // object answers to now.
            if let Some(displaced) = state
                .uid_for_backend_id(type_name, &backend_id)
                .filter(|uid| *uid != object.uid)
            {
                report.superseded.push(types::SupersededBinding {
                    type_name: type_name.clone(),
                    backend_id: backend_id.clone(),
                    superseded: displaced,
                    by: object.uid,
                });
            }
            if state.uid_for_backend_id(type_name, &backend_id) != Some(object.uid) {
                state.set_backend_id(type_name.clone(), object.uid, backend_id);
            }
            continue;
        }
        if !adopt_by_key {
            continue;
        }
        let key = object.key();
        let candidate = observed
            .unique_by_key(type_name, &key.to_string())
            .with_context(|| format!("cannot adopt {type_name} {key}"))?;
        if let Some(obs) = candidate {
            if let Some(backend_id) = &obs.backend_id {
                if let Some(displaced) = state
                    .uid_for_backend_id(type_name, backend_id)
                    .filter(|uid| *uid != object.uid)
                {
                    report.superseded.push(types::SupersededBinding {
                        type_name: type_name.clone(),
                        backend_id: backend_id.clone(),
                        superseded: displaced,
                        by: object.uid,
                    });
                }
                state.set_backend_id(type_name.clone(), object.uid, backend_id.clone());
                report.adoptions.push(types::Adoption {
                    type_name: type_name.clone(),
                    uid: object.uid,
                    key: key.clone(),
                    backend_id: backend_id.clone(),
                });
            }
        }
    }
    Ok(report)
}

/// apply a plan and update the state store (and possibly provision schema).
pub async fn apply_plan(
    backend: &Backend,
    plan: &Plan,
    state: &mut StateStore,
    allow_delete: bool,
    provision: bool,
) -> Result<ApplyReport> {
    pipeline::apply(backend, plan, state, allow_delete, provision).await
}

/// plan as `alembic plan` does, with `schema_preview`, `effects` and the summary's
/// `state` set. the store must answer to `context.backend`, as in [`run_apply`].
/// `on_preview` gets the schema preview of a backend that can apply before the
/// backend is observed; an error from it ends the run.
pub async fn run_plan(
    backend: &Backend,
    tree: &Tree,
    state: &mut StateStore,
    context: StateContext,
    detect_deletes: bool,
    adopt_by_key: bool,
    on_preview: impl FnOnce(SchemaPreview<'_>) -> Result<()>,
) -> Result<(Plan, BootstrapReport)> {
    state.ensure_backend(&context.backend)?;
    let mut schema_preview = None;
    if let Ok(emitter) = backend.emitter() {
        match emitter.preview_schema(tree.schema()).await {
            Ok(Some(report)) => {
                on_preview(SchemaPreview::Report(&report))?;
                schema_preview = Some(report);
            }
            Ok(None) => on_preview(SchemaPreview::Unavailable)?,
            Err(err) => on_preview(SchemaPreview::Failed(err))?,
        }
    }
    let (mut plan, bootstrap) = match backend {
        Backend::Emitter(_) => (plan_write_only(tree, state)?, BootstrapReport::default()),
        Backend::Observer(_) | Backend::Adapter(_) => {
            build_plan(
                backend.observer()?,
                tree,
                state,
                detect_deletes,
                adopt_by_key,
            )
            .await?
        }
    };
    plan.schema_preview = schema_preview;
    plan.effects = backend.effects();
    if let Some(summary) = &mut plan.summary {
        summary.state = Some(context);
    }
    Ok((plan, bootstrap))
}

/// apply as `alembic apply` does: the store must answer to `identity` (an empty,
/// unstamped one takes the stamp) and the stale check runs unless `stale_check`
/// is off, before [`apply_plan`]'s gates.
pub async fn run_apply(
    backend: &Backend,
    identity: &BackendIdentity,
    plan: &Plan,
    state: &mut StateStore,
    allow_delete: bool,
    provision: bool,
    stale_check: bool,
) -> Result<ApplyReport> {
    state.ensure_backend(identity)?;
    if stale_check {
        guard_stale_plan(backend, plan, state).await?;
    }
    pipeline::apply(backend, plan, state, allow_delete, provision).await
}
