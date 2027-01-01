//! engine orchestration: load, validate, plan, apply.
//!
//! [`run_plan`] and [`run_apply`] are the engine side of `alembic plan` and
//! `alembic apply`: every plan field set, every apply guard run.

mod adapter_ops;
mod apply_retry;
mod consequences;
mod document;
mod drift;
mod extract;
mod inflect;
mod input_error;
mod key_lookup;
mod loader;
mod pipeline;
mod plan_view;
mod planner;
mod predicate;
mod pretty_printing;
mod refs;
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
use alembic_core::{key_string, validate_inventory, Inventory, Object, ValidationReport};
use anyhow::{Context, Result};

#[cfg(test)]
mod tests;

pub use adapter_ops::{
    build_key_from_schema, build_request_body, describe_missing_refs, normalize_attrs_refs,
    resolve_nested_ref_uid, resolve_ref_keyed_identity, resolve_value_for_type,
    resolved_ids_identity, state_mappings_from_state, RawNode, ResolvedIds,
};
pub use alembic_adapter_sdk::journal::Journal;
pub use apply_retry::{apply_journaled, ApplyDriver, UnresolvedReferences};
pub use consequences::guard_consequences;
pub use document::{explain_parse_error, DocumentKind};
pub use drift::{ChangedEntry, DriftConsequence, DriftEntry, DriftReport};
pub use extract::{import_inventory, ImportReport};
pub use inflect::{pluralize, slugify};
pub use input_error::InputError;
pub use key_lookup::KeyLookup;
pub use loader::{load_inventory, load_inventory_unvalidated};
pub use pipeline::{
    guard_drift_report, guard_observation, guard_schema_provisioning, guard_unprovisioned_schema,
};
pub use plan_view::render_plan;
pub use planner::{select_ops, sort_ops_for_apply};
pub use pretty_printing::bullet_list;
pub use stale::{guard_stale_plan, guard_unlisted_schema, StalePlan};
pub use state::{BackendIdentity, PostgresTlsMode, StateFile, StateLock, StateStore};
pub use state_location::{load_state, StateLocation, StateSettings};
pub use transform::{compile_map, eval_map_transform, load_map_spec, MapSpec, TransformsSpec};
pub use types::{
    Adapter, Adoption, Backend, BootstrapReport, Effects, Emitter, MatchSummary, ObservedObject,
    ObservedState, Observer, ParsedPlan, Plan, PlanSummary, SchemaPreview, StateContext,
    SupersededBinding,
};

/// validate an inventory and return the report.
pub fn validate(inventory: &Inventory) -> ValidationReport {
    validate_inventory(inventory)
}

/// helper to format a validation report into a Result.
pub fn report_to_result(report: ValidationReport) -> Result<()> {
    report_to_result_with_sources(report, &[])
}

/// helper to format a validation report with source locations into a Result.
pub fn report_to_result_with_sources(report: ValidationReport, objects: &[Object]) -> Result<()> {
    if report.is_ok() {
        return Ok(());
    }

    let located_errors = report.with_sources(objects);
    let mut message = String::from("validation failed:\n");
    for error in located_errors {
        message.push_str(&format!("- {error}\n"));
    }
    Err(InputError::Invalid(message).into())
}

/// observe backend state and produce a deterministic plan, plus the report of
/// what bootstrapping wrote into identity memory. `adopt_by_key` gates
/// brownfield adoption: off, only state-known objects match and everything
/// else plans as a create.
pub async fn build_plan(
    adapter: &(dyn Observer + '_),
    inventory: &Inventory,
    state: &mut StateStore,
    allow_delete: bool,
    adopt_by_key: bool,
) -> Result<(Plan, types::BootstrapReport)> {
    let (observed, bootstrap) =
        pipeline::observe(adapter, inventory, state, allow_delete, adopt_by_key).await?;
    let mut plan = planner::plan_with_bootstrap(
        &inventory.objects,
        &observed,
        state,
        &inventory.schema,
        inventory.scope.as_ref(),
        allow_delete,
        adopt_by_key,
        &bootstrap,
    )?;
    plan.adopt_by_key = Some(adopt_by_key);
    Ok((plan, bootstrap))
}

/// produce a plan for a write-only backend, which cannot report existing state.
/// the inventory is validated, then planned against an empty observation, so
/// every declared object becomes a create (and nothing is updated or deleted).
pub fn plan_write_only(inventory: &Inventory, state: &StateStore) -> Result<Plan> {
    report_to_result(validate(inventory))?;
    planner::plan_whole_creates(
        &inventory.objects,
        state,
        &inventory.schema,
        inventory.scope.as_ref(),
    )
}

/// adopt existing backend objects by matching declared keys against an
/// observation, reporting every binding written into identity memory. with
/// `adopt_by_key` off, state-known objects still settle but nothing new is
/// adopted, so unmatched declared objects plan as creates. adoption binds
/// identity, so a key several backend objects share is an error naming every
/// candidate, never a choice among them.
pub(crate) fn bootstrap_state_from_observed(
    state: &mut StateStore,
    desired: &[Object],
    observed: &ObservedState,
    adopt_by_key: bool,
) -> Result<types::BootstrapReport> {
    let mut report = types::BootstrapReport::default();
    for object in desired {
        // an id the observation does not hold may be an object recreated under
        // another, so it goes on to the key like an unbound one.
        let bound = state
            .backend_id(object.type_name.clone(), object.uid)
            .filter(|id| observed.by_backend_id(&object.type_name, id).is_some());
        if let Some(backend_id) = bound {
            // the desired set is the only place a superseded uid can be settled
            // with information rather than by uid ordering: it says which uid the
            // object answers to now.
            if let Some(displaced) = state
                .uid_for_backend_id(&object.type_name, &backend_id)
                .filter(|uid| *uid != object.uid)
            {
                report.superseded.push(types::SupersededBinding {
                    type_name: object.type_name.clone(),
                    backend_id: backend_id.clone(),
                    superseded: displaced,
                    by: object.uid,
                });
            }
            if state.uid_for_backend_id(&object.type_name, &backend_id) != Some(object.uid) {
                state.set_backend_id(object.type_name.clone(), object.uid, backend_id);
            }
            continue;
        }
        if !adopt_by_key {
            continue;
        }
        let candidate = observed
            .unique_by_key(&object.type_name, &key_string(&object.key))
            .with_context(|| {
                format!(
                    "cannot adopt {} {}",
                    object.type_name,
                    key_string(&object.key)
                )
            })?;
        if let Some(obs) = candidate {
            if let Some(backend_id) = &obs.backend_id {
                if let Some(displaced) = state
                    .uid_for_backend_id(&object.type_name, backend_id)
                    .filter(|uid| *uid != object.uid)
                {
                    report.superseded.push(types::SupersededBinding {
                        type_name: object.type_name.clone(),
                        backend_id: backend_id.clone(),
                        superseded: displaced,
                        by: object.uid,
                    });
                }
                state.set_backend_id(object.type_name.clone(), object.uid, backend_id.clone());
                report.adoptions.push(types::Adoption {
                    type_name: object.type_name.clone(),
                    uid: object.uid,
                    key: object.key.clone(),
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
    let in_place = Default::default();
    pipeline::apply(backend, plan, state, allow_delete, provision, in_place).await
}

/// plan as `alembic plan` does, with `schema_preview`, `effects` and the summary's
/// `state` and `consequences` set. the store must answer to `context.backend`, as in
/// [`run_apply`].
/// `on_preview` gets the schema preview of a backend that can apply before the
/// backend is observed; an error from it ends the run.
pub async fn run_plan(
    backend: &Backend,
    inventory: &Inventory,
    state: &mut StateStore,
    context: StateContext,
    detect_deletes: bool,
    adopt_by_key: bool,
    on_preview: impl FnOnce(SchemaPreview<'_>) -> Result<()>,
) -> Result<(Plan, BootstrapReport)> {
    state.ensure_backend(&context.backend)?;
    let mut schema_preview = None;
    if let Ok(emitter) = backend.emitter() {
        match emitter.preview_schema(&inventory.schema).await {
            Ok(Some(report)) => {
                on_preview(SchemaPreview::Report(&report))?;
                schema_preview = Some(report);
            }
            Ok(None) => on_preview(SchemaPreview::Unavailable)?,
            Err(err) => on_preview(SchemaPreview::Failed(err))?,
        }
    }
    let (mut plan, bootstrap) = match backend {
        Backend::Emitter(_) => (
            plan_write_only(inventory, state)?,
            BootstrapReport::default(),
        ),
        Backend::Observer(_) | Backend::Adapter(_) => {
            build_plan(
                backend.observer()?,
                inventory,
                state,
                detect_deletes,
                adopt_by_key,
            )
            .await?
        }
    };
    plan.schema_preview = schema_preview;
    plan.effects = backend.effects();
    let consequences = match backend.emitter() {
        Ok(emitter) => consequences::preview_write(emitter, &plan, state).await?,
        // read-only, so nothing applies the plan.
        Err(_) => Vec::new(),
    };
    if let Some(summary) = &mut plan.summary {
        summary.state = Some(context);
        summary.consequences = consequences;
    }
    Ok((plan, bootstrap))
}

/// apply as `alembic apply` does: the store must answer to `identity` (an empty,
/// unstamped one takes the stamp) and the stale check runs unless `stale_check`
/// is off, before [`apply_plan`]'s gates. a create whose object that check found is
/// bound to it, and [`apply_journaled`] does not send it.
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
    let in_place = if stale_check {
        stale::creates_in_place(backend, plan, state).await?
    } else {
        Default::default()
    };
    pipeline::apply(backend, plan, state, allow_delete, provision, in_place).await
}
