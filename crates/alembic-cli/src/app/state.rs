use alembic_engine::{BackendIdentity, StateContext, StateLock, StateSettings, StateStore};
use anyhow::Result;
use std::path::Path;

/// load the state store for one backend instance and hold it to that identity:
/// the default path is scoped per backend under `root`, an explicit
/// ALEMBIC_STATE_PATH still answers to the stamp inside the file, and a mismatch
/// is a hard error.
pub(super) async fn load_state(
    settings: &StateSettings,
    root: &Path,
    lock: StateLock,
    identity: &BackendIdentity,
) -> Result<StateStore> {
    Ok(load_state_with_context(settings, root, lock, identity)
        .await?
        .0)
}

/// `load_state`, plus what was loaded, taken before `ensure_backend` stamps an
/// empty store.
pub(super) async fn load_state_with_context(
    settings: &StateSettings,
    root: &Path,
    lock: StateLock,
    identity: &BackendIdentity,
) -> Result<(StateStore, StateContext)> {
    alembic_engine::load_state(settings, root, lock, identity).await
}

pub(super) fn print_state_context(context: &StateContext) {
    if context.present {
        eprintln!(
            "state: {} for {}, {} bindings",
            context.location, context.backend, context.bindings_loaded
        );
    } else {
        eprintln!(
            "state: none at {} for {}, 0 bindings",
            context.location, context.backend
        );
    }
}
