use crate::state::{BackendIdentity, PostgresTlsMode, StateLock, StateStore};
use crate::types::StateContext;
use alembic_adapter_sdk::journal::POSTGRES_URL_VAR;
use anyhow::{anyhow, Result};
use std::fmt;
use std::path::{Path, PathBuf};

/// where state lives, as `ALEMBIC_STATE_*` and `ALEMBIC_JOURNAL_DIR` describe it.
/// unset means the default: a local file per backend under `<root>/.alembic/`.
#[derive(Clone)]
pub struct StateSettings {
    storage: Storage,
    journal_dir: Option<PathBuf>,
}

#[derive(Clone)]
enum Storage {
    Local {
        path: Option<PathBuf>,
    },
    Postgres {
        url: Option<String>,
        workspace: Option<String>,
        tls: Option<String>,
    },
    Unsupported(String),
}

/// where one backend's state store is, resolved from `StateSettings`.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateLocation {
    Local {
        path: PathBuf,
    },
    Postgres {
        url: String,
        key: String,
        tls_mode: PostgresTlsMode,
    },
}

// the url may carry credentials, so it is left out
impl fmt::Debug for StateLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local { path } => f.debug_struct("Local").field("path", path).finish(),
            Self::Postgres { key, tls_mode, .. } => f
                .debug_struct("Postgres")
                .field("key", key)
                .field("tls_mode", tls_mode)
                .finish_non_exhaustive(),
        }
    }
}

impl StateSettings {
    /// read the settings through `lookup`, which returns a variable's value or
    /// `None` when it is unset. the postgres variables are read only for the
    /// postgres backend.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let backend = lookup("ALEMBIC_STATE_BACKEND").unwrap_or_else(|| "local".to_string());
        let storage = match backend.to_lowercase().as_str() {
            "local" | "file" => Storage::Local {
                path: lookup("ALEMBIC_STATE_PATH").map(PathBuf::from),
            },
            "postgres" | "postgresql" => Storage::Postgres {
                url: lookup(POSTGRES_URL_VAR),
                workspace: lookup("ALEMBIC_STATE_KEY"),
                tls: lookup("ALEMBIC_STATE_POSTGRES_TLS"),
            },
            other => Storage::Unsupported(other.to_string()),
        };
        let journal_dir = lookup("ALEMBIC_JOURNAL_DIR")
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from);
        Self {
            storage,
            journal_dir,
        }
    }

    /// the settings in this process's environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// where apply journals go: `ALEMBIC_JOURNAL_DIR` unless empty, else `.alembic/` under `root`.
    pub fn journal_dir(&self, root: &Path) -> PathBuf {
        self.journal_dir
            .clone()
            .unwrap_or_else(|| root.join(".alembic"))
    }

    /// the store for `identity`. the default local path and the postgres row
    /// key are both scoped per backend, so several backends share a root or a
    /// database without sharing a store.
    pub fn location(&self, root: &Path, identity: &BackendIdentity) -> Result<StateLocation> {
        match &self.storage {
            Storage::Local { path } => Ok(StateLocation::Local {
                path: path.clone().unwrap_or_else(|| state_path(root, identity)),
            }),
            Storage::Postgres {
                url,
                workspace,
                tls,
            } => {
                let url = url
                    .clone()
                    .ok_or_else(|| anyhow!("missing {POSTGRES_URL_VAR}"))?;
                // ALEMBIC_STATE_KEY is the workspace namespace, not the final key.
                let workspace = workspace.as_deref().unwrap_or("default");
                let key = format!("{workspace}/{}-{}", identity.adapter, identity.scope_hash());
                let tls_mode = postgres_tls_mode(tls.as_deref())?;
                Ok(StateLocation::Postgres { url, key, tls_mode })
            }
            Storage::Unsupported(other) => Err(anyhow!(
                "unsupported ALEMBIC_STATE_BACKEND '{}'; expected local|file|postgres",
                other
            )),
        }
    }
}

impl Default for StateSettings {
    fn default() -> Self {
        Self::from_lookup(|_| None)
    }
}

/// load the state store for one backend instance and hold it to that identity:
/// an explicit `ALEMBIC_STATE_PATH` still answers to the stamp inside the file,
/// and a mismatch is a hard error. also returns what was loaded, taken before an
/// empty store is stamped.
pub async fn load_state(
    settings: &StateSettings,
    root: &Path,
    lock: StateLock,
    identity: &BackendIdentity,
) -> Result<(StateStore, StateContext)> {
    let (mut store, storage, location, present) = match settings.location(root, identity)? {
        StateLocation::Local { path } => {
            let store =
                StateStore::load_with(&path, lock)?.with_journal_dir(settings.journal_dir(root));
            let present = path.try_exists()?;
            (store, "local", path.display().to_string(), present)
        }
        StateLocation::Postgres { url, key, tls_mode } => {
            let store = StateStore::load_postgres(url, key.clone(), tls_mode).await?;
            // a saved row is stamped, a new one is not. the location is the
            // row key: the url may carry credentials.
            let present = store.backend_identity().is_some();
            (store, "postgres", key, present)
        }
    };
    let context = StateContext {
        storage: storage.to_string(),
        location,
        present,
        backend: identity.clone(),
        bindings_loaded: store.all_mappings().values().map(|m| m.len()).sum(),
    };
    store.ensure_backend(identity)?;
    Ok((store, context))
}

fn state_path(root: &Path, identity: &BackendIdentity) -> PathBuf {
    root.join(".alembic").join("state").join(format!(
        "{}-{}.json",
        identity.adapter,
        identity.scope_hash()
    ))
}

fn postgres_tls_mode(raw: Option<&str>) -> Result<PostgresTlsMode> {
    match raw.unwrap_or("disable").to_lowercase().as_str() {
        "disable" | "off" | "false" | "no" => Ok(PostgresTlsMode::Disable),
        "require" | "on" | "true" | "yes" => Ok(PostgresTlsMode::Require),
        other => Err(anyhow!(
            "unsupported ALEMBIC_STATE_POSTGRES_TLS '{}'; expected disable|require",
            other
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// the backend identity these tests scope paths by.
    fn test_identity() -> BackendIdentity {
        BackendIdentity::new("netbox", "https://netbox.example.com")
    }

    /// settings read from `env`; `None` leaves a variable unset.
    fn settings(env: &[(&str, Option<&str>)]) -> StateSettings {
        let env: BTreeMap<&str, &str> = env
            .iter()
            .filter_map(|(name, value)| value.map(|value| (*name, value)))
            .collect();
        StateSettings::from_lookup(|name| env.get(name).map(|value| value.to_string()))
    }

    #[test]
    fn state_path_is_scoped_per_backend_under_dot_alembic() {
        let root = Path::new("/tmp/example");
        let identity = test_identity();
        let path = state_path(root, &identity);
        assert!(path.starts_with("/tmp/example/.alembic/state"));
        assert!(path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("netbox-"));
        // a different instance gets a different file.
        let other = BackendIdentity::new("netbox", "https://other.example.com");
        assert_ne!(path, state_path(root, &other));
    }

    #[test]
    fn journal_dir_defaults_under_dot_alembic_and_follows_the_variable() {
        let root = Path::new("/tmp/example");
        let cases = [
            (None, PathBuf::from("/tmp/example/.alembic")),
            (Some(""), PathBuf::from("/tmp/example/.alembic")),
            (Some("/shared/journals"), PathBuf::from("/shared/journals")),
        ];
        for (value, expected) in cases {
            let settings = settings(&[("ALEMBIC_JOURNAL_DIR", value)]);
            assert_eq!(settings.journal_dir(root), expected, "{value:?}");
        }
    }

    #[test]
    fn resolve_state_backend_reads_the_documented_variables() {
        const URL: &str = "postgres://user:pass@localhost:5432/alembic";
        let root = Path::new("/tmp/example");
        let postgres = |key: &str, tls_mode| StateLocation::Postgres {
            url: URL.to_string(),
            // backend-scoped like the local path: workspace/adapter-hash.
            key: format!("{key}/netbox-{}", test_identity().scope_hash()),
            tls_mode,
        };
        // (env, Ok(location) or what the error must say)
        type Env<'a> = Vec<(&'a str, Option<&'a str>)>;
        let cases: Vec<(Env, Result<StateLocation, &str>)> = vec![
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", None),
                    ("ALEMBIC_STATE_PATH", None),
                ],
                Ok(StateLocation::Local {
                    path: state_path(root, &test_identity()),
                }),
            ),
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("local")),
                    ("ALEMBIC_STATE_PATH", Some("/tmp/custom-state.json")),
                ],
                Ok(StateLocation::Local {
                    path: PathBuf::from("/tmp/custom-state.json"),
                }),
            ),
            (
                // the postgres variables are not read for a local backend.
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("local")),
                    ("ALEMBIC_STATE_POSTGRES_TLS", Some("weird")),
                ],
                Ok(StateLocation::Local {
                    path: state_path(root, &test_identity()),
                }),
            ),
            (
                vec![("ALEMBIC_STATE_BACKEND", Some("sqlite"))],
                Err("unsupported ALEMBIC_STATE_BACKEND 'sqlite'; expected local|file|postgres"),
            ),
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                    ("ALEMBIC_STATE_POSTGRES_URL", None),
                    ("ALEMBIC_STATE_POSTGRES_TLS", None),
                ],
                Err("ALEMBIC_STATE_POSTGRES_URL"),
            ),
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                    ("ALEMBIC_STATE_POSTGRES_URL", Some(URL)),
                    ("ALEMBIC_STATE_KEY", None),
                    ("ALEMBIC_STATE_POSTGRES_TLS", None),
                ],
                Ok(postgres("default", PostgresTlsMode::Disable)),
            ),
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                    ("ALEMBIC_STATE_POSTGRES_URL", Some(URL)),
                    ("ALEMBIC_STATE_KEY", Some("workspace-a")),
                    ("ALEMBIC_STATE_POSTGRES_TLS", Some("require")),
                ],
                Ok(postgres("workspace-a", PostgresTlsMode::Require)),
            ),
            (
                // nor is the local path for a postgres backend.
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                    ("ALEMBIC_STATE_POSTGRES_URL", Some(URL)),
                    ("ALEMBIC_STATE_PATH", Some("/tmp/custom-state.json")),
                ],
                Ok(postgres("default", PostgresTlsMode::Disable)),
            ),
            (
                vec![
                    ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                    ("ALEMBIC_STATE_POSTGRES_URL", Some(URL)),
                    ("ALEMBIC_STATE_POSTGRES_TLS", Some("weird")),
                ],
                Err("ALEMBIC_STATE_POSTGRES_TLS"),
            ),
        ];
        for (env, expected) in cases {
            let result = settings(&env).location(root, &test_identity());
            match expected {
                Ok(location) => assert_eq!(result.unwrap(), location, "{env:?}"),
                Err(variable) => {
                    let err = result.unwrap_err().to_string();
                    assert!(err.contains(variable), "{env:?}: {err}");
                }
            }
        }
    }

    #[test]
    fn postgres_location_debug_leaves_the_url_out() {
        let location = StateLocation::Postgres {
            url: "postgres://alembic:hunter2@db.example:5432/state".to_string(),
            key: "default/netbox-d57a0367".to_string(),
            tls_mode: PostgresTlsMode::Require,
        };
        let debug = format!("{location:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(!debug.contains("db.example"), "{debug}");
        assert!(debug.contains("default/netbox-d57a0367"), "{debug}");
    }
}
