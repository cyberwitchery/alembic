use super::config::AppConfig;
use super::Runner;
use alembic_engine::StateSettings;
use anyhow::Result;
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

#[path = "../../tests/support/examples.rs"]
mod examples;
pub(crate) use examples::example_binary;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Call {
    pub(crate) program: String,
    pub(crate) args: Vec<String>,
    pub(crate) cwd: Option<PathBuf>,
}

pub(crate) struct FixtureRunner {
    calls: RefCell<Vec<Call>>,
    output_dir: PathBuf,
}

impl FixtureRunner {
    pub(crate) fn new(output_dir: PathBuf) -> Self {
        Self {
            calls: RefCell::new(Vec::new()),
            output_dir,
        }
    }

    pub(crate) fn calls(&self) -> Vec<Call> {
        self.calls.borrow().clone()
    }

    pub(crate) fn write_settings(&self, project_name: &str) -> PathBuf {
        let project_dir = self.output_dir.join(project_name);
        std::fs::create_dir_all(&project_dir).unwrap();
        let settings = project_dir.join("settings.py");
        std::fs::write(
            &settings,
            "INSTALLED_APPS = [\n    \"django.contrib.admin\",\n]\n",
        )
        .unwrap();
        std::fs::write(
            project_dir.join("urls.py"),
            "from django.contrib import admin\nfrom django.urls import path\n\nurlpatterns = [\n    path('admin/', admin.site.urls),\n]\n",
        )
        .unwrap();
        settings
    }

    pub(crate) fn write_startapp_files(&self, app_name: &str) {
        let app_dir = self.output_dir.join(app_name);
        std::fs::create_dir_all(app_dir.join("migrations")).unwrap();
        std::fs::write(
            app_dir.join("models.py"),
            "from django.db import models\n\n# Create your models here.\n",
        )
        .unwrap();
        std::fs::write(
            app_dir.join("admin.py"),
            "from django.contrib import admin\n\n# Register your models here.\n",
        )
        .unwrap();
        std::fs::write(
            app_dir.join("apps.py"),
            "from django.apps import AppConfig\n",
        )
        .unwrap();
        std::fs::write(app_dir.join("migrations/__init__.py"), "").unwrap();
    }
}

impl Runner for FixtureRunner {
    fn run(&self, program: &str, args: &[&str], cwd: Option<&Path>) -> Result<()> {
        self.calls.borrow_mut().push(Call {
            program: program.to_string(),
            args: args.iter().map(|arg| arg.to_string()).collect(),
            cwd: cwd.map(|dir| dir.to_path_buf()),
        });
        if program == "django-admin" && args.len() >= 3 && args[0] == "startproject" {
            let project_name = args[1];
            std::fs::create_dir_all(&self.output_dir).unwrap();
            std::fs::write(self.output_dir.join("manage.py"), "").unwrap();
            self.write_settings(project_name);
        }
        if program.ends_with("python3")
            && args.len() >= 3
            && args[0] == "manage.py"
            && args[1] == "startapp"
        {
            let app_name = args[2];
            self.write_startapp_files(app_name);
        }
        Ok(())
    }
}

pub(crate) fn write_minimal_inventory(dir: &Path) -> PathBuf {
    let inventory = dir.join("inventory.yaml");
    std::fs::write(&inventory, "schema:\n  types: {}\nobjects: []\n").unwrap();
    inventory
}

pub(crate) fn write_site_inventory(dir: &Path) -> PathBuf {
    let inventory = dir.join("inventory.yaml");
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.site:
      key:
        site:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.site
    key:
      site: "fra1"
    attrs:
      name: "FRA1"
      slug: "fra1"
"#,
    )
    .unwrap();
    inventory
}

/// what `ALEMBIC_STATE_BACKEND=local` and `ALEMBIC_STATE_PATH=<path>` give, read
/// without the process environment.
pub(crate) fn local_state(path: &Path) -> StateSettings {
    StateSettings::from_lookup(|name| match name {
        "ALEMBIC_STATE_BACKEND" => Some("local".to_string()),
        "ALEMBIC_STATE_PATH" => Some(path.to_str().unwrap().to_string()),
        _ => None,
    })
}

/// a config with its plugins dir inside `dir`, so a test reads no `alembic.yaml`
/// from the cwd and no `ALEMBIC_PLUGINS_DIR`.
pub(crate) fn config_in(dir: &Path) -> AppConfig {
    AppConfig {
        plugins_dir: dir.join("plugins"),
    }
}

pub(crate) fn cwd_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// RAII guard that pins the process working directory for the lifetime of a
/// test, restoring it on drop, a panic included.
///
/// construction takes [`cwd_lock`]. use [`CwdGuard::acquire`] from `#[test]`
/// functions and [`CwdGuard::acquire_async`] from `#[tokio::test]` functions.
pub(crate) struct CwdGuard {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    saved: PathBuf,
}

impl CwdGuard {
    /// acquire the cwd lock synchronously (for non-async tests).
    pub(crate) fn acquire() -> Self {
        Self::with_lock(cwd_lock().blocking_lock())
    }

    /// acquire the cwd lock from an async context (for `#[tokio::test]` tests).
    pub(crate) async fn acquire_async() -> Self {
        Self::with_lock(cwd_lock().lock().await)
    }

    fn with_lock(lock: tokio::sync::MutexGuard<'static, ()>) -> Self {
        Self {
            _lock: lock,
            saved: std::env::current_dir().unwrap(),
        }
    }
}

impl Drop for CwdGuard {
    fn drop(&mut self) {
        // drop cannot propagate, and a cwd that will not restore panics the
        // next test that saves one.
        let _ = std::env::set_current_dir(&self.saved);
    }
}
