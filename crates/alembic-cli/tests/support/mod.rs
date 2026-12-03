// every integration test binary compiles this module separately, so a helper
// only one of them needs reads as dead code in the others.
#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::tempdir;

mod examples;
#[allow(unused_imports)]
pub use examples::example_binary;

pub fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("fixtures")
        .join(name)
}

pub fn python_path() -> String {
    std::env::var("ALEMBIC_DJANGO_PYTHON").unwrap_or_else(|_| "python3".to_string())
}

/// cargo sets `CARGO_BIN_EXE_<name>` when it builds an integration test, so this
/// resolves at compile time. examples get no such variable, hence `example_binary`.
pub fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_alembic"))
}

pub fn run_command(command: Command, context: &str) {
    run_command_capture(command, context);
}

/// `run_command`, returning stdout so a test can print what the command reported.
pub fn run_command_capture(mut command: Command, context: &str) -> String {
    let output = command.output().unwrap_or_else(|err| {
        panic!("{context}: failed to start command: {err}");
    });
    if !output.status.success() {
        panic!(
            "{context}: command failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// whether the django e2e tests can run. a developer box without django skips
/// them, but a run that names its interpreter (ALEMBIC_DJANGO_PYTHON, which CI
/// sets) means django is expected: skipping there would report green for tests
/// that never ran.
pub fn django_available(python: &str) -> bool {
    modules_available(
        python,
        "django, rest_framework",
        "django + djangorestframework",
    )
}

/// whether the optional packages that unlock the generated app's full path
/// (filtering, the openapi schema, the docs route) are importable. same
/// discipline as `django_available`: under ALEMBIC_DJANGO_PYTHON a missing
/// package fails loudly, because skipping would report green for the very path
/// the test exists to exercise.
pub fn django_full_stack_available(python: &str) -> bool {
    django_available(python)
        && modules_available(
            python,
            "django_filters, drf_spectacular",
            "django-filter + drf-spectacular",
        )
}

fn modules_available(python: &str, imports: &str, label: &str) -> bool {
    let available = Command::new(python)
        .args(["-c", &format!("import {imports}")])
        .output()
        .is_ok_and(|result| result.status.success());
    if !available && std::env::var_os("ALEMBIC_DJANGO_PYTHON").is_some() {
        panic!("ALEMBIC_DJANGO_PYTHON is set to '{python}', but {label} are not importable there");
    }
    available
}

/// the repo's top-level `examples/` directory.
pub fn examples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
}

pub fn walkthroughs_dir() -> PathBuf {
    examples_dir().join("walkthroughs")
}

pub fn walkthrough_path(name: &str) -> PathBuf {
    walkthroughs_dir().join(name)
}

/// write a django backend config into `dir`, emitting the generated app under `output`.
pub fn write_django_config(dir: &Path, output: &Path) -> PathBuf {
    let path = dir.join("django.yaml");
    // the config's interpreter has to be the one the availability check probed,
    // or a run names one python and generates against another.
    let data = format!(
        r"backend: django
output: {}
project: alembic_project
app: alembic_app
python: {}
no_migrate: false
no_admin: false",
        output.to_str().unwrap(),
        python_path(),
    );
    fs::write(&path, data).expect("write django config to temp dir");
    path
}

pub fn run_apply_django(fixture: &str) {
    let python = python_path();
    if !django_available(&python) {
        eprintln!("skipping django e2e; django + djangorestframework not available for {python}");
        return;
    }

    let out = tempdir().expect("create temp dir");
    let config_file_path = write_django_config(out.path(), out.path());

    let mut cmd = Command::new(bin_path());
    // isolate state per test: the default `./.alembic/state.json` is cwd-relative,
    // so parallel runs race on a shared path (and pollute the source tree).
    cmd.env("ALEMBIC_STATE_PATH", out.path().join("state.json"));
    cmd.args([
        "apply",
        "--backend-config",
        config_file_path.to_str().unwrap(),
        "--plan",
        fixture_path(fixture).to_str().unwrap(),
    ]);
    run_command(cmd, &format!("apply django ({fixture})"));
}

pub const SITE_UID: &str = "11111111-1111-1111-1111-111111111111";

/// an external adapter answering `read` with the objects baked into it and
/// erroring on writes; enough backend for plan and import.
pub fn write_observer(dir: &Path, objects_json: &str) -> PathBuf {
    let script = dir.join("observer.sh");
    fs::write(
        &script,
        format!(
            r#"#!/bin/bash
input=$(cat)
if [[ "$input" == *'"method":"capabilities"'* ]]; then
  echo '{{"ok":true,"result":{{"role":"adapter"}}}}'
elif [[ "$input" == *'"method":"read"'* ]]; then
  echo '{{"ok":true,"result":{objects_json}}}'
elif [[ "$input" == *'"method":"preview_schema"'* ]] || [[ "$input" == *'"method":"ensure_schema"'* ]]; then
  echo '{{"ok":true,"result":{{}}}}'
else
  echo '{{"ok":false,"error":"unsupported"}}'
fi
"#
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    script
}

/// a one-site inventory whose schema declares both `dcim.site` and `location.site`, so
/// a scenario can retype the site.
pub fn write_site_inventory(dir: &Path, type_name: &str, slug: &str) -> PathBuf {
    let path = dir.join(format!("inventory-{type_name}-{slug}.yaml"));
    fs::write(
        &path,
        format!(
            r#"schema:
  types:
    dcim.site:
      key: {{slug: {{type: slug}}}}
      fields:
        name: {{type: string}}
        slug: {{type: slug}}
    location.site:
      key: {{slug: {{type: slug}}}}
      fields:
        name: {{type: string}}
        slug: {{type: slug}}
objects:
  - uid: "{SITE_UID}"
    type: {type_name}
    key: {{slug: {slug}}}
    attrs: {{name: Frankfurt, slug: {slug}}}
"#
        ),
    )
    .unwrap();
    path
}

pub fn plan(dir: &Path, inventory: &Path, config: &Path, extra: &[&str]) -> std::process::Output {
    let mut command = Command::new(bin_path());
    command
        .current_dir(dir)
        .arg("plan")
        .arg("-f")
        .arg(inventory)
        .arg("-o")
        .arg(dir.join("plan.json"))
        .arg("--backend-config")
        .arg(config);
    for arg in extra {
        command.arg(arg);
    }
    command.output().unwrap()
}

pub fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

pub fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}
