use super::test_support::*;
use super::*;
use alembic_adapter_django::emit::{run_emit, DjangoConfig};
use alembic_adapter_sdk::BackendId;
use alembic_core::{Inventory, Schema};
use alembic_engine::{Effects, StateLock, StateStore};
use std::collections::BTreeMap;
use tempfile::tempdir;

fn key_str(raw: &str) -> alembic_core::Key {
    let mut map = BTreeMap::new();
    for segment in raw.split('/') {
        let (field, value) = segment
            .split_once('=')
            .unwrap_or_else(|| panic!("invalid key segment: {segment}"));
        map.insert(
            field.to_string(),
            serde_json::Value::String(value.to_string()),
        );
    }
    alembic_core::Key::from(map)
}

/// the backend identity CLI state tests scope paths by.
fn test_identity() -> alembic_engine::BackendIdentity {
    alembic_engine::BackendIdentity::new("netbox", "https://netbox.example.com")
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
    let other = alembic_engine::BackendIdentity::new("netbox", "https://other.example.com");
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
        let _env = EnvVarGuard::acquire(&[("ALEMBIC_JOURNAL_DIR", value)]);
        assert_eq!(journal_dir(root), expected, "{value:?}");
    }
}

#[test]
fn resolve_state_backend_reads_the_documented_variables() {
    const URL: &str = "postgres://user:pass@localhost:5432/alembic";
    let root = Path::new("/tmp/example");
    let postgres = |key: &str, tls_mode| StateBackendConfig::Postgres {
        url: URL.to_string(),
        // backend-scoped like the local path: workspace/adapter-hash.
        key: format!("{key}/netbox-{}", test_identity().scope_hash()),
        tls_mode,
    };
    // (env, Ok(config) or the variable the error must name)
    type Env<'a> = Vec<(&'a str, Option<&'a str>)>;
    let cases: Vec<(Env, Result<StateBackendConfig, &str>)> = vec![
        (
            vec![
                ("ALEMBIC_STATE_BACKEND", None),
                ("ALEMBIC_STATE_PATH", None),
            ],
            Ok(StateBackendConfig::Local {
                path: state_path(root, &test_identity()),
            }),
        ),
        (
            vec![
                ("ALEMBIC_STATE_BACKEND", Some("local")),
                ("ALEMBIC_STATE_PATH", Some("/tmp/custom-state.json")),
            ],
            Ok(StateBackendConfig::Local {
                path: PathBuf::from("/tmp/custom-state.json"),
            }),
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
            vec![
                ("ALEMBIC_STATE_BACKEND", Some("postgres")),
                ("ALEMBIC_STATE_POSTGRES_URL", Some(URL)),
                ("ALEMBIC_STATE_POSTGRES_TLS", Some("weird")),
            ],
            Err("ALEMBIC_STATE_POSTGRES_TLS"),
        ),
    ];
    for (env, expected) in cases {
        let _env = EnvVarGuard::acquire(&env);
        let result = resolve_state_backend_config(root, &test_identity());
        match expected {
            Ok(config) => assert_eq!(result.unwrap(), config, "{env:?}"),
            Err(variable) => {
                let err = result.unwrap_err().to_string();
                assert!(err.contains(variable), "{env:?}: {err}");
            }
        }
    }
}

#[test]
fn plan_roundtrip_io() {
    // `plan -o plan.yaml` writes yaml, so `apply --plan plan.yaml` must read yaml.
    let plan = Plan {
        schema: alembic_core::Schema {
            types: BTreeMap::new(),
        },
        ops: vec![Op::Delete {
            uid: uuid::Uuid::from_u128(1),
            type_name: alembic_core::TypeName::new("dcim.site"),
            key: key_str("site=fra1"),
            backend_id: Some(BackendId::Int(1)),
            refs: Default::default(),
        }],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    for (file, is_json) in [("plan.json", true), ("plan.yaml", false)] {
        let dir = tempdir().unwrap();
        let path = dir.path().join(file);
        write_plan(&path, &plan).unwrap();
        let raw = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&raw).is_ok(),
            is_json,
            "{file}: {raw}"
        );
        let loaded = read_plan(&path).unwrap();
        assert_eq!(loaded.ops, plan.ops, "{file}");
    }
}

#[test]
fn plan_roundtrip_keeps_effects() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    let plan = Plan {
        schema: alembic_core::Schema {
            types: BTreeMap::new(),
        },
        ops: vec![],
        summary: None,
        schema_preview: None,
        effects: Some(Effects::Drive),
        adopt_by_key: None,
    };

    write_plan(&path, &plan).unwrap();
    let raw = fs::read_to_string(&path).unwrap();
    assert!(raw.contains("\"effects\": \"drive\""), "{raw}");
    assert_eq!(read_plan(&path).unwrap().effects, Some(Effects::Drive));
}

#[test]
fn read_plan_without_effects_reads_none() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    fs::write(&path, r#"{"schema":{"types":{}},"ops":[]}"#).unwrap();
    assert_eq!(read_plan(&path).unwrap().effects, None);
}

#[test]
fn read_plan_rejects_unknown_effects() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    fs::write(
        &path,
        r#"{"schema":{"types":{}},"ops":[],"effects":"both"}"#,
    )
    .unwrap();
    let err = format!("{:#}", read_plan(&path).unwrap_err());
    assert!(err.contains("unknown variant `both`"), "{err}");
}

#[test]
fn write_inventory_to_yaml_path_serializes_as_yaml() {
    // a `.yaml` output is hand-editable yaml, not json; the point of issue #440.
    let dir = tempdir().unwrap();
    let path = dir.path().join("ir.yaml");
    let inventory = Inventory {
        schema: Schema {
            types: BTreeMap::new(),
        },
        scope: None,
        objects: vec![],
    };
    write_inventory(&path, &inventory).unwrap();
    // valid yaml that is not the pretty json form; a `.json` sibling would parse
    // as an inventory too, so this only proves the extension drove serialization.
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(
        alembic_engine::yaml::from_str::<Inventory>(&raw).is_ok(),
        "not yaml: {raw}"
    );
    assert!(!raw.contains("\"objects\""), "{raw}");

    // the same inventory to a `.json` path stays json and round-trips.
    let json_path = dir.path().join("ir.json");
    write_inventory(&json_path, &inventory).unwrap();
    let read_back: Inventory =
        serde_json::from_str(&std::fs::read_to_string(&json_path).unwrap()).unwrap();
    assert_eq!(read_back, inventory);
}

#[test]
fn django_emit_integration_writes_generated_files() {
    let dir = tempdir().unwrap();
    let output = dir.path().join("out");
    let inventory = write_site_inventory(dir.path());
    let runner = FixtureRunner::new(output.clone());
    let site_inventory = load_inventory(inventory).unwrap();

    run_emit(
        &runner,
        &site_inventory,
        &DjangoConfig {
            output: output.clone(),
            project: Some("alembic_project".to_string()),
            app: Some("alembic_app".to_string()),
            python: "python3".to_string(),
            no_migrate: true,
            no_admin: false,
        },
    )
    .unwrap();

    let app_dir = output.join("alembic_app");
    assert!(app_dir.join("generated_models.py").exists());
    assert!(app_dir.join("generated_admin.py").exists());
    assert!(app_dir.join("generated_serializers.py").exists());
    assert!(app_dir.join("generated_views.py").exists());
    assert!(app_dir.join("generated_urls.py").exists());
    let models = std::fs::read_to_string(app_dir.join("models.py")).unwrap();
    assert!(models.contains("generated_models"));
    let admin = std::fs::read_to_string(app_dir.join("admin.py")).unwrap();
    assert!(admin.contains("generated_admin"));
    let views = std::fs::read_to_string(app_dir.join("views.py")).unwrap();
    assert!(views.contains("generated_views"));
    let urls = std::fs::read_to_string(app_dir.join("urls.py")).unwrap();
    assert!(urls.contains("generated_urls"));

    let settings = std::fs::read_to_string(output.join("alembic_project/settings.py")).unwrap();
    assert!(settings.contains("\"alembic_app\""));
    assert!(settings.contains("\"rest_framework\""));
    let urls = std::fs::read_to_string(output.join("alembic_project/urls.py")).unwrap();
    assert!(urls.contains("include(\"alembic_app.urls\")"));

    let calls = runner.calls();
    assert!(calls
        .iter()
        .any(|call| { call.args == vec!["manage.py".to_string(), "makemigrations".to_string()] }));
}

#[test]
fn read_plan_invalid_json_errors() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    std::fs::write(&path, "not-json").unwrap();
    let err = format!("{:#}", read_plan(&path).unwrap_err());
    assert!(
        err.contains(&format!("parse plan: {}", path.display())),
        "{err}"
    );
}

#[test]
fn read_plan_rejects_a_misspelled_key() {
    // the plan file is the one document the host takes from someone else. a
    // misspelled `schema_preview` read as a plan carrying none, and apply's early
    // delete gate is only reached by the plans that carry one.
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.json");
    std::fs::write(
        &path,
        r#"{"schema":{"types":{}},"ops":[],"schema_preveiw":{"deleted_object_types":["dcim.site"]}}"#,
    )
    .unwrap();
    let err = read_plan(&path).unwrap_err();
    assert!(format!("{err:#}").contains("schema_preveiw"), "{err:#}");
}

#[test]
fn preflight_output_path_rejects_a_directory() {
    // `-o outdir` where outdir exists: creating the parent says nothing, and the
    // real write fails with EISDIR after a full observation.
    let dir = tempdir().unwrap();
    let target = dir.path().join("outdir");
    std::fs::create_dir(&target).unwrap();
    let err = io::preflight_output_path(&target).expect_err("a directory is not a writable output");
    assert!(
        format!("{err:#}").contains("is a directory"),
        "the error must name the reason: {err:#}"
    );
}

#[cfg(unix)]
#[test]
fn preflight_output_path_rejects_an_unwritable_parent() {
    use std::os::unix::fs::PermissionsExt;
    // the parent exists and needs no creating, so ensure_parent_dir passes it and
    // the write fails with EACCES.
    let dir = tempdir().unwrap();
    let readonly = dir.path().join("ro");
    std::fs::create_dir(&readonly).unwrap();
    std::fs::set_permissions(&readonly, std::fs::Permissions::from_mode(0o555)).unwrap();

    // root ignores the mode bits, so the path really is writable there and a
    // rejection would be the wrong answer; assert whichever the os actually gives
    let denied = std::fs::write(readonly.join("direct"), b"").is_err();
    let result = io::preflight_output_path(&readonly.join("drift.json"));

    // restore before asserting, so a failure still lets tempdir clean up
    std::fs::set_permissions(&readonly, std::fs::Permissions::from_mode(0o755)).unwrap();
    if denied {
        let err = result.expect_err("a read-only parent is not a writable output");
        assert!(
            format!("{err:#}").contains("write output"),
            "the error must name the output write: {err:#}"
        );
    } else {
        result.expect("a parent this user can write to is a valid output");
    }
}

#[test]
fn preflight_output_path_leaves_no_probe_and_no_directory() {
    // side-effect-free: it creates the missing parents to probe them, then takes
    // every one back, so a run that dies later leaves nothing behind.
    let dir = tempdir().unwrap();
    let target = dir.path().join("brand").join("new").join("plan.json");
    io::preflight_output_path(&target).expect("a fresh nested path is writable");
    assert!(
        !dir.path().join("brand").exists(),
        "the probe must remove every directory it created"
    );
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "and leave no probe file"
    );
}

#[cfg(unix)]
#[test]
fn preflight_output_path_rejects_an_unwritable_existing_file() {
    use std::os::unix::fs::PermissionsExt;
    // the parent accepts writes, so the sibling probe passes it and the real
    // write fails with EACCES after a full observation.
    let dir = tempdir().unwrap();

    // root ignores the mode bits; ask the os on a separate file rather than
    // skipping, and assert whichever answer it gives
    let sentinel = dir.path().join("sentinel");
    std::fs::write(&sentinel, b"x").unwrap();
    std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o444)).unwrap();
    let denied = std::fs::write(&sentinel, b"y").is_err();

    let target = dir.path().join("plan.json");
    std::fs::write(&target, "previous").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o444)).unwrap();
    let result = io::preflight_output_path(&target);

    // restore before asserting, so a failure still lets tempdir clean up
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    if denied {
        let err = result.expect_err("an unwritable target is not a writable output");
        assert!(
            format!("{err:#}").contains("write output"),
            "the error must name the output write: {err:#}"
        );
    } else {
        result.expect("a target this user can write to is a valid output");
    }
    // and the probe reads the permission without touching the contents
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "previous");
}

#[cfg(unix)]
#[test]
fn preflight_output_path_does_not_hang_on_a_fifo() {
    // opening a fifo for write blocks until a reader attaches, so only a regular
    // target is probed directly. without that guard this never returns.
    let dir = tempdir().unwrap();
    let target = dir.path().join("fifo");
    let made = std::process::Command::new("mkfifo")
        .arg(&target)
        .status()
        .expect("mkfifo must be runnable");
    assert!(made.success(), "mkfifo failed");

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(io::preflight_output_path(&target).is_ok());
    });
    rx.recv_timeout(std::time::Duration::from_secs(10))
        .expect("the preflight must not block on a fifo");
}

#[cfg(unix)]
#[test]
fn preflight_output_path_accepts_a_character_device() {
    // the other side of that guard: /dev/null settles its own open at once, and
    // its parent takes no new file, so the sibling probe answers the wrong
    // question and refuses a target the write accepts.
    let target = Path::new("/dev/null");
    io::preflight_output_path(target).expect("/dev/null is a writable output");
}

#[test]
fn preflight_output_path_accepts_an_existing_file_and_keeps_it() {
    // overwriting an existing output is normal; the target probe must open it
    // without truncating.
    let dir = tempdir().unwrap();
    let target = dir.path().join("plan.json");
    std::fs::write(&target, "previous").unwrap();
    io::preflight_output_path(&target).expect("an existing writable file is a fine output");
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "previous");
    // and the write path still recreates what the probe removed
    let plan = Plan {
        schema: Schema::default(),
        ops: vec![],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    write_plan(&target, &plan).unwrap();
    assert_eq!(read_plan(&target).unwrap().ops.len(), 0);
}

#[test]
fn preflight_output_path_accepts_a_bare_filename() {
    // a bare filename has an empty parent, which create_dir_all cannot take.
    let _cwd = CwdGuard::acquire();
    let dir = tempdir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    let result = io::preflight_output_path(Path::new("plan.json"));
    let leftovers = std::fs::read_dir(dir.path()).unwrap().count();
    result.expect("a bare filename in a writable cwd is a valid output");
    assert_eq!(leftovers, 0, "the probe must clean up after itself");
}

#[test]
fn output_path_is_the_one_place_every_write_site_is_named() {
    // the chokepoint: a command that writes a file must report its path here, or
    // it goes unchecked.
    let out = PathBuf::from("out.json");
    assert_eq!(
        output_path(&Command::Plan {
            file: PathBuf::from("i.yaml"),
            output: Some(out.clone()),
            backend: None,
            backend_config: None,
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        }),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&Command::Apply {
            plan: PathBuf::from("p.json"),
            output: Some(out.clone()),
            backend: None,
            backend_config: None,
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        }),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&Command::Import {
            output: out.clone(),
            file: PathBuf::from("i.yaml"),
            backend: None,
            backend_config: None,
            stateless: false,
        }),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&Command::Map {
            action: None,
            file: None,
            spec: None,
            output: Some(out.clone()),
        }),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&Command::Validate {
            file: PathBuf::from("i.yaml"),
            output: Some(out.clone()),
        }),
        Some(out.as_path())
    );
    // the commands that write no file
    assert_eq!(
        output_path(&Command::Validate {
            file: PathBuf::from("i.yaml"),
            output: None,
        }),
        None
    );
    assert_eq!(
        output_path(&Command::Map {
            action: Some(MapAction::Transform {
                spec: PathBuf::from("s.yaml"),
                name: "t".into(),
                value: "1".into(),
                args: vec![],
            }),
            file: None,
            spec: None,
            output: None,
        }),
        None
    );
}

#[test]
fn cli_command_definition_is_valid() {
    // clap's own assertions over the derived command: catches duplicate flags,
    // malformed help, broken conflicts, etc. at test time rather than at runtime.
    use clap::CommandFactory;
    Cli::command().debug_assert();
}

#[test]
fn located_report_prefers_source_locations() {
    let mut key = BTreeMap::new();
    key.insert("site".to_string(), serde_json::json!("fra1"));
    let key = alembic_core::Key::from(key);
    let attrs = alembic_core::JsonMap::default();
    let object = alembic_core::Object::new(
        uuid::Uuid::from_u128(1),
        alembic_core::TypeName::new("dcim.site"),
        key,
        attrs,
    )
    .unwrap()
    .with_source(alembic_core::SourceLocation::file_line(
        "inventory.yaml",
        42,
    ));

    let report = alembic_core::ValidationReport {
        errors: vec![alembic_core::ValidationError::DuplicateUid(
            uuid::Uuid::from_u128(1),
        )],
    };
    let located = report.located(&[object]);

    assert_eq!(located.errors.len(), 1);
    let rendered = located.errors[0].to_string();
    assert!(rendered.contains("inventory.yaml:42"));
    assert!(rendered.contains("duplicate uid"));
    assert_eq!(
        located.errors[0].source.as_ref().unwrap().line,
        Some(42),
        "the line must survive into the document, not only into the message"
    );
}

#[tokio::test]
async fn run_validate_inventory() {
    let dir = tempdir().unwrap();
    let inventory = dir.path().join("inventory.yaml");
    std::fs::write(
        &inventory,
        r#"schema:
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

    let cli = Cli {
        command: Command::Validate {
            file: inventory,
            output: None,
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );
}

/// an inventory declaring `dcim.site`, with `attrs` extended by `extra`.
fn validate_fixture(dir: &Path, extra: &str) -> PathBuf {
    let inventory = dir.join("inventory.yaml");
    std::fs::write(
        &inventory,
        format!(
            r#"schema:
  types:
    dcim.site:
      key:
        site:
          type: slug
      fields:
        name:
          type: string
objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.site
    key:
      site: "fra1"
    attrs:
      name: "FRA1"
{extra}"#
        ),
    )
    .unwrap();
    inventory
}

#[tokio::test]
async fn run_validate_writes_an_empty_report_when_the_inventory_validates() {
    // the success path writes too: a ci gate wants an artifact either way, and an
    // absent file would be indistinguishable from a crash.
    let dir = tempdir().unwrap();
    let out = dir.path().join("nested/validation.json");
    let cli = Cli {
        command: Command::Validate {
            file: validate_fixture(dir.path(), ""),
            output: Some(out.clone()),
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );

    let raw = std::fs::read_to_string(&out).unwrap();
    let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        value["errors"],
        serde_json::json!([]),
        "a passing run writes an empty list, not a missing key: {raw}"
    );
}

#[tokio::test]
async fn run_validate_writes_the_located_errors_and_still_fails() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("validation.json");
    let cli = Cli {
        command: Command::Validate {
            file: validate_fixture(dir.path(), "      bogus: \"nope\"\n"),
            output: Some(out.clone()),
        },
    };
    let error = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert!(
        error.to_string().contains("validation failed"),
        "-o must not turn a failing validation into a success: {error}"
    );

    let report: alembic_core::LocatedReport =
        serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
    assert_eq!(report.errors.len(), 1);
    assert_eq!(
        report.errors[0].error,
        alembic_core::ValidationError::ExtraAttrField {
            type_name: "dcim.site".to_string(),
            field: "bogus".to_string(),
        }
    );
    // the loader canonicalizes, so match the file name rather than the temp path
    let source = report.errors[0].source.as_ref().expect("source location");
    assert!(source.file.ends_with("inventory.yaml"), "{source:?}");
    assert_eq!(source.line, Some(11));
}

#[tokio::test]
async fn run_map_ir() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.json");
    let spec = dir.path().join("map.yaml");
    let out = dir.path().join("out.json");
    // an ir inventory (dcim.site) to be renamed to location.site.
    std::fs::write(
        &input,
        r#"{
  "schema": {
    "types": {
      "dcim.site": {
        "key": { "site": { "type": "slug" } },
        "fields": { "name": { "type": "string" } }
      }
    }
  },
  "objects": [
    { "uid": "00000000-0000-0000-0000-000000000001", "type": "dcim.site",
      "key": { "site": "fra1" }, "attrs": { "name": "FRA1" } }
  ]
}"#,
    )
    .unwrap();
    std::fs::write(
        &spec,
        r#"schema:
  types:
    location.site:
      key:
        slug:
          type: slug
      fields:
        label:
          type: string
rules:
  - name: sites
    match: "dcim.site"
    emit:
      type: location.site
      key:
        slug: "${key.site}"
      attrs:
        label: "${attrs.name}"
"#,
    )
    .unwrap();
    std::env::set_current_dir(dir.path()).unwrap();

    let cli = Cli {
        command: Command::Map {
            action: None,
            file: Some(input),
            spec: Some(spec),
            output: Some(out.clone()),
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );
    let raw = std::fs::read_to_string(out).unwrap();
    assert!(raw.contains("location.site"));
    assert!(raw.contains("\"label\""));
    assert!(!raw.contains("dcim.site"));
}

#[tokio::test]
async fn run_map_transform_evaluates_a_transform() {
    let dir = tempdir().unwrap();
    let spec = dir.path().join("map.yaml");
    std::fs::write(
        &spec,
        "transforms:\n  inline: |\n    def cidr_host(v):\n        return v.split(\"/\")[0]\n",
    )
    .unwrap();
    let cli = Cli {
        command: Command::Map {
            action: Some(MapAction::Transform {
                spec,
                name: "cidr_host".to_string(),
                value: "\"10.0.0.1/24\"".to_string(),
                args: vec![],
            }),
            file: None,
            spec: None,
            output: None,
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );
}

#[tokio::test]
async fn run_map_transform_surfaces_fail() {
    let dir = tempdir().unwrap();
    let spec = dir.path().join("map.yaml");
    std::fs::write(
        &spec,
        "transforms:\n  inline: |\n    def reject(v):\n        fail(\"bad: \" + v)\n",
    )
    .unwrap();
    let cli = Cli {
        command: Command::Map {
            action: Some(MapAction::Transform {
                spec,
                name: "reject".to_string(),
                value: "\"x\"".to_string(),
                args: vec![],
            }),
            file: None,
            spec: None,
            output: None,
        },
    };
    let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert!(
        err.to_string().contains("transform reject failed"),
        "{err:#}"
    );
}

#[tokio::test]
async fn run_map_transform_rejects_invalid_json_value() {
    let dir = tempdir().unwrap();
    let spec = dir.path().join("map.yaml");
    std::fs::write(
        &spec,
        "transforms:\n  inline: |\n    def f(v):\n        return v\n",
    )
    .unwrap();
    let cli = Cli {
        command: Command::Map {
            action: Some(MapAction::Transform {
                spec,
                name: "f".to_string(),
                value: "not-json".to_string(),
                args: vec![],
            }),
            file: None,
            spec: None,
            output: None,
        },
    };
    let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert!(
        err.to_string().contains("value is not valid json"),
        "{err:#}"
    );
}

#[tokio::test]
async fn run_map_without_flat_args_errors() {
    let cli = Cli {
        command: Command::Map {
            action: None,
            file: None,
            spec: None,
            output: None,
        },
    };
    let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("alembic map requires -f, --spec, and -o"),
        "{err:#}"
    );
}

#[tokio::test]
async fn run_plan_and_apply_missing_credentials_errors() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    std::fs::write(
        &inventory,
        r#"schema:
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
    let plan_path = dir.path().join("plan.json");
    std::fs::write(&plan_path, r#"{ "ops": [] }"#).unwrap();
    std::env::set_current_dir(dir.path()).unwrap();

    for command in [
        Command::Plan {
            file: inventory,
            output: Some(dir.path().join("out.json")),
            backend: Some("netbox".to_string()),
            backend_config: None,
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
        Command::Apply {
            plan: plan_path,
            output: None,
            backend: Some("netbox".to_string()),
            backend_config: None,
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    ] {
        let err = run(Cli { command }, AppConfig::load().unwrap())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing NETBOX_URL"), "{err:#}");
    }
}

#[tokio::test]
async fn run_apply_interactive_delete_requires_allow_delete() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let plan_path = dir.path().join("plan.json");
    let plan = Plan {
        schema: alembic_core::Schema {
            types: BTreeMap::new(),
        },
        ops: vec![Op::Delete {
            uid: uuid::Uuid::from_u128(1),
            type_name: alembic_core::TypeName::new("dcim.site"),
            key: key_str("site=fra1"),
            backend_id: Some(BackendId::Int(1)),
            refs: Default::default(),
        }],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    write_plan(&plan_path, &plan).unwrap();
    std::env::set_current_dir(dir.path()).unwrap();

    // django is write-only, so it passes the capability gate and reaches the
    // delete gate; a read-only backend fails earlier
    let cli = Cli {
        command: Command::Apply {
            plan: plan_path,
            output: None,
            backend: Some("django".to_string()),
            backend_config: None,
            allow_delete: false,
            interactive: true,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    };
    let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert!(err
        .to_string()
        .contains("plan contains delete operations; re-run with --allow-delete"));
}

#[tokio::test]
async fn run_apply_read_only_backend_fails_before_prompting() {
    // the plan path is missing on purpose: the read-only error must fire before
    // read_plan (hence before the post-read_plan prompt loop) on both paths.
    // absence-of-prompt is checked out-of-process in tests/apply_capability.rs.
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let missing_plan = dir.path().join("does-not-exist.json");
    std::env::set_current_dir(dir.path()).unwrap();

    for interactive in [true, false] {
        let cli = Cli {
            command: Command::Apply {
                plan: missing_plan.clone(),
                output: None,
                backend: Some("peeringdb".to_string()),
                backend_config: None,
                allow_delete: false,
                interactive,
                only: vec![],
                only_file: None,
                no_stale_check: false,
            },
        };
        let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("backend is read-only; it cannot apply changes"),
            "interactive={interactive}: expected the read-only capability error \
             before the plan is read, got: {err}"
        );
    }
}

// a one-create plan against a generic rest backend, plus the config pointing at
// `base_url`. shared by the apply-report tests, which differ only in what the
// mocked POST answers.
fn generic_apply_fixture(dir: &Path, base_url: &str) -> (PathBuf, PathBuf) {
    let schema: alembic_core::Schema = alembic_engine::yaml::from_str(
        r#"
types:
  dcim.site:
    key:
      name:
        type: string
    fields:
      name:
        type: string
"#,
    )
    .unwrap();
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("fra1"));
    let plan = Plan {
        schema,
        ops: vec![Op::Create {
            uid: uuid::Uuid::from_u128(1),
            type_name: alembic_core::TypeName::new("dcim.site"),
            desired: alembic_core::Object {
                uid: uuid::Uuid::from_u128(1),
                type_name: alembic_core::TypeName::new("dcim.site"),
                key: key_str("name=fra1"),
                attrs: attrs.into(),
                source: None,
            },
        }],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    let plan_path = dir.join("plan.json");
    write_plan(&plan_path, &plan).unwrap();

    let config_path = dir.join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: generic\nconfig:\n  base_url: {base_url}\n  types:\n    dcim.site:\n      path: /sites/\n"
        ),
    )
    .unwrap();
    (plan_path, config_path)
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_refuses_a_plan_the_backend_moved_away_from() {
    use httpmock::Method::{GET, POST};

    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // planned as a create of an absent site; someone made one by hand since
    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/sites/");
        then.status(200)
            .json_body(serde_json::json!([{"id": 5, "name": "fra1", "description": "by hand"}]));
    });
    let creates = server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });
    let schema: alembic_core::Schema = alembic_engine::yaml::from_str(
        "types:\n  dcim.site:\n    key:\n      name: {type: string}\n    fields:\n      description: {type: string}\n",
    )
    .unwrap();
    let mut attrs = BTreeMap::new();
    attrs.insert("description".to_string(), serde_json::json!("planned"));
    let site = alembic_core::Object {
        uid: uuid::Uuid::from_u128(1),
        type_name: alembic_core::TypeName::new("dcim.site"),
        key: key_str("name=fra1"),
        attrs: attrs.into(),
        source: None,
    };
    let plan_path = dir.path().join("plan.json");
    write_plan(
        &plan_path,
        &Plan {
            schema,
            ops: vec![Op::Create {
                uid: site.uid,
                type_name: site.type_name.clone(),
                desired: site,
            }],
            summary: None,
            schema_preview: None,
            effects: None,
            adopt_by_key: None,
        },
    )
    .unwrap();
    let config_path = dir.path().join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: generic\nconfig:\n  base_url: {}\n  types:\n    dcim.site:\n      path: /sites/\n",
            server.base_url()
        ),
    )
    .unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    let apply = |no_stale_check: bool| Cli {
        command: Command::Apply {
            plan: plan_path.clone(),
            output: None,
            backend: None,
            backend_config: Some(config_path.clone()),
            allow_delete: false,
            interactive: false,
            no_stale_check,
            only: vec![],
            only_file: None,
        },
    };

    let err = run(apply(false), AppConfig::load().unwrap())
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("the backend changed since the plan was made"),
        "{msg}"
    );
    assert!(
        msg.contains("did not exist when planned and now does"),
        "{msg}"
    );
    assert_eq!(exit::code_for(&err), exit::INVALID_INPUT);
    assert_eq!(creates.calls(), 0, "nothing is written");

    assert_eq!(
        run(apply(true), AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );
    assert_eq!(creates.calls(), 1);
}

/// an empty backend, for the read apply's stale-plan check makes.
fn serve_empty_listings(server: &httpmock::MockServer) {
    server.mock(|when, then| {
        when.method(httpmock::Method::GET);
        then.status(200).json_body(serde_json::json!([]));
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_writes_the_report_to_output() {
    use httpmock::Method::POST;

    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    serve_empty_listings(&server);
    server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), &server.base_url());
    let report_path = dir.path().join("nested/report.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Apply {
            plan: plan_path,
            output: Some(report_path.clone()),
            backend: None,
            backend_config: Some(config_path),
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    assert_eq!(result.unwrap(), ExitCode::SUCCESS);

    let raw = std::fs::read_to_string(&report_path).unwrap();
    let report: ApplyReport = serde_json::from_str(&raw).unwrap();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].uid, uuid::Uuid::from_u128(1));
    assert_eq!(report.applied[0].type_name.as_str(), "dcim.site");
    assert_eq!(
        report.applied[0].backend_id,
        Some(BackendId::Int(7)),
        "the report must carry the backend id the create returned"
    );
    // absent, not empty, when the run resumed from nothing
    assert!(
        !raw.contains("resumed"),
        "a non-resumed run's report json must be unchanged: {raw}"
    );
    assert!(
        !raw.contains("previously_applied_count"),
        "a non-resumed apply must not report a resume count: {raw}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_against_an_unreachable_backend_exits_unavailable() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // port 1 refuses the connection; nothing was applied, so nothing resumes
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), "http://127.0.0.1:1");

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Apply {
            plan: plan_path,
            output: None,
            backend: None,
            backend_config: Some(config_path),
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    };
    let err = run(cli, AppConfig::load().unwrap()).await.unwrap_err();
    assert_eq!(exit::code_for(&err), exit::UNAVAILABLE, "{err:#}");
}

// a site plus a device referencing it, against a generic rest backend. the plan
// shape resume exists for: the run dies between the two, and the device can only
// be written once the site's backend id is known.
fn generic_resume_fixture(dir: &Path, base_url: &str) -> (PathBuf, PathBuf) {
    let schema: alembic_core::Schema = alembic_engine::yaml::from_str(
        r#"
types:
  dcim.site:
    key:
      name:
        type: string
    fields:
      name:
        type: string
  dcim.device:
    key:
      name:
        type: string
    fields:
      name:
        type: string
      site:
        type: ref
        target: dcim.site
"#,
    )
    .unwrap();
    let site_uid = uuid::Uuid::from_u128(1);
    let device_uid = uuid::Uuid::from_u128(2);
    let mut site_attrs = BTreeMap::new();
    site_attrs.insert("name".to_string(), serde_json::json!("fra1"));
    let mut device_attrs = BTreeMap::new();
    device_attrs.insert("name".to_string(), serde_json::json!("edge1"));
    device_attrs.insert("site".to_string(), serde_json::json!(site_uid.to_string()));
    let plan = Plan {
        schema,
        ops: vec![
            Op::Create {
                uid: site_uid,
                type_name: alembic_core::TypeName::new("dcim.site"),
                desired: alembic_core::Object {
                    uid: site_uid,
                    type_name: alembic_core::TypeName::new("dcim.site"),
                    key: key_str("name=fra1"),
                    attrs: site_attrs.into(),
                    source: None,
                },
            },
            Op::Create {
                uid: device_uid,
                type_name: alembic_core::TypeName::new("dcim.device"),
                desired: alembic_core::Object {
                    uid: device_uid,
                    type_name: alembic_core::TypeName::new("dcim.device"),
                    key: key_str("name=edge1"),
                    attrs: device_attrs.into(),
                    source: None,
                },
            },
        ],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    let plan_path = dir.join("plan.json");
    write_plan(&plan_path, &plan).unwrap();

    let config_path = dir.join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            // the two runs talk to two mock servers standing in for one backend, so
            // the config pins the instance: identity does not move with the port.
            "backend: generic\ninstance: resume-test\nconfig:\n  base_url: {base_url}\n  types:\n    dcim.site:\n      path: /sites/\n    dcim.device:\n      path: /devices/\n"
        ),
    )
    .unwrap();
    (plan_path, config_path)
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_only_applies_the_named_uids_and_reports_the_rest() {
    use httpmock::Method::POST;

    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let server = httpmock::MockServer::start();
    serve_empty_listings(&server);
    let sites = server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });
    let devices = server.mock(|when, then| {
        when.method(POST).path("/devices/");
        then.status(201).json_body(serde_json::json!({"id": 9}));
    });
    let (plan_path, config_path) = generic_resume_fixture(dir.path(), &server.base_url());
    let report_path = dir.path().join("report.json");
    std::env::set_current_dir(dir.path()).unwrap();
    let apply = |only: Vec<uuid::Uuid>| Cli {
        command: Command::Apply {
            plan: plan_path.clone(),
            output: Some(report_path.clone()),
            backend: None,
            backend_config: Some(config_path.clone()),
            allow_delete: false,
            interactive: false,
            only,
            only_file: None,
            no_stale_check: false,
        },
    };

    // the device references the site the plan creates: refused before any write
    let err = run(
        apply(vec![uuid::Uuid::from_u128(2)]),
        AppConfig::load().unwrap(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("references dcim.site"),
        "{err:#}"
    );
    assert_eq!(exit::code_for(&err), exit::USAGE);
    assert_eq!(sites.calls() + devices.calls(), 0);

    assert_eq!(
        run(
            apply(vec![uuid::Uuid::from_u128(1)]),
            AppConfig::load().unwrap(),
        )
        .await
        .unwrap(),
        ExitCode::SUCCESS
    );
    assert_eq!((sites.calls(), devices.calls()), (1, 0));
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(
        report["applied"][0]["uid"],
        uuid::Uuid::from_u128(1).to_string()
    );
    assert_eq!(
        report["skipped"],
        serde_json::json!([{
            "uid": uuid::Uuid::from_u128(2).to_string(),
            "type_name": "dcim.device",
            "op": "create",
        }])
    );
}

#[test]
fn apply_only_conflicts_with_interactive() {
    assert!(Cli::try_parse_from([
        "alembic",
        "apply",
        "-p",
        "plan.json",
        "-i",
        "--only",
        "00000000-0000-0000-0000-000000000001",
    ])
    .is_err());
    assert!(Cli::try_parse_from([
        "alembic",
        "apply",
        "-p",
        "plan.json",
        "--only",
        "00000000-0000-0000-0000-000000000001,00000000-0000-0000-0000-000000000002",
    ])
    .is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_resumes_with_the_ids_the_interrupted_run_created() {
    use httpmock::Method::POST;

    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let report_path = dir.path().join("report.json");

    // run 1 creates the site and dies on the device. no state is saved: apply only
    // saves on the success path.
    let first = httpmock::MockServer::start();
    serve_empty_listings(&first);
    first.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });
    first.mock(|when, then| {
        when.method(POST).path("/devices/");
        then.status(500);
    });
    let (plan_path, config_path) = generic_resume_fixture(dir.path(), &first.base_url());
    std::env::set_current_dir(dir.path()).unwrap();
    let result = run(
        Cli {
            command: Command::Apply {
                plan: plan_path.clone(),
                output: Some(report_path.clone()),
                backend: None,
                backend_config: Some(config_path),
                allow_delete: false,
                interactive: false,
                only: vec![],
                only_file: None,
                no_stale_check: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;
    let err = result.expect_err("the device create fails");
    assert_eq!(exit::code_for(&err), exit::RESUMABLE, "{err:#}");
    assert!(!state_path.exists(), "a failed apply saves no state");

    // run 2 is a cold start against a fresh backend: the site must not be created
    // again, and the device must go out with the id the first run got for it.
    let second = httpmock::MockServer::start();
    serve_empty_listings(&second);
    let sites = second.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 99}));
    });
    let devices = second.mock(|when, then| {
        when.method(POST)
            .path("/devices/")
            .json_body_includes(r#"{"site": 7}"#);
        then.status(201).json_body(serde_json::json!({"id": 9}));
    });
    let (plan_path, config_path) = generic_resume_fixture(dir.path(), &second.base_url());
    std::env::set_current_dir(dir.path()).unwrap();
    let result = run(
        Cli {
            command: Command::Apply {
                plan: plan_path,
                output: Some(report_path.clone()),
                backend: None,
                backend_config: Some(config_path),
                allow_delete: false,
                interactive: false,
                only: vec![],
                only_file: None,
                no_stale_check: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;
    assert_eq!(result.unwrap(), ExitCode::SUCCESS);

    sites.assert_calls(0);
    devices.assert_calls(1);

    let report: ApplyReport =
        serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    assert_eq!(
        report.applied.iter().map(|a| a.uid).collect::<Vec<_>>(),
        vec![uuid::Uuid::from_u128(2)],
        "`applied` stays this run's ops"
    );
    assert_eq!(
        report
            .resumed
            .iter()
            .map(|a| (a.uid, a.backend_id.clone()))
            .collect::<Vec<_>>(),
        vec![(uuid::Uuid::from_u128(1), Some(BackendId::Int(7)))]
    );
    assert_eq!(report.previously_applied_count, Some(1));

    // and the recovered mapping lands in state, so a later rename plans an update
    // rather than a duplicate create.
    let state = StateStore::load(&state_path).unwrap();
    assert_eq!(
        state.backend_id(
            alembic_core::TypeName::new("dcim.site"),
            uuid::Uuid::from_u128(1)
        ),
        Some(BackendId::Int(7))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_rejects_a_bad_output_path_before_touching_the_backend() {
    use httpmock::Method::POST;

    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), &server.base_url());
    // the report path's parent is a file, so it can never be created
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, "").unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Apply {
            plan: plan_path,
            output: Some(blocker.join("report.json")),
            backend: None,
            backend_config: Some(config_path),
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    result.expect_err("a bad -o must fail the run");
    assert_eq!(
        mock.calls(),
        0,
        "the output path must be rejected before anything is written to the backend"
    );
    assert!(!state_path.exists(), "no state must be saved either");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_writes_no_report_when_the_apply_fails() {
    use httpmock::Method::POST;

    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), &server.base_url());
    let report_path = dir.path().join("report.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Apply {
            plan: plan_path,
            output: Some(report_path.clone()),
            backend: None,
            backend_config: Some(config_path),
            allow_delete: false,
            interactive: false,
            only: vec![],
            only_file: None,
            no_stale_check: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    result.expect_err("a failing apply must not report success");
    assert!(
        !report_path.exists(),
        "a partial apply must not leave a report claiming it completed"
    );
}

// registers the nautobot bootstrap list mocks shared by the plan/report tests:
// content-types (one `dcim.device`) and the openapi route serving it, empty
// custom-fields, empty tags, and a `dcim/devices/` list returning `device_results`. httpmock mocks persist for
// the server's lifetime (only `MockServer` implements `Drop`), so the mock
// handles are dropped and just the server is returned.
fn nautobot_plan_server(device_results: serde_json::Value) -> httpmock::MockServer {
    use httpmock::Method::GET;
    use serde_json::json;

    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/swagger.json");
        then.status(200)
            .json_body(json!({"paths": {"/dcim/devices/": {
                "get": {"responses": {"200": {"content": {"application/json": {
                    "schema": {"$ref": "#/components/schemas/PaginatedDeviceList"}
                }}}}},
                "post": {}
            }}}));
    });
    server.mock(|when, then| {
        when.method(GET).path("/api/extras/content-types/");
        then.status(200).json_body(json!({
            "count": 1,
            "next": null,
            "previous": null,
            "results": [{
                "app_label": "dcim",
                "model": "device",
                "display": "Device"
            }]
        }));
    });
    server.mock(|when, then| {
        when.method(GET).path("/api/extras/custom-fields/");
        then.status(200).json_body(json!({
            "count": 0,
            "next": null,
            "previous": null,
            "results": []
        }));
    });
    server.mock(|when, then| {
        when.method(GET).path("/api/extras/tags/");
        then.status(200).json_body(json!({
            "count": 0,
            "next": null,
            "previous": null,
            "results": []
        }));
    });
    let count = device_results.as_array().map_or(0, |r| r.len());
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/dcim/devices/")
            .query_param("limit", "200")
            .query_param("offset", "0");
        then.status(200).json_body(json!({
            "count": count,
            "next": null,
            "previous": null,
            "results": device_results
        }));
    });
    server
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_nautobot_backend() {
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    let server = nautobot_plan_server(json!([]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let out = dir.path().join("plan.json");
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.device:
      key:
        name:
          type: string
      fields:
        name:
          type: string
objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.device
    key:
      name: "leaf01"
    attrs:
      name: "leaf01"
"#,
    )
    .unwrap();
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );

    let plan = read_plan(&out).unwrap();
    assert!(
        matches!(
            plan.ops.as_slice(),
            [Op::Create { uid, type_name, .. }]
                if *uid == uuid::Uuid::from_u128(1) && type_name.as_str() == "dcim.device"
        ),
        "{:?}",
        plan.ops
    );
}

#[test]
fn plan_takes_a_shared_lock_only_when_it_saves_nothing() {
    assert_eq!(state_lock_for_plan(true, false, false), StateLock::Shared);
    assert_eq!(state_lock_for_plan(false, true, false), StateLock::Shared);
    // --provision writes backend schema, so it is not a read-only run
    assert_eq!(state_lock_for_plan(true, false, true), StateLock::Exclusive);
    // the write path saves state
    assert_eq!(
        state_lock_for_plan(false, false, false),
        StateLock::Exclusive
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_concurrent_report_runs_both_succeed() {
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    let server = nautobot_plan_server(json!([]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let config = dir.path().join("adapter.yaml");
    write_device_inventory(&inventory);
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    // a reader of the test's own, so the two runs overlap by construction rather
    // than by scheduling luck.
    let reader = StateStore::load_with(&state_path, StateLock::Shared).unwrap();
    let (first, second) = tokio::join!(
        run(
            report_cli(inventory.clone(), config.clone()),
            AppConfig::load().unwrap()
        ),
        run(report_cli(inventory, config), AppConfig::load().unwrap()),
    );
    drop(reader);

    assert_eq!(first.expect("first drift report"), ExitCode::from(2));
    assert_eq!(
        second.expect("a second drift report must not be refused by the first"),
        ExitCode::from(2)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saving_plan_run_is_refused_while_a_report_runs() {
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    let server = nautobot_plan_server(json!([]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let config = dir.path().join("adapter.yaml");
    write_device_inventory(&inventory);
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    // the reader stands in for a running drift report.
    let reader = StateStore::load_with(&state_path, StateLock::Shared).unwrap();
    let saving = Cli {
        command: Command::Plan {
            file: inventory.clone(),
            output: Some(dir.path().join("plan.json")),
            backend: None,
            backend_config: Some(config.clone()),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let refused = run(saving, AppConfig::load().unwrap()).await;
    // --provision writes schema, so it stays exclusive even under --report
    let mut provisioning = report_cli(inventory, config);
    if let Command::Plan { provision, .. } = &mut provisioning.command {
        *provision = true;
    }
    let refused_provision = run(provisioning, AppConfig::load().unwrap()).await;
    drop(reader);

    for err in [
        refused.expect_err("a saving run must not start under a reader"),
        refused_provision.expect_err("--provision must not start under a reader"),
    ] {
        assert!(
            err.to_string().contains("state lock"),
            "expected a state-lock error, got: {err}"
        );
    }
}

fn write_device_inventory(path: &Path) {
    std::fs::write(
        path,
        r#"
schema:
  types:
    dcim.device:
      key:
        name:
          type: string
      fields:
        name:
          type: string
objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.device
    key:
      name: "leaf01"
    attrs:
      name: "leaf01"
"#,
    )
    .unwrap();
}

fn report_cli(file: PathBuf, config: PathBuf) -> Cli {
    Cli {
        command: Command::Plan {
            file,
            output: None,
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_writes_the_drift_report_to_output() {
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    // the backend holds leaf01, intent declares leaf02: one extra, one missing.
    let server = nautobot_plan_server(json!([{ "id": "uuid-leaf01", "name": "leaf01" }]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let out = dir.path().join("nested/drift.json");
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.device:
      key:
        name:
          type: string
      fields:
        name:
          type: string
objects:
  - uid: "00000000-0000-0000-0000-000000000002"
    type: dcim.device
    key:
      name: "leaf02"
    attrs:
      name: "leaf02"
"#,
    )
    .unwrap();
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    assert_eq!(result.unwrap(), ExitCode::from(2));

    let drift: DriftReport = serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
    assert_eq!(drift.missing.len(), 1);
    assert_eq!(drift.missing[0].key, key_str("name=leaf02"));
    // report mode forces delete-detection, so the extra rides in the file too,
    // without --allow-delete
    assert_eq!(drift.extra.len(), 1);
    assert_eq!(drift.extra[0].key, key_str("name=leaf01"));
    assert!(drift.changed.is_empty());
    assert!(
        !state_path.exists(),
        "writing the report must not turn --report into a state write"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_carries_the_schema_preview_into_the_drift_report() {
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    let server = nautobot_plan_server(json!([{ "id": "uuid-leaf01", "name": "leaf01" }]));
    // the native-field probe preview issues before deciding a declared field is
    // custom; without it the preview errors and never reaches the report.
    server.mock(|when, then| {
        when.method(httpmock::Method::OPTIONS)
            .path("/api/dcim/devices/");
        then.status(200)
            .json_body(json!({ "actions": { "POST": { "name": {} } } }));
    });
    server.mock(|when, then| {
        when.method(httpmock::Method::GET)
            .path("/api/dcim/devices/")
            .query_param("limit", "1");
        then.status(200).json_body(json!({
            "count": 0,
            "next": null,
            "previous": null,
            "results": []
        }));
    });
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let out = dir.path().join("drift.json");
    let config = dir.path().join("adapter.yaml");
    // asset_tag is not native to dcim.device and the backend has no custom
    // fields, so the preview reports one field apply would create.
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.device:
      key:
        name:
          type: string
      fields:
        name:
          type: string
        asset_tag:
          type: string
objects:
  - uid: "00000000-0000-0000-0000-000000000002"
    type: dcim.device
    key:
      name: "leaf02"
    attrs:
      name: "leaf02"
      asset_tag: "AT-2"
"#,
    )
    .unwrap();
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    assert_eq!(result.unwrap(), ExitCode::from(2));

    let raw = std::fs::read_to_string(&out).unwrap();
    let drift: DriftReport = serde_json::from_str(&raw).unwrap();
    let preview = drift.schema_preview.unwrap_or_else(|| {
        panic!("the preview the run already computed must ride in the file: {raw}")
    });
    assert_eq!(preview.created_fields, vec!["dcim.device.asset_tag"]);
    // the drift categories are unaffected by the preview riding along.
    assert_eq!(drift.missing.len(), 1);
    assert_eq!(drift.extra.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_carries_an_empty_schema_preview_for_a_backend_that_provisions_nothing() {
    // an adapter overriding neither provisioning method reports nothing to
    // provision, the same document the generic backend writes.
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;

    let adapter = example_binary("minimal_external_adapter");
    let inventory = write_minimal_inventory(dir.path());
    let out = dir.path().join("drift.json");
    let config = dir.path().join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: Some("external".to_string()),
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    assert_eq!(result.unwrap(), ExitCode::SUCCESS);

    let raw = std::fs::read_to_string(&out).unwrap();
    let report: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(report["changed"], serde_json::json!([]));
    assert_eq!(report["missing"], serde_json::json!([]));
    assert_eq!(report["extra"], serde_json::json!([]));
    assert_eq!(
        report["schema_preview"],
        serde_json::json!({}),
        "nothing to provision is a report, not an omission"
    );
    assert_eq!(report["state"]["storage"], "local");
    assert_eq!(report["state"]["present"], false);
    assert_eq!(report["state"]["bindings_loaded"], 0);
    assert_eq!(report["matching"]["by_state"], 0);
    assert_eq!(report["matching"]["by_key"], 0);
    assert_eq!(report["matching"]["adopted"], 0);
    assert_eq!(report["matching"]["to_create"], 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_rejects_a_bad_output_path_before_observing() {
    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.any_request();
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // a declared type, so observing would issue requests if it were reached
    let inventory = write_site_inventory(dir.path());
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();
    // the report path's parent is a file, so it can never be created
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, "").unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(blocker.join("drift.json")),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = result.expect_err("a bad -o must fail the run");
    assert!(
        format!("{err:#}").contains("create output directory"),
        "the run must fail on the output path: {err:#}"
    );
    assert_eq!(
        mock.calls(),
        0,
        "the output path must be rejected before the backend is observed"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn run_plan_rejects_an_unwritable_existing_output_file_before_observing() {
    use std::os::unix::fs::PermissionsExt;
    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.any_request();
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = write_site_inventory(dir.path());
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();
    // an existing target that denies writes: the parent accepts them, so only a
    // probe of the target itself catches it before the observation is paid for
    let target = dir.path().join("plan.json");
    std::fs::write(&target, "previous").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o444)).unwrap();
    // root ignores the mode bits, so ask the os rather than skipping
    let sentinel = dir.path().join("sentinel");
    std::fs::write(&sentinel, b"x").unwrap();
    std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o444)).unwrap();
    let denied = std::fs::write(&sentinel, b"y").is_err();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(target.clone()),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();

    if denied {
        let err = result.expect_err("a bad -o must fail the run");
        assert!(
            format!("{err:#}").contains("write output"),
            "the run must fail on the output path: {err:#}"
        );
        assert_eq!(
            mock.calls(),
            0,
            "the output path must be rejected before the backend is observed"
        );
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "previous");
    } else {
        // running as root: the path really is writable, so the run gets as far
        // as the backend and dies there instead
        let err = result.expect_err("the mock backend answers 500");
        assert!(
            !format!("{err:#}").contains("write output"),
            "a writable target must not be rejected: {err:#}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_rejects_an_output_path_that_is_a_directory_before_observing() {
    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.any_request();
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = write_site_inventory(dir.path());
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();
    // an existing directory: the parent is creatable, so only a real write probe
    // catches it, and without one the run pays for a full observation first
    let target = dir.path().join("outdir");
    std::fs::create_dir(&target).unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(target),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = result.expect_err("a bad -o must fail the run");
    assert!(
        format!("{err:#}").contains("is a directory"),
        "the run must fail on the output path: {err:#}"
    );
    assert_eq!(
        mock.calls(),
        0,
        "the output path must be rejected before the backend is observed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_leaves_no_output_directory_when_observing_fails() {
    let _cwd = CwdGuard::acquire_async().await;
    let server = httpmock::MockServer::start();
    let _mock = server.mock(|when, then| {
        when.any_request();
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = write_site_inventory(dir.path());
    let config = dir.path().join("adapter.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();
    let out_dir = dir.path().join("brand_new_dir");

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out_dir.join("plan.json")),
            backend: None,
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    result.expect_err("observing a 500 backend must fail the run");
    assert!(
        !out_dir.exists(),
        "a plan that never got to write must leave no output directory behind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_refuses_a_write_only_backend() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // one declared object: the run this refuses used to report it `missing`,
    // having observed nothing.
    let inventory = write_site_inventory(dir.path());
    // a parent that does not exist yet, so the output preflight has real work to
    // do first: the refusal below is the guard's, not the preflight's.
    let out = dir.path().join("nested/drift.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: Some("django".to_string()),
            backend_config: None,
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = result.expect_err("a write-only backend has no drift to report");
    let err = format!("{err:#}");
    assert!(err.contains("write-only"), "{err}");
    assert!(err.contains("cannot observe state"), "{err}");
    assert!(err.contains("without --report"), "{err}");
    // and it leaves nothing behind: no document, and the parent the preflight
    // created to probe with is gone again.
    assert!(!out.exists(), "a refused report must write no document");
    assert!(!out.parent().unwrap().exists());
    assert!(!state_path.exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_reports_an_unwritable_output_ahead_of_the_refusal() {
    use std::os::unix::fs::PermissionsExt;
    // both are wrong at once. the output preflight (#325) runs for every command
    // before a backend is built, so it answers first, and the refusal below never
    // gets to speak. docs/cli.md says so; this is what keeps that true.
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = write_site_inventory(dir.path());
    // an existing target that denies writes, under a parent that allows them
    let out = dir.path().join("drift.json");
    std::fs::write(&out, "previous").unwrap();
    std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o444)).unwrap();
    // root ignores the mode bits, so ask the os rather than skipping
    let sentinel = dir.path().join("sentinel");
    std::fs::write(&sentinel, b"x").unwrap();
    std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o444)).unwrap();
    if std::fs::write(&sentinel, b"y").is_ok() {
        return;
    }

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: Some("django".to_string()),
            backend_config: None,
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = format!("{:#}", result.expect_err("an unwritable -o must fail"));
    assert!(err.contains("write output:"), "{err}");
    assert!(
        !err.contains("write-only"),
        "the path check answers first, not the refusal: {err}"
    );
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "previous");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_refuses_an_external_adapter_declaring_emitter() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // the example stubs a successful empty `read`, so only the declared role
    // stands between the report and an observation of nothing.
    let adapter = example_binary("emitter_role_adapter");
    let inventory = write_site_inventory(dir.path());
    let config = dir.path().join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: None,
            backend: Some("external".to_string()),
            backend_config: Some(config),
            provision: false,
            dry_run: false,
            report: true,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = result.expect_err("a declared emitter has no drift to report");
    assert!(
        format!("{err:#}").contains("backend is write-only; it cannot observe state"),
        "{err:#}"
    );
}

// an external backend pointing at the observer example, the inventory to run it
// against, and the path the example appends each received method to.
fn observer_role_fixture(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let adapter = example_binary("observer_role_adapter");
    let log = dir.join("methods.log");
    let config = dir.join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\nenv:\n  OBSERVER_ROLE_ADAPTER_LOG: \"{}\"\n",
            adapter.display(),
            log.display()
        ),
    )
    .unwrap();
    (write_site_inventory(dir), config, log)
}

// every method the example recorded receiving, having asserted that the log
// happened at all and that none of the methods was a provisioning one.
fn methods_without_provisioning(log: &Path) -> String {
    let methods = std::fs::read_to_string(log).expect("the example wrote its method log");
    assert!(
        methods.contains("capabilities"),
        "the log records what the host sent, got: {methods}"
    );
    assert!(
        !methods.contains("ensure_schema") && !methods.contains("preview_schema"),
        "the host must never ask a declared observer for schema, got: {methods}"
    );
    methods
}

#[tokio::test(flavor = "multi_thread")]
async fn run_refuses_to_write_an_external_adapter_declaring_observer() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    // the example stubs a successful `write`, so only the declared role stands
    // between the plan and a write.
    let (inventory, config, log) = observer_role_fixture(dir.path());
    // the plan path is missing on purpose: the refusal fires before read_plan,
    // as run_apply_read_only_backend_fails_before_prompting pins for a built-in
    let plan_path = dir.path().join("does-not-exist.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let provision = run(
        Cli {
            command: Command::Plan {
                file: inventory,
                output: Some(dir.path().join("provisioned.json")),
                backend: Some("external".to_string()),
                backend_config: Some(config.clone()),
                provision: true,
                dry_run: false,
                report: false,
                allow_delete: false,
                no_adopt: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;
    let applied = run(
        Cli {
            command: Command::Apply {
                plan: plan_path,
                output: None,
                backend: Some("external".to_string()),
                backend_config: Some(config),
                allow_delete: false,
                interactive: false,
                only: vec![],
                only_file: None,
                no_stale_check: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;

    for (command, result) in [("plan --provision", provision), ("apply", applied)] {
        let err = format!(
            "{:#}",
            result.expect_err("a declared observer cannot be written to")
        );
        assert!(
            err.contains("backend is read-only; it cannot apply changes"),
            "{command}: {err}"
        );
    }
    // the refusal comes before the request, not from an error the adapter raised
    let methods = methods_without_provisioning(&log);
    assert!(!methods.contains("write"), "nothing was written: {methods}");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_and_import_an_external_adapter_declaring_observer() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let (inventory, config, log) = observer_role_fixture(dir.path());

    std::env::set_current_dir(dir.path()).unwrap();
    let planned = run(
        Cli {
            command: Command::Plan {
                file: inventory.clone(),
                output: Some(dir.path().join("plan.json")),
                backend: Some("external".to_string()),
                backend_config: Some(config.clone()),
                provision: false,
                dry_run: false,
                report: false,
                allow_delete: false,
                no_adopt: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;
    let imported = run(
        Cli {
            command: Command::Import {
                output: dir.path().join("observed.json"),
                file: inventory,
                backend: Some("external".to_string()),
                backend_config: Some(config),
                stateless: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;

    assert_eq!(
        planned.expect("a declared observer plans"),
        ExitCode::SUCCESS
    );
    assert_eq!(
        imported.expect("a declared observer imports"),
        ExitCode::SUCCESS
    );
    let methods = methods_without_provisioning(&log);
    assert!(methods.contains("read"), "both commands read: {methods}");
}

fn write_ref_chain_inventory(dir: &Path) -> PathBuf {
    let inventory = dir.join("chain.yaml");
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.site:
      key:
        slug:
          type: slug
      fields:
        slug:
          type: slug
        name:
          type: string
    dcim.device:
      key:
        site:
          type: ref
          target: dcim.site
        name:
          type: string
      fields:
        site:
          type: ref
          target: dcim.site
        name:
          type: string
    dcim.interface:
      key:
        device:
          type: ref
          target: dcim.device
        name:
          type: string
      fields:
        device:
          type: ref
          target: dcim.device
        name:
          type: string
# canonical uids, as `alembic import` writes them: a ref-typed key field names
# the uid its target derives.
objects:
  - uid: "8c998348-947f-568d-bbb0-efbed3c3f903"
    type: dcim.site
    key:
      slug: "fra1"
    attrs:
      slug: "fra1"
      name: "FRA1"
  - uid: "46a4f856-9778-577f-bb3a-d9c63a59fe56"
    type: dcim.device
    key:
      site: "8c998348-947f-568d-bbb0-efbed3c3f903"
      name: "leaf01"
    attrs:
      site: "8c998348-947f-568d-bbb0-efbed3c3f903"
      name: "leaf01"
  - uid: "e677c075-7bc8-54b5-ac34-ee71611bc7a1"
    type: dcim.interface
    key:
      device: "46a4f856-9778-577f-bb3a-d9c63a59fe56"
      name: "eth0"
    attrs:
      device: "46a4f856-9778-577f-bb3a-d9c63a59fe56"
      name: "eth0"
"#,
    )
    .unwrap();
    inventory
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_adopts_a_backend_whose_keys_hold_refs() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;

    let adapter = example_binary("ref_chain_adapter");
    let log = dir.path().join("reads.log");
    let config = dir.path().join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\nenv:\n  REF_CHAIN_ADAPTER_LOG: \"{}\"\n",
            adapter.display(),
            log.display()
        ),
    )
    .unwrap();
    let inventory = write_ref_chain_inventory(dir.path());
    let out = dir.path().join("plan.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let planned = run(
        Cli {
            command: Command::Plan {
                file: inventory,
                output: Some(out.clone()),
                backend: Some("external".to_string()),
                backend_config: Some(config),
                provision: false,
                dry_run: false,
                report: false,
                allow_delete: false,
                no_adopt: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;
    assert_eq!(planned.expect("the chain plans"), ExitCode::SUCCESS);

    let plan: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
    assert_eq!(
        plan["ops"].as_array().map(Vec::len),
        Some(0),
        "the backend already holds the chain: {}",
        plan["ops"]
    );
    let reads = std::fs::read_to_string(&log).unwrap().lines().count();
    assert_eq!(reads, 1, "the adapter resolves the chain in its own read");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_refuses_an_adapter_that_reports_refs_as_backend_ids() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;

    let config = dir.path().join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            example_binary("raw_ref_adapter").display()
        ),
    )
    .unwrap();
    let inventory = write_ref_chain_inventory(dir.path());
    let out = dir.path().join("plan.json");

    std::env::set_current_dir(dir.path()).unwrap();
    let planned = run(
        Cli {
            command: Command::Plan {
                file: inventory,
                output: Some(out.clone()),
                backend: Some("external".to_string()),
                backend_config: Some(config),
                provision: false,
                dry_run: false,
                report: false,
                allow_delete: false,
                no_adopt: false,
            },
        },
        AppConfig::load().unwrap(),
    )
    .await;

    let error = match planned {
        // the backend holds all three objects, so a plan here is a plan of
        // creates that duplicate them.
        Ok(_) => panic!(
            "the plan was taken: {}",
            std::fs::read_to_string(&out).unwrap_or_default()
        ),
        Err(err) => format!("{err:#}"),
    };
    assert!(
        error.contains("dcim.device.key.site -> dcim.site 1"),
        "{error}"
    );
    assert!(
        error.contains("dcim.interface.key.device -> dcim.device 2"),
        "{error}"
    );
    assert!(error.contains("docs/external-adapters.md"), "{error}");
}

#[test]
fn should_detect_deletes_forces_on_for_report() {
    // report mode never applies the plan, so it forces delete-detection on to
    // surface backend-only objects as `extra`.
    assert!(should_detect_deletes(false, true));
    assert!(should_detect_deletes(true, true));
    // non-report paths are governed solely by --allow-delete.
    assert!(should_detect_deletes(true, false));
    assert!(!should_detect_deletes(false, false));
}

async fn planned(
    dir: &Path,
    inventory: PathBuf,
    backend: &str,
    backend_config: Option<PathBuf>,
) -> Plan {
    let state_path = dir.join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let out = dir.join("plan.json");
    std::env::set_current_dir(dir).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out.clone()),
            backend: Some(backend.to_string()),
            backend_config,
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );
    read_plan(&out).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_records_the_effects_of_the_backend_role() {
    let _cwd = CwdGuard::acquire_async().await;

    // write-only: the all-creates plan is what apply will emit, so it stays; only
    // the report, which claims to have observed, is refused.
    let dir = tempdir().unwrap();
    let inventory = write_site_inventory(dir.path());
    let plan = planned(dir.path(), inventory, "django", None).await;
    assert_eq!(plan.effects, Some(Effects::Emit));
    assert!(
        matches!(
            plan.ops.as_slice(),
            [Op::Create { uid, type_name, .. }]
                if *uid == uuid::Uuid::from_u128(1) && type_name.as_str() == "dcim.site"
        ),
        "{:?}",
        plan.ops
    );

    // read-write
    let dir = tempdir().unwrap();
    let config = dir.path().join("backend.yaml");
    fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            example_binary("minimal_external_adapter").display()
        ),
    )
    .unwrap();
    let inventory = write_site_inventory(dir.path());
    let plan = planned(dir.path(), inventory, "external", Some(config)).await;
    assert_eq!(plan.effects, Some(Effects::Drive));

    // read-only
    let dir = tempdir().unwrap();
    let (inventory, config, _log) = observer_role_fixture(dir.path());
    let plan = planned(dir.path(), inventory, "external", Some(config)).await;
    assert_eq!(plan.effects, None);
}

#[test]
fn report_and_dry_run_conflict() {
    use clap::Parser;
    // --report and --dry-run both exit without applying; passing both is rejected
    // at parse time rather than silently dropping --dry-run.
    let result = Cli::try_parse_from([
        "alembic",
        "plan",
        "-f",
        "inventory.yaml",
        "-o",
        "plan.json",
        "--report",
        "--dry-run",
    ]);
    // `Cli` is not `Debug`, so unwrap the error via `Option` rather than `expect_err`.
    let err = result.err().expect("--report and --dry-run must conflict");
    assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
}

#[test]
fn no_adopt_and_allow_delete_conflict() {
    use clap::Parser;
    // --no-adopt refuses to identify backend objects by key; --allow-delete
    // would then plan the unidentified twin of every declared object as a
    // delete beside its create, replacing objects the run refused to know.
    // rejected at parse time rather than composed into a footgun.
    let result = Cli::try_parse_from([
        "alembic",
        "plan",
        "-f",
        "inventory.yaml",
        "-o",
        "plan.json",
        "--no-adopt",
        "--allow-delete",
    ]);
    // `Cli` is not `Debug`, so unwrap the error via `Option` rather than `expect_err`.
    let err = result
        .err()
        .expect("--no-adopt and --allow-delete must conflict");
    assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

    // each flag alone still parses.
    for flag in ["--no-adopt", "--allow-delete"] {
        assert!(
            Cli::try_parse_from(["alembic", "plan", "-f", "i.yaml", "-o", "p.json", flag]).is_ok(),
            "{flag} alone must parse"
        );
    }
}

#[test]
fn output_and_dry_run_conflict() {
    use clap::Parser;
    // --dry-run prints the plan and writes no file, so a passed -o was accepted
    // and dropped in silence: exit 0, no file, not even the extension warning.
    let result = Cli::try_parse_from([
        "alembic",
        "plan",
        "-f",
        "inventory.yaml",
        "-o",
        "plan.json",
        "--dry-run",
    ]);
    // `Cli` is not `Debug`, so unwrap the error via `Option` rather than `expect_err`.
    let err = result.err().expect("-o and --dry-run must conflict");
    assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

    // --dry-run alone still parses: -o is not required under it.
    assert!(
        Cli::try_parse_from(["alembic", "plan", "-f", "inventory.yaml", "--dry-run"]).is_ok(),
        "--dry-run without -o must still parse"
    );
    // and -o stays valid under --report, which does write the file.
    assert!(
        Cli::try_parse_from([
            "alembic",
            "plan",
            "-f",
            "inventory.yaml",
            "-o",
            "drift.json",
            "--report",
        ])
        .is_ok(),
        "--report -o must still parse"
    );
}

#[test]
fn map_transform_rejects_the_inventory_flow_args() {
    use clap::Parser;
    // the same accepted-and-dropped defect one command over: `map transform`
    // carries its own --spec and prints to stdout, so -f/--spec/-o at the map
    // level went nowhere. rejected by the parser, like -o with --dry-run, so
    // both spellings of "this arg has nowhere to go" exit the same way.
    for stray in [
        ["-f", "in.yaml"],
        ["--spec", "outer.yaml"],
        ["-o", "out.json"],
    ] {
        let result = Cli::try_parse_from([
            "alembic",
            "map",
            stray[0],
            stray[1],
            "transform",
            "--spec",
            "spec.yaml",
            "lower",
            "\"NXOS\"",
        ]);
        // `Cli` is not `Debug`, so unwrap the error via `Option` rather than `expect_err`.
        let err = result
            .err()
            .unwrap_or_else(|| panic!("map {} must conflict with transform", stray[0]));
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
        assert!(
            err.to_string().contains(stray[0].trim_start_matches('-')),
            "the error must name the stray arg: {err}"
        );
    }

    // transform without them still parses, and so does the inventory flow that
    // owns those args when no subcommand is given.
    assert!(
        Cli::try_parse_from([
            "alembic",
            "map",
            "transform",
            "--spec",
            "spec.yaml",
            "lower",
            "\"NXOS\"",
        ])
        .is_ok(),
        "transform with no stray args must parse"
    );
    assert!(
        Cli::try_parse_from([
            "alembic",
            "map",
            "-f",
            "in.yaml",
            "--spec",
            "spec.yaml",
            "-o",
            "out.json",
        ])
        .is_ok(),
        "the map inventory flow must still parse"
    );
}

#[test]
fn provision_conflicts_with_dry_run_but_not_report() {
    use clap::Parser;
    // --provision runs ensure_schema (a real backend schema write). --dry-run
    // promises a non-writing preview, so combining them is a footgun and is
    // rejected at parse time. --report --provision, by contrast, is the
    // documented "provision schema, then preview drift" workflow (docs/cli.md)
    // and must still parse.
    let conflict = Cli::try_parse_from([
        "alembic",
        "plan",
        "-f",
        "inventory.yaml",
        "-o",
        "plan.json",
        "--provision",
        "--dry-run",
    ]);
    // `Cli` is not `Debug`, so unwrap the error via `Option` rather than `expect_err`.
    let err = conflict
        .err()
        .expect("--provision and --dry-run must conflict");
    assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

    // the documented provision-then-preview combo must keep parsing (it fails
    // later on the backend requirement, not here).
    let report = Cli::try_parse_from([
        "alembic",
        "plan",
        "-f",
        "inventory.yaml",
        "-o",
        "plan.json",
        "--provision",
        "--report",
    ]);
    assert!(
        report.is_ok(),
        "--report --provision must still parse: {:?}",
        report.err()
    );
}

#[test]
fn plan_report_output_optional() {
    use clap::Parser;
    // --report prints its summary either way, so -o/--output is not required.
    let result = Cli::try_parse_from(["alembic", "plan", "-f", "inventory.yaml", "--report"]);
    assert!(result.is_ok(), "plan --report without -o must parse");
}

#[test]
fn plan_write_mode_requires_output() {
    use clap::Parser;
    // the default write path still requires -o/--output.
    let result = Cli::try_parse_from(["alembic", "plan", "-f", "inventory.yaml"]);
    let err = result.err().expect("plan write-mode without -o must fail");
    assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
}

#[test]
fn apply_output_is_optional_and_takes_the_short_flag() {
    use clap::Parser;
    // -o is optional (an apply without it writes nothing) and spells the same
    // thing it does on plan/map/import.
    assert!(
        Cli::try_parse_from(["alembic", "apply", "-p", "plan.json"]).is_ok(),
        "apply without -o must keep parsing"
    );
    let parsed = Cli::try_parse_from(["alembic", "apply", "-p", "plan.json", "-o", "report.json"])
        .expect("apply -o must parse");
    let Command::Apply { output, .. } = parsed.command else {
        panic!("expected the apply subcommand");
    };
    assert_eq!(output, Some(PathBuf::from("report.json")));
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_surfaces_extra() {
    // an object present on the backend but not declared in intent must surface
    // under --report even without --allow-delete.
    use serde_json::json;

    let _cwd = CwdGuard::acquire_async().await;
    let server = nautobot_plan_server(json!([{ "id": "uuid-leaf01", "name": "leaf01" }]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    let inventory = dir.path().join("inventory.yaml");
    let config = dir.path().join("adapter.yaml");
    // intent declares the schema but no objects; the backend holds an unmanaged
    // device (leaf01), so the only drift is one `extra`.
    std::fs::write(
        &inventory,
        r#"
schema:
  types:
    dcim.device:
      key:
        name:
          type: string
      fields:
        name:
          type: string
objects: []
"#,
    )
    .unwrap();
    std::fs::write(
        &config,
        format!(
            "backend: nautobot\nurl: {}\ntoken: token\n",
            server.base_url()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    let inventory = load_inventory(&inventory).unwrap();
    let (backend, identity) = create_backend(&[], None, Some(config)).unwrap();
    let mut state = load_state(StateLock::Exclusive, &identity).await.unwrap();

    // without report-forced delete-detection, allow_delete=false emits no
    // deletes and the `extra` category stays empty.
    let (buggy, _) = build_plan(
        backend.observer().unwrap(),
        &inventory,
        &mut state,
        should_detect_deletes(false, false),
        true,
    )
    .await
    .unwrap();
    assert!(
        DriftReport::from_plan(&buggy).extra.is_empty(),
        "without report-forced delete-detection the extra is invisible"
    );

    // report mode forces delete-detection, so the unmanaged backend object
    // surfaces as an `extra` even though --allow-delete was not passed.
    let (plan, _) = build_plan(
        backend.observer().unwrap(),
        &inventory,
        &mut state,
        should_detect_deletes(false, true),
        true,
    )
    .await
    .unwrap();
    let drift = DriftReport::from_plan(&plan);
    assert_eq!(
        drift.extra.len(),
        1,
        "report mode must surface unmanaged backend objects as extra"
    );
    assert_eq!(
        drift.extra[0].type_name,
        alembic_core::TypeName::new("dcim.device")
    );
    assert_eq!(drift.extra[0].key, key_str("name=leaf01"));
    assert!(drift.missing.is_empty());
    assert!(drift.changed.is_empty());
}

// drives the real run() for `plan --provision` against an external adapter whose
// preview_schema errors (ensure_schema stays defaulted/Ok). the provision guard
// must propagate a preview Err and abort before ensure_schema.
#[tokio::test(flavor = "multi_thread")]
async fn run_plan_provision_fails_closed_on_preview_error() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;

    let adapter = example_binary("preview_error_adapter");
    let inventory = write_minimal_inventory(dir.path());
    let out_path = dir.path().join("plan.json");
    let config_path = dir.path().join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out_path),
            backend: Some("external".to_string()),
            backend_config: Some(config_path),
            provision: true,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;

    let err = result.expect_err("a preview error must abort provisioning, not fall through");
    assert!(
        err.to_string().contains("preview failed for test"),
        "expected the propagated preview error, got: {err:#}"
    );
}

// an external adapter declaring the emitter role, without --provision: the
// read-only preview is what a plain plan carries, so a write-only backend that
// can preview must fill it in.
#[tokio::test(flavor = "multi_thread")]
async fn run_plan_previews_schema_over_a_write_only_backend() {
    let _cwd = CwdGuard::acquire_async().await;
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;

    let adapter = example_binary("provisioning_emitter_adapter");
    let inventory = write_site_inventory(dir.path());
    let out_path = dir.path().join("plan.json");
    let config_path = dir.path().join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    std::env::set_current_dir(dir.path()).unwrap();
    let cli = Cli {
        command: Command::Plan {
            file: inventory,
            output: Some(out_path.clone()),
            backend: Some("external".to_string()),
            backend_config: Some(config_path),
            provision: false,
            dry_run: false,
            report: false,
            allow_delete: false,
            no_adopt: false,
        },
    };
    let result = run(cli, AppConfig::load().unwrap()).await;
    assert_eq!(
        result.expect("plan over a write-only backend still plans"),
        ExitCode::SUCCESS
    );

    let plan: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).unwrap()).unwrap();
    assert_eq!(
        plan["schema_preview"]["created_object_types"],
        serde_json::json!(["dcim.site"]),
        "the write-only backend's preview rides in the plan: {plan}"
    );
}

// a hand-written external adapter, the integration path docs/external-adapters.md
// sells: no sdk, so its result is exactly what it prints. it records the create in
// a store file, reads back what it recorded, and answers a converged write (no
// ops) with `converged`.
#[cfg(unix)]
fn hand_written_adapter_fixture(dir: &Path, converged: &str) -> (PathBuf, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let script = dir.join("adapter.sh");
    std::fs::write(
        &script,
        r#"#!/usr/bin/env bash
req="$(cat)"
case "$req" in
  *'"method":"capabilities"'*)
    printf '{"ok":true,"result":{"role":"adapter"}}' ;;
  *'"method":"read"'*)
    if [ -f "$STORE" ]; then
      printf '{"ok":true,"result":[{"type_name":"dcim.site","key":{"site":"fra1"},"attrs":{"name":"FRA1","slug":"fra1"},"backend_id":"site-1"}]}'
    else
      printf '{"ok":true,"result":[]}'
    fi ;;
  *'"ops":[]'*)
    printf '%s' "$CONVERGED_WRITE" ;;
  *'"method":"write"'*)
    : >"$STORE"
    printf '{"ok":true,"result":{"applied":[{"uid":"00000000-0000-0000-0000-000000000001","type_name":"dcim.site","backend_id":"site-1"}]}}' ;;
  *)
    printf '{"ok":true,"result":{}}' ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let config = dir.join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\nenv:\n  STORE: \"{}\"\n  CONVERGED_WRITE: '{}'\n",
            script.display(),
            dir.join("store").display(),
            converged
        ),
    )
    .unwrap();
    (write_site_inventory(dir), config)
}

// apply calls write on every run, so a converged re-run hands the adapter an empty
// op list and it answers with an empty result. leaving `applied` out of that result
// must plan and apply exactly like spelling it out.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn run_applies_a_converged_hand_written_adapter_that_omits_applied() {
    let _cwd = CwdGuard::acquire_async().await;
    for (case, converged) in [
        ("omitted", r#"{"ok":true,"result":{}}"#),
        ("spelled out", r#"{"ok":true,"result":{"applied":[]}}"#),
    ] {
        let dir = tempdir().unwrap();
        let state_path = dir.path().join(".alembic").join("state.json");
        let _env = EnvVarGuard::acquire_async(&[
            ("ALEMBIC_STATE_BACKEND", Some("local")),
            ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
        ])
        .await;
        let (inventory, config) = hand_written_adapter_fixture(dir.path(), converged);

        std::env::set_current_dir(dir.path()).unwrap();
        // two full cycles: the first creates the site, the second finds it there
        let mut rounds = Vec::new();
        for round in 0..2 {
            let plan_path = dir.path().join(format!("plan-{round}.json"));
            let planned = run(
                Cli {
                    command: Command::Plan {
                        file: inventory.clone(),
                        output: Some(plan_path.clone()),
                        backend: Some("external".to_string()),
                        backend_config: Some(config.clone()),
                        provision: false,
                        dry_run: false,
                        report: false,
                        allow_delete: false,
                        no_adopt: false,
                    },
                },
                AppConfig::load().unwrap(),
            )
            .await;
            let applied = run(
                Cli {
                    command: Command::Apply {
                        plan: plan_path.clone(),
                        output: None,
                        backend: Some("external".to_string()),
                        backend_config: Some(config.clone()),
                        allow_delete: false,
                        interactive: false,
                        only: vec![],
                        only_file: None,
                        no_stale_check: false,
                    },
                },
                AppConfig::load().unwrap(),
            )
            .await;
            rounds.push((planned, applied, plan_path));
        }

        let mut ops = Vec::new();
        for (round, (planned, applied, plan_path)) in rounds.into_iter().enumerate() {
            assert_eq!(
                planned.unwrap_or_else(|err| panic!("{case}: plan {round} failed: {err:#}")),
                ExitCode::SUCCESS
            );
            assert_eq!(
                applied.unwrap_or_else(|err| panic!("{case}: apply {round} failed: {err:#}")),
                ExitCode::SUCCESS
            );
            ops.push(read_plan(&plan_path).unwrap().ops.len());
        }
        assert_eq!(ops, [1, 0], "{case}: the second run is the converged one");
    }
}

/// a plugin directory that is genuinely absent is the default case (`./plugins`
/// usually is), so it stays an empty list rather than an error.
#[test]
fn search_for_plugins_treats_an_absent_dir_as_no_plugins() {
    let dir = tempdir().unwrap();
    let config = AppConfig {
        plugins_dir: dir.path().join("nope"),
    };
    assert!(search_for_plugins(&config).unwrap().is_empty());
}

/// a parent that is a regular file makes `read_dir` fail with `NotADirectory`
/// rather than answering absent. reporting no plugins on that answer runs the
/// command with every declared plugin missing, and says so only at `debug`.
#[test]
fn search_for_plugins_reports_a_dir_it_could_not_read() {
    let dir = tempdir().unwrap();
    let blocker = dir.path().join("blocker");
    fs::write(&blocker, "regular file").unwrap();
    let config = AppConfig {
        plugins_dir: blocker.join("plugins"),
    };

    let err = search_for_plugins(&config).expect_err("an unreadable dir is not an empty one");

    assert!(
        format!("{err:#}").contains("plugins"),
        "the error must name the path: {err:#}"
    );
}

/// the run-level half of the skill tests; `app::skill` covers what rendering
/// puts in the file, this covers the command reaching it.
#[tokio::test]
async fn run_skill_install_writes_the_skill_under_the_given_root() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("skills");

    let cli = Cli {
        command: Command::Skill {
            action: SkillAction::Install {
                name: Some("alembic".to_string()),
                dir: root.clone(),
                force: false,
            },
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );

    let installed = std::fs::read_to_string(root.join("alembic/SKILL.md")).unwrap();
    assert!(
        installed.starts_with("---\nname: alembic\n"),
        "the installed file must be the skill a host reads: {installed:.80}"
    );
    assert!(
        installed.contains(&format!("alembic {}", env!("CARGO_PKG_VERSION"))),
        "the installed file must say which binary wrote it"
    );
}

/// the whole point of embedding the text is that installing needs no backend,
/// no inventory and no state; a run that took the state lock could not run
/// beside anything else in the directory.
#[tokio::test]
async fn run_skill_install_touches_no_state() {
    let dir = tempdir().unwrap();
    let _cwd = CwdGuard::acquire_async().await;
    let state_path = dir.path().join(".alembic").join("state.json");
    let _env = EnvVarGuard::acquire_async(&[
        ("ALEMBIC_STATE_BACKEND", Some("local")),
        ("ALEMBIC_STATE_PATH", Some(state_path.to_str().unwrap())),
    ])
    .await;
    std::env::set_current_dir(dir.path()).unwrap();

    let cli = Cli {
        command: Command::Skill {
            action: SkillAction::Install {
                name: Some("alembic".to_string()),
                dir: dir.path().join("skills"),
                force: false,
            },
        },
    };
    assert_eq!(
        run(cli, AppConfig::load().unwrap()).await.unwrap(),
        ExitCode::SUCCESS
    );

    assert!(
        !state_path.exists(),
        "installing a skill must not create identity memory"
    );
}

#[tokio::test]
async fn run_skill_show_and_list_write_no_files() {
    let dir = tempdir().unwrap();
    let _cwd = CwdGuard::acquire_async().await;
    std::env::set_current_dir(dir.path()).unwrap();

    for action in [
        SkillAction::List,
        SkillAction::Show {
            name: Some("alembic".to_string()),
        },
    ] {
        assert_eq!(
            run(
                Cli {
                    command: Command::Skill { action },
                },
                AppConfig::load().unwrap(),
            )
            .await
            .unwrap(),
            ExitCode::SUCCESS
        );
    }

    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "list and show print; neither leaves an artifact behind"
    );
}

/// the default skills root is documented (`docs/cli.md`, skill), so it is pinned
/// here rather than left to whatever the arg definition drifts to.
#[test]
fn skill_install_defaults_to_the_documented_skills_root() {
    use clap::Parser;
    let cli = Cli::try_parse_from(["alembic", "skill", "install", "alembic"])
        .expect("skill install parses without --dir");
    let Command::Skill {
        action: SkillAction::Install { name, dir, force },
    } = cli.command
    else {
        panic!("expected a skill install command");
    };
    assert_eq!(name.as_deref(), Some("alembic"));
    assert_eq!(dir, PathBuf::from(".agents/skills"));
    assert!(!force);
}

/// clap's own missing-argument error names no candidates, so a bare `show` or
/// `install` reaches the command and is refused there, with the list.
#[tokio::test]
async fn run_skill_without_a_name_lists_what_this_binary_carries() {
    use clap::Parser;
    for args in [
        ["alembic", "skill", "show"].as_slice(),
        ["alembic", "skill", "install"].as_slice(),
    ] {
        let cli = Cli::try_parse_from(args).expect("a bare skill command parses");
        let err = run(cli, AppConfig::load().unwrap())
            .await
            .expect_err("a missing name is an error");
        assert!(
            format!("{err:#}").contains("this binary carries: alembic"),
            "{err:#}"
        );
    }
}

#[test]
fn completion_parses_every_documented_shell() {
    use clap::Parser;
    for shell in ["bash", "elvish", "fish", "powershell", "zsh"] {
        assert!(
            Cli::try_parse_from(["alembic", "completion", shell]).is_ok(),
            "{shell} must parse"
        );
    }
}

#[tokio::test]
async fn run_completion_writes_no_files() {
    let dir = tempdir().unwrap();
    let _cwd = CwdGuard::acquire_async().await;
    std::env::set_current_dir(dir.path()).unwrap();

    assert_eq!(
        run(
            Cli {
                command: Command::Completion { shell: Shell::Zsh },
            },
            AppConfig::load().unwrap(),
        )
        .await
        .unwrap(),
        ExitCode::SUCCESS
    );

    assert_eq!(
        fs::read_dir(dir.path()).unwrap().count(),
        0,
        "completion prints to stdout and leaves no artifact behind"
    );
}

#[test]
fn a_rejected_schema_fails_the_plan_and_a_preview_hiccup_does_not() {
    let rejected = anyhow::Error::from(alembic_adapter_sdk::AdapterApplyError::SchemaMismatch {
        message: "invalid custom object field name 'mgmt-vlan'".to_string(),
    })
    .context("preview custom object fields");
    let err = schema_preview_failure(rejected).expect_err("a rejected schema fails the plan");
    assert!(format!("{err:#}").contains("mgmt-vlan"), "{err:#}");

    assert!(schema_preview_failure(anyhow!("connection reset by peer")).is_ok());
}

#[test]
fn every_report_writer_creates_missing_parent_dirs() {
    type Write = Box<dyn Fn(&std::path::Path) -> anyhow::Result<()>>;
    let writers: Vec<(&str, Write)> = vec![
        (
            "report.json",
            Box::new(|path| write_apply_report(path, &ApplyReport::default(), &[])),
        ),
        (
            "drift.json",
            Box::new(|path| write_drift_report(path, &DriftReport::default())),
        ),
        (
            "ir.json",
            Box::new(|path| {
                let inventory = Inventory {
                    scope: None,
                    schema: Default::default(),
                    objects: vec![],
                };
                write_inventory(path, &inventory)
            }),
        ),
        (
            "validation.json",
            Box::new(|path| write_validation_report(path, &alembic_core::LocatedReport::default())),
        ),
    ];
    for (name, write) in writers {
        let dir = tempdir().unwrap();
        let path = dir.path().join("nested/out").join(name);
        write(&path).unwrap();
        assert!(path.exists(), "{name}");
    }
}

#[test]
fn apply_names_each_create_it_adopted_by_key() {
    let site = alembic_core::Object::new(
        uuid::Uuid::from_u128(1),
        TypeName::new("dcim.site"),
        alembic_core::Key::from(BTreeMap::from([(
            "name".to_string(),
            serde_json::json!("FRA1"),
        )])),
        alembic_core::JsonMap::default(),
    )
    .unwrap();
    let plan = Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![Op::Create {
            uid: site.uid,
            type_name: site.type_name.clone(),
            desired: site,
        }],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: Some(true),
    };
    let applied = |uid: u128, adopted| alembic_adapter_sdk::AppliedOp {
        uid: uuid::Uuid::from_u128(uid),
        type_name: TypeName::new("dcim.site"),
        backend_id: Some(BackendId::Int(7)),
        adopted,
    };
    let report = ApplyReport {
        applied: vec![applied(1, true), applied(2, false)],
        ..ApplyReport::default()
    };
    assert_eq!(
        apply_adoption_lines(&report, &plan),
        vec![
            "adopted 1 existing object(s) by key at apply:".to_string(),
            r#"  dcim.site {"name":"FRA1"} -> backend id 7"#.to_string(),
        ]
    );
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["applied"][0]["adopted"], serde_json::json!(true));
    assert!(json["applied"][1].get("adopted").is_none());
}
