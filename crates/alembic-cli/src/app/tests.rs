use super::test_support::*;
use super::*;
use alembic_adapter_django::emit::{run_emit, DjangoConfig};
use alembic_adapter_sdk::BackendId;
use alembic_core::{Inventory, Schema};
use alembic_engine::{Effects, StateLock, StateStore};
use clap::Parser;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use tempfile::tempdir;

/// `args` parsed the way the binary parses its own, after the program name. an
/// argv clap refuses panics with clap's message.
fn argv(args: &[&dyn AsRef<OsStr>]) -> Cli {
    let argv =
        std::iter::once(OsStr::new("alembic")).chain(args.iter().map(|arg| OsStr::new(*arg)));
    Cli::try_parse_from(argv).unwrap_or_else(|err| panic!("{err}"))
}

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
        format!("{err:#}").contains(&format!(
            "write output: {}: is a directory",
            target.display()
        )),
        "the error must name the path and the reason: {err:#}"
    );
}

#[test]
fn preflight_output_path_rejects_a_parent_it_cannot_create() {
    // a file where the output's parent would go: create_dir_all cannot pass it.
    let dir = tempdir().unwrap();
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, "").unwrap();
    let err = io::preflight_output_path(&blocker.join("sub").join("drift.json"))
        .expect_err("a parent that cannot be created is not a writable output");
    assert!(
        format!("{err:#}").contains("create output directory"),
        "the error must name the directory it could not create: {err:#}"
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
        output_path(&argv(&[&"plan", &"-f", &"i.yaml", &"-o", &out]).command),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&argv(&[&"apply", &"-p", &"p.json", &"-o", &out]).command),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&argv(&[&"import", &"-f", &"i.yaml", &"-o", &out]).command),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&argv(&[&"map", &"-o", &out]).command),
        Some(out.as_path())
    );
    assert_eq!(
        output_path(&argv(&[&"validate", &"-f", &"i.yaml", &"-o", &out]).command),
        Some(out.as_path())
    );
    // the commands that write no file
    assert_eq!(
        output_path(&argv(&[&"validate", &"-f", &"i.yaml"]).command),
        None
    );
    assert_eq!(
        output_path(&argv(&[&"map", &"transform", &"--spec", &"s.yaml", &"t", &"1"]).command),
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
async fn run_validate_writes_the_located_errors_and_still_fails() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("validation.json");
    let cli = argv(&[
        &"validate",
        &"-f",
        &validate_fixture(dir.path(), "      bogus: \"nope\"\n"),
        &"-o",
        &out,
    ]);
    let error = run(
        cli,
        config_in(dir.path()),
        &StateSettings::default(),
        dir.path(),
    )
    .await
    .unwrap_err();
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
async fn run_validate_leaves_no_output_directory_when_the_load_fails() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("reports").join("validation.json");
    let cli = argv(&[
        &"validate",
        &"-f",
        &dir.path().join("no-such-inventory.yaml"),
        &"-o",
        &out,
    ]);
    let result = run(
        cli,
        config_in(dir.path()),
        &StateSettings::default(),
        dir.path(),
    )
    .await;
    result.expect_err("a missing inventory fails the run");
    assert!(
        !dir.path().join("reports").exists(),
        "a run that delivered no report leaves no directory for it"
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
    let cli = argv(&[&"map", &"transform", &"--spec", &spec, &"reject", &"\"x\""]);
    let err = run(
        cli,
        config_in(dir.path()),
        &StateSettings::default(),
        dir.path(),
    )
    .await
    .unwrap_err();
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
    let cli = argv(&[&"map", &"transform", &"--spec", &spec, &"f", &"not-json"]);
    let err = run(
        cli,
        config_in(dir.path()),
        &StateSettings::default(),
        dir.path(),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("value is not valid json"),
        "{err:#}"
    );
}

#[tokio::test]
async fn run_map_without_flat_args_errors() {
    let dir = tempdir().unwrap();
    let cli = argv(&[&"map"]);
    let err = run(
        cli,
        config_in(dir.path()),
        &StateSettings::default(),
        dir.path(),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("alembic map requires -f, --spec, and -o"),
        "{err:#}"
    );
}

#[tokio::test]
async fn run_plan_and_apply_missing_credentials_errors() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    for cli in [
        argv(&[
            &"plan",
            &"-f",
            &inventory,
            &"-o",
            &dir.path().join("out.json"),
            &"--backend",
            &"netbox",
        ]),
        argv(&[&"apply", &"-p", &plan_path, &"--backend", &"netbox"]),
    ] {
        let err = run(cli, config_in(dir.path()), &settings, dir.path())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing NETBOX_URL"), "{err:#}");
    }
}

#[tokio::test]
async fn run_apply_interactive_delete_requires_allow_delete() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    // django is write-only, so it passes the capability gate and reaches the
    // delete gate; a read-only backend fails earlier
    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"--backend",
        &"django",
        &"--interactive",
    ]);
    let err = run(cli, config_in(dir.path()), &settings, dir.path())
        .await
        .unwrap_err();
    assert!(err
        .to_string()
        .contains("plan contains delete operations; re-run with --allow-delete"));
}

#[tokio::test]
async fn run_apply_read_only_backend_fails_before_prompting() {
    // the plan path is missing on purpose: the read-only error must fire before
    // read_plan (hence before the post-read_plan prompt loop) on both paths.
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    let missing_plan = dir.path().join("does-not-exist.json");

    for interactive in [true, false] {
        let mut args: Vec<&dyn AsRef<OsStr>> =
            vec![&"apply", &"-p", &missing_plan, &"--backend", &"peeringdb"];
        if interactive {
            args.push(&"--interactive");
        }
        let cli = argv(&args);
        let err = run(cli, config_in(dir.path()), &settings, dir.path())
            .await
            .unwrap_err();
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

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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
    let apply = |no_stale_check: bool| {
        let mut args: Vec<&dyn AsRef<OsStr>> = vec![
            &"apply",
            &"-p",
            &plan_path,
            &"--backend-config",
            &config_path,
        ];
        if no_stale_check {
            args.push(&"--no-stale-check");
        }
        argv(&args)
    };

    let err = run(apply(false), config_in(dir.path()), &settings, dir.path())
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
        run(apply(true), config_in(dir.path()), &settings, dir.path())
            .await
            .unwrap(),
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

    let server = httpmock::MockServer::start();
    serve_empty_listings(&server);
    server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 7}));
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), &server.base_url());
    let report_path = dir.path().join("nested/report.json");

    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"-o",
        &report_path,
        &"--backend-config",
        &config_path,
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;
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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    // port 1 refuses the connection; nothing was applied, so nothing resumes
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), "http://127.0.0.1:1");

    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"--backend-config",
        &config_path,
    ]);
    let err = run(cli, config_in(dir.path()), &settings, dir.path())
        .await
        .unwrap_err();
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

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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
    let apply = |only: uuid::Uuid| {
        argv(&[
            &"apply",
            &"-p",
            &plan_path,
            &"-o",
            &report_path,
            &"--backend-config",
            &config_path,
            &"--only",
            &only.to_string(),
        ])
    };

    // the device references the site the plan creates: refused before any write
    let err = run(
        apply(uuid::Uuid::from_u128(2)),
        config_in(dir.path()),
        &settings,
        dir.path(),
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
            apply(uuid::Uuid::from_u128(1)),
            config_in(dir.path()),
            &settings,
            dir.path(),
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

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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
    let result = run(
        argv(&[
            &"apply",
            &"-p",
            &plan_path,
            &"-o",
            &report_path,
            &"--backend-config",
            &config_path,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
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
    let result = run(
        argv(&[
            &"apply",
            &"-p",
            &plan_path,
            &"-o",
            &report_path,
            &"--backend-config",
            &config_path,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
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

/// applies `generic_resume_fixture` to a backend that holds the plan's site already, under
/// id 7. returns how many sites were created and the id state binds the site to.
async fn apply_over_a_site_that_is_there(
    flags: &[&dyn AsRef<std::ffi::OsStr>],
) -> (usize, Option<BackendId>) {
    use httpmock::Method::{GET, POST};

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/sites/");
        then.status(200)
            .json_body(serde_json::json!([{"id": 7, "name": "fra1"}]));
    });
    serve_empty_listings(&server);
    let sites = server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(201).json_body(serde_json::json!({"id": 99}));
    });
    server.mock(|when, then| {
        when.method(POST).path("/devices/");
        then.status(201).json_body(serde_json::json!({"id": 9}));
    });
    let (plan, config) = generic_resume_fixture(dir.path(), &server.base_url());
    let mut args: Vec<&dyn AsRef<std::ffi::OsStr>> =
        vec![&"apply", &"-p", &plan, &"--backend-config", &config];
    args.extend(flags);
    let settings = local_state(&state_path);
    let result = run(argv(&args), config_in(dir.path()), &settings, dir.path()).await;
    assert_eq!(result.unwrap(), ExitCode::SUCCESS);

    let state = StateStore::load(&state_path).unwrap();
    let site = alembic_core::TypeName::new("dcim.site");
    (
        sites.calls(),
        state.backend_id(site, uuid::Uuid::from_u128(1)),
    )
}

/// an interrupted run created the site and never heard back.
#[tokio::test(flavor = "multi_thread")]
async fn run_apply_adopts_a_create_that_landed_unrecorded() {
    let (created, bound) = apply_over_a_site_that_is_there(&[]).await;
    assert_eq!((created, bound), (0, Some(BackendId::Int(7))));

    // nothing looked, so nothing is known
    let (created, bound) = apply_over_a_site_that_is_there(&[&"--no-stale-check"]).await;
    assert_eq!((created, bound), (1, Some(BackendId::Int(99))));
}

/// applies creates of two vlans to a netbox whose answer to them is a `504`, after that of a
/// site if there is to be `progress`. afterwards netbox lists the vlans if it `made` them.
async fn apply_vlans_without_an_answer(
    adopt_by_key: bool,
    progress: bool,
    made: bool,
) -> anyhow::Error {
    use httpmock::Method::{GET, OPTIONS, POST};
    use serde_json::json;

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let server = httpmock::MockServer::start();
    let list = |path: &str, items: serde_json::Value| {
        let count = items.as_array().unwrap().len();
        let page = json!({ "count": count, "next": null, "previous": null, "results": items });
        server.mock(|when, then| {
            when.method(GET).path(path);
            then.status(200).json_body(page);
        });
    };
    let object_type = |app: &str, model: &str| {
        let endpoint = format!("/api/{app}/{model}s/");
        json!({ "app_label": app, "model": model, "rest_api_endpoint": endpoint, "features": [] })
    };
    let types = json!([object_type("dcim", "site"), object_type("ipam", "vlan")]);
    list("/api/core/object-types/", types);
    list("/api/extras/custom-fields/", json!([]));
    list("/api/dcim/sites/", json!([]));
    let vlans = [1, 2].map(|n| json!({ "id": n, "name": format!("v{n}") }));
    list(
        "/api/ipam/vlans/",
        if made { json!(vlans) } else { json!([]) },
    );
    for path in ["/api/dcim/sites/", "/api/ipam/vlans/"] {
        server.mock(|when, then| {
            when.method(OPTIONS).path(path);
            then.status(200)
                .json_body(json!({ "actions": { "POST": { "name": {} } } }));
        });
    }
    server.mock(|when, then| {
        when.method(POST).path("/api/dcim/sites/");
        then.status(201).json_body(json!({ "id": 7 }));
    });
    server.mock(|when, then| {
        when.method(POST).path("/api/ipam/vlans/");
        then.status(504);
    });

    let create = |n: u128, type_name: &str, name: &str| {
        let uid = uuid::Uuid::from_u128(n);
        let type_name = alembic_core::TypeName::new(type_name);
        Op::Create {
            uid,
            type_name: type_name.clone(),
            desired: alembic_core::Object {
                uid,
                type_name,
                key: key_str(&format!("name={name}")),
                attrs: BTreeMap::from([("name".to_string(), json!(name))]).into(),
                source: None,
            },
        }
    };
    let mut ops = vec![create(2, "ipam.vlan", "v1"), create(3, "ipam.vlan", "v2")];
    if progress {
        ops.insert(0, create(1, "dcim.site", "fra1"));
    }
    let named = json!({ "name": { "type": "string" } });
    let of_type = json!({ "key": named, "fields": named });
    let schema = json!({ "types": { "dcim.site": of_type, "ipam.vlan": of_type } });
    let plan = Plan {
        schema: serde_json::from_value(schema).unwrap(),
        ops,
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: Some(adopt_by_key),
    };
    let plan_path = dir.path().join("plan.json");
    write_plan(&plan_path, &plan).unwrap();
    let config = dir.path().join("backend.yaml");
    let url = server.base_url();
    std::fs::write(&config, format!("backend: netbox\nurl: {url}\ntoken: x\n")).unwrap();
    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"--backend-config",
        &config,
        &"--no-stale-check",
    ]);
    let settings = local_state(&state_path);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;
    result.unwrap_err()
}

/// run again, a plan that does not adopt by key would make the vlans twice.
#[tokio::test(flavor = "multi_thread")]
async fn only_an_adopting_plan_exits_for_a_re_run_after_a_lost_answer() {
    for (adopt_by_key, progress, made, code) in [
        (true, false, false, exit::UNAVAILABLE),
        (true, true, false, exit::RESUMABLE),
        (false, false, false, exit::UNREPEATABLE),
        (false, true, false, exit::UNREPEATABLE),
        (false, false, true, exit::UNREPEATABLE),
        (false, true, true, exit::UNREPEATABLE),
    ] {
        let err = apply_vlans_without_an_answer(adopt_by_key, progress, made).await;
        assert_eq!(exit::code_for(&err), code, "{progress} {made}: {err:#}");
        let chain = format!("{err:#}");
        assert!(
            chain.contains("did not say whether it created 2"),
            "{chain}"
        );
        assert_eq!(
            chain.contains("resumes"),
            code == exit::RESUMABLE,
            "{chain}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_writes_no_report_when_the_apply_fails() {
    use httpmock::Method::POST;

    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(POST).path("/sites/");
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    let (plan_path, config_path) = generic_apply_fixture(dir.path(), &server.base_url());
    let report_path = dir.path().join("report.json");

    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"-o",
        &report_path,
        &"--backend-config",
        &config_path,
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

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

#[test]
fn plan_takes_a_shared_lock_only_when_it_saves_nothing() {
    assert_eq!(state_lock_for_plan(true, false), StateLock::Shared);
    assert_eq!(state_lock_for_plan(false, true), StateLock::Shared);
    // the write path saves state
    assert_eq!(state_lock_for_plan(false, false), StateLock::Exclusive);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_concurrent_report_runs_both_succeed() {
    use serde_json::json;

    let server = nautobot_plan_server(json!([]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    // a reader of the test's own, so the two runs overlap by construction rather
    // than by scheduling luck.
    let reader = StateStore::load_with(&state_path, StateLock::Shared).unwrap();
    let (first, second) = tokio::join!(
        run(
            report_cli(&inventory, &config),
            config_in(dir.path()),
            &settings,
            dir.path()
        ),
        run(
            report_cli(&inventory, &config),
            config_in(dir.path()),
            &settings,
            dir.path()
        ),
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

    let server = nautobot_plan_server(json!([]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    // the reader stands in for a running drift report.
    let reader = StateStore::load_with(&state_path, StateLock::Shared).unwrap();
    let saving = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &dir.path().join("plan.json"),
        &"--backend-config",
        &config,
    ]);
    let refused = run(saving, config_in(dir.path()), &settings, dir.path()).await;
    drop(reader);

    let err = refused.expect_err("a saving run must not start under a reader");
    assert!(
        err.to_string().contains("state lock"),
        "expected a state-lock error, got: {err}"
    );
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

fn report_cli(file: &Path, config: &Path) -> Cli {
    argv(&[
        &"plan",
        &"-f",
        &file,
        &"--backend-config",
        &config,
        &"--report",
    ])
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_report_writes_the_drift_report_to_output() {
    use serde_json::json;

    // the backend holds leaf01, intent declares leaf02: one extra, one missing.
    let server = nautobot_plan_server(json!([{ "id": "uuid-leaf01", "name": "leaf01" }]));
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend-config",
        &config,
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;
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
    let settings = local_state(&state_path);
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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend-config",
        &config,
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;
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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);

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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend",
        &"external",
        &"--backend-config",
        &config,
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;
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
async fn run_plan_rejects_an_output_path_that_is_a_directory_before_observing() {
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.any_request();
        then.status(500);
    });

    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &target,
        &"--backend-config",
        &config,
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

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
async fn run_plan_report_refuses_a_write_only_backend() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    // one declared object: the run this refuses used to report it `missing`,
    // having observed nothing.
    let inventory = write_site_inventory(dir.path());
    // a parent that does not exist yet, so the output preflight has real work to
    // do first: the refusal below is the guard's, not the preflight's.
    let out = dir.path().join("nested/drift.json");

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend",
        &"django",
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend",
        &"django",
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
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

    let cli = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"--backend",
        &"external",
        &"--backend-config",
        &config,
        &"--report",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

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
async fn run_plan_and_import_an_external_adapter_declaring_observer() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    let (inventory, config, log) = observer_role_fixture(dir.path());

    let planned = run(
        argv(&[
            &"plan",
            &"-f",
            &inventory,
            &"-o",
            &dir.path().join("plan.json"),
            &"--backend",
            &"external",
            &"--backend-config",
            &config,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
    )
    .await;
    let imported = run(
        argv(&[
            &"import",
            &"-f",
            &inventory,
            &"-o",
            &dir.path().join("observed.json"),
            &"--backend",
            &"external",
            &"--backend-config",
            &config,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);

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

    let planned = run(
        argv(&[
            &"plan",
            &"-f",
            &inventory,
            &"-o",
            &out,
            &"--backend",
            &"external",
            &"--backend-config",
            &config,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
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
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);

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

    let planned = run(
        argv(&[
            &"plan",
            &"-f",
            &inventory,
            &"-o",
            &out,
            &"--backend",
            &"external",
            &"--backend-config",
            &config,
        ]),
        config_in(dir.path()),
        &settings,
        dir.path(),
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

async fn planned(
    dir: &Path,
    inventory: PathBuf,
    backend: &str,
    backend_config: Option<PathBuf>,
) -> Plan {
    let state_path = dir.join(".alembic").join("state.json");
    let settings = local_state(&state_path);
    let out = dir.join("plan.json");
    let mut args: Vec<&dyn AsRef<OsStr>> = vec![
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &out,
        &"--backend",
        &backend,
    ];
    if let Some(config) = &backend_config {
        args.extend([&"--backend-config" as &dyn AsRef<OsStr>, config]);
    }
    let cli = argv(&args);
    assert_eq!(
        run(cli, config_in(dir), &settings, dir).await.unwrap(),
        ExitCode::SUCCESS
    );
    read_plan(&out).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn run_plan_records_the_effects_of_the_backend_role() {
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
fn plan_write_mode_requires_output() {
    use clap::Parser;
    // the default write path still requires -o/--output.
    let result = Cli::try_parse_from(["alembic", "plan", "-f", "inventory.yaml"]);
    let err = result.err().expect("plan write-mode without -o must fail");
    assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
}

#[tokio::test(flavor = "multi_thread")]
async fn run_apply_provision_fails_closed_on_preview_error() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);

    let adapter = example_binary("preview_error_adapter");
    let plan_path = dir.path().join("plan.json");
    std::fs::write(&plan_path, r#"{ "schema": { "types": {} }, "ops": [] }"#).unwrap();
    let config_path = dir.path().join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    let cli = argv(&[
        &"apply",
        &"-p",
        &plan_path,
        &"--backend",
        &"external",
        &"--backend-config",
        &config_path,
        &"--provision",
    ]);
    let result = run(cli, config_in(dir.path()), &settings, dir.path()).await;

    let err = result.expect_err("a preview error must abort provisioning, not fall through");
    assert!(
        err.to_string().contains("preview failed for test"),
        "expected the propagated preview error, got: {err:#}"
    );
}

// unprovisioned schema, and with --provision a schema change the plan does not list,
// refuse an interactive apply before the first prompt.
#[tokio::test(flavor = "multi_thread")]
async fn run_apply_interactive_refuses_unprovisioned_schema_before_prompting() {
    let dir = tempdir().unwrap();
    let state_path = dir.path().join(".alembic").join("state.json");
    let settings = local_state(&state_path);

    let adapter = example_binary("provisioning_emitter_adapter");
    let inventory = write_site_inventory(dir.path());
    let plan_path = dir.path().join("plan.json");
    let config_path = dir.path().join("backend.yaml");
    std::fs::write(
        &config_path,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            adapter.to_str().unwrap()
        ),
    )
    .unwrap();

    let plan = argv(&[
        &"plan",
        &"-f",
        &inventory,
        &"-o",
        &plan_path,
        &"--backend",
        &"external",
        &"--backend-config",
        &config_path,
    ]);
    assert_eq!(
        run(plan, config_in(dir.path()), &settings, dir.path())
            .await
            .unwrap(),
        ExitCode::SUCCESS
    );

    let apply = |flags: &[&dyn AsRef<OsStr>]| {
        let mut args: Vec<&dyn AsRef<OsStr>> = vec![
            &"apply",
            &"-p",
            &plan_path,
            &"--backend",
            &"external",
            &"--backend-config",
            &config_path,
            &"--interactive",
        ];
        args.extend(flags);
        run(argv(&args), config_in(dir.path()), &settings, dir.path())
    };
    let err = apply(&[]).await.unwrap_err();
    assert!(
        err.to_string().contains("plan needs schema provisioning"),
        "{err:#}"
    );

    let mut plan: Plan = serde_json::from_slice(&std::fs::read(&plan_path).unwrap()).unwrap();
    plan.schema_preview = Some(Default::default());
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    let err = apply(&[&"--provision"]).await.unwrap_err();
    assert!(
        err.to_string().contains("which the plan does not list"),
        "{err:#}"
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
    for (case, converged) in [
        ("omitted", r#"{"ok":true,"result":{}}"#),
        ("spelled out", r#"{"ok":true,"result":{"applied":[]}}"#),
    ] {
        let dir = tempdir().unwrap();
        let state_path = dir.path().join(".alembic").join("state.json");
        let settings = local_state(&state_path);
        let (inventory, config) = hand_written_adapter_fixture(dir.path(), converged);

        // two full cycles: the first creates the site, the second finds it there
        let mut rounds = Vec::new();
        for round in 0..2 {
            let plan_path = dir.path().join(format!("plan-{round}.json"));
            let planned = run(
                argv(&[
                    &"plan",
                    &"-f",
                    &inventory,
                    &"-o",
                    &plan_path,
                    &"--backend",
                    &"external",
                    &"--backend-config",
                    &config,
                ]),
                config_in(dir.path()),
                &settings,
                dir.path(),
            )
            .await;
            let applied = run(
                argv(&[
                    &"apply",
                    &"-p",
                    &plan_path,
                    &"--backend",
                    &"external",
                    &"--backend-config",
                    &config,
                ]),
                config_in(dir.path()),
                &settings,
                dir.path(),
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

    let cli = argv(&[&"skill", &"install", &"alembic", &"--dir", &root]);
    assert_eq!(
        run(
            cli,
            config_in(dir.path()),
            &StateSettings::default(),
            dir.path()
        )
        .await
        .unwrap(),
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

#[tokio::test]
async fn run_skill_show_and_list_write_no_files() {
    let dir = tempdir().unwrap();
    let _cwd = CwdGuard::acquire_async().await;
    std::env::set_current_dir(dir.path()).unwrap();

    for cli in [
        argv(&[&"skill", &"list"]),
        argv(&[&"skill", &"show", &"alembic"]),
    ] {
        assert_eq!(
            run(
                cli,
                config_in(dir.path()),
                &StateSettings::default(),
                dir.path(),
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
    let dir = tempdir().unwrap();
    use clap::Parser;
    for args in [
        ["alembic", "skill", "show"].as_slice(),
        ["alembic", "skill", "install"].as_slice(),
    ] {
        let cli = Cli::try_parse_from(args).expect("a bare skill command parses");
        let err = run(
            cli,
            config_in(dir.path()),
            &StateSettings::default(),
            dir.path(),
        )
        .await
        .expect_err("a missing name is an error");
        assert!(
            format!("{err:#}").contains("this binary carries: alembic"),
            "{err:#}"
        );
    }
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
