//! drives the real `alembic` binary over what applying a plan does beyond its ops:
//! from the adapter's `capabilities` answer to the block `plan` prints, the plan file
//! and the apply that takes it.

use std::process::Command;
use tempfile::tempdir;

mod support;

use support::{bin_path, example_binary, fixture_path, plan, stderr, stdout};

#[test]
fn plan_says_what_the_adapter_foretells_and_apply_takes_the_plan() {
    let dir = tempdir().expect("create temp dir");
    let config = dir.path().join("backend.yaml");
    std::fs::write(
        &config,
        format!(
            "backend: external\ncommand: \"{}\"\ntimeout_seconds: 5\n",
            example_binary("applied_ops_adapter").display()
        ),
    )
    .expect("write backend config");

    let planned = plan(dir.path(), &fixture_path("agent/base.yaml"), &config, &[]);
    assert!(planned.status.success(), "{}", stderr(&planned));
    // the site comes first, as in the apply: the device refers to it.
    let block = "\n\nconsequences:\n  \
                 restarts every service on the backend\n    \
                 dcim.site {\"slug\":\"fra1\"}\n    \
                 dcim.device {\"name\":\"leaf01\"}\n";
    assert!(stdout(&planned).contains(block), "{}", stdout(&planned));

    let written = std::fs::read_to_string(dir.path().join("plan.json")).expect("read plan file");
    let written: serde_json::Value = serde_json::from_str(&written).expect("plan json");
    let entry = &written["summary"]["consequences"][0];
    assert_eq!(entry["message"], "restarts every service on the backend");
    assert_eq!(entry["ops"][0]["type_name"], "dcim.site", "{entry}");

    let applied = Command::new(bin_path())
        .current_dir(dir.path())
        .args(["apply", "--plan", "plan.json", "--backend-config"])
        .arg(&config)
        .output()
        .expect("run alembic apply");
    assert!(
        stdout(&applied).contains("applied 2 operations"),
        "stdout:\n{}\nstderr:\n{}",
        stdout(&applied),
        stderr(&applied)
    );
}
