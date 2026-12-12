//! drives the real `alembic` binary to prove `-o` adds a document to `validate`
//! without changing what it tells the operator. needs a subprocess because the
//! human half is the error anyhow prints on the way out of `main`.

mod support;

use std::path::Path;
use std::process::Command;
use support::bin_path;
use tempfile::tempdir;

/// an inventory declaring `dcim.site`, with `attrs` extended by `extra`.
fn fixture(dir: &Path, extra: &str) -> std::path::PathBuf {
    let path = dir.join("inventory.yaml");
    std::fs::write(
        &path,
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
    path
}

/// run `validate -f <inventory> [-o <output>]`, returning (success, stdout, stderr).
fn run_validate(inventory: &Path, output: Option<&Path>) -> (bool, String, String) {
    let mut cmd = Command::new(bin_path());
    cmd.arg("validate").arg("-f").arg(inventory);
    if let Some(output) = output {
        cmd.arg("-o").arg(output);
    }
    let out = cmd.output().expect("run alembic validate");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn validate_output_leaves_the_human_report_untouched() {
    let dir = tempdir().unwrap();
    let inventory = fixture(dir.path(), "      bogus: \"nope\"\n");
    let report = dir.path().join("validation.json");

    let (bare_ok, _, bare_stderr) = run_validate(&inventory, None);
    let (with_ok, _, with_stderr) = run_validate(&inventory, Some(&report));

    assert!(
        !bare_ok && !with_ok,
        "a failing inventory must exit non-zero"
    );
    assert!(
        bare_stderr.contains("extra attr field dcim.site.bogus"),
        "stderr:\n{bare_stderr}"
    );
    assert_eq!(
        bare_stderr, with_stderr,
        "-o is an additional document, not a different command"
    );
    assert!(report.exists(), "the report is written on the failure path");
}

#[test]
fn validate_output_is_written_when_the_inventory_passes() {
    let dir = tempdir().unwrap();
    let inventory = fixture(dir.path(), "");
    let report = dir.path().join("validation.json");

    let (bare_ok, bare_stdout, bare_stderr) = run_validate(&inventory, None);
    let (with_ok, with_stdout, with_stderr) = run_validate(&inventory, Some(&report));

    assert!(bare_ok && with_ok, "stderr:\n{with_stderr}");
    assert_eq!(bare_stderr, with_stderr);
    assert!(bare_stdout.starts_with("ok"), "stdout:\n{bare_stdout}");
    // `ok` is the last thing printed: it reports the whole command, the write
    // included, not the inventory alone
    assert!(
        with_stdout.starts_with("validation report (json) written to")
            && with_stdout.ends_with("ok\n"),
        "stdout:\n{with_stdout}"
    );

    let raw = std::fs::read_to_string(&report).unwrap();
    let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(value["errors"], serde_json::json!([]), "{raw}");
}

/// drive both inventories through `-o <output>` and assert each is refused with
/// `expected` and no verdict: the passing one has none to print, and the failing
/// one has a validation error the write must not displace. an inventory that
/// cannot be loaded at all is refused the same way, which is what pins the
/// refusal to *before* the read rather than merely instead of the verdict.
///
/// which outputs are bad is `preflight_output_path`'s to answer, and its unit
/// tests take each shape; one shape is enough here, where what is pinned is what
/// the process prints.
fn assert_refused_before_the_verdict(dir: &Path, output: &Path, expected: &str) {
    for extra in ["", "      bogus: \"nope\"\n"] {
        assert_refused(&fixture(dir, extra), output, expected);
    }
    assert_refused(&dir.join("no-such-inventory.yaml"), output, expected);
}

fn assert_refused(inventory: &Path, output: &Path, expected: &str) {
    let (ok, stdout, stderr) = run_validate(inventory, Some(output));
    assert!(!ok, "an -o that cannot be written fails the run");
    assert!(
        stdout.is_empty(),
        "no verdict for a run that cannot deliver its document: {stdout}"
    );
    assert!(stderr.contains(expected), "{stderr}");
}

#[test]
fn validate_writes_a_yaml_output_as_yaml_and_announces_it() {
    // a `.yaml` output serializes as yaml (issue #440) and the announce line
    // names that format, so it never reads as json. the extension drives both.
    let dir = tempdir().unwrap();
    let report = dir.path().join("validation.yaml");

    let (ok, stdout, stderr) = run_validate(&fixture(dir.path(), ""), Some(&report));

    assert!(ok, "stderr:\n{stderr}");
    assert!(
        stdout.starts_with("validation report (yaml) written to"),
        "stdout:\n{stdout}"
    );
    let raw = std::fs::read_to_string(&report).unwrap();
    // valid yaml and not the pretty-json form. a `.json` output would parse here
    // too, so this only proves the extension drove serialization rather than that
    // the document is structurally unchanged.
    assert!(
        alembic_engine::yaml::from_str::<serde_json::Value>(&raw).is_ok(),
        "{raw}"
    );
    assert!(!raw.contains("\"errors\""), "{raw}");
}

#[test]
fn validate_refuses_an_output_parent_it_cannot_create_before_it_has_a_verdict() {
    let dir = tempdir().unwrap();
    // a file where the report's parent would go: create_dir_all cannot pass it
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, "").unwrap();

    assert_refused_before_the_verdict(
        dir.path(),
        &blocker.join("sub/validation.json"),
        "create output directory",
    );
}

#[cfg(unix)]
#[test]
fn validate_accepts_a_character_device_output() {
    // `-o /dev/null` is how a run is observed and its document thrown away. the
    // preflight asks the target, not `/dev`, which takes no new file.
    let dir = tempdir().unwrap();
    let (ok, stdout, stderr) = run_validate(&fixture(dir.path(), ""), Some(Path::new("/dev/null")));

    assert!(ok, "stderr:\n{stderr}");
    assert!(
        stdout.starts_with("validation report (json) written to") && stdout.ends_with("ok\n"),
        "the run reaches its work and its write: {stdout}"
    );
}
