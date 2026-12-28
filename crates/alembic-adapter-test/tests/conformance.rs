use alembic_adapter_sdk::external::ExternalResponse;
use alembic_adapter_sdk::{
    ApplyReport, Consequence, ExternalCapabilities, ExternalObject, ProvisionReport,
};
use alembic_adapter_test::{
    run_builtin, run_builtin_with, run_cases, Builtins, Case, Expect, Outcome,
};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::tempdir;

const TIMEOUT: Duration = Duration::from_secs(10);

fn sh(script: &str) -> Vec<String> {
    vec!["sh".into(), "-c".into(), script.into()]
}

/// the built-ins with the writing checks asked for, now that they are opt-in.
fn run_builtin_writing(adapter: &[String]) -> Vec<Outcome> {
    run_builtin_with(
        adapter,
        TIMEOUT,
        Builtins {
            writes: true,
            ..Builtins::default()
        },
    )
}

fn find<'a>(outcomes: &'a [Outcome], name: &str) -> &'a Outcome {
    outcomes
        .iter()
        .find(|o| o.name == name)
        .unwrap_or_else(|| panic!("no outcome named {name}"))
}

fn message(outcome: &Outcome) -> &str {
    &outcome.failure.as_ref().expect("a failure").message
}

fn python3_available() -> bool {
    Command::new("python3").arg("--version").output().is_ok()
}

fn python_adapter() -> Vec<String> {
    vec![
        "python3".into(),
        concat!(env!("CARGO_MANIFEST_DIR"), "/examples/adapter.py").into(),
    ]
}

#[test]
fn a_broken_answer_fails_the_empty_read_naming_why() {
    for (script, expected) in [
        ("exit 1", "exited unsuccessfully"),
        (
            "cat >/dev/null; printf 'not json\\n'",
            "not one json document",
        ),
        (
            r#"cat >/dev/null; printf '{"ok":true,"result":[]}\nconnected\n'"#,
            "trailing output",
        ),
        (
            r#"cat >/dev/null; printf '{"ok":true,"error":"both"}\n'"#,
            "inconsistent envelope",
        ),
        (
            r#"cat >/dev/null; printf '{"ok":true,"result":"nope"}\n'"#,
            "bad read result",
        ),
    ] {
        let outcomes = run_builtin(&sh(script), TIMEOUT);
        let msg = message(find(&outcomes, "protocol/read-empty"));
        assert!(msg.contains(expected), "{script}: {msg}");
    }
}

/// a case that asks for nothing beyond `ok`, so only the shape checks can fail it.
fn shape_case(name: &str, request: serde_json::Value, result: Option<serde_json::Value>) -> Case {
    Case {
        name: name.into(),
        request,
        expect: Expect {
            ok: true,
            result,
            error: None,
        },
    }
}

/// a `preview_write` of one delete, of the `dcim.site` under this uid.
fn preview_of_a_delete() -> serde_json::Value {
    json!({
        "version": 1, "setup": {}, "method": "preview_write",
        "schema": { "types": {} },
        "ops": [{
            "op": "delete", "uid": "11111111-1111-1111-1111-111111111111",
            "type_name": "dcim.site", "key": { "site": "fra1" }
        }],
        "state": {}
    })
}

/// a read of `a.thing`, keyed by `name`, declaring `fields`.
fn thing_with(fields: serde_json::Value) -> serde_json::Value {
    json!({
        "version": 1, "setup": {}, "method": "read",
        "schema": { "types": { "a.thing": {
            "key": { "name": { "type": "string" } },
            "fields": fields
        }}},
        "types": ["a.thing"], "state": { "mappings": {} }
    })
}

#[test]
fn a_case_answer_outside_the_protocol_fails_naming_why() {
    let empty_write = json!({
        "version": 1, "setup": {}, "method": "write",
        "schema": { "types": {} }, "ops": [], "state": {}
    });
    let rows = [
        // the null-result allowance is preview_schema-only: read dispatches through
        // the host's call(), which hard-errors on a null result.
        (
            shape_case(
                "read-null",
                json!({
                    "version": 1, "setup": {}, "method": "read",
                    "schema": { "types": {} }, "types": [], "state": {}
                }),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":null}\n'"#,
            "inconsistent envelope",
        ),
        // the read half of the value-space contract: a value alembic's own
        // validation rejects is not a conformant read.
        (
            shape_case(
                "read-bad-date",
                thing_with(json!({ "when": { "type": "date" } })),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"a.thing","key":{"name":"x"},"attrs":{"when":"2026-02-30"}}]}\n'"#,
            "leaves alembic's value space",
        ),
        // `plan` adopts by the key as read, so a key under a field the type is not
        // keyed by matches no declared object.
        (
            shape_case("read-key-under-wrong-field", thing_with(json!({})), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"a.thing","key":{"slug":"x"},"backend_id":1}]}\n'"#,
            "missing key field a.thing.name; extra key field a.thing.slug",
        ),
        (
            shape_case(
                "read-required-attr-missing",
                thing_with(json!({ "status": { "type": "string", "required": true } })),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"a.thing","key":{"name":"x"},"backend_id":1}]}\n'"#,
            "missing attr field a.thing.status",
        ),
        // an object needs a key whatever its type, though a type the schema does
        // not declare passes otherwise.
        (
            shape_case(
                "read-keyless",
                json!({
                    "version": 1, "setup": {}, "method": "read",
                    "schema": { "types": {} }, "types": [], "state": {}
                }),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"dcim.site","key":{}}]}\n'"#,
            "missing key on object",
        ),
        // refs in observed attrs are uids; a backend id there fails conformance the
        // way `plan` would refuse it.
        (
            shape_case(
                "read-backend-id-ref",
                thing_with(json!({ "peer": { "type": "ref", "target": "a.thing" } })),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"a.thing","key":{"name":"x"},"attrs":{"peer":7}}]}\n'"#,
            "reference(s) as backend ids",
        ),
        // the check has to reach inside `applied`: a typo'd backend_id deserializes
        // to None, which apply reads as remove rather than unchanged.
        (
            shape_case("nested", empty_write.clone(), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":{"applied":[{"uid":"11111111-1111-1111-1111-111111111111","type_name":"dcim.site","backend_ids":1}]}}\n'"#,
            "unknown field `backend_ids`",
        ),
        // the report nested one level too high: `result` is spelled right, so the
        // payload check walks a payload the key is not in.
        (
            shape_case("envelope-extra", empty_write, None),
            r#"cat >/dev/null; printf '{"ok":true,"result":{"applied":[]},"deleted_object_types":["dcim.site"]}\n'"#,
            "deleted_object_types",
        ),
        // a case that pins a report must not pass against "cannot preview".
        (
            shape_case(
                "pinned vs null",
                json!({
                    "version": 1, "setup": {}, "method": "preview_schema",
                    "schema": { "types": {} }
                }),
                Some(json!({
                    "created_fields": [],
                    "created_tags": [],
                    "created_object_types": ["dcim.site"],
                    "created_object_fields": []
                })),
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":null}\n'"#,
            "result did not match",
        ),
        // `plan` refuses an entry that names an op it did not send, or says nothing.
        (
            shape_case("preview-write-stray-op", preview_of_a_delete(), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"message":"restarts it","ops":[{"uid":"11111111-1111-1111-1111-111111111111","type_name":"dcim.device"}]}]}\n'"#,
            "- dcim.device 11111111-1111-1111-1111-111111111111",
        ),
        (
            shape_case("preview-write-blank", preview_of_a_delete(), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"message":""}]}\n'"#,
            "without saying what it is",
        ),
        // the answer is a list, so an adapter with nothing to say answers an empty one.
        (
            shape_case("preview-write-null", preview_of_a_delete(), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":null}\n'"#,
            "inconsistent envelope",
        ),
    ];
    for (case, script, expected) in rows {
        let outcomes = run_cases(&sh(script), TIMEOUT, std::slice::from_ref(&case));
        assert!(!outcomes[0].passed(), "{} was certified", case.name);
        let msg = message(&outcomes[0]);
        assert!(msg.contains(expected), "{}: {msg}", case.name);
    }
}

#[test]
fn a_case_answer_inside_the_protocol_passes() {
    // a ref naming its target by the target's `(type, key)`-derived uid resolves.
    let peer_uid = alembic_core::uid_v5(
        "a.thing",
        &alembic_core::key_string(&{
            let mut key = std::collections::BTreeMap::new();
            key.insert("name".to_string(), serde_json::Value::String("y".into()));
            alembic_core::Key(key)
        }),
    );
    let good_read = format!(
        r#"cat >/dev/null; printf '{{"ok":true,"result":[{{"type_name":"a.thing","key":{{"name":"x"}},"attrs":{{"peer":"{peer_uid}"}}}},{{"type_name":"a.thing","key":{{"name":"y"}},"attrs":{{}}}}]}}\n'"#,
    );
    let rows = [
        // a null result is the canonical "cannot preview schema" signal; the host's
        // call_optional maps it to Ok(None), so conformance must accept it too.
        (
            shape_case(
                "preview-null",
                json!({
                    "version": 1, "setup": {}, "method": "preview_schema",
                    "schema": { "types": {} }
                }),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":null}\n'"#.to_string(),
        ),
        (
            shape_case(
                "read-good",
                json!({
                    "version": 1, "setup": {}, "method": "read",
                    "schema": { "types": { "a.thing": {
                        "key": { "name": { "type": "string" } },
                        "fields": { "peer": { "type": "ref", "target": "a.thing" } }
                    }}},
                    "types": ["a.thing"], "state": { "mappings": {} }
                }),
                None,
            ),
            good_read,
        ),
        // `skip_serializing_if` means the type would not serialize these back, but
        // examples/adapter.py sends them: the check is on the key, not a round-trip.
        (
            shape_case(
                "empty-lists",
                json!({
                    "version": 1, "setup": {}, "method": "ensure_schema",
                    "schema": { "types": {} }
                }),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":{"created_fields":[],"created_tags":[]}}\n'"#
                .to_string(),
        ),
        // `key` and `attrs` are the adapter's maps, not protocol fields, so the
        // check must not reach into them.
        (
            shape_case(
                "free-form",
                json!({
                    "version": 1, "setup": {}, "method": "read",
                    "schema": { "types": {} }, "types": [], "state": {}
                }),
                None,
            ),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"dcim.site","key":{"site":"fra1"},"attrs":{"name":"FRA1","slug":"fra1"}}]}\n'"#
                .to_string(),
        ),
        // one entry names the op that causes it, the other follows from applying at all.
        (
            shape_case("preview-write", preview_of_a_delete(), None),
            r#"cat >/dev/null; printf '{"ok":true,"result":[{"message":"restarts it","ops":[{"uid":"11111111-1111-1111-1111-111111111111","type_name":"dcim.site"}]},{"message":"reloads it"}]}\n'"#
                .to_string(),
        ),
    ];
    for (case, script) in rows {
        let outcomes = run_cases(&sh(&script), TIMEOUT, std::slice::from_ref(&case));
        assert!(
            outcomes[0].passed(),
            "{} was rejected: {:?}",
            case.name,
            outcomes[0].failure
        );
    }
}

/// what the engine treats as data in a read passes a case too: `plan` takes
/// each of these reads.
#[test]
fn a_read_alembic_takes_passes() {
    let elsewhere = "0198d3f0-0000-8000-8000-000000000000";
    let other = alembic_core::uid_v5(
        "b.other",
        &alembic_core::key_string(&serde_json::from_value(json!({ "name": "y" })).unwrap()),
    );
    let rows = [
        // key ambiguity is the backend's to hold; only dereferencing it fails.
        (
            "one key twice",
            thing_with(json!({})),
            r#"[{"type_name":"a.thing","key":{"name":"x"},"backend_id":1},{"type_name":"a.thing","key":{"name":"x"},"backend_id":2}]"#.to_string(),
        ),
        // the target may be one this read did not return.
        (
            "ref outside the read",
            thing_with(json!({ "peer": { "type": "ref", "target": "a.thing" } })),
            format!(
                r#"[{{"type_name":"a.thing","key":{{"name":"x"}},"attrs":{{"peer":"{elsewhere}"}},"backend_id":1}}]"#
            ),
        ),
        // a ref is held to being a uid, not to the type of what it names.
        (
            "ref to another type",
            json!({
                "version": 1, "setup": {}, "method": "read",
                "schema": { "types": {
                    "a.thing": {
                        "key": { "name": { "type": "string" } },
                        "fields": { "peer": { "type": "ref", "target": "a.thing" } }
                    },
                    "b.other": { "key": { "name": { "type": "string" } } }
                }},
                "types": ["a.thing", "b.other"], "state": { "mappings": {} }
            }),
            format!(
                r#"[{{"type_name":"a.thing","key":{{"name":"x"}},"attrs":{{"peer":"{other}"}},"backend_id":1}},{{"type_name":"b.other","key":{{"name":"y"}},"backend_id":2}}]"#
            ),
        ),
        // plan diffs declared fields only, and import drops the rest.
        (
            "undeclared field",
            thing_with(json!({})),
            r#"[{"type_name":"a.thing","key":{"name":"x"},"attrs":{"color":"red"},"backend_id":1}]"#.to_string(),
        ),
    ];
    for (name, request, result) in rows {
        let case = shape_case(name, request, None);
        let script = format!(r#"cat >/dev/null; printf '{{"ok":true,"result":{result}}}\n'"#);
        let outcomes = run_cases(&sh(&script), TIMEOUT, std::slice::from_ref(&case));
        assert!(
            outcomes[0].passed(),
            "{name} was rejected: {:?}",
            outcomes[0].failure
        );
    }
}

/// a read `plan` and `import` refuse fails its case, though every value in it
/// is in alembic's value space.
#[test]
fn a_read_alembic_refuses_fails() {
    let case = shape_case("one backend id twice", thing_with(json!({})), None);
    let script = r#"cat >/dev/null; printf '{"ok":true,"result":[{"type_name":"a.thing","key":{"name":"x"},"backend_id":1},{"type_name":"a.thing","key":{"name":"y"},"backend_id":1}]}\n'"#;
    let outcomes = run_cases(&sh(script), TIMEOUT, std::slice::from_ref(&case));
    assert!(!outcomes[0].passed(), "one backend id twice was certified");
    let msg = message(&outcomes[0]);
    assert!(msg.contains("alembic refuses this read"), "{msg}");
    assert!(msg.contains("backend id 1"), "{msg}");
}

/// an unknown key fails naming the line and column it sat at, here inside
/// `applied` on the third line.
#[test]
fn an_unknown_key_is_named_by_line_and_column() {
    let case = shape_case(
        "nested",
        json!({
            "version": 1, "setup": {}, "method": "write",
            "schema": { "types": {} }, "ops": [], "state": {}
        }),
        None,
    );
    let script = r#"cat >/dev/null; printf '{"ok": true,\n "result": {"applied": [\n  {"uid": "11111111-1111-1111-1111-111111111111", "type_name": "dcim.site", "backend_ids": 1}]}}\n'"#;
    let outcomes = run_cases(&sh(script), TIMEOUT, std::slice::from_ref(&case));
    let msg = message(&outcomes[0]);
    assert!(msg.contains("unknown field `backend_ids`"), "{msg}");
    assert!(msg.contains("line 3 column"), "{msg}");
}

#[test]
fn rejects_a_timeout() {
    let outcomes = run_builtin(&sh("sleep 30"), Duration::from_millis(300));
    let failed = outcomes.iter().find(|o| !o.passed()).expect("a failure");
    assert!(message(failed).contains("terminate"), "{}", message(failed));
}

#[test]
fn forked_adapter_does_not_outlast_the_timeout() {
    // `sleep 30 & wait`: the shell backgrounds a sleep that inherits stdout, then
    // waits on it. killing the shell at the timeout orphans the sleep, which keeps
    // the pipe open. the runner must not block reading it until the orphan exits
    // (which would take ~30s a check); the bounded drain caps that. each check
    // (plus the capabilities probe) is ~timeout + a grace, so eight runs stay
    // under this bound.
    let start = Instant::now();
    let outcomes = run_builtin_with(
        &sh("sleep 30 & wait"),
        Duration::from_millis(300),
        Builtins {
            writes: true,
            ..Builtins::default()
        },
    );
    assert!(outcomes.iter().all(|o| !o.passed()));
    assert!(
        start.elapsed() < Duration::from_secs(15),
        "runner blocked on an orphaned grandchild for {:?}",
        start.elapsed()
    );
}

#[test]
fn oversized_request_does_not_outlast_the_timeout() {
    // an adapter that never reads its stdin must trip the timeout, not block the
    // runner in write_all: the request must exceed the pipe buffer to bind.
    let case = Case {
        name: "oversized".into(),
        request: json!({
            "version": 1,
            "setup": {},
            "method": "read",
            "schema": {"types": {}},
            "types": [],
            "state": {},
            "pad": "x".repeat(256 * 1024),
        }),
        expect: Expect {
            ok: true,
            result: None,
            error: None,
        },
    };
    let start = Instant::now();
    let outcomes = run_cases(
        &sh("sleep 30"),
        Duration::from_millis(300),
        std::slice::from_ref(&case),
    );
    assert!(outcomes.iter().all(|o| !o.passed()));
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "runner blocked writing the request for {:?}",
        start.elapsed()
    );
}

#[test]
fn rejects_an_always_erroring_adapter() {
    // an adapter that ignores its input and always returns a structured error
    // satisfies every must-error check, so the empty read has to demand success
    // for the runner to reject it.
    let outcomes = run_builtin(
        &sh(r#"cat >/dev/null; printf '{"ok":false,"error":"no"}\n'"#),
        TIMEOUT,
    );
    let read = find(&outcomes, "protocol/read-empty");
    assert!(
        !read.passed(),
        "the empty read must reject an always-erroring adapter"
    );
    assert!(message(read).contains("must succeed"), "{}", message(read));
    // the must-error checks still pass, so read-empty is the discriminating check.
    assert!(find(&outcomes, "protocol/invalid-json").passed());
    assert!(find(&outcomes, "protocol/version-mismatch").passed());
    assert!(find(&outcomes, "protocol/unknown-method").passed());
    // answering capabilities with a structured error is conformant (an adapter
    // predating the method); it just means the default read+write role, which is
    // exactly why the erroring read must still fail above.
    assert!(find(&outcomes, "protocol/capabilities").passed());
}

#[test]
fn declared_emitter_with_erroring_read_passes() {
    // the emit-only shape from issue #117: the adapter declares the emitter
    // role and errors on read. the runner skips the empty read for a declared
    // emitter and probes liveness with an empty write instead.
    // the version gate comes first, as the sdk's does: without it the emitter
    // would fail the version probe, which rides its `preview_schema`.
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"emitter"}}' ;;
      *'"method":"write"'*) printf '{"ok":true,"result":{"applied":[]}}' ;;
      *'"method":"ensure_schema"'*) printf '{"ok":true,"result":{}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"read is not supported"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }
    // the liveness check ran against a method the adapter claims to implement.
    assert!(outcomes.iter().any(|o| o.name == "protocol/write-empty"));
    assert!(!outcomes.iter().any(|o| o.name == "protocol/read-empty"));
}

#[test]
fn a_full_adapter_with_a_broken_write_is_caught() {
    // the default read+write role implements both, so it is sent both liveness
    // checks; an adapter answering read and garbling write fails the write.
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"adapter"}}' ;;
      *'"method":"write"'*) printf 'TOTAL GARBAGE, NOT EVEN JSON' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *'"method":"ensure_schema"'*) printf '{"ok":true,"result":{}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"unknown method"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    let write = find(&outcomes, "protocol/write-empty");
    assert!(!write.passed(), "a full adapter's write must be checked");
    assert!(
        message(write).contains("not one json document"),
        "{}",
        message(write)
    );
    // the read it was already sent still runs and passes, so the failure is the
    // write rather than the suite going red on this adapter.
    assert!(find(&outcomes, "protocol/read-empty").passed());
    let failed: Vec<&str> = outcomes
        .iter()
        .filter(|o| !o.passed())
        .map(|o| o.name.as_str())
        .collect();
    assert_eq!(failed, ["protocol/write-empty"]);
}

#[test]
fn an_emitter_that_leaves_ensure_schema_to_unknown_method_fails() {
    // apply propagates ensure_schema for every emitter, so an adapter answering
    // every other method and dropping this one is certified into a failing run.
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"emitter"}}' ;;
      *'"method":"write"'*) printf '{"ok":true,"result":{"applied":[]}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"unknown method"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    let ensure = find(&outcomes, "protocol/ensure-schema-empty");
    assert!(
        message(ensure).contains("unknown method"),
        "{}",
        message(ensure)
    );
    // and only that check: the rest of the suite still certifies it.
    let failed: Vec<&str> = outcomes
        .iter()
        .filter(|o| !o.passed())
        .map(|o| o.name.as_str())
        .collect();
    assert_eq!(failed, ["protocol/ensure-schema-empty"]);
}

#[test]
fn ensure_schema_check_follows_the_declared_role() {
    // an observer is never asked to provision, so refusing the method must not
    // cost it the certification; the emitter arm keeps that absence meaningful.
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"observer"}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *) printf '{"ok":false,"error":"write is not supported"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    assert!(!outcomes
        .iter()
        .any(|o| o.name == "protocol/ensure-schema-empty"));
    // and it passes what it is sent: asserting only the absence let two other
    // checks fail here unnoticed.
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }

    let script = script.replace("observer", "emitter");
    let outcomes = run_builtin_writing(&sh(&script));
    assert!(outcomes
        .iter()
        .any(|o| o.name == "protocol/ensure-schema-empty"));
}

#[test]
fn preview_schema_check_follows_the_declared_role() {
    // previewing is provisioning, so a read-only adapter refusing the method is
    // conformant: the host reaches preview_schema through the emitter only.
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"observer"}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *) printf '{"ok":false,"error":"this adapter is read-only"}' ;;
    esac"#;
    let outcomes = run_builtin(&sh(script), TIMEOUT);
    assert!(!outcomes
        .iter()
        .any(|o| o.name == "protocol/preview-schema-empty"));
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }

    // the roles the host does preview are still sent it, and still fail on a
    // refusal: without this the gate is indistinguishable from a dropped check.
    for role in ["emitter", "adapter"] {
        let outcomes = run_builtin(&sh(&script.replace("observer", role)), TIMEOUT);
        let preview = find(&outcomes, "protocol/preview-schema-empty");
        assert!(!preview.passed(), "{role} was not sent the preview");
        assert!(
            message(preview).contains("this adapter is read-only"),
            "{}",
            message(preview)
        );
    }
}

#[test]
fn garbage_capabilities_fails_and_defaults_to_adapter() {
    // a well-formed envelope carrying a nonsense role fails the capabilities
    // check (unlike the conformant unknown-method answer), and the runner still
    // falls back to the default read+write role for the remaining checks.
    let script = r#"req=$(cat); case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"frobnicator"}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *) printf '{"ok":false,"error":"unsupported"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    let capabilities = find(&outcomes, "protocol/capabilities");
    assert!(!capabilities.passed());
    assert!(
        message(capabilities).contains("bad capabilities result"),
        "{}",
        message(capabilities)
    );
    // default role: it is sent both liveness checks. the read passes here and the
    // write fails, since this adapter answers everything else with an error.
    assert!(find(&outcomes, "protocol/read-empty").passed());
    assert!(!find(&outcomes, "protocol/write-empty").passed());
}

#[test]
fn accepts_multiline_json() {
    let outcomes = run_builtin(
        &sh("cat >/dev/null; printf '{\\n  \"ok\": true,\\n  \"result\": []\\n}\\n'"),
        TIMEOUT,
    );
    let read = find(&outcomes, "protocol/read-empty");
    assert!(read.passed(), "multiline json rejected: {:?}", read.failure);
}

#[test]
fn version_mismatch_follows_the_declared_role() {
    // a declared emitter refuses read for role reasons, so a probe sent as a read
    // is answered without the adapter ever reading `version`. this adapter is
    // version-blind and must still be caught.
    let script = r#"req=$(cat); case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"emitter"}}' ;;
      *'"method":"write"'*) printf '{"ok":true,"result":{"applied":[]}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"read is not supported"}' ;;
    esac"#;
    // the carrier writes nothing, so this holds at the default as well as with
    // the writing checks asked for.
    for outcomes in [
        run_builtin(&sh(script), TIMEOUT),
        run_builtin_writing(&sh(script)),
    ] {
        let mismatch = find(&outcomes, "protocol/version-mismatch");
        assert!(
            !mismatch.skipped(),
            "the version probe must ride a method the emitter implements"
        );
        assert!(
            message(mismatch).contains("expected a structured error"),
            "{}",
            message(mismatch)
        );
    }
    // an observer keeps the read: it implements read and refuses write, so the
    // probe would be vacuous the other way round.
    let script = r#"req=$(cat); case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"observer"}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *) printf '{"ok":false,"error":"write is not supported"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    assert!(!find(&outcomes, "protocol/version-mismatch").passed());
}

#[test]
fn version_mismatch_uses_the_next_protocol_version() {
    use alembic_adapter_sdk::external::EXTERNAL_PROTOCOL_VERSION;
    // this adapter answers ok only to EXTERNAL_PROTOCOL_VERSION + 1, so the must-error
    // check fails iff the runner sent exactly that valid-but-unsupported version (and
    // not a hardcoded, u8-overflowing 999, which this adapter would have rejected).
    let next = format!(r#""version":{}"#, EXTERNAL_PROTOCOL_VERSION + 1);
    let script = format!(
        r#"req=$(cat); case "$req" in *'{next}'*) printf '{{"ok":true,"result":[]}}' ;; *) printf '{{"ok":false,"error":"unsupported"}}' ;; esac"#
    );
    let outcomes = run_builtin(&sh(&script), TIMEOUT);
    assert!(
        !find(&outcomes, "protocol/version-mismatch").passed(),
        "version-mismatch did not send EXTERNAL_PROTOCOL_VERSION + 1"
    );
}

#[test]
fn python_example_passes_builtin() {
    if !python3_available() {
        eprintln!("skipping python_example_passes_builtin: python3 not found");
        return;
    }
    let outcomes = run_builtin_writing(&python_adapter());
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }
}

#[test]
fn case_result_mismatch_reported() {
    if !python3_available() {
        eprintln!("skipping case_result_mismatch_reported: python3 not found");
        return;
    }
    let case = Case {
        name: "wrong expectation".into(),
        request: json!({
            "version": 1, "setup": {}, "method": "read",
            "schema": { "types": {} }, "types": [], "state": { "mappings": {} }
        }),
        expect: Expect {
            ok: true,
            result: Some(json!([{ "type_name": "dcim.site", "key": {}, "attrs": {} }])),
            error: None,
        },
    };
    let outcomes = run_cases(&python_adapter(), TIMEOUT, std::slice::from_ref(&case));
    assert!(
        message(&outcomes[0]).contains("result did not match"),
        "{}",
        message(&outcomes[0])
    );
}

// the fixtures under fixtures/external_protocol/ are documented as the
// cross-language protocol contract, so they must stay shape-compatible with the
// real envelope and payload types. nothing else loads them, so guard them here.
#[test]
fn fixtures_match_the_protocol_types() {
    use serde_json::Value;

    let mut checked = 0;
    for (name, fixture) in protocol_fixtures() {
        let method = fixture["request"]["method"]
            .as_str()
            .unwrap_or_else(|| panic!("{name}: request has no method"));
        let response: ExternalResponse<Value> = serde_json::from_value(fixture["response"].clone())
            .unwrap_or_else(|e| panic!("{name}: response is not an envelope: {e}"));
        match (response.ok, response.result, response.error) {
            (true, Some(result), None) => match method {
                "read" => drop(
                    serde_json::from_value::<Vec<ExternalObject>>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad read result: {e}")),
                ),
                "write" => drop(
                    serde_json::from_value::<ApplyReport>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad write result: {e}")),
                ),
                "ensure_schema" => drop(
                    serde_json::from_value::<ProvisionReport>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad ensure_schema result: {e}")),
                ),
                "preview_schema" => drop(
                    serde_json::from_value::<ProvisionReport>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad preview_schema result: {e}")),
                ),
                "preview_write" => drop(
                    serde_json::from_value::<Vec<Consequence>>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad preview_write result: {e}")),
                ),
                "capabilities" => drop(
                    serde_json::from_value::<ExternalCapabilities>(result)
                        .unwrap_or_else(|e| panic!("{name}: bad capabilities result: {e}")),
                ),
                other => panic!("{name}: unknown method {other}"),
            },
            // a null preview result means "cannot preview schema", which the runner
            // accepts (src/lib.rs) and call_optional maps to Ok(None).
            (true, None, None) if method == "preview_schema" => {}
            (false, None, Some(error)) => assert!(!error.is_empty(), "{name}: empty error"),
            (ok, result, error) => panic!(
                "{name}: inconsistent envelope: ok={ok}, has_result={}, has_error={}",
                result.is_some(),
                error.is_some()
            ),
        }
        checked += 1;
    }
    assert_eq!(checked, 12, "expected 12 fixtures, checked {checked}");
}

fn protocol_fixtures() -> Vec<(String, serde_json::Value)> {
    let dir = PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/external_protocol"
    ));
    let mut out = Vec::new();
    for entry in std::fs::read_dir(&dir).expect("read fixtures dir") {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let name = path.file_stem().unwrap().to_string_lossy().into_owned();
        let fixture = serde_json::from_str(&std::fs::read_to_string(&path).expect("read fixture"))
            .unwrap_or_else(|e| panic!("{name}: invalid json: {e}"));
        out.push((name, fixture));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// each fixture request is exactly what the host sends: parsed as the adapter
/// sees it and re-serialized through the host's `ExternalEnvelopeRef`, it comes
/// out unchanged, so a change to the host's request leaves no fixture stale.
#[test]
fn fixture_requests_match_what_the_host_sends() {
    use alembic_adapter_sdk::external::{
        ExternalEnvelope, ExternalEnvelopeRef, ExternalRequest, ExternalRequestRef,
    };

    for (name, fixture) in protocol_fixtures() {
        let sent = &fixture["request"];
        let envelope: ExternalEnvelope = serde_json::from_value(sent.clone())
            .unwrap_or_else(|e| panic!("{name}: request does not parse: {e}"));
        let request = match &envelope.request {
            ExternalRequest::Read {
                schema,
                types,
                state,
            } => ExternalRequestRef::Read {
                schema,
                types,
                state: state.clone(),
            },
            ExternalRequest::Write {
                schema,
                ops,
                state,
                journal,
            } => ExternalRequestRef::Write {
                schema,
                ops,
                state: state.clone(),
                journal: journal.clone(),
            },
            ExternalRequest::EnsureSchema { schema } => ExternalRequestRef::EnsureSchema { schema },
            ExternalRequest::PreviewSchema { schema } => {
                ExternalRequestRef::PreviewSchema { schema }
            }
            ExternalRequest::PreviewWrite { schema, ops, state } => {
                ExternalRequestRef::PreviewWrite {
                    schema,
                    ops,
                    state: state.clone(),
                }
            }
            ExternalRequest::Capabilities => ExternalRequestRef::Capabilities,
        };
        let host = serde_json::to_value(ExternalEnvelopeRef {
            version: envelope.version,
            setup: envelope.setup.clone(),
            request,
        })
        .expect("serialize request");
        assert_eq!(
            &host, sent,
            "{name}: request differs from what the host sends"
        );
    }
}

/// the fixtures show an adapter every op it must parse: a create, an update and
/// a delete that carries `refs`.
#[test]
fn fixtures_cover_every_op() {
    let ops: Vec<serde_json::Value> = protocol_fixtures()
        .into_iter()
        .filter(|(_, f)| f["request"]["method"] == "write")
        .flat_map(|(_, f)| f["request"]["ops"].as_array().cloned().unwrap_or_default())
        .collect();
    for kind in ["create", "update", "delete"] {
        assert!(
            ops.iter().any(|op| op["op"] == kind),
            "no write fixture carries a {kind} op"
        );
    }
    assert!(
        ops.iter()
            .any(|op| op["op"] == "delete"
                && op["refs"].as_array().is_some_and(|refs| !refs.is_empty())),
        "no write fixture carries a delete with refs"
    );
}

/// opt-in: `run_builtin`, what a caller passing no `Builtins` gets, sends neither
/// writing check and reports both as skipped rather than dropping them.
#[test]
fn run_builtin_leaves_the_writing_checks_off() {
    assert!(!Builtins::default().writes);

    let outcomes = run_builtin(&sh(&emitter_writing("/dev/null")), TIMEOUT);
    for name in ["protocol/write-empty", "protocol/ensure-schema-empty"] {
        let outcome = find(&outcomes, name);
        assert!(outcome.skipped(), "{name} must be reported, not dropped");
        assert!(!outcome.passed(), "a skipped check certifies nothing");
        assert!(outcome.failure.is_none(), "and it is not a failure either");
    }
}

/// an emitter whose `write` renders a file, the shape every shipped emitter has.
/// a real one takes the path from its own default; here it is handed in.
fn emitter_writing(path: &str) -> String {
    format!(
        r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{{"ok":false,"error":"unsupported protocol version"}}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{{"ok":true,"result":{{"role":"emitter"}}}}' ;;
      *'"method":"write"'*) printf 'rendered' > {path}
        printf '{{"ok":true,"result":{{"applied":[]}}}}' ;;
      *'"method":"ensure_schema"'*) printf '{{"ok":true,"result":{{}}}}' ;;
      *'"method":"preview_schema"'*) printf '{{"ok":true,"result":null}}' ;;
      *) printf '{{"ok":false,"error":"this adapter is write-only"}}' ;;
    esac"#
    )
}

/// the same emitter, reporting `preview_write` and appending every method it is sent
/// to `log`, so a check can assert on what arrived rather than on what the report claims.
fn emitter_logging(log: &str) -> String {
    format!(
        r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{{"ok":false,"error":"unsupported protocol version"}}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) echo capabilities >> {log}
        printf '{{"ok":true,"result":{{"role":"emitter","preview_write":true}}}}' ;;
      *'"method":"write"'*) echo write >> {log}
        printf '{{"ok":true,"result":{{"applied":[]}}}}' ;;
      *'"method":"ensure_schema"'*) echo ensure_schema >> {log}
        printf '{{"ok":true,"result":{{}}}}' ;;
      *'"method":"preview_schema"'*) echo preview_schema >> {log}
        printf '{{"ok":true,"result":null}}' ;;
      *'"method":"preview_write"'*) echo preview_write >> {log}
        printf '{{"ok":true,"result":[]}}' ;;
      *) printf '{{"ok":false,"error":"this adapter is write-only"}}' ;;
    esac"#
    )
}

fn received(log: &Path) -> Vec<String> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

/// what the adapter was sent, not what the report says about it: the methods that
/// do arrive are the control on the two that must not.
#[test]
fn no_writing_method_reaches_the_adapter_by_default() {
    let dir = tempdir().unwrap();
    let log = dir.path().join("methods");
    let adapter = sh(&emitter_logging(&log.display().to_string()));

    let outcomes = run_builtin(&adapter, TIMEOUT);
    assert_eq!(
        received(&log),
        ["capabilities", "preview_schema", "preview_write"]
    );
    assert!(find(&outcomes, "protocol/preview-write-empty").passed());

    std::fs::remove_file(&log).unwrap();
    run_builtin_writing(&adapter);
    assert_eq!(
        received(&log),
        [
            "capabilities",
            "write",
            "preview_schema",
            "preview_write",
            "ensure_schema"
        ]
    );
}

/// the probe rides an emitter's `preview_schema`, so the default catches a
/// version-blind one with the artifact intact; the writing checks then clobber it.
#[test]
fn the_version_probe_catches_an_emitter_without_writing() {
    let dir = tempdir().unwrap();
    let artifact = dir.path().join("topology.dot");
    let before = "digraph topology {\n}\n";
    std::fs::write(&artifact, before).unwrap();
    let script = format!(
        r#"req=$(cat)
    case "$req" in
      *'"method":"capabilities"'*) printf '{{"ok":true,"result":{{"role":"emitter"}}}}' ;;
      *'"method":"write"'*) printf 'rendered' > {path}
        printf '{{"ok":true,"result":{{"applied":[]}}}}' ;;
      *'"method":"preview_schema"'*) printf '{{"ok":true,"result":null}}' ;;
      *) printf '{{"ok":false,"error":"this adapter is write-only"}}' ;;
    esac"#,
        path = artifact.display()
    );

    let outcomes = run_builtin(&sh(&script), TIMEOUT);
    let probe = find(&outcomes, "protocol/version-mismatch");
    assert!(!probe.skipped(), "the probe must be sent, not skipped");
    assert!(
        message(probe).contains("expected a structured error"),
        "{}",
        message(probe)
    );
    assert_eq!(
        std::fs::read_to_string(&artifact).unwrap(),
        before,
        "and it did not ride a write"
    );

    let outcomes = run_builtin_writing(&sh(&script));
    let probe = find(&outcomes, "protocol/version-mismatch");
    assert!(probe.failure.is_some(), "asked for, the same defect fails");
    assert_eq!(
        std::fs::read_to_string(&artifact).unwrap(),
        "rendered",
        "and protocol/write-empty renders over the artifact"
    );
}

/// the gate does not weaken what it leaves on: a failing `write` still fails.
#[test]
fn an_emitter_whose_write_errors_still_fails_with_the_gate_on() {
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"emitter"}}' ;;
      *'"method":"ensure_schema"'*) printf '{"ok":true,"result":{}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"the output path is not writable"}' ;;
    esac"#;
    let outcomes = run_builtin_writing(&sh(script));
    let liveness = find(&outcomes, "protocol/write-empty");
    assert!(
        message(liveness).contains("not writable"),
        "{}",
        message(liveness)
    );
}

/// an observer's liveness check is an empty read, so the gate leaves it alone;
/// an observer is never sent the writing checks at all.
#[test]
fn the_gate_leaves_a_non_writing_liveness_check_alone() {
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"observer"}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *) printf '{"ok":false,"error":"write is not supported"}' ;;
    esac"#;
    let outcomes = run_builtin_with(&sh(script), TIMEOUT, Builtins::default());
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} did not pass: {:?}",
            outcome.name,
            outcome.failure
        );
    }
    assert!(find(&outcomes, "protocol/read-empty").passed());
    for name in ["protocol/write-empty", "protocol/ensure-schema-empty"] {
        assert!(!outcomes.iter().any(|o| o.name == name), "{name}");
    }
}

/// a full read+write adapter gets both liveness checks, so the gate takes its
/// write and leaves its read: the gate follows the method, not the role.
#[test]
fn the_gate_turns_off_a_full_adapters_write_and_leaves_its_read() {
    let script = r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"adapter"}}' ;;
      *'"method":"write"'*) printf '{"ok":true,"result":{"applied":[]}}' ;;
      *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
      *'"method":"ensure_schema"'*) printf '{"ok":true,"result":{}}' ;;
      *'"method":"preview_schema"'*) printf '{"ok":true,"result":null}' ;;
      *) printf '{"ok":false,"error":"unknown method"}' ;;
    esac"#;
    let outcomes = run_builtin_with(&sh(script), TIMEOUT, Builtins::default());
    let write = find(&outcomes, "protocol/write-empty");
    assert!(write.skipped(), "the write must be reported, not dropped");
    assert!(!write.passed(), "a skipped check certifies nothing");
    assert!(find(&outcomes, "protocol/read-empty").passed());

    let outcomes = run_builtin_with(
        &sh(script),
        TIMEOUT,
        Builtins {
            writes: true,
            ..Builtins::default()
        },
    );
    assert!(find(&outcomes, "protocol/write-empty").passed());
}

/// an emitter answering both provisioning methods with `key` as its delete list,
/// carried under `envelope` rather than `result`.
fn emitter_reporting_deletes(envelope: &str, key: &str) -> String {
    format!(
        r#"req=$(cat)
    case "$req" in
      *'"version":1'*) ;;
      *) printf '{{"ok":false,"error":"unsupported protocol version"}}'; exit 0 ;;
    esac
    case "$req" in
      *'"method":"capabilities"'*) printf '{{"ok":true,"result":{{"role":"emitter"}}}}' ;;
      *'"method":"write"'*) printf '{{"ok":true,"result":{{"applied":[]}}}}' ;;
      *'"method":"preview_schema"'*|*'"method":"ensure_schema"'*)
        printf '{{"ok":true,"{envelope}":{{"{key}":["dcim.site"]}}}}' ;;
      *) printf '{{"ok":false,"error":"unknown method"}}' ;;
    esac"#
    )
}

#[test]
fn a_misspelled_schema_delete_fails() {
    // this report is the --allow-delete gate, so a typo here reports nothing to
    // delete and provisions past it in silence.
    let outcomes = run_builtin_writing(&sh(&emitter_reporting_deletes(
        "result",
        "deletd_object_types",
    )));
    for name in [
        "protocol/preview-schema-empty",
        "protocol/ensure-schema-empty",
    ] {
        let outcome = find(&outcomes, name);
        assert!(!outcome.passed(), "{name} certified a misspelled key");
        assert!(
            message(outcome).contains("deletd_object_types"),
            "{}",
            message(outcome)
        );
    }
}

#[test]
fn a_misspelled_result_key_fails() {
    // one level up, same gate: preview_schema is allowed to answer `(true, None,
    // None)`, so a typo'd `result` reads as "cannot preview" and refuses the run.
    let outcomes = run_builtin(
        &sh(&emitter_reporting_deletes("resutl", "deleted_object_types")),
        TIMEOUT,
    );
    let outcome = find(&outcomes, "protocol/preview-schema-empty");
    assert!(!outcome.passed(), "a misspelled result key was certified");
    assert!(message(outcome).contains("resutl"), "{}", message(outcome));
}

#[test]
fn a_correctly_spelled_schema_delete_still_passes() {
    // the control for both checks above: the same adapter, one word apart. without
    // it the suite cannot tell them from checks that reject both spellings.
    let outcomes = run_builtin_writing(&sh(&emitter_reporting_deletes(
        "result",
        "deleted_object_types",
    )));
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }
}

#[test]
fn a_misspelled_role_names_the_key() {
    // the role picks the liveness check, so a typo defaults the adapter to
    // read+write and the run fails on a read it never claimed to implement.
    let script = r#"cat >/dev/null; printf '{"ok":true,"result":{"rol":"emitter"}}\n'"#;
    let outcomes = run_builtin(&sh(script), TIMEOUT);
    let capabilities = find(&outcomes, "protocol/capabilities");
    assert!(!capabilities.passed(), "a misspelled role was certified");
    assert!(
        message(capabilities).contains("rol"),
        "{}",
        message(capabilities)
    );
}

/// an adapter that cannot answer without configuration, like a driver whose
/// server is mandatory: a request whose setup lacks `url` is refused.
const NEEDS_URL: &str = r#"req=$(cat)
case "$req" in
  *'"url":"http://lab.example"'*) ;;
  *) printf '{"ok":false,"error":"invalid setup: missing url"}'; exit 0 ;;
esac
case "$req" in
  *'"version":1'*) ;;
  *) printf '{"ok":false,"error":"unsupported protocol version"}'; exit 0 ;;
esac
case "$req" in
  *'"method":"capabilities"'*) printf '{"ok":true,"result":{"role":"observer"}}' ;;
  *'"method":"read"'*) printf '{"ok":true,"result":[]}' ;;
  *) printf '{"ok":false,"error":"unknown method"}' ;;
esac"#;

fn lab_setup() -> Builtins {
    Builtins {
        setup: json!({ "url": "http://lab.example" })
            .as_object()
            .cloned()
            .unwrap(),
        ..Builtins::default()
    }
}

#[test]
fn the_builtins_carry_the_setup_they_are_given() {
    let outcomes = run_builtin_with(&sh(NEEDS_URL), TIMEOUT, lab_setup());
    for outcome in &outcomes {
        assert!(
            outcome.passed(),
            "{} failed: {:?}",
            outcome.name,
            outcome.failure
        );
    }
    // the capabilities probe carried it too: the declared observer role held,
    // where a refused probe would have defaulted to read+write and sent a preview.
    assert!(!outcomes
        .iter()
        .any(|o| o.name == "protocol/preview-schema-empty"));
}

/// without `--setup` the requests carry an empty one, as before.
#[test]
fn the_default_setup_is_empty() {
    assert!(Builtins::default().setup.is_empty());
    let outcomes = run_builtin(&sh(NEEDS_URL), TIMEOUT);
    let read = find(&outcomes, "protocol/read-empty");
    assert!(message(read).contains("missing url"), "{}", message(read));
}

/// the empty request holds no op, so an entry that names one is a stray.
#[test]
fn an_op_named_for_the_empty_preview_write_fails() {
    let script = r#"req=$(cat)
    case "$req" in
      *'"method":"capabilities"'*) printf '{"ok":true,"result":{"preview_write":true}}' ;;
      *) printf '{"ok":true,"result":[{"message":"restarts it","ops":[{"uid":"11111111-1111-1111-1111-111111111111","type_name":"dcim.site"}]}]}' ;;
    esac"#;
    let outcomes = run_builtin(&sh(script), TIMEOUT);
    let preview = find(&outcomes, "protocol/preview-write-empty");
    assert!(
        message(preview).contains("- dcim.site 11111111-1111-1111-1111-111111111111"),
        "{}",
        message(preview)
    );
}
