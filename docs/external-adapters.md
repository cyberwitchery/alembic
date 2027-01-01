# external adapters

alembic can delegate adapter operations to an external process. this is useful when you
want to integrate a backend without linking it into the main binary. the adapter is a
standalone executable that reads a single json request from stdin and writes a single
json response to stdout.

## config

```yaml
backend: external
command: ./bin/alembic-adapter-mybackend
args: ["--verbose"]
working_dir: ./adapters/mybackend
env:
  MY_BACKEND_URL: https://backend.example.com
timeout_seconds: 60
setup:
  my_backend_variable_x: 37.0
```

`working_dir:` sets the directory the adapter process runs in (its cwd); when
unset the adapter inherits alembic's own. on linux a relative `command:` is looked
up from it; elsewhere that depends on the platform, so give an absolute path.

`env:` values are passed to the adapter verbatim. the adapter also inherits
alembic's environment, so secrets don't belong in the config file: export them
(e.g. `MY_BACKEND_TOKEN`) and read them from the adapter's environment.

`timeout_seconds:` (default `120`) bounds each request, a whole `write` included.
the adapter is killed at the deadline.

set `instance:` as well: without it the state file follows a fingerprint of this
config, so editing `args:` or `setup:` starts from empty state (`docs/state.md`).

stdout carries the response and nothing else. log to stderr, which alembic passes on
to the operator.

## protocol

all requests include a `version` field (the current protocol version is `1`) and a
`setup` object: the adapter's `setup:` config block, or `null` when there is none.
the conformance runner sends `{}` for none, so handle both.

apart from the `capabilities` probe, whose failures all fall back to the default
role, a response carries only the keys the protocol defines, at every level: an
unknown one is an error naming it, rather than a default standing in for an
answer the adapter never gave. the `key` and `attrs` maps you fill stay your own.

### read

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "read",
  "schema": { "types": { /* alembic schema */ } },
  "types": ["dcim.site", "dcim.device"],
  "state": { "mappings": { "dcim.site": { /* uid -> backend id */ } } }
}
```

response:

```json
{
  "ok": true,
  "result": [
    {
      "type_name": "dcim.site",
      "key": { "name": "site-a" },
      "attrs": { "name": "Site A" },
      "backend_id": "site-1"
    }
  ]
}
```

`attrs` and `backend_id` are optional, the way `ensure_schema` below states for
its report: a key-only object answers with `type_name` and `key` alone. a backend id
is a string or an unsigned integer. leave it out only when the backend has none: such
an object matches by key alone, is never bound or deleted, and its updates arrive
without one.

a ref-typed field, in `key` as much as in `attrs`, names the target's uid rather
than the backend's own id; `crates/alembic-cli/examples/ref_chain_adapter.rs`
resolves a chain of them against the state the request carries. for a target `state`
does not bind, answer the uid its key derives: a uuid v5 in the namespace
`45931a5f-6c2b-496a-9b6f-8f777d4f3a1c` over `<type>:<key>`, the key as compact json
with sorted fields (`alembic_core::uid_v5` and `key_string`). if `state` binds that uid
to another object that is still there, derive it over `<type>:<key>#<backend id>`
instead, or the two read the same and a child of the one is taken for a child of the
other. `StateMappings::derive_uid` does both, for mappings that
`StateMappings::from_by_type` made from `state`.

### write

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "write",
  "schema": { "types": { /* alembic schema */ } },
  "ops": [ /* plan ops */ ],
  "state": { "mappings": { "dcim.site": { /* uid -> backend id */ } } }
}
```

response:

```json
{
  "ok": true,
  "result": {
    "applied": [
      {
        "uid": "00000000-0000-0000-0000-000000000001",
        "type_name": "dcim.site",
        "backend_id": "site-1"
      }
    ]
  }
}
```

each op is a plan op, in the shapes `docs/plan.md` gives for create, update and
delete; `fixtures/external_protocol/` has a write of each. an update carries the
whole `desired` object, and a delete its `key` and the `refs` that must outlive it.
`desired.attrs` holds only the fields the inventory declares: write those, `null`
clearing one, and leave the object's other fields alone. a re-run sends deletes
again, so an object already gone counts as deleted.

an update without a `backend_id` targets an object a create earlier in the same
`ops` made: the plan breaks a reference cycle that way (`docs/engine.md`, apply
ordering), so resolve its id the way a later create resolves a ref to it. where
`read` answers objects without an id, their updates have none either.

the result holds `applied`, one entry per op applied; `resumed` and
`previously_applied_count` for a journaled write; and `provision`, both below. every
key is optional, so a write that applied nothing answers `{}`. apply sends the method
on every run, including a converged one whose plan carries no ops.

an `applied` entry with a `backend_id` binds the uid to it, and one without unbinds
the uid. so answer the id for every create and update, and leave it out for a delete.
a create that found an object with its key and took that one instead adds
`"adopted": true`: apply reports it, and refuses it under a `--no-adopt` plan
(`docs/identity.md`).

every `applied` and `resumed` entry names an op of the request by its `uid` and
`type_name`. the host refuses a result naming any other, and binds nothing from
it.

the result may also carry a `provision` key, in the same shape `ensure_schema`
returns, for anything the write itself provisioned. this is for what only the ops
reveal: the built-in netbox and nautobot adapters create the tags their objects
reference here, since a schema pass cannot know them. the host merges it with the
`ensure_schema` report, so fill only the categories your write actually created.

the request may also carry a `journal` key, naming where this plan's apply journal
lives so a write that fails partway can resume on any worker (`docs/state.md`). the
host sends it only to an adapter whose [`capabilities`](#capabilities) report
`journal`. it follows the state backend and is absent when the run keeps no journal:

```json
"journal": { "storage": "file", "path": "/work/.alembic/external-1a2b3c4d_journal_5133211470659736648.yaml" }
"journal": { "storage": "postgres", "key": "default/external-1a2b3c4d/external-1a2b3c4d_journal_5133211470659736648", "tls": "disable" }
```

the path is absolute, and its directory may not exist yet. the
postgres key is the `journal_key` of the `alembic_journal` rows. the
connection url is not sent, so the external adapter must read
`ALEMBIC_STATE_POSTGRES_URL` from the environment that it
inherits.

for an adapter to properly support resuming via the journal,
it must report `journal`, own the journal (as a file or db
connection) and perform the following tasks:

- record the creates and updates as they land (deletes are not journaled)
- skip the ops that an earlier run recorded and answer them as
  `resumed` with their count as `previously_applied_count`
- remove the journal once the whole write is through (deletes included)

the rust sdk does all three ([journaled writes](#journaled-writes)). an adapter that
does not report `journal` gets no journal key, and applies every op on every run.

### ensure_schema

`apply --provision` calls this before `write`.

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "ensure_schema",
  "schema": { "types": { /* alembic schema */ } }
}
```

response:

```json
{
  "ok": true,
  "result": {
    "created_fields": ["field1"],
    "updated_fields": [],
    "created_tags": [],
    "created_object_types": ["dcim.site"],
    "created_object_fields": ["dcim.site.name"],
    "updated_object_fields": [],
    "deprecated_object_types": [],
    "deprecated_object_fields": [],
    "deleted_object_types": [],
    "deleted_object_fields": []
  }
}
```

every key of the report is optional and defaults to an empty list, so an adapter that
only ever creates can send the `created_*` keys alone. each of them is counted back to
the operator on a provisioning run
(`provision: 1 object types created, 1 object fields deleted`), and every entry is
named under that line. the `deleted_*` lists are also read by the host: see the gate
under `preview_schema`. `created_tags` may also be answered from `write` instead, when
the tags come from the ops rather than the schema.

answer the method even when you provision nothing, with an empty report, unless you
declare the `observer` role: `apply --provision` fails with the error otherwise, and
leaving it to the unknown-method branch fails the built-in
`protocol/ensure-schema-empty` check.

### preview_schema

the host calls this at plan time to show what `ensure_schema` would provision, without
writing anything, and again on every `apply`. return the same `ProvisionReport` shape
`ensure_schema` would (an empty report when there is nothing to provision), or a
`null` result if the adapter cannot preview, which plain `plan` reports as
`schema preview: unavailable for this backend`. answer it either way, unless you
declare the `observer` role: leaving it to the unknown-method branch fails the
built-in `protocol/preview-schema-empty` check.

`apply` compares the report with the one in the plan and refuses what the plan did not
list, with exit `65` (`docs/cli.md`, apply), so name a change the same way on every call,
also when an earlier `ensure_schema` made only some of the changes.

a plain `apply` refuses what the plan did list as well (`plan needs schema provisioning;
re-run with --provision:`), and it refuses when the report is `null` and when the call
fails. so list only what is still missing: an adapter that always lists its types can
only be applied to with `--provision`.

this report is also the destructive-provisioning gate. before `apply --provision`
calls `ensure_schema`, the host previews and refuses the run with
`provisioning would delete schema; re-run with --allow-delete:` followed by a bullet
per entry, when `deleted_object_types` or `deleted_object_fields` is non-empty. schema
deletes cascade to their objects on the backend, so an adapter that drops a type
without listing it here takes the objects with it and never prompts. list what you
would delete, even if the same call also creates: what you list is what the
operator is shown.

a `null` result refuses the run rather than skipping the gate: `apply --provision`
stops with `this backend cannot preview schema`, since a delete nobody can see
is the case the gate is for. so `null` is a capability statement, not a default to
fall through: an adapter that provisions anything must answer a report, one that
provisions nothing answers the empty one, and past a `null` only `apply --provision
--allow-delete` runs. the rust sdk's default answers the empty report; check what your
sdk's default answers.

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "preview_schema",
  "schema": { "types": { /* alembic schema */ } }
}
```

response (a report, or `"result": null` when preview is unsupported). this one
would provision one new type and drop one field, so it trips the gate unless the
operator passed `--allow-delete`, and it omits the keys that are empty:

```json
{
  "ok": true,
  "result": {
    "created_object_types": ["dcim.site"],
    "deleted_object_fields": ["dcim.rack.legacy_id"]
  }
}
```

### preview_write

the host calls this at plan time to ask what applying the plan does beyond its ops,
and `plan` prints the answer below them. an adapter that restarts a service to change
one field, or redeploys all it manages, says so here, since the op counts alone would
hide it. it writes nothing.

only an adapter that reports `"preview_write": true` in its
[`capabilities`](#capabilities) is asked. the request is the one of [`write`](#write)
without the `journal`, its ops in the order the apply sends them. a plan without ops
asks too, because its apply sends a `write` as well.

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "preview_write",
  "schema": { "types": { /* alembic schema */ } },
  "ops": [ /* plan ops */ ],
  "state": { "mappings": { "dcim.device": { /* uid -> backend id */ } } }
}
```

response:

```json
{
  "ok": true,
  "result": [
    {
      "message": "restarts every service on the backend",
      "ops": [
        { "uid": "00000000-0000-0000-0000-000000000001", "type_name": "dcim.device" }
      ]
    }
  ]
}
```

the result is a list, empty when there is nothing to say. it holds one entry per thing
that happens, not one per op: a restart happens once, so it is one entry naming every
op that needs it. leave `ops` out of an entry that follows from applying at all.

the host refuses an entry with an empty `message`, or one naming an op the request does
not hold. an error fails the plan, since nothing asks again before the apply: answer
one only when you cannot tell what an apply would do.

### capabilities

the host calls this once when it constructs the backend, to learn which side of
the adapter contract the adapter implements. the result carries a `role`:

- `observer`: read-only. the host calls `read` but never `write` or either
  provisioning method; `apply` rejects the backend up front.
- `emitter`: write-only. the host calls `write` but never `read`; plain `plan`
  plans every declared object as a create against an empty observation, while
  `import` and `plan --report` reject the backend up front instead of
  observing nothing. the role governs read vs write only: provisioning is a
  write, so `ensure_schema` and `preview_schema` are still called. the rust sdk
  answers a `read` for an emitter with a write-only error without calling the
  trait's `read`, so an emitter leaves it out. the default panics, so an adapter
  in any other role that leaves `read` out fails on its first read.
- `adapter`: read+write; the host may call every method. `apply` calls `read`
  before `write` too, for the plan's types, to check the backend still holds what
  the plan was diffed against (`docs/cli.md`, apply), unless run with
  `--no-stale-check`.

an adapter that can resume a partial apply also sets `"journal": true`, and the host
then sends it the [`journal`](#write) with each write. one that answers
[`preview_write`](#preview_write) sets `"preview_write": true`, and the host then asks
it at plan time. leave out a key that does not apply, as the rust sdk does: a host that
does not know one rejects the whole answer and treats the adapter as `adapter` without
a journal. so an emitter that reports `preview_write` is asked to `read` by alembic
0.14 and older, and `plan` fails there.

an adapter that does not answer capabilities (the unknown-method error, or any
other probe failure) defaults to `adapter` with neither key, so existing adapters
keep working unchanged. the rust sdk answers it automatically: the trait's default
reports `adapter`, and an adapter that implements one side overrides it in one method.
the sdk runs `setup` first, and a `setup` that fails there fails the probe, so do not
connect to the backend in it:

```rust
fn capabilities(&mut self) -> ExternalCapabilities {
    ExternalCapabilities { role: ExternalRole::Emitter, ..Default::default() }
}
```

request:

```json
{
  "version": 1,
  "setup": {},
  "method": "capabilities"
}
```

response:

```json
{
  "ok": true,
  "result": { "role": "adapter" }
}
```

### errors

when the adapter fails, respond with `ok: false` and still exit `0`. a non-zero
exit is treated as a hard failure and the response on stdout is ignored, so signal
failure through the envelope, not the exit code:

```json
{
  "ok": false,
  "error": "explain what went wrong"
}
```

## rust sdk

the `alembic-adapter-sdk` crate ships a small helper module for external
adapters that removes request/response boilerplate and guarantees well-formed
responses.

for your own custom configuration struct to work, the associated type `Config` must be
set to it. note that this struct must be a plain struct and cannot use
`#[serde(flatten)]` (which will make introspection on its struct fields fail). to turn
off checking of the `Config` struct and use a manual `serde_json::Value` instead, set
the trait const bool `CHECK_SETUP_KEYS` to false in your external adapter
implementation.

note that when checking is enabled, all top level keys will be automatically checked
by the sdk, no extra annotations needed. for full checking of nested values in the
config, `#[serde(deny_unknown_fields)]` must be set on each struct.

here's an example that can be used as a starting point for a new (checked) external
adapter:

```rust
use alembic_adapter_sdk::{ExternalAdapter, ExternalObject};
use alembic_adapter_sdk::alembic_external_main;

struct MyAdapter;

#[derive(serde::Deserialize)]
struct MyConfig {
    #[serde(default)]
    my_backend_variable_x: f64,
}

impl ExternalAdapter for MyAdapter {
    type Error = anyhow::Error;
    type Config = MyConfig;

    fn setup(&mut self, _configuration: MyConfig) -> anyhow::Result<()> {
        Ok(())
    }

    fn read(
        &mut self,
        schema: &alembic_core::Schema,
        types: &[alembic_core::TypeName],
        state: &alembic_adapter_sdk::StateData,
    ) -> anyhow::Result<Vec<ExternalObject>> {
        let _ = (schema, types, state);
        Ok(Vec::new())
    }

    fn write(
        &mut self,
        _schema: &alembic_core::Schema,
        _ops: &[alembic_adapter_sdk::Op],
        _state: &alembic_adapter_sdk::StateData,
    ) -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        Ok(alembic_adapter_sdk::ApplyReport::default())
    }
}

alembic_external_main!(MyAdapter);
```

it needs `alembic-core`, `serde` (with `derive`) and `anyhow` beside the sdk. to use
streams other than stdin and stdout, call `external::run_external_adapter(adapter,
(reader, writer))` instead of the macro.

### journaled writes

to resume a partial apply, report `journal` from `capabilities` and override
`write_journaled`. the sdk calls it when the write request has a
[`journal`](#write), and `write` when it has none. the default `write_journaled`
returns `None`, and the sdk then refuses the write without applying anything.

run the ops through `apply_non_delete_with_requested_journal`, the retry loop the
built-in adapters use, with a `RetryApplyDriver` that applies one op. it takes an
optional journal, so `write` can run the same code with `None`. it is async, and a
postgres journal needs a tokio runtime and the sdk's `postgres` feature. a driver
that resolves refs overrides `resume` too, to learn the ids of the ops an earlier run
applied, and has `is_retryable` accept `is_missing_ref_error`:

```rust
use alembic_adapter_sdk::apply_retry::apply_non_delete_with_requested_journal;
use alembic_adapter_sdk::journal::JournalSpec;
use alembic_adapter_sdk::{
    AppliedOp, ApplyReport, ExternalAdapter, ExternalCapabilities, Op, StateData,
};

impl ExternalAdapter for MyAdapter {
    // setup, read, ...

    fn write(
        &mut self,
        _schema: &alembic_core::Schema,
        ops: &[Op],
        _state: &StateData,
    ) -> anyhow::Result<ApplyReport> {
        self.apply(ops, None)
    }

    fn write_journaled(
        &mut self,
        _schema: &alembic_core::Schema,
        ops: &[Op],
        _state: &StateData,
        journal: &JournalSpec,
    ) -> Option<anyhow::Result<ApplyReport>> {
        Some(self.apply(ops, Some(journal)))
    }

    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities { journal: true, ..Default::default() }
    }
}

impl MyAdapter {
    fn apply(&mut self, ops: &[Op], journal: Option<&JournalSpec>) -> anyhow::Result<ApplyReport> {
        let (creates_updates, deletes): (Vec<Op>, Vec<Op>) = ops
            .iter()
            .cloned()
            .partition(|op| !matches!(op, Op::Delete { .. }));
        tokio::runtime::Runtime::new()?.block_on(async {
            let (result, previously_applied_count, journal) =
                apply_non_delete_with_requested_journal(journal, &creates_updates, &mut self.driver)
                    .await?;
            // refs that never resolved: failing here keeps the journal for a re-run
            if !result.pending.is_empty() {
                anyhow::bail!("unresolved references in {} ops", result.pending.len());
            }
            let mut applied = result.applied;
            // deletes are not journaled: apply them after, and before `finish`
            for op in &deletes {
                self.delete(op)?; // your backend's delete
                applied.push(AppliedOp {
                    uid: op.uid(),
                    type_name: op.type_name().clone(),
                    backend_id: None,
                    adopted: false,
                });
            }
            journal.finish().await?;
            Ok(ApplyReport {
                applied,
                resumed: result.resumed,
                previously_applied_count,
                ..ApplyReport::default()
            })
        })
    }
}
```

### error type

`type Error` is whatever the adapter's methods fail with, and any `Display` type
works. a failed call becomes a response with `"ok": false` and the error's text,
formatted with `{:#}`, as `error`, behind `invalid setup: ` when `setup` failed;
nothing else about the error reaches alembic.

- `anyhow::Error` renders its whole context chain
  (`reading inventory: connecting to backend: connection refused`)
- an enum of your own, e.g. with `thiserror`, suits an adapter that matches on
  its failures before returning them
- `String` is enough for a small adapter:

```rust
impl ExternalAdapter for MyAdapter {
    type Error = String;
    type Config = MyConfig;

    fn setup(&mut self, configuration: MyConfig) -> Result<(), String> {
        if configuration.my_backend_variable_x < 0.0 {
            return Err("`x` can't be negative".into());
        }
        Ok(())
    }

    // read, write, ...
}
```

## value-space contract

the protocol above is the shape of the conversation; this is the contract on the
values in it. alembic's own validation is the authority in both directions, and
the backend never contradicts it:

- a value alembic accepted must be writable. constraints an adapter provisions
  from a declared schema are at most as strict as alembic's own checks: a
  provisioned regex is at least as wide as the format it mirrors (`format_regex`
  in core), an extra enum choice on the backend is inert while a missing one is
  fatal, and `required` only ever tightens toward the declaration. core
  validation is the gate; the backend's is a mirror that must never reject what
  core passed.
- a value a read answers must land back in alembic's value space. a field the
  request's schema declares validates under the same rules `plan` and `import`
  apply, so a `date` answers as an rfc3339 date, not whatever the backend
  stores, and a ref names the target's uid, never a backend id (`plan` refuses
  an observation that violates this).
- objects of types the request's schema does not declare are a tolerated
  superset: an adapter may answer with more than was asked, and the engine
  ignores what it did not ask for.

the conformance runner enforces the read half on every `--cases` read, so an
adapter learns before its first user does.

## conformance testing

`alembic-adapter-test` is a standalone runner that checks an adapter executable
against this protocol. each release attaches it as an archive of its own,
`alembic-adapter-test-v<version>-<target>.tar.gz`, so adapter authors do not need a
rust toolchain. point it at the adapter, whose arguments follow `--`:

```console
alembic-adapter-test -- ./alembic-adapter-mybackend --verbose
```

the built-in checks need no fixtures. they confirm the backend-independent
behaviour: malformed json, an unsupported version, and an unknown method each
produce a structured error; the process exits 0 within the timeout after writing
exactly one json document (surrounding whitespace and multi-line json are fine,
logs on stdout are not); the envelope is consistent; and a valid read of an empty
inventory succeeds with a right-shaped payload, as do an empty write, a schema
preview and an empty provisioning, so an adapter that errors on every request
does not pass. an adapter that reports `preview_write` is sent an empty one too, and
has to answer it with a list. provisioning follows the declared role, since only an emitting
adapter is ever asked for it. the runner probes `capabilities` first: the
liveness checks are the methods the host sends that role, an empty read for an
observer, an empty write for an emitter, both for a full read+write adapter. an
emitter is never sent a read by the host and may answer one with an error. the
version probe rides a method the role implements that writes nothing, an
unsupported-version read for the roles that read and a `preview_schema` for an
emitter: probed with a read an emitter would refuse it for role reasons,
answering the check without ever reading `version`.
the malformed-json and unknown-method probes need no such care, since both are
expected to error whatever the role. answering `capabilities` itself with the
unknown-method error stays conformant and means the default read+write role.

"right-shaped" also means only the keys the protocol defines: a response
carrying an unknown one fails, naming the key and the line and column it sat at,
from the envelope beside `result` down to inside `applied` and `provision`. your
own `key` and `attrs` maps are not checked. the host rejects the same keys but
names only the key, so a failure here is the one that says where to look.

two built-ins write. the empty schema provisioning is a real `ensure_schema`,
which a converging adapter reads as "delete everything you own", and the empty
write is a real `write` at the default output path `setup: {}` selects. an
emitter and a full adapter are sent both, an observer neither. the runner has no
`--allow-delete` gate, so point it at a disposable backend and run it from a
scratch directory.

both are off unless you pass `--write-checks`, and each is reported as `skipped`
rather than dropped, counted apart from the passes. every other check still
runs, the version probe included, so a bare invocation certifies everything but
those two. `--no-provisioning-check`, the old spelling, is the default now, so
it warns and refuses `--write-checks`.

every built-in request carries `setup: {}`. an adapter that cannot answer
without configuration, a server address say, refuses that, and every check it
refuses fails. pass `--setup` a file holding the json object to send as `setup`
instead. the capabilities probe and the must-error checks carry it too, so they
fail for their own reason rather than for the missing configuration. the empty
read and preview still run, so point it at configuration they can answer
without touching anything that matters.

```console
alembic-adapter-test --setup tests/setup.json -- ./alembic-adapter-mybackend
```

every check starts the adapter afresh and gives it `--timeout` seconds, 10 by
default, from spawn to exit, startup included. one still running at the
deadline is killed and the check fails with `did not terminate within the
timeout`, so an adapter slower than that to start (an interpreter, a container)
fails every check. raise it:

```console
alembic-adapter-test --timeout 60 -- ./alembic-adapter-mybackend
```

to exercise `read`, `write`, `ensure_schema` and `preview_write` with requests of your
own, pass `--cases` a file or directory of cases. a case is a complete request and
an expectation:

```json
{
  "name": "read empty inventory",
  "request": {
    "version": 1,
    "setup": {},
    "method": "read",
    "schema": { "types": {} },
    "types": [],
    "state": { "mappings": {} }
  },
  "expect": { "ok": true, "result": [] }
}
```

`expect` takes `ok` plus `result` or `error`, both optional. `result` omitted or
`null`, the runner only checks the payload shape; present, it compares the returned
json structurally. a read case's result is additionally held to what `plan` takes, by
the check `plan` runs on every read: two objects of one type with one backend id, or a
backend id in a ref field, fail the case with the error `plan` would stop on. each
object is also held to the request's schema on its own: one with an empty type or key
fails, and so does one of a declared type whose key does not hold exactly the type's
key fields, that leaves out a required attr, or that holds a value outside the
value-space contract above. both apply even when `expect.result` is omitted. what
`plan` treats as data passes: objects sharing a key, a ref to an object the read did
not return or to one of another type, attrs the schema does not declare, and objects
of types it does not declare. a `preview_write` case fails on an answer `plan` would
refuse: an entry with an empty message, or one naming an op the request does not hold.
`error` pins the exact message an `ok: false` case must
come back with. a key that is none of those three is a parse error naming it, and so
is a stray key beside `name`/`request`/`expect`: `result` and `error` are the
assertions, so a typo in one would drop it and report the case as passing. the runner
exits `0` when every check passes, `1` when a check fails, and `2` on a usage or
fixtures error, including a `--cases` directory with no `.json` files directly in it,
or one whose subdirectories hold cases it would not load, so it drops straight into
ci:

```console
alembic-adapter-test --cases tests/alembic -- ./alembic-adapter-mybackend
```

```yaml
- run: alembic-adapter-test --cases tests/alembic -- ./alembic-adapter-mybackend
```

a worked python adapter and its cases live in `crates/alembic-adapter-test/examples/`.
it keeps no state, so its preview always lists every type and alembic applies to it
only with `--provision`. the canonical request/response pairs in
`fixtures/external_protocol/` document the same protocol as plain json for sdks in
other languages.
