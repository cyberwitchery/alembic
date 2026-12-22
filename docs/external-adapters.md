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
unset the adapter inherits alembic's own.

`env:` values are passed to the adapter verbatim. the adapter also inherits
alembic's environment, so secrets don't belong in the config file: export them
(e.g. `MY_BACKEND_TOKEN`) and read them from the adapter's environment.

## protocol

all requests include a `version` field (the current protocol version is `2`) and a
`setup` object: the adapter's `setup:` config block, or `null` when there is none
(`{}` is also accepted).

apart from the `capabilities` probe, whose failures all fall back to the default
role, a response carries only the keys the protocol defines, at every level: an
unknown one is an error naming it, rather than a default standing in for an
answer the adapter never gave. the names inside an object's `fields` stay your own.

### values

an object travels as its type and its fields, and every field value says what it
is, in a read as much as in a write. a value is `null`, or a json object holding
exactly one of these tags:

- `bool`: `true` or `false`
- `int`: a whole number, from -2^63 to 2^64 - 1
- `float`: a number
- `str`: a string. every type written as text travels under it: `string`, `text`,
  `slug`, an enum, a uuid, the date and time types and the address types
- `json`: any json, for a `json` field and for a value its field's type cannot read
- `list`: a list of values, each tagged
- `map`: an object of values by name, each tagged
- `ref`: a reference, as the type of the object it names and that object's id

this is one device as the rust sdk writes it in a read, holding a value of each
kind. `comments` is null, and `last_updated` is a field the schema does not
declare, which the sdk keeps as json:

```json
{
  "type": "dcim.device",
  "key": ["name"],
  "backend_id": 7,
  "fields": {
    "comments": null,
    "context": { "json": { "vrf": "red" } },
    "installed": { "str": "2026-03-01" },
    "labels": { "map": { "row": { "str": "b" } } },
    "last_updated": { "json": "2026-12-01T10:00:00Z" },
    "name": { "str": "fra1-leaf1" },
    "peers": {
      "list": [
        { "ref": { "type": "dcim.device", "id": 8 } },
        { "ref": { "type": "dcim.device", "id": 9 } }
      ]
    },
    "racked": { "bool": true },
    "site": { "ref": { "type": "dcim.site", "id": 1 } },
    "tags": { "list": [{ "str": "edge" }] },
    "units": { "int": 2 },
    "weight": { "float": 9.5 }
  }
}
```

the tag is the value's type, so nothing is read into it from the schema:
`{ "int": 7 }` under a `string` field is a number, not the string `"7"`. a value
holding two tags, or a tag outside this list, is an error. so is a read that
answers a field the schema declares under another tag than its type gives it:
`{ "str": "7" }` under an `int` field is refused, and a value the type cannot
read at all goes under `json`. a `ref` may name any type.

what a ref's `id` holds depends on the direction. a [read](#read) answers with the
id the backend itself holds for the target, and a [write](#write) names the
target's uid. an adapter never derives or returns a uid.

## rust sdk

the `alembic-adapter-sdk` crate ships a small helper module for external
adapters that removes request/response boilerplate and guarantees well-formed
responses.

for your own custom configuration struct to work, the associated type
`Config` must be set to it. note that this struct must be a plain
struct and cannot use `#[serde(flatten)]` (which will make introspection
on its struct fields fail). to turn off checking of the `Config`
struct and use a manual `serde_json::Value` instead, set the trait
const bool `CHECK_SETUP_KEYS` to false in your external adapter
implementation.

note that when checking is enabled, all top level keys will be
automatically checked by the sdk, no extra annotations needed. for
full checking of nested values in the config,
`#[serde(deny_unknown_fields)]` must be set on each struct.

here's an example that can be used as a starting point for a new (checked) external adapter:

```rust
use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::ExternalAdapter;
use alembic_core::Observed;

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
    ) -> anyhow::Result<Vec<Observed>> {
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

for more control, call `run_external_adapter()` directly and build custom
`ExternalResponse` values.

### journaled writes

to resume a partial apply, report `journal` from `capabilities` and override
`write_journaled`. the sdk calls it when the write request has a
[`journal`](#write), and `write` when it has none. the default `write_journaled`
returns `None`, and the sdk then refuses the write without applying anything.

run the ops through `apply_with_requested_journal`, the write loop the built-in
adapters use, with a `Writer`: your backend's create, update, delete, and a
`find` of the object holding a key. the loop keeps the backend id of every uid,
starting from `state`, so an object reaches the writer with each ref as the
backend id of its target. an op whose ref has no id yet waits for the create
that makes it, an update or delete without an id is looked up by key, and the
deletes run after the creates and updates, before the journal is finished. it
takes an optional journal, so `write` can run the same code with `None`. it is
async, and a postgres journal needs a tokio runtime and the sdk's `postgres`
feature:

```rust
impl ExternalAdapter for MyAdapter {
    // setup, read, ...

    fn write(
        &mut self,
        _schema: &alembic_core::Schema,
        ops: &[Op],
        state: &StateData,
    ) -> anyhow::Result<ApplyReport> {
        self.apply(ops, state, None)
    }

    fn write_journaled(
        &mut self,
        _schema: &alembic_core::Schema,
        ops: &[Op],
        state: &StateData,
        journal: &JournalSpec,
    ) -> Option<anyhow::Result<ApplyReport>> {
        Some(self.apply(ops, state, Some(journal)))
    }

    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities { journal: true, ..Default::default() }
    }
}

impl MyAdapter {
    fn apply(
        &mut self,
        ops: &[Op],
        state: &StateData,
        journal: Option<&JournalSpec>,
    ) -> anyhow::Result<ApplyReport> {
        tokio::runtime::Runtime::new()?
            .block_on(apply_with_requested_journal(journal, ops, state, true, self))
    }
}

#[async_trait]
impl Writer for MyAdapter {
    type Error = anyhow::Error;

    async fn create(
        &mut self,
        type_name: &TypeName,
        fields: &Fields<BackendId>,
    ) -> anyhow::Result<Created<anyhow::Error>> {
        // your backend's create
        match self.backend.create(type_name, fields).await {
            Ok(id) => Ok(Created::New(id)),
            Err(err) if err.is_conflict() => Ok(Created::Conflict(err.into())),
            Err(err) => Err(err.into()),
        }
    }

    async fn update(
        &mut self,
        type_name: &TypeName,
        id: &BackendId,
        fields: &Fields<BackendId>,
    ) -> anyhow::Result<()> {
        Ok(self.backend.update(type_name, id, fields).await?)
    }

    async fn delete(&mut self, type_name: &TypeName, id: &BackendId) -> anyhow::Result<()> {
        Ok(self.backend.delete(type_name, id).await?)
    }

    async fn find(
        &mut self,
        type_name: &TypeName,
        key: &Key<BackendId>,
    ) -> anyhow::Result<Option<BackendId>> {
        Ok(self.backend.find(type_name, key).await?)
    }
}
```

a create the backend refuses because an object already holds the key answers
`Created::Conflict` with the backend's error. the loop then asks `find` for that
object and binds the create to it, reported as `adopted`, or fails with the
backend's error when there is none. the `true` above allows that binding;
alembic checks the report of an external adapter after its write, and refuses
one with an adopted create when the plan was made with `--no-adopt`.

a writer whose backend takes several objects in one request raises `batch_size`
and implements `create_batch`, `update_batch` and `delete_batch`. `Writer::Error`
can be a type of your own that converts from `RetryApplyError` and `WriteError`
and implements `AsRef<dyn Error + Send + Sync>`.

the layer below is `apply_non_delete_with_requested_journal`, the retry loop on
its own, with a `RetryApplyDriver` that applies one create or update as the plan
holds it. it journals and retries, and leaves the backend ids, the refs and the
deletes to the adapter: run the deletes after it, and `finish` the journal it
returns once they are through.

### reads in uid space

ops name objects by uid, while a read names them by backend id. an adapter that
writes its backend whole, such as one file, has to lay the ops over what it read,
and `alembic_adapter_sdk::lift` brings that read into uid space by the rule `plan`
uses:

```rust
let current = lift(&observed, &state.by_backend_id())?.nodes;
```

### errors

`type Error` is whatever the adapter's methods fail with, and any `Display` type
works. a failed call becomes a response with `"ok": false` and the error's text,
formatted with `{:#}`, as `error`; nothing else about the error reaches alembic.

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

### read

request:

```json
{
  "version": 2,
  "setup": {},
  "method": "read",
  "schema": {
    "types": {
      "dcim.device": {
        "key": ["name"],
        "fields": {
          "name": { "type": "string", "required": false, "nullable": false },
          "site": {
            "type": { "type": "ref", "target": "dcim.site" },
            "required": false,
            "nullable": false
          }
        }
      },
      "dcim.site": {
        "key": ["slug"],
        "fields": {
          "name": { "type": "string", "required": false, "nullable": false },
          "slug": { "type": "slug", "required": false, "nullable": false }
        }
      }
    }
  },
  "types": ["dcim.device", "dcim.site"],
  "state": { "mappings": {} }
}
```

response:

```json
{
  "ok": true,
  "result": [
    {
      "type": "dcim.site",
      "backend_id": 1,
      "fields": { "name": { "str": "FRA1" }, "slug": { "str": "fra1" } }
    },
    {
      "type": "dcim.device",
      "backend_id": 7,
      "fields": {
        "name": { "str": "fra1-leaf1" },
        "site": { "ref": { "type": "dcim.site", "id": 1 } }
      }
    }
  ]
}
```

an object answers with its `type`, its `fields` and, when the backend has one, its
`backend_id`. `fields` holds every field of the object, the key fields among
them, each as a [tagged value](#values). two objects of one type under one
`backend_id` are refused.

a ref names its target by the id the backend holds for it, as the device's `site`
does above. alembic resolves it to a uid: the one `state` binds that id to, or
else the one the target derives from its key in the same read. the adapter
resolves nothing and the order of the objects does not matter, so
`crates/alembic-cli/examples/ref_chain_adapter.rs` returns a chain of refs child
first.

a ref whose target has no uid, because state does not bind its id and the read
did not return it, is taken as data outside a key: `plan` goes on, and `import`
refuses it, since the inventory it would write does not validate. inside a key
it leaves the object without an identity, and `plan` refuses the read, naming
the field. so a read returns the target of every key ref it answers with.

alembic keys each object from the schema it sent, by the names under the type's
`key`, and every one of them must be in `fields`. an object may repeat those
names under a `key` of its own, as the rust sdk does, but one that names other
fields is refused (`the read returned dcim.site keyed on name, which the schema
keys on slug`). an object of a type the schema does not declare has no key but
the one it names, so it carries `key` or the read is refused.

a field the schema does not declare may come back too. `plan` diffs declared
fields only, and `import` drops the rest with a warning.

`state` holds the bindings alembic has made, by type, each uid to its backend id.

with the rust sdk, `Observed::read` builds an object from the backend's own json
for it (`row` below, an `alembic_core::JsonMap`), typing each field as the schema
declares it and reading a ref from the id, or the nested object with an `id`,
that the backend holds there:

```rust
let type_schema = &schema.types["dcim.device"];
let ty = Type::of("dcim.device", type_schema);
objects.push(Observed::read(&ty, type_schema, Some(BackendId::Int(7)), &row));
```

### write

request:

```json
{
  "version": 2,
  "setup": {},
  "method": "write",
  "schema": { "types": { /* alembic schema */ } },
  "ops": [
    {
      "op": "create",
      "uid": "33333333-3333-3333-3333-333333333333",
      "type_name": "dcim.device",
      "desired": {
        "uid": "33333333-3333-3333-3333-333333333333",
        "type": "dcim.device",
        "key": ["name"],
        "required": [],
        "fields": {
          "name": { "str": "fra1-leaf2" },
          "site": {
            "ref": { "type": "dcim.site", "id": "11111111-1111-1111-1111-111111111111" }
          }
        }
      }
    }
  ],
  "state": {
    "mappings": {
      "dcim.device": { "22222222-2222-2222-2222-222222222222": 7 },
      "dcim.site": { "11111111-1111-1111-1111-111111111111": 1 }
    }
  }
}
```

response:

```json
{
  "ok": true,
  "result": {
    "applied": [
      {
        "uid": "33333333-3333-3333-3333-333333333333",
        "type_name": "dcim.device",
        "backend_id": 100
      }
    ],
    "provision": { "created_fields": [], "created_tags": [] }
  }
}
```

each op is a plan op, in the shapes `docs/plan.md` gives for create, update and
delete; `fixtures/external_protocol/` has a write of each. `desired` is the whole
object: its `uid`, its `type`, the names of its key fields under `key` and of
the fields its type marks required under `required`, and every field under
`fields` as a [tagged value](#values). an update carries the
whole `desired` object beside its `changes`, each a field with the values it
goes `from` and `to`, and a delete its `key`, the key fields with their values,
and the `refs` that must outlive it.

a ref in an op names its target's uid. `state` maps it to the backend id, as it
does the site above, unless a create earlier in the same `ops` made the target,
in which case it is the id the backend gave that create.

an update without a `backend_id` targets an object a create earlier in the same
`ops` made: the plan breaks a reference cycle that way (`docs/engine.md`, apply
ordering), so resolve its id the way a later create resolves a ref to it.

the result holds `applied`, one entry per op applied, with its backend id where
there is one (a delete may leave it out); `resumed` and `previously_applied_count`
for a journaled write; and `provision`, both below. every key is optional, so a
write that applied nothing answers `{}`. apply sends the method on every run, including a converged one whose
plan carries no ops.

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

request:

```json
{
  "version": 2,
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

every key of the report is optional and defaults to an empty list, so an adapter
that only ever creates can send the `created_*` keys alone. each of them is
counted back to the operator on a provisioning run (`provision: 1 object types
created, 1 object fields deleted`), and the `updated_*`, `deprecated_*` and
`deleted_*` entries are named under that line, one per entry, since they write to
backend state the run did not create. the `deleted_*` lists are also read by the
host: see the gate under `preview_schema`. `created_tags` may also be answered from
`write` instead, when the tags come from the ops rather than the schema.

answer the method even when you provision nothing, with an empty report, unless
you declare the `observer` role: apply propagates the error otherwise, and leaving
it to the unknown-method branch fails the built-in `protocol/ensure-schema-empty`
check.

### preview_schema

the host calls this at plan time to show what `ensure_schema` would provision,
without writing anything. return the same `ProvisionReport` shape `ensure_schema`
would (an empty report when there is nothing to provision), or a `null` result if
the adapter cannot preview, which plain `plan` reports as `schema preview:
unavailable for this backend` and the provisioning paths refuse outright. answer it
either way, unless you declare the `observer` role: leaving it to the unknown-method
branch fails the built-in `protocol/preview-schema-empty` check.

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
fall through: an adapter that provisions anything must answer a report, and an
operator who wants the run without one passes `--allow-delete`. the rust sdk's default
answers the empty report; check what your sdk's default answers, since one that
answers `null` refuses every provisioning run.

request:

```json
{
  "version": 2,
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
then sends it the [`journal`](#write) with each write. an adapter that cannot resume
leaves the key out, as the rust sdk does: a host that does not know the key rejects
the whole answer and treats the adapter as `adapter`.

an adapter that does not answer capabilities (the unknown-method error, or any
other probe failure) defaults to `adapter` without a journal, so existing adapters
keep working unchanged. the rust sdk answers it automatically: the trait's default
reports `adapter`, and an adapter that implements one side overrides it in one method:

```rust
fn capabilities(&mut self) -> ExternalCapabilities {
    ExternalCapabilities { role: ExternalRole::Emitter, ..Default::default() }
}
```

request:

```json
{
  "version": 2,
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
  apply, so a `date` answers as an rfc3339 date under `str`, not whatever the
  backend stores, and a ref names the id the backend holds for its target,
  never a uid.
- objects of types the request's schema does not declare are a tolerated
  superset: an adapter may answer with more than was asked, and the engine
  ignores what it did not ask for. each names its own `key`.

the conformance runner enforces the read half on every `--cases` read, so an
adapter learns before its first user does.

## conformance testing

`alembic-adapter-test` is a standalone runner that checks an adapter executable
against this protocol. it ships alongside alembic, so adapter authors do not need
a rust toolchain. point it at the adapter, whose arguments follow `--`:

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
does not pass. provisioning follows the declared role, since only an emitting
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
from the envelope beside `result` down to inside `applied` and `provision`. the
names inside `fields` are yours and are not checked. the host rejects the same keys but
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

to exercise `read`, `write`, and `ensure_schema` with requests of your own,
pass `--cases` a file or directory of cases. a case is a complete request and
an expectation:

```json
{
  "name": "read empty inventory",
  "request": {
    "version": 2,
    "setup": {},
    "method": "read",
    "schema": { "types": {} },
    "types": [],
    "state": { "mappings": {} }
  },
  "expect": { "ok": true, "result": [] }
}
```

`expect` takes `ok` plus `result` or `error`, both optional. `result` omitted, the
runner only checks the payload shape; present, it compares the returned json
structurally. a read case's result is additionally held to what `plan` takes, by
the steps `plan` runs on every read: two objects of one type with one backend id,
a `key` that contradicts the schema's, an object without one of its key fields
or, for a type the schema does not declare, without a `key`, and an object keyed
on a ref whose target the read did not return each fail the case with the error
`plan` would stop on.
each object is also held to the request's schema on its own: one that leaves out
a required field, or that holds a value outside the value-space contract above,
fails. both apply even when `expect.result` is omitted. what `plan` treats as
data passes: objects sharing a key, a ref outside a key to an object the read
did not return or to one of another type, fields the schema does not declare,
and objects of types it does not declare. `error`
pins the exact message an `ok: false` case must come back with.
a key that is none of those three is a parse error naming it, and so is a
stray key beside `name`/`request`/`expect`: `result` and `error` are the assertions, so
a typo in one would drop it and report the case as passing. the runner exits `0` when
every check passes, `1` when a check fails, and `2` on a usage or fixtures error,
including a `--cases` directory with no `.json` files directly in it, or one whose
subdirectories hold cases it would not load, so it drops straight into ci:

```console
alembic-adapter-test --cases tests/alembic -- ./alembic-adapter-mybackend
```

```yaml
- run: alembic-adapter-test --cases tests/alembic -- ./alembic-adapter-mybackend
```

a worked python adapter and its cases live in
`crates/alembic-adapter-test/examples/`. the canonical request/response pairs in
`fixtures/external_protocol/` document the same protocol as plain json for sdks
in other languages.
