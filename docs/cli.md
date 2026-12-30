# cli

alembic ships a single cli binary with validate, import, map, plan, apply,
skill, completion and version subcommands.

## validate

<!-- ci: no-backend -->
```bash
alembic validate -f examples/inventory.yaml

alembic validate -f examples/inventory.yaml -o validation.json
```

- loads and validates an inventory file (plus includes)
- exits `65` on validation errors (see [exit codes](#exit-codes))
- `-o`/`--output` writes the same errors as json (yaml for a `.yaml`/`.yml`
  path), the machine-readable half of what the run prints. it is optional: the
  human report goes to stderr either way, unchanged, and the exit code is
  unchanged

the file is written on both outcomes: a run that validates leaves an empty
`errors` list rather than no file, so a ci gate can tell "nothing to report"
from "the command never got that far". the path goes through the same write
probe as `plan` and `apply`, before the inventory is read, so an `-o` naming a
directory, one whose parent cannot be created, or one that exists and rejects
writes, fails before there is a verdict rather than in place of one, and a run
that delivers no report leaves no directory for it behind. `ok` prints after the
file is written, so it means the whole command succeeded. the json shape:

```json
{
  "errors": [
    {
      "error": {
        "kind": "extra_attr_field",
        "detail": { "type_name": "dcim.site", "field": "bogus" }
      },
      "source": { "file": "/srv/intent/inventory.yaml", "line": 13, "column": null }
    }
  ]
}
```

every error carries its variant as `kind` and that variant's named fields as
`detail`, so a consumer switches on the kind instead of matching the rendered
message, and `source` carries the `file`/`line`/`column` the printed report
resolves. `source` is `null` when the error cannot be resolved to an object,
which happens two ways: `missing_type` and `missing_key` carry no type, key or
field to resolve through, so they are `null` in every run (an object whose
`type:` or `key:` is left empty produces one), and a schema-level error
resolves through an object of the type it is about, so it is `null` when the
inventory declares no objects for that type. a consumer treats `source` as
nullable for every kind rather than for a known set. the loader canonicalizes,
so `file` is the absolute path of the file the object was read from, not the
path as written. `column` is always `null` today; the field is in the shape
because the location type carries it. the report is aggregated: validation
collects every error rather than stopping at the first, so one run is one
complete document.

## backend config

backend adapters are configured via a yaml file passed with `--backend-config`.

unknown keys are rejected: a typo'd option is a parse error naming the field,
not a silently ignored key that leaves the default in place.

every backend config but django's and peeringdb's also takes an optional
`instance:`, a stable name for the backend instance the state file answers to
(see `docs/state.md`); without it
the identity derives from the config (the normalized url, the output
directory, or a config fingerprint for external adapters).

netbox:

```yaml
backend: netbox
url: https://netbox.example.com
token: nbt_xxx_replace_me
```

infrahub with schema provisioning:

```yaml
backend: infrahub
url: https://infrahub.example.com
token: infrahub_xxx_replace_me
schema:
  mode: infrahubctl
  schema_path: ./schema/alembic.generated.yaml
  infrahubctl_path: ./scripts/infrahubctl_docker.sh
```

generic:

```yaml
backend: generic
config_path: examples/generic.yaml
```

external process adapter:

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

`env:` values are passed to the adapter verbatim; the adapter also inherits
alembic's environment, so export secrets (e.g. `MY_BACKEND_TOKEN`) instead of
putting them in the config file.

if you don't want a config file, you can pass `--backend <name>` and
supply credentials via environment variables.

## plugins

as a convenience, external adapter configs can be kept in a common
directory (default: `plugins` in the working directory, see
`docs/configuration.md` for how to change that). passing the filename of
such a config as the `--backend` uses that backend config automatically.

for example, with a backend config for a custom external adapter in
`./plugins/my_adapter.yaml`:

```bash
$ alembic apply --backend my_adapter -p plan.json
```

plugins should not be sharing names with the built-in adapters, doing so
will result in a runtime warning when using it.

## plan

```bash
alembic plan -f examples/inventory.yaml -o plan.json \
  --backend-config examples/backend-netbox.yaml

NETBOX_URL=https://netbox.example.com NETBOX_TOKEN=$NETBOX_TOKEN \
  alembic plan --backend netbox -f examples/inventory.yaml -o plan.json
```

- creates a deterministic plan
- against a write-only (emitter) backend such as `django`, which cannot report existing state, plain `plan` produces an all-creates plan against an empty observation, while `--report` is rejected up front (see below)
- writes the plan to the `-o`/`--output` path, as yaml when it ends in `.yaml` or `.yml` and as json otherwise (required only for this default write path), and prints a human-readable per-op summary of that plan (create/update/delete, with per-field `from -> to` for updates; long categories are truncated) so you can read what apply would do before applying
- honors `--allow-delete` if you want delete ops; delete candidates are the observed objects the inventory asserts completeness over — bounded by its `scope:` block when one is declared (`docs/inventory.md`), the whole backend per declared type otherwise
- says first, on stderr, which state it loaded: `state: <path or row key> for <backend>, N bindings`, or `state: none at <path> for <backend>, 0 bindings` when nothing was saved there yet. the plan's `summary.state` records the same, as loaded before any adoption (`storage`, `location`, `present`, `backend`, `bindings_loaded`); postgres state names the row key, never the url
- prints how declared objects matched, under the operation counts: `matching: 12 by state, 3 by key (3 adopted), 2 to create`, also in `summary.matching` (`by_state`, `by_key`, `adopted`, `to_create`). `adopted` is the part of `by_key` the run bound by key; an object the backend reports without an id matches by key and leaves nothing to bind. a write-only backend matches nothing and omits `matching`
- ends that summary with a `consequences:` block when the backend says that applying does more than the ops, such as restarting a service or migrating a database: one entry per thing that happens, above the objects whose ops cause it, also in `summary.consequences`. `django` says it (`docs/django.md`), and so can an external adapter (`docs/external-adapters.md`, preview_write); the other built-in backends say nothing. one that cannot tell fails the plan, since nothing asks again before the apply
- reports what bootstrapping wrote into identity memory, on stderr like the schema preview so `--dry-run`'s stdout stays raw json: `adopted N existing object(s) by key` names each backend object the run bound to a declared uid, and `superseded:` names any binding an adoption displaced. adoption persists with the plan's state save, so it is never silent; `--no-adopt` disables key adoption (state-known objects still match, everything else plans as a create), and the plan records it, so its apply fails a create that conflicts with a same-key object instead of binding it (`docs/identity.md`). it conflicts with `--allow-delete` at parse time: refusing to identify a backend object by key is refusing to know enough to replace it, and their combination would plan the unidentified twin of every declared object as a delete beside its create
- a uid planned as one create and one delete under two types renders as a `retype`: one logical object re-materialized (see `docs/identity.md`), created under the new type before the old one is deleted
- plan never writes schema. it asks the backend for a read-only schema preview (what `apply --provision` would create/delete, writing nothing) and prints it to stderr as `schema preview: ...`; the machine-readable copy rides in the plan's `schema_preview`, and under `--report` (which writes no plan) in the drift report's. backends that cannot preview report `schema preview: unavailable for this backend`, and a preview that fails is reported as `schema preview failed: ...` while the plan goes on. a preview that finds a schema the backend will reject (a netbox custom object field name outside `[A-Za-z0-9_]`) fails the plan instead, since apply would refuse it
- `--dry-run` prints the raw plan json instead of writing it; it writes no file, so `-o`/`--output` is rejected with it at parse time rather than accepted and ignored
- `--report` prints a read-only drift report and exits without writing a plan file or saving state; `-o`/`--output` writes that report as json, or yaml for a `.yaml`/`.yml` path (optional: without it the report is the printed summary only). it exits `2` when the report finds drift and `0` when it finds none; an error exits with one of the other [exit codes](#exit-codes)
- saving nothing, `--report` and `--dry-run` take the state lock shared (see [state](state.md)), so two of them can run at once in the same directory
- `--report` and `--dry-run` are mutually exclusive (both exit without applying); passing both is rejected at parse time
- accepts any type string and arbitrary attrs (schema validation is required)

### drift report

```bash
NETBOX_URL=https://netbox.example.com NETBOX_TOKEN=$NETBOX_TOKEN \
  alembic plan --backend netbox -f examples/inventory.yaml --report

NETBOX_URL=https://netbox.example.com NETBOX_TOKEN=$NETBOX_TOKEN \
  alembic plan --backend netbox -f examples/inventory.yaml --report -o drift.json
```

`--report` surfaces the same desired-vs-observed diff that `plan` computes, as a
standalone human-readable summary grouped into three categories:

- **changed**: declared and present on the backend, but one or more fields diverge (lists the per-field `from -> to`)
- **missing**: declared in intent but absent from the backend
- **extra**: present on the backend but not declared in intent, within what the inventory asserts completeness over (its `scope:` when declared, every declared type otherwise; `docs/inventory.md`)

the json report also carries the plan's `state` and `matching`, and its `consequences`
with each op named by `type_name` and `key`, which the printed report ends with as
`plan` does; none is a drift category, and none changes the exit code.

it is one-way by construction: it only ever describes how observed state diverges
from intent and never writes observed state back into the inventory or state
store.

every category is an assertion about observed backend state, so `--report`
requires a backend that can observe, and refuses a write-only (emitter) one in
the terms `import` refuses it (`backend is write-only; it cannot observe
state`), before any backend read or write. an `-o` that
cannot be written is still reported first, since that check runs for every
command before any backend is built. such a backend is planned against an empty
observation, so the report would otherwise list every declared object as
`missing` from a backend nothing had read, say the same thing forever however
much had already been emitted, and never populate `extra`. plain `plan` is
unaffected: against an emitter it still plans every declared object as a create,
which is what `apply` emits.

`-o`/`--output` writes the same report as json (yaml for a `.yaml`/`.yml` path),
the machine-readable half of the document the summary prints. it is optional:
the summary prints either way, and without it the report leaves no file. the
file is the drift report, never a plan (`--report` still writes no plan and
saves no state), and the path is checked before the backend is observed, so a
bad `-o` costs no backend requests. the check is a real write probe, not just a
`mkdir -p`: a path that is a directory, an existing file that rejects writes, or
a new one under a parent that rejects writes, is rejected up front. an existing
target answers for itself, so `-o /dev/null` is accepted whatever `/dev` allows;
a fifo cannot be opened without blocking, so it is judged by its parent instead,
which is why `-o /dev/stdout` is refused when stdout is a pipe. the probe writes
a real file to answer, but leaves nothing behind: that file and every directory
it had to create are removed again, and an existing target is opened without
being truncated. the json shape:

```json
{
  "changed": [
    {
      "type_name": "dcim.site",
      "key": { "slug": "fra1" },
      "changes": [{ "field": "status", "from": "planned", "to": "active" }]
    }
  ],
  "missing": [{ "type_name": "dcim.device", "key": { "name": "leaf02" } }],
  "extra": [{ "type_name": "dcim.device", "key": { "name": "leaf01" } }],
  "schema_preview": { "created_fields": ["dcim.device.asset_tag"] }
}
```

the report also carries `adopted` and `superseded` when the run bound identity
(see plan above), omitted when empty; they describe identity memory, not
divergence, so they count towards no category. every category is always
present, so an empty one reads as "no drift here"
rather than a missing key, and a report with three empty lists is the json form
of `no drift: observed backend state matches declared intent`. `schema_preview`
is not a category and so does not follow that rule: it is the same preview the
plan file carries (shape in `docs/external-adapters.md`), copied here because
`--report` writes no plan, and it is omitted entirely when the backend cannot
preview, rather than written as an empty object, which would claim
there is nothing to provision. it describes pending schema work, not object
divergence, so it counts towards neither the summary's counts nor "no drift".
`extra` is populated whether or not `--allow-delete` was passed: report mode
forces delete-detection on so unmanaged backend objects surface. reading the
file back is a read of a diff, not a way to adopt observed state: there is
deliberately no write-back mode (#56).

## apply

```bash
alembic apply -p plan.json \
  --backend-config examples/backend-netbox.yaml

alembic apply -p plan.json -o apply-report.json \
  --backend-config examples/backend-infrahub.yaml

alembic apply -p - --backend-config examples/backend-netbox.yaml <plan.json
```

- applies a plan file, read as yaml when its path ends in `.yaml` or `.yml` and as json otherwise; `-p -` reads a json plan from stdin, matching the json emitted by `plan --dry-run`. with local state, do not pipe one into the other: both need the state lock, so one of them is refused (see [state](state.md#concurrency))
- says on stderr which state it loaded, in `plan`'s `state:` line
- before writing, checks that the backend still holds what the plan was diffed against: the plan's objects are diffed again against the backend as it is now, adopting by key only if the plan did (`adopt_by_key` in `docs/plan.md`), and every operation that diff needs has to be one the plan holds, with the same `from` values. otherwise apply refuses, naming each object and what moved (`dcim.site {"slug":"fra1"}: \`name\` is "C", planned against "A"`, or a create whose object now exists), and writes nothing, exiting `65`; re-plan and review again. an operation the diff no longer needs was applied already (an interrupted run, or the same edit by hand) and is not a conflict, so resuming works unchanged, and a built-in adapter does not send a create among them but binds it to the object that is there; a list or map of refs that a create left to a later update may hold part of what the plan puts there. an update whose object was recreated under another backend id is refused even so, unless it changes a key field, which moves the id itself on a backend whose ids are the names. deletes are not checked, since an object already gone is the delete applied, and a write-only backend observes nothing to check. the check reads what `plan` reads for the plan's types, so it costs about one observation; `--no-stale-check` skips it
- checks the schema the same way, before the objects: apply asks the backend for its schema preview again, and refuses when provisioning would do anything that the plan's `schema_preview` does not list (`provisioning would update dcim.site.tier, which the plan does not list`), with `--provision` or without. it writes nothing and exits `65`; re-plan and review again. a listed change that is no longer needed is not a conflict, so an apply that stopped after provisioning, or between two of the changes, can be run again. one that stopped inside a change that takes several requests (a field and its choices) may have to be planned again, since what is left of it goes by another name. a plan without a `schema_preview`, whose preview failed or is not available, has no list to hold the backend to and is not checked. `--no-stale-check` skips this too
- an applied update re-asserts every declared field of its object, not only the changes the plan listed: a backend edit to a declared field between plan and apply is converged back under `--no-stale-check`, and approving an update under `--interactive` approves that full write. undeclared fields stay untouched (`docs/engine.md`, diff rules)
- refuses a plan whose `effects` (`docs/plan.md`) does not match the backend: an `emit` plan was made without observing, so applying it to a read+write backend would create what already exists
- deletes are blocked unless `--allow-delete` is provided; this covers both object deletes and destructive schema provisioning (deleting custom object types/fields the inventory no longer declares, which cascades to their objects)
- `--only <uid>` (repeated or comma-separated) and `--only-file <path>` (uids
  separated by whitespace) apply the operations of the named uids and nothing
  else, for a caller that collected per-op decisions elsewhere. every operation
  of a named uid comes along, so a retype or a deferred-ref create and its update
  stay together. a uid the plan has no operation for is refused, and so is a
  selection that leaves out an operation a selected one depends on (a create or
  update referencing an object the plan creates, or the delete of a referrer that
  has to go before the object it references); the error names both uids,
  nothing is written, and the run exits `64`. the run prints `skipped N operations not named by --only`,
  and a follow-up plan shows them again. `--only` conflicts with `--interactive`
- `--interactive` prompts per operation and applies only approved ops
  through the same engine path used by non-interactive apply. one answer is read
  from stdin per operation, so scripted answers work (`printf 'y\nn\ny\n' |
  alembic apply -i ...`); if stdin ends before every operation has been answered
  the run returns an error naming that operation, rather than declining the rest
  on your behalf. because `-p -` already consumes stdin for the plan, it cannot
  be combined with `--interactive`; that combination is rejected before backend
  setup. drop `--interactive` to apply the whole plan
- the `peeringdb` backend is read-only; apply will return an error
- schema is provisioned only by `apply --provision`,
  which runs adapter provisioning (`ensure_schema`) before writes on any backend
  that can write, read+write or write-only; for netbox this can create custom
  fields, custom object types, and custom object type fields when supported. a
  backend that provisions nothing (django) reports nothing. without
  `--provision`, apply asks the backend for its schema preview again and refuses,
  before anything is written, when it lists changes or the backend cannot preview
- infrahub provisioning can generate and load a schema file when
  configured in the backend config
- `-o`/`--output` writes the apply report as json, or yaml for a `.yaml`/`.yml` path (optional; without it apply writes no artifact)
- a create that conflicts with a backend object of the same key binds it only when the plan adopted by key, and says so: `adopted N existing object(s) by key at apply` on stderr, one line per object, and `"adopted": true` on its report entry. under a `--no-adopt` plan the create fails and nothing is bound: a built-in writer stops at that create, and an external adapter's whole write has run by the time apply refuses (`docs/identity.md`)

note that apply has no transaction semantics. writes land on the backend as they are sent, one object at a time or in bulk requests of one type (netbox: creates, updates and deletes of up to 100 objects; nautobot: updates of up to 25 and deletes of up to 10), and there is no rollback, so a crash partway through leaves backend objects behind with no corresponding cleanup. state is saved once, after the whole apply returns, not per write; the journal is what carries a crashed run's progress until then (see below).

### apply report

```json
{
  "applied": [
    {
      "uid": "00000000-0000-0000-0000-000000000001",
      "type_name": "dcim.site",
      "backend_id": 7
    }
  ],
  "provision": {}
}
```

the per-run record of what this apply wrote: one entry per applied op, carrying
the backend id the write returned (an integer or a string, whichever the backend
uses), plus the `provision` report of what this apply provisioned. that report
covers both passes: what `ensure_schema` created or deleted, and the tags the
write created. tags are derived from the plan's ops rather than from the schema,
so only the write pass knows them and `plan`'s schema preview cannot report
them. the write creates them with or without `--provision`.
`adopted` is present, and `true`, only on a create that bound an existing
object of the same key instead of creating one.
`backend_id` is absent when the write returns none: a delete, which leaves no
object behind, or an emitter backend such as `django`, which assigns no ids of
its own and keys the emitted objects by uid. `previously_applied_count` is
present only when the run resumed from a journal, and reports how many ops the
interrupted run had already applied. this is the same shape external adapters
return from `write` (see `docs/external-adapters.md`).

it is written on the success path only, so a report file means the whole plan
applied; a failed apply leaves the previous run's file untouched rather than
writing a partial one, and the output path is write-probed before the apply
starts, so a bad `-o` fails before the backend is written to rather than failing
an apply that landed. tags are created before the ops, so a failed apply can
leave a tag behind that no report names, in that run or the resumed one, which
sees it as existing. the `applied` list covers the current run's ops: after a
resume, the ops the interrupted run applied appear under `resumed` instead, in
the same shape, each with the backend id its write returned. that list is
present only on a resumed run, and is empty for a journal written before ids
were recorded. `--interactive` reports the ops you approved, not the ops in the
plan. under `--only`, a `skipped` list names each operation left out, as
`{ "uid", "type_name", "op" }` with `op` one of `create`, `update`, `delete`; it is
absent otherwise.

state (`docs/state.md`) is cumulative and keyed by uid, and the journal is
deleted once apply succeeds, so this is the only per-run artifact: the file a ci
or review process consumes to see what a given run did.

### resuming an interrupted apply

apply journals the create/update operations it has completed, so an apply that stops
partway can be continued instead of redone. the journal is a file under `.alembic/`,
or under `ALEMBIC_JOURNAL_DIR` when set, named for the backend instance, as its state
file is, and a hash of the plan's operations. pointing `ALEMBIC_JOURNAL_DIR` at a
directory several workers share lets any of them resume an apply another one started.

with the postgres state backend, the built-in adapters keep the journal in the same
database instead, in `alembic_journal` under the state row key (see [state](state.md)),
and `ALEMBIC_JOURNAL_DIR` is not used. an external adapter that reports `journal` is
sent the same location in its `write` request
([external adapters](external-adapters.md#write)).

when a run stops with operations already applied, its error says so, with the
operation's own failure underneath, and it exits `75` (see [exit codes](#exit-codes)):

```
Error: apply stopped after 1 of 2 create/update operations; the journal at ./.alembic/generic-fbe32dd1_journal_8078318270027749083.yaml records what was applied, and re-running the same plan resumes from there

Caused by:
    HTTP status server error (500 Internal Server Error) for url (http://127.0.0.1:18765/devices/)
```

resuming needs no flag and no file argument: run the same `alembic apply` again and it
picks up the journal by name, skips the operations it records as applied, and reports
what it resumed with `applied N operations (after resuming, had previously applied M
operations)`. the journal is deleted once the plan applies in full, so its presence
means an apply is unfinished.

- where a proxy cuts off every bulk request of some size and nothing is saved, each re-run
  sends the same one and stops again. apply the creates of that type in smaller pieces
  then, and the whole plan at the end, which resumes from its own journal:

  ```sh
  uids() { jq -r --arg type "$1" '.ops[] | select(.op == "create" and .type_name == $type) | .uid' plan.json; }
  uids ipam.vlan | split -l 25 - piece.
  for piece in piece.??; do
    { uids dcim.site; cat "$piece"; } >only
    alembic apply -p plan.json --backend netbox --only-file only || break
  done
  alembic apply -p plan.json --backend netbox
  ```

  the vlans here reference sites that the plan creates as well, so every piece names those
  too: `--only` refuses a piece without them, and the stale check finds them once they are
  made. leave them out if the plan creates nothing the pieces need. do not do this with a
  `--no-adopt` plan that stopped after some operations: the pieces do not read its journal,
  and would create again what it holds
- the journal is keyed to the plan. editing the plan and re-running starts a fresh
  journal rather than resuming into a changed set of operations, and the old one is
  left behind
- deletes are not journaled, but the journal outlives them. they run after the creates
  and updates, and the file is removed only once the deletes are through, so a
  failure during the delete phase resumes like any other: the re-run skips every
  create and update and re-issues the deletes, which the adapters treat as a no-op
  when the object is already gone. it reports that case in its own words:

  ```
  WARN apply stopped during the delete phase; the journal at ./.alembic/generic-9a693ad9_journal_3040352107055570206.yaml records all 2 create/update operations as applied, and re-running the same plan skips them and re-issues the deletes
  ```
- the journal is removed at the end of the adapter's write, and state is saved just
  after, so a crash in that window leaves the created objects on the backend with
  neither a journal nor a state mapping naming them. the next plan adopts them by
  key, or under `--no-adopt` plans them as creates again
- nothing is said when a run fails before applying anything (an unreachable backend,
  say): there is no progress to resume from
- the journal records the backend id each create or update returned, so the resumed
  run can reference objects the interrupted run created or updated, and their uid to
  backend-id mappings land in state once the plan applies in full. a journal written
  before ids were recorded still resumes, but carries no ids to recover
- the journal is append-only. an operation's record is written and flushed to disk once
  the backend answers it, so a process killed mid-apply (sigkill, panic, power loss)
  still resumes, not just an apply that exited through an error. what it loses is the
  request in flight, up to 100 operations when that is a bulk one: they may have landed
  unrecorded. the re-run's stale check finds the creates among them, and a built-in adapter
  adopts those objects. under `--no-stale-check`, with a plan made under `--no-adopt` or
  through an external adapter the creates are sent again, which makes a second object where
  the backend allows one. the cost is one append and one fsync per operation

## map

<!-- ci: no-backend -->
```bash
alembic map -f examples/map-input.yaml --spec examples/map.yaml -o ir.json
```

- transforms an ir inventory into another ir inventory (ir to ir)
- `--spec` declares the target schema and the rename/reshape rules
- output is validated against the target schema; see `docs/map.md`

### map transform

<!-- ci: no-backend -->
```bash
alembic map transform --spec examples/map.yaml site_code '"fra1"'
```

- evaluates a single transform (user-defined or built-in) against a
  json-encoded value, without an inventory or backend. the iteration loop for
  writing a spec's starlark transforms (see `docs/map.md`, transforms)
- extra positional arguments are json-encoded transform arguments
- prints the typed result as json; `fail()` exits non-zero with the message
- it carries its own `--spec` and prints to stdout, so `map`'s own `-f`/`--file`, `--spec` and `-o`/`--output` have nowhere to go here and are rejected at parse time rather than dropped

## import

observe a backend's live state into the data model.

```bash
alembic import -f examples/nautobot.yaml -o observed.json \
  --backend-config examples/backend-nautobot.yaml
```

- `-f` is your inventory; its `schema` selects which types to observe.
- `-o` receives the observed inventory (ir).
- output is validated against the inventory's schema before it is written; see `docs/engine.md`.
- identity is assigned state-first: a backend object state already binds keeps its uid across backend-side renames, and only never-met objects are minted from their `(type, key)`. import takes the state lock shared and never saves
- an inventory cannot hold two objects under one `(type, key)`, so a key named by several backend objects fails the import, every ambiguous key and its holders named at once
- `--stateless` drops the identity memory: every uid is minted from the observed `(type, key)`, so a rename reads as a new object. the mode for one-shot audits and reproducible snapshots
- `peeringdb` uses `PEERINGDB_API_KEY` for authentication

## skill

the agent skills the binary carries (see `docs/agents.md`). the text is embedded,
so these commands reach no network, no backend and no state.

```bash
alembic skill list

alembic skill show alembic

alembic skill install alembic
alembic skill install alembic --dir /srv/intent/.agents/skills
```

- `list` prints a `name  summary` header and one aligned line per embedded skill;
  `show` or `install` without a name fails and names them
- `show` prints the skill's markdown to stdout, for a host that reads no skills
  directory
- `install` writes it atomically to `<dir>/<name>/SKILL.md`, `--dir` defaulting
  to `.agents/skills`, and prints the path it wrote. it replaces an unchanged
  copy previously installed by Alembic; an unowned or locally modified file is
  refused unless `--force` is passed
- what leaves the binary is not quite the file in the repository. the
  documentation links in a release are pinned from `main` to that version tag;
  a Git build pins them to its commit, or leaves them on `main` when the checkout
  is dirty. a trailing stamp identifies the release or unreleased source and an
  ownership/content marker distinguishes an unchanged Alembic install. a skill
  is only worth reading when it describes the alembic you are running, which is
  why it ships inside it rather than being fetched

## completion

this command takes a positional argument with one of the following values:
`elvish`, `zsh`, `fish`, `bash` or `powershell`. it will print a
shell completion script to stdout, to redirect to a suitable
location.

```bash
# bash (needs bash-completion)
alembic completion bash > ~/.local/share/bash-completion/completions/alembic

# zsh: the file must be named _alembic, in a directory on $fpath
alembic completion zsh > ~/.zfunc/_alembic

# fish
alembic completion fish > ~/.config/fish/completions/alembic.fish
```

for zsh, note that `~/.zfunc` has to be on $fpath before compinit runs, i.e. in `.zshrc`:

```zsh
fpath+=~/.zfunc
autoload -Uz compinit && compinit
```

## version

`alembic version` prints what `alembic --version` prints. with `--json` it
prints what the binary can do, so a caller can check for a capability instead
of parsing the version string:

```json
{
  "version": "0.14.0",
  "backends": [
    "netbox",
    "nautobot",
    "infrahub",
    "generic",
    "peeringdb",
    "django",
    "external"
  ],
  "external_protocol": 1,
  "state_backends": [
    "file",
    "postgres"
  ],
  "features": [
    "apply-only",
    "apply-stdin",
    "exit-codes",
    "map-objects",
    "map-starlark",
    "plan-consequences",
    "plan-effects",
    "stale-check"
  ]
}
```

- `backends`: the `--backend` names this build accepts. plugins from the
  plugins directory are configuration, not part of the binary, so they are not
  listed
- `external_protocol`: the version of the external adapter protocol it speaks
  (`docs/external-adapters.md`)
- `state_backends`: the values `ALEMBIC_STATE_BACKEND` takes, besides the
  `local` alias for `file`
- `features`: a name is added when a release adds something worth checking for,
  and stays while the capability does:
  - `apply-only`: `apply --only` and `--only-file` apply a subset of a plan
  - `apply-stdin`: `apply -p -` reads a json plan from stdin
  - `exit-codes`: failures exit with the codes under [exit codes](#exit-codes)
  - `map-objects`: a map spec's `objects:` block, including `{ v5: ... }` refs
  - `map-starlark`: a map spec's `transforms:` block and `map transform`
  - `plan-consequences`: `plan` asks the backend what applying does beyond its
    ops, prints it and records it in `summary.consequences`
  - `plan-effects`: plans record `effects`, and apply refuses a plan made for
    the other kind of backend
  - `stale-check`: apply refuses a plan the backend changed since it was made

## exit codes

every command exits with one of these, so a caller can tell failures apart
without matching message text, which changes between releases. the numbers
follow sysexits(3).

| code | meaning | what a caller does |
| --- | --- | --- |
| `0` | success | |
| `1` | any failure not listed below | read the message |
| `2` | `plan --report` found drift | review the drift |
| `64` | usage: a bad flag, a missing argument, or an input file (`-f`, `-p`, `--spec`, `--backend-config`) that cannot be read | fix the invocation |
| `65` | invalid input: a file that does not parse as its kind of document, an inventory that does not validate, or a plan the backend changed since it was made | fix the input or re-plan; re-running will not help |
| `69` | a backend that could not be reached, refused the credentials (`401`, `403`), throttled (`429`) or answered as unavailable (`502`, `503`, `504`) | retry, or check the configuration |
| `75` | `apply` stopped partway, with its journal kept | re-run the same apply to resume, not a re-plan |
| `76` | `apply` stopped without knowing whether a create was made, under a plan that could make it twice | do not re-run: read the message and look for the object first |

`69` comes from the built-in adapters that talk http (netbox, nautobot,
infrahub, generic). peeringdb and external adapters report their failures as
text, which exits `1`. `75` wins over the failure that stopped the apply: a
backend that went away mid-apply still exits `75`, since resuming is the answer.
a create on netbox or nautobot whose answer was lost exits `76` under a plan made
with `--no-adopt`, after progress as well: applying that plan again could create
the object twice, and the message says what to look for first.

## environment variables

- `NETBOX_URL`
- `NETBOX_TOKEN`
- `NAUTOBOT_URL`
- `NAUTOBOT_TOKEN`
- `INFRAHUB_URL`
- `INFRAHUB_TOKEN`
- `GENERIC_CONFIG` (path to generic adapter config)
- `EXTERNAL_COMMAND` (path to external adapter executable)
- `PEERINGDB_API_KEY`
- `ALEMBIC_PLUGINS_DIR` (optional plugins directory, default: `./plugins`)
- `ALEMBIC_STATE_BACKEND` (`local`/`file`/`postgres`, default: `local`)
- `ALEMBIC_STATE_PATH` (optional local state file path override)
- `ALEMBIC_STATE_POSTGRES_URL` (required when `ALEMBIC_STATE_BACKEND=postgres`)
- `ALEMBIC_STATE_KEY` (optional workspace namespace for postgres state rows, default: `default`; the row key is `<workspace>/<adapter>-<hash>`)
- `ALEMBIC_STATE_POSTGRES_TLS` (`disable`/`require`, default: `disable`)
- `ALEMBIC_JOURNAL_DIR` (optional apply journal directory, default: `./.alembic`)
- `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` (optional, see [configuration](configuration.md#proxies))
- `RUST_LOG` (optional; defaults to `warn`, used by cli tracing output)
