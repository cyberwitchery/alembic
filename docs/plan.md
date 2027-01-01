# plan format

plans are json files, or yaml when the path ends in `.yaml` or `.yml`: `plan -o` writes and `apply -p` reads the format the extension names. the plan is deterministic for a given desired state and observed backend snapshot.

apply a plan again only to resume an apply that did not finish (`docs/cli.md`, resuming an interrupted apply). under `--no-stale-check` or through an external adapter, a finished plan sends its creates again, and a backend that does not enforce uniqueness then holds each object twice; re-plan instead.

## schema

```json
{
  "schema": {
    "types": {
      "dcim.site": {
        "key": { "...": "..." },
        "fields": { "...": "..." }
      }
    }
  },
  "ops": [
    {
      "op": "create",
      "uid": "...",
      "type_name": "dcim.site",
      "desired": {
        "uid": "...",
        "type": "dcim.site",
        "key": { "slug": "fra1" },
        "attrs": { "...": "..." }
      }
    },
    {
      "op": "update",
      "uid": "...",
      "type_name": "dcim.device",
      "desired": { "...": "..." },
      "changes": [
        { "field": "name", "from": "old", "to": "new" }
      ],
      "backend_id": 123
    },
    {
      "op": "delete",
      "uid": "...",
      "type_name": "ipam.ipaddress",
      "key": { "address": "10.0.0.10/24" },
      "backend_id": 456,
      "refs": ["..."]
    }
  ],
  "summary": {
    "create": 1,
    "update": 1,
    "delete": 1,
    "state": {
      "storage": "local",
      "location": "...",
      "present": true,
      "backend": { "adapter": "netbox", "instance": "..." },
      "bindings_loaded": 2
    },
    "matching": { "by_state": 1, "by_key": 0, "adopted": 0, "to_create": 1 },
    "consequences": [
      {
        "message": "restarts every service on the backend",
        "ops": [{ "uid": "...", "type_name": "dcim.device" }]
      }
    ]
  },
  "schema_preview": { "...": "..." },
  "effects": "drive",
  "adopt_by_key": true
}
```

## notes

- `type_name` may be any custom string.
- `changes` is the plan-time diff, for review and drift reporting; apply writes an update's full declared projection, not only the listed changes (`docs/engine.md`, diff rules).
- creates carry no `backend_id`; on updates and deletes it is optional and may be absent when not known.
- a plan can both create and update one uid. the planner does that to break a reference cycle: the create leaves out a ref, and the update sets it once the target exists (`docs/engine.md`, apply ordering). the update has no `backend_id`, since the object does not exist at plan time, and it runs after the create. a drift report counts that object as missing only.
- a plan holding deletes is refused whole unless `apply` gets `--allow-delete`.
- a delete's `refs` are the uids the deleted object references outside its key. apply
  deletes it before them; a plan without `refs` orders deletes by their keys alone.
- the plan embeds the schema used during planning to drive apply-time reference resolution; see `docs/ir.md` for the field schema.
- `summary` is optional. `create`, `update` and `delete` count each op kind; `state`, `matching` and `consequences` are optional too.
- `summary.state` is the state the run loaded, before any adoption: `storage` (`local` or `postgres`), `location` (the state file, or the postgres row key), `present` (whether anything was saved there), `backend` (`adapter` and `instance`) and `bindings_loaded`.
- `summary.matching` is how declared objects matched the observation, not op counts: `by_state`, `by_key`, `adopted` (the part of `by_key` the run bound by key) and `to_create` (`docs/cli.md`, plan). a write-only plan leaves it out.
- `summary.consequences` is what applying the plan does beyond its ops, as the backend said at plan time: one entry per thing that happens, with its `message` and the `ops` that cause it, by `uid` and `type_name`. an entry without `ops` follows from applying at all. a plan whose backend had nothing to say leaves the list out, and apply does not read it.
- `schema_preview` is optional, the read-only schema preview plan records (shape in `docs/external-adapters.md`, when it is populated in `docs/cli.md`). apply refuses a schema change it does not list (`docs/cli.md`, apply).
- `effects` is optional: `emit` when planned against a write-only backend (every op a create), `drive` against a read+write one. an external adapter that does not answer `capabilities` counts as read+write (see `docs/external-adapters.md`), so `drive` can also mean its role is unknown. a read-only backend's plan leaves it out. apply refuses a plan whose `effects` does not match the backend it is given, and does not check a plan without the field.
- `adopt_by_key` is optional: whether planning adopted unbound backend objects by key, `false` under `plan --no-adopt`. apply's stale check (`docs/cli.md`, apply) re-diffs the same way, so a `--no-adopt` plan's create of a same-key twin is not read as a collision, and apply binds a create that conflicts with a same-key object only when the plan adopted (`docs/identity.md`). a write-only plan, which observes nothing, leaves it out, and a plan without it is re-diffed adopting by key.
- keys are exact: an unknown one is an error, so a misspelled `summary` or `schema_preview` cannot read as absent.
