# plan format

plans are json files, or yaml when the path ends in `.yaml` or `.yml`, and can be re-applied: `plan -o` writes and `apply -p` reads the format the extension names. the plan is deterministic for a given desired state and observed backend snapshot.

## schema

a plan over the two types of `fixtures/agent/schema.yaml`, written by `plan --allow-delete`: it creates a device, updates a site's description, and deletes a device the inventory dropped.

```json
{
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
          "description": {
            "type": "text",
            "required": false,
            "nullable": true
          },
          "name": { "type": "string", "required": false, "nullable": false },
          "slug": { "type": "slug", "required": false, "nullable": false }
        }
      }
    }
  },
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
          "name": { "str": "leaf02" },
          "site": {
            "ref": {
              "type": "dcim.site",
              "id": "11111111-1111-1111-1111-111111111111"
            }
          }
        }
      }
    },
    {
      "op": "delete",
      "uid": "22222222-2222-2222-2222-222222222222",
      "type_name": "dcim.device",
      "key": { "name": { "str": "leaf01" } },
      "backend_id": 2,
      "refs": ["11111111-1111-1111-1111-111111111111"]
    },
    {
      "op": "update",
      "uid": "11111111-1111-1111-1111-111111111111",
      "type_name": "dcim.site",
      "desired": {
        "uid": "11111111-1111-1111-1111-111111111111",
        "type": "dcim.site",
        "key": ["slug"],
        "required": [],
        "fields": {
          "description": { "str": "frankfurt, hall 2" },
          "name": { "str": "FRA1" },
          "slug": { "str": "fra1" }
        }
      },
      "changes": [
        {
          "field": "description",
          "from": { "str": "primary site" },
          "to": { "str": "frankfurt, hall 2" }
        }
      ],
      "backend_id": 1
    }
  ],
  "summary": {
    "create": 1,
    "update": 1,
    "delete": 1,
    "state": {
      "storage": "local",
      "location": "./.alembic/state/external-2d20aa1d.json",
      "present": true,
      "backend": { "adapter": "external", "instance": "agent-fixtures" },
      "bindings_loaded": 2
    },
    "matching": { "by_state": 1, "by_key": 0, "adopted": 0, "to_create": 1 }
  },
  "schema_preview": {},
  "effects": "drive",
  "adopt_by_key": true
}
```

## notes

- `type_name` may be any custom string.
- `desired` is the object as the tree holds it (`docs/ir.md`, the tree): `key` lists the names of its key fields, `required` the names of the fields its type marks required, and `fields` holds every value, key fields included, each written with its type. a ref names its target type and the target's uid.
- reading a plan holds every `desired` to the plan's own `schema`: its type is declared, keyed as `key` says and requires what `required` says, and each value sits under the tag its field's type gives it and passes that type's checks. a plan that does not hold is refused, naming the op (`ops[0]: invalid value for dcim.device.units: expected int, got string`).
- a delete's `key` holds the deleted object's key fields, and a change's `from` and `to` are values, all written the same way. `from` is what the backend held, read by the field's type; a value its type cannot read is `json`.
- `changes` is the plan-time diff, for review and drift reporting; apply writes an update's full declared projection, not only the listed changes (`docs/engine.md`, diff rules).
- creates carry no `backend_id`; on updates and deletes it is optional and may be absent when not known.
- a plan can both create and update one uid. the planner does that to break a reference cycle: the create leaves out a ref, and the update sets it once the target exists (`docs/engine.md`, apply ordering). the update has no `backend_id`, since the object does not exist at plan time, and it runs after the create. a drift report counts that object as missing only.
- deletes are only applied when `--allow-delete` is set.
- a delete's `refs` are the uids the deleted object references outside its key. apply
  deletes it before them; a plan without `refs` orders deletes by their keys alone.
- the plan embeds the schema used during planning: apply hands it to the adapter and diffs against it again for the stale check. see `docs/ir.md` for the field schema.
- `summary` is optional. `create`, `update` and `delete` count each op kind; `state` and `matching` are optional too.
- `summary.state` is the state the run loaded, before any adoption: `storage` (`local` or `postgres`), `location` (the state file, or the postgres row key), `present` (whether anything was saved there), `backend` (`adapter` and `instance`) and `bindings_loaded`.
- `summary.matching` is how declared objects matched the observation, not op counts: `by_state`, `by_key`, `adopted` (the part of `by_key` the run bound by key) and `to_create` (`docs/cli.md`, plan). a write-only plan leaves it out.
- `schema_preview` is optional, the read-only schema preview plan records (shape in `docs/external-adapters.md`, when it is populated in `docs/cli.md`).
- `effects` is optional: `emit` when planned against a write-only backend (every op a create), `drive` against a read+write one. an external adapter that does not answer `capabilities` counts as read+write (see `docs/external-adapters.md`), so `drive` can also mean its role is unknown. apply refuses a plan whose `effects` does not match the backend it is given, and applies a plan without the field as before.
- `adopt_by_key` is optional: whether planning adopted unbound backend objects by key, `false` under `plan --no-adopt`. apply's stale check (`docs/cli.md`, apply) re-diffs the same way, so a `--no-adopt` plan's create of a same-key twin is not read as a collision, and apply binds a create that conflicts with a same-key object only when the plan adopted (`docs/identity.md`). a write-only plan, which observes nothing, leaves it out, and a plan without it is re-diffed adopting by key.
- keys are exact: an unknown one is an error, so a misspelled `summary` or `schema_preview` cannot read as absent.
