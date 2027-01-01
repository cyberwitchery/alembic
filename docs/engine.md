# engine

the engine is responsible for loading, validating, planning, and applying changes. it delegates backend io to adapters.

## pipeline

1) load inventory files (supports `include` / `imports`)
2) validate object envelopes, keys, and schema references
3) observe backend state via adapter (default scope: desired + schema types). the observation is raw: backend ids must be unique, key ambiguity is data (see `docs/identity.md`, key ambiguity). with no deletes to detect, and every declared object bound or `--no-adopt` given, only bound objects are read
4) bootstrap state mappings by key when missing, or when the backend id they name is gone (not under `--no-adopt`)
5) plan deterministic operations
6) provision schema primitives on `apply --provision` (custom fields/custom objects where supported), refusing any the plan's schema preview does not list; without the flag, refuse when the backend's schema preview lists changes
7) apply operations in dependency order

`import` is a command of its own, not a step after apply (see import below).

a library caller runs the same plan as `alembic plan` with `run_plan` (the backend stamp check, then steps 3-5, plus the schema preview and what the backend says applying does beyond the ops) and the same guarded apply as `alembic apply` with `run_apply` (the backend stamp and stale checks, then steps 6-7).

an object keyed on a ref only matches by key once that ref reads back in uid space, so an adapter resolves ref-keyed identity within its own read (`resolve_ref_keyed_identity`) rather than leaning on state.

## validation

validation ensures:

- `uid` is unique
- `type` is present and declared in the schema
- `key` is unique per type, and holds exactly the type's key fields
- `attrs` holds every `required` field and no undeclared one
- values match their declared type, `format` and `pattern`
- references resolve by `uid` to an object of the declared target type
- the schema and `scope:` are consistent themselves (`docs/ir.md`, `docs/inventory.md`)

validation errors are aggregated and returned as a single failure.

## planning

the planner diffs desired ir against observed state and emits:

- `create` ops when the object is missing
- `update` ops when attrs differ
- `delete` ops for observed objects not in desired, within the inventory's `scope:` if it has one (gated by `--allow-delete`)

plans are stable-sorted by type name, then create, update and delete, then key (canonical JSON of the key map). apply puts them in the order below.

## apply ordering

apply uses a dependency-aware ordering:

- creates and updates first, each after the creates it references
- then deletes, each before the objects it references
- operations that do not depend on each other keep the plan's order
- unresolved create/update refs are retried until convergence or explicit unresolved-ref failure

creates that reference each other in a cycle (netbox's device `primary_ip4` ->
ip -> interface -> device) cannot go out in any order, so `plan` breaks each
cycle at a ref that can wait: an optional, non-key attr. that create omits the
attr, and an update of the same uid sets it once the targets exist, so the plan
shows both. a cycle held together only by key or `required` refs is left whole
and fails at apply with `unresolved references`.

## diff rules

diffs are computed at the `attrs` field level.

diffing is **additive-only**: only fields declared in your desired inventory are compared. fields present on the backend but absent from your inventory are left untouched. this means:

- alembic only manages what you declare; unmanaged fields are not cleared.
- to stop managing a field, remove it from your `attrs`: the backend keeps its current value. a `required` field cannot be left out.
- to clear a field, set it to `null` (sends a null patch to the backend). the field must be declared `nullable: true`; without it a null fails validation.
- this is intentional: you can layer alembic alongside manual backend edits on fields you do not declare.

comparison is type-aware: for a field declared `int` or `float`, values are compared by numeric value (and `list`/`map` fields elementwise), so a backend that returns `1.0` or `"1"` for an int you wrote as `1` does not produce a perpetual update. every other type compares exactly.

an update writes the full declared projection: apply sends every declared field of the object, not only the fields the plan's `changes` listed. `changes` is the plan-time diff against the observation, recorded for review. apply refuses a plan the backend drifted away from (see `docs/cli.md`, apply); under `--no-stale-check`, it re-asserts declared fields the plan never mentioned. undeclared fields stay untouched either way, unless the generic adapter is set to `update_method: PUT` and the api takes that as the whole object.

## import

import reads backend state via the adapter and emits an inventory in the
identity space state defines (see `docs/identity.md`):

- identity is assigned state-first: a backend object state already binds keeps its uid, whatever its key says now, and only an object state has never met is minted as `uid_v5(type, key)` from its first-sight identity. `--stateless` drops the memory and mints every uid
- the read runs with the same state, so refs resolve through the same rule (state authoritative, derivation fills the gaps) and objects and refs land in one uid space. a ref the adapter can only report as a backend id is resolved against a `backend id -> uid` index seeded from state and filled from the observation, to a fixpoint since a key field can itself be a ref
- **import validates the inventory before writing it**, as `map` validates what it builds: every consumer validates on load, so a file that does not validate has no use. a ref that came out of the index still holding a backend id fails the import naming the cause rather than the symptom -- `no b.interface with that backend id was observed`, not `expected uuid, got number` -- and says which of the three causes it is: the target was not in the observation, the target is keyed on a reference cycle so no uid can be derived for it, or the target has a uid and the adapter reported this key field only in `key` and not in `attrs`, where only `attrs` is normalized. everything else the inventory gets wrong is reported by `validate` in its own words
- `attrs` are pulled from observed records (including backend custom fields/tags where supported)
- observed attrs are **projected onto the schema**: any attr whose key is not declared in the type's `fields` is dropped, with one `warn` line per type naming every field dropped from it. that covers server-computed fields (e.g. `last_updated`) and ordinary fields your `-f` leaves out (e.g. `description`); either way keeping them would only make the imported inventory fail validation, so declare a field to import it. a type absent from the schema keeps its attrs untouched and then fails the import, naming the types import asked for: the schema you import against is also that list, so a type outside it came back from the adapter unasked rather than being missing from your `-f` (unless the schema declares no types, when the `-f` is the cause and the message says so).

import projection and the **additive-only** diff rules above are complementary: import never carries an undeclared field into your inventory, and planning only converges the fields you declare; an attr present on the backend but absent from your inventory is left untouched.
