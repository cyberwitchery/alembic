# engine

the engine is responsible for loading, validating, planning, and applying changes. it is pure/testable and delegates io to adapters.

## pipeline

1) load inventory files (supports `include` / `imports`)
2) validate the objects against the schema and join the two into the typed tree (`docs/ir.md`, the tree)
3) observe backend state via adapter (default scope: desired + schema types). the observation is raw: backend ids must be unique, key ambiguity is data (see `docs/identity.md`, key ambiguity), and refs hold backend ids
4) lift the observation into uid space and bootstrap state mappings by key when missing
5) plan deterministic operations
6) provision schema primitives on `apply --provision` (custom fields/custom objects where supported)
7) apply operations in dependency order
8) optionally import a tree from backend state, or map one tree to another, and write it as an inventory file

a library caller runs the same plan as `alembic plan` with `run_plan` (the backend stamp check, then steps 3-5, plus the schema preview) and the same guarded apply as `alembic apply` with `run_apply` (the backend stamp and stale checks, then steps 6-7).

an adapter returns what the backend holds: each value read by the type the schema declares, each ref as the backend id it points at. the engine lifts that into uid space in one place (`lift` in `alembic-adapter-sdk`). an object state binds answers to its bound uid and any other to the uid its key derives, and every ref becomes the uid of the object it points at. a key that holds a ref is derived after its target, so a chain of ref-keyed objects resolves in whatever order the read returned it. a ref to an object the read does not hold has no uid: plan leaves the field as the backend returned it, where it equals no declared value, warns naming the ref, and refuses the read only when the ref sits in the key of an object state does not bind, since that object cannot be matched or addressed.

## validation

validation ensures:

- `uid` is unique
- `type` is present
- `key` is unique per type
- references are resolvable by `uid` when declared in the schema

validation errors are aggregated and returned as a single failure.

## planning

the planner diffs desired ir against observed state and emits:

- `create` ops when the object is missing
- `update` ops when fields differ
- `delete` ops for observed objects not in desired (gated by `--allow-delete`)

plans are stable-sorted by type name and key (canonical JSON of the key map).

## apply ordering

apply uses a dependency-aware ordering:

- creates/updates in type order
- deletes in reverse type order
- unresolved create/update refs are retried until convergence or explicit unresolved-ref failure

creates that reference each other in a cycle (netbox's device `primary_ip4` ->
ip -> interface -> device) cannot go out in any order, so `plan` breaks each
cycle at a ref that can wait: an optional, non-key field. that create omits the
field, and an update of the same uid sets it once the targets exist, so the plan
shows both. a cycle held together only by key or `required` refs is left whole
and fails at apply with `unresolved references`.

## diff rules

diffs are computed per field.

diffing is **additive-only**: only fields declared in your desired inventory are compared. fields present on the backend but absent from your inventory are left untouched. this means:

- alembic only manages what you declare; unmanaged fields are not cleared.
- to stop managing a field, remove it from the object's `fields`: the backend keeps its current value.
- to clear a field, set it to `null` (sends a null patch to the backend). the field must be declared `nullable: true`; without it a null fails validation.
- this is intentional: you can layer alembic alongside manual backend edits on fields you do not declare.

comparison is between typed values: both sides were read by the type the field declares, so a backend that returns `1.0` or `"1"` for an int you wrote as `1` holds the same value and does not produce a perpetual update. a backend value its type cannot read is kept as the backend returned it and differs from anything declared.

an update writes the full declared projection: apply sends every declared field of the object, not only the fields the plan's `changes` listed. `changes` is the plan-time diff against the observation, recorded for review. apply refuses a plan the backend drifted away from (see `docs/cli.md`, apply); under `--no-stale-check`, it re-asserts declared fields the plan never mentioned. undeclared fields stay untouched either way.

## import

import reads backend state via the adapter and emits an inventory in the
identity space state defines (see `docs/identity.md`):

- identity is assigned state-first: a backend object state already binds keeps its uid, whatever its key says now, and only an object state has never met is minted as `uid_v5(type, key)` from its first-sight identity. `--stateless` drops the memory and mints every uid
- refs resolve through the same rule, in the same lift plan uses, so objects and refs land in one uid space
- **import validates the inventory before writing it**, as `map` validates what it builds: every consumer validates on load, so a file that does not validate has no use. a ref with no uid fails the import naming the cause rather than the symptom -- `state binds no b.interface to that backend id and the read did not return one`, not `expected uuid, got number` -- and says which of the two causes it is: the target was not in the observation, or the target is keyed on a reference cycle so no uid can be derived for it. everything else the inventory gets wrong is reported by `validate` in its own words
- the fields are pulled from observed records (including backend custom fields/tags where supported)
- observed fields are **projected onto the schema**: any field not declared in the type's `fields` is dropped, with one `warn` line per type naming every field dropped from it. that covers server-computed fields (e.g. `last_updated`) and ordinary fields your `-f` leaves out (e.g. `description`); either way keeping them would only make the imported inventory fail validation, so declare a field to import it. a type absent from the schema fails the import, naming the types import asked for: the schema you import against is also that list, so a type outside it came back from the adapter unasked rather than being missing from your `-f` (unless the schema declares no types, when the `-f` is the cause and the message says so).

import projection and the **additive-only** diff rules above are complementary: import never carries an undeclared field into your inventory, and planning only converges the fields you declare; a field present on the backend but absent from your inventory is left untouched.
