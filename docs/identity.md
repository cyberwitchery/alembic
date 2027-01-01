# identity

identity in alembic is the `uid` alone. a uid names one logical object for its
whole life: it is assigned exactly once, and nothing ever recomputes it because
a key, a type, a backend, or the structure of a map spec changes. everything
else in this page follows from that law.

## uid vs key

- the `uid` is the object's identity: immutable, opaque, a uuid.
- the `key` is the object's locator: the human-readable natural key used to
  find the object's copy on a backend and to adopt existing backend objects.
  keys are mutable; renaming a key is an ordinary update, as long as `attrs`
  carries the key field too: only `attrs` is diffed and written.

one field cannot be both the immutable identity and the mutable natural key,
which is why the envelope carries both.

## logical identity vs materialization

`(type, uid)` names a materialization of the logical object: its copy in one
vocabulary, on one backend table. state binds materializations to backend rows.
the uid survives a type change; the materialization does not (see retype).

## how a uid is assigned

exactly one of four ways:

1. **authored**: you write it in an inventory, as a uuid or as
   `{ v5: { type, stable } }`, which loads as `uid_v5(type, stable)`. the file
   is the ledger.
2. **minted at first sight**: `import` meets a backend object no state binds
   and mints `uid_v5(type, key)` deterministically from its first-sight
   identity. the minted uid lands in the imported file; from then on it is
   carried, never recomputed.
3. **inherited**: a one-to-one `map` emit and `emit: passthrough` carry the
   source uid unchanged. the emitted object is the same logical object in
   another vocabulary.
4. **declared**: an explicit `uid:` in a map spec, required on every emit of a
   multi-emit and on every `objects:` entry. `uid: target`, and a group emit
   without a `uid:`, mint from the rendered `(type, key)` instead, so another
   key there is another object.

`uid_v5(type, key)` is a minting convention, not a live identity function:
after the mint, key changes never touch the uid.

## the two ledgers

identity exists only where something records it:

- **inventory files** carry authored, minted, and inherited uids.
- **state** (see `docs/state.md`) binds each `(type, uid)` to one backend
  instance's row, and is scoped to exactly that backend instance.

an object reachable through neither ledger has no durable identity, only its
key. two places are inherently ledger-less and therefore value-identified:
aggregates grouped by a bare value, and stateless import.

## map

- a **single emit** with no `uid:` inherits the source uid, target-type change
  included. renaming a key through a map is an update, never a create+delete.
- an explicit `uid:` always wins: a template (`uid: "${uid}"`), a
  `v5: {type, stable}` expression, or the keyword `target`.
- **`uid: target`** mints value identity from the rendered target
  `(type, key)`: the deliberate identity break, for an emit that is a new
  object rather than a translation of its source.
- a **multi-emit** assigns identity explicitly on every emit, a one-element
  list included, so reshaping `emit:` into a list cannot silently change
  identity. `uid: "${uid}"` marks the continuing object of a split; siblings
  anchor on the source (`stable: "${uid}#mgmt"`) or their own defining value.
- **passthrough** keeps key, attrs, and uid; only a ref to an object another
  rule re-identified is rewritten.
- **`group_by`** emits keep value identity: the aggregate is its group value,
  membership changes move nothing, and renaming the group value is a
  re-creation. grouping by a *ref* anchors the aggregate on the referenced
  object's uid, which survives the referent's renames; that is the pattern for
  aggregates that deserve durable identity.
- rule names, emit order, and file layout are never identity-bearing. outside
  `uid: target` and group emits, the only identity-bearing text in a spec is the
  `uid:` expression itself.

## import

import assigns identity state-first: a backend object state already binds
keeps its uid, whatever its key says now, so backend-side renames round-trip
as the same logical object. an object state has never met is minted from its
first-sight `(type, key)`. if that uid is bound to another object, such as one
that had the key before it was renamed, the backend id goes in as well. refs
resolve in the same uid space.

`import --stateless` drops the memory deliberately: every uid is minted from
the observed `(type, key)`, so a rename reads as a new object. use it for
one-shot audits and reproducible snapshots, not as the normal mode.

## adoption and supersession

when no state mapping answers for a declared object, `plan` adopts the backend
object sharing its key: it binds the declared uid to that backend row. a mapping
to a backend id that is gone does not answer, so an object deleted and recreated
on the backend is adopted under its new id. adoption writes identity memory that
later authorizes updates and deletes, so it is never silent: every run reports
`adopted N existing object(s) by key` with the bindings, and a binding that
displaces another uid is reported as superseded.
`plan --no-adopt` disables key adoption for first contact with a populated
backend: state-known objects still match, everything else plans as a create.
it conflicts with `--allow-delete`: refusing to identify a backend object by
key is refusing to know enough to replace it.

apply follows the plan's choice (`adopt_by_key` in `docs/plan.md`). a create
that conflicts with a backend object of the same key, because the object
appeared after the plan was made or an earlier run created it, binds that
object only if the plan adopted by key: apply then reports it like `plan` does,
`adopted N existing object(s) by key at apply` on stderr and `"adopted": true`
on its entry in the apply report. the stale check (`docs/cli.md`, apply) comes
first: it refuses when that object's declared attrs differ, and where they match
a built-in writer binds the object without sending the create. binding writes no
attrs, so under `--no-stale-check` a difference is left to the next plan. a
create whose answer was lost is looked up by its key too (`docs/netbox.md`), so
under `--no-stale-check`, if it was not made and others have taken the key since
the plan, apply adopts their object and exits `0`. under
a `--no-adopt` plan the create fails instead, and nothing is bound. a built-in
writer is refused at that create, before any operation that references it runs.
an external adapter runs its whole write before apply sees
the report, so the operations after the conflict have run by the time apply
refuses, and nothing the adapter wrote is bound. the objects its creates made
stay on the backend unbound, so a re-run of the same plan sends those creates
again, an adapter that adopts on a conflict reports them `adopted`, and the
re-run is refused too. to go on, remove the objects that refusal names, or plan
again without `--no-adopt`. the built-in writers each detect the conflict their
own way (netbox and nautobot a 400 or 409 naming a unique or existing object,
generic a 409, infrahub any failed create) and then look up the one object with
the declared key; the engine makes the decision. netbox and nautobot list the
whole type for that lookup, so under a `--no-adopt` plan they leave it out, and
their error has the backend's reason but does not name an object.

adoption also settles the refs that point at what it binds. a ref to an object
state did not know reads as the uid its key derives; once adoption binds the
declared uid to that object, the observation's refs, in keys as in attrs, are
rewritten to it. a ref-keyed object (an interface keyed by its device) only
matches its declared key once its parent's ref has moved, so adoption repeats
until nothing more binds. first contact with a backend that already holds the
whole inventory therefore plans nothing.

two parents can have the same key, such as two tenants called `acme` in different
groups. if one of them is bound to the uid that key derives, the other one reads as
a uid derived from its key and its backend id. so a device on that one is not taken
for the declared device on the bound one, and no plan or apply adopts it.

## key ambiguity

real backends hold legitimate same-key objects (netbox ships with duplicate
ips allowed), so the observation treats key ambiguity as data: any number of
backend objects may share a key, and a run fails only at the moment it must
*dereference* an ambiguous key -- adopting it, key-matching a desired object
against it, or importing it -- naming every candidate's backend id. alembic
never picks among same-key objects, at plan time or during an adapter's
conflict-recovery lookup. everything addressed by backend id is untouched by
ambiguity: state-bound objects match, update, and delete normally, and two
unmanaged twins both plan as deletes under `--allow-delete`, each by its own
id.

## retype

declaring an object under a new type with the same uid re-materializes it: the
logical object survives, the backend copy cannot (a type is a table). the plan
renders the pair as a retype, naming the object deleted and the one created:

```
retype (create the new materialization, then delete the old):
  dcim.site {"slug":"fra1"} -> location.site {"slug":"fra1"}
```

that takes `--allow-delete` and the old type still declared in the schema. a type
the schema drops is not read, so its object stays on the backend, unreported.

apply is not atomic: the create lands first, then the delete, and both
materializations coexist in between. a run interrupted after the create
resumes by re-issuing the delete. if the backend cannot host both at once (a
uniqueness rule spanning the two types), the create fails and nothing is
deleted; delete the old object in one run and declare the new one in the next.

## designing keys

keys locate and adopt, so design them the way the backend scopes uniqueness.
an interface named `eth0` exists on every device, so a name-only key collides
as soon as a second device appears; the identity-relevant locator is
`(device, name)`:

```yaml
dcim.interface:
  key:
    device: {type: ref, target: dcim.device}
    name: {type: string}
```

a ref-typed key field holds the target's uid, and the adapter resolves
ref-keyed identity within a single read. renaming the parent changes no uid
and cascades nothing.
