# inventory

an inventory is a data-model file: a `schema` block plus `objects`. alembic
consumes yaml or json (yaml recommended). this is the authored source of truth;
it is also what `import` writes when it observes a backend.

## inventory format

```yaml
include:
  - other.yaml
imports:
  - more.yaml
schema:
  types:
    dcim.site:
      key:
        slug: { type: slug }
      fields:
        name: { type: string }
        slug: { type: slug }
objects:
  - uid: "..."
    type: dcim.site
    key:
      slug: "fra1"
    attrs:
      name: "FRA1"
      slug: "fra1"
  - uid: { v5: { type: dcim.site, stable: ber1 } }
    type: dcim.site
    key:
      slug: "ber1"
```

- `schema` is required, here or in an included file; `objects` is optional and
  defaults to empty.
- `include` and `imports` are optional and equivalent.
- `scope` is optional (see below).
- a top-level key other than these five is a parse error, not a silent no-op.
- paths in `include/imports` are resolved relative to the current file.
- files are loaded once (deduplicated by canonical path).

a `uid` is a uuid string or `{ v5: { type, stable } }`, which loads as
`uid_v5(type, stable)`: the uid a map spec's `v5:` mints for the same pair (see
`docs/map.md`). the same expression works where the schema declares a ref (a
ref key or attr, a `list_ref`, refs nested in `list`/`map` attrs), so an object
and its references name one uid without writing the uuid out. both values are
literal strings; a `json` attr holding a `v5` key stays json. quote a uuid of
only digits: unquoted, yaml reads it as a number.

the same goes for any string that looks like a number, `017` and `1_000`
included, so quote a tag or serial made of digits. only `true` and `false` are
booleans (`no` and `on` are strings), a quoted value is always a string, and a
duplicate key is an error.

## schema

an inventory defines its schema metadata alongside its objects, or includes a
file that does.

```yaml
schema:
  types:
    services.vpn:
      key:
        vpn: { type: slug }
      fields:
        name: { type: string, required: true }
        peers: { type: list, item: { type: json } }
```

string fields can optionally use `format` and/or `pattern`:

```yaml
fields:
  slug: { type: string, format: slug }
  name: { type: string, pattern: "^[A-Z0-9-]+$" }
```

## scope

an optional top-level `scope:` block states what the inventory asserts
completeness over, per type. delete detection (`--allow-delete`) and the drift
report's `extra` category are defined inside it: only observed objects matching
an entry are candidates. types without an entry carry no completeness assertion
at all. without the block, the inventory is complete over every declared type,
the historical behavior.

```yaml
scope:
  dcim.site:
    slug: ["fra1", "fra2"]   # a value or list of values, matched on key fields
  dcim.device: {}            # every device
```

an entry constrains key fields by exact value; an empty entry covers the whole
type. constraint values are scalars — an array always reads as a list of
allowed values, never as one array-valued constraint, so a `json`-typed key
holding composite values can only be scoped whole-type. a scope type must be
declared in the schema, a scope field must be one of that type's key fields,
and the values must be ones the field could hold — a `map` that renames a
scoped type therefore fails its output validation instead of silently orphaning
the entry (`map` carries `scope:` through verbatim). a `map` that changes a
scoped key's value, or the uid a ref-typed entry names, does orphan it: restate
the scope. a ref-typed key field is constrained by the target's uid, written
out as a uuid (not `{ v5: ... }`), which need not name an object the inventory
manages.

scope bounds delete authority and the `extra` category, not management: a
declared object outside the scope still converges as a create or update. this
lets two inventories share one backend — each declares its own objects, scopes
itself to them, and `--allow-delete` from either no longer plans the neighbor's
objects as deletes. it does not bound `apply --provision --allow-delete`, which on
netbox deletes the custom object types a schema leaves out (`docs/netbox.md`,
custom objects). across `include` files, disjoint scope types merge and a
type scoped twice is an error, the way schemas merge.

## json input

json is supported when the file extension is `.json`.

## guidelines

- `uid` is the object's identity, assigned once (see `docs/identity.md`).
- keep `key` human-readable; renaming a key is an ordinary update, since
  identity lives in the uid, as long as `attrs` carries the key field too. key
  *design* still matters: mirror how the backend scopes uniqueness (an
  interface is `(device, name)`, not `name`).
- keys are canonicalized as JSON for matching and sorting.
- never include backend ids in `attrs`.
- `import` writes only schema-declared attrs; any field the schema does not declare, server-computed (e.g. `last_updated`) or not, is dropped with a warning per type.
