# map

map is an ir to ir transformation layer. it takes an existing inventory and
re-emits it under a different vocabulary: renaming types and fields, dropping or
deriving values, and rewiring references. it is the migration-between-backends
story made declarative, e.g. `import` from netbox, `map` to an infrahub-shaped
model, then `apply` to infrahub.

a rule selects whole ir objects out of a flat list by their type (with optional
field predicates) and re-emits them, using `${...}` templates with transforms to
reshape their fields.

## running

<!-- ci: no-backend -->
```bash
alembic map -f examples/map-input.yaml --spec examples/map.yaml -o ir.json
```

- `-f` is the input inventory (ordinary ir, as produced by `import`).
- `--spec` is the map specification.
- `-o` is the transformed ir.

`docs/case-studies/02-nautobot-to-netbox.md` walks through a full cross-backend
migration using these steps.

## shape

```yaml
schema:
  types:
    location.site:
      key: [slug]
      fields:
        slug: { type: slug }
        label: { type: string }
rules:
  - name: sites
    match: "dcim.site"
    emit:
      type: location.site
      fields:
        slug: "${fields.slug}"
        label: "${fields.name|upper}"
```

- `schema` is the target schema. the output inventory is validated against it,
  including reference integrity, before it is written.
- each rule has a `match` selector and either one or more `emit` blocks or
  `emit: passthrough` (see below).
- an emit writes one `fields:` map. which of those fields form the key is the
  target schema's to say: the `key` of the emit's type names them.
- a key a block does not define is a parse error, not a silent no-op, at every
  level of the spec: the top level takes `schema`, `rules`, `objects` and
  `transforms`; a
  rule takes `name`, `match`, `group_by`, `lookups`, `uids` and `emit`; an emit
  takes `type` (or `kind`), `uid` and `fields`; `schema` is the inventory
  schema, down to the keys a field declaration takes (`docs/ir.md`).

## match

`match` is a type-name pattern with optional predicates.

- an exact type name matches that type (`dcim.site`).
- a trailing `*` is a prefix glob (`dcim.*` matches every `dcim.` type); a bare
  `*` matches every type.
- predicates filter the matched objects, e.g. `dcim.device[fields.role=leaf]`.
  quote the selector in yaml when it contains brackets.

predicates address the same dotted namespace as templates (see vars below), so
`[fields.role=leaf]` tests the object's `role` field, a key field like any
other. the operators are `=`, `!=`, existence `[field]`, and absence
`[!field]`; chained predicates are ANDed.

`=`/`!=` compare a field's scalar rendering (a float by its value, so `=3` and
`=3.0` select the same objects), so an absent, null or non-scalar field matches
neither; select on presence with `[field]`, true when present and non-null, or
its complement `[!field]`.

## passthrough

a rule can set `emit: passthrough` instead of an emit block to copy each matched
source object through unchanged. paired with `match: "*"`, it is the terse
"reshape the exceptions, pass the rest through" pattern:

```yaml
rules:
  - name: rename-assignment
    match: ipam.ipaddress
    emit:
      type: ipam.ipaddress
      fields:
        address: "${fields.address}"
        assigned_object: "${fields.assigned_interface}"
  - name: rest
    match: "*"
    emit: passthrough
```

passthrough only emits objects no other rule emitted, so a `match: "*"` catch-all
never collides with a specific rule, whatever the rule order. the passed-through
type's schema is taken from the input, so the target `schema` need only declare
the types you actually reshape; a type it declares keeps that declaration. a
passed-through object is genuinely unchanged: fields and uid. `passthrough`
cannot be combined with `group_by`.

a type that a passed-through type refers to through a `ref` or `list_ref`
(nested in a `list` or `map` too) is carried as well, schema only, and so on
transitively, but only when neither the input nor the output holds any of it.
a type carried only because something refers to it therefore has no objects,
and counts as declared like any other: `--provision` provisions it, and `plan
--allow-delete` deletes every backend object of it unless the input's `scope:`
leaves it out (`docs/inventory.md`). a referenced type whose objects the map
leaves out is not carried, and the output fails validation with `unknown ref
target` unless the target `schema` declares it.

## objects

some objects exist only in the target's vocabulary: nautobot's status objects,
a location type every location points at. no source object models them, and a
rule emits once per matched source, so two sites cannot both emit the one
location type they share. the spec's `objects:` list declares them once each:

```yaml
objects:
  - type: dcim.locationtype
    fields: { name: Site }
    uid: { v5: { type: dcim.locationtype, stable: site } }
rules:
  - name: sites
    match: dcim.site
    uids:
      location_type: { v5: { type: dcim.locationtype, stable: site } }
    emit:
      type: dcim.location
      fields:
        name: "${fields.name}"
        location_type: "${uids.location_type}"
```

an entry takes the keys an emit does and renders with no source vars, so it
holds literal values. it needs a `uid:`, since rules reach it only through a uid
they can spell: a `v5:` pair both sides derive the same way, as above, or a
literal uuid. its type must be in the target `schema`, like any emit's.

two `objects:` entries can reference each other without hand-deriving that uuid:
on a schema-declared ref field (including `list_ref` and refs nested in
`list`/`map` fields), the same `{ v5: { type, stable } }` expression names the
uid it derives, and the output holds that uid. a rule's emit reads it the same
way, and a literal uuid works too. the interpretation is ref-typed only, so a
`json` field whose value happens to contain a `v5` key stays ordinary json:

```yaml
objects:
  - type: dcim.manufacturer
    fields: { slug: nokia, name: Nokia }
    uid: { v5: { type: dcim.manufacturer, stable: nokia } }
  - type: dcim.devicetype
    fields:
      slug: srlinux
      model: SR Linux
      manufacturer: { v5: { type: dcim.manufacturer, stable: nokia } }
    uid: { v5: { type: dcim.devicetype, stable: srlinux } }
```

## vars

an emit's templates draw on a fixed set of vars derived from the matched source
object, with no `from` extraction step:

- `${uid}` and `${type}`: the source object's uid and type.
- `${fields.<field>}`: a field, key fields included, e.g. `${fields.slug}`.
  nested values are addressable by path, so a source field
  `model: { fabric: ... }` is reachable as `${fields.model.fabric}`. a value reads as
  its type holds it, so a float written `3` renders `3.0`.

## templates

strings support `${var}` substitution and `${var|transform|...}` pipelines
(`upper`, `lower`, `trim`, `slug`, chained left-to-right). a lone `${var}`
preserves the value's type; embedded or transformed vars are coerced to text
(numbers and bools to their natural form), while nulls, arrays, and objects in a
template are an error. `slug` lowercases and collapses non-`[a-z0-9]` runs to a
single `-`. the one exception to the coercion rule: in a field outside the key,
a transformed lone placeholder keeps the transform's typed result (see
transforms below).

## transforms

the built-in four cover renaming-shaped work; everything else is a user-defined
transform, written in [starlark](https://github.com/bazelbuild/starlark) and
loaded from the spec's `transforms:` block:

```yaml
transforms:
  file: ./transforms.star   # or `inline: |` for short ones
```

```python
# transforms.star
ANSIBLE_OS = {
    "ios":   "cisco.ios.ios",
    "nxos":  "cisco.nxos.nxos",
    "eos":   "arista.eos.eos",
}

def cidr_host(v):
    return v.split("/")[0]

def ansible_os(platform):
    if platform not in ANSIBLE_OS:
        fail("no ansible_network_os mapping for platform: " + platform)
    return ANSIBLE_OS[platform]
```

every top-level `def` becomes a transform, used through the same pipeline
syntax: `${fields.primary_ip|cidr_host}`. semantics:

- `${var|name}` resolves `name` against user transforms first, then the built-in
  four, so a user transform may shadow a built-in.
- `${var|name(arg, ...)}` passes literal arguments after the piped value;
  chaining is unchanged, so `${x|f|g(2)}` is `g(f(x), 2)`. literals are quoted
  strings (single or double, with `\\`, `\'`, `\"`, `\n`, `\t` escapes),
  integers, floats, and `true`/`false`, with no variable references.
- typed returns: in a field outside the key a transformed value keeps its
  starlark type (str/int/bool/list/dict mapped to json), so a transform
  returning a dict lands in a `json`-typed field as structured data. a key
  field feeds uid derivation and stays a string: scalar returns are coerced,
  lists and dicts are an error. embedded templates (`"a ${x|f} b"`) coerce to
  text as always.
- `fail("message")` rejects a value; the error surfaces in the usual
  `rule <name>: ... in <context>` shape with a starlark traceback.
- transforms are hermetic: no i/o, no `while`, no recursion, so they terminate
  and map runs stay deterministic. `load()` works but only with relative paths,
  which all resolve against the spec file's directory (transitive loads too).

requires the `starlark` cargo feature on `alembic-engine` (the cli binary ships
with it enabled).

to iterate on a transform without an inventory or backend, evaluate it directly:

```bash
$ alembic map transform --spec map.yaml ansible_os '"nxos"'
"cisco.nxos.nxos"
$ alembic map transform --spec map.yaml cidr_host '"10.0.0.1/24"'
"10.0.0.1"
```

the value (and any extra arguments) are json-encoded; the typed result is
printed as json, and `fail()` exits non-zero with the message.

## uid

identity is the uid alone (see `docs/identity.md`), and map hands it on rather
than recomputing it:

- a **single emit** with no `uid:` inherits the source uid, target-type change
  included: the emitted object is the same logical object in another
  vocabulary, so renaming a key through a map stays an update.
- a **multi-emit** declares every emitted object's uid explicitly, a
  one-element list included, so reshaping `emit:` into a list cannot silently
  change identity. `uid: "${uid}"` marks the continuing object of a split;
  siblings anchor on the source or their own defining value.
- a **group emit** defaults to value identity, minted from the rendered target
  `(type, key)`: an aggregate is its group value.

an explicit `uid:` always wins, in three forms:

```yaml
uid: "${uid}"              # a uuid-string template
uid: target                # mint from the rendered target (type, key)
uid:
  v5:
    type: "net.zone"
    stable: "${uid}#zone"  # a deterministic derivation from the inputs
```

`uid: target` is the deliberate identity break: the emit is a new object keyed
by its target identity, not a translation of its source. it is also the only
spelling that reproduces the canonical mint, since the canonical key form is
not reachable from a template.

## references

references are by uid. under the inherit default a rename moves no uid, so
refs stay valid untouched. when an emit declares a different identity, map
rewrites the references that point at it.

for a 1:1 rule (one emit per matched source), this is automatic: map records
the source-to-target uid for every re-identified object, and a ref in the
output that names a source uid is written as the uid its target became. under
the inherit default nothing moves; it earns its keep when an emit declares a
different identity (`uid: target`, a v5 expression).

## lookups

a `ref`/`list_ref` field holds the uid of another object. a lookup follows that
ref and reads a field off the referenced object, so an emit can pull in a value
from a related object rather than just the matched one.

```yaml
rules:
  - name: devices
    match: "dcim.device"
    lookups:
      status_label:
        ref: "${fields.status}"  # a uid, here the device's status ref
        get: "fields.label"      # field path on the referenced object
    emit:
      type: dcim.device
      fields:
        name: "${fields.name}"
        status: "${lookup.status_label}"
```

each lookup binds `${lookup.<name>}` (mirroring `${uids.<name>}`), usable in
`uids` and `fields`.
lookups are strict: a `ref` that is not a uuid, a uid not present in the input, or
a missing `get` field is an error. lookups resolve against the input inventory, so
the referenced object does not need to be emitted by any rule. this is how a
reference-valued field (a status object) becomes a plain value (its label) in the
target.

## aggregation

a rule with `group_by` buckets its matched objects by the rendered key and emits
once per group (N to 1) instead of once per object. emits then draw on:

- `${group.key}`: the rendered group key.
- `${group.count}`: the number of members.
- `${group.items.<path>}`: each member's value at `<path>`, collected into a list
  in member order (present, non-missing values only). paths use the per-object
  namespace, so `${group.items.fields.vid}` and `${group.items.fields.name}` work.

```yaml
rules:
  - name: vrfs
    match: "ipam.vlan"
    group_by: "${fields.vrf}"
    emit:
      type: ipam.vrf
      fields:
        name: "${group.key}"
        vlans: "${group.items.fields.vid}"
```

grouping `ipam.vlan` objects with `vrf: blue` / `vrf: red` yields one `ipam.vrf`
per vrf, each carrying the list of its members' vids. groups are keyed
deterministically and members keep input order. aggregation is N to 1, so it
never auto-rewires refs; wire any cross-object references through named `uids`.

## multi-emit

a rule may emit a list of objects, fanning one source out into several. because
auto-rewiring is ambiguous when a source becomes many objects, cross-object
references in a multi-emit are wired explicitly through named `uids`: uids
declared once per matched source and referenced as `${uids.name}`.

```yaml
rules:
  - name: fabric
    match: "net.fabric"
    uids:
      site:
        v5:
          type: "location.site"
          stable: "slug=${fields.site}"
    emit:
      - type: location.site
        fields:
          slug: "${fields.site}"
        uid: "${uids.site}"
      - type: net.vrf
        uid: "${uid}"
        fields:
          name: "${fields.vrf}"
          site: "${uids.site}"
```

## composability

map is a pure ir to ir transform, so maps chain: the output of one `map` is a
valid input to the next. each stage validates against its own target schema, so a
chain is a sequence of independently checked translations.

## determinism

- the compiler sorts objects by type name and key (canonical json of the key map).
- the same input and spec yield the same ir and plan order.
- inherited uids come from the input and declared uids are deterministic
  functions of the rule's inputs, so identity is stable across runs, spec
  reorderings, and composed one-to-one maps.
