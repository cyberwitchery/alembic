# ir

alembic lets you define your own vendor-neutral data model. all objects share a common envelope and are typed by an explicit `type` string. types are user-defined and must be described with a schema.

## object envelope

every object is represented as:

```yaml
uid: "<uuid>"
type: "<type name>"
fields:
  <field>: <value>
```

- `uid`: the object's identity (uuid), assigned once and never recomputed; see `docs/identity.md`. never use backend ids in input files.
- `type`: canonical type id for the object (any string).
- `fields`: the object's values. the schema says what each one is, and which of them make up the key.
- `type` may also be spelled `kind`; no other key is accepted, so a typo'd `fields` is a parse error rather than an object that silently has none.

an object carries no types of its own. the schema holds the types and the object holds the values, and alembic joins the two once, when it loads the file (see the tree, below).

## schema

schemas define field types, reference targets and each type's key, so the engine can validate payloads and relationships.

```yaml
schema:
  types:
    dcim.site:
      key: [slug]
      fields:
        name: { type: string, required: true }
        slug: { type: slug }
    dcim.device:
      key: [name]
      fields:
        name: { type: slug }
        site: { type: ref, target: dcim.site, required: true }
        role: { type: string }
        device_type: { type: string }
```

a type block takes `key` and `fields` only; anything else is a parse error. `key` lists the names of the fields that locate an object when no state mapping exists (see matching semantics); each is declared under `fields` like any other field.

supported field types include scalar types (string, text, int, float, bool, uuid, date, datetime, time), network types (ip_address, cidr, prefix, mac, slug), structured types (list, map, json, enum), and typed references (`ref`, `list_ref`).

### field schema

a field declares `type` plus optional metadata:

- `required`: the field must be present.
- `nullable`: a null value is accepted; without it a null is an error.
- `format`, `pattern`: string constraints.
- `description`: passed through when an adapter provisions the field (netbox and nautobot custom fields, infrahub attributes and relationships).

```yaml
fields:
  slug: { type: string, format: slug }
  hostname: { type: string, pattern: "^[a-z0-9-]+$" }
  comment: { type: text, nullable: true, description: "operator note" }
```

`format` supports: `slug`, `ip_address`, `cidr`, `prefix`, `mac`, `uuid`.

a `uuid`, `cidr`, `prefix`, `mac` or `slug` type already checks its own format, and
a `date`, `datetime` or `time` type checks rfc 3339 (below), so a `format:` on one
has to agree with it. `{type: cidr, format: cidr}` restates the type and `{type:
cidr, format: prefix}` names the same check, but `{type: mac, format: uuid}` is
refused at load rather than failing per object. no format is the rfc 3339 check, so
any `format:` on a `date`, `datetime` or `time` field is refused. a `pattern:`
narrows instead, and both apply. a backend that provisions a `validation_regex`
installs one regex, not two (see `docs/netbox.md`), so a narrowed field stays
stricter in alembic than in the backend.

a `date`, `datetime` or `time` value is rfc 3339: `2026-08-01`, `22:00:00` (fractional seconds optional), and the two joined by `T` with an optional `Z` or `+HH:MM` offset (`2026-08-01T22:00:00Z`). the separator is accepted in either case, the offset is optional, so a naive `2026-08-01T22:00:00` is valid, and digits are ascii. the calendar is checked too, not only the shape, so `2026-02-30` and `2026-13-01` are errors, and `0001-01-01` and `9999-12-31` are valid.

this is one canonical shape rather than the union of what the backends parse, so it is tighter than some of them: a backend that also takes `2026-8-1`, `22:00`, a space separator or `+0200` will not see those from alembic. three values rfc 3339 itself permits are refused, because no backend column holds them: a leap second (`23:59:60`), year `0000`, and a lowercase zone (`2026-08-01T22:00:00z`, where only the separator may be lowercase).

`nullable` also shapes provisioned schema: the django adapter emits `null=True`. it does the same for any non-text field that is not `required`, since a django column without `null=True` is NOT NULL whatever the form layer says. optional text fields hold the empty string instead, and optional `json`/`list`/`map` fields get `default=dict`/`default=list`.

composite types take a further mandatory key alongside `type`: `list` takes `item`, `map` takes `value`, `enum` takes `values`, `ref` and `list_ref` take `target`.

```yaml
fields:
  peers: { type: list, item: { type: json } }
  labels: { type: map, value: { type: string } }
  status: { type: enum, values: [active, planned, staged] }
  site: { type: ref, target: dcim.site }
```

an `enum` is checked against `values` before any write. a backend that provisions it
as a choice field (netbox and nautobot custom fields, see `docs/netbox.md` and
`docs/nautobot.md`) enforces it too, but only ever adds choices, so a value dropped
from `values` stays valid in the backend and the field stays stricter in alembic than
in the backend.

a field declaration takes those metadata keys plus the one param its type requires; anything else is a parse error, so a typo'd `required` or `pattern` is reported rather than dropping the constraint it declares.

list and map elements are validated as required and non-nullable, so a null inside a list is rejected whatever the field declares.

### key field rules

a key is a non-empty list of names, each naming a field declared under `fields` and none of them twice. a key field feeds uid derivation (see `docs/map.md`, uid), which constrains its declaration:

- it may not be `nullable`: a null has no identity form.
- it may not be a composite type (`list`, `list_ref`, `map`): there is no scalar identity form.
- `required` is not consulted; key fields are mandatory.

all of these are schema-load errors, raised before any object is read. a `key` written as a map is one too: the key names fields, it does not declare them.

## relationships

a reference is the uid of the object it points at, written as a string in a field the schema declares as `ref` or `list_ref`. the target has to exist and be of the declared type.

```yaml
objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.site
    fields:
      name: "FRA1"
      slug: "fra1"
  - uid: "00000000-0000-0000-0000-000000000002"
    type: dcim.device
    fields:
      name: "leaf01"
      site: "00000000-0000-0000-0000-000000000001"
```

## the tree

loading joins every object with its type: each value is read once, by the type its field declares, into a tree of typed values. a `ref` field holds a reference, not a string that happens to be a uuid, an `int` field holds an integer whether the file wrote `1` or the backend answered `1.0`, and a field the schema does not declare is an error. each node also carries what the later stages need of its type: its name, the names of its key fields and the names of its required fields. everything after the load (`map`, planning, the plan file, what an adapter is handed) works on that tree and never looks a type up again. `import` and `map` answer a tree too, and an inventory file is how one is written down: each value in its plain form, so a float written `3` comes back as `3.0`.

a backend read is joined the same way, with one difference: its references hold backend ids. the engine turns them into uids through the state store before anything is compared (see `docs/identity.md`).

the tree is also what leaves the process. a plan file and the external adapter protocol write each value with its type, as `null` or a one-key map:

| value | written as |
| --- | --- |
| bool | `{"bool": true}` |
| int | `{"int": 42}` |
| float | `{"float": 0.5}` |
| any string-shaped type (string, slug, cidr, date, enum, ...) | `{"str": "fra1"}` |
| json | `{"json": <any json>}` |
| list, list_ref | `{"list": [<value>, ...]}` |
| map | `{"map": {"<name>": <value>}}` |
| ref | `{"ref": {"type": "dcim.site", "id": "<uid>"}}` |

inventories stay untagged: an authored file never states a type the schema already holds.

## matching semantics

- primary match: state store mapping (`uid` -> backend id)
- fallback match: the key, which is the object's key fields
- keys are canonicalized as stable JSON (sorted map) for matching and sorting; any characters are safe in values
