# nautobot adapter

the nautobot adapter maps alembic ir objects to nautobot REST endpoints. it uses the
`extras/content-types` endpoint to resolve a `type` like `dcim.device`, and the openapi
schema for the endpoint that type reads from.

## supported versions

the weekly e2e workflow (`.github/workflows/e2e.yml`, `scripts/e2e_nautobot.sh`) runs
against `ghcr.io/nautobot/nautobot:3.2.8`, which is the version the adapter is validated
against. nautobot.rs v0.12.0, the client release alembic builds on, runs its integration
ci against the same image. use that pin when reporting a compatibility issue.

## object types and endpoints

- the adapter resolves `type` names (e.g. `dcim.device`) to nautobot content types.
- it maps these to endpoints like `/api/dcim/devices/`: the route whose list response
  is the model's serializer (nautobot.rs `object_types()`). a type no route serves is
  unsupported, and a schema nautobot cannot render fails the run.
- unlike netbox, nautobot uses UUIDs for all identifiers. alembic stores these as string
  `BackendId` values.
- apply sends updates of one type in bulk requests of up to 25 objects, and deletes in requests
  of up to 10. a batch nautobot refuses, or updates only in part because an object is gone, is
  sent again one object at a time.
- a create without a usable answer is not sent again, as on netbox (`docs/netbox.md`).
- creates go one at a time: nautobot does not check the objects of a bulk create against each
  other, so it would save two that conflict.
- plan and apply read objects bound in state by id, up to 25 in a request, so a request stays
  within the 4096 bytes nautobot's docker image takes.

## credentials

the adapter requires:
- `NAUTOBOT_URL`: the base URL of the nautobot instance.
- `NAUTOBOT_TOKEN`: a valid API token.

these can be provided via environment variables or a backend config file, for example:

```yaml
backend: nautobot
url: https://nautobot.example.com
token: nautobot_xxx_replace_me
```

## attrs mapping

- field routing is schema-driven: native fields are sent directly, and known custom fields are
  bundled under `custom_fields`.
- `tags` in `attrs` should be a list of strings; the adapter sends each as a tag input naming it,
  and reads an object's tags back by name.
- nested references should be provided as alembic uids (string UUIDs). the adapter resolves those
  to nautobot UUIDs before sending requests, including refs nested in list and map fields.

## generic foreign keys

nautobot writes a generic foreign key as two fields, a content type and an id
(`termination_a_type` + `termination_a_id` on a cable, `assigned_object_type` +
`assigned_object_id`), and reads them back the same way. declare both halves:
the type as a `string` holding the content type, the id as a `ref` to the type
it points at. the id half resolves like any ref, a uid on write and back to the
uid on read:

```yaml
dcim.cable:
  key: {label: {type: string}}
  fields:
    label: {type: string}
    status: {type: ref, target: extras.status}
    termination_a_type: {type: string}
    termination_a_id: {type: ref, target: dcim.interface}
    termination_b_type: {type: string}
    termination_b_id: {type: ref, target: dcim.interface}
```

a ref has one target, so one declaration covers one kind of end: a cable
between interfaces here. netbox's `a_terminations`/`b_terminations` lists have
no nautobot field and are refused at plan; reshape them in a map.

## custom fields and tags

- observe flattens `custom_fields` and `tags` into `attrs` for diffing and import. nautobot
  returns an object's tags as briefs carrying only an id, so a read that meets one lists the
  tags once to name them.
- `apply --provision` creates missing custom fields and converges existing ones;
  the schema preview reports both.
- a declared `pattern:` on a text-typed field is provisioned as the custom field's
  `validation_regex`, and a declared `format:`, or the format a `uuid`, `cidr`, `prefix`,
  `mac` or `slug` type carries, is provisioned the same way when no `pattern:` overrides
  it, so the backend enforces them too. a field the backend already has is converged onto
  the properties alembic declares: `description` and `validation_regex` are patched when
  they differ from the schema, and `required` is set when the schema declares it. a
  `required: false` reads the same as an omitted one, so `required` is only ever
  tightened, never relaxed. nothing else is written -- the field's type is left alone, and
  a property the schema does not declare keeps whatever the backend holds. one backend
  field can carry several content types: when two declared types share one, a property
  only one of them declares is taken as declared, since the other is silent about it
  rather than opposed to it, so the silent type's objects are held to that constraint at
  the backend too. two that declare the same property differently cannot both be honoured,
  so the apply fails naming both rather than writing two patches to one field, and `plan`
  reports `schema preview failed`. the type is checked the same way though it is never
  written, since the field has only one. a declared `required: false` is silent in that
  sense, so `required` is their union: a field the two disagree about is required for
  both. a shared field is only ever one nautobot already attaches to both types, because
  alembic's own create carries a single content type: a field new to both, or one nautobot
  holds against only one of them, is created for the first and rejected as a duplicate key
  for the other, on every run. attach the second type to the field in nautobot first. the
  schema preview and the apply report list the same updates under `updated_fields`, each
  naming the property and both sides
  (`dcim.site.tier: validation_regex "" -> "^[a-z]+$"`), so an update to a field this run
  did not create is read before it is written.
- tags the applied objects reference but the backend lacks are created at apply, not
  during schema provisioning, for the content types of the objects that name them. a tag
  that already exists is left as it is, and nautobot refuses to assign it to an object
  whose content type it does not list. a successful apply lists the tags it created in
  `provision.created_tags`; a tag that already existed is not listed. they are created
  before the ops, so an apply that fails afterwards leaves a tag no report names, in that
  run or the resumed one.

a declared type is provisioned as the nautobot custom field type below. `ref` and
`list_ref` are never provisioned as custom fields.

| declared | nautobot |
| --- | --- |
| `string`, `text`, `uuid`, `time`, `ip_address`, `cidr`, `prefix`, `mac`, `slug` | `text` |
| `int` | `integer` |
| `float` | `json` |
| `bool` | `boolean` |
| `date` | `date` |
| `datetime` | `datetime` |
| `enum` | `select` |
| `list` of `enum` | `multi-select` |
| `json`, `list`, `map` | `json` |

nautobot has no decimal custom field type, so a `float` is stored as `json` to keep it a
number: a text field reads back quoted, which fails validation on `import`.

a `select` is created with one choice per declared value, weighted in declaration order.
choices converge additively on a field the backend already has: a declared value the
field lacks is posted at the weight its declared position implies, which can tie an
existing choice's weight, and nautobot orders those itself. a choice the backend has and
the model does not declare is left alone, because core rejects an undeclared enum value
before a write reaches nautobot: an extra one is inert, a missing one is fatal. two types
sharing one field must declare the same values in the same order, or the apply fails
naming both. a run that failed partway through the choices posts the rest on the next run.

choices are posted only to a field nautobot holds as a `select` or `multi-select`. a
field declared an `enum` after it was created as another type is left alone and the run
warns naming both types: a live field is never retyped, so nothing would read the choices
back. its `required` and `description` still converge, and nothing else does: a declared
`pattern:` reaches nautobot as `validation_regex` on a text-typed field only.

a declared `pattern:` or `format:` is not provisioned on a `select`: the choices are the
constraint.

## custom objects

nautobot does not expose a core api for dynamic custom object types. schema types must
exist as nautobot content types (core or app-provided). unknown types will error on
observe/apply.
