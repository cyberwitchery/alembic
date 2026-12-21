# netbox adapter

the netbox adapter maps alembic ir objects to netbox endpoints dynamically. it uses the
`core/object-types` endpoint to resolve a `type` like `dcim.site` into its REST endpoint
and supported feature set.

## supported versions

the adapter is built for netbox 4.x. the weekly e2e workflow (`.github/workflows/e2e.yml`,
`scripts/e2e_netbox_infrahub.sh`) runs against `docker.io/netboxcommunity/netbox:v4.7.4`,
which is the version it is validated against. use that pin when reporting a compatibility issue.

- the contract that pins a version is the `object_types.rest_api_endpoint` mapping documented below: every object type resolves to exactly one endpoint, so an endpoint rename or removal breaks observe and plan against this pin.
- a netbox release that adds a required field for any supported type, renames or removes an existing rest endpoint, or drops a feature advertised in the `features` set is incompatible with v4.7.4. report it as such rather than assuming it works.
- validate the change against `docker.io/netboxcommunity/netbox:v4.7.4` before filing the report; only call it an incompatibility once it fails there too, so a local setup difference does not masquerade as a netbox regression.

## object types and endpoints

- the adapter uses `object_types.rest_api_endpoint` for each type.
- a type is named `<app_label>.<model>`, as netbox reports it: `ipam.ipaddress`
  reads from `ipam/ip-addresses/`, `virtualization.vminterface` from
  `virtualization/interfaces/`.
- if a type has no REST endpoint in netbox, apply/observe will fail unless the
  netbox custom objects plugin is installed (see below).

## field mapping

- field routing is schema-driven: native fields are sent directly, and known custom fields are
  bundled under `custom_fields`.
- `tags` in `fields` should be a list of strings; the adapter expands them to netbox tag inputs.
- nested references should be provided as alembic uids (string UUIDs). the adapter resolves those
  to backend integer ids before sending requests, including refs nested in list and map fields.
- if a referenced uid cannot be resolved (not in state or created earlier in the same apply),
  apply fails with a missing reference error.
- on observe, a ref-typed field holds the backend id netbox returned, and the engine turns
  it into the uid of that object (`docs/engine.md`). a nested object names its type by its
  `url`, ahead of the target the schema declares.
- a generic foreign key (an ip's `assigned_object`, a cable's terminations) is observed as
  a ref to the type its content type names, and is left out when the schema does not
  declare that type.
- create and update bodies carry the key fields along with the rest.
- apply sends creates, updates and deletes of one type in bulk requests of up to 100 objects,
  which netbox writes all or nothing. a batch netbox refuses is sent again one object at a time.

## keys and matching

- keys are used to bootstrap state when no mapping exists.
- a key is the object's key fields, as netbox returned them when observing.
- key fields are used as query filters when resolving backend ids for updates/deletes.
  a delete whose key matches no object has nothing left to delete.
- key matching uses the canonical JSON form of the key map.

## custom fields and tags

- observe flattens `custom_fields` and `tags` into `fields` for diffing and import.
- on apply, custom fields and tags are only sent when the object type advertises support
  via the `features` set.
- provisioning creates missing custom fields on apply and converges existing ones;
  the schema preview reports both.
- a declared `pattern:` on a text-typed field is provisioned as the custom field's
  `validation_regex`, and a declared `format:`, or the format a `uuid`, `cidr`, `prefix`,
  `mac` or `slug` type carries, is provisioned the same way when no `pattern:` overrides
  it, so the backend enforces them too. a field the backend already has is
  converged onto the properties alembic declares: `description` and
  `validation_regex` are patched when they differ from the schema, and `required`
  is set when the schema declares it. a `required: false` reads the same as an
  omitted one, so `required` is only ever tightened, never relaxed. nothing else is
  written -- the field's type is left alone, and a property the schema does not
  declare keeps whatever the backend holds. one backend field can carry several
  content types: when two declared types share one, a property only one of them
  declares is taken as declared, since the other is silent about it rather than
  opposed to it, so the silent type's objects are held to that constraint at the
  backend too. two that declare the same property differently cannot both be
  honoured, so the run fails naming both rather than writing two patches to one
  field. the type is checked the same way though it is never written, since the
  field has only one. a declared `required: false` is silent in that sense, so
  `required` is their union: a field the two disagree about is required for both.
  a shared field is only ever one netbox already attaches to both types, because
  alembic's own create carries a single content type, so a field netbox holds
  against only one of the two declared types is not converged for the other and
  that declaration's create is rejected as a duplicate name. the schema preview
  reports the same updates under `provision.updated_fields`, each naming the
  property and both sides (`dcim.site.tier: validation_regex "" -> "^[a-z]+$"`),
  so an update to a field this run did not create is read before it is written.
- tags the applied objects reference but the backend lacks are created at apply, not
  during schema provisioning. a successful apply lists them in `provision.created_tags`;
  a tag that already existed is not listed. they are created before the ops, so an apply
  that fails afterwards leaves a tag no report names, in that run or the resumed one.

a declared type is provisioned as the netbox custom field type below, on both paths.
`ref` and `list_ref` are never provisioned as native custom fields; on a custom object
type they become `object` and `multiobject`. `enum` and `list` of `enum` are `select`
and `multiselect` on a native custom field only: a custom object field still holds them
as `text` and `json`.

| declared | netbox |
| --- | --- |
| `string`, `uuid`, `time`, `ip_address`, `cidr`, `prefix`, `mac`, `slug` | `text` |
| `text` | `longtext` |
| `int` | `integer` |
| `float` | `decimal` |
| `bool` | `boolean` |
| `date` | `date` |
| `datetime` | `datetime` |
| `enum` | `select` |
| `list` of `enum` | `multiselect` |
| `json`, `list`, `map` | `json` |

netbox keeps a select's values in a named custom field choice set, so a `select` is
created referencing the set named after the field, whose choices are the declared values
in declaration order, each its own label. a set by that name that already exists is
adopted rather than duplicated. choices converge additively: a declared value the set
lacks is appended to it, and a value the set has that the model does not declare is left
alone, because core rejects an undeclared enum value before a write reaches netbox. a
field the backend already has converges through whichever set it references, and the
schema preview names the values it would add (`dcim.site.tier: choices + ["colo"]`).
one field name is one set, so two types sharing it must declare the same values in the
same order, or the run fails naming both.

for example, a site field declared as an enum:

```yaml
dcim.site:
  key: [slug]
  fields:
    name: {type: string}
    slug: {type: slug}
    fabric_tier:
      type: enum
      values: [core, edge, colo]
```

`apply --provision` against netbox 4.7.4 creates the set `fabric_tier` with the choices
`core`, `edge` and `colo`, and a `select` field over it:

```
provision: 1 fields created
  created dcim.site.fabric_tier
```

netbox then refuses a value outside the set, written through its api:
`Invalid choice (bogus) for choice set fabric_tier.` adding `transit` to `values`
previews as `would update dcim.site.fabric_tier: choices + ["transit"]`, and
provisioning appends it to the set.

choices are added only to a field netbox holds as a `select` or `multiselect`. a field
declared an `enum` after it was created as another type is left alone and the run warns
naming both types: a live field is never retyped. its `required` and `description` still
converge, and a declared `pattern:` or `format:` is not provisioned on a `select`:
netbox enforces `validation_regex` on text fields only, and the choices are the
constraint.

## custom objects (netbox custom objects plugin)

if the schema includes types that are not present in netbox core object types, the adapter
will provision them as custom objects on `apply` using the netbox custom objects plugin:

- creates custom object types for missing schema types
- refuses, at plan as at apply, a custom object field name netbox would reject: only
  letters, digits and `_` are allowed
- creates custom object type fields for the schema's fields, carrying the same
  `description`, `required` and `validation_regex` a native custom field carries
- converges a field the type already has onto those three, additively as above: the
  field's type is left alone, and a property the schema does not declare keeps
  whatever the backend holds. a key field is required whatever the schema says. a
  custom object field answers one declaration, so there is no shared-field case to
  reconcile here. the preview and the apply report the updates under
  `provision.updated_object_fields`
- the custom object type name is the schema type name lowercased with every run of
  non-alphanumerics replaced by `_`, so two declared types that collapse to one name
  (`custom.asset_tag` and `custom.asset.tag`) fail the run rather than sharing a type.
  a backend type belongs to whichever declared type produces its name, so renaming a
  declaration into the same custom object type name keeps the type it owns
- applies objects via `/api/plugins/custom-objects/<custom-object-type>/`

this requires the `netbox-custom-objects` plugin and its REST API endpoints to be available.

## known limitations

- netbox endpoints that do not accept patch or custom field payloads will return errors on apply.
