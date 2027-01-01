# netbox adapter

the netbox adapter maps alembic ir objects to netbox endpoints dynamically. it uses the
`core/object-types` endpoint to resolve a `type` like `dcim.site` into its REST endpoint
and supported feature set.

## supported versions

the adapter is built for netbox 4.x, and needs a release whose `core/object-types` reports
`rest_api_endpoint`. the weekly e2e workflow (`.github/workflows/e2e.yml`,
`scripts/e2e_netbox_infrahub.sh`) runs against `docker.io/netboxcommunity/netbox:v4.7.4`,
which is the version it is validated against. use that pin when reporting a compatibility issue.

- the contract that pins a version is the `object_types.rest_api_endpoint` mapping documented
  below: the adapter reads every type's endpoint from there, so it follows an endpoint that
  moved, while a renamed type, or one that lost its endpoint, breaks observe and plan.
- a netbox release that adds a required field for any supported type, renames a type, removes
  its rest endpoint, or drops a feature advertised in the `features` set is incompatible with
  v4.7.4. report it as such rather than assuming it works.
- validate the change against `docker.io/netboxcommunity/netbox:v4.7.4` before filing the report; only call it an incompatibility once it fails there too, so a local setup difference does not masquerade as a netbox regression.

## credentials

the adapter requires `NETBOX_URL`, the base url of the netbox instance, and `NETBOX_TOKEN`,
a valid api token, from the environment or a backend config file:

```yaml
backend: netbox
url: https://netbox.example.com
token: nbt_xxx_replace_me
```

## object types and endpoints

- the adapter uses `object_types.rest_api_endpoint` for each type.
- a type is named `<app_label>.<model>`, as netbox reports it: `ipam.ipaddress`
  reads from `ipam/ip-addresses/`, `virtualization.vminterface` from
  `virtualization/interfaces/`.
- if a type has no REST endpoint in netbox, apply/observe will fail unless the
  netbox custom objects plugin is installed (see below).

## attrs mapping

- field routing is schema-driven: native fields are sent directly, and known custom fields are
  bundled under `custom_fields`.
- `tags` in `attrs` should be a list of strings; the adapter expands them to netbox tag inputs.
- nested references should be provided as alembic uids (string UUIDs). the adapter resolves those
  to backend integer ids before sending requests, including refs nested in list and map fields.
- if a referenced uid cannot be resolved (not in state or created earlier in the same apply),
  apply writes the other creates and updates and then fails with `unresolved references`.
- a ref field netbox does not have fails the plan (`ipam.prefix has no field site: netbox would
  drop it on write`), since `ref` fields are never provisioned on a native type.
- apply sends creates, updates and deletes of one type in bulk requests of up to 100 objects,
  which netbox writes all or nothing. a batch netbox refuses is sent again one object at a time.
- a create without a usable answer (a timeout, a `502` or `504` from a proxy), in bulk or alone,
  may have been written, so it is not sent again. apply reads the type back, matches the objects by
  key as `plan` does and adopts them. if they are not there, netbox may still be at work on the
  request, and apply stops. once netbox is done, run the same apply again, without
  `--no-stale-check`: its stale check finds what was made, and apply adopts it and sends the other
  creates one at a time. under a `--no-adopt` plan apply stops even if the objects are there, since
  they may be somebody else's, and the same apply would create them again. so look for them on
  netbox first: if they exist, plan again without `--no-adopt`, and if not, run the same apply
  again.

## generic foreign keys

netbox writes a generic foreign key (an ip address's `assigned_object`, a prefix's `scope`)
as a content type and an id. declare it as one `ref` under that name, or as a `list_ref`
for a cable's `a_terminations` and `b_terminations`; the content type follows from the
ref's target:

```yaml
ipam.ipaddress:
  key: {address: {type: string}}
  fields:
    address: {type: string}
    assigned_object: {type: ref, target: dcim.interface}
```

a ref has one target, so one declaration covers one kind of object.

## keys and matching

- keys are used to bootstrap state when no mapping answers.
- keys are structured maps; the adapter uses the schema key fields when observing objects.
- updates and deletes go by backend id. when netbox refuses a create as a conflict, and for an
  update or delete that carries no id, apply reads the type and looks for the object with
  exactly the declared key, as `plan` does. if a refused create has none, netbox's reason is
  the error.
- key matching uses the canonical JSON form of the key map.

## custom fields and tags

- observe flattens `custom_fields` and `tags` into `attrs` for diffing and import.
- whether a type takes custom fields and tags is what its `features` say. tags on a type
  without them fail the apply (`<type> does not support tags`). a field netbox does not know
  on a type without custom fields is not provisioned, and netbox ignores it on write, so it
  shows as a change on every plan: do not declare it.
- `apply --provision` creates missing custom fields and converges existing ones;
  the schema preview reports both.
- a field is native when the endpoint's `OPTIONS` metadata, or an existing object, shows it.
  netbox gives the metadata only to a token that may create there. without either, `plan`
  reports `schema preview failed: cannot tell which fields of <type> are netbox's` and
  `apply` fails.
- a declared `pattern:` on a text-typed field is provisioned as the custom field's
  `validation_regex`, and a declared `format:`, or the format a `uuid`, `cidr`, `prefix`,
  `mac` or `slug` type carries, is provisioned the same way when no `pattern:` overrides it,
  so the backend enforces them too. a field the backend already has is converged onto the
  properties alembic declares: `description` and `validation_regex` are patched when they
  differ from the schema, and `required` is set when the schema declares it. a
  `required: false` reads the same as an omitted one, so `required` is only ever tightened,
  never relaxed. nothing else is written -- the field's type is left alone, and a property
  the schema does not declare keeps whatever the backend holds. one backend field can carry
  several content types: when two declared types share one, a property only one of them
  declares is taken as declared, since the other is silent about it rather than opposed to
  it, so the silent type's objects are held to that constraint at the backend too. two that
  declare the same property differently cannot both be honoured, so the apply fails naming
  both rather than writing two patches to one field, and `plan` reports
  `schema preview failed`. the type is checked the same way though it is never written, since
  the field has only one. a declared `required: false` is silent in that sense, so `required`
  is their union: a field the two disagree about is required for both. a shared field is only
  ever one netbox already attaches to both types, because alembic's own create carries a
  single content type: a field new to both, or one netbox holds against only one of them, is
  created for the first and rejected as a duplicate name for the other, on every run. attach
  the second type to the field in netbox first. the schema preview and the apply report list
  the same updates under `updated_fields`, each naming the property and both sides
  (`dcim.site.tier: validation_regex "" -> "^[a-z]+$"`), so an update to a field this run did
  not create is read before it is written.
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
same order, or the apply fails naming both.

for example, a site field declared as an enum:

```yaml
dcim.site:
  key: {slug: {type: slug}}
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
converge, and a declared `pattern:` or `format:` is not provisioned on a `select`: the
choices are the constraint.

## custom objects (netbox custom objects plugin)

if the schema includes types that are not present in netbox core object types, `apply
--provision` provisions them as custom objects using the netbox custom objects plugin:

- creates custom object types for missing schema types. a misspelled core type is one, so
  read the schema preview before you provision
- deletes the custom object types and fields alembic created that the schema no longer
  declares, with their objects. the preview lists them, and `apply` refuses them without
  `--allow-delete`. the inventory's `scope:` does not bound this: inventories that share
  one netbox each have to declare all of its custom object types, or each plans the
  others' as deletes
- refuses a custom object field name netbox would reject, as `schema preview failed` at
  plan and an error at apply: only letters, digits and `_` are allowed
- creates custom object type fields for schema keys + fields, carrying the same
  `description`, `required` and `validation_regex` a native custom field carries
- converges a field the type already has onto those three, additively as above: the
  field's type is left alone, and a property the schema does not declare keeps
  whatever the backend holds. a key field is required whatever the schema says. a
  custom object field answers one declaration, so there is no shared-field case to
  reconcile here. the preview and the apply report list the updates under
  `updated_object_fields`
- leaves out `id`, `url`, `display`, `custom_object_type`, `created`, `last_updated` and
  `tags`, which every custom object already has
- the custom object type name is the schema type name lowercased with every run of
  non-alphanumerics replaced by `_`, so two declared types that collapse to one name
  (`custom.asset_tag` and `custom.asset.tag`) fail the run rather than sharing a type.
  a backend type belongs to whichever declared type produces its name, so renaming a
  declaration into the same custom object type name keeps the type it owns
- applies objects via `/api/plugins/custom-objects/<custom-object-type>/`

this requires the `netbox-custom-objects` plugin and its REST API endpoints to be available.
the e2e workflow installs `netboxlabs-netbox-custom-objects` 0.6.1.

## known limitations

- netbox endpoints that do not accept patch or custom field payloads will return errors on apply.
