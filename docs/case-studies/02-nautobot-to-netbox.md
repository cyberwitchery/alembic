# case study: migrate from nautobot to netbox

## goal

move an inventory out of nautobot and into netbox. the two backends do not share
a model: nautobot organizes sites as `dcim.location` keyed by a human name
with no slug, while netbox uses `dcim.site` with a required `slug`, and device
relations point at `location` in one and `site` in the other. so this is not a
straight export/import: there is a translation step in the middle, which is what
`map` is for.

the flow is `import` (nautobot to ir), `map` (ir to ir), `plan` + `apply`
(ir to netbox).

## 1) import from nautobot

run from a checkout of this repo (or point `-f`/`--spec` at your own copies):

<!-- ci: skip needs a live nautobot -->
```bash
BACKEND_CONFIG=/path/to/backend-nautobot.yaml

alembic import -o nautobot-ir.json \
  --backend-config "$BACKEND_CONFIG" \
  -f examples/walkthroughs/nautobot-ir.yaml
```

`-f` is an inventory whose `schema` declares the nautobot-shaped types to observe.
import reads nothing else from it, so the committed ir shown below does the job.
import writes the observed objects to `nautobot-ir.json`. the same ir, trimmed and
shown as yaml for readability
([`examples/walkthroughs/nautobot-ir.yaml`](../../examples/walkthroughs/nautobot-ir.yaml)):

```yaml
schema:
  types:
    extras.status:
      key:
        name: { type: string }
    dcim.location:
      key:
        name: { type: string }
      fields:
        status: { type: ref, target: extras.status }
    dcim.device:
      key:
        name: { type: slug }
      fields:
        status: { type: ref, target: extras.status }
        role: { type: string }
        location: { type: ref, target: dcim.location }
objects:
  - uid: 99999999-9999-9999-9999-999999999999
    type: extras.status
    key:
      name: Active
  - uid: aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa
    type: dcim.location
    key:
      name: "Frankfurt DC1"
    attrs:
      status: 99999999-9999-9999-9999-999999999999
  - uid: bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb
    type: dcim.device
    key:
      name: leaf01
    attrs:
      status: 99999999-9999-9999-9999-999999999999
      role: leaf
      location: aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa
```

note `status` is a *reference* to an `extras.status` object (this is how nautobot
models status), not a plain string. netbox wants a status string, so the map
follows the reference with a lookup.

## 2) map into netbox's vocabulary

the map declares the netbox-shaped target schema and the rules that reshape the
nautobot objects into it
([`examples/walkthroughs/map-nautobot-to-netbox.yaml`](../../examples/walkthroughs/map-nautobot-to-netbox.yaml)).

```yaml
schema:
  types:
    dcim.site:
      key:
        slug: { type: slug }
      fields:
        name: { type: string }
        slug: { type: slug }
        status: { type: string }
    dcim.device:
      key:
        name: { type: slug }
      fields:
        status: { type: string }
        role: { type: string }
        site: { type: ref, target: dcim.site }
rules:
  # dcim.location -> dcim.site, deriving the slug netbox requires from the
  # location's human name, and resolving the status reference to a string.
  - name: locations-to-sites
    match: "dcim.location"
    lookups:
      status_name: { ref: "${attrs.status}", get: "key.name" }
    emit:
      type: dcim.site
      key:
        slug: "${key.name|slug}"
      attrs:
        name: "${key.name}"
        slug: "${key.name|slug}"
        status: "${lookup.status_name|lower}"

  # devices keep their type but the `location` relation becomes `site`. the rule
  # above keeps each location's uid, so this ref already names the new dcim.site.
  - name: devices
    match: "dcim.device"
    lookups:
      status_name: { ref: "${attrs.status}", get: "key.name" }
    emit:
      type: dcim.device
      key:
        name: "${key.name}"
      attrs:
        status: "${lookup.status_name|lower}"
        role: "${attrs.role}"
        site: "${attrs.location}"
```

run it:

<!-- ci: skip maps the ir the nautobot import writes; documented_walkthroughs.rs maps the committed copy -->
```bash
alembic map -f nautobot-ir.json \
  --spec examples/walkthroughs/map-nautobot-to-netbox.yaml -o netbox-ir.json
```

the result is in netbox's vocabulary. the location's name `Frankfurt DC1` becomes
a site with slug `frankfurt-dc1`, and the device's `site` ref points at that site by the
uid the location had:

```json
{
  "type": "dcim.site",
  "key": { "slug": "frankfurt-dc1" },
  "attrs": { "name": "Frankfurt DC1", "slug": "frankfurt-dc1", "status": "active" }
}
{
  "type": "dcim.device",
  "key": { "name": "leaf01" },
  "attrs": { "role": "leaf", "site": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "status": "active" }
}
```

## 3) apply to netbox

netbox requires a device's `role` and `device_type`, both as refs. to stay short, this
map carries `role` as a string and no `device_type`, so a real netbox refuses the
device: map them to a `dcim.devicerole` and a `dcim.devicetype` first.

<!-- ci: skip applies the ir the nautobot import writes -->
```bash
BACKEND_CONFIG=/path/to/backend-netbox.yaml

alembic plan -f netbox-ir.json -o /tmp/plan.json \
  --backend-config "$BACKEND_CONFIG"

alembic apply -p /tmp/plan.json \
  --backend-config "$BACKEND_CONFIG"
```

## notes

- uids are inherited, so the migrated objects carry their identity across the
  translation: the netbox site *is* the nautobot location under one uid, and a
  later rename in either vocabulary stays an update. netbox assigns its own
  backend ids on apply, remembered in netbox's own state file.
- the slug derivation changes the key alone; identity does not move, so the
  device ref is already correct without any rewiring.
- nautobot models `status` as a reference to a status object, while netbox wants
  a status string. the `lookups` block follows that reference, reads the status
  object's name, and the `lower` transform normalizes it (`Active` -> `active`),
  so a reference-valued field becomes the plain value netbox expects.
