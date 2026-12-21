# infrahub adapter

the infrahub adapter reads and writes via the graphql api. alembic type names
are mapped to infrahub graphql object names (for example `infra.device` ->
`InfraDevice`).

## schema expectations

- the adapter can provision missing types/fields when schema push is configured.
- a read skips kinds and non-key fields infrahub has not loaded yet, so a fresh
  backend can be planned and then provisioned by `apply --provision`. a declared
  key field that the kind lacks will fail the read (see keys and matching).
- schema provisioning generates an infrahub schema file and applies it via either
  `infrahubctl schema load` or the repository processing hook.
- types should be namespaced (for example `infra.device`), which maps to the
  infrahub graphql type `InfraDevice`. non-namespaced type names are still
  supported for read/write, but provisioning requires a namespace.
- the mapping pascal-cases each half of the name and eats `.`, `_`, `-` and spaces,
  so two declared types can render one kind (`dcim.site_group` and `dcim.site.group`
  both give `DcimSiteGroup`). that fails the run; rename one.

schema provisioning is configured in the backend config file, for example:

```yaml
backend: infrahub
url: https://infrahub.example.com
token: infrahub_xxx_replace_me
branch: main
schema:
  mode: infrahubctl
  schema_path: ./schema/alembic.generated.yaml
  infrahubctl_path: ./scripts/infrahubctl
```

- `branch` (optional) - branch used for all reads and writes; unset, or empty, lets
  infrahub pick its default.
- `schema.mode` (optional, default `none`) - `none`, `infrahubctl`, or `repository`; the
  other two modes require `schema_path`.
- `schema.branch` (optional) - distinct from the top-level `branch`; only passed to
  `infrahubctl --branch`.

repository mode instead writes the schema into a git repository infrahub tracks and
triggers a re-process:

```yaml
schema:
  mode: repository
  schema_path: ./infra-repo/schema/alembic.generated.yaml
  repository_root: ./infra-repo
  repository_name: infra-repo
```

- `repository_root` (required) - `schema_path` must be inside it.
- `repository_id` or `repository_name` (one required) - a name is resolved to an id.

## field mapping

- attribute routing is schema-driven:
  - string-like types (`string`, `text`, `uuid`, `date`, `datetime`, `time`, `ip_address`, `cidr`,
    `prefix`, `mac`, `slug`, `enum`) map to `TextAttribute` inputs.
  - `int`/`float` map to `NumberAttribute` inputs.
  - `bool` maps to `CheckboxAttribute` inputs.
  - `json`/`map` map to `JSONAttribute` inputs.
  - `list` maps to `ListAttribute` inputs.
- refs should be alembic uids (string UUIDs). the adapter resolves them to infrahub ids
  via state and sends `RelatedNodeInput { id }`.
- on observe, a relationship holds the infrahub id of its peer, and the engine turns it
  into the uid of that object (`docs/engine.md`).

## keys and matching

- an observed object's key is its key fields, as infrahub returned them.
- provisioning writes a kind's human-friendly id from its key: the key attributes in the
  order `key` lists them, then the key relationships.
- to make a new field the key of a kind that already has nodes, declare it
  under `fields` with a value on every object and apply that with `--provision`,
  then name it in `key`. every node of the kind needs a value first, including
  ones that the inventory doesn't declare. a key field missing from a kind, or left
  empty by a node, fails the read.
- updates/deletes fall back to a full type scan to resolve backend ids when state
  is missing.

## known limitations

- float handling relies on `NumberAttribute` (infrahub uses `BigInt`). ensure your
  schema types align if floats are required.
- `date` and `time` are provisioned as infrahub `DateTime` attributes, since infrahub
  has no date-only or time-only kind. infrahub therefore answers a `date` field with a
  full timestamp, which is a `datetime` and not a `date`: such a field drifts on every
  plan, and `import` fails on it, since the value does not pass the rfc-3339 `date`
  check and import validates before it writes. declare those fields as `datetime` when
  infrahub is the backend.
- repository mode updates `.infrahub.yml` and writes the schema file, but does not
  commit or push git changes.
