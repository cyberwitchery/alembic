# infrahub adapter

the infrahub adapter reads and writes via the graphql api. alembic type names
are mapped to infrahub graphql object names (for example `infra.device` ->
`InfraDevice`).

## supported versions

the weekly e2e workflow provisions and applies against infrahub 1.11.4. other releases
are untested here.

## schema expectations

- the adapter can provision missing types/fields when schema push is configured.
- a read skips kinds and non-key fields infrahub has not loaded yet, so a fresh
  backend can be planned and then provisioned by `apply --provision`. a declared
  key field that the kind lacks will fail the read (see keys and matching).
- schema provisioning generates an infrahub schema file and applies it via either
  `infrahubctl schema load` or the repository processing hook.
- types should be namespaced (for example `infra.device`), which maps to the
  infrahub graphql type `InfraDevice`. a name without a dot is the kind as written
  (`InfraDevice`). a one-word name (`Device`) has no namespace: `plan` reports a
  failed schema preview, and every `apply` is refused.
- the mapping pascal-cases each half of the name and eats `.`, `_`, `-` and spaces,
  so two declared types can render one kind (`dcim.site_group` and `dcim.site.group`
  both give `DcimSiteGroup`). that fails the run; rename one.
- provisioning only adds kinds and fields. a changed type, `required` or enum value on
  a field infrahub already has is neither applied nor shown in the schema preview.
- provisioning takes the declared kinds out of infrahub's menu, along with every other
  kind in their namespaces. the preview lists an undeclared one still in the menu as
  `would deprecate`, and a plain `apply` is refused until `apply --provision` has run.

schema provisioning is configured in the backend config file, for example:

```yaml
backend: infrahub
url: https://infrahub.example.com
token: infrahub_xxx_replace_me
branch: main
schema:
  mode: infrahubctl
  schema_path: ./schema/alembic.generated.yaml
  infrahubctl_path: ./scripts/infrahubctl_docker.sh
```

- `branch` (optional) - branch used for all reads and writes; unset, or empty, lets
  infrahub pick its default. it is not part of the state identity, so give each branch its
  own `instance:` (`docs/state.md`).
- `schema.mode` (optional, default `none`) - `none`, `infrahubctl`, or `repository`; the
  other two modes require `schema_path`.
- `schema.branch` (optional) - distinct from the top-level `branch`, which it does not
  inherit; only passed to `infrahubctl --branch`.
- `schema.infrahubctl_path` (optional, default `infrahubctl` on `PATH`) - the binary or a
  wrapper for it, such as this repo's `scripts/infrahubctl_docker.sh`.

repository mode instead writes the schema into a git repository infrahub tracks and
triggers a re-process:

```yaml
schema:
  mode: repository
  schema_path: ./infra-repo/schema/alembic.generated.yaml
  repository_root: ./infra-repo
  repository_name: infra-repo
```

- `repository_root` (required) - `schema_path` must be inside it, and both are written the
  same way, relative or absolute.
- `repository_id` or `repository_name` (one required) - a name is resolved to an id.

the run waits up to 60 seconds for infrahub's task, and fails if the task fails or takes
longer.

## attrs mapping

- attribute routing is schema-driven:
  - every type but `ref` and `list_ref` is an attribute, sent as `{ "value": … }`.
  - `ref` is a relationship to one node, `list_ref` to many.
- provisioning creates each attribute with this infrahub kind:

  | alembic type | infrahub kind |
  | --- | --- |
  | `string`, `text`, `uuid`, `slug` | `Text` |
  | `enum` | `Dropdown` |
  | `int`, `float` | `Number` |
  | `bool` | `Boolean` |
  | `date`, `datetime`, `time` | `DateTime` |
  | `ip_address` | `IPHost` |
  | `cidr`, `prefix` | `IPNetwork` |
  | `mac` | `MacAddress` |
  | `json`, `map` | `JSON` |
  | `list` | `List` |

- refs should be alembic uids (string UUIDs). the adapter resolves them to infrahub ids
  via state and sends `RelatedNodeInput { id }`.

## keys and matching

- key fields are used to derive the object key when observing.
- to make a new field the key of a kind that already has nodes, declare it as an
  ordinary field with a value on every object and apply that with `--provision`,
  then move it into `key`. every node of the kind needs a value first, including
  ones that the inventory doesn't declare. a key field missing from a kind, or left
  empty by a node, fails the read.
- updates and deletes fall back to a full type scan to resolve backend ids when state
  is missing, and a failed create scans the type for an object with its key.
- only `attrs` are sent, so a key field must also be carried there.

## known limitations

- a `float` is provisioned as `Number`, which infrahub holds as a `BigInt`. ensure your
  schema types align if floats are required.
- `date` and `time` are provisioned as infrahub `DateTime` attributes, since infrahub
  has no date-only or time-only kind. infrahub therefore answers a `date` field with a
  full timestamp, which is a `datetime` and not a `date`: such a field drifts on every
  plan, and `import` fails on it, since the value does not pass the rfc-3339 `date`
  check and import validates before it writes. declare those fields as `datetime` when
  infrahub is the backend.
- repository mode rewrites `.infrahub.yml`, dropping its comments, and writes the schema
  file, but does not commit or push git changes.
