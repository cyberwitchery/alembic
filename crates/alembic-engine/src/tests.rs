use super::*;

/// test-side plumbing: most plan tests care about the plan alone, so this
/// joins the inventory and keeps the call sites on the plan while
/// `build_plan` also reports what bootstrap wrote. adoption reporting has its
/// own tests.
async fn build_plan(
    adapter: &(dyn Observer + '_),
    inventory: &Inventory,
    state: &mut StateStore,
    allow_delete: bool,
) -> anyhow::Result<Plan> {
    build_plan_adopting(adapter, inventory, state, allow_delete, true)
        .await
        .map(|(plan, _)| plan)
}

/// `crate::build_plan` over the tree `inventory` joins to.
async fn build_plan_adopting(
    adapter: &(dyn Observer + '_),
    inventory: &Inventory,
    state: &mut StateStore,
    allow_delete: bool,
    adopt_by_key: bool,
) -> anyhow::Result<(Plan, BootstrapReport)> {
    let tree = Tree::join(inventory.clone())?;
    crate::build_plan(adapter, &tree, state, allow_delete, adopt_by_key).await
}

use crate::pipeline::guard_schema_deletes;
use crate::planner::plan;
use alembic_adapter_sdk::{AppliedOp, ApplyReport, BackendId, Op, ProvisionReport, StateData};
use alembic_core::authored::{Inventory, Object};
use alembic_core::{
    FieldSchema, FieldType, JsonMap, Key, Observed, Schema, Type, TypeName, TypeSchema, Uid, Value,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use tempfile::tempdir;
use uuid::Uuid;

fn match_counts(plan: &Plan) -> (usize, usize, usize, usize) {
    let matching = plan.summary.as_ref().unwrap().matching.as_ref().unwrap();
    (
        matching.by_state,
        matching.by_key,
        matching.adopted,
        matching.to_create,
    )
}

fn uid(n: u128) -> Uid {
    Uuid::from_u128(n)
}

fn t(name: &str) -> TypeName {
    TypeName::new(name)
}

fn fields_map(value: serde_json::Value) -> JsonMap {
    let serde_json::Value::Object(map) = value else {
        panic!("fields must be a json object");
    };
    map.into_iter().collect::<BTreeMap<_, _>>().into()
}

/// `a=x;b=y` as key fields and their string values.
fn key_pairs(raw: &str) -> Vec<(&str, &str)> {
    raw.split(';')
        .map(|segment| {
            segment
                .split_once('=')
                .unwrap_or_else(|| panic!("invalid key segment: {segment}"))
        })
        .collect()
}

fn key_str(raw: &str) -> Key {
    Key(key_pairs(raw)
        .into_iter()
        .map(|(field, value)| (field.to_string(), Value::str(value)))
        .collect())
}

/// an object as an inventory holds it.
fn object(uid: Uid, type_name: &str, fields: serde_json::Value) -> Object {
    Object::new(uid, t(type_name), fields_map(fields))
}

/// a declared object beside the names of its key fields, for the tests that
/// infer a schema from their objects.
#[derive(Clone)]
struct Declared {
    object: Object,
    key: Vec<String>,
}

/// an object keyed on the fields `key` names (`a=x;b=y`, string values),
/// holding `rest` beside them.
fn obj(uid: Uid, type_name: &str, key: &str, rest: serde_json::Value) -> Declared {
    let mut fields = fields_map(rest);
    let mut names = Vec::new();
    for (field, value) in key_pairs(key) {
        let value = json!(value);
        if let Some(held) = fields.0.insert(field.to_string(), value.clone()) {
            assert_eq!(held, value, "{type_name}.{field} is given twice");
        }
        names.push(field.to_string());
    }
    Declared {
        object: Object::new(uid, t(type_name), fields),
        key: names,
    }
}

fn inv(objects: Vec<Declared>) -> Inventory {
    Inventory {
        scope: None,
        schema: schema_for(&objects),
        objects: objects
            .into_iter()
            .map(|declared| declared.object)
            .collect(),
    }
}

/// the schema `objects` imply: key fields are strings, every other field json.
fn schema_for(objects: &[Declared]) -> Schema {
    let mut types: BTreeMap<String, TypeSchema> = BTreeMap::new();
    for declared in objects {
        let entry = types
            .entry(declared.object.type_name.as_str().to_string())
            .or_insert_with(|| TypeSchema {
                key: declared.key.clone(),
                fields: BTreeMap::new(),
            });
        for field in declared.object.fields.keys() {
            let is_key = declared.key.contains(field);
            entry.fields.entry(field.clone()).or_insert(FieldSchema {
                r#type: if is_key {
                    FieldType::String
                } else {
                    FieldType::Json
                },
                required: is_key,
                nullable: !is_key,
                description: None,
                format: None,
                pattern: None,
            });
        }
    }
    Schema { types }
}

/// the node `obj` joins to under the schema it implies.
fn node(uid: Uid, type_name: &str, key: &str, rest: serde_json::Value) -> Node {
    let tree = Tree::join(inv(vec![obj(uid, type_name, key, rest)])).unwrap();
    tree.nodes()[0].clone()
}

/// an object as a read returns it, typed the way `obj` implies.
fn seen(
    type_name: &str,
    key: &str,
    rest: serde_json::Value,
    backend_id: Option<BackendId>,
) -> Observed {
    let declared = obj(Uid::nil(), type_name, key, rest);
    let schema = schema_for(std::slice::from_ref(&declared));
    let type_schema = &schema.types[type_name];
    Observed::read(
        &Type::of(type_name, type_schema),
        type_schema,
        backend_id,
        &declared.object.fields,
    )
}

/// an object as a read returns it, typed as `schema` declares it: a ref is
/// the backend id of its target.
fn row(
    schema: &Schema,
    type_name: &str,
    backend_id: BackendId,
    fields: serde_json::Value,
) -> Observed {
    let type_schema = &schema.types[type_name];
    Observed::read(
        &Type::of(type_name, type_schema),
        type_schema,
        Some(backend_id),
        &fields_map(fields),
    )
}

fn observation(objects: impl IntoIterator<Item = Observed>) -> Observation {
    Observation::from_objects(objects).unwrap()
}

/// what a read of `objects` lifts to under `state`.
fn lifted(state: &StateStore, objects: impl IntoIterator<Item = Observed>) -> ObservedState {
    lift(&observation(objects), state)
        .unwrap()
        .identified()
        .unwrap()
}

#[test]
fn load_includes_combines_objects() {
    let dir = tempdir().unwrap();
    let root = dir.path();

    let base = root.join("base.yaml");
    let child = root.join("child.yaml");

    std::fs::write(
        &child,
        r#"objects:
  - uid: "00000000-0000-0000-0000-000000000001"
    type: dcim.site
    fields:
      site: "child"
      name: "Child"
      slug: "child"
"#,
    )
    .unwrap();

    std::fs::write(
        &base,
        format!(
            r#"include:
  - {}
schema:
  types:
    dcim.site:
      key: [site]
      fields:
        site:
          type: slug
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000002"
    type: dcim.site
    fields:
      site: "base"
      name: "Base"
      slug: "base"
"#,
            child.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&base).unwrap();
    assert_eq!(inventory.nodes().len(), 2);
}

#[test]
fn load_json_inventory() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("inventory.json");
    std::fs::write(
        &path,
        r#"{ "schema": { "types": { "dcim.site": { "key": ["site"], "fields": { "site": { "type": "slug" }, "name": { "type": "string" }, "slug": { "type": "slug" } } } } }, "objects": [ { "uid": "00000000-0000-0000-0000-000000000010", "type": "dcim.site", "fields": { "site": "fra1", "name": "FRA1", "slug": "fra1" } } ] }"#,
    )
    .unwrap();

    let inventory = load_inventory(&path).unwrap();
    assert_eq!(inventory.nodes().len(), 1);
}

#[test]
fn load_generic_kind_as_generic_fields() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("generic.yaml");
    std::fs::write(
        &path,
        r#"schema:
  types:
    services.vpn:
      key: [vpn]
      fields:
        vpn:
          type: slug
        peers:
          type: json
        pre_shared_key:
          type: string
    dcim.site:
      key: [site]
      fields:
        site:
          type: slug
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000010"
    type: services.vpn
    fields:
      vpn: "corp"
      peers:
        - name: site1
          ip: 10.0.0.1
      pre_shared_key: "secret"
  - uid: "00000000-0000-0000-0000-000000000011"
    type: dcim.site
    fields:
      site: "fra1"
      name: "FRA1"
      slug: "fra1"
"#,
    )
    .unwrap();

    let inventory = load_inventory(&path).unwrap();
    let generic = &inventory.nodes()[0];
    assert_eq!(generic.type_name().as_str(), "services.vpn");
    assert!(generic.fields.contains_key("pre_shared_key"));
    let typed = &inventory.nodes()[1];
    assert_eq!(typed.type_name().as_str(), "dcim.site");
}
#[test]
fn load_with_imports_merges_objects() {
    let dir = tempdir().unwrap();
    let root = dir.path();

    let a = root.join("a.yaml");
    let b = root.join("b.yaml");
    std::fs::write(
        &a,
        r#"schema:
  types:
    dcim.site:
      key: [site]
      fields:
        site:
          type: slug
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000020"
    type: dcim.site
    fields:
      site: "a"
      name: "A"
      slug: "a"
"#,
    )
    .unwrap();
    std::fs::write(
        &b,
        format!(
            r#"imports:
  - {}
objects:
  - uid: "00000000-0000-0000-0000-000000000021"
    type: dcim.site
    fields:
      site: "b"
      name: "B"
      slug: "b"
"#,
            a.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&b).unwrap();
    assert_eq!(inventory.nodes().len(), 2);
}

#[test]
fn load_is_idempotent_with_cycles() {
    let dir = tempdir().unwrap();
    let root = dir.path();

    let a = root.join("a.yaml");
    let b = root.join("b.yaml");

    std::fs::write(
        &a,
        format!(
            r#"include:
  - {}
schema:
  types:
    dcim.site:
      key: [site]
      fields:
        site:
          type: slug
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000030"
    type: dcim.site
    fields:
      site: "a"
      name: "A"
      slug: "a"
"#,
            b.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();
    std::fs::write(
        &b,
        format!(
            r#"include:
  - {}
objects:
  - uid: "00000000-0000-0000-0000-000000000031"
    type: dcim.site
    fields:
      site: "b"
      name: "B"
      slug: "b"
"#,
            a.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&a).unwrap();
    assert_eq!(inventory.nodes().len(), 2);
}

#[test]
fn load_errors_on_missing_include() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let base = root.join("base.yaml");
    std::fs::write(
        &base,
        r#"include:
  - missing.yaml
objects: []
"#,
    )
    .unwrap();

    let err = load_inventory(&base).unwrap_err();
    let message = err.to_string();
    assert!(
        message.starts_with("load inventory: ") && message.ends_with("missing.yaml"),
        "unexpected error: {message}"
    );
}

#[test]
fn load_errors_on_invalid_yaml() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("invalid.yaml");
    std::fs::write(&path, "objects: [").unwrap();

    let err = load_inventory(&path).unwrap_err();
    assert!(err.to_string().contains("parse yaml"));
}

#[test]
fn load_names_the_document_given_in_place_of_an_inventory() {
    let dir = tempdir().unwrap();
    for (file, contents, found) in [
        (
            "plan.json",
            r#"{"schema": {"types": {}}, "ops": []}"#,
            "a plan",
        ),
        (
            "spec.yaml",
            "schema: {types: {}}\nrules: []\n",
            "a map spec",
        ),
    ] {
        let path = dir.path().join(file);
        std::fs::write(&path, contents).unwrap();
        let msg = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(
            msg.contains(&format!(
                "expected an inventory, but this looks like {found}"
            )),
            "{file}: {msg}"
        );
    }
}

#[test]
fn load_map_spec_names_the_document_given_in_its_place() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("plan.yaml");
    std::fs::write(&path, "schema: {types: {}}\nops: []\n").unwrap();
    let msg = format!("{:#}", load_map_spec(&path).unwrap_err());
    assert!(
        msg.contains("expected a map spec, but this looks like a plan"),
        "{msg}"
    );
}

#[test]
fn plans_in_stable_order() {
    let site_uid = uid(10);
    let device_uid = uid(11);
    let objects = vec![
        obj(
            device_uid,
            "dcim.device",
            "device=leaf01",
            json!({
                "name": "leaf01",
                "site": site_uid.to_string(),
                "role": "leaf",
                "device_type": "leaf-switch"
            }),
        ),
        obj(
            site_uid,
            "dcim.site",
            "site=fra1",
            json!({ "name": "FRA1", "slug": "fra1" }),
        ),
    ];

    let tree = Tree::join(inv(objects)).unwrap();
    let observed = ObservedState::default();
    let state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan(
        tree.nodes(),
        &observed,
        &state,
        tree.schema(),
        tree.scope(),
        false,
        true,
    )
    .unwrap();

    assert_eq!(plan.ops.len(), 2);
    let kinds: Vec<TypeName> = plan
        .ops
        .iter()
        .map(|op| match op {
            Op::Create { type_name, .. } => type_name.clone(),
            _ => panic!("unexpected op"),
        })
        .collect();

    assert_eq!(kinds, vec![t("dcim.device"), t("dcim.site")]);
}

#[test]
fn planner_matches_backend_id_by_kind() {
    let device = json!({
        "name": "leaf01",
        "site": uid(1).to_string(),
        "role": "leaf",
        "device_type": "leaf"
    });
    let tree = Tree::join(inv(vec![obj(
        uid(82),
        "dcim.device",
        "device=leaf01",
        device.clone(),
    )]))
    .unwrap();

    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.set_backend_id(t("dcim.device"), uid(82), BackendId::Int(1));
    // the interface holds the id the device is bound under, in its own type.
    let observed = lifted(
        &state,
        [
            seen(
                "dcim.device",
                "device=leaf01",
                device,
                Some(BackendId::Int(1)),
            ),
            seen(
                "dcim.interface",
                "interface=eth0",
                json!({
                    "name": "eth0",
                    "device": uid(82).to_string()
                }),
                Some(BackendId::Int(1)),
            ),
        ],
    );

    let plan = plan(
        tree.nodes(),
        &observed,
        &state,
        tree.schema(),
        None,
        false,
        true,
    )
    .unwrap();
    assert!(plan.ops.is_empty());
}

#[test]
fn plan_write_only_is_all_creates_even_with_state() {
    let tree = Tree::join(inv(vec![
        obj(
            uid(1),
            "dcim.site",
            "site=fra1",
            serde_json::json!({"name": "FRA1"}),
        ),
        obj(
            uid(2),
            "dcim.site",
            "site=ber1",
            serde_json::json!({"name": "BER1"}),
        ),
    ]))
    .unwrap();

    // even though state already maps uid(1) to a backend id, a write-only backend
    // reports no observation, so every declared object is still a create.
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));

    let plan = plan_write_only(&tree, &state).unwrap();
    assert_eq!(plan.ops.len(), 2);
    assert!(plan.ops.iter().all(|op| matches!(op, Op::Create { .. })));
}

#[test]
fn state_store_load_errors_on_invalid_json() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    std::fs::write(&path, "not-json").unwrap();
    let err = StateStore::load(&path).unwrap_err();
    assert!(err.to_string().contains("parse state"));
}

#[test]
fn state_store_load_errors_on_bad_parent() {
    let dir = tempdir().unwrap();
    let blocking_parent = dir.path().join("state.json");
    std::fs::write(&blocking_parent, "file").unwrap();
    let path = blocking_parent.join("child.json");
    // load now creates the state dir (for the lock file), so a parent that cannot
    // be a directory fails here rather than being deferred to save.
    let err = StateStore::load(&path).unwrap_err();
    assert!(err.to_string().contains("create state dir"), "{err}");
}

#[tokio::test]
async fn state_store_postgres_roundtrip_when_configured() {
    let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
        return;
    };
    let key = format!("alembic-test-{}", Uuid::new_v4());

    let mut store = StateStore::load_postgres(url.clone(), key.clone(), PostgresTlsMode::Disable)
        .await
        .unwrap();
    store.set_backend_id(t("dcim.site"), uid(777), BackendId::Int(12345));
    store.save_async().await.unwrap();

    let mut reloaded = StateStore::load_postgres(url, key, PostgresTlsMode::Disable)
        .await
        .unwrap();
    reloaded.load_async().await.unwrap();
    assert_eq!(
        reloaded.backend_id(t("dcim.site"), uid(777)),
        Some(BackendId::Int(12345))
    );
}

#[tokio::test]
async fn state_store_postgres_tls_roundtrip_when_configured() {
    let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_TLS_URL") else {
        return;
    };
    let key = format!("alembic-test-tls-{}", Uuid::new_v4());

    let mut store = StateStore::load_postgres(url.clone(), key.clone(), PostgresTlsMode::Require)
        .await
        .unwrap();
    store.set_backend_id(
        t("dcim.device"),
        uid(778),
        BackendId::String("abc".to_string()),
    );
    store.save_async().await.unwrap();

    let mut reloaded = StateStore::load_postgres(url, key, PostgresTlsMode::Require)
        .await
        .unwrap();
    reloaded.load_async().await.unwrap();
    assert_eq!(
        reloaded.backend_id(t("dcim.device"), uid(778)),
        Some(BackendId::String("abc".to_string()))
    );
}

#[tokio::test]
async fn state_store_postgres_consecutive_saves_when_configured() {
    let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
        return;
    };
    let key = format!("alembic-test-{}", Uuid::new_v4());

    let store = StateStore::load_postgres(url.clone(), key.clone(), PostgresTlsMode::Disable)
        .await
        .unwrap();
    store.save_async().await.unwrap();
    store.save_async().await.unwrap();
    store.save_async().await.unwrap();
}

#[tokio::test]
async fn state_store_postgres_prevent_race_condition_when_configured() {
    let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
        return;
    };
    let key = format!("alembic-test-{}", Uuid::new_v4());

    let mut store_a = StateStore::load_postgres(url.clone(), key.clone(), PostgresTlsMode::Disable)
        .await
        .unwrap();
    store_a.save_async().await.unwrap(); // ensures a "1" (or higher) in the version column

    // another client connects to the database
    let mut store_b = StateStore::load_postgres(url.clone(), key.clone(), PostgresTlsMode::Disable)
        .await
        .unwrap();

    store_a.load_async().await.unwrap(); // preparing to save
    store_b.load_async().await.unwrap(); // preparing to save

    store_a.save_async().await.unwrap();
    store_b.save_async().await.expect_err("race condition");
}

#[derive(Clone)]
struct TestAdapter {
    observed: Observation,
    report: ApplyReport,
}

#[async_trait::async_trait]
impl Observer for TestAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        Ok(self.observed.clone())
    }
}

#[async_trait::async_trait]
impl Emitter for TestAdapter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(self.report.clone())
    }
}

impl Adapter for TestAdapter {}

/// records which of the two reads the engine chose, so the dispatch rule is
/// pinned rather than inferred from what came back.
#[derive(Clone)]
struct ReadKindRecorder {
    observed: Observation,
    bound: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    full: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ReadKindRecorder {
    fn new(observed: Observation) -> Self {
        Self {
            observed,
            bound: Default::default(),
            full: Default::default(),
        }
    }

    fn counts(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering::SeqCst;
        (self.bound.load(SeqCst), self.full.load(SeqCst))
    }
}

#[async_trait::async_trait]
impl Observer for ReadKindRecorder {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        self.full.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.observed.clone())
    }

    async fn read_bound(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        self.bound.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.observed.clone())
    }
}

/// the converged steady state: one declared site, already bound, observed as it
/// is declared.
fn bound_site() -> (Inventory, Observation) {
    let inventory = inv(vec![obj(
        uid(1),
        "dcim.site",
        "site=fra1",
        json!({ "name": "FRA1", "slug": "fra1" }),
    )]);
    let mut observed = Observation::default();
    observed
        .insert(seen(
            "dcim.site",
            "site=fra1",
            json!({ "name": "FRA1", "slug": "fra1" }),
            Some(BackendId::Int(1)),
        ))
        .unwrap();
    (inventory, observed)
}

fn state_binding_the_site(dir: &std::path::Path, bind: bool) -> StateStore {
    let mut state = StateStore::load(dir.join("state.json")).unwrap();
    if bind {
        state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(1));
    }
    state
}

#[test]
fn a_converged_run_reads_only_what_state_binds() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(observed);
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);

    let plan =
        futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();

    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(adapter.counts(), (1, 0), "expected the bound read");
}

#[test]
fn detecting_deletes_still_reads_the_whole_listing() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(observed);
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);

    futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, true)).unwrap();

    assert_eq!(
        adapter.counts(),
        (0, 1),
        "extra is defined against the full observation"
    );
}

#[test]
fn an_unbound_declared_object_still_reads_the_whole_listing() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(observed);
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), false);

    futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();

    assert_eq!(
        adapter.counts(),
        (0, 1),
        "key adoption needs objects not yet bound in state"
    );
}

#[test]
fn no_adopt_needs_only_the_bound_read() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(observed);
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), false);

    let (plan, bootstrap) = futures::executor::block_on(build_plan_adopting(
        &adapter, &inventory, &mut state, false, false,
    ))
    .unwrap();

    assert!(bootstrap.is_empty());
    assert!(matches!(plan.ops.as_slice(), [Op::Create { .. }]));
    assert_eq!(adapter.counts(), (1, 0), "no adoption means no key lookup");
}

#[test]
fn build_plan_names_a_duplicated_uid_or_key() {
    let cases = [
        (
            uid(1),
            "site=fra2",
            "validation failed:\n- duplicate uid: 00000000-0000-0000-0000-000000000001\n",
        ),
        (
            uid(2),
            "site=fra1",
            "validation failed:\n- duplicate key: dcim.site::{\"site\":\"fra1\"}\n",
        ),
    ];
    for (second_uid, second_key, expected) in cases {
        let inventory = inv(vec![
            obj(
                uid(1),
                "dcim.site",
                "site=fra1",
                json!({ "name": "FRA1", "slug": "fra1" }),
            ),
            obj(
                second_uid,
                "dcim.site",
                second_key,
                json!({ "name": "FRA2", "slug": "fra2" }),
            ),
        ]);
        let adapter = TestAdapter {
            observed: Observation::default(),
            report: ApplyReport::default(),
        };
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let err = futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false))
            .unwrap_err();
        assert_eq!(format!("{err:#}"), expected);
    }
}

fn field_of(r#type: FieldType) -> FieldSchema {
    FieldSchema {
        r#type,
        required: true,
        nullable: false,
        description: None,
        format: None,
        pattern: None,
    }
}

fn ref_to(target: &str) -> FieldSchema {
    field_of(FieldType::Ref {
        target: target.to_string(),
    })
}

/// a type keyed on `key`, every field required.
fn keyed_type(key: &[&str], fields: &[(&str, FieldSchema)]) -> TypeSchema {
    TypeSchema {
        key: key.iter().map(|field| field.to_string()).collect(),
        fields: fields
            .iter()
            .map(|(name, field)| (name.to_string(), field.clone()))
            .collect(),
    }
}

/// the uid `fields` derive as the key of a `type_name` in `schema`.
fn derived_uid(schema: &Schema, type_name: &str, fields: &serde_json::Value) -> Uid {
    let key = Key::read(&schema.types[type_name], &fields_map(fields.clone())).unwrap();
    alembic_core::uid_v5(type_name, &key.to_string())
}

/// a site keyed on a slug, a device keyed on a ref to the site, an interface
/// keyed on a ref to the device.
fn ref_chain_schema() -> Schema {
    let types = BTreeMap::from([
        (
            "dcim.site".to_string(),
            keyed_type(
                &["slug"],
                &[
                    ("slug", field_of(FieldType::Slug)),
                    ("name", field_of(FieldType::String)),
                ],
            ),
        ),
        (
            "dcim.device".to_string(),
            keyed_type(
                &["site", "name"],
                &[
                    ("site", ref_to("dcim.site")),
                    ("name", field_of(FieldType::String)),
                ],
            ),
        ),
        (
            "dcim.interface".to_string(),
            keyed_type(
                &["device", "name"],
                &[
                    ("device", ref_to("dcim.device")),
                    ("name", field_of(FieldType::String)),
                ],
            ),
        ),
    ]);
    Schema { types }
}

/// the chain declared under canonical uids, as `alembic import` writes them:
/// each object answers to the uid its key derives, so a ref-typed key field
/// names the uid its target derives. `depth` picks how much of the chain to
/// take.
fn ref_chain_inventory(depth: usize) -> Inventory {
    let schema = ref_chain_schema();
    let site = json!({ "slug": "fra1", "name": "FRA1" });
    let site_uid = derived_uid(&schema, "dcim.site", &site);
    let mut objects = vec![object(site_uid, "dcim.site", site)];
    let device = json!({ "site": site_uid.to_string(), "name": "leaf01" });
    let device_uid = derived_uid(&schema, "dcim.device", &device);
    if depth >= 1 {
        objects.push(object(device_uid, "dcim.device", device));
    }
    if depth >= 2 {
        let interface = json!({ "device": device_uid.to_string(), "name": "eth0" });
        objects.push(object(
            derived_uid(&schema, "dcim.interface", &interface),
            "dcim.interface",
            interface,
        ));
    }
    Inventory {
        scope: None,
        schema,
        objects,
    }
}

/// the uid of the chain object at `level` (0 site, 1 device, 2 interface).
fn chain_object_uid(level: usize) -> Uid {
    ref_chain_inventory(level).objects[level].uid
}

/// a backend's rows: type, backend id and fields, a ref held as the backend
/// id of its target.
type Rows = Vec<(TypeName, BackendId, serde_json::Value)>;

/// `rows` as a read returns them under `schema`.
fn read_rows(schema: &Schema, rows: &Rows) -> anyhow::Result<Observation> {
    Observation::from_objects(
        rows.iter().map(|(type_name, id, fields)| {
            row(schema, type_name.as_str(), id.clone(), fields.clone())
        }),
    )
}

/// a backend that returns its rows as it holds them and counts the reads.
#[derive(Clone)]
struct RefChainAdapter {
    rows: Rows,
    reads: std::sync::Arc<std::sync::Mutex<usize>>,
}

impl RefChainAdapter {
    fn new(rows: Rows) -> Self {
        RefChainAdapter {
            rows,
            reads: std::sync::Arc::new(std::sync::Mutex::new(0)),
        }
    }

    fn reads(&self) -> usize {
        *self.reads.lock().unwrap()
    }
}

#[async_trait::async_trait]
impl Observer for RefChainAdapter {
    async fn read(
        &self,
        schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        *self.reads.lock().unwrap() += 1;
        read_rows(schema, &self.rows)
    }
}

/// backend rows for the chain.
fn ref_chain_rows(depth: usize) -> Rows {
    let mut rows = vec![(
        t("dcim.site"),
        BackendId::Int(1),
        json!({ "slug": "fra1", "name": "FRA1" }),
    )];
    if depth >= 1 {
        rows.push((
            t("dcim.device"),
            BackendId::Int(2),
            json!({ "site": 1, "name": "leaf01" }),
        ));
    }
    if depth >= 2 {
        rows.push((
            t("dcim.interface"),
            BackendId::Int(3),
            json!({ "device": 2, "name": "eth0" }),
        ));
    }
    rows
}

#[test]
fn build_plan_bootstraps_a_chain_of_ref_keyed_objects() {
    // depth 1 is one object keyed on a ref, depth 2 a chain of them.
    let cases = [
        (1, "dcim.device", BackendId::Int(2)),
        (2, "dcim.interface", BackendId::Int(3)),
    ];
    for (depth, leaf_type, leaf_id) in cases {
        let inventory = ref_chain_inventory(depth);
        let adapter = RefChainAdapter::new(ref_chain_rows(depth));
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let plan = futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false))
            .unwrap();
        // the whole chain resolves from the one read the adapter takes.
        assert!(
            plan.ops.is_empty(),
            "depth {depth}: unexpected ops: {:?}",
            plan.ops
        );
        assert_eq!(
            state.backend_id(t(leaf_type), chain_object_uid(depth)),
            Some(leaf_id),
            "depth {depth}"
        );
        assert_eq!(adapter.reads(), 1, "depth {depth}");
    }
}

#[test]
fn build_plan_refuses_a_key_ref_with_no_uid() {
    // the device row is absent from the read and state binds no device, so
    // the interface's key names nothing a uid derives from.
    let inventory = ref_chain_inventory(2);
    let adapter = RefChainAdapter::new(vec![
        (
            t("dcim.site"),
            BackendId::Int(1),
            json!({ "slug": "fra1", "name": "FRA1" }),
        ),
        (
            t("dcim.interface"),
            BackendId::Int(3),
            json!({ "device": 2, "name": "eth0" }),
        ),
    ]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let error = futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false))
        .unwrap_err()
        .to_string();
    assert!(
        error
            .contains("alembic cannot identify every object the read returned: 1 key reference(s)"),
        "{error}"
    );
    assert!(
        error.contains(
            "- dcim.interface.device -> dcim.device 2: state binds no dcim.device to that backend id and the read did not return one, so there is no uid to point at"
        ),
        "{error}"
    );
}

#[test]
fn build_plan_resolves_a_key_ref_through_state_when_the_read_lacks_its_target() {
    // the same read as the refusal above: a device state binds is enough to
    // name the interface, whether or not the read returned it.
    let inventory = ref_chain_inventory(2);
    let adapter = RefChainAdapter::new(vec![
        (
            t("dcim.site"),
            BackendId::Int(1),
            json!({ "slug": "fra1", "name": "FRA1" }),
        ),
        (
            t("dcim.interface"),
            BackendId::Int(3),
            json!({ "device": 2, "name": "eth0" }),
        ),
    ]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.set_backend_id(t("dcim.device"), chain_object_uid(1), BackendId::Int(2));
    futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();
    assert_eq!(
        state.backend_id(t("dcim.interface"), chain_object_uid(2)),
        Some(BackendId::Int(3))
    );
}

/// a type whose only ref sits outside the key: the key matches whatever the
/// ref resolves to.
fn attr_ref_inventory() -> Inventory {
    let types = BTreeMap::from([
        (
            "dcim.site".to_string(),
            keyed_type(&["slug"], &[("slug", field_of(FieldType::Slug))]),
        ),
        (
            "circuits.termination".to_string(),
            keyed_type(
                &["cid"],
                &[
                    ("cid", field_of(FieldType::String)),
                    ("site", ref_to("dcim.site")),
                ],
            ),
        ),
    ]);
    Inventory {
        scope: None,
        schema: Schema { types },
        objects: vec![
            object(uid(1), "dcim.site", json!({ "slug": "fra1" })),
            object(
                uid(2),
                "circuits.termination",
                json!({ "cid": "c1", "site": uid(1).to_string() }),
            ),
        ],
    }
}

#[test]
fn build_plan_resolves_a_ref_outside_the_key_through_the_read() {
    // the site is in the same read, so the termination's ref follows it to
    // the declared uid once the site adopts, and nothing is planned.
    let adapter = RefChainAdapter::new(vec![
        (t("dcim.site"), BackendId::Int(1), json!({ "slug": "fra1" })),
        (
            t("circuits.termination"),
            BackendId::Int(7),
            json!({ "cid": "c1", "site": 1 }),
        ),
    ]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = futures::executor::block_on(build_plan(
        &adapter,
        &attr_ref_inventory(),
        &mut state,
        false,
    ))
    .unwrap();
    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(
        state.backend_id(t("circuits.termination"), uid(2)),
        Some(BackendId::Int(7))
    );
}

#[test]
fn build_plan_plans_a_ref_outside_the_key_with_no_uid_as_a_change() {
    // the read lacks the site the termination points at. its key still names
    // it, so it adopts, and the ref reads as a field to set, not a refusal.
    let adapter = RefChainAdapter::new(vec![(
        t("circuits.termination"),
        BackendId::Int(7),
        json!({ "cid": "c1", "site": 1 }),
    )]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let (plan, logged) = crate::test_log::capture(|| {
        futures::executor::block_on(build_plan(
            &adapter,
            &attr_ref_inventory(),
            &mut state,
            false,
        ))
        .unwrap()
    });
    // the plan shows a change from a bare id; the warning says where it came from.
    assert_eq!(logged.matches("has no uid").count(), 1, "{logged}");
    assert!(
        logged.contains("circuits.termination.site -> dcim.site 1"),
        "{logged}"
    );
    assert_eq!(
        state.backend_id(t("circuits.termination"), uid(2)),
        Some(BackendId::Int(7))
    );
    let changed: Vec<&str> = plan
        .ops
        .iter()
        .filter_map(|op| match op {
            Op::Update {
                uid: u, changes, ..
            } if *u == uid(2) => Some(changes),
            _ => None,
        })
        .flatten()
        .map(|change| change.field.as_str())
        .collect();
    assert_eq!(changed, vec!["site"], "{:?}", plan.ops);
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, Op::Create { uid: u, .. } if *u == uid(1))),
        "{:?}",
        plan.ops
    );
}

#[test]
fn build_plan_adopts_a_ref_keyed_child_under_declared_uids() {
    // a hand-authored inventory naming its own uids, the shape docs/ir.md writes
    // and `alembic map` emits: the site adopts on its slug, the read is lifted
    // again under that binding, and the device's key then names the declared
    // site, so one run adopts both.
    let declared_site: Uid = "00000000-0000-0000-0000-000000000001".parse().unwrap();
    let declared_device: Uid = "00000000-0000-0000-0000-000000000002".parse().unwrap();
    let inventory = Inventory {
        scope: None,
        schema: ref_chain_schema(),
        objects: vec![
            object(
                declared_site,
                "dcim.site",
                json!({ "slug": "fra1", "name": "FRA1" }),
            ),
            object(
                declared_device,
                "dcim.device",
                json!({ "site": declared_site.to_string(), "name": "leaf01" }),
            ),
        ],
    };

    let dir = tempdir().unwrap();
    let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
    let cold = RefChainAdapter::new(ref_chain_rows(1));
    let plan =
        futures::executor::block_on(build_plan(&cold, &inventory, &mut state, false)).unwrap();
    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(
        state.backend_id(t("dcim.site"), declared_site),
        Some(BackendId::Int(1))
    );
    assert_eq!(
        state.backend_id(t("dcim.device"), declared_device),
        Some(BackendId::Int(2))
    );
    assert_eq!(cold.reads(), 1);

    // once state maps them, derivation does not take the uids back.
    let warm = RefChainAdapter::new(ref_chain_rows(1));
    let plan =
        futures::executor::block_on(build_plan(&warm, &inventory, &mut state, false)).unwrap();
    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(
        state.backend_id(t("dcim.device"), declared_device),
        Some(BackendId::Int(2))
    );
}

#[test]
fn build_plan_reads_once_when_state_is_warm() {
    let inventory = ref_chain_inventory(2);
    let adapter = RefChainAdapter::new(ref_chain_rows(2));
    let dir = tempdir().unwrap();
    let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
    futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();

    let warm = RefChainAdapter::new(ref_chain_rows(2));
    let plan =
        futures::executor::block_on(build_plan(&warm, &inventory, &mut state, false)).unwrap();
    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(warm.reads(), 1);
}

/// an observed dcim.site keyed on `site`, answering to `uid(n)`.
fn observed_object(n: u128, site: &str, backend_id: Option<u64>) -> ObservedObject {
    ObservedObject {
        node: node(
            uid(n),
            "dcim.site",
            &format!("site={site}"),
            json!({ "name": site.to_uppercase(), "slug": site }),
        ),
        backend_id: backend_id.map(BackendId::Int),
    }
}

#[test]
fn insert_with_duplicate_backend_id() {
    let mut observed = ObservedState::default();
    observed
        .insert(observed_object(1, "fra1", Some(123)))
        .unwrap();

    let err = observed
        .insert(observed_object(2, "fra2", Some(123)))
        .expect_err("duplicate backend id not detected");
    assert_eq!(
        err.to_string(),
        "ObservedState already contains an object with backend id 123 for type dcim.site"
    );
}

#[test]
fn insert_records_a_duplicate_natural_key_as_data() {
    // key ambiguity is data in the observation: both twins are held, and
    // only dereferencing the key fails, naming every candidate. an id-less
    // twin is named as `unknown`.
    let mut observed = ObservedState::default();
    observed
        .insert(observed_object(1, "fra1", Some(7)))
        .unwrap();
    observed.insert(observed_object(1, "fra1", None)).unwrap();
    assert_eq!(observed.len(), 2);
    let err = observed
        .unique_by_key(&t("dcim.site"), &key_str("site=fra1").to_string())
        .expect_err("dereferencing an ambiguous key must fail");
    let message = err.to_string();
    assert!(
        message.contains("2 dcim.site objects share the key"),
        "{message}"
    );
    assert!(message.contains("7, unknown"), "{message}");

    // ids stay unique and dereference cleanly beside the ambiguity.
    assert!(observed
        .by_backend_id(&t("dcim.site"), &BackendId::Int(7))
        .is_some());
    // an unambiguous key still answers.
    observed
        .insert(observed_object(2, "ams1", Some(8)))
        .unwrap();
    assert!(observed
        .unique_by_key(&t("dcim.site"), &key_str("site=ams1").to_string())
        .unwrap()
        .is_some());
    // and the ambiguity listing names the one contested key with its holders.
    let ambiguous: Vec<_> = observed.ambiguities().collect();
    assert_eq!(ambiguous.len(), 1);
    assert_eq!(ambiguous[0].2.len(), 2);
}

#[test]
fn build_plan_names_both_backend_ids_for_a_colliding_key() {
    struct CollidingAdapter;

    #[async_trait::async_trait]
    impl Observer for CollidingAdapter {
        async fn read(
            &self,
            _schema: &alembic_core::Schema,
            _types: &[TypeName],
            _state: &StateStore,
        ) -> anyhow::Result<Observation> {
            let mut observed = Observation::default();
            for id in [7u64, 9] {
                observed.insert(seen(
                    "dcim.site",
                    "site=fra1",
                    json!({ "name": "FRA1", "slug": "fra1" }),
                    Some(BackendId::Int(id)),
                ))?;
            }
            Ok(observed)
        }
    }

    // adopting the contested key is the failure: never a choice among twins.
    let inventory = inv(vec![obj(
        uid(1),
        "dcim.site",
        "site=fra1",
        json!({ "name": "FRA1", "slug": "fra1" }),
    )]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let err =
        futures::executor::block_on(build_plan(&CollidingAdapter, &inventory, &mut state, false))
            .expect_err("adopting an ambiguous key must fail");
    let message = format!("{err:#}");
    assert!(
        message.contains("cannot adopt dcim.site {\"site\":\"fra1\"}"),
        "{message}"
    );
    assert!(message.contains("backend ids 7, 9"), "{message}");

    // an unrelated desired object is not denied by the neighbors' collision.
    let unrelated = inv(vec![obj(
        uid(2),
        "dcim.site",
        "site=ams1",
        json!({ "name": "AMS1", "slug": "ams1" }),
    )]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let (plan, bootstrap) = futures::executor::block_on(build_plan_adopting(
        &CollidingAdapter,
        &unrelated,
        &mut state,
        false,
        true,
    ))
    .expect("unmanaged duplicate keys must not deny an unrelated plan");
    assert_eq!(plan.ops.len(), 1);
    assert!(matches!(plan.ops[0], Op::Create { .. }));
    assert!(bootstrap.is_empty());
}

#[test]
fn build_plan_observes_all_schema_types() {
    #[derive(Clone)]
    struct ScopeAdapter {
        seen: std::sync::Arc<std::sync::Mutex<Vec<TypeName>>>,
    }

    #[async_trait::async_trait]
    impl Observer for ScopeAdapter {
        async fn read(
            &self,
            _schema: &alembic_core::Schema,
            types: &[TypeName],
            _state: &StateStore,
        ) -> anyhow::Result<Observation> {
            *self.seen.lock().unwrap() = types.to_vec();
            Ok(Observation::default())
        }
    }

    let mut inventory = inv(vec![obj(
        uid(1),
        "dcim.site",
        "site=fra1",
        json!({ "name": "FRA1", "slug": "fra1" }),
    )]);
    inventory.schema.types.insert(
        "extra.type".to_string(),
        keyed_type(&["name"], &[("name", field_of(FieldType::String))]),
    );

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let adapter = ScopeAdapter {
        seen: std::sync::Arc::clone(&seen),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan =
        futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();
    assert_eq!(plan.ops.len(), 1);
    assert!(seen.lock().unwrap().contains(&t("extra.type")));
}

#[test]
fn apply_plan_blocks_deletes_without_flag() {
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![Op::Delete {
            uid: uid(1),
            type_name: t("dcim.site"),
            key: key_str("site=fra1"),
            backend_id: Some(BackendId::Int(1)),
            refs: Default::default(),
        }],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    let backend = Backend::Adapter(Box::new(adapter));
    let err = futures::executor::block_on(apply_plan(&backend, &plan, &mut state, false, false))
        .unwrap_err()
        .to_string();
    assert!(err.contains("--allow-delete"), "{err}");
    assert!(state.all_mappings().is_empty());
}

#[test]
fn guard_schema_deletes_gate() {
    let clean = ProvisionReport {
        created_object_types: vec!["dcim.widget".to_string()],
        ..Default::default()
    };
    // creates only: allowed regardless of the flag.
    guard_schema_deletes(&clean, false).unwrap();

    let with_deletes = ProvisionReport {
        deleted_object_types: vec!["dcim.widget".to_string()],
        deleted_object_fields: vec!["dcim.gadget.color".to_string()],
        ..Default::default()
    };
    // deletes without the flag: refused, naming both, and the message points at
    // the flag. the names are the operator's only record of what would go.
    let err = guard_schema_deletes(&with_deletes, false).unwrap_err();
    assert!(err.to_string().contains("--allow-delete"), "{err}");
    assert!(err.to_string().contains("- type dcim.widget"), "{err}");
    assert!(
        err.to_string().contains("- field dcim.gadget.color"),
        "{err}"
    );
    // deletes with the flag: allowed.
    guard_schema_deletes(&with_deletes, true).unwrap();
}

#[test]
fn guard_drift_report_refuses_a_write_only_backend() {
    let adapter = || TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    // an emitter is planned against an empty observation, so a report over it
    // would assert absence it never read.
    let emitter = Backend::Emitter(Box::new(adapter()));
    let err = guard_drift_report(&emitter).unwrap_err().to_string();
    // one string, not two: re-inlining a literal at either site breaks this.
    let refused_by_import = emitter.observer().err().unwrap().to_string();
    assert!(err.starts_with(&refused_by_import), "{err}");
    assert!(err.contains("without --report"), "{err}");

    // an observer still reports drift, it just cannot apply it.
    guard_drift_report(&Backend::Observer(Box::new(adapter()))).unwrap();
    guard_drift_report(&Backend::Adapter(Box::new(adapter()))).unwrap();
}

#[test]
fn apply_plan_blocks_schema_deletes_without_flag() {
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![],
        summary: None,
        schema_preview: Some(ProvisionReport {
            deleted_object_types: vec!["dcim.widget".to_string()],
            ..Default::default()
        }),
        effects: None,
        adopt_by_key: None,
    };
    let backend = Backend::Adapter(Box::new(adapter));
    let result = futures::executor::block_on(apply_plan(&backend, &plan, &mut state, false, true));
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("--allow-delete"));
}

#[test]
fn apply_plan_allows_schema_deletes_with_flag() {
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![],
        summary: None,
        schema_preview: Some(ProvisionReport {
            deleted_object_fields: vec!["dcim.widget.color".to_string()],
            ..Default::default()
        }),
        effects: None,
        adopt_by_key: None,
    };
    let backend = Backend::Adapter(Box::new(adapter));
    futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, true)).unwrap();
}

/// an adapter whose write would map uid 1, so an empty state shows it never ran.
fn mapping_adapter() -> TestAdapter {
    TestAdapter {
        observed: Observation::default(),
        report: ApplyReport {
            applied: vec![AppliedOp {
                uid: uid(1),
                type_name: t("dcim.site"),
                backend_id: Some(BackendId::Int(55)),
                adopted: false,
            }],
            ..Default::default()
        },
    }
}

#[test]
fn apply_plan_without_provision_refuses_when_the_live_preview_has_changes() {
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = Plan {
        schema_preview: Some(ProvisionReport::default()),
        ..empty_plan()
    };
    let backend = Backend::Adapter(Box::new(PreviewAdapter {
        preview: ProvisionReport {
            created_fields: vec!["dcim.site.tier".to_string()],
            ..Default::default()
        },
    }));
    let err = futures::executor::block_on(apply_plan(&backend, &plan, &mut state, false, false))
        .unwrap_err()
        .to_string();
    assert!(err.contains("re-run with --provision"), "{err}");
    assert!(err.contains("dcim.site.tier"), "{err}");
}

#[test]
fn apply_plan_without_provision_refuses_a_backend_that_cannot_preview() {
    let (backend, provisioned) = provisioning_emitter(ProvisionReport::default(), None);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let err = futures::executor::block_on(apply_plan(
        &backend,
        &empty_plan(),
        &mut state,
        false,
        false,
    ))
    .unwrap_err()
    .to_string();
    assert!(err.contains("cannot preview schema"), "{err}");
    assert!(
        err.contains("re-run with --provision --allow-delete"),
        "{err}"
    );
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// adapter whose read-only schema preview reports pending deletions, exercising
/// apply's self-preview gate on a plan that carries no precomputed schema_preview.
struct PreviewAdapter {
    preview: ProvisionReport,
}

#[async_trait::async_trait]
impl Observer for PreviewAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        Ok(Observation::default())
    }
}

#[async_trait::async_trait]
impl Emitter for PreviewAdapter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(ApplyReport::default())
    }

    async fn preview_schema(
        &self,
        _schema: &alembic_core::Schema,
    ) -> anyhow::Result<Option<ProvisionReport>> {
        Ok(Some(self.preview.clone()))
    }
}

impl Adapter for PreviewAdapter {}

/// write-only backend that provisions schema, counting the calls: provisioning
/// is a write, so an emitter reaches the same gate a read+write adapter does.
struct ProvisioningEmitter {
    provisioned: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    report: ProvisionReport,
    preview: Option<ProvisionReport>,
}

#[async_trait::async_trait]
impl Emitter for ProvisioningEmitter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(ApplyReport::default())
    }

    async fn ensure_schema(
        &self,
        _schema: &alembic_core::Schema,
    ) -> anyhow::Result<ProvisionReport> {
        self.provisioned
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.report.clone())
    }

    async fn preview_schema(
        &self,
        _schema: &alembic_core::Schema,
    ) -> anyhow::Result<Option<ProvisionReport>> {
        Ok(self.preview.clone())
    }
}

fn provisioning_emitter(
    report: ProvisionReport,
    preview: Option<ProvisionReport>,
) -> (Backend, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let provisioned = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend = Backend::Emitter(Box::new(ProvisioningEmitter {
        provisioned: provisioned.clone(),
        report,
        preview,
    }));
    (backend, provisioned)
}

#[test]
fn apply_plan_provisions_over_a_write_only_backend() {
    let creates = ProvisionReport {
        created_fields: vec!["dcim.site.tier".to_string()],
        ..Default::default()
    };
    let (backend, provisioned) = provisioning_emitter(creates.clone(), Some(creates));
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let report =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, false, true))
            .unwrap();
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(report.provision.created_fields, vec!["dcim.site.tier"]);
}

#[test]
fn apply_plan_self_previews_a_write_only_backend_before_provisioning() {
    let (backend, provisioned) = provisioning_emitter(
        ProvisionReport::default(),
        Some(ProvisionReport {
            deleted_object_types: vec!["dcim.widget".to_string()],
            ..Default::default()
        }),
    );
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let result =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, false, true));
    assert!(result.unwrap_err().to_string().contains("--allow-delete"));
    // refused before the schema write, not after it.
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn apply_plan_refuses_an_emitter_that_cannot_preview() {
    // no preview means no gate, so the run is refused before ensure_schema
    // writes rather than reported in the past tense after it did.
    let (backend, provisioned) = provisioning_emitter(
        ProvisionReport {
            deleted_object_types: vec!["dcim.fossil".to_string()],
            ..Default::default()
        },
        None,
    );
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let err =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, false, true))
            .unwrap_err();
    assert!(err.to_string().contains("cannot preview schema"), "{err}");
    assert!(
        err.to_string().contains("implement preview_schema"),
        "{err}"
    );
    assert!(err.to_string().contains("--allow-delete"), "{err}");
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn apply_plan_provisions_when_the_gate_ran_or_was_waived() {
    let dir = tempdir().unwrap();
    let clean = ProvisionReport {
        created_object_types: vec!["dcim.widget".to_string()],
        ..Default::default()
    };
    // the adapter previews, so the gate runs on what it reported and passes.
    let (backend, _) = provisioning_emitter(clean.clone(), Some(clean));
    let mut state = StateStore::load(dir.path().join("previewed.json")).unwrap();
    futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, false, true))
        .unwrap();

    // --allow-delete short-circuits the gate, so the unpreviewable one provisions.
    let (backend, provisioned) = provisioning_emitter(
        ProvisionReport {
            deleted_object_types: vec!["dcim.fossil".to_string()],
            ..Default::default()
        },
        None,
    );
    let mut state = StateStore::load(dir.path().join("waived.json")).unwrap();
    let report =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, true, true))
            .unwrap();
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(report.provision.deleted_object_types, vec!["dcim.fossil"]);
}

#[test]
fn an_emitter_overriding_neither_provisioning_method_passes_the_gate() {
    // the shape every emit-only adapter ships: the two defaults now agree that
    // it provisions nothing, so the gate has an honest empty preview to run on.
    struct NoProvisioning;
    #[async_trait::async_trait]
    impl Emitter for NoProvisioning {
        async fn write(
            &self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateStore,
        ) -> anyhow::Result<ApplyReport> {
            Ok(ApplyReport::default())
        }
    }
    let backend = Backend::Emitter(Box::new(NoProvisioning));
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let report =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, false, true))
            .unwrap();
    assert!(report.provision.is_empty());
}

#[test]
fn apply_plan_updates_state() {
    // the write report updates the state mapping whether the backend observes
    // or only emits.
    let adapter = || TestAdapter {
        observed: Observation::default(),
        report: ApplyReport {
            applied: vec![AppliedOp {
                uid: uid(1),
                type_name: t("dcim.site"),
                backend_id: Some(BackendId::Int(55)),
                adopted: false,
            }],
            ..Default::default()
        },
    };
    let backends = [
        Backend::Adapter(Box::new(adapter())),
        Backend::Emitter(Box::new(adapter())),
    ];
    for backend in backends {
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let plan = plan_of(vec![create_site(uid(1))]);
        futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false)).unwrap();
        assert_eq!(
            state.backend_id(t("dcim.site"), uid(1)),
            Some(BackendId::Int(55))
        );
    }
}

#[test]
fn apply_plan_refuses_a_plan_made_for_the_other_kind_of_backend() {
    // an emit plan is every declared object as a create, made without observing;
    // a drive plan diffs against an observation an emitter cannot make.
    let adapter = || TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    for (effects, backend, accepted) in [
        (None, Backend::Adapter(Box::new(adapter())), true),
        (None, Backend::Emitter(Box::new(adapter())), true),
        (
            Some(Effects::Drive),
            Backend::Adapter(Box::new(adapter())),
            true,
        ),
        (
            Some(Effects::Emit),
            Backend::Emitter(Box::new(adapter())),
            true,
        ),
        (
            Some(Effects::Emit),
            Backend::Adapter(Box::new(adapter())),
            false,
        ),
        (
            Some(Effects::Drive),
            Backend::Emitter(Box::new(adapter())),
            false,
        ),
    ] {
        let plan = Plan {
            effects,
            ..empty_plan()
        };
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let result =
            futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false));
        match (accepted, result) {
            (true, result) => {
                result.unwrap();
            }
            (false, Ok(_)) => panic!("{effects:?} plan applied to the other kind of backend"),
            (false, Err(err)) => {
                let msg = format!("{err:#}");
                assert!(msg.contains("re-run `alembic plan`"), "{msg}");
            }
        }
    }
}

#[test]
fn apply_plan_clears_state_for_deleted_op() {
    // a delete surfaces as an AppliedOp with no backend id; apply must drop the
    // object's state mapping so the next plan no longer tracks it.
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport {
            applied: vec![AppliedOp {
                uid: uid(1),
                type_name: t("dcim.site"),
                backend_id: None,
                adopted: false,
            }],
            ..Default::default()
        },
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(55));
    let plan = plan_of(vec![delete_site(uid(1))]);
    let backend = Backend::Adapter(Box::new(adapter));
    futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false)).unwrap();
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);
}

#[test]
fn apply_plan_recovers_state_mappings_for_resumed_ops() {
    // the interrupted run never reached a state save, so the ops it applied are in
    // the journal and nowhere else. without this fold a later rename of the object
    // plans a duplicate create.
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport {
            applied: vec![],
            resumed: vec![AppliedOp {
                uid: uid(1),
                type_name: t("dcim.site"),
                backend_id: Some(BackendId::Int(55)),
                adopted: false,
            }],
            ..Default::default()
        },
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan_of(vec![create_site(uid(1))]);
    let backend = Backend::Adapter(Box::new(adapter));
    futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false)).unwrap();
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(55))
    );
}

#[test]
fn apply_plan_keeps_the_mapping_a_resumed_op_has_no_id_for() {
    // a journal written before ids were recorded has none for any op; recovering
    // from it must not clear a mapping that is already good.
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport {
            applied: vec![],
            resumed: vec![AppliedOp {
                uid: uid(1),
                type_name: t("dcim.site"),
                backend_id: None,
                adopted: false,
            }],
            ..Default::default()
        },
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(55));
    let plan = plan_of(vec![create_site(uid(1))]);
    let backend = Backend::Adapter(Box::new(adapter));
    futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false)).unwrap();
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(55))
    );
}

/// provisions in both passes of one apply: a field from `ensure_schema`, a tag
/// from `write` (tags come from the ops, so only the write pass knows them).
struct TwoPassAdapter;

#[async_trait::async_trait]
impl Observer for TwoPassAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        Ok(Observation::default())
    }
}

#[async_trait::async_trait]
impl Emitter for TwoPassAdapter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(ApplyReport {
            provision: ProvisionReport {
                created_tags: vec!["fabric".to_string()],
                ..Default::default()
            },
            ..Default::default()
        })
    }

    async fn ensure_schema(
        &self,
        _schema: &alembic_core::Schema,
    ) -> anyhow::Result<ProvisionReport> {
        Ok(ProvisionReport {
            created_fields: vec!["dcim.site.role".to_string()],
            ..Default::default()
        })
    }
}

impl Adapter for TwoPassAdapter {}

fn empty_plan() -> Plan {
    Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    }
}

fn plan_of(ops: Vec<Op>) -> Plan {
    Plan {
        ops,
        ..empty_plan()
    }
}

fn create_site(uid: Uid) -> Op {
    Op::Create {
        uid,
        type_name: t("dcim.site"),
        desired: node(uid, "dcim.site", "site=fra1", json!({})),
    }
}

fn delete_site(uid: Uid) -> Op {
    Op::Delete {
        uid,
        type_name: t("dcim.site"),
        key: key_str("site=fra1"),
        backend_id: None,
        refs: Default::default(),
    }
}

#[test]
fn apply_plan_merges_both_provision_passes() {
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let backend = Backend::Adapter(Box::new(TwoPassAdapter));
    let report =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, true, true))
            .unwrap();
    // the write pass survives instead of being overwritten by ensure_schema's report,
    assert_eq!(report.provision.created_tags, vec!["fabric".to_string()]);
    // and ensure_schema's categories still come through.
    assert_eq!(
        report.provision.created_fields,
        vec!["dcim.site.role".to_string()]
    );
}

#[test]
fn apply_plan_merges_both_provision_passes_over_a_write_only_backend() {
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    // the same adapter in the write-only box: which box holds it must not decide
    // whether the schema pass runs at all.
    let backend = Backend::Emitter(Box::new(TwoPassAdapter));
    let report =
        futures::executor::block_on(apply_plan(&backend, &empty_plan(), &mut state, true, true))
            .unwrap();
    assert_eq!(report.provision.created_tags, vec!["fabric".to_string()]);
    assert_eq!(
        report.provision.created_fields,
        vec!["dcim.site.role".to_string()]
    );
}

#[test]
fn apply_plan_rejects_read_only_observer() {
    let adapter = TestAdapter {
        observed: Observation::default(),
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = Plan {
        schema: Schema {
            types: BTreeMap::new(),
        },
        ops: vec![],
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    let backend = Backend::Observer(Box::new(adapter));
    let err = futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false))
        .unwrap_err()
        .to_string();
    assert!(err.contains("read-only"));
}

/// two types whose keys reference each other, so neither's key derives a uid
/// before the other's.
fn ref_cycle_inventory() -> Inventory {
    let cycle = |field: &str, target: &str| {
        keyed_type(
            &[field, "name"],
            &[
                (field, ref_to(target)),
                ("name", field_of(FieldType::String)),
            ],
        )
    };
    Inventory {
        scope: None,
        schema: Schema {
            types: BTreeMap::from([
                ("net.a".to_string(), cycle("b", "net.b")),
                ("net.b".to_string(), cycle("a", "net.a")),
            ]),
        },
        objects: vec![
            object(
                uid(1),
                "net.a",
                json!({ "b": uid(2).to_string(), "name": "a1" }),
            ),
            object(
                uid(2),
                "net.b",
                json!({ "a": uid(1).to_string(), "name": "b1" }),
            ),
        ],
    }
}

#[test]
fn build_plan_refuses_a_key_ref_cycle() {
    // both rows are in the read, so only their keys naming each other keeps
    // a uid from deriving.
    let adapter = RefChainAdapter::new(vec![
        (
            t("net.a"),
            BackendId::Int(1),
            json!({ "b": 2, "name": "a1" }),
        ),
        (
            t("net.b"),
            BackendId::Int(2),
            json!({ "a": 1, "name": "b1" }),
        ),
    ]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let error = futures::executor::block_on(build_plan(
        &adapter,
        &ref_cycle_inventory(),
        &mut state,
        false,
    ))
    .unwrap_err()
    .to_string();
    assert!(
        error
            .contains("alembic cannot identify every object the read returned: 1 key reference(s)"),
        "{error}"
    );
    // the walk starts at net.a, so the ref that closes the cycle is net.b's.
    assert!(
        error.contains(
            "- net.b.a -> net.a 1: the net.a it names was read, but the two are keyed on each other, so neither derives a uid"
        ),
        "{error}"
    );
    assert!(!error.contains("did not return one"), "{error}");
}

/// a backend holding a site and a device whose `site` is the site's backend id.
fn ref_backend() -> RefChainAdapter {
    RefChainAdapter::new(vec![
        (t("dcim.site"), BackendId::Int(1), json!({ "slug": "fra1" })),
        (
            t("dcim.device"),
            BackendId::Int(2),
            json!({ "name": "leaf01", "site": 1 }),
        ),
    ])
}

/// a field a type may leave out.
fn optional(r#type: FieldType) -> FieldSchema {
    FieldSchema {
        required: false,
        nullable: true,
        ..field_of(r#type)
    }
}

/// a site keyed on its slug, holding `site_fields` beside it, and a device
/// keyed on its name with an optional ref to the site.
fn site_and_device_schema(site_fields: &[(&str, FieldSchema)]) -> Schema {
    let mut site = vec![("slug", field_of(FieldType::String))];
    site.extend_from_slice(site_fields);
    Schema {
        types: BTreeMap::from([
            ("dcim.site".to_string(), keyed_type(&["slug"], &site)),
            (
                "dcim.device".to_string(),
                keyed_type(
                    &["name"],
                    &[
                        ("name", field_of(FieldType::String)),
                        (
                            "site",
                            optional(FieldType::Ref {
                                target: "dcim.site".to_string(),
                            }),
                        ),
                    ],
                ),
            ),
        ]),
    }
}

fn ref_backend_schema() -> Schema {
    site_and_device_schema(&[])
}

/// the two backend objects as an inventory claiming `site_uid` and `device_uid`,
/// the device referencing the site by uid.
fn ref_backend_inventory(site_uid: Uid, device_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: ref_backend_schema(),
        objects: vec![
            object(site_uid, "dcim.site", json!({ "slug": "fra1" })),
            object(
                device_uid,
                "dcim.device",
                json!({ "name": "leaf01", "site": site_uid.to_string() }),
            ),
        ],
    }
}

/// every backend id state holds answers to one uid, and that uid maps back to it.
fn backend_ids_are_unambiguous(state: &StateStore) -> bool {
    state.all_mappings().iter().all(|(type_name, mapping)| {
        mapping.values().collect::<BTreeSet<_>>().iter().all(|id| {
            state
                .uid_for_backend_id(type_name, id)
                .is_some_and(|uid| mapping.get(&uid) == Some(*id))
        })
    })
}

#[tokio::test]
async fn plan_converges_once_the_desired_set_claims_new_uids() {
    let dir = tempdir().unwrap();
    let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
    // the mappings a settled run left behind, under uids the inventory below
    // no longer claims.
    state.set_backend_id(t("dcim.site"), uid(900), BackendId::Int(1));
    state.set_backend_id(t("dcim.device"), uid(901), BackendId::Int(2));

    let inventory = ref_backend_inventory(uid(10), uid(11));
    let first = build_plan(&ref_backend(), &inventory, &mut state, false)
        .await
        .unwrap();
    // both bindings move to the claimed uids and the read is lifted again under
    // them, so the device's ref names the claimed site and even the first plan
    // is settled.
    assert!(first.ops.is_empty(), "{:?}", first.ops);

    let second = build_plan(&ref_backend(), &inventory, &mut state, false)
        .await
        .unwrap();
    assert!(
        second.ops.is_empty(),
        "the model is settled and replanned anyway: {:?}",
        second.ops
    );
    assert!(backend_ids_are_unambiguous(&state));
}

#[tokio::test]
async fn plan_only_runs_leave_the_mapping_count_flat() {
    let dir = tempdir().unwrap();
    let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
    // an observer can never be applied through, so a plan-only loop is the only
    // thing that ever writes here and nothing prunes behind it.
    for round in 0..4u128 {
        let inventory = ref_backend_inventory(uid(100 + round * 2), uid(101 + round * 2));
        build_plan(&ref_backend(), &inventory, &mut state, false)
            .await
            .unwrap();
    }
    let mappings: usize = state.all_mappings().values().map(|m| m.len()).sum();
    assert_eq!(mappings, 2, "{:?}", state.all_mappings());
}

/// the state a run before this left behind: `dcim.site` mapped from both the
/// uid the inventory declares and a stale one that sorts after it.
fn write_doubled_state(path: &std::path::Path) {
    std::fs::write(
        path,
        r#"{"mappings":{"dcim.device":{"00000000-0000-0000-0000-00000000000b":2},"dcim.site":{"00000000-0000-0000-0000-00000000000a":1,"00000000-0000-0000-0000-000000000384":1}}}"#,
    )
    .unwrap();
}

#[tokio::test]
async fn plan_converges_on_a_state_file_that_already_doubled_a_backend_id() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_state(&path);
    let mut state = StateStore::load(&path).unwrap();

    let inventory = ref_backend_inventory(uid(10), uid(11));
    for round in 0..4 {
        let plan = build_plan(&ref_backend(), &inventory, &mut state, false)
            .await
            .unwrap();
        assert!(plan.ops.is_empty(), "round {round}: {:?}", plan.ops);
    }
    assert!(backend_ids_are_unambiguous(&state));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(10)),
        Some(BackendId::Int(1))
    );
}

#[test]
fn a_doubled_state_file_inverts_to_one_uid_per_backend_id() {
    // why lifting a read goes through the index: the forward map is not
    // single-valued and the index is.
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_state(&path);
    let state = StateStore::load(&path).unwrap();
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 2);

    let by_id = state.backend_ids();
    assert_eq!(
        by_id[&t("dcim.site")],
        BTreeMap::from([(BackendId::Int(1), uid(10))])
    );
    assert_eq!(
        by_id[&t("dcim.device")],
        BTreeMap::from([(BackendId::Int(2), uid(11))])
    );
}

/// a backend holding a site with a field outside its key, and a device
/// referencing it by backend id, so a rename shows up as an update rather than
/// as nothing.
fn rename_backend() -> RefChainAdapter {
    RefChainAdapter::new(vec![
        (
            t("dcim.site"),
            BackendId::Int(1),
            json!({ "slug": "fra1", "status": "active" }),
        ),
        (
            t("dcim.device"),
            BackendId::Int(2),
            json!({ "name": "leaf01", "site": 1 }),
        ),
    ])
}

fn rename_schema() -> Schema {
    site_and_device_schema(&[("status", optional(FieldType::String))])
}

/// the site renamed to `fra2` under `site_uid`, with a status the backend does
/// not hold, plus the device pointing at it.
fn renamed_inventory(site_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: rename_schema(),
        objects: vec![
            object(
                site_uid,
                "dcim.site",
                json!({ "slug": "fra2", "status": "planned" }),
            ),
            object(
                uid(11),
                "dcim.device",
                json!({ "name": "leaf01", "site": site_uid.to_string() }),
            ),
        ],
    }
}

/// a state file mapping `dcim.site` backend id 1 from both uids, and the device
/// from its own.
fn write_doubled_site_state(path: &std::path::Path, first: Uid, second: Uid) {
    std::fs::write(
        path,
        format!(
            r#"{{"mappings":{{"dcim.device":{{"{}":2}},"dcim.site":{{"{first}":1,"{second}":1}}}}}}"#,
            uid(11)
        ),
    )
    .unwrap();
}

fn site_ops(plan: &Plan) -> Vec<&Op> {
    plan.ops
        .iter()
        .filter(|op| op.type_name() == &t("dcim.site"))
        .collect()
}

#[tokio::test]
async fn a_rename_stays_an_update_when_the_stale_uid_sorts_first() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_site_state(&path, uid(1), uid(900));
    let mut state = StateStore::load(&path).unwrap();

    let plan = build_plan(
        &rename_backend(),
        &renamed_inventory(uid(900)),
        &mut state,
        true,
    )
    .await
    .unwrap();
    // the site and the device both match through state.
    assert_eq!(match_counts(&plan), (2, 0, 0, 0));
    let ops = site_ops(&plan);
    assert_eq!(ops.len(), 1, "{:?}", plan.ops);
    assert!(
        matches!(ops[0], Op::Update { uid: u, .. } if *u == uid(900)),
        "the rename must stay an update of the declared uid: {:?}",
        plan.ops
    );
    assert!(
        !plan.ops.iter().any(|op| matches!(op, Op::Delete { .. })),
        "a rename must not delete the object it renames: {:?}",
        plan.ops
    );
    assert_eq!(
        state.uid_for_backend_id(&t("dcim.site"), &BackendId::Int(1)),
        Some(uid(900))
    );
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 1);
}

#[tokio::test]
async fn a_rename_stays_an_update_when_the_stale_uid_sorts_last() {
    // the other arm of the same tiebreak: which uid sorts first decides nothing.
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_site_state(&path, uid(1), uid(900));
    let mut state = StateStore::load(&path).unwrap();

    let plan = build_plan(
        &rename_backend(),
        &renamed_inventory(uid(1)),
        &mut state,
        true,
    )
    .await
    .unwrap();
    let ops = site_ops(&plan);
    assert_eq!(ops.len(), 1, "{:?}", plan.ops);
    assert!(
        matches!(ops[0], Op::Update { uid: u, .. } if *u == uid(1)),
        "{:?}",
        plan.ops
    );
}

#[tokio::test]
async fn plan_converges_when_the_stale_uid_sorts_before_the_declared_uid() {
    // the arm `plan_converges_once_the_desired_set_claims_new_uids` cannot reach:
    // the uid state answers with at load is not the one the inventory claims.
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_site_state(&path, uid(1), uid(900));
    let mut state = StateStore::load(&path).unwrap();

    let inventory = ref_backend_inventory(uid(900), uid(11));
    for round in 0..4 {
        let plan = build_plan(&ref_backend(), &inventory, &mut state, false)
            .await
            .unwrap();
        assert!(plan.ops.is_empty(), "round {round}: {:?}", plan.ops);
    }
    assert!(backend_ids_are_unambiguous(&state));
    assert_eq!(
        state.uid_for_backend_id(&t("dcim.site"), &BackendId::Int(1)),
        Some(uid(900))
    );
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 1);
}

#[tokio::test]
async fn the_inventory_decides_which_uid_answers_when_it_declares_both() {
    // an inventory declaring both uids contradicts itself: one backend object
    // cannot be two objects. the one declared last owns the backend id, the other
    // is planned by key like any object state does not map.
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_site_state(&path, uid(1), uid(900));
    let mut state = StateStore::load(&path).unwrap();

    let inventory = Inventory {
        scope: None,
        schema: rename_schema(),
        objects: vec![
            object(
                uid(1),
                "dcim.site",
                json!({ "slug": "fra1", "status": "active" }),
            ),
            object(
                uid(900),
                "dcim.site",
                json!({ "slug": "fra2", "status": "planned" }),
            ),
        ],
    };
    build_plan(&rename_backend(), &inventory, &mut state, false)
        .await
        .unwrap();
    assert_eq!(
        state.uid_for_backend_id(&t("dcim.site"), &BackendId::Int(1)),
        Some(uid(900))
    );
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 1);
}

/// a single-site observer for the adoption-visibility tests: one dcim.site,
/// slug fra1, backend id 5, fields matching `adoption_inventory`.
struct AdoptionBackend;

#[async_trait::async_trait]
impl Observer for AdoptionBackend {
    async fn read(
        &self,
        schema: &Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        Observation::from_objects([row(
            schema,
            "dcim.site",
            BackendId::Int(5),
            json!({ "slug": "fra1", "status": "active" }),
        )])
    }
}

fn adoption_inventory(site_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: rename_schema(),
        objects: vec![object(
            site_uid,
            "dcim.site",
            json!({ "slug": "fra1", "status": "active" }),
        )],
    }
}

/// brownfield adoption is a semantic event: the run binds identity and says so,
/// and the binding it persists is the one it reported.
#[tokio::test]
async fn a_key_adoption_is_reported_alongside_the_binding_it_writes() {
    let mut state = StateStore::new(None, StateData::default());
    let inventory = adoption_inventory(uid(1));
    let (plan, bootstrap) =
        build_plan_adopting(&AdoptionBackend, &inventory, &mut state, false, true)
            .await
            .unwrap();
    assert!(plan.ops.is_empty(), "converged adoption plans nothing");
    assert_eq!(bootstrap.adoptions.len(), 1);
    let matching = plan.summary.as_ref().unwrap().matching.as_ref().unwrap();
    assert_eq!(matching.by_state, 0);
    assert_eq!(matching.by_key, 1);
    assert_eq!(matching.adopted, 1);
    assert_eq!(matching.to_create, 0);
    let adoption = &bootstrap.adoptions[0];
    assert_eq!(adoption.type_name, t("dcim.site"));
    assert_eq!(adoption.uid, uid(1));
    assert_eq!(adoption.backend_id, BackendId::Int(5));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(5)),
        "the reported adoption is the binding that was written"
    );
}

/// --no-adopt: state-known objects still match; nothing new is adopted, so an
/// unknown declared object plans as a create and identity memory stays empty.
#[tokio::test]
async fn no_adopt_plans_unknown_objects_as_creates() {
    let mut state = StateStore::new(None, StateData::default());
    let inventory = adoption_inventory(uid(1));
    let (plan, bootstrap) =
        build_plan_adopting(&AdoptionBackend, &inventory, &mut state, false, false)
            .await
            .unwrap();
    assert!(bootstrap.is_empty());
    assert_eq!(plan.ops.len(), 1);
    assert!(matches!(plan.ops[0], Op::Create { .. }));
    assert_eq!(match_counts(&plan), (0, 0, 0, 1));
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);

    // a state-known object still matches without adoption.
    let mut warm = StateStore::new(None, StateData::default());
    warm.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));
    let (plan, bootstrap) =
        build_plan_adopting(&AdoptionBackend, &inventory, &mut warm, false, false)
            .await
            .unwrap();
    assert!(bootstrap.is_empty());
    assert!(plan.ops.is_empty(), "state-known objects still converge");
    assert_eq!(match_counts(&plan), (1, 0, 0, 0));
}

/// adopting an object another uid used to answer for supersedes that binding,
/// and the supersede is reported next to the adoption.
#[tokio::test]
async fn a_superseding_adoption_reports_the_displaced_uid() {
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(9), BackendId::Int(5));
    let inventory = adoption_inventory(uid(1));
    let (_, bootstrap) = build_plan_adopting(&AdoptionBackend, &inventory, &mut state, false, true)
        .await
        .unwrap();
    assert_eq!(bootstrap.adoptions.len(), 1);
    assert_eq!(bootstrap.superseded.len(), 1);
    let superseded = &bootstrap.superseded[0];
    assert_eq!(superseded.superseded, uid(9));
    assert_eq!(superseded.by, uid(1));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(9)),
        None,
        "the displaced uid lost its binding"
    );
}

/// A stale state ID can resolve by key on a full observation without writing
/// a replacement binding; key matches and adoptions must be distinct counters.
#[tokio::test]
async fn stale_state_id_falls_back_by_key_without_adoption() {
    let inventory = adoption_inventory(uid(1));
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(99));
    let (plan, bootstrap) =
        build_plan_adopting(&AdoptionBackend, &inventory, &mut state, true, true)
            .await
            .unwrap();
    assert!(plan.ops.is_empty());
    assert!(bootstrap.adoptions.is_empty());
    assert_eq!(match_counts(&plan), (0, 1, 0, 0));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(99))
    );
}

/// identity is the uid alone: declaring an object under a new type keeps its
/// uid and re-materializes it, so the plan is a create and a delete carrying
/// one uid, with the create ordered first by `sort_ops_for_apply`.
#[tokio::test]
async fn a_retype_plans_create_and_delete_under_one_uid() {
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));
    let mut inventory = adoption_inventory(uid(1));
    // rename_schema declares dcim.site only; add the target vocabulary.
    let site_schema = inventory.schema.types["dcim.site"].clone();
    inventory
        .schema
        .types
        .insert("location.site".to_string(), site_schema);
    inventory.objects = vec![object(
        uid(1),
        "location.site",
        json!({ "slug": "fra1", "status": "active" }),
    )];

    let (plan, _) = build_plan_adopting(&AdoptionBackend, &inventory, &mut state, true, true)
        .await
        .unwrap();
    let mut kinds: Vec<_> = plan
        .ops
        .iter()
        .map(|op| (op.uid(), op.type_name().as_str().to_string()))
        .collect();
    kinds.sort();
    assert_eq!(plan.ops.len(), 2, "{:?}", plan.ops);
    assert!(
        plan.ops.iter().all(|op| op.uid() == uid(1)),
        "one logical object: {kinds:?}"
    );

    let ordered = sort_ops_for_apply(&plan.ops);
    assert!(matches!(ordered[0], Op::Create { .. }));
    assert!(matches!(ordered[1], Op::Delete { .. }));
}

/// deletion addresses objects by backend id, so unmanaged same-key twins are
/// deletable without ever being told apart by key: both plan as deletes, each
/// carrying its own id, and drift lists both as extra.
#[tokio::test]
async fn unmanaged_twins_both_plan_as_deletes_by_id() {
    struct TwinAdapter;

    #[async_trait::async_trait]
    impl Observer for TwinAdapter {
        async fn read(
            &self,
            _schema: &alembic_core::Schema,
            _types: &[TypeName],
            _state: &StateStore,
        ) -> anyhow::Result<Observation> {
            let mut observed = Observation::default();
            for id in [7u64, 9] {
                observed.insert(seen(
                    "dcim.site",
                    "site=dup",
                    json!({ "name": "Ghost", "slug": "dup" }),
                    Some(BackendId::Int(id)),
                ))?;
            }
            Ok(observed)
        }
    }

    let desired = inv(vec![obj(
        uid(1),
        "dcim.site",
        "site=ams1",
        json!({ "name": "AMS1", "slug": "ams1" }),
    )]);
    let mut state = StateStore::new(None, StateData::default());
    let (plan, _) = build_plan_adopting(&TwinAdapter, &desired, &mut state, true, true)
        .await
        .unwrap();

    let mut delete_ids: Vec<_> = plan
        .ops
        .iter()
        .filter_map(|op| match op {
            Op::Delete { backend_id, .. } => backend_id.clone(),
            _ => None,
        })
        .collect();
    delete_ids.sort_by_key(|id| id.to_string());
    assert_eq!(delete_ids, vec![BackendId::Int(7), BackendId::Int(9)]);

    let drift = crate::DriftReport::from_plan(&plan);
    assert_eq!(drift.extra.len(), 2, "both twins surface as extra");
}

// --- first-contact adoption rebinds observed refs (issue #494) ---

/// a device, an interface keyed by `(device, name)`, and an ip assigned to it.
fn device_interface_ip_schema() -> Schema {
    Schema {
        types: BTreeMap::from([
            (
                "dcim.device".to_string(),
                keyed_type(&["name"], &[("name", field_of(FieldType::String))]),
            ),
            (
                "dcim.interface".to_string(),
                keyed_type(
                    &["device", "name"],
                    &[
                        ("device", ref_to("dcim.device")),
                        ("name", field_of(FieldType::String)),
                    ],
                ),
            ),
            (
                "ipam.ip_address".to_string(),
                keyed_type(
                    &["address"],
                    &[
                        ("address", field_of(FieldType::String)),
                        (
                            "assigned_object",
                            optional(FieldType::Ref {
                                target: "dcim.interface".to_string(),
                            }),
                        ),
                    ],
                ),
            ),
        ]),
    }
}

/// the backend already holds all three, and nothing is in state.
fn populated_backend() -> RefChainAdapter {
    RefChainAdapter::new(vec![
        (
            t("dcim.device"),
            BackendId::Int(1),
            json!({ "name": "leaf01" }),
        ),
        (
            t("dcim.interface"),
            BackendId::Int(10),
            json!({ "device": 1, "name": "eth0" }),
        ),
        (
            t("ipam.ip_address"),
            BackendId::Int(20),
            json!({ "address": "10.0.0.10/24", "assigned_object": 10 }),
        ),
    ])
}

#[tokio::test]
async fn first_contact_adoption_rebinds_refs_and_adopts_ref_keyed_objects() {
    let (device, interface, ip) = (uid(1), uid(2), uid(3));
    let inventory = Inventory {
        scope: None,
        schema: device_interface_ip_schema(),
        objects: vec![
            object(device, "dcim.device", json!({ "name": "leaf01" })),
            object(
                interface,
                "dcim.interface",
                json!({ "device": device.to_string(), "name": "eth0" }),
            ),
            object(
                ip,
                "ipam.ip_address",
                json!({ "address": "10.0.0.10/24", "assigned_object": interface.to_string() }),
            ),
        ],
    };
    let mut state = StateStore::new(None, StateData::default());

    let (plan, bootstrap) =
        build_plan_adopting(&populated_backend(), &inventory, &mut state, false, true)
            .await
            .unwrap();

    assert_eq!(bootstrap.adoptions.len(), 3, "{:?}", bootstrap.adoptions);
    assert_eq!(
        state.backend_id(t("dcim.interface"), interface),
        Some(BackendId::Int(10)),
        "the ref-keyed interface is adopted, not created again"
    );
    assert!(plan.ops.is_empty(), "nothing to change: {:?}", plan.ops);
}

const INTERFACE_BACKEND_ID: &str = "3240a061-1422-4d1c-a78b-f78db1d1cfd8";

/// nautobot reports a generic fk's id half as the target's bare backend id, a
/// uuid string; once adoption binds that target it reads back as the declared uid.
fn string_id_backend() -> RefChainAdapter {
    RefChainAdapter::new(vec![
        (
            t("dcim.interface"),
            BackendId::String(INTERFACE_BACKEND_ID.to_string()),
            json!({ "name": "eth0" }),
        ),
        (
            t("ipam.ip_address"),
            BackendId::String("36592b0f-303f-439a-885b-14772174e720".to_string()),
            json!({ "address": "10.0.0.10/24", "assigned_object": INTERFACE_BACKEND_ID }),
        ),
    ])
}

#[tokio::test]
async fn first_contact_adoption_rebinds_a_bare_string_backend_id_ref() {
    let (interface, ip) = (uid(2), uid(3));
    let mut schema = device_interface_ip_schema();
    schema.types.insert(
        "dcim.interface".to_string(),
        keyed_type(&["name"], &[("name", field_of(FieldType::String))]),
    );
    let inventory = Inventory {
        scope: None,
        schema,
        objects: vec![
            object(interface, "dcim.interface", json!({ "name": "eth0" })),
            object(
                ip,
                "ipam.ip_address",
                json!({ "address": "10.0.0.10/24", "assigned_object": interface.to_string() }),
            ),
        ],
    };
    let mut state = StateStore::new(None, StateData::default());

    let (plan, bootstrap) =
        build_plan_adopting(&string_id_backend(), &inventory, &mut state, false, true)
            .await
            .unwrap();

    assert_eq!(bootstrap.adoptions.len(), 2);
    assert!(plan.ops.is_empty(), "nothing to change: {:?}", plan.ops);
}

// --- guard_stale_plan (issue #467) ---

fn observed_site(name: &str) -> Observation {
    let mut observed = Observation::default();
    observed
        .insert(seen(
            "dcim.site",
            "slug=fra1",
            json!({"name": name}),
            Some(BackendId::Int(1)),
        ))
        .unwrap();
    observed
}

fn site_backend(observed: Observation) -> Backend {
    Backend::Adapter(Box::new(TestAdapter {
        observed,
        report: ApplyReport::default(),
    }))
}

/// a plan made against `then`, and the state it bound; the guard then runs
/// against `now`.
fn stale_check(then: Observation, now: Observation) -> anyhow::Result<()> {
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let inventory = inv(vec![site]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let backend = site_backend(then);
    let plan = futures::executor::block_on(build_plan(
        backend.observer().unwrap(),
        &inventory,
        &mut state,
        false,
    ))
    .unwrap();
    futures::executor::block_on(guard_stale_plan(&site_backend(now), &plan, &state))
}

#[test]
fn guard_stale_plan_passes_a_backend_that_did_not_move() {
    stale_check(observed_site("A"), observed_site("A")).unwrap();
    // nothing to create: an empty observation stays empty
    stale_check(Observation::default(), Observation::default()).unwrap();
}

#[test]
fn guard_stale_plan_names_a_field_that_moved() {
    let err = stale_check(observed_site("A"), observed_site("C")).unwrap_err();
    let msg = format!("{err:#}");
    assert!(err.downcast_ref::<StalePlan>().is_some(), "{msg}");
    assert!(
        msg.contains(r#"dcim.site {"slug":"fra1"}: `name` is "C", planned against "A""#),
        "{msg}"
    );
}

#[test]
fn guard_stale_plan_names_a_create_that_now_collides() {
    let err = stale_check(Observation::default(), observed_site("C")).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("did not exist when planned and now does"),
        "{msg}"
    );
}

#[test]
fn guard_stale_plan_names_an_update_whose_object_is_gone() {
    let err = stale_check(observed_site("A"), Observation::default()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("no longer exists on the backend"), "{msg}");
}

#[test]
fn guard_stale_plan_passes_what_was_applied_already() {
    // the update landed (an interrupted run, or the same edit by hand)
    stale_check(observed_site("A"), observed_site("B")).unwrap();
    // the create landed with the declared values
    stale_check(Observation::default(), observed_site("B")).unwrap();
}

#[test]
fn guard_stale_plan_skips_a_backend_that_cannot_observe() {
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan_write_only(&Tree::join(inv(vec![site])).unwrap(), &state).unwrap();
    let backend = Backend::Emitter(Box::new(TestAdapter {
        observed: observed_site("C"),
        report: ApplyReport::default(),
    }));
    futures::executor::block_on(guard_stale_plan(&backend, &plan, &state)).unwrap();
}

#[test]
fn guard_stale_plan_re_diffs_a_no_adopt_plan_without_adopting() {
    // the twin is what --no-adopt planned: the same-key object was there, unbound
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let inventory = inv(vec![site]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let backend = site_backend(observed_site("A"));
    let (plan, _) = futures::executor::block_on(build_plan_adopting(
        backend.observer().unwrap(),
        &inventory,
        &mut state,
        false,
        false,
    ))
    .unwrap();
    assert_eq!(plan.adopt_by_key, Some(false));
    assert!(matches!(plan.ops.as_slice(), [Op::Create { .. }]));
    futures::executor::block_on(guard_stale_plan(&backend, &plan, &state)).unwrap();

    // a plan from before the field re-diffs adopting, as it did
    let legacy = Plan {
        adopt_by_key: None,
        ..plan
    };
    let err = futures::executor::block_on(guard_stale_plan(&backend, &legacy, &state)).unwrap_err();
    assert!(format!("{err:#}").contains("did not exist when planned and now does"));
}

#[test]
fn guard_stale_plan_re_diffs_a_bound_object_under_a_no_adopt_plan() {
    // an earlier adopting plan bound the site; --no-adopt keeps that binding
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let inventory = inv(vec![site]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let backend = site_backend(observed_site("A"));
    let plan_with = |state: &mut StateStore, adopt_by_key| {
        futures::executor::block_on(build_plan_adopting(
            backend.observer().unwrap(),
            &inventory,
            state,
            false,
            adopt_by_key,
        ))
        .unwrap()
        .0
    };
    plan_with(&mut state, true);
    let plan = plan_with(&mut state, false);
    assert_eq!(plan.adopt_by_key, Some(false));
    assert!(matches!(plan.ops.as_slice(), [Op::Update { .. }]));
    futures::executor::block_on(guard_stale_plan(&backend, &plan, &state)).unwrap();

    let moved = site_backend(observed_site("C"));
    let err = futures::executor::block_on(guard_stale_plan(&moved, &plan, &state)).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains(r#"dcim.site {"slug":"fra1"}: `name` is "C", planned against "A""#),
        "{msg}"
    );
}

/// writes through the shared apply loop with a writer whose every create is refused
/// and finds object 7 holding the key.
struct TwinEmitter;

struct TwinWriter;

#[async_trait::async_trait]
impl alembic_adapter_sdk::Writer for TwinWriter {
    type Error = anyhow::Error;

    async fn create(
        &mut self,
        _type_name: &TypeName,
        _fields: &alembic_core::Fields<BackendId>,
    ) -> anyhow::Result<alembic_adapter_sdk::Created<anyhow::Error>> {
        Ok(alembic_adapter_sdk::Created::Conflict(anyhow::anyhow!(
            "the key is taken"
        )))
    }

    async fn update(
        &mut self,
        type_name: &TypeName,
        _id: &BackendId,
        _fields: &alembic_core::Fields<BackendId>,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!("{type_name} is not updated here"))
    }

    async fn delete(&mut self, type_name: &TypeName, _id: &BackendId) -> anyhow::Result<()> {
        Err(anyhow::anyhow!("{type_name} is not deleted here"))
    }

    async fn find(
        &mut self,
        _type_name: &TypeName,
        _key: &alembic_core::Key<BackendId>,
    ) -> anyhow::Result<Option<BackendId>> {
        Ok(Some(BackendId::Int(7)))
    }
}

#[async_trait::async_trait]
impl Emitter for TwinEmitter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        ops: &[Op],
        state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        crate::apply_journaled(state, "twin", ops, &mut TwinWriter).await
    }
}

#[test]
fn apply_adopts_a_conflicting_create_only_when_the_plan_adopts_by_key() {
    let site = node(uid(1), "dcim.site", "name=FRA1", json!({}));
    let plan = |adopt_by_key| Plan {
        ops: vec![Op::Create {
            uid: uid(1),
            type_name: t("dcim.site"),
            desired: site.clone(),
        }],
        adopt_by_key,
        ..empty_plan()
    };
    let backend = Backend::Emitter(Box::new(TwinEmitter));

    // a plan that predates the field adopted, so apply does too
    for adopt_by_key in [Some(true), None] {
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let report = futures::executor::block_on(apply_plan(
            &backend,
            &plan(adopt_by_key),
            &mut state,
            true,
            false,
        ))
        .unwrap();
        assert!(report.applied[0].adopted);
        assert_eq!(
            state.backend_id(t("dcim.site"), uid(1)),
            Some(BackendId::Int(7))
        );
    }

    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let err = futures::executor::block_on(apply_plan(
        &backend,
        &plan(Some(false)),
        &mut state,
        true,
        false,
    ))
    .unwrap_err();
    let chain = format!("{err:#}");
    assert!(
        chain.contains("create dcim.site {\"name\":\"FRA1\"} conflicts with an existing object of the same key (backend id 7)"),
        "{chain}"
    );
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);
}

/// answers every write with a fixed report, as an external adapter does after
/// running its own loop: the engine sees the report, not the ops as they land.
struct ReportingEmitter(ApplyReport);

#[async_trait::async_trait]
impl Emitter for ReportingEmitter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(self.0.clone())
    }
}

#[test]
fn a_no_adopt_apply_binds_nothing_from_a_report_with_an_adopted_op() {
    let site = node(uid(1), "dcim.site", "name=FRA1", json!({}));
    let prefix = node(uid(2), "ipam.prefix", "prefix=10.0.0.0/24", json!({}));
    let plan = Plan {
        ops: [site, prefix]
            .into_iter()
            .map(|desired| Op::Create {
                uid: desired.uid,
                type_name: desired.type_name().clone(),
                desired,
            })
            .collect(),
        adopt_by_key: Some(false),
        ..empty_plan()
    };
    let site_adopted = AppliedOp {
        uid: uid(1),
        type_name: t("dcim.site"),
        backend_id: Some(BackendId::Int(101)),
        adopted: true,
    };
    let prefix_created = AppliedOp {
        uid: uid(2),
        type_name: t("ipam.prefix"),
        backend_id: Some(BackendId::Int(102)),
        adopted: false,
    };
    // an adopted op is refused whether this run applied it or resumed it
    let reports = [
        ApplyReport {
            applied: vec![site_adopted.clone(), prefix_created.clone()],
            ..Default::default()
        },
        ApplyReport {
            resumed: vec![site_adopted],
            applied: vec![prefix_created],
            ..Default::default()
        },
    ];
    for report in reports {
        let backend = Backend::Emitter(Box::new(ReportingEmitter(report)));
        let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
        let err = futures::executor::block_on(apply_plan(&backend, &plan, &mut state, true, false))
            .unwrap_err();
        let chain = format!("{err:#}");
        assert!(
            chain.contains("- dcim.site {\"name\":\"FRA1\"} -> backend id 101"),
            "{chain}"
        );
        assert!(!chain.contains("ipam.prefix"), "{chain}");
        assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);
        assert_eq!(state.backend_id(t("ipam.prefix"), uid(2)), None);
    }
}

// --- run_plan and run_apply ---

fn site_tree() -> Tree {
    Tree::join(inv(vec![obj(
        uid(1),
        "dcim.site",
        "slug=fra1",
        json!({"name": "B"}),
    )]))
    .unwrap()
}

fn test_context(identity: &BackendIdentity) -> StateContext {
    StateContext {
        storage: "local".to_string(),
        location: "state.json".to_string(),
        present: false,
        backend: identity.clone(),
        bindings_loaded: 0,
    }
}

fn stamped_state(identity: &BackendIdentity) -> StateStore {
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.ensure_backend(identity).unwrap();
    state
}

async fn plan_site(backend: &Backend, state: &mut StateStore, identity: &BackendIdentity) -> Plan {
    let (plan, _) = run_plan(
        backend,
        &site_tree(),
        state,
        test_context(identity),
        false,
        true,
        |_| Ok(()),
    )
    .await
    .unwrap();
    plan
}

#[tokio::test]
async fn run_plan_completes_the_plan_for_every_kind_of_backend() {
    let identity = BackendIdentity::new("test", "one");
    let preview = ProvisionReport {
        created_fields: vec!["dcim.site.tier".to_string()],
        ..Default::default()
    };
    let (emitter, _) = provisioning_emitter(ProvisionReport::default(), Some(preview.clone()));
    let observer = Backend::Observer(Box::new(TestAdapter {
        observed: observed_site("A"),
        report: ApplyReport::default(),
    }));
    let adapter = Backend::Adapter(Box::new(PreviewAdapter {
        preview: preview.clone(),
    }));
    for (backend, effects, previewed) in [
        (emitter, Some(Effects::Emit), Some(preview.clone())),
        (observer, None, None),
        (adapter, Some(Effects::Drive), Some(preview.clone())),
    ] {
        let mut state = StateStore::new(None, StateData::default());
        let mut handed = None;
        let (plan, _) = run_plan(
            &backend,
            &site_tree(),
            &mut state,
            test_context(&identity),
            false,
            true,
            |answer| {
                if let SchemaPreview::Report(report) = answer {
                    handed = Some(report.clone());
                }
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(plan.effects, effects);
        assert_eq!(plan.schema_preview, previewed);
        assert_eq!(handed, previewed);
        assert_eq!(
            plan.summary.and_then(|summary| summary.state),
            Some(test_context(&identity))
        );
    }
}

/// a read+write backend whose observation fails.
struct UnreadableAdapter;

#[async_trait::async_trait]
impl Observer for UnreadableAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<Observation> {
        Err(anyhow::anyhow!("read refused"))
    }
}

#[async_trait::async_trait]
impl Emitter for UnreadableAdapter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        Ok(ApplyReport::default())
    }
}

impl Adapter for UnreadableAdapter {}

#[tokio::test]
async fn run_plan_hands_over_the_preview_before_it_observes() {
    let identity = BackendIdentity::new("test", "one");
    let backend = Backend::Adapter(Box::new(UnreadableAdapter));
    let mut state = StateStore::new(None, StateData::default());
    let mut previewed = false;
    let result = run_plan(
        &backend,
        &site_tree(),
        &mut state,
        test_context(&identity),
        false,
        true,
        |_| {
            previewed = true;
            Ok(())
        },
    )
    .await;
    let msg = result.err().map(|err| format!("{err:#}"));
    assert!(
        msg.as_deref()
            .is_some_and(|msg| msg.contains("read refused")),
        "{msg:?}"
    );
    assert!(
        previewed,
        "the preview is handed over even when observing fails"
    );
}

#[tokio::test]
async fn run_plan_refuses_a_store_stamped_for_another_backend() {
    let identity = BackendIdentity::new("test", "one");
    let backend = site_backend(observed_site("A"));
    let mut state = stamped_state(&BackendIdentity::new("test", "other"));
    let result = run_plan(
        &backend,
        &site_tree(),
        &mut state,
        test_context(&identity),
        false,
        true,
        |_| Ok(()),
    )
    .await;
    let msg = result.err().map(|err| format!("{err:#}"));
    assert!(
        msg.as_deref()
            .is_some_and(|msg| msg.contains("this state belongs to test (other)")),
        "{msg:?}"
    );
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);
}

#[tokio::test]
async fn run_plan_then_run_apply_on_a_fresh_store() {
    let identity = BackendIdentity::new("test", "one");
    let backend = site_backend(observed_site("A"));
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan_site(&backend, &mut state, &identity).await;
    run_apply(&backend, &identity, &plan, &mut state, false, false, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn run_apply_refuses_a_store_stamped_for_another_backend() {
    let backend = Backend::Adapter(Box::new(mapping_adapter()));
    let mut state = stamped_state(&BackendIdentity::new("test", "other"));
    let result = run_apply(
        &backend,
        &BackendIdentity::new("test", "one"),
        &empty_plan(),
        &mut state,
        false,
        false,
        true,
    )
    .await;
    let msg = result.err().map(|err| format!("{err:#}"));
    assert!(
        msg.as_deref()
            .is_some_and(|msg| msg.contains("this state belongs to test (other)")),
        "{msg:?}"
    );
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);
}

#[tokio::test]
async fn run_apply_refuses_a_stale_plan_unless_the_check_is_off() {
    let identity = BackendIdentity::new("test", "one");
    let mut state = stamped_state(&identity);
    let plan = plan_site(&site_backend(observed_site("A")), &mut state, &identity).await;
    let moved = site_backend(observed_site("C"));

    let result = run_apply(&moved, &identity, &plan, &mut state, false, false, true).await;
    let err = result.err();
    assert!(
        err.as_ref()
            .is_some_and(|err| err.downcast_ref::<StalePlan>().is_some()),
        "{err:?}"
    );

    run_apply(&moved, &identity, &plan, &mut state, false, false, false)
        .await
        .unwrap();
}

#[tokio::test]
async fn run_apply_refuses_a_plan_made_for_the_other_kind_of_backend() {
    let identity = BackendIdentity::new("test", "one");
    let mut state = stamped_state(&identity);
    let (emitter, _) =
        provisioning_emitter(ProvisionReport::default(), Some(ProvisionReport::default()));
    let plan = plan_site(&emitter, &mut state, &identity).await;
    let backend = Backend::Adapter(Box::new(mapping_adapter()));

    let result = run_apply(&backend, &identity, &plan, &mut state, false, false, true).await;
    let msg = result.err().map(|err| format!("{err:#}"));
    assert!(
        msg.as_deref()
            .is_some_and(|msg| msg.contains("re-run `alembic plan`")),
        "{msg:?}"
    );
    assert_eq!(state.backend_id(t("dcim.site"), uid(1)), None);

    // a plan written before `effects` existed applies as it did then.
    let unmarked = Plan {
        effects: None,
        ..plan
    };
    run_apply(
        &backend, &identity, &unmarked, &mut state, false, false, true,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn run_apply_applies_a_good_plan_and_stamps_a_fresh_store() {
    let identity = BackendIdentity::new("test", "one");
    let backend = Backend::Adapter(Box::new(mapping_adapter()));
    let plan = plan_site(&backend, &mut stamped_state(&identity), &identity).await;
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();

    let report = run_apply(&backend, &identity, &plan, &mut state, false, false, true)
        .await
        .unwrap();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(55))
    );
    assert_eq!(state.backend_identity(), Some(&identity));
}

#[test]
fn apply_plan_refuses_a_report_naming_ops_outside_the_plan() {
    // the plan updates fra1 alone. a report that also names ber1, or fra1 under
    // a type the plan never touched, would rebind objects nothing planned.
    let plan = plan_of(vec![Op::Update {
        uid: uid(1),
        type_name: t("dcim.site"),
        desired: node(uid(1), "dcim.site", "site=fra1", json!({})),
        changes: vec![],
        backend_id: Some(BackendId::Int(2)),
    }]);
    let applied = |n: u128, type_name: &str, id: u64| AppliedOp {
        uid: uid(n),
        type_name: t(type_name),
        backend_id: Some(BackendId::Int(id)),
        adopted: false,
    };
    for stray in [applied(2, "dcim.site", 2), applied(1, "not.in.plan", 42)] {
        for resumed in [false, true] {
            let entries = vec![applied(1, "dcim.site", 2), stray.clone()];
            let report = if resumed {
                ApplyReport {
                    resumed: entries,
                    ..Default::default()
                }
            } else {
                ApplyReport {
                    applied: entries,
                    ..Default::default()
                }
            };
            let backend = Backend::Adapter(Box::new(TestAdapter {
                observed: Observation::default(),
                report,
            }));
            let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
            state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(2));
            state.set_backend_id(t("dcim.site"), uid(2), BackendId::Int(1));
            let before = state.all_mappings().clone();
            let result =
                futures::executor::block_on(apply_plan(&backend, &plan, &mut state, false, false));
            assert_eq!(
                state.all_mappings(),
                &before,
                "a stray {} entry changed state (resumed: {resumed})",
                stray.type_name
            );
            let msg = format!("{:#}", result.expect_err("stray entry accepted"));
            assert!(
                msg.contains(&format!("{} {}", stray.type_name, stray.uid)),
                "{msg}"
            );
        }
    }
}
