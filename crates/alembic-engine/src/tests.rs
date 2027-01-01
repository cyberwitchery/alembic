use super::*;

/// test-side plumbing: most plan tests care about the plan alone, so this
/// keeps the call sites on the plan while `build_plan` also reports what
/// bootstrap wrote. adoption reporting has its own tests.
async fn build_plan(
    adapter: &(dyn Observer + '_),
    inventory: &alembic_core::Inventory,
    state: &mut StateStore,
    allow_delete: bool,
) -> anyhow::Result<Plan> {
    crate::build_plan(adapter, inventory, state, allow_delete, true)
        .await
        .map(|(plan, _)| plan)
}
use crate::adapter_ops::state_mappings_from_state;
use crate::pipeline::guard_schema_deletes;
use crate::planner::plan;
use alembic_adapter_sdk::{
    AppliedOp, ApplyReport, BackendId, Consequence, Op, OpRef, ProvisionReport, StateData,
};
use alembic_core::{
    FieldSchema, FieldType, Inventory, JsonMap, Key, Object, Schema, TypeName, TypeSchema, Uid,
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

fn attrs_map(value: serde_json::Value) -> JsonMap {
    let serde_json::Value::Object(map) = value else {
        panic!("attrs must be a json object");
    };
    map.into_iter().collect::<BTreeMap<_, _>>().into()
}

fn key_str(raw: &str) -> Key {
    let mut map = BTreeMap::new();
    for segment in raw.split(';') {
        let (field, value) = segment
            .split_once('=')
            .unwrap_or_else(|| panic!("invalid key segment: {segment}"));
        map.insert(
            field.to_string(),
            serde_json::Value::String(value.to_string()),
        );
    }
    Key::from(map)
}

fn obj(uid: Uid, type_name: &str, key: &str, attrs: serde_json::Value) -> Object {
    Object::new(uid, t(type_name), key_str(key), attrs_map(attrs)).unwrap()
}

fn inv(objects: Vec<Object>) -> Inventory {
    let schema = schema_for(&objects);
    Inventory {
        scope: None,
        schema,
        objects,
    }
}

fn schema_for(objects: &[Object]) -> Schema {
    let mut types: BTreeMap<String, TypeSchema> = BTreeMap::new();
    for object in objects {
        let entry = types
            .entry(object.type_name.as_str().to_string())
            .or_insert_with(|| TypeSchema {
                key: BTreeMap::new(),
                fields: BTreeMap::new(),
            });
        for field in object.key.keys() {
            entry.key.entry(field.clone()).or_insert(FieldSchema {
                r#type: FieldType::Json,
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            });
        }
        for field in object.attrs.keys() {
            entry.fields.entry(field.clone()).or_insert(FieldSchema {
                r#type: FieldType::Json,
                required: false,
                nullable: true,
                description: None,
                format: None,
                pattern: None,
            });
        }
    }
    Schema { types }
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
    key:
      site: "child"
    attrs:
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
      key:
        site:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000002"
    type: dcim.site
    key:
      site: "base"
    attrs:
      name: "Base"
      slug: "base"
"#,
            child.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&base).unwrap();
    assert_eq!(inventory.objects.len(), 2);
}

#[test]
fn load_json_inventory() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("inventory.json");
    std::fs::write(
        &path,
        r#"{ "schema": { "types": { "dcim.site": { "key": { "site": { "type": "slug" } }, "fields": { "name": { "type": "string" }, "slug": { "type": "slug" } } } } }, "objects": [ { "uid": "00000000-0000-0000-0000-000000000010", "type": "dcim.site", "key": { "site": "fra1" }, "attrs": { "name": "FRA1", "slug": "fra1" } } ] }"#,
    )
    .unwrap();

    let inventory = load_inventory(&path).unwrap();
    assert_eq!(inventory.objects.len(), 1);
}

#[test]
fn load_generic_kind_as_generic_attrs() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("generic.yaml");
    std::fs::write(
        &path,
        r#"schema:
  types:
    services.vpn:
      key:
        vpn:
          type: slug
      fields:
        peers:
          type: json
        pre_shared_key:
          type: string
    dcim.site:
      key:
        site:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000010"
    type: services.vpn
    key:
      vpn: "corp"
    attrs:
      peers:
        - name: site1
          ip: 10.0.0.1
      pre_shared_key: "secret"
  - uid: "00000000-0000-0000-0000-000000000011"
    type: dcim.site
    key:
      site: "fra1"
    attrs:
      name: "FRA1"
      slug: "fra1"
"#,
    )
    .unwrap();

    let inventory = load_inventory(&path).unwrap();
    let generic = &inventory.objects[0];
    assert_eq!(generic.type_name.as_str(), "services.vpn");
    assert!(generic.attrs.contains_key("pre_shared_key"));
    let typed = &inventory.objects[1];
    assert_eq!(typed.type_name.as_str(), "dcim.site");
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
      key:
        site:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000020"
    type: dcim.site
    key:
      site: "a"
    attrs:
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
    key:
      site: "b"
    attrs:
      name: "B"
      slug: "b"
"#,
            a.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&b).unwrap();
    assert_eq!(inventory.objects.len(), 2);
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
      key:
        site:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
objects:
  - uid: "00000000-0000-0000-0000-000000000030"
    type: dcim.site
    key:
      site: "a"
    attrs:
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
    key:
      site: "b"
    attrs:
      name: "B"
      slug: "b"
"#,
            a.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();

    let inventory = load_inventory(&a).unwrap();
    assert_eq!(inventory.objects.len(), 2);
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
            "site=fra1;device=leaf01",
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

    let inventory = inv(objects);
    let observed = ObservedState::default();
    let state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan(
        &inventory.objects,
        &observed,
        &state,
        &inventory.schema,
        inventory.scope.as_ref(),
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
    let desired = obj(
        uid(82),
        "dcim.device",
        "site=fra1;device=leaf01",
        json!({
            "name": "leaf01",
            "site": uid(1).to_string(),
            "role": "leaf",
            "device_type": "leaf"
        }),
    );
    let schema = schema_for(std::slice::from_ref(&desired));

    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.device"),
            key: key_str("site=fra1/device=leaf01"),
            attrs: desired.attrs.clone(),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.interface"),
            key: key_str("device=leaf01;interface=eth0"),
            attrs: attrs_map(json!({
                "name": "eth0",
                "device": uid(82).to_string()
            })),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();

    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    state.set_backend_id(t("dcim.device"), desired.uid, BackendId::Int(1));
    let plan = plan(
        std::slice::from_ref(&desired),
        &observed,
        &state,
        &schema,
        None,
        false,
        true,
    )
    .unwrap();
    assert!(plan.ops.is_empty());
}

#[test]
fn plan_write_only_is_all_creates_even_with_state() {
    let inventory = inv(vec![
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
    ]);
    // even though state already maps uid(1) to a backend id, a write-only backend
    // reports no observation, so every declared object is still a create.
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));
    let plan = plan_write_only(&inventory, &state).unwrap();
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
    observed: ObservedState,
    report: ApplyReport,
}

#[async_trait::async_trait]
impl Observer for TestAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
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
/// pinned rather than inferred from what came back. the bound read answers with
/// the objects state binds, the full one with all of them.
#[derive(Clone)]
struct ReadKindRecorder {
    observed: ObservedState,
    bound: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    full: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ReadKindRecorder {
    fn new(observed: ObservedState) -> Self {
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
    ) -> anyhow::Result<ObservedState> {
        self.full.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.observed.clone())
    }

    async fn read_bound(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        self.bound.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut observed = ObservedState::default();
        for (type_name, id, object) in self.observed.backend_indexed() {
            if state.uid_for_backend_id(type_name, id).is_some() {
                observed.insert(object.clone())?;
            }
        }
        Ok(observed)
    }
}

/// the converged steady state: one declared site, already bound, observed as it
/// is declared.
fn bound_site() -> (Inventory, ObservedState) {
    let inventory = inv(vec![obj(
        uid(1),
        "dcim.site",
        "site=fra1",
        json!({ "name": "FRA1", "slug": "fra1" }),
    )]);
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("site=fra1"),
            attrs: attrs_map(json!({ "name": "FRA1", "slug": "fra1" })),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    (inventory, observed)
}

/// the observed site deleted and recreated, so under an id state does not hold.
fn recreated(observed: ObservedState) -> ObservedState {
    let mut next = ObservedState::default();
    for mut object in observed.into_objects() {
        object.backend_id = Some(BackendId::Int(2));
        next.insert(object).unwrap();
    }
    next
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

    let (plan, bootstrap) = futures::executor::block_on(crate::build_plan(
        &adapter, &inventory, &mut state, false, false,
    ))
    .unwrap();

    assert!(bootstrap.is_empty());
    assert!(matches!(plan.ops.as_slice(), [Op::Create { .. }]));
    assert_eq!(adapter.counts(), (1, 0), "no adoption means no key lookup");
}

#[test]
fn a_recreated_object_is_adopted_by_key() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(recreated(observed));
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);
    let mut plan = || {
        futures::executor::block_on(crate::build_plan(
            &adapter, &inventory, &mut state, false, true,
        ))
        .unwrap()
    };

    let (first, bootstrap) = plan();
    assert!(first.ops.is_empty(), "unexpected ops: {:?}", first.ops);
    assert_eq!(match_counts(&first), (0, 1, 1, 0));
    assert!(
        matches!(bootstrap.adoptions.as_slice(), [a] if a.backend_id == BackendId::Int(2)),
        "{bootstrap:?}"
    );
    assert_eq!(adapter.counts(), (1, 1), "the bound read misses it");

    let (second, bootstrap) = plan();
    assert_eq!(match_counts(&second), (1, 0, 0, 0));
    assert!(bootstrap.is_empty(), "{bootstrap:?}");
    assert_eq!(adapter.counts(), (2, 1), "state holds the new id by now");
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(2))
    );
}

#[test]
fn an_object_gone_for_good_stays_a_create() {
    let (inventory, _) = bound_site();
    let adapter = ReadKindRecorder::new(ObservedState::default());
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);

    let (plan, bootstrap) = futures::executor::block_on(crate::build_plan(
        &adapter, &inventory, &mut state, false, true,
    ))
    .unwrap();

    assert!(matches!(plan.ops.as_slice(), [Op::Create { .. }]));
    assert!(bootstrap.is_empty(), "{bootstrap:?}");
    assert_eq!(adapter.counts(), (1, 1), "only the full read can tell");
}

#[test]
fn no_adopt_leaves_a_recreated_object_a_create() {
    let (inventory, observed) = bound_site();
    let adapter = ReadKindRecorder::new(recreated(observed));
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);

    let (plan, bootstrap) = futures::executor::block_on(crate::build_plan(
        &adapter, &inventory, &mut state, false, false,
    ))
    .unwrap();

    assert!(matches!(plan.ops.as_slice(), [Op::Create { .. }]));
    assert!(bootstrap.is_empty(), "{bootstrap:?}");
    assert_eq!(adapter.counts(), (1, 0));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(1))
    );
}

#[test]
fn a_recreated_object_with_an_ambiguous_key_names_the_candidates() {
    let (inventory, observed) = bound_site();
    let mut twins = recreated(observed);
    let mut twin = twins.objects().next().unwrap().clone();
    twin.backend_id = Some(BackendId::Int(3));
    twins.insert(twin).unwrap();
    let dir = tempdir().unwrap();
    let mut state = state_binding_the_site(dir.path(), true);

    let err = futures::executor::block_on(build_plan(
        &ReadKindRecorder::new(twins),
        &inventory,
        &mut state,
        false,
    ))
    .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("backend ids 2, 3"), "{msg}");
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
            observed: ObservedState::default(),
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

/// a site keyed on a slug, a device keyed on a ref to the site, an interface
/// keyed on a ref to the device. `depth` picks how much of the chain to take.
fn ref_chain_inventory(depth: usize) -> Inventory {
    let mut types = BTreeMap::new();
    types.insert(
        "dcim.site".to_string(),
        TypeSchema {
            key: BTreeMap::from([("slug".to_string(), field_of(FieldType::Slug))]),
            fields: BTreeMap::from([
                ("slug".to_string(), field_of(FieldType::Slug)),
                ("name".to_string(), field_of(FieldType::String)),
            ]),
        },
    );
    types.insert(
        "dcim.device".to_string(),
        TypeSchema {
            key: BTreeMap::from([
                ("site".to_string(), ref_to("dcim.site")),
                ("name".to_string(), field_of(FieldType::String)),
            ]),
            fields: BTreeMap::from([
                ("site".to_string(), ref_to("dcim.site")),
                ("name".to_string(), field_of(FieldType::String)),
            ]),
        },
    );
    types.insert(
        "dcim.interface".to_string(),
        TypeSchema {
            key: BTreeMap::from([
                ("device".to_string(), ref_to("dcim.device")),
                ("name".to_string(), field_of(FieldType::String)),
            ]),
            fields: BTreeMap::from([
                ("device".to_string(), ref_to("dcim.device")),
                ("name".to_string(), field_of(FieldType::String)),
            ]),
        },
    );

    // canonical uids, as `alembic import` writes them: identity is derived from
    // the key below the adapter, so a ref-typed key field has to name the uid
    // its target derives.
    let mut objects = vec![obj(
        chain_uid("dcim.site", "slug=fra1"),
        "dcim.site",
        "slug=fra1",
        json!({ "slug": "fra1", "name": "FRA1" }),
    )];
    if depth >= 1 {
        let key = format!("site={};name=leaf01", chain_uid("dcim.site", "slug=fra1"));
        objects.push(obj(
            chain_uid("dcim.device", &key),
            "dcim.device",
            &key,
            json!({ "site": chain_uid("dcim.site", "slug=fra1").to_string(), "name": "leaf01" }),
        ));
    }
    if depth >= 2 {
        let device = format!("site={};name=leaf01", chain_uid("dcim.site", "slug=fra1"));
        let key = format!("device={};name=eth0", chain_uid("dcim.device", &device));
        objects.push(obj(
            chain_uid("dcim.interface", &key),
            "dcim.interface",
            &key,
            json!({ "device": chain_uid("dcim.device", &device).to_string(), "name": "eth0" }),
        ));
    }
    Inventory {
        scope: None,
        schema: Schema { types },
        objects,
    }
}

/// the uid a type derives from a key, the shape `key_str` writes.
fn chain_uid(type_name: &str, key: &str) -> Uid {
    alembic_core::uid_v5(type_name, &alembic_core::key_string(&key_str(key)))
}

/// the uid of the chain object at `level` (0 site, 1 device, 2 interface).
fn chain_object_uid(level: usize) -> Uid {
    ref_chain_inventory(level).objects[level].uid
}

/// an adapter's read path in miniature: ref-typed fields come back as backend
/// ids and go through `resolve_ref_keyed_identity`, like the built-in adapters.
/// a ref to a row the bound read leaves out stays a backend id.
#[derive(Clone)]
struct RefChainAdapter {
    rows: Vec<(TypeName, BackendId, serde_json::Value)>,
    reads: std::sync::Arc<std::sync::Mutex<usize>>,
}

impl RefChainAdapter {
    fn new(rows: Vec<(TypeName, BackendId, serde_json::Value)>) -> Self {
        RefChainAdapter {
            rows,
            reads: std::sync::Arc::new(std::sync::Mutex::new(0)),
        }
    }

    fn reads(&self) -> usize {
        *self.reads.lock().unwrap()
    }

    fn observe(
        &self,
        schema: &Schema,
        state: &StateStore,
        bound_only: bool,
    ) -> anyhow::Result<ObservedState> {
        *self.reads.lock().unwrap() += 1;
        let raw: Vec<RawNode> = self
            .rows
            .iter()
            .filter(|(type_name, id, _)| {
                !bound_only || state.uid_for_backend_id(type_name, id).is_some()
            })
            .map(|(type_name, backend_id, attrs)| RawNode {
                type_name: type_name.clone(),
                backend_id: backend_id.clone(),
                attrs: attrs_map(attrs.clone()),
            })
            .collect();
        let mut mappings = state_mappings_from_state(state);
        let mut observed = ObservedState::default();
        for object in resolve_ref_keyed_identity(
            &raw,
            schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_attrs_refs(&node.attrs, type_schema, mappings),
            |_, type_schema, attrs| build_key_from_schema(type_schema, attrs),
        )? {
            observed.insert(object)?;
        }
        Ok(observed)
    }
}

#[async_trait::async_trait]
impl Observer for RefChainAdapter {
    async fn read(
        &self,
        schema: &alembic_core::Schema,
        _types: &[TypeName],
        state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        self.observe(schema, state, false)
    }

    async fn read_bound(
        &self,
        schema: &alembic_core::Schema,
        _types: &[TypeName],
        state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        self.observe(schema, state, true)
    }
}

/// backend rows for the chain, refs held as backend ids (the shape a backend
/// that assigns its own ids returns).
fn ref_chain_rows(depth: usize) -> Vec<(TypeName, BackendId, serde_json::Value)> {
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

        // the whole chain resolves inside the one read the adapter takes.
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
fn build_plan_bootstraps_a_chain_already_in_uid_space() {
    // control: a backend holding the same chain keyed by uid converges to the
    // same plan and the same mappings.
    let inventory = ref_chain_inventory(2);
    let adapter = RefChainAdapter::new(vec![
        (
            t("dcim.site"),
            BackendId::Int(1),
            json!({ "slug": "fra1", "name": "FRA1" }),
        ),
        (
            t("dcim.device"),
            BackendId::Int(2),
            json!({ "site": chain_object_uid(0).to_string(), "name": "leaf01" }),
        ),
        (
            t("dcim.interface"),
            BackendId::Int(3),
            json!({ "device": chain_object_uid(1).to_string(), "name": "eth0" }),
        ),
    ]);
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan =
        futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();

    assert!(plan.ops.is_empty(), "unexpected ops: {:?}", plan.ops);
    assert_eq!(
        state.backend_id(t("dcim.interface"), chain_object_uid(2)),
        Some(BackendId::Int(3))
    );
    assert_eq!(adapter.reads(), 1);
}

/// a second site called fra1, which nobody declares, as row 4.
fn second_site() -> (TypeName, BackendId, serde_json::Value) {
    let attrs = json!({ "slug": "fra1", "name": "FRA1" });
    (t("dcim.site"), BackendId::Int(4), attrs)
}

fn chain_state(bindings: &[(&str, Uid, u64)]) -> StateStore {
    let mut state = StateStore::new(None, StateData::default());
    for (type_name, uid, id) in bindings {
        state.set_backend_id(t(type_name), *uid, BackendId::Int(*id));
    }
    state
}

#[test]
fn build_plan_leaves_a_child_to_the_parent_of_the_same_key_it_is_on() {
    // leaf01 and leaf02 are on the other site. leaf02 is bound all the same.
    let site = chain_object_uid(0);
    let mut inventory = ref_chain_inventory(1);
    inventory.objects.push(obj(
        uid(60),
        "dcim.device",
        &format!("name=leaf02;site={site}"),
        json!({ "site": site.to_string(), "name": "leaf02" }),
    ));
    let mut rows = ref_chain_rows(1);
    rows[1].2["site"] = json!(4);
    rows.push(second_site());
    let leaf02 = json!({ "site": 4, "name": "leaf02" });
    rows.push((t("dcim.device"), BackendId::Int(5), leaf02));
    let adapter = RefChainAdapter::new(rows);
    let mut state = chain_state(&[("dcim.site", site, 1), ("dcim.device", uid(60), 5)]);

    let build = build_plan(&adapter, &inventory, &mut state, false);
    let plan = futures::executor::block_on(build).unwrap();
    let [Op::Create { uid: created, .. }, Op::Update { changes, .. }] = &plan.ops[..] else {
        panic!("{:?}", plan.ops)
    };
    assert_eq!(*created, chain_object_uid(1));
    let [change] = &changes[..] else {
        panic!("{changes:?}")
    };
    assert_eq!(
        (&*change.field, &change.to),
        ("site", &json!(site.to_string()))
    );
}

/// the sites ber1 and fra1 under these uids, with leaf01 on the one and leaf02 on the other.
fn two_site_inventory(ber1: Uid, fra1: Uid) -> Inventory {
    let site = |uid, slug: &str| {
        let attrs = json!({ "slug": slug, "name": "FRA1" });
        obj(uid, "dcim.site", &format!("slug={slug}"), attrs)
    };
    let device = |n, site: Uid, name: &str| {
        let attrs = json!({ "site": site.to_string(), "name": name });
        obj(
            uid(n),
            "dcim.device",
            &format!("name={name};site={site}"),
            attrs,
        )
    };
    let mut inventory = ref_chain_inventory(1);
    inventory.objects = vec![
        site(ber1, "ber1"),
        site(fra1, "fra1"),
        device(62, ber1, "leaf01"),
        device(63, fra1, "leaf02"),
    ];
    inventory
}

/// ber1 as site 1 and fra1 as site 4, with the two devices on these sites.
fn two_site_rows(leaf01: u64, leaf02: u64) -> Vec<(TypeName, BackendId, serde_json::Value)> {
    let mut rows = ref_chain_rows(0);
    rows[0].2["slug"] = json!("ber1");
    rows.push(second_site());
    for (id, site, name) in [(2, leaf01, "leaf01"), (5, leaf02, "leaf02")] {
        let attrs = json!({ "site": site, "name": name });
        rows.push((t("dcim.device"), BackendId::Int(id), attrs));
    }
    rows
}

#[test]
fn build_plan_adopts_no_child_through_a_uid_that_adoption_gave_to_another_parent() {
    // ber1 was called fra1 and kept its uid, so fra1 reads as that one until it is adopted.
    // the leaf02 that is there is on ber1, and the declared one on fra1.
    let inventory = two_site_inventory(chain_object_uid(0), uid(61));
    let adapter = RefChainAdapter::new(two_site_rows(1, 1));
    let mut state = chain_state(&[]);

    let build = build_plan(&adapter, &inventory, &mut state, false);
    let plan = futures::executor::block_on(build).unwrap();
    let [Op::Create { uid: created, .. }] = &plan.ops[..] else {
        panic!("{:?}", plan.ops)
    };
    assert_eq!(*created, uid(63));
    assert_eq!(state.backend_id(t("dcim.device"), uid(63)), None);
}

#[test]
fn build_plan_moves_every_child_when_two_parents_change_places() {
    // site 1 was fra1 and is ber1 now, and site 4 is a new fra1. so the devices have to move to
    // the site that has the name of theirs, and each ref to a site is read as the other one's.
    let (ber1, fra1) = (uid(61), chain_object_uid(0));
    let inventory = two_site_inventory(ber1, fra1);
    let adapter = RefChainAdapter::new(two_site_rows(4, 1));
    let mut state = chain_state(&[
        ("dcim.site", fra1, 1),
        ("dcim.site", ber1, 9),
        ("dcim.device", uid(62), 2),
        ("dcim.device", uid(63), 5),
    ]);

    let build = build_plan(&adapter, &inventory, &mut state, false);
    let plan = futures::executor::block_on(build).unwrap();
    let updated = plan.ops.iter().map(|op| match op {
        Op::Update { uid, changes, .. } => (*uid, changes.iter().map(|c| &*c.field).collect()),
        other => panic!("{other:?}"),
    });
    let updated: Vec<(Uid, Vec<&str>)> = updated.collect();
    assert_eq!(updated, [(uid(62), vec!["site"]), (uid(63), vec!["site"])]);
}

#[test]
fn build_plan_deletes_a_child_before_a_parent_whose_key_derives_a_bound_uid() {
    let bound = chain_object_uid(0);
    // the bound site is declared and there, or it is neither
    for kept in [true, false] {
        let mut inventory = ref_chain_inventory(0);
        inventory.schema = ref_chain_inventory(1).schema;
        let mut rows = ref_chain_rows(1);
        rows[1].2["site"] = json!(4);
        rows.push(second_site());
        if !kept {
            inventory.objects.clear();
            rows.remove(0);
        }
        let adapter = RefChainAdapter::new(rows);
        let mut state = chain_state(&[("dcim.site", bound, 1)]);

        let build = build_plan(&adapter, &inventory, &mut state, true);
        let plan = futures::executor::block_on(build).unwrap();
        let deletes = plan.ops.iter().map(|op| match op {
            Op::Delete { uid, refs, .. } => (op.type_name().as_str(), (*uid, refs)),
            other => panic!("{other:?}"),
        });
        let deletes: BTreeMap<_, _> = deletes.collect();
        let (site, _) = deletes["dcim.site"];
        let (_, device_refs) = deletes["dcim.device"];
        assert_eq!(site == bound, !kept);
        assert!(device_refs.contains(&site), "{device_refs:?}");
    }
}

#[test]
fn build_plan_adopts_an_object_that_took_the_name_of_a_bound_one() {
    // site 1 was fra1 when it got its uid and is fra0 now. a new fra1 is declared by hand.
    let site = |uid: Uid, slug: &str| {
        let attrs = json!({ "slug": slug, "name": "FRA1" });
        obj(uid, "dcim.site", &format!("slug={slug}"), attrs)
    };
    let device = |n: u128, site: Uid, name: &str| {
        let attrs = json!({ "site": site.to_string(), "name": name });
        obj(
            uid(n),
            "dcim.device",
            &format!("name={name};site={site}"),
            attrs,
        )
    };
    let (renamed, new) = (chain_object_uid(0), uid(40));
    let inventory = Inventory {
        objects: vec![
            site(renamed, "fra0"),
            site(new, "fra1"),
            device(50, renamed, "leaf01"),
            device(51, new, "leaf02"),
        ],
        ..ref_chain_inventory(1)
    };
    let mut rows = ref_chain_rows(1);
    rows[0].2["slug"] = json!("fra0");
    rows.push(second_site());
    let leaf02 = json!({ "site": 4, "name": "leaf02" });
    rows.push((t("dcim.device"), BackendId::Int(5), leaf02));
    let adapter = RefChainAdapter::new(rows);
    let mut state = chain_state(&[("dcim.site", renamed, 1)]);
    let plan =
        futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false)).unwrap();
    assert!(plan.ops.is_empty(), "{:?}", plan.ops);
    for (type_name, uid, id) in [
        ("dcim.site", renamed, 1),
        ("dcim.site", new, 4),
        ("dcim.device", uid(50), 2),
        ("dcim.device", uid(51), 5),
    ] {
        assert_eq!(
            state.backend_id(t(type_name), uid),
            Some(BackendId::Int(id))
        );
    }
}

#[test]
fn build_plan_refuses_a_key_ref_left_in_backend_id_space() {
    // the device row is absent from the read, so the interface keeps `device: 2`
    // and its key never matches the desired one, which names a uid.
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
        error.contains("reported 2 reference(s) as backend ids"),
        "{error}"
    );
    assert!(
        error.contains("dcim.interface.key.device -> dcim.device 2"),
        "{error}"
    );
    assert!(
        error.contains("dcim.interface.device -> dcim.device 2"),
        "{error}"
    );
    assert!(
        error.contains("no dcim.device with that backend id was observed"),
        "{error}"
    );
}

#[test]
fn build_plan_names_a_backend_id_ref_whose_target_the_read_holds() {
    // the site is in the same observation, so the adapter had the uid it needed
    // without reading again.
    let inventory = ref_chain_inventory(1);
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({ "slug": "fra1", "name": "FRA1" })),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.device"),
            key: Key::from(BTreeMap::from([
                ("site".to_string(), json!(1)),
                ("name".to_string(), json!("leaf01")),
            ])),
            attrs: attrs_map(json!({ "site": 1, "name": "leaf01" })),
            backend_id: Some(BackendId::Int(2)),
        })
        .unwrap();
    let adapter = TestAdapter {
        observed,
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let error = futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("dcim.device.key.site -> dcim.site 1"),
        "{error}"
    );
    assert!(
        error.contains("the dcim.site it names was observed, so the adapter can rewrite the id without reading again"),
        "{error}"
    );
}

/// a type whose only ref sits outside the key: the key matches either way, so an
/// unrewritten ref reads as a field diff rather than a missed adoption.
fn attr_ref_inventory() -> Inventory {
    let types = BTreeMap::from([
        (
            "dcim.site".to_string(),
            TypeSchema {
                key: BTreeMap::from([("slug".to_string(), field_of(FieldType::Slug))]),
                fields: BTreeMap::from([("slug".to_string(), field_of(FieldType::Slug))]),
            },
        ),
        (
            "circuits.termination".to_string(),
            TypeSchema {
                key: BTreeMap::from([("cid".to_string(), field_of(FieldType::String))]),
                fields: BTreeMap::from([
                    ("cid".to_string(), field_of(FieldType::String)),
                    ("site".to_string(), ref_to("dcim.site")),
                ]),
            },
        ),
    ]);
    Inventory {
        scope: None,
        schema: Schema { types },
        objects: vec![
            obj(uid(1), "dcim.site", "slug=fra1", json!({ "slug": "fra1" })),
            obj(
                uid(2),
                "circuits.termination",
                "cid=c1",
                json!({ "cid": "c1", "site": uid(1).to_string() }),
            ),
        ],
    }
}

fn attr_ref_observation(site: serde_json::Value) -> ObservedState {
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({ "slug": "fra1" })),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    observed
        .insert(ObservedObject {
            type_name: t("circuits.termination"),
            key: key_str("cid=c1"),
            attrs: attrs_map(json!({ "cid": "c1", "site": site })),
            backend_id: Some(BackendId::Int(7)),
        })
        .unwrap();
    observed
}

#[test]
fn build_plan_refuses_a_backend_id_ref_outside_the_key() {
    let adapter = TestAdapter {
        observed: attr_ref_observation(json!(1)),
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let error = futures::executor::block_on(build_plan(
        &adapter,
        &attr_ref_inventory(),
        &mut state,
        false,
    ))
    .unwrap_err()
    .to_string();

    assert!(
        error.contains("reported 1 reference(s) as backend ids"),
        "{error}"
    );
    assert!(
        error.contains("circuits.termination.site -> dcim.site 1"),
        "{error}"
    );
}

#[test]
fn build_plan_takes_the_same_observation_in_uid_space() {
    // the control for the two refusals above: the same rows with the ref
    // rewritten adopt both objects and plan nothing.
    let adapter = TestAdapter {
        observed: attr_ref_observation(json!(uid(1).to_string())),
        report: ApplyReport::default(),
    };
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
fn build_plan_keeps_a_declared_uid_state_already_maps() {
    // a hand-authored inventory naming its own uids, the shape docs/ir.md writes
    // and `alembic map` emits: once state maps one, derivation must not take it
    // back, or the ref-keyed child never adopts.
    let declared_site: Uid = "00000000-0000-0000-0000-000000000001".parse().unwrap();
    let declared_device: Uid = "00000000-0000-0000-0000-000000000002".parse().unwrap();
    let inventory = Inventory {
        scope: None,
        schema: ref_chain_inventory(1).schema,
        objects: vec![
            obj(
                declared_site,
                "dcim.site",
                "slug=fra1",
                json!({ "slug": "fra1", "name": "FRA1" }),
            ),
            obj(
                declared_device,
                "dcim.device",
                &format!("site={declared_site};name=leaf01"),
                json!({ "site": declared_site.to_string(), "name": "leaf01" }),
            ),
        ],
    };

    let dir = tempdir().unwrap();
    let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
    // the site adopts on its slug; the device cannot yet, its observed key holds
    // the uid the site derives rather than the declared one.
    let cold = RefChainAdapter::new(ref_chain_rows(1));
    futures::executor::block_on(build_plan(&cold, &inventory, &mut state, false)).unwrap();
    assert_eq!(
        state.backend_id(t("dcim.site"), declared_site),
        Some(BackendId::Int(1))
    );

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

#[test]
fn insert_with_duplicate_backend_id() {
    let id = 123;
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("site=fra1"),
            attrs: attrs_map(json!({ "name": "FRA1", "slug": "fra1" })),
            backend_id: Some(BackendId::Int(id)),
        })
        .unwrap();

    let err = observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("site=fra2"),
            attrs: attrs_map(json!({ "name": "FRA2", "slug": "fra2" })),
            backend_id: Some(BackendId::Int(id)),
        })
        .expect_err("duplicate backend id not detected");
    assert_eq!(
        err.to_string(),
        "ObservedState already contains an object with backend id 123 for type dcim.site"
    );
}

#[test]
fn insert_records_a_duplicate_natural_key_as_data() {
    // key ambiguity is data in the raw observation: both twins are held, and
    // only dereferencing the key fails, naming every candidate. an id-less
    // twin is named as `unknown`.
    let mut observed = ObservedState::default();
    let mk = |id: Option<u64>| ObservedObject {
        type_name: t("dcim.site"),
        key: key_str("site=fra1"),
        attrs: attrs_map(json!({ "name": "FRA1", "slug": "fra1" })),
        backend_id: id.map(BackendId::Int),
    };
    observed.insert(mk(Some(7))).unwrap();
    observed.insert(mk(None)).unwrap();
    assert_eq!(observed.len(), 2);
    let err = observed
        .unique_by_key(&t("dcim.site"), &key_string(&key_str("site=fra1")))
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
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("site=ams1"),
            attrs: attrs_map(json!({ "name": "AMS1", "slug": "ams1" })),
            backend_id: Some(BackendId::Int(8)),
        })
        .unwrap();
    assert!(observed
        .unique_by_key(&t("dcim.site"), &key_string(&key_str("site=ams1")))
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
        ) -> anyhow::Result<ObservedState> {
            let mut observed = ObservedState::default();
            for id in [7u64, 9] {
                observed.insert(ObservedObject {
                    type_name: t("dcim.site"),
                    key: key_str("site=fra1"),
                    attrs: attrs_map(json!({ "name": "FRA1", "slug": "fra1" })),
                    backend_id: Some(BackendId::Int(id)),
                })?;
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
    let (plan, bootstrap) = futures::executor::block_on(crate::build_plan(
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
        ) -> anyhow::Result<ObservedState> {
            *self.seen.lock().unwrap() = types.to_vec();
            Ok(ObservedState::default())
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
        TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        },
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
    ) -> anyhow::Result<ObservedState> {
        Ok(ObservedState::default())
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
        observed: ObservedState::default(),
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
    ) -> anyhow::Result<ObservedState> {
        Ok(ObservedState::default())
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
        desired: obj(uid, "dcim.site", "site=fra1", json!({})),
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
        observed: ObservedState::default(),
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

/// two types whose keys reference each other. the adapter's fixpoint settles
/// neither, so both come back keyed on backend ids.
fn ref_cycle_inventory() -> Inventory {
    let cycle = |field: &str, target: &str| TypeSchema {
        key: BTreeMap::from([
            (field.to_string(), ref_to(target)),
            ("name".to_string(), field_of(FieldType::String)),
        ]),
        fields: BTreeMap::from([
            (field.to_string(), ref_to(target)),
            ("name".to_string(), field_of(FieldType::String)),
        ]),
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
            obj(
                uid(1),
                "net.a",
                &format!("b={};name=a1", uid(2)),
                json!({ "b": uid(2).to_string(), "name": "a1" }),
            ),
            obj(
                uid(2),
                "net.b",
                &format!("a={};name=b1", uid(1)),
                json!({ "a": uid(1).to_string(), "name": "b1" }),
            ),
        ],
    }
}

#[test]
fn build_plan_names_a_backend_id_ref_whose_target_is_keyed_on_a_cycle() {
    // both targets are in the observation, so only their own keys separate
    // this from a ref the adapter could still rewrite.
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
        error.contains("reported 4 reference(s) as backend ids"),
        "{error}"
    );
    assert!(error.contains("net.a.key.b -> net.b 2"), "{error}");
    assert!(error.contains("net.b.key.a -> net.a 1"), "{error}");
    assert!(
        error.contains("was observed, but its own key still holds a backend id"),
        "{error}"
    );
    // asserted absent, not merely outnumbered: every one of the four lands on
    // the new arm, so the old wording surviving anywhere is the regression.
    assert!(
        !error.contains("so the adapter can rewrite the id without reading again"),
        "{error}"
    );
}

#[test]
fn build_plan_names_a_backend_id_ref_whose_target_is_keyed_on_a_chain() {
    // every row is observed, so the site ref rewrites, the device key lands in
    // uid space and the interface ref rewrites after it. the arm reports the one
    // hop the guard looked at and promises nothing about the chain above it.
    let inventory = ref_chain_inventory(2);
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({ "slug": "fra1", "name": "FRA1" })),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.device"),
            key: Key::from(BTreeMap::from([
                ("site".to_string(), json!(1)),
                ("name".to_string(), json!("leaf01")),
            ])),
            attrs: attrs_map(json!({ "site": 1, "name": "leaf01" })),
            backend_id: Some(BackendId::Int(2)),
        })
        .unwrap();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.interface"),
            key: Key::from(BTreeMap::from([
                ("device".to_string(), json!(2)),
                ("name".to_string(), json!("eth0")),
            ])),
            attrs: attrs_map(json!({ "device": 2, "name": "eth0" })),
            backend_id: Some(BackendId::Int(3)),
        })
        .unwrap();
    let adapter = TestAdapter {
        observed,
        report: ApplyReport::default(),
    };
    let mut state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let error = futures::executor::block_on(build_plan(&adapter, &inventory, &mut state, false))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains(
            "dcim.interface.key.device -> dcim.device 2: the dcim.device it names was observed, but its own key still holds a backend id"
        ),
        "{error}"
    );
    assert!(
        error.contains("dcim.device.key.site -> dcim.site 1: the dcim.site it names was observed, so the adapter can rewrite the id without reading again"),
        "{error}"
    );
    // the site ref above it rewrites, so a uid does derive for the device in one
    // read: the message may not say otherwise.
    assert!(!error.contains("no uid can be derived"), "{error}");
}

/// a backend holding a site and a device whose `site` attr is the site's backend
/// id. reads resolve that id back to a uid through the state store, the way the
/// built-in adapters do.
struct RefBackend;

#[async_trait::async_trait]
impl Observer for RefBackend {
    async fn read(
        &self,
        schema: &Schema,
        _types: &[TypeName],
        state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let raw = vec![
            RawNode {
                type_name: t("dcim.site"),
                backend_id: BackendId::Int(1),
                attrs: attrs_map(json!({ "slug": "fra1" })),
            },
            RawNode {
                type_name: t("dcim.device"),
                backend_id: BackendId::Int(2),
                attrs: attrs_map(json!({ "name": "leaf01", "site": 1 })),
            },
        ];
        let mut mappings = state_mappings_from_state(state);
        let resolved = resolve_ref_keyed_identity(
            &raw,
            schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_attrs_refs(&node.attrs, type_schema, mappings),
            |_, type_schema, attrs| build_key_from_schema(type_schema, attrs),
        )?;
        let mut observed = ObservedState::default();
        for object in resolved {
            observed.insert(object)?;
        }
        Ok(observed)
    }
}

fn ref_backend_schema() -> Schema {
    let field = |r#type: FieldType, required: bool| FieldSchema {
        r#type,
        required,
        nullable: !required,
        description: None,
        format: None,
        pattern: None,
    };
    let mut types = BTreeMap::new();
    types.insert(
        "dcim.site".to_string(),
        TypeSchema {
            key: BTreeMap::from([("slug".to_string(), field(FieldType::String, true))]),
            fields: BTreeMap::new(),
        },
    );
    types.insert(
        "dcim.device".to_string(),
        TypeSchema {
            key: BTreeMap::from([("name".to_string(), field(FieldType::String, true))]),
            fields: BTreeMap::from([(
                "site".to_string(),
                field(
                    FieldType::Ref {
                        target: "dcim.site".to_string(),
                    },
                    false,
                ),
            )]),
        },
    );
    Schema { types }
}

/// the two backend objects as an inventory claiming `site_uid` and `device_uid`,
/// the device referencing the site by uid.
fn ref_backend_inventory(site_uid: Uid, device_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: ref_backend_schema(),
        objects: vec![
            obj(site_uid, "dcim.site", "slug=fra1", json!({})),
            obj(
                device_uid,
                "dcim.device",
                "name=leaf01",
                json!({ "site": site_uid.to_string() }),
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
    // the mappings a settled run left behind. they sort after the uids the
    // inventory below claims, and the state inversion keeps the last uid it
    // walks, so leaving them in state is enough to decide every ref.
    state.set_backend_id(t("dcim.site"), uid(900), BackendId::Int(1));
    state.set_backend_id(t("dcim.device"), uid(901), BackendId::Int(2));

    let inventory = ref_backend_inventory(uid(10), uid(11));
    let first = build_plan(&RefBackend, &inventory, &mut state, false)
        .await
        .unwrap();
    // the device's ref reads as the uid state held, and the site's binding moves
    // to the claimed uid; the ref follows it, so even the first plan is settled.
    assert!(first.ops.is_empty(), "{:?}", first.ops);

    let second = build_plan(&RefBackend, &inventory, &mut state, false)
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
        build_plan(&RefBackend, &inventory, &mut state, false)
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
        let plan = build_plan(&RefBackend, &inventory, &mut state, false)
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
    // why the readers that invert state go through the index: the forward map
    // they used to fold is not single-valued and the index is.
    let dir = tempdir().unwrap();
    let path = dir.path().join("state.json");
    write_doubled_state(&path);
    let state = StateStore::load(&path).unwrap();
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 2);

    let by_id = state_mappings_from_state(&state);
    assert_eq!(
        by_id.uid_for("dcim.site", &BackendId::Int(1)),
        Some(uid(10))
    );
    assert_eq!(
        by_id.uid_for("dcim.device", &BackendId::Int(2)),
        Some(uid(11))
    );
}

/// a backend holding a site with a non-key attr, and a device referencing it by
/// backend id, so a rename shows up as an update rather than as nothing.
struct RenameBackend;

#[async_trait::async_trait]
impl Observer for RenameBackend {
    async fn read(
        &self,
        schema: &Schema,
        _types: &[TypeName],
        state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let raw = vec![
            RawNode {
                type_name: t("dcim.site"),
                backend_id: BackendId::Int(1),
                attrs: attrs_map(json!({ "slug": "fra1", "status": "active" })),
            },
            RawNode {
                type_name: t("dcim.device"),
                backend_id: BackendId::Int(2),
                attrs: attrs_map(json!({ "name": "leaf01", "site": 1 })),
            },
        ];
        let mut mappings = state_mappings_from_state(state);
        let resolved = resolve_ref_keyed_identity(
            &raw,
            schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_attrs_refs(&node.attrs, type_schema, mappings),
            |_, type_schema, attrs| build_key_from_schema(type_schema, attrs),
        )?;
        let mut observed = ObservedState::default();
        for object in resolved {
            observed.insert(object)?;
        }
        Ok(observed)
    }
}

fn rename_schema() -> Schema {
    let field = |r#type: FieldType, required: bool| FieldSchema {
        r#type,
        required,
        nullable: !required,
        description: None,
        format: None,
        pattern: None,
    };
    let mut types = BTreeMap::new();
    types.insert(
        "dcim.site".to_string(),
        TypeSchema {
            key: BTreeMap::from([("slug".to_string(), field(FieldType::String, true))]),
            fields: BTreeMap::from([("status".to_string(), field(FieldType::String, false))]),
        },
    );
    types.insert(
        "dcim.device".to_string(),
        TypeSchema {
            key: BTreeMap::from([("name".to_string(), field(FieldType::String, true))]),
            fields: BTreeMap::from([(
                "site".to_string(),
                field(
                    FieldType::Ref {
                        target: "dcim.site".to_string(),
                    },
                    false,
                ),
            )]),
        },
    );
    Schema { types }
}

/// the site renamed to `fra2` under `site_uid`, with a status the backend does
/// not hold, plus the device pointing at it.
fn renamed_inventory(site_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: rename_schema(),
        objects: vec![
            obj(
                site_uid,
                "dcim.site",
                "slug=fra2",
                json!({ "status": "planned" }),
            ),
            obj(
                uid(11),
                "dcim.device",
                "name=leaf01",
                json!({ "site": site_uid.to_string() }),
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
        &RenameBackend,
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

    let plan = build_plan(&RenameBackend, &renamed_inventory(uid(1)), &mut state, true)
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
        let plan = build_plan(&RefBackend, &inventory, &mut state, false)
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
            obj(
                uid(1),
                "dcim.site",
                "slug=fra1",
                json!({ "status": "active" }),
            ),
            obj(
                uid(900),
                "dcim.site",
                "slug=fra2",
                json!({ "status": "planned" }),
            ),
        ],
    };
    build_plan(&RenameBackend, &inventory, &mut state, false)
        .await
        .unwrap();
    assert_eq!(
        state.uid_for_backend_id(&t("dcim.site"), &BackendId::Int(1)),
        Some(uid(900))
    );
    assert_eq!(state.all_mappings()[&t("dcim.site")].len(), 1);
}

/// a single-site observer for the adoption-visibility tests: one dcim.site,
/// key slug=fra1, backend id 5, attrs matching `adoption_inventory`.
struct AdoptionBackend;

#[async_trait::async_trait]
impl Observer for AdoptionBackend {
    async fn read(
        &self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let mut observed = ObservedState::default();
        observed.insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({ "status": "active" })),
            backend_id: Some(BackendId::Int(5)),
        })?;
        Ok(observed)
    }
}

fn adoption_inventory(site_uid: Uid) -> Inventory {
    Inventory {
        scope: None,
        schema: rename_schema(),
        objects: vec![obj(
            site_uid,
            "dcim.site",
            "slug=fra1",
            json!({ "status": "active" }),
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
        crate::build_plan(&AdoptionBackend, &inventory, &mut state, false, true)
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
        crate::build_plan(&AdoptionBackend, &inventory, &mut state, false, false)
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
        crate::build_plan(&AdoptionBackend, &inventory, &mut warm, false, false)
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
    let (_, bootstrap) = crate::build_plan(&AdoptionBackend, &inventory, &mut state, false, true)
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

/// a full read adopts a recreated object too, so `plan --allow-delete` repairs
/// state and the drift report names the adoption.
#[tokio::test]
async fn delete_detection_adopts_a_recreated_object() {
    let inventory = adoption_inventory(uid(1));
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(99));
    let (plan, bootstrap) = crate::build_plan(&AdoptionBackend, &inventory, &mut state, true, true)
        .await
        .unwrap();
    assert!(plan.ops.is_empty(), "{:?}", plan.ops);
    assert_eq!(bootstrap.adoptions.len(), 1, "{bootstrap:?}");
    assert_eq!(match_counts(&plan), (0, 1, 1, 0));
    assert_eq!(
        state.backend_id(t("dcim.site"), uid(1)),
        Some(BackendId::Int(5))
    );
}

/// an object the backend reports without an id leaves nothing to bind: key matches
/// and adoptions are distinct counters.
#[tokio::test]
async fn an_object_without_a_backend_id_matches_by_key_without_adoption() {
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({ "status": "active" })),
            backend_id: None,
        })
        .unwrap();
    let adapter = ReadKindRecorder::new(observed);
    let inventory = adoption_inventory(uid(1));
    let mut state = StateStore::new(None, StateData::default());
    let (plan, bootstrap) = crate::build_plan(&adapter, &inventory, &mut state, false, true)
        .await
        .unwrap();
    assert!(plan.ops.is_empty(), "{:?}", plan.ops);
    assert!(bootstrap.is_empty(), "{bootstrap:?}");
    assert_eq!(match_counts(&plan), (0, 1, 0, 0));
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
    inventory.objects = vec![obj(
        uid(1),
        "location.site",
        "slug=fra1",
        json!({ "status": "active" }),
    )];

    let (plan, _) = crate::build_plan(&AdoptionBackend, &inventory, &mut state, true, true)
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

    let ordered = sort_ops_for_apply(&plan.ops, &plan.schema);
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
        ) -> anyhow::Result<ObservedState> {
            let mut observed = ObservedState::default();
            for id in [7u64, 9] {
                observed.insert(ObservedObject {
                    type_name: t("dcim.site"),
                    key: key_str("site=dup"),
                    attrs: attrs_map(json!({ "name": "Ghost", "slug": "dup" })),
                    backend_id: Some(BackendId::Int(id)),
                })?;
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
    let (plan, _) = crate::build_plan(&TwinAdapter, &desired, &mut state, true, true)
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

fn ref_field(target: &str) -> FieldSchema {
    FieldSchema {
        r#type: FieldType::Ref {
            target: target.to_string(),
        },
        required: false,
        nullable: false,
        format: None,
        pattern: None,
        description: None,
    }
}

fn string_field() -> FieldSchema {
    FieldSchema {
        r#type: FieldType::String,
        required: false,
        nullable: false,
        format: None,
        pattern: None,
        description: None,
    }
}

/// a device, an interface keyed by `(device, name)`, and an ip assigned to it.
fn device_interface_ip_schema() -> Schema {
    Schema {
        types: BTreeMap::from([
            (
                "dcim.device".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), string_field())]),
                    fields: BTreeMap::new(),
                },
            ),
            (
                "dcim.interface".to_string(),
                TypeSchema {
                    key: BTreeMap::from([
                        ("device".to_string(), ref_field("dcim.device")),
                        ("name".to_string(), string_field()),
                    ]),
                    fields: BTreeMap::new(),
                },
            ),
            (
                "ipam.ip_address".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("address".to_string(), string_field())]),
                    fields: BTreeMap::from([(
                        "assigned_object".to_string(),
                        ref_field("dcim.interface"),
                    )]),
                },
            ),
        ]),
    }
}

fn interface_key(device: Uid) -> Key {
    Key::from(BTreeMap::from([
        ("device".to_string(), json!(device.to_string())),
        ("name".to_string(), json!("eth0")),
    ]))
}

/// the backend already holds all three, and nothing is in state: refs to them
/// come back as the uids their keys derive, the way an adapter reports a target
/// state does not know.
struct PopulatedBackend;

#[async_trait::async_trait]
impl Observer for PopulatedBackend {
    async fn read(
        &self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let device_key = key_str("name=leaf01");
        let derived_device = alembic_core::uid_v5("dcim.device", &key_string(&device_key));
        let observed_interface_key = interface_key(derived_device);
        let derived_interface =
            alembic_core::uid_v5("dcim.interface", &key_string(&observed_interface_key));

        let mut observed = ObservedState::default();
        observed.insert(ObservedObject {
            type_name: t("dcim.device"),
            key: device_key,
            attrs: JsonMap::default(),
            backend_id: Some(BackendId::Int(1)),
        })?;
        observed.insert(ObservedObject {
            type_name: t("dcim.interface"),
            key: observed_interface_key,
            attrs: JsonMap::default(),
            backend_id: Some(BackendId::Int(10)),
        })?;
        observed.insert(ObservedObject {
            type_name: t("ipam.ip_address"),
            key: key_str("address=10.0.0.10/24"),
            attrs: attrs_map(json!({ "assigned_object": derived_interface.to_string() })),
            backend_id: Some(BackendId::Int(20)),
        })?;
        Ok(observed)
    }
}

#[tokio::test]
async fn first_contact_adoption_rebinds_refs_and_adopts_ref_keyed_objects() {
    let (device, interface, ip) = (uid(1), uid(2), uid(3));
    let inventory = Inventory {
        scope: None,
        schema: device_interface_ip_schema(),
        objects: vec![
            Object::new(
                device,
                t("dcim.device"),
                key_str("name=leaf01"),
                JsonMap::default(),
            )
            .unwrap(),
            Object::new(
                interface,
                t("dcim.interface"),
                interface_key(device),
                JsonMap::default(),
            )
            .unwrap(),
            Object::new(
                ip,
                t("ipam.ip_address"),
                key_str("address=10.0.0.10/24"),
                attrs_map(json!({ "assigned_object": interface.to_string() })),
            )
            .unwrap(),
        ],
    };
    let mut state = StateStore::new(None, StateData::default());

    let (plan, bootstrap) =
        crate::build_plan(&PopulatedBackend, &inventory, &mut state, false, true)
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

/// a device that was not recreated points at a site that was: the bound read holds
/// the new site's backend id in that ref, the plan its declared uid.
#[tokio::test]
async fn a_ref_to_a_recreated_object_reads_as_its_declared_uid() {
    let (site, device) = (uid(10), uid(11));
    let adapter = RefChainAdapter::new(vec![
        (t("dcim.site"), BackendId::Int(3), json!({ "slug": "fra1" })),
        (
            t("dcim.device"),
            BackendId::Int(2),
            json!({ "name": "leaf01", "site": 3 }),
        ),
    ]);
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), site, BackendId::Int(1));
    state.set_backend_id(t("dcim.device"), device, BackendId::Int(2));

    let plan = build_plan(
        &adapter,
        &ref_backend_inventory(site, device),
        &mut state,
        false,
    )
    .await
    .unwrap();

    assert!(plan.ops.is_empty(), "nothing to change: {:?}", plan.ops);
    assert_eq!(match_counts(&plan), (1, 1, 1, 0));
}

/// the interface matches its declared key only once the device's binding moved.
#[tokio::test]
async fn a_recreated_device_and_the_interface_keyed_on_it_are_adopted_in_one_run() {
    let (device, interface) = (uid(1), uid(2));
    let inventory = Inventory {
        scope: None,
        schema: device_interface_ip_schema(),
        objects: vec![
            obj(device, "dcim.device", "name=leaf01", json!({})),
            Object::new(
                interface,
                t("dcim.interface"),
                interface_key(device),
                JsonMap::default(),
            )
            .unwrap(),
        ],
    };
    let adapter = RefChainAdapter::new(vec![
        (
            t("dcim.device"),
            BackendId::Int(11),
            json!({ "name": "leaf01" }),
        ),
        (
            t("dcim.interface"),
            BackendId::Int(101),
            json!({ "device": 11, "name": "eth0" }),
        ),
    ]);
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.device"), device, BackendId::Int(10));
    state.set_backend_id(t("dcim.interface"), interface, BackendId::Int(100));

    let plan = build_plan(&adapter, &inventory, &mut state, false)
        .await
        .unwrap();

    assert!(plan.ops.is_empty(), "nothing to change: {:?}", plan.ops);
    assert_eq!(match_counts(&plan), (0, 2, 2, 0));
    assert_eq!(
        state.backend_id(t("dcim.interface"), interface),
        Some(BackendId::Int(101))
    );
}

/// nautobot reports a generic fk's id half as the target's bare backend id, a
/// uuid string; once adoption binds that target it reads back as the declared uid.
struct StringIdBackend;

const INTERFACE_BACKEND_ID: &str = "3240a061-1422-4d1c-a78b-f78db1d1cfd8";

#[async_trait::async_trait]
impl Observer for StringIdBackend {
    async fn read(
        &self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let mut observed = ObservedState::default();
        observed.insert(ObservedObject {
            type_name: t("dcim.interface"),
            key: key_str("name=eth0"),
            attrs: JsonMap::default(),
            backend_id: Some(BackendId::String(INTERFACE_BACKEND_ID.to_string())),
        })?;
        observed.insert(ObservedObject {
            type_name: t("ipam.ip_address"),
            key: key_str("address=10.0.0.10/24"),
            attrs: attrs_map(json!({ "assigned_object": INTERFACE_BACKEND_ID })),
            backend_id: Some(BackendId::String(
                "36592b0f-303f-439a-885b-14772174e720".to_string(),
            )),
        })?;
        Ok(observed)
    }
}

#[tokio::test]
async fn first_contact_adoption_rebinds_a_bare_string_backend_id_ref() {
    let (interface, ip) = (uid(2), uid(3));
    let mut schema = device_interface_ip_schema();
    schema.types.get_mut("dcim.interface").unwrap().key =
        BTreeMap::from([("name".to_string(), string_field())]);
    let inventory = Inventory {
        scope: None,
        schema,
        objects: vec![
            Object::new(
                interface,
                t("dcim.interface"),
                key_str("name=eth0"),
                JsonMap::default(),
            )
            .unwrap(),
            Object::new(
                ip,
                t("ipam.ip_address"),
                key_str("address=10.0.0.10/24"),
                attrs_map(json!({ "assigned_object": interface.to_string() })),
            )
            .unwrap(),
        ],
    };
    let mut state = StateStore::new(None, StateData::default());

    let (plan, bootstrap) =
        crate::build_plan(&StringIdBackend, &inventory, &mut state, false, true)
            .await
            .unwrap();

    assert_eq!(bootstrap.adoptions.len(), 2);
    assert!(plan.ops.is_empty(), "nothing to change: {:?}", plan.ops);
}

// --- guard_stale_plan (issue #467) ---

type InPlace = BTreeMap<(Uid, TypeName), BackendId>;

fn observed_site(name: &str) -> ObservedState {
    let mut observed = ObservedState::default();
    observed
        .insert(ObservedObject {
            type_name: t("dcim.site"),
            key: key_str("slug=fra1"),
            attrs: attrs_map(json!({"name": name})),
            backend_id: Some(BackendId::Int(1)),
        })
        .unwrap();
    observed
}

fn site_backend(observed: ObservedState) -> Backend {
    Backend::Adapter(Box::new(TestAdapter {
        observed,
        report: ApplyReport::default(),
    }))
}

/// a plan made against `then`, and the state it bound; the guard then runs
/// against `now`.
fn stale_check(then: ObservedState, now: ObservedState) -> anyhow::Result<()> {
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

/// the uid the key of the second site derives.
fn fra2_uid() -> Uid {
    alembic_core::uid_v5("dcim.site", &key_string(&key_str("slug=fra2")))
}

/// a site and a device that reference each other, planned against an empty backend:
/// their creates, and an update for the device's deferred `site`. the guard then runs
/// with them created and that field holding `held`. with `bound`, state still holds
/// the ids of an earlier pair that is gone.
fn stale_check_deferred(held: serde_json::Value, bound: bool) -> anyhow::Result<InPlace> {
    let site = FieldType::Ref {
        target: "dcim.site".to_string(),
    };
    stale_check_deferred_as(site, json!(uid(1).to_string()), held, bound)
}

/// `stale_check_deferred` with `site` declared as `field_type` and holding `wanted`.
fn stale_check_deferred_as(
    field_type: FieldType,
    wanted: serde_json::Value,
    held: serde_json::Value,
    bound: bool,
) -> anyhow::Result<InPlace> {
    let mut inventory = ref_backend_inventory(uid(1), uid(2));
    let device_schema = inventory.schema.types.get_mut("dcim.device").unwrap();
    device_schema.fields.get_mut("site").unwrap().r#type = field_type;
    inventory.objects[1].attrs = attrs_map(json!({ "site": wanted }));
    let fra2 = obj(fra2_uid(), "dcim.site", "slug=fra2", json!({}));
    inventory.objects.push(fra2);
    let site_schema = inventory.schema.types.get_mut("dcim.site").unwrap();
    site_schema
        .fields
        .insert("lead".to_string(), ref_field("dcim.device"));
    inventory.objects[0].attrs = attrs_map(json!({ "lead": uid(2).to_string() }));
    let mut state = StateStore::new(None, StateData::default());
    if bound {
        state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(1));
        state.set_backend_id(t("dcim.device"), uid(2), BackendId::Int(2));
        state.set_backend_id(t("dcim.site"), fra2_uid(), BackendId::Int(5));
    }
    let empty = RefChainAdapter::new(vec![]);
    let plan =
        futures::executor::block_on(build_plan(&empty, &inventory, &mut state, false)).unwrap();
    let now = RefChainAdapter::new(vec![
        (
            t("dcim.site"),
            BackendId::Int(3),
            json!({ "slug": "fra1", "lead": 4 }),
        ),
        (
            t("dcim.device"),
            BackendId::Int(4),
            json!({ "name": "leaf01", "site": held }),
        ),
        (t("dcim.site"), BackendId::Int(5), json!({ "slug": "fra2" })),
    ]);
    let backend = Backend::Observer(Box::new(now));
    futures::executor::block_on(crate::stale::creates_in_place(&backend, &plan, &state))
}

#[test]
fn guard_stale_plan_passes_a_backend_that_did_not_move() {
    stale_check(observed_site("A"), observed_site("A")).unwrap();
    // nothing to create: an empty observation stays empty
    stale_check(ObservedState::default(), ObservedState::default()).unwrap();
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

    // a ref deferred past its create, set to another site meanwhile
    let err = stale_check_deferred(json!(5), false).unwrap_err();
    let fra2 = fra2_uid();
    assert_eq!(
        err.downcast_ref::<StalePlan>().unwrap().changed,
        [format!(
            r#"dcim.device {{"name":"leaf01"}}: `site` is "{fra2}", planned against null"#
        )]
    );
}

/// one of two planned sites is there, with the plan's values.
#[test]
fn the_stale_check_hands_back_the_creates_that_are_in_place() {
    let inventory = inv(vec![
        obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"})),
        obj(uid(2), "dcim.site", "slug=fra2", json!({"name": "C"})),
    ]);
    let mut state = StateStore::new(None, StateData::default());
    let empty = site_backend(ObservedState::default());
    let mut plan = futures::executor::block_on(build_plan(
        empty.observer().unwrap(),
        &inventory,
        &mut state,
        false,
    ))
    .unwrap();
    let in_place = |plan: &Plan| {
        let now = site_backend(observed_site("B"));
        futures::executor::block_on(crate::stale::creates_in_place(&now, plan, &state)).unwrap()
    };
    let fra1 = ((uid(1), t("dcim.site")), BackendId::Int(1));
    assert_eq!(in_place(&plan), BTreeMap::from([fra1]));

    // a plan that does not adopt by key cannot tell that the site is its own
    plan.adopt_by_key = Some(false);
    assert_eq!(in_place(&plan), BTreeMap::new());
}

/// a later write with the same store has its own plan.
#[test]
fn what_was_in_place_for_one_apply_is_forgotten_after_it() {
    let inventory = inv(vec![obj(uid(1), "dcim.site", "slug=fra1", json!({}))]);
    let mut state = StateStore::new(None, StateData::default());
    let backend = site_backend(ObservedState::default());
    let observer = backend.observer().unwrap();
    let plan =
        futures::executor::block_on(build_plan(observer, &inventory, &mut state, false)).unwrap();
    let in_place = Some(BTreeMap::from([(
        (uid(1), t("dcim.site")),
        BackendId::Int(1),
    )]));
    futures::executor::block_on(crate::pipeline::apply(
        &backend, &plan, &mut state, false, false, in_place,
    ))
    .unwrap();
    assert!(state.in_place().is_none());
}

/// a backend that makes what it is sent, twins included, and lists it. a batch never gets an
/// answer, and nothing in it is made.
#[derive(Clone, Default)]
struct KeepingAdapter {
    kept: std::sync::Arc<std::sync::Mutex<Vec<Object>>>,
    batch_size: usize,
}

#[async_trait::async_trait]
impl Observer for KeepingAdapter {
    async fn read(
        &self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        let mut observed = ObservedState::default();
        for (id, object) in (1..).zip(self.kept.lock().unwrap().iter()) {
            observed.insert(ObservedObject {
                type_name: object.type_name.clone(),
                key: object.key.clone(),
                attrs: object.attrs.clone(),
                backend_id: Some(BackendId::Int(id)),
            })?;
        }
        Ok(observed)
    }
}

#[async_trait::async_trait]
impl Emitter for KeepingAdapter {
    async fn write(
        &self,
        _schema: &Schema,
        ops: &[Op],
        state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        crate::apply_journaled(state, "keeping", ops, &mut self.clone()).await
    }
}

impl Adapter for KeepingAdapter {}

#[async_trait::async_trait]
impl alembic_adapter_sdk::apply_retry::RetryApplyDriver for KeepingAdapter {
    type Error = anyhow::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> anyhow::Result<AppliedOp> {
        let Op::Create { desired, .. } = op else {
            unreachable!("the plan only creates")
        };
        let mut kept = self.kept.lock().unwrap();
        kept.push(desired.clone());
        Ok(AppliedOp {
            uid: op.uid(),
            type_name: op.type_name().clone(),
            backend_id: Some(BackendId::Int(kept.len() as u64)),
            adopted: false,
        })
    }

    fn is_retryable(&self, _err: &anyhow::Error) -> bool {
        false
    }

    fn batch_size(&self) -> usize {
        self.batch_size
    }

    async fn apply_non_delete_batch(&mut self, _ops: &[Op]) -> anyhow::Result<Vec<AppliedOp>> {
        anyhow::bail!("no answer")
    }

    fn outcome_unknown(&self, err: &anyhow::Error) -> bool {
        err.to_string() == "no answer"
    }
}

#[async_trait::async_trait]
impl crate::ApplyDriver for KeepingAdapter {
    fn record_applied(&mut self, _applied: &[AppliedOp]) {}

    fn missing_refs(&self, _pending: &[Op]) -> String {
        String::new()
    }

    async fn apply_delete(&mut self, _op: &Op) -> anyhow::Result<AppliedOp> {
        unreachable!("the plan holds no delete")
    }
}

/// state binds what the first run made, so the second has nothing to send or to adopt.
#[tokio::test]
async fn a_finished_plan_applied_again_sends_and_adopts_nothing() {
    let identity = BackendIdentity::new("test", "one");
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let inventory = inv(vec![site]);
    for adopt_by_key in [true, false] {
        let kept = KeepingAdapter::default();
        let mut state = StateStore::new(None, StateData::default());
        let (plan, _) = crate::build_plan(&kept, &inventory, &mut state, false, adopt_by_key)
            .await
            .unwrap();
        let backend = Backend::Adapter(Box::new(kept.clone()));
        for run in ["first", "second"] {
            let report = run_apply(&backend, &identity, &plan, &mut state, false, false, true)
                .await
                .unwrap();
            let adopted: Vec<bool> = report.applied.iter().map(|op| op.adopted).collect();
            assert_eq!(adopted, [false], "{run} run, adopt_by_key {adopt_by_key}");
            assert_eq!(kept.kept.lock().unwrap().len(), 1, "{run} run");
        }
    }
}

/// the second run makes them one at a time, unless nobody has checked that they are not there.
#[test]
fn the_next_apply_gets_past_a_batch_without_an_answer_if_the_stale_check_ran() {
    use futures::executor::block_on;

    let identity = BackendIdentity::new("test", "one");
    let site = |n, slug| obj(uid(n), "dcim.site", &format!("slug={slug}"), json!({}));
    let inventory = inv(vec![site(1, "fra1"), site(2, "fra2"), site(3, "fra3")]);
    for (stale_check, adopt_by_key) in [(true, true), (false, true), (true, false)] {
        let case = format!("stale check: {stale_check}, adopts by key: {adopt_by_key}");
        let gets_past = stale_check && adopt_by_key;
        let dir = tempdir().unwrap();
        let backend = KeepingAdapter {
            batch_size: 100,
            ..Default::default()
        };
        let kept = backend.kept.clone();
        let mut state =
            StateStore::new(None, StateData::default()).with_journal_dir(dir.path().to_owned());
        let plan = crate::build_plan(&backend, &inventory, &mut state, false, adopt_by_key);
        let (plan, _) = block_on(plan).unwrap();
        let backend = Backend::Adapter(Box::new(backend));
        for (run, applies) in [("first", false), ("second", gets_past)] {
            let (applied, logged) = crate::test_log::capture(|| {
                block_on(run_apply(
                    &backend,
                    &identity,
                    &plan,
                    &mut state,
                    false,
                    false,
                    stale_check,
                ))
            });
            assert_eq!(applied.is_ok(), applies, "{run} run, {case}");
            let says_so = logged.contains("creates now go 1 at a time instead of 100");
            assert_eq!(says_so, applies, "{run} run, {case}: {logged}");
        }
        let made = kept.lock().unwrap().len();
        assert_eq!(made, if gets_past { 3 } else { 0 }, "{case}");
    }
}

/// state binds the site to an object that is gone, which is why the plan creates it.
#[test]
fn a_create_bound_to_an_object_that_is_gone_is_not_in_place() {
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let inventory = inv(vec![site]);
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));
    let empty = site_backend(ObservedState::default());
    let plan = futures::executor::block_on(build_plan(
        empty.observer().unwrap(),
        &inventory,
        &mut state,
        false,
    ))
    .unwrap();
    assert_eq!(plan.ops.len(), 1);
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::Int(5));

    let in_place =
        futures::executor::block_on(crate::stale::creates_in_place(&empty, &plan, &state)).unwrap();
    assert_eq!(in_place, BTreeMap::new());
}

/// the pair is there and the device's `site` is not set yet: neither create goes out
/// again, though the plan still has an update for the device.
#[test]
fn a_create_is_in_place_while_its_deferred_ref_is_still_to_come() {
    let in_place = stale_check_deferred(json!(null), false).unwrap();
    let ids: Vec<BackendId> = in_place.into_values().collect();
    assert_eq!(ids, [3, 4, 5].map(BackendId::Int));
}

#[test]
fn guard_stale_plan_names_a_create_that_now_collides() {
    let err = stale_check(ObservedState::default(), observed_site("C")).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("did not exist when planned and now does"),
        "{msg}"
    );
}

#[test]
fn guard_stale_plan_names_an_update_whose_object_is_gone() {
    let err = stale_check(observed_site("A"), ObservedState::default()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("no longer exists on the backend"), "{msg}");
}

#[test]
fn guard_stale_plan_names_an_update_whose_object_was_recreated() {
    // with the values of plan time, and with the declared ones
    for name in ["A", "B"] {
        let err = stale_check(observed_site("A"), recreated(observed_site(name))).unwrap_err();
        let stale = err.downcast_ref::<StalePlan>().unwrap();
        assert_eq!(
            stale.changed,
            [r#"dcim.site {"slug":"fra1"} is now a different backend object"#],
            "recreated as {name}"
        );
    }
}

#[test]
fn guard_stale_plan_passes_what_was_applied_already() {
    // the update landed (an interrupted run, or the same edit by hand)
    stale_check(observed_site("A"), observed_site("B")).unwrap();
    // the create landed with the declared values
    stale_check(ObservedState::default(), observed_site("B")).unwrap();
    // the creates landed, and the ref one of them deferred did not yet, or did
    for bound in [false, true] {
        for site in [None, Some(3)] {
            stale_check_deferred(json!(site), bound)
                .unwrap_or_else(|err| panic!("site {site:?}, bound {bound}: {err:#}"));
        }
    }
}

/// a create that leaves a list or map of refs out leaves it empty, not null, and a
/// backend that keeps both sides of a relation can fill part of it in.
#[test]
fn guard_stale_plan_passes_a_deferred_collection_unless_it_holds_something_else() {
    let site = || FieldType::Ref {
        target: "dcim.site".to_string(),
    };
    let list = FieldType::ListRef {
        target: "dcim.site".to_string(),
    };
    let map = FieldType::Map {
        value: Box::new(site()),
    };
    let fra1 = uid(1).to_string();
    let fra2 = fra2_uid().to_string();
    let wanted_list = json!([fra1, fra2]);
    let wanted_map = json!({ "a": fra1, "b": fra2 });

    let passes = [
        (&list, &wanted_list, json!([])),
        (&list, &wanted_list, json!([3])),
        (&map, &wanted_map, json!({})),
        (&map, &wanted_map, json!({ "a": 3 })),
    ];
    for (field_type, wanted, held) in passes {
        for bound in [false, true] {
            stale_check_deferred_as(field_type.clone(), wanted.clone(), held.clone(), bound)
                .unwrap_or_else(|err| panic!("{held}, bound {bound}: {err:#}"));
        }
    }

    let refused = [
        (list, json!([fra1]), json!([5])),
        (map, json!({ "a": fra1 }), json!({ "a": 5 })),
    ];
    for (field_type, wanted, held) in refused {
        let err = stale_check_deferred_as(field_type, wanted, held.clone(), false).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("planned against null"), "{held}: {msg}");
    }
}

/// where the backend's ids are the names, the plan's own rename moves the id.
#[test]
fn guard_stale_plan_passes_a_rename_applied_already_that_changed_the_id() {
    let named = |slug: &str| {
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: t("dcim.site"),
                key: key_str(&format!("slug={slug}")),
                attrs: attrs_map(json!({ "slug": slug })),
                backend_id: Some(BackendId::String(slug.to_string())),
            })
            .unwrap();
        observed
    };
    let mut inventory = ref_backend_inventory(uid(1), uid(2));
    let site_schema = inventory.schema.types.get_mut("dcim.site").unwrap();
    site_schema.fields = site_schema.key.clone();
    inventory.objects = vec![obj(
        uid(1),
        "dcim.site",
        "slug=fra2",
        json!({ "slug": "fra2" }),
    )];
    let mut state = StateStore::new(None, StateData::default());
    state.set_backend_id(t("dcim.site"), uid(1), BackendId::String("fra1".into()));
    let then = site_backend(named("fra1"));
    let plan = futures::executor::block_on(build_plan(
        then.observer().unwrap(),
        &inventory,
        &mut state,
        false,
    ))
    .unwrap();
    assert!(matches!(plan.ops.as_slice(), [Op::Update { .. }]));

    futures::executor::block_on(guard_stale_plan(
        &site_backend(named("fra2")),
        &plan,
        &state,
    ))
    .unwrap();
}

#[test]
fn guard_stale_plan_skips_a_backend_that_cannot_observe() {
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let state = StateStore::load(tempdir().unwrap().path().join("state.json")).unwrap();
    let plan = plan_write_only(&inv(vec![site]), &state).unwrap();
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
    let (plan, _) = futures::executor::block_on(crate::build_plan(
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
        futures::executor::block_on(crate::build_plan(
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

/// writes through the shared apply loop with a driver that meets a same-key object
/// for every create, as a built-in writer does on a conflict.
struct TwinEmitter;

struct TwinDriver;

#[async_trait::async_trait]
impl alembic_adapter_sdk::apply_retry::RetryApplyDriver for TwinDriver {
    type Error = anyhow::Error;

    async fn apply_non_delete(&mut self, op: &Op) -> anyhow::Result<AppliedOp> {
        Ok(AppliedOp {
            uid: op.uid(),
            type_name: op.type_name().clone(),
            backend_id: Some(BackendId::Int(7)),
            adopted: true,
        })
    }

    fn is_retryable(&self, _err: &anyhow::Error) -> bool {
        false
    }
}

#[async_trait::async_trait]
impl crate::ApplyDriver for TwinDriver {
    fn record_applied(&mut self, _applied: &[AppliedOp]) {}

    fn missing_refs(&self, _pending: &[Op]) -> String {
        String::new()
    }

    async fn apply_delete(&mut self, _op: &Op) -> anyhow::Result<AppliedOp> {
        unreachable!("the plan holds no delete")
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
        crate::apply_journaled(state, "twin", ops, &mut TwinDriver).await
    }
}

#[test]
fn apply_adopts_a_conflicting_create_only_when_the_plan_adopts_by_key() {
    let site = obj(uid(1), "dcim.site", "name=FRA1", json!({ "name": "FRA1" }));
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
    let site = obj(uid(1), "dcim.site", "name=FRA1", json!({ "name": "FRA1" }));
    let prefix = obj(uid(2), "ipam.prefix", "prefix=10.0.0.0/24", json!({}));
    let plan = Plan {
        ops: [site, prefix]
            .into_iter()
            .map(|desired| Op::Create {
                uid: desired.uid,
                type_name: desired.type_name.clone(),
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

fn site_inventory() -> Inventory {
    inv(vec![obj(
        uid(1),
        "dcim.site",
        "slug=fra1",
        json!({"name": "B"}),
    )])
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
        &site_inventory(),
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
            &site_inventory(),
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
        // none of them has a consequence to report, and the plan leaves the key out, so
        // an older alembic still reads it.
        let written = serde_json::to_value(&plan).unwrap();
        assert_eq!(written["summary"].get("consequences"), None);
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
    ) -> anyhow::Result<ObservedState> {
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
        &site_inventory(),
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
        &site_inventory(),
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

/// a schema preview that creates `created` and updates `updated`.
fn preview_of(created: &[&str], updated: &[&str]) -> ProvisionReport {
    let owned = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
    ProvisionReport {
        created_fields: owned(created),
        updated_fields: owned(updated),
        ..Default::default()
    }
}

#[tokio::test]
async fn run_apply_refuses_schema_changes_its_plan_does_not_list() {
    let identity = BackendIdentity::new("test", "one");
    let tier = preview_of(&["dcim.site.tier"], &[]);
    let plan = Plan {
        schema_preview: Some(tier.clone()),
        ..empty_plan()
    };
    // what provisioning would do by now, and what of it the plan does not list
    let cases = [
        (
            preview_of(&["dcim.site.tier"], &["dcim.site.area"]),
            "would update dcim.site.area",
        ),
        (
            preview_of(&[], &["dcim.site.tier"]),
            "would update dcim.site.tier",
        ),
    ];
    for (needed, unlisted) in cases {
        for (allow_delete, provision) in [(false, false), (false, true), (true, true)] {
            let (backend, provisioned) =
                provisioning_emitter(ProvisionReport::default(), Some(needed.clone()));
            let mut state = stamped_state(&identity);
            let err = run_apply(
                &backend,
                &identity,
                &plan,
                &mut state,
                allow_delete,
                provision,
                true,
            )
            .await
            .unwrap_err();
            assert_eq!(
                err.downcast_ref::<StalePlan>()
                    .map(|stale| stale.changed.clone()),
                Some(vec![format!(
                    "provisioning {unlisted}, which the plan does not list"
                )]),
                "{err:#}"
            );
            assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
        // like the rest of the stale check, this is off with it
        let (backend, provisioned) = provisioning_emitter(ProvisionReport::default(), Some(needed));
        let mut state = stamped_state(&identity);
        run_apply(&backend, &identity, &plan, &mut state, false, true, false)
            .await
            .unwrap();
        assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn run_apply_provisions_what_its_plan_lists_and_what_is_left_of_it() {
    let identity = BackendIdentity::new("test", "one");
    let listed = preview_of(&["dcim.site.area", "dcim.site.tier"], &[]);
    // all of it, the rest after an interrupted apply, and nothing any more
    for needed in [
        listed.clone(),
        preview_of(&["dcim.site.tier"], &[]),
        ProvisionReport::default(),
    ] {
        let (backend, provisioned) = provisioning_emitter(ProvisionReport::default(), Some(needed));
        let plan = Plan {
            schema_preview: Some(listed.clone()),
            ..empty_plan()
        };
        let mut state = stamped_state(&identity);
        run_apply(&backend, &identity, &plan, &mut state, false, true, true)
            .await
            .unwrap();
        assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

/// the preview failed at plan time, or a library caller never asked for one. with no list
/// to hold the backend to, `--provision` provisions what is needed, as it says.
#[tokio::test]
async fn run_apply_provisions_for_a_plan_without_a_preview() {
    let identity = BackendIdentity::new("test", "one");
    let needed = preview_of(&["dcim.site.tier"], &[]);
    let (backend, provisioned) = provisioning_emitter(ProvisionReport::default(), Some(needed));
    let mut state = stamped_state(&identity);
    run_apply(
        &backend,
        &identity,
        &empty_plan(),
        &mut state,
        false,
        true,
        true,
    )
    .await
    .unwrap();
    assert_eq!(provisioned.load(std::sync::atomic::Ordering::SeqCst), 1);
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
        desired: obj(uid(1), "dcim.site", "site=fra1", json!({})),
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
                observed: ObservedState::default(),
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

/// a backend that answers `preview_write` with `says` and keeps what it was handed:
/// the uids of the ops, and the id state holds for the site.
struct ForetellingAdapter {
    observed: ObservedState,
    says: Result<Vec<Consequence>, &'static str>,
    handed: Handed,
}

type Handed = std::sync::Arc<std::sync::Mutex<Option<(Vec<Uid>, Option<BackendId>)>>>;

#[async_trait::async_trait]
impl Observer for ForetellingAdapter {
    async fn read(
        &self,
        _schema: &alembic_core::Schema,
        _types: &[TypeName],
        _state: &StateStore,
    ) -> anyhow::Result<ObservedState> {
        Ok(self.observed.clone())
    }
}

#[async_trait::async_trait]
impl Emitter for ForetellingAdapter {
    async fn write(
        &self,
        _schema: &alembic_core::Schema,
        _ops: &[Op],
        _state: &StateStore,
    ) -> anyhow::Result<ApplyReport> {
        unreachable!("planning writes nothing")
    }

    async fn preview_write(
        &self,
        schema: &alembic_core::Schema,
        ops: &[Op],
        state: &StateStore,
    ) -> anyhow::Result<Vec<Consequence>> {
        assert!(schema.types.contains_key("dcim.site"), "{schema:?}");
        *self.handed.lock().unwrap() = Some((
            ops.iter().map(Op::uid).collect(),
            state.backend_id(t("dcim.site"), uid(1)),
        ));
        self.says.clone().map_err(|err| anyhow::anyhow!(err))
    }
}

impl Adapter for ForetellingAdapter {}

fn restarts(ops: Vec<OpRef>) -> Consequence {
    Consequence {
        message: "restarts every service on the backend".to_string(),
        ops,
    }
}

fn op_ref(n: u128, type_name: &str) -> OpRef {
    OpRef {
        uid: uid(n),
        type_name: t(type_name),
    }
}

/// plan a site, and a device on it when `with_device`, against a backend that
/// `says` that. the site is on the backend already, under another name.
async fn plan_foretold(
    says: Result<Vec<Consequence>, &'static str>,
    with_device: bool,
    backend: fn(ForetellingAdapter) -> Backend,
) -> (anyhow::Result<Plan>, Handed) {
    let site = obj(uid(1), "dcim.site", "slug=fra1", json!({"name": "B"}));
    let device = obj(
        uid(2),
        "dcim.device",
        "name=leaf01",
        json!({"site": uid(1)}),
    );
    let mut inventory = inv(vec![site, device]);
    let fields = &mut inventory
        .schema
        .types
        .get_mut("dcim.device")
        .unwrap()
        .fields;
    fields.get_mut("site").unwrap().r#type = FieldType::Ref {
        target: "dcim.site".to_string(),
    };
    if !with_device {
        inventory.objects.truncate(1);
    }
    let handed = Handed::default();
    let backend = backend(ForetellingAdapter {
        observed: observed_site(if with_device { "A" } else { "B" }),
        says,
        handed: handed.clone(),
    });
    let identity = BackendIdentity::new("test", "one");
    let mut state = StateStore::new(None, StateData::default());
    let planned = run_plan(
        &backend,
        &inventory,
        &mut state,
        test_context(&identity),
        false,
        true,
        |_| Ok(()),
    )
    .await;
    (planned.map(|(plan, _)| plan), handed)
}

#[tokio::test]
async fn run_plan_asks_a_backend_that_can_write_what_applying_does() {
    let adapter: fn(ForetellingAdapter) -> Backend = |it| Backend::Adapter(Box::new(it));
    let emitter: fn(ForetellingAdapter) -> Backend = |it| Backend::Emitter(Box::new(it));
    let bound = Some(BackendId::Int(1));
    // the plan lists the device first; the apply writes the site it refers to first,
    // and so are they handed over. state holds what bootstrap adopted by key. a plan
    // without ops asks too, since its apply writes as well.
    for (backend, with_device, handed_ops, handed_id) in [
        (adapter, true, vec![uid(1), uid(2)], bound.clone()),
        (adapter, false, vec![], bound),
        (emitter, true, vec![uid(1), uid(2)], None),
    ] {
        let says = vec![restarts(
            handed_ops.iter().map(|_| op_ref(1, "dcim.site")).collect(),
        )];
        let (plan, handed) = plan_foretold(Ok(says.clone()), with_device, backend).await;
        let plan = plan.unwrap();
        if with_device {
            assert_eq!(plan.ops[0].uid(), uid(2), "{:?}", plan.ops);
        }
        assert_eq!(plan.summary.unwrap().consequences, says);
        assert_eq!(*handed.lock().unwrap(), Some((handed_ops, handed_id)));
    }
}

#[tokio::test]
async fn run_plan_refuses_an_answer_it_cannot_print_or_did_not_get() {
    let blank = Consequence {
        message: " \n".to_string(),
        ops: vec![],
    };
    // each comes after an entry that is fine.
    let fine = || restarts(vec![op_ref(1, "dcim.site")]);
    let stray = |op: OpRef| Ok(vec![fine(), restarts(vec![op_ref(1, "dcim.site"), op])]);
    let cases = [
        (Ok(vec![fine(), blank]), "without saying what it is"),
        (
            stray(op_ref(9, "dcim.site")),
            "- dcim.site 00000000-0000-0000-0000-000000000009",
        ),
        // the uid is in the plan, but not under this type.
        (
            stray(op_ref(1, "dcim.device")),
            "- dcim.device 00000000-0000-0000-0000-000000000001",
        ),
        (Err("the controller is down"), "controller is down"),
    ];
    for (says, reason) in cases {
        let (plan, _) = plan_foretold(says, true, |it| Backend::Adapter(Box::new(it))).await;
        let msg = plan.err().map(|err| format!("{err:#}")).unwrap_or_default();
        assert!(msg.contains(reason), "{reason}: {msg}");
    }
}
