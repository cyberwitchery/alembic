use super::*;
use alembic_adapter_sdk::StateData;
use alembic_core::{FieldSchema, FieldType, Key, TypeSchema};
use alembic_engine::StateStore;
use httpmock::prelude::*;
use httpmock::Method::PATCH;

fn new_state_store() -> StateStore {
    StateStore::new(None, StateData::default())
}

fn test_config(base_url: &str) -> GenericConfig {
    let mut types = BTreeMap::new();
    types.insert(
        "device".to_string(),
        EndpointConfig {
            path: "/api/devices".to_string(),
            results_path: Some("results".to_string()),
            next_path: None,
            id_path: "id".to_string(),
            delete_strategy: DeleteStrategy::Standard,
            update_method: "PATCH".to_string(),
        },
    );
    types.insert(
        "site".to_string(),
        EndpointConfig {
            path: "/api/sites".to_string(),
            results_path: None,
            next_path: None,
            id_path: "id".to_string(),
            delete_strategy: DeleteStrategy::None,
            update_method: "PUT".to_string(),
        },
    );
    GenericConfig {
        base_url: base_url.to_string(),
        headers: BTreeMap::new(),
        types,
    }
}

fn test_schema() -> Schema {
    let mut types = BTreeMap::new();

    let mut device_fields = BTreeMap::new();
    device_fields.insert(
        "name".to_string(),
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        },
    );
    device_fields.insert(
        "site".to_string(),
        FieldSchema {
            r#type: FieldType::Ref {
                target: "site".to_string(),
            },
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        },
    );

    let mut device_key = BTreeMap::new();
    device_key.insert(
        "name".to_string(),
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        },
    );
    types.insert(
        "device".to_string(),
        TypeSchema {
            key: device_key,
            fields: device_fields,
        },
    );

    let mut site_fields = BTreeMap::new();
    site_fields.insert(
        "name".to_string(),
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        },
    );

    let mut site_key = BTreeMap::new();
    site_key.insert(
        "name".to_string(),
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        },
    );
    types.insert(
        "site".to_string(),
        TypeSchema {
            key: site_key,
            fields: site_fields,
        },
    );

    Schema { types }
}

fn empty_schema() -> Schema {
    Schema {
        types: BTreeMap::new(),
    }
}

fn field_schema(r#type: FieldType) -> FieldSchema {
    FieldSchema {
        r#type,
        required: false,
        nullable: false,
        description: None,
        format: None,
        pattern: None,
    }
}

// tests for resolve_path
#[test]
fn test_resolve_path() {
    let value = serde_json::json!({"id": 42, "data": {"results": [1, 2, 3]}});
    for (path, expected) in [
        ("id", Ok(serde_json::json!(42))),
        ("data.results", Ok(serde_json::json!([1, 2, 3]))),
        ("", Ok(value.clone())),
        ("missing", Err("path segment not found")),
    ] {
        match (resolve_path(&value, path), expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual, expected, "{path}"),
            (Err(err), Err(expected)) => {
                assert!(err.to_string().contains(expected), "{path}: {err}")
            }
            (actual, expected) => panic!("{path}: got {actual:?}, expected {expected:?}"),
        }
    }
}

// tests for parse_backend_id
#[test]
fn test_parse_backend_id() {
    for (value, expected) in [
        (serde_json::json!(42), Ok(BackendId::Int(42))),
        (
            serde_json::json!("abc-123"),
            Ok(BackendId::String("abc-123".to_string())),
        ),
        (serde_json::json!(-1), Err("invalid integer id")),
        (serde_json::json!(true), Err("id must be number or string")),
    ] {
        match (parse_backend_id(value.clone()), expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual, expected, "{value}"),
            (Err(err), Err(expected)) => {
                assert!(err.to_string().contains(expected), "{value}: {err}")
            }
            (actual, expected) => panic!("{value}: got {actual:?}, expected {expected:?}"),
        }
    }
}

enum Body {
    Ok(serde_json::Value),
    Err(&'static str),
    MissingRef,
}

// these drive resolve_attrs (which delegates to the shared engine
// build_request_body), exercising the generic encode closure for int/string
// backend ids, the ref/list-ref resolution and MissingRef path surfaced by the
// shared helper, refs nested in list and map fields (matching netbox/nautobot),
// and the null passthrough that clears a nullable field.
#[test]
fn test_resolve_attrs() {
    let uid = |n: u128| Uid::from_u128(0x550e8400_e29b_41d4_a716_446655440000 + n);
    let ref_to = |target: &str| FieldType::Ref {
        target: target.to_string(),
    };
    let cases = vec![
        (
            "f",
            ref_to("site"),
            false,
            serde_json::json!({"f": uid(0).to_string()}),
            vec![("site", uid(0), BackendId::Int(123))],
            Body::Ok(serde_json::json!({"f": 123})),
        ),
        (
            "f",
            FieldType::ListRef {
                target: "tag".to_string(),
            },
            false,
            serde_json::json!({"f": [uid(1).to_string(), uid(2).to_string()]}),
            vec![
                ("tag", uid(1), BackendId::Int(1)),
                ("tag", uid(2), BackendId::String("abc".to_string())),
            ],
            Body::Ok(serde_json::json!({"f": [1, "abc"]})),
        ),
        // the encode closure for a string backend id.
        (
            "f",
            ref_to("site"),
            false,
            serde_json::json!({"f": uid(0).to_string()}),
            vec![("site", uid(0), BackendId::String("abc-123".to_string()))],
            Body::Ok(serde_json::json!({"f": "abc-123"})),
        ),
        // an unresolved ref uid still surfaces the shared MissingRef error.
        (
            "f",
            ref_to("site"),
            false,
            serde_json::json!({"f": uid(0).to_string()}),
            vec![],
            Body::Err("missing referenced uid"),
        ),
        // a null value for a nullable ref must pass straight through as json null
        // (to clear the field on the backend), not reach the ref encoder and error
        // with "ref value must be a uuid string".
        (
            "f",
            ref_to("site"),
            true,
            serde_json::json!({"f": null}),
            vec![],
            Body::Ok(serde_json::json!({"f": null})),
        ),
        (
            "name",
            FieldType::String,
            false,
            serde_json::json!({"name": "site1"}),
            vec![],
            Body::Ok(serde_json::json!({"name": "site1"})),
        ),
        (
            "name",
            FieldType::String,
            false,
            serde_json::json!({"unknown_field": "value"}),
            vec![],
            Body::Err("missing schema for field"),
        ),
        (
            "members",
            FieldType::List {
                item: Box::new(ref_to("site")),
            },
            false,
            serde_json::json!({"members": [uid(0).to_string()]}),
            vec![("site", uid(0), BackendId::Int(123))],
            Body::Ok(serde_json::json!({"members": [123]})),
        ),
        (
            "links",
            FieldType::Map {
                value: Box::new(ref_to("site")),
            },
            false,
            serde_json::json!({"links": {"primary": uid(0).to_string()}}),
            vec![("site", uid(0), BackendId::String("dev-9".to_string()))],
            Body::Ok(serde_json::json!({"links": {"primary": "dev-9"}})),
        ),
        // the nested uid cannot be resolved, and the retry loop needs MissingRef.
        (
            "members",
            FieldType::List {
                item: Box::new(ref_to("site")),
            },
            false,
            serde_json::json!({"members": [uid(0).to_string()]}),
            vec![],
            Body::MissingRef,
        ),
    ];
    for (field, field_type, nullable, attrs, bound, expected) in cases {
        let label = format!("{field_type:?} {attrs}");
        let mut resolved = ResolvedIds::default();
        for (type_name, uid, id) in bound {
            resolved.insert(type_name, uid, id);
        }
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::from([(
                field.to_string(),
                FieldSchema {
                    nullable,
                    ..field_schema(field_type)
                },
            )]),
        };
        let attrs: JsonMap = attrs
            .as_object()
            .unwrap()
            .clone()
            .into_iter()
            .collect::<BTreeMap<_, _>>()
            .into();
        let result = resolve_attrs(&attrs, &type_schema, &resolved);
        match expected {
            Body::Ok(body) => assert_eq!(result.unwrap(), body, "{label}"),
            Body::Err(message) => {
                let err = result.unwrap_err();
                assert!(err.to_string().contains(message), "{label}: {err}");
            }
            Body::MissingRef => {
                let err = result.unwrap_err();
                assert!(is_missing_ref_error(err.as_ref()), "{label}: {err}");
            }
        }
    }
}

// tests for GenericAdapter::new
#[test]
fn test_generic_adapter_new_invalid_header_name() {
    let mut config = test_config("http://example.com");
    config
        .headers
        .insert("invalid\nheader".to_string(), "value".to_string());
    let adapter = GenericAdapter::new(config);
    assert!(adapter.is_err());
}

// tests for backend_id_to_url
#[test]
fn test_backend_id_to_url() {
    for (base_url, id, expected) in [
        (
            "http://example.com/",
            BackendId::Int(42),
            "http://example.com/api/devices/42",
        ),
        (
            "http://example.com",
            BackendId::String("abc-123".to_string()),
            "http://example.com/api/devices/abc-123",
        ),
    ] {
        let adapter = GenericAdapter::new(test_config(base_url)).unwrap();
        let endpoint = adapter.config.types.get("device").unwrap();
        assert_eq!(adapter.backend_id_to_url(endpoint, &id), expected);
    }
}

// tests for observe with mocked server
#[tokio::test]
async fn test_observe_resolves_ref_ids_to_uids() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "results": [
                    {"id": 1, "name": "device1", "site": 7}
                ]
            }));
    });

    let mut state = new_state_store();
    let site_uid = Uid::new_v4();
    state.set_backend_id(
        TypeName::new("site".to_string()),
        site_uid,
        BackendId::Int(7),
    );

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let observed = adapter
        .read(&schema, &[TypeName::new("device".to_string())], &state)
        .await
        .unwrap();

    mock.assert();
    let device = observed.objects().next().expect("expected observed device");
    assert_eq!(
        device.attrs.get("site"),
        Some(&serde_json::Value::String(site_uid.to_string()))
    );
}

#[tokio::test]
async fn test_import_resolves_bare_ref_ids_from_the_observation() {
    // generic refs are bare backend ids with no key material behind them, so
    // with no state nothing but an index bootstrapped from the observation puts
    // the device's `site` in the uid space the imported site object lives in.
    // this is the second import of an already-adopted backend.
    let server = MockServer::start();
    let _devices = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "results": [{"id": 2, "name": "leaf01", "site": 1}]
            }));
    });
    let _sites = server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 1, "name": "FRA1"}]));
    });

    let adapter = GenericAdapter::new(test_config(&server.base_url())).unwrap();
    let schema = test_schema();

    let stateless = StateStore::new(None, StateData::default());
    let report = alembic_engine::import_inventory(&adapter, &schema, &[], &stateless)
        .await
        .unwrap();

    let validation = alembic_core::validate_inventory(&report.inventory);
    assert!(
        validation.errors.is_empty(),
        "imported inventory must validate: {:?}",
        validation.errors
    );

    let object_of = |type_name: &str| {
        report
            .inventory
            .objects
            .iter()
            .find(|object| object.type_name.as_str() == type_name)
            .unwrap_or_else(|| panic!("no {type_name} in the imported inventory"))
    };
    assert_eq!(
        object_of("device")
            .attrs
            .get("site")
            .and_then(|v| v.as_str()),
        Some(object_of("site").uid.to_string().as_str())
    );
}

#[tokio::test]
async fn test_observe_all_types() {
    let server = MockServer::start();
    let device_mock = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 1, "name": "device1"}]}));
    });
    let site_mock = server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 1, "name": "site1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let state = adapter.read(&schema, &[], &state_store).await.unwrap();

    device_mock.assert();
    site_mock.assert();
    assert_eq!(state.len(), 2);
}

#[tokio::test]
async fn test_observe_string_id() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": "uuid-123", "name": "site1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let state = adapter
        .read(&schema, &[TypeName::new("site".to_string())], &state_store)
        .await
        .unwrap();

    assert_eq!(state.len(), 1);
    let obj = state.objects().next().unwrap();
    assert_eq!(
        obj.backend_id,
        Some(BackendId::String("uuid-123".to_string()))
    );
}

#[tokio::test]
async fn test_observe_unknown_type() {
    let config = test_config("http://example.com");
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let err = adapter
        .read(
            &schema,
            &[TypeName::new("unknown".to_string())],
            &state_store,
        )
        .await
        .unwrap_err();

    assert!(err.to_string().contains("no generic config for type"));
}

#[tokio::test]
async fn test_observe_missing_schema() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": []}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let empty_schema = empty_schema();
    let state_store = new_state_store();

    let err = adapter
        .read(
            &empty_schema,
            &[TypeName::new("device".to_string())],
            &state_store,
        )
        .await
        .unwrap_err();

    assert!(err.to_string().contains("missing schema for"));
}

/// site keyed on `slug`, which is declared in `fields:` only when `declared`.
fn slug_keyed_site_schema(declared: bool) -> Schema {
    let mut fields = BTreeMap::new();
    fields.insert("name".to_string(), field_schema(FieldType::String));
    if declared {
        fields.insert("slug".to_string(), field_schema(FieldType::Slug));
    }
    let mut key = BTreeMap::new();
    key.insert("slug".to_string(), field_schema(FieldType::Slug));

    let mut types = BTreeMap::new();
    types.insert("site".to_string(), TypeSchema { key, fields });
    Schema { types }
}

#[tokio::test]
async fn test_observe_undeclared_key_field_names_the_type_and_the_field() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 1, "name": "FRA1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();

    let err = adapter
        .read(
            &slug_keyed_site_schema(false),
            &[TypeName::new("site".to_string())],
            &new_state_store(),
        )
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("build key for site at /api/sites/1"), "{msg}");
    assert!(msg.contains("`fields:`"), "{msg}");
    assert!(msg.contains("missing key field slug"), "{msg}");
}

#[tokio::test]
async fn test_apply_create_then_observe_round_trips_the_key() {
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST)
            .path("/api/sites")
            .json_body(serde_json::json!({"name": "FRA1", "slug": "fra1"}));
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 1, "name": "FRA1", "slug": "fra1"}));
    });
    let list = server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 1, "name": "FRA1", "slug": "fra1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = slug_keyed_site_schema(true);
    let state_store = new_state_store();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("slug".to_string(), serde_json::json!("fra1"));
    let key = Key::from(key);
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("FRA1"));
    attrs.insert("slug".to_string(), serde_json::json!("fra1"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: key.clone(),
            attrs: attrs.into(),
            source: None,
        },
    }];

    adapter.write(&schema, &ops, &state_store).await.unwrap();
    create.assert();

    let observed = adapter
        .read(&schema, &[TypeName::new("site".to_string())], &state_store)
        .await
        .unwrap();
    list.assert();

    let obj = observed.objects().next().unwrap();
    assert_eq!(obj.key, key);
    assert_eq!(obj.backend_id, Some(BackendId::Int(1)));
}

/// a create op for a slug-keyed site, with the attrs the caller supplies.
fn slug_keyed_site_create(attrs: Vec<(&str, serde_json::Value)>) -> Vec<Op> {
    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("slug".to_string(), serde_json::json!("fra1"));
    let mut map = BTreeMap::new();
    for (name, value) in attrs {
        map.insert(name.to_string(), value);
    }
    vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: map.into(),
            source: None,
        },
    }]
}

#[tokio::test]
async fn test_create_conflict_key_field_absent_from_attrs_names_the_object() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(409);
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let ops = slug_keyed_site_create(vec![("name", serde_json::json!("FRA1"))]);

    let err = adapter
        .write(&slug_keyed_site_schema(false), &ops, &new_state_store())
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(
        msg.contains(r#"build key for site {"slug":"fra1"}"#),
        "{msg}"
    );
    assert!(msg.contains("`attrs:`"), "{msg}");
    assert!(msg.contains("missing key field slug"), "{msg}");
}

#[tokio::test]
async fn test_create_conflict_lookup_of_a_keyless_object_names_the_endpoint() {
    // the inventory is right, the objects on the backend are not: they were
    // created before the key field was declared, so the recovery lookup rebuilds
    // a key from a response that does not carry one.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(409);
    });
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 1, "name": "FRA1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let ops = slug_keyed_site_create(vec![
        ("name", serde_json::json!("FRA1")),
        ("slug", serde_json::json!("fra1")),
    ]);

    let err = adapter
        .write(&slug_keyed_site_schema(true), &ops, &new_state_store())
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("build key for site at /api/sites"), "{msg}");
    assert!(msg.contains("`fields:`"), "{msg}");
    assert!(msg.contains("missing key field slug"), "{msg}");
}

// tests for apply with mocked server
#[tokio::test]
async fn test_apply_create() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "new-site"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("new-site"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("new-site"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(42)));
}

#[tokio::test]
async fn test_apply_create_retries_out_of_order_dependencies() {
    let server = MockServer::start();
    let create_site = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 11, "name": "fra1"}));
    });
    let create_device = server.mock(|when, then| {
        when.method(POST)
            .path("/api/devices")
            .json_body(serde_json::json!({"name": "leaf01", "site": 11}));
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 22, "name": "leaf01"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let site_uid = Uid::new_v4();
    let device_uid = Uid::new_v4();

    let mut site_key = BTreeMap::new();
    site_key.insert("name".to_string(), serde_json::json!("fra1"));
    let mut site_attrs = BTreeMap::new();
    site_attrs.insert("name".to_string(), serde_json::json!("fra1"));

    let mut device_key = BTreeMap::new();
    device_key.insert("name".to_string(), serde_json::json!("leaf01"));
    let mut device_attrs = BTreeMap::new();
    device_attrs.insert("name".to_string(), serde_json::json!("leaf01"));
    device_attrs.insert("site".to_string(), serde_json::json!(site_uid.to_string()));

    // intentionally place the dependent object first to assert retry behavior.
    let ops = vec![
        Op::Create {
            uid: device_uid,
            type_name: TypeName::new("device".to_string()),
            desired: alembic_core::Object {
                uid: device_uid,
                type_name: TypeName::new("device".to_string()),
                key: Key::from(device_key),
                attrs: device_attrs.into(),
                source: None,
            },
        },
        Op::Create {
            uid: site_uid,
            type_name: TypeName::new("site".to_string()),
            desired: alembic_core::Object {
                uid: site_uid,
                type_name: TypeName::new("site".to_string()),
                key: Key::from(site_key),
                attrs: site_attrs.into(),
                source: None,
            },
        },
    ];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    create_site.assert();
    create_device.assert();
    assert_eq!(report.applied.len(), 2);
}

#[tokio::test]
async fn test_apply_update_patch() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(PATCH)
            .path("/api/devices/42")
            .json_body(serde_json::json!({"name": "updated", "site": 1}));
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "updated"}));
    });

    let mut state = new_state_store();
    let uid = Uid::new_v4();
    state.set_backend_id(TypeName::new("device".to_string()), uid, BackendId::Int(42));

    // add a site reference that will be resolved
    let site_uid = Uid::new_v4();
    state.set_backend_id(
        TypeName::new("site".to_string()),
        site_uid,
        BackendId::Int(1),
    );

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("updated"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("updated"));
    attrs.insert("site".to_string(), serde_json::json!(site_uid.to_string()));

    let ops = vec![Op::Update {
        uid,
        type_name: TypeName::new("device".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("device".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
        backend_id: Some(BackendId::Int(42)),
        changes: vec![],
    }];

    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(42)));
}

#[tokio::test]
async fn test_apply_update_of_an_object_created_in_the_same_write() {
    // a create with a deferred ref is followed by an update of the same uid, which
    // carries no backend id: it targets the object the create just made.
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/devices");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 22, "name": "leaf01"}));
    });
    let update = server.mock(|when, then| {
        when.method(PATCH).path("/api/devices/22");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 22, "name": "leaf01"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("leaf01"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("leaf01"));
    let desired = alembic_core::Object {
        uid,
        type_name: TypeName::new("device".to_string()),
        key: Key::from(key),
        attrs: attrs.into(),
        source: None,
    };

    let ops = vec![
        Op::Create {
            uid,
            type_name: TypeName::new("device".to_string()),
            desired: desired.clone(),
        },
        Op::Update {
            uid,
            type_name: TypeName::new("device".to_string()),
            desired,
            backend_id: None,
            changes: vec![],
        },
    ];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    create.assert();
    update.assert();
    assert_eq!(report.applied.len(), 2);
}

#[tokio::test]
async fn test_resumed_apply_updates_an_object_an_earlier_run_created() {
    // the create of a deferred-ref pair is journaled as done and the update is
    // still pending: the re-run must not create again, and the update must reach
    // the object the first run made through the id the journal recorded.
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/devices");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 99, "name": "leaf01"}));
    });
    let update = server.mock(|when, then| {
        when.method(PATCH).path("/api/devices/22");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 22, "name": "leaf01"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("leaf01"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("leaf01"));
    let desired = alembic_core::Object {
        uid,
        type_name: TypeName::new("device".to_string()),
        key: Key::from(key),
        attrs: attrs.into(),
        source: None,
    };
    let ops = vec![
        Op::Create {
            uid,
            type_name: TypeName::new("device".to_string()),
            desired: desired.clone(),
        },
        Op::Update {
            uid,
            type_name: TypeName::new("device".to_string()),
            desired,
            backend_id: None,
            changes: vec![],
        },
    ];

    // a fresh directory per run; the completed apply deletes the journal in it.
    let dir = std::env::temp_dir().join(format!("alembic-generic-resume-{}", Uid::new_v4()));
    let state = new_state_store().with_journal_dir(dir.clone());
    let mut journal = alembic_adapter_sdk::journal::Journal::load_or_create_with_file(
        &dir,
        &state.journal_scope("generic"),
        &ops,
    )
    .await
    .unwrap();
    journal
        .mark_op_as_done(&ops[0], Some(&BackendId::Int(22)))
        .await
        .unwrap();
    drop(journal);

    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    create.assert_calls(0);
    update.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.previously_applied_count, Some(1));
    let _ = std::fs::remove_dir_all(&dir); // best-effort cleanup of the empty dir
}

#[tokio::test]
async fn test_apply_update_put() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(PUT).path("/api/sites/42");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "updated"}));
    });

    let mut state = new_state_store();
    let uid = Uid::new_v4();
    state.set_backend_id(TypeName::new("site".to_string()), uid, BackendId::Int(42));

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("updated"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("updated"));

    let ops = vec![Op::Update {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
        backend_id: Some(BackendId::Int(42)),
        changes: vec![],
    }];

    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(report.applied.len(), 1);
}

#[tokio::test]
async fn test_apply_delete_standard() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(DELETE).path("/api/devices/42");
        then.status(204);
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("to-delete"));

    let ops = vec![Op::Delete {
        uid,
        type_name: TypeName::new("device".to_string()),
        key: Key::from(key),
        backend_id: Some(BackendId::Int(42)),
        refs: Default::default(),
    }];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, None);
}

/// the create and update endpoints a refused plan must leave untouched.
fn site_write_mocks(server: &MockServer) -> (httpmock::Mock<'_>, httpmock::Mock<'_>) {
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 43, "name": "new-site"}));
    });
    let update = server.mock(|when, then| {
        when.method(PUT).path("/api/sites/42");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "renamed"}));
    });
    (create, update)
}

/// the create and update `site_write_mocks` answers: the ops a plan holds
/// alongside its deletes, and the ones that land when a delete is refused late.
fn site_write_ops() -> Vec<Op> {
    let create_uid = Uid::new_v4();
    let mut create_key = BTreeMap::new();
    create_key.insert("name".to_string(), serde_json::json!("new-site"));
    let mut create_attrs = BTreeMap::new();
    create_attrs.insert("name".to_string(), serde_json::json!("new-site"));

    let update_uid = Uid::new_v4();
    let mut update_key = BTreeMap::new();
    update_key.insert("name".to_string(), serde_json::json!("renamed"));
    let mut update_attrs = BTreeMap::new();
    update_attrs.insert("name".to_string(), serde_json::json!("renamed"));

    vec![
        Op::Create {
            uid: create_uid,
            type_name: TypeName::new("site".to_string()),
            desired: alembic_core::Object {
                uid: create_uid,
                type_name: TypeName::new("site".to_string()),
                key: Key::from(create_key),
                attrs: create_attrs.into(),
                source: None,
            },
        },
        Op::Update {
            uid: update_uid,
            type_name: TypeName::new("site".to_string()),
            desired: alembic_core::Object {
                uid: update_uid,
                type_name: TypeName::new("site".to_string()),
                key: Key::from(update_key),
                attrs: update_attrs.into(),
                source: None,
            },
            backend_id: Some(BackendId::Int(42)),
            changes: vec![],
        },
    ]
}

fn delete_op(type_name: &str, key_name: &str, backend_id: Option<BackendId>) -> Op {
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!(key_name));
    Op::Delete {
        uid: Uid::new_v4(),
        type_name: TypeName::new(type_name.to_string()),
        key: Key::from(key),
        backend_id,
        refs: Default::default(),
    }
}

#[tokio::test]
async fn test_apply_delete_none_strategy_refuses_before_writing() {
    let server = MockServer::start();
    // the creates and updates the same plan holds. neither may be issued: found
    // in the delete loop instead, they land and the plan can never complete.
    let (create, update) = site_write_mocks(&server);

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let mut ops = site_write_ops();
    ops.push(delete_op("site", "to-delete", Some(BackendId::Int(7))));

    let state = new_state_store();
    let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
    let message = err.to_string();
    assert!(
        message.contains("delete not supported for type site (delete_strategy: none)"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains("delete_strategy: standard"),
        "error does not name the fix: {message}"
    );
    create.assert_calls(0);
    update.assert_calls(0);
}

#[tokio::test]
async fn test_apply_delete_refusal_names_every_cause() {
    let server = MockServer::start();
    let (create, update) = site_write_mocks(&server);

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    // one plan, one refusal: stopping at the first leaves the other two to be
    // discovered one apply at a time.
    let mut ops = site_write_ops();
    ops.push(delete_op(
        "unknown",
        "unconfigured",
        Some(BackendId::Int(1)),
    ));
    ops.push(delete_op("site", "declined", Some(BackendId::Int(2))));
    ops.push(delete_op("device", "no-id", None));

    let state = new_state_store();
    let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
    let message = err.to_string();
    for expected in [
        "no config for unknown",
        "delete not supported for type site (delete_strategy: none)",
        r#"delete requires backend id for device {"name":"no-id"}"#,
    ] {
        assert!(
            message.contains(expected),
            "refusal omits {expected}: {message}"
        );
    }
    create.assert_calls(0);
    update.assert_calls(0);
}

#[tokio::test]
async fn test_apply_delete_standard_alongside_create() {
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "new-site"}));
    });
    let delete = server.mock(|when, then| {
        when.method(DELETE).path("/api/devices/7");
        then.status(204);
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let create_uid = Uid::new_v4();
    let mut create_key = BTreeMap::new();
    create_key.insert("name".to_string(), serde_json::json!("new-site"));
    let mut create_attrs = BTreeMap::new();
    create_attrs.insert("name".to_string(), serde_json::json!("new-site"));

    let delete_uid = Uid::new_v4();
    let mut delete_key = BTreeMap::new();
    delete_key.insert("name".to_string(), serde_json::json!("to-delete"));

    let ops = vec![
        Op::Create {
            uid: create_uid,
            type_name: TypeName::new("site".to_string()),
            desired: alembic_core::Object {
                uid: create_uid,
                type_name: TypeName::new("site".to_string()),
                key: Key::from(create_key),
                attrs: create_attrs.into(),
                source: None,
            },
        },
        Op::Delete {
            uid: delete_uid,
            type_name: TypeName::new("device".to_string()),
            key: Key::from(delete_key),
            backend_id: Some(BackendId::Int(7)),
            refs: Default::default(),
        },
    ];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    create.assert();
    delete.assert();
    assert_eq!(report.applied.len(), 2);
}

#[tokio::test]
async fn test_apply_update_missing_backend_id() {
    let config = test_config("http://example.com");
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("test"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("test"));

    let ops = vec![Op::Update {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
        backend_id: None,
        changes: vec![],
    }];

    let state = new_state_store();
    let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
    assert!(err.to_string().contains("update requires backend id"));
}

#[tokio::test]
async fn test_apply_create_string_id() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(201)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": "uuid-abc-123", "name": "new-site"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("new-site"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("new-site"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(
        report.applied[0].backend_id,
        Some(BackendId::String("uuid-abc-123".to_string()))
    );
}

#[tokio::test]
async fn test_apply_unknown_type() {
    let config = test_config("http://example.com");
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("test"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("test"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("unknown".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("unknown".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let state = new_state_store();
    let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
    assert!(err.to_string().contains("no config for unknown"));
}

#[tokio::test]
async fn test_observe_invalid_id_type() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": {"nested": "object"}, "name": "site1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let err = adapter
        .read(&schema, &[TypeName::new("site".to_string())], &state_store)
        .await
        .unwrap_err();

    assert!(err.to_string().contains("id must be number or string"));
}

#[tokio::test]
async fn test_observe_non_object_in_results() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!(["string_item", "another"]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let err = adapter
        .read(&schema, &[TypeName::new("site".to_string())], &state_store)
        .await
        .unwrap_err();

    assert_eq!(err.to_string(), "path segment not found: id");
}

#[tokio::test]
async fn test_observe_non_array_response() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"not": "an_array"}));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();
    let state_store = new_state_store();

    let err = adapter
        .read(&schema, &[TypeName::new("site".to_string())], &state_store)
        .await
        .unwrap_err();

    assert!(err.to_string().contains("expected array in list response"));
}

/// a site create that conflicts (409) with a same-key site, written with key
/// adoption on or off.
async fn write_site_create_conflict(adopt_by_key: bool) -> anyhow::Result<ApplyReport> {
    let server = MockServer::start();
    let _create = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(409);
    });
    let _lookup = server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([{"id": 7, "name": "fra1"}]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("fra1"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("fra1"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let mut state = new_state_store();
    state.set_adopt_by_key(adopt_by_key);
    adapter.write(&schema, &ops, &state).await
}

#[tokio::test]
async fn test_apply_create_conflict_reuses_existing() {
    // a create that conflicts (409, e.g. a prior run already created it) is
    // recovered by looking the object up by key, and reported as adopted.
    let report = write_site_create_conflict(true).await.unwrap();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(7)));
    assert!(report.applied[0].adopted);
}

#[tokio::test]
async fn test_apply_create_conflict_under_no_adopt_fails() {
    let err = write_site_create_conflict(false).await.unwrap_err();
    let chain = format!("{err:#}");
    assert!(
        chain.contains("conflicts with an existing object of the same key (backend id 7)"),
        "{chain}"
    );
    assert!(chain.contains("--no-adopt"), "{chain}");
}

#[tokio::test]
async fn test_apply_create_conflict_with_two_key_matches_is_refused() {
    // a conflict-recovery lookup finding two backend objects under the key
    // refuses naming both ids, never adopting one of them.
    let server = MockServer::start();
    let _create = server.mock(|when, then| {
        when.method(POST).path("/api/sites");
        then.status(409);
    });
    let _lookup = server.mock(|when, then| {
        when.method(GET).path("/api/sites");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!([
                {"id": 7, "name": "fra1"},
                {"id": 9, "name": "fra1"}
            ]));
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("fra1"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("fra1"));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("site".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("site".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let state = new_state_store();
    let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
    let chain = format!("{err:#}");
    assert!(
        chain.contains("2 backend objects match the site key"),
        "{chain}"
    );
    assert!(chain.contains("backend ids 7, 9"), "{chain}");
    assert!(chain.contains("cannot pick one"), "{chain}");
}

#[tokio::test]
async fn test_apply_create_conflict_recovers_through_results_path() {
    // recovery must extract the list identically to observation, including the
    // `results_path`-wrapped shape: device wraps its list in "results" (unlike
    // the bare-array site above), so this drives the shared extraction's other
    // branch on the 409-recovery path.
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/devices");
        then.status(409);
    });
    let lookup = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 5, "name": "leaf01", "site": 1}]}));
    });

    // device carries a required site ref; seed it so the create body resolves.
    let mut state = new_state_store();
    let site_uid = Uid::new_v4();
    state.set_backend_id(
        TypeName::new("site".to_string()),
        site_uid,
        BackendId::Int(1),
    );

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("leaf01"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("leaf01"));
    attrs.insert("site".to_string(), serde_json::json!(site_uid.to_string()));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("device".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("device".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    create.assert();
    lookup.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(5)));
}

#[tokio::test]
async fn test_apply_delete_tolerates_not_found() {
    // deletes are re-issued on every run (they are not journaled), so deleting an
    // already-gone object (404) must be a no-op rather than an error.
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(DELETE).path("/api/devices/42");
        then.status(404);
    });

    let config = test_config(&server.base_url());
    let adapter = GenericAdapter::new(config).unwrap();
    let schema = test_schema();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("to-delete"));

    let ops = vec![Op::Delete {
        uid,
        type_name: TypeName::new("device".to_string()),
        key: Key::from(key),
        backend_id: Some(BackendId::Int(42)),
        refs: Default::default(),
    }];

    let state = new_state_store();
    let report = adapter.write(&schema, &ops, &state).await.unwrap();
    mock.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, None);
}

#[tokio::test]
async fn test_preview_schema_reports_nothing_to_provision() {
    // the generic adapter never provisions schema, so preview_schema must
    // honestly report Some(empty) ("nothing to provision"), not None ("cannot
    // preview") -- the latter the cli surfaces as "preview unavailable for this
    // backend". this mirrors its no-op ensure_schema.
    let adapter = GenericAdapter::new(test_config("http://localhost")).unwrap();
    let schema = test_schema();

    let preview = adapter.preview_schema(&schema).await.unwrap();
    let report = preview.expect("generic previews nothing-to-provision, never None");
    assert!(report.is_empty());

    // and it matches what ensure_schema actually does (a no-op empty report).
    assert!(adapter.ensure_schema(&schema).await.unwrap().is_empty());
}

#[test]
fn config_rejects_an_unknown_key() {
    // a typo'd `headers` used to default to empty, so every request went out
    // unauthenticated and the backend's 401 read as a credentials problem.
    let err = serde_json::from_str::<GenericConfig>(
        r#"{"base_url": "http://localhost", "header": {"Authorization": "Token t"}, "types": {}}"#,
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("header"), "{err}");
}

#[test]
fn endpoint_config_rejects_an_unknown_key() {
    for typo in [
        "results_pathh",
        "next_pathh",
        "delete_strategyy",
        "id_pathh",
        "update_methd",
    ] {
        let err = serde_json::from_str::<EndpointConfig>(&format!(
            r#"{{"path": "/api/sites", "{typo}": "results"}}"#
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains(typo), "{err}");
    }
}

#[test]
fn config_still_accepts_every_documented_key() {
    let config: GenericConfig = serde_json::from_str(
        r#"{
            "base_url": "http://localhost",
            "headers": {"Authorization": "Token t"},
            "types": {
                "site": {
                    "path": "/api/sites",
                    "results_path": "results",
                    "next_path": "next",
                    "id_path": "pk",
                    "delete_strategy": "standard",
                    "update_method": "PUT"
                }
            }
        }"#,
    )
    .unwrap();
    let site = &config.types["site"];
    assert_eq!(site.results_path.as_deref(), Some("results"));
    assert_eq!(site.next_path.as_deref(), Some("next"));
    assert_eq!(site.id_path, "pk");
    assert_eq!(site.update_method, "PUT");
}

// pagination: `next_path` set makes the shared list walk every page. without it
// the adapter observed only page one, so plan reported every later-page object
// as a create and apply duplicated it.

fn paged_config(base_url: &str, next_path: &str) -> GenericConfig {
    let mut config = test_config(base_url);
    config
        .types
        .get_mut("device")
        .expect("device endpoint")
        .next_path = Some(next_path.to_string());
    config
}

fn observed_names(state: &ObservedState) -> Vec<String> {
    let mut names: Vec<String> = state
        .objects()
        .filter_map(|object| object.attrs.get("name")?.as_str().map(str::to_string))
        .collect();
    names.sort();
    names
}

async fn read_devices(config: GenericConfig) -> Result<ObservedState> {
    let adapter = GenericAdapter::new(config)?;
    adapter
        .read(
            &test_schema(),
            &[TypeName::new("device".to_string())],
            &new_state_store(),
        )
        .await
}

#[tokio::test]
async fn test_observe_follows_an_absolute_next_across_two_pages() {
    let server = MockServer::start();
    let first = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": format!("{}/api/devices?page=2", server.base_url()),
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });
    let second = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": serde_json::Value::Null,
                "results": [{"id": 2, "name": "leaf02"}]
            }));
    });

    let state = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap();

    first.assert();
    second.assert();
    assert_eq!(observed_names(&state), vec!["leaf01", "leaf02"]);
}

#[tokio::test]
async fn test_observe_walks_three_pages() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices?page=2",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices?page=3",
                "results": [{"id": 2, "name": "leaf02"}]
            }));
    });
    let last = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "3");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 3, "name": "leaf03"}]}));
    });

    let state = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap();

    last.assert();
    assert_eq!(observed_names(&state), vec!["leaf01", "leaf02", "leaf03"]);
}

#[tokio::test]
async fn test_observe_follows_a_query_only_relative_next() {
    // a bare `?page=2` resolves against the page that returned it, not against
    // `base_url`, which would drop the endpoint path.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "?page=2",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });
    let second = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"next": null, "results": [{"id": 2, "name": "leaf02"}]}));
    });

    let state = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap();

    second.assert();
    assert_eq!(observed_names(&state), vec!["leaf01", "leaf02"]);
}

#[tokio::test]
async fn test_observe_reads_next_through_a_dotted_path() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "links": {"next": "/api/devices?page=2"},
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 2, "name": "leaf02"}]}));
    });

    let state = read_devices(paged_config(&server.base_url(), "links.next"))
        .await
        .unwrap();

    assert_eq!(observed_names(&state), vec!["leaf01", "leaf02"]);
}

#[tokio::test]
async fn test_observe_stops_on_null_absent_and_empty_next() {
    // all three spellings of "no more pages" end the walk after one request.
    for last_page in [
        serde_json::json!({"next": null, "results": [{"id": 1, "name": "leaf01"}]}),
        serde_json::json!({"results": [{"id": 1, "name": "leaf01"}]}),
        serde_json::json!({"next": "", "results": [{"id": 1, "name": "leaf01"}]}),
    ] {
        let server = MockServer::start();
        let mock = server.mock(|when, then| {
            when.method(GET).path("/api/devices");
            then.status(200)
                .header("content-type", "application/json")
                .json_body(last_page.clone());
        });

        let state = read_devices(paged_config(&server.base_url(), "next"))
            .await
            .unwrap();

        assert_eq!(mock.calls(), 1, "{last_page}");
        assert_eq!(observed_names(&state), vec!["leaf01"], "{last_page}");
    }
}

#[tokio::test]
async fn test_observe_errors_on_a_next_that_is_neither_string_nor_null() {
    // stopping silently on a shape we did not expect is the failure this closes.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": {"href": "/api/devices?page=2"},
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let err = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("expected string or null at next_path next"),
        "{err}"
    );
    assert!(err.contains("got object"), "{err}");
}

#[tokio::test]
async fn test_observe_refuses_an_off_host_next() {
    // the client attaches the operator's auth headers to every request, so a
    // next url on another origin would send that token to a third party.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "http://attacker.example/api/devices?page=2",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let err = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("leaves the configured origin"), "{err}");
    assert!(err.contains("attacker.example"), "{err}");
    assert!(err.contains(&server.base_url()), "{err}");
}

#[tokio::test]
async fn test_observe_refuses_a_self_referential_next() {
    // an api echoing its own url as `next` would otherwise spin forever.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let err = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("pagination loop for device"), "{err}");
}

#[tokio::test]
async fn test_observe_keeps_paging_past_an_empty_page() {
    // an empty page that still advertises a next is legal; the objects are on
    // the page after it.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"next": "/api/devices?page=2", "results": []}));
    });
    let second = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 1, "name": "leaf01"}]}));
    });

    let state = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap();

    second.assert();
    assert_eq!(observed_names(&state), vec!["leaf01"]);
}

#[tokio::test]
async fn test_observe_names_the_page_whose_results_path_is_missing() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"next": "/api/devices?page=2", "results": []}));
    });
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"items": []}));
    });

    let err = read_devices(paged_config(&server.base_url(), "next"))
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains("path segment not found: results"), "{err}");
    assert!(err.contains("page=2"), "{err}");
}

#[tokio::test]
async fn test_observe_without_next_path_issues_exactly_one_request() {
    // the backward-compatibility pin: an unset `next_path` must not start paging,
    // whatever the response happens to carry.
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices?page=2",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let state = read_devices(test_config(&server.base_url())).await.unwrap();

    assert_eq!(mock.calls(), 1);
    assert_eq!(observed_names(&state), vec!["leaf01"]);
}

#[tokio::test]
async fn test_apply_create_conflict_recovers_across_a_page_boundary() {
    // 409-recovery re-lists through the same shared walk, so an object that lives
    // on page two must still be found; before pagination it was reported as a
    // hard conflict.
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST).path("/api/devices");
        then.status(409);
    });
    server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param_missing("page");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices?page=2",
                "results": [{"id": 4, "name": "leaf01", "site": 1}]
            }));
    });
    let second = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices")
            .query_param("page", "2");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": null,
                "results": [{"id": 9, "name": "leaf02", "site": 1}]
            }));
    });

    let mut state = new_state_store();
    let site_uid = Uid::new_v4();
    state.set_backend_id(
        TypeName::new("site".to_string()),
        site_uid,
        BackendId::Int(1),
    );

    let adapter = GenericAdapter::new(paged_config(&server.base_url(), "next")).unwrap();

    let uid = Uid::new_v4();
    let mut key = BTreeMap::new();
    key.insert("name".to_string(), serde_json::json!("leaf02"));
    let mut attrs = BTreeMap::new();
    attrs.insert("name".to_string(), serde_json::json!("leaf02"));
    attrs.insert("site".to_string(), serde_json::json!(site_uid.to_string()));

    let ops = vec![Op::Create {
        uid,
        type_name: TypeName::new("device".to_string()),
        desired: alembic_core::Object {
            uid,
            type_name: TypeName::new("device".to_string()),
            key: Key::from(key),
            attrs: attrs.into(),
            source: None,
        },
    }];

    let report = adapter.write(&test_schema(), &ops, &state).await.unwrap();

    create.assert();
    second.assert();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(9)));
}

// a mistyped `next_path` value: an absent final key ends the chain, since apis
// omit it on the last page, but a missing segment above it means the path does
// not describe this response, which is what `results_path` already reports.

#[tokio::test]
async fn test_observe_errors_on_a_missing_intermediate_next_path_segment() {
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "next": "/api/devices?page=2",
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let err = read_devices(paged_config(&server.base_url(), "links.next"))
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("path segment not found: links at next_path links.next"),
        "{err}"
    );
    assert!(err.contains("for device at"), "{err}");
}

#[tokio::test]
async fn test_observe_treats_an_absent_final_next_key_as_the_last_page() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({
                "links": {"previous": null},
                "results": [{"id": 1, "name": "leaf01"}]
            }));
    });

    let state = read_devices(paged_config(&server.base_url(), "links.next"))
        .await
        .unwrap();

    assert_eq!(mock.calls(), 1);
    assert_eq!(observed_names(&state), vec!["leaf01"]);
}

#[test]
fn test_a_next_path_without_segments_is_rejected_at_construction() {
    // every segment is skipped, so the walk would land on the response root and
    // blame the payload for a config error on every read.
    for next_path in ["", ".", ".."] {
        let err = match GenericAdapter::new(paged_config("http://example.com", next_path)) {
            Ok(_) => panic!("{next_path:?} was accepted"),
            Err(err) => err.to_string(),
        };

        assert!(err.contains("invalid next_path"), "{next_path:?}: {err}");
        assert!(err.contains("for type device"), "{next_path:?}: {err}");
    }
}

// redirects: `headers` rides on every request the client makes and reqwest
// strips only its own sensitive names across hosts, so a token under any other
// name leaves the origin with no `next` involved.

fn keyed_config(base_url: &str) -> GenericConfig {
    let mut config = test_config(base_url);
    config
        .headers
        .insert("x-api-key".to_string(), "generic_secret".to_string());
    config
}

#[tokio::test]
async fn test_a_cross_host_redirect_is_refused_before_the_token_leaves() {
    let other = MockServer::start();
    let leaked = other.mock(|when, then| {
        when.method(GET).header("x-api-key", "generic_secret");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": []}));
    });
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(302)
            .header("location", format!("{}/api/devices", other.base_url()));
    });

    let result = read_devices(keyed_config(&server.base_url())).await;

    assert_eq!(leaked.calls(), 0, "the token reached the redirect target");
    let err = format!("{:#}", result.unwrap_err());
    assert!(err.contains("leaves the origin"), "{err}");
    assert!(err.contains(&other.base_url()), "{err}");
    assert!(err.contains(&server.base_url()), "{err}");
}

#[tokio::test]
async fn test_a_same_origin_redirect_is_followed() {
    // a trailing-slash 301 is what django's APPEND_SLASH answers, so refusing
    // every redirect would break an ordinary drf endpoint.
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/api/devices");
        then.status(301).header("location", "/api/devices/");
    });
    let target = server.mock(|when, then| {
        when.method(GET)
            .path("/api/devices/")
            .header("x-api-key", "generic_secret");
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"results": [{"id": 1, "name": "leaf01"}]}));
    });

    let state = read_devices(keyed_config(&server.base_url()))
        .await
        .unwrap();

    assert_eq!(target.calls(), 1);
    assert_eq!(observed_names(&state), vec!["leaf01"]);
}

#[tokio::test]
async fn a_ref_to_a_retyped_object_writes_the_id_of_its_live_type() {
    // the site was a `zone` before a retype that has not deleted the old row, so
    // state still binds its uid under both types; the device's `site` field
    // targets `site`, so the write carries that binding's id, not the zone's.
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(PATCH)
            .path("/api/devices/42")
            .json_body(serde_json::json!({"name": "leaf01", "site": 1}));
        then.status(200)
            .header("content-type", "application/json")
            .json_body(serde_json::json!({"id": 42, "name": "leaf01"}));
    });

    let mut state = new_state_store();
    let uid = Uid::new_v4();
    state.set_backend_id(TypeName::new("device".to_string()), uid, BackendId::Int(42));
    let site_uid = Uid::new_v4();
    state.set_backend_id(
        TypeName::new("site".to_string()),
        site_uid,
        BackendId::Int(1),
    );
    state.set_backend_id(
        TypeName::new("zone".to_string()),
        site_uid,
        BackendId::Int(9),
    );

    let adapter = GenericAdapter::new(test_config(&server.base_url())).unwrap();
    let desired = alembic_core::Object {
        uid,
        type_name: TypeName::new("device".to_string()),
        key: Key::from(BTreeMap::from([(
            "name".to_string(),
            serde_json::json!("leaf01"),
        )])),
        attrs: BTreeMap::from([
            ("name".to_string(), serde_json::json!("leaf01")),
            ("site".to_string(), serde_json::json!(site_uid.to_string())),
        ])
        .into(),
        source: None,
    };
    let ops = vec![Op::Update {
        uid,
        type_name: TypeName::new("device".to_string()),
        desired,
        backend_id: Some(BackendId::Int(42)),
        changes: vec![],
    }];

    adapter.write(&test_schema(), &ops, &state).await.unwrap();
    mock.assert();
}
