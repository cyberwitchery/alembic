//! netbox adapter implementation.

mod client;
mod mapping;
mod ops;
mod registry;

use anyhow::Result;

#[cfg(test)]
use alembic_engine::StateStore;
#[cfg(test)]
use alembic_engine::{Emitter, Observer};
use client::NetBoxClient;

/// netbox adapter that maps ir objects to netbox api calls.
pub struct NetBoxAdapter {
    client: NetBoxClient,
}

impl NetBoxAdapter {
    /// create a new adapter with url, token, and state store.
    pub fn new(url: &str, token: &str) -> Result<Self> {
        let client = NetBoxClient::new(url, token)?;
        Ok(Self { client })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::{BackendId, FieldChange, Op, StateData};
    use alembic_core::{key_string, uid_v5, JsonMap, Key, TypeName, Uid};
    use httpmock::Method::{GET, PATCH, POST};
    use httpmock::{Mock, MockServer};
    use serde_json::json;
    use tempfile::tempdir;
    use uuid::Uuid;

    fn uid(value: u128) -> Uid {
        Uuid::from_u128(value)
    }

    fn attrs_map(value: serde_json::Value) -> JsonMap {
        let serde_json::Value::Object(map) = value else {
            panic!("attrs must be a json object");
        };
        map.into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
            .into()
    }

    fn key(field: &str, value: serde_json::Value) -> Key {
        let mut map = std::collections::BTreeMap::new();
        map.insert(field.to_string(), value);
        Key::from(map)
    }

    fn obj(uid: Uid, type_name: &str, key: Key, attrs: serde_json::Value) -> alembic_core::Object {
        alembic_core::Object::new(uid, TypeName::new(type_name), key, attrs_map(attrs)).unwrap()
    }

    fn page(results: serde_json::Value) -> serde_json::Value {
        json!({
            "count": results.as_array().map(|a| a.len()).unwrap_or(0),
            "next": null,
            "previous": null,
            "results": results
        })
    }

    fn state_with_mappings(path: &std::path::Path) -> StateStore {
        let mut store = StateStore::load(path).unwrap();
        store.set_backend_id(TypeName::new("dcim.site"), uid(1), BackendId::Int(1));
        store
    }

    /// a listing that only answers when netbox is asked for specific primary
    /// keys, so a full listing does not satisfy it. the ids go in repeated `id`
    /// params, which is what netbox 4.x actually filters on; it drops an
    /// unrecognized filter rather than refusing it, so a wrong spelling reads as
    /// no filter and returns the whole table.
    fn mock_list_by_ids<'a>(
        server: &'a MockServer,
        path: &'a str,
        ids: &'a [&'a str],
        payload: serde_json::Value,
    ) -> Mock<'a> {
        let ids: Vec<String> = ids.iter().map(|id| (*id).to_string()).collect();
        server.mock(move |when, then| {
            let mut when = when
                .method(GET)
                .path(path)
                .query_param("limit", "200")
                .query_param("offset", "0");
            for id in &ids {
                when = when.query_param("id", id.clone());
            }
            then.status(200).json_body(page(payload));
        })
    }

    #[tokio::test]
    async fn a_bound_read_asks_netbox_only_for_the_ids_state_holds() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = state_with_mappings(&dir.path().join("state.json"));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let sites = mock_list_by_ids(
            &server,
            "/api/dcim/sites/",
            &["1"],
            json!([{ "id": 1, "name": "FRA1", "slug": "fra1" }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::new(),
                },
            )]),
        };

        let observed = adapter
            .read_bound(&schema, &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        sites.assert();
        assert_eq!(observed.len(), 1);
    }

    /// a type with no state bindings is not fetched at all.
    #[tokio::test]
    async fn a_bound_read_skips_a_type_with_no_state_bindings() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        // any method: without a ref to check, its OPTIONS is not read either.
        let sites = server.mock(|when, then| {
            when.path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": 1, "name": "FRA1", "slug": "fra1" }
            ])));
        });
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::new(),
                },
            )]),
        };

        let observed = adapter
            .read_bound(&schema, &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        sites.assert_calls(0);
        assert_eq!(observed.len(), 0);
    }

    fn mock_native_fields_from_options(server: &MockServer, path: &str, fields: &[&str]) {
        let post: serde_json::Map<String, serde_json::Value> = fields
            .iter()
            .map(|field| ((*field).to_string(), json!({})))
            .collect();
        let _options = server.mock(|when, then| {
            when.method(httpmock::Method::OPTIONS).path(path);
            then.status(200)
                .json_body(json!({ "actions": { "POST": post } }));
        });
        let _sample = server.mock(|when, then| {
            when.method(GET).path(path).query_param("limit", "1");
            then.status(200).json_body(page(json!([])));
        });
    }

    fn mock_list<'a>(
        server: &'a MockServer,
        path: &'a str,
        payload: serde_json::Value,
    ) -> Mock<'a> {
        server.mock(|when, then| {
            when.method(GET)
                .path(path)
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(payload));
        })
    }

    #[tokio::test]
    async fn observe_maps_nested_refs_to_uids() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = state_with_mappings(&dir.path().join("state.json"));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "device",
                    "rest_api_endpoint": "/api/dcim/devices/",
                    "features": ["custom-fields", "tags"]
                },
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _devices = mock_list(
            &server,
            "/api/dcim/devices/",
            json!([
                {
                    "id": 2,
                    "name": "leaf01",
                    "site": {
                        "id": 1,
                        "url": "https://netbox.example.com/api/dcim/sites/1/",
                        "name": "FRA1",
                        "slug": "fra1"
                    }
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _tags = server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/tags/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200)
                .json_body(page(json!([{"id": 1, "name": "fabric", "slug": "fabric"}])));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.device".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::new(),
                    },
                ),
                (
                    "dcim.site".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::new(),
                    },
                ),
            ]),
        };
        let observed = adapter
            .read(&schema, &[TypeName::new("dcim.device")], &state)
            .await
            .unwrap();

        let device = observed
            .unique_by_key(
                &TypeName::new("dcim.device"),
                &key_string(&key("name", json!("leaf01"))),
            )
            .unwrap()
            .unwrap();
        let site_uid = uid(1).to_string();
        assert_eq!(
            device.attrs.get("name").and_then(|v| v.as_str()),
            Some("leaf01")
        );
        assert_eq!(
            device.attrs.get("site").and_then(|v| v.as_str()),
            Some(site_uid.as_str())
        );
    }

    /// the schema the import tests share: a device keyed on `name` referencing a
    /// site, and a site keyed on `site_key`.
    fn import_schema(site_key: &str) -> alembic_core::Schema {
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.device".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            string_field(true),
                        )]),
                        fields: std::collections::BTreeMap::from([
                            ("name".to_string(), string_field(true)),
                            (
                                "site".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::Ref {
                                        target: "dcim.site".to_string(),
                                    },
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                        ]),
                    },
                ),
                (
                    "dcim.site".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            site_key.to_string(),
                            string_field(true),
                        )]),
                        fields: std::collections::BTreeMap::from([
                            ("name".to_string(), string_field(true)),
                            // the key field's `fields:` twin must carry the same schema.
                            ("slug".to_string(), string_field(site_key == "slug")),
                        ]),
                    },
                ),
            ]),
        }
    }

    /// one site (id 1) and one device (id 2) whose nested `site` is `site_brief`.
    fn mock_import_backend<'a>(
        server: &'a MockServer,
        site_brief: serde_json::Value,
    ) -> Vec<Mock<'a>> {
        vec![
            mock_list(
                server,
                "/api/core/object-types/",
                json!([
                    {
                        "app_label": "dcim",
                        "model": "device",
                        "rest_api_endpoint": "/api/dcim/devices/",
                        "features": ["custom-fields", "tags"]
                    },
                    {
                        "app_label": "dcim",
                        "model": "site",
                        "rest_api_endpoint": "/api/dcim/sites/",
                        "features": ["custom-fields", "tags"]
                    }
                ]),
            ),
            mock_list(
                server,
                "/api/dcim/devices/",
                json!([{ "id": 2, "name": "leaf01", "site": site_brief }]),
            ),
            mock_list(
                server,
                "/api/dcim/sites/",
                json!([{ "id": 1, "name": "FRA1", "slug": "fra1" }]),
            ),
            server.mock(|when, then| {
                when.method(GET).path("/api/extras/custom-fields/");
                then.status(200).json_body(page(json!([])));
            }),
            server.mock(|when, then| {
                when.method(GET)
                    .path("/api/extras/tags/")
                    .query_param("limit", "200")
                    .query_param("offset", "0");
                then.status(200).json_body(page(json!([])));
            }),
        ]
    }

    /// import through the adapter and assert the device's `site` is the site's
    /// canonical uid, the same one the imported site object carries.
    async fn assert_import_resolves_site(
        adapter: &NetBoxAdapter,
        schema: &alembic_core::Schema,
        site_key: Key,
    ) {
        let stateless = alembic_engine::StateStore::new(None, StateData::default());
        let report = alembic_engine::import_inventory(adapter, schema, &[], &stateless)
            .await
            .unwrap();

        let validation = alembic_core::validate_inventory(&report.inventory);
        assert!(
            validation.errors.is_empty(),
            "imported inventory must validate: {:?}",
            validation.errors
        );

        let device = report
            .inventory
            .objects
            .iter()
            .find(|object| object.type_name.as_str() == "dcim.device")
            .unwrap();
        let canonical_site = alembic_core::uid_v5("dcim.site", &key_string(&site_key)).to_string();
        assert_eq!(
            device.attrs.get("site").and_then(|v| v.as_str()),
            Some(canonical_site.as_str())
        );
    }

    #[tokio::test]
    async fn import_resolves_a_ref_whose_brief_omits_a_key_field() {
        // `resolve_nested_ref_uid` needs the target's whole declared key for its
        // canonical fallback, so a brief missing one field leaves the ref a bare
        // backend id once state is out of the picture. the index bootstrapped
        // from the observation resolves it anyway.
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _mocks = mock_import_backend(
            &server,
            json!({
                "id": 1,
                "url": "https://netbox.example.com/api/dcim/sites/1/",
                "name": "FRA1"
            }),
        );

        assert_import_resolves_site(&adapter, &import_schema("slug"), key("slug", json!("fra1")))
            .await;
    }

    #[tokio::test]
    async fn plan_refuses_a_ref_brief_that_reads_back_as_a_backend_id() {
        // site 7 is neither in state nor observed, and its brief omits the `slug`
        // key, so the read leaves `site` as netbox's integer id.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _mocks = mock_import_backend(
            &server,
            json!({
                "id": 7,
                "url": "https://netbox.example.com/api/dcim/sites/7/",
                "display": "AMS1",
                "name": "AMS1"
            }),
        );
        let inventory = alembic_core::Inventory {
            schema: import_schema("slug"),
            scope: None,
            objects: Vec::new(),
        };

        let err = alembic_engine::build_plan(&adapter, &inventory, &mut state, true, false)
            .await
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("reported 1 reference(s) as backend ids"),
            "{err}"
        );
        assert!(err.contains("dcim.device.site -> dcim.site 7"), "{err}");
    }

    #[tokio::test]
    async fn apply_orders_creates_by_dependency() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                },
                {
                    "app_label": "dcim",
                    "model": "device",
                    "rest_api_endpoint": "/api/dcim/devices/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _site_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/sites/")
                .json_body(json!({ "name": "FRA1", "slug": "fra1" }));
            then.status(201)
                .json_body(json!({ "id": 1, "name": "FRA1", "slug": "fra1" }));
        });
        let _device_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/devices/")
                .json_body(json!({ "name": "leaf01", "site": 1 }));
            then.status(201)
                .json_body(json!({ "id": 2, "name": "leaf01" }));
        });

        let ops = vec![
            Op::Create {
                uid: uid(2),
                type_name: TypeName::new("dcim.device"),
                desired: obj(
                    uid(2),
                    "dcim.device",
                    key("name", json!("leaf01")),
                    json!({
                        "name": "leaf01",
                        "site": uid(1).to_string()
                    }),
                ),
            },
            Op::Create {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                desired: obj(
                    uid(1),
                    "dcim.site",
                    key("name", json!("fra1")),
                    json!({ "name": "FRA1", "slug": "fra1" }),
                ),
            },
        ];

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.device".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::from([
                            (
                                "name".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::String,
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                            (
                                "site".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::Ref {
                                        target: "dcim.site".to_string(),
                                    },
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                        ]),
                    },
                ),
                (
                    "dcim.site".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::from([
                            (
                                "name".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::String,
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                            (
                                "slug".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::String,
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                        ]),
                    },
                ),
            ]),
        };
        let report = adapter.write(&schema, &ops, &state).await.unwrap();
        assert_eq!(report.applied.len(), 2);
    }

    /// a dcim.site schema keyed on `name` with `name` + `slug` fields.
    fn site_name_schema() -> alembic_core::Schema {
        let field = |required: bool| alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([("name".to_string(), field(true))]),
                    fields: std::collections::BTreeMap::from([
                        ("name".to_string(), field(true)),
                        ("slug".to_string(), field(true)),
                    ]),
                },
            )]),
        }
    }

    #[tokio::test]
    async fn create_conflict_surfaces_lookup_failure() {
        // a create conflict whose recovery lookup itself fails (here the list
        // returns 500) must surface both: the lookup failure is the real blocker,
        // and the conflict is why there was a lookup.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _site_create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _site_lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(500).body("boom");
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: obj(
                uid(1),
                "dcim.site",
                key("name", json!("FRA1")),
                json!({ "name": "FRA1", "slug": "fra1" }),
            ),
        }];

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([
                        (
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        ),
                        (
                            "slug".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        ),
                    ]),
                },
            )]),
        };

        let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
        let chain = format!("{err:#}");
        assert!(
            chain.contains("500"),
            "expected the lookup (list) failure to surface, got: {chain}"
        );
        assert!(
            chain.contains("already exists"),
            "the lookup failure must not mask the conflict, got: {chain}"
        );
        assert!(
            !chain.contains("did not say"),
            "the create was refused, so nothing was made, got: {chain}"
        );
    }

    /// a site create that conflicts (409) with a same-key site, written with key
    /// adoption on.
    async fn write_site_create_conflict() -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _site_create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _site_lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": 7, "name": "FRA1", "slug": "fra1" }
            ])));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: obj(
                uid(1),
                "dcim.site",
                key("name", json!("FRA1")),
                json!({ "name": "FRA1", "slug": "fra1" }),
            ),
        }];
        let schema = site_name_schema();

        state.set_adopt_by_key(true);
        adapter.write(&schema, &ops, &state).await
    }

    #[tokio::test]
    async fn create_conflict_adopts_the_existing_object() {
        let report = write_site_create_conflict().await.unwrap();
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.applied[0].backend_id, Some(BackendId::Int(7)));
        assert!(report.applied[0].adopted);
    }

    #[tokio::test]
    async fn create_conflict_with_two_key_matches_is_refused() {
        // a conflict-recovery lookup finding two backend objects under the key
        // must refuse, never adopt one of them: alembic cannot tell which twin
        // the conflict was about.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _site_create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _site_lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": 7, "name": "FRA1", "slug": "fra1" },
                { "id": 9, "name": "FRA1", "slug": "fra1-b" }
            ])));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: obj(
                uid(1),
                "dcim.site",
                key("name", json!("FRA1")),
                json!({ "name": "FRA1", "slug": "fra1" }),
            ),
        }];
        let schema = site_name_schema();

        let err = adapter.write(&schema, &ops, &state).await.unwrap_err();
        let chain = format!("{err:#}");
        assert!(
            chain.contains("2 dcim.site objects share the key"),
            "{chain}"
        );
        assert!(chain.contains("backend ids 7, 9"), "{chain}");
        assert!(chain.contains("already exists"), "{chain}");
    }

    /// nobody looks for a site to adopt then, so the sites are not listed.
    #[tokio::test]
    async fn a_refused_create_of_a_no_adopt_plan_fails_without_a_listing() {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_adopt_by_key(false);
        mock_site_type(&server);
        server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(400)
                .json_body(json!({ "name": ["site with this name already exists."] }));
        });
        let listed = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200)
                .json_body(page(json!([{ "id": 11, "name": "s1", "slug": "s1" }])));
        });

        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let result = adapter
            .write(&site_name_schema(), &[site_create(1)], &state)
            .await;

        assert_eq!(
            format!("{:#}", result.unwrap_err()),
            "create dcim.site {\"name\":\"s1\"} was refused; the plan was made with --no-adopt, so \
             apply did not look for an object to adopt: NetBox API error (status 400): name: site \
             with this name already exists."
        );
        listed.assert_calls(0);
    }

    /// device `n`, with the code `c`, on site `site`.
    fn device_create(n: u128, site: u128, name: &str, key: &[&str]) -> Op {
        device_create_on(n, uid(site), name, key)
    }

    fn device_create_on(n: u128, site: Uid, name: &str, key: &[&str]) -> Op {
        let attrs = json!({ "site": site.to_string(), "name": name, "code": "c" });
        let of_key = key.iter().map(|field| (*field, attrs[*field].clone()));
        let key = serde_json::from_value(of_key.collect()).unwrap();
        Op::Create {
            uid: uid(n),
            type_name: TypeName::new("dcim.device"),
            desired: obj(uid(n), "dcim.device", key, attrs),
        }
    }

    /// a device on netbox: its id, site, name and the custom field `code`.
    type Listed<'a> = (u64, u64, &'a str, &'a str);

    /// applies `ops` to a netbox that refuses every create for its asset tag. it has the sites 7
    /// and 8, of which state knows 7, and the devices in `there`. it lists them all whatever it is asked for, as it does for a filter
    /// it does not know. returns the backend ids of the applied ops and how often the devices
    /// were listed.
    async fn write_refused(
        server: &MockServer,
        key: &[&str],
        ops: &[Op],
        there: &[Listed<'_>],
    ) -> (anyhow::Result<Vec<Option<BackendId>>>, usize) {
        write_refused_on(server, (uid(7), ["s7", "s8"]), key, ops, there).await
    }

    /// the same, with the uid that state binds to site 7, and the names of the sites 7 and 8.
    async fn write_refused_on(
        server: &MockServer,
        (bound, names): (Uid, [&str; 2]),
        key: &[&str],
        ops: &[Op],
        there: &[Listed<'_>],
    ) -> (anyhow::Result<Vec<Option<BackendId>>>, usize) {
        let object_type = |model: &str| {
            json!({
                "app_label": "dcim",
                "model": model,
                "rest_api_endpoint": format!("/api/dcim/{model}s/"),
                "features": ["custom-fields"]
            })
        };
        let object_types = json!([object_type("site"), object_type("device")]);
        mock_list(server, "/api/core/object-types/", object_types);
        let code = json!([{
            "id": 1,
            "name": "code",
            "object_types": ["dcim.device"],
            "type": { "value": "text" }
        }]);
        mock_list(server, "/api/extras/custom-fields/", code);
        server.mock(|when, then| {
            when.method(POST);
            then.status(400)
                .json_body(json!({ "asset_tag": ["this asset tag already exists."] }));
        });
        let list = |path: &str, objects| {
            server.mock(|when, then| {
                when.method(GET).path(path);
                then.status(200).json_body(page(objects));
            })
        };
        let site = |id: u64| json!({ "id": id, "url": format!("/api/dcim/sites/{id}/"), "name": names[id as usize - 7] });
        list("/api/dcim/sites/", json!([site(7), site(8)]));
        let devices = there
            .iter()
            .map(|(id, on, name, code)| {
                json!({ "id": id, "site": site(*on), "name": name, "custom_fields": { "code": code } })
            })
            .collect();
        let listed = list("/api/dcim/devices/", devices);

        let text = json!({ "type": "string" });
        let of_device = json!({
            "site": { "type": "ref", "target": "dcim.site" },
            "name": text,
            "code": text
        });
        let of_key = key.iter().map(|field| (*field, of_device[*field].clone()));
        let schema = json!({ "types": {
            "dcim.site": { "key": { "name": text }, "fields": { "name": text } },
            "dcim.device": {
                "key": of_key.collect::<serde_json::Value>(),
                "fields": of_device
            },
        }});
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), bound, BackendId::Int(7));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let schema = serde_json::from_value(schema).unwrap();
        let result = adapter.write(&schema, ops, &state).await;
        let ids = |report: alembic_adapter_sdk::ApplyReport| {
            let applied = report.applied.into_iter();
            applied.map(|op| op.backend_id).collect()
        };
        (result.map(ids), listed.calls())
    }

    /// somebody else's device, which netbox's own filters take for the declared one: some match
    /// a part of a text, `site` takes a slug and no id, and a custom field is no filter.
    #[tokio::test]
    async fn a_refused_create_adopts_the_object_with_its_key_and_no_other() {
        let cases: [(&[&str], Listed); 3] = [
            (&["name"], (1, 7, "d1-old", "c")),
            (&["site", "name"], (1, 8, "d1", "c")),
            (&["code"], (1, 7, "d1", "c-old")),
        ];
        for (key, other) in cases {
            let create = [device_create(1, 7, "d1", key)];
            let server = MockServer::start();
            let (result, _) = write_refused(&server, key, &create, &[other]).await;
            assert_eq!(
                result.unwrap_err().to_string(),
                "NetBox API error (status 400): asset_tag: this asset tag already exists.",
                "{key:?}"
            );
            let server = MockServer::start();
            let there = [other, (2, 7, "d1", "c")];
            let (result, _) = write_refused(&server, key, &create, &there).await;
            assert_eq!(result.unwrap(), [Some(BackendId::Int(2))], "{key:?}");
        }
    }

    /// netbox's names are not unique for every type. the uid of the declared site is the one its
    /// name derives, as `import` writes it.
    #[tokio::test]
    async fn a_refused_create_adopts_no_device_of_another_site_with_the_same_name() {
        let site = uid_v5("dcim.site", &key_string(&key("name", json!("s7"))));
        let keyed_on = &["site", "name"];
        let sites = (site, ["s7", "s7"]);
        for (there, adopted) in [
            (vec![(1, 8, "d1", "c")], None),
            (vec![(1, 8, "d1", "c"), (2, 7, "d1", "c")], Some(2)),
        ] {
            let ops = [device_create_on(1, site, "d1", keyed_on)];
            let server = MockServer::start();
            let (result, _) = write_refused_on(&server, sites, keyed_on, &ops, &there).await;
            let ids = result.ok().map(|ids| ids[0].clone());
            assert_eq!(ids, adopted.map(|id| Some(BackendId::Int(id))), "{there:?}");
        }
    }

    /// and so do a hundred updates that name no backend id.
    #[tokio::test]
    async fn a_hundred_refused_creates_cost_one_listing() {
        let key = &["site", "name"];
        let names: Vec<String> = (1..=100).map(|n| format!("d{n}")).collect();
        let there: Vec<Listed> = (1..)
            .zip(&names)
            .map(|(n, name)| (n, 7, &**name, "c"))
            .collect();
        let creates = there
            .iter()
            .map(|(n, _, name, _)| device_create((*n).into(), 7, name, key));
        let creates: Vec<Op> = creates.collect();
        let updates = creates
            .iter()
            .map(|op| as_update(op.clone(), None))
            .collect();
        for ops in [creates, updates] {
            let server = MockServer::start();
            server.mock(|when, then| {
                when.method(PATCH);
                then.status(200).json_body(json!({}));
            });
            let (result, listings) = write_refused(&server, key, &ops, &there).await;
            assert_eq!(result.unwrap().len(), 100);
            assert_eq!(listings, 1);
        }
    }

    /// site 8 is only bound after the devices were listed for the first one.
    #[tokio::test]
    async fn a_refused_create_finds_its_object_on_a_parent_adopted_since() {
        let key = &["site", "name"];
        let ops = [
            device_create(1, 7, "d1", key),
            create_of_s8(uid(8)),
            device_create(2, 8, "d2", key),
        ];
        let there = [(1, 7, "d1", "c"), (2, 8, "d2", "c")];
        let (result, listings) = write_refused(&MockServer::start(), key, &ops, &there).await;
        assert_eq!(
            result.unwrap(),
            [1, 8, 2].map(|id| Some(BackendId::Int(id)))
        );
        assert_eq!(listings, 2);
    }

    /// the devices were listed for the first create, when no site was bound to the uid that the
    /// name s8 derives. site 8 is somebody else's, and the declared one is made as site 9.
    #[tokio::test]
    async fn a_refused_create_adopts_no_device_listed_before_its_site_was_made() {
        let key = &["site", "name"];
        let site = uid_v5("dcim.site", &key_string(&self::key("name", json!("s8"))));
        let ops = [
            device_create(1, 7, "d1", key),
            create_of_s8(site),
            device_create_on(2, site, "d2", key),
        ];
        let server = MockServer::start();
        server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201).json_body(json!({ "id": 9 }));
        });
        let there = [(1, 7, "d1", "c"), (2, 8, "d2", "c")];
        let (result, listings) = write_refused(&server, key, &ops, &there).await;
        assert_eq!(result.ok(), None);
        assert_eq!(listings, 2);
    }

    fn create_of_s8(uid: Uid) -> Op {
        let attrs = json!({ "name": "s8" });
        Op::Create {
            uid,
            type_name: TypeName::new("dcim.site"),
            desired: obj(uid, "dcim.site", key("name", json!("s8")), attrs),
        }
    }

    /// `op` as an update of the object it creates, by `backend_id`.
    fn as_update(op: Op, backend_id: Option<u64>) -> Op {
        let Op::Create {
            uid,
            type_name,
            desired,
        } = op
        else {
            unreachable!()
        };
        Op::Update {
            uid,
            type_name,
            desired,
            changes: vec![],
            backend_id: backend_id.map(BackendId::Int),
        }
    }

    /// an update may give an object another key.
    #[tokio::test]
    async fn after_an_update_the_objects_are_listed_again() {
        let key = &["name"];
        for updated in [1, 2] {
            let server = MockServer::start();
            server.mock(|when, then| {
                when.method(PATCH);
                then.status(200).json_body(json!([]));
            });
            let mut ops = vec![
                device_create(1, 7, "d1", key),
                device_create(2, 7, "d2", key),
            ];
            let updates = (3..).take(updated);
            let updates =
                updates.map(|n| as_update(device_create(n.into(), 7, "new", key), Some(n)));
            ops.splice(1..1, updates);
            let there = [(1, 7, "d1", "c"), (2, 7, "d2", "c")];
            let (result, listings) = write_refused(&server, key, &ops, &there).await;
            assert_eq!(result.unwrap().len(), 2 + updated);
            assert_eq!(listings, 2, "{updated}");
        }
    }

    #[tokio::test]
    async fn an_op_without_a_backend_id_is_for_the_object_with_its_key() {
        use httpmock::Method::DELETE;

        let key = &["name"];
        let update = as_update(device_create(1, 7, "d1", key), None);
        let delete = Op::Delete {
            uid: uid(1),
            type_name: TypeName::new("dcim.device"),
            key: self::key("name", json!("d1")),
            backend_id: None,
            refs: Default::default(),
        };
        for op in [update, delete] {
            let server = MockServer::start();
            let sent = server.mock(|when, then| {
                when.path("/api/dcim/devices/2/").method(PATCH);
                then.status(200).json_body(json!({}));
            });
            let deleted = server.mock(|when, then| {
                when.method(DELETE).json_body(json!([{ "id": 2 }]));
                then.status(204);
            });
            let there = [(1, 7, "d1-old", "c"), (2, 7, "d1", "c")];
            let ops = [op];
            let (result, _) = write_refused(&server, key, &ops, &there).await;
            result.unwrap();
            assert_eq!(sent.calls() + deleted.calls(), 1, "{ops:?}");

            let (result, _) = write_refused(&MockServer::start(), key, &ops, &there[..1]).await;
            let err = format!("{:#}", result.unwrap_err());
            assert!(
                err.ends_with(r#"dcim.device not found for key {"name":"d1"}"#),
                "{err}"
            );
        }
    }

    #[tokio::test]
    async fn cables() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "cable",
                    "rest_api_endpoint": "/api/dcim/cables/",
                    "features": ["custom-fields", "tags"]
                },
                {
                    "app_label": "dcim",
                    "model": "interface",
                    "rest_api_endpoint": "/api/dcim/interfaces/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _interface_1_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/interfaces/")
                .json_body(json!({ "name": "eth01" }));
            then.status(201)
                .json_body(json!({ "id": 1, "name": "eth01" }));
        });
        let _interface_2_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/interfaces/")
                .json_body(json!({ "name": "eth02" }));
            then.status(201)
                .json_body(json!({ "id": 2, "name": "eth02" }));
        });
        let _cable_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/cables/")
                .json_body(json!({
                    "label": "cable01",
                    "a_terminations": [{ "object_id": 1, "object_type": "dcim.interface" }],
                    "b_terminations": [{ "object_id": 2, "object_type": "dcim.interface" }],
                }));
            then.status(201).json_body(json!({
                "id": 3,
                "label": "cable01",
            }));
        });

        let ops = vec![
            Op::Create {
                uid: uid(1),
                type_name: TypeName::new("dcim.interface"),
                desired: obj(
                    uid(1),
                    "dcim.interface",
                    key("name", json!("eth01")),
                    json!({
                        "name": "eth01",
                    }),
                ),
            },
            Op::Create {
                uid: uid(2),
                type_name: TypeName::new("dcim.interface"),
                desired: obj(
                    uid(2),
                    "dcim.interface",
                    key("name", json!("eth02")),
                    json!({
                        "name": "eth02",
                    }),
                ),
            },
            Op::Create {
                uid: uid(3),
                type_name: TypeName::new("dcim.cable"),
                desired: obj(
                    uid(3),
                    "dcim.cable",
                    key("label", json!("cable01")),
                    json!({
                        "label": "cable01",
                        "a_terminations": json!([uid(1)]),
                        "b_terminations": json!([uid(2)]),
                    }),
                ),
            },
        ];

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.cable".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "label".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::Slug,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::from([
                            (
                                "label".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::Slug,
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                            (
                                "a_terminations".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::ListRef {
                                        target: "dcim.interface".to_string(),
                                    },
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                            (
                                "b_terminations".to_string(),
                                alembic_core::FieldSchema {
                                    r#type: alembic_core::FieldType::ListRef {
                                        target: "dcim.interface".to_string(),
                                    },
                                    required: true,
                                    nullable: false,
                                    description: None,
                                    format: None,
                                    pattern: None,
                                },
                            ),
                        ]),
                    },
                ),
                (
                    "dcim.interface".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                        fields: std::collections::BTreeMap::from([(
                            "name".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::String,
                                required: true,
                                nullable: false,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        )]),
                    },
                ),
            ]),
        };
        let report = adapter.write(&schema, &ops, &state).await.unwrap();
        assert_eq!(report.applied.len(), 3);
    }

    fn tagged_site_schema() -> alembic_core::Schema {
        let string_field = |required: bool| alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required,
            nullable: !required,
            description: None,
            format: None,
            pattern: None,
        };
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::new(),
                    fields: std::collections::BTreeMap::from([
                        ("name".to_string(), string_field(true)),
                        ("slug".to_string(), string_field(true)),
                        (
                            "tags".to_string(),
                            alembic_core::FieldSchema {
                                r#type: alembic_core::FieldType::List {
                                    item: Box::new(alembic_core::FieldType::String),
                                },
                                required: false,
                                nullable: true,
                                description: None,
                                format: None,
                                pattern: None,
                            },
                        ),
                    ]),
                },
            )]),
        }
    }

    fn tagged_site_ops(tags: serde_json::Value) -> Vec<Op> {
        let mut attrs = std::collections::BTreeMap::new();
        attrs.insert("name".to_string(), json!("FRA1"));
        attrs.insert("slug".to_string(), json!("fra1"));
        attrs.insert("tags".to_string(), tags);
        vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: alembic_core::Object {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                key: Key::default(),
                attrs: alembic_core::JsonMap::from(attrs),
                source: None,
            },
        }]
    }

    /// object types, custom fields and the site create every tag test needs.
    fn mock_tagged_site(server: &MockServer) {
        mock_list(
            server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": 1, "name": "FRA1", "slug": "fra1" }));
        });
    }

    #[tokio::test]
    async fn apply_does_not_report_tags_the_backend_already_has() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        mock_tagged_site(&server);
        let _tags = server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/tags/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200)
                .json_body(page(json!([{"id": 1, "name": "fabric", "slug": "fabric"}])));
        });
        let _tag_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/tags/");
            then.status(201)
                .json_body(json!({"id": 2, "name": "edge", "slug": "edge"}));
        });

        let report = adapter
            .write(
                &tagged_site_schema(),
                &tagged_site_ops(json!(["fabric", "edge"])),
                &state,
            )
            .await
            .unwrap();
        // only the one this run actually posted.
        assert_eq!(report.provision.created_tags, vec!["edge".to_string()]);
    }

    #[tokio::test]
    async fn apply_does_not_report_a_tag_that_lost_the_create_race() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        mock_tagged_site(&server);
        // the first fetch sees no tags, so `fabric` is planned; the re-fetch after the
        // create fails sees it, i.e. someone else created it in between.
        let first_fetch = std::sync::atomic::AtomicBool::new(true);
        let _tags_empty = server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/tags/")
                .is_true(move |_| first_fetch.swap(false, std::sync::atomic::Ordering::SeqCst));
            then.status(200).json_body(page(json!([])));
        });
        let _tags_present = server.mock(|when, then| {
            when.method(GET).path("/api/extras/tags/");
            then.status(200)
                .json_body(page(json!([{"id": 1, "name": "fabric", "slug": "fabric"}])));
        });
        let _tag_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/tags/");
            then.status(400)
                .json_body(json!({"name": ["tag with this name already exists."]}));
        });

        let report = adapter
            .write(
                &tagged_site_schema(),
                &tagged_site_ops(json!(["fabric"])),
                &state,
            )
            .await
            .unwrap();
        assert_eq!(report.applied.len(), 1);
        assert!(report.provision.created_tags.is_empty());
    }

    /// a netbox whose page size is capped below the 200 a read asks for still
    /// hands over every object: the read follows each page's `next` link.
    #[tokio::test]
    async fn a_read_follows_next_links_past_a_capped_page_size() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        // MAX_PAGE_SIZE = 2: two rows a page, each linking the next at the size served.
        let site = |id: u64| json!({ "id": id, "name": format!("site-{id}"), "slug": format!("site-{id}") });
        let next = |offset: u64| {
            json!(format!(
                "{}/api/dcim/sites/?limit=2&offset={offset}",
                server.base_url()
            ))
        };
        for (limit, offset, results, next) in [
            ("200", "0", json!([site(1), site(2)]), next(2)),
            ("2", "2", json!([site(3), site(4)]), next(4)),
            ("2", "4", json!([site(5)]), json!(null)),
            // past the end, where stepping by the size asked for lands.
            ("200", "200", json!([]), json!(null)),
        ] {
            server.mock(|when, then| {
                when.method(GET)
                    .path("/api/dcim/sites/")
                    .query_param("limit", limit)
                    .query_param("offset", offset);
                then.status(200).json_body(json!({
                    "count": 5,
                    "next": next,
                    "previous": null,
                    "results": results,
                }));
            });
        }

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::new(),
                },
            )]),
        };

        let observed = adapter
            .read(&schema, &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        let ids: std::collections::BTreeSet<BackendId> = observed
            .objects()
            .filter_map(|object| object.backend_id.clone())
            .collect();
        assert_eq!(ids, (1..=5).map(BackendId::Int).collect());
    }

    #[tokio::test]
    async fn apply_handles_update_operation() {
        use httpmock::Method::PATCH;

        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), BackendId::Int(1));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let site_update = server.mock(|when, then| {
            when.method(PATCH)
                .path("/api/dcim/sites/1/")
                .json_body(json!({ "name": "FRA1-Updated" }));
            then.status(200)
                .json_body(json!({ "id": 1, "name": "FRA1-Updated", "slug": "fra1" }));
        });

        let mut key = std::collections::BTreeMap::new();
        key.insert("slug".to_string(), json!("fra1"));
        let mut attrs = std::collections::BTreeMap::new();
        attrs.insert("name".to_string(), json!("FRA1-Updated"));

        let ops = vec![Op::Update {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            backend_id: Some(BackendId::Int(1)),
            desired: alembic_core::Object {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                key: alembic_core::Key::from(key),
                attrs: alembic_core::JsonMap::from(attrs),
                source: None,
            },
            changes: vec![FieldChange {
                field: "name".to_string(),
                from: json!("FRA1"),
                to: json!("FRA1-Updated"),
            }],
        }];

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "slug".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                },
            )]),
        };
        let report = adapter.write(&schema, &ops, &state).await.unwrap();
        assert_eq!(report.applied.len(), 1);
        site_update.assert_calls(1);
    }

    fn mock_site_type(server: &MockServer) {
        let _object_types = mock_list(
            server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
    }

    fn site_create(n: u128) -> Op {
        let slug = format!("s{n}");
        Op::Create {
            uid: uid(n),
            type_name: TypeName::new("dcim.site"),
            desired: obj(
                uid(n),
                "dcim.site",
                key("name", json!(slug)),
                json!({ "slug": slug, "name": slug }),
            ),
        }
    }

    fn site_update(n: u128) -> Op {
        match site_create(n) {
            Op::Create {
                uid,
                type_name,
                desired,
            } => Op::Update {
                uid,
                type_name,
                desired,
                changes: vec![],
                backend_id: Some(BackendId::Int(n as u64)),
            },
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn creates_of_one_type_go_in_one_bulk_request() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_site_type(&server);
        let bulk = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/").json_body(json!([
                { "slug": "s1", "name": "s1" },
                { "slug": "s2", "name": "s2" }
            ]));
            then.status(201)
                .json_body(json!([{ "id": 11, "slug": "s1" }, { "id": 12, "slug": "s2" }]));
        });

        let report = adapter
            .write(
                &site_name_schema(),
                &[site_create(1), site_create(2)],
                &state,
            )
            .await
            .unwrap();

        bulk.assert_calls(1);
        let ids: Vec<_> = report
            .applied
            .iter()
            .map(|op| (op.uid, op.backend_id.clone()))
            .collect();
        assert_eq!(
            ids,
            [
                (uid(1), Some(BackendId::Int(11))),
                (uid(2), Some(BackendId::Int(12)))
            ]
        );
    }

    /// applies the creates of sites 1 and 2. netbox answers their bulk request with
    /// `status` and then lists the sites in `there`, by id and name. returns how many creates
    /// went out one at a time as well.
    async fn write_unanswered_creates(
        status: u16,
        there: &[(u64, &str)],
        adopt_by_key: bool,
    ) -> (anyhow::Result<alembic_adapter_sdk::ApplyReport>, usize) {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_adopt_by_key(adopt_by_key);
        mock_site_type(&server);
        let site = |n: usize| json!({ "slug": format!("s{n}"), "name": format!("s{n}") });
        let bulk = server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/sites/")
                .json_body(json!([site(1), site(2)]));
            then.status(status).json_body(json!({ "detail": "no" }));
        });
        let singles = [1, 2].map(|n| {
            server.mock(|when, then| {
                when.method(POST)
                    .path("/api/dcim/sites/")
                    .json_body(site(n));
                then.status(201).json_body(json!({ "id": 20 + n }));
            })
        });
        let sites = there
            .iter()
            .map(|(id, name)| json!({ "id": id, "name": name, "slug": name }))
            .collect::<serde_json::Value>();
        mock_list(&server, "/api/dcim/sites/", sites);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let result = adapter
            .write(
                &site_name_schema(),
                &[site_create(1), site_create(2)],
                &state,
            )
            .await;
        bulk.assert_calls(1);
        (result, singles.iter().map(|single| single.calls()).sum())
    }

    #[tokio::test]
    async fn creates_netbox_made_without_answering_are_adopted_and_not_sent_again() {
        for status in [500, 502, 504] {
            let (result, singles) =
                write_unanswered_creates(status, &[(11, "s1"), (12, "s2")], true).await;
            let applied: Vec<_> = result
                .unwrap()
                .applied
                .into_iter()
                .map(|op| (op.uid, op.backend_id, op.adopted))
                .collect();
            assert_eq!(
                applied,
                [
                    (uid(1), Some(BackendId::Int(11)), true),
                    (uid(2), Some(BackendId::Int(12)), true)
                ]
            );
            assert_eq!(singles, 0, "{status}");
        }
    }

    #[tokio::test]
    async fn a_ref_to_a_create_adopted_that_way_goes_out_with_its_id() {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), uid(3), BackendId::Int(3));
        mock_site_type(&server);
        server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(504);
        });
        let site = |id: u64, name: &str| json!({ "id": id, "name": name, "slug": name });
        let sites = json!([site(3, "s3"), site(11, "s1"), site(12, "s2")]);
        mock_list(&server, "/api/dcim/sites/", sites);
        let patch = server.mock(|when, then| {
            when.method(PATCH)
                .path("/api/dcim/sites/3/")
                .json_body_includes(r#"{ "parent": 11 }"#);
            then.status(200).json_body(json!({ "id": 3 }));
        });
        let mut under_first = site_update(3);
        if let Op::Update { desired, .. } = &mut under_first {
            let parent = json!(uid(1).to_string());
            desired.attrs.insert("parent".to_string(), parent);
        }
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let ops = [site_create(1), site_create(2), under_first];
        adapter
            .write(&site_parent_schema(), &ops, &state)
            .await
            .unwrap();
        patch.assert_calls(1);
    }

    /// netbox may still be at work on them, or what is there does not settle it: only one of
    /// the two, or two sites under each name.
    #[tokio::test]
    async fn unanswered_creates_that_are_not_found_stop_the_apply() {
        let there: [(u16, &[(u64, &str)]); 5] = [
            (504, &[]),
            (504, &[(11, "s10"), (12, "s20")]),
            (504, &[(11, "s1")]),
            (500, &[(11, "s1")]),
            (500, &[(11, "s1"), (12, "s1"), (13, "s2"), (14, "s2")]),
        ];
        for (status, there) in there {
            let (result, singles) = write_unanswered_creates(status, there, true).await;
            let err = result.unwrap_err().to_string();
            assert!(err.starts_with("netbox did not say"), "{err}");
            assert_eq!(singles, 0, "{status} {there:?}");
        }
    }

    #[tokio::test]
    async fn unanswered_creates_that_cannot_be_looked_up_stop_the_apply() {
        let server = MockServer::start();
        let state = StateStore::new(None, StateData::default());
        mock_site_type(&server);
        let post = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(500);
        });
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(503);
        });
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let ops = [site_create(1), site_create(2)];
        let result = adapter.write(&site_name_schema(), &ops, &state).await;
        let err = result.unwrap_err();
        assert!(err.to_string().starts_with("netbox did not say"), "{err:#}");
        assert!(err.chain().any(crate::is_unavailable), "{err:#}");
        post.assert_calls(1);
    }

    #[tokio::test]
    async fn creates_netbox_refused_or_failed_on_go_again_one_by_one() {
        for status in [400, 500] {
            let others = &[(11, "s10"), (12, "s20")];
            let (result, singles) = write_unanswered_creates(status, others, true).await;
            assert_eq!(result.unwrap().applied.len(), 2);
            assert_eq!(singles, 2, "{status}");
        }
    }

    /// creates a site, then the vlans v1 and v2 on it, keyed by site, name and the custom
    /// field `code`. netbox answers the bulk request for the vlans with `status` and then lists
    /// the vlans in `there`, by id, site, name and code. sent alone, v1 is made and v2 fails.
    /// returns how often v1 went out alone as well.
    async fn write_unanswered_vlans(
        status: u16,
        there: &[(u64, u64, &str, &str)],
    ) -> (anyhow::Result<alembic_adapter_sdk::ApplyReport>, usize) {
        let server = MockServer::start();
        let object_type = |app: &str, model: &str| {
            json!({
                "app_label": app,
                "model": model,
                "rest_api_endpoint": format!("/api/{app}/{model}s/"),
                "features": ["custom-fields"]
            })
        };
        let object_types = json!([object_type("dcim", "site"), object_type("ipam", "vlan")]);
        mock_list(&server, "/api/core/object-types/", object_types);
        let code = json!([{
            "id": 1,
            "name": "code",
            "object_types": ["ipam.vlan"],
            "type": { "value": "text" }
        }]);
        mock_list(&server, "/api/extras/custom-fields/", code);
        let vlans = there
            .iter()
            .map(|(id, site, name, code)| {
                let site = json!({ "id": site, "url": format!("/api/dcim/sites/{site}/") });
                json!({ "id": id, "site": site, "name": name, "custom_fields": { "code": code } })
            })
            .collect::<serde_json::Value>();
        mock_list(&server, "/api/ipam/vlans/", vlans);
        let post = |path: &str, body: serde_json::Value, status: u16, answer| {
            server.mock(|when, then| {
                when.method(POST).path(path).json_body(body);
                then.status(status).json_body(answer);
            })
        };
        let vlan = |name| json!({ "site": 7, "name": name, "custom_fields": { "code": "c" } });
        let no = json!({ "detail": "no" });
        post(
            "/api/dcim/sites/",
            json!({ "name": "fra1" }),
            201,
            json!({ "id": 7 }),
        );
        let both = json!([vlan("v1"), vlan("v2")]);
        let bulk = post("/api/ipam/vlans/", both, status, no.clone());
        let first = post("/api/ipam/vlans/", vlan("v1"), 201, json!({ "id": 21 }));
        post("/api/ipam/vlans/", vlan("v2"), 500, no);

        let text = json!({ "type": "string" });
        let site = json!({ "type": "ref", "target": "dcim.site" });
        let of_vlan = json!({ "site": site, "name": text, "code": text });
        let schema = json!({ "types": {
            "dcim.site": { "key": { "name": text }, "fields": { "name": text } },
            "ipam.vlan": { "key": of_vlan, "fields": of_vlan },
        }});
        let create = |n: u128, type_name: &str, attrs: serde_json::Value| Op::Create {
            uid: uid(n),
            type_name: TypeName::new(type_name),
            desired: obj(
                uid(n),
                type_name,
                serde_json::from_value(attrs.clone()).unwrap(),
                attrs,
            ),
        };
        let on_site = |name| json!({ "site": uid(1).to_string(), "name": name, "code": "c" });
        let ops = [
            create(1, "dcim.site", json!({ "name": "fra1" })),
            create(2, "ipam.vlan", on_site("v1")),
            create(3, "ipam.vlan", on_site("v2")),
        ];
        let state = StateStore::new(None, StateData::default());
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let schema = serde_json::from_value(schema).unwrap();
        let result = adapter.write(&schema, &ops, &state).await;
        bulk.assert_calls(1);
        (result, first.calls())
    }

    /// somebody else's vlans, which netbox's own filters take for v1 and v2: a custom object
    /// type's text matches a part of the name, `site` takes a slug and no id, and the name of
    /// a custom field is no filter at all.
    #[tokio::test]
    async fn unanswered_creates_are_matched_by_their_whole_key() {
        for others in [
            [(1, 7, "v1-old", "c"), (2, 7, "v2-old", "c")],
            [(1, 8, "v1", "c"), (2, 8, "v2", "c")],
            [(1, 7, "v1", "d"), (2, 7, "v2", "d")],
        ] {
            let (result, alone) = write_unanswered_vlans(500, &others).await;
            let err = result.unwrap_err().to_string();
            assert!(!err.starts_with("netbox did not say"), "{others:?}: {err}");
            assert_eq!(alone, 1, "{others:?}");

            let ours = [(31, 7, "v1", "c"), (32, 7, "v2", "c")];
            let there = [others, ours].concat();
            let (result, alone) = write_unanswered_vlans(504, &there).await;
            let applied: Vec<_> = result
                .unwrap()
                .applied
                .into_iter()
                .map(|op| (op.backend_id, op.adopted))
                .collect();
            let expected = [(7, false), (31, true), (32, true)];
            assert_eq!(
                applied,
                expected.map(|(id, adopted)| (Some(BackendId::Int(id)), adopted))
            );
            assert_eq!(alone, 0, "{others:?}");
        }
    }

    #[tokio::test]
    async fn a_no_adopt_plan_stops_at_creates_netbox_made_without_answering() {
        let (result, singles) =
            write_unanswered_creates(504, &[(11, "s1"), (12, "s2")], false).await;
        let err = format!("{:#}", result.unwrap_err());
        assert!(err.starts_with(NOT_AGAIN), "{err}");
        assert!(
            err.contains("under these keys now, such as backend id 11"),
            "{err}"
        );
        assert_eq!(singles, 0);
    }

    #[tokio::test]
    async fn a_no_adopt_plan_is_not_to_be_applied_again_unseen() {
        let (result, singles) = write_unanswered_creates(504, &[], false).await;
        let err = format!("{:#}", result.unwrap_err());
        assert!(err.starts_with(NOT_AGAIN), "{err}");
        assert_eq!(singles, 0);
    }

    /// what a `--no-adopt` plan fails with once a create may have been made.
    const NOT_AGAIN: &str = "apply stopped, and running the same plan again could create objects \
                             twice: netbox did not say whether it created";

    /// applies the create of site 1, which goes out alone. netbox answers it with `status` and
    /// then lists the sites in `there`, by id and name.
    async fn write_unanswered_create(
        status: u16,
        there: &[(u64, &str)],
        adopt_by_key: bool,
    ) -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_adopt_by_key(adopt_by_key);
        mock_site_type(&server);
        let post = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(status).json_body(json!({ "detail": "no" }));
        });
        let sites = there
            .iter()
            .map(|(id, name)| json!({ "id": id, "name": name, "slug": name }))
            .collect::<serde_json::Value>();
        mock_list(&server, "/api/dcim/sites/", sites);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let result = adapter
            .write(&site_name_schema(), &[site_create(1)], &state)
            .await;
        post.assert_calls(1);
        result
    }

    #[tokio::test]
    async fn a_create_sent_alone_that_netbox_made_without_answering_is_adopted() {
        for status in [500, 504] {
            let there = &[(10, "s10"), (11, "s1")];
            let report = write_unanswered_create(status, there, true).await.unwrap();
            let [site] = report.applied.as_slice() else {
                panic!("{report:?}");
            };
            assert_eq!(site.backend_id, Some(BackendId::Int(11)), "{status}");
            assert!(site.adopted, "{status}");
        }
    }

    /// after a `500` a site that is not there was not made, so netbox's reason is the error.
    #[tokio::test]
    async fn a_create_sent_alone_that_may_have_been_made_stops_the_apply() {
        let there: &[(u64, &str)] = &[(11, "s1")];
        for (status, there, adopt_by_key, says) in [
            (
                504,
                &[][..],
                true,
                "netbox did not say whether it created 1",
            ),
            (504, &[], false, NOT_AGAIN),
            (504, there, false, NOT_AGAIN),
            (201, there, false, NOT_AGAIN),
            (500, there, false, NOT_AGAIN),
            (500, &[], true, "NetBox API error (status 500)"),
            (500, &[], false, "NetBox API error (status 500)"),
            (400, there, false, "NetBox API error (status 400)"),
        ] {
            let result = write_unanswered_create(status, there, adopt_by_key).await;
            let err = format!("{:#}", result.unwrap_err());
            assert!(err.starts_with(says), "{status} {there:?}: {err}");
        }
    }

    /// others may hold a key of such a plan, even twice, so one site missing says that netbox
    /// made none of them.
    #[tokio::test]
    async fn a_no_adopt_plan_goes_on_past_others_objects_under_its_keys() {
        let there: [&[(u64, &str)]; 2] = [&[(11, "s1")], &[(11, "s1"), (12, "s1")]];
        for there in there {
            let (result, singles) = write_unanswered_creates(500, there, false).await;
            assert_eq!(result.unwrap().applied.len(), 2);
            assert_eq!(singles, 2, "{there:?}");
        }
    }

    #[tokio::test]
    async fn updates_of_one_type_go_in_one_bulk_request() {
        use httpmock::Method::PATCH;

        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_site_type(&server);
        let bulk = server.mock(|when, then| {
            when.method(PATCH)
                .path("/api/dcim/sites/")
                .json_body(json!([
                    { "id": 1, "slug": "s1", "name": "s1" },
                    { "id": 2, "slug": "s2", "name": "s2" }
                ]));
            then.status(200)
                .json_body(json!([{ "id": 1 }, { "id": 2 }]));
        });

        let ops = [site_update(1), site_update(2)];
        let report = adapter
            .write(&site_name_schema(), &ops, &state)
            .await
            .unwrap();

        bulk.assert_calls(1);
        assert_eq!(report.applied.len(), 2);
    }

    fn site_delete(n: u128) -> Op {
        Op::Delete {
            uid: uid(n),
            type_name: TypeName::new("dcim.site"),
            key: key("name", json!(format!("s{n}"))),
            backend_id: Some(BackendId::Int(n as u64)),
            refs: Default::default(),
        }
    }

    #[tokio::test]
    async fn deletes_of_one_type_go_in_one_bulk_request() {
        use httpmock::Method::DELETE;

        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_site_type(&server);
        let bulk = server.mock(|when, then| {
            when.method(DELETE)
                .path("/api/dcim/sites/")
                .json_body(json!([{ "id": 1 }, { "id": 2 }]));
            then.status(204);
        });

        let report = adapter
            .write(
                &site_name_schema(),
                &[site_delete(1), site_delete(2)],
                &state,
            )
            .await
            .unwrap();

        bulk.assert_calls(1);
        assert_eq!(report.applied.len(), 2);
    }

    /// creates of sites 1 and 2, then an update of each and the deletes of sites 3
    /// and 4, which state holds. only the map knows the ids of the last four.
    async fn write_ops_without_backend_ids(server: &MockServer) {
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        for n in [3, 4] {
            state.set_backend_id(TypeName::new("dcim.site"), uid(n), BackendId::Int(n as u64));
        }
        let mut ops = Vec::from([1, 2].map(site_create));
        ops.extend([1, 2].map(site_update));
        ops.extend([3, 4].map(site_delete));
        for op in &mut ops {
            if let Op::Update { backend_id, .. } | Op::Delete { backend_id, .. } = op {
                *backend_id = None;
            }
        }
        mock_site_type(server);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        adapter
            .write(&site_name_schema(), &ops, &state)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn bulk_requests_take_a_missing_backend_id_from_the_map() {
        use httpmock::Method::DELETE;

        let server = MockServer::start();
        let bulk = |method, ids: &str| {
            server.mock(|when, then| {
                when.method(method)
                    .path("/api/dcim/sites/")
                    .json_body_includes(ids);
                then.status(200)
                    .json_body(json!([{ "id": 11 }, { "id": 12 }]));
            })
        };
        let requests = [
            bulk(POST, r#"[{ "slug": "s1" }, { "slug": "s2" }]"#),
            bulk(PATCH, r#"[{ "id": 11 }, { "id": 12 }]"#),
            bulk(DELETE, r#"[{ "id": 3 }, { "id": 4 }]"#),
        ];
        write_ops_without_backend_ids(&server).await;
        requests.iter().for_each(|request| request.assert_calls(1));
    }

    #[tokio::test]
    async fn single_requests_take_a_missing_backend_id_from_the_map() {
        use httpmock::Method::DELETE;

        // no bulk request is answered, so each op goes on its own. site 2 exists
        // already, and its create adopts it.
        let server = MockServer::start();
        let site = |n| json!({ "slug": format!("s{n}"), "name": format!("s{n}") });
        let single = |method, path: &str, body, status, answer| {
            server.mock(|when, then| {
                when.method(method)
                    .path(format!("/api/dcim/sites/{path}"))
                    .json_body(body);
                then.status(status).json_body(answer);
            })
        };
        let requests = [
            single(POST, "", site(1), 201, json!({ "id": 11 })),
            single(POST, "", site(2), 409, json!("already exists")),
            mock_list(
                &server,
                "/api/dcim/sites/",
                json!([{ "id": 12, "name": "s2" }]),
            ),
            single(PATCH, "11/", site(1), 200, json!({ "id": 11 })),
            single(PATCH, "12/", site(2), 200, json!({ "id": 12 })),
            single(DELETE, "", json!([{ "id": 3 }]), 200, json!(null)),
            single(DELETE, "", json!([{ "id": 4 }]), 200, json!(null)),
        ];
        write_ops_without_backend_ids(&server).await;
        requests.iter().for_each(|request| request.assert_calls(1));
    }

    /// `site_name_schema` with a ref from one site to another.
    fn site_parent_schema() -> alembic_core::Schema {
        let mut schema = site_name_schema();
        let fields = &mut schema.types.get_mut("dcim.site").unwrap().fields;
        let mut parent = fields["slug"].clone();
        parent.required = false;
        parent.r#type = alembic_core::FieldType::Ref {
            target: "dcim.site".to_string(),
        };
        fields.insert("parent".to_string(), parent);
        schema
    }

    fn site_create_under(n: u128, parent: u128) -> Op {
        let mut op = site_create(n);
        if let Op::Create { desired, .. } = &mut op {
            let parent = json!(uid(parent).to_string());
            desired.attrs.insert("parent".to_string(), parent);
        }
        op
    }

    #[tokio::test]
    async fn a_ref_to_an_object_state_binds_to_a_string_id_is_refused() {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), "5".to_string().into());
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_site_type(&server);

        let err = adapter
            .write(&site_parent_schema(), &[site_create_under(2, 1)], &state)
            .await
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            format!("unresolved references: {}", uid(1))
        );
    }

    /// state still binds site 1 to 5, which is gone, so the plan creates it again. both
    /// creates fit one bulk request, and the old id must not be what completes it.
    #[tokio::test]
    async fn a_ref_to_an_object_created_again_goes_out_with_its_new_id() {
        let server = MockServer::start();
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), BackendId::Int(5));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_site_type(&server);
        let create = |body, answer| {
            server.mock(|when, then| {
                when.method(POST).path("/api/dcim/sites/").json_body(body);
                then.status(201).json_body(answer);
            })
        };
        let first = json!({ "slug": "s1", "name": "s1" });
        let second = |parent| json!({ "slug": "s2", "name": "s2", "parent": parent });
        let bulk = create(
            json!([first, second(5)]),
            json!([{ "id": 11 }, { "id": 12 }]),
        );
        let singles = [
            create(first, json!({ "id": 11 })),
            create(second(11), json!({ "id": 12 })),
        ];

        let ops = [site_create(1), site_create_under(2, 1)];
        adapter
            .write(&site_parent_schema(), &ops, &state)
            .await
            .unwrap();

        bulk.assert_calls(0);
        singles.iter().for_each(|single| single.assert_calls(1));
    }

    #[tokio::test]
    async fn apply_tolerates_already_deleted_404() {
        // re-issued deletes must tolerate an already-gone object (404) as a no-op.
        use httpmock::Method::DELETE;

        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), BackendId::Int(1));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _site_delete = server.mock(|when, then| {
            when.method(DELETE).path("/api/dcim/sites/");
            then.status(404);
        });

        let ops = vec![Op::Delete {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            key: key("slug", json!("fra1")),
            backend_id: Some(BackendId::Int(1)),
            refs: Default::default(),
        }];

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "slug".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::new(),
                },
            )]),
        };
        let report = adapter.write(&schema, &ops, &state).await.unwrap();
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.applied[0].backend_id, None);
    }

    #[tokio::test]
    async fn a_failed_delete_phase_leaves_a_journal_the_re_run_skips_the_creates_from() {
        // deletes run after the creates and are not journaled. the journal used to be
        // unlinked the moment the last create landed, so a delete-phase failure left
        // nothing on disk and the re-run posted every create again, straight into the
        // backend's uniqueness constraint.
        use httpmock::Method::DELETE;

        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json"))
            .unwrap()
            .with_journal_dir(dir.path().to_path_buf());

        let site_schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "slug".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                },
            )]),
        };
        let ops = vec![
            Op::Create {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                desired: obj(
                    uid(1),
                    "dcim.site",
                    key("slug", json!("fra1")),
                    json!({ "name": "FRA1" }),
                ),
            },
            Op::Delete {
                uid: uid(2),
                type_name: TypeName::new("dcim.site"),
                key: key("slug", json!("ber1")),
                backend_id: Some(BackendId::Int(2)),
                refs: Default::default(),
            },
        ];
        let creates: Vec<Op> = ops
            .iter()
            .filter(|op| !matches!(op, Op::Delete { .. }))
            .cloned()
            .collect();
        let journal_path =
            alembic_engine::Journal::stable_file_name(dir.path(), "netbox", &creates);

        // run 1: the create lands, the backend refuses the delete.
        let first = MockServer::start();
        let _types = mock_list(
            &first,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _fields = first.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let first_create = first.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": 1, "slug": "fra1" }));
        });
        let first_delete = first.mock(|when, then| {
            when.method(DELETE).path("/api/dcim/sites/");
            then.status(500).json_body(json!({ "detail": "boom" }));
        });

        let adapter = NetBoxAdapter::new(&first.base_url(), "token").unwrap();
        adapter
            .write(&site_schema, &ops, &state)
            .await
            .expect_err("the delete phase must fail");
        first_create.assert_calls(1);
        // the client retries a 500 with backoff, so the attempt count is the
        // client's business; what this test is about is that the phase failed.
        assert!(first_delete.calls() >= 1, "the delete phase must have run");

        assert!(
            journal_path.exists(),
            "the journal has to outlive the delete phase"
        );
        let journal =
            alembic_engine::Journal::load_or_create_with_file(dir.path(), "netbox", &creates)
                .await
                .unwrap();
        assert!(
            journal.is_completed(),
            "every create is recorded done before the deletes run"
        );
        assert_eq!(
            journal
                .done_applied_ops()
                .iter()
                .map(|op| (op.uid, op.backend_id.clone()))
                .collect::<Vec<_>>(),
            vec![(uid(1), Some(BackendId::Int(1)))],
        );
        drop(journal);

        // run 2 against a backend that now accepts the delete: the site is not created
        // a second time.
        let second = MockServer::start();
        let _types = mock_list(
            &second,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _fields = second.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let second_create = second.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": 9, "slug": "fra1" }));
        });
        let second_delete = second.mock(|when, then| {
            when.method(DELETE).path("/api/dcim/sites/");
            then.status(204);
        });

        let adapter = NetBoxAdapter::new(&second.base_url(), "token").unwrap();
        let report = adapter.write(&site_schema, &ops, &state).await.unwrap();

        second_create.assert_calls(0);
        second_delete.assert_calls(1);
        assert_eq!(report.previously_applied_count, Some(1));
        assert_eq!(
            report.resumed.iter().map(|op| op.uid).collect::<Vec<_>>(),
            vec![uid(1)],
        );
        assert_eq!(
            report.applied.iter().map(|op| op.uid).collect::<Vec<_>>(),
            vec![uid(2)],
            "only the delete is left to apply"
        );
        assert!(
            !journal_path.exists(),
            "the finished apply drops the journal"
        );
    }

    #[tokio::test]
    async fn a_resumed_run_resolves_refs_into_what_the_interrupted_run_created() {
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json"))
            .unwrap()
            .with_journal_dir(dir.path().to_path_buf());
        let field = |r#type| alembic_core::FieldSchema {
            r#type,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        let string = || field(alembic_core::FieldType::String);
        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.site".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([("name".to_string(), string())]),
                        fields: std::collections::BTreeMap::from([
                            ("name".to_string(), string()),
                            ("slug".to_string(), string()),
                        ]),
                    },
                ),
                (
                    "dcim.device".to_string(),
                    alembic_core::TypeSchema {
                        key: std::collections::BTreeMap::from([("name".to_string(), string())]),
                        fields: std::collections::BTreeMap::from([
                            ("name".to_string(), string()),
                            (
                                "site".to_string(),
                                field(alembic_core::FieldType::Ref {
                                    target: "dcim.site".to_string(),
                                }),
                            ),
                        ]),
                    },
                ),
            ]),
        };
        let ops = vec![
            Op::Create {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                desired: obj(
                    uid(1),
                    "dcim.site",
                    key("name", json!("fra1")),
                    json!({ "name": "FRA1", "slug": "fra1" }),
                ),
            },
            Op::Create {
                uid: uid(2),
                type_name: TypeName::new("dcim.device"),
                desired: obj(
                    uid(2),
                    "dcim.device",
                    key("name", json!("leaf01")),
                    json!({ "name": "leaf01", "site": uid(1).to_string() }),
                ),
            },
        ];
        let backend = || {
            let server = MockServer::start();
            mock_list(
                &server,
                "/api/core/object-types/",
                json!([
                    {
                        "app_label": "dcim",
                        "model": "site",
                        "rest_api_endpoint": "/api/dcim/sites/",
                        "features": ["custom-fields", "tags"]
                    },
                    {
                        "app_label": "dcim",
                        "model": "device",
                        "rest_api_endpoint": "/api/dcim/devices/",
                        "features": ["custom-fields", "tags"]
                    }
                ]),
            );
            server.mock(|when, then| {
                when.method(GET).path("/api/extras/custom-fields/");
                then.status(200).json_body(page(json!([])));
            });
            server
        };

        // run 1 creates the site, then the backend refuses the device.
        let first = backend();
        first.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": 7, "name": "FRA1", "slug": "fra1" }));
        });
        first.mock(|when, then| {
            when.method(POST).path("/api/dcim/devices/");
            then.status(400).json_body(json!({ "detail": "refused" }));
        });
        NetBoxAdapter::new(&first.base_url(), "token")
            .unwrap()
            .write(&schema, &ops, &state)
            .await
            .expect_err("the device create fails");

        // run 2 skips the site and posts the device with the site's id from run 1.
        let second = backend();
        let site_create = second.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": 9, "name": "FRA1", "slug": "fra1" }));
        });
        let device_create = second.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/devices/")
                .json_body(json!({ "name": "leaf01", "site": 7 }));
            then.status(201)
                .json_body(json!({ "id": 8, "name": "leaf01" }));
        });
        let report = NetBoxAdapter::new(&second.base_url(), "token")
            .unwrap()
            .write(&schema, &ops, &state)
            .await
            .unwrap();

        site_create.assert_calls(0);
        device_create.assert_calls(1);
        assert_eq!(
            report.resumed.iter().map(|op| op.uid).collect::<Vec<_>>(),
            vec![uid(1)],
        );
    }

    #[tokio::test]
    async fn observe_handles_empty_types_list() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                },
                {
                    "app_label": "dcim",
                    "model": "device",
                    "rest_api_endpoint": "/api/dcim/devices/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        );
        let _sites = mock_list(&server, "/api/dcim/sites/", json!([]));
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _tags = server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/tags/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "slug".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::new(),
                },
            )]),
        };
        // dcim.device is in the registry but not the schema, so it is skipped, not an error.
        let observed = adapter.read(&schema, &[], &state).await.unwrap();
        assert!(observed.is_empty());
    }

    const EXISTING_FIELD_ID: u64 = 7;

    /// the object-types read every schema provision starts from: one `dcim.site`.
    fn mock_site_object_type(server: &MockServer) -> Mock<'_> {
        mock_list(
            server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        )
    }

    /// the custom-fields list, holding an `asset_tag` on `dcim.site` whose
    /// converged properties are `current`.
    fn mock_existing_custom_field(server: &MockServer, current: serde_json::Value) {
        let mut field = json!({
            "id": EXISTING_FIELD_ID,
            "name": "asset_tag",
            "object_types": ["dcim.site"],
            "type": {"value": "text", "label": "Text"},
        });
        let (Some(field), Some(current)) = (field.as_object_mut(), current.as_object()) else {
            unreachable!("both are json objects")
        };
        field.extend(current.clone());
        let body = page(json!([field]));
        let _m = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(body);
        });
        mock_native_fields_from_options(server, "/api/dcim/sites/", &["name", "slug"]);
    }

    /// `dcim.site` declaring a single `asset_tag` custom field.
    fn declaring_schema(
        pattern: Option<&str>,
        description: Option<&str>,
        required: bool,
    ) -> alembic_core::Schema {
        let key_field = alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "dcim.site".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([("slug".to_string(), key_field)]),
                    fields: std::collections::BTreeMap::from([(
                        "asset_tag".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required,
                            nullable: !required,
                            description: description.map(str::to_string),
                            format: None,
                            pattern: pattern.map(str::to_string),
                        },
                    )]),
                },
            )]),
        }
    }

    // provisioning converges an existing field onto the properties the schema
    // declares. the three below are exactly what a create sends beyond identity
    // and type, and all three sit on netbox's patch body.
    #[tokio::test]
    async fn ensure_schema_converges_an_existing_field() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_existing_custom_field(
            &server,
            json!({"required": false, "description": "old tag", "validation_regex": "^OLD-"}),
        );
        let cf_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-fields/");
            then.status(201).json_body(json!({}));
        });
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({
                    "required": true,
                    "description": "asset tag",
                    "validation_regex": "^SITE-",
                }));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .ensure_schema(&declaring_schema(Some("^SITE-"), Some("asset tag"), true))
            .await
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.site.asset_tag: required false -> true, description \"old tag\" -> \"asset tag\", validation_regex \"^OLD-\" -> \"^SITE-\"".to_string(),
            ],
        );
        assert!(report.created_fields.is_empty());
        cf_patch.assert_calls(1);
        // the field is there: nothing is created.
        cf_create.assert_calls(0);
    }

    // preview and ensure make the same decision, and preview writes nothing.
    #[tokio::test]
    async fn preview_schema_reports_the_update_without_writing() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_existing_custom_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .preview_schema(&declaring_schema(Some("^SITE-"), Some("asset tag"), true))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.site.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"\" -> \"^SITE-\"".to_string(),
            ],
        );
        cf_patch.assert_calls(0);
    }

    /// the object-types read, plus the sample-object probe each native type needs:
    /// `dcim.site` and `dcim.device`, both custom-field capable.
    fn mock_two_object_types(server: &MockServer) -> Mock<'_> {
        for path in ["/api/dcim/sites/", "/api/dcim/devices/"] {
            mock_native_fields_from_options(server, path, &["name"]);
        }
        mock_list(
            server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "dcim", "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": ["custom-fields", "tags"]
                },
                {
                    "app_label": "dcim", "model": "device",
                    "rest_api_endpoint": "/api/dcim/devices/",
                    "features": ["custom-fields", "tags"]
                }
            ]),
        )
    }

    /// one `asset_tag` field carrying *both* content types, which is how both
    /// vendors model a field attached to more than one type.
    fn mock_shared_custom_field(server: &MockServer, current: serde_json::Value) -> Mock<'_> {
        let mut field = json!({
            "id": EXISTING_FIELD_ID,
            "name": "asset_tag",
            "object_types": ["dcim.site", "dcim.device"],
            "type": {"value": "text", "label": "Text"},
        });
        let (Some(field), Some(current)) = (field.as_object_mut(), current.as_object()) else {
            unreachable!("both are json objects")
        };
        field.extend(current.clone());
        let body = page(json!([field]));
        server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(body);
        })
    }

    /// `asset_tag` declared on both types, each with its own pattern.
    fn schema_declaring_on_both(site_pattern: &str, device_pattern: &str) -> alembic_core::Schema {
        let field = |pattern: &str| alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required: true,
            nullable: false,
            description: Some("asset tag".to_string()),
            format: None,
            pattern: Some(pattern.to_string()),
        };
        let key_field = alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        let type_schema = |pattern: &str| alembic_core::TypeSchema {
            key: std::collections::BTreeMap::from([("slug".to_string(), key_field.clone())]),
            fields: std::collections::BTreeMap::from([("asset_tag".to_string(), field(pattern))]),
        };
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                ("dcim.site".to_string(), type_schema(site_pattern)),
                ("dcim.device".to_string(), type_schema(device_pattern)),
            ]),
        }
    }

    // one backend field serving two content types is patched once, not once per
    // type, and the run reports both declarations it answered.
    #[tokio::test]
    async fn ensure_schema_patches_a_shared_field_once() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_two_object_types(&server);
        let _fields = mock_shared_custom_field(
            &server,
            json!({"required": true, "description": "", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({
                    "description": "asset tag",
                    "validation_regex": "^ASSET-",
                }));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .ensure_schema(&schema_declaring_on_both("^ASSET-", "^ASSET-"))
            .await
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.device.asset_tag: description \"\" -> \"asset tag\", validation_regex \"\" -> \"^ASSET-\"".to_string(),
                "dcim.site.asset_tag: description \"\" -> \"asset tag\", validation_regex \"\" -> \"^ASSET-\"".to_string(),
            ],
        );
        cf_patch.assert_calls(1);
    }

    // ipaddress is a multi-word model at `ipam/ip-addresses/`. the tests below
    // guard custom-field lookup and `object_types` posting, which netbox keys
    // by the django content type `ipam.ipaddress`. `fields` holds only the
    // non-key fields under test.
    fn ip_address_schema(fields: &[&str]) -> alembic_core::Schema {
        let string_field = || alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required: false,
            nullable: true,
            description: None,
            format: None,
            pattern: None,
        };
        let field_map: std::collections::BTreeMap<String, alembic_core::FieldSchema> = fields
            .iter()
            .map(|name| (name.to_string(), string_field()))
            .collect();
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "ipam.ipaddress".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "address".to_string(),
                        string_field(),
                    )]),
                    fields: field_map,
                },
            )]),
        }
    }

    // write: a custom field on a multi-word model must be nested under
    // `custom_fields`, not sent as a top-level body field (which netbox silently
    // drops, so the field never converges and every plan re-updates it).
    #[tokio::test]
    async fn write_nests_custom_field_on_multi_word_model() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "ipam",
                "model": "ipaddress",
                "rest_api_endpoint": "/api/ipam/ip-addresses/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        // criticality is a custom field on the content type `ipam.ipaddress`.
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([{
                "name": "criticality",
                "object_types": ["ipam.ipaddress"],
                "type": {}
            }])));
        });
        // the create must nest criticality under `custom_fields`.
        let create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/ipam/ip-addresses/")
                .json_body_includes(r#"{"custom_fields": {"criticality": "high"}}"#);
            then.status(201)
                .json_body(json!({ "id": 5, "address": "10.0.0.1/32" }));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("ipam.ipaddress"),
            desired: obj(
                uid(1),
                "ipam.ipaddress",
                key("address", json!("10.0.0.1/32")),
                json!({ "address": "10.0.0.1/32", "criticality": "high" }),
            ),
        }];

        let report = adapter
            .write(
                &ip_address_schema(&["address", "criticality"]),
                &ops,
                &state,
            )
            .await
            .unwrap();
        assert_eq!(report.applied.len(), 1);
        create.assert_calls(1);
    }

    // provision: creating a custom field on a multi-word model posts its
    // object_types as the django content type (`ipam.ipaddress`).
    #[tokio::test]
    async fn ensure_schema_posts_content_type_for_multi_word_model() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "ipam",
                "model": "ipaddress",
                "rest_api_endpoint": "/api/ipam/ip-addresses/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        mock_native_fields_from_options(&server, "/api/ipam/ip-addresses/", &["address"]);
        // the create must carry object_types in the content-type form.
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(r#"{"object_types": ["ipam.ipaddress"]}"#);
            then.status(201).json_body(json!({
                "id": 1,
                "name": "criticality",
                "object_types": ["ipam.ipaddress"],
                "type": {"value": "text", "label": "Text"}
            }));
        });

        let report = adapter
            .ensure_schema(&ip_address_schema(&["criticality"]))
            .await
            .unwrap();
        assert_eq!(
            report.created_fields,
            vec!["ipam.ipaddress.criticality".to_string()]
        );
        cf_create.assert_calls(1);
    }

    const EXISTING_OBJECT_TYPE_ID: u64 = 42;
    const EXISTING_OBJECT_FIELD_ID: u64 = 100;

    /// the four provision reads holding an existing `custom.asset` custom object
    /// type with its key `name` and an `owner` field whose converged properties
    /// are `current`.
    fn mock_existing_custom_object_field(server: &MockServer, current: serde_json::Value) {
        let _object_types = mock_site_object_type(server);
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _types = mock_list(
            server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([{
                "id": EXISTING_OBJECT_TYPE_ID,
                "name": "custom_asset",
                "description": "alembic custom object for custom.asset",
                "object_type_name": "custom_objects.custom_asset",
            }]),
        );
        let mut owner = json!({
            "id": EXISTING_OBJECT_FIELD_ID,
            "custom_object_type": EXISTING_OBJECT_TYPE_ID,
            "name": "owner",
        });
        let (Some(owner), Some(current)) = (owner.as_object_mut(), current.as_object()) else {
            unreachable!("both are json objects")
        };
        owner.extend(current.clone());
        let _fields = mock_list(
            server,
            "/api/plugins/custom-objects/custom-object-type-fields/",
            json!([
                {
                    "id": 99,
                    "custom_object_type": EXISTING_OBJECT_TYPE_ID,
                    "name": "name",
                    "required": true,
                    "description": "",
                    "validation_regex": "",
                },
                owner,
            ]),
        );
    }

    /// `custom.asset`: a `name` key and an `owner` field carrying the declaration.
    fn custom_asset_schema(
        pattern: Option<&str>,
        description: Option<&str>,
        required: bool,
    ) -> alembic_core::Schema {
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "custom.asset".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([(
                        "owner".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required,
                            nullable: !required,
                            description: description.map(str::to_string),
                            format: None,
                            pattern: pattern.map(str::to_string),
                        },
                    )]),
                },
            )]),
        }
    }

    /// a backend custom object type whose recorded name is `recorded`, under the
    /// netbox type name `custom_name`, carrying a `name` and an `owner` field.
    fn mock_custom_object_type_recorded_as(server: &MockServer, custom_name: &str, recorded: &str) {
        let _object_types = mock_site_object_type(server);
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _types = mock_list(
            server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([{
                "id": EXISTING_OBJECT_TYPE_ID,
                "name": custom_name,
                "description": format!("alembic custom object for {recorded}"),
                "object_type_name": format!("custom_objects.{custom_name}"),
            }]),
        );
        let _fields = mock_list(
            server,
            "/api/plugins/custom-objects/custom-object-type-fields/",
            json!([
                {
                    "id": 99,
                    "custom_object_type": EXISTING_OBJECT_TYPE_ID,
                    "name": "name",
                    "required": true,
                    "description": "",
                    "validation_regex": "",
                },
                {
                    "id": EXISTING_OBJECT_FIELD_ID,
                    "custom_object_type": EXISTING_OBJECT_TYPE_ID,
                    "name": "owner",
                    "required": false,
                    "description": "",
                    "validation_regex": "",
                },
            ]),
        );
    }

    /// the same schema as `custom_asset_schema`, under an arbitrary type name.
    fn custom_object_schema(type_name: &str, pattern: Option<&str>) -> alembic_core::Schema {
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                type_name.to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([(
                        "owner".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: false,
                            nullable: true,
                            description: None,
                            format: None,
                            pattern: pattern.map(str::to_string),
                        },
                    )]),
                },
            )]),
        }
    }

    // a declaration renamed into the same custom object type name still owns the
    // backend type: converge and delete answer ownership from one index, so a
    // plan cannot patch a field and delete it in the same run.
    #[tokio::test]
    async fn a_renamed_declaration_keeps_the_custom_object_type_it_owns() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        // recorded under the old spelling; both normalise to `custom_asset_tag`.
        mock_custom_object_type_recorded_as(&server, "custom_asset_tag", "custom.asset_tag");

        let preview = adapter
            .preview_schema(&custom_object_schema("custom.asset.tag", Some("^ops-")))
            .await
            .unwrap()
            .expect("netbox previews");

        assert!(
            preview.deleted_object_types.is_empty(),
            "the type its own declaration still claims was planned for deletion: {:?}",
            preview.deleted_object_types
        );
        assert!(
            preview.deleted_object_fields.is_empty(),
            "a field the same plan patches was planned for deletion: {:?}",
            preview.deleted_object_fields
        );
        assert_eq!(
            preview.updated_object_fields,
            vec!["custom.asset.tag.owner: validation_regex \"\" -> \"^ops-\"".to_string()],
            "the update must be reported under the declared name"
        );
    }

    // the fields of a custom object type alembic itself provisioned converge like
    // the native ones: only the declared properties, patched by field id.
    #[tokio::test]
    async fn ensure_schema_converges_an_existing_custom_object_field() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_existing_custom_object_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        let field_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/");
            then.status(201).json_body(json!({ "id": 101 }));
        });
        let field_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!(
                    "/api/plugins/custom-objects/custom-object-type-fields/{EXISTING_OBJECT_FIELD_ID}/"
                ))
                .json_body(json!({
                    "required": true,
                    "description": "who owns it",
                    "validation_regex": "^ops-",
                }));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .ensure_schema(&custom_asset_schema(
                Some("^ops-"),
                Some("who owns it"),
                true,
            ))
            .await
            .unwrap();

        assert_eq!(
            report.updated_object_fields,
            vec![
                "custom.asset.owner: required false -> true, description \"\" -> \"who owns it\", validation_regex \"\" -> \"^ops-\"".to_string(),
            ],
        );
        assert!(report.created_object_fields.is_empty());
        field_patch.assert_calls(1);
        field_create.assert_calls(0);
    }

    /// two custom types, each with a `name` key and an `owner` field carrying a `pattern:`.
    fn two_custom_types(a: &str, b: &str) -> alembic_core::Schema {
        let type_schema = |pattern: &str| alembic_core::TypeSchema {
            key: std::collections::BTreeMap::from([(
                "name".to_string(),
                alembic_core::FieldSchema {
                    r#type: alembic_core::FieldType::String,
                    required: true,
                    nullable: false,
                    description: None,
                    format: None,
                    pattern: None,
                },
            )]),
            fields: std::collections::BTreeMap::from([(
                "owner".to_string(),
                alembic_core::FieldSchema {
                    r#type: alembic_core::FieldType::String,
                    required: false,
                    nullable: true,
                    description: None,
                    format: None,
                    pattern: Some(pattern.to_string()),
                },
            )]),
        };
        alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (a.to_string(), type_schema("^ops-")),
                (b.to_string(), type_schema("^dev-")),
            ]),
        }
    }

    // `custom_object_type_name` lowercases and collapses non-alphanumeric runs, so
    // two declared names can reach one backend type and both then write its fields.
    #[tokio::test]
    async fn ensure_schema_refuses_two_type_names_that_collapse_together() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_existing_custom_object_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        let type_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-types/");
            then.status(201)
                .json_body(json!({ "id": EXISTING_OBJECT_TYPE_ID, "name": "custom_asset" }));
        });
        let field_patch = server.mock(|when, then| {
            when.method(PATCH).path(format!(
                "/api/plugins/custom-objects/custom-object-type-fields/{EXISTING_OBJECT_FIELD_ID}/"
            ));
            then.status(200).json_body(json!({}));
        });

        let schema = two_custom_types("custom.asset", "custom-asset");
        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("custom_asset"), "{err}");
        assert!(err.contains("custom.asset"), "{err}");
        assert!(err.contains("custom-asset"), "{err}");
        // the preview refuses the same inventory, so a plan cannot pass what an
        // apply would reject.
        assert!(adapter.preview_schema(&schema).await.is_err());
        type_create.assert_calls(0);
        field_patch.assert_calls(0);
    }

    /// the reads a `read` or `write` over custom object types starts from: no
    /// native type matches, and the plugin lists nothing.
    fn mock_custom_object_registry(server: &MockServer) {
        let _object_types = mock_site_object_type(server);
        let _types = mock_list(
            server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _tags = server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/tags/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });
    }

    fn custom_object_rows<'a>(server: &'a MockServer, custom_name: &str) -> Mock<'a> {
        server.mock(|when, then| {
            when.method(GET)
                .path(format!("/api/plugins/custom-objects/{custom_name}/"))
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200)
                .json_body(page(json!([{"id": 7, "name": "only-one-row"}])));
        })
    }

    /// a create for `type_name`, with the endpoint it posts to mocked.
    fn create_custom_object(
        server: &MockServer,
        id: u128,
        type_name: &str,
        custom_name: &str,
    ) -> Op {
        let _create = server.mock(|when, then| {
            when.method(POST)
                .path(format!("/api/plugins/custom-objects/{custom_name}/"));
            then.status(201)
                .json_body(json!({"id": 7, "name": "only-one-row"}));
        });
        Op::Create {
            uid: uid(id),
            type_name: TypeName::new(type_name),
            desired: obj(
                uid(id),
                type_name,
                key("name", json!("only-one-row")),
                json!({"owner": "ops-1"}),
            ),
        }
    }

    // one backend row would otherwise be observed once under each declared name.
    #[tokio::test]
    async fn read_refuses_two_type_names_that_collapse_together() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_custom_object_registry(&server);
        let rows = custom_object_rows(&server, "custom_asset_tag");

        let schema = two_custom_types("custom.asset_tag", "custom.asset.tag");
        let err = adapter
            .read(&schema, &[], &state)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("custom_asset_tag"), "{err}");
        assert!(err.contains("custom.asset_tag"), "{err}");
        assert!(err.contains("custom.asset.tag"), "{err}");
        rows.assert_calls(0);
    }

    // the control: distinct names still observe and apply.
    #[tokio::test]
    async fn two_custom_types_with_distinct_names_read_and_write() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_custom_object_registry(&server);
        let assets = custom_object_rows(&server, "custom_asset");
        let racks = custom_object_rows(&server, "custom_rack");

        let schema = two_custom_types("custom.asset", "custom.rack");
        let observed = adapter.read(&schema, &[], &state).await.unwrap();
        assert_eq!(observed.len(), 2);
        assets.assert_calls(1);
        racks.assert_calls(1);

        let ops = vec![
            create_custom_object(&server, 1, "custom.asset", "custom_asset"),
            create_custom_object(&server, 2, "custom.rack", "custom_rack"),
        ];
        let report = adapter.write(&schema, &ops, &state).await.unwrap();
        assert_eq!(report.applied.len(), 2);
    }

    /// a field that references a custom object type names it as the plugin does, whether this
    /// run created the type (`custom.rack`) or someone else did meanwhile (`custom.asset`),
    /// which is then not reported as created.
    #[tokio::test]
    async fn a_custom_object_field_names_the_type_the_plugin_reports() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let types = "/api/plugins/custom-objects/custom-object-types/";
        let fields = "/api/plugins/custom-objects/custom-object-type-fields/";
        let _object_types = mock_site_object_type(&server);
        let _custom_fields = mock_list(&server, "/api/extras/custom-fields/", json!([]));
        let first_fetch = std::sync::atomic::AtomicBool::new(true);
        let _no_types = server.mock(|when, then| {
            when.method(GET)
                .path(types)
                .is_true(move |_| first_fetch.swap(false, std::sync::atomic::Ordering::SeqCst));
            then.status(200).json_body(page(json!([])));
        });
        let asset = json!({ "id": 1, "name": "custom_asset", "object_type_name": "plugin.table1" });
        let rack = json!({ "id": 2, "name": "custom_rack", "object_type_name": "plugin.table2" });
        let _types = mock_list(&server, types, json!([asset]));
        let _no_fields = mock_list(&server, fields, json!([]));
        for (name, status, answer) in [
            ("custom_asset", 400, json!({ "name": ["already exists"] })),
            ("custom_rack", 201, rack),
        ] {
            server.mock(|when, then| {
                when.method(POST)
                    .path(types)
                    .json_body_includes(json!({ "name": name }).to_string());
                then.status(status).json_body(answer);
            });
        }
        let peers = [(1, "table2"), (2, "table1")].map(|(custom_object_type, model)| {
            let field = json!({
                "custom_object_type": custom_object_type,
                "name": "peer",
                "app_label": "plugin",
                "model": model,
            });
            server.mock(|when, then| {
                when.method(POST)
                    .path(fields)
                    .json_body_includes(field.to_string());
                then.status(201).json_body(json!({ "id": 10 }));
            })
        });
        let _other_fields = server.mock(|when, then| {
            when.method(POST).path(fields);
            then.status(201).json_body(json!({ "id": 11 }));
        });

        let mut schema = two_custom_types("custom.asset", "custom.rack");
        for (type_name, target) in [
            ("custom.asset", "custom.rack"),
            ("custom.rack", "custom.asset"),
        ] {
            let fields = &mut schema.types.get_mut(type_name).unwrap().fields;
            let peer = alembic_core::FieldSchema {
                r#type: alembic_core::FieldType::Ref {
                    target: target.to_string(),
                },
                pattern: None,
                ..fields["owner"].clone()
            };
            fields.insert("peer".to_string(), peer);
        }
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(report.created_object_types, ["custom.rack"]);
        for peer in peers {
            peer.assert_calls(1);
        }
    }

    #[tokio::test]
    async fn a_reference_to_a_custom_object_names_the_type_the_plugin_reports() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let mut state = StateStore::load(dir.path().join("state.json")).unwrap();
        state.set_backend_id(TypeName::new("custom.asset"), uid(1), BackendId::Int(7));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "ipam",
                "model": "ipaddress",
                "rest_api_endpoint": "/api/ipam/ip-addresses/",
            }]),
        );
        let _types = mock_list(
            &server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([{ "id": 1, "name": "custom_asset", "object_type_name": "plugin.table1" }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/ipam/ip-addresses/")
                .json_body(json!({
                    "address": "10.0.0.1/32",
                    "assigned_object_type": "plugin.table1",
                    "assigned_object_id": 7,
                }));
            then.status(201).json_body(json!({ "id": 5 }));
        });

        let mut schema = ip_address_schema(&["address", "assigned_object"]);
        let address = schema.types.get_mut("ipam.ipaddress").unwrap();
        address.fields.get_mut("assigned_object").unwrap().r#type = alembic_core::FieldType::Ref {
            target: "custom.asset".to_string(),
        };
        schema
            .types
            .extend(custom_asset_schema(None, None, false).types);
        let ops = [Op::Create {
            uid: uid(2),
            type_name: TypeName::new("ipam.ipaddress"),
            desired: obj(
                uid(2),
                "ipam.ipaddress",
                key("address", json!("10.0.0.1/32")),
                json!({ "address": "10.0.0.1/32", "assigned_object": uid(1).to_string() }),
            ),
        }];
        adapter.write(&schema, &ops, &state).await.unwrap();
        create.assert_calls(1);
    }

    // the guard is about two declared names colliding, not about declaring two
    // custom types.
    #[tokio::test]
    async fn two_custom_types_with_distinct_names_provision() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _types = mock_list(
            &server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([]),
        );
        let _fields = mock_list(
            &server,
            "/api/plugins/custom-objects/custom-object-type-fields/",
            json!([]),
        );
        let type_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-types/");
            then.status(201)
                .json_body(json!({ "id": EXISTING_OBJECT_TYPE_ID, "name": "custom_asset" }));
        });
        let field_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/");
            then.status(201)
                .json_body(json!({ "id": EXISTING_OBJECT_FIELD_ID }));
        });

        let report = adapter
            .ensure_schema(&two_custom_types("custom.asset", "custom.rack"))
            .await
            .unwrap();

        assert_eq!(
            report.created_object_types,
            vec!["custom.asset".to_string(), "custom.rack".to_string()]
        );
        type_create.assert_calls(2);
        field_create.assert_calls(4);
    }

    // additive-only: a property the schema does not declare keeps what the
    // backend holds. the matcher is an exact body, so an extra key goes red.
    #[tokio::test]
    async fn ensure_schema_does_not_blank_an_undeclared_object_property() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_existing_custom_object_field(
            &server,
            json!({
                "required": true,
                "description": "written by an operator",
                "validation_regex": "",
            }),
        );
        let field_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!(
                    "/api/plugins/custom-objects/custom-object-type-fields/{EXISTING_OBJECT_FIELD_ID}/"
                ))
                .json_body(json!({"validation_regex": "^ops-"}));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .ensure_schema(&custom_asset_schema(Some("^ops-"), None, false))
            .await
            .unwrap();

        assert_eq!(
            report.updated_object_fields,
            vec!["custom.asset.owner: validation_regex \"\" -> \"^ops-\"".to_string()],
        );
        field_patch.assert_calls(1);
    }

    // a declared description has to reach the create too, or convergence could
    // never patch it onto a field alembic wrote itself.
    #[tokio::test]
    async fn ensure_schema_creates_a_custom_object_field_with_its_description() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _types = mock_list(
            &server,
            "/api/plugins/custom-objects/custom-object-types/",
            json!([]),
        );
        let _fields = mock_list(
            &server,
            "/api/plugins/custom-objects/custom-object-type-fields/",
            json!([]),
        );
        let _type_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-types/");
            then.status(201)
                .json_body(json!({ "id": EXISTING_OBJECT_TYPE_ID, "name": "custom_asset" }));
        });
        let field_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/")
                .json_body_includes(r#"{"name": "owner", "description": "who owns it"}"#);
            then.status(201).json_body(json!({ "id": 101 }));
        });
        // the key field's create, which carries no description.
        let _key_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/");
            then.status(201).json_body(json!({ "id": 102 }));
        });

        adapter
            .ensure_schema(&custom_asset_schema(None, Some("who owns it\n"), false))
            .await
            .unwrap();

        field_create.assert_calls(1);
    }

    /// netbox drops the whitespace around a description, such as the newline that ends a yaml
    /// block, so the field holds what is declared.
    #[tokio::test]
    async fn a_custom_object_field_needs_no_update_for_the_whitespace_around_its_description() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        mock_existing_custom_object_field(
            &server,
            json!({"required": false, "description": "who owns it", "validation_regex": ""}),
        );

        let preview = adapter
            .preview_schema(&custom_asset_schema(None, Some(" who owns it\n"), false))
            .await
            .unwrap()
            .expect("netbox previews");

        assert!(preview.updated_object_fields.is_empty(), "{preview:?}");
    }

    #[tokio::test]
    async fn preview_schema_rejects_an_invalid_custom_object_field_name() {
        // netbox rejects a custom-object field name outside [A-Za-z0-9_] at
        // provision time, so the preview must error on it exactly as
        // `ensure_schema` would, not report a create that apply then refuses.
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _custom_object_types = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-types/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });
        let _custom_object_fields = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-type-fields/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });
        let type_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-types/");
            then.status(201)
                .json_body(json!({ "id": 42, "name": "custom-asset" }));
        });
        let field_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/");
            then.status(201).json_body(json!({ "id": 100 }));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([(
                "custom.asset".to_string(),
                alembic_core::TypeSchema {
                    key: std::collections::BTreeMap::from([(
                        "name".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: true,
                            nullable: false,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                    fields: std::collections::BTreeMap::from([(
                        "mgmt-vlan".to_string(),
                        alembic_core::FieldSchema {
                            r#type: alembic_core::FieldType::String,
                            required: false,
                            nullable: true,
                            description: None,
                            format: None,
                            pattern: None,
                        },
                    )]),
                },
            )]),
        };

        let err = adapter
            .preview_schema(&schema)
            .await
            .expect_err("preview must reject a field name apply would reject");
        assert!(
            err.to_string().contains("invalid custom object field name"),
            "unexpected error: {err}"
        );
        // a schema netbox will refuse, not a preview that could not run: plan
        // tells the two apart by this kind.
        assert!(
            err.chain().any(|cause| matches!(
                cause.downcast_ref::<alembic_adapter_sdk::AdapterApplyError>(),
                Some(alembic_adapter_sdk::AdapterApplyError::SchemaMismatch { .. })
            )),
            "unexpected error kind: {err:#}"
        );
        assert_eq!(type_create.calls(), 0, "preview must not create types");
        assert_eq!(field_create.calls(), 0, "preview must not create fields");
    }

    fn string_field(required: bool) -> alembic_core::FieldSchema {
        alembic_core::FieldSchema {
            r#type: alembic_core::FieldType::String,
            required,
            nullable: !required,
            description: None,
            format: None,
            pattern: None,
        }
    }

    fn simple_type_schema(key: &[&str], fields: &[&str]) -> alembic_core::TypeSchema {
        alembic_core::TypeSchema {
            key: key
                .iter()
                .map(|name| (name.to_string(), string_field(true)))
                .collect(),
            fields: fields
                .iter()
                .map(|name| (name.to_string(), string_field(false)))
                .collect(),
        }
    }

    // against a mock backend with no TOCTOU race, the report `preview_schema`
    // renders must equal the one `ensure_schema` produces (see ProvisionPlan).
    #[tokio::test]
    async fn preview_and_ensure_report_the_same_plan() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        let _custom_object_types = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-types/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });
        let _custom_object_fields = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-type-fields/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([])));
        });
        let cf_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-fields/");
            then.status(201).json_body(json!({
                "id": 1,
                "name": "cf_test",
                "object_types": ["dcim.site"],
                "type": {"value": "text", "label": "Text"}
            }));
        });
        let type_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-types/");
            then.status(201)
                .json_body(json!({ "id": 42, "name": "custom-asset" }));
        });
        let field_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/plugins/custom-objects/custom-object-type-fields/");
            then.status(201).json_body(json!({ "id": 100 }));
        });

        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::from([
                (
                    "dcim.site".to_string(),
                    simple_type_schema(&["slug"], &["cf_test"]),
                ),
                (
                    "custom.asset".to_string(),
                    simple_type_schema(&["name"], &["owner"]),
                ),
            ]),
        };

        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert_eq!(cf_create.calls(), 0, "preview must not write custom fields");
        assert_eq!(type_create.calls(), 0, "preview must not create types");
        assert_eq!(field_create.calls(), 0, "preview must not create fields");
        let ensure = adapter.ensure_schema(&schema).await.unwrap();
        cf_create.assert_calls(1);
        type_create.assert_calls(1);

        // serde equality pins every report field without ProvisionReport: PartialEq.
        assert_eq!(
            serde_json::to_value(&preview).unwrap(),
            serde_json::to_value(&ensure).unwrap(),
            "preview must report exactly what ensure provisions"
        );
        assert_eq!(
            preview.created_fields,
            vec!["dcim.site.cf_test".to_string()]
        );
        assert_eq!(
            preview.created_object_types,
            vec!["custom.asset".to_string()]
        );
        let mut object_fields = preview.created_object_fields.clone();
        object_fields.sort();
        assert_eq!(object_fields, ["custom.asset.name", "custom.asset.owner"]);
    }

    // the delete branch (a still-present alembic-owned custom type/field the
    // schema no longer declares) is exercised by neither the create tests nor the
    // originals; preview and ensure must agree on it too.
    #[tokio::test]
    async fn preview_and_ensure_report_the_same_deletes() {
        use httpmock::Method::DELETE;

        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let _object_types = mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "dcim",
                "model": "site",
                "rest_api_endpoint": "/api/dcim/sites/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _custom_object_types = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-types/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([{
                "id": 42,
                "name": "custom_legacy",
                "description": "alembic custom object for custom.legacy"
            }])));
        });
        let _custom_object_fields = server.mock(|when, then| {
            when.method(GET)
                .path("/api/plugins/custom-objects/custom-object-type-fields/")
                .query_param("limit", "200")
                .query_param("offset", "0");
            then.status(200).json_body(page(json!([{
                "id": 100,
                "custom_object_type": 42,
                "name": "old_field"
            }])));
        });
        let field_delete = server.mock(|when, then| {
            when.method(DELETE)
                .path("/api/plugins/custom-objects/custom-object-type-fields/100/");
            then.status(204);
        });
        let type_delete = server.mock(|when, then| {
            when.method(DELETE)
                .path("/api/plugins/custom-objects/custom-object-types/42/");
            then.status(204);
        });

        // the schema declares nothing, so the alembic-owned custom.legacy type and
        // its field are both stale.
        let schema = alembic_core::Schema {
            types: std::collections::BTreeMap::new(),
        };

        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert_eq!(
            field_delete.calls(),
            0,
            "preview must not delete custom object fields"
        );
        assert_eq!(
            type_delete.calls(),
            0,
            "preview must not delete custom object types"
        );

        let ensure = adapter.ensure_schema(&schema).await.unwrap();
        assert_eq!(field_delete.calls(), 1, "ensure deletes the stale field");
        assert_eq!(type_delete.calls(), 1, "ensure deletes the stale type");

        assert_eq!(
            serde_json::to_value(&preview).unwrap(),
            serde_json::to_value(&ensure).unwrap(),
            "preview must report exactly what ensure deletes"
        );
        assert_eq!(
            preview.deleted_object_fields,
            vec!["custom.legacy.old_field".to_string()]
        );
        assert_eq!(
            preview.deleted_object_types,
            vec!["custom.legacy".to_string()]
        );
    }

    /// an `ipam.prefix` that declares a `site` ref, the relation netbox 4.2
    /// replaced with `scope` (#459).
    fn prefix_with_site_schema() -> alembic_core::Schema {
        serde_json::from_value(json!({
            "types": {
                "ipam.prefix": {
                    "key": { "prefix": { "type": "prefix" } },
                    "fields": {
                        "prefix": { "type": "prefix" },
                        "site": { "type": "ref", "target": "dcim.site" }
                    }
                },
                "dcim.site": {
                    "key": { "slug": { "type": "slug" } },
                    "fields": { "slug": { "type": "slug" } }
                }
            }
        }))
        .unwrap()
    }

    /// the backend of `prefix_with_site_schema`, whose custom field listing is returned.
    fn mock_prefix_backend(server: &MockServer, custom_fields: serde_json::Value) -> Mock<'_> {
        mock_prefix_backend_with_features(server, custom_fields, &["custom-fields", "tags"])
    }

    fn mock_prefix_backend_with_features<'a>(
        server: &'a MockServer,
        custom_fields: serde_json::Value,
        features: &[&str],
    ) -> Mock<'a> {
        mock_list(
            server,
            "/api/core/object-types/",
            json!([
                {
                    "app_label": "ipam",
                    "model": "prefix",
                    "rest_api_endpoint": "/api/ipam/prefixes/",
                    "features": features
                },
                {
                    "app_label": "dcim",
                    "model": "site",
                    "rest_api_endpoint": "/api/dcim/sites/",
                    "features": features
                }
            ]),
        );
        // any query: the listing pages at 200, the native-field sample at 1.
        server.mock(|when, then| {
            when.method(GET).path("/api/ipam/prefixes/");
            then.status(200).json_body(page(json!([])));
        });
        server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(custom_fields));
        })
    }

    fn mock_prefix_options(server: &MockServer, fields: &[&str]) {
        let post: serde_json::Map<String, serde_json::Value> = fields
            .iter()
            .map(|field| ((*field).to_string(), json!({})))
            .collect();
        server.mock(|when, then| {
            when.method(httpmock::Method::OPTIONS)
                .path("/api/ipam/prefixes/");
            then.status(200)
                .json_body(json!({ "name": "Prefix List", "actions": { "POST": post } }));
        });
    }

    async fn read_prefixes(adapter: &NetBoxAdapter) -> anyhow::Result<()> {
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        adapter
            .read(
                &prefix_with_site_schema(),
                &[TypeName::new("ipam.prefix")],
                &state,
            )
            .await
            .map(|_| ())
    }

    #[tokio::test]
    async fn read_refuses_a_declared_ref_the_type_does_not_have() {
        let server = MockServer::start();
        // a custom field of that name on another type does not hold the ref.
        mock_prefix_backend(
            &server,
            json!([{ "id": 3, "name": "site", "object_types": ["dcim.site"], "type": {} }]),
        );
        mock_prefix_options(
            &server,
            &["prefix", "scope", "scope_type", "scope_id", "vrf"],
        );
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let err = read_prefixes(&adapter).await.unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("ipam.prefix has no field site: netbox "),
            "{message}"
        );
    }

    #[tokio::test]
    async fn read_accepts_a_declared_ref_the_type_has() {
        let server = MockServer::start();
        let custom_fields = mock_prefix_backend(&server, json!([]));
        mock_prefix_options(&server, &["prefix", "site"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        read_prefixes(&adapter).await.unwrap();
        custom_fields.assert_calls(0);
    }

    #[tokio::test]
    async fn read_accepts_a_declared_ref_held_by_a_custom_field() {
        let server = MockServer::start();
        mock_prefix_backend(
            &server,
            json!([{
                "id": 3,
                "name": "site",
                "object_types": ["ipam.prefix"],
                "type": {"value": "object", "label": "Object"},
            }]),
        );
        mock_prefix_options(&server, &["prefix", "scope"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        read_prefixes(&adapter).await.unwrap();
    }

    // however many types need them, the custom fields are listed once.
    #[tokio::test]
    async fn read_lists_the_custom_fields_once() {
        let server = MockServer::start();
        let custom_fields = mock_prefix_backend(
            &server,
            json!([{
                "id": 3,
                "name": "site",
                "object_types": ["dcim.site", "ipam.prefix"],
                "type": {},
            }]),
        );
        mock_prefix_options(&server, &["prefix"]);
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["slug"]);
        mock_list(&server, "/api/dcim/sites/", json!([]));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let mut schema = prefix_with_site_schema();
        let site = schema.types["ipam.prefix"].fields["site"].clone();
        let fields = &mut schema.types.get_mut("dcim.site").unwrap().fields;
        fields.insert("site".to_string(), site);
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        adapter.read(&schema, &[], &state).await.unwrap();
        custom_fields.assert_calls(1);
    }

    // provisioning creates the refs of a custom object type, so a read does not
    // judge the ones netbox lacks.
    #[tokio::test]
    async fn read_does_not_judge_the_refs_of_a_custom_object_type() {
        let server = MockServer::start();
        mock_custom_object_registry(&server);
        custom_object_rows(&server, "custom_asset");
        let endpoint = "/api/plugins/custom-objects/custom_asset/";
        mock_native_fields_from_options(&server, endpoint, &["name"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let mut schema = two_custom_types("custom.asset", "custom.rack");
        let fields = &mut schema.types.get_mut("custom.asset").unwrap().fields;
        fields.get_mut("owner").unwrap().r#type = alembic_core::FieldType::Ref {
            target: "custom.rack".to_string(),
        };
        let dir = tempdir().unwrap();
        let state = StateStore::load(dir.path().join("state.json")).unwrap();
        let types = [TypeName::new("custom.asset")];
        adapter.read(&schema, &types, &state).await.unwrap();
    }

    // without OPTIONS metadata the adapter cannot know the type's fields, so it
    // reads as before rather than refusing a field it cannot judge.
    #[tokio::test]
    async fn read_without_options_metadata_does_not_judge_fields() {
        let server = MockServer::start();
        mock_prefix_backend(&server, json!([]));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        read_prefixes(&adapter).await.unwrap();
    }

    // a native column on a type with no objects to sample is still netbox's:
    // provisioning must not create a custom field for it.
    #[tokio::test]
    async fn preview_takes_native_fields_from_options_on_an_empty_endpoint() {
        let server = MockServer::start();
        mock_prefix_backend(&server, json!([]));
        mock_prefix_options(&server, &["prefix", "comments", "is_pool"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let schema: alembic_core::Schema = serde_json::from_value(json!({
            "types": {
                "ipam.prefix": {
                    "key": { "prefix": { "type": "prefix" } },
                    "fields": {
                        "prefix": { "type": "prefix" },
                        "comments": { "type": "string" },
                        "is_pool": { "type": "bool" }
                    }
                }
            }
        }))
        .unwrap();
        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert!(
            preview.created_fields.is_empty(),
            "{:?}",
            preview.created_fields
        );
    }

    /// `ipam.prefix` keyed on `prefix`, declaring a plain `device` it has no
    /// column for.
    fn prefix_declaring_device() -> alembic_core::Schema {
        serde_json::from_value(json!({
            "types": {
                "ipam.prefix": {
                    "key": { "prefix": { "type": "prefix" } },
                    "fields": {
                        "prefix": { "type": "prefix" },
                        "device": { "type": "string" }
                    }
                }
            }
        }))
        .unwrap()
    }

    // with neither OPTIONS metadata nor an object to sample, a declared plain
    // field cannot be judged, so provisioning refuses instead of guessing.
    #[tokio::test]
    async fn preview_refuses_without_options_or_a_sample() {
        let server = MockServer::start();
        mock_prefix_backend(&server, json!([]));
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let err = adapter
            .preview_schema(&prefix_declaring_device())
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("ipam.prefix"), "{message}");
        // the key field is netbox's, whatever the endpoint says.
        assert!(message.contains("so device could be"), "{message}");
    }

    // without OPTIONS metadata a sample still names the type's columns, and a
    // `device` it does not show is provisioned rather than assumed native.
    #[tokio::test]
    async fn preview_provisions_a_field_the_sample_does_not_show() {
        let server = MockServer::start();
        mock_list(
            &server,
            "/api/core/object-types/",
            json!([{
                "app_label": "ipam",
                "model": "prefix",
                "rest_api_endpoint": "/api/ipam/prefixes/",
                "features": ["custom-fields", "tags"]
            }]),
        );
        server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        server.mock(|when, then| {
            when.method(GET)
                .path("/api/ipam/prefixes/")
                .query_param("limit", "1");
            then.status(200)
                .json_body(page(json!([{ "id": 1, "prefix": "10.0.0.0/8" }])));
        });
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let preview = adapter
            .preview_schema(&prefix_declaring_device())
            .await
            .unwrap()
            .unwrap();
        assert!(
            preview
                .created_fields
                .iter()
                .any(|field| field.contains("ipam.prefix.device")),
            "{:?}",
            preview.created_fields
        );
    }

    // netbox 4.x names its model features with underscores (`custom_fields`),
    // as its object-types api reports them; a declared field the type lacks is
    // still provisioned as a custom field.
    #[tokio::test]
    async fn preview_reads_netbox_feature_names() {
        let server = MockServer::start();
        mock_prefix_backend_with_features(&server, json!([]), &["custom_fields", "tags"]);
        mock_prefix_options(&server, &["prefix", "description"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let schema: alembic_core::Schema = serde_json::from_value(json!({
            "types": {
                "ipam.prefix": {
                    "key": { "prefix": { "type": "prefix" } },
                    "fields": {
                        "prefix": { "type": "prefix" },
                        "tier": { "type": "string" }
                    }
                }
            }
        }))
        .unwrap();
        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert_eq!(preview.created_fields, vec!["ipam.prefix.tier".to_string()]);
    }

    const CHOICE_SET_ID: u64 = 11;

    /// `types` each declaring the custom field `tier` as `tier`, keyed by slug.
    fn schema_declaring_tier(types: &[(&str, serde_json::Value)]) -> alembic_core::Schema {
        let types: serde_json::Map<String, serde_json::Value> = types
            .iter()
            .map(|(type_name, tier)| {
                (
                    type_name.to_string(),
                    json!({
                        "key": { "slug": { "type": "string" } },
                        "fields": { "tier": tier }
                    }),
                )
            })
            .collect();
        serde_json::from_value(json!({ "types": types })).unwrap()
    }

    fn tier_enum(values: &[&str]) -> serde_json::Value {
        json!({ "type": "enum", "values": values })
    }

    /// the custom-fields list holding `fields`, plus the sample-object probe.
    fn mock_custom_fields(server: &MockServer, fields: serde_json::Value) {
        let _fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(fields));
        });
        mock_native_fields_from_options(server, "/api/dcim/sites/", &["name", "slug"]);
    }

    /// the choice-sets list holding `sets`.
    fn mock_choice_sets(server: &MockServer, sets: serde_json::Value) -> Mock<'_> {
        server.mock(|when, then| {
            when.method(GET)
                .path("/api/extras/custom-field-choice-sets/");
            then.status(200).json_body(page(sets));
        })
    }

    /// an existing `tier` select on `dcim.site`, using the `tier` choice set.
    fn existing_tier_field() -> serde_json::Value {
        json!({
            "id": EXISTING_FIELD_ID,
            "name": "tier",
            "object_types": ["dcim.site"],
            "type": {"value": "select"},
            "choice_set": {"id": CHOICE_SET_ID, "name": "tier"},
            "required": false,
            "description": "",
            "validation_regex": "",
        })
    }

    fn tier_choice_set(choices: serde_json::Value) -> serde_json::Value {
        json!({"id": CHOICE_SET_ID, "name": "tier", "extra_choices": choices})
    }

    // a declared enum is a `select` over a choice set named after the field,
    // holding the declared values in order, each its own label.
    #[tokio::test]
    async fn ensure_schema_creates_a_choice_set_and_a_select_field() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([]));
        let _sets = mock_choice_sets(&server, json!([]));
        let set_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-field-choice-sets/")
                .json_body(json!({
                    "name": "tier",
                    "extra_choices": [["core", "core"], ["edge", "edge"], ["colo", "colo"]],
                }));
            then.status(201)
                .json_body(tier_choice_set(json!([["core", "core"]])));
        });
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(
                    json!({"name": "tier", "type": "select", "choice_set": CHOICE_SET_ID})
                        .to_string(),
                );
            then.status(201).json_body(existing_tier_field());
        });

        let report = adapter
            .ensure_schema(&schema_declaring_tier(&[(
                "dcim.site",
                tier_enum(&["core", "edge", "colo"]),
            )]))
            .await
            .unwrap();

        assert_eq!(report.created_fields, vec!["dcim.site.tier".to_string()]);
        set_create.assert_calls(1);
        cf_create.assert_calls(1);
    }

    // a `list` of `enum` is a `multiselect` over the same kind of choice set.
    #[tokio::test]
    async fn ensure_schema_creates_a_multiselect_for_a_list_of_enum() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([]));
        let _sets = mock_choice_sets(&server, json!([]));
        let set_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-field-choice-sets/")
                .json_body(json!({
                    "name": "tier",
                    "extra_choices": [["core", "core"], ["edge", "edge"]],
                }));
            then.status(201).json_body(tier_choice_set(json!([])));
        });
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(
                    json!({"type": "multiselect", "choice_set": CHOICE_SET_ID}).to_string(),
                );
            then.status(201).json_body(existing_tier_field());
        });

        let report = adapter
            .ensure_schema(&schema_declaring_tier(&[(
                "dcim.site",
                json!({"type": "list", "item": tier_enum(&["core", "edge"])}),
            )]))
            .await
            .unwrap();

        assert_eq!(report.created_fields, vec!["dcim.site.tier".to_string()]);
        set_create.assert_calls(1);
        cf_create.assert_calls(1);
    }

    // a choice set already named after the field is adopted, not duplicated. it
    // gains the declared values it lacks, and keeps the ones it has, labels and
    // undeclared values included.
    #[tokio::test]
    async fn ensure_schema_adopts_an_existing_choice_set_additively() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([]));
        let _sets = mock_choice_sets(
            &server,
            json!([tier_choice_set(json!([
                ["core", "Core"],
                ["legacy", "legacy"]
            ]))]),
        );
        let set_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-field-choice-sets/");
            then.status(201).json_body(tier_choice_set(json!([])));
        });
        let set_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!(
                    "/api/extras/custom-field-choice-sets/{CHOICE_SET_ID}/"
                ))
                .json_body(json!({
                    "extra_choices": [["core", "Core"], ["legacy", "legacy"], ["edge", "edge"]],
                }));
            then.status(200).json_body(tier_choice_set(json!([])));
        });
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(
                    json!({"type": "select", "choice_set": CHOICE_SET_ID}).to_string(),
                );
            then.status(201).json_body(existing_tier_field());
        });

        let report = adapter
            .ensure_schema(&schema_declaring_tier(&[(
                "dcim.site",
                tier_enum(&["core", "edge"]),
            )]))
            .await
            .unwrap();

        assert_eq!(report.created_fields, vec!["dcim.site.tier".to_string()]);
        set_create.assert_calls(0);
        set_patch.assert_calls(1);
        cf_create.assert_calls(1);
    }

    // an existing select converges additively through its own choice set: the
    // declared value it lacks is added, the undeclared one stays, and the field
    // itself is not patched.
    #[tokio::test]
    async fn ensure_schema_adds_the_choices_an_existing_select_lacks() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([existing_tier_field()]));
        let _sets = mock_choice_sets(
            &server,
            json!([tier_choice_set(json!([
                ["core", "core"],
                ["legacy", "legacy"]
            ]))]),
        );
        let set_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!(
                    "/api/extras/custom-field-choice-sets/{CHOICE_SET_ID}/"
                ))
                .json_body(json!({
                    "extra_choices": [["core", "core"], ["legacy", "legacy"], ["edge", "edge"]],
                }));
            then.status(200).json_body(tier_choice_set(json!([])));
        });
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let report = adapter
            .ensure_schema(&schema_declaring_tier(&[(
                "dcim.site",
                tier_enum(&["core", "edge"]),
            )]))
            .await
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.tier: choices + [\"edge\"]".to_string()],
        );
        assert!(report.created_fields.is_empty());
        set_patch.assert_calls(1);
        cf_patch.assert_calls(0);
    }

    // a select whose set already offers every declared value is left alone.
    #[tokio::test]
    async fn an_agreeing_select_is_not_written() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([existing_tier_field()]));
        let _sets = mock_choice_sets(
            &server,
            json!([tier_choice_set(json!([["edge", "edge"], ["core", "core"]]))]),
        );
        let set_patch = server.mock(|when, then| {
            when.method(PATCH).path(format!(
                "/api/extras/custom-field-choice-sets/{CHOICE_SET_ID}/"
            ));
            then.status(200).json_body(tier_choice_set(json!([])));
        });

        let report = adapter
            .ensure_schema(&schema_declaring_tier(&[(
                "dcim.site",
                tier_enum(&["core", "edge"]),
            )]))
            .await
            .unwrap();

        assert!(report.updated_fields.is_empty());
        set_patch.assert_calls(0);
    }

    // netbox takes a custom field only on a type that lists the feature.
    #[tokio::test]
    async fn a_type_without_the_custom_fields_feature_gets_none() {
        let server = MockServer::start();
        mock_prefix_backend_with_features(&server, json!([]), &["tags"]);
        mock_prefix_options(&server, &["prefix", "description"]);
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();

        let schema = schema_declaring_tier(&[("ipam.prefix", json!({ "type": "string" }))]);
        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert!(preview.is_empty());
    }

    // preview makes ensure's decisions, a new set and an added choice alike,
    // and writes nothing.
    #[tokio::test]
    async fn preview_schema_reports_choice_changes_like_ensure_without_writing() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_site_object_type(&server);
        mock_custom_fields(&server, json!([existing_tier_field()]));
        let _sets = mock_choice_sets(&server, json!([tier_choice_set(json!([["core", "core"]]))]));
        let set_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-field-choice-sets/")
                .json_body_includes(json!({"name": "plane"}).to_string());
            then.status(201)
                .json_body(json!({"id": 12, "name": "plane", "extra_choices": []}));
        });
        let set_patch = server.mock(|when, then| {
            when.method(PATCH).path(format!(
                "/api/extras/custom-field-choice-sets/{CHOICE_SET_ID}/"
            ));
            then.status(200).json_body(tier_choice_set(json!([])));
        });
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(json!({"name": "plane", "choice_set": 12}).to_string());
            then.status(201).json_body(json!({
                "id": 8, "name": "plane", "object_types": ["dcim.site"],
                "type": {"value": "select"}
            }));
        });

        let schema: alembic_core::Schema = serde_json::from_value(json!({
            "types": {
                "dcim.site": {
                    "key": { "slug": { "type": "string" } },
                    "fields": {
                        "tier": tier_enum(&["core", "edge"]),
                        "plane": tier_enum(&["data", "control"]),
                    }
                }
            }
        }))
        .unwrap();

        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert_eq!(preview.created_fields, vec!["dcim.site.plane".to_string()]);
        assert_eq!(
            preview.updated_fields,
            vec!["dcim.site.tier: choices + [\"edge\"]".to_string()],
        );
        set_create.assert_calls(0);
        set_patch.assert_calls(0);
        cf_create.assert_calls(0);

        let report = adapter.ensure_schema(&schema).await.unwrap();
        assert_eq!(report.created_fields, preview.created_fields);
        assert_eq!(report.updated_fields, preview.updated_fields);
        set_create.assert_calls(1);
        set_patch.assert_calls(1);
        cf_create.assert_calls(1);
    }

    // one field name is one choice set, so two types declaring it with
    // different values cannot both be honoured: the run fails naming both,
    // before anything is written, and the preview refuses the same inventory.
    #[tokio::test]
    async fn two_types_declaring_different_choices_are_refused() {
        let server = MockServer::start();
        let adapter = NetBoxAdapter::new(&server.base_url(), "token").unwrap();
        let _object_types = mock_two_object_types(&server);
        let _fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let _sets = mock_choice_sets(&server, json!([]));
        let writes = server.mock(|when, then| {
            when.method(POST);
            then.status(201).json_body(json!({}));
        });

        // the same values in another order disagree too: order is display order.
        let schema = schema_declaring_tier(&[
            ("dcim.site", tier_enum(&["core", "edge"])),
            ("dcim.device", tier_enum(&["edge", "core"])),
        ]);
        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("different choices"), "{err}");
        assert!(err.contains("dcim.site.tier"), "{err}");
        assert!(err.contains("dcim.device.tier"), "{err}");
        assert!(adapter.preview_schema(&schema).await.is_err());
        writes.assert_calls(0);
    }
}
