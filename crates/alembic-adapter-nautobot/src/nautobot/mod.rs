//! nautobot adapter implementation.

mod client;
mod mapping;
mod ops;
mod registry;

use anyhow::Result;
use std::sync::Arc;

use client::NautobotClient;

/// nautobot adapter that maps ir objects to nautobot api calls.
pub struct NautobotAdapter {
    client: Arc<NautobotClient>,
}

impl NautobotAdapter {
    /// create a new adapter with url, token, and state store.
    pub fn new(url: &str, token: &str) -> Result<Self> {
        let client = Arc::new(NautobotClient::new(url, token)?);
        Ok(Self { client })
    }
}

#[cfg(test)]
mod tests {
    use super::NautobotAdapter;
    use alembic_adapter_sdk::{BackendId, FieldChange, Op};
    use alembic_core::{
        FieldSchema, FieldType, JsonMap, Key, Object, Schema, TypeName, TypeSchema, Uid,
    };
    use alembic_engine::{Emitter, Observer, StateStore};
    use httpmock::Method::{DELETE, GET, PATCH, POST};
    use httpmock::{HttpMockRequest, HttpMockResponse, MockServer};
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use tempfile::tempdir;
    use uuid::Uuid;

    fn uid(value: u128) -> Uid {
        Uuid::from_u128(value)
    }

    // an optional string field; key fields reuse this shape.
    fn field(field_type: FieldType) -> FieldSchema {
        FieldSchema {
            r#type: field_type,
            required: false,
            nullable: true,
            description: None,
            format: None,
            pattern: None,
        }
    }

    fn attrs(value: serde_json::Value) -> JsonMap {
        let serde_json::Value::Object(map) = value else {
            panic!("attrs must be a json object");
        };
        map.into_iter().collect::<BTreeMap<_, _>>().into()
    }

    fn key(field: &str, value: serde_json::Value) -> Key {
        Key::from(BTreeMap::from([(field.to_string(), value)]))
    }

    fn page(results: serde_json::Value) -> serde_json::Value {
        json!({
            "count": results.as_array().map(|a| a.len()).unwrap_or(0),
            "next": null,
            "previous": null,
            "results": results,
        })
    }

    // a single dcim.site type, keyed on name, with name + slug fields.
    fn site_schema() -> Schema {
        Schema {
            types: BTreeMap::from([(
                "dcim.site".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                    fields: BTreeMap::from([
                        ("name".to_string(), field(FieldType::String)),
                        ("slug".to_string(), field(FieldType::String)),
                    ]),
                },
            )]),
        }
    }

    // the openapi schema, which is where nautobot.rs takes each model's route
    // from: a route listing `<serializer>` and accepting creates.
    fn mock_routes(server: &MockServer, routes: &[(&str, &str)]) {
        let paths: serde_json::Map<String, serde_json::Value> = routes
            .iter()
            .map(|(route, serializer)| {
                let list = json!({"responses": {"200": {"content": {"application/json": {
                    "schema": {"$ref": format!("#/components/schemas/Paginated{serializer}List")}
                }}}}});
                (format!("/{route}"), json!({"get": list, "post": {}}))
            })
            .collect();
        let _schema = server.mock(|when, then| {
            when.method(GET).path("/api/swagger.json");
            then.status(200).json_body(json!({ "paths": paths }));
        });
    }

    // content-types drives the endpoint registry: "dcim"/"site" -> dcim/sites/.
    fn mock_content_types(server: &MockServer) {
        mock_routes(server, &[("dcim/sites/", "Site")]);
        let _m = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200)
                .json_body(page(json!([{ "app_label": "dcim", "model": "site" }])));
        });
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
            when.method(GET).path(path);
            then.status(200).json_body(page(json!([])));
        });
    }

    const EXISTING_FIELD_ID: &str = "44444444-4444-4444-4444-444444444444";

    /// how nautobot reports a field type, or the empty object a backend that
    /// names none would send.
    fn field_type(field_type: Option<&str>) -> serde_json::Value {
        field_type.map_or_else(|| json!({}), |value| json!({ "value": value }))
    }

    /// the custom-fields list, holding an `asset_tag` on `dcim.site` of
    /// `field_type` whose converged properties are `current`.
    fn mock_typed_custom_field(
        server: &MockServer,
        field_type: Option<&str>,
        current: serde_json::Value,
    ) {
        let mut field = json!({
            "id": EXISTING_FIELD_ID,
            "key": "asset_tag",
            "label": "asset_tag",
            "content_types": ["dcim.site"],
            "type": self::field_type(field_type),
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
    }

    /// the same on a `text` field, which is what every non-enum declaration here
    /// means.
    fn mock_existing_custom_field(server: &MockServer, current: serde_json::Value) {
        mock_typed_custom_field(server, Some("text"), current);
    }

    // content-types for both dcim.site and dcim.device, plus the sample-object
    // probe each native type needs.
    fn mock_two_content_types(server: &MockServer) {
        mock_routes(
            server,
            &[("dcim/sites/", "Site"), ("dcim/devices/", "Device")],
        );
        for path in ["/api/dcim/sites/", "/api/dcim/devices/"] {
            mock_native_fields_from_options(server, path, &["name"]);
        }
        let _m = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200).json_body(page(json!([
                { "app_label": "dcim", "model": "site" },
                { "app_label": "dcim", "model": "device" }
            ])));
        });
    }

    /// one `asset_tag` field carrying *both* content types, which is how both
    /// vendors model a field attached to more than one type.
    fn mock_shared_custom_field(server: &MockServer, current: serde_json::Value) {
        let mut field = json!({
            "id": EXISTING_FIELD_ID,
            "key": "asset_tag",
            "label": "asset_tag",
            "content_types": ["dcim.site", "dcim.device"],
            "type": { "value": "text" },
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
    }

    /// `asset_tag` declared on both types, each with its own pattern.
    fn schema_declaring_on_both(site_pattern: &str, device_pattern: &str) -> Schema {
        let asset_tag = |pattern: &str| FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: Some("asset tag".to_string()),
            format: None,
            pattern: Some(pattern.to_string()),
        };
        let type_schema = |pattern: &str| TypeSchema {
            key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
            fields: BTreeMap::from([("asset_tag".to_string(), asset_tag(pattern))]),
        };
        Schema {
            types: BTreeMap::from([
                ("dcim.site".to_string(), type_schema(site_pattern)),
                ("dcim.device".to_string(), type_schema(device_pattern)),
            ]),
        }
    }

    /// `asset_tag` declared on both types with its own field type and no pattern.
    fn schema_declaring_types_on_both(site: FieldType, device: FieldType) -> Schema {
        let mut schema = schema_declaring_on_both("", "");
        for (type_name, field_type) in [("dcim.site", site), ("dcim.device", device)] {
            let asset_tag = schema
                .types
                .get_mut(type_name)
                .and_then(|type_schema| type_schema.fields.get_mut("asset_tag"))
                .unwrap();
            asset_tag.r#type = field_type;
            asset_tag.pattern = None;
        }
        schema
    }

    fn enum_of(values: &[&str]) -> FieldType {
        FieldType::Enum {
            values: values.iter().map(|value| value.to_string()).collect(),
        }
    }

    /// the choices `EXISTING_FIELD_ID` already offers. a read nests
    /// `custom_field`, unlike the bare id a create posts.
    fn mock_custom_field_choices(server: &MockServer, values: &[&str]) {
        let body = page(json!(values
            .iter()
            .map(|value| json!({
                "id": format!("99999999-9999-9999-9999-{:012}", 0),
                "value": value,
                "custom_field": { "id": EXISTING_FIELD_ID },
            }))
            .collect::<Vec<_>>()));
        let _m = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-field-choices/");
            then.status(200).json_body(body);
        });
    }

    /// a post matching exactly one choice: its value, its weight and the field
    /// it lands on. a post no mock matches 404s, so a value not expected by one
    /// of these fails the run.
    fn expect_choice_post<'a>(
        server: &'a MockServer,
        field_id: &str,
        value: &str,
        weight: usize,
    ) -> httpmock::Mock<'a> {
        let body =
            json!({ "value": value, "weight": weight, "custom_field": field_id }).to_string();
        server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-field-choices/")
                .json_body_includes(&body);
            then.status(201).json_body(json!({ "value": value }));
        })
    }

    /// `dcim.site.asset_tag` declared as `field_type`, agreeing with the backend
    /// on every property a patch converges.
    fn schema_declaring_choices(field_type: FieldType) -> Schema {
        let mut schema = declaring_schema(None, Some("asset tag"), true);
        schema
            .types
            .get_mut("dcim.site")
            .and_then(|type_schema| type_schema.fields.get_mut("asset_tag"))
            .unwrap()
            .r#type = field_type;
        schema
    }

    /// the site type, its native-field probe, an `asset_tag` field of
    /// `field_type` holding `description`, and the choices that field already
    /// offers.
    fn mock_select_backend(
        server: &MockServer,
        field_type: Option<&str>,
        description: &str,
        offering: &[&str],
    ) {
        mock_content_types(server);
        mock_native_fields_from_options(server, "/api/dcim/sites/", &["name", "slug"]);
        mock_typed_custom_field(
            server,
            field_type,
            json!({"required": true, "description": description, "validation_regex": ""}),
        );
        mock_custom_field_choices(server, offering);
    }

    // one backend field serving two content types is patched once, not once per
    // type, and the run reports both declarations it answered.
    #[tokio::test]
    async fn ensure_schema_patches_a_shared_field_once() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_shared_custom_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": "^OLD-"}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({
                    "required": true,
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
                "dcim.device.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"^OLD-\" -> \"^ASSET-\"".to_string(),
                "dcim.site.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"^OLD-\" -> \"^ASSET-\"".to_string(),
            ],
        );
        cf_patch.assert_calls(1);
    }

    // an existing select converges additively: the declared value the field
    // lacks is posted at the weight its declared position implies, and the ones
    // it offers are left alone. a run that died partway through the create's
    // choices resumes here.
    #[tokio::test]
    async fn ensure_schema_posts_only_the_choices_a_select_lacks() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_select_backend(&server, Some("select"), "asset tag", &["gold", "silver"]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });
        let bronze = expect_choice_post(&server, EXISTING_FIELD_ID, "bronze", 300);
        let gold = expect_choice_post(&server, EXISTING_FIELD_ID, "gold", 100);

        let schema = schema_declaring_choices(enum_of(&["gold", "silver", "bronze"]));
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.asset_tag: choices + [\"bronze\"]".to_string()],
        );
        bronze.assert_calls(1);
        gold.assert_calls(0);
        cf_patch.assert_calls(0);
    }

    // a `list` of `enum` is a `multi-select`, whose choices are the same list and
    // converge the same way.
    #[tokio::test]
    async fn ensure_schema_posts_only_the_choices_a_multi_select_lacks() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_select_backend(
            &server,
            Some("multi-select"),
            "asset tag",
            &["gold", "silver"],
        );
        let bronze = expect_choice_post(&server, EXISTING_FIELD_ID, "bronze", 300);

        let schema = schema_declaring_choices(FieldType::List {
            item: Box::new(enum_of(&["gold", "silver", "bronze"])),
        });
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.asset_tag: choices + [\"bronze\"]".to_string()],
        );
        bronze.assert_calls(1);
    }

    // a property and the choices moving together is one patch, one post and one
    // report line: the entry a `None` patch used to skip whole.
    #[tokio::test]
    async fn ensure_schema_patches_and_posts_choices_in_one_entry() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_select_backend(&server, Some("select"), "", &["gold"]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({"description": "asset tag"}));
            then.status(200).json_body(json!({}));
        });
        let silver = expect_choice_post(&server, EXISTING_FIELD_ID, "silver", 200);

        let schema = schema_declaring_choices(enum_of(&["gold", "silver"]));
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.site.asset_tag: description \"\" -> \"asset tag\", choices + [\"silver\"]"
                    .to_string()
            ],
        );
        cf_patch.assert_calls(1);
        silver.assert_calls(1);
    }

    // a field the run creates takes its choices from the create alone: the plan
    // that converges choices only sees fields the backend already had, so the
    // two paths cannot both post.
    #[tokio::test]
    async fn a_created_field_takes_its_choices_from_the_create() {
        const CREATED_FIELD_ID: &str = "55555555-5555-5555-5555-555555555555";
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        // the field exists on dcim.site only, so dcim.device's is created.
        mock_typed_custom_field(
            &server,
            Some("select"),
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        mock_custom_field_choices(&server, &["gold"]);
        let cf_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-fields/");
            then.status(201).json_body(json!({
                "id": CREATED_FIELD_ID,
                "key": "asset_tag",
                "label": "asset_tag",
                "content_types": ["dcim.device"],
                "type": { "value": "select" },
            }));
        });
        let created_gold = expect_choice_post(&server, CREATED_FIELD_ID, "gold", 100);
        let created_silver = expect_choice_post(&server, CREATED_FIELD_ID, "silver", 200);
        let existing_gold = expect_choice_post(&server, EXISTING_FIELD_ID, "gold", 100);
        let existing_silver = expect_choice_post(&server, EXISTING_FIELD_ID, "silver", 200);

        let schema = schema_declaring_types_on_both(
            enum_of(&["gold", "silver"]),
            enum_of(&["gold", "silver"]),
        );
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.created_fields,
            vec!["dcim.device.asset_tag".to_string()],
        );
        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.asset_tag: choices + [\"silver\"]".to_string()],
        );
        cf_create.assert_calls(1);
        created_gold.assert_calls(1);
        created_silver.assert_calls(1);
        existing_silver.assert_calls(1);
        existing_gold.assert_calls(0);
    }

    /// `dcim.site` declaring a single `asset_tag` custom field.
    fn declaring_schema(
        pattern: Option<&str>,
        description: Option<&str>,
        required: bool,
    ) -> Schema {
        Schema {
            types: BTreeMap::from([(
                "dcim.site".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                    fields: BTreeMap::from([(
                        "asset_tag".to_string(),
                        FieldSchema {
                            r#type: FieldType::String,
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

    fn mock_empty_custom_fields(server: &MockServer) {
        let _m = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
    }

    fn state(dir: &std::path::Path) -> StateStore {
        StateStore::load(dir.join("state.json")).unwrap()
    }

    // site_schema plus the tags field the tag tests apply.
    fn tagged_site_schema() -> Schema {
        let mut schema = site_schema();
        schema.types.get_mut("dcim.site").unwrap().fields.insert(
            "tags".to_string(),
            field(FieldType::List {
                item: Box::new(FieldType::String),
            }),
        );
        schema
    }

    fn tagged_site_ops(tags: serde_json::Value) -> Vec<Op> {
        vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1", "slug": "fra1", "tags": tags })),
            )
            .unwrap(),
        }]
    }

    // nautobot's tag serializer requires content_types.
    fn tag_body(id: &str, name: &str) -> serde_json::Value {
        json!({ "id": id, "name": name, "content_types": [] })
    }

    fn mock_site_create(server: &MockServer) {
        let _m = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201).json_body(json!({
                "id": "11111111-1111-1111-1111-111111111111",
                "name": "FRA1",
                "slug": "fra1"
            }));
        });
    }

    #[tokio::test]
    async fn a_bound_read_asks_nautobot_only_for_the_ids_state_holds() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let site_id = "11111111-1111-1111-1111-111111111111";
        // only answers when nautobot is asked for that uuid, so a full listing
        // does not satisfy it.
        let sites = server.mock(|when, then| {
            when.method(GET)
                .path("/api/dcim/sites/")
                .query_param("id", site_id);
            then.status(200).json_body(page(json!([{
                "id": site_id,
                "name": "FRA1",
                "slug": "fra1",
            }])));
        });

        let mut store = state(dir.path());
        store.set_backend_id(
            TypeName::new("dcim.site"),
            uid(1),
            BackendId::String(site_id.to_string()),
        );

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read_bound(&site_schema(), &[TypeName::new("dcim.site")], &store)
            .await
            .unwrap();

        sites.assert();
        assert_eq!(observed.len(), 1);
    }

    /// the ids go in the url, and the uwsgi in nautobot's docker image drops a request past
    /// 4096 bytes. it counts the query twice, as `REQUEST_URI` and as `QUERY_STRING`.
    #[tokio::test]
    async fn a_bound_read_fits_the_request_size_a_stock_nautobot_takes() {
        const BUFFER_SIZE: usize = 4096;
        // the path, the host, the token and what a proxy adds.
        const HEADERS: usize = 1024;

        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let queries = Arc::new(Mutex::new(Vec::new()));
        let asked = Arc::clone(&queries);
        // answers with the sites it is asked for.
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.respond_with(move |request: &HttpMockRequest| {
                let query = request.uri().query().unwrap_or_default().to_string();
                let ids: Vec<String> = request
                    .query_params()
                    .into_iter()
                    .filter_map(|(param, value)| (param == "id").then_some(value))
                    .collect();
                let sites: Vec<_> = ids
                    .iter()
                    .map(|id| json!({ "id": id, "name": id, "slug": id }))
                    .collect();
                asked.lock().unwrap().push((query, ids));
                HttpMockResponse::builder()
                    .status(200)
                    .body(page(json!(sites)).to_string())
                    .build()
            });
        });

        let bound: Vec<String> = (1..=60)
            .map(|n| format!("11111111-1111-1111-1111-{n:012}"))
            .collect();
        let mut store = state(dir.path());
        for (n, id) in (1..).zip(&bound) {
            store.set_backend_id(TypeName::new("dcim.site"), uid(n), id.clone().into());
        }

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read_bound(&site_schema(), &[TypeName::new("dcim.site")], &store)
            .await
            .unwrap();

        let queries = queries.lock().unwrap();
        for (query, ids) in queries.iter() {
            let size = 2 * query.len() + HEADERS;
            assert!(
                size <= BUFFER_SIZE,
                "{} ids make a request of {size} bytes, and uwsgi drops one past {BUFFER_SIZE}",
                ids.len()
            );
        }
        let mut asked: Vec<_> = queries.iter().flat_map(|(_, ids)| ids.clone()).collect();
        asked.sort();
        assert_eq!(asked, bound);
        assert_eq!(observed.len(), bound.len());
    }

    #[tokio::test]
    async fn a_bound_read_skips_a_type_with_no_state_bindings() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        // any method: without a ref to check, its OPTIONS is not read either.
        let sites = server.mock(|when, then| {
            when.path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read_bound(
                &site_schema(),
                &[TypeName::new("dcim.site")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        sites.assert_calls(0);
        assert_eq!(observed.len(), 0);
    }

    // a declared ref the type has no field for fails the read itself, before
    // anything is listed, so a plan never diffs on it.
    #[tokio::test]
    async fn read_refuses_a_declared_ref_the_type_has_no_field_for() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let _options = server.mock(|when, then| {
            when.method(httpmock::Method::OPTIONS)
                .path("/api/dcim/sites/");
            then.status(200)
                .json_body(json!({ "actions": { "POST": { "name": {}, "slug": {} } } }));
        });
        let _custom_fields = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(page(json!([])));
        });
        let sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([])));
        });

        let mut schema = site_schema();
        schema.types.get_mut("dcim.site").unwrap().fields.insert(
            "region".to_string(),
            field(FieldType::Ref {
                target: "dcim.region".to_string(),
            }),
        );
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .read(&schema, &[TypeName::new("dcim.site")], &state(dir.path()))
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("dcim.site has no field region: nautobot "),
            "{err:#}"
        );
        sites.assert_calls(0);
    }

    #[tokio::test]
    async fn observe_reads_objects_and_maps_backend_id() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let site_id = "11111111-1111-1111-1111-111111111111";
        let _sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([{
                "id": site_id,
                "url": "https://nautobot.example.com/api/dcim/sites/11111111-1111-1111-1111-111111111111/",
                "name": "FRA1",
                "slug": "fra1",
            }])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &site_schema(),
                &[TypeName::new("dcim.site")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        assert_eq!(observed.len(), 1);
        let object = observed.objects().next().unwrap();
        assert_eq!(object.attrs.get("name"), Some(&json!("FRA1")));
        // nautobot backend ids are uuid strings, not ints.
        assert_eq!(
            object.backend_id,
            Some(BackendId::String(site_id.to_string()))
        );
    }

    #[tokio::test]
    async fn observe_maps_a_nested_brief_to_the_uid_state_holds() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let [site_id, parent_id] = [21, 22].map(|n| uid(n).to_string());
        let parent = json!({ "id": parent_id, "url": format!("/api/dcim/sites/{parent_id}/") });
        let _sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": site_id, "name": "FRA1", "parent": parent }
            ])));
        });
        let mut state = state(dir.path());
        state.set_backend_id(TypeName::new("dcim.site"), uid(2), parent_id.into());

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(&site_schema(), &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        let site = observed.objects().next().unwrap();
        assert_eq!(site.attrs.get("parent"), Some(&json!(uid(2).to_string())));
    }

    /// a nautobot whose page size is capped below the 200 a read asks for
    /// still hands over every object: the read follows each page's `next` link.
    #[tokio::test]
    async fn observe_follows_next_links_past_a_capped_page_size() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let id = |n: u64| format!("11111111-1111-1111-1111-{n:012}");
        let site = |n: u64| json!({ "id": id(n), "name": format!("site-{n}"), "slug": format!("site-{n}") });
        let next = |offset: u64| {
            json!(format!(
                "{}/api/dcim/sites/?limit=2&offset={offset}",
                server.base_url()
            ))
        };
        // MAX_PAGE_SIZE = 2: two rows a page, each linking the next at the size served.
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

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &site_schema(),
                &[TypeName::new("dcim.site")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        let ids: std::collections::BTreeSet<BackendId> = observed
            .objects()
            .filter_map(|object| object.backend_id.clone())
            .collect();
        assert_eq!(ids, (1..=5).map(|n| BackendId::String(id(n))).collect());
    }

    /// the route is the one nautobot serves the model at; nothing derives it.
    #[tokio::test]
    async fn observe_reads_the_route_nautobot_serves() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_routes(&server, &[("dcim/location-types/", "LocationType")]);
        let _content_types = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200).json_body(page(
                json!([{ "app_label": "dcim", "model": "locationtype" }]),
            ));
        });
        let _location_types = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/location-types/");
            then.status(200).json_body(page(json!([{
                "id": "22222222-2222-2222-2222-222222222222",
                "name": "campus",
            }])));
        });

        let schema = Schema {
            types: BTreeMap::from([(
                "dcim.locationtype".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                    fields: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                },
            )]),
        };
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &schema,
                &[TypeName::new("dcim.locationtype")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        assert_eq!(observed.len(), 1);
        let object = observed.objects().next().unwrap();
        assert_eq!(object.attrs.get("name"), Some(&json!("campus")));
    }

    #[tokio::test]
    async fn observe_lists_only_the_types_it_is_asked_for() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_routes(
            &server,
            &[("dcim/sites/", "Site"), ("dcim/devices/", "Device")],
        );
        let _content_types = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200).json_body(page(json!([
                { "app_label": "dcim", "model": "site" },
                { "app_label": "dcim", "model": "device" },
            ])));
        });
        let [sites, devices] = ["/api/dcim/sites/", "/api/dcim/devices/"].map(|path| {
            server.mock(|when, then| {
                when.method(GET).path(path);
                then.status(200).json_body(page(json!([])));
            })
        });

        let mut schema = site_schema();
        let site = schema.types["dcim.site"].clone();
        schema.types.insert("dcim.device".to_string(), site);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        adapter
            .read(&schema, &[TypeName::new("dcim.site")], &state(dir.path()))
            .await
            .unwrap();

        sites.assert_calls(1);
        devices.assert_calls(0);
    }

    /// a type nautobot reports without a route has nowhere to be read from.
    #[tokio::test]
    async fn observe_refuses_a_nautobot_that_serves_no_type() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_routes(&server, &[]);
        let _content_types = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200)
                .json_body(page(json!([{ "app_label": "dcim", "model": "site" }])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .read(&site_schema(), &[], &state(dir.path()))
            .await
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            "nautobot returned no object types with a route"
        );
    }

    /// without the schema there is no route to read from, and nothing to guess one.
    #[tokio::test]
    async fn observe_fails_when_the_schema_is_unreadable() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let _content_types = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200)
                .json_body(page(json!([{ "app_label": "dcim", "model": "site" }])));
        });
        let sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let read = adapter
            .read(
                &site_schema(),
                &[TypeName::new("dcim.site")],
                &state(dir.path()),
            )
            .await;

        assert!(read.is_err());
        sites.assert_calls(0);
    }

    #[tokio::test]
    async fn apply_creates_object() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "11111111-1111-1111-1111-111111111111";
        let _create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201)
                .json_body(json!({ "id": site_id, "name": "FRA1", "slug": "fra1" }));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1", "slug": "fra1" })),
            )
            .unwrap(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        assert_eq!(
            report.applied[0].backend_id,
            Some(BackendId::String(site_id.to_string()))
        );
    }

    #[tokio::test]
    async fn create_conflict_surfaces_lookup_failure() {
        // a create conflict whose recovery lookup itself fails (here the list
        // returns 500) must surface both: the lookup failure is the real blocker,
        // and the conflict is why there was a lookup.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let _create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(500).body("boom");
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1", "slug": "fra1" })),
            )
            .unwrap(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap_err();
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

    /// only another site is there, so nautobot's reason is the error and nothing is bound.
    #[tokio::test]
    async fn a_refused_create_without_an_object_under_its_key_keeps_the_reason() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(400)
                .json_body(json!({ "facility": ["site with this facility already exists."] }));
        });
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200)
                .json_body(page(json!([{ "id": uid(21), "name": "FRA10" }])));
        });
        let ops = [Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1" })),
            )
            .unwrap(),
        }];
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("site with this facility already exists"),
            "{err:#}"
        );
    }

    /// nobody looks for a site to adopt then, so the sites are not listed.
    #[tokio::test]
    async fn a_refused_create_of_a_no_adopt_plan_fails_without_a_listing() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let refused = json!({ "name": ["site with this name already exists."] });
        mock_bulk(&server, POST, json!({ "name": "s1" }), 400, refused);
        let listed = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200)
                .json_body(page(json!([{ "id": site_id(1), "name": "s1" }])));
        });
        let mut state = state(dir.path());
        state.set_adopt_by_key(false);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let create = site_create(1, json!({ "name": "s1" }));
        let result = adapter.write(&site_schema(), &[create], &state).await;

        assert_eq!(
            format!("{:#}", result.unwrap_err()),
            "create dcim.site {\"name\":\"s1\"} was refused; the plan was made with --no-adopt, so \
             apply did not look for an object to adopt: Nautobot API error (status 400): name: \
             site with this name already exists."
        );
        listed.assert_calls(0);
    }

    /// a site create that conflicts (409) with a same-key site, written with key
    /// adoption on.
    async fn write_site_create_conflict() -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let _create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": "11111111-0000-0000-0000-000000000001", "name": "FRA1" }
            ])));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1", "slug": "fra1" })),
            )
            .unwrap(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let mut state = state(dir.path());
        state.set_adopt_by_key(true);
        adapter.write(&site_schema(), &ops, &state).await
    }

    #[tokio::test]
    async fn create_conflict_adopts_the_existing_object() {
        let report = write_site_create_conflict().await.unwrap();
        assert_eq!(report.applied.len(), 1);
        assert_eq!(
            report.applied[0].backend_id,
            Some(BackendId::String(
                "11111111-0000-0000-0000-000000000001".to_string()
            ))
        );
        assert!(report.applied[0].adopted);
    }

    #[tokio::test]
    async fn create_conflict_with_two_key_matches_is_refused() {
        // a conflict-recovery lookup finding two backend objects under the key
        // must refuse, never adopt one of them: alembic cannot tell which twin
        // the conflict was about.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let _create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(409)
                .json_body(json!({ "detail": "site with this name already exists." }));
        });
        let _lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": "11111111-0000-0000-0000-000000000001", "name": "FRA1" },
                { "id": "11111111-0000-0000-0000-000000000002", "name": "FRA1" }
            ])));
        });

        let ops = vec![Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1", "slug": "fra1" })),
            )
            .unwrap(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap_err();
        let chain = format!("{err:#}");
        assert!(
            chain.contains("2 dcim.site objects share the key"),
            "{chain}"
        );
        for id in [1, 2] {
            let id = format!("11111111-0000-0000-0000-00000000000{id}");
            assert!(chain.contains(&id), "{chain}");
        }
        assert!(chain.contains("already exists"), "{chain}");
    }

    #[tokio::test]
    async fn apply_updates_object() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "22222222-2222-2222-2222-222222222222";
        let patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/dcim/sites/{site_id}/"))
                .json_body(json!({ "name": "FRA1-Updated" }));
            then.status(200)
                .json_body(json!({ "id": site_id, "name": "FRA1-Updated" }));
        });

        let ops = vec![Op::Update {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            backend_id: Some(BackendId::String(site_id.to_string())),
            desired: Object::new(
                uid(1),
                TypeName::new("dcim.site"),
                key("name", json!("FRA1-Updated")),
                attrs(json!({ "name": "FRA1-Updated" })),
            )
            .unwrap(),
            changes: vec![FieldChange {
                field: "name".to_string(),
                from: json!("FRA1"),
                to: json!("FRA1-Updated"),
            }],
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        patch.assert_calls(1);
    }

    #[tokio::test]
    async fn apply_deletes_object() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "33333333-3333-3333-3333-333333333333";
        let delete = server.mock(|when, then| {
            when.method(DELETE)
                .path(format!("/api/dcim/sites/{site_id}/"));
            then.status(204);
        });

        let ops = vec![Op::Delete {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            key: key("name", json!("FRA1")),
            backend_id: Some(BackendId::String(site_id.to_string())),
            refs: Default::default(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        // a deleted object leaves no backend id to map.
        assert_eq!(report.applied[0].backend_id, None);
        delete.assert_calls(1);
    }

    #[tokio::test]
    async fn apply_tolerates_already_deleted_404() {
        // re-issued deletes must tolerate an already-gone object (404) as a no-op.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "33333333-3333-3333-3333-333333333333";
        let _delete = server.mock(|when, then| {
            when.method(DELETE)
                .path(format!("/api/dcim/sites/{site_id}/"));
            then.status(404);
        });

        let ops = vec![Op::Delete {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            key: key("name", json!("FRA1")),
            backend_id: Some(BackendId::String(site_id.to_string())),
            refs: Default::default(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.applied[0].backend_id, None);
    }

    #[tokio::test]
    async fn apply_deletes_an_unbound_object_it_finds_by_key() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "33333333-3333-3333-3333-333333333333";
        let lookup = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([
                { "id": "44444444-4444-4444-4444-444444444444", "name": "FRA10" },
                { "id": site_id, "name": "FRA1" }
            ])));
        });
        let delete = server.mock(|when, then| {
            when.method(DELETE)
                .path(format!("/api/dcim/sites/{site_id}/"));
            then.status(204);
        });

        let ops = vec![Op::Delete {
            uid: uid(1),
            type_name: TypeName::new("dcim.site"),
            key: key("name", json!("FRA1")),
            backend_id: None,
            refs: Default::default(),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        lookup.assert_calls(1);
        delete.assert_calls(1);
    }

    /// both creates meet a site with their key. the sites are listed once for the two, and again
    /// after an update, which may give a site another key unless it was found by its key.
    #[tokio::test]
    async fn refused_creates_share_a_listing_until_an_update() {
        let site = |n: u128| {
            let name = format!("FRA{n}");
            Object::new(
                uid(n),
                TypeName::new("dcim.site"),
                key("name", json!(name)),
                attrs(json!({ "name": name })),
            )
            .unwrap()
        };
        for (updated, by_id, listings) in [(0, true, 1), (1, true, 2), (2, true, 2), (1, false, 1)]
        {
            let server = MockServer::start();
            let dir = tempdir().unwrap();
            mock_content_types(&server);
            mock_empty_custom_fields(&server);
            server.mock(|when, then| {
                when.method(POST);
                then.status(409).json_body(json!("already exists"));
            });
            server.mock(|when, then| {
                when.method(PATCH);
                then.status(200)
                    .json_body(json!([{ "id": uid(23) }, { "id": uid(24) }]));
            });
            let there = [1, 2, 3].map(|n| json!({ "id": uid(20 + n), "name": format!("FRA{n}") }));
            let listed = server.mock(|when, then| {
                when.method(GET).path("/api/dcim/sites/");
                then.status(200).json_body(page(json!(there)));
            });
            let mut ops = Vec::from([1, 2].map(|n| Op::Create {
                uid: uid(n),
                type_name: TypeName::new("dcim.site"),
                desired: site(n),
            }));
            let updates = (3..).take(updated).map(|n| Op::Update {
                uid: uid(n),
                type_name: TypeName::new("dcim.site"),
                desired: site(n),
                changes: vec![],
                backend_id: by_id.then(|| BackendId::String(uid(20 + n).to_string())),
            });
            ops.splice(1..1, updates);

            let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
            let result = adapter
                .write(&site_schema(), &ops, &state(dir.path()))
                .await;
            assert_eq!(result.unwrap().applied.len(), 2 + updated);
            listed.assert_calls(listings);
        }
    }

    /// an update after the create of the same object, and the delete of a site state
    /// holds: only the map knows their ids.
    #[tokio::test]
    async fn an_op_without_a_backend_id_takes_it_from_the_map() {
        let type_name = || TypeName::new("dcim.site");
        let [site_id, stale_id] = [21, 22].map(|n| uid(n).to_string());
        // the create makes the site, or adopts the one it conflicts with.
        for (status, lookups) in [(201, 0), (409, 1)] {
            let server = MockServer::start();
            let dir = tempdir().unwrap();
            mock_content_types(&server);
            mock_empty_custom_fields(&server);
            let request = |method, path: &str, status, answer| {
                server.mock(|when, then| {
                    when.method(method).path(format!("/api/dcim/sites/{path}"));
                    then.status(status).json_body(answer);
                })
            };
            let site = json!({ "id": site_id, "name": "FRA1", "detail": "already exists" });
            request(POST, "", status, site.clone());
            let lookup = request(GET, "", 200, page(json!([site])));
            let patch = request(PATCH, &format!("{site_id}/"), 200, site);
            let delete = request(DELETE, &format!("{stale_id}/"), 200, json!(null));

            let mut state = state(dir.path());
            state.set_backend_id(type_name(), uid(2), stale_id.clone().into());
            let desired = Object::new(
                uid(1),
                type_name(),
                key("name", json!("FRA1")),
                attrs(json!({ "name": "FRA1" })),
            )
            .unwrap();
            let ops = [
                Op::Create {
                    uid: uid(1),
                    type_name: type_name(),
                    desired: desired.clone(),
                },
                Op::Update {
                    uid: uid(1),
                    type_name: type_name(),
                    desired,
                    changes: vec![],
                    backend_id: None,
                },
                Op::Delete {
                    uid: uid(2),
                    type_name: type_name(),
                    key: key("name", json!("FRA2")),
                    backend_id: None,
                    refs: Default::default(),
                },
            ];
            let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
            adapter.write(&site_schema(), &ops, &state).await.unwrap();

            lookup.assert_calls(lookups);
            patch.assert_calls(1);
            delete.assert_calls(1);
        }
    }

    /// `site_schema` with a ref from one site to another.
    fn site_parent_schema() -> Schema {
        let mut schema = site_schema();
        let target = "dcim.site".to_string();
        let fields = &mut schema.types.get_mut("dcim.site").unwrap().fields;
        fields.insert("parent".to_string(), field(FieldType::Ref { target }));
        schema
    }

    fn site_create(n: u128, desired: serde_json::Value) -> Op {
        let type_name = TypeName::new("dcim.site");
        let key = key("name", desired["name"].clone());
        Op::Create {
            uid: uid(n),
            type_name: type_name.clone(),
            desired: Object::new(uid(n), type_name, key, attrs(desired)).unwrap(),
        }
    }

    #[tokio::test]
    async fn a_ref_to_an_object_state_binds_to_an_integer_id_is_refused() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let mut state = state(dir.path());
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), BackendId::Int(5));

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let ops = [site_create(2, json!({ "name": "s2", "parent": uid(1) }))];
        let err = adapter
            .write(&site_parent_schema(), &ops, &state)
            .await
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            format!("unresolved references: {}", uid(1))
        );
    }

    /// state still binds site 1 to an id that is gone, so the plan creates it again. a ref
    /// to it that comes first waits for the new id instead of going out with the old one.
    #[tokio::test]
    async fn a_ref_to_an_object_created_again_goes_out_with_its_new_id() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let [gone_id, new_id] = [21, 22].map(|n| uid(n).to_string());
        let mut state = state(dir.path());
        state.set_backend_id(TypeName::new("dcim.site"), uid(1), gone_id.into());
        let create = |body| {
            server.mock(|when, then| {
                when.method(POST).path("/api/dcim/sites/").json_body(body);
                then.status(201).json_body(json!({ "id": new_id }));
            })
        };
        let requests = [
            create(json!({ "name": "s1" })),
            create(json!({ "name": "s2", "parent": new_id })),
        ];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let ops = [
            site_create(2, json!({ "name": "s2", "parent": uid(1) })),
            site_create(1, json!({ "name": "s1" })),
        ];
        adapter
            .write(&site_parent_schema(), &ops, &state)
            .await
            .unwrap();

        requests.iter().for_each(|request| request.assert_calls(1));
    }

    /// the nautobot id of site `n` in the bulk tests.
    fn site_id(n: u128) -> String {
        uid(n + 20).to_string()
    }

    fn site_update(n: u128) -> Op {
        let name = json!(format!("s{n}"));
        let type_name = TypeName::new("dcim.site");
        let desired = json!({ "name": name });
        Op::Update {
            uid: uid(n),
            type_name: type_name.clone(),
            desired: Object::new(uid(n), type_name, key("name", name), attrs(desired)).unwrap(),
            changes: vec![],
            backend_id: Some(site_id(n).into()),
        }
    }

    fn site_delete(n: u128) -> Op {
        Op::Delete {
            uid: uid(n),
            type_name: TypeName::new("dcim.site"),
            key: key("name", json!(format!("s{n}"))),
            backend_id: Some(site_id(n).into()),
            refs: Default::default(),
        }
    }

    /// `ops` on sites, written to `server` with sites 3 and 4 bound in state.
    async fn write_sites(
        server: &MockServer,
        ops: &[Op],
    ) -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        let dir = tempdir().unwrap();
        mock_content_types(server);
        mock_empty_custom_fields(server);
        let mut state = state(dir.path());
        for n in [3, 4] {
            state.set_backend_id(TypeName::new("dcim.site"), uid(n), site_id(n).into());
        }
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        adapter.write(&site_schema(), ops, &state).await
    }

    /// a request to the site list endpoint, matched on its whole body.
    fn mock_bulk<'a>(
        server: &'a MockServer,
        method: httpmock::Method,
        body: serde_json::Value,
        status: u16,
        answer: serde_json::Value,
    ) -> httpmock::Mock<'a> {
        server.mock(|when, then| {
            when.method(method).path("/api/dcim/sites/").json_body(body);
            then.status(status).json_body(answer);
        })
    }

    /// a patch of site `n` on its own.
    fn mock_site_patch(server: &MockServer, n: u128, status: u16) -> httpmock::Mock<'_> {
        server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/dcim/sites/{}/", site_id(n)))
                .json_body(json!({ "name": format!("s{n}") }));
            then.status(status).json_body(json!({ "id": site_id(n) }));
        })
    }

    /// the bulk patch of sites 1 and 2, answered with the sites in `answer`.
    fn mock_bulk_patch<'a>(server: &'a MockServer, answer: &[u128]) -> httpmock::Mock<'a> {
        let site = |n: u128| json!({ "id": site_id(n), "name": format!("s{n}") });
        let answer: Vec<_> = answer.iter().map(|n| site(*n)).collect();
        mock_bulk(server, PATCH, json!([site(1), site(2)]), 200, json!(answer))
    }

    /// applies the create of site 1. nautobot answers it with `status` and then lists site 2,
    /// and site 1 if it `made` it.
    async fn write_unanswered_create(
        status: u16,
        made: bool,
        adopt_by_key: bool,
    ) -> anyhow::Result<alembic_adapter_sdk::ApplyReport> {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site = |n: u128| json!({ "id": site_id(n), "name": format!("s{n}") });
        let post = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(status).json_body(json!({ "detail": "no" }));
        });
        let sites = if made {
            json!([site(2), site(1)])
        } else {
            json!([site(2)])
        };
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(sites));
        });
        let mut state = state(dir.path());
        state.set_adopt_by_key(adopt_by_key);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let create = site_create(1, json!({ "name": "s1" }));
        let result = adapter.write(&site_schema(), &[create], &state).await;
        post.assert_calls(1);
        result
    }

    #[tokio::test]
    async fn a_create_nautobot_made_without_answering_is_adopted() {
        for status in [500, 504] {
            let report = write_unanswered_create(status, true, true).await.unwrap();
            let [site] = report.applied.as_slice() else {
                panic!("{report:?}");
            };
            assert_eq!(site.backend_id, Some(site_id(1).into()), "{status}");
            assert!(site.adopted, "{status}");
        }
    }

    #[tokio::test]
    async fn a_ref_to_a_create_adopted_that_way_goes_out_with_its_id() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let create = |body, status| {
            server.mock(|when, then| {
                when.method(POST).path("/api/dcim/sites/").json_body(body);
                then.status(status).json_body(json!({ "id": site_id(2) }));
            })
        };
        let requests = [
            create(json!({ "name": "s1" }), 504),
            create(json!({ "name": "s2", "parent": site_id(1) }), 201),
        ];
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            let sites = json!([{ "id": site_id(1), "name": "s1" }]);
            then.status(200).json_body(page(sites));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let ops = [
            site_create(1, json!({ "name": "s1" })),
            site_create(2, json!({ "name": "s2", "parent": uid(1) })),
        ];
        adapter
            .write(&site_parent_schema(), &ops, &state(dir.path()))
            .await
            .unwrap();

        requests.iter().for_each(|request| request.assert_calls(1));
    }

    /// after a `500` a site that is not there was not made, so nautobot's reason is the error.
    #[tokio::test]
    async fn a_create_nautobot_may_have_made_stops_the_apply() {
        let not_again = "apply stopped, and running the same plan again could create objects \
                         twice: nautobot did not say whether it created 1";
        for (status, made, adopt_by_key, says) in [
            (
                504,
                false,
                true,
                "nautobot did not say whether it created 1",
            ),
            (504, false, false, not_again),
            (504, true, false, not_again),
            (201, true, false, not_again),
            (500, true, false, not_again),
            (500, false, true, "Nautobot API error (status 500)"),
            (500, false, false, "Nautobot API error (status 500)"),
            (400, true, false, "Nautobot API error (status 400)"),
        ] {
            let result = write_unanswered_create(status, made, adopt_by_key).await;
            let err = format!("{:#}", result.unwrap_err());
            assert!(err.starts_with(says), "{status} {made}: {err}");
        }
    }

    /// listing the sites for the refused `s1` showed one `s2`. nautobot then makes another, and
    /// the answer to that create is lost.
    #[tokio::test]
    async fn a_create_without_an_answer_is_looked_up_in_a_new_listing() {
        let server = MockServer::start();
        let refused = json!({ "detail": "already exists" });
        mock_bulk(&server, POST, json!({ "name": "s1" }), 409, refused);
        let sites = Arc::new(Mutex::new(vec![(1, "s1"), (2, "s2")]));
        let made = Arc::clone(&sites);
        server.mock(|when, then| {
            when.method(POST)
                .path("/api/dcim/sites/")
                .json_body(json!({ "name": "s2" }));
            then.respond_with(move |_: &HttpMockRequest| {
                made.lock().unwrap().push((5, "s2"));
                HttpMockResponse::builder().status(504).build()
            });
        });
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.respond_with(move |_: &HttpMockRequest| {
                let sites = sites.lock().unwrap();
                let site = |(n, name): &(u128, &str)| json!({ "id": site_id(*n), "name": name });
                let sites = page(sites.iter().map(site).collect());
                HttpMockResponse::builder()
                    .status(200)
                    .body(sites.to_string())
                    .build()
            });
        });

        let creates = [1, 2].map(|n| site_create(n, json!({ "name": format!("s{n}") })));
        let result = write_sites(&server, &creates).await;

        let err = format!("{:#}", result.unwrap_err());
        let says = "nautobot did not say whether it created 1 dcim.site object(s)";
        assert!(err.contains(says), "{err}");
    }

    /// nautobot checks a whole bulk create before it saves any of it, so it would save two
    /// objects of which it refuses the second when they are sent in turn.
    #[tokio::test]
    async fn creates_of_one_type_go_one_at_a_time() {
        let server = MockServer::start();
        let [first, second] = [1, 2].map(|n| json!({ "name": format!("s{n}") }));
        let id = |n| json!({ "id": site_id(n) });
        let bulk = mock_bulk(
            &server,
            POST,
            json!([first, second]),
            201,
            json!([id(1), id(2)]),
        );
        let singles = [
            mock_bulk(&server, POST, first.clone(), 201, id(1)),
            mock_bulk(&server, POST, second.clone(), 201, id(2)),
        ];

        let ops = [site_create(1, first), site_create(2, second)];
        write_sites(&server, &ops).await.unwrap();

        bulk.assert_calls(0);
        singles.iter().for_each(|single| single.assert_calls(1));
    }

    #[tokio::test]
    async fn updates_of_one_type_go_in_one_bulk_request() {
        let server = MockServer::start();
        let bulk = mock_bulk_patch(&server, &[1, 2]);

        let report = write_sites(&server, &[site_update(1), site_update(2)])
            .await
            .unwrap();

        bulk.assert_calls(1);
        assert_eq!(report.applied.len(), 2);
    }

    /// nautobot answers a bulk patch in its own order, not the request's.
    #[tokio::test]
    async fn a_bulk_patch_answered_in_another_order_is_applied() {
        let server = MockServer::start();
        let bulk = mock_bulk_patch(&server, &[2, 1]);
        let singles = [1, 2].map(|n| mock_site_patch(&server, n, 200));

        let report = write_sites(&server, &[site_update(1), site_update(2)])
            .await
            .unwrap();

        bulk.assert_calls(1);
        singles.iter().for_each(|single| single.assert_calls(0));
        let ids: Vec<_> = report
            .applied
            .iter()
            .map(|op| (op.uid, op.backend_id.clone()))
            .collect();
        assert_eq!(ids, [1, 2].map(|n| (uid(n), Some(site_id(n).into()))));
    }

    /// nautobot leaves an object it does not know out of a bulk patch without an error, so
    /// each update goes again on its own, where the missing one fails.
    #[tokio::test]
    async fn a_bulk_patch_whose_answer_lacks_an_object_goes_again_one_op_at_a_time() {
        let server = MockServer::start();
        let requests = [
            mock_bulk_patch(&server, &[1]),
            mock_site_patch(&server, 1, 200),
            mock_site_patch(&server, 2, 404),
        ];

        let err = write_sites(&server, &[site_update(1), site_update(2)])
            .await
            .unwrap_err();

        assert!(format!("{err:#}").contains("404"), "{err:#}");
        requests.iter().for_each(|request| request.assert_calls(1));
    }

    #[tokio::test]
    async fn deletes_of_one_type_go_in_one_bulk_request() {
        let server = MockServer::start();
        let bulk = mock_bulk(
            &server,
            DELETE,
            json!([{ "id": site_id(1) }, { "id": site_id(2) }]),
            204,
            json!(null),
        );

        let report = write_sites(&server, &[site_delete(1), site_delete(2)])
            .await
            .unwrap();

        bulk.assert_calls(1);
        assert_eq!(report.applied.len(), 2);
    }

    /// nautobot refuses the whole request for one protected site, so none may be reported as
    /// deleted before its own delete went through.
    #[tokio::test]
    async fn a_refused_bulk_delete_goes_again_one_op_at_a_time() {
        let server = MockServer::start();
        let id = |n| json!({ "id": site_id(n) });
        let single = |n, status| {
            server.mock(|when, then| {
                when.method(DELETE)
                    .path(format!("/api/dcim/sites/{}/", site_id(n)));
                then.status(status).json_body(json!(null));
            })
        };
        let requests = [
            mock_bulk(&server, DELETE, json!([id(1), id(2)]), 409, json!(null)),
            single(1, 204),
            single(2, 409),
        ];

        let err = write_sites(&server, &[site_delete(1), site_delete(2)])
            .await
            .unwrap_err();

        assert!(format!("{err:#}").contains("409"), "{err:#}");
        requests.iter().for_each(|request| request.assert_calls(1));
    }

    /// updates after the creates of the same sites, and deletes of two sites state holds:
    /// only the map knows the ids.
    #[tokio::test]
    async fn bulk_requests_take_a_missing_backend_id_from_the_map() {
        let server = MockServer::start();
        let id = |n| json!({ "id": site_id(n) });
        let requests = [
            mock_bulk(&server, POST, json!({ "name": "s1" }), 201, id(1)),
            mock_bulk(&server, POST, json!({ "name": "s2" }), 201, id(2)),
            mock_bulk_patch(&server, &[1, 2]),
            mock_bulk(&server, DELETE, json!([id(3), id(4)]), 204, json!(null)),
        ];

        let mut ops = Vec::from([1, 2].map(|n| site_create(n, json!({ "name": format!("s{n}") }))));
        ops.extend([1, 2].map(site_update));
        ops.extend([3, 4].map(site_delete));
        for op in &mut ops {
            if let Op::Update { backend_id, .. } | Op::Delete { backend_id, .. } = op {
                *backend_id = None;
            }
        }
        write_sites(&server, &ops).await.unwrap();

        requests.iter().for_each(|request| request.assert_calls(1));
    }

    #[tokio::test]
    async fn a_resumed_apply_updates_the_object_the_earlier_run_created() {
        // the create of a deferred-ref pair is journaled as done and the update is
        // still pending: the re-run must not create again, and the update must reach
        // the object the first run made through the id the journal recorded.
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        let site_id = "22222222-2222-2222-2222-222222222222";
        let create = server.mock(|when, then| {
            when.method(POST).path("/api/dcim/sites/");
            then.status(201).json_body(json!({
                "id": "99999999-9999-9999-9999-999999999999",
                "name": "FRA1"
            }));
        });
        let patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/dcim/sites/{site_id}/"));
            then.status(200)
                .json_body(json!({ "id": site_id, "name": "FRA1" }));
        });

        let desired = Object::new(
            uid(1),
            TypeName::new("dcim.site"),
            key("name", json!("FRA1")),
            attrs(json!({ "name": "FRA1", "slug": "fra1" })),
        )
        .unwrap();
        let ops = vec![
            Op::Create {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                desired: desired.clone(),
            },
            Op::Update {
                uid: uid(1),
                type_name: TypeName::new("dcim.site"),
                desired,
                changes: vec![],
                backend_id: None,
            },
        ];

        let state = state(dir.path()).with_journal_dir(dir.path().to_path_buf());
        let mut journal = alembic_adapter_sdk::journal::Journal::load_or_create_with_file(
            dir.path(),
            &state.journal_scope("nautobot"),
            &ops,
        )
        .await
        .unwrap();
        journal
            .mark_op_as_done(&ops[0], Some(&BackendId::String(site_id.to_string())))
            .await
            .unwrap();
        drop(journal);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter.write(&site_schema(), &ops, &state).await.unwrap();

        create.assert_calls(0);
        patch.assert_calls(1);
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.previously_applied_count, Some(1));
    }

    // a non-slug custom field name must be created with `key` = the field name
    // so the read/detect/write paths (which key on `field.key`) match it.
    // nautobot has no writable `name`; sending `name` lets it derive `key` by
    // slugifying `label`, so `assetTag` becomes `assettag` and never matches.
    #[tokio::test]
    async fn ensure_schema_creates_non_slug_custom_field_with_key() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        // the create must carry `key` (= the field name), not `name`: this mock
        // only matches when the body includes `"key": "assetTag"`.
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(
                    r#"{"key": "assetTag", "label": "assetTag", "content_types": ["dcim.site"]}"#,
                );
            then.status(201).json_body(json!({
                "id": "44444444-4444-4444-4444-444444444444",
                "key": "assetTag",
                "label": "assetTag",
                "content_types": ["dcim.site"],
                "type": { "value": "text" },
            }));
        });

        let schema = Schema {
            types: BTreeMap::from([(
                "dcim.site".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                    fields: BTreeMap::from([("assetTag".to_string(), field(FieldType::String))]),
                },
            )]),
        };

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.created_fields,
            vec!["dcim.site.assetTag".to_string()]
        );
        cf_create.assert_calls(1);
    }

    // a declared enum is provisioned as a `select` carrying its values as
    // choices, weighted in declaration order.
    #[tokio::test]
    async fn ensure_schema_creates_a_select_with_its_choices() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        let field_id = "44444444-4444-4444-4444-444444444444";
        let cf_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/custom-fields/")
                .json_body_includes(r#"{"type": "select"}"#);
            then.status(201).json_body(json!({
                "id": field_id,
                "key": "tier",
                "label": "tier",
                "content_types": ["dcim.site"],
                "type": { "value": "select" },
            }));
        });
        // one mock per declared value: each matches only its own value, so the
        // weights prove the choices went out in declaration order.
        let choices: Vec<_> = ["core", "agg", "edge"]
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let body = json!({
                    "value": value,
                    "weight": (index + 1) * 100,
                    "custom_field": field_id,
                })
                .to_string();
                server.mock(|when, then| {
                    when.method(POST)
                        .path("/api/extras/custom-field-choices/")
                        .json_body_includes(&body);
                    then.status(201)
                        .json_body(json!({ "id": field_id, "value": value }));
                })
            })
            .collect();

        let mut schema = site_schema();
        schema.types.get_mut("dcim.site").unwrap().fields.insert(
            "tier".to_string(),
            field(FieldType::Enum {
                values: vec!["core".to_string(), "agg".to_string(), "edge".to_string()],
            }),
        );

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(report.created_fields, vec!["dcim.site.tier".to_string()]);
        cf_create.assert_calls(1);
        for choice in choices {
            choice.assert_calls(1);
        }
    }

    // a nautobot select reads back as a plain string (multi-select as an array
    // of them), which is exactly what core's enum check wants.
    #[tokio::test]
    async fn observe_round_trips_an_enum_valued_object() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let _sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([{
                "id": "11111111-1111-1111-1111-111111111111",
                "name": "FRA1",
                "slug": "fra1",
                "custom_fields": { "tier": "core", "roles": ["core", "edge"] },
            }])));
        });

        let values = vec!["core".to_string(), "agg".to_string(), "edge".to_string()];
        let mut schema = site_schema();
        let site = schema.types.get_mut("dcim.site").unwrap();
        // the shared `field()` helper is nullable; a key field may not be, and
        // its `fields:` twin must carry the same schema.
        let name_key = site.key.get_mut("name").unwrap();
        name_key.nullable = false;
        name_key.required = true;
        let name_field = site.fields.get_mut("name").unwrap();
        name_field.nullable = false;
        name_field.required = true;
        let fields = &mut site.fields;
        fields.insert(
            "tier".to_string(),
            field(FieldType::Enum {
                values: values.clone(),
            }),
        );
        fields.insert(
            "roles".to_string(),
            field(FieldType::List {
                item: Box::new(FieldType::Enum { values }),
            }),
        );

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(&schema, &[TypeName::new("dcim.site")], &state(dir.path()))
            .await
            .unwrap();

        let object = observed.objects().next().unwrap();
        assert_eq!(object.attrs.get("tier"), Some(&json!("core")));
        assert_eq!(object.attrs.get("roles"), Some(&json!(["core", "edge"])));

        // and core accepts what came back against the schema that declared it.
        let inventory = alembic_core::Inventory {
            scope: None,
            schema,
            objects: vec![Object::new(
                uid(1),
                object.type_name.clone(),
                object.key.clone(),
                object.attrs.clone(),
            )
            .unwrap()],
        };
        let report = alembic_core::validate_inventory(&inventory);
        assert!(report.errors.is_empty(), "{:?}", report.errors);
    }

    #[tokio::test]
    async fn preview_schema_reports_without_creating() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        // preview must never touch the custom-field create endpoint.
        let cf_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-fields/");
            then.status(201).json_body(json!({
                "id": "44444444-4444-4444-4444-444444444444",
                "label": "asset_tag",
                "content_types": ["dcim.site"],
                "type": { "value": "text" },
            }));
        });

        let schema = Schema {
            types: BTreeMap::from([(
                "dcim.site".to_string(),
                TypeSchema {
                    key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
                    fields: BTreeMap::from([("asset_tag".to_string(), field(FieldType::String))]),
                },
            )]),
        };

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter.preview_schema(&schema).await.unwrap().unwrap();

        // same missing field ensure_schema would create, computed from the same reads.
        assert_eq!(
            report.created_fields,
            vec!["dcim.site.asset_tag".to_string()]
        );
        // read-only: the custom-field create endpoint saw zero writes.
        cf_create.assert_calls(0);
    }

    // provisioning converges an existing field onto the properties the schema
    // declares. the three below are exactly what a create sends beyond identity
    // and type, and all three sit on nautobot's patch body.
    #[tokio::test]
    async fn ensure_schema_converges_an_existing_field() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_existing_custom_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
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

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .ensure_schema(&declaring_schema(Some("^SITE-"), Some("asset tag"), true))
            .await
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.site.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"\" -> \"^SITE-\"".to_string(),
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
        mock_content_types(&server);
        mock_existing_custom_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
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

    fn mock_unknown_site_columns(server: &MockServer) {
        mock_content_types(server);
        let _sample = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([])));
        });
    }

    // refuse provisioning when the field is neither a known column nor a custom field
    #[tokio::test]
    async fn preview_schema_refuses_a_field_it_cannot_judge() {
        let server = MockServer::start();
        mock_unknown_site_columns(&server);
        mock_empty_custom_fields(&server);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();

        let err = adapter
            .preview_schema(&declaring_schema(None, Some("asset tag"), true))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("dcim.site"), "{message}");
        assert!(message.contains("asset_tag"), "{message}");
    }

    #[tokio::test]
    async fn apply_creates_missing_tags() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_site_create(&server);
        let _tags = server.mock(|when, then| {
            when.method(GET).path("/api/extras/tags/");
            then.status(200).json_body(page(json!([])));
        });
        // nautobot refuses a tag without the content types it may be applied to.
        let tag_create = server.mock(|when, then| {
            when.method(POST)
                .path("/api/extras/tags/")
                .json_body(json!({ "name": "fabric", "content_types": ["dcim.site"] }));
            then.status(201)
                .json_body(tag_body("22222222-2222-2222-2222-222222222222", "fabric"));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(
                &tagged_site_schema(),
                &tagged_site_ops(json!(["fabric"])),
                &state(dir.path()),
            )
            .await
            .unwrap();

        tag_create.assert_calls(1);
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.provision.created_tags, vec!["fabric".to_string()]);
    }

    // nautobot reads an object's tags back as briefs without a name.
    #[tokio::test]
    async fn observe_reads_tag_briefs_back_by_name() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let tag_id = "22222222-2222-2222-2222-222222222222";
        let _sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([{
                "id": "11111111-1111-1111-1111-111111111111",
                "name": "FRA1",
                "slug": "fra1",
                "tags": [{
                    "id": tag_id,
                    "object_type": "extras.tag",
                    "url": format!("{}/api/extras/tags/{tag_id}/", server.base_url()),
                }],
            }])));
        });
        let tags = server.mock(|when, then| {
            when.method(GET).path("/api/extras/tags/");
            then.status(200)
                .json_body(page(json!([tag_body(tag_id, "fabric")])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &tagged_site_schema(),
                &[TypeName::new("dcim.site")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        let object = observed.objects().next().unwrap();
        assert_eq!(object.attrs.get("tags"), Some(&json!(["fabric"])));
        tags.assert_calls(1);
    }

    #[tokio::test]
    async fn apply_does_not_report_tags_the_backend_already_has() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_site_create(&server);
        let _tags = server.mock(|when, then| {
            when.method(GET).path("/api/extras/tags/");
            then.status(200).json_body(page(json!([tag_body(
                "22222222-2222-2222-2222-222222222222",
                "fabric"
            )])));
        });
        let _tag_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/tags/");
            then.status(201)
                .json_body(tag_body("33333333-3333-3333-3333-333333333333", "edge"));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(
                &tagged_site_schema(),
                &tagged_site_ops(json!(["fabric", "edge"])),
                &state(dir.path()),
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
        mock_content_types(&server);
        mock_empty_custom_fields(&server);
        mock_site_create(&server);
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
            then.status(200).json_body(page(json!([tag_body(
                "22222222-2222-2222-2222-222222222222",
                "fabric"
            )])));
        });
        let _tag_create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/tags/");
            then.status(400)
                .json_body(json!({"name": ["tag with this name already exists."]}));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .write(
                &tagged_site_schema(),
                &tagged_site_ops(json!(["fabric"])),
                &state(dir.path()),
            )
            .await
            .unwrap();

        assert_eq!(report.applied.len(), 1);
        assert!(report.provision.created_tags.is_empty());
    }
}
