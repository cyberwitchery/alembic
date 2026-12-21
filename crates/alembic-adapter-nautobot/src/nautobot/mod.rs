//! nautobot adapter implementation.

mod client;
mod mapping;
mod ops;
mod registry;
mod state;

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
        FieldSchema, FieldType, Fields, Inventory, JsonMap, Key, Node, Object, Ref, Schema, Tree,
        TypeName, TypeSchema, Uid, Value,
    };
    use alembic_engine::{lift, Emitter, Observer, StateStore};
    use httpmock::Method::{DELETE, GET, PATCH, POST};
    use httpmock::MockServer;
    use serde_json::json;
    use std::collections::BTreeMap;
    use tempfile::tempdir;
    use uuid::Uuid;

    fn uid(value: u128) -> Uid {
        Uuid::from_u128(value)
    }

    // an optional field.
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

    // the `name` every type here is keyed on.
    fn name_field() -> FieldSchema {
        FieldSchema {
            required: true,
            nullable: false,
            ..field(FieldType::String)
        }
    }

    fn attrs(value: serde_json::Value) -> JsonMap {
        let serde_json::Value::Object(map) = value else {
            panic!("attrs must be a json object");
        };
        map.into_iter().collect::<BTreeMap<_, _>>().into()
    }

    fn key(field: &str, value: &str) -> Key {
        Key::from(Fields::from([(field.to_string(), Value::str(value))]))
    }

    // the `dcim.site` node `schema` makes of `fields`.
    fn site(schema: &Schema, fields: serde_json::Value) -> Node {
        let inventory = Inventory {
            schema: schema.clone(),
            scope: None,
            objects: vec![Object::new(uid(1), TypeName::new("dcim.site"), attrs(fields)).unwrap()],
        };
        Tree::join(&inventory).unwrap().nodes()[0].clone()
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
                    key: vec!["name".to_string()],
                    fields: BTreeMap::from([
                        ("name".to_string(), name_field()),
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

    /// one `asset_tag` field of `field_type` carrying *both* content types,
    /// which is how both vendors model a field attached to more than one type.
    fn mock_typed_shared_custom_field(
        server: &MockServer,
        field_type: Option<&str>,
        current: serde_json::Value,
    ) {
        let mut field = json!({
            "id": EXISTING_FIELD_ID,
            "key": "asset_tag",
            "label": "asset_tag",
            "content_types": ["dcim.site", "dcim.device"],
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

    fn mock_shared_custom_field(server: &MockServer, current: serde_json::Value) {
        mock_typed_shared_custom_field(server, Some("text"), current);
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
            key: vec!["name".to_string()],
            fields: BTreeMap::from([
                ("name".to_string(), name_field()),
                ("asset_tag".to_string(), asset_tag(pattern)),
            ]),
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
            json!({"required": false, "description": "", "validation_regex": ""}),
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
                "dcim.device.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"\" -> \"^ASSET-\"".to_string(),
                "dcim.site.asset_tag: required false -> true, description \"\" -> \"asset tag\", validation_regex \"\" -> \"^ASSET-\"".to_string(),
            ],
        );
        cf_patch.assert_calls(1);
    }

    // two types declaring different values for one shared backend field cannot
    // both be honoured, so the run says so rather than writing whichever comes
    // last.
    #[tokio::test]
    async fn ensure_schema_refuses_conflicting_declarations_on_a_shared_field() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_shared_custom_field(
            &server,
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let schema = schema_declaring_on_both("^SITE-", "^DEV-");
        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("asset_tag"), "{err}");
        assert!(err.contains("validation_regex"), "{err}");
        assert!(err.contains("dcim.site.asset_tag"), "{err}");
        assert!(err.contains("dcim.device.asset_tag"), "{err}");
        // the preview refuses the same inventory, so a plan cannot pass what an
        // apply would reject.
        assert!(adapter.preview_schema(&schema).await.is_err());
        cf_patch.assert_calls(0);
    }

    // a provision never writes the type, but one field has one type, so two
    // declarations disagreeing about it is the disagreement that cannot be
    // honoured for both. it is refused rather than accepted in silence and
    // reported as converged.
    #[tokio::test]
    async fn ensure_schema_refuses_a_type_disagreement_on_a_shared_field() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_shared_custom_field(
            &server,
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        // `dcim.site` a string held to a pattern, `dcim.device` an integer:
        // nautobot `text` against `integer`, and the pattern is the string
        // side's alone, so nothing but the type disagrees.
        let mut schema = schema_declaring_on_both("^SITE-", "^SITE-");
        let device = schema
            .types
            .get_mut("dcim.device")
            .and_then(|type_schema| type_schema.fields.get_mut("asset_tag"))
            .unwrap();
        device.r#type = FieldType::Int;
        device.pattern = None;

        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("asset_tag"), "{err}");
        assert!(err.contains("different type"), "{err}");
        assert!(err.contains("dcim.site.asset_tag"), "{err}");
        assert!(err.contains("dcim.device.asset_tag"), "{err}");
        assert!(adapter.preview_schema(&schema).await.is_err());
        cf_patch.assert_calls(0);
    }

    // the choices are not in the create payload, so the guard above does not see
    // them: both declarations are `select`. one field offers one list, so two
    // declaring different values is the same disagreement.
    #[tokio::test]
    async fn ensure_schema_refuses_a_choices_disagreement_on_a_shared_field() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_typed_shared_custom_field(
            &server,
            Some("select"),
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let schema =
            schema_declaring_types_on_both(enum_of(&["gold", "silver"]), enum_of(&["rack", "tor"]));

        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("asset_tag"), "{err}");
        assert!(err.contains("different choices"), "{err}");
        assert!(err.contains("dcim.site.asset_tag"), "{err}");
        assert!(err.contains("dcim.device.asset_tag"), "{err}");
        assert!(adapter.preview_schema(&schema).await.is_err());
        cf_patch.assert_calls(0);
    }

    // a `list` of `enum` is a `multi-select`, whose choices are the same one list.
    #[tokio::test]
    async fn ensure_schema_refuses_a_choices_disagreement_on_a_shared_multi_select() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_typed_shared_custom_field(
            &server,
            Some("multi-select"),
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let list_of = |values: &[&str]| FieldType::List {
            item: Box::new(enum_of(values)),
        };

        let schema = schema_declaring_types_on_both(
            list_of(&["gold", "silver"]),
            list_of(&["gold", "bronze"]),
        );

        let err = adapter
            .ensure_schema(&schema)
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("different choices"), "{err}");
        assert!(adapter.preview_schema(&schema).await.is_err());
    }

    // the control: agreeing on the choices is accepted, and a field already
    // offering them is neither patched nor re-posted.
    #[tokio::test]
    async fn a_shared_field_declaring_the_same_choices_is_accepted() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_typed_shared_custom_field(
            &server,
            Some("select"),
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });
        mock_custom_field_choices(&server, &["gold", "silver"]);
        let choices = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-field-choices/");
            then.status(201).json_body(json!({}));
        });

        let schema = schema_declaring_types_on_both(
            enum_of(&["gold", "silver"]),
            enum_of(&["gold", "silver"]),
        );
        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert!(preview.updated_fields.is_empty());
        assert!(report.updated_fields.is_empty());
        cf_patch.assert_calls(0);
        choices.assert_calls(0);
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

    // preview names the same field the apply would write and writes nothing.
    #[tokio::test]
    async fn preview_schema_names_the_choices_a_select_lacks() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_select_backend(&server, Some("select"), "asset tag", &["gold", "silver"]);
        let posts = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-field-choices/");
            then.status(201).json_body(json!({}));
        });

        let schema = schema_declaring_choices(enum_of(&["gold", "silver", "bronze"]));
        let preview = adapter.preview_schema(&schema).await.unwrap().unwrap();

        assert_eq!(
            preview.updated_fields,
            vec!["dcim.site.asset_tag: choices + [\"bronze\"]".to_string()],
        );
        posts.assert_calls(0);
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

    // one backend field yields one set of posts however many declarations name
    // it, and the run reports both.
    #[tokio::test]
    async fn a_shared_field_posts_one_set_of_choices() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_typed_shared_custom_field(
            &server,
            Some("select"),
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        mock_custom_field_choices(&server, &["gold"]);
        let silver = expect_choice_post(&server, EXISTING_FIELD_ID, "silver", 200);

        let schema = schema_declaring_types_on_both(
            enum_of(&["gold", "silver"]),
            enum_of(&["gold", "silver"]),
        );
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.device.asset_tag: choices + [\"silver\"]".to_string(),
                "dcim.site.asset_tag: choices + [\"silver\"]".to_string(),
            ],
        );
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

    // skipping the choices is not refusing the field: one mistyped declaration
    // must not stall the properties a patch does converge.
    #[tokio::test]
    async fn a_text_field_still_patches_while_its_choices_are_skipped() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_select_backend(&server, Some("text"), "", &[]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({"description": "asset tag"}));
            then.status(200).json_body(json!({}));
        });
        let posts = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-field-choices/");
            then.status(201).json_body(json!({}));
        });

        let schema = schema_declaring_choices(enum_of(&["gold", "silver"]));
        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.asset_tag: description \"\" -> \"asset tag\"".to_string()],
        );
        cf_patch.assert_calls(1);
        posts.assert_calls(0);
    }

    // `required` is outside that guard: the create payload omits a declared
    // `false`, so two types disagreeing about it is a union rather than a
    // conflict, and the field is tightened for both.
    #[tokio::test]
    async fn a_shared_field_takes_the_union_of_required() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_shared_custom_field(
            &server,
            json!({
                "required": false,
                "description": "asset tag",
                "validation_regex": "^ASSET-",
            }),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({"required": true}));
            then.status(200).json_body(json!({}));
        });

        let mut schema = schema_declaring_on_both("^ASSET-", "^ASSET-");
        schema
            .types
            .get_mut("dcim.device")
            .and_then(|type_schema| type_schema.fields.get_mut("asset_tag"))
            .unwrap()
            .required = false;

        let report = adapter.ensure_schema(&schema).await.unwrap();

        // `dcim.device` asked for the opposite and is still listed as converged.
        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.device.asset_tag: required false -> true".to_string(),
                "dcim.site.asset_tag: required false -> true".to_string(),
            ],
        );
        cf_patch.assert_calls(1);
    }

    // `description` and `validation_regex` are omitted from the create payload
    // the same way when a declaration does not carry them, so the guard needs
    // both sides to have declared one: a silent declaration takes its sibling's.
    #[tokio::test]
    async fn a_silent_declaration_takes_a_shared_field_constraint() {
        let server = MockServer::start();
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        mock_two_content_types(&server);
        mock_shared_custom_field(
            &server,
            json!({"required": true, "description": "asset tag", "validation_regex": ""}),
        );
        let mac_regex = alembic_core::format_regex(&alembic_core::FieldFormat::Mac);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({"validation_regex": mac_regex}));
            then.status(200).json_body(json!({}));
        });

        // `dcim.site` declares a mac, `dcim.device` a plain string constrained
        // by nothing at all. both map to nautobot `text`.
        let mut schema = schema_declaring_on_both("^ASSET-", "^ASSET-");
        for (type_name, format) in [
            ("dcim.site", Some(alembic_core::FieldFormat::Mac)),
            ("dcim.device", None),
        ] {
            let field = schema
                .types
                .get_mut(type_name)
                .and_then(|type_schema| type_schema.fields.get_mut("asset_tag"))
                .unwrap();
            field.pattern = None;
            field.format = format;
        }

        let report = adapter.ensure_schema(&schema).await.unwrap();

        assert_eq!(
            report.updated_fields,
            vec![
                "dcim.device.asset_tag: validation_regex \"\" -> \"^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$\"".to_string(),
                "dcim.site.asset_tag: validation_regex \"\" -> \"^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$\"".to_string(),
            ],
        );
        cf_patch.assert_calls(1);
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
                    key: vec!["name".to_string()],
                    fields: BTreeMap::from([
                        ("name".to_string(), name_field()),
                        (
                            "asset_tag".to_string(),
                            FieldSchema {
                                r#type: FieldType::String,
                                required,
                                nullable: !required,
                                description: description.map(str::to_string),
                                format: None,
                                pattern: pattern.map(str::to_string),
                            },
                        ),
                    ]),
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
            desired: site(
                &tagged_site_schema(),
                json!({ "name": "FRA1", "slug": "fra1", "tags": tags }),
            ),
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

    #[tokio::test]
    async fn a_bound_read_skips_a_type_with_no_state_bindings() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_content_types(&server);
        let sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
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
            format!("{err:#}").contains("dcim.site has no field region"),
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
        let state = state(dir.path());
        let observed = adapter
            .read(&site_schema(), &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        assert_eq!(observed.len(), 1);
        let lifted = lift(&observed, &state).unwrap().identified().unwrap();
        let object = lifted.objects().next().unwrap();
        assert_eq!(object.node.type_name().as_str(), "dcim.site");
        assert_eq!(object.node.key(), key("name", "FRA1"));
        assert_eq!(object.node.fields.get("slug"), Some(&Value::str("fra1")));
        // nautobot backend ids are uuid strings, not ints.
        assert_eq!(
            object.backend_id,
            Some(BackendId::String(site_id.to_string()))
        );
    }

    const ROUTER_01: &str = "aaaaaaaa-0000-0000-0000-000000000001";
    const ROUTER_02: &str = "aaaaaaaa-0000-0000-0000-000000000002";

    // `dcim.device` keyed on name, and `dcim.interface` keyed on its device and
    // name.
    fn interface_schema() -> Schema {
        let device = FieldSchema {
            r#type: FieldType::Ref {
                target: "dcim.device".to_string(),
            },
            ..name_field()
        };
        Schema {
            types: BTreeMap::from([
                (
                    "dcim.device".to_string(),
                    TypeSchema {
                        key: vec!["name".to_string()],
                        fields: BTreeMap::from([("name".to_string(), name_field())]),
                    },
                ),
                (
                    "dcim.interface".to_string(),
                    TypeSchema {
                        key: vec!["device".to_string(), "name".to_string()],
                        fields: BTreeMap::from([
                            ("device".to_string(), device),
                            ("name".to_string(), name_field()),
                        ]),
                    },
                ),
            ]),
        }
    }

    // the brief nautobot nests where an object references `device`.
    fn device_brief(server: &MockServer, device: &str) -> serde_json::Value {
        json!({
            "id": device,
            "object_type": "dcim.device",
            "url": format!("{}/api/dcim/devices/{device}/", server.base_url()),
        })
    }

    // a nautobot serving both routers, and `interfaces` on them.
    fn mock_devices_and_interfaces(server: &MockServer, interfaces: serde_json::Value) {
        mock_routes(
            server,
            &[
                ("dcim/devices/", "Device"),
                ("dcim/interfaces/", "Interface"),
            ],
        );
        let _content_types = server.mock(|when, then| {
            when.method(GET).path("/api/extras/content-types/");
            then.status(200).json_body(page(json!([
                { "app_label": "dcim", "model": "device" },
                { "app_label": "dcim", "model": "interface" }
            ])));
        });
        let _devices = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/devices/");
            then.status(200).json_body(page(json!([
                { "id": ROUTER_01, "name": "router-01" },
                { "id": ROUTER_02, "name": "router-02" }
            ])));
        });
        let _interfaces = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/interfaces/");
            then.status(200).json_body(page(interfaces));
        });
    }

    // `eth1` on each router.
    fn eth1_on_both(server: &MockServer) -> serde_json::Value {
        json!([
            {
                "id": "bbbbbbbb-0000-0000-0000-000000000001",
                "device": device_brief(server, ROUTER_01),
                "name": "eth1",
            },
            {
                "id": "bbbbbbbb-0000-0000-0000-000000000002",
                "device": device_brief(server, ROUTER_02),
                "name": "eth1",
            }
        ])
    }

    // an interface is keyed on its device, so it answers to the uid its device's
    // identity and its own name derive: `eth1` on one router is not `eth1` on
    // the other. both uids are pinned.
    #[tokio::test]
    async fn a_ref_keyed_object_derives_its_uid_from_the_target_read_with_it() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_devices_and_interfaces(&server, eth1_on_both(&server));

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let state = state(dir.path());
        let observed = adapter
            .read(&interface_schema(), &[], &state)
            .await
            .unwrap();
        let lifted = lift(&observed, &state).unwrap();
        assert!(lifted.unresolved.is_empty(), "{:?}", lifted.unresolved);
        let lifted = lifted.identified().unwrap();

        let uid_of = |type_name: &str, id: &str| {
            let id = BackendId::String(id.to_string());
            lifted
                .objects()
                .find(|object| {
                    object.node.type_name().as_str() == type_name
                        && object.backend_id.as_ref() == Some(&id)
                })
                .map(|object| object.node.uid)
                .unwrap()
        };
        let router = uid_of("dcim.device", ROUTER_01);
        assert_eq!(
            router,
            Uid::parse_str("7a51777d-8570-58e8-9a41-ba0da285f7b6").unwrap()
        );
        let eth1 = uid_of("dcim.interface", "bbbbbbbb-0000-0000-0000-000000000001");
        assert_eq!(
            eth1,
            Uid::parse_str("9bda7c81-ac3b-58b9-b458-e86d5435e968").unwrap()
        );
        assert_ne!(
            eth1,
            uid_of("dcim.interface", "bbbbbbbb-0000-0000-0000-000000000002")
        );

        let interface = lifted
            .objects()
            .find(|object| object.node.uid == eth1)
            .unwrap();
        assert_eq!(
            interface.node.fields.get("device"),
            Some(&Value::Ref(Ref::new("dcim.device", router)))
        );
    }

    // a brief whose target the read did not return still resolves when state
    // binds the target's backend id.
    #[tokio::test]
    async fn a_brief_reads_as_the_uid_state_binds_its_target_to() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_devices_and_interfaces(&server, eth1_on_both(&server));

        let mut state = state(dir.path());
        for (uid, id) in [(uid(1), ROUTER_01), (uid(2), ROUTER_02)] {
            state.set_backend_id(
                TypeName::new("dcim.device"),
                uid,
                BackendId::String(id.to_string()),
            );
        }
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &interface_schema(),
                &[TypeName::new("dcim.interface")],
                &state,
            )
            .await
            .unwrap();
        let lifted = lift(&observed, &state).unwrap().identified().unwrap();

        let devices: std::collections::HashSet<Value> = lifted
            .objects()
            .filter_map(|object| object.node.fields.get("device").cloned())
            .collect();
        assert_eq!(
            devices,
            [uid(1), uid(2)]
                .map(|uid| Value::Ref(Ref::new("dcim.device", uid)))
                .into()
        );
    }

    // with the target neither read nor bound, the ref has no uid to name, and
    // an object keyed on it has no identity.
    #[tokio::test]
    async fn a_brief_whose_target_is_unknown_is_reported_unresolved() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        mock_devices_and_interfaces(&server, eth1_on_both(&server));

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let state = state(dir.path());
        let observed = adapter
            .read(
                &interface_schema(),
                &[TypeName::new("dcim.interface")],
                &state,
            )
            .await
            .unwrap();
        let lifted = lift(&observed, &state).unwrap();

        let unresolved: Vec<(&str, &str, &BackendId, bool)> = lifted
            .unresolved
            .iter()
            .map(|r| (r.field.as_str(), r.target.as_str(), &r.id, r.identity))
            .collect();
        assert_eq!(
            unresolved,
            [ROUTER_01, ROUTER_02]
                .map(|id| BackendId::String(id.to_string()))
                .iter()
                .map(|id| ("dcim.interface.device", "dcim.device", id, true))
                .collect::<Vec<_>>()
        );
        let err = lifted.identified().unwrap_err();
        assert!(format!("{err:#}").contains("cannot identify"), "{err:#}");
    }

    // a brief's url names the type it is an object of, which wins over the
    // target the schema declares; a url no route serves leaves the schema's.
    #[tokio::test]
    async fn a_brief_takes_its_target_from_its_url_ahead_of_the_schema() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        let foreign_id = "cccccccc-0000-0000-0000-000000000001";
        let interfaces = json!([{
            "id": "bbbbbbbb-0000-0000-0000-000000000003",
            "device": device_brief(&server, ROUTER_01),
            "name": "eth2",
            "parent": device_brief(&server, ROUTER_02),
            "bridge": {
                "id": foreign_id,
                "url": format!("{}/api/plugins/other/things/{foreign_id}/", server.base_url()),
            },
        }]);
        mock_devices_and_interfaces(&server, interfaces);
        let mut schema = interface_schema();
        let fields = &mut schema.types.get_mut("dcim.interface").unwrap().fields;
        for name in ["parent", "bridge"] {
            fields.insert(
                name.to_string(),
                field(FieldType::Ref {
                    target: "dcim.interface".to_string(),
                }),
            );
        }

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(
                &schema,
                &[TypeName::new("dcim.interface")],
                &state(dir.path()),
            )
            .await
            .unwrap();

        let object = &observed.objects()[0];
        let backend_ref = |target: &str, id: &str| {
            Value::Ref(Ref::new(target, BackendId::String(id.to_string())))
        };
        assert_eq!(
            object.fields.get("parent"),
            Some(&backend_ref("dcim.device", ROUTER_02))
        );
        assert_eq!(
            object.fields.get("bridge"),
            Some(&backend_ref("dcim.interface", foreign_id))
        );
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
            .iter()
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
                    key: vec!["name".to_string()],
                    fields: BTreeMap::from([("name".to_string(), name_field())]),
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
        let object = &observed.objects()[0];
        assert_eq!(object.type_name().as_str(), "dcim.locationtype");
        assert_eq!(object.fields.get("name"), Some(&Value::str("campus")));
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
    async fn observe_handles_empty_types_list() {
        let server = MockServer::start();
        let dir = tempdir().unwrap();
        // dcim.device is in the registry but not the schema, so it is skipped, not an error.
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
        let _sites = server.mock(|when, then| {
            when.method(GET).path("/api/dcim/sites/");
            then.status(200).json_body(page(json!([])));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let observed = adapter
            .read(&site_schema(), &[], &state(dir.path()))
            .await
            .unwrap();
        assert!(observed.is_empty());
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
            desired: site(&site_schema(), json!({ "name": "FRA1", "slug": "fra1" })),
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
        // returns 500) must surface the lookup failure, not mask it as the
        // conflict, so the operator chases the real blocker.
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
            desired: site(&site_schema(), json!({ "name": "FRA1", "slug": "fra1" })),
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
            !chain.contains("already exists"),
            "the conflict must not mask the lookup failure, got: {chain}"
        );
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
            desired: site(&site_schema(), json!({ "name": "FRA1", "slug": "fra1" })),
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
            desired: site(&site_schema(), json!({ "name": "FRA1", "slug": "fra1" })),
        }];

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let err = adapter
            .write(&site_schema(), &ops, &state(dir.path()))
            .await
            .unwrap_err();
        let chain = format!("{err:#}");
        assert!(
            chain.contains("2 backend objects match the dcim.site key"),
            "{chain}"
        );
        assert!(chain.contains("cannot pick one"), "{chain}");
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
            desired: site(&site_schema(), json!({ "name": "FRA1-Updated" })),
            changes: vec![FieldChange {
                field: "name".to_string(),
                from: Value::str("FRA1"),
                to: Value::str("FRA1-Updated"),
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
            key: key("name", "FRA1"),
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
            key: key("name", "FRA1"),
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
            when.method(GET)
                .path("/api/dcim/sites/")
                .query_param("name", "FRA1");
            then.status(200)
                .json_body(page(json!([{ "id": site_id, "name": "FRA1" }])));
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
                .json_body_includes(r#"{"key": "assetTag", "label": "assetTag"}"#);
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
                    key: vec!["name".to_string()],
                    fields: BTreeMap::from([
                        ("name".to_string(), name_field()),
                        ("assetTag".to_string(), field(FieldType::String)),
                    ]),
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
        let fields = &mut schema.types.get_mut("dcim.site").unwrap().fields;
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
        let state = state(dir.path());
        let observed = adapter
            .read(&schema, &[TypeName::new("dcim.site")], &state)
            .await
            .unwrap();

        let lifted = lift(&observed, &state).unwrap().identified().unwrap();
        let object = lifted.objects().next().unwrap();
        let fields = &object.node.fields;
        assert_eq!(fields.get("tier"), Some(&Value::str("core")));
        assert_eq!(
            fields.get("roles"),
            Some(&Value::List(vec![Value::str("core"), Value::str("edge")]))
        );

        // and core accepts what came back against the schema that declared it.
        let inventory = Inventory {
            scope: None,
            schema,
            objects: vec![object.node.to_object()],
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
                    key: vec!["name".to_string()],
                    fields: BTreeMap::from([
                        ("name".to_string(), name_field()),
                        ("asset_tag".to_string(), field(FieldType::String)),
                    ]),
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

    // a field that already agrees is not written at all: no patch, nothing reported.
    #[tokio::test]
    async fn ensure_schema_leaves_an_agreeing_field_alone() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_existing_custom_field(
            &server,
            json!({
                "required": true,
                "description": "asset tag",
                "validation_regex": "^SITE-",
            }),
        );
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .ensure_schema(&declaring_schema(Some("^SITE-"), Some("asset tag"), true))
            .await
            .unwrap();

        assert!(report.updated_fields.is_empty());
        cf_patch.assert_calls(0);
    }

    // additive-only, one level up: a property the schema does not declare keeps
    // whatever the backend holds. the patch matcher is an exact body, so a
    // description or required key sneaking in fails to match and the test goes red.
    #[tokio::test]
    async fn ensure_schema_does_not_blank_an_undeclared_property() {
        let server = MockServer::start();
        mock_content_types(&server);
        mock_existing_custom_field(
            &server,
            json!({
                "required": true,
                "description": "written by an operator",
                "validation_regex": "",
            }),
        );
        mock_native_fields_from_options(&server, "/api/dcim/sites/", &["name", "slug"]);
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"))
                .json_body(json!({"validation_regex": "^SITE-"}));
            then.status(200).json_body(json!({}));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let report = adapter
            .ensure_schema(&declaring_schema(Some("^SITE-"), None, false))
            .await
            .unwrap();

        assert_eq!(
            report.updated_fields,
            vec!["dcim.site.asset_tag: validation_regex \"\" -> \"^SITE-\"".to_string(),],
        );
        cf_patch.assert_calls(1);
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

    // a custom field nautobot already holds for the type answers the question
    // the columns cannot, so it still converges.
    #[tokio::test]
    async fn ensure_schema_converges_an_existing_field_with_columns_unknown() {
        let server = MockServer::start();
        mock_unknown_site_columns(&server);
        mock_existing_custom_field(
            &server,
            json!({"required": false, "description": "", "validation_regex": ""}),
        );
        let cf_patch = server.mock(|when, then| {
            when.method(PATCH)
                .path(format!("/api/extras/custom-fields/{EXISTING_FIELD_ID}/"));
            then.status(200).json_body(json!({}));
        });
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();

        adapter
            .ensure_schema(&declaring_schema(None, Some("asset tag"), true))
            .await
            .unwrap();
        cf_patch.assert_calls(1);
    }

    // a type declaring only its key and a ref leaves nothing to judge.
    #[tokio::test]
    async fn preview_schema_judges_nothing_a_type_does_not_declare() {
        let server = MockServer::start();
        mock_unknown_site_columns(&server);
        mock_empty_custom_fields(&server);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();

        let mut schema = site_schema();
        let site = schema.types.get_mut("dcim.site").unwrap();
        site.fields.remove("slug");
        site.fields.insert(
            "region".to_string(),
            field(FieldType::Ref {
                target: "dcim.region".to_string(),
            }),
        );
        let report = adapter.preview_schema(&schema).await.unwrap().unwrap();
        assert!(report.created_fields.is_empty());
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

        let tags_read = observed.objects()[0].fields.get("tags");
        assert_eq!(tags_read.map(Value::to_json), Some(json!(["fabric"])));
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
