use alembic_adapter_netbox_common::{post_fields, RestClient, PAGE_SIZE};
use anyhow::Result;
use async_trait::async_trait;
use nautobot::{Client, ClientConfig, QueryBuilder};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use super::backend::Nautobot;
use super::mapping::{slugify, ExistingCustomField};
use super::ops::is_conflict_error;
use super::registry::{registry_from_object_types, ObjectTypeRegistry};

/// an existing custom field, reduced to what a provision needs: its backend id,
/// its type and the properties convergence compares.
#[derive(Debug, Clone)]
pub(super) struct CustomFieldDef {
    /// `None` for a field nautobot listed without one: it can be detected, not patched.
    pub(super) id: Option<String>,
    /// the wire spelling a create writes (`text`, `select`, ...), `None` for a
    /// field nautobot listed without one. read, never patched: a live field is
    /// not retyped.
    pub(super) field_type: Option<String>,
    pub(super) current: ExistingCustomField,
}

/// the wire spelling of a field type. the generated enum carries it in its serde
/// renames and nowhere else.
fn field_type_name(field_type: &nautobot::models::CustomFieldType) -> Option<String> {
    match serde_json::to_value(field_type.value?).ok()? {
        Value::String(name) => Some(name),
        _ => None,
    }
}

pub(super) struct NautobotClient {
    client: Client,
}

impl NautobotClient {
    pub(super) fn new(url: &str, token: &str) -> Result<Self> {
        let config = ClientConfig::new(url, token);
        let client = Client::new(config)?;
        Ok(Self { client })
    }

    pub(super) fn resource<T: DeserializeOwned>(&self, endpoint: String) -> nautobot::Resource<T> {
        nautobot::Resource::new(self.client.clone(), endpoint)
    }

    /// every object `resource` lists under `query`, following the `next` link
    /// of each page the server returns.
    pub(super) async fn list_all<T>(
        &self,
        resource: &nautobot::Resource<T>,
        query: Option<QueryBuilder>,
    ) -> Result<Vec<T>>
    where
        T: DeserializeOwned,
    {
        let query = query.unwrap_or_default().limit(PAGE_SIZE).offset(0);
        Ok(resource.paginate(Some(query))?.collect_all().await?)
    }

    pub(super) async fn fetch_custom_fields(&self) -> Result<BTreeMap<String, BTreeSet<String>>> {
        Ok(self
            .fetch_custom_field_defs()
            .await?
            .into_iter()
            .map(|(content_type, fields)| (content_type, fields.into_keys().collect()))
            .collect())
    }

    /// the same read as `fetch_custom_fields`, keeping each field's definition so
    /// provisioning can converge one that already exists.
    pub(super) async fn fetch_custom_field_defs(
        &self,
    ) -> Result<BTreeMap<String, BTreeMap<String, CustomFieldDef>>> {
        let fields = self
            .list_all(&self.client.extras().custom_fields(), None)
            .await?;
        let mut by_type: BTreeMap<String, BTreeMap<String, CustomFieldDef>> = BTreeMap::new();
        for field in fields {
            let key = field.key.clone().unwrap_or_else(|| slugify(&field.label));
            let def = CustomFieldDef {
                id: field.id.map(|id| id.to_string()),
                field_type: field_type_name(&field.r#type),
                current: ExistingCustomField {
                    required: field.required.unwrap_or(false),
                    description: field.description.clone().unwrap_or_default(),
                    validation_regex: field.validation_regex.clone().unwrap_or_default(),
                },
            };
            for content_type in field.content_types {
                by_type
                    .entry(content_type)
                    .or_default()
                    .insert(key.clone(), def.clone());
            }
        }
        Ok(by_type)
    }

    /// the choices each `select`/`multi-select` custom field currently offers,
    /// keyed by backend field id. read untyped for the reason the create posts
    /// untyped: the generated `CustomFieldChoice` mis-decodes its nested
    /// `custom_field`.
    pub(super) async fn fetch_custom_field_choices(
        &self,
    ) -> Result<BTreeMap<String, BTreeSet<String>>> {
        let resource: nautobot::Resource<Value> =
            self.resource("extras/custom-field-choices/".to_string());
        let mut by_field: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for choice in self.list_all(&resource, None).await? {
            // a read nests `custom_field`; a create posts it as a bare id.
            let field = choice.get("custom_field");
            let id = field.and_then(Value::as_str).or_else(|| {
                field
                    .and_then(|field| field.get("id"))
                    .and_then(Value::as_str)
            });
            let (Some(id), Some(value)) = (id, choice.get("value").and_then(Value::as_str)) else {
                continue;
            };
            by_field
                .entry(id.to_string())
                .or_default()
                .insert(value.to_string());
        }
        Ok(by_field)
    }

    pub(super) async fn fetch_tags(&self) -> Result<BTreeSet<String>> {
        let tags = self.list_all(&self.client.extras().tags(), None).await?;
        Ok(tags.into_iter().map(|t| t.name).collect())
    }

    /// each tag's name, keyed by its id.
    pub(super) async fn fetch_tag_names(&self) -> Result<BTreeMap<String, String>> {
        let tags = self.list_all(&self.client.extras().tags(), None).await?;
        Ok(tags
            .into_iter()
            .filter_map(|tag| Some((tag.id?.to_string(), tag.name)))
            .collect())
    }

    /// fetched once per client: nautobot.rs keeps the pairing for later calls.
    pub(super) async fn fetch_object_types(&self) -> Result<ObjectTypeRegistry> {
        registry_from_object_types(&self.client.object_types().await?)
    }
}

#[async_trait]
impl RestClient for NautobotClient {
    type Backend = Nautobot;
    type Error = nautobot::Error;

    async fn list_page(
        &self,
        endpoint: &str,
        filters: Vec<(String, String)>,
        limit: Option<usize>,
    ) -> Result<(usize, Vec<Value>), nautobot::Error> {
        let mut query = QueryBuilder::new();
        for (field, value) in filters {
            query = query.filter(field, value);
        }
        if let Some(limit) = limit {
            query = query.limit(limit);
        }
        let page = self
            .resource::<Value>(endpoint.to_string())
            .list(Some(query))
            .await?;
        Ok((page.count, page.results))
    }

    async fn create(&self, endpoint: &str, body: &Value) -> Result<Value, nautobot::Error> {
        self.resource(endpoint.to_string()).create(body).await
    }

    async fn patch(
        &self,
        endpoint: &str,
        id: &String,
        body: &Value,
    ) -> Result<Value, nautobot::Error> {
        self.resource(endpoint.to_string()).patch(id, body).await
    }

    async fn create_accepts(&self, endpoint: &str) -> Option<BTreeSet<String>> {
        post_fields(
            self.client
                .request_raw(reqwest::Method::OPTIONS, endpoint, None)
                .await,
            endpoint,
        )
    }

    async fn fetch_custom_fields(&self) -> Result<BTreeMap<String, BTreeSet<String>>> {
        NautobotClient::fetch_custom_fields(self).await
    }

    async fn fetch_tags(&self) -> Result<BTreeSet<String>> {
        NautobotClient::fetch_tags(self).await
    }

    fn is_conflict(err: &nautobot::Error) -> bool {
        is_conflict_error(err)
    }
}

impl std::ops::Deref for NautobotClient {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}
