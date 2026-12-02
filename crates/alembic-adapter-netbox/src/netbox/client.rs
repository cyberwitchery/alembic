use alembic_adapter_netbox_common::{post_fields, RestClient, PAGE_SIZE};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use netbox::{Client, ClientConfig, QueryBuilder};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use super::backend::NetBox;
use super::mapping::ExistingCustomField;
use super::ops::is_conflict_error;
use super::registry::{NetBoxRegistry, ObjectTypeRegistry};

#[derive(Debug, Clone)]
pub(super) struct CustomObjectType {
    pub(super) id: u64,
    pub(super) name: String,
    pub(super) object_type_name: Option<String>,
    pub(super) table_model_name: Option<String>,
    pub(super) description: Option<String>,
}

impl CustomObjectType {
    pub(super) fn object_type_parts(&self) -> Option<(String, String)> {
        self.object_type_name
            .as_deref()
            .and_then(|name| name.split_once('.'))
            .map(|(app, model)| (app.to_string(), model.to_string()))
    }
}

#[derive(Debug, Clone)]
pub(super) struct CustomObjectField {
    pub(super) id: u64,
    pub(super) custom_object_type: u64,
    pub(super) name: String,
    pub(super) current: ExistingCustomField,
}

/// an existing custom field, reduced to what a provision needs: its backend id
/// and the properties convergence compares.
#[derive(Debug, Clone)]
pub(super) struct CustomFieldDef {
    /// `None` for a field netbox listed without one: it can be detected, not patched.
    pub(super) id: Option<u64>,
    /// the wire spelling (`text`, `select`, ...), which decides whether it takes choices.
    pub(super) field_type: Option<String>,
    /// the choice set a `select`/`multiselect` offers its values from.
    pub(super) choice_set: Option<u64>,
    pub(super) current: ExistingCustomField,
}

/// a custom field choice set: its id, name and `[value, label]` pairs.
#[derive(Debug, Clone)]
pub(super) struct ChoiceSet {
    pub(super) id: u64,
    pub(super) name: String,
    pub(super) extra_choices: Vec<Value>,
}

pub(super) struct NetBoxClient {
    client: Client,
}

impl NetBoxClient {
    pub(super) fn new(url: &str, token: &str) -> Result<Self> {
        let client = Client::new(ClientConfig::new(url, token))?;
        Ok(Self { client })
    }

    /// every object at `endpoint`, or only those with the primary keys in
    /// `ids`, following the `next` link of each page the server returns.
    pub(super) async fn list_all<T>(&self, endpoint: &str, ids: Option<&[u64]>) -> Result<Vec<T>>
    where
        T: DeserializeOwned,
    {
        // the query goes in the path: given one, `Resource::paginate` drops the
        // endpoint's trailing slash, and netbox redirects the slashless path.
        let mut path = format!("{endpoint}?limit={PAGE_SIZE}&offset=0");
        for id in ids.unwrap_or_default() {
            path.push_str(&format!("&id={id}"));
        }
        let resource = netbox::Resource::<T>::dynamic(self.client.clone(), path);
        Ok(resource.paginate(None)?.collect_all().await?)
    }

    pub(super) async fn fetch_custom_fields(&self) -> Result<BTreeMap<String, BTreeSet<String>>> {
        Ok(self
            .fetch_custom_field_defs()
            .await?
            .into_iter()
            .map(|(object_type, fields)| (object_type, fields.into_keys().collect()))
            .collect())
    }

    /// the same read as `fetch_custom_fields`, keeping each field's definition so
    /// provisioning can converge one that already exists.
    pub(super) async fn fetch_custom_field_defs(
        &self,
    ) -> Result<BTreeMap<String, BTreeMap<String, CustomFieldDef>>> {
        let fields: Vec<netbox::models::CustomField> =
            self.list_all("extras/custom-fields/", None).await?;
        let mut by_type: BTreeMap<String, BTreeMap<String, CustomFieldDef>> = BTreeMap::new();
        for field in fields {
            let def = CustomFieldDef {
                id: field.id.map(|id| id as u64),
                field_type: field
                    .r#type
                    .value
                    .and_then(|value| serde_json::to_value(value).ok())
                    .and_then(|value| value.as_str().map(str::to_string)),
                choice_set: field
                    .choice_set
                    .flatten()
                    .and_then(|set| set.id)
                    .map(|id| id as u64),
                current: ExistingCustomField {
                    required: field.required.unwrap_or(false),
                    description: field.description.clone().unwrap_or_default(),
                    validation_regex: field.validation_regex.clone().unwrap_or_default(),
                },
            };
            for object_type in field.object_types {
                by_type
                    .entry(object_type)
                    .or_default()
                    .insert(field.name.clone(), def.clone());
            }
        }
        Ok(by_type)
    }

    /// every custom field choice set. untyped: the generated model's
    /// `choice_colors` does not decode every server's shape, and only the id,
    /// name and choices are read.
    pub(super) async fn fetch_custom_field_choice_sets(&self) -> Result<Vec<ChoiceSet>> {
        self.list_all("extras/custom-field-choice-sets/", None)
            .await?
            .into_iter()
            .map(parse_choice_set)
            .collect()
    }

    pub(super) async fn fetch_tags(&self) -> Result<BTreeSet<String>> {
        let tags: Vec<netbox::models::Tag> = self.list_all("extras/tags/", None).await?;
        Ok(tags.into_iter().map(|t| t.name).collect())
    }

    pub(super) async fn fetch_object_types(&self) -> Result<ObjectTypeRegistry> {
        let types = self.list_all("core/object-types/", None).await?;
        ObjectTypeRegistry::from_object_types(types)
    }

    pub(super) async fn fetch_custom_object_types(&self) -> Result<Option<Vec<CustomObjectType>>> {
        let items = match self
            .list_all("plugins/custom-objects/custom-object-types/", None)
            .await
        {
            Ok(items) => items,
            Err(err) if is_404_anyhow(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut types = Vec::new();
        for item in items {
            types.push(parse_custom_object_type(item)?);
        }
        Ok(Some(types))
    }

    pub(super) async fn fetch_custom_object_type_fields(
        &self,
    ) -> Result<Option<Vec<CustomObjectField>>> {
        let items = match self
            .list_all("plugins/custom-objects/custom-object-type-fields/", None)
            .await
        {
            Ok(items) => items,
            Err(err) if is_404_anyhow(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut fields = Vec::new();
        for item in items {
            fields.push(parse_custom_object_field(item)?);
        }
        Ok(Some(fields))
    }
}

#[async_trait]
impl RestClient for NetBoxClient {
    type Backend = NetBox;
    type Error = netbox::Error;

    async fn list_page(
        &self,
        endpoint: &str,
        filters: Vec<(String, String)>,
        limit: Option<usize>,
    ) -> Result<(usize, Vec<Value>), netbox::Error> {
        let mut query = QueryBuilder::new();
        for (field, value) in filters {
            query = query.filter(field, value);
        }
        if let Some(limit) = limit {
            query = query.limit(limit);
        }
        let page = self.client.resource(endpoint).list(Some(query)).await?;
        Ok((page.count, page.results))
    }

    async fn create(&self, endpoint: &str, body: &Value) -> Result<Value, netbox::Error> {
        self.client.resource(endpoint).create(body).await
    }

    async fn patch(&self, endpoint: &str, id: &u64, body: &Value) -> Result<Value, netbox::Error> {
        self.client.resource(endpoint).patch(*id, body).await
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
        NetBoxClient::fetch_custom_fields(self).await
    }

    async fn fetch_tags(&self) -> Result<BTreeSet<String>> {
        NetBoxClient::fetch_tags(self).await
    }

    fn is_conflict(err: &netbox::Error) -> bool {
        is_conflict_error(err)
    }
}

impl std::ops::Deref for NetBoxClient {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

pub(super) fn is_404_anyhow(err: &anyhow::Error) -> bool {
    err.downcast_ref::<netbox::Error>()
        .is_some_and(|e| matches!(e, netbox::Error::ApiError { status: 404, .. }))
}

pub(super) fn parse_custom_object_type(value: Value) -> Result<CustomObjectType> {
    let Value::Object(map) = value else {
        return Err(anyhow!("expected object for custom object type"));
    };
    let id = map
        .get("id")
        .and_then(as_u64)
        .ok_or_else(|| anyhow!("custom object type missing id"))?;
    let name = map
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("custom object type missing name"))?
        .to_string();
    let object_type_name = map
        .get("object_type_name")
        .and_then(Value::as_str)
        .map(|value| value.to_string());
    let table_model_name = map
        .get("table_model_name")
        .and_then(Value::as_str)
        .map(|value| value.to_string());
    let description = map
        .get("description")
        .and_then(Value::as_str)
        .map(|value| value.to_string());
    Ok(CustomObjectType {
        id,
        name,
        object_type_name,
        table_model_name,
        description,
    })
}

pub(super) fn parse_choice_set(value: Value) -> Result<ChoiceSet> {
    let id = value
        .get("id")
        .and_then(as_u64)
        .ok_or_else(|| anyhow!("custom field choice set missing id"))?;
    let name = value
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("custom field choice set missing name"))?
        .to_string();
    let extra_choices = value
        .get("extra_choices")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    Ok(ChoiceSet {
        id,
        name,
        extra_choices,
    })
}

fn parse_custom_object_field(value: Value) -> Result<CustomObjectField> {
    let Value::Object(map) = value else {
        return Err(anyhow!("expected object for custom object field"));
    };
    let id = map
        .get("id")
        .and_then(as_u64)
        .ok_or_else(|| anyhow!("custom object field missing id"))?;
    let custom_object_type = map
        .get("custom_object_type")
        .and_then(parse_custom_object_type_id)
        .ok_or_else(|| anyhow!("custom object field missing custom_object_type"))?;
    let name = map
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("custom object field missing name"))?
        .to_string();
    Ok(CustomObjectField {
        id,
        custom_object_type,
        name,
        current: ExistingCustomField {
            required: map
                .get("required")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            description: string_or_default(map.get("description")),
            validation_regex: string_or_default(map.get("validation_regex")),
        },
    })
}

fn string_or_default(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn parse_custom_object_type_id(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(raw) => raw.parse().ok(),
        Value::Object(map) => map.get("id").and_then(as_u64),
        _ => None,
    }
}

fn as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(raw) => raw.parse().ok(),
        _ => None,
    }
}
