use crate::{Backend, BackendKey};
use alembic_adapter_sdk::BackendId;
use alembic_core::{key_string, Key, TypeName, TypeSchema, Uid};
use alembic_engine::query_filters_from_key;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt::Display;

/// the page size a listing asks for. a server that caps it lower answers with
/// shorter pages, and the listing follows them.
pub const PAGE_SIZE: usize = 200;

pub const ID_CHUNK: usize = 100;

type Id<C> = <<C as RestClient>::Backend as Backend>::Id;

#[async_trait]
pub trait RestClient: Send + Sync {
    type Backend: Backend;
    type Error: StdError + Send + Sync + 'static;

    async fn list_page(
        &self,
        endpoint: &str,
        filters: Vec<(String, String)>,
        limit: Option<usize>,
    ) -> Result<(usize, Vec<Value>), Self::Error>;

    async fn create(&self, endpoint: &str, body: &Value) -> Result<Value, Self::Error>;

    async fn patch(
        &self,
        endpoint: &str,
        id: &<Self::Backend as Backend>::Id,
        body: &Value,
    ) -> Result<Value, Self::Error>;

    async fn create_accepts(&self, endpoint: &str) -> Option<BTreeSet<String>>;

    async fn fetch_custom_fields(&self) -> Result<BTreeMap<String, BTreeSet<String>>>;

    async fn fetch_tags(&self) -> Result<BTreeSet<String>>;

    fn is_conflict(err: &Self::Error) -> bool;
}

/// the fields an endpoint's create accepts, from its OPTIONS metadata. this
/// holds on an endpoint with no objects yet; `None` when the server does not
/// answer, so a caller can fall back to reading a sample object instead.
pub fn post_fields<E: Display>(
    metadata: Result<Value, E>,
    endpoint: &str,
) -> Option<BTreeSet<String>> {
    match metadata {
        Ok(metadata) => metadata
            .pointer("/actions/POST")
            .and_then(Value::as_object)
            .map(|post| post.keys().cloned().collect()),
        Err(err) => {
            tracing::debug!(endpoint, error = %err, "no OPTIONS metadata for endpoint");
            None
        }
    }
}

pub fn is_conflict(status: u16, message: &str, body: &str) -> bool {
    if !matches!(status, 400 | 409) {
        return false;
    }
    let message = message.to_lowercase();
    let body = body.to_lowercase();
    message.contains("already exists")
        || message.contains("unique")
        || body.contains("already exists")
        || body.contains("unique")
}

pub fn op_backend_id<B: Backend>(backend_id: &Option<BackendId>) -> Result<Option<B::Id>> {
    match backend_id {
        Some(id) => B::Id::from_backend(id).map(Some).ok_or_else(|| {
            anyhow!(
                "{} requires {} backend id",
                B::NAME,
                <B::Id as BackendKey>::KIND
            )
        }),
        None => Ok(None),
    }
}

/// list the endpoint and return the backend id of the object whose key matches,
/// or `None` when no such object exists. used to recover from a create conflict.
/// a key matching several backend objects is an error naming the count:
/// alembic never picks among same-key objects.
pub async fn lookup_backend_id<C: RestClient>(
    client: &C,
    type_name: &TypeName,
    endpoint: &str,
    type_schema: &TypeSchema,
    key: &Key,
    resolved: &BTreeMap<Uid, Id<C>>,
) -> Result<Option<Id<C>>> {
    let filters = query_filters_from_key(type_schema, key, resolved)?;
    let (count, results) = client.list_page(endpoint, filters, None).await?;
    if count > 1 {
        return Err(anyhow!(
            "{} backend objects match the {} key {}; alembic cannot pick one, so \
             resolve the collision or key the type the way the backend scopes uniqueness",
            count,
            type_name,
            key_string(key)
        ));
    }
    let Some(item) = results.into_iter().next() else {
        return Ok(None);
    };
    let id = item
        .get("id")
        .and_then(Id::<C>::from_value)
        .ok_or_else(|| anyhow!("{} lookup missing id", type_name))?;
    Ok(Some(id))
}

pub async fn find_backend_id<C: RestClient>(
    client: &C,
    type_name: &TypeName,
    endpoint: &str,
    type_schema: &TypeSchema,
    key: &Key,
    resolved: &BTreeMap<Uid, Id<C>>,
) -> Result<Id<C>> {
    lookup_backend_id(client, type_name, endpoint, type_schema, key, resolved)
        .await
        .and_then(|found| {
            found.ok_or_else(|| anyhow!("{} not found for key {}", type_name, key_string(key)))
        })
}

#[allow(clippy::too_many_arguments)]
pub async fn create_or_adopt<C: RestClient>(
    client: &C,
    uid: Uid,
    type_name: &TypeName,
    endpoint: &str,
    type_schema: &TypeSchema,
    key: &Key,
    body: &Value,
    resolved: &mut BTreeMap<Uid, Id<C>>,
) -> Result<(Id<C>, bool)> {
    let response = match client.create(endpoint, body).await {
        Ok(response) => response,
        Err(err) if C::is_conflict(&err) => {
            if let Some(existing) =
                lookup_backend_id(client, type_name, endpoint, type_schema, key, resolved).await?
            {
                resolved.insert(uid, existing.clone());
                return Ok((existing, true));
            }
            return Err(err.into());
        }
        Err(err) => return Err(err.into()),
    };
    let backend_id = response
        .get("id")
        .and_then(Id::<C>::from_value)
        .ok_or_else(|| anyhow!("create {} returned no id", type_name))?;
    resolved.insert(uid, backend_id.clone());
    Ok((backend_id, false))
}

#[allow(clippy::too_many_arguments)]
pub async fn update<C: RestClient>(
    client: &C,
    uid: Uid,
    type_name: &TypeName,
    endpoint: &str,
    type_schema: &TypeSchema,
    key: &Key,
    backend_id: Option<Id<C>>,
    body: &Value,
    resolved: &BTreeMap<Uid, Id<C>>,
) -> Result<Id<C>> {
    let id = if let Some(id) = backend_id {
        id
    } else if let Some(id) = resolved.get(&uid).cloned() {
        id
    } else {
        find_backend_id(client, type_name, endpoint, type_schema, key, resolved)
            .await
            .with_context(|| format!("resolve backend id for {}", type_name))?
    };
    client.patch(endpoint, &id, body).await?;
    Ok(id)
}

/// creates each tag from its payload, and returns the tags this call created. a
/// tag that lost the race and already existed is not one of them.
pub async fn create_tags<C: RestClient>(
    client: &C,
    tags: Vec<(String, Value)>,
) -> Result<Vec<String>> {
    let mut created = Vec::new();
    for (tag, payload) in tags {
        if let Err(err) = client.create("extras/tags/", &payload).await {
            let existing = client.fetch_tags().await?;
            if existing.contains(&tag) {
                tracing::warn!(tag = %tag, "tag already exists");
                continue;
            }
            return Err(err.into());
        }
        created.push(tag);
    }
    Ok(created)
}
