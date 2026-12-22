//! generic rest adapter for alembic.

use alembic_adapter_sdk::{http_unavailable, ApplyReport, BackendId, Created, Op, Writer};
use alembic_core::tree::fields_to_json;
use alembic_core::{Fields, JsonMap, Key, Observed, Schema, Type, TypeName, TypeSchema};
use alembic_engine::{apply_journaled, bullet_list, Adapter, Emitter, Observation, Observer};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// configuration for the generic rest adapter.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenericConfig {
    /// base url for the api.
    pub base_url: String,
    /// authentication headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// type-to-endpoint mappings.
    pub types: BTreeMap<String, EndpointConfig>,
}

/// endpoint configuration for a specific type.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointConfig {
    /// path for listing and creating objects.
    pub path: String,
    /// json path to the results array in the list response (default: root).
    pub results_path: Option<String>,
    /// json path to the next-page url in the list response (default: unset, one
    /// request per list).
    pub next_path: Option<String>,
    /// json path to the object id (default: "id").
    #[serde(default = "default_id_path")]
    pub id_path: String,
    /// strategy for deletions.
    #[serde(default)]
    pub delete_strategy: DeleteStrategy,
    /// method for updates (default: PATCH).
    #[serde(default = "default_update_method")]
    pub update_method: String,
}

fn default_id_path() -> String {
    "id".to_string()
}

fn default_update_method() -> String {
    "PATCH".to_string()
}

/// reqwest's own default, kept because the custom redirect policy replaces it.
const REDIRECT_LIMIT: usize = 10;

/// strategy for deleting objects.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeleteStrategy {
    /// deletes are not supported for this type.
    #[default]
    None,
    /// delete via DELETE method to path + id.
    Standard,
}

/// whether `err` says the service could not be reached or refused the credentials.
pub fn is_unavailable(err: &(dyn std::error::Error + 'static)) -> bool {
    err.downcast_ref::<reqwest::Error>().is_some_and(|err| {
        http_unavailable(
            err.is_connect() || err.is_timeout(),
            err.status().map(|status| status.as_u16()),
        )
    })
}

pub struct GenericAdapter {
    config: GenericConfig,
    client: reqwest::Client,
}

impl GenericAdapter {
    pub fn new(config: GenericConfig) -> Result<Self> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (k, v) in &config.headers {
            let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())?;
            let value = reqwest::header::HeaderValue::from_str(v)?;
            headers.insert(name, value);
        }

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .redirect(same_origin_redirects())
            .build()?;

        for (type_name, endpoint) in &config.types {
            match endpoint.update_method.as_str() {
                "PATCH" | "PUT" => {}
                other => {
                    return Err(anyhow!(
                        "invalid update_method {:?} for type {} (expected PATCH or PUT)",
                        other,
                        type_name
                    ));
                }
            }

            // a path of only separators walks nowhere and would report the
            // response root as the wrong shape on every read.
            if let Some(next_path) = &endpoint.next_path {
                if next_path.split('.').all(str::is_empty) {
                    return Err(anyhow!(
                        "invalid next_path {:?} for type {} (no path segments; omit the key for a single-page endpoint)",
                        next_path,
                        type_name
                    ));
                }
            }
        }

        Ok(Self { config, client })
    }

    fn endpoint(&self, type_name: &TypeName) -> Result<&EndpointConfig> {
        self.config
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("no config for {}", type_name))
    }

    async fn apply_delete(&self, type_name: &TypeName, id: &BackendId) -> Result<()> {
        let endpoint = self.endpoint(type_name)?;

        match endpoint.delete_strategy {
            DeleteStrategy::Standard => {
                let url = self.backend_id_to_url(endpoint, id);
                let resp = self.client.delete(&url).send().await?;
                match resp.error_for_status() {
                    Ok(_) => {}
                    // already gone: a prior run (or another actor) removed it.
                    Err(err) if err.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                        tracing::warn!(type_name = %type_name, "delete target already gone");
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            DeleteStrategy::None => {
                return Err(anyhow!(
                    "delete not supported for type {} (delete_strategy: none)",
                    type_name
                ));
            }
        }
        Ok(())
    }

    /// refuse a plan holding a delete this config cannot perform, before any op
    /// is applied: config presence, delete strategy and backend id, in one
    /// pass. found in the delete phase instead, the creates and updates have
    /// landed and the journal makes every re-run fail at the same delete.
    fn guard_deletable_ops(&self, ops: &[Op]) -> Result<()> {
        let mut unconfigured = BTreeSet::new();
        let mut declining = BTreeSet::new();
        let mut unidentified = BTreeSet::new();

        for op in ops {
            let Op::Delete {
                type_name,
                key,
                backend_id,
                ..
            } = op
            else {
                continue;
            };
            match self.config.types.get(type_name.as_str()) {
                None => {
                    unconfigured.insert(format!(
                        "no config for {type_name}; add a types: entry for it"
                    ));
                }
                Some(endpoint) => match endpoint.delete_strategy {
                    DeleteStrategy::None => {
                        declining.insert(format!(
                            "delete not supported for type {type_name} (delete_strategy: none); set delete_strategy: standard"
                        ));
                    }
                    DeleteStrategy::Standard => {}
                },
            }
            if backend_id.is_none() {
                unidentified.insert(format!(
                    "delete requires backend id for {type_name} {key}; re-plan against the backend"
                ));
            }
        }

        // grouped by cause and named, not counted: each is its own edit, and
        // stopping at the first leaves the rest to be found one apply at a time.
        let blocked: Vec<String> = unconfigured
            .into_iter()
            .chain(declining)
            .chain(unidentified)
            .collect();
        if blocked.is_empty() {
            return Ok(());
        }
        Err(anyhow!(
            "plan holds deletes this config cannot apply; nothing was applied:\n{}",
            bullet_list(&blocked)
        ))
    }

    fn backend_id_to_url(&self, endpoint: &EndpointConfig, id: &BackendId) -> String {
        let id_str = match id {
            BackendId::Int(n) => n.to_string(),
            BackendId::String(s) => s.clone(),
        };
        format!(
            "{}/{}/{}",
            self.config.base_url.trim_end_matches('/'),
            endpoint.path.trim_matches('/'),
            id_str
        )
    }
}

#[async_trait]
impl Observer for GenericAdapter {
    async fn read(
        &self,
        schema: &Schema,
        types: &[TypeName],
        _state: &alembic_engine::StateStore,
    ) -> Result<Observation> {
        let requested: BTreeSet<TypeName> = if types.is_empty() {
            self.config
                .types
                .keys()
                .map(|s| TypeName::new(s.clone()))
                .collect()
        } else {
            types.iter().cloned().collect()
        };

        let mut tasks = Vec::new();
        for type_name in requested {
            let endpoint = self
                .config
                .types
                .get(type_name.as_str())
                .ok_or_else(|| anyhow!("no generic config for type {}", type_name))?
                .clone();
            let type_schema = schema
                .types
                .get(type_name.as_str())
                .ok_or_else(|| anyhow!("missing schema for {}", type_name))?
                .clone();
            let ty = Type::of(type_name.as_str(), &type_schema);

            let client = self.client.clone();
            let base_url = self.config.base_url.clone();

            tasks.push(tokio::spawn(async move {
                let results =
                    list_endpoint_results(&client, &base_url, &endpoint, &type_name).await?;

                let mut objects = Vec::new();
                for item in results {
                    let id_val = resolve_path(&item, &endpoint.id_path)?;
                    let backend_id = parse_backend_id(id_val)?;
                    objects.push(observed(&ty, &type_schema, backend_id, item)?);
                }
                Ok::<Vec<Observed>, anyhow::Error>(objects)
            }));
        }

        let mut objects = Vec::new();
        for result in futures::future::join_all(tasks).await {
            objects.extend(result??);
        }
        Observation::from_objects(objects)
    }
}

#[async_trait]
impl Emitter for GenericAdapter {
    async fn write(
        &self,
        schema: &Schema,
        ops: &[Op],
        state: &alembic_engine::StateStore,
    ) -> Result<ApplyReport> {
        self.guard_deletable_ops(ops)?;
        let mut writer = GenericWriter {
            adapter: self,
            schema,
        };
        apply_journaled(state, "generic", ops, &mut writer).await
    }
}

/// the writes of one apply: each object encoded and sent to its type's endpoint.
struct GenericWriter<'a> {
    adapter: &'a GenericAdapter,
    schema: &'a Schema,
}

#[async_trait]
impl Writer for GenericWriter<'_> {
    type Error = anyhow::Error;

    async fn create(
        &mut self,
        type_name: &TypeName,
        fields: &Fields<BackendId>,
    ) -> Result<Created<anyhow::Error>> {
        let adapter = self.adapter;
        let endpoint = adapter.endpoint(type_name)?;
        let url = format!(
            "{}/{}",
            adapter.config.base_url.trim_end_matches('/'),
            endpoint.path.trim_start_matches('/')
        );

        let resp = adapter
            .client
            .post(&url)
            .json(&fields_to_json(fields))
            .send()
            .await?;
        let resp = match resp.error_for_status() {
            Ok(resp) => resp,
            // a prior (possibly interrupted) run may already have created this object.
            Err(err) if err.status() == Some(reqwest::StatusCode::CONFLICT) => {
                return Ok(Created::Conflict(err.into()));
            }
            Err(err) => return Err(err.into()),
        };
        let body: serde_json::Value = resp.json().await?;

        let id_val = resolve_path(&body, &endpoint.id_path)?;
        Ok(Created::New(parse_backend_id(id_val)?))
    }

    async fn update(
        &mut self,
        type_name: &TypeName,
        id: &BackendId,
        fields: &Fields<BackendId>,
    ) -> Result<()> {
        let adapter = self.adapter;
        let endpoint = adapter.endpoint(type_name)?;
        let url = adapter.backend_id_to_url(endpoint, id);

        let req = match endpoint.update_method.as_str() {
            "PUT" => adapter.client.put(&url),
            _ => adapter.client.patch(&url),
        };
        req.json(&fields_to_json(fields))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    async fn delete(&mut self, type_name: &TypeName, id: &BackendId) -> Result<()> {
        self.adapter.apply_delete(type_name, id).await
    }

    /// lists the endpoint and compares each object's key as the read returns it.
    async fn find(
        &mut self,
        type_name: &TypeName,
        key: &Key<BackendId>,
    ) -> Result<Option<BackendId>> {
        let adapter = self.adapter;
        let endpoint = adapter.endpoint(type_name)?;
        let type_schema = self
            .schema
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
        let ty = Type::of(type_name.as_str(), type_schema);
        let results = list_endpoint_results(
            &adapter.client,
            &adapter.config.base_url,
            endpoint,
            type_name,
        )
        .await?;

        // collect every key match: several backend objects sharing the key is
        // an error naming them all, never a pick among candidates.
        let mut matches: Vec<BackendId> = Vec::new();
        for item in results {
            let id_val = resolve_path(&item, &endpoint.id_path)?;
            let id = parse_backend_id(id_val)?;
            let listed = observed(&ty, type_schema, id.clone(), item)?;
            // an object listed without a key field would never match and leave
            // the conflict unexplained.
            if let Some(field) = ty
                .key
                .iter()
                .find(|field| !listed.fields.contains_key(*field))
            {
                return Err(anyhow!(
                    "{} lists {type_name} {id} without its key field `{field}`: a key field \
                     must be declared in `fields:` and returned by the backend",
                    endpoint.path.trim_end_matches('/')
                ));
            }
            if listed.key() == *key {
                matches.push(id);
            }
        }
        match matches.as_slice() {
            [] => Ok(None),
            [_] => Ok(Some(matches.remove(0))),
            many => Err(anyhow!(
                "{} backend objects match the {} key {}: backend ids {}; alembic cannot \
                 pick one, so resolve the collision or key the type the way the backend \
                 scopes uniqueness",
                many.len(),
                type_name,
                key,
                many.iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        }
    }
}

impl Adapter for GenericAdapter {}

/// list an endpoint and return its results array (from `results_path` when set,
/// else the response root), following `next_path` across pages when it is set.
/// shared by `read` and `lookup_backend_id` so the 409-recovery path fetches and
/// extracts identically to observation.
async fn list_endpoint_results(
    client: &reqwest::Client,
    base_url: &str,
    endpoint: &EndpointConfig,
    type_name: &TypeName,
) -> Result<Vec<serde_json::Value>> {
    let mut url = format!(
        "{}/{}",
        base_url.trim_end_matches('/'),
        endpoint.path.trim_start_matches('/')
    );
    let mut results = Vec::new();
    let mut visited = BTreeSet::new();

    loop {
        if !visited.insert(url.clone()) {
            return Err(anyhow!(
                "pagination loop for {}: {} was already fetched",
                type_name,
                url
            ));
        }

        let resp = client.get(&url).send().await?.error_for_status()?;
        let body: serde_json::Value = resp.json().await?;
        results.extend(extract_results(&body, endpoint, type_name, &url)?);

        let Some(next_path) = &endpoint.next_path else {
            break;
        };
        let first_page = visited.len() == 1;
        let Some(next) = next_page_url(&body, next_path, type_name, &url, first_page)? else {
            break;
        };
        url = resolve_next_url(base_url, &url, &next, type_name)?;
    }

    Ok(results)
}

/// extract one page's results array. `url` names the page in errors, since a
/// shape that broke on page four says nothing without it.
fn extract_results(
    body: &serde_json::Value,
    endpoint: &EndpointConfig,
    type_name: &TypeName,
    url: &str,
) -> Result<Vec<serde_json::Value>> {
    if let Some(path) = &endpoint.results_path {
        Ok(resolve_path(body, path)
            .map_err(|err| anyhow!("{} for {} at {}", err, type_name, url))?
            .as_array()
            .ok_or_else(|| {
                anyhow!(
                    "expected array at path {} for {} at {}",
                    path,
                    type_name,
                    url
                )
            })?
            .clone())
    } else if let Some(arr) = body.as_array() {
        Ok(arr.clone())
    } else {
        Err(anyhow!(
            "expected array in list response for {} at {}",
            type_name,
            url
        ))
    }
}

/// read the next-page url out of a list response. an absent key, an explicit
/// null and an empty string all mean "last page"; any other shape is an error,
/// because silently stopping on an unexpected one is the bug this follows.
///
/// a segment above the final key missing from the *first* page is a mistyped
/// `next_path` rather than a last page, and errors as `results_path` does. a
/// later page is allowed to drop the envelope once it has nothing left to link.
fn next_page_url(
    body: &serde_json::Value,
    path: &str,
    type_name: &TypeName,
    url: &str,
    first_page: bool,
) -> Result<Option<String>> {
    let mut current = body;
    let mut segments = path
        .split('.')
        .filter(|segment| !segment.is_empty())
        .peekable();
    while let Some(segment) = segments.next() {
        match current.get(segment) {
            Some(value) => current = value,
            None if segments.peek().is_none() || !first_page => return Ok(None),
            None => {
                return Err(anyhow!(
                    "path segment not found: {} at next_path {} for {} at {}",
                    segment,
                    path,
                    type_name,
                    url
                ))
            }
        }
    }

    match current {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::String(next) if next.is_empty() => Ok(None),
        serde_json::Value::String(next) => Ok(Some(next.clone())),
        other => Err(anyhow!(
            "expected string or null at next_path {} for {} at {}, got {}",
            path,
            type_name,
            url,
            json_kind(other)
        )),
    }
}

/// resolve a next-page url against the page that returned it and refuse one that
/// leaves `base_url`'s origin. the client carries the operator's auth headers on
/// every request it makes, so following an off-host next would hand that token
/// to a third party.
fn resolve_next_url(
    base_url: &str,
    current_url: &str,
    next: &str,
    type_name: &TypeName,
) -> Result<String> {
    let base = reqwest::Url::parse(base_url)
        .map_err(|err| anyhow!("invalid base_url {} for {}: {}", base_url, type_name, err))?;
    let current = reqwest::Url::parse(current_url).map_err(|err| {
        anyhow!(
            "invalid page url {} for {}: {}",
            current_url,
            type_name,
            err
        )
    })?;
    let resolved = current
        .join(next)
        .map_err(|err| anyhow!("invalid next url {} for {}: {}", next, type_name, err))?;

    if resolved.origin() != base.origin() {
        return Err(anyhow!(
            "next url {} for {} leaves the configured origin {}; refusing to send credentials to another host",
            resolved,
            type_name,
            base.origin().ascii_serialization()
        ));
    }

    Ok(resolved.to_string())
}

/// follow a redirect only while it stays on the origin that issued it, the same
/// test `resolve_next_url` applies to a next url. reqwest strips `authorization`
/// and friends across hosts, but `headers` is an arbitrary map, so a token
/// configured as `X-API-Key` would ride along.
fn same_origin_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let Some(origin) = attempt.previous().last().map(reqwest::Url::origin) else {
            return attempt.follow();
        };
        if origin != attempt.url().origin() {
            let refused = anyhow!(
                "redirect to {} leaves the origin {}; refusing to send credentials to another host",
                attempt.url(),
                origin.ascii_serialization()
            );
            return attempt.error(refused);
        }
        // a custom policy does not get reqwest's default hop limit.
        if attempt.previous().len() > REDIRECT_LIMIT {
            return attempt.error(anyhow!("too many redirects (limit {})", REDIRECT_LIMIT));
        }
        attempt.follow()
    })
}

fn json_kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn resolve_path(value: &serde_json::Value, path: &str) -> Result<serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        if segment.is_empty() {
            continue;
        }
        current = current
            .get(segment)
            .ok_or_else(|| anyhow!("path segment not found: {}", segment))?;
    }
    Ok(current.clone())
}

/// decode a backend id from the id-path value the api returned.
fn parse_backend_id(id_val: serde_json::Value) -> Result<BackendId> {
    match id_val {
        serde_json::Value::Number(n) => Ok(BackendId::Int(
            n.as_u64().ok_or_else(|| anyhow!("invalid integer id"))?,
        )),
        serde_json::Value::String(s) => Ok(BackendId::String(s)),
        _ => Err(anyhow!("id must be number or string")),
    }
}

/// one listed item as the read returns it.
fn observed(
    ty: &std::sync::Arc<Type>,
    type_schema: &TypeSchema,
    backend_id: BackendId,
    item: serde_json::Value,
) -> Result<Observed> {
    let serde_json::Value::Object(map) = item else {
        return Err(anyhow!("expected object in results"));
    };
    let raw: JsonMap = map.into_iter().collect::<BTreeMap<_, _>>().into();
    Ok(Observed::read(ty, type_schema, Some(backend_id), &raw))
}

#[cfg(test)]
mod tests;
