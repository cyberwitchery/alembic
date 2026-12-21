//! generic rest adapter for alembic.

use alembic_adapter_sdk::apply_retry::{is_missing_ref_error, RetryApplyDriver};
use alembic_adapter_sdk::{http_unavailable, AppliedOp, ApplyReport, BackendId, Op};
use alembic_core::{
    Fields, JsonMap, Key, Node, Observed, Ref, Schema, Type, TypeName, TypeSchema, Uid, Value,
};
use alembic_engine::{
    apply_journaled, bullet_list, describe_missing_refs, resolved_ids_identity, Adapter,
    ApplyDriver, Emitter, Observation, Observer, ResolvedIds,
};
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

    async fn apply_create(
        &self,
        uid: Uid,
        type_name: &TypeName,
        desired: &Node,
        schema: &Schema,
        resolved: &mut ResolvedIds<BackendId>,
    ) -> Result<AppliedOp> {
        let endpoint = self
            .config
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("no config for {}", type_name))?;
        let type_schema = schema
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;

        let url = format!(
            "{}/{}",
            self.config.base_url.trim_end_matches('/'),
            endpoint.path.trim_start_matches('/')
        );
        let body = request_body(desired, resolved)?;

        let resp = self.client.post(&url).json(&body).send().await?;
        let resp = match resp.error_for_status() {
            Ok(resp) => resp,
            Err(err) if err.status() == Some(reqwest::StatusCode::CONFLICT) => {
                // a prior (possibly interrupted) run may already have created this
                // object; report the existing one as adopted, and the engine decides
                // whether the plan allows that.
                if let Some(existing) = self
                    .lookup_backend_id(desired, endpoint, type_schema, resolved)
                    .await?
                {
                    resolved.insert(type_name.as_str(), uid, existing.clone());
                    return Ok(AppliedOp {
                        uid,
                        type_name: type_name.clone(),
                        backend_id: Some(existing),
                        adopted: true,
                    });
                }
                return Err(err.into());
            }
            Err(err) => return Err(err.into()),
        };
        let body: serde_json::Value = resp.json().await?;

        let id_val = resolve_path(&body, &endpoint.id_path)?;
        let backend_id = parse_backend_id(id_val)?;
        resolved.insert(type_name.as_str(), uid, backend_id.clone());

        Ok(AppliedOp {
            uid,
            type_name: type_name.clone(),
            backend_id: Some(backend_id),
            adopted: false,
        })
    }

    /// list the endpoint and return the backend id of the object holding
    /// `desired`'s key, or `None` when no such object exists. used to recover
    /// from a create conflict.
    async fn lookup_backend_id(
        &self,
        desired: &Node,
        endpoint: &EndpointConfig,
        type_schema: &TypeSchema,
        resolved: &ResolvedIds<BackendId>,
    ) -> Result<Option<BackendId>> {
        let type_name = desired.type_name();
        let key = desired.key();
        let wanted = key_as_held(&key, resolved)?;
        let results =
            list_endpoint_results(&self.client, &self.config.base_url, endpoint, type_name).await?;

        // collect every key match: several backend objects sharing the key is
        // an error naming them all, never a pick among candidates.
        let mut matches: Vec<BackendId> = Vec::new();
        for item in results {
            let id_val = resolve_path(&item, &endpoint.id_path)?;
            let id = parse_backend_id(id_val)?;
            let listed = observed(&desired.ty, type_schema, id.clone(), item)?;
            // an object listed without a key field would never match and leave
            // the conflict unexplained.
            if let Some(field) = desired
                .ty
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
            if listed.key() == wanted {
                matches.push(id);
            }
        }
        match matches.as_slice() {
            [] => {}
            [_] => return Ok(Some(matches.remove(0))),
            many => {
                return Err(anyhow!(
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
                ))
            }
        }
        Ok(None)
    }

    async fn apply_update(
        &self,
        uid: Uid,
        type_name: &TypeName,
        desired: &Node,
        backend_id: Option<&BackendId>,
        resolved: &ResolvedIds<BackendId>,
    ) -> Result<AppliedOp> {
        let endpoint = self
            .config
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("no config for {}", type_name))?;

        // an update without a backend id follows a create of the same object in this
        // write (a ref deferred to break a cycle), so the id is the one it just got
        let id = backend_id
            .or_else(|| resolved.get(type_name.as_str(), &uid))
            .ok_or_else(|| anyhow!("update requires backend id"))?;
        let url = self.backend_id_to_url(endpoint, id);
        let body = request_body(desired, resolved)?;

        let req = match endpoint.update_method.as_str() {
            "PUT" => self.client.put(&url),
            _ => self.client.patch(&url),
        };

        req.json(&body).send().await?.error_for_status()?;

        Ok(AppliedOp {
            uid,
            type_name: type_name.clone(),
            backend_id: Some(id.clone()),
            adopted: false,
        })
    }

    async fn apply_delete(&self, type_name: &TypeName, id: &BackendId) -> Result<()> {
        let endpoint = self
            .config
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("no config for {}", type_name))?;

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

        let mut resolved = resolved_ids_identity(state);
        for op in ops {
            if let Op::Create { uid, type_name, .. } = op {
                resolved.remove(type_name.as_str(), uid);
            }
        }

        struct Driver<'a> {
            adapter: &'a GenericAdapter,
            resolved: ResolvedIds<BackendId>,
            schema: &'a Schema,
        }

        #[async_trait]
        impl RetryApplyDriver for Driver<'_> {
            type Error = anyhow::Error;

            async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                match op {
                    Op::Create {
                        uid,
                        type_name,
                        desired,
                    } => {
                        self.adapter
                            .apply_create(*uid, type_name, desired, self.schema, &mut self.resolved)
                            .await
                    }
                    Op::Update {
                        uid,
                        type_name,
                        desired,
                        backend_id,
                        ..
                    } => {
                        self.adapter
                            .apply_update(
                                *uid,
                                type_name,
                                desired,
                                backend_id.as_ref(),
                                &self.resolved,
                            )
                            .await
                    }
                    Op::Delete { .. } => unreachable!("delete ops filtered before retry"),
                }
            }

            fn is_retryable(&self, err: &anyhow::Error) -> bool {
                is_missing_ref_error(err.as_ref())
            }
        }

        #[async_trait]
        impl ApplyDriver for Driver<'_> {
            fn record_applied(&mut self, applied: &[AppliedOp]) {
                for op in applied {
                    if let Some(backend_id) = &op.backend_id {
                        self.resolved
                            .insert(op.type_name.as_str(), op.uid, backend_id.clone());
                    }
                }
            }

            fn missing_refs(&self, pending: &[Op]) -> String {
                describe_missing_refs(pending, &self.resolved)
            }

            async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                let Op::Delete {
                    uid,
                    type_name,
                    backend_id,
                    ..
                } = op
                else {
                    return Err(anyhow!("expected delete op"));
                };
                let id = backend_id
                    .as_ref()
                    .ok_or_else(|| anyhow!("delete requires backend id"))?;
                self.adapter.apply_delete(type_name, id).await?;
                Ok(AppliedOp {
                    uid: *uid,
                    type_name: type_name.clone(),
                    backend_id: None,
                    adopted: false,
                })
            }
        }

        let mut driver = Driver {
            adapter: self,
            resolved,
            schema,
        };
        apply_journaled(state, "generic", ops, &mut driver).await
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

/// `key` as the backend holds it, each ref as the backend id of its target.
fn key_as_held(key: &Key, resolved: &ResolvedIds<BackendId>) -> Result<Fields<BackendId>> {
    key.iter()
        .map(|(field, value)| {
            let held = value.clone().try_map_refs(&mut |reference: Ref| {
                let id = resolved.require(reference.target.as_str(), &reference.id)?;
                anyhow::Ok(Value::Ref(Ref {
                    target: reference.target,
                    id: id.clone(),
                }))
            })?;
            Ok((field.clone(), held))
        })
        .collect()
}

/// the body of a write: every field of `desired`, a ref as the backend id
/// (number or string) of its target.
fn request_body(desired: &Node, resolved: &ResolvedIds<BackendId>) -> Result<serde_json::Value> {
    alembic_engine::build_request_body(&desired.fields, resolved, |id| match id {
        BackendId::Int(n) => serde_json::Value::Number((*n).into()),
        BackendId::String(s) => serde_json::Value::String(s.clone()),
    })
}

#[cfg(test)]
mod tests;
