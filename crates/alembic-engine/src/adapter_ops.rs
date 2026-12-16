use crate::mapping::{supports_feature, tags_from_value};
use crate::types::ObservedObject;
use crate::StateStore;
use alembic_adapter_sdk::{AdapterApplyError, BackendId, Op, StateMappings};
use alembic_core::{
    key_string, uid_v5, FieldType, JsonMap, Key, Schema, TypeName, TypeSchema, Uid,
};
use anyhow::{anyhow, Result};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub fn build_key_from_schema(type_schema: &TypeSchema, attrs: &JsonMap) -> Result<Key> {
    let mut map = BTreeMap::new();
    for field in type_schema.key.keys() {
        let Some(value) = attrs.get(field) else {
            return Err(anyhow!("missing key field {field}"));
        };
        map.insert(field.clone(), value.clone());
    }
    Ok(Key::from(map))
}

/// collect the distinct tag names referenced by a batch of ops, erroring if a
/// type is unknown or does not support tags. `features_for` returns a type's
/// backend feature set (`None` = unknown type), keeping the adapter's registry
/// type out of the engine.
pub fn collect_tag_names(
    ops: &[Op],
    features_for: impl Fn(&TypeName) -> Option<BTreeSet<String>>,
) -> Result<BTreeSet<String>> {
    let mut tags = BTreeSet::new();
    for op in ops {
        let (type_name, desired) = match op {
            Op::Create {
                type_name, desired, ..
            } => (type_name, desired),
            Op::Update {
                type_name, desired, ..
            } => (type_name, desired),
            Op::Delete { .. } => continue,
        };
        if let Some(tag_value) = desired.attrs.get("tags") {
            let features =
                features_for(type_name).ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            if !supports_feature(&features, &["tags"]) {
                return Err(anyhow!("{} does not support tags", type_name));
            }
            for tag in tags_from_value(tag_value)? {
                tags.insert(tag);
            }
        }
    }
    Ok(tags)
}

pub fn build_request_body<Id, F>(
    type_schema: &TypeSchema,
    attrs: &JsonMap,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    let mut map = Map::new();
    for (key, value) in attrs.iter() {
        let field_schema = type_schema
            .fields
            .get(key)
            .ok_or_else(|| anyhow!("missing schema for field {key}"))?;
        if value.is_null() {
            map.insert(key.clone(), Value::Null);
            continue;
        }
        map.insert(
            key.clone(),
            resolve_value_for_type(&field_schema.r#type, value.clone(), resolved, encode_ref)?,
        );
    }
    Ok(Value::Object(map))
}

pub fn resolve_value_for_type<Id, F>(
    field_type: &FieldType,
    value: Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    match field_type {
        FieldType::Ref { target } => resolve_ref_value(target, value, resolved, encode_ref),
        FieldType::ListRef { target } => {
            resolve_list_ref_value(target, value, resolved, encode_ref)
        }
        FieldType::List { item } => resolve_list_value(item, value, resolved, encode_ref),
        FieldType::Map { value: inner } => resolve_map_value(inner, value, resolved, encode_ref),
        // scalar leaves pass through unchanged; enumerated explicitly so a new
        // ref-bearing FieldType variant forces a compile error here.
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => Ok(value),
    }
}

pub fn query_filters_from_key<Id>(
    type_schema: &TypeSchema,
    key: &Key,
    resolved: &ResolvedIds<Id>,
) -> Result<Vec<(String, String)>>
where
    Id: ToString,
{
    let mut filters = Vec::new();
    for (field, value) in key.iter() {
        let field_schema = type_schema
            .key
            .get(field)
            .ok_or_else(|| anyhow!("missing schema for key field {field}"))?;
        add_query_filters(&mut filters, field, &field_schema.r#type, value, resolved)?;
    }
    Ok(filters)
}

/// resolve a ref value (a uuid string) to its backend id under `target`, shared
/// by `resolve_ref_value` and `resolve_query_ref`; a missing mapping yields `MissingRef`.
fn resolve_ref_id<'a, Id>(
    target: &str,
    value: &Value,
    resolved: &'a ResolvedIds<Id>,
) -> Result<&'a Id> {
    let Value::String(raw) = value else {
        return Err(anyhow!("ref value must be a uuid string"));
    };
    let uid = Uid::parse_str(raw).map_err(|_| anyhow!("ref value is not a uuid: {raw}"))?;
    resolved
        .get(target, &uid)
        .ok_or_else(|| AdapterApplyError::MissingRef { uid }.into())
}

fn resolve_ref_value<Id, F>(
    target: &str,
    value: Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    Ok(encode_ref(resolve_ref_id(target, &value, resolved)?))
}

fn resolve_list_ref_value<Id, F>(
    target: &str,
    value: Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    let Value::Array(items) = value else {
        return Err(anyhow!("list_ref value must be an array"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(resolve_ref_value(target, item, resolved, encode_ref)?);
    }
    Ok(Value::Array(out))
}

fn resolve_list_value<Id, F>(
    item_type: &FieldType,
    value: Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    let Value::Array(items) = value else {
        return Err(anyhow!("list value must be an array"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(resolve_value_for_type(
            item_type, item, resolved, encode_ref,
        )?);
    }
    Ok(Value::Array(out))
}

fn resolve_map_value<Id, F>(
    value_type: &FieldType,
    value: Value,
    resolved: &ResolvedIds<Id>,
    encode_ref: F,
) -> Result<Value>
where
    F: Fn(&Id) -> Value + Copy,
{
    let Value::Object(map) = value else {
        return Err(anyhow!("map value must be an object"));
    };
    let mut out = Map::new();
    for (key, value) in map {
        out.insert(
            key,
            resolve_value_for_type(value_type, value, resolved, encode_ref)?,
        );
    }
    Ok(Value::Object(out))
}

fn add_query_filters<Id>(
    filters: &mut Vec<(String, String)>,
    field: &str,
    field_type: &FieldType,
    value: &Value,
    resolved: &ResolvedIds<Id>,
) -> Result<()>
where
    Id: ToString,
{
    match field_type {
        FieldType::Ref { target } => {
            let id = resolve_query_ref(target, value, resolved)?;
            filters.push((field.to_string(), id));
            Ok(())
        }
        FieldType::ListRef { target } => {
            let Value::Array(items) = value else {
                return Err(anyhow!("key field {field} must be an array"));
            };
            for item in items {
                let id = resolve_query_ref(target, item, resolved)?;
                filters.push((field.to_string(), id));
            }
            Ok(())
        }
        // every non-ref field is filtered as a scalar. unlike the sibling
        // walkers, List/Map are NOT recursed into here: this path only handles
        // key fields, and validation forbids composite (list/map) key types, so
        // those variants are unreachable. they are listed explicitly with the
        // scalars so a new FieldType variant forces a compile error here too.
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. }
        | FieldType::List { .. }
        | FieldType::Map { .. } => {
            let scalar = value_to_query_value(value)?;
            filters.push((field.to_string(), scalar));
            Ok(())
        }
    }
}

fn resolve_query_ref<Id>(target: &str, value: &Value, resolved: &ResolvedIds<Id>) -> Result<String>
where
    Id: ToString,
{
    Ok(resolve_ref_id(target, value, resolved)?.to_string())
}

fn value_to_query_value(value: &Value) -> Result<String> {
    match value {
        Value::String(raw) => Ok(raw.clone()),
        Value::Number(num) => Ok(num.to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Null => Err(anyhow!("key value is null")),
        Value::Array(_) | Value::Object(_) => Err(anyhow!("key value must be scalar")),
    }
}

/// project the state store into a per-type `backend-id -> uid` map, keeping only
/// the backend ids `extract` accepts (the variant a given adapter retains). reads
/// the inverse index, so a backend id resolves to the uid the inventory claims.
pub fn state_mappings_by_id<I: Ord>(
    state: &StateStore,
    extract: impl Fn(&BackendId) -> Option<I>,
) -> BTreeMap<String, BTreeMap<I, Uid>> {
    let mut by_type = BTreeMap::new();
    for (type_name, index) in state.backend_ids() {
        let mut id_to_uid = BTreeMap::new();
        for (backend_id, uid) in index {
            if let Some(id) = extract(backend_id) {
                id_to_uid.insert(id, *uid);
            }
        }
        by_type.insert(type_name.as_str().to_string(), id_to_uid);
    }
    by_type
}

/// the backend ids an apply writes refs with, per type and uid. state binds a
/// uid per type, and a retype leaves it bound under its old and its new type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedIds<Id> {
    by_type: BTreeMap<String, BTreeMap<Uid, Id>>,
}

impl<Id> Default for ResolvedIds<Id> {
    fn default() -> Self {
        Self {
            by_type: BTreeMap::new(),
        }
    }
}

impl<Id> ResolvedIds<Id> {
    /// the backend id `uid` is bound to under `type_name`, if known.
    pub fn get(&self, type_name: &str, uid: &Uid) -> Option<&Id> {
        self.by_type.get(type_name).and_then(|ids| ids.get(uid))
    }

    /// bind `uid` to `id` under `type_name`.
    pub fn insert(&mut self, type_name: &str, uid: Uid, id: Id) {
        self.by_type
            .entry(type_name.to_string())
            .or_default()
            .insert(uid, id);
    }

    /// drop the binding of `uid` under `type_name`.
    pub fn remove(&mut self, type_name: &str, uid: &Uid) -> Option<Id> {
        self.by_type
            .get_mut(type_name)
            .and_then(|ids| ids.remove(uid))
    }
}

/// comma-joined uids the ref fields of `ops` point at that `resolved` does not
/// bind under the field's target type.
pub fn describe_missing_refs<Id>(
    ops: &[Op],
    schema: &Schema,
    resolved: &ResolvedIds<Id>,
) -> String {
    let mut missing = BTreeSet::new();
    for op in ops {
        let (Op::Create {
            type_name, desired, ..
        }
        | Op::Update {
            type_name, desired, ..
        }) = op
        else {
            continue;
        };
        let Some(type_schema) = schema.types.get(type_name.as_str()) else {
            continue;
        };
        for (field, field_schema) in &type_schema.key {
            if let Some(value) = desired.key.get(field) {
                collect_missing_refs(&field_schema.r#type, value, resolved, &mut missing);
            }
        }
        for (field, field_schema) in &type_schema.fields {
            if let Some(value) = desired.attrs.get(field) {
                collect_missing_refs(&field_schema.r#type, value, resolved, &mut missing);
            }
        }
    }
    missing
        .into_iter()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn collect_missing_refs<Id>(
    field_type: &FieldType,
    value: &Value,
    resolved: &ResolvedIds<Id>,
    missing: &mut BTreeSet<Uid>,
) {
    let mut check = |target: &str, item: &Value| {
        if let Some(uid) = item.as_str().and_then(|raw| Uid::parse_str(raw).ok()) {
            if resolved.get(target, &uid).is_none() {
                missing.insert(uid);
            }
        }
    };
    match field_type {
        FieldType::Ref { target } => check(target, value),
        FieldType::ListRef { target } => {
            for item in value.as_array().into_iter().flatten() {
                check(target, item);
            }
        }
        FieldType::List { item } => {
            for value in value.as_array().into_iter().flatten() {
                collect_missing_refs(item, value, resolved, missing);
            }
        }
        FieldType::Map { value: inner } => {
            for value in value.as_object().into_iter().flat_map(|map| map.values()) {
                collect_missing_refs(inner, value, resolved, missing);
            }
        }
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => {}
    }
}

/// project the state store into per-type `uid -> backend-id` bindings, keeping
/// only the backend ids `extract` accepts. companion to [`state_mappings_by_id`].
pub fn resolved_ids_from_state<I>(
    state: &StateStore,
    extract: impl Fn(&BackendId) -> Option<I>,
) -> ResolvedIds<I> {
    let mut resolved = ResolvedIds::default();
    for (type_name, mapping) in state.all_mappings() {
        for (uid, backend_id) in mapping {
            if let Some(id) = extract(backend_id) {
                resolved.insert(type_name.as_str(), *uid, id);
            }
        }
    }
    resolved
}

/// project the whole state store into per-type backend-id -> uid mappings.
pub fn state_mappings_from_state(state: &StateStore) -> StateMappings {
    StateMappings::from_by_type(state_mappings_by_id(state, |b| Some(b.clone())))
}

/// the per-type `backend-id -> uid` map an adapter resolves refs through, so
/// [`resolve_ref_keyed_identity`] can learn mappings in the id space each
/// adapter keeps (netbox integers, nautobot uuids).
pub trait RefMappings {
    /// the canonical uid a backend id maps to for `type_name`, if known.
    fn uid_of(&self, type_name: &str, backend_id: &BackendId) -> Option<Uid>;

    /// record a `backend-id -> uid` mapping for `type_name`.
    fn learn(&mut self, type_name: &str, backend_id: BackendId, uid: Uid);
}

impl RefMappings for StateMappings {
    fn uid_of(&self, type_name: &str, backend_id: &BackendId) -> Option<Uid> {
        self.uid_for(type_name, backend_id)
    }

    fn learn(&mut self, type_name: &str, backend_id: BackendId, uid: Uid) {
        self.insert(type_name, backend_id, uid);
    }
}

/// a node as a backend returned it, before its refs are resolved: ref-typed
/// fields still hold backend ids.
#[derive(Debug, Clone)]
pub struct RawNode {
    /// object type.
    pub type_name: TypeName,
    /// the backend's own id for the node.
    pub backend_id: BackendId,
    /// attrs as the backend returned them.
    pub attrs: JsonMap,
}

/// resolve raw nodes into observed objects whose keys and ref-typed fields are
/// in uid space, over the single read that produced them.
///
/// an object's uid derives from its key, which may itself hold references (an
/// interface keyed by `(device, name)`), so this runs to a fixpoint: each round
/// settles the nodes whose key no longer depends on an unsettled node, seeding
/// the next, until nothing new resolves. `settle_ref_keyed_uids`, which import
/// runs too, holds the rule. state is authoritative for the identity of an
/// object it already maps and derivation only fills the gaps, so an inventory
/// uid that is not the derived one keeps converging. a reference cycle leaves
/// the stragglers on backend ids, still internally consistent.
///
/// `normalize` rewrites a node's refs through the mappings learned so far and
/// `build_key` reads the key out of the result: the id space and the error
/// context are each adapter's own.
pub fn resolve_ref_keyed_identity<M, N, K>(
    raw: &[RawNode],
    schema: &Schema,
    mappings: &mut M,
    normalize: N,
    build_key: K,
) -> Result<Vec<ObservedObject>>
where
    M: RefMappings + Clone,
    N: Fn(&RawNode, &TypeSchema, &M) -> JsonMap,
    K: Fn(&RawNode, &TypeSchema, &JsonMap) -> Result<Key>,
{
    settle_ref_keyed_uids(raw, schema, mappings, &normalize, &build_key)?;

    raw.iter()
        .map(|node| {
            let type_schema = schema
                .types
                .get(node.type_name.as_str())
                .ok_or_else(|| anyhow!("missing schema for {}", node.type_name))?;
            let attrs = normalize(node, type_schema, mappings);
            Ok(ObservedObject {
                key: build_key(node, type_schema, &attrs)?,
                type_name: node.type_name.clone(),
                attrs,
                backend_id: Some(node.backend_id.clone()),
            })
        })
        .collect()
}

/// a node of one read, as settling sees it: an adapter's [`RawNode`], or an
/// object import got back from the adapter.
pub(crate) trait ReadNode {
    fn type_name(&self) -> &TypeName;
    fn backend_id(&self) -> Option<&BackendId>;
}

impl ReadNode for RawNode {
    fn type_name(&self) -> &TypeName {
        &self.type_name
    }

    fn backend_id(&self) -> Option<&BackendId> {
        Some(&self.backend_id)
    }
}

impl ReadNode for ObservedObject {
    fn type_name(&self) -> &TypeName {
        &self.type_name
    }

    fn backend_id(&self) -> Option<&BackendId> {
        self.backend_id.as_ref()
    }
}

/// learn `backend id -> uid` for every node of one read whose uid derives from
/// its key: the fixpoint behind [`resolve_ref_keyed_identity`], and the one
/// import runs over the objects it reads.
///
/// a node settles once its key no longer depends on a node of this read that
/// has no uid yet. each round builds every waiting key twice, through
/// `mappings` and through a copy that maps every node still waiting to a
/// stand-in uid, and settles the nodes whose key comes out the same both ways.
/// so the rule follows whatever `normalize` does, a brief it derives a uid from
/// included, and a ref outside the key or outside the read holds nothing back.
/// a reference cycle never settles and keeps its backend ids. a node `mappings`
/// already holds keeps its uid, and one with no backend id, or of a type the
/// schema does not declare, learns nothing. both callers refuse an undeclared
/// type afterwards.
pub(crate) fn settle_ref_keyed_uids<T, M, N, K>(
    nodes: &[T],
    schema: &Schema,
    mappings: &mut M,
    normalize: N,
    build_key: K,
) -> Result<()>
where
    T: ReadNode,
    M: RefMappings + Clone,
    N: Fn(&T, &TypeSchema, &M) -> JsonMap,
    K: Fn(&T, &TypeSchema, &JsonMap) -> Result<Key>,
{
    let mut pending: Vec<_> = nodes
        .iter()
        .filter_map(|node| {
            let backend_id = node.backend_id()?;
            let type_schema = schema.types.get(node.type_name().as_str())?;
            Some((node, backend_id, type_schema))
        })
        .collect();
    loop {
        pending.retain(|(node, backend_id, _)| {
            mappings
                .uid_of(node.type_name().as_str(), backend_id)
                .is_none()
        });
        let mut probe = mappings.clone();
        for (node, backend_id, _) in &pending {
            probe.learn(node.type_name().as_str(), (*backend_id).clone(), Uid::max());
        }

        let before = pending.len();
        let mut waiting = Vec::new();
        for (node, backend_id, type_schema) in pending {
            let key = build_key(node, type_schema, &normalize(node, type_schema, mappings))?;
            let probed = build_key(node, type_schema, &normalize(node, type_schema, &probe));
            if probed.ok().as_ref() != Some(&key) {
                waiting.push((node, backend_id, type_schema));
                continue;
            }
            let type_name = node.type_name().as_str();
            mappings.learn(
                type_name,
                backend_id.clone(),
                uid_v5(type_name, &key_string(&key)),
            );
        }
        if waiting.len() == before {
            return Ok(());
        }
        pending = waiting;
    }
}

/// project the state store into per-type `uid -> backend-id` bindings, keeping
/// every mapping. identity companion to [`resolved_ids_from_state`].
pub fn resolved_ids_identity(state: &StateStore) -> ResolvedIds<BackendId> {
    resolved_ids_from_state(state, |b| Some(b.clone()))
}

/// rewrite every reference-typed field of `attrs` from backend ids back to
/// canonical uids. read-side inverse of `build_request_body`.
pub fn normalize_attrs_refs(
    attrs: &JsonMap,
    type_schema: &TypeSchema,
    mappings: &StateMappings,
) -> JsonMap {
    let mut normalized = attrs.clone();
    // key fields can be ref-typed too (validated as first-class refs, and read
    // back out by `build_key_from_schema`), so normalize them alongside `fields`.
    // a field declared in both is normalized idempotently (the `fields` pass wins
    // with the same result).
    for (field, schema) in type_schema.key.iter().chain(&type_schema.fields) {
        if let Some(value) = attrs.get(field) {
            normalized.insert(
                field.clone(),
                normalize_value_for_type(&schema.r#type, value.clone(), mappings),
            );
        }
    }
    normalized
}

/// read-side mirror of `resolve_value_for_type`: maps backend ids back to uids
/// at each ref leaf, recursing into `list` and `map` field types.
fn normalize_value_for_type(
    field_type: &FieldType,
    value: Value,
    mappings: &StateMappings,
) -> Value {
    match field_type {
        FieldType::Ref { target } => normalize_ref_value(value, target, mappings),
        FieldType::ListRef { target } => match value {
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|item| normalize_ref_value(item, target, mappings))
                    .collect(),
            ),
            other => other,
        },
        FieldType::List { item } => match value {
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|elem| normalize_value_for_type(item, elem, mappings))
                    .collect(),
            ),
            other => other,
        },
        FieldType::Map { value: inner } => match value {
            Value::Object(obj) => Value::Object(
                obj.into_iter()
                    .map(|(k, v)| (k, normalize_value_for_type(inner, v, mappings)))
                    .collect(),
            ),
            other => other,
        },
        // scalar leaves pass through unchanged; enumerated explicitly so a new
        // ref-bearing FieldType variant forces a compile error here.
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => value,
    }
}

/// map one ref value's backend id back to its canonical uid, or leave it as-is
/// when the id is unknown or the value is not a ref shape.
fn normalize_ref_value(value: Value, target: &str, mappings: &StateMappings) -> Value {
    if value.is_null() {
        return value;
    }
    let backend_id = match backend_id_from_value(&value) {
        Some(id) => id,
        None => return value,
    };
    mappings
        .uid_for(target, &backend_id)
        .map(|uid| Value::String(uid.to_string()))
        .unwrap_or(value)
}

/// read a backend id out of a raw json value: a number, a string, or an object
/// with an `id` field (a nested brief).
pub(crate) fn backend_id_from_value(value: &Value) -> Option<BackendId> {
    match value {
        Value::Number(n) => n.as_u64().map(BackendId::Int).or_else(|| {
            n.as_i64()
                .and_then(|v| u64::try_from(v).ok())
                .map(BackendId::Int)
        }),
        Value::String(s) => Some(BackendId::String(s.clone())),
        Value::Object(map) => map.get("id").and_then(backend_id_from_value),
        _ => None,
    }
}

/// resolve a nested reference brief back to its canonical uid: first via the
/// recorded `backend-id -> uid` mappings (keyed off the brief's `url` endpoint),
/// then, when the target type is known, by deriving the uid from the target's
/// key fields -- recursing into ref-typed key fields, which arrive as nested
/// briefs themselves.
///
/// `lookup` resolves a `(type_name, backend_id)` to a recorded uid and
/// `type_for_endpoint` maps a brief's `url` to its type name; taking both as
/// closures keeps the resolver blind to each adapter's id-space (netbox
/// integers, nautobot uuids).
pub fn resolve_nested_ref_uid<L, E>(
    map: &Map<String, Value>,
    target_hint: Option<&str>,
    schema: &Schema,
    lookup: L,
    type_for_endpoint: E,
) -> Option<Uid>
where
    L: Fn(&str, &BackendId) -> Option<Uid> + Copy,
    E: Fn(&str) -> Option<String> + Copy,
{
    if let Some(endpoint) = map
        .get("url")
        .and_then(Value::as_str)
        .and_then(type_for_endpoint)
    {
        if let Some(backend_id) = map.get("id").and_then(backend_id_from_value) {
            if let Some(uid) = lookup(&endpoint, &backend_id) {
                return Some(uid);
            }
        }
    }

    let target = target_hint?;
    let target_schema = schema.types.get(target)?;
    let mut key_map = BTreeMap::new();
    for (key_field, field_schema) in &target_schema.key {
        let value = map.get(key_field)?;
        let resolved = match &field_schema.r#type {
            FieldType::Ref { target: ref_target } | FieldType::ListRef { target: ref_target } => {
                match value {
                    Value::Object(brief) => resolve_nested_ref_uid(
                        brief,
                        Some(ref_target),
                        schema,
                        lookup,
                        type_for_endpoint,
                    )
                    .map(|uid| Value::String(uid.to_string()))
                    .unwrap_or_else(|| value.clone()),
                    _ => value.clone(),
                }
            }
            _ => value.clone(),
        };
        key_map.insert(key_field.clone(), resolved);
    }
    let key = Key::from(key_map);
    Some(uid_v5(target, &key_string(&key)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::StateData;
    use alembic_core::{FieldSchema, FieldType, JsonMap, Key, Object, TypeSchema};
    use serde_json::json;
    use uuid::Uuid;

    fn field_schema(r#type: FieldType) -> FieldSchema {
        FieldSchema {
            r#type,
            required: false,
            nullable: false,
            format: None,
            pattern: None,
            description: None,
        }
    }

    fn simple_type_schema() -> TypeSchema {
        TypeSchema {
            key: BTreeMap::from([("slug".to_string(), field_schema(FieldType::Slug))]),
            fields: BTreeMap::from([
                ("name".to_string(), field_schema(FieldType::String)),
                ("count".to_string(), field_schema(FieldType::Int)),
            ]),
        }
    }

    fn attrs(pairs: Vec<(&str, Value)>) -> JsonMap {
        JsonMap::from(
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<BTreeMap<_, _>>(),
        )
    }

    fn empty_resolved() -> ResolvedIds<i64> {
        ResolvedIds::default()
    }

    fn ids<Id: Copy>(entries: &[(&str, u128, Id)]) -> ResolvedIds<Id> {
        let mut resolved = ResolvedIds::default();
        for &(type_name, n, id) in entries {
            resolved.insert(type_name, Uuid::from_u128(n), id);
        }
        resolved
    }

    fn encode_ref(id: &i64) -> Value {
        json!(id)
    }

    // --- build_key_from_schema ---

    #[test]
    fn build_key_from_schema_extracts_key_fields() {
        let schema = simple_type_schema();
        let a = attrs(vec![("slug", json!("fra1")), ("name", json!("FRA1"))]);
        let key = build_key_from_schema(&schema, &a).unwrap();
        assert_eq!(key.get("slug"), Some(&json!("fra1")));
        assert_eq!(key.len(), 1);
    }

    #[test]
    fn build_key_from_schema_composite_key() {
        let schema = TypeSchema {
            key: BTreeMap::from([
                ("site".to_string(), field_schema(FieldType::String)),
                ("name".to_string(), field_schema(FieldType::String)),
            ]),
            fields: BTreeMap::new(),
        };
        let a = attrs(vec![("site", json!("fra1")), ("name", json!("eth0"))]);
        let key = build_key_from_schema(&schema, &a).unwrap();
        assert_eq!(key.len(), 2);
        assert_eq!(key.get("site"), Some(&json!("fra1")));
        assert_eq!(key.get("name"), Some(&json!("eth0")));
    }

    #[test]
    fn build_key_from_schema_missing_field_errors() {
        let schema = simple_type_schema();
        let a = attrs(vec![("name", json!("FRA1"))]);
        let err = build_key_from_schema(&schema, &a).unwrap_err();
        assert!(err.to_string().contains("missing key field slug"));
    }

    // --- build_request_body ---

    #[test]
    fn build_request_body_scalar_fields() {
        let schema = simple_type_schema();
        let a = attrs(vec![("name", json!("FRA1")), ("count", json!(42))]);
        let body = build_request_body(&schema, &a, &empty_resolved(), encode_ref).unwrap();
        let obj = body.as_object().unwrap();
        assert_eq!(obj.get("name"), Some(&json!("FRA1")));
        assert_eq!(obj.get("count"), Some(&json!(42)));
    }

    #[test]
    fn build_request_body_null_value_passes_through() {
        let schema = simple_type_schema();
        let a = attrs(vec![("name", Value::Null)]);
        let body = build_request_body(&schema, &a, &empty_resolved(), encode_ref).unwrap();
        assert_eq!(body.as_object().unwrap().get("name"), Some(&Value::Null));
    }

    #[test]
    fn build_request_body_resolves_ref() {
        let uid = Uuid::from_u128(1);
        let schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::from([(
                "site".to_string(),
                field_schema(FieldType::Ref {
                    target: "dcim.site".to_string(),
                }),
            )]),
        };
        let a = attrs(vec![("site", json!(uid.to_string()))]);
        let mut resolved = ResolvedIds::default();
        resolved.insert("dcim.site", uid, 99_i64);
        let body = build_request_body(&schema, &a, &resolved, encode_ref).unwrap();
        assert_eq!(body.as_object().unwrap().get("site"), Some(&json!(99)));
    }

    #[test]
    fn build_request_body_missing_schema_errors() {
        let schema = simple_type_schema();
        let a = attrs(vec![("nonexistent", json!("x"))]);
        let err = build_request_body(&schema, &a, &empty_resolved(), encode_ref).unwrap_err();
        assert!(err.to_string().contains("missing schema for field"));
    }

    // --- resolve_value_for_type ---

    fn list_of(item: FieldType) -> FieldType {
        FieldType::List {
            item: Box::new(item),
        }
    }

    fn map_of(value: FieldType) -> FieldType {
        FieldType::Map {
            value: Box::new(value),
        }
    }

    fn list_ref_type(target: &str) -> FieldType {
        FieldType::ListRef {
            target: target.to_string(),
        }
    }

    #[test]
    fn resolve_value_resolves_refs_at_any_depth() {
        let uid = |n| Uuid::from_u128(n).to_string();
        let resolved = ids(&[("t", 1, 10_i64), ("t", 2, 20), ("t", 3, 7), ("t", 4, 50)]);
        let cases = [
            (list_ref_type("t"), json!([uid(1), uid(2)]), json!([10, 20])),
            (
                list_of(FieldType::String),
                json!(["a", "b"]),
                json!(["a", "b"]),
            ),
            (list_of(ref_type("t")), json!([uid(3)]), json!([7])),
            (
                map_of(FieldType::Int),
                json!({"a": 1, "b": 2}),
                json!({"a": 1, "b": 2}),
            ),
            (
                map_of(ref_type("t")),
                json!({"x": uid(4)}),
                json!({"x": 50}),
            ),
        ];
        for (field_type, input, expected) in cases {
            let result =
                resolve_value_for_type(&field_type, input.clone(), &resolved, encode_ref).unwrap();
            assert_eq!(result, expected, "{field_type:?} {input}");
        }
    }

    #[test]
    fn resolve_value_errors_name_the_cause() {
        let cases = [
            (
                ref_type("t"),
                json!(Uuid::from_u128(99).to_string()),
                "missing referenced uid",
            ),
            (ref_type("t"), json!(123), "ref value must be a uuid string"),
            (
                ref_type("t"),
                json!("not-a-uuid"),
                "ref value is not a uuid",
            ),
            (
                list_ref_type("t"),
                json!("not-array"),
                "list_ref value must be an array",
            ),
            (
                list_of(FieldType::String),
                json!("not-array"),
                "list value must be an array",
            ),
            (
                map_of(FieldType::String),
                json!("not-object"),
                "map value must be an object",
            ),
        ];
        for (field_type, input, expected) in cases {
            let err = resolve_value_for_type(&field_type, input, &empty_resolved(), encode_ref)
                .unwrap_err();
            assert!(
                err.to_string().contains(expected),
                "{field_type:?}: {err:#}"
            );
        }
    }

    // --- query_filters_from_key ---

    #[test]
    fn query_filters_follow_the_key_field_type() {
        let filter = |field: &str, value: &str| (field.to_string(), value.to_string());
        let resolved = ids(&[
            ("extras.tag", 1, 100_i64),
            ("extras.tag", 2, 200),
            ("dcim.site", 10, 77),
        ]);
        let uid = |n| Uuid::from_u128(n).to_string();
        type Filters = Result<Vec<(String, String)>, &'static str>;
        let cases: Vec<(&str, FieldType, Value, Filters)> = vec![
            (
                "slug",
                FieldType::Slug,
                json!("fra1"),
                Ok(vec![filter("slug", "fra1")]),
            ),
            (
                "id",
                FieldType::Int,
                json!(42),
                Ok(vec![filter("id", "42")]),
            ),
            (
                "active",
                FieldType::Bool,
                json!(true),
                Ok(vec![filter("active", "true")]),
            ),
            (
                "site",
                ref_type("dcim.site"),
                json!(uid(10)),
                Ok(vec![filter("site", "77")]),
            ),
            (
                "tags",
                list_ref_type("extras.tag"),
                json!([uid(1), uid(2)]),
                Ok(vec![filter("tags", "100"), filter("tags", "200")]),
            ),
            (
                "slug",
                FieldType::Slug,
                Value::Null,
                Err("key value is null"),
            ),
            (
                "tags",
                list_ref_type("t"),
                json!("not-array"),
                Err("key field tags must be an array"),
            ),
        ];
        for (field, field_type, value, expected) in cases {
            let schema = TypeSchema {
                key: BTreeMap::from([(field.to_string(), field_schema(field_type))]),
                fields: BTreeMap::new(),
            };
            let key = Key::from(BTreeMap::from([(field.to_string(), value.clone())]));
            match expected {
                Ok(filters) => assert_eq!(
                    query_filters_from_key(&schema, &key, &resolved).unwrap(),
                    filters,
                    "{field} {value}"
                ),
                Err(message) => {
                    let err = query_filters_from_key(&schema, &key, &resolved).unwrap_err();
                    assert!(err.to_string().contains(message), "{field}: {err:#}");
                }
            }
        }
        // a key field the schema does not declare.
        let key = Key::from(BTreeMap::from([("nonexistent".to_string(), json!("x"))]));
        let err = query_filters_from_key(&simple_type_schema(), &key, &resolved).unwrap_err();
        assert!(
            err.to_string().contains("missing schema for key field"),
            "{err:#}"
        );
    }

    // --- state projection helpers ---

    fn store_with_mixed_ids(type_name: &str) -> StateStore {
        use alembic_core::TypeName;

        let mut data = StateData::default();
        data.mappings
            .entry(TypeName::new(type_name))
            .or_default()
            .extend([
                (Uid::from_u128(1), BackendId::Int(5)),
                (Uid::from_u128(2), BackendId::String("uuid-2".to_string())),
            ]);
        StateStore::new(None, data)
    }

    fn keep_int(b: &BackendId) -> Option<u64> {
        match b {
            BackendId::Int(i) => Some(*i),
            _ => None,
        }
    }

    fn keep_string(b: &BackendId) -> Option<String> {
        match b {
            BackendId::String(s) => Some(s.clone()),
            _ => None,
        }
    }

    #[test]
    fn state_mappings_by_id_keeps_only_accepted_variant() {
        let store = store_with_mixed_ids("dcim.site");

        let ints = state_mappings_by_id(&store, keep_int);
        assert_eq!(ints["dcim.site"].get(&5), Some(&Uid::from_u128(1)));
        assert_eq!(ints["dcim.site"].len(), 1);

        let strings = state_mappings_by_id(&store, keep_string);
        assert_eq!(strings["dcim.site"].get("uuid-2"), Some(&Uid::from_u128(2)));
        assert_eq!(strings["dcim.site"].len(), 1);
    }

    #[test]
    fn resolved_ids_from_state_filters_by_variant() {
        let store = store_with_mixed_ids("t");

        let ints = resolved_ids_from_state(&store, keep_int);
        assert_eq!(ints, ids(&[("t", 1, 5u64)]));

        let strings = resolved_ids_from_state(&store, keep_string);
        let mut expected = ResolvedIds::default();
        expected.insert("t", Uid::from_u128(2), "uuid-2".to_string());
        assert_eq!(strings, expected);
    }

    #[test]
    fn ref_resolves_through_the_binding_of_its_target_type() {
        use alembic_core::TypeName;

        // a retype that has not deleted its old row leaves the uid bound under
        // both types, with the stale binding sorting after the live one.
        let uid = Uid::from_u128(1);
        let mut data = StateData::default();
        for (type_name, id) in [("aa.site", 4), ("zz.site", 1)] {
            data.mappings
                .entry(TypeName::new(type_name))
                .or_default()
                .insert(uid, BackendId::Int(id));
        }
        let store = StateStore::new(None, data);
        let resolved = resolved_ids_from_state(&store, keep_int);

        let value = json!(uid.to_string());
        let encode = |id: &u64| json!(id);
        for (target, expected) in [("aa.site", 4), ("zz.site", 1)] {
            let out = resolve_value_for_type(&ref_type(target), value.clone(), &resolved, encode)
                .unwrap();
            assert_eq!(out, json!(expected), "ref to {target}");
        }
    }

    #[test]
    fn describe_missing_refs_names_refs_unbound_under_their_target() {
        use alembic_core::TypeName;

        let uid = |n| Uuid::from_u128(n);
        let schema = Schema {
            types: BTreeMap::from([(
                "dcim.interface".to_string(),
                TypeSchema {
                    key: BTreeMap::from([(
                        "device".to_string(),
                        field_schema(ref_type("dcim.device")),
                    )]),
                    fields: BTreeMap::from([
                        (
                            "tags".to_string(),
                            field_schema(list_ref_type("extras.tag")),
                        ),
                        ("peer".to_string(), field_schema(ref_type("dcim.interface"))),
                    ]),
                },
            )]),
        };
        let desired = Object {
            uid: uid(1),
            type_name: TypeName::new("dcim.interface"),
            key: Key::from(BTreeMap::from([(
                "device".to_string(),
                json!(uid(2).to_string()),
            )])),
            attrs: attrs(vec![
                ("tags", json!([uid(3).to_string(), uid(4).to_string()])),
                ("peer", json!(uid(5).to_string())),
            ]),
            source: None,
        };
        let op = Op::Create {
            uid: uid(1),
            type_name: TypeName::new("dcim.interface"),
            desired,
        };
        // 5 is bound, but under another type than the ref targets.
        let resolved = ids(&[("extras.tag", 3, 1_i64), ("dcim.site", 5, 9)]);
        assert_eq!(
            describe_missing_refs(&[op], &schema, &resolved),
            [uid(2), uid(4), uid(5)]
                .map(|uid| uid.to_string())
                .join(", ")
        );
    }

    // --- read-side ref normalization ---

    fn ref_type(target: &str) -> FieldType {
        FieldType::Ref {
            target: target.to_string(),
        }
    }

    fn mappings_with(type_name: &str, backend_id: BackendId, uid: Uid) -> StateMappings {
        let mut m = StateMappings::default();
        m.insert(type_name, backend_id, uid);
        m
    }

    #[test]
    fn normalize_value_maps_known_backend_ids_to_uids() {
        let uid = |n| Uuid::from_u128(n);
        let mut m = StateMappings::default();
        m.insert("t", BackendId::Int(7), uid(1));
        m.insert("t", BackendId::Int(8), uid(2));
        m.insert("t", BackendId::Int(10), uid(3));
        m.insert("t", BackendId::String("s".to_string()), uid(4));
        m.insert("t", BackendId::Int(11), uid(5));
        let s = |n| json!(uid(n).to_string());
        let cases = [
            (ref_type("t"), json!(7), s(1)),
            // an id state does not know passes through.
            (ref_type("t"), json!(9), json!(9)),
            (list_ref_type("t"), json!([8, 9]), json!([s(2), 9])),
            (list_of(ref_type("t")), json!([10]), json!([s(3)])),
            (
                map_of(ref_type("t")),
                json!({ "k": "s" }),
                json!({ "k": s(4) }),
            ),
            // an object-shaped brief resolves through its `id`.
            (ref_type("t"), json!({ "id": 11, "display": "x" }), s(5)),
        ];
        for (field_type, input, expected) in cases {
            let out = normalize_value_for_type(&field_type, input.clone(), &m);
            assert_eq!(out, expected, "{field_type:?} {input}");
        }
    }

    #[test]
    fn backend_id_from_value_variants() {
        assert_eq!(backend_id_from_value(&json!(42)), Some(BackendId::Int(42)));
        assert_eq!(backend_id_from_value(&json!(-1)), None);
        assert_eq!(
            backend_id_from_value(&json!("abc")),
            Some(BackendId::String("abc".to_string()))
        );
        assert_eq!(
            backend_id_from_value(&json!({ "id": 3 })),
            Some(BackendId::Int(3))
        );
        assert_eq!(backend_id_from_value(&Value::Null), None);
    }

    #[test]
    fn normalize_attrs_refs_resolves_declared_fields() {
        let uid = Uuid::from_u128(6);
        let m = mappings_with("dcim.site", BackendId::Int(12), uid);
        let schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::from([("site".to_string(), field_schema(ref_type("dcim.site")))]),
        };
        let a = attrs(vec![("site", json!(12))]);
        let out = normalize_attrs_refs(&a, &schema, &m);
        assert_eq!(out.get("site"), Some(&json!(uid.to_string())));
    }

    #[test]
    fn normalize_attrs_refs_resolves_ref_typed_key_field() {
        let uid = Uuid::from_u128(7);
        let m = mappings_with("dcim.device", BackendId::Int(42), uid);
        let schema = TypeSchema {
            key: BTreeMap::from([("device".to_string(), field_schema(ref_type("dcim.device")))]),
            fields: BTreeMap::new(),
        };
        let a = attrs(vec![("device", json!(42))]);
        let out = normalize_attrs_refs(&a, &schema, &m);
        assert_eq!(out.get("device"), Some(&json!(uid.to_string())));
    }

    #[test]
    fn from_state_and_resolved_ids_identity_roundtrip() {
        let store = store_with_mixed_ids("dcim.site");
        let m = state_mappings_from_state(&store);
        assert_eq!(
            m.uid_for("dcim.site", &BackendId::Int(5)),
            Some(Uid::from_u128(1))
        );
        let resolved = resolved_ids_identity(&store);
        assert_eq!(
            resolved.get("dcim.site", &Uid::from_u128(1)),
            Some(&BackendId::Int(5))
        );
        assert_eq!(
            resolved.get("dcim.site", &Uid::from_u128(2)),
            Some(&BackendId::String("uuid-2".to_string()))
        );
    }

    // --- resolve_nested_ref_uid ---

    fn schema_with(types: Vec<(&str, TypeSchema)>) -> Schema {
        Schema {
            types: types
                .into_iter()
                .map(|(name, ts)| (name.to_string(), ts))
                .collect(),
        }
    }

    fn brief(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn no_endpoint(_: &str) -> Option<String> {
        None
    }

    fn no_lookup(_: &str, _: &BackendId) -> Option<Uid> {
        None
    }

    fn expected_uid(target: &str, pairs: Vec<(&str, Value)>) -> Uid {
        let key = Key::from(
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<BTreeMap<_, _>>(),
        );
        uid_v5(target, &key_string(&key))
    }

    #[test]
    fn resolve_nested_ref_uid_via_mappings() {
        // int and string backend ids both resolve through the url's endpoint.
        let schema = schema_with(vec![("dcim.site", simple_type_schema())]);
        for (id, backend_id, n) in [
            (json!(5), BackendId::Int(5), 1),
            (
                json!("abc-uuid"),
                BackendId::String("abc-uuid".to_string()),
                2,
            ),
        ] {
            let uid = Uuid::from_u128(n);
            let url = format!("/api/dcim/sites/{}/", id.to_string().trim_matches('"'));
            let map = brief(json!({ "id": id, "url": url }));
            let lookup = |type_name: &str, found: &BackendId| {
                (type_name == "dcim.site" && *found == backend_id).then_some(uid)
            };
            let endpoint = |candidate: &str| (candidate == url).then(|| "dcim.site".to_string());
            assert_eq!(
                resolve_nested_ref_uid(&map, None, &schema, lookup, endpoint),
                Some(uid),
                "{id}"
            );
        }
    }

    #[test]
    fn resolve_nested_ref_uid_derives_same_uid_across_id_spaces() {
        // both id-spaces derive the uid purely from the key, independent of the
        // backend id shape.
        let schema = schema_with(vec![("dcim.site", simple_type_schema())]);
        let int_brief = brief(json!({ "id": 5, "slug": "fra1" }));
        let str_brief = brief(json!({ "id": "abc", "slug": "fra1" }));
        let expected = expected_uid("dcim.site", vec![("slug", json!("fra1"))]);
        let from_int = resolve_nested_ref_uid(
            &int_brief,
            Some("dcim.site"),
            &schema,
            no_lookup,
            no_endpoint,
        );
        let from_str = resolve_nested_ref_uid(
            &str_brief,
            Some("dcim.site"),
            &schema,
            no_lookup,
            no_endpoint,
        );
        assert_eq!(from_int, Some(expected));
        assert_eq!(from_int, from_str);
    }

    #[test]
    fn resolve_nested_ref_uid_recurses_ref_typed_key_field() {
        // an interface keyed by (device -> Ref, name): the device arrives as a
        // nested brief and must resolve to the device's uid before the interface
        // uid is derived from it.
        let device = TypeSchema {
            key: BTreeMap::from([("slug".to_string(), field_schema(FieldType::Slug))]),
            fields: BTreeMap::new(),
        };
        let interface = TypeSchema {
            key: BTreeMap::from([
                (
                    "device".to_string(),
                    field_schema(FieldType::Ref {
                        target: "dcim.device".to_string(),
                    }),
                ),
                ("name".to_string(), field_schema(FieldType::String)),
            ]),
            fields: BTreeMap::new(),
        };
        let schema = schema_with(vec![("dcim.device", device), ("dcim.interface", interface)]);
        let iface = brief(json!({ "device": { "slug": "sw1" }, "name": "eth0" }));

        let device_uid = expected_uid("dcim.device", vec![("slug", json!("sw1"))]);
        let expected = expected_uid(
            "dcim.interface",
            vec![
                ("device", json!(device_uid.to_string())),
                ("name", json!("eth0")),
            ],
        );
        assert_eq!(
            resolve_nested_ref_uid(
                &iface,
                Some("dcim.interface"),
                &schema,
                no_lookup,
                no_endpoint
            ),
            Some(expected)
        );
    }

    #[test]
    fn resolve_nested_ref_uid_unknown_and_untyped_is_none() {
        let schema = schema_with(vec![("dcim.site", simple_type_schema())]);
        // no url match, no target hint -> nothing to resolve.
        let map = brief(json!({ "id": 5, "slug": "fra1" }));
        assert_eq!(
            resolve_nested_ref_uid(&map, None, &schema, no_lookup, no_endpoint),
            None
        );
        // target hint whose key field is absent from the brief -> None.
        let partial = brief(json!({ "id": 5 }));
        assert_eq!(
            resolve_nested_ref_uid(&partial, Some("dcim.site"), &schema, no_lookup, no_endpoint),
            None
        );
    }

    // --- settle_ref_keyed_uids ---

    fn keyed(key: Vec<(&str, FieldType)>, fields: Vec<(&str, FieldType)>) -> TypeSchema {
        let schemas = |pairs: Vec<(&str, FieldType)>| {
            pairs
                .into_iter()
                .map(|(name, r#type)| (name.to_string(), field_schema(r#type)))
                .collect()
        };
        TypeSchema {
            key: schemas(key),
            fields: schemas(fields),
        }
    }

    fn ref_to(target: &str) -> FieldType {
        FieldType::Ref {
            target: target.to_string(),
        }
    }

    /// refs as netbox's and nautobot's reads normalize them: a brief resolves
    /// through `resolve_nested_ref_uid` and keeps its bare id when that finds
    /// nothing.
    fn normalize_briefs(
        node: &RawNode,
        type_schema: &TypeSchema,
        schema: &Schema,
        mappings: &StateMappings,
    ) -> JsonMap {
        let type_for_endpoint = |url: &str| {
            [
                ("/api/dcim/sites/", "dcim.site"),
                ("/api/dcim/devices/", "dcim.device"),
                ("/api/dcim/interfaces/", "dcim.interface"),
                ("/api/net/bindings/", "net.binding"),
            ]
            .into_iter()
            .find(|(prefix, _)| url.starts_with(prefix))
            .map(|(_, type_name)| type_name.to_string())
        };
        let mut attrs = node.attrs.clone();
        for (field, field_schema) in type_schema.key.iter().chain(&type_schema.fields) {
            let (FieldType::Ref { target }, Some(Value::Object(brief))) =
                (&field_schema.r#type, node.attrs.get(field))
            else {
                continue;
            };
            let uid = resolve_nested_ref_uid(
                brief,
                Some(target),
                schema,
                |type_name, backend_id| mappings.uid_for(type_name, backend_id),
                type_for_endpoint,
            );
            let value = uid.map_or_else(|| brief["id"].clone(), |uid| json!(uid.to_string()));
            attrs.insert(field.clone(), value);
        }
        attrs
    }

    /// netbox-style types: a site, a device keyed on it, an interface keyed on
    /// the device, a binding keyed on the interface, and a peer and a sub
    /// pointing at the binding, the sub keyed on it.
    fn brief_schema() -> Schema {
        schema_with(vec![
            (
                "dcim.device",
                keyed(
                    vec![("site", ref_to("dcim.site")), ("name", FieldType::String)],
                    vec![],
                ),
            ),
            (
                "dcim.interface",
                keyed(
                    vec![
                        ("device", ref_to("dcim.device")),
                        ("name", FieldType::String),
                    ],
                    vec![],
                ),
            ),
            ("dcim.site", keyed(vec![("slug", FieldType::Slug)], vec![])),
            (
                "net.binding",
                keyed(
                    vec![
                        ("interface", ref_to("dcim.interface")),
                        ("name", FieldType::String),
                    ],
                    vec![],
                ),
            ),
            (
                "net.peer",
                keyed(
                    vec![("name", FieldType::String)],
                    vec![("binding", ref_to("net.binding"))],
                ),
            ),
            (
                "net.sub",
                keyed(
                    vec![
                        ("binding", ref_to("net.binding")),
                        ("name", FieldType::String),
                    ],
                    vec![],
                ),
            ),
        ])
    }

    fn raw_nodes(rows: Vec<(&str, u64, Value)>) -> Vec<RawNode> {
        rows.into_iter()
            .map(|(type_name, id, value)| RawNode {
                type_name: TypeName::new(type_name),
                backend_id: BackendId::Int(id),
                attrs: JsonMap::from(brief(value).into_iter().collect::<BTreeMap<_, _>>()),
            })
            .collect()
    }

    /// read `raw` with empty state, normalized netbox-style, and check that every
    /// node learns the uid its final key derives.
    fn assert_briefs_settle_on_final_keys(raw: &[RawNode]) {
        let schema = brief_schema();
        let mut mappings = StateMappings::default();
        let read = resolve_ref_keyed_identity(
            raw,
            &schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_briefs(node, type_schema, &schema, mappings),
            |_, type_schema, attrs| build_key_from_schema(type_schema, attrs),
        )
        .unwrap();

        for object in &read {
            let type_name = object.type_name.as_str();
            let backend_id = object.backend_id.as_ref().unwrap();
            assert_eq!(
                mappings.uid_for(type_name, backend_id),
                Some(uid_v5(type_name, &key_string(&object.key))),
                "{type_name} {backend_id} learns the uid its final key derives"
            );
        }
    }

    #[test]
    fn a_node_keyed_on_a_brief_outside_the_read_waits_on_the_briefs_it_nests() {
        // types in the order netbox lists them, and interface 3 left out of the
        // listing. binding 10 is keyed on it, and its brief nests device 2,
        // which only maps after site 1: the binding's key is final once device 2
        // has a uid, so that is when it settles.
        let binding = json!({ "id": 10, "url": "/api/net/bindings/10/", "name": "b1" });
        assert_briefs_settle_on_final_keys(&raw_nodes(vec![
            (
                "dcim.device",
                2,
                json!({
                    "site": { "id": 1, "url": "/api/dcim/sites/1/", "slug": "fra1" },
                    "name": "leaf01",
                }),
            ),
            ("dcim.site", 1, json!({ "slug": "fra1" })),
            (
                "net.binding",
                10,
                json!({
                    "interface": {
                        "id": 3,
                        "url": "/api/dcim/interfaces/3/",
                        "name": "eth0",
                        "device": { "id": 2, "url": "/api/dcim/devices/2/", "name": "leaf01" },
                    },
                    "name": "b1",
                }),
            ),
            ("net.peer", 12, json!({ "name": "p1", "binding": binding })),
            ("net.sub", 11, json!({ "binding": binding, "name": "s1" })),
        ]));
    }

    #[test]
    fn a_node_waits_on_a_brief_it_derives_from_even_without_an_id() {
        // interface 3 and device 2 are left out, and the device brief carries
        // no id. the binding's uid still derives through it from site 1, which
        // is in the read and maps a round later.
        assert_briefs_settle_on_final_keys(&raw_nodes(vec![
            (
                "net.binding",
                10,
                json!({
                    "interface": {
                        "id": 3,
                        "url": "/api/dcim/interfaces/3/",
                        "name": "eth0",
                        "device": {
                            "name": "leaf01",
                            "site": { "id": 1, "url": "/api/dcim/sites/1/" },
                        },
                    },
                    "name": "b1",
                }),
            ),
            ("dcim.site", 1, json!({ "slug": "fra1" })),
        ]));
    }

    #[test]
    fn a_ref_outside_the_key_holds_nothing_back() {
        // device 2 points at ip 5, which is keyed on the device: only the ip's
        // key depends on the other node, so both settle.
        let schema = schema_with(vec![
            (
                "dcim.device",
                keyed(
                    vec![("name", FieldType::String)],
                    vec![("primary_ip", ref_to("ipam.ip"))],
                ),
            ),
            (
                "ipam.ip",
                keyed(
                    vec![
                        ("device", ref_to("dcim.device")),
                        ("address", FieldType::String),
                    ],
                    vec![],
                ),
            ),
        ]);
        let raw = raw_nodes(vec![
            (
                "dcim.device",
                2,
                json!({ "name": "leaf01", "primary_ip": 5 }),
            ),
            (
                "ipam.ip",
                5,
                json!({ "device": 2, "address": "10.0.0.1/32" }),
            ),
        ]);
        let mut mappings = StateMappings::default();
        resolve_ref_keyed_identity(
            &raw,
            &schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_attrs_refs(&node.attrs, type_schema, mappings),
            |_, type_schema, attrs| build_key_from_schema(type_schema, attrs),
        )
        .unwrap();

        let key_of = |value| Key::from(brief(value).into_iter().collect::<BTreeMap<_, _>>());
        let device = uid_v5(
            "dcim.device",
            &key_string(&key_of(json!({ "name": "leaf01" }))),
        );
        let ip = uid_v5(
            "ipam.ip",
            &key_string(&key_of(
                json!({ "device": device.to_string(), "address": "10.0.0.1/32" }),
            )),
        );
        assert_eq!(
            mappings.uid_for("dcim.device", &BackendId::Int(2)),
            Some(device)
        );
        assert_eq!(mappings.uid_for("ipam.ip", &BackendId::Int(5)), Some(ip));
    }

    // --- collect_tag_names ---

    fn tagged_create(uid: u128, type_name: &str, tags: Value) -> Op {
        Op::Create {
            uid: Uid::from_u128(uid),
            type_name: TypeName::new(type_name),
            desired: Object {
                uid: Uid::from_u128(uid),
                type_name: TypeName::new(type_name),
                key: Default::default(),
                attrs: attrs(vec![("tags", tags)]),
                source: None,
            },
        }
    }

    #[test]
    fn collect_tag_names_dedups_across_ops() {
        let ops = vec![
            tagged_create(1, "dcim.device", json!(["red", "blue"])),
            tagged_create(2, "dcim.device", json!(["blue", "green"])),
        ];
        let tags = collect_tag_names(&ops, |_| Some(BTreeSet::from(["tags".to_string()]))).unwrap();
        assert_eq!(
            tags,
            BTreeSet::from(["blue".to_string(), "green".to_string(), "red".to_string()])
        );
    }

    #[test]
    fn collect_tag_names_errors_on_unknown_type() {
        let ops = vec![tagged_create(1, "dcim.device", json!(["red"]))];
        let err = collect_tag_names(&ops, |_| None).unwrap_err();
        assert!(err.to_string().contains("unsupported type"));
    }

    #[test]
    fn collect_tag_names_errors_when_tags_unsupported() {
        let ops = vec![tagged_create(1, "dcim.device", json!(["red"]))];
        let err = collect_tag_names(&ops, |_| Some(BTreeSet::new())).unwrap_err();
        assert!(err.to_string().contains("does not support tags"));
    }
}
