use crate::{Backend, BackendKey, ObjectTypeRegistry, StateMappings};
use alembic_adapter_sdk::BackendId;
use alembic_core::{FieldType, JsonMap, Schema, TypeName, TypeSchema, Uid};
use alembic_engine::mapping::tags_from_value;
use alembic_engine::{
    build_key_from_schema, resolve_nested_ref_uid, resolve_ref_keyed_identity, ObservedState,
    RawNode, RefMappings,
};
use anyhow::{anyhow, Context, Result};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub fn requested_types<B: Backend>(
    registry: &ObjectTypeRegistry<B>,
    schema: &Schema,
    types: &[TypeName],
) -> BTreeSet<TypeName> {
    if types.is_empty() {
        // empty means every schema-declared type; skip backend types the schema omits.
        registry
            .type_names()
            .into_iter()
            .filter(|tn| schema.types.contains_key(tn.as_str()))
            .collect()
    } else {
        types.iter().cloned().collect()
    }
}

pub fn observe<B: Backend>(
    raw: &[RawNode],
    schema: &Schema,
    registry: &ObjectTypeRegistry<B>,
    mappings: &mut StateMappings<B::Id>,
    decode: impl Fn(&mut JsonMap, &RawNode, &StateMappings<B::Id>),
) -> Result<ObservedState> {
    let observed = resolve_ref_keyed_identity(
        raw,
        schema,
        mappings,
        |node, type_schema, mappings| {
            let mut attrs = node.attrs.clone();
            decode(&mut attrs, node, mappings);
            normalize_attrs(&mut attrs, type_schema, schema, registry, mappings);
            attrs
        },
        |node, type_schema, attrs| {
            build_key_from_schema(type_schema, attrs)
                .with_context(|| format!("build key for {}", node.type_name))
        },
    )?;

    let mut state = ObservedState::default();
    for object in observed {
        state.insert(object)?;
    }

    Ok(state)
}

pub fn has_unnamed_tag(object: &Value) -> bool {
    object
        .get("tags")
        .and_then(Value::as_array)
        .is_some_and(|tags| {
            tags.iter()
                .any(|tag| tag.is_object() && tag.get("name").is_none())
        })
}

/// `tags` with each brief the backend returned replaced by its name from `tag_names`.
pub fn name_tag_briefs(tags: Value, tag_names: &BTreeMap<String, String>) -> Value {
    let Value::Array(items) = tags else {
        return tags;
    };
    Value::Array(
        items
            .into_iter()
            .map(|item| {
                let name = item
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(|id| tag_names.get(id));
                name.map_or(item, |name| Value::String(name.clone()))
            })
            .collect(),
    )
}

pub fn extract_attrs<B: Backend>(
    value: Value,
    tag_names: &BTreeMap<String, String>,
) -> Result<(B::Id, JsonMap)> {
    let Value::Object(mut map) = value else {
        return Err(anyhow!("expected object payload"));
    };
    let backend_id = map
        .get("id")
        .and_then(B::Id::from_value)
        .ok_or_else(|| anyhow!("missing id in payload"))?;
    let custom_fields = map.remove("custom_fields");
    let tags = map.remove("tags");
    for key in B::DROPPED_ATTRS {
        map.remove(*key);
    }
    let mut attrs: JsonMap = map.into_iter().collect::<BTreeMap<_, _>>().into();
    if let Some(Value::Object(fields)) = custom_fields {
        for (key, value) in fields {
            attrs.entry(key).or_insert(value);
        }
    }
    if let Some(tags_value) = tags {
        let tags = tags_from_value(&name_tag_briefs(tags_value, tag_names))?;
        attrs.insert(
            "tags".to_string(),
            Value::Array(tags.into_iter().map(Value::String).collect()),
        );
    }
    Ok((backend_id, attrs))
}

pub fn normalize_attrs<B: Backend>(
    attrs: &mut JsonMap,
    type_schema: &TypeSchema,
    schema: &Schema,
    registry: &ObjectTypeRegistry<B>,
    mappings: &StateMappings<B::Id>,
) {
    let keys: Vec<String> = attrs.keys().cloned().collect();
    for key in keys {
        if let Some(value) = attrs.get(&key).cloned() {
            // ref-typed key fields resolve to their canonical uid on read too, so
            // consult `.key` alongside `.fields` (the adapter-side counterpart of
            // the engine's `normalize_attrs_refs`, which walks `key.chain(fields)`).
            // a field in both resolves from `.fields`.
            let target_hint = type_schema
                .fields
                .get(&key)
                .or_else(|| type_schema.key.get(&key))
                .map(|fs| &fs.r#type)
                .and_then(|ft| match ft {
                    FieldType::Ref { target } => Some(target.as_str()),
                    FieldType::ListRef { target } => Some(target.as_str()),
                    _ => None,
                });
            let normalized = normalize_value(value, target_hint, schema, registry, mappings);
            attrs.insert(key, normalized);
        }
    }
}

pub fn normalize_value<B: Backend>(
    value: Value,
    target_hint: Option<&str>,
    schema: &Schema,
    registry: &ObjectTypeRegistry<B>,
    mappings: &StateMappings<B::Id>,
) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| normalize_value(item, target_hint, schema, registry, mappings))
                .collect(),
        ),
        Value::Object(map) => {
            if let Some(id) = map.get("id").and_then(B::brief_id) {
                // resolve the nested brief back to its canonical uid via recorded
                // mappings or the target's key fields.
                if let Some(uid) = resolve_ref_uid(&map, target_hint, schema, registry, mappings) {
                    return Value::String(uid.to_string());
                }
                // a nested object that couldn't be matched to a uid is kept as the
                // backend id. desired state holds uids in ref fields, so the engine
                // rejects it instead of treating it as a match.
                if B::BRIEF_KEYS.iter().any(|key| map.contains_key(*key)) {
                    return id.to_value();
                }
            }
            if let Some(value) = map.get("value").and_then(Value::as_str) {
                let label_only = map.keys().all(|key| key == "value" || key == "label");
                if label_only {
                    return Value::String(value.to_string());
                }
            }
            // recurse into nested objects without a target hint
            let mut normalized = Map::new();
            for (key, value) in map {
                normalized.insert(
                    key,
                    normalize_value(value, None, schema, registry, mappings),
                );
            }
            Value::Object(normalized)
        }
        // a bare id: the id half of a generic fk (`termination_a_id`) is not a brief
        Value::String(id) => {
            let uid = target_hint
                .and_then(|target| mappings.uid_of(target, &BackendId::String(id.clone())));
            match uid {
                Some(uid) => Value::String(uid.to_string()),
                None => Value::String(id),
            }
        }
        other => other,
    }
}

/// resolve a nested reference brief to its canonical uid, binding the backend's
/// id-space to the shared engine resolver.
pub fn resolve_ref_uid<B: Backend>(
    map: &Map<String, Value>,
    target_hint: Option<&str>,
    schema: &Schema,
    registry: &ObjectTypeRegistry<B>,
    mappings: &StateMappings<B::Id>,
) -> Option<Uid> {
    resolve_nested_ref_uid(
        map,
        target_hint,
        schema,
        |type_name, backend_id| mappings.uid_of(type_name, backend_id),
        |url| registry.type_name_for_endpoint(url).map(str::to_string),
    )
}
