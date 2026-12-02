use crate::{Backend, BackendKey};
use alembic_core::{FieldSchema, FieldType, JsonMap, TypeName, TypeSchema, Uid};
use alembic_engine::mapping::{supports_feature, tags_from_value};
use anyhow::{anyhow, Result};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub fn resolve_value_for_type<K: BackendKey>(
    field_type: &FieldType,
    value: Value,
    resolved: &BTreeMap<Uid, K>,
) -> Result<Value> {
    alembic_engine::resolve_value_for_type(field_type, value, resolved, K::to_value)
}

pub fn build_request_body<B: Backend>(
    type_schema: &TypeSchema,
    attrs: &JsonMap,
    resolved: &BTreeMap<Uid, B::Id>,
    custom_fields: &BTreeSet<String>,
    features: Option<(&TypeName, &BTreeSet<String>)>,
    mut encode_special: impl FnMut(
        &mut Map<String, Value>,
        &str,
        &FieldSchema,
        &Value,
    ) -> Option<Result<()>>,
) -> Result<Value> {
    let mut body = Map::new();
    let mut custom = Map::new();

    for (key, value) in attrs.iter() {
        if key == "tags" {
            if let Some((type_name, features)) = features {
                if !supports_feature(features, &["tags"]) {
                    return Err(anyhow!("{} does not support tags", type_name));
                }
            }
            let tags = tags_from_value(value)?;
            body.insert(key.clone(), B::tag_inputs(&tags)?);
            continue;
        }

        let field_schema = type_schema
            .fields
            .get(key)
            .ok_or_else(|| anyhow!("missing schema for field {key}"))?;

        if let Some(result) = encode_special(&mut body, key, field_schema, value) {
            result?;
            continue;
        }

        // a null clears the field
        let encoded = if value.is_null() {
            Value::Null
        } else {
            resolve_value_for_type(&field_schema.r#type, value.clone(), resolved)?
        };

        if custom_fields.contains(key) {
            if let Some((type_name, features)) = features {
                if !supports_feature(features, &["custom-fields"]) {
                    return Err(anyhow!("{} does not support custom fields", type_name));
                }
            }
            custom.insert(key.clone(), encoded);
        } else {
            body.insert(key.clone(), encoded);
        }
    }

    if !custom.is_empty() {
        body.insert("custom_fields".to_string(), Value::Object(custom));
    }

    Ok(Value::Object(body))
}
