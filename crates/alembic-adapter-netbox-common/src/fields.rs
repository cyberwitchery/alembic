use crate::{Backend, RestClient, TypeInfo};
use alembic_core::{FieldSchema, FieldType, TypeName, TypeSchema};
use alembic_engine::mapping::validation_regex_for_schema;
use anyhow::{anyhow, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

/// the create payload for a custom field on a native model.
pub fn custom_field_payload<B: Backend>(
    content_type: &str,
    field_name: &str,
    field_schema: &FieldSchema,
) -> Value {
    let field_type = B::custom_field_type(field_schema);
    let validation_regex = validation_regex_for_schema(field_schema, &field_type);
    let mut payload = Map::new();
    payload.insert(
        B::FIELD_KEY.to_string(),
        Value::String(field_name.to_string()),
    );
    payload.insert("label".to_string(), Value::String(field_name.to_string()));
    payload.insert("type".to_string(), Value::String(field_type));
    payload.insert(
        B::CONTENT_TYPES.to_string(),
        Value::Array(vec![Value::String(content_type.to_string())]),
    );
    if field_schema.required {
        payload.insert("required".to_string(), Value::Bool(true));
    }
    if let Some(description) = &field_schema.description {
        payload.insert(
            "description".to_string(),
            Value::String(description.clone()),
        );
    }
    if let Some(pattern) = validation_regex {
        payload.insert(
            "validation_regex".to_string(),
            Value::String(pattern.to_string()),
        );
    }
    Value::Object(payload)
}

/// the values a `select`/`multiselect` offers, in declaration order. empty for
/// every other type.
pub fn declared_choices(field_schema: &FieldSchema) -> &[String] {
    match &field_schema.r#type {
        FieldType::Enum { values } => values,
        FieldType::List { item } => match &**item {
            FieldType::Enum { values } => values,
            _ => &[],
        },
        _ => &[],
    }
}

/// fold one declaration's choices into what the others on the same field agreed
/// on, naming the property when they disagree. order is display order.
pub fn merge_shared_field_choices(
    agreed: &mut Vec<String>,
    declared: &[String],
) -> Option<&'static str> {
    if declared.is_empty() {
        return None;
    }
    if agreed.is_empty() {
        *agreed = declared.to_vec();
        return None;
    }
    (agreed != declared).then_some("choices")
}

/// what adding them would do, worded the way `describe_custom_field_update`
/// words a property.
pub fn describe_added_choices(values: &[String]) -> String {
    format!("choices + {}", json!(values))
}

/// a type's own columns, and whether the backend named them at all.
pub struct NativeFields {
    pub names: BTreeSet<String>,
    /// false when neither OPTIONS nor a sample answered: only the key is known.
    pub known: bool,
}

pub async fn native_fields_for_type<C: RestClient>(
    client: &C,
    endpoint: &str,
    type_schema: &TypeSchema,
) -> Result<NativeFields> {
    let mut native: BTreeSet<String> = type_schema.key.keys().cloned().collect();

    // what a create accepts, from the endpoint's own metadata: this holds on
    // an endpoint with no objects yet, where a sample below has nothing to show.
    let options = client.create_accepts(endpoint).await;
    let answered_options = options.is_some();
    if let Some(fields) = options {
        native.extend(fields);
    } else {
        // an older server or a proxy can refuse OPTIONS; the sample still counts.
        tracing::debug!(endpoint = %endpoint, "no OPTIONS metadata");
    }

    let (_, results) = client.list_page(endpoint, Vec::new(), Some(1)).await?;
    let sample = results.into_iter().next();
    let answered_sample = matches!(sample, Some(Value::Object(_)));
    if let Some(Value::Object(map)) = sample {
        native.extend(map.into_iter().map(|(key, _)| key));
    }

    Ok(NativeFields {
        names: native,
        known: answered_options || answered_sample,
    })
}

/// refuse to provision `unjudged`, the declared fields of a type whose columns
/// the backend did not name: each could be a native field or a custom field.
pub fn refuse_unjudged_fields<B: Backend>(info: &B::Info, unjudged: &[&str]) -> anyhow::Error {
    anyhow!(
        "cannot tell which fields of {} are {}'s: {} gave no OPTIONS create metadata (the server or a proxy refused OPTIONS, or the token cannot create there) and has no object to sample, so {} could be a native field or a custom field",
        info.type_name(),
        B::NAME,
        info.endpoint(),
        unjudged.join(", "),
    )
}

/// fail on a declared ref a type has neither as a field nor as a custom field:
/// the backend ignores unknown keys on write, so it would be dropped and diff
/// forever. each endpoint's OPTIONS is read concurrently, and the custom fields
/// once, only when some ref is missing from its endpoint. without OPTIONS
/// metadata a type's fields are unknown and nothing is judged. plain fields are
/// not checked here: `ensure_schema` provisions a missing one as a custom field
/// on a type that takes them.
pub async fn check_declared_refs<C: RestClient>(
    client: &C,
    types: &[(TypeName, String, String, &TypeSchema)],
) -> Result<()> {
    let unaccepted = futures::future::join_all(types.iter().map(
        |(type_name, endpoint, content_type, type_schema)| async move {
            let declared_refs: Vec<&String> = type_schema
                .fields
                .iter()
                .filter(|(_, field)| {
                    matches!(
                        field.r#type,
                        FieldType::Ref { .. } | FieldType::ListRef { .. }
                    )
                })
                .map(|(name, _)| name)
                .collect();
            if declared_refs.is_empty() {
                return None;
            }
            let fields = client.create_accepts(endpoint).await?;
            let unknown: Vec<&String> = declared_refs
                .into_iter()
                .filter(|name| !fields.contains(*name))
                .collect();
            (!unknown.is_empty()).then_some((type_name, content_type, unknown, fields))
        },
    ))
    .await;
    let unaccepted: Vec<_> = unaccepted.into_iter().flatten().collect();
    if unaccepted.is_empty() {
        return Ok(());
    }

    let custom_fields = client.fetch_custom_fields().await?;
    for (type_name, content_type, unknown, fields) in unaccepted {
        let custom = custom_fields.get(content_type);
        let missing: Vec<&str> = unknown
            .into_iter()
            .filter(|name| !custom.is_some_and(|custom| custom.contains(*name)))
            .map(String::as_str)
            .collect();
        if missing.is_empty() {
            continue;
        }
        return Err(anyhow!(
            "{type_name} has no field {}: {} would drop it on write. its fields are {}",
            missing.join(", "),
            <C::Backend as Backend>::NAME,
            fields
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(())
}
