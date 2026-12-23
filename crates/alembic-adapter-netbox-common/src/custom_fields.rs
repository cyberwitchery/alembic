//! which declared custom fields a provision creates, and which it converges.

use crate::mapping::{
    custom_field_update_payload, describe_custom_field_update, merge_shared_field_properties,
    validation_regex_for_schema, ExistingCustomField,
};
use alembic_core::{FieldSchema, FieldType, TypeName};
use anyhow::{anyhow, Result};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;

/// what a backend calls the parts of a custom field.
pub struct CustomFieldBackend {
    /// the backend itself, in messages.
    pub name: &'static str,
    /// the property that identifies a field.
    pub identity: &'static str,
    /// the property that lists the content types a field is on.
    pub content_types: &'static str,
    /// the type a declared field is created as.
    pub field_type: fn(&FieldSchema) -> String,
}

impl CustomFieldBackend {
    /// the payload that creates `field_name` on `content_type`.
    pub fn create_payload(
        &self,
        content_type: &str,
        field_name: &str,
        field_schema: &FieldSchema,
    ) -> Value {
        let field_type = (self.field_type)(field_schema);
        let mut payload = Map::from_iter([
            (self.identity.to_string(), json!(field_name)),
            ("label".to_string(), json!(field_name)),
            ("type".to_string(), json!(field_type)),
            (self.content_types.to_string(), json!([content_type])),
        ]);
        if field_schema.required {
            payload.insert("required".to_string(), json!(true));
        }
        if let Some(description) = &field_schema.description {
            payload.insert("description".to_string(), json!(description));
        }
        if let Some(pattern) = validation_regex_for_schema(field_schema, &field_type) {
            payload.insert("validation_regex".to_string(), json!(pattern));
        }
        Value::Object(payload)
    }
}

/// an existing custom field, reduced to what a provision needs.
#[derive(Debug, Clone)]
pub struct CustomFieldDef<Id> {
    /// `None` for a field the backend listed without one: it can be detected, not patched.
    pub id: Option<Id>,
    /// the wire spelling a create writes (`text`, `select`, ...), `None` for a
    /// field listed without one. read, never patched: a live field is not retyped.
    pub field_type: Option<String>,
    /// what holds the choices of a select: the field itself on nautobot, its choice
    /// set on netbox.
    pub choice_source: Option<Id>,
    pub current: ExistingCustomField,
}

impl<Id> CustomFieldDef<Id> {
    /// netbox spells the type that takes several `multiselect`, nautobot `multi-select`.
    fn takes_choices(&self) -> bool {
        let field_type = self.field_type.as_deref();
        matches!(field_type, Some("select" | "multiselect" | "multi-select"))
            && self.choice_source.is_some()
    }
}

/// a type's own columns, and whether the backend named them at all.
pub struct NativeFields {
    pub names: BTreeSet<String>,
    /// false when neither OPTIONS nor a sample answered: only the key is known.
    pub known: bool,
}

/// a declared custom field the backend lacks.
pub struct NewCustomField<'a> {
    pub type_name: TypeName,
    pub field_name: &'a str,
    pub field_schema: &'a FieldSchema,
}

/// an existing custom field, and what the declarations landing on it agreed on.
pub struct SharedCustomField<'a, Id> {
    pub id: Id,
    pub def: &'a CustomFieldDef<Id>,
    desired: Map<String, Value>,
    /// the declared choices, in order; empty when the backend's field takes none.
    pub choices: Vec<String>,
    /// every `type.field` declaration this one backend field answers.
    pub declarations: Vec<String>,
}

/// an existing custom field to converge, with the patch that does it: only the
/// properties the schema declares and the backend disagrees on.
pub struct PlannedFieldUpdate<Id> {
    /// every `type.field` declaration the field answers, each with what changes.
    pub declarations: Vec<String>,
    pub field_id: Id,
    /// `None` when only the choices move.
    pub patch: Option<Value>,
}

/// sorts the declared custom fields into those to create and those to converge.
/// it writes nothing: a preview and a provision both take their plan from it.
pub struct CustomFieldPlanner<'a, Id> {
    backend: CustomFieldBackend,
    /// what the backend has, by content type and field name.
    existing: &'a BTreeMap<String, BTreeMap<String, CustomFieldDef<Id>>>,
    /// keyed by backend field id, not by (content type, field name): one backend
    /// field carries a list of content types, so two declared types can land on
    /// the same id and must produce one patch between them.
    shared: BTreeMap<Id, SharedCustomField<'a, Id>>,
}

impl<'a, Id: Clone + Display + Ord> CustomFieldPlanner<'a, Id> {
    pub fn new(
        backend: CustomFieldBackend,
        existing: &'a BTreeMap<String, BTreeMap<String, CustomFieldDef<Id>>>,
    ) -> Self {
        Self {
            backend,
            existing,
            shared: BTreeMap::new(),
        }
    }

    /// take the declared `fields` of the type at `endpoint`: the ones the backend
    /// lacks are returned, the others are kept for `into_shared`.
    pub fn declare<'s>(
        &mut self,
        type_name: &TypeName,
        endpoint: &str,
        fields: &'s BTreeMap<String, FieldSchema>,
        native: &NativeFields,
    ) -> Result<Vec<NewCustomField<'s>>> {
        let existing = self.existing.get(type_name.as_str());
        let mut missing = Vec::new();
        let mut unjudged = Vec::new();
        for (field_name, field_schema) in fields {
            if matches!(
                field_schema.r#type,
                FieldType::Ref { .. } | FieldType::ListRef { .. }
            ) {
                continue;
            }
            // a model column of the same name is the backend's, not ours.
            if native.names.contains(field_name) {
                continue;
            }
            if let Some(def) = existing.and_then(|fields| fields.get(field_name)) {
                self.merge(def, type_name, field_name, field_schema)?;
                continue;
            }
            // with the type's columns unknown, creating the field is a guess.
            if !native.known {
                unjudged.push(field_name.as_str());
                continue;
            }
            missing.push(NewCustomField {
                type_name: type_name.clone(),
                field_name,
                field_schema,
            });
        }
        if !unjudged.is_empty() {
            return Err(anyhow!(
                "cannot tell which fields of {type_name} are {}'s: {endpoint} gave no OPTIONS create metadata (the server or a proxy refused OPTIONS, or the token cannot create there) and has no object to sample, so {} could be a native field or a custom field",
                self.backend.name,
                unjudged.join(", "),
            ));
        }
        Ok(missing)
    }

    /// fold one declaration into what the others on the same backend field agreed on.
    fn merge(
        &mut self,
        def: &'a CustomFieldDef<Id>,
        type_name: &TypeName,
        field_name: &str,
        field_schema: &FieldSchema,
    ) -> Result<()> {
        let backend = self.backend.name;
        let declared = format!("{type_name}.{field_name}");
        let choices = declared_choices(field_schema);
        let payload = self
            .backend
            .create_payload(type_name.as_str(), field_name, field_schema);
        let Some(id) = &def.id else {
            // listed without an id, the field can be detected but neither patched
            // nor given choices. saying so beats exiting 0 with the divergence
            // unreported.
            if custom_field_update_payload(&def.current, &payload).is_some() || !choices.is_empty()
            {
                tracing::warn!(
                    field = %declared,
                    "existing custom field diverges from the schema or declares choices, but {backend} reported no id to write either by"
                );
            }
            return Ok(());
        };
        let shared = self
            .shared
            .entry(id.clone())
            .or_insert_with(|| SharedCustomField {
                id: id.clone(),
                def,
                desired: Map::new(),
                choices: Vec::new(),
                declarations: Vec::new(),
            });
        let disagreement = merge_shared_field_properties(&mut shared.desired, &payload)
            .or_else(|| merge_shared_field_choices(&mut shared.choices, choices));
        if let Some(property) = disagreement {
            return Err(anyhow!(
                "custom field {field_name} is one {backend} field (id {id}) shared by {} and {declared}, which declare different {property}; make them agree or give each type its own field name",
                shared.declarations.join(", "),
            ));
        }
        shared.declarations.push(declared);
        Ok(())
    }

    /// the existing fields, once every declaration on them has been merged: a
    /// property another type already agrees with the backend on must not be planned
    /// away by one that does not.
    pub fn into_shared(self) -> Vec<SharedCustomField<'a, Id>> {
        let mut fields: Vec<_> = self.shared.into_values().collect();
        // a field the model declares as an enum but the backend holds as another
        // type takes no choices, and a live field is never retyped, so no run clears
        // it: warn rather than report it converged. its other properties still
        // converge, so one mistyped field does not stall a run.
        for field in &mut fields {
            if field.choices.is_empty() || field.def.takes_choices() {
                continue;
            }
            let declared = field.desired.get("type").and_then(Value::as_str);
            tracing::warn!(
                fields = %field.declarations.join(", "),
                declared = %declared.unwrap_or_default(),
                backend = %field.def.field_type.as_deref().unwrap_or("none"),
                "declared choices not added: {} holds this custom field as another type",
                self.backend.name
            );
            field.choices.clear();
        }
        fields
    }
}

impl<Id> SharedCustomField<'_, Id> {
    /// what converges the field, given the declared choices it does not offer yet.
    /// `None` when it already agrees with every declaration.
    pub fn update(self, added: &[String]) -> Option<PlannedFieldUpdate<Id>> {
        let current = &self.def.current;
        let patch = custom_field_update_payload(current, &Value::Object(self.desired));
        if patch.is_none() && added.is_empty() {
            return None;
        }
        // each declaration carries what the write would do, so the preview names
        // the change rather than only the field.
        let mut changes = patch
            .as_ref()
            .map(|patch| describe_custom_field_update(current, patch))
            .unwrap_or_default();
        if !added.is_empty() {
            changes.push(format!("choices + {}", json!(added)));
        }
        let changes = changes.join(", ");
        Some(PlannedFieldUpdate {
            declarations: self
                .declarations
                .iter()
                .map(|declared| format!("{declared}: {changes}"))
                .collect(),
            field_id: self.id,
            patch,
        })
    }
}

/// the values an enum, or a list of one, offers in declaration order. empty for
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
/// on, naming the property when they disagree. order counts: a backend shows the
/// choices in it.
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
