//! which declared fields a type has on the backend, which custom fields a provision creates,
//! and which it converges.

use crate::mapping::{
    custom_field_update_payload, describe_custom_field_update, description_for_schema,
    merge_shared_field_properties, validation_regex_for_schema, ExistingCustomField,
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
        if let Some(description) = description_for_schema(field_schema) {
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

impl NativeFields {
    /// the names in a type's `key`, those its endpoint `accepted` and those of a `sample`
    /// object, each as far as the backend answered.
    pub fn new<'a>(
        key: impl IntoIterator<Item = &'a String>,
        accepted: Option<BTreeSet<String>>,
        sample: Option<Value>,
    ) -> Self {
        let mut names: BTreeSet<String> = key.into_iter().cloned().collect();
        let mut known = accepted.is_some();
        names.extend(accepted.into_iter().flatten());
        if let Some(Value::Object(sample)) = sample {
            known = true;
            names.extend(sample.into_iter().map(|(name, _)| name));
        }
        Self { names, known }
    }
}

/// the fields a create at `endpoint` accepts, from its `answer` to OPTIONS. this holds on an
/// endpoint with no objects; `None` when the server did not answer or the answer does not list
/// them.
pub fn accepted_fields(
    endpoint: &str,
    answer: Result<Value, impl Display>,
) -> Option<BTreeSet<String>> {
    let options = answer
        .inspect_err(
            |err| tracing::debug!(endpoint, error = %err, "no OPTIONS metadata for endpoint"),
        )
        .ok()?;
    let post = options.pointer("/actions/POST")?.as_object()?;
    Some(post.keys().cloned().collect())
}

/// the names of the refs among a type's declared `fields`.
pub fn declared_refs(fields: &BTreeMap<String, FieldSchema>) -> BTreeSet<String> {
    fields
        .iter()
        .filter(|(_, field)| is_ref(field))
        .map(|(name, _)| name.clone())
        .collect()
}

/// refuse the declared `refs` that a type has neither among the fields its endpoint `accepted`
/// nor among its `custom` fields: the backend ignores unknown keys on write, so they would be
/// dropped and diff forever. a plain field is not refused, since a missing one is provisioned
/// as a custom field.
pub fn refuse_dropped_refs(
    backend: &str,
    type_name: &TypeName,
    refs: &BTreeSet<String>,
    accepted: &BTreeSet<String>,
    custom: Option<&BTreeSet<String>>,
) -> Result<()> {
    let dropped: Vec<&str> = refs
        .difference(accepted)
        .filter(|name| !custom.is_some_and(|custom| custom.contains(*name)))
        .map(String::as_str)
        .collect();
    if dropped.is_empty() {
        return Ok(());
    }
    let accepted: Vec<&str> = accepted.iter().map(String::as_str).collect();
    Err(anyhow!(
        "{type_name} has no field {}: {backend} would drop it on write. its fields are {}",
        dropped.join(", "),
        accepted.join(", ")
    ))
}

fn is_ref(field_schema: &FieldSchema) -> bool {
    matches!(
        field_schema.r#type,
        FieldType::Ref { .. } | FieldType::ListRef { .. }
    )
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
            if is_ref(field_schema) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::custom_field_type_for_schema;

    const BACKEND: CustomFieldBackend = CustomFieldBackend {
        name: "netbox",
        identity: "name",
        content_types: "object_types",
        field_type: custom_field_type_for_schema,
    };

    type Defs = BTreeMap<String, BTreeMap<String, CustomFieldDef<u64>>>;

    /// a select with id 7 that holds nothing beyond its type.
    fn select() -> CustomFieldDef<u64> {
        CustomFieldDef {
            id: Some(7),
            field_type: Some("select".to_string()),
            choice_source: Some(7),
            current: ExistingCustomField::default(),
        }
    }

    /// `def` as the field `tier` of dcim.device and dcim.site both.
    fn on_both(def: CustomFieldDef<u64>) -> Defs {
        ["dcim.device", "dcim.site"]
            .map(|name| {
                let fields = BTreeMap::from([("tier".to_string(), def.clone())]);
                (name.to_string(), fields)
            })
            .into()
    }

    /// declare `fields` on `type_name`, whose own columns are `name` and, when they
    /// are not `known`, whatever else it may have. returns the names of new fields.
    fn declare(
        planner: &mut CustomFieldPlanner<u64>,
        type_name: &str,
        fields: Value,
        known: bool,
    ) -> Result<Vec<String>> {
        let native = NativeFields {
            names: BTreeSet::from(["name".to_string()]),
            known,
        };
        let fields = serde_json::from_value(fields)?;
        let new = planner.declare(&TypeName::new(type_name), "dcim/x/", &fields, &native)?;
        Ok(new
            .iter()
            .map(|field| format!("{}.{}", field.type_name, field.field_name))
            .collect())
    }

    /// the writes for `tier` declared as `device` and as `site` on the field `def`
    /// both types share, when it offers none of the declared choices yet.
    fn share(
        def: CustomFieldDef<u64>,
        device: Value,
        site: Value,
    ) -> Result<Option<PlannedFieldUpdate<u64>>> {
        let existing = on_both(def);
        let mut planner = CustomFieldPlanner::new(BACKEND, &existing);
        for (type_name, tier) in [("dcim.device", device), ("dcim.site", site)] {
            assert!(declare(&mut planner, type_name, json!({ "tier": tier }), true)?.is_empty());
        }
        let mut shared = planner.into_shared();
        assert_eq!(shared.len(), 1, "one backend field is one entry");
        let field = shared.remove(0);
        let choices = field.choices.clone();
        Ok(field.update(&choices))
    }

    fn enum_of(values: &[&str]) -> Value {
        json!({ "type": "enum", "values": values })
    }

    fn names(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn a_type_has_the_fields_its_key_its_endpoint_and_a_sample_name() {
        let slug = Some(names(&["slug"]));
        let sample = Some(json!({ "id": 1 }));
        for (accepted, sample, expected, known) in [
            (&slug, &sample, &["id", "name", "slug"][..], true),
            (&slug, &None, &["name", "slug"], true),
            (&None, &sample, &["id", "name"], true),
            // the key alone does not tell whether another field is the backend's.
            (&None, &None, &["name"], false),
            (&None, &Some(json!("fra1")), &["name"], false),
        ] {
            let native = NativeFields::new(&names(&["name"]), accepted.clone(), sample.clone());
            assert_eq!(native.names, names(expected));
            assert_eq!(native.known, known);
        }
    }

    #[test]
    fn an_options_answer_lists_the_fields_a_create_accepts() {
        let options =
            json!({ "name": "Site List", "actions": { "POST": { "name": {}, "up": {} } } });
        let accepted = |answer: Result<Value, &str>| accepted_fields("dcim/sites/", answer);
        assert_eq!(accepted(Ok(options)), Some(names(&["name", "up"])));
        // a token that cannot create gets an answer without them.
        assert_eq!(accepted(Ok(json!({ "name": "Site List" }))), None);
        assert_eq!(accepted(Err("405")), None);
    }

    #[test]
    fn a_declared_ref_is_refused_unless_a_field_or_a_custom_field_holds_it() -> Result<()> {
        let refs = declared_refs(&serde_json::from_value(json!({
            "name": { "type": "string" },
            "up": { "type": "ref", "target": "dcim.site" },
            "ups": { "type": "list_ref", "target": "dcim.site" },
        }))?);
        assert_eq!(refs, names(&["up", "ups"]), "a plain field is no ref");

        let check = |accepted: &[&str], custom: Option<&[&str]>| {
            let custom = custom.map(names);
            let site = TypeName::new("dcim.site");
            refuse_dropped_refs("netbox", &site, &refs, &names(accepted), custom.as_ref())
        };
        check(&["name", "up", "ups"], None)?;
        check(&["name", "up"], Some(&["ups"]))?;
        for (accepted, custom, message) in [
            (&["id", "name"][..], None, "dcim.site has no field up, ups: netbox would drop it on write. its fields are id, name"),
            (&["name", "up"], Some(&["tier"][..]), "dcim.site has no field ups: netbox would drop it on write. its fields are name, up"),
        ] {
            let err = check(accepted, custom).expect_err(message);
            assert_eq!(err.to_string(), message);
        }
        Ok(())
    }

    #[test]
    fn a_create_payload_carries_what_is_declared_and_nothing_else() -> Result<()> {
        let bare = json!({
            "name": "tier", "label": "tier", "type": "text", "object_types": ["dcim.site"],
        });
        let field = serde_json::from_value(json!({ "type": "string" }))?;
        assert_eq!(BACKEND.create_payload("dcim.site", "tier", &field), bare);

        let mut full = bare;
        full["required"] = json!(true);
        full["description"] = json!("the tier");
        full["validation_regex"] = json!("^T");
        let field = serde_json::from_value(json!({
            "type": "string", "required": true, "description": "the tier", "pattern": "^T",
        }))?;
        assert_eq!(BACKEND.create_payload("dcim.site", "tier", &field), full);

        // a backend enforces a pattern on text only.
        let field = serde_json::from_value(json!({ "type": "int", "pattern": "^1" }))?;
        let payload = BACKEND.create_payload("dcim.site", "tier", &field);
        assert_eq!(payload.get("validation_regex"), None);
        Ok(())
    }

    /// `description: |` in yaml ends in a newline, which the backend does not keep. a space at
    /// the end of a pattern has a meaning.
    #[test]
    fn a_description_goes_out_and_compares_without_the_whitespace_around_it() -> Result<()> {
        let tier = json!({ "type": "string", "description": " the tier\n", "pattern": "^T " });
        let field = serde_json::from_value(tier.clone())?;
        let payload = BACKEND.create_payload("dcim.site", "tier", &field);
        assert_eq!(payload["description"], "the tier");
        assert_eq!(payload["validation_regex"], "^T ");

        let held = CustomFieldDef {
            current: ExistingCustomField {
                required: false,
                description: "the tier".to_string(),
                validation_regex: "^T ".to_string(),
            },
            ..select()
        };
        assert!(share(held, tier.clone(), tier)?.is_none());
        Ok(())
    }

    #[test]
    fn a_field_two_types_declare_is_patched_once_and_reported_for_both() -> Result<()> {
        let tier = json!({
            "type": "enum", "values": ["a", "b"], "required": true, "description": "the tier",
        });
        let update = share(select(), tier.clone(), tier)?.expect("an update");
        let changes =
            r#"required false -> true, description "" -> "the tier", choices + ["a","b"]"#;
        assert_eq!(
            update.declarations,
            [
                format!("dcim.device.tier: {changes}"),
                format!("dcim.site.tier: {changes}")
            ]
        );
        assert_eq!(update.field_id, 7);
        assert_eq!(
            update.patch,
            Some(json!({ "required": true, "description": "the tier" }))
        );
        Ok(())
    }

    #[test]
    fn declarations_that_disagree_on_one_field_are_refused() {
        let string = |property: &str, value: &str| json!({ "type": "string", property: value });
        let list_of = |values: &[&str]| json!({ "type": "list", "item": enum_of(values) });
        for (property, device, site) in [
            (
                "validation_regex",
                string("pattern", "^D"),
                string("pattern", "^S"),
            ),
            (
                "description",
                string("description", "d"),
                string("description", "s"),
            ),
            (
                "type",
                json!({ "type": "int" }),
                json!({ "type": "string" }),
            ),
            ("choices", enum_of(&["a", "b"]), enum_of(&["a", "c"])),
            // the backend shows them in order, so the order has to agree too.
            ("choices", enum_of(&["a", "b"]), enum_of(&["b", "a"])),
            ("choices", list_of(&["a"]), list_of(&["b"])),
        ] {
            let Err(err) = share(select(), device, site) else {
                panic!("{property}: accepted");
            };
            assert_eq!(
                err.to_string(),
                format!("custom field tier is one netbox field (id 7) shared by dcim.device.tier and dcim.site.tier, which declare different {property}; make them agree or give each type its own field name")
            );
        }
    }

    // a create payload leaves out what a declaration does not carry, `required:
    // false` included, so the other declaration decides: silence is no opposition.
    #[test]
    fn a_silent_declaration_takes_what_the_other_one_declares() -> Result<()> {
        for (declared, patch) in [
            (
                json!({ "type": "string", "required": true }),
                json!({ "required": true }),
            ),
            (
                json!({ "type": "string", "description": "d" }),
                json!({ "description": "d" }),
            ),
            (
                json!({ "type": "string", "pattern": "^a" }),
                json!({ "validation_regex": "^a" }),
            ),
        ] {
            let silent = json!({ "type": "string", "required": false });
            for (device, site) in [(&declared, &silent), (&silent, &declared)] {
                let update = share(select(), device.clone(), site.clone())?.expect("an update");
                assert_eq!(update.patch.as_ref(), Some(&patch));
                assert_eq!(update.declarations.len(), 2);
            }
        }
        Ok(())
    }

    #[test]
    fn only_a_declared_property_the_backend_disagrees_on_is_patched() -> Result<()> {
        let held = CustomFieldDef {
            current: ExistingCustomField {
                required: true,
                description: "by an operator".to_string(),
                validation_regex: "^a".to_string(),
            },
            ..select()
        };
        let agreeing = json!({
            "type": "string", "required": true, "description": "by an operator", "pattern": "^a",
        });
        assert!(share(held.clone(), agreeing.clone(), agreeing)?.is_none());

        // the description and `required` are not declared, so they are not blanked.
        let pattern = json!({ "type": "string", "pattern": "^b" });
        let update = share(held, pattern.clone(), pattern)?.expect("an update");
        assert_eq!(update.patch, Some(json!({ "validation_regex": "^b" })));
        assert_eq!(
            update.declarations[0],
            r#"dcim.device.tier: validation_regex "^a" -> "^b""#
        );
        Ok(())
    }

    // a live field is never retyped, so the choices declared on one that takes none
    // go nowhere. what else is declared still converges.
    #[test]
    fn only_a_select_with_somewhere_to_keep_them_gains_choices() -> Result<()> {
        for (field_type, choice_source, gains) in [
            (Some("select"), Some(7), true),
            (Some("multiselect"), Some(7), true),
            (Some("multi-select"), Some(7), true),
            (Some("text"), Some(7), false),
            (None, Some(7), false),
            (Some("select"), None, false),
        ] {
            let def = CustomFieldDef {
                field_type: field_type.map(str::to_string),
                choice_source,
                ..select()
            };
            let mut tier = enum_of(&["a"]);
            let update = share(def.clone(), tier.clone(), tier.clone())?;
            let patch = update.map(|update| update.patch);
            assert_eq!(patch, gains.then_some(None), "{field_type:?}");

            tier["description"] = json!("d");
            let update = share(def, tier.clone(), tier)?.expect("an update");
            assert_eq!(update.patch, Some(json!({ "description": "d" })));
        }
        Ok(())
    }

    #[test]
    fn a_field_the_type_lacks_is_new_unless_it_is_a_column_or_a_ref() -> Result<()> {
        // `tier` exists, but on dcim.device alone.
        let mut existing = on_both(select());
        existing.remove("dcim.site");
        let mut planner = CustomFieldPlanner::new(BACKEND, &existing);
        let fields = json!({
            "name": { "type": "string" },
            "tier": { "type": "string" },
            "up": { "type": "ref", "target": "dcim.site" },
            "ups": { "type": "list_ref", "target": "dcim.site" },
        });
        let new = declare(&mut planner, "dcim.site", fields, true)?;
        assert_eq!(new, ["dcim.site.tier"]);
        assert!(planner.into_shared().is_empty());
        Ok(())
    }

    #[test]
    fn with_its_columns_unknown_a_type_gets_no_new_field() -> Result<()> {
        let existing = on_both(select());
        let mut planner = CustomFieldPlanner::new(BACKEND, &existing);
        // nothing here is a guess: a key column, a ref, and a field the backend has.
        let fields = json!({
            "name": { "type": "string" },
            "tier": { "type": "string" },
            "up": { "type": "ref", "target": "dcim.site" },
        });
        assert!(declare(&mut planner, "dcim.site", fields, false)?.is_empty());

        let fields = json!({ "size": { "type": "int" }, "zone": { "type": "string" } });
        let Err(err) = declare(&mut planner, "dcim.site", fields, false) else {
            panic!("a guess was accepted");
        };
        assert_eq!(err.to_string(), "cannot tell which fields of dcim.site are netbox's: dcim/x/ gave no OPTIONS create metadata (the server or a proxy refused OPTIONS, or the token cannot create there) and has no object to sample, so size, zone could be a native field or a custom field");
        assert_eq!(planner.into_shared().len(), 1, "the existing field is kept");
        Ok(())
    }

    #[test]
    fn a_field_listed_without_an_id_is_neither_created_nor_converged() -> Result<()> {
        let existing = on_both(CustomFieldDef {
            id: None,
            ..select()
        });
        let mut planner = CustomFieldPlanner::new(BACKEND, &existing);
        let fields = json!({ "tier": { "type": "string", "description": "d" } });
        assert!(declare(&mut planner, "dcim.site", fields, true)?.is_empty());
        assert!(planner.into_shared().is_empty());
        Ok(())
    }
}
