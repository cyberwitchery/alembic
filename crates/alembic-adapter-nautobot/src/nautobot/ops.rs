use super::backend::Nautobot;
use super::mapping::{
    custom_field_type_for_schema, custom_field_update_payload, describe_custom_field_update,
    merge_shared_field_properties, tags_from_value, ExistingCustomField,
};
use super::registry::{ObjectTypeInfo, ObjectTypeRegistry};
use super::state::{resolved_from_state, state_mappings};
use super::NautobotAdapter;
use alembic_adapter_netbox_common::{
    self as common, apply_non_deletes, bound_ids, create_or_adopt, declared_choices,
    describe_added_choices, extract_attrs, find_backend_id, has_unnamed_tag,
    merge_shared_field_choices, observe, op_backend_id, refuse_unjudged_fields, requested_types,
    NativeFields, NonDeletes, Writer,
};
#[cfg(test)]
use alembic_adapter_netbox_common::{normalize_attrs, normalize_value, resolve_ref_uid};
use alembic_adapter_sdk::{AppliedOp, ApplyReport, BackendId, Op, ProvisionReport};
#[cfg(test)]
use alembic_core::Key;
use alembic_core::{
    key_string, FieldSchema, FieldType, JsonMap, Schema, TypeName, TypeSchema, Uid,
};
#[cfg(test)]
use alembic_engine::query_filters_from_key;
use alembic_engine::{Adapter, Emitter, ObservedState, Observer, RawNode};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use nautobot::{QueryBuilder, Resource};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[async_trait]
impl Observer for NautobotAdapter {
    async fn read(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
    ) -> Result<ObservedState> {
        self.read_listing(schema, types, state_store, false).await
    }

    async fn read_bound(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
    ) -> Result<ObservedState> {
        self.read_listing(schema, types, state_store, true).await
    }
}

/// nautobot reads repeated `id` params as an OR, so one query covers a chunk.
fn query_for_ids(ids: &[String]) -> QueryBuilder {
    ids.iter()
        .fold(QueryBuilder::new(), |query, id| query.filter("id", id))
}

impl NautobotAdapter {
    async fn read_listing(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
        bound_only: bool,
    ) -> Result<ObservedState> {
        let registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let mut mappings = state_mappings(state_store);

        let mut checked = Vec::new();
        for type_name in requested_types(&registry, schema, types) {
            let info = registry
                .info_for(&type_name)
                .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            let type_schema = schema
                .types
                .get(type_name.as_str())
                .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
            checked.push((type_name, info, type_schema));
        }
        check_declared_refs(self, &checked).await?;

        let mut tasks = Vec::new();
        for (type_name, info, _) in checked {
            // An unbound type cannot affect this run, so skip its listing.
            let bound = bound_only
                .then(|| bound_ids::<String>(state_store, &type_name))
                .flatten();
            if bound.as_ref().is_some_and(|ids| ids.is_empty()) {
                continue;
            }
            let client = Arc::clone(&self.client);

            tasks.push(tokio::spawn(async move {
                let resource: Resource<Value> = client.resource(info.endpoint.clone());
                let objects = match &bound {
                    Some(ids) => {
                        let mut objects = Vec::new();
                        for chunk in ids.chunks(common::ID_CHUNK) {
                            objects.extend(
                                client
                                    .list_all(&resource, Some(query_for_ids(chunk)))
                                    .await?,
                            );
                        }
                        objects
                    }
                    None => client.list_all(&resource, None).await?,
                };
                Ok::<_, anyhow::Error>((type_name, objects))
            }));
        }

        let mut listed = Vec::new();
        for result in futures::future::join_all(tasks).await {
            listed.push(result??);
        }

        // an object's tags read back as briefs carrying only the tag's id.
        let tag_names = if listed
            .iter()
            .flat_map(|(_, objects)| objects)
            .any(has_unnamed_tag)
        {
            self.client.fetch_tag_names().await?
        } else {
            BTreeMap::new()
        };

        let mut raw = Vec::new();
        for (type_name, objects) in listed {
            for object in objects {
                let (backend_id, attrs) = extract_attrs::<Nautobot>(object, &tag_names)?;
                raw.push(RawNode {
                    type_name: type_name.clone(),
                    backend_id: BackendId::String(backend_id),
                    attrs,
                });
            }
        }

        observe(&raw, schema, &registry, &mut mappings, |_, _, _| {})
    }
}

struct NautobotWriter<'a> {
    adapter: &'a NautobotAdapter,
    registry: &'a ObjectTypeRegistry,
    schema: &'a Schema,
    custom_fields_by_type: &'a BTreeMap<String, BTreeSet<String>>,
}

#[async_trait]
impl Writer for NautobotWriter<'_> {
    type Backend = Nautobot;

    async fn create(
        &self,
        op: &Op,
        resolved: &mut BTreeMap<Uid, String>,
    ) -> Result<(String, bool)> {
        self.adapter
            .apply_create(
                op,
                resolved,
                self.registry,
                self.schema,
                self.custom_fields_by_type,
            )
            .await
    }

    async fn update(&self, op: &Op, resolved: &BTreeMap<Uid, String>) -> Result<String> {
        self.adapter
            .apply_update(
                op,
                resolved,
                self.registry,
                self.schema,
                self.custom_fields_by_type,
            )
            .await
    }
}

#[async_trait]
impl Emitter for NautobotAdapter {
    async fn write(
        &self,
        schema: &Schema,
        ops: &[Op],
        state: &alembic_engine::StateStore,
    ) -> Result<ApplyReport> {
        let registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let custom_fields_by_type = self.client.fetch_custom_fields().await?;
        let mut resolved = resolved_from_state(state);

        let mut created_tags = Vec::new();
        let mut missing_tags = tag_content_types(ops, &registry)?;
        if !missing_tags.is_empty() {
            let existing = self.client.fetch_tags().await?;
            missing_tags.retain(|tag, _| !existing.contains(tag));
            if !missing_tags.is_empty() {
                created_tags = self.create_tags(&missing_tags).await?;
            }
        }

        let writer = NautobotWriter {
            adapter: self,
            registry: &registry,
            schema,
            custom_fields_by_type: &custom_fields_by_type,
        };
        let NonDeletes {
            mut applied,
            resumed,
            previously_applied_count,
            journal,
            deletes,
        } = apply_non_deletes(state, &writer, ops, &mut resolved).await?;

        for op in deletes {
            if let Op::Delete {
                uid,
                type_name,
                key,
                backend_id,
                ..
            } = op
            {
                let id = if let Some(BackendId::String(id)) = backend_id {
                    id.clone()
                } else if let Some(id) = resolved.get(&uid) {
                    id.clone()
                } else {
                    let info = registry
                        .info_for(&type_name)
                        .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
                    let type_schema = schema
                        .types
                        .get(type_name.as_str())
                        .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
                    find_backend_id(
                        &*self.client,
                        &type_name,
                        &info.endpoint,
                        type_schema,
                        &key,
                        &resolved,
                    )
                    .await
                    .with_context(|| {
                        format!("resolve backend id for delete: {}", key_string(&key))
                    })?
                };
                let info = registry
                    .info_for(&type_name)
                    .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
                let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
                match resource.delete(&id).await {
                    Ok(_) => {}
                    Err(err) if is_404_error(&err) => {
                        tracing::warn!(type_name = %type_name, "object already deleted");
                    }
                    Err(err) => return Err(err.into()),
                }
                applied.push(AppliedOp {
                    uid,
                    type_name: type_name.clone(),
                    backend_id: None,
                    adopted: false,
                });
            }
        }
        journal.finish().await?;

        Ok(ApplyReport {
            applied,
            resumed,
            previously_applied_count,
            provision: ProvisionReport {
                created_tags,
                ..Default::default()
            },
        })
    }

    async fn ensure_schema(&self, schema: &Schema) -> Result<ProvisionReport> {
        let plan = self.plan_custom_fields(schema).await?;

        let mut created_fields = Vec::new();
        for (type_name, field_name, field_schema) in plan.missing {
            if self
                .create_custom_field(&type_name, field_name, field_schema)
                .await?
            {
                created_fields.push(format!("{type_name}.{field_name}"));
            }
        }

        // existing custom fields: converge only the properties the schema declares
        // and the declared choices the field does not offer yet.
        let mut updated_fields = Vec::new();
        // untyped: the patch response is not read, so it need not deserialize
        // into the vendor's custom field model.
        let custom_fields: Resource<Value> = self.client.resource("extras/custom-fields/".into());
        for update in &plan.updates {
            if let Some(patch) = &update.patch {
                custom_fields.patch(&update.field_id, patch).await?;
            }
            if !update.missing_choices.is_empty() {
                self.create_custom_field_choices(&update.field_id, &update.missing_choices)
                    .await?;
            }
            updated_fields.extend(update.declarations.iter().cloned());
        }

        Ok(ProvisionReport {
            created_fields,
            updated_fields,
            ..Default::default()
        })
    }

    async fn preview_schema(&self, schema: &Schema) -> Result<Option<ProvisionReport>> {
        let plan = self.plan_custom_fields(schema).await?;
        Ok(Some(ProvisionReport {
            created_fields: plan
                .missing
                .iter()
                .map(|(type_name, field_name, _)| format!("{type_name}.{field_name}"))
                .collect(),
            updated_fields: plan
                .updates
                .iter()
                .flat_map(|update| update.declarations.iter().cloned())
                .collect(),
            ..Default::default()
        }))
    }
}

impl Adapter for NautobotAdapter {}

/// what a provision has to do to the declared custom fields: create the ones the
/// backend lacks, converge the ones it has.
struct CustomFieldPlan<'a> {
    missing: Vec<(TypeName, &'a String, &'a FieldSchema)>,
    updates: Vec<PlannedFieldUpdate>,
}

/// an existing custom field to converge: the properties the schema declares and
/// the backend disagrees on, and the declared choices it does not offer yet.
struct PlannedFieldUpdate {
    /// every `type.field` declaration this one backend field answers.
    declarations: Vec<String>,
    field_id: String,
    /// `None` when only the choices move.
    patch: Option<Value>,
    missing_choices: Vec<(String, usize)>,
}

/// the declarations landing on one backend custom field, accumulated so they can
/// be merged into a single patch or refused when they disagree.
struct SharedCustomField {
    field_name: String,
    current: ExistingCustomField,
    /// what nautobot reports the field is, which decides whether it takes choices.
    backend_type: Option<String>,
    desired: Map<String, Value>,
    choices: Vec<String>,
    declarations: Vec<String>,
}

impl NautobotAdapter {
    /// read the live schema and compute which declared custom fields the backend
    /// lacks and which of the ones it has diverge from their declaration.
    /// read-only: shared by `ensure_schema` (which then writes them) and
    /// `preview_schema` (which only reports them), so the decision never drifts
    /// between preview and apply.
    async fn plan_custom_fields<'a>(&self, schema: &'a Schema) -> Result<CustomFieldPlan<'a>> {
        let registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let custom_fields_by_type = self.client.fetch_custom_field_defs().await?;
        let mut missing = Vec::new();
        // keyed by backend field id, not by (content type, field name): one nautobot
        // field carries a list of content types, so two declared types can land on
        // the same id and must produce one patch between them.
        let mut shared_fields: BTreeMap<String, SharedCustomField> = BTreeMap::new();

        for (type_name, type_schema) in &schema.types {
            let type_name = TypeName::new(type_name);
            let info = registry
                .info_for(&type_name)
                .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            let native_fields = native_fields_for_type(self, &info, type_schema).await?;
            let existing = custom_fields_by_type.get(type_name.as_str());
            let mut unjudged = Vec::new();

            for (field_name, field_schema) in &type_schema.fields {
                if matches!(
                    field_schema.r#type,
                    FieldType::Ref { .. } | FieldType::ListRef { .. }
                ) {
                    continue;
                }
                // a model column of the same name is nautobot's, not ours.
                if native_fields.names.contains(field_name) {
                    continue;
                }
                if let Some(def) = existing.and_then(|fields| fields.get(field_name)) {
                    let payload =
                        custom_field_payload(type_name.as_str(), field_name, field_schema);
                    let declared = format!("{type_name}.{field_name}");
                    let Some(field_id) = def.id.clone() else {
                        // nautobot listed the field without an id, so it can be
                        // detected but neither patched nor keyed on to read its
                        // choices. saying so beats exiting 0 with the divergence
                        // unreported.
                        if custom_field_update_payload(&def.current, &payload).is_some()
                            || !declared_choices(field_schema).is_empty()
                        {
                            tracing::warn!(
                                field = %declared,
                                "existing custom field diverges from the schema or declares choices, but nautobot reported no id to write either by"
                            );
                        }
                        continue;
                    };
                    let shared = shared_fields.entry(field_id.clone()).or_insert_with(|| {
                        SharedCustomField {
                            field_name: field_name.clone(),
                            current: def.current.clone(),
                            backend_type: def.field_type.clone(),
                            desired: Map::new(),
                            choices: Vec::new(),
                            declarations: Vec::new(),
                        }
                    });
                    let disagreement = merge_shared_field_properties(&mut shared.desired, &payload)
                        .or_else(|| {
                            merge_shared_field_choices(
                                &mut shared.choices,
                                declared_choices(field_schema),
                            )
                        });
                    if let Some(property) = disagreement {
                        return Err(anyhow!(
                            "custom field {} is one nautobot field (id {field_id}) shared by {} and {declared}, which declare different {property}; make them agree or give each type its own field name",
                            shared.field_name,
                            shared.declarations.join(", "),
                        ));
                    }
                    shared.declarations.push(declared);
                    continue;
                }
                // with the type's columns unknown, creating the field is a guess.
                if !native_fields.known {
                    unjudged.push(field_name.as_str());
                    continue;
                }
                missing.push((type_name.clone(), field_name, field_schema));
            }
            if !unjudged.is_empty() {
                return Err(refuse_unjudged_fields::<Nautobot>(&info, &unjudged));
            }
        }

        // a field the model declares as an enum but nautobot holds as another type
        // takes no choices, and a live field is never retyped, so no run clears
        // it: warn rather than post into it and report it converged. its other
        // properties still converge, so one mistyped field does not stall a run.
        for shared in shared_fields.values_mut() {
            if shared.choices.is_empty() || takes_choices(shared.backend_type.as_deref()) {
                continue;
            }
            let declared = shared
                .desired
                .get("type")
                .and_then(|declared| declared.as_str())
                .unwrap_or_default();
            tracing::warn!(
                fields = %shared.declarations.join(", "),
                declared = %declared,
                backend = %shared.backend_type.as_deref().unwrap_or("none"),
                "declared choices not posted: nautobot holds this custom field as another type"
            );
            shared.choices.clear();
        }

        // one read for every field's choices, and only when a declaration that
        // landed on an existing field carries any: a model without enums must not
        // cost a request.
        let current_choices = if shared_fields
            .values()
            .any(|shared| !shared.choices.is_empty())
        {
            self.client.fetch_custom_field_choices().await?
        } else {
            BTreeMap::new()
        };

        // one patch per backend field, computed once every declaration on it has
        // been merged: a property another type already agrees with the backend on
        // must not be planned away by this one.
        let mut updates = Vec::new();
        for (field_id, shared) in shared_fields {
            let patch =
                custom_field_update_payload(&shared.current, &Value::Object(shared.desired));
            let choices = missing_choices(&shared.choices, current_choices.get(&field_id));
            if patch.is_none() && choices.is_empty() {
                continue;
            }
            // each declaration carries what the write would do, so the preview
            // names the change rather than only the field.
            let mut changes = patch
                .as_ref()
                .map(|patch| describe_custom_field_update(&shared.current, patch))
                .unwrap_or_default();
            if !choices.is_empty() {
                changes.push(describe_added_choices(
                    &choices
                        .iter()
                        .map(|(value, _)| value.clone())
                        .collect::<Vec<_>>(),
                ));
            }
            let changes = changes.join(", ");
            updates.push(PlannedFieldUpdate {
                declarations: shared
                    .declarations
                    .iter()
                    .map(|declared| format!("{declared}: {changes}"))
                    .collect(),
                field_id,
                patch,
                missing_choices: choices,
            });
        }

        Ok(CustomFieldPlan { missing, updates })
    }

    async fn apply_create(
        &self,
        op: &Op,
        resolved: &mut BTreeMap<Uid, String>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<(String, bool)> {
        let (uid, type_name, desired) = match op {
            Op::Create {
                uid,
                type_name,
                desired,
            } => (*uid, type_name, desired),
            _ => return Err(anyhow!("expected create operation")),
        };
        let info = registry
            .info_for(type_name)
            .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
        let type_schema = schema
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
        let custom_fields = custom_fields_by_type
            .get(info.type_name.as_str())
            .cloned()
            .unwrap_or_default();
        let body = build_request_body(type_schema, &desired.attrs, resolved, &custom_fields)?;
        create_or_adopt(
            &*self.client,
            uid,
            type_name,
            &info.endpoint,
            type_schema,
            &desired.key,
            &body,
            resolved,
        )
        .await
    }

    async fn apply_update(
        &self,
        op: &Op,
        resolved: &BTreeMap<Uid, String>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<String> {
        let (uid, type_name, desired, backend_id) = match op {
            Op::Update {
                uid,
                type_name,
                desired,
                backend_id,
                ..
            } => (
                *uid,
                type_name,
                desired,
                op_backend_id::<Nautobot>(backend_id)?,
            ),
            _ => return Err(anyhow!("expected update operation")),
        };
        let info = registry
            .info_for(type_name)
            .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
        let type_schema = schema
            .types
            .get(type_name.as_str())
            .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
        let custom_fields = custom_fields_by_type
            .get(info.type_name.as_str())
            .cloned()
            .unwrap_or_default();
        let body = build_request_body(type_schema, &desired.attrs, resolved, &custom_fields)?;
        common::update(
            &*self.client,
            uid,
            type_name,
            &info.endpoint,
            type_schema,
            &desired.key,
            backend_id,
            &body,
            resolved,
        )
        .await
    }

    /// creates each tag for the content types it is given, and returns the tags
    /// this call created. a tag that lost the race and already existed is not one
    /// of them.
    async fn create_tags(&self, tags: &BTreeMap<String, BTreeSet<String>>) -> Result<Vec<String>> {
        common::create_tags(
            &*self.client,
            tags.iter()
                .map(|(tag, content_types)| {
                    (
                        tag.clone(),
                        serde_json::json!({
                            "name": tag,
                            "content_types": content_types,
                        }),
                    )
                })
                .collect(),
        )
        .await
    }

    async fn create_custom_field(
        &self,
        type_name: &TypeName,
        field_name: &str,
        field_schema: &FieldSchema,
    ) -> Result<bool> {
        let payload = custom_field_payload(type_name.as_str(), field_name, field_schema);
        let resource = self.client.extras().custom_fields();
        match resource.create(&payload).await {
            Ok(created) => {
                let choices = missing_choices(declared_choices(field_schema), None);
                if !choices.is_empty() {
                    let id = created
                        .id
                        .ok_or_else(|| anyhow!("custom field create returned no id"))?;
                    self.create_custom_field_choices(&id.to_string(), &choices)
                        .await?;
                }
                Ok(true)
            }
            Err(err) => {
                let existing = self.client.fetch_custom_fields().await?;
                if existing
                    .get(type_name.as_str())
                    .is_some_and(|fields| fields.contains(field_name))
                {
                    // the plan saw no field to converge, so posting choices here
                    // would duplicate whoever won the race. the next run finds the
                    // field and posts the ones it lacks.
                    tracing::warn!(
                        type_name = %type_name,
                        field = %field_name,
                        "custom field already exists"
                    );
                    Ok(false)
                } else {
                    Err(err.into())
                }
            }
        }
    }

    /// post each choice at the weight the caller computed. nautobot's writable
    /// custom field carries no inline `choices`, so they follow the create or a
    /// later converge.
    ///
    /// posts through a json resource, not `extras().custom_field_choices()`:
    /// that one decodes into the generated `CustomFieldChoice`, whose nested
    /// `custom_field.id` generates as an empty struct, so a create nautobot
    /// accepted would still fail to decode.
    async fn create_custom_field_choices(
        &self,
        field_id: &str,
        values: &[(String, usize)],
    ) -> Result<()> {
        let resource: Resource<Value> = self
            .client
            .resource("extras/custom-field-choices/".to_string());
        for (value, weight) in values {
            let payload = serde_json::json!({
                "value": value,
                "weight": weight,
                "custom_field": field_id,
            });
            resource
                .create(&payload)
                .await
                .with_context(|| format!("creating custom field choice {value}"))?;
        }
        Ok(())
    }
}

/// nautobot enforces a declared enum itself, so upgrade the cell the shared
/// netbox+nautobot map has to flatten to `text`: a `select` carries its values
/// as per-field choices, unlike netbox's separately named choice sets.
pub(super) fn nautobot_custom_field_type(field_schema: &FieldSchema) -> String {
    match &field_schema.r#type {
        FieldType::Enum { .. } => "select".to_string(),
        FieldType::List { item } if matches!(**item, FieldType::Enum { .. }) => {
            "multi-select".to_string()
        }
        _ => custom_field_type_for_schema(field_schema),
    }
}

/// whether a live field of this type carries choices at all. `None` is nautobot
/// naming no type, which a real one does not do: unknown is not a select.
fn takes_choices(backend_type: Option<&str>) -> bool {
    matches!(backend_type, Some("select" | "multi-select"))
}

/// the declared choices a field does not offer yet, each at the weight its
/// declared position implies. a value declared between two the backend already
/// has can therefore tie one of their weights, which nautobot allows and orders
/// itself.
fn missing_choices(
    declared: &[String],
    current: Option<&BTreeSet<String>>,
) -> Vec<(String, usize)> {
    declared
        .iter()
        .enumerate()
        .filter(|(_, value)| !current.is_some_and(|current| current.contains(*value)))
        .map(|(index, value)| (value.clone(), (index + 1) * 100))
        .collect()
}

fn custom_field_payload(content_type: &str, field_name: &str, field_schema: &FieldSchema) -> Value {
    common::custom_field_payload::<Nautobot>(content_type, field_name, field_schema)
}

/// the tags `ops` set, each with the content types of the objects carrying it:
/// nautobot applies a tag only to the content types it lists.
fn tag_content_types(
    ops: &[Op],
    registry: &ObjectTypeRegistry,
) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut by_tag: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for op in ops {
        let (type_name, desired) = match op {
            Op::Create {
                type_name, desired, ..
            }
            | Op::Update {
                type_name, desired, ..
            } => (type_name, desired),
            Op::Delete { .. } => continue,
        };
        let Some(tags) = desired.attrs.get("tags") else {
            continue;
        };
        if registry.info_for(type_name).is_none() {
            return Err(anyhow!("unsupported type {}", type_name));
        }
        for tag in tags_from_value(tags)? {
            by_tag
                .entry(tag)
                .or_default()
                .insert(type_name.as_str().to_string());
        }
    }
    Ok(by_tag)
}

fn build_request_body(
    type_schema: &TypeSchema,
    attrs: &JsonMap,
    resolved: &BTreeMap<Uid, String>,
    custom_fields: &BTreeSet<String>,
) -> Result<Value> {
    common::build_request_body::<Nautobot>(
        type_schema,
        attrs,
        resolved,
        custom_fields,
        None,
        |_, _, _, _| None,
    )
}

#[cfg(test)]
fn query_from_key(
    type_schema: &TypeSchema,
    key: &Key,
    resolved: &BTreeMap<Uid, String>,
) -> Result<QueryBuilder> {
    let mut query = QueryBuilder::new();
    for (field, value) in query_filters_from_key(type_schema, key, resolved)? {
        query = query.filter(field, value);
    }
    Ok(query)
}

async fn native_fields_for_type(
    adapter: &NautobotAdapter,
    info: &ObjectTypeInfo,
    type_schema: &TypeSchema,
) -> Result<NativeFields> {
    common::native_fields_for_type(&*adapter.client, &info.endpoint, type_schema).await
}

async fn check_declared_refs(
    adapter: &NautobotAdapter,
    types: &[(TypeName, ObjectTypeInfo, &TypeSchema)],
) -> Result<()> {
    let types: Vec<_> = types
        .iter()
        .map(|(type_name, info, type_schema)| {
            (
                type_name.clone(),
                info.endpoint.clone(),
                type_name.as_str().to_string(),
                *type_schema,
            )
        })
        .collect();
    common::check_declared_refs(&*adapter.client, &types).await
}

fn is_404_error(err: &nautobot::Error) -> bool {
    matches!(err, nautobot::Error::ApiError { status: 404, .. })
}

pub(super) fn is_conflict_error(err: &nautobot::Error) -> bool {
    match err {
        nautobot::Error::ApiError {
            status,
            message,
            body,
        } => common::is_conflict(*status, message, body),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{format_regex, FieldFormat, FieldSchema};
    use serde_json::json;

    #[test]
    fn test_normalize_value_nautobot() {
        let registry = ObjectTypeRegistry::default();
        let mappings = super::super::state::StateMappings::default();
        let schema = Schema {
            types: BTreeMap::new(),
        };

        // test summary object to UUID string normalization
        let summary = json!({
            "id": "6f7f1c2c-2b9a-4f5b-a187-2d757fe48abd",
            "url": "http://localhost/api/extras/statuses/6f7f1c2c-2b9a-4f5b-a187-2d757fe48abd/",
            "display": "Active"
        });
        let normalized = normalize_value(summary, None, &schema, &registry, &mappings);
        assert_eq!(normalized, json!("6f7f1c2c-2b9a-4f5b-a187-2d757fe48abd"));

        // test simple value map normalization
        let choice = json!({
            "value": "active",
            "label": "Active"
        });
        let normalized = normalize_value(choice, None, &schema, &registry, &mappings);
        assert_eq!(normalized, json!("active"));
    }

    #[test]
    fn a_bare_backend_id_in_a_ref_field_reads_back_as_its_uid() {
        // a generic fk's id half (`termination_a_id`) arrives as a bare uuid, not a
        // nested brief; declared as a ref it must resolve like any other ref.
        let registry = ObjectTypeRegistry::default();
        let interface = Uid::from_u128(11);
        let mut mappings = super::super::state::StateMappings::default();
        mappings.by_type.insert(
            "dcim.interface".to_string(),
            BTreeMap::from([(
                "3240a061-1422-4d1c-a78b-f78db1d1cfd8".to_string(),
                interface,
            )]),
        );
        let ref_field = FieldSchema {
            r#type: FieldType::Ref {
                target: "dcim.interface".to_string(),
            },
            required: false,
            nullable: true,
            format: None,
            pattern: None,
            description: None,
        };
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::from([
                ("termination_a_id".to_string(), ref_field.clone()),
                ("termination_b_id".to_string(), ref_field),
            ]),
        };
        let schema = Schema {
            types: BTreeMap::new(),
        };
        let mut attrs = JsonMap::default();
        attrs.insert(
            "termination_a_id".to_string(),
            json!("3240a061-1422-4d1c-a78b-f78db1d1cfd8"),
        );
        // an id state does not know stays as nautobot reported it.
        attrs.insert(
            "termination_b_id".to_string(),
            json!("36592b0f-303f-439a-885b-14772174e720"),
        );

        normalize_attrs(&mut attrs, &type_schema, &schema, &registry, &mappings);
        assert_eq!(
            attrs.get("termination_a_id").unwrap(),
            &json!(interface.to_string())
        );
        assert_eq!(
            attrs.get("termination_b_id").unwrap(),
            &json!("36592b0f-303f-439a-885b-14772174e720")
        );
    }

    #[test]
    fn test_uid_from_key_fields_resolves_ref_key() {
        let registry = ObjectTypeRegistry::default();
        let mappings = super::super::state::StateMappings::default();

        // dcim.device is keyed by `name`; dcim.interface is keyed by both
        // `device` (a ref to dcim.device) and `name`.
        let mut schema = Schema {
            types: BTreeMap::new(),
        };

        let mut device_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        device_schema.key.insert(
            "name".to_string(),
            FieldSchema {
                r#type: FieldType::String,
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        schema
            .types
            .insert("dcim.device".to_string(), device_schema);

        let mut interface_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        interface_schema.key.insert(
            "device".to_string(),
            FieldSchema {
                r#type: FieldType::Ref {
                    target: "dcim.device".to_string(),
                },
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        interface_schema.key.insert(
            "name".to_string(),
            FieldSchema {
                r#type: FieldType::String,
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        schema
            .types
            .insert("dcim.interface".to_string(), interface_schema);

        // expected: the interface's identity (type dcim.interface, key device =
        // router-01's identity, name = eth1), pinned.
        let expected = Some(Uid::parse_str("9bda7c81-ac3b-58b9-b458-e86d5435e968").unwrap());

        // actual: interface uid with the device key as a nested brief
        let actual_map = serde_json::Map::from_iter([
            ("device".to_string(), json!({ "name": "router-01" })),
            ("name".to_string(), json!("eth1")),
        ]);
        let actual = resolve_ref_uid(
            &actual_map,
            Some("dcim.interface"),
            &schema,
            &registry,
            &mappings,
        );

        // the nested device brief got resolved to the device uid
        assert_eq!(actual, expected);

        // eth1 under a different device must not collide with eth1 here
        let other_map = serde_json::Map::from_iter([
            ("device".to_string(), json!({ "name": "router-02" })),
            ("name".to_string(), json!("eth1")),
        ]);
        let other = resolve_ref_uid(
            &other_map,
            Some("dcim.interface"),
            &schema,
            &registry,
            &mappings,
        );
        assert_ne!(actual, other);
    }

    #[test]
    fn test_normalize_attrs_resolves_ref_typed_key_field() {
        // a ref-typed field declared only in `.key` (not `.fields`) must resolve
        // to its target's canonical uid on read, exactly like a ref-typed `.fields`
        // field. this exercises the production `normalize_attrs` hint computation,
        // which `test_uid_from_key_fields_resolves_ref_key` bypasses by passing the
        // hint directly.
        let registry = ObjectTypeRegistry::default();
        let mappings = super::super::state::StateMappings::default();

        // target: dcim.device, keyed by `name`.
        let mut device_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        device_schema.key.insert(
            "name".to_string(),
            FieldSchema {
                r#type: FieldType::String,
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let mut schema = Schema {
            types: BTreeMap::new(),
        };
        schema
            .types
            .insert("dcim.device".to_string(), device_schema);

        // parent object: a ref-typed key field `device` -> dcim.device, not
        // duplicated into `.fields`.
        let mut parent_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        parent_schema.key.insert(
            "device".to_string(),
            FieldSchema {
                r#type: FieldType::Ref {
                    target: "dcim.device".to_string(),
                },
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );

        // unmanaged brief: a resource summary (uuid id + object_type) carrying the
        // target's key, but no recognized url, so the mappings lookup misses and
        // only the key-derivation stage can resolve it.
        let raw_id = "11111111-1111-1111-1111-111111111111";
        let brief = json!({ "id": raw_id, "object_type": "dcim.device", "name": "router-01" });
        let mut attrs = JsonMap::default();
        attrs.insert("device".to_string(), brief.clone());

        normalize_attrs(&mut attrs, &parent_schema, &schema, &registry, &mappings);

        // the target's identity: the uid dcim.device keyed name=router-01 mints, pinned.
        let expected = "7a51777d-8570-58e8-9a41-ba0da285f7b6";
        assert_eq!(attrs.get("device").unwrap(), &json!(expected));
    }

    #[test]
    fn test_build_request_body() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "site".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::Ref {
                    target: "dcim.site".to_string(),
                },
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields,
        };
        let mut attrs = JsonMap::default();
        let site_uid = Uid::from_u128(1);
        attrs.insert("site".to_string(), json!(site_uid.to_string()));

        let mut resolved = BTreeMap::new();
        resolved.insert(site_uid, "site-uuid".to_string());

        let body = build_request_body(&type_schema, &attrs, &resolved, &BTreeSet::new()).unwrap();
        assert_eq!(body.get("site").unwrap(), &json!("site-uuid"));
    }

    #[test]
    fn test_build_request_body_passes_null_ref_through_to_clear_it() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "rack".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::Ref {
                    target: "dcim.rack".to_string(),
                },
                required: false,
                nullable: true,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields,
        };
        let mut attrs = JsonMap::default();
        attrs.insert("rack".to_string(), json!(null));

        let body =
            build_request_body(&type_schema, &attrs, &BTreeMap::new(), &BTreeSet::new()).unwrap();
        assert_eq!(body.get("rack").unwrap(), &json!(null));
    }

    #[test]
    fn test_build_request_body_null_custom_field_clears_via_custom_fields() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "owner".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::Ref {
                    target: "dcim.device".to_string(),
                },
                required: false,
                nullable: true,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields,
        };
        let mut attrs = JsonMap::default();
        attrs.insert("owner".to_string(), json!(null));

        let body = build_request_body(
            &type_schema,
            &attrs,
            &BTreeMap::new(),
            &BTreeSet::from(["owner".to_string()]),
        )
        .unwrap();
        let custom = body
            .get("custom_fields")
            .and_then(Value::as_object)
            .unwrap();
        assert_eq!(custom.get("owner").unwrap(), &json!(null));
        assert!(body.get("owner").is_none());
    }

    #[test]
    fn test_interface_type_round_trips_literally() {
        let registry = ObjectTypeRegistry::default();
        let mappings = super::super::state::StateMappings::default();
        let mut fields = BTreeMap::new();
        fields.insert(
            "type".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::String,
                required: false,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields,
        };
        let schema = Schema {
            types: BTreeMap::new(),
        };
        let mut attrs = JsonMap::default();
        attrs.insert("type".to_string(), json!("1000base-t"));

        // read: a `dcim.interface` `type` stays `type`.
        normalize_attrs(&mut attrs, &type_schema, &schema, &registry, &mappings);
        assert_eq!(attrs.get("type").unwrap(), &json!("1000base-t"));
        assert!(!attrs.contains_key("if_type"));

        // write: it goes back out under its own name, with no `if_type` remap.
        let body =
            build_request_body(&type_schema, &attrs, &BTreeMap::new(), &BTreeSet::new()).unwrap();
        assert_eq!(body.get("type").unwrap(), &json!("1000base-t"));
        assert!(body.get("if_type").is_none());
    }

    #[test]
    fn test_query_from_key() {
        let mut key_fields = BTreeMap::new();
        key_fields.insert(
            "name".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::String,
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        key_fields.insert(
            "site".to_string(),
            FieldSchema {
                r#type: alembic_core::FieldType::Ref {
                    target: "dcim.site".to_string(),
                },
                required: true,
                nullable: false,
                description: None,
                format: None,
                pattern: None,
            },
        );
        let type_schema = TypeSchema {
            key: key_fields,
            fields: BTreeMap::new(),
        };

        let site_uid = Uid::from_u128(1);
        let mut key_map = BTreeMap::new();
        key_map.insert("name".to_string(), json!("leaf01"));
        key_map.insert("site".to_string(), json!(site_uid.to_string()));
        let key = Key::from(key_map);

        let mut resolved = BTreeMap::new();
        resolved.insert(site_uid, "site-uuid".to_string());

        let query = query_from_key(&type_schema, &key, &resolved).unwrap();
        let json = serde_json::to_value(&query).unwrap();
        let pairs = json.as_array().unwrap();
        assert_eq!(pairs.len(), 2);
        assert!(pairs.iter().any(|p| p == &json!(["name", "leaf01"])));
        assert!(pairs.iter().any(|p| p == &json!(["site", "site-uuid"])));
    }

    #[test]
    fn test_normalize_value_complex() {
        let registry = ObjectTypeRegistry::default();
        let mappings = super::super::state::StateMappings::default();
        let schema = Schema {
            types: BTreeMap::new(),
        };

        // test array of summary objects
        let input = json!([
            {"id": "uuid-1", "url": "/api/t/1/", "display": "D1"},
            {"id": "uuid-2", "url": "/api/t/2/", "display": "D2"}
        ]);
        let normalized = normalize_value(input, None, &schema, &registry, &mappings);
        assert_eq!(normalized, json!(["uuid-1", "uuid-2"]));
    }

    #[test]
    fn test_conflict_error_detects_unique_message() {
        let err = nautobot::Error::ApiError {
            status: 400,
            message: "name: This field must be unique.".to_string(),
            body: String::new(),
        };
        assert!(is_conflict_error(&err));
    }

    fn field_schema(r#type: FieldType, pattern: Option<&str>) -> FieldSchema {
        FieldSchema {
            r#type,
            required: false,
            nullable: true,
            description: None,
            format: None,
            pattern: pattern.map(str::to_string),
        }
    }

    #[test]
    fn test_custom_field_payload_types_and_constrains_by_schema() {
        let with_format = |r#type: FieldType, pattern: Option<&str>, format: FieldFormat| {
            let mut schema = field_schema(r#type, pattern);
            schema.format = Some(format);
            schema
        };
        let tiers = || FieldType::Enum {
            values: vec!["core".to_string(), "edge".to_string()],
        };
        let mut cases = vec![
            // a declared pattern rides along on text
            (
                field_schema(FieldType::String, Some("^[A-Z]{3}$")),
                "text",
                Some("^[A-Z]{3}$".to_string()),
            ),
            (field_schema(FieldType::String, None), "text", None),
            // core allows a pattern on `json`; the backend field it maps to would
            // enforce nothing, so the regex stays home.
            (
                field_schema(FieldType::Json, Some("^[A-Z]{3}$")),
                "json",
                None,
            ),
            (
                with_format(FieldType::String, None, FieldFormat::Mac),
                "text",
                Some(format_regex(&FieldFormat::Mac).to_string()),
            ),
            // core checks an `ip_address`-typed value as a plain string, so any
            // regex here would reject values alembic's own validator accepts.
            (field_schema(FieldType::IpAddress, None), "text", None),
            (
                with_format(FieldType::Mac, Some("^[A-Z]{3}$"), FieldFormat::Mac),
                "text",
                Some("^[A-Z]{3}$".to_string()),
            ),
            // an enum maps to `select`, which the text gate excludes; a `format:`
            // on one goes the same way a `pattern:` does.
            (
                with_format(
                    FieldType::Enum {
                        values: vec!["a".to_string(), "b".to_string()],
                    },
                    None,
                    FieldFormat::Slug,
                ),
                "select",
                None,
            ),
            // nautobot's CustomFieldTypeChoices spells these `select` / `multi-select`.
            (field_schema(tiers(), None), "select", None),
            (
                field_schema(
                    FieldType::List {
                        item: Box::new(FieldType::Enum {
                            values: vec!["core".to_string()],
                        }),
                    },
                    None,
                ),
                "multi-select",
                None,
            ),
            // only a list *of enum* is a multi-select; every other list stays json.
            (
                field_schema(
                    FieldType::List {
                        item: Box::new(FieldType::String),
                    },
                    None,
                ),
                "json",
                None,
            ),
            // core allows a pattern alongside enum values; a select constrains by
            // its choices, and nautobot enforces validation_regex on text only.
            (field_schema(tiers(), Some("^[a-z]+$")), "select", None),
            // nautobot's CustomFieldTypeChoices has no `decimal`, and its `text`
            // reads back as a json string, which the ir's float check rejects.
            (field_schema(FieldType::Float, None), "json", None),
        ];
        // nautobot flattens every one of these to `text`, so the regex is the
        // only place the declared semantic survives.
        for (r#type, format) in [
            (FieldType::Mac, FieldFormat::Mac),
            (FieldType::Uuid, FieldFormat::Uuid),
            (FieldType::Cidr, FieldFormat::Cidr),
            (FieldType::Prefix, FieldFormat::Prefix),
            (FieldType::Slug, FieldFormat::Slug),
        ] {
            cases.push((
                field_schema(r#type, None),
                "text",
                Some(format_regex(&format).to_string()),
            ));
        }
        for (schema, nautobot_type, regex) in cases {
            let payload = custom_field_payload("dcim.device", "f", &schema);
            assert_eq!(
                payload.get("type").unwrap(),
                &json!(nautobot_type),
                "{schema:?}"
            );
            assert_eq!(
                payload.get("validation_regex"),
                regex.map(Value::from).as_ref(),
                "{schema:?}"
            );
        }
    }

    // the create's race fallback posts no choices: the plan that converges them
    // ran before this field existed, so posting here would duplicate whoever won
    // the race rather than converge anything.
    #[tokio::test]
    async fn test_existing_custom_field_posts_no_choices() {
        use httpmock::Method::{GET, POST};
        use httpmock::MockServer;

        let server = MockServer::start();
        let _create = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-fields/");
            then.status(400)
                .json_body(json!({ "key": ["already exists"] }));
        });
        let _list = server.mock(|when, then| {
            when.method(GET).path("/api/extras/custom-fields/");
            then.status(200).json_body(json!({
                "count": 1,
                "next": null,
                "previous": null,
                "results": [{
                    "id": "44444444-4444-4444-4444-444444444444",
                    "key": "tier",
                    "label": "tier",
                    "content_types": ["dcim.site"],
                    "type": {},
                }],
            }));
        });
        let choices = server.mock(|when, then| {
            when.method(POST).path("/api/extras/custom-field-choices/");
            then.status(201).json_body(json!({ "value": "core" }));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let created = adapter
            .create_custom_field(
                &TypeName::new("dcim.site"),
                "tier",
                &field_schema(
                    FieldType::Enum {
                        values: vec!["core".to_string(), "edge".to_string()],
                    },
                    None,
                ),
            )
            .await
            .unwrap();

        assert!(!created);
        choices.assert_calls(0);
    }

    // an endpoint with no objects yet still names its fields: nautobot's
    // OPTIONS metadata lists what a create accepts, so a native field such as a
    // location type's `content_types` is never provisioned as a custom field.
    #[tokio::test]
    async fn test_native_fields_come_from_options_on_an_empty_endpoint() {
        use httpmock::Method::{GET, OPTIONS};
        use httpmock::MockServer;

        let server = MockServer::start();
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/location-types/");
            then.status(200).json_body(json!({
                "count": 0, "next": null, "previous": null, "results": [],
            }));
        });
        server.mock(|when, then| {
            when.method(OPTIONS).path("/api/dcim/location-types/");
            then.status(200).json_body(json!({
                "name": "Location Type List",
                "actions": { "POST": {
                    "name": {}, "content_types": {}, "nestable": {}, "parent": {},
                } },
            }));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let info = super::super::registry::ObjectTypeInfo {
            type_name: TypeName::new("dcim.locationtype"),
            endpoint: "dcim/location-types/".to_string(),
        };
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        let native = native_fields_for_type(&adapter, &info, &type_schema)
            .await
            .unwrap()
            .names;
        assert!(native.contains("content_types"), "{native:?}");
        assert!(native.contains("nestable"), "{native:?}");
    }

    // without OPTIONS metadata (an older server, a proxy that refuses the
    // method), a sample object's fields are still read.
    #[tokio::test]
    async fn test_native_fields_fall_back_to_a_sample_object() {
        use httpmock::Method::GET;
        use httpmock::MockServer;

        let server = MockServer::start();
        server.mock(|when, then| {
            when.method(GET).path("/api/dcim/location-types/");
            then.status(200).json_body(json!({
                "count": 1, "next": null, "previous": null,
                "results": [{ "id": "1", "name": "Site", "content_types": [] }],
            }));
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let info = super::super::registry::ObjectTypeInfo {
            type_name: TypeName::new("dcim.locationtype"),
            endpoint: "dcim/location-types/".to_string(),
        };
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::new(),
        };
        let native = native_fields_for_type(&adapter, &info, &type_schema)
            .await
            .unwrap()
            .names;
        assert!(native.contains("content_types"), "{native:?}");
    }

    // `dcim.platform` keyed on `name`, declaring a plain `status` it has no
    // column for, with no platform to sample.
    fn platform_declaring_status(
        server: &httpmock::MockServer,
    ) -> (super::super::registry::ObjectTypeInfo, TypeSchema) {
        server.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/api/dcim/platforms/");
            then.status(200).json_body(json!({
                "count": 0, "next": null, "previous": null, "results": [],
            }));
        });
        let info = super::super::registry::ObjectTypeInfo {
            type_name: TypeName::new("dcim.platform"),
            endpoint: "dcim/platforms/".to_string(),
        };
        let string = FieldSchema {
            r#type: FieldType::String,
            ..ref_field(TypeName::new("dcim.platform"))
        };
        let type_schema = TypeSchema {
            key: BTreeMap::from([("name".to_string(), string.clone())]),
            fields: BTreeMap::from([
                ("name".to_string(), string.clone()),
                ("status".to_string(), string),
            ]),
        };
        (info, type_schema)
    }

    // OPTIONS names the type's columns, so a `status` it does not list is not
    // nautobot's: it is provisioned as a custom field rather than dropped.
    #[tokio::test]
    async fn test_native_fields_do_not_assume_a_status_column() {
        let server = httpmock::MockServer::start();
        let (info, type_schema) = platform_declaring_status(&server);
        mock_options(&server, "/api/dcim/platforms/", &["name", "manufacturer"]);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();

        let native = native_fields_for_type(&adapter, &info, &type_schema)
            .await
            .unwrap();
        assert!(native.known);
        assert!(!native.names.contains("status"), "{:?}", native.names);
    }

    // with neither OPTIONS metadata nor an object to sample, only the key is
    // known to be native, and the result says the rest is unknown.
    #[tokio::test]
    async fn test_native_fields_are_unknown_without_options_or_a_sample() {
        let server = httpmock::MockServer::start();
        let (info, type_schema) = platform_declaring_status(&server);
        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();

        let native = native_fields_for_type(&adapter, &info, &type_schema)
            .await
            .unwrap();
        assert!(!native.known);
        assert_eq!(native.names, BTreeSet::from(["name".to_string()]));
    }

    // a minimal field, like mod.rs `field()` but scoped to these tests.
    fn ref_field(target: TypeName) -> FieldSchema {
        FieldSchema {
            r#type: FieldType::Ref {
                target: target.to_string(),
            },
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        }
    }

    // a type declaring one ref, `field`, at `endpoint`.
    fn ref_declaring(
        type_name: &str,
        endpoint: &str,
        field: &str,
    ) -> (super::super::registry::ObjectTypeInfo, TypeSchema) {
        let info = super::super::registry::ObjectTypeInfo {
            type_name: TypeName::new(type_name),
            endpoint: endpoint.to_string(),
        };
        let type_schema = TypeSchema {
            key: BTreeMap::new(),
            fields: BTreeMap::from([(field.to_string(), ref_field(TypeName::new(type_name)))]),
        };
        (info, type_schema)
    }

    // the custom-fields list, each `(key, content type)` one field.
    fn mock_custom_fields<'a>(
        server: &'a httpmock::MockServer,
        fields: &[(&str, &str)],
    ) -> httpmock::Mock<'a> {
        let results: Vec<Value> = fields
            .iter()
            .enumerate()
            .map(|(i, (key, content_type))| {
                json!({
                    "id": format!("44444444-4444-4444-4444-44444444444{i}"),
                    "key": key,
                    "label": key,
                    "content_types": [content_type],
                    "type": { "value": "text" },
                })
            })
            .collect();
        server.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/api/extras/custom-fields/");
            then.status(200).json_body(json!({
                "count": results.len(), "next": null, "previous": null, "results": results,
            }));
        })
    }

    // an endpoint whose create accepts `fields`.
    fn mock_options(server: &httpmock::MockServer, path: &str, fields: &[&str]) {
        let post: Map<String, Value> = fields
            .iter()
            .map(|field| ((*field).to_string(), json!({})))
            .collect();
        server.mock(|when, then| {
            when.method(httpmock::Method::OPTIONS).path(path);
            then.status(200)
                .json_body(json!({ "actions": { "POST": post } }));
        });
    }

    // a declared ref the type's OPTIONS metadata lists is accepted, without
    // reading the custom fields.
    #[tokio::test]
    async fn check_declared_refs_passes_a_ref_the_endpoint_accepts() {
        let server = httpmock::MockServer::start();
        let custom_fields = mock_custom_fields(&server, &[]);
        mock_options(&server, "/api/dcim/location-types/", &["name", "parent"]);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        check_declared_refs(
            &adapter,
            &[(TypeName::new("dcim.locationtype"), info, &type_schema)],
        )
        .await
        .unwrap();
        custom_fields.assert_calls(0);
    }

    // a declared ref the endpoint does not accept and that no custom field holds is
    // refused with its name: it would be dropped on write and diff forever.
    #[tokio::test]
    async fn check_declared_refs_refuses_a_ref_the_endpoint_does_not_have() {
        let server = httpmock::MockServer::start();
        mock_custom_fields(&server, &[]);
        mock_options(&server, "/api/dcim/location-types/", &["name"]);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        let err = check_declared_refs(
            &adapter,
            &[(TypeName::new("dcim.locationtype"), info, &type_schema)],
        )
        .await
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("has no field parent"), "{message}");
    }

    // a ref the endpoint does not accept but a custom field on the type holds is
    // written there, so it passes.
    #[tokio::test]
    async fn check_declared_refs_passes_a_ref_a_custom_field_holds() {
        let server = httpmock::MockServer::start();
        mock_custom_fields(&server, &[("parent", "dcim.locationtype")]);
        mock_options(&server, "/api/dcim/location-types/", &["name"]);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        check_declared_refs(
            &adapter,
            &[(TypeName::new("dcim.locationtype"), info, &type_schema)],
        )
        .await
        .unwrap();
    }

    // a custom field of that name on another type does not hold the ref.
    #[tokio::test]
    async fn check_declared_refs_refuses_a_ref_another_types_custom_field_holds() {
        let server = httpmock::MockServer::start();
        mock_custom_fields(&server, &[("parent", "dcim.location")]);
        mock_options(&server, "/api/dcim/location-types/", &["name"]);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        let err = check_declared_refs(
            &adapter,
            &[(TypeName::new("dcim.locationtype"), info, &type_schema)],
        )
        .await
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("has no field parent"),
            "{err:#}"
        );
    }

    // a server refusing OPTIONS leaves the fields unknown, so nothing is judged.
    #[tokio::test]
    async fn check_declared_refs_judges_nothing_without_options() {
        let server = httpmock::MockServer::start();
        let custom_fields = mock_custom_fields(&server, &[]);
        server.mock(|when, then| {
            when.method(httpmock::Method::OPTIONS)
                .path("/api/dcim/location-types/");
            then.status(405);
        });

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        check_declared_refs(
            &adapter,
            &[(TypeName::new("dcim.locationtype"), info, &type_schema)],
        )
        .await
        .unwrap();
        custom_fields.assert_calls(0);
    }

    // however many types need them, the custom fields are listed once.
    #[tokio::test]
    async fn check_declared_refs_lists_custom_fields_once() {
        let server = httpmock::MockServer::start();
        let custom_fields = mock_custom_fields(
            &server,
            &[("parent", "dcim.locationtype"), ("owner", "dcim.location")],
        );
        mock_options(&server, "/api/dcim/location-types/", &["name"]);
        mock_options(&server, "/api/dcim/locations/", &["name"]);

        let adapter = NautobotAdapter::new(&server.base_url(), "token").unwrap();
        let (type_info, type_schema) =
            ref_declaring("dcim.locationtype", "dcim/location-types/", "parent");
        let (location_info, location_schema) =
            ref_declaring("dcim.location", "dcim/locations/", "owner");
        check_declared_refs(
            &adapter,
            &[
                (TypeName::new("dcim.locationtype"), type_info, &type_schema),
                (
                    TypeName::new("dcim.location"),
                    location_info,
                    &location_schema,
                ),
            ],
        )
        .await
        .unwrap();
        custom_fields.assert_calls(1);
    }

    #[test]
    fn test_missing_choices_weights_by_declared_position() {
        let declared = ["core", "agg", "edge"].map(str::to_string);

        // nothing offered yet is the create: the whole list, in order.
        assert_eq!(
            missing_choices(&declared, None),
            vec![
                ("core".to_string(), 100),
                ("agg".to_string(), 200),
                ("edge".to_string(), 300),
            ],
        );

        // one already offered is left alone, and the rest keep the weight their
        // declared position implies rather than being renumbered around it.
        let current = BTreeSet::from(["core".to_string(), "edge".to_string()]);
        assert_eq!(
            missing_choices(&declared, Some(&current)),
            vec![("agg".to_string(), 200)],
        );

        assert!(
            missing_choices(&declared, Some(&BTreeSet::from_iter(declared.clone()))).is_empty()
        );
    }

    // the create needs no gate of its own: the field types that declare choices
    // are exactly the ones it writes as a select.
    #[test]
    fn test_a_declaration_carrying_choices_creates_a_field_that_takes_them() {
        let values = vec!["core".to_string(), "edge".to_string()];
        let enum_type = FieldType::Enum {
            values: values.clone(),
        };
        for r#type in [
            enum_type.clone(),
            FieldType::List {
                item: Box::new(enum_type),
            },
        ] {
            let schema = field_schema(r#type, None);
            assert!(!declared_choices(&schema).is_empty());
            assert!(takes_choices(Some(&nautobot_custom_field_type(&schema))));
        }
        assert!(!takes_choices(Some(&nautobot_custom_field_type(
            &field_schema(FieldType::String, None)
        ))));
    }
}
