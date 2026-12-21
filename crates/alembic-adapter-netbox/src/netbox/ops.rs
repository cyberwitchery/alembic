use super::client::{
    is_404_anyhow, parse_choice_set, ChoiceSet, CustomFieldDef, CustomObjectField, CustomObjectType,
};
use super::mapping::{
    build_tag_inputs, custom_field_type_for_schema, custom_field_update_payload,
    describe_custom_field_update, merge_shared_field_properties, slugify, supports_feature,
    tags_from_value, validation_regex_for_schema, ExistingCustomField,
};
use super::registry::ObjectTypeRegistry;
use super::state::resolved_from_state;
use super::NetBoxAdapter;
use alembic_adapter_sdk::apply_retry::{is_missing_ref_error, RetryApplyDriver};
use alembic_adapter_sdk::{
    AdapterApplyError, AppliedOp, ApplyReport, BackendId, Op, ProvisionReport,
};
use alembic_core::{
    FieldSchema, FieldType, JsonMap, Key, Observed, Ref, Schema, Type, TypeName, TypeSchema,
};
use alembic_engine::{
    apply_journaled, collect_tag_names, describe_missing_refs, query_filters_from_key,
    resolve_value, Adapter, ApplyDriver, Emitter, Observation, Observer, ResolvedIds,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use netbox::{BulkDelete, QueryBuilder, Resource};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

const CUSTOM_OBJECT_FEATURE: &str = "custom-object";
const CUSTOM_OBJECT_APP_LABEL: &str = "netbox_custom_objects";
const ALEMBIC_CUSTOM_OBJECT_PREFIX: &str = "alembic custom object for ";
/// creates, updates or deletes of one type sent in one bulk request.
const BULK_WRITE_SIZE: usize = 100;

#[async_trait]
impl Observer for NetBoxAdapter {
    async fn read(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
    ) -> Result<Observation> {
        self.read_listing(schema, types, state_store, false).await
    }

    async fn read_bound(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
    ) -> Result<Observation> {
        self.read_listing(schema, types, state_store, true).await
    }
}

/// the netbox ids bound in state for one type. an empty vec means the type has
/// no bindings and can be skipped. `None` means at least one binding is not a
/// netbox integer pk, so the caller must fall back to the full listing.
fn bound_int_ids(
    state_store: &alembic_engine::StateStore,
    type_name: &TypeName,
) -> Option<Vec<u64>> {
    let Some(bound) = state_store.backend_ids().get(type_name) else {
        return Some(Vec::new());
    };
    bound
        .keys()
        .map(|id| match id {
            BackendId::Int(id) => Some(*id),
            BackendId::String(_) => None,
        })
        .collect()
}

impl NetBoxAdapter {
    /// fail on a declared ref the type has neither as a field nor as a custom
    /// field: netbox ignores unknown keys on write, so it would be dropped and
    /// diff forever. without OPTIONS metadata the fields are unknown and nothing
    /// is judged. plain fields are not checked here, since a missing one is
    /// provisioned as a custom field.
    async fn check_declared_refs(
        &self,
        type_name: &TypeName,
        info: &super::registry::ObjectTypeInfo,
        type_schema: &TypeSchema,
        registry: &ObjectTypeRegistry,
        custom_fields: &mut Option<BTreeMap<String, BTreeSet<String>>>,
    ) -> Result<()> {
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
            return Ok(());
        }
        let Some(fields) = self.client.endpoint_fields(&info.endpoint).await else {
            return Ok(());
        };
        let unknown: Vec<&String> = declared_refs
            .into_iter()
            .filter(|name| !fields.contains(*name))
            .collect();
        if unknown.is_empty() {
            return Ok(());
        }
        if custom_fields.is_none() {
            *custom_fields = Some(self.client.fetch_custom_fields().await?);
        }
        let content_type = content_type_of(registry, type_name.as_str());
        let custom = custom_fields
            .as_ref()
            .and_then(|by_type| by_type.get(&content_type));
        let missing: Vec<&str> = unknown
            .into_iter()
            .filter(|name| !custom.is_some_and(|custom| custom.contains(*name)))
            .map(String::as_str)
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        Err(anyhow!(
            "{type_name} has no field {}: netbox would drop it on write. its fields are {}",
            missing.join(", "),
            fields
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ))
    }

    /// list one type by primary key, in chunks, so a long id set cannot outgrow
    /// the query string. each chunk still pages through `list_all`.
    ///
    /// netbox reads a repeated `id` as an or. it is not `id__in`: netbox 4.x
    /// drops a filter it does not recognize rather than refusing it, so
    /// `id__in` reads as no filter at all and quietly returns the whole table.
    async fn list_by_ids(&self, endpoint: &str, ids: &[u64]) -> Result<Vec<Value>> {
        const CHUNK: usize = 100;
        let mut objects = Vec::new();
        for chunk in ids.chunks(CHUNK) {
            objects.extend(self.client.list_all(endpoint, Some(chunk)).await?);
        }
        Ok(objects)
    }

    async fn read_listing(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state_store: &alembic_engine::StateStore,
        bound_only: bool,
    ) -> Result<Observation> {
        let registry: ObjectTypeRegistry = build_registry_for_schema(self, schema).await?;

        let requested: BTreeSet<TypeName> = if types.is_empty() {
            // empty means every schema-declared type; skip backend types the schema omits.
            registry
                .type_names()
                .into_iter()
                .filter(|tn| schema.types.contains_key(tn.as_str()))
                .collect()
        } else {
            types.iter().cloned().collect()
        };

        let mut observed = Vec::new();
        let mut custom_fields = None;
        for type_name in requested {
            let info = registry
                .info_for(&type_name)
                .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            let type_schema = schema
                .types
                .get(type_name.as_str())
                .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
            if !info.features.contains(CUSTOM_OBJECT_FEATURE) {
                self.check_declared_refs(
                    &type_name,
                    &info,
                    type_schema,
                    &registry,
                    &mut custom_fields,
                )
                .await?;
            }
            // An unbound type cannot affect this run, so skip its listing.
            let bound = bound_only
                .then(|| bound_int_ids(state_store, &type_name))
                .flatten();
            if bound.as_ref().is_some_and(|ids| ids.is_empty()) {
                continue;
            }
            let listing = match &bound {
                Some(ids) => self.list_by_ids(&info.endpoint, ids).await,
                None => self.client.list_all(&info.endpoint, None).await,
            };
            let objects = match listing {
                Ok(objects) => objects,
                Err(err)
                    if is_404_anyhow(&err) && info.features.contains(CUSTOM_OBJECT_FEATURE) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            };
            let ty = Type::of(type_name.as_str(), type_schema);
            for object in objects {
                let (backend_id, mut raw) = extract_attrs(object)?;
                // generic FKs first: they carry a content type the schema's
                // field type does not, so they are not read by it.
                let generic = take_generic_fks(&mut raw, &type_name, schema, &registry);
                for value in raw.values_mut() {
                    flatten_choices(value);
                }
                let mut object = Observed::read_with(
                    &ty,
                    type_schema,
                    Some(BackendId::Int(backend_id)),
                    &raw,
                    &|target, raw| read_ref(target, raw, &registry),
                );
                object.fields.extend(generic);
                observed.push(object);
            }
        }

        Observation::from_objects(observed)
    }
}

#[async_trait]
impl Emitter for NetBoxAdapter {
    async fn write(
        &self,
        schema: &Schema,
        ops: &[Op],
        state: &alembic_engine::StateStore,
    ) -> Result<ApplyReport> {
        let registry: ObjectTypeRegistry = build_registry_for_schema(self, schema).await?;
        let custom_fields_by_type = self.client.fetch_custom_fields().await?;
        let mut resolved = resolved_from_state(state);

        for op in ops {
            if let Op::Create { uid, type_name, .. } = op {
                resolved.remove(type_name.as_str(), uid);
            }
        }

        let mut created_tags = Vec::new();
        let tag_names = collect_tag_names(ops, |tn| registry.info_for(tn).map(|i| i.features))?;
        if !tag_names.is_empty() {
            let mut existing = self.client.fetch_tags().await?;
            let missing: Vec<String> = tag_names.difference(&existing).cloned().collect();
            if !missing.is_empty() {
                created_tags = self.create_tags(&missing).await?;
                for tag in missing {
                    existing.insert(tag);
                }
            }
        }

        struct Driver<'a> {
            adapter: &'a NetBoxAdapter,
            resolved: &'a mut ResolvedIds<u64>,
            registry: &'a ObjectTypeRegistry,
            schema: &'a Schema,
            custom_fields_by_type: &'a BTreeMap<String, BTreeSet<String>>,
        }

        #[async_trait]
        impl RetryApplyDriver for Driver<'_> {
            type Error = anyhow::Error;

            async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                match op {
                    Op::Create { .. } => self
                        .adapter
                        .apply_create(
                            op,
                            self.resolved,
                            self.registry,
                            self.schema,
                            self.custom_fields_by_type,
                        )
                        .await
                        .map(|(backend_id, adopted)| AppliedOp {
                            uid: op.uid(),
                            type_name: op.type_name().clone(),
                            backend_id: Some(BackendId::Int(backend_id)),
                            adopted,
                        }),
                    Op::Update { .. } => self
                        .adapter
                        .apply_update(
                            op,
                            self.resolved,
                            self.registry,
                            self.schema,
                            self.custom_fields_by_type,
                        )
                        .await
                        .map(|backend_id| AppliedOp {
                            uid: op.uid(),
                            type_name: op.type_name().clone(),
                            backend_id: Some(BackendId::Int(backend_id)),
                            adopted: false,
                        }),
                    Op::Delete { .. } => unreachable!("delete ops filtered before retry"),
                }
            }

            fn is_retryable(&self, err: &anyhow::Error) -> bool {
                is_missing_ref_error(err.as_ref())
            }

            fn batch_size(&self) -> usize {
                BULK_WRITE_SIZE
            }

            async fn apply_non_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
                let ids = match ops.first() {
                    Some(Op::Create { .. }) => {
                        self.adapter
                            .apply_create_batch(
                                ops,
                                self.resolved,
                                self.registry,
                                self.schema,
                                self.custom_fields_by_type,
                            )
                            .await?
                    }
                    Some(Op::Update { .. }) => {
                        self.adapter
                            .apply_update_batch(
                                ops,
                                self.resolved,
                                self.registry,
                                self.schema,
                                self.custom_fields_by_type,
                            )
                            .await?
                    }
                    _ => return Err(anyhow!("a batch holds creates or updates")),
                };
                Ok(ops
                    .iter()
                    .zip(ids)
                    .map(|(op, id)| AppliedOp {
                        uid: op.uid(),
                        type_name: op.type_name().clone(),
                        backend_id: Some(BackendId::Int(id)),
                        adopted: false,
                    })
                    .collect())
            }
        }

        #[async_trait]
        impl ApplyDriver for Driver<'_> {
            fn record_applied(&mut self, applied: &[AppliedOp]) {
                for op in applied {
                    if let Some(BackendId::Int(id)) = &op.backend_id {
                        self.resolved.insert(op.type_name.as_str(), op.uid, *id);
                    }
                }
            }

            fn missing_refs(&self, pending: &[Op]) -> String {
                describe_missing_refs(pending, self.resolved)
            }

            async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                self.adapter
                    .apply_delete(op, self.registry, self.resolved)
                    .await?;
                Ok(deleted(op))
            }

            fn delete_batch_size(&self) -> usize {
                BULK_WRITE_SIZE
            }

            // netbox applies a bulk delete all or nothing
            async fn apply_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
                self.adapter
                    .delete_batch(ops, self.registry, self.resolved)
                    .await?;
                Ok(ops.iter().map(deleted).collect())
            }
        }

        let mut driver = Driver {
            adapter: self,
            resolved: &mut resolved,
            registry: &registry,
            schema,
            custom_fields_by_type: &custom_fields_by_type,
        };
        let mut report = apply_journaled(state, "netbox", ops, &mut driver).await?;
        report.provision.created_tags = created_tags;
        Ok(report)
    }

    async fn ensure_schema(&self, schema: &Schema) -> Result<ProvisionReport> {
        let mut registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let custom_fields_by_type = self.client.fetch_custom_field_defs().await?;
        let custom_object_types = self.client.fetch_custom_object_types().await?;
        let custom_object_fields = self.client.fetch_custom_object_type_fields().await?;

        let plan = self
            .plan_schema(
                &registry,
                &custom_fields_by_type,
                custom_object_types,
                custom_object_fields,
                schema,
            )
            .await?;

        let mut created_fields = Vec::new();
        let mut updated_fields = Vec::new();
        let mut created_object_types = Vec::new();
        let mut created_object_fields = Vec::new();
        let mut updated_object_fields = Vec::new();
        let mut deleted_object_types = Vec::new();
        let mut deleted_object_fields = Vec::new();

        // choice sets first, so a select created below can reference its set's id.
        let mut choice_set_ids = BTreeMap::new();
        for set in &plan.choice_sets {
            let id = self.ensure_choice_set(set).await?;
            choice_set_ids.insert(set.name.as_str(), id);
        }

        // native custom fields on existing object types.
        for field in &plan.native_fields {
            let content_type = content_type_of(&registry, field.type_name.as_str());
            let choice_set = field
                .choice_set
                .as_deref()
                .and_then(|name| choice_set_ids.get(name).copied());
            if self
                .create_custom_field(
                    &field.type_name,
                    &content_type,
                    field.field_name,
                    field.field_schema,
                    choice_set,
                )
                .await?
            {
                created_fields.push(format!("{}.{}", field.type_name, field.field_name));
            }
        }

        // existing custom fields: converge only the properties the schema declares;
        // their missing choices went out with the choice sets above.
        // untyped: the patch response is not read, so it need not deserialize
        // into the vendor's custom field model.
        let custom_fields: Resource<Value> = self.client.resource("extras/custom-fields/");
        for update in &plan.updated_fields {
            if let Some(patch) = &update.patch {
                custom_fields.patch(api_id(update.field_id)?, patch).await?;
            }
            updated_fields.extend(update.declarations.iter().cloned());
        }

        // resolve or create every custom object type first, registering each so a
        // field payload can reference a sibling custom type by its resolved
        // identity.
        let mut type_ids = Vec::with_capacity(plan.object_types.len());
        for object_type in &plan.object_types {
            let type_id = match &object_type.existing {
                Some(existing) => {
                    let (app_label, model) =
                        custom_object_type_parts(existing).unwrap_or_else(|| {
                            (
                                CUSTOM_OBJECT_APP_LABEL.to_string(),
                                object_type.custom_name.clone(),
                            )
                        });
                    registry.insert_custom_object_type(
                        object_type.type_name.clone(),
                        custom_object_endpoint(&object_type.custom_name),
                        custom_object_features(),
                        app_label,
                        model,
                    );
                    existing.id
                }
                None => {
                    self.create_custom_object_type(
                        &mut registry,
                        &object_type.type_name,
                        &object_type.custom_name,
                        &mut created_object_types,
                    )
                    .await?
                }
            };
            type_ids.push(type_id);
        }

        // create the planned fields for each custom object type. ensure reports
        // only real creates: a create that turns out to already exist (returns
        // false / refetches) is not reported, though the plan lists it and preview
        // renders it -- the deliberate TOCTOU divergence.
        for (object_type, &type_id) in plan.object_types.iter().zip(&type_ids) {
            let mut existing_fields = object_type.existing_field_ids.clone();
            let mut provisioner = CustomObjectFieldProvisioner {
                adapter: self,
                registry: &registry,
                custom_object_type_id: type_id,
                existing_fields: &mut existing_fields,
                created_object_fields: &mut created_object_fields,
                type_name: &object_type.type_name,
            };
            for field in &object_type.fields {
                provisioner
                    .ensure(field.field_name, field.field_schema, field.is_key)
                    .await?;
            }
        }

        // existing custom object fields: the same convergence as the native ones,
        // patched by field id.
        let object_fields: Resource<Value> = self
            .client
            .resource("plugins/custom-objects/custom-object-type-fields/");
        for update in &plan.updated_object_fields {
            if let Some(patch) = &update.patch {
                object_fields.patch(api_id(update.field_id)?, patch).await?;
            }
            updated_object_fields.extend(update.declarations.iter().cloned());
        }

        // deletes: alembic-owned custom object fields, then types, the schema no
        // longer declares. the plan carries their backend ids; a 404 on delete
        // is tolerated.
        if !plan.deleted_object_fields.is_empty() || !plan.deleted_object_types.is_empty() {
            let resource_fields: Resource<Value> = self
                .client
                .resource("plugins/custom-objects/custom-object-type-fields/");
            let resource_types: Resource<Value> = self
                .client
                .resource("plugins/custom-objects/custom-object-types/");
            for delete in &plan.deleted_object_fields {
                match resource_fields.delete(api_id(delete.field_id)?).await {
                    Ok(_) => {}
                    Err(err) if is_404_error(&err) => {
                        tracing::warn!(
                            type_name = %delete.type_name,
                            field = %delete.field_name,
                            "custom object field already deleted"
                        );
                    }
                    Err(err) => return Err(err.into()),
                }
                deleted_object_fields.push(format!("{}.{}", delete.type_name, delete.field_name));
            }
            for delete in &plan.deleted_object_types {
                match resource_types.delete(api_id(delete.type_id)?).await {
                    Ok(_) => {}
                    Err(err) if is_404_error(&err) => {
                        tracing::warn!(
                            type_name = %delete.type_name,
                            "custom object type already deleted"
                        );
                    }
                    Err(err) => return Err(err.into()),
                }
                deleted_object_types.push(delete.type_name.clone());
            }
        }

        Ok(ProvisionReport {
            created_fields,
            updated_fields,
            // tags are derived from the plan's ops, so only `write` creates them.
            created_tags: Vec::new(),
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types: Vec::new(),
            deprecated_object_fields: Vec::new(),
            deleted_object_types,
            deleted_object_fields,
        })
    }

    /// read-only counterpart to `ensure_schema`: renders the shared
    /// `ProvisionPlan` (see its doc) without writing.
    async fn preview_schema(&self, schema: &Schema) -> Result<Option<ProvisionReport>> {
        let registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let custom_fields_by_type = self.client.fetch_custom_field_defs().await?;
        let custom_object_types = self.client.fetch_custom_object_types().await?;
        let custom_object_fields = self.client.fetch_custom_object_type_fields().await?;

        let plan = self
            .plan_schema(
                &registry,
                &custom_fields_by_type,
                custom_object_types,
                custom_object_fields,
                schema,
            )
            .await?;

        let mut created_fields = Vec::new();
        for field in &plan.native_fields {
            created_fields.push(format!("{}.{}", field.type_name, field.field_name));
        }
        let updated_fields = plan
            .updated_fields
            .iter()
            .flat_map(|update| update.declarations.iter().cloned())
            .collect();

        let mut created_object_types = Vec::new();
        let mut created_object_fields = Vec::new();
        for object_type in &plan.object_types {
            if object_type.existing.is_none() {
                created_object_types.push(object_type.type_name.to_string());
            }
            for field in &object_type.fields {
                created_object_fields
                    .push(format!("{}.{}", object_type.type_name, field.field_name));
            }
        }

        let updated_object_fields = plan
            .updated_object_fields
            .iter()
            .flat_map(|update| update.declarations.iter().cloned())
            .collect();
        let deleted_object_fields = plan
            .deleted_object_fields
            .iter()
            .map(|delete| format!("{}.{}", delete.type_name, delete.field_name))
            .collect();
        let deleted_object_types = plan
            .deleted_object_types
            .iter()
            .map(|delete| delete.type_name.clone())
            .collect();

        Ok(Some(ProvisionReport {
            created_fields,
            updated_fields,
            created_tags: Vec::new(),
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types: Vec::new(),
            deprecated_object_fields: Vec::new(),
            deleted_object_types,
            deleted_object_fields,
        }))
    }
}

impl Adapter for NetBoxAdapter {}

/// takes every generic foreign key of `type_name` out of `raw` and answers
/// each as the ref it is. both wire forms expose a content type and a backend
/// id: a nested `{ object_type, object_id }` (single or array) or a split
/// `<field>_type` / `<field>_id` pair. a reference to a type the schema does
/// not declare is dropped: nothing alembic reads could be its target.
fn take_generic_fks(
    raw: &mut JsonMap,
    type_name: &TypeName,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
) -> Vec<(String, alembic_core::Value<BackendId>)> {
    let content_type = content_type_of(registry, type_name.as_str());
    let mut taken = Vec::new();
    for (_, field, encoding) in netbox::GENERIC_FK_FIELDS
        .iter()
        .filter(|(model, _, _)| *model == content_type)
    {
        let field = (*field).to_string();
        match encoding {
            netbox::GenericFkEncoding::Split => {
                let kind = raw.remove(&format!("{field}_type"));
                let id = raw.remove(&format!("{field}_id"));
                raw.remove(&field);
                if let (Some(Value::String(kind)), Some(id)) = (kind, id) {
                    if let Some(reference) = generic_ref(&kind, &id, schema, registry) {
                        taken.push((field, alembic_core::Value::Ref(reference)));
                    }
                }
            }
            netbox::GenericFkEncoding::Nested => {
                if let Some(value) = raw.remove(&field) {
                    if let Some(reference) = nested_generic_ref(&value, schema, registry) {
                        taken.push((field, alembic_core::Value::Ref(reference)));
                    }
                }
            }
            netbox::GenericFkEncoding::NestedList => {
                if let Some(Value::Array(items)) = raw.remove(&field) {
                    let refs = items
                        .iter()
                        .filter_map(|item| nested_generic_ref(item, schema, registry))
                        .map(alembic_core::Value::Ref)
                        .collect();
                    taken.push((field, alembic_core::Value::List(refs)));
                }
            }
        }
    }
    taken
}

/// the ref a `(content_type, backend_id)` pair names, when the schema declares
/// its type.
fn generic_ref(
    content_type: &str,
    id: &Value,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
) -> Option<Ref<BackendId>> {
    let id = as_u64(id)?;
    let type_name = registry
        .info_for(&TypeName::new(content_type))
        .map(|info| info.type_name.as_str().to_string())
        .unwrap_or_else(|| content_type.to_string());
    schema
        .types
        .contains_key(&type_name)
        .then(|| Ref::new(type_name, BackendId::Int(id)))
}

/// the ref a nested generic FK payload (`{ object_type, object_id }`) names.
fn nested_generic_ref(
    value: &Value,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
) -> Option<Ref<BackendId>> {
    generic_ref(
        value.get("object_type")?.as_str()?,
        value.get("object_id")?,
        schema,
        registry,
    )
}

impl NetBoxAdapter {
    async fn apply_create(
        &self,
        op: &Op,
        resolved: &mut ResolvedIds<u64>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<(u64, bool)> {
        let (uid, type_name, desired) = match op {
            Op::Create {
                uid,
                type_name,
                desired,
            } => (*uid, type_name, desired),
            _ => return Err(anyhow!("expected create operation")),
        };
        let (info, body) = write_body(op, resolved, registry, schema, custom_fields_by_type)?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let response: Value = match resource.create(&body).await {
            Ok(response) => response,
            Err(err) if is_conflict_error(&err) => {
                if let Some(existing) = self
                    .lookup_backend_id(type_name, &info, &desired.key(), resolved)
                    .await?
                {
                    resolved.insert(type_name.as_str(), uid, existing);
                    return Ok((existing, true));
                }
                return Err(err.into());
            }
            Err(err) => return Err(err.into()),
        };
        let backend_id = response
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow!("create {} returned no id", type_name))?;
        resolved.insert(type_name.as_str(), uid, backend_id);
        Ok((backend_id, false))
    }

    async fn apply_update(
        &self,
        op: &Op,
        resolved: &ResolvedIds<u64>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<u64> {
        let (uid, type_name, desired, backend_id) = match op {
            Op::Update {
                uid,
                type_name,
                desired,
                backend_id,
                ..
            } => {
                let id = match backend_id {
                    Some(BackendId::Int(id)) => Some(*id),
                    Some(_) => return Err(anyhow!("netbox requires integer backend id")),
                    None => None,
                };
                (*uid, type_name, desired, id)
            }
            _ => return Err(anyhow!("expected update operation")),
        };
        let (info, body) = write_body(op, resolved, registry, schema, custom_fields_by_type)?;
        let id = if let Some(id) = backend_id {
            id
        } else if let Some(id) = resolved.get(type_name.as_str(), &uid).copied() {
            id
        } else {
            let key = desired.key();
            self.lookup_backend_id(type_name, &info, &key, resolved)
                .await
                .and_then(|found| {
                    found.ok_or_else(|| anyhow!("{} not found for key {}", type_name, key))
                })
                .with_context(|| format!("resolve backend id for {}", type_name))?
        };
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let _response = resource.patch(api_id(id)?, &body).await?;
        Ok(id)
    }

    /// delete `ops`, all of one type and each with a known backend id, in one request.
    async fn delete_batch(
        &self,
        ops: &[Op],
        registry: &ObjectTypeRegistry,
        resolved: &ResolvedIds<u64>,
    ) -> Result<()> {
        let ids = ops
            .iter()
            .map(|op| {
                let id = match op {
                    Op::Delete {
                        backend_id: Some(BackendId::Int(id)),
                        ..
                    } => Some(*id),
                    Op::Delete { uid, type_name, .. } => {
                        resolved.get(type_name.as_str(), uid).copied()
                    }
                    _ => None,
                }
                .ok_or_else(|| anyhow!("a delete in the batch has no known backend id"))?;
                Ok(BulkDelete::new(api_id(id)?))
            })
            .collect::<Result<Vec<_>>>()?;
        let type_name = ops[0].type_name();
        let info = registry
            .info_for(type_name)
            .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        resource.bulk_delete(&ids).await?;
        Ok(())
    }

    async fn apply_delete(
        &self,
        op: &Op,
        registry: &ObjectTypeRegistry,
        resolved: &ResolvedIds<u64>,
    ) -> Result<()> {
        let Op::Delete {
            uid,
            type_name,
            key,
            backend_id,
            ..
        } = op
        else {
            return Err(anyhow!("expected delete operation"));
        };
        let id = if let Some(BackendId::Int(id)) = backend_id {
            *id
        } else if let Some(id) = resolved.get(type_name.as_str(), uid).copied() {
            id
        } else {
            let info = registry
                .info_for(type_name)
                .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            self.lookup_backend_id(type_name, &info, key, resolved)
                .await
                .and_then(|found| {
                    found.ok_or_else(|| anyhow!("{} not found for key {}", type_name, key))
                })
                .with_context(|| format!("resolve backend id for delete: {key}"))?
        };
        let info = registry
            .info_for(type_name)
            .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        match resource.bulk_delete(&[BulkDelete::new(api_id(id)?)]).await {
            Ok(_) => {}
            Err(err) if is_404_error(&err) => {
                tracing::warn!(type_name = %type_name, "object already deleted");
            }
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }

    /// create `ops`, all of one type, in one request. netbox creates them in one
    /// transaction and answers in request order.
    async fn apply_create_batch(
        &self,
        ops: &[Op],
        resolved: &mut ResolvedIds<u64>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<Vec<u64>> {
        let mut endpoint = None;
        let mut bodies = Vec::with_capacity(ops.len());
        for op in ops {
            let (info, body) = write_body(op, resolved, registry, schema, custom_fields_by_type)?;
            endpoint.get_or_insert(info.endpoint);
            bodies.push(body);
        }
        let endpoint = endpoint.ok_or_else(|| anyhow!("empty create batch"))?;
        let resource: Resource<Value> = self.client.resource(endpoint.clone());
        let created = resource.bulk_create(&bodies).await?;
        if created.len() != ops.len() {
            return Err(anyhow!(
                "{endpoint}: created {} objects for {} creates",
                created.len(),
                ops.len()
            ));
        }
        let ids = created
            .iter()
            .map(|object| {
                object
                    .get("id")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| anyhow!("{endpoint}: create returned no id"))
            })
            .collect::<Result<Vec<_>>>()?;
        for (op, id) in ops.iter().zip(&ids) {
            resolved.insert(op.type_name().as_str(), op.uid(), *id);
        }
        Ok(ids)
    }

    /// update `ops`, all of one type and each with a known backend id, in one request,
    /// which netbox applies in one transaction.
    async fn apply_update_batch(
        &self,
        ops: &[Op],
        resolved: &ResolvedIds<u64>,
        registry: &ObjectTypeRegistry,
        schema: &Schema,
        custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<Vec<u64>> {
        let mut endpoint = None;
        let mut ids = Vec::with_capacity(ops.len());
        let mut bodies = Vec::with_capacity(ops.len());
        for op in ops {
            let id = match op {
                Op::Update {
                    backend_id: Some(BackendId::Int(id)),
                    ..
                } => *id,
                Op::Update { uid, type_name, .. } => resolved
                    .get(type_name.as_str(), uid)
                    .copied()
                    .ok_or_else(|| anyhow!("{} has no known backend id", op.type_name()))?,
                _ => return Err(anyhow!("expected update operation")),
            };
            let (info, mut body) =
                write_body(op, resolved, registry, schema, custom_fields_by_type)?;
            endpoint.get_or_insert(info.endpoint);
            if let Value::Object(fields) = &mut body {
                fields.insert("id".to_string(), Value::from(id));
            }
            ids.push(id);
            bodies.push(body);
        }
        let endpoint = endpoint.ok_or_else(|| anyhow!("empty update batch"))?;
        let resource: Resource<Value> = self.client.resource(endpoint);
        resource.bulk_patch(&bodies).await?;
        Ok(ids)
    }

    /// list the endpoint and return the backend id of the object whose key matches,
    /// or `None` when no such object exists. used to recover from a create conflict.
    /// a key matching several backend objects is an error naming the count:
    /// alembic never picks among same-key objects.
    async fn lookup_backend_id(
        &self,
        type_name: &TypeName,
        info: &super::registry::ObjectTypeInfo,
        key: &Key,
        resolved: &ResolvedIds<u64>,
    ) -> Result<Option<u64>> {
        let query = query_from_key(key, resolved)?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let page = resource.list(Some(query)).await?;
        if page.count > 1 {
            return Err(anyhow!(
                "{} backend objects match the {} key {}; alembic cannot pick one, so \
                 resolve the collision or key the type the way the backend scopes uniqueness",
                page.count,
                type_name,
                key
            ));
        }
        let Some(item) = page.results.into_iter().next() else {
            return Ok(None);
        };
        let id = item
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow!("{} lookup missing id", type_name))?;
        Ok(Some(id))
    }

    /// returns the tags this call created. a tag that lost the race and already
    /// existed is not one of them.
    async fn create_tags(&self, tags: &[String]) -> Result<Vec<String>> {
        let resource = self.client.extras().tags();
        let mut created = Vec::new();
        for tag in tags {
            let payload = serde_json::json!({
                "name": tag,
                "slug": slugify(tag),
            });
            if let Err(err) = resource.create(&payload).await {
                let existing = self.client.fetch_tags().await?;
                if existing.contains(tag) {
                    tracing::warn!(tag = %tag, "tag already exists");
                    continue;
                }
                return Err(err.into());
            }
            created.push(tag.clone());
        }
        Ok(created)
    }

    async fn create_custom_field(
        &self,
        type_name: &TypeName,
        content_type: &str,
        field_name: &str,
        field_schema: &FieldSchema,
        choice_set: Option<u64>,
    ) -> Result<bool> {
        let mut payload = custom_field_payload(content_type, field_name, field_schema);
        if let (Some(id), Some(payload)) = (choice_set, payload.as_object_mut()) {
            payload.insert("choice_set".to_string(), Value::Number(id.into()));
        }
        let resource = self.client.extras().custom_fields();
        match resource.create(&payload).await {
            Ok(_) => Ok(true),
            Err(err) => {
                let existing = self.client.fetch_custom_fields().await?;
                if existing
                    .get(content_type)
                    .is_some_and(|fields| fields.contains(field_name))
                {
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

    /// create the planned set, or add its missing choices to the existing one,
    /// returning its id. a create that loses a race adopts the winner's set, and
    /// the next run adds what it lacks.
    async fn ensure_choice_set(&self, set: &PlannedChoiceSet) -> Result<u64> {
        let resource: Resource<Value> = self.client.resource("extras/custom-field-choice-sets/");
        if let Some(existing) = &set.existing {
            if !set.missing.is_empty() {
                let mut choices = existing.extra_choices.clone();
                choices.extend(set.missing.iter().map(|value| choice_entry(value)));
                resource
                    .patch(api_id(existing.id)?, &json!({ "extra_choices": choices }))
                    .await
                    .with_context(|| format!("adding choices to choice set {}", set.name))?;
            }
            return Ok(existing.id);
        }
        let choices: Vec<Value> = set
            .missing
            .iter()
            .map(|value| choice_entry(value))
            .collect();
        match resource
            .create(&json!({ "name": set.name, "extra_choices": choices }))
            .await
        {
            Ok(created) => Ok(parse_choice_set(created)?.id),
            Err(err) => {
                let Some(existing) = self
                    .client
                    .fetch_custom_field_choice_sets()
                    .await?
                    .into_iter()
                    .find(|existing| existing.name == set.name)
                else {
                    return Err(anyhow::Error::from(err)
                        .context(format!("creating choice set {}", set.name)));
                };
                tracing::warn!(choice_set = %set.name, "custom field choice set already exists");
                Ok(existing.id)
            }
        }
    }

    /// computes the shared `ProvisionPlan` (see its doc) from the four backend
    /// reads and the schema. `native_fields_for_type` still reads a sample
    /// object per native type; no write happens here.
    async fn plan_schema<'a>(
        &self,
        registry: &ObjectTypeRegistry,
        custom_fields_by_type: &BTreeMap<String, BTreeMap<String, CustomFieldDef>>,
        custom_object_types: Option<Vec<CustomObjectType>>,
        custom_object_fields: Option<Vec<CustomObjectField>>,
        schema: &'a Schema,
    ) -> Result<ProvisionPlan<'a>> {
        let custom_objects_available = custom_object_types.is_some();

        let mut custom_types_by_name: BTreeMap<String, CustomObjectType> = BTreeMap::new();
        if let Some(types) = custom_object_types {
            for item in types {
                custom_types_by_name.insert(item.name.clone(), item);
            }
        }

        let mut custom_fields_by_type_id: BTreeMap<u64, BTreeMap<String, CustomObjectField>> =
            BTreeMap::new();
        if let Some(fields) = custom_object_fields {
            for field in fields {
                custom_fields_by_type_id
                    .entry(field.custom_object_type)
                    .or_default()
                    .insert(field.name.clone(), field);
            }
        }

        // partition declared types into native (custom fields on an existing type)
        // and custom object types, collecting the native field creates.
        let mut native_fields = Vec::new();
        // keyed by backend field id, not by (content type, field name): one netbox
        // field carries a list of object types, so two declared types can land on
        // the same id and must produce one patch between them.
        let mut shared_fields: BTreeMap<u64, SharedCustomField> = BTreeMap::new();
        // the choice sets fields this run creates reference, by set name, which is
        // the field name: netbox shares one field across types, so one set per field.
        let mut new_choice_sets: BTreeMap<&str, NewChoiceSet> = BTreeMap::new();
        let mut custom_schema_types: Vec<(TypeName, &TypeSchema)> = Vec::new();
        let mut custom_object_names: BTreeMap<String, TypeName> = BTreeMap::new();
        for (type_name, type_schema) in &schema.types {
            let type_name = TypeName::new(type_name);
            if registry.contains_type(&type_name) {
                let info = registry
                    .info_for(&type_name)
                    .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
                if !supports_feature(&info.features, &["custom-fields"]) {
                    continue;
                }
                let native = native_fields_for_type(self, &info, type_schema).await?;
                let content_type = content_type_of(registry, type_name.as_str());
                let existing = custom_fields_by_type.get(&content_type);
                let mut unjudged = Vec::new();
                for (field_name, field_schema) in &type_schema.fields {
                    if matches!(
                        field_schema.r#type,
                        FieldType::Ref { .. } | FieldType::ListRef { .. }
                    ) {
                        continue;
                    }
                    // a model column of the same name is netbox's, not ours.
                    if native.names.contains(field_name) {
                        continue;
                    }
                    if let Some(def) = existing.and_then(|fields| fields.get(field_name)) {
                        let payload = custom_field_payload(&content_type, field_name, field_schema);
                        let declared = format!("{type_name}.{field_name}");
                        let Some(field_id) = def.id else {
                            // netbox listed the field without an id, so it can be
                            // detected but not patched. saying so beats exiting 0
                            // with the divergence unreported.
                            if custom_field_update_payload(&def.current, &payload).is_some()
                                || !declared_choices(field_schema).is_empty()
                            {
                                tracing::warn!(
                                    field = %declared,
                                    "existing custom field diverges from the schema or declares choices, but netbox reported no id to patch it by"
                                );
                            }
                            continue;
                        };
                        let shared =
                            shared_fields
                                .entry(field_id)
                                .or_insert_with(|| SharedCustomField {
                                    field_name: field_name.clone(),
                                    current: def.current.clone(),
                                    backend_type: def.field_type.clone(),
                                    choice_set: def.choice_set,
                                    desired: Map::new(),
                                    choices: Vec::new(),
                                    declarations: Vec::new(),
                                });
                        let disagreement =
                            merge_shared_field_properties(&mut shared.desired, &payload).or_else(
                                || {
                                    merge_shared_field_choices(
                                        &mut shared.choices,
                                        declared_choices(field_schema),
                                    )
                                },
                            );
                        if let Some(property) = disagreement {
                            return Err(anyhow!(
                                "custom field {} is one netbox field (id {field_id}) shared by {} and {declared}, which declare different {property}; make them agree or give each type its own field name",
                                shared.field_name,
                                shared.declarations.join(", "),
                            ));
                        }
                        shared.declarations.push(declared);
                        continue;
                    }
                    // with the type's columns unknown, creating the field is a guess.
                    if !native.known {
                        unjudged.push(field_name.as_str());
                        continue;
                    }
                    let declared = declared_choices(field_schema);
                    if !declared.is_empty() {
                        let new_set = new_choice_sets.entry(field_name.as_str()).or_default();
                        let declaration = format!("{type_name}.{field_name}");
                        if merge_shared_field_choices(&mut new_set.choices, declared).is_some() {
                            return Err(anyhow!(
                                "custom field {field_name} is one netbox choice set shared by {} and {declaration}, which declare different choices; make them agree or give each type its own field name",
                                new_set.declarations.join(", "),
                            ));
                        }
                        new_set.declarations.push(declaration);
                    }
                    native_fields.push(PlannedNativeField {
                        type_name: type_name.clone(),
                        field_name: field_name.as_str(),
                        field_schema,
                        choice_set: (!declared.is_empty()).then(|| field_name.clone()),
                    });
                }
                if !unjudged.is_empty() {
                    return Err(refuse_unjudged_fields(&info, &unjudged));
                }
                continue;
            }
            claim_custom_object_name(&mut custom_object_names, &type_name)?;
            custom_schema_types.push((type_name, type_schema));
        }

        // a field the model declares as an enum but netbox holds as another type
        // has no choice set, and a live field is never retyped, so no run clears
        // it: warn rather than report it converged. its other properties still
        // converge, so one mistyped field does not stall a run.
        for shared in shared_fields.values_mut() {
            if shared.choices.is_empty()
                || (takes_choices(shared.backend_type.as_deref()) && shared.choice_set.is_some())
            {
                continue;
            }
            let declared = shared
                .desired
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            tracing::warn!(
                fields = %shared.declarations.join(", "),
                declared = %declared,
                backend = %shared.backend_type.as_deref().unwrap_or("none"),
                "declared choices not added: netbox holds this custom field as another type"
            );
            shared.choices.clear();
        }

        // one read for every set, and only when a declaration carries choices: a
        // model without enums must not cost a request.
        let choice_sets = if !new_choice_sets.is_empty()
            || shared_fields
                .values()
                .any(|shared| !shared.choices.is_empty())
        {
            self.client.fetch_custom_field_choice_sets().await?
        } else {
            Vec::new()
        };
        let mut planned_sets: BTreeMap<String, PlannedChoiceSet> = BTreeMap::new();
        for (name, new_set) in &new_choice_sets {
            let existing = choice_sets.iter().find(|set| set.name == *name);
            plan_choice_set(&mut planned_sets, name, existing, &new_set.choices);
        }

        // one patch per backend field, computed once every declaration on it has
        // been merged: a property another type already agrees with the backend on
        // must not be planned away by this one.
        let mut updated_fields = Vec::new();
        for (field_id, shared) in shared_fields {
            let patch =
                custom_field_update_payload(&shared.current, &Value::Object(shared.desired));
            let mut added = Vec::new();
            if !shared.choices.is_empty() {
                match choice_sets
                    .iter()
                    .find(|set| Some(set.id) == shared.choice_set)
                {
                    Some(set) => {
                        added = plan_choice_set(
                            &mut planned_sets,
                            &set.name,
                            Some(set),
                            &shared.choices,
                        );
                    }
                    None => tracing::warn!(
                        fields = %shared.declarations.join(", "),
                        "declared choices not added: netbox did not list the field's choice set"
                    ),
                }
            }
            if patch.is_none() && added.is_empty() {
                continue;
            }
            // each declaration carries what the write would do, so the preview
            // names the change rather than only the field.
            let mut changes = patch
                .as_ref()
                .map(|patch| describe_custom_field_update(&shared.current, patch))
                .unwrap_or_default();
            if !added.is_empty() {
                changes.push(describe_added_choices(&added));
            }
            let changes = changes.join(", ");
            updated_fields.push(PlannedFieldUpdate {
                declarations: shared
                    .declarations
                    .iter()
                    .map(|declared| format!("{declared}: {changes}"))
                    .collect(),
                field_id,
                patch,
            });
        }
        let choice_sets = planned_sets.into_values().collect();

        if !custom_schema_types.is_empty() && !custom_objects_available {
            let list = custom_schema_types
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(anyhow!(
                "schema includes custom type(s) but netbox custom objects are not available: {list}"
            ));
        }

        // custom object types: which to create and their would-be fields (id
        // resolution and the create-then-conflict-refetch stay in `ensure_schema`).
        let mut object_types = Vec::new();
        let mut updated_object_fields = Vec::new();
        for (type_name, type_schema) in custom_schema_types {
            let custom_name = custom_object_type_name(&type_name);
            let existing = custom_types_by_name.get(&custom_name).cloned();
            let existing_fields = existing
                .as_ref()
                .and_then(|existing| custom_fields_by_type_id.get(&existing.id));
            let existing_field_ids: BTreeMap<String, u64> = existing_fields
                .map(|fields| {
                    fields
                        .iter()
                        .map(|(name, field)| (name.clone(), field.id))
                        .collect()
                })
                .unwrap_or_default();

            let mut fields = Vec::new();
            // key fields first, in key order.
            let rest = type_schema
                .fields
                .iter()
                .filter(|(name, _)| !type_schema.is_key(name))
                .map(|(name, field)| (name.as_str(), field));
            for (field_name, field_schema) in type_schema.key_fields().chain(rest) {
                let is_key = type_schema.is_key(field_name);
                match custom_object_field_action(
                    field_name,
                    existing_field_ids.contains_key(field_name),
                )? {
                    CustomObjectFieldAction::Skip => continue,
                    CustomObjectFieldAction::Create => fields.push(PlannedObjectField {
                        field_name,
                        field_schema,
                        is_key,
                    }),
                    CustomObjectFieldAction::Converge => {
                        let Some(field) = existing_fields.and_then(|fields| fields.get(field_name))
                        else {
                            continue;
                        };
                        // desired is the create payload itself, as on the native path.
                        let desired = custom_object_field_payload(
                            registry,
                            field.custom_object_type,
                            field_name,
                            field_schema,
                            is_key,
                        )?;
                        let Some(patch) = custom_field_update_payload(&field.current, &desired)
                        else {
                            continue;
                        };
                        let changes =
                            describe_custom_field_update(&field.current, &patch).join(", ");
                        updated_object_fields.push(PlannedFieldUpdate {
                            declarations: vec![format!("{type_name}.{field_name}: {changes}")],
                            field_id: field.id,
                            patch: Some(patch),
                        });
                    }
                }
            }

            object_types.push(PlannedObjectType {
                type_name,
                custom_name,
                existing,
                existing_field_ids,
                fields,
            });
        }

        // deletes: alembic-owned custom types/fields the schema no longer declares
        // (same reserved-field skip and key+fields desired set as create).
        let mut deleted_object_fields = Vec::new();
        let mut deleted_object_types = Vec::new();
        if custom_objects_available {
            for (custom_name, custom_type) in &custom_types_by_name {
                let Some(recorded) = alembic_custom_object_name(custom_type) else {
                    continue;
                };
                let existing_fields = custom_fields_by_type_id.get(&custom_type.id);
                // which declared type claims this backend type is the question the
                // create and converge paths answer by its own name, so this reads
                // the same index rather than matching the recorded name as a
                // string: a declaration whose spelling changed into the same
                // custom object type name still owns it, and deleting it here
                // would race the patch planned for its fields above.
                if let Some(declared) = custom_object_names.get(custom_name) {
                    let type_name = declared.as_str().to_string();
                    let desired: BTreeSet<String> = schema
                        .types
                        .get(type_name.as_str())
                        .map(|ts| ts.fields.keys().cloned().collect())
                        .unwrap_or_default();
                    if let Some(existing_fields) = existing_fields {
                        for (field_name, field) in existing_fields {
                            if is_reserved_custom_object_field(field_name)
                                || desired.contains(field_name)
                            {
                                continue;
                            }
                            deleted_object_fields.push(PlannedFieldDelete {
                                type_name: type_name.clone(),
                                field_name: field_name.clone(),
                                field_id: field.id,
                            });
                        }
                    }
                } else {
                    let type_name = recorded;
                    if let Some(existing_fields) = existing_fields {
                        for (field_name, field) in existing_fields {
                            if is_reserved_custom_object_field(field_name) {
                                continue;
                            }
                            deleted_object_fields.push(PlannedFieldDelete {
                                type_name: type_name.clone(),
                                field_name: field_name.clone(),
                                field_id: field.id,
                            });
                        }
                    }
                    deleted_object_types.push(PlannedTypeDelete {
                        type_name,
                        type_id: custom_type.id,
                    });
                }
            }
        }

        Ok(ProvisionPlan {
            choice_sets,
            native_fields,
            updated_fields,
            object_types,
            updated_object_fields,
            deleted_object_fields,
            deleted_object_types,
        })
    }

    /// creates a custom object type, keeping the create-then-conflict-refetch
    /// fallback and registering it so field payloads can resolve it. reports the
    /// create (via `created_object_types`) only when the create actually
    /// succeeded, not when a concurrent create is discovered on refetch.
    async fn create_custom_object_type(
        &self,
        registry: &mut ObjectTypeRegistry,
        type_name: &TypeName,
        custom_name: &str,
        created_object_types: &mut Vec<String>,
    ) -> Result<u64> {
        let payload = Map::from_iter([
            ("name".to_string(), Value::String(custom_name.to_string())),
            ("slug".to_string(), Value::String(custom_name.to_string())),
            (
                "description".to_string(),
                Value::String(format!("alembic custom object for {}", type_name.as_str())),
            ),
            (
                "verbose_name_plural".to_string(),
                Value::String(custom_object_verbose_name_plural(type_name)),
            ),
        ]);
        let resource: Resource<Value> = self
            .client
            .resource("plugins/custom-objects/custom-object-types/");
        match resource.create(&Value::Object(payload)).await {
            Ok(created) => {
                let created_type = super::client::parse_custom_object_type(created)?;
                let id = created_type.id;
                let (app_label, model) =
                    custom_object_type_parts(&created_type).unwrap_or_else(|| {
                        (CUSTOM_OBJECT_APP_LABEL.to_string(), custom_name.to_string())
                    });
                registry.insert_custom_object_type(
                    type_name.clone(),
                    custom_object_endpoint(custom_name),
                    custom_object_features(),
                    app_label,
                    model,
                );
                created_object_types.push(type_name.to_string());
                Ok(id)
            }
            Err(err) => {
                let Some(types) = self.client.fetch_custom_object_types().await? else {
                    return Err(err.into());
                };
                let Some(existing) = types.into_iter().find(|item| item.name == custom_name) else {
                    return Err(err.into());
                };
                let (app_label, model) = custom_object_type_parts(&existing).unwrap_or_else(|| {
                    (CUSTOM_OBJECT_APP_LABEL.to_string(), custom_name.to_string())
                });
                registry.insert_custom_object_type(
                    type_name.clone(),
                    custom_object_endpoint(custom_name),
                    custom_object_features(),
                    app_label,
                    model,
                );
                Ok(existing.id)
            }
        }
    }
}

fn extract_attrs(value: Value) -> Result<(u64, JsonMap)> {
    let Value::Object(mut map) = value else {
        return Err(anyhow!("expected object payload"));
    };
    let backend_id = map
        .get("id")
        .and_then(Value::as_u64)
        .ok_or_else(|| anyhow!("missing id in payload"))?;
    let custom_fields = map.remove("custom_fields");
    let tags = map.remove("tags");
    map.remove("id");
    map.remove("url");
    map.remove("display");
    map.remove("custom_object_type");
    let mut attrs: JsonMap = map.into_iter().collect::<BTreeMap<_, _>>().into();
    if let Some(Value::Object(fields)) = custom_fields {
        for (key, value) in fields {
            attrs.entry(key).or_insert(value);
        }
    }
    if let Some(tags_value) = tags {
        let tags = tags_from_value(&tags_value)?;
        attrs.insert(
            "tags".to_string(),
            Value::Array(tags.into_iter().map(Value::String).collect()),
        );
    }
    Ok((backend_id, attrs))
}

/// a choice arrives as `{ value, label }`; the value is what the field holds.
fn flatten_choices(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(flatten_choices),
        Value::Object(map) => {
            let label_only = map.keys().all(|key| key == "value" || key == "label");
            match map.get("value") {
                Some(Value::String(choice)) if label_only => *value = Value::String(choice.clone()),
                _ => map.values_mut().for_each(flatten_choices),
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

/// the ref a raw value names: a bare id, or a nested brief, whose `url` names
/// the type it is an object of ahead of the target the schema declares.
fn read_ref(target: &str, raw: &Value, registry: &ObjectTypeRegistry) -> Option<Ref<BackendId>> {
    let (id, url) = match raw {
        Value::Object(brief) => (brief.get("id")?, brief.get("url").and_then(Value::as_str)),
        Value::Number(_) | Value::String(_) => (raw, None),
        Value::Null | Value::Bool(_) | Value::Array(_) => return None,
    };
    let target = url
        .and_then(|url| registry.type_name_for_endpoint(url))
        .unwrap_or(target);
    Some(Ref::new(target, BackendId::Int(as_u64(id)?)))
}

/// netbox's client takes ids as `i64`; alembic keeps them as `u64`.
fn api_id(id: u64) -> Result<i64> {
    i64::try_from(id).map_err(|_| anyhow!("backend id {id} is out of netbox's range"))
}

fn as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Number(num) => num.as_u64(),
        Value::String(raw) => raw.parse().ok(),
        _ => None,
    }
}

/// the report entry for a delete.
fn deleted(op: &Op) -> AppliedOp {
    AppliedOp {
        uid: op.uid(),
        type_name: op.type_name().clone(),
        backend_id: None,
        adopted: false,
    }
}

/// the type's registry entry and schema, and the request body for a create or update.
fn write_body(
    op: &Op,
    resolved: &ResolvedIds<u64>,
    registry: &ObjectTypeRegistry,
    schema: &Schema,
    custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(super::registry::ObjectTypeInfo, Value)> {
    let (type_name, desired) = match op {
        Op::Create {
            type_name, desired, ..
        }
        | Op::Update {
            type_name, desired, ..
        } => (type_name, desired),
        Op::Delete { .. } => return Err(anyhow!("a delete has no body")),
    };
    let info = registry
        .info_for(type_name)
        .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
    let type_schema = schema
        .types
        .get(type_name.as_str())
        .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
    let custom_fields = custom_fields_by_type
        .get(&content_type_of(registry, type_name.as_str()))
        .cloned()
        .unwrap_or_default();
    let body = build_request_body(
        type_name,
        type_schema,
        &desired.fields,
        resolved,
        &custom_fields,
        &info.features,
        registry,
    )?;
    Ok((info, body))
}

fn build_request_body(
    type_name: &TypeName,
    type_schema: &TypeSchema,
    fields: &alembic_core::Fields,
    resolved: &ResolvedIds<u64>,
    custom_fields: &BTreeSet<String>,
    features: &BTreeSet<String>,
    registry: &ObjectTypeRegistry,
) -> Result<Value> {
    let content_type = content_type_of(registry, type_name.as_str());
    let content_type = content_type.as_str();
    let mut body = Map::new();
    let mut custom = Map::new();

    for (key, value) in fields {
        if key == "tags" {
            if !supports_feature(features, &["tags"]) {
                return Err(anyhow!("{} does not support tags", type_name));
            }
            let tags = tags_from_value(&value.to_json())?;
            let tag_inputs = build_tag_inputs(&tags);
            body.insert(key.clone(), serde_json::to_value(tag_inputs)?);
            continue;
        }

        if !type_schema.fields.contains_key(key) {
            return Err(anyhow!("missing schema for field {key}"));
        }

        // generic foreign keys are encoded from the schema-derived metadata: a
        // nested `{ object_type, object_id }` (single or array) or a split
        // `<field>_type` / `<field>_id` pair, depending on how NetBox models it.
        if let Some(encoding) = netbox::generic_fk_encoding(content_type, key) {
            encode_generic_fk(&mut body, key.as_str(), encoding, value, resolved, registry)?;
            continue;
        }

        // a null clears the field
        let encoded = backend_value(value, resolved)?;

        if custom_fields.contains(key) {
            if !supports_feature(features, &["custom-fields"]) {
                return Err(anyhow!("{} does not support custom fields", type_name));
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

/// the NetBox content type (`app_label.model`) for an alembic `type_name`: the
/// name itself for a native type, the plugin's model for a custom object type.
/// used to key generic-FK metadata and to fill a generic FK's `object_type`.
/// falls back to the input when the type is not in the registry.
fn content_type_of(registry: &ObjectTypeRegistry, type_name: &str) -> String {
    registry
        .info_for(&TypeName::new(type_name))
        .map(|info| format!("{}.{}", info.app_label, info.model))
        .unwrap_or_else(|| type_name.to_string())
}

/// encodes a generic foreign key into `body` per its [`GenericFkEncoding`].
/// each ref names its own target, whose content type goes beside the id.
fn encode_generic_fk(
    body: &mut Map<String, Value>,
    key: &str,
    encoding: netbox::GenericFkEncoding,
    value: &alembic_core::Value,
    resolved: &ResolvedIds<u64>,
    registry: &ObjectTypeRegistry,
) -> Result<()> {
    let pair = |value: &alembic_core::Value| -> Result<(Value, Value)> {
        let alembic_core::Value::Ref(reference) = value else {
            return Err(anyhow!(
                "generic foreign key {key} must be a ref, got {value}"
            ));
        };
        Ok((
            Value::String(content_type_of(registry, reference.target.as_str())),
            backend_value(value, resolved)?,
        ))
    };
    match encoding {
        netbox::GenericFkEncoding::Split => {
            let (object_type, id) = match value {
                alembic_core::Value::Null => (Value::Null, Value::Null),
                value => pair(value)?,
            };
            body.insert(format!("{key}_type"), object_type);
            body.insert(format!("{key}_id"), id);
        }
        netbox::GenericFkEncoding::Nested => {
            let nested = match value {
                alembic_core::Value::Null => Value::Null,
                value => {
                    let (object_type, id) = pair(value)?;
                    json!({ "object_type": object_type, "object_id": id })
                }
            };
            body.insert(key.to_string(), nested);
        }
        netbox::GenericFkEncoding::NestedList => {
            let items = match value {
                alembic_core::Value::Null => &[][..],
                alembic_core::Value::List(items) => items.as_slice(),
                other => {
                    return Err(anyhow!(
                        "generic foreign key {key} expected a list of refs, got {other}"
                    ))
                }
            };
            let wrapped = items
                .iter()
                .map(|item| {
                    let (object_type, id) = pair(item)?;
                    Ok(json!({ "object_type": object_type, "object_id": id }))
                })
                .collect::<Result<Vec<_>>>()?;
            body.insert(key.to_string(), Value::Array(wrapped));
        }
    }
    Ok(())
}

/// `value` as netbox takes it, a ref as the integer id of its target.
fn backend_value(value: &alembic_core::Value, resolved: &ResolvedIds<u64>) -> Result<Value> {
    resolve_value(value, resolved, |id| Value::Number((*id).into()))
}

fn query_from_key(key: &Key, resolved: &ResolvedIds<u64>) -> Result<QueryBuilder> {
    let mut query = QueryBuilder::new();
    for (field, value) in query_filters_from_key(key, resolved)? {
        query = query.filter(field, value);
    }
    Ok(query)
}

async fn build_registry_for_schema(
    adapter: &NetBoxAdapter,
    schema: &Schema,
) -> Result<ObjectTypeRegistry> {
    let mut registry = adapter.client.fetch_object_types().await?;
    let mut missing = Vec::new();
    for type_name in schema.types.keys() {
        let type_name = TypeName::new(type_name);
        if !registry.contains_type(&type_name) {
            missing.push(type_name);
        }
    }
    if missing.is_empty() {
        return Ok(registry);
    }

    let custom_object_types = adapter.client.fetch_custom_object_types().await?;
    if custom_object_types.is_none() {
        let list = missing
            .iter()
            .map(|t| t.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(anyhow!(
            "schema includes custom types but netbox custom objects are not available: {list}"
        ));
    }
    let custom_object_types = custom_object_types.unwrap_or_default();
    let mut custom_by_name: BTreeMap<String, CustomObjectType> = BTreeMap::new();
    for custom_type in custom_object_types {
        custom_by_name.insert(custom_type.name.clone(), custom_type);
    }

    let mut custom_object_names: BTreeMap<String, TypeName> = BTreeMap::new();
    for type_name in missing {
        let custom_name = claim_custom_object_name(&mut custom_object_names, &type_name)?;
        let endpoint = custom_object_endpoint(&custom_name);
        if let Some(custom_type) = custom_by_name.get(&custom_name) {
            if let Some((app_label, model)) = custom_object_type_parts(custom_type) {
                registry.insert_custom_object_type(
                    type_name,
                    endpoint,
                    custom_object_features(),
                    app_label,
                    model,
                );
                continue;
            }
        }
        registry.insert_custom_object_type(
            type_name,
            endpoint,
            custom_object_features(),
            CUSTOM_OBJECT_APP_LABEL.to_string(),
            custom_name,
        );
    }

    Ok(registry)
}

struct CustomObjectFieldProvisioner<'a> {
    adapter: &'a NetBoxAdapter,
    registry: &'a ObjectTypeRegistry,
    custom_object_type_id: u64,
    existing_fields: &'a mut BTreeMap<String, u64>,
    created_object_fields: &'a mut Vec<String>,
    type_name: &'a TypeName,
}

impl<'a> CustomObjectFieldProvisioner<'a> {
    async fn ensure(
        &mut self,
        field_name: &str,
        field_schema: &FieldSchema,
        is_key: bool,
    ) -> Result<()> {
        if !matches!(
            custom_object_field_action(field_name, self.existing_fields.contains_key(field_name))?,
            CustomObjectFieldAction::Create
        ) {
            return Ok(());
        }
        let payload = custom_object_field_payload(
            self.registry,
            self.custom_object_type_id,
            field_name,
            field_schema,
            is_key,
        )?;
        let resource: Resource<Value> = self
            .adapter
            .client
            .resource("plugins/custom-objects/custom-object-type-fields/");
        match resource.create(&payload).await {
            Ok(created) => {
                if let Some(field_id) = custom_object_field_id(&created) {
                    self.existing_fields
                        .insert(field_name.to_string(), field_id);
                }
                self.created_object_fields
                    .push(format!("{}.{}", self.type_name, field_name));
            }
            Err(err) => {
                let Some(fields) = self
                    .adapter
                    .client
                    .fetch_custom_object_type_fields()
                    .await?
                else {
                    return Err(err.into());
                };
                if fields.iter().any(|field| {
                    field.custom_object_type == self.custom_object_type_id
                        && field.name == field_name
                }) {
                    tracing::warn!(
                        type_name = %self.type_name,
                        field = %field_name,
                        "custom object field already exists"
                    );
                    if let Some(existing) = fields.iter().find(|field| {
                        field.custom_object_type == self.custom_object_type_id
                            && field.name == field_name
                    }) {
                        self.existing_fields
                            .insert(field_name.to_string(), existing.id);
                    }
                } else {
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }
}

/// the create/delete decision `ensure_schema` and `preview_schema` share,
/// computed purely from the four backend reads and the schema without writing.
/// preview renders it into a `ProvisionReport`; ensure executes it and reports
/// what actually changed. one plan, two consumers -- so a preview can never claim
/// a change apply would not make, nor miss one.
struct ProvisionPlan<'a> {
    choice_sets: Vec<PlannedChoiceSet>,
    native_fields: Vec<PlannedNativeField<'a>>,
    updated_fields: Vec<PlannedFieldUpdate>,
    object_types: Vec<PlannedObjectType<'a>>,
    updated_object_fields: Vec<PlannedFieldUpdate>,
    deleted_object_fields: Vec<PlannedFieldDelete>,
    deleted_object_types: Vec<PlannedTypeDelete>,
}

/// a custom field to create on an existing (native) object type.
struct PlannedNativeField<'a> {
    type_name: TypeName,
    field_name: &'a str,
    field_schema: &'a FieldSchema,
    /// the name of the choice set a `select`/`multiselect` references.
    choice_set: Option<String>,
}

/// a choice set to create, or to extend with the declared values it lacks.
struct PlannedChoiceSet {
    name: String,
    /// `None` when no set has this name yet.
    existing: Option<ChoiceSet>,
    /// in declared order; every declared value when the set is created.
    missing: Vec<String>,
}

/// the choices the declarations of one field this run creates agreed on.
#[derive(Default)]
struct NewChoiceSet {
    choices: Vec<String>,
    declarations: Vec<String>,
}

/// an existing custom field to converge, with the patch that does it: only the
/// properties the schema declares and the backend disagrees on.
struct PlannedFieldUpdate {
    /// every `type.field` declaration this one backend field answers; on a custom
    /// object field exactly one, since colliding type names are refused.
    declarations: Vec<String>,
    field_id: u64,
    /// `None` when only its choice set moves.
    patch: Option<Value>,
}

/// the declarations landing on one backend custom field, accumulated so they can
/// be merged into a single patch or refused when they disagree.
struct SharedCustomField {
    field_name: String,
    current: ExistingCustomField,
    backend_type: Option<String>,
    choice_set: Option<u64>,
    desired: Map<String, Value>,
    choices: Vec<String>,
    declarations: Vec<String>,
}

/// a custom object type to provision, with the object fields to create once its
/// backend id is known.
struct PlannedObjectType<'a> {
    type_name: TypeName,
    custom_name: String,
    /// `Some` when the type already exists on the backend (reuse its id, report
    /// no create); `None` when it must be created.
    existing: Option<CustomObjectType>,
    /// existing field ids, seeding the field provisioner for intra-type
    /// conflict handling.
    existing_field_ids: BTreeMap<String, u64>,
    /// fields to create, deduped key-then-fields, with reserved/existing/invalid
    /// names already filtered out.
    fields: Vec<PlannedObjectField<'a>>,
}

/// a custom object field to create, tagged whether it is part of the type key.
struct PlannedObjectField<'a> {
    field_name: &'a str,
    field_schema: &'a FieldSchema,
    is_key: bool,
}

/// an alembic-owned custom object field to delete, with its backend id.
struct PlannedFieldDelete {
    type_name: String,
    field_name: String,
    field_id: u64,
}

/// an alembic-owned custom object type to delete, with its backend id.
struct PlannedTypeDelete {
    type_name: String,
    type_id: u64,
}

/// a type's own columns, and whether the backend named them at all.
struct NativeFields {
    names: BTreeSet<String>,
    /// false when neither OPTIONS nor a sample answered: only the key is known.
    known: bool,
}

async fn native_fields_for_type(
    adapter: &NetBoxAdapter,
    info: &super::registry::ObjectTypeInfo,
    type_schema: &TypeSchema,
) -> Result<NativeFields> {
    let mut native: BTreeSet<String> = type_schema.key.iter().cloned().collect();
    let options = adapter.client.endpoint_fields(&info.endpoint).await;
    let answered_options = options.is_some();
    if let Some(fields) = options {
        native.extend(fields);
    }

    let resource: Resource<Value> = adapter.client.resource(info.endpoint.clone());
    let page = resource
        .list(Some(QueryBuilder::default().limit(1)))
        .await?;
    let sample = page.results.into_iter().next();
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
/// netbox did not name: each could be a native field or a custom field.
fn refuse_unjudged_fields(
    info: &super::registry::ObjectTypeInfo,
    unjudged: &[&str],
) -> anyhow::Error {
    anyhow!(
        "cannot tell which fields of {} are netbox's: {} gave no OPTIONS create metadata (the server or a proxy refused OPTIONS, or the token cannot create there) and has no object to sample, so {} could be a native field or a custom field",
        info.type_name,
        info.endpoint,
        unjudged.join(", "),
    )
}

fn custom_object_type_name(type_name: &TypeName) -> String {
    let mut out = String::new();
    let mut last_underscore = false;
    for ch in type_name.as_str().chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            out.push(lower);
            last_underscore = false;
        } else if !last_underscore {
            out.push('_');
            last_underscore = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    out
}

/// two declared names can normalize onto one backend type name, and every
/// lookup keyed on it would then answer both.
fn claim_custom_object_name(
    claimed: &mut BTreeMap<String, TypeName>,
    type_name: &TypeName,
) -> Result<String> {
    let custom_name = custom_object_type_name(type_name);
    if let Some(other) = claimed.insert(custom_name.clone(), type_name.clone()) {
        return Err(anyhow!(
            "custom object type {custom_name} is one netbox type claimed by {other} and {type_name}, whose names collapse together once lowercased with every run of non-alphanumerics replaced by `_`; rename one so their custom object type names differ"
        ));
    }
    Ok(custom_name)
}

fn custom_object_features() -> BTreeSet<String> {
    [CUSTOM_OBJECT_FEATURE.to_string(), "tags".to_string()]
        .into_iter()
        .collect()
}

fn custom_object_type_parts(custom_type: &CustomObjectType) -> Option<(String, String)> {
    if let Some(parts) = custom_type.object_type_parts() {
        return Some(parts);
    }
    custom_type
        .table_model_name
        .as_deref()
        .map(|name| (CUSTOM_OBJECT_APP_LABEL.to_string(), name.to_lowercase()))
}

fn alembic_custom_object_name(custom_type: &CustomObjectType) -> Option<String> {
    custom_type
        .description
        .as_deref()
        .and_then(|desc| desc.strip_prefix(ALEMBIC_CUSTOM_OBJECT_PREFIX))
        .map(|name| name.to_string())
}

fn custom_object_endpoint(custom_name: &str) -> String {
    format!("plugins/custom-objects/{custom_name}/")
}

fn custom_object_verbose_name_plural(type_name: &TypeName) -> String {
    let base = type_name
        .as_str()
        .split('.')
        .next_back()
        .unwrap_or_else(|| type_name.as_str());
    let label = title_case(base);
    if label.ends_with('s') {
        label
    } else {
        format!("{label}s")
    }
}

fn custom_object_field_id(value: &Value) -> Option<u64> {
    match value {
        Value::Object(map) => map.get("id").and_then(as_u64),
        _ => None,
    }
}

fn title_case(value: &str) -> String {
    value
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|segment| !segment.is_empty())
        .map(|segment| {
            let mut chars = segment.chars();
            let Some(first) = chars.next() else {
                return String::new();
            };
            let mut out = String::new();
            out.push(first.to_ascii_uppercase());
            out.push_str(&chars.as_str().to_ascii_lowercase());
            out
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_reserved_custom_object_field(name: &str) -> bool {
    matches!(
        name,
        "id" | "url" | "display" | "custom_object_type" | "created" | "last_updated" | "tags"
    )
}

fn validate_custom_object_field_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(AdapterApplyError::SchemaMismatch {
            message: format!(
                "invalid custom object field name '{name}': only letters, digits, and underscores are allowed"
            ),
        }
        .into());
    }
    Ok(())
}

/// what a declared custom-object field needs.
enum CustomObjectFieldAction {
    /// netbox's own column: not ours to write.
    Skip,
    Create,
    Converge,
}

/// the decision `preview_schema` and `ensure_schema` share, erroring on a name
/// netbox rejects so both make it identically. a field that exists is not
/// name-checked: netbox took it already.
fn custom_object_field_action(
    field_name: &str,
    field_exists: bool,
) -> Result<CustomObjectFieldAction> {
    if is_reserved_custom_object_field(field_name) {
        return Ok(CustomObjectFieldAction::Skip);
    }
    if field_exists {
        return Ok(CustomObjectFieldAction::Converge);
    }
    validate_custom_object_field_name(field_name)?;
    Ok(CustomObjectFieldAction::Create)
}

/// netbox's `extras/custom-fields/` accepts more types than the netbox+nautobot
/// intersection the shared map stays on, so upgrade the cells netbox's own
/// custom-object path already carries, and enums to a select over a choice set.
/// its object/multiobject arms have no equivalent here: ref/listref are skipped
/// before a native field is created.
fn native_custom_field_type(field_schema: &FieldSchema) -> String {
    match &field_schema.r#type {
        FieldType::Float => "decimal".to_string(),
        FieldType::Text => "longtext".to_string(),
        FieldType::Enum { .. } => "select".to_string(),
        FieldType::List { item } if matches!(**item, FieldType::Enum { .. }) => {
            "multiselect".to_string()
        }
        _ => custom_field_type_for_schema(field_schema),
    }
}

/// whether a live field of this type offers its values from a choice set.
fn takes_choices(backend_type: Option<&str>) -> bool {
    matches!(backend_type, Some("select" | "multiselect"))
}

/// the values a `select`/`multiselect` offers, in declaration order. empty for
/// every other type.
fn declared_choices(field_schema: &FieldSchema) -> &[String] {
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
fn merge_shared_field_choices(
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

/// add the `declared` values `existing` lacks to the plan for the set `name`,
/// returning them. additive: nothing the set offers is removed.
fn plan_choice_set(
    planned: &mut BTreeMap<String, PlannedChoiceSet>,
    name: &str,
    existing: Option<&ChoiceSet>,
    declared: &[String],
) -> Vec<String> {
    let offered: BTreeSet<&str> = existing
        .map(|set| set.extra_choices.iter().filter_map(choice_value).collect())
        .unwrap_or_default();
    let added: Vec<String> = declared
        .iter()
        .filter(|value| !offered.contains(value.as_str()))
        .cloned()
        .collect();
    let set = planned
        .entry(name.to_string())
        .or_insert_with(|| PlannedChoiceSet {
            name: name.to_string(),
            existing: existing.cloned(),
            missing: Vec::new(),
        });
    for value in &added {
        if !set.missing.contains(value) {
            set.missing.push(value.clone());
        }
    }
    added
}

/// a choice as netbox stores it, `[value, label]`, labelled by its value.
fn choice_entry(value: &str) -> Value {
    json!([value, value])
}

fn choice_value(entry: &Value) -> Option<&str> {
    entry.get(0).and_then(Value::as_str)
}

/// what adding them would do, worded the way `describe_custom_field_update`
/// words a property.
fn describe_added_choices(values: &[String]) -> String {
    format!("choices + {}", json!(values))
}

/// the create payload for a custom field on a native netbox model.
fn custom_field_payload(content_type: &str, field_name: &str, field_schema: &FieldSchema) -> Value {
    let field_type = native_custom_field_type(field_schema);
    let validation_regex = validation_regex_for_schema(field_schema, &field_type);
    let mut payload = Map::new();
    payload.insert("name".to_string(), Value::String(field_name.to_string()));
    payload.insert("label".to_string(), Value::String(field_name.to_string()));
    payload.insert("type".to_string(), Value::String(field_type));
    // netbox keys a custom field's object_types by the django content type
    // (`ipam.ipaddress`).
    payload.insert(
        "object_types".to_string(),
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

fn custom_object_field_payload(
    registry: &ObjectTypeRegistry,
    custom_object_type_id: u64,
    field_name: &str,
    field_schema: &FieldSchema,
    is_key: bool,
) -> Result<Value> {
    let field_type = custom_object_field_type(&field_schema.r#type);
    let mut payload = Map::new();
    payload.insert(
        "custom_object_type".to_string(),
        Value::Number(custom_object_type_id.into()),
    );
    payload.insert("name".to_string(), Value::String(field_name.to_string()));
    payload.insert("label".to_string(), Value::String(title_case(field_name)));
    payload.insert("type".to_string(), Value::String(field_type.to_string()));
    if is_key || field_schema.required {
        payload.insert("required".to_string(), Value::Bool(true));
    }
    if let Some(description) = &field_schema.description {
        payload.insert(
            "description".to_string(),
            Value::String(description.clone()),
        );
    }
    if let Some(pattern) = validation_regex_for_schema(field_schema, field_type) {
        payload.insert(
            "validation_regex".to_string(),
            Value::String(pattern.to_string()),
        );
    }

    match &field_schema.r#type {
        FieldType::Ref { target } | FieldType::ListRef { target } => {
            let target_type = TypeName::new(target);
            if registry.contains_type(&target_type) {
                let info = registry
                    .info_for(&target_type)
                    .ok_or_else(|| anyhow!("invalid target type {}", target))?;
                payload.insert("app_label".to_string(), Value::String(info.app_label));
                payload.insert("model".to_string(), Value::String(info.model));
            } else {
                let custom_name = custom_object_type_name(&target_type);
                payload.insert(
                    "app_label".to_string(),
                    Value::String(CUSTOM_OBJECT_APP_LABEL.to_string()),
                );
                payload.insert("model".to_string(), Value::String(custom_name));
            }
        }
        _ => {}
    }

    Ok(Value::Object(payload))
}

fn custom_object_field_type(field_type: &FieldType) -> &'static str {
    match field_type {
        FieldType::Text => "longtext",
        FieldType::Int => "integer",
        FieldType::Float => "decimal",
        FieldType::Bool => "boolean",
        FieldType::Date => "date",
        FieldType::Datetime => "datetime",
        FieldType::Json | FieldType::List { .. } | FieldType::Map { .. } => "json",
        FieldType::Ref { .. } => "object",
        FieldType::ListRef { .. } => "multiobject",
        FieldType::String
        | FieldType::Uuid
        | FieldType::Time
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => "text",
    }
}

fn is_404_error(err: &netbox::Error) -> bool {
    matches!(err, netbox::Error::ApiError { status: 404, .. })
}

fn is_conflict_error(err: &netbox::Error) -> bool {
    match err {
        netbox::Error::ApiError {
            status,
            message,
            body,
        } => {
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
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::is_conflict_error;

    #[test]
    fn conflict_error_detects_unique_message() {
        let err = netbox::Error::ApiError {
            status: 400,
            message: "slug: This field must be unique.".to_string(),
            body: String::new(),
        };
        assert!(is_conflict_error(&err));
    }

    #[test]
    fn conflict_error_rejects_other_status() {
        let err = netbox::Error::ApiError {
            status: 404,
            message: "site with this name already exists.".to_string(),
            body: String::new(),
        };
        assert!(!is_conflict_error(&err));
    }
}

#[cfg(test)]
mod test_normalization {
    use super::*;
    use alembic_core::{format_regex, FieldFormat, FieldSchema, Fields, Uid, Value as Typed};
    use netbox::models::ObjectType;
    use serde_json::json;

    fn resolved_ids(entries: &[(&str, u128, u64)]) -> ResolvedIds<u64> {
        let mut resolved = ResolvedIds::default();
        for &(type_name, n, id) in entries {
            resolved.insert(type_name, Uid::from_u128(n), id);
        }
        resolved
    }

    fn schema(types: Value) -> Schema {
        serde_json::from_value(json!({ "types": types })).unwrap()
    }

    /// a registry of native types, each `(app_label, model, endpoint)`.
    fn registry(types: &[(&str, &str, &str)]) -> ObjectTypeRegistry {
        ObjectTypeRegistry::from_object_types(
            types
                .iter()
                .map(|(app_label, model, endpoint)| ObjectType {
                    app_label: app_label.to_string(),
                    model: model.to_string(),
                    rest_api_endpoint: Some(endpoint.to_string()),
                    ..Default::default()
                })
                .collect(),
        )
        .unwrap()
    }

    fn uid_ref(target: &str, n: u128) -> Typed {
        Typed::Ref(Ref::new(target, Uid::from_u128(n)))
    }

    fn id_ref(target: &str, id: u64) -> Typed<BackendId> {
        Typed::Ref(Ref::new(target, BackendId::Int(id)))
    }

    fn raw(value: Value) -> JsonMap {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn a_choice_reads_as_its_value() {
        let mut status = json!({ "value": "active", "label": "Active" });
        flatten_choices(&mut status);
        assert_eq!(status, json!("active"));

        // inside a list too, and a brief is left as it is.
        let mut nested = json!([
            { "value": "a", "label": "A" },
            { "id": 5, "url": "http://localhost/api/dcim/sites/5/", "display": "FRA1" }
        ]);
        flatten_choices(&mut nested);
        assert_eq!(
            nested,
            json!([
                "a",
                { "id": 5, "url": "http://localhost/api/dcim/sites/5/", "display": "FRA1" }
            ])
        );
    }

    #[test]
    fn a_brief_or_a_bare_id_reads_as_a_ref_to_the_declared_target() {
        let registry = ObjectTypeRegistry::default();
        let brief = json!({
            "id": 5,
            "url": "http://localhost/api/dcim/sites/5/",
            "display": "FRA1"
        });
        let site = Ref::new("dcim.site", BackendId::Int(5));
        assert_eq!(read_ref("dcim.site", &brief, &registry), Some(site.clone()));
        assert_eq!(read_ref("dcim.site", &json!(5), &registry), Some(site));
        assert_eq!(read_ref("dcim.site", &json!("fra1"), &registry), None);
        assert_eq!(read_ref("dcim.site", &json!([5]), &registry), None);
    }

    #[test]
    fn a_brief_names_the_type_its_url_is_an_endpoint_of() {
        // the schema declares a device; netbox answers with a virtual machine,
        // whose id 5 is not device 5.
        let registry = registry(&[
            ("dcim", "device", "/api/dcim/devices/"),
            (
                "virtualization",
                "virtualmachine",
                "/api/virtualization/virtual-machines/",
            ),
        ]);
        let brief = json!({
            "id": 5,
            "url": "https://netbox.example.com/api/virtualization/virtual-machines/5/",
            "name": "vm01"
        });
        assert_eq!(
            read_ref("dcim.device", &brief, &registry),
            Some(Ref::new("virtualization.virtualmachine", BackendId::Int(5)))
        );

        // a url of no known endpoint leaves the declared target standing.
        let unknown = json!({ "id": 5, "url": "https://netbox.example.com/api/else/5/" });
        assert_eq!(
            read_ref("dcim.device", &unknown, &registry),
            Some(Ref::new("dcim.device", BackendId::Int(5)))
        );
    }

    #[test]
    fn a_brief_in_a_field_that_is_not_a_ref_stays_json() {
        let registry = ObjectTypeRegistry::default();
        let schema = schema(json!({
            "dcim.device": {
                "key": ["name"],
                "fields": { "name": { "type": "string" }, "meta": { "type": "json" } }
            }
        }));
        let type_schema = &schema.types["dcim.device"];
        let brief = json!({ "id": 5, "url": "http://localhost/api/dcim/sites/5/" });
        let observed = Observed::read_with(
            &Type::of("dcim.device", type_schema),
            type_schema,
            Some(BackendId::Int(1)),
            &raw(json!({ "name": "leaf01", "meta": brief, "site": brief })),
            &|target, raw| read_ref(target, raw, &registry),
        );
        // declared json, and not declared at all.
        assert_eq!(observed.fields["meta"], Typed::Json(brief.clone()));
        assert_eq!(observed.fields["site"], Typed::Json(brief));
    }

    #[test]
    fn test_interface_type_round_trips_literally() {
        let registry = ObjectTypeRegistry::default();
        let schema = schema(json!({
            "dcim.interface": {
                "key": ["name"],
                "fields": { "name": { "type": "string" }, "type": { "type": "string" } }
            }
        }));
        let type_schema = &schema.types["dcim.interface"];

        // read: a `dcim.interface` `type` stays `type`.
        let mut read = raw(json!({
            "name": "eth0",
            "type": { "value": "1000base-t", "label": "1G" }
        }));
        read.values_mut().for_each(flatten_choices);
        let observed = Observed::read_with(
            &Type::of("dcim.interface", type_schema),
            type_schema,
            Some(BackendId::Int(1)),
            &read,
            &|target, raw| read_ref(target, raw, &registry),
        );
        assert_eq!(observed.fields["type"], Typed::str("1000base-t"));
        assert!(!observed.fields.contains_key("if_type"));

        // write: it goes back out under its own name, with no `if_type` remap.
        let fields: Fields = Fields::from([
            ("name".to_string(), Typed::str("eth0")),
            ("type".to_string(), Typed::str("1000base-t")),
        ]);
        let body = build_request_body(
            &TypeName::new("dcim.interface"),
            type_schema,
            &fields,
            &ResolvedIds::default(),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &registry,
        )
        .unwrap();
        assert_eq!(body.get("type").unwrap(), &json!("1000base-t"));
        assert!(body.get("if_type").is_none());
    }

    #[test]
    fn a_body_carries_the_key_fields_and_resolves_each_ref() {
        let schema = schema(json!({
            "dcim.interface": {
                "key": ["device", "name"],
                "fields": {
                    "device": { "type": "ref", "target": "dcim.device" },
                    "name": { "type": "string" },
                    "mtu": { "type": "int" }
                }
            }
        }));
        let fields: Fields = Fields::from([
            ("device".to_string(), uid_ref("dcim.device", 1)),
            ("name".to_string(), Typed::str("eth0")),
            ("mtu".to_string(), Typed::int(9000)),
        ]);
        let body = build_request_body(
            &TypeName::new("dcim.interface"),
            &schema.types["dcim.interface"],
            &fields,
            &resolved_ids(&[("dcim.device", 1, 42)]),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &ObjectTypeRegistry::default(),
        )
        .unwrap();
        assert_eq!(body, json!({ "device": 42, "name": "eth0", "mtu": 9000 }));
    }

    #[test]
    fn a_body_refuses_a_ref_whose_target_has_no_backend_id() {
        let schema = schema(json!({
            "dcim.interface": {
                "key": ["name"],
                "fields": {
                    "name": { "type": "string" },
                    "device": { "type": "ref", "target": "dcim.device" }
                }
            }
        }));
        let fields: Fields = Fields::from([
            ("name".to_string(), Typed::str("eth0")),
            ("device".to_string(), uid_ref("dcim.device", 1)),
        ]);
        // the uid is bound, but under another type.
        let err = build_request_body(
            &TypeName::new("dcim.interface"),
            &schema.types["dcim.interface"],
            &fields,
            &resolved_ids(&[("dcim.site", 1, 42)]),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &ObjectTypeRegistry::default(),
        )
        .unwrap_err();
        assert!(is_missing_ref_error(err.as_ref()), "{err}");
    }

    #[test]
    fn test_build_request_body_passes_null_ref_through_to_clear_it() {
        let schema = schema(json!({
            "dcim.device": {
                "key": ["name"],
                "fields": {
                    "name": { "type": "string" },
                    "rack": { "type": "ref", "target": "dcim.rack", "nullable": true }
                }
            }
        }));
        let fields: Fields = Fields::from([("rack".to_string(), Typed::Null)]);

        let body = build_request_body(
            &TypeName::new("dcim.device"),
            &schema.types["dcim.device"],
            &fields,
            &ResolvedIds::default(),
            &BTreeSet::new(),
            &BTreeSet::new(),
            &ObjectTypeRegistry::default(),
        )
        .unwrap();
        assert_eq!(body.get("rack").unwrap(), &json!(null));
    }

    #[test]
    fn test_build_request_body_null_custom_field_clears_via_custom_data() {
        let schema = schema(json!({
            "dcim.device": {
                "key": ["name"],
                "fields": {
                    "name": { "type": "string" },
                    "owner": { "type": "ref", "target": "dcim.device", "nullable": true }
                }
            }
        }));
        let fields: Fields = Fields::from([("owner".to_string(), Typed::Null)]);

        let body = build_request_body(
            &TypeName::new("dcim.device"),
            &schema.types["dcim.device"],
            &fields,
            &ResolvedIds::default(),
            &BTreeSet::from(["owner".to_string()]),
            &BTreeSet::from(["custom-fields".to_string()]),
            &ObjectTypeRegistry::default(),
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
    fn test_encode_generic_fk_split() {
        // an ip address's `assigned_object` is written as a split
        // `assigned_object_type` / `assigned_object_id` pair.
        let registry = ObjectTypeRegistry::default();
        let resolved = resolved_ids(&[("dcim.interface", 1, 42)]);
        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "assigned_object",
            netbox::GenericFkEncoding::Split,
            &uid_ref("dcim.interface", 1),
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(
            body.get("assigned_object_type").unwrap(),
            &json!("dcim.interface")
        );
        assert_eq!(body.get("assigned_object_id").unwrap(), &json!(42));
    }

    #[test]
    fn a_generic_fk_takes_its_content_type_from_the_ref_it_holds() {
        // one uid bound under two types: the ref says which object it means,
        // and each entry of a list says so for itself.
        let registry = ObjectTypeRegistry::default();
        let resolved = resolved_ids(&[
            ("dcim.interface", 1, 42),
            ("virtualization.vminterface", 1, 7),
            ("dcim.frontport", 2, 1000),
        ]);

        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "assigned_object",
            netbox::GenericFkEncoding::Split,
            &uid_ref("virtualization.vminterface", 1),
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(
            Value::Object(body),
            json!({
                "assigned_object_type": "virtualization.vminterface",
                "assigned_object_id": 7
            })
        );

        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "a_terminations",
            netbox::GenericFkEncoding::NestedList,
            &Typed::List(vec![
                uid_ref("dcim.interface", 1),
                uid_ref("dcim.frontport", 2),
            ]),
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(
            body.get("a_terminations").unwrap(),
            &json!([
                {"object_type": "dcim.interface", "object_id": 42},
                {"object_type": "dcim.frontport", "object_id": 1000}
            ])
        );
    }

    #[test]
    fn a_generic_fk_that_is_not_a_ref_is_refused() {
        let registry = ObjectTypeRegistry::default();
        let resolved = ResolvedIds::<u64>::default();
        let mut body = Map::new();
        let err = encode_generic_fk(
            &mut body,
            "assigned_object",
            netbox::GenericFkEncoding::Split,
            &Typed::str("eth0"),
            &resolved,
            &registry,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("assigned_object must be a ref"), "{err}");

        let err = encode_generic_fk(
            &mut body,
            "a_terminations",
            netbox::GenericFkEncoding::NestedList,
            &uid_ref("dcim.interface", 1),
            &resolved,
            &registry,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("expected a list of refs"), "{err}");
    }

    #[test]
    fn test_encode_generic_fk_null_clears() {
        // a null generic fk clears: both split components null, the nested field
        // null, or an empty array for a nested list.
        let registry = ObjectTypeRegistry::default();
        let resolved = ResolvedIds::<u64>::default();

        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "assigned_object",
            netbox::GenericFkEncoding::Split,
            &Typed::Null,
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(body.get("assigned_object_type").unwrap(), &json!(null));
        assert_eq!(body.get("assigned_object_id").unwrap(), &json!(null));

        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "scope",
            netbox::GenericFkEncoding::Nested,
            &Typed::Null,
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(body.get("scope").unwrap(), &json!(null));

        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "a_terminations",
            netbox::GenericFkEncoding::NestedList,
            &Typed::Null,
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(body.get("a_terminations").unwrap(), &json!([]));
    }

    #[test]
    fn test_encode_generic_fk_nested_list() {
        // a cable's terminations are written as an array of nested
        // `{ object_type, object_id }`.
        let registry = ObjectTypeRegistry::default();
        let resolved = resolved_ids(&[("dcim.interface", 1, 42), ("dcim.interface", 2, 1000)]);
        let mut body = Map::new();
        encode_generic_fk(
            &mut body,
            "a_terminations",
            netbox::GenericFkEncoding::NestedList,
            &Typed::List(vec![
                uid_ref("dcim.interface", 2),
                uid_ref("dcim.interface", 1),
            ]),
            &resolved,
            &registry,
        )
        .unwrap();
        assert_eq!(
            body.get("a_terminations").unwrap(),
            &json!([
                {"object_type": "dcim.interface", "object_id": 1000},
                {"object_type": "dcim.interface", "object_id": 42}
            ])
        );
    }

    /// a schema declaring `dcim.interface` and `dcim.site`, each keyed on `name`.
    fn generic_targets() -> Schema {
        let named = json!({ "key": ["name"], "fields": { "name": { "type": "string" } } });
        schema(json!({ "dcim.interface": named, "dcim.site": named }))
    }

    #[test]
    fn test_take_generic_fks_nested_list() {
        // a cable termination read back as `{ object_type, object_id }` is a ref
        // to that interface.
        let registry = ObjectTypeRegistry::default();
        let mut attrs = raw(json!({
            "a_terminations": [{ "object_type": "dcim.interface", "object_id": 1 }]
        }));
        let taken = take_generic_fks(
            &mut attrs,
            &TypeName::new("dcim.cable"),
            &generic_targets(),
            &registry,
        );
        assert_eq!(
            taken,
            vec![(
                "a_terminations".to_string(),
                Typed::List(vec![id_ref("dcim.interface", 1)])
            )]
        );
        assert!(attrs.get("a_terminations").is_none());
    }

    #[test]
    fn test_take_generic_fks_split() {
        // a prefix's split `scope_type` / `scope_id` is a ref to that site, and
        // the wire fields are removed in favor of the `scope` ref.
        let registry = ObjectTypeRegistry::default();
        let mut attrs = raw(json!({
            "scope_type": "dcim.site",
            "scope_id": 3,
            "scope": { "id": 3, "url": "http://localhost/api/dcim/sites/3/", "name": "FRA1" }
        }));
        let taken = take_generic_fks(
            &mut attrs,
            &TypeName::new("ipam.prefix"),
            &generic_targets(),
            &registry,
        );
        assert_eq!(taken, vec![("scope".to_string(), id_ref("dcim.site", 3))]);
        assert!(attrs.is_empty());
    }

    #[test]
    fn a_generic_fk_to_a_type_the_schema_does_not_declare_is_dropped() {
        let registry = ObjectTypeRegistry::default();
        let mut attrs = raw(json!({
            "scope_type": "dcim.region",
            "scope_id": 3,
            "scope": { "id": 3, "url": "http://localhost/api/dcim/regions/3/" }
        }));
        let taken = take_generic_fks(
            &mut attrs,
            &TypeName::new("ipam.prefix"),
            &generic_targets(),
            &registry,
        );
        assert!(taken.is_empty());
        // nothing of it is left to be read as an ordinary field.
        assert!(attrs.is_empty());

        // in a list, only the entries of undeclared types go.
        let mut attrs = raw(json!({
            "a_terminations": [
                { "object_type": "dcim.interface", "object_id": 1 },
                { "object_type": "circuits.circuittermination", "object_id": 9 }
            ]
        }));
        let taken = take_generic_fks(
            &mut attrs,
            &TypeName::new("dcim.cable"),
            &generic_targets(),
            &registry,
        );
        assert_eq!(
            taken,
            vec![(
                "a_terminations".to_string(),
                Typed::List(vec![id_ref("dcim.interface", 1)])
            )]
        );
    }

    #[test]
    fn test_query_from_key() {
        let key = Key(Fields::from([
            ("name".to_string(), Typed::str("leaf01")),
            ("site".to_string(), uid_ref("dcim.site", 1)),
        ]));
        let resolved = resolved_ids(&[("dcim.site", 1, 5)]);

        let query = query_from_key(&key, &resolved).unwrap();
        let json = serde_json::to_value(&query).unwrap();
        let pairs = json.as_array().unwrap();
        assert_eq!(pairs.len(), 2);
        assert!(pairs.iter().any(|p| p == &json!(["name", "leaf01"])));
        assert!(pairs.iter().any(|p| p == &json!(["site", "5"])));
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
        let mac = format_regex(&FieldFormat::Mac);
        let enum_values = vec!["core".to_string(), "edge".to_string()];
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
                Some(mac.to_string()),
            ),
            // core checks an `ip_address`-typed value as a plain string, so any
            // regex here would reject values alembic's own validator accepts.
            (field_schema(FieldType::IpAddress, None), "text", None),
            (
                with_format(FieldType::Mac, Some("^[A-Z]{3}$"), FieldFormat::Mac),
                "text",
                Some("^[A-Z]{3}$".to_string()),
            ),
            (field_schema(FieldType::Float, None), "decimal", None),
            (field_schema(FieldType::Text, None), "longtext", None),
            // `longtext` is still text, so a declared pattern still constrains it.
            (
                field_schema(FieldType::Text, Some("^[A-Z]{3}$")),
                "longtext",
                Some("^[A-Z]{3}$".to_string()),
            ),
            // netbox enforces a regex on text only: the choices are the constraint.
            (
                field_schema(
                    FieldType::Enum {
                        values: enum_values.clone(),
                    },
                    Some("^[a-z]+$"),
                ),
                "select",
                None,
            ),
            (
                field_schema(
                    FieldType::List {
                        item: Box::new(FieldType::Enum {
                            values: enum_values,
                        }),
                    },
                    Some("^[a-z]+$"),
                ),
                "multiselect",
                None,
            ),
        ];
        // netbox flattens every one of these to `text`, so the regex is the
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
        for (schema, netbox_type, regex) in cases {
            let payload = custom_field_payload("dcim.device", "f", &schema);
            assert_eq!(
                payload.get("type").unwrap(),
                &json!(netbox_type),
                "{schema:?}"
            );
            assert_eq!(
                payload.get("validation_regex"),
                regex.map(Value::from).as_ref(),
                "{schema:?}"
            );
        }
        // the two provisioning paths agree on the types both can express.
        for r#type in [FieldType::Float, FieldType::Text] {
            assert_eq!(
                custom_field_payload("dcim.device", "f", &field_schema(r#type.clone(), None))
                    .get("type")
                    .unwrap(),
                &json!(custom_object_field_type(&r#type)),
            );
        }
    }

    #[test]
    fn test_custom_object_field_payload_guards_pattern_by_type() {
        let registry = ObjectTypeRegistry::default();
        let payload = custom_object_field_payload(
            &registry,
            7,
            "asset_tag",
            &field_schema(FieldType::String, Some("^[A-Z]{3}$")),
            false,
        )
        .unwrap();
        assert_eq!(
            payload.get("validation_regex").unwrap(),
            &json!("^[A-Z]{3}$")
        );

        let payload = custom_object_field_payload(
            &registry,
            7,
            "meta",
            &field_schema(FieldType::Json, Some("^[A-Z]{3}$")),
            false,
        )
        .unwrap();
        assert_eq!(payload.get("type").unwrap(), &json!("json"));
        assert!(payload.get("validation_regex").is_none());
    }
}
