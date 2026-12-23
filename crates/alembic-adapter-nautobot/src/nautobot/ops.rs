use super::mapping::{build_tag_inputs, custom_field_type_for_schema, tags_from_value};
use super::registry::ObjectTypeRegistry;
use super::NautobotAdapter;
use alembic_adapter_netbox_common::custom_fields::{
    declared_choices, CustomFieldBackend, CustomFieldPlanner, NativeFields, NewCustomField,
    PlannedFieldUpdate,
};
use alembic_adapter_netbox_common::{applied_op, created_ids, known_id};
use alembic_adapter_sdk::apply_retry::{is_missing_ref_error, RetryApplyDriver};
use alembic_adapter_sdk::{AppliedOp, ApplyReport, BackendId, Op, ProvisionReport, StateMappings};
use alembic_core::{
    key_string, FieldSchema, FieldType, JsonMap, Key, Schema, TypeName, TypeSchema, Uid,
};
use alembic_engine::{
    apply_journaled, build_key_from_schema, describe_missing_refs, query_filters_from_key,
    resolve_nested_ref_uid, resolve_ref_keyed_identity, resolved_ids_identity,
    state_mappings_from_state, Adapter, ApplyDriver, Emitter, ObservedState, Observer, RawNode,
    ResolvedIds,
};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use nautobot::{BulkDelete, BulkUpdate, QueryBuilder, Resource};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// creates or updates of one type sent in one bulk request. the client gives up on an answer
/// after 30 s, and 25 of the slowest type measured, cables, take 4 s to create.
const BULK_WRITE_SIZE: usize = 25;
/// deletes of one type sent in one bulk request. what hangs off an object is deleted with it,
/// so these take longer: 11 s for 10 devices with 48 interfaces each.
const BULK_DELETE_SIZE: usize = 10;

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

/// the nautobot uuids bound in state for one type. an empty vec means the type
/// has no bindings and can be skipped. `None` means at least one binding is not
/// a uuid, so the caller must fall back to the full listing.
fn bound_uuids(
    state_store: &alembic_engine::StateStore,
    type_name: &TypeName,
) -> Option<Vec<String>> {
    let Some(bound) = state_store.backend_ids().get(type_name) else {
        return Some(Vec::new());
    };
    bound.keys().map(string_id).collect()
}

fn string_id(id: &BackendId) -> Option<String> {
    match id {
        BackendId::String(id) => Some(id.clone()),
        BackendId::Int(_) => None,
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
        let mut mappings = state_mappings_from_state(state_store);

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

        let mut checked = Vec::new();
        for type_name in requested {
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
                .then(|| bound_uuids(state_store, &type_name))
                .flatten();
            if bound.as_ref().is_some_and(|ids| ids.is_empty()) {
                continue;
            }
            let client = Arc::clone(&self.client);

            tasks.push(tokio::spawn(async move {
                let resource: Resource<Value> = client.resource(info.endpoint.clone());
                let objects = match &bound {
                    Some(ids) => {
                        const CHUNK: usize = 100;
                        let mut objects = Vec::new();
                        for chunk in ids.chunks(CHUNK) {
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
                let (backend_id, attrs) = extract_attrs(object, &tag_names)?;
                raw.push(RawNode {
                    type_name: type_name.clone(),
                    backend_id: BackendId::String(backend_id),
                    attrs,
                });
            }
        }

        let observed = resolve_ref_keyed_identity(
            &raw,
            schema,
            &mut mappings,
            |node, type_schema, mappings| {
                let mut attrs = node.attrs.clone();
                normalize_attrs(&mut attrs, type_schema, schema, &registry, mappings);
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
        let mut resolved = resolved_ids_identity(state);
        // nautobot ids are uuids, so a ref to an object state binds to an integer is refused
        resolved.retain(|id| matches!(id, BackendId::String(_)));

        for op in ops {
            if let Op::Create { uid, type_name, .. } = op {
                resolved.remove(type_name.as_str(), uid);
            }
        }

        let mut created_tags = Vec::new();
        let mut missing_tags = tag_content_types(ops, &registry)?;
        if !missing_tags.is_empty() {
            let existing = self.client.fetch_tags().await?;
            missing_tags.retain(|tag, _| !existing.contains(tag));
            if !missing_tags.is_empty() {
                created_tags = self.create_tags(&missing_tags).await?;
            }
        }

        struct Driver<'a> {
            adapter: &'a NautobotAdapter,
            resolved: ResolvedIds,
            registry: &'a ObjectTypeRegistry,
            schema: &'a Schema,
            custom_fields_by_type: &'a BTreeMap<String, BTreeSet<String>>,
            /// a bulk create nautobot may have saved but did not confirm. sending its ops
            /// again could make each object twice, so the next op fails with this instead.
            unconfirmed: Option<anyhow::Error>,
        }

        impl Driver<'_> {
            fn resource(&self, type_name: &TypeName) -> Result<Resource<Value>> {
                let info = self
                    .registry
                    .info_for(type_name)
                    .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
                Ok(self.adapter.client.resource(info.endpoint))
            }

            fn bodies(&self, ops: &[Op]) -> Result<Vec<Value>> {
                ops.iter()
                    .map(|op| {
                        write_body(
                            op,
                            &self.resolved,
                            self.registry,
                            self.schema,
                            self.custom_fields_by_type,
                        )
                        .map(|(_, _, body)| body)
                    })
                    .collect()
            }

            fn known_ids(&self, ops: &[Op]) -> Result<Vec<String>> {
                let id = |op: &Op| {
                    let mapped = self.resolved.get(op.type_name().as_str(), &op.uid());
                    known_id(op, mapped, string_id)
                        .ok_or_else(|| anyhow!("an op in the batch has no known backend id"))
                };
                ops.iter().map(id).collect()
            }

            /// nautobot saves a bulk create in one transaction and answers in request order.
            async fn create_batch(
                &mut self,
                type_name: &TypeName,
                ops: &[Op],
            ) -> Result<Vec<String>> {
                let bodies = self.bodies(ops)?;
                let created = match self.resource(type_name)?.bulk_create(&bodies).await {
                    Ok(created) => {
                        created_ids(&created, ops.len(), |id| id.as_str().map(str::to_string))
                    }
                    Err(err) if is_refusal(&err) => return Err(err.into()),
                    Err(err) => Err(err.into()),
                };
                created.map_err(|err| {
                    let unconfirmed = format!(
                        "nautobot did not confirm a bulk create of {} {type_name} objects and may have saved them; make a new plan rather than re-run this one",
                        ops.len()
                    );
                    self.unconfirmed = Some(err.context(unconfirmed));
                    anyhow!("the create is not confirmed")
                })
            }

            /// nautobot updates the objects it finds in one transaction and answers with
            /// them in its own order. one it does not find is only missing from the answer.
            async fn update_batch(&self, type_name: &TypeName, ops: &[Op]) -> Result<Vec<String>> {
                let ids = self.known_ids(ops)?;
                let updates: Vec<_> = ids
                    .iter()
                    .zip(self.bodies(ops)?)
                    .map(|(id, body)| BulkUpdate::new(id, body))
                    .collect();
                let updated = self.resource(type_name)?.bulk_patch(&updates).await?;
                let mut answered: Vec<&str> = updated
                    .iter()
                    .filter_map(|object| object.get("id")?.as_str())
                    .collect();
                let mut sent: Vec<&str> = ids.iter().map(String::as_str).collect();
                answered.sort_unstable();
                sent.sort_unstable();
                if answered != sent {
                    return Err(anyhow!("a bulk update of {type_name} left objects out"));
                }
                Ok(ids)
            }
        }

        #[async_trait]
        impl RetryApplyDriver for Driver<'_> {
            type Error = anyhow::Error;

            async fn apply_non_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                if let Some(err) = self.unconfirmed.take() {
                    return Err(err);
                }
                match op {
                    Op::Create { .. } => self
                        .adapter
                        .apply_create(
                            op,
                            &mut self.resolved,
                            self.registry,
                            self.schema,
                            self.custom_fields_by_type,
                        )
                        .await
                        .map(|(backend_id, adopted)| AppliedOp {
                            uid: op.uid(),
                            type_name: op.type_name().clone(),
                            backend_id: Some(BackendId::String(backend_id)),
                            adopted,
                        }),
                    Op::Update { .. } => self
                        .adapter
                        .apply_update(
                            op,
                            &self.resolved,
                            self.registry,
                            self.schema,
                            self.custom_fields_by_type,
                        )
                        .await
                        .map(|backend_id| AppliedOp {
                            uid: op.uid(),
                            type_name: op.type_name().clone(),
                            backend_id: Some(BackendId::String(backend_id)),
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
                    Some(Op::Create { type_name, .. }) => self.create_batch(type_name, ops).await?,
                    Some(Op::Update { type_name, .. }) => self.update_batch(type_name, ops).await?,
                    Some(Op::Delete { .. }) | None => {
                        return Err(anyhow!("a batch holds creates or updates"))
                    }
                };
                let applied: Vec<_> = ops
                    .iter()
                    .zip(ids)
                    .map(|(op, id)| applied_op(op, Some(BackendId::String(id))))
                    .collect();
                self.record_applied(&applied);
                Ok(applied)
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
                describe_missing_refs(pending, self.schema, &self.resolved)
            }

            async fn apply_delete(&mut self, op: &Op) -> Result<AppliedOp> {
                let Op::Delete {
                    uid,
                    type_name,
                    key,
                    backend_id,
                    ..
                } = op
                else {
                    return Err(anyhow!("expected delete op"));
                };
                let info = self
                    .registry
                    .info_for(type_name)
                    .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
                let id = if let Some(BackendId::String(id)) = backend_id {
                    id.clone()
                } else if let Some(BackendId::String(id)) =
                    self.resolved.get(type_name.as_str(), uid)
                {
                    id.clone()
                } else {
                    let type_schema = self
                        .schema
                        .types
                        .get(type_name.as_str())
                        .ok_or_else(|| anyhow!("missing schema for {}", type_name))?;
                    self.adapter
                        .lookup_backend_id(type_name, &info, type_schema, key, &self.resolved)
                        .await
                        .and_then(|found| {
                            found.ok_or_else(|| {
                                anyhow!("{} not found for key {}", type_name, key_string(key))
                            })
                        })
                        .with_context(|| {
                            format!("resolve backend id for delete: {}", key_string(key))
                        })?
                };
                let resource: Resource<Value> = self.adapter.client.resource(info.endpoint.clone());
                match resource.delete(&id).await {
                    Ok(_) => {}
                    Err(err) if is_404_error(&err) => {
                        tracing::warn!(type_name = %type_name, "object already deleted");
                    }
                    Err(err) => return Err(err.into()),
                }
                Ok(applied_op(op, None))
            }

            fn delete_batch_size(&self) -> usize {
                BULK_DELETE_SIZE
            }

            // nautobot applies a bulk delete all or nothing, and passes over an object that
            // is already gone
            async fn apply_delete_batch(&mut self, ops: &[Op]) -> Result<Vec<AppliedOp>> {
                let Some(op) = ops.first() else {
                    return Ok(Vec::new());
                };
                let ids = self.known_ids(ops)?;
                let ids: Vec<_> = ids.into_iter().map(BulkDelete::new).collect();
                self.resource(op.type_name())?.bulk_delete(&ids).await?;
                Ok(ops.iter().map(|op| applied_op(op, None)).collect())
            }
        }

        let mut driver = Driver {
            adapter: self,
            resolved,
            registry: &registry,
            schema,
            custom_fields_by_type: &custom_fields_by_type,
            unconfirmed: None,
        };
        let mut report = apply_journaled(state, "nautobot", ops, &mut driver).await?;
        report.provision.created_tags = created_tags;
        Ok(report)
    }

    async fn ensure_schema(&self, schema: &Schema) -> Result<ProvisionReport> {
        let plan = self.plan_custom_fields(schema).await?;

        let mut created_fields = Vec::new();
        for NewCustomField {
            type_name,
            field_name,
            field_schema,
        } in plan.missing
        {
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
        for (update, missing_choices) in &plan.updates {
            if let Some(patch) = &update.patch {
                custom_fields.patch(&update.field_id, patch).await?;
            }
            if !missing_choices.is_empty() {
                self.create_custom_field_choices(&update.field_id, missing_choices)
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
                .map(|field| format!("{}.{}", field.type_name, field.field_name))
                .collect(),
            updated_fields: plan
                .updates
                .iter()
                .flat_map(|(update, _)| update.declarations.iter().cloned())
                .collect(),
            ..Default::default()
        }))
    }
}

impl Adapter for NautobotAdapter {}

/// what a provision has to do to the declared custom fields: create the ones the
/// backend lacks, converge the ones it has.
struct CustomFieldPlan<'a> {
    missing: Vec<NewCustomField<'a>>,
    updates: Vec<(PlannedFieldUpdate<String>, WeightedChoices)>,
}

/// the declared choices a field does not offer yet, each with the weight it gets.
type WeightedChoices = Vec<(String, usize)>;

const CUSTOM_FIELDS: CustomFieldBackend = CustomFieldBackend {
    name: "nautobot",
    // nautobot 2.x identifies a custom field by `key`, not `name`: the writable
    // serializer has no `name`, so sending it lets nautobot derive `key` from
    // `label` (slugified), and a non-slug field name then never matches the
    // `field.key` the read/detect/write paths key on.
    identity: "key",
    content_types: "content_types",
    field_type: nautobot_custom_field_type,
};

impl NautobotAdapter {
    /// read the live schema and compute which declared custom fields the backend
    /// lacks and which of the ones it has diverge from their declaration.
    /// read-only: shared by `ensure_schema` (which then writes them) and
    /// `preview_schema` (which only reports them), so the decision never drifts
    /// between preview and apply.
    async fn plan_custom_fields<'a>(&self, schema: &'a Schema) -> Result<CustomFieldPlan<'a>> {
        let registry: ObjectTypeRegistry = self.client.fetch_object_types().await?;
        let custom_fields_by_type = self.client.fetch_custom_field_defs().await?;
        let mut planner = CustomFieldPlanner::new(CUSTOM_FIELDS, &custom_fields_by_type);
        let mut missing = Vec::new();

        for (type_name, type_schema) in &schema.types {
            let type_name = TypeName::new(type_name);
            let info = registry
                .info_for(&type_name)
                .ok_or_else(|| anyhow!("unsupported type {}", type_name))?;
            let native_fields = native_fields_for_type(self, &info, type_schema).await?;
            missing.extend(planner.declare(
                &type_name,
                &info.endpoint,
                &type_schema.fields,
                &native_fields,
            )?);
        }
        let shared_fields = planner.into_shared();

        // one read for every field's choices, and only when a declaration that
        // landed on an existing field carries any: a model without enums must not
        // cost a request.
        let current_choices = if shared_fields
            .iter()
            .any(|shared| !shared.choices.is_empty())
        {
            self.client.fetch_custom_field_choices().await?
        } else {
            BTreeMap::new()
        };

        let mut updates = Vec::new();
        for shared in shared_fields {
            let choices = missing_choices(&shared.choices, current_choices.get(&shared.id));
            let added: Vec<String> = choices.iter().map(|(value, _)| value.clone()).collect();
            updates.extend(shared.update(&added).map(|update| (update, choices)));
        }

        Ok(CustomFieldPlan { missing, updates })
    }

    async fn apply_create(
        &self,
        op: &Op,
        resolved: &mut ResolvedIds,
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
        let (info, type_schema, body) =
            write_body(op, resolved, registry, schema, custom_fields_by_type)?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let response: Value = match resource.create(&body).await {
            Ok(response) => response,
            Err(err) if is_conflict_error(&err) => {
                if let Some(existing) = self
                    .lookup_backend_id(type_name, &info, type_schema, &desired.key, resolved)
                    .await?
                {
                    resolved.insert(type_name.as_str(), uid, BackendId::String(existing.clone()));
                    return Ok((existing, true));
                }
                return Err(err.into());
            }
            Err(err) => return Err(err.into()),
        };
        let backend_id = response
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("create {} returned no id", type_name))?
            .to_string();
        resolved.insert(
            type_name.as_str(),
            uid,
            BackendId::String(backend_id.clone()),
        );
        Ok((backend_id, false))
    }

    async fn apply_update(
        &self,
        op: &Op,
        resolved: &ResolvedIds,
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
            } => {
                let id = match backend_id {
                    Some(BackendId::String(id)) => Some(id.clone()),
                    Some(_) => return Err(anyhow!("nautobot requires string backend id")),
                    None => None,
                };
                (*uid, type_name, desired, id)
            }
            _ => return Err(anyhow!("expected update operation")),
        };
        let (info, type_schema, body) =
            write_body(op, resolved, registry, schema, custom_fields_by_type)?;
        let id = if let Some(id) = backend_id {
            id
        } else if let Some(BackendId::String(id)) = resolved.get(type_name.as_str(), &uid) {
            id.clone()
        } else {
            self.lookup_backend_id(type_name, &info, type_schema, &desired.key, resolved)
                .await
                .and_then(|found| {
                    found.ok_or_else(|| {
                        anyhow!(
                            "{} not found for key {}",
                            type_name,
                            key_string(&desired.key)
                        )
                    })
                })
                .with_context(|| format!("resolve backend id for {}", type_name))?
        };
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let _response = resource.patch(&id, &body).await?;
        Ok(id)
    }

    /// list the endpoint and return the backend id of the object whose key matches,
    /// or `None` when no such object exists. used to recover from a create conflict.
    /// a key matching several backend objects is an error naming the count:
    /// alembic never picks among same-key objects.
    async fn lookup_backend_id(
        &self,
        type_name: &TypeName,
        info: &super::registry::ObjectTypeInfo,
        type_schema: &TypeSchema,
        key: &Key,
        resolved: &ResolvedIds,
    ) -> Result<Option<String>> {
        let query = query_from_key(type_schema, key, resolved)?;
        let resource: Resource<Value> = self.client.resource(info.endpoint.clone());
        let page = resource.list(Some(query)).await?;
        if page.count > 1 {
            return Err(anyhow!(
                "{} backend objects match the {} key {}; alembic cannot pick one, so \
                 resolve the collision or key the type the way the backend scopes uniqueness",
                page.count,
                type_name,
                alembic_core::key_string(key)
            ));
        }
        let Some(item) = page.results.into_iter().next() else {
            return Ok(None);
        };
        let id = item
            .get("id")
            .and_then(Value::as_str)
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow!("{} lookup missing id", type_name))?;
        Ok(Some(id))
    }

    /// creates each tag for the content types it is given, and returns the tags
    /// this call created. a tag that lost the race and already existed is not one
    /// of them.
    async fn create_tags(&self, tags: &BTreeMap<String, BTreeSet<String>>) -> Result<Vec<String>> {
        let resource = self.client.extras().tags();
        let mut created = Vec::new();
        for (tag, content_types) in tags {
            let payload = serde_json::json!({
                "name": tag,
                "content_types": content_types,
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
        field_name: &str,
        field_schema: &FieldSchema,
    ) -> Result<bool> {
        let payload = CUSTOM_FIELDS.create_payload(type_name.as_str(), field_name, field_schema);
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
fn nautobot_custom_field_type(field_schema: &FieldSchema) -> String {
    match &field_schema.r#type {
        FieldType::Enum { .. } => "select".to_string(),
        FieldType::List { item } if matches!(**item, FieldType::Enum { .. }) => {
            "multi-select".to_string()
        }
        _ => custom_field_type_for_schema(field_schema),
    }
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

fn has_unnamed_tag(object: &Value) -> bool {
    object
        .get("tags")
        .and_then(Value::as_array)
        .is_some_and(|tags| {
            tags.iter()
                .any(|tag| tag.is_object() && tag.get("name").is_none())
        })
}

/// `tags` with each brief nautobot returned replaced by its name from `tag_names`.
fn name_tag_briefs(tags: Value, tag_names: &BTreeMap<String, String>) -> Value {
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

fn extract_attrs(value: Value, tag_names: &BTreeMap<String, String>) -> Result<(String, JsonMap)> {
    let Value::Object(mut map) = value else {
        return Err(anyhow!("expected object payload"));
    };
    let backend_id = map
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("missing id in payload"))?
        .to_string();
    let custom_fields = map.remove("custom_fields");
    let tags = map.remove("tags");
    map.remove("id");
    map.remove("url");
    map.remove("display");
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

fn normalize_attrs(
    attrs: &mut JsonMap,
    type_schema: &TypeSchema,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
    mappings: &StateMappings,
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

fn normalize_value(
    value: Value,
    target_hint: Option<&str>,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
    mappings: &StateMappings,
) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| normalize_value(item, target_hint, schema, registry, mappings))
                .collect(),
        ),
        Value::Object(map) => {
            if let Some(id) = map.get("id").and_then(Value::as_str) {
                // resolve the nested brief back to its canonical uid via recorded
                // mappings or the target's key fields.
                if let Some(uid) = resolve_ref_uid(&map, target_hint, schema, registry, mappings) {
                    return Value::String(uid.to_string());
                }
                // if it looks like a resource summary but isn't managed by us,
                // fall back to the ID string to match desired state UUIDs.
                if map.contains_key("url") || map.contains_key("object_type") {
                    return Value::String(id.to_string());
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
        Value::String(id) => match target_hint
            .and_then(|target| mappings.uid_for(target, &BackendId::String(id.clone())))
        {
            Some(uid) => Value::String(uid.to_string()),
            None => Value::String(id),
        },
        other => other,
    }
}

/// resolve a nested reference brief to its canonical uid, binding nautobot's
/// endpoints to the shared engine resolver.
fn resolve_ref_uid(
    map: &Map<String, Value>,
    target_hint: Option<&str>,
    schema: &Schema,
    registry: &ObjectTypeRegistry,
    mappings: &StateMappings,
) -> Option<Uid> {
    resolve_nested_ref_uid(
        map,
        target_hint,
        schema,
        |type_name, backend_id| mappings.uid_for(type_name, backend_id),
        |url| registry.type_name_for_endpoint(url).map(str::to_string),
    )
}

/// the type's registry entry and schema, and the request body for a create or update.
fn write_body<'a>(
    op: &Op,
    resolved: &ResolvedIds,
    registry: &ObjectTypeRegistry,
    schema: &'a Schema,
    custom_fields_by_type: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(super::registry::ObjectTypeInfo, &'a TypeSchema, Value)> {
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
        .get(info.type_name.as_str())
        .cloned()
        .unwrap_or_default();
    let body = build_request_body(type_schema, &desired.attrs, resolved, &custom_fields)?;
    Ok((info, type_schema, body))
}

fn build_request_body(
    type_schema: &TypeSchema,
    attrs: &JsonMap,
    resolved: &ResolvedIds,
    custom_fields: &BTreeSet<String>,
) -> Result<Value> {
    let mut body = Map::new();
    let mut custom = Map::new();

    for (key, value) in attrs.iter() {
        if key == "tags" {
            let tags = tags_from_value(value)?;
            let tag_inputs = build_tag_inputs(&tags);
            body.insert(key.clone(), Value::Array(tag_inputs));
            continue;
        }

        let field_schema = type_schema
            .fields
            .get(key)
            .ok_or_else(|| anyhow!("missing schema for field {key}"))?;
        // a null clears the field
        let encoded = if value.is_null() {
            Value::Null
        } else {
            resolve_value_for_type(&field_schema.r#type, value.clone(), resolved)?
        };

        if custom_fields.contains(key) {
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

fn resolve_value_for_type(
    field_type: &alembic_core::FieldType,
    value: Value,
    resolved: &ResolvedIds,
) -> Result<Value> {
    alembic_engine::resolve_value_for_type(field_type, value, resolved, |id| serde_json::json!(id))
}

fn query_from_key(
    type_schema: &TypeSchema,
    key: &Key,
    resolved: &ResolvedIds,
) -> Result<QueryBuilder> {
    let mut query = QueryBuilder::new();
    for (field, value) in query_filters_from_key(type_schema, key, resolved)? {
        query = query.filter(field, value);
    }
    Ok(query)
}

async fn native_fields_for_type(
    adapter: &NautobotAdapter,
    info: &super::registry::ObjectTypeInfo,
    type_schema: &TypeSchema,
) -> Result<NativeFields> {
    let mut native: BTreeSet<String> = type_schema.key.keys().cloned().collect();

    // what a create accepts, from the endpoint's own metadata: this holds on
    // an endpoint with no objects yet, where a sample below has nothing to show.
    let options = adapter.client.create_accepts(&info.endpoint).await;
    let answered_options = options.is_some();
    if let Some(fields) = options {
        native.extend(fields);
    } else {
        // an older server or a proxy can refuse OPTIONS; the sample still counts.
        tracing::debug!(endpoint = %info.endpoint, "no OPTIONS metadata");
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

/// fail on a declared ref a type has neither as a field nor as a custom field:
/// nautobot ignores unknown keys on write, so it would be dropped and diff
/// forever. each endpoint's OPTIONS is read concurrently, and the custom fields
/// once, only when some ref is missing from its endpoint. without OPTIONS
/// metadata a type's fields are unknown and nothing is judged. plain fields are
/// not checked here: `ensure_schema` provisions a missing one as a custom field
/// on a type that takes them.
async fn check_declared_refs(
    adapter: &NautobotAdapter,
    types: &[(TypeName, super::registry::ObjectTypeInfo, &TypeSchema)],
) -> Result<()> {
    let unaccepted = futures::future::join_all(types.iter().map(
        |(type_name, info, type_schema)| async move {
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
            let fields = adapter.client.create_accepts(&info.endpoint).await?;
            let unknown: Vec<&String> = declared_refs
                .into_iter()
                .filter(|name| !fields.contains(*name))
                .collect();
            (!unknown.is_empty()).then_some((type_name, unknown, fields))
        },
    ))
    .await;
    let unaccepted: Vec<_> = unaccepted.into_iter().flatten().collect();
    if unaccepted.is_empty() {
        return Ok(());
    }

    let custom_fields = adapter.client.fetch_custom_fields().await?;
    for (type_name, unknown, fields) in unaccepted {
        let custom = custom_fields.get(type_name.as_str());
        let missing: Vec<&str> = unknown
            .into_iter()
            .filter(|name| !custom.is_some_and(|custom| custom.contains(*name)))
            .map(String::as_str)
            .collect();
        if missing.is_empty() {
            continue;
        }
        return Err(anyhow!(
            "{type_name} has no field {}: nautobot would drop it on write. its fields are {}",
            missing.join(", "),
            fields
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(())
}

fn is_404_error(err: &nautobot::Error) -> bool {
    matches!(err, nautobot::Error::ApiError { status: 404, .. })
}

/// nautobot itself turned the request down, so it saved nothing: a 4xx, or the 500 it rolls
/// back on. a gateway's 502, 503 or 504 does not say what nautobot did.
fn is_refusal(err: &nautobot::Error) -> bool {
    matches!(
        err,
        nautobot::Error::ApiError {
            status: 400..=500,
            ..
        }
    )
}

fn is_conflict_error(err: &nautobot::Error) -> bool {
    match err {
        nautobot::Error::ApiError {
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
    use super::*;
    use serde_json::json;

    #[test]
    fn test_normalize_value_nautobot() {
        let registry = ObjectTypeRegistry::default();
        let mappings = StateMappings::default();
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
        let mut mappings = StateMappings::default();
        mappings.insert(
            "dcim.interface",
            BackendId::String("3240a061-1422-4d1c-a78b-f78db1d1cfd8".to_string()),
            interface,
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
        let mappings = StateMappings::default();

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
        let mappings = StateMappings::default();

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

        let mut resolved = ResolvedIds::default();
        resolved.insert(
            "dcim.site",
            site_uid,
            BackendId::String("site-uuid".to_string()),
        );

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

        let body = build_request_body(
            &type_schema,
            &attrs,
            &ResolvedIds::default(),
            &BTreeSet::new(),
        )
        .unwrap();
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
            &ResolvedIds::default(),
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
        let mappings = StateMappings::default();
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
        let body = build_request_body(
            &type_schema,
            &attrs,
            &ResolvedIds::default(),
            &BTreeSet::new(),
        )
        .unwrap();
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

        let mut resolved = ResolvedIds::default();
        resolved.insert(
            "dcim.site",
            site_uid,
            BackendId::String("site-uuid".to_string()),
        );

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
        let mappings = StateMappings::default();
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

    // nautobot's CustomFieldTypeChoices spells these `select` / `multi-select`. it has
    // no `decimal`, and its `text` reads back as a json string, which the ir's float
    // check rejects.
    #[test]
    fn test_custom_field_types() {
        let list_of = |item| FieldType::List {
            item: Box::new(item),
        };
        let tiers = FieldType::Enum {
            values: vec!["core".to_string(), "edge".to_string()],
        };
        for (r#type, expected) in [
            (FieldType::Float, "json"),
            (tiers.clone(), "select"),
            (list_of(tiers), "multi-select"),
            (list_of(FieldType::String), "json"),
        ] {
            let schema = field_schema(r#type, None);
            assert_eq!(nautobot_custom_field_type(&schema), expected, "{schema:?}");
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
}
