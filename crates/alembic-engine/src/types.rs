//! core engine types and adapter contract.

use crate::state::BackendIdentity;
use alembic_adapter_sdk::{ApplyReport, BackendId, Op, ProvisionReport};
use alembic_core::{Key, Node, Observed, Schema, TypeName, Uid};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// full plan document. reading one holds its ops to its schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "PlanFile")]
pub struct Plan {
    /// schema definitions required for apply.
    pub schema: Schema,
    /// ordered list of operations.
    pub ops: Vec<Op>,
    /// high-level summary of the plan.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<PlanSummary>,
    /// read-only preview of the schema provisioning apply would perform, populated at
    /// plan time. `None` when the backend cannot preview schema (or was not asked).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_preview: Option<ProvisionReport>,
    /// whether the backend was planned write-only (`emit`) or read+write (`drive`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effects: Option<Effects>,
    /// whether planning adopted unbound backend objects by key (`plan` without
    /// `--no-adopt`), so apply's stale check re-diffs the same way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopt_by_key: Option<bool>,
}

/// a plan as its document holds it, before its ops are held to its schema.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanFile {
    schema: Schema,
    ops: Vec<Op>,
    summary: Option<PlanSummary>,
    #[serde(default)]
    schema_preview: Option<ProvisionReport>,
    #[serde(default)]
    effects: Option<Effects>,
    #[serde(default)]
    adopt_by_key: Option<bool>,
}

impl TryFrom<PlanFile> for Plan {
    type Error = String;

    fn try_from(file: PlanFile) -> Result<Self, Self::Error> {
        let plan = Plan {
            schema: file.schema,
            ops: file.ops,
            summary: file.summary,
            schema_preview: file.schema_preview,
            effects: file.effects,
            adopt_by_key: file.adopt_by_key,
        };
        let unfit = plan.unfit();
        if unfit.is_empty() {
            Ok(plan)
        } else {
            Err(unfit.join("; "))
        }
    }
}

impl Plan {
    /// what of the nodes this plan writes is not what its schema types: each
    /// is keyed as its type is and requires what it does, and is what the join
    /// reads its plain form as.
    fn unfit(&self) -> Vec<String> {
        let declared = alembic_core::tree::types(&self.schema);
        let desired: Vec<(usize, &Node)> = self
            .ops
            .iter()
            .enumerate()
            .filter_map(|(position, op)| match op {
                Op::Create { desired, .. } | Op::Update { desired, .. } => {
                    Some((position, desired))
                }
                Op::Delete { .. } => None,
            })
            .collect();
        let names = |fields: &[String]| match fields {
            [] => "no field".to_string(),
            fields => fields.join(", "),
        };
        let mut unfit: Vec<(usize, String)> = Vec::new();
        for (position, node) in &desired {
            let Some(ty) = declared.get(node.type_name().as_str()) else {
                continue;
            };
            if node.ty.key != ty.key {
                let said = format!(
                    "{} is keyed on {}, which the plan's schema keys on {}",
                    ty.name,
                    node.ty.key.join(", "),
                    ty.key.join(", ")
                );
                unfit.push((*position, said));
            }
            if node.ty.required != ty.required {
                let said = format!(
                    "{} requires {}, where the plan's schema requires {}",
                    ty.name,
                    names(&node.ty.required),
                    names(&ty.required)
                );
                unfit.push((*position, said));
            }
        }
        let nodes = desired.iter().map(|(_, node)| *node);
        for (index, error) in alembic_core::validation::check_nodes(&self.schema, nodes) {
            unfit.push((desired[index].0, error.to_string()));
        }
        unfit.sort();
        unfit
            .into_iter()
            .map(|(position, said)| format!("ops[{position}]: {said}"))
            .collect()
    }
}

/// the kind of effects applying a plan has on its backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effects {
    Emit,
    Drive,
}

/// the state a run loaded, as it stood before bootstrap adopted anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateContext {
    pub storage: String,
    pub location: String,
    pub present: bool,
    pub backend: BackendIdentity,
    pub bindings_loaded: usize,
}

/// how declared objects matched the observation; not operation counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchSummary {
    pub by_state: usize,
    pub by_key: usize,
    /// key matches that also wrote a new identity binding.
    pub adopted: usize,
    pub to_create: usize,
}

impl fmt::Display for MatchSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} by state, {} by key", self.by_state, self.by_key)?;
        if self.adopted > 0 {
            write!(f, " ({} adopted)", self.adopted)?;
        }
        write!(f, ", {} to create", self.to_create)
    }
}

/// high-level summary of plan operations.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanSummary {
    /// number of objects to create.
    pub create: usize,
    /// number of objects to update.
    pub update: usize,
    /// number of objects to delete.
    pub delete: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StateContext>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matching: Option<MatchSummary>,
}

impl Plan {
    /// build a summary for the current plan.
    pub fn summary(&self) -> PlanSummary {
        let mut summary = PlanSummary::default();
        for op in &self.ops {
            match op {
                Op::Create { .. } => summary.create += 1,
                Op::Update { .. } => summary.update += 1,
                Op::Delete { .. } => summary.delete += 1,
            }
        }
        summary
    }
}

/// what an adapter's read returned: each object as the backend holds it, its
/// refs naming backend ids. it holds one object per type and backend id; a
/// read returning one id twice is broken.
#[derive(Debug, Default, Clone)]
pub struct Observation {
    objects: Vec<Observed>,
    by_backend_id: BTreeMap<(TypeName, BackendId), usize>,
}

impl Observation {
    /// insert an object a read returned. refuses a duplicate backend id.
    pub fn insert(&mut self, object: Observed) -> Result<()> {
        if let Some(id) = &object.backend_id {
            let slot = (object.ty.name.clone(), id.clone());
            if self.by_backend_id.contains_key(&slot) {
                return Err(anyhow!(
                    "the read returned backend id {} twice for type {}",
                    id,
                    object.ty.name
                ));
            }
            self.by_backend_id.insert(slot, self.objects.len());
        }
        self.objects.push(object);
        Ok(())
    }

    /// an observation of `objects`, refusing a duplicate backend id.
    pub fn from_objects(objects: impl IntoIterator<Item = Observed>) -> Result<Self> {
        let mut observation = Self::default();
        for object in objects {
            observation.insert(object)?;
        }
        Ok(observation)
    }

    /// an observation of what an external adapter answered. `schema` keys
    /// each object of a type it declares: the adapter was handed it and need
    /// not repeat the key, but may not contradict it, nor answer a declared
    /// field under a tag its type does not give it.
    pub fn keyed(schema: &Schema, objects: impl IntoIterator<Item = Observed>) -> Result<Self> {
        let declared = alembic_core::tree::types(schema);
        let mut observation = Self::default();
        for mut object in objects {
            if let Some(ty) = declared.get(object.ty.name.as_str()) {
                if !object.ty.key.is_empty() && object.ty.key != ty.key {
                    return Err(anyhow!(
                        "the read returned {} keyed on {}, which the schema keys on {}",
                        ty.name,
                        object.ty.key.join(", "),
                        ty.key.join(", ")
                    ));
                }
                object.ty = std::sync::Arc::clone(ty);
            }
            if let Some(type_schema) = schema.types.get(object.ty.name.as_str()) {
                let unfit = alembic_core::validation::check_observed(type_schema, &object);
                if let Some(error) = unfit.first() {
                    return Err(anyhow!("the read returned an {error}"));
                }
            }
            observation.insert(object)?;
        }
        Ok(observation)
    }

    /// every object of the read, in insertion order.
    pub fn objects(&self) -> &[Observed] {
        &self.objects
    }

    pub fn len(&self) -> usize {
        self.objects.len()
    }

    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// where the object a backend id names sits in [`Observation::objects`].
    pub(crate) fn index_of(&self, type_name: &TypeName, id: &BackendId) -> Option<usize> {
        self.by_backend_id
            .get(&(type_name.clone(), id.clone()))
            .copied()
    }
}

/// an observed object in the engine's terms: its refs name uids, and it
/// answers to one itself, the uid state binds its backend id to or else the
/// one its key derives.
#[derive(Debug, Clone)]
pub struct ObservedObject {
    pub node: Node,
    /// backend id when known.
    pub backend_id: Option<BackendId>,
}

/// an observation lifted into uid space. objects are
/// held once and indexed uniquely by backend id and non-uniquely by natural
/// key. key ambiguity is data here --
/// real backends hold legitimate same-key objects (netbox ships with duplicate
/// ips allowed) -- and only dereferencing an ambiguous key fails, at the site
/// that needs it: adoption, key matching, or import.
#[derive(Debug, Default, Clone)]
pub struct ObservedState {
    objects: Vec<ObservedObject>,
    by_backend_id: BTreeMap<(TypeName, BackendId), usize>,
    by_key: BTreeMap<(TypeName, String), Vec<usize>>,
}

impl ObservedState {
    /// insert an observed object. refuses a duplicate backend id; a duplicate
    /// key is recorded, not refused.
    pub fn insert(&mut self, object: ObservedObject) -> Result<()> {
        let type_name = object.node.type_name().clone();
        if let Some(id) = &object.backend_id {
            let slot = (type_name.clone(), id.clone());
            if self.by_backend_id.contains_key(&slot) {
                return Err(anyhow!(
                    "ObservedState already contains an object with backend id {} for type {}",
                    id,
                    type_name
                ));
            }
        }
        let index = self.objects.len();
        if let Some(id) = &object.backend_id {
            self.by_backend_id
                .insert((type_name.clone(), id.clone()), index);
        }
        self.by_key
            .entry((type_name, object.node.key().to_string()))
            .or_default()
            .push(index);
        self.objects.push(object);
        Ok(())
    }

    /// every observed object, in insertion order.
    pub fn objects(&self) -> impl Iterator<Item = &ObservedObject> {
        self.objects.iter()
    }

    /// consume the observation into its objects.
    pub fn into_objects(self) -> Vec<ObservedObject> {
        self.objects
    }

    pub fn len(&self) -> usize {
        self.objects.len()
    }

    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// the object a backend id names, if observed. ids are unique, so this
    /// needs no ambiguity handling.
    pub fn by_backend_id(&self, type_name: &TypeName, id: &BackendId) -> Option<&ObservedObject> {
        self.by_backend_id
            .get(&(type_name.clone(), id.clone()))
            .map(|&index| &self.objects[index])
    }

    /// every id-bearing observed object with its id, in id order. the
    /// iteration deletion detection addresses objects through: an object
    /// without a backend id cannot be deleted.
    pub fn backend_indexed(
        &self,
    ) -> impl Iterator<Item = (&TypeName, &BackendId, &ObservedObject)> {
        self.by_backend_id
            .iter()
            .map(|((type_name, id), &index)| (type_name, id, &self.objects[index]))
    }

    /// dereference a key: `Ok(None)` when unobserved, the object when unique,
    /// and an error naming every candidate's backend id when ambiguous --
    /// alembic never picks among same-key objects.
    pub fn unique_by_key(
        &self,
        type_name: &TypeName,
        key: &str,
    ) -> Result<Option<&ObservedObject>> {
        let Some(indexes) = self.by_key.get(&(type_name.clone(), key.to_string())) else {
            return Ok(None);
        };
        match indexes.as_slice() {
            [] => Ok(None),
            [index] => Ok(Some(&self.objects[*index])),
            many => Err(anyhow!(
                "{} {} objects share the key {}: backend ids {}; alembic cannot tell them \
                 apart, so bind the intended one in state or key the type the way the \
                 backend scopes uniqueness",
                many.len(),
                type_name,
                key,
                many.iter()
                    .map(|&index| describe_backend_id(&self.objects[index].backend_id))
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        }
    }

    /// every key held by more than one observed object, with its holders.
    /// import fails on these: an inventory cannot represent two objects under
    /// one (type, key).
    pub fn ambiguities(&self) -> impl Iterator<Item = (&TypeName, &str, Vec<&ObservedObject>)> {
        self.by_key
            .iter()
            .filter(|(_, indexes)| indexes.len() > 1)
            .map(|((type_name, key), indexes)| {
                (
                    type_name,
                    key.as_str(),
                    indexes.iter().map(|&index| &self.objects[index]).collect(),
                )
            })
    }
}

/// an object the backend returned without an id still has to be nameable in an error.
fn describe_backend_id(id: &Option<BackendId>) -> String {
    match id {
        Some(id) => id.to_string(),
        None => "unknown".to_string(),
    }
}

/// read capability: observe backend state.
#[async_trait]
pub trait Observer: Send + Sync {
    async fn read(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state: &crate::state::StateStore,
    ) -> anyhow::Result<Observation>;

    /// read only objects already bound in `state`. the engine calls this when
    /// delete detection is disabled and key adoption is either disabled or no
    /// longer possible. an adapter that can address its backend by id may skip
    /// the full listing. returning more remains correct, so the default delegates
    /// to [`Observer::read`].
    async fn read_bound(
        &self,
        schema: &Schema,
        types: &[TypeName],
        state: &crate::state::StateStore,
    ) -> anyhow::Result<Observation> {
        self.read(schema, types, state).await
    }
}

/// write capability: apply a plan's operations, and provision the schema they
/// need. provisioning is itself a write, so a write-only backend gets it too;
/// one that provisions nothing keeps the defaults below.
#[async_trait]
pub trait Emitter: Send + Sync {
    async fn write(
        &self,
        schema: &Schema,
        ops: &[Op],
        state: &crate::state::StateStore,
    ) -> anyhow::Result<ApplyReport>;

    async fn ensure_schema(&self, _schema: &Schema) -> anyhow::Result<ProvisionReport> {
        Ok(ProvisionReport::default())
    }

    /// read-only counterpart to [`Emitter::ensure_schema`]: report what provisioning
    /// would perform, writing nothing. the default pairs with `ensure_schema`'s: nothing
    /// to provision. `None` means "cannot preview", and refuses to provision at all.
    async fn preview_schema(&self, _schema: &Schema) -> anyhow::Result<Option<ProvisionReport>> {
        Ok(Some(ProvisionReport::default()))
    }
}

/// read+write capability tag, carrying no methods of its own: it marks a backend
/// that both observes and emits, so [`Backend::Adapter`] can box one value as both.
pub trait Adapter: Observer + Emitter {}

/// a constructed backend, tagged with its capability.
pub enum Backend {
    /// read-only backend (e.g. peeringdb).
    Observer(Box<dyn Observer>),
    /// write-only backend (e.g. django codegen).
    Emitter(Box<dyn Emitter>),
    /// read+write backend.
    Adapter(Box<dyn Adapter>),
}

/// every refusal of an observation over an emitter opens with these words, so
/// rewording one rewords all of them.
pub(crate) const CANNOT_OBSERVE: &str = "backend is write-only; it cannot observe state";

impl Backend {
    pub fn observer(&self) -> anyhow::Result<&dyn Observer> {
        match self {
            Backend::Observer(observer) => Ok(observer.as_ref()),
            Backend::Adapter(adapter) => Ok(adapter.as_ref()),
            Backend::Emitter(_) => Err(anyhow::anyhow!(CANNOT_OBSERVE)),
        }
    }

    /// what a plan made against this backend records as its `effects`; `None`
    /// for a read-only backend, which nothing is applied to.
    pub fn effects(&self) -> Option<Effects> {
        match self {
            Backend::Emitter(_) => Some(Effects::Emit),
            Backend::Adapter(_) => Some(Effects::Drive),
            Backend::Observer(_) => None,
        }
    }

    pub fn emitter(&self) -> anyhow::Result<&dyn Emitter> {
        match self {
            Backend::Emitter(emitter) => Ok(emitter.as_ref()),
            Backend::Adapter(adapter) => Ok(adapter.as_ref()),
            Backend::Observer(_) => Err(anyhow::anyhow!(
                "backend is read-only; it cannot apply changes"
            )),
        }
    }
}

/// what a plan run's schema preview answered, handed to [`crate::run_plan`]'s
/// caller before the backend is observed.
#[derive(Debug)]
#[non_exhaustive]
pub enum SchemaPreview<'a> {
    /// what apply's provisioning would do; the plan records it as `schema_preview`.
    Report(&'a ProvisionReport),
    /// the backend cannot preview schema.
    Unavailable,
    /// the preview failed, so the plan carries no `schema_preview`.
    Failed(anyhow::Error),
}

/// one key-match adoption: the run bound a declared uid to an existing
/// backend object because no state mapping answered for it. adoption writes
/// identity memory, so every adoption is reported.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Adoption {
    pub type_name: TypeName,
    pub uid: Uid,
    pub key: Key,
    pub backend_id: BackendId,
}

/// a backend id moving from one uid to another: the inventory claimed an
/// object another uid used to answer for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupersededBinding {
    pub type_name: TypeName,
    pub backend_id: BackendId,
    pub superseded: Uid,
    pub by: Uid,
}

/// what bootstrapping state against an observation did to identity memory:
/// the adoptions it made and the bindings those superseded. a plan run may
/// persist these, so the cli surfaces them; silence would let a plan bind
/// identity that later authorizes an update or delete.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BootstrapReport {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adoptions: Vec<Adoption>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub superseded: Vec<SupersededBinding>,
}

impl BootstrapReport {
    pub fn is_empty(&self) -> bool {
        self.adoptions.is_empty() && self.superseded.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use crate::{MatchSummary, Observation, Plan, PlanSummary};
    use alembic_adapter_sdk::{BackendId, Op};
    use alembic_core::{Observed, Schema, Type, Value};
    use serde_json::json;
    use std::sync::Arc;

    fn schema() -> Schema {
        serde_json::from_value(json!({ "types": { "dcim.device": {
            "key": ["site", "name"],
            "fields": {
                "site": { "type": "ref", "target": "dcim.site" },
                "name": { "type": "string" },
                "units": { "type": "int" },
            },
        } } }))
        .unwrap()
    }

    /// a device as an adapter answers it, naming `key` as its key fields.
    fn answered(type_name: &str, key: &[&str], id: u64) -> Observed {
        Observed {
            ty: Arc::new(Type::new(type_name, key.iter().copied())),
            backend_id: Some(BackendId::Int(id)),
            fields: [("name".to_string(), Value::str("leaf01"))].into(),
        }
    }

    #[test]
    fn keyed_gives_an_object_the_key_its_schema_declares() {
        let observation = Observation::keyed(
            &schema(),
            [
                // the adapter was handed the schema and left the key out...
                answered("dcim.device", &[], 1),
                // ...or repeated it.
                answered("dcim.device", &["site", "name"], 2),
            ],
        )
        .unwrap();
        for object in observation.objects() {
            assert_eq!(object.ty.key, ["site", "name"]);
        }
        // one type, held once.
        assert!(Arc::ptr_eq(
            &observation.objects()[0].ty,
            &observation.objects()[1].ty
        ));
    }

    #[test]
    fn keyed_takes_a_value_under_its_type_s_tag_or_as_json_where_it_does_not_fit() {
        use alembic_core::Ref;
        let mut object = answered("dcim.device", &[], 1);
        let fields = [
            ("units".to_string(), Value::int(2)),
            // a ref says its own type, as a generic relation's does.
            (
                "site".to_string(),
                Value::Ref(Ref::new("ipam.vlan", BackendId::Int(9))),
            ),
            // a field the schema does not declare is the adapter's to tag.
            ("serial".to_string(), Value::str("x1")),
        ];
        object.fields.extend(fields.clone());
        let mut unfit = answered("dcim.device", &[], 2);
        unfit
            .fields
            .insert("units".to_string(), Value::Json(json!("two")));

        let observation = Observation::keyed(&schema(), [object, unfit]).unwrap();

        let [read, kept] = observation.objects() else {
            panic!("expected two objects");
        };
        for (name, value) in fields {
            assert_eq!(read.fields[&name], value);
        }
        assert_eq!(kept.fields["units"], Value::Json(json!("two")));
    }

    #[test]
    fn keyed_refuses_a_value_under_a_tag_its_type_does_not_give_it() {
        use alembic_core::Ref;
        let site = Value::Ref(Ref::new("dcim.site", BackendId::Int(7)));
        let cases = [
            (
                "units",
                Value::str("2"),
                r#"dcim.device.units: expected int, got {"str":"2"}"#,
            ),
            (
                "units",
                Value::Json(json!(2)),
                r#"dcim.device.units: expected int, got {"json":2}"#,
            ),
            (
                "units",
                site,
                r#"dcim.device.units: expected int, got {"ref":{"id":7,"type":"dcim.site"}}"#,
            ),
            (
                "name",
                Value::int(7),
                r#"dcim.device.name: expected string, got {"int":7}"#,
            ),
            (
                "site",
                Value::int(7),
                r#"dcim.device.site: expected ref(dcim.site), got {"int":7}"#,
            ),
        ];
        for (field, value, said) in cases {
            let mut object = answered("dcim.device", &[], 1);
            object.fields.insert(field.to_string(), value);
            let err = Observation::keyed(&schema(), [object]).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("the read returned an invalid value for {said}")
            );
        }
    }

    #[test]
    fn keyed_refuses_a_key_that_contradicts_the_schema() {
        for key in [&["name"][..], &["name", "site"]] {
            let err = Observation::keyed(&schema(), [answered("dcim.device", key, 1)])
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!(
                    "the read returned dcim.device keyed on {}, which the schema keys on site, name",
                    key.join(", ")
                )),
                "{err}"
            );
        }
    }

    /// a type the schema does not declare is the reader's to refuse; it keeps
    /// the key it came with.
    #[test]
    fn keyed_leaves_an_undeclared_type_as_it_came() {
        let observation =
            Observation::keyed(&schema(), [answered("dcim.rack", &["name"], 1)]).unwrap();
        assert_eq!(observation.objects()[0].ty.key, ["name"]);
    }

    #[test]
    fn keyed_refuses_a_backend_id_twice() {
        let err = Observation::keyed(
            &schema(),
            [
                answered("dcim.device", &[], 1),
                answered("dcim.device", &[], 1),
            ],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("the read returned backend id 1 twice for type dcim.device"),
            "{err}"
        );
    }

    #[test]
    fn a_misspelled_schema_preview_key_is_rejected() {
        // both optional plan keys default, so a typo'd preview reads as a plan that
        // carries none and apply's early --allow-delete gate never runs.
        let err = serde_json::from_str::<Plan>(
            r#"{"schema":{"types":{}},"ops":[],"schema_preveiw":{"deleted_object_types":["dcim.site"]}}"#,
        )
            .unwrap_err();
        assert!(err.to_string().contains("schema_preveiw"), "{err}");
    }

    #[test]
    fn a_plan_may_still_omit_its_summary_and_preview() {
        let plan: Plan = serde_json::from_str(r#"{"schema":{"types":{}},"ops":[]}"#).unwrap();
        assert!(plan.summary.is_none());
        assert!(plan.schema_preview.is_none());
    }

    #[test]
    fn matching_summary_round_trips_and_absence_is_compatible() {
        let old: Plan = serde_json::from_str(
            r#"{"schema":{"types":{}},"ops":[],"summary":{"create":0,"update":0,"delete":0}}"#,
        )
        .unwrap();
        assert!(old.summary.unwrap().matching.is_none());
        let matching = MatchSummary {
            by_state: 3,
            by_key: 1,
            adopted: 1,
            to_create: 2,
        };
        let raw = serde_json::to_string(&matching).unwrap();
        assert_eq!(
            serde_json::from_str::<MatchSummary>(&raw).unwrap(),
            matching
        );
    }

    #[test]
    fn a_misspelled_summary_key_is_rejected() {
        let err =
            serde_json::from_str::<PlanSummary>(r#"{"create":1,"update":0,"delete":0,"dlete":3}"#)
                .unwrap_err();
        assert!(err.to_string().contains("dlete"), "{err}");
    }

    #[test]
    fn a_plan_reads_a_schema_key_as_field_names() {
        let plan: Plan = serde_json::from_str(
            r#"{"schema":{
            "types":{
                "dcim.cable": {
                    "key": ["label"],
                    "fields": {
                        "label": {
                            "type": "string",
                            "required": false,
                            "nullable": false
                        }
                    }
                }
            }},
            "ops":[],
            "summary":{"create":0,"update":0,"delete":0}}"#,
        )
        .unwrap();
        assert_eq!(plan.schema.types.len(), 1);
        assert_eq!(plan.schema.types["dcim.cable"].key, ["label"]);
    }

    /// a plan declaring a device keyed on `name`, with one create of `fields`.
    fn plan_creating(
        type_name: &str,
        key: &[&str],
        fields: serde_json::Value,
    ) -> serde_json::Value {
        json!({
            "schema": { "types": { "dcim.device": {
                "key": ["name"],
                "fields": {
                    "name": { "type": "string" },
                    "units": { "type": "int" },
                    "site": { "type": "ref", "target": "dcim.site" },
                },
            } } },
            "ops": [{
                "op": "create",
                "uid": "00000000-0000-0000-0000-000000000002",
                "type_name": type_name,
                "desired": {
                    "uid": "00000000-0000-0000-0000-000000000002",
                    "type": type_name,
                    "key": key,
                    "required": [],
                    "fields": fields,
                },
            }],
        })
    }

    fn site_ref(type_name: &str) -> serde_json::Value {
        json!({ "ref": { "type": type_name, "id": "00000000-0000-0000-0000-000000000001" } })
    }

    #[test]
    fn a_plan_whose_desired_node_is_not_what_its_schema_types_is_refused() {
        let leaf = json!({ "str": "leaf01" });
        let cases = [
            (
                plan_creating(
                    "dcim.device",
                    &["name"],
                    json!({ "name": leaf, "units": { "str": "2" } }),
                ),
                r#"ops[0]: invalid value for dcim.device.units: expected int, got {"str":"2"}"#,
            ),
            (
                plan_creating(
                    "dcim.device",
                    &["name"],
                    json!({ "name": leaf, "units": { "json": 2 } }),
                ),
                r#"ops[0]: invalid value for dcim.device.units: expected int, got {"json":2}"#,
            ),
            (
                plan_creating(
                    "dcim.device",
                    &["name"],
                    json!({ "name": leaf, "site": site_ref("ipam.vlan") }),
                ),
                r#"ops[0]: invalid value for dcim.device.site: expected ref(dcim.site), got {"ref":{"id":"00000000-0000-0000-0000-000000000001","type":"ipam.vlan"}}"#,
            ),
            (
                plan_creating(
                    "dcim.device",
                    &["name"],
                    json!({ "name": leaf, "serial": { "str": "x1" } }),
                ),
                "ops[0]: extra field dcim.device.serial",
            ),
            (
                plan_creating("dcim.device", &["name"], json!({ "units": { "int": 2 } })),
                "ops[0]: missing key field dcim.device.name",
            ),
            (
                plan_creating("dcim.rack", &["name"], json!({ "name": leaf })),
                "ops[0]: unknown type: dcim.rack",
            ),
            (
                plan_creating("dcim.device", &["site", "name"], json!({ "name": leaf })),
                "ops[0]: dcim.device is keyed on site, name, which the plan's schema keys on name",
            ),
        ];
        for (raw, said) in cases {
            let err = serde_json::from_value::<Plan>(raw.clone()).unwrap_err();
            assert_eq!(err.to_string(), said, "{raw}");
        }
    }

    #[test]
    fn a_plan_whose_node_requires_other_fields_than_its_schema_is_refused() {
        let fields = json!({ "name": { "str": "leaf01" }, "units": { "int": 2 } });
        let plan = |schema_requires: bool, node_requires: &[&str]| {
            let mut raw = plan_creating("dcim.device", &["name"], fields.clone());
            raw["schema"]["types"]["dcim.device"]["fields"]["units"]["required"] =
                json!(schema_requires);
            raw["ops"][0]["desired"]["required"] = json!(node_requires);
            serde_json::from_value::<Plan>(raw).map_err(|err| err.to_string())
        };

        assert!(plan(true, &["units"]).is_ok());
        assert!(plan(false, &[]).is_ok());
        assert_eq!(
            plan(true, &[]).unwrap_err(),
            "ops[0]: dcim.device requires no field, where the plan's schema requires units"
        );
        assert_eq!(
            plan(false, &["units"]).unwrap_err(),
            "ops[0]: dcim.device requires units, where the plan's schema requires no field"
        );
    }

    /// a plan's ops hold the tree as it is: each value says what it is.
    #[test]
    fn a_plan_writes_its_ops_tagged_and_reads_them_back() {
        let raw = plan_creating(
            "dcim.device",
            &["name"],
            json!({
                "name": { "str": "leaf01" },
                "units": { "int": 2 },
                "site": site_ref("dcim.site"),
            }),
        );
        let plan: Plan = serde_json::from_value(raw.clone()).unwrap();
        let [Op::Create { desired, .. }] = plan.ops.as_slice() else {
            panic!("expected one create, got {:?}", plan.ops);
        };
        assert_eq!(desired.key().to_string(), r#"{"name":"leaf01"}"#);
        assert_eq!(desired.fields["units"], Value::int(2));
        let site = desired.refs().next().unwrap();
        assert_eq!(site.target.as_str(), "dcim.site");
        assert_eq!(site.id.as_u128(), 1);
        assert_eq!(
            serde_json::to_value(&plan).unwrap()["ops"],
            raw["ops"],
            "the ops are written as they were read"
        );
    }
}
