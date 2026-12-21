//! import of canonical inventory from backend state.

use crate::lift::{lift, UnresolvedCause, UnresolvedRef};
use crate::state::StateStore;
use crate::types::{Observation, Observer};
use alembic_core::{Inventory, Object, Schema, TypeName};
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
pub struct ImportReport {
    pub inventory: Inventory,
}

/// observe a backend into an inventory, in the identity space state defines.
///
/// import assigns identity state-first: a backend object state already binds
/// keeps its uid, whatever its key says now, and only an object state has never
/// met is minted deterministically from its first-sight `(type, key)`. refs
/// follow their targets by the same rule, so objects and refs land in one uid
/// space. an empty store is the stateless degraded mode: pure value identity,
/// minted fresh each run.
///
/// the inventory is validated before it is returned, as `compile_map` validates
/// what it builds: every consumer of an imported file validates on load, so one
/// that does not validate has no use.
pub async fn import_inventory(
    adapter: &(dyn Observer + '_),
    schema: &Schema,
    types: &[TypeName],
    state: &StateStore,
) -> Result<ImportReport> {
    let observation = adapter.read(schema, types, state).await?;
    // validation could only call these unknown types, and import still holds
    // the list it asked for.
    undeclared_types_to_result(&observation, schema, types)?;
    let lifted = lift(&observation, state)?;

    // an inventory cannot hold two objects under one (type, key), so a key
    // named by several backend objects has no representation here. every
    // ambiguous key is reported at once, with its holders.
    ambiguities_to_result(&lifted.observed)?;
    unresolved_refs_to_result(&lifted.unresolved)?;

    let mut dropped = DroppedFields::new();
    let mut keyed: Vec<(String, Object)> = lifted
        .observed
        .into_objects()
        .into_iter()
        .map(|observed| {
            let mut object = observed.node.to_object();
            project_fields(schema, &mut object, &mut dropped);
            (observed.node.key().to_string(), object)
        })
        .collect();
    // summarize the drops once, after every object has been projected.
    dropped.report();
    keyed.sort_by(|(a_key, a), (b_key, b)| {
        (a.type_name.as_str(), a_key).cmp(&(b.type_name.as_str(), b_key))
    });

    let inventory = Inventory {
        schema: schema.clone(),
        scope: None,
        objects: keyed.into_iter().map(|(_, object)| object).collect(),
    };
    // imported objects carry no source, so `..._with_sources` would add nothing.
    crate::report_to_result(crate::validate(&inventory))?;

    Ok(ImportReport { inventory })
}

/// an observed type the schema does not declare. validation can only call it
/// `unknown type`, which reads as a gap in the user's own `-f`; import knows the
/// list it asked for, so it says the type came back from the adapter unasked.
fn undeclared_types_to_result(
    observation: &Observation,
    schema: &Schema,
    types: &[TypeName],
) -> Result<()> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for object in observation.objects() {
        let name = object.ty.name.as_str();
        if !schema.types.contains_key(name) {
            *counts.entry(name).or_default() += 1;
        }
    }
    if counts.is_empty() {
        return Ok(());
    }
    // an empty request means every declared type to the built-in adapters; external ones decide.
    let requested: Vec<&str> = if types.is_empty() {
        schema.types.keys().map(String::as_str).collect()
    } else {
        types.iter().map(TypeName::as_str).collect()
    };
    let mut message = format!(
        "import failed: {} observed type(s) are not declared by the schema, so the inventory would not validate:\n",
        counts.len()
    );
    for (name, count) in counts {
        message.push_str(&format!("- {name}: {count} object(s)\n"));
    }
    // with nothing declared the cause is the `-f`, so naming the list would point away from it.
    if requested.is_empty() {
        message.push_str(
            "the schema in `-f` declares no types, so import asked for nothing and every observed type is undeclared",
        );
    } else {
        message.push_str(&format!(
            "import asked for {}; these came back unasked, so they are the adapter's, not a gap in the schema in `-f`",
            requested.join(", ")
        ));
    }
    Err(anyhow!(message))
}

/// refuse an observation whose keys cannot survive the inventory conversion:
/// a key held by more than one backend object. named in full so the operator
/// sees every collision, not the first.
fn ambiguities_to_result(observed: &crate::types::ObservedState) -> Result<()> {
    let ambiguous: Vec<String> = observed
        .ambiguities()
        .map(|(type_name, key, holders)| {
            format!(
                "- {type_name} {key}: backend ids {}",
                holders
                    .iter()
                    .map(|object| match &object.backend_id {
                        Some(id) => id.to_string(),
                        None => "unknown".to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
        .collect();
    if ambiguous.is_empty() {
        return Ok(());
    }
    Err(anyhow!(
        "import failed: {} key(s) name more than one backend object, so the inventory cannot represent them:\n{}\nkey the type the way the backend scopes uniqueness (docs/identity.md)",
        ambiguous.len(),
        ambiguous.join("\n")
    ))
}

fn unresolved_refs_to_result(unresolved: &[UnresolvedRef]) -> Result<()> {
    if unresolved.is_empty() {
        return Ok(());
    }
    let mut message = format!(
        "import failed: {} reference(s) could not be resolved to an imported object, so the inventory would not validate:\n",
        unresolved.len()
    );
    for entry in unresolved {
        message.push_str(&format!("- {entry}\n"));
    }
    if unresolved
        .iter()
        .any(|entry| entry.cause == UnresolvedCause::Unobserved)
    {
        message.push_str("import reads only the types the schema in `-f` declares");
    }
    Err(anyhow!(message))
}

/// drop the fields of `object` its type does not declare, which a backend
/// returns whether they are server-computed (`dcim.cable.last_updated`) or
/// ones the `-f` leaves out, and which validation would refuse as extra.
fn project_fields(schema: &Schema, object: &mut Object, dropped: &mut DroppedFields) {
    let Some(type_schema) = schema.types.get(object.type_name.as_str()) else {
        return;
    };
    let type_name = object.type_name.as_str();
    object.fields.retain(|field, _| {
        if type_schema.fields.contains_key(field) {
            true
        } else {
            dropped.record(type_name, field);
            false
        }
    });
}

/// collects the fields `project_fields` drops across an import so each type
/// warns once, naming its fields, instead of once per field.
struct DroppedFields {
    by_type: BTreeMap<String, BTreeSet<String>>,
}

impl DroppedFields {
    fn new() -> Self {
        DroppedFields {
            by_type: BTreeMap::new(),
        }
    }

    fn record(&mut self, type_name: &str, field: &str) {
        self.by_type
            .entry(type_name.to_string())
            .or_default()
            .insert(field.to_string());
    }

    /// one warn line per type naming every field dropped from it; nothing when
    /// no field was dropped.
    fn report(&self) {
        for (type_name, fields) in &self.by_type {
            let fields: Vec<&str> = fields.iter().map(String::as_str).collect();
            tracing::warn!(
                "import: dropped undeclared fields from {type_name}: {}",
                fields.join(", ")
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Observer;
    use alembic_adapter_sdk::StateData;
    use alembic_core::tree::Type;
    use alembic_core::{
        uid_v5, BackendId, FieldSchema, FieldType, JsonMap, Key, Observed, TypeSchema, Uid,
    };
    use async_trait::async_trait;
    use futures::executor::block_on;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    // callsite interest is global in tracing, and an import running with no
    // subscriber caches `never` for project_fields' warning. serialize the imports
    // so the log-capturing test can rebuild that cache under its own subscriber.
    static IMPORT_LOCK: Mutex<()> = Mutex::new(());

    fn import_unlocked(adapter: &dyn Observer, schema: &Schema) -> ImportReport {
        let stateless = StateStore::new(None, StateData::default());
        block_on(import_inventory(adapter, schema, &[], &stateless)).unwrap()
    }

    fn run_import_with_state(
        adapter: &dyn Observer,
        schema: &Schema,
        state: &StateStore,
    ) -> Result<ImportReport> {
        let _guard = IMPORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        block_on(import_inventory(adapter, schema, &[], state))
    }

    struct MockAdapter {
        observation: Observation,
    }

    #[async_trait]
    impl Observer for MockAdapter {
        async fn read(
            &self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &crate::state::StateStore,
        ) -> anyhow::Result<Observation> {
            Ok(self.observation.clone())
        }
    }

    type Mappings = BTreeMap<TypeName, BTreeMap<Uid, BackendId>>;

    /// records the state store it was read with.
    struct RecordingAdapter {
        observation: Observation,
        seen: Arc<Mutex<Option<Mappings>>>,
    }

    #[async_trait]
    impl Observer for RecordingAdapter {
        async fn read(
            &self,
            _schema: &Schema,
            _types: &[TypeName],
            state: &crate::state::StateStore,
        ) -> anyhow::Result<Observation> {
            *self.seen.lock().unwrap() = Some(state.all_mappings().clone());
            Ok(self.observation.clone())
        }
    }

    fn fields_map(value: serde_json::Value) -> JsonMap {
        let serde_json::Value::Object(map) = value else {
            panic!("fields must be a json object");
        };
        map.into_iter().collect::<BTreeMap<_, _>>().into()
    }

    fn field(field_type: FieldType, required: bool) -> FieldSchema {
        FieldSchema {
            r#type: field_type,
            required,
            nullable: !required,
            description: None,
            format: None,
            pattern: None,
        }
    }

    fn string_field() -> FieldSchema {
        field(FieldType::String, true)
    }

    fn ref_field(target: &str) -> FieldSchema {
        field(
            FieldType::Ref {
                target: target.to_string(),
            },
            true,
        )
    }

    /// a type keyed on `key`, declaring exactly `fields`.
    fn typed_type(key: &[&str], fields: &[(&str, FieldSchema)]) -> TypeSchema {
        TypeSchema {
            key: key.iter().map(|name| (*name).to_string()).collect(),
            fields: fields
                .iter()
                .map(|(name, schema)| ((*name).to_string(), schema.clone()))
                .collect(),
        }
    }

    /// a schema of types keyed on string fields, each also declaring optional
    /// json fields.
    fn schema_of(entries: &[(&str, &[&str], &[&str])]) -> Schema {
        let mut types = BTreeMap::new();
        for (name, key_fields, other_fields) in entries {
            let mut fields: Vec<(&str, FieldSchema)> = Vec::new();
            for name in *key_fields {
                fields.push((name, string_field()));
            }
            for name in *other_fields {
                fields.push((name, field(FieldType::Json, false)));
            }
            types.insert((*name).to_string(), typed_type(key_fields, &fields));
        }
        Schema { types }
    }

    /// one object as a read returns it. a type `schema` does not declare is
    /// keyed on every field it holds.
    fn observed(
        schema: &Schema,
        type_name: &str,
        backend_id: u64,
        fields: serde_json::Value,
    ) -> Observed {
        let raw = fields_map(fields);
        let undeclared = TypeSchema {
            key: raw.keys().cloned().collect(),
            fields: BTreeMap::new(),
        };
        let type_schema = schema.types.get(type_name).unwrap_or(&undeclared);
        Observed::read(
            &Type::of(type_name, type_schema),
            type_schema,
            Some(BackendId::Int(backend_id)),
            &raw,
        )
    }

    /// an observation of `items`, with backend ids counted from 1.
    fn observation_of(schema: &Schema, items: &[(&str, serde_json::Value)]) -> Observation {
        Observation::from_objects(
            items
                .iter()
                .enumerate()
                .map(|(index, (type_name, fields))| {
                    observed(schema, type_name, (index + 1) as u64, fields.clone())
                }),
        )
        .unwrap()
    }

    /// an observation of `items`, each with the backend id it names.
    fn observation_with_ids(
        schema: &Schema,
        items: &[(&str, u64, serde_json::Value)],
    ) -> Observation {
        Observation::from_objects(
            items
                .iter()
                .map(|(type_name, id, fields)| observed(schema, type_name, *id, fields.clone())),
        )
        .unwrap()
    }

    fn import(observation: Observation, schema: &Schema) -> ImportReport {
        let _guard = IMPORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        import_unlocked(&MockAdapter { observation }, schema)
    }

    fn import_err(observation: Observation, schema: &Schema) -> String {
        let stateless = StateStore::new(None, StateData::default());
        run_import_with_state(&MockAdapter { observation }, schema, &stateless)
            .expect_err("import must refuse an inventory that does not validate")
            .to_string()
    }

    fn object_of<'a>(report: &'a ImportReport, type_name: &str) -> &'a Object {
        report
            .inventory
            .objects
            .iter()
            .find(|object| object.type_name.as_str() == type_name)
            .unwrap_or_else(|| panic!("no {type_name} in the imported inventory"))
    }

    /// the uid `object`'s key derives under `schema`.
    fn key_uid(schema: &Schema, object: &Object) -> Uid {
        let key = Key::read(&schema.types[object.type_name.as_str()], &object.fields).unwrap();
        uid_v5(object.type_name.as_str(), &key.to_string())
    }

    #[test]
    fn import_reads_with_the_state_it_assigns_identity_from() {
        let schema = schema_of(&[("dcim.site", &["site"], &["name"])]);
        let seen = Arc::new(Mutex::new(None));
        let adapter = RecordingAdapter {
            observation: observation_of(
                &schema,
                &[("dcim.site", json!({ "site": "fra1", "name": "FRA1" }))],
            ),
            seen: Arc::clone(&seen),
        };
        let authored = Uid::from_u128(42);
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), authored, BackendId::Int(1));
        run_import_with_state(&adapter, &schema, &state).unwrap();

        let mappings = seen.lock().unwrap().clone().expect("adapter was read");
        assert_eq!(
            mappings[&TypeName::new("dcim.site")][&authored],
            BackendId::Int(1),
            "import must read with the state it assigns identity from"
        );
    }

    #[test]
    fn import_assigns_state_known_identity_first() {
        // the object state binds keeps its uid whatever its key says now, so a
        // backend-side rename round-trips as the same logical object; an object
        // state has never met is minted from its first-sight (type, key).
        let schema = schema_of(&[("dcim.site", &["site"], &["name"])]);
        let authored = Uid::from_u128(42);
        let observation = observation_of(
            &schema,
            &[
                ("dcim.site", json!({ "site": "renamed", "name": "renamed" })),
                ("dcim.site", json!({ "site": "fresh", "name": "fresh" })),
            ],
        );
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), authored, BackendId::Int(1));

        let adapter = MockAdapter { observation };
        let report = run_import_with_state(&adapter, &schema, &state).unwrap();
        let named = |name: &str| {
            report
                .inventory
                .objects
                .iter()
                .find(|o| o.fields.get("name") == Some(&json!(name)))
                .unwrap()
        };
        assert_eq!(named("renamed").uid, authored);
        let fresh = named("fresh");
        assert_eq!(
            fresh.uid,
            key_uid(&schema, fresh),
            "an object state never met is minted from its first-sight (type, key)"
        );

        // repeated stateful import converges: same state, same answer.
        let again = run_import_with_state(&adapter, &schema, &state).unwrap();
        assert_eq!(report.inventory.objects, again.inventory.objects);
    }

    #[test]
    fn import_resolves_a_ref_through_state_when_the_key_moved() {
        // a ref follows its target by the rule the target's own uid follows:
        // state first, so it names the bound uid, not one the key would derive.
        let schema = Schema {
            types: BTreeMap::from([
                (
                    "dcim.site".to_string(),
                    typed_type(&["slug"], &[("slug", string_field())]),
                ),
                (
                    "dcim.device".to_string(),
                    typed_type(
                        &["name"],
                        &[("name", string_field()), ("site", ref_field("dcim.site"))],
                    ),
                ),
            ]),
        };
        let authored = Uid::from_u128(42);
        let mut state = StateStore::new(None, StateData::default());
        state.set_backend_id(TypeName::new("dcim.site"), authored, BackendId::Int(1));
        let observation = observation_of(
            &schema,
            &[
                ("dcim.site", json!({ "slug": "renamed" })),
                ("dcim.device", json!({ "name": "leaf01", "site": 1 })),
            ],
        );

        let report = run_import_with_state(&MockAdapter { observation }, &schema, &state).unwrap();
        assert_eq!(object_of(&report, "dcim.site").uid, authored);
        assert_eq!(
            object_of(&report, "dcim.device").fields.get("site"),
            Some(&json!(authored.to_string()))
        );
    }

    #[test]
    fn import_derives_a_key_ref_uid_from_the_resolved_target() {
        // an interface keyed on (device, name) whose device arrives as a
        // backend id: the interface uid derives from the device's uid, whichever
        // of the two the read returned first. the cable refs the interface, so
        // a uid derived from a key that still held a backend id shows up as a
        // dangling ref.
        for device_first in [true, false] {
            let schema = Schema {
                types: BTreeMap::from([
                    (
                        "a.device".to_string(),
                        typed_type(&["name"], &[("name", string_field())]),
                    ),
                    (
                        "b.interface".to_string(),
                        typed_type(
                            &["device", "name"],
                            &[("device", ref_field("a.device")), ("name", string_field())],
                        ),
                    ),
                    (
                        "c.cable".to_string(),
                        typed_type(
                            &["name"],
                            &[
                                ("name", string_field()),
                                ("interface", ref_field("b.interface")),
                            ],
                        ),
                    ),
                ]),
            };
            let mut items = vec![
                ("a.device", 1, json!({ "name": "leaf01" })),
                ("b.interface", 2, json!({ "device": 1, "name": "eth0" })),
                ("c.cable", 3, json!({ "name": "c1", "interface": 2 })),
            ];
            if !device_first {
                items.reverse();
            }

            let report = import(observation_with_ids(&schema, &items), &schema);
            let device = object_of(&report, "a.device");
            let interface = object_of(&report, "b.interface");

            assert_eq!(
                interface.fields.get("device"),
                Some(&json!(device.uid.to_string())),
                "b.interface.device resolves to the device uid"
            );
            assert_eq!(
                interface.uid,
                key_uid(&schema, interface),
                "b.interface uid derives from the resolved key"
            );
            assert_eq!(
                object_of(&report, "c.cable").fields.get("interface"),
                Some(&json!(interface.uid.to_string())),
                "the cable names the uid the interface's resolved key derives"
            );
            let validation = alembic_core::validate_inventory(&report.inventory);
            assert!(
                validation.errors.is_empty(),
                "imported inventory must validate: {:?}",
                validation.errors
            );
        }
    }

    #[test]
    fn import_derives_a_chain_of_key_refs_read_children_first() {
        // interface keyed on device keyed on site, the read returning the
        // deepest child first: each uid derives from its parent's.
        let schema = Schema {
            types: BTreeMap::from([
                (
                    "dcim.site".to_string(),
                    typed_type(&["slug"], &[("slug", string_field())]),
                ),
                (
                    "dcim.device".to_string(),
                    typed_type(
                        &["site", "name"],
                        &[("site", ref_field("dcim.site")), ("name", string_field())],
                    ),
                ),
                (
                    "dcim.interface".to_string(),
                    typed_type(
                        &["device", "name"],
                        &[
                            ("device", ref_field("dcim.device")),
                            ("name", string_field()),
                        ],
                    ),
                ),
            ]),
        };
        let observation = observation_with_ids(
            &schema,
            &[
                ("dcim.interface", 3, json!({ "device": 2, "name": "eth0" })),
                ("dcim.device", 2, json!({ "site": 1, "name": "leaf01" })),
                ("dcim.site", 1, json!({ "slug": "fra1" })),
            ],
        );

        let report = import(observation, &schema);
        let derived = |type_name: &str, key: serde_json::Value| {
            let key = Key::read(&schema.types[type_name], &fields_map(key)).unwrap();
            uid_v5(type_name, &key.to_string())
        };
        let site = derived("dcim.site", json!({ "slug": "fra1" }));
        let device = derived(
            "dcim.device",
            json!({ "site": site.to_string(), "name": "leaf01" }),
        );
        let interface = derived(
            "dcim.interface",
            json!({ "device": device.to_string(), "name": "eth0" }),
        );
        for (type_name, uid) in [
            ("dcim.site", site),
            ("dcim.device", device),
            ("dcim.interface", interface),
        ] {
            assert_eq!(
                object_of(&report, type_name).uid,
                uid,
                "{type_name} derives from its resolved key"
            );
        }
    }

    #[test]
    fn import_refuses_a_key_ref_cycle_by_name() {
        // two objects keyed on each other: neither uid can be derived first.
        // that inventory cannot validate, so import says which ref is stuck
        // and why instead of writing it.
        let schema = Schema {
            types: BTreeMap::from([
                (
                    "a.node".to_string(),
                    typed_type(&["peer"], &[("peer", ref_field("b.node"))]),
                ),
                (
                    "b.node".to_string(),
                    typed_type(&["peer"], &[("peer", ref_field("a.node"))]),
                ),
            ]),
        };
        let observation = observation_with_ids(
            &schema,
            &[
                ("a.node", 1, json!({ "peer": 2 })),
                ("b.node", 2, json!({ "peer": 1 })),
            ],
        );

        let error = import_err(observation, &schema);
        assert!(
            error.contains("1 reference(s) could not be resolved"),
            "{error}"
        );
        assert!(
            error.contains(
                "b.node.peer -> a.node 1: the a.node it names was read, but the two are keyed on each other, so neither derives a uid"
            ),
            "{error}"
        );
    }

    #[test]
    fn import_reports_every_unresolved_ref_at_once() {
        // one message per import, not one failure per ref: a stale inventory
        // usually breaks in several places and the operator wants the whole list.
        let schema = cable_schema(interface_ref());
        let observation = observation_of(
            &schema,
            &[
                ("c.cable", json!({ "name": "c1", "interface": 98 })),
                ("c.cable", json!({ "name": "c2", "interface": 99 })),
            ],
        );

        let error = import_err(observation, &schema);
        assert!(
            error.contains("2 reference(s) could not be resolved"),
            "{error}"
        );
        assert!(error.contains("-> b.interface 98"), "{error}");
        assert!(error.contains("-> b.interface 99"), "{error}");
    }

    /// a `c.cable` whose `interface` field has the given type, beside a
    /// `b.interface` type.
    fn cable_schema(interface: FieldType) -> Schema {
        Schema {
            types: BTreeMap::from([
                (
                    "b.interface".to_string(),
                    typed_type(&["name"], &[("name", string_field())]),
                ),
                (
                    "c.cable".to_string(),
                    typed_type(
                        &["name"],
                        &[
                            ("name", string_field()),
                            ("interface", field(interface, true)),
                        ],
                    ),
                ),
            ]),
        }
    }

    /// import one `c.cable` whose `interface` field carries the given type and
    /// value, with no `b.interface` read.
    fn unresolved_in(field_type: FieldType, value: serde_json::Value) -> String {
        let schema = cable_schema(field_type);
        let observation = observation_of(
            &schema,
            &[("c.cable", json!({ "name": "c1", "interface": value }))],
        );
        import_err(observation, &schema)
    }

    fn interface_ref() -> FieldType {
        FieldType::Ref {
            target: "b.interface".to_string(),
        }
    }

    #[test]
    fn import_refuses_a_ref_to_an_object_outside_the_observation() {
        // a ref whose target the read never returned has no uid, which
        // validation would report as `expected uuid, got number`; import knows
        // it is a missing object. every ref-bearing field type reports every
        // element, labelled with the field that holds it.
        let list_ref = FieldType::ListRef {
            target: "b.interface".to_string(),
        };
        let list_of_ref = FieldType::List {
            item: Box::new(interface_ref()),
        };
        let map_of_ref = FieldType::Map {
            value: Box::new(interface_ref()),
        };
        let cases: [(FieldType, serde_json::Value, &[&str]); 4] = [
            (
                interface_ref(),
                json!(99),
                &[
                    "c.cable.interface -> b.interface 99: state binds no b.interface to that backend id and the read did not return one, so there is no uid to point at",
                    "import reads only the types the schema in `-f` declares",
                ],
            ),
            (
                list_ref,
                json!([98, 99]),
                &[
                    "2 reference(s) could not be resolved",
                    "c.cable.interface -> b.interface 98",
                    "c.cable.interface -> b.interface 99",
                ],
            ),
            (
                list_of_ref,
                json!([99]),
                &["c.cable.interface -> b.interface 99"],
            ),
            (
                map_of_ref,
                json!({ "primary": 99 }),
                &["c.cable.interface -> b.interface 99"],
            ),
        ];
        for (field_type, value, lines) in cases {
            let error = unresolved_in(field_type, value);
            for line in lines {
                assert!(error.contains(line), "{line}: {error}");
            }
        }
    }

    #[test]
    fn import_drops_undeclared_fields() {
        // `last_updated` is server-computed and not in the schema; `label` is declared.
        let schema = schema_of(&[("dcim.cable", &["cable"], &["label"])]);
        let observation = observation_of(
            &schema,
            &[(
                "dcim.cable",
                json!({ "cable": "c1", "label": "uplink", "last_updated": "2026-06-09T00:00:00Z" }),
            )],
        );
        let report = import(observation, &schema);

        let object = &report.inventory.objects[0];
        assert!(
            object.fields.contains_key("label"),
            "declared field is kept"
        );
        assert!(
            !object.fields.contains_key("last_updated"),
            "undeclared field is dropped"
        );
        assert_eq!(object.fields.get("cable"), Some(&json!("c1")));
    }

    #[test]
    fn import_refuses_a_type_absent_from_the_schema() {
        // an observed type the schema does not declare would load nowhere, and
        // `validate` can only call it `unknown type`, which reads as the schema
        // in `-f` missing an entry. import asks for the schema's types and
        // nothing else, so it names the list it asked for instead.
        let schema = schema_of(&[("dcim.cable", &["cable"], &["label"])]);
        let observation = observation_of(
            &schema,
            &[("custom.thing", json!({ "anything": "goes", "count": 7 }))],
        );

        let error = import_err(observation, &schema);
        assert!(error.contains("- custom.thing: 1 object(s)"), "{error}");
        assert!(error.contains("import asked for dcim.cable"), "{error}");
    }

    #[test]
    fn import_names_the_empty_schema_rather_than_an_empty_list() {
        // the cli asks for `schema.types.keys()`, so an empty schema empties both
        // branches of the request. naming the list would render as nothing and
        // point away from the `-f`, which is the cause in this one case.
        let schema = schema_of(&[]);
        let observation =
            observation_of(&schema, &[("custom.thing", json!({ "anything": "goes" }))]);

        let error = import_err(observation, &schema);
        assert!(error.contains("- custom.thing: 1 object(s)"), "{error}");
        assert!(
            error.contains("the schema in `-f` declares no types, so import asked for nothing"),
            "{error}"
        );
        assert!(!error.contains("asked for ;"), "{error}");
    }

    #[test]
    fn import_refuses_a_ref_to_an_undeclared_type_as_undeclared() {
        // a ref to an object whose type the schema omits resolves, since the
        // read returned its target; the undeclared type is what is refused.
        let schema = Schema {
            types: BTreeMap::from([(
                "c.cable".to_string(),
                typed_type(
                    &["name"],
                    &[
                        ("name", string_field()),
                        ("interface", ref_field("b.interface")),
                    ],
                ),
            )]),
        };
        let observation = observation_of(
            &schema,
            &[
                ("c.cable", json!({ "name": "c1", "interface": 2 })),
                ("b.interface", json!({ "name": "eth0" })),
            ],
        );

        let error = import_err(observation, &schema);
        assert!(error.contains("- b.interface: 1 object(s)"), "{error}");
        assert!(!error.contains("could not be resolved"), "{error}");
    }

    #[test]
    fn import_refuses_a_key_two_backend_objects_hold() {
        let schema = schema_of(&[("dcim.site", &["slug"], &[])]);
        let observation = observation_of(
            &schema,
            &[
                ("dcim.site", json!({ "slug": "fra1" })),
                ("dcim.site", json!({ "slug": "fra1" })),
            ],
        );

        let error = import_err(observation, &schema);
        assert!(
            error.contains("1 key(s) name more than one backend object"),
            "{error}"
        );
        assert!(
            error.contains(r#"- dcim.site {"slug":"fra1"}: backend ids 1, 2"#),
            "{error}"
        );
    }

    #[test]
    fn import_warns_once_per_type_naming_its_dropped_fields() {
        let schema = schema_of(&[
            ("dcim.cable", &["cable"], &["label"]),
            ("dcim.site", &["site"], &["name"]),
        ]);
        let observation = observation_of(
            &schema,
            &[
                (
                    "dcim.cable",
                    json!({ "cable": "c1", "label": "uplink", "last_updated": "t" }),
                ),
                (
                    "dcim.cable",
                    json!({ "cable": "c2", "label": "downlink", "last_updated": "t", "created": "t" }),
                ),
                (
                    "dcim.site",
                    json!({ "site": "s1", "name": "hq", "last_updated": "t" }),
                ),
            ],
        );

        let _guard = IMPORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (report, logged) =
            crate::test_log::capture(|| import_unlocked(&MockAdapter { observation }, &schema));

        assert_eq!(report.inventory.objects.len(), 3);
        // one line per type, each field named once however many objects carry it.
        assert_eq!(
            logged.matches("dropped undeclared fields from").count(),
            2,
            "{logged}"
        );
        assert!(
            logged.contains(
                "import: dropped undeclared fields from dcim.cable: created, last_updated\n"
            ),
            "{logged}"
        );
        assert!(
            logged.contains("import: dropped undeclared fields from dcim.site: last_updated\n"),
            "{logged}"
        );
    }

    #[test]
    fn import_warns_nothing_when_all_fields_are_declared() {
        let schema = schema_of(&[("dcim.cable", &["cable"], &["label"])]);
        let observation = observation_of(
            &schema,
            &[("dcim.cable", json!({ "cable": "c1", "label": "uplink" }))],
        );

        let _guard = IMPORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (_report, logged) =
            crate::test_log::capture(|| import_unlocked(&MockAdapter { observation }, &schema));

        assert!(!logged.contains("undeclared field"), "{logged}");
    }
}
