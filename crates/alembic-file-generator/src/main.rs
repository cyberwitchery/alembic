//! generate files for testing (a huge plan.json or inventory.json)

use alembic_adapter_sdk::Op;
use alembic_core::{
    key_string, uid_v5, Inventory, JsonMap, Key, Object, Schema, Scope, ScopeEntry, ScopeValues,
    TypeName, Uid,
};
use alembic_engine::Plan;
use anyhow::{ensure, Context, Result};
use clap::{Parser, ValueEnum};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

const DEVICE: &str = "dcim.device";
const SITE: &str = "dcim.site";
const ROLE: &str = "dcim.devicerole";
const MODEL: &str = "dcim.devicetype";
const MANUFACTURER: &str = "dcim.manufacturer";
const INTERFACE: &str = "dcim.interface";
const CABLE: &str = "dcim.cable";
// nautobot places devices in locations of a location type, keeps roles in
// extras, and points at a status object where netbox takes a string.
const LOCATION: &str = "dcim.location";
const LOCATION_TYPE: &str = "dcim.locationtype";
const EXTRAS_ROLE: &str = "extras.role";
const STATUS: &str = "extras.status";
// statuses nautobot ships, so a create of one is adopted by its name.
const ACTIVE: &str = "Active";
const CONNECTED: &str = "Connected";

// the devices are spread over fixed support pools, so the artifact stays linear
// in the device count while every declared ref resolves. keep `MANUFACTURERS`
// no larger than `MODELS`: `objects` emits `min(n, pool)` of each, which only
// covers the manufacturers the models reference while that holds.
const MANUFACTURERS: usize = 2;
const MODELS: usize = 4;
const ROLES: usize = 4;
const SITES: usize = 8;

/// what the generator emits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Kind {
    Plan,
    Inventory,
}

impl Kind {
    fn default_output(self) -> &'static str {
        match self {
            Kind::Plan => "plan.json",
            Kind::Inventory => "inventory.json",
        }
    }
}

/// the backend whose types and fields the generated objects take.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Adapter {
    Netbox,
    Nautobot,
}

impl Adapter {
    /// the type the devices are placed in, and the device field naming it.
    fn site(self) -> (&'static str, &'static str) {
        match self {
            Adapter::Netbox => (SITE, "site"),
            Adapter::Nautobot => (LOCATION, "location"),
        }
    }

    fn role(self) -> &'static str {
        match self {
            Adapter::Netbox => ROLE,
            Adapter::Nautobot => EXTRAS_ROLE,
        }
    }
}

/// how the devices are cabled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Topology {
    /// interfaces spread over the devices in turn, neighbours cabled in pairs.
    Pairs,
    /// each device linked to the next.
    Chain,
    /// a chain closed back to the first device, from three devices on.
    Ring,
    /// every other device linked to the first.
    Star,
    /// every device linked to every other; cables grow with the square.
    Mesh,
    /// every leaf linked to every spine; the first `--spines` devices are spines.
    LeafSpine,
}

/// an interface, as its number on the device and the device's index.
type Port = (usize, usize);

/// the interfaces the generator emits and the cables between them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Cabling {
    interfaces: Vec<Port>,
    cables: Vec<(Port, Port)>,
}

impl Cabling {
    /// `num_interfaces` interfaces over the devices in turn, neighbours cabled.
    fn pairs(num_devices: usize, num_interfaces: usize) -> Result<Self> {
        ensure!(
            num_devices > 0 || num_interfaces == 0,
            "{num_interfaces} interfaces need at least one device to sit on"
        );
        let interfaces: Vec<Port> = (0..num_interfaces).map(|i| (i, i % num_devices)).collect();
        // neighbours sit on neighbouring devices, so a cable joins two devices;
        // with only one there is nothing to cable it to.
        let cables = if num_devices < 2 {
            Vec::new()
        } else {
            let (pairs, _) = interfaces.as_chunks::<2>();
            pairs.iter().map(|&[a, b]| (a, b)).collect()
        };
        Ok(Cabling { interfaces, cables })
    }

    /// one cable per link, each end on the next free interface of its device.
    fn links(num_devices: usize, links: &[(usize, usize)]) -> Result<Self> {
        let mut ports = vec![0; num_devices];
        let mut cabling = Cabling {
            interfaces: Vec::new(),
            cables: Vec::new(),
        };
        for &(a, b) in links {
            ensure!(a != b, "device_{a} cannot be linked to itself");
            let [a, b] = [a, b].map(|device| {
                let port = ports[device];
                ports[device] += 1;
                (port, device)
            });
            cabling.interfaces.extend([a, b]);
            cabling.cables.push((a, b));
        }
        Ok(cabling)
    }
}

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// the number of devices to generate; the support objects, interfaces and cables come on top.
    #[clap(short, long, default_value = "10")]
    num_devices: usize,
    /// the number of interfaces under `--topology pairs`, spread over the devices;
    /// defaults to one per device. neighbours are paired with a cable, so an odd one
    /// out, or every interface on a single device, stays uncabled. needs at least
    /// one device.
    #[clap(short = 'i', long)]
    num_interfaces: Option<usize>,
    /// how the devices are cabled; every topology but `pairs` gives each link an
    /// interface on both ends, so it takes no `--num-interfaces`.
    #[clap(short, long, value_enum, default_value_t = Topology::Pairs)]
    topology: Topology,
    /// the number of spines under `--topology leaf-spine`; defaults to 2.
    #[clap(long)]
    spines: Option<usize>,
    /// the kind of file to generate.
    #[clap(short, long, value_enum, default_value_t = Kind::Plan)]
    kind: Kind,
    /// the backend whose types and fields the objects take, so the file applies to it as is.
    #[clap(short, long, value_enum, default_value_t = Adapter::Netbox)]
    adapter: Adapter,
    /// output file; defaults to plan.json or inventory.json, per --kind.
    #[clap(short, long)]
    output: Option<PathBuf>,
}

impl Args {
    fn cabling(&self) -> Result<Cabling> {
        let n = self.num_devices;
        ensure!(
            self.topology == Topology::LeafSpine || self.spines.is_none(),
            "--spines only applies to --topology leaf-spine"
        );
        let links = match self.topology {
            Topology::Pairs => return Cabling::pairs(n, self.num_interfaces.unwrap_or(n)),
            Topology::Chain => chain(n),
            Topology::Ring => ring(n),
            Topology::Star => star(n),
            Topology::Mesh => mesh(n),
            Topology::LeafSpine => leaf_spine(n, self.spines.unwrap_or(2))?,
        };
        ensure!(
            self.num_interfaces.is_none(),
            "--num-interfaces only applies to --topology pairs; the other topologies give each link its own interfaces"
        );
        Cabling::links(n, &links)
    }
}

/// device `i` linked to device `i + 1`.
fn chain(n: usize) -> Vec<(usize, usize)> {
    (1..n).map(|i| (i - 1, i)).collect()
}

/// a chain whose last device links back to the first. two devices are a chain:
/// closing it would cable the same pair twice.
fn ring(n: usize) -> Vec<(usize, usize)> {
    let mut links = chain(n);
    if n > 2 {
        links.push((n - 1, 0));
    }
    links
}

fn star(n: usize) -> Vec<(usize, usize)> {
    (1..n).map(|i| (0, i)).collect()
}

fn mesh(n: usize) -> Vec<(usize, usize)> {
    (0..n)
        .flat_map(|a| (a + 1..n).map(move |b| (a, b)))
        .collect()
}

/// devices `0..spines` are spines, the rest leaves, each leaf linked to every spine.
fn leaf_spine(n: usize, spines: usize) -> Result<Vec<(usize, usize)>> {
    ensure!(
        n == 0 || (spines > 0 && spines < n),
        "leaf-spine needs at least one spine and one leaf: {n} devices, {spines} spines"
    );
    Ok((spines..n)
        .flat_map(|leaf| (0..spines).map(move |spine| (spine, leaf)))
        .collect())
}

fn main() -> Result<()> {
    let args = Args::parse();
    let cabling = args.cabling()?;
    let output = args
        .output
        .unwrap_or_else(|| PathBuf::from(args.kind.default_output()));
    write_json(
        &render(args.kind, args.adapter, args.num_devices, &cabling)?,
        &output,
    )
}

/// build the requested artifact and render it as pretty json.
fn render(kind: Kind, adapter: Adapter, num_devices: usize, cabling: &Cabling) -> Result<String> {
    match kind {
        Kind::Plan => serde_json::to_string_pretty(&build_plan(adapter, num_devices, cabling)?),
        Kind::Inventory => {
            serde_json::to_string_pretty(&build_inventory(adapter, num_devices, cabling)?)
        }
    }
    .context("serializing artifact")
}

/// build a plan of create operations, one per generated object.
fn build_plan(adapter: Adapter, num_devices: usize, cabling: &Cabling) -> Result<Plan> {
    let ops = objects(adapter, num_devices, cabling)?
        .into_iter()
        .map(create_op)
        .collect();
    Ok(Plan {
        schema: schema(adapter)?,
        ops,
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    })
}

/// build an inventory of the same objects the plan creates.
fn build_inventory(adapter: Adapter, num_devices: usize, cabling: &Cabling) -> Result<Inventory> {
    let schema = schema(adapter)?;
    Ok(Inventory {
        scope: scope(adapter, &schema),
        schema,
        objects: objects(adapter, num_devices, cabling)?,
    })
}

/// what an inventory is complete over. nautobot ships statuses and roles of
/// its own, so a nautobot inventory leaves the statuses out and claims only the
/// generator's role names; netbox ships none of the generated types.
fn scope(adapter: Adapter, schema: &Schema) -> Option<Scope> {
    if adapter == Adapter::Netbox {
        return None;
    }
    let roles: Vec<Value> = (0..ROLES).map(|i| json!(slug_of(EXTRAS_ROLE, i))).collect();
    let entries = schema
        .types
        .keys()
        .filter(|type_name| type_name.as_str() != STATUS)
        .map(|type_name| {
            let entry = if type_name == EXTRAS_ROLE {
                ScopeEntry::from([("name".to_string(), ScopeValues::Many(roles.clone()))])
            } else {
                ScopeEntry::new()
            };
            (type_name.clone(), entry)
        });
    Some(Scope(entries.collect()))
}

fn create_op(desired: Object) -> Op {
    Op::Create {
        uid: desired.uid,
        type_name: desired.type_name.clone(),
        desired,
    }
}

fn write_json(json: &str, path: &Path) -> Result<()> {
    fs::write(path, json).with_context(|| format!("writing to {}", path.display()))
}

/// the objects a generated artifact carries: the support pools first, then the
/// devices, their interfaces and the cables between them.
///
/// each pool is capped at the device count as well as its own size, so every
/// emitted support object is referenced by at least one device.
fn objects(adapter: Adapter, num_devices: usize, cabling: &Cabling) -> Result<Vec<Object>> {
    let mut objects = Vec::new();
    if adapter == Adapter::Nautobot {
        if num_devices > 0 {
            objects.push(status(ACTIVE)?);
            objects.push(support_object(
                adapter,
                LOCATION_TYPE,
                0,
                [content_types()],
            )?);
        }
        if !cabling.cables.is_empty() {
            objects.push(status(CONNECTED)?);
        }
    }
    for i in 0..num_devices.min(MANUFACTURERS) {
        objects.push(manufacturer(adapter, i)?);
    }
    for i in 0..num_devices.min(MODELS) {
        objects.push(model(adapter, i)?);
    }
    for i in 0..num_devices.min(ROLES) {
        objects.push(role(adapter, i)?);
    }
    for i in 0..num_devices.min(SITES) {
        objects.push(site(adapter, i)?);
    }

    for i in 0..num_devices {
        objects.push(device(adapter, i)?);
    }

    for &(i, device) in &cabling.interfaces {
        objects.push(interface(adapter, i, device)?);
    }
    for &(a, b) in &cabling.cables {
        objects.push(cable(adapter, a, b)?);
    }
    Ok(objects)
}

fn manufacturer(adapter: Adapter, i: usize) -> Result<Object> {
    let attrs = match adapter {
        Adapter::Netbox => vec![("name".to_string(), json!(format!("Manufacturer {i}")))],
        Adapter::Nautobot => Vec::new(),
    };
    support_object(adapter, MANUFACTURER, i, attrs)
}

fn model(adapter: Adapter, i: usize) -> Result<Object> {
    let mut attrs = vec![(
        "manufacturer".to_string(),
        object_ref(adapter, MANUFACTURER, i % MANUFACTURERS),
    )];
    if adapter == Adapter::Netbox {
        attrs.push(("model".to_string(), json!(format!("Model {i}"))));
    }
    support_object(adapter, MODEL, i, attrs)
}

fn role(adapter: Adapter, i: usize) -> Result<Object> {
    let attrs = match adapter {
        Adapter::Netbox => ("name".to_string(), json!(format!("Role {i}"))),
        Adapter::Nautobot => content_types(),
    };
    support_object(adapter, adapter.role(), i, [attrs])
}

fn site(adapter: Adapter, i: usize) -> Result<Object> {
    let attrs = match adapter {
        Adapter::Netbox => [
            ("name".to_string(), json!(format!("Site {i}"))),
            ("status".to_string(), json!("active")),
        ],
        Adapter::Nautobot => [
            ("status".to_string(), status_ref(ACTIVE)),
            (
                "location_type".to_string(),
                object_ref(adapter, LOCATION_TYPE, 0),
            ),
        ],
    };
    support_object(adapter, adapter.site().0, i, attrs)
}

/// the models a nautobot role or location type admits.
fn content_types() -> (String, Value) {
    ("content_types".to_string(), json!([DEVICE]))
}

/// a nautobot status, keyed on the name it ships with.
fn status(name: &str) -> Result<Object> {
    object(
        STATUS,
        status_key(name),
        [("name".to_string(), json!(name))],
    )
}

fn status_key(name: &str) -> Key {
    Key::from(BTreeMap::from([("name".to_string(), json!(name))]))
}

fn status_ref(name: &str) -> Value {
    json!(uid_of(STATUS, &status_key(name)).to_string())
}

/// build a single `dcim.device`, pointing at one member of each support pool.
fn device(adapter: Adapter, i: usize) -> Result<Object> {
    let name = device_name(i);
    let (site_type, site_field) = adapter.site();
    let status = match adapter {
        Adapter::Netbox => json!("active"),
        Adapter::Nautobot => status_ref(ACTIVE),
    };
    // `name` is declared in both `key` and `fields`, so it is carried in both.
    object(
        DEVICE,
        device_key(i),
        [
            ("name".to_string(), json!(name)),
            (
                site_field.to_string(),
                object_ref(adapter, site_type, i % SITES),
            ),
            (
                "role".to_string(),
                object_ref(adapter, adapter.role(), i % ROLES),
            ),
            (
                "device_type".to_string(),
                object_ref(adapter, MODEL, i % MODELS),
            ),
            ("status".to_string(), status),
        ],
    )
}

fn device_name(i: usize) -> String {
    format!("device_{i}")
}

fn device_key(i: usize) -> Key {
    Key::from(BTreeMap::from([(
        "name".to_string(),
        json!(device_name(i)),
    )]))
}

/// build a single `dcim.interface` on device `device`.
fn interface(adapter: Adapter, i: usize, device: usize) -> Result<Object> {
    let key = interface_key(i, device);
    // `device` and `name` are declared in both `key` and `fields`, so they are carried in both.
    let mut attrs = BTreeMap::clone(&key);
    attrs.extend([
        ("type".to_string(), json!("25gbase-x-sfp28")),
        ("enabled".to_string(), Value::Bool(true)),
    ]);
    if adapter == Adapter::Nautobot {
        attrs.insert("status".to_string(), status_ref(ACTIVE));
    }
    object(INTERFACE, key, attrs)
}

fn interface_name(i: usize) -> String {
    format!("interface_{i}")
}

fn interface_key(i: usize, device: usize) -> Key {
    Key::from(BTreeMap::from([
        (
            "device".to_string(),
            json!(uid_of(DEVICE, &device_key(device)).to_string()),
        ),
        ("name".to_string(), json!(interface_name(i))),
    ]))
}

/// build a single `dcim.cable` joining interfaces `a` and `b`, each given as
/// `(interface, device)`. the label names both ends, so a cable is the same
/// identity across runs only while it joins the same two interfaces.
fn cable(adapter: Adapter, a: (usize, usize), b: (usize, usize)) -> Result<Object> {
    let end = |(i, device)| format!("{}:{}", device_name(device), interface_name(i));
    let label = json!(format!("{}-{}", end(a), end(b)));
    let uid = |(i, device)| uid_of(INTERFACE, &interface_key(i, device));
    let mut attrs = BTreeMap::from([("label".to_string(), label.clone())]);
    match adapter {
        Adapter::Netbox => attrs.extend([
            ("a_terminations".to_string(), json!([uid(a)])),
            ("b_terminations".to_string(), json!([uid(b)])),
        ]),
        // nautobot takes one interface per end, as a type and an id.
        Adapter::Nautobot => attrs.extend([
            ("status".to_string(), status_ref(CONNECTED)),
            ("termination_a_type".to_string(), json!(INTERFACE)),
            ("termination_a_id".to_string(), json!(uid(a))),
            ("termination_b_type".to_string(), json!(INTERFACE)),
            ("termination_b_id".to_string(), json!(uid(b))),
        ]),
    }
    object(
        CABLE,
        Key::from(BTreeMap::from([("label".to_string(), label)])),
        attrs,
    )
}

/// support object `i` of `type_name`, carrying its key as an attribute too.
fn support_object(
    adapter: Adapter,
    type_name: &str,
    i: usize,
    attrs: impl IntoIterator<Item = (String, Value)>,
) -> Result<Object> {
    let key = support_key(adapter, type_name, i);
    let mut all = BTreeMap::clone(&key);
    all.extend(attrs);
    object(type_name, key, all)
}

/// build an object whose uid is derived from its key, as the engine's own
/// canonical path does. `Object::new` rejects an empty key, so a pool that
/// stopped filling one could not be written out.
fn object(
    type_name: &str,
    key: Key,
    attrs: impl IntoIterator<Item = (String, Value)>,
) -> Result<Object> {
    let uid = uid_of(type_name, &key);
    Object::new(
        uid,
        TypeName::new(type_name),
        key,
        JsonMap::from(BTreeMap::from_iter(attrs)),
    )
    .with_context(|| format!("building a {type_name}"))
}

/// the uid of the `type_name` object keyed on `key`.
fn uid_of(type_name: &str, key: &Key) -> Uid {
    uid_v5(type_name, &key_string(key))
}

fn slug_of(type_name: &str, i: usize) -> String {
    // the type name is already a valid slug bar the dot separating its parts.
    format!("{}_{i}", type_name.replace('.', "_"))
}

/// netbox keys a support object on its slug; nautobot has none, so the same
/// value keys its name, or a device type's model.
fn support_key(adapter: Adapter, type_name: &str, i: usize) -> Key {
    let field = match adapter {
        Adapter::Netbox => "slug",
        Adapter::Nautobot if type_name == MODEL => "model",
        Adapter::Nautobot => "name",
    };
    Key::from(BTreeMap::from([(
        field.to_string(),
        json!(slug_of(type_name, i)),
    )]))
}

/// the uid of support object `i`, as a ref attribute value.
fn object_ref(adapter: Adapter, type_name: &str, i: usize) -> Value {
    json!(uid_of(type_name, &support_key(adapter, type_name, i)).to_string())
}

/// the schema every artifact for `adapter` carries.
fn schema(adapter: Adapter) -> Result<Schema> {
    let schema_yaml = match adapter {
        Adapter::Netbox => NETBOX_SCHEMA,
        Adapter::Nautobot => NAUTOBOT_SCHEMA,
    };
    alembic_engine::yaml::from_str(schema_yaml).context("parsing embedded schema")
}

const NETBOX_SCHEMA: &str = r"
types:
    dcim.manufacturer:
      key:
        slug:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
    dcim.devicerole:
      key:
        slug:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
    dcim.devicetype:
      key:
        slug:
          type: slug
      fields:
        manufacturer:
          type: ref
          target: dcim.manufacturer
        model:
          type: string
        slug:
          type: slug
    dcim.site:
      key:
        slug:
          type: slug
      fields:
        name:
          type: string
        slug:
          type: slug
        status:
          type: string
    dcim.device:
      key:
        name:
          type: slug
      fields:
        name:
          type: slug
        site:
          type: ref
          target: dcim.site
        role:
          type: ref
          target: dcim.devicerole
        device_type:
          type: ref
          target: dcim.devicetype
        status:
          type: string
    dcim.interface:
      key:
        device:
          type: ref
          target: dcim.device
        name:
          type: slug
      fields:
        name:
          type: slug
        device:
          type: ref
          target: dcim.device
        type:
          type: string
        enabled:
          type: bool
    dcim.cable:
      key: { label: { type: string } }
      fields:
        label: { type: string }
        a_terminations: { type: list_ref, target: dcim.interface }
        b_terminations: { type: list_ref, target: dcim.interface }";

const NAUTOBOT_SCHEMA: &str = r"
types:
    extras.status:
      key: { name: { type: string } }
      fields:
        name: { type: string }
    extras.role:
      key: { name: { type: string } }
      fields:
        name: { type: string }
        content_types: { type: json }
    dcim.locationtype:
      key: { name: { type: string } }
      fields:
        name: { type: string }
        content_types: { type: json }
    dcim.location:
      key: { name: { type: string } }
      fields:
        name: { type: string }
        status: { type: ref, target: extras.status }
        location_type: { type: ref, target: dcim.locationtype }
    dcim.manufacturer:
      key: { name: { type: string } }
      fields:
        name: { type: string }
    dcim.devicetype:
      key: { model: { type: string } }
      fields:
        manufacturer: { type: ref, target: dcim.manufacturer }
        model: { type: string }
    dcim.device:
      key: { name: { type: string } }
      fields:
        name: { type: string }
        location: { type: ref, target: dcim.location }
        role: { type: ref, target: extras.role }
        device_type: { type: ref, target: dcim.devicetype }
        status: { type: ref, target: extras.status }
    dcim.interface:
      key:
        device: { type: ref, target: dcim.device }
        name: { type: string }
      fields:
        name: { type: string }
        device: { type: ref, target: dcim.device }
        type: { type: string }
        status: { type: ref, target: extras.status }
        enabled: { type: bool }
    dcim.cable:
      key: { label: { type: string } }
      fields:
        label: { type: string }
        status: { type: ref, target: extras.status }
        termination_a_type: { type: string }
        termination_a_id: { type: ref, target: dcim.interface }
        termination_b_type: { type: string }
        termination_b_id: { type: ref, target: dcim.interface }";

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::validate_inventory;
    use std::collections::BTreeSet;

    const INTERFACES: usize = 8;
    const ADAPTERS: [Adapter; 2] = [Adapter::Netbox, Adapter::Nautobot];

    fn parse(args: &[&str]) -> Args {
        Args::try_parse_from(["alembic-file-generator"].iter().chain(args))
            .expect("args should parse")
    }

    fn num_interfaces(args: &[&str]) -> usize {
        parse(args)
            .cabling()
            .expect("args should cable")
            .interfaces
            .len()
    }

    /// the default cabling: `i` interfaces over `n` devices, neighbours paired.
    fn paired(n: usize, i: usize) -> Cabling {
        Cabling::pairs(n, i).expect("pairs should cable")
    }

    #[test]
    fn interfaces_default_to_one_per_device() {
        assert_eq!(num_interfaces(&["-n", "1000"]), 1000);
        assert_eq!(num_interfaces(&[]), 10);
        assert_eq!(num_interfaces(&["-n", "0"]), 0);
    }

    #[test]
    fn an_explicit_interface_count_wins() {
        assert_eq!(num_interfaces(&["-n", "1000", "-i", "8"]), 8);
    }

    fn create_ops(plan: &Plan) -> Vec<&Op> {
        plan.ops
            .iter()
            .filter(|op| matches!(op, Op::Create { .. }))
            .collect()
    }

    fn devices(objects: &[Object]) -> Vec<&Object> {
        objects
            .iter()
            .filter(|object| object.type_name.as_str() == DEVICE)
            .collect()
    }

    /// the plan's own objects, lifted into an inventory carrying its schema.
    fn plan_as_inventory(plan: &Plan) -> Inventory {
        Inventory {
            scope: None,
            schema: plan.schema.clone(),
            objects: plan
                .ops
                .iter()
                .map(|op| match op {
                    Op::Create { desired, .. } => desired.clone(),
                    other => panic!("expected a create op, got {other:?}"),
                })
                .collect(),
        }
    }

    fn errors(inventory: &Inventory) -> Vec<String> {
        validate_inventory(inventory)
            .errors
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn every_declared_type_is_generated() {
        // the schema is only worth carrying for the types the generator emits,
        // so the claim is checked against the schema rather than a second list.
        for adapter in ADAPTERS {
            let inventory = build_inventory(adapter, 20, &paired(20, INTERFACES))
                .expect("inventory should build");
            let emitted: BTreeSet<_> = inventory
                .objects
                .iter()
                .map(|object| object.type_name.to_string())
                .collect();
            for type_name in inventory.schema.types.keys() {
                assert!(
                    emitted.contains(type_name),
                    "{adapter:?} schema declares {type_name} but nothing generates it"
                );
            }
        }
    }

    #[test]
    fn generated_inventory_validates_against_the_embedded_schema() {
        // the regression the generator shipped: empty keys made every device
        // one identity, and `validate` rejected the lot.
        for adapter in ADAPTERS {
            for n in [0, 1, 2, 3, 17, 40] {
                let inventory =
                    build_inventory(adapter, n, &paired(n, n)).expect("inventory should build");
                assert_eq!(
                    errors(&inventory),
                    Vec::<String>::new(),
                    "{adapter:?} at n = {n}"
                );
            }
        }
    }

    #[test]
    fn generated_plan_objects_validate_as_an_inventory() {
        for n in [0, 1, 3, 17] {
            let plan = build_plan(Adapter::Netbox, n, &paired(n, n)).expect("plan should build");
            let inventory = plan_as_inventory(&plan);
            assert_eq!(errors(&inventory), Vec::<String>::new(), "at n = {n}");
        }
    }

    #[test]
    fn every_object_derives_its_uid_from_its_key() {
        for adapter in ADAPTERS {
            let inventory = build_inventory(adapter, 30, &paired(30, INTERFACES))
                .expect("inventory should build");
            for object in &inventory.objects {
                assert_eq!(
                    object.uid,
                    uid_v5(object.type_name.as_str(), &key_string(&object.key)),
                    "{} {:?}",
                    object.type_name,
                    object.key
                );
            }
        }
    }

    /// the uids some object's attrs point at.
    fn referenced(objects: &[Object]) -> BTreeSet<Uid> {
        objects
            .iter()
            .flat_map(|object| object.attrs.values())
            .flat_map(|value| {
                value
                    .as_array()
                    .map_or(std::slice::from_ref(value), Vec::as_slice)
            })
            .filter_map(|value| value.as_str())
            .filter_map(|raw| Uid::parse_str(raw).ok())
            .collect()
    }

    /// the names of the interfaces no cable ends on.
    fn uncabled(objects: &[Object]) -> Vec<String> {
        let referenced = referenced(objects);
        objects
            .iter()
            .filter(|object| object.type_name.as_str() == INTERFACE)
            .filter(|object| !referenced.contains(&object.uid))
            .map(|object| object.attrs["name"].as_str().expect("a name").to_string())
            .collect()
    }

    #[test]
    fn every_support_object_is_referenced() {
        // an unreferenced pool member is dead weight in every generated file;
        // which interfaces stay uncabled is pinned by its own tests below.
        for adapter in ADAPTERS {
            for (n, i) in [(1, 8), (3, 8), (9, 7), (40, 8), (40, 40)] {
                let inventory =
                    build_inventory(adapter, n, &paired(n, i)).expect("inventory should build");
                let referenced = referenced(&inventory.objects);
                for object in &inventory.objects {
                    if [DEVICE, INTERFACE, CABLE].contains(&object.type_name.as_str()) {
                        continue;
                    }
                    assert!(
                        referenced.contains(&object.uid),
                        "{adapter:?}: nothing references {} at n = {n}, i = {i}",
                        key_string(&object.key)
                    );
                }
            }
        }
    }

    #[test]
    fn every_interface_is_cabled_at_an_even_count() {
        for (n, i) in [(2, 8), (3, 8), (9, 2), (40, 40)] {
            let objects = objects(Adapter::Netbox, n, &paired(n, i)).expect("objects should build");
            assert_eq!(
                uncabled(&objects),
                Vec::<String>::new(),
                "at n = {n}, i = {i}"
            );
        }
    }

    #[test]
    fn an_odd_interface_out_is_left_uncabled() {
        for (n, i) in [(2, 1), (5, 7), (9, 9)] {
            let objects = objects(Adapter::Netbox, n, &paired(n, i)).expect("objects should build");
            assert_eq!(
                uncabled(&objects),
                vec![interface_name(i - 1)],
                "at n = {n}, i = {i}"
            );
        }
    }

    #[test]
    fn support_pools_are_fixed_so_growth_is_linear() {
        // interfaces and cables scale with their own count, so only the pools
        // are counted here.
        let support = |n| {
            let inventory =
                build_inventory(Adapter::Netbox, n, &paired(n, n)).expect("inventory should build");
            inventory
                .objects
                .iter()
                .filter(|object| ![DEVICE, INTERFACE, CABLE].contains(&object.type_name.as_str()))
                .count()
        };
        let pools = MANUFACTURERS + MODELS + ROLES + SITES;
        assert_eq!(support(0), 0);
        assert_eq!(support(1), 4);
        assert_eq!(support(1000), pools);
        assert_eq!(support(2000), pools);
    }

    #[test]
    fn the_default_interface_count_grows_with_the_devices() {
        let pools = MANUFACTURERS + MODELS + ROLES + SITES;
        for n in [1000, 2001] {
            let objects = objects(Adapter::Netbox, n, &paired(n, n)).expect("objects should build");
            // a device, an interface and half a cable each.
            assert_eq!(objects.len(), pools + n + n + n / 2, "at n = {n}");
        }
    }

    /// the device each interface sits on, by interface uid.
    fn interface_devices(objects: &[Object]) -> BTreeMap<String, Value> {
        objects
            .iter()
            .filter(|object| object.type_name.as_str() == INTERFACE)
            .map(|object| (object.uid.to_string(), object.attrs["device"].clone()))
            .collect()
    }

    fn cables(objects: &[Object]) -> Vec<&Object> {
        objects
            .iter()
            .filter(|object| object.type_name.as_str() == CABLE)
            .collect()
    }

    #[test]
    fn interface_count_is_independent_of_the_device_count() {
        for (n, i) in [(3, 8), (20, 8), (5, 0), (5, 7)] {
            let objects = objects(Adapter::Netbox, n, &paired(n, i)).expect("objects should build");
            assert_eq!(interface_devices(&objects).len(), i, "at n = {n}, i = {i}");
            assert_eq!(cables(&objects).len(), i / 2, "at n = {n}, i = {i}");
        }
    }

    #[test]
    fn interfaces_are_spread_over_the_devices_in_turn() {
        let objects = objects(Adapter::Netbox, 3, &paired(3, 8)).expect("objects should build");
        for (i, object) in objects
            .iter()
            .filter(|object| object.type_name.as_str() == INTERFACE)
            .enumerate()
        {
            let device = device(Adapter::Netbox, i % 3).expect("device should build");
            assert_eq!(object.attrs["device"], json!(device.uid.to_string()));
        }
    }

    #[test]
    fn interfaces_without_devices_are_rejected() {
        assert_eq!(
            Cabling::pairs(0, 8).unwrap_err().to_string(),
            "8 interfaces need at least one device to sit on"
        );
        assert!(parse(&["-n", "0", "-i", "8"]).cabling().is_err());
        let objects = objects(Adapter::Netbox, 0, &paired(0, 0)).expect("objects should build");
        assert!(objects.is_empty());
    }

    #[test]
    fn one_device_means_no_cables() {
        let objects = objects(Adapter::Netbox, 1, &paired(1, 8)).expect("objects should build");
        assert_eq!(interface_devices(&objects).len(), 8);
        assert!(cables(&objects).is_empty());
        assert_eq!(uncabled(&objects).len(), 8);
    }

    #[test]
    fn a_cable_is_labelled_by_both_of_its_ends() {
        let joined = cable(Adapter::Netbox, (0, 0), (1, 1)).expect("cable should build");
        assert_eq!(
            joined.key.get("label"),
            Some(&json!("device_0:interface_0-device_1:interface_1"))
        );

        // the same pair of interface names on other devices is another cable.
        let elsewhere = cable(Adapter::Netbox, (0, 0), (1, 2)).expect("cable should build");
        assert_ne!(joined.uid, elsewhere.uid);
    }

    #[test]
    fn cables_join_two_devices_once_there_are_two() {
        for (n, i) in [(2, 8), (3, 8), (4, 8), (8, 8), (2, 20), (20, 8)] {
            let objects = objects(Adapter::Netbox, n, &paired(n, i)).expect("objects should build");
            let on = interface_devices(&objects);
            for cable in cables(&objects) {
                let end = |side: &str| {
                    let uid = cable.attrs[side][0].as_str().expect("a uid string");
                    on[uid].clone()
                };
                assert_ne!(
                    end("a_terminations"),
                    end("b_terminations"),
                    "a cable loops on one device at n = {n}, i = {i}"
                );
            }
        }
    }

    #[test]
    fn build_plan_has_an_op_per_generated_object() {
        let plan =
            build_plan(Adapter::Netbox, 7, &paired(7, INTERFACES)).expect("plan should build");
        let objects =
            objects(Adapter::Netbox, 7, &paired(7, INTERFACES)).expect("objects should build");
        assert_eq!(plan.ops.len(), objects.len());
        assert_eq!(create_ops(&plan).len(), objects.len());
        assert_eq!(devices(&objects).len(), 7);
    }

    #[test]
    fn build_plan_with_zero_ops_is_empty() {
        let plan = build_plan(Adapter::Netbox, 0, &paired(0, 0)).expect("empty plan should build");
        assert!(plan.ops.is_empty());
        let inventory = build_inventory(Adapter::Netbox, 0, &paired(0, 0))
            .expect("empty inventory should build");
        assert!(inventory.objects.is_empty());
    }

    /// whether `scope` has an entry for the object's type that admits its key.
    fn in_scope(scope: &Scope, object: &Object) -> bool {
        scope.0.get(object.type_name.as_str()).is_some_and(|entry| {
            entry
                .iter()
                .all(|(field, values)| object.key.get(field).is_some_and(|v| values.admits(v)))
        })
    }

    /// the inventory `alembic-file-generator -a nautobot -k inventory` writes.
    fn nautobot_inventory(args: &[&str]) -> Inventory {
        let args = parse(&[&["-a", "nautobot", "-k", "inventory"], args].concat());
        let cabling = args.cabling().expect("should cable");
        let json = render(args.kind, args.adapter, args.num_devices, &cabling)
            .expect("inventory should render");
        serde_json::from_str(&json).expect("rendered inventory should parse")
    }

    #[test]
    fn a_nautobot_inventory_scope_leaves_out_the_statuses_nautobot_ships() {
        // without a scope an inventory is complete over every declared type,
        // and `--allow-delete` would plan deletes of nautobot's own statuses.
        for (args, cables) in [
            (&["-n", "4", "-t", "ring"][..], true),
            (&["-n", "1"], false),
        ] {
            let inventory = nautobot_inventory(args);
            assert_eq!(
                inventory
                    .objects
                    .iter()
                    .any(|o| o.type_name.as_str() == CABLE),
                cables,
                "{args:?}"
            );
            let scope = inventory
                .scope
                .as_ref()
                .expect("nautobot inventory has a scope");
            let claimed: BTreeSet<&String> = scope.0.keys().collect();
            let declared: BTreeSet<&String> = inventory
                .schema
                .types
                .keys()
                .filter(|type_name| type_name.as_str() != STATUS)
                .collect();
            assert_eq!(claimed, declared, "{args:?}");
            for object in &inventory.objects {
                assert_eq!(
                    in_scope(scope, object),
                    object.type_name.as_str() != STATUS,
                    "{args:?}: {} {:?}",
                    object.type_name,
                    object.key
                );
            }
        }
    }

    #[test]
    fn a_nautobot_inventory_claims_only_the_generators_roles() {
        let inventory = nautobot_inventory(&["-n", "1"]);
        let scope = inventory.scope.expect("nautobot inventory has a scope");
        let roles = &scope.0[EXTRAS_ROLE]["name"];
        for i in 0..ROLES {
            assert!(roles.admits(&json!(slug_of(EXTRAS_ROLE, i))), "role {i}");
        }
        assert!(!roles.admits(&json!("a role nautobot ships")));
    }

    #[test]
    fn build_inventory_carries_the_same_schema_as_the_plan() {
        let plan =
            build_plan(Adapter::Netbox, 3, &paired(3, INTERFACES)).expect("plan should build");
        let inventory = build_inventory(Adapter::Netbox, 3, &paired(3, INTERFACES))
            .expect("inventory should build");
        assert_eq!(inventory.schema, plan.schema);
        assert_eq!(
            inventory.objects,
            objects(Adapter::Netbox, 3, &paired(3, INTERFACES)).expect("objects should build"),
            "the two kinds describe the same objects"
        );
    }

    #[test]
    fn every_op_agrees_with_the_object_it_carries() {
        let plan =
            build_plan(Adapter::Netbox, 9, &paired(9, INTERFACES)).expect("plan should build");
        for op in &plan.ops {
            let Op::Create {
                uid,
                type_name,
                desired,
            } = op
            else {
                panic!("expected a create op, got {op:?}");
            };
            assert_eq!(desired.uid, *uid);
            assert_eq!(desired.type_name, *type_name);
        }
    }

    #[test]
    fn device_carries_its_name_in_the_key_and_resolves_its_refs() {
        let device = device(Adapter::Netbox, 42).expect("device should build");
        assert_eq!(device.type_name, TypeName::new(DEVICE));
        assert_eq!(device.key.get("name"), Some(&json!("device_42")));
        assert_eq!(device.attrs.get("name"), Some(&json!("device_42")));
        assert_eq!(device.uid, uid_v5(DEVICE, &key_string(&device.key)));

        // 42 % 8, 42 % 4 and 42 % 4 pick the pool members.
        assert_eq!(
            device.attrs.get("site"),
            Some(&object_ref(Adapter::Netbox, SITE, 2))
        );
        assert_eq!(
            device.attrs.get("role"),
            Some(&object_ref(Adapter::Netbox, ROLE, 2))
        );
        assert_eq!(
            device.attrs.get("device_type"),
            Some(&object_ref(Adapter::Netbox, MODEL, 2))
        );
    }

    #[test]
    fn interface_names_are_unique_per_device_not_globally() {
        let on = |device| interface(Adapter::Netbox, 0, device).expect("interface should build");
        let (a, b) = (on(1), on(2));
        assert_eq!(a.key.get("name"), b.key.get("name"));
        assert_eq!(a.key.get("device"), a.attrs.get("device"));
        assert_ne!(key_string(&a.key), key_string(&b.key));
        assert_ne!(a.uid, b.uid);
    }

    #[test]
    fn generation_is_deterministic_down_to_the_bytes() {
        // `Key`'s field order is what `key_string` hashes and what the uid is
        // derived from, so the rendered bytes are pinned rather than assumed.
        assert_eq!(
            key_string(&device(Adapter::Netbox, 1).expect("device should build").key),
            r#"{"name":"device_1"}"#
        );
        assert_eq!(
            key_string(
                &manufacturer(Adapter::Netbox, 1)
                    .expect("manufacturer should build")
                    .key
            ),
            r#"{"slug":"dcim_manufacturer_1"}"#
        );

        for kind in [Kind::Plan, Kind::Inventory] {
            let first = render(kind, Adapter::Netbox, 5, &paired(5, INTERFACES))
                .expect("artifact should render");
            let second = render(kind, Adapter::Netbox, 5, &paired(5, INTERFACES))
                .expect("artifact should render");
            assert_eq!(first, second, "{kind:?} is not byte-stable");
        }
    }

    /// render an artifact through the write path and read it back.
    fn round_trip(kind: Kind, num_devices: usize) -> String {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("out.json");
        let json = render(
            kind,
            Adapter::Netbox,
            num_devices,
            &paired(num_devices, INTERFACES),
        )
        .expect("artifact should render");
        write_json(&json, &path).expect("artifact should write");
        fs::read_to_string(&path).expect("output should exist")
    }

    #[test]
    fn written_json_round_trips_as_the_type_it_names() {
        let plan: Plan = serde_json::from_str(&round_trip(Kind::Plan, 3))
            .expect("output should be valid plan json");
        assert_eq!(create_ops(&plan).len(), plan.ops.len());
        assert_eq!(devices(&plan_as_inventory(&plan).objects).len(), 3);

        let inventory: Inventory = serde_json::from_str(&round_trip(Kind::Inventory, 3))
            .expect("output should be valid inventory json");
        assert_eq!(devices(&inventory.objects).len(), 3);
        assert_eq!(errors(&inventory), Vec::<String>::new());
    }

    #[test]
    fn write_json_errors_on_unwritable_path() {
        let dir = tempfile::tempdir().expect("temp dir");
        // a path whose parent directory does not exist cannot be written.
        let path = dir.path().join("does/not/exist/plan.json");
        let json = render(Kind::Plan, Adapter::Netbox, 1, &paired(1, INTERFACES))
            .expect("plan should render");
        let err = write_json(&json, &path).unwrap_err();
        assert_eq!(err.to_string(), format!("writing to {}", path.display()));
    }

    #[test]
    fn output_defaults_follow_the_kind() {
        assert_eq!(Kind::Plan.default_output(), "plan.json");
        assert_eq!(Kind::Inventory.default_output(), "inventory.json");
    }

    fn cabling(args: &[&str]) -> Result<Cabling> {
        parse(args).cabling()
    }

    /// the devices each cable joins, as device indices, in emitted order.
    fn cabled_devices(n: usize, links: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
        let objects = objects(
            Adapter::Netbox,
            n,
            &Cabling::links(n, &links).expect("links should cable"),
        )
        .expect("objects should build");
        let on = interface_devices(&objects);
        let index = |uid: &Value| {
            (0..n)
                .find(|&d| {
                    *uid == json!(device(Adapter::Netbox, d).expect("device").uid.to_string())
                })
                .expect("a generated device")
        };
        cables(&objects)
            .iter()
            .map(|cable| {
                let end = |side: &str| index(&on[cable.attrs[side][0].as_str().expect("a uid")]);
                (end("a_terminations"), end("b_terminations"))
            })
            .collect()
    }

    #[test]
    fn each_topology_links_the_devices_it_names() {
        assert_eq!(chain(4), vec![(0, 1), (1, 2), (2, 3)]);
        assert_eq!(ring(4), vec![(0, 1), (1, 2), (2, 3), (3, 0)]);
        assert_eq!(star(4), vec![(0, 1), (0, 2), (0, 3)]);
        assert_eq!(mesh(4).len(), 6);
        assert_eq!(
            leaf_spine(5, 2).expect("leaf-spine"),
            vec![(0, 2), (1, 2), (0, 3), (1, 3), (0, 4), (1, 4)]
        );
    }

    #[test]
    fn small_topologies_do_not_double_or_loop() {
        // a ring of two would cable the same pair twice
        assert_eq!(ring(2), chain(2));
        for n in [0, 1] {
            for links in [chain(n), ring(n), star(n), mesh(n)] {
                assert!(links.is_empty(), "at n = {n}");
            }
        }
        assert!(leaf_spine(0, 2).expect("no devices, no links").is_empty());
    }

    #[test]
    fn leaf_spine_needs_a_spine_and_a_leaf() {
        for (n, spines) in [(2, 2), (3, 0), (1, 1)] {
            assert_eq!(
                leaf_spine(n, spines).unwrap_err().to_string(),
                format!("leaf-spine needs at least one spine and one leaf: {n} devices, {spines} spines")
            );
        }
    }

    #[test]
    fn every_link_gets_its_own_interface_on_both_ends() {
        for (name, n, links) in [
            ("ring", 6, ring(6)),
            ("mesh", 5, mesh(5)),
            ("leaf-spine", 6, leaf_spine(6, 2).expect("leaf-spine")),
        ] {
            let objects = objects(
                Adapter::Netbox,
                n,
                &Cabling::links(n, &links).expect("links should cable"),
            )
            .expect("objects should build");
            assert_eq!(cables(&objects).len(), links.len(), "{name}");
            assert_eq!(interface_devices(&objects).len(), 2 * links.len(), "{name}");
            assert_eq!(uncabled(&objects), Vec::<String>::new(), "{name}");
            assert_eq!(cabled_devices(n, links.clone()), links, "{name}");
            let inventory = Inventory {
                schema: schema(Adapter::Netbox).expect("schema"),
                scope: None,
                objects,
            };
            assert_eq!(errors(&inventory), Vec::<String>::new(), "{name}");
        }
    }

    #[test]
    fn a_device_numbers_its_interfaces_from_zero() {
        // the hub of a star carries one interface per spoke, the spokes one each
        let objects = objects(
            Adapter::Netbox,
            4,
            &Cabling::links(4, &star(4)).expect("links should cable"),
        )
        .expect("objects should build");
        let names_on = |d: usize| -> Vec<String> {
            let uid = json!(device(Adapter::Netbox, d).expect("device").uid.to_string());
            objects
                .iter()
                .filter(|o| o.type_name.as_str() == INTERFACE && o.attrs["device"] == uid)
                .map(|o| o.attrs["name"].as_str().expect("a name").to_string())
                .collect()
        };
        assert_eq!(names_on(0), ["interface_0", "interface_1", "interface_2"]);
        assert_eq!(names_on(3), ["interface_0"]);
    }

    #[test]
    fn the_cli_picks_the_topology() {
        assert_eq!(cabling(&[]).expect("default"), paired(10, 10));
        assert_eq!(
            cabling(&["-n", "4", "-t", "ring"]).expect("ring"),
            Cabling::links(4, &ring(4)).expect("ring")
        );
        assert_eq!(
            cabling(&["-n", "6", "--topology", "leaf-spine", "--spines", "3"]).expect("leaf-spine"),
            Cabling::links(6, &leaf_spine(6, 3).expect("leaf-spine")).expect("leaf-spine")
        );
        assert_eq!(
            cabling(&["-n", "6", "-t", "leaf-spine"]).expect("two spines by default"),
            Cabling::links(6, &leaf_spine(6, 2).expect("leaf-spine")).expect("leaf-spine")
        );
    }

    #[test]
    fn the_cli_refuses_flags_the_topology_does_not_use() {
        assert_eq!(
            cabling(&["-t", "mesh", "-i", "8"]).unwrap_err().to_string(),
            "--num-interfaces only applies to --topology pairs; the other topologies give each link its own interfaces"
        );
        assert_eq!(
            cabling(&["--spines", "2"]).unwrap_err().to_string(),
            "--spines only applies to --topology leaf-spine"
        );
    }

    /// render what `args` asks for, as the binary would write it.
    fn rendered(args: &[&str]) -> String {
        let args = parse(args);
        let cabling = args.cabling().expect("args should cable");
        render(args.kind, args.adapter, args.num_devices, &cabling).expect("artifact should render")
    }

    #[test]
    fn netbox_stays_the_default_down_to_the_bytes() {
        // the fixtures are what the generator wrote before it took `--adapter`.
        assert_eq!(parse(&[]).adapter, Adapter::Netbox);
        assert_eq!(
            rendered(&["-n", "3", "-t", "ring"]),
            include_str!("../fixtures/netbox-ring-3.plan.json")
        );
        assert_eq!(
            rendered(&["-n", "3", "-i", "5", "-k", "inventory", "-a", "netbox"]),
            include_str!("../fixtures/netbox-pairs-3.inventory.json")
        );
    }

    #[test]
    fn an_unknown_adapter_is_refused() {
        assert_eq!(parse(&["--adapter", "nautobot"]).adapter, Adapter::Nautobot);
        for value in ["infrahub", "django", ""] {
            let args = ["alembic-file-generator", "--adapter", value];
            assert!(Args::try_parse_from(args).is_err(), "{value:?}");
        }
    }

    #[test]
    fn a_nautobot_plan_takes_nautobot_types_and_resolves_every_ref() {
        let nautobot = [
            STATUS,
            EXTRAS_ROLE,
            LOCATION_TYPE,
            LOCATION,
            MANUFACTURER,
            MODEL,
            DEVICE,
            INTERFACE,
            CABLE,
        ];
        let topologies: [&[&str]; 5] = [
            &["-t", "ring", "-n", "4"],
            &["-t", "leaf-spine", "-n", "6"],
            &["-n", "9", "-i", "7"],
            &["-n", "1"],
            &["-n", "0"],
        ];
        for args in topologies {
            let parsed = parse(args);
            let cabling = parsed.cabling().expect("args should cable");
            let plan = build_plan(Adapter::Nautobot, parsed.num_devices, &cabling)
                .expect("plan should build");
            let inventory = plan_as_inventory(&plan);
            for type_name in plan.schema.types.keys() {
                assert!(nautobot.contains(&type_name.as_str()), "{type_name}");
            }
            for object in &inventory.objects {
                assert!(
                    nautobot.contains(&object.type_name.as_str()),
                    "{} in {args:?}",
                    object.type_name
                );
            }
            let uids: BTreeSet<Uid> = inventory.objects.iter().map(|object| object.uid).collect();
            let refs = referenced(&inventory.objects);
            assert_eq!(refs.is_empty(), parsed.num_devices == 0, "{args:?}");
            assert!(
                refs.is_subset(&uids),
                "{args:?}: {:?}",
                refs.difference(&uids)
            );
            assert_eq!(errors(&inventory), Vec::<String>::new(), "{args:?}");
        }
    }

    #[test]
    fn a_nautobot_cable_names_one_interface_per_end_and_a_status() {
        let joined = cable(Adapter::Nautobot, (0, 0), (1, 1)).expect("cable should build");
        let interface_uid = |i, d| json!(uid_of(INTERFACE, &interface_key(i, d)).to_string());
        assert_eq!(joined.attrs["termination_a_id"], interface_uid(0, 0));
        assert_eq!(joined.attrs["termination_b_id"], interface_uid(1, 1));
        assert_eq!(joined.attrs["termination_a_type"], json!(INTERFACE));
        assert_eq!(joined.attrs["status"], status_ref(CONNECTED));
        // the identity is the label either way.
        assert_eq!(
            joined.uid,
            cable(Adapter::Netbox, (0, 0), (1, 1)).expect("cable").uid
        );
    }
}
