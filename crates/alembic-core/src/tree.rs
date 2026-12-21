//! the converted tree: an inventory's objects joined with its schema, so each
//! value is held as its field's type reads it.

use crate::ir::{FieldSchema, Inventory, SourceLocation, TypeName, TypeSchema, Uid};
use crate::validation::{self, ValidationReport};
use std::collections::BTreeMap;
use std::sync::Arc;

/// an integer a json number can hold: `i64::MIN..=u64::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Int(i128);

impl Int {
    pub fn get(self) -> i128 {
        self.0
    }
}

impl From<i64> for Int {
    fn from(value: i64) -> Self {
        Self(i128::from(value))
    }
}

impl From<u64> for Int {
    fn from(value: u64) -> Self {
        Self(i128::from(value))
    }
}

/// a reference to another object, by the type its field targets and the uid.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ref {
    pub target: TypeName,
    pub uid: Uid,
}

/// a field value as its type reads it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// the null a `nullable` field holds.
    Null,
    Bool(bool),
    Int(Int),
    Float(f64),
    /// a value of any type checked as text: `string`, `text`, `enum`, `slug`,
    /// `uuid`, the network types and the rfc 3339 ones.
    Str(String),
    /// a `json` field's value, as written.
    Json(serde_json::Value),
    /// a `list`, or a `list_ref` as a list of refs.
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Ref(Ref),
}

/// a schema type as objects are joined against it: one field map, and the
/// names of the fields that form the key.
#[derive(Debug, Clone, PartialEq)]
pub struct Type {
    pub name: TypeName,
    /// key field names, sorted.
    pub key: Vec<String>,
    /// every declared field, key fields included.
    pub fields: BTreeMap<String, FieldSchema>,
}

impl Type {
    pub(crate) fn new(name: &str, schema: &TypeSchema) -> Self {
        let mut fields = schema.fields.clone();
        fields.extend(schema.key.clone());
        Self {
            name: TypeName::new(name),
            key: schema.key.keys().cloned().collect(),
            fields,
        }
    }
}

/// one object of the tree.
#[derive(Debug, Clone)]
pub struct Node {
    pub uid: Uid,
    pub ty: Arc<Type>,
    /// every field the object holds, key fields included.
    pub fields: BTreeMap<String, Value>,
    pub source: Option<SourceLocation>,
}

impl Node {
    /// the key fields and their values, in key order.
    pub fn key(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.ty
            .key
            .iter()
            .filter_map(|field| Some((field.as_str(), self.fields.get(field)?)))
    }
}

/// an inventory that passed validation, joined with its schema.
#[derive(Debug, Clone, Default)]
pub struct Tree {
    types: BTreeMap<String, Arc<Type>>,
    nodes: Vec<Node>,
    by_uid: BTreeMap<Uid, usize>,
}

impl Tree {
    /// join `inventory`'s objects with its schema, or report what
    /// [`validate_inventory`](crate::validate_inventory) reports.
    pub fn join(inventory: &Inventory) -> Result<Self, ValidationReport> {
        let (types, nodes, report) = validation::join(inventory);
        if report.is_err() {
            return Err(report);
        }
        let by_uid = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.uid, index))
            .collect();
        Ok(Self {
            types,
            nodes,
            by_uid,
        })
    }

    /// the declared type named `name`.
    pub fn ty(&self, name: &str) -> Option<&Arc<Type>> {
        self.types.get(name)
    }

    /// every declared type, by name.
    pub fn types(&self) -> impl Iterator<Item = &Arc<Type>> {
        self.types.values()
    }

    /// the objects, in inventory order.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// the object with `uid`.
    pub fn get(&self, uid: Uid) -> Option<&Node> {
        self.nodes.get(*self.by_uid.get(&uid)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::validation::{validate_inventory, ValidationError};
    use serde_json::json;

    const SITE: &str = "00000000-0000-0000-0000-000000000001";
    const DEVICE: &str = "00000000-0000-0000-0000-000000000002";

    fn uid(raw: &str) -> Uid {
        Uid::parse_str(raw).unwrap()
    }

    fn inventory(device_attrs: serde_json::Value) -> Inventory {
        serde_json::from_value(json!({
            "schema": { "types": {
                "site": {
                    "key": { "slug": { "type": "slug" } },
                    "fields": { "slug": { "type": "slug" }, "name": { "type": "string" } }
                },
                "device": {
                    "key": { "site": { "type": "ref", "target": "site" }, "name": { "type": "slug" } },
                    "fields": {
                        "mtu": { "type": "int" },
                        "weight": { "type": "float" },
                        "up": { "type": "bool" },
                        "status": { "type": "enum", "values": ["active", "planned"] },
                        "note": { "type": "text", "nullable": true },
                        "tags": { "type": "list", "item": { "type": "string" } },
                        "labels": { "type": "map", "value": { "type": "int" } },
                        "sites": { "type": "list_ref", "target": "site" },
                        "extra": { "type": "json" }
                    }
                }
            } },
            "objects": [
                { "uid": SITE, "type": "site",
                  "key": { "slug": "fra1" }, "attrs": { "slug": "fra1", "name": "FRA1" } },
                { "uid": DEVICE, "type": "device",
                  "key": { "site": SITE, "name": "leaf01" }, "attrs": device_attrs }
            ]
        }))
        .unwrap()
    }

    fn str(raw: &str) -> Value {
        Value::Str(raw.to_string())
    }

    fn site_ref() -> Value {
        Value::Ref(Ref {
            target: TypeName::new("site"),
            uid: uid(SITE),
        })
    }

    #[test]
    fn join_reads_each_value_by_its_type() {
        let tree = Tree::join(&inventory(json!({
            "mtu": 1500,
            "weight": 2,
            "up": true,
            "status": "active",
            "note": null,
            "tags": ["a", "b"],
            "labels": { "rack": 12 },
            "sites": [SITE],
            "extra": { "any": [1, "two"] }
        })))
        .unwrap();

        let device = tree.get(uid(DEVICE)).unwrap();
        assert_eq!(device.ty.name.as_str(), "device");
        let expected = BTreeMap::from([
            ("site".to_string(), site_ref()),
            ("name".to_string(), str("leaf01")),
            ("mtu".to_string(), Value::Int(Int::from(1500_i64))),
            ("weight".to_string(), Value::Float(2.0)),
            ("up".to_string(), Value::Bool(true)),
            ("status".to_string(), str("active")),
            ("note".to_string(), Value::Null),
            ("tags".to_string(), Value::List(vec![str("a"), str("b")])),
            (
                "labels".to_string(),
                Value::Map(BTreeMap::from([(
                    "rack".to_string(),
                    Value::Int(Int::from(12_i64)),
                )])),
            ),
            ("sites".to_string(), Value::List(vec![site_ref()])),
            (
                "extra".to_string(),
                Value::Json(json!({ "any": [1, "two"] })),
            ),
        ]);
        assert_eq!(device.fields, expected);
    }

    // an int past `i64::MAX` is still an int, not a float.
    #[test]
    fn join_reads_an_unsigned_int_past_i64() {
        let tree = Tree::join(&inventory(json!({ "mtu": u64::MAX }))).unwrap();
        let device = tree.get(uid(DEVICE)).unwrap();
        assert_eq!(
            device.fields.get("mtu"),
            Some(&Value::Int(Int::from(u64::MAX)))
        );
        assert_eq!(Int::from(u64::MAX).get(), i128::from(u64::MAX));
    }

    // a key field lives in the one field map, whether attrs repeats it or not.
    #[test]
    fn join_holds_a_key_field_once() {
        let tree = Tree::join(&inventory(json!({}))).unwrap();

        let site = tree.get(uid(SITE)).unwrap();
        assert_eq!(site.ty.key, ["slug"]);
        assert_eq!(
            site.fields,
            BTreeMap::from([
                ("slug".to_string(), str("fra1")),
                ("name".to_string(), str("FRA1")),
            ])
        );

        let device = tree.get(uid(DEVICE)).unwrap();
        let key: Vec<_> = device.key().collect();
        assert_eq!(key, [("name", &str("leaf01")), ("site", &site_ref())]);
        assert!(device.ty.fields.contains_key("site"));
    }

    #[test]
    fn join_refuses_an_attrs_copy_that_differs_from_the_key() {
        let mut inventory = inventory(json!({}));
        inventory.objects[0]
            .attrs
            .insert("slug".to_string(), json!("muc1"));

        let report = Tree::join(&inventory).unwrap_err();
        assert_eq!(
            report.errors,
            [ValidationError::InvalidValue {
                field: "site.slug".to_string(),
                expected: "the key's \"fra1\"".to_string(),
                actual: "\"muc1\"".to_string(),
            }]
        );
    }

    #[test]
    fn join_fails_with_the_report_validation_gives() {
        let inventory = inventory(json!({ "mtu": "1500", "sites": [DEVICE], "bogus": 1 }));

        let report = Tree::join(&inventory).unwrap_err();
        assert_eq!(report.errors, validate_inventory(&inventory).errors);
        assert_eq!(report.errors.len(), 3);
    }

    #[test]
    fn a_ref_names_a_node_of_its_target_type() {
        let tree = Tree::join(&inventory(json!({}))).unwrap();
        let device = tree.get(uid(DEVICE)).unwrap();
        let Some(Value::Ref(site)) = device.fields.get("site") else {
            panic!("site is not a ref");
        };
        let target = tree.get(site.uid).unwrap();
        assert_eq!(target.ty.name, site.target);
        assert!(Arc::ptr_eq(&target.ty, tree.ty("site").unwrap()));
        assert_eq!(tree.nodes().len(), 2);
        assert_eq!(tree.types().count(), 2);
    }
}
