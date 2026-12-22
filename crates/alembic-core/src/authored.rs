//! the inventory file: objects as written, read by no type yet.
//!
//! nothing works on this shape. [`Tree::join`] reads it into the tree, and a
//! tree is written back as it.

use crate::ir::{JsonMap, Schema, SourceLocation, TypeName, Uid};
use crate::tree::{self, Node, Tree, UidExpr};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;

/// an inventory as its file holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    pub schema: Schema,
    /// what this inventory asserts completeness over; see [`Scope`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Scope>,
    #[serde(default)]
    pub objects: Vec<Object>,
}

/// an object as its file holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Object {
    /// a uuid string, or `{ v5: { type, stable } }`, read as the uid it names.
    #[serde(deserialize_with = "authored_uid")]
    pub uid: Uid,
    #[serde(rename = "type", alias = "kind")]
    pub type_name: TypeName,
    /// every field the object holds, key fields included.
    #[serde(default)]
    pub fields: JsonMap,
    /// where the object is written, when that is known.
    #[serde(skip)]
    pub source: Option<SourceLocation>,
}

impl Object {
    pub fn new(uid: Uid, type_name: TypeName, fields: JsonMap) -> Self {
        Self {
            uid,
            type_name,
            fields,
            source: None,
        }
    }
}

// dispatched on the value's shape, so a typo inside `v5:` reports the field
// rather than "did not match any variant".
fn authored_uid<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Uid, D::Error> {
    struct UidVisitor;

    fn read_as_number<E: de::Error>() -> E {
        E::custom("uid reads as a number; quote it")
    }

    impl<'de> Visitor<'de> for UidVisitor {
        type Value = Uid;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a uuid string or a `v5:` mapping")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Uid, E> {
            Uid::deserialize(de::value::StrDeserializer::<E>::new(value))
        }

        // an unquoted uuid of only digits reads as a number, its text already
        // lost: 32 digits as an integer, a leading zero or an `e` as a float.
        fn visit_u128<E: de::Error>(self, _: u128) -> Result<Uid, E> {
            Err(read_as_number())
        }

        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Uid, E> {
            Err(read_as_number())
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Uid, A::Error> {
            let expr = UidExpr::deserialize(de::value::MapAccessDeserializer::new(map))?;
            expr.mint().map_err(de::Error::custom)
        }
    }

    deserializer.deserialize_any(UidVisitor)
}

/// what an inventory asserts completeness over, per type: delete detection and
/// the drift report's `extra` are defined inside it (`docs/inventory.md`).
/// absent, the inventory is complete over every declared type, the historical
/// behavior. an empty entry covers the whole type; a non-empty entry matches
/// observed objects whose named key fields hold one of the listed values.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Scope(pub BTreeMap<String, ScopeEntry>);

/// one type's scope: key field name to the value, or values, it may hold.
pub type ScopeEntry = BTreeMap<String, ScopeValues>;

/// a scope constraint's right-hand side: one scalar value or a list of them.
/// `Many` is declared first: untagged deserialization tries variants in order,
/// and `One(Value)` accepts any json — an array would land there and read as
/// one array-valued constraint instead of a list of values. an array at the
/// constraint position therefore always means a list of allowed values, and
/// validation rejects composite values inside it: a `json`-typed key can hold
/// an array, but that value has no unambiguous spelling here, so such a key is
/// scoped whole-type or not at all.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScopeValues {
    Many(Vec<Value>),
    One(Value),
}

impl ScopeValues {
    /// the allowed values, one or many.
    pub fn values(&self) -> &[Value] {
        match self {
            Self::One(value) => std::slice::from_ref(value),
            Self::Many(values) => values,
        }
    }
}

impl From<&Tree> for Inventory {
    fn from(tree: &Tree) -> Self {
        Self {
            schema: tree.schema().clone(),
            scope: tree.scope().map(Scope::from),
            objects: tree.nodes().iter().map(Object::from).collect(),
        }
    }
}

impl From<&Node> for Object {
    fn from(node: &Node) -> Self {
        Self {
            uid: node.uid,
            type_name: node.type_name().clone(),
            fields: tree::fields_to_json(&node.fields),
            source: node.source.clone(),
        }
    }
}

impl From<&tree::Scope> for Scope {
    fn from(scope: &tree::Scope) -> Self {
        let written = |values: &Vec<tree::Value>| match values.as_slice() {
            [value] => ScopeValues::One(value.to_json()),
            values => ScopeValues::Many(values.iter().map(tree::Value::to_json).collect()),
        };
        let entry = |entry: &BTreeMap<String, Vec<tree::Value>>| {
            let fields = entry.iter();
            fields
                .map(|(field, values)| (field.clone(), written(values)))
                .collect()
        };
        Self(
            scope
                .0
                .iter()
                .map(|(name, fields)| (name.clone(), entry(fields)))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn a_scope_value_list_deserializes_as_many() {
        // untagged tries variants in order and `One(Value)` accepts any json,
        // so `Many` must come first or a list reads as one array-valued
        // constraint and every documented multi-value scope fails validation.
        let scope: Scope =
            serde_json::from_value(json!({ "dcim.site": { "slug": ["fra1", "fra2"] } })).unwrap();
        let values = &scope.0["dcim.site"]["slug"];
        assert!(
            matches!(values, ScopeValues::Many(v) if v.len() == 2),
            "{values:?}"
        );
        assert_eq!(values.values(), [json!("fra1"), json!("fra2")]);
    }

    #[test]
    fn a_scalar_scope_value_still_deserializes_as_one() {
        let scope: Scope =
            serde_json::from_value(json!({ "dcim.site": { "slug": "fra1" } })).unwrap();
        let values = &scope.0["dcim.site"]["slug"];
        assert!(matches!(values, ScopeValues::One(v) if v == "fra1"));
        assert_eq!(values.values(), [json!("fra1")]);
    }

    #[test]
    fn object_rejects_an_unknown_key() {
        let err = serde_json::from_value::<Object>(json!({
            "uid": Uuid::from_u128(1).to_string(),
            "type": "dcim.site",
            "fields": { "slug": "fra1" },
            "attributes": { "name": "FRA1" },
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `attributes`"), "{}", err);
    }

    #[test]
    fn object_rejects_a_key_or_attrs_map() {
        // the key is fields, so an object holds one map and no other.
        for stray in ["key", "attrs"] {
            let err = serde_json::from_value::<Object>(json!({
                "uid": Uuid::from_u128(1).to_string(),
                "type": "dcim.site",
                "fields": { "name": "FRA1" },
                stray: { "slug": "fra1" },
            }))
            .unwrap_err()
            .to_string();
            assert!(
                err.contains(&format!("unknown field `{stray}`")),
                "{stray}: {err}"
            );
        }
    }

    #[test]
    fn inventory_rejects_an_unknown_key() {
        let err = serde_json::from_value::<Inventory>(json!({
            "schema": { "types": {} },
            "object": [],
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `object`"), "{}", err);
    }

    fn site(slug: &str) -> Object {
        let fields = BTreeMap::from([("slug".to_string(), json!(slug))]);
        Object::new(
            Uuid::from_u128(1),
            TypeName::new("dcim.site"),
            JsonMap::from(fields),
        )
    }

    #[test]
    fn object_source_not_serialized() {
        let obj = Object {
            source: Some(SourceLocation::file_line("test.yaml", 10)),
            ..site("x")
        };
        let value = serde_json::to_value(&obj).unwrap();
        assert!(value.get("source").is_none());
    }

    #[test]
    fn object_roundtrips_with_its_fields() {
        let json = json!({
            "uid": Uuid::from_u128(1).to_string(),
            "type": "dcim.site",
            "fields": { "slug": "fra1", "name": "FRA1" },
        });
        let object: Object = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(object.fields.get_str("slug"), Some("fra1"));
        assert_eq!(serde_json::to_value(&object).unwrap(), json);
    }

    #[test]
    fn object_keeps_the_kind_alias_and_rejects_the_skipped_source_field() {
        let object: Object = serde_json::from_value(json!({
            "uid": Uuid::from_u128(1).to_string(),
            "kind": "dcim.site",
            "fields": { "slug": "fra1" },
        }))
        .unwrap();
        assert_eq!(object.type_name.as_str(), "dcim.site");
        assert!(object.source.is_none());

        // `source` is `#[serde(skip)]`, so it is not an accepted input key.
        let err = serde_json::from_value::<Object>(json!({
            "uid": Uuid::from_u128(1).to_string(),
            "type": "dcim.site",
            "fields": { "slug": "fra1" },
            "source": "inv.yaml:1",
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `source`"), "{}", err);
    }

    #[test]
    fn inventory_roundtrip() {
        let json = json!({
            "schema": {
                "types": {
                    "dcim.site": {
                        "key": ["slug"],
                        "fields": { "slug": { "type": "string" }, "name": { "type": "string" } }
                    }
                }
            },
            "objects": [
                {
                    "uid": "00000000-0000-0000-0000-000000000001",
                    "type": "dcim.site",
                    "fields": { "slug": "fra1", "name": "FRA1" }
                }
            ]
        });
        let inv: Inventory = serde_json::from_value(json).unwrap();
        assert_eq!(inv.schema.types.len(), 1);
        assert_eq!(inv.objects.len(), 1);
        assert_eq!(inv.objects[0].type_name.as_str(), "dcim.site");
        let back = serde_json::to_value(&inv).unwrap();
        let back_inv: Inventory = serde_json::from_value(back).unwrap();
        assert_eq!(back_inv, inv);
    }

    #[test]
    fn an_object_uid_is_a_uuid_or_what_it_derives_from() {
        let read = |uid: Value| {
            serde_json::from_value::<Object>(json!({"uid": uid, "type": "site", "fields": {}}))
                .map(|object| object.uid)
                .map_err(|err| err.to_string())
        };
        let uuid = "00000000-0000-0000-0000-000000000001";
        assert_eq!(read(json!(uuid)), Ok(uuid.parse().unwrap()));
        assert_eq!(
            read(json!({"v5": {"type": "site", "stable": "fra1"}})),
            Ok(crate::uid_v5("site", "fra1"))
        );
        let quote_it = "uid reads as a number; quote it";
        assert_eq!(read(json!(1e31)), Err(quote_it.to_string()));
        let digits = de::value::U128Deserializer::<de::value::Error>::new(u128::MAX);
        assert_eq!(authored_uid(digits).unwrap_err().to_string(), quote_it);
        let refused = |uid| read(uid).unwrap_err();
        assert!(refused(json!({"v5": {"type": " ", "stable": "fra1"}})).contains("non-empty"));
        assert!(refused(json!({"v5": {"type": "site", "stabel": "x"}})).contains("`stabel`"));
        assert!(refused(json!(true)).contains("a uuid string or a `v5:` mapping"));
    }
}
