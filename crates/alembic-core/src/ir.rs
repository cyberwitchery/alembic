//! data model types for alembic.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use uuid::Uuid;

/// source location for tracking where an object was defined.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceLocation {
    /// path to the source file.
    pub file: PathBuf,
    /// line number in the file (1-indexed), if known.
    pub line: Option<usize>,
    /// column number in the file (1-indexed), if known.
    pub column: Option<usize>,
}

impl SourceLocation {
    /// create a source location with just a file path.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            file: path.into(),
            line: None,
            column: None,
        }
    }

    /// create a source location with file and line number.
    pub fn file_line(path: impl Into<PathBuf>, line: usize) -> Self {
        Self {
            file: path.into(),
            line: Some(line),
            column: None,
        }
    }
}

impl fmt::Display for SourceLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.file.display())?;
        if let Some(line) = self.line {
            write!(f, ":{}", line)?;
            if let Some(col) = self.column {
                write!(f, ":{}", col)?;
            }
        }
        Ok(())
    }
}

/// stable object identifier (uuid).
pub type Uid = Uuid;

/// json object wrapper for typed access and stricter boundaries.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Eq, Hash)]
#[serde(transparent)]
pub struct JsonMap(pub BTreeMap<String, Value>);

impl JsonMap {
    pub fn into_inner(self) -> BTreeMap<String, Value> {
        self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.get(key)?.as_str()
    }

    pub fn get_bool(&self, key: &str) -> Option<bool> {
        self.get(key)?.as_bool()
    }

    pub fn get_i64(&self, key: &str) -> Option<i64> {
        self.get(key)?.as_i64()
    }

    pub fn get_f64(&self, key: &str) -> Option<f64> {
        self.get(key)?.as_f64()
    }
}

impl Deref for JsonMap {
    type Target = BTreeMap<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for JsonMap {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<BTreeMap<String, Value>> for JsonMap {
    fn from(map: BTreeMap<String, Value>) -> Self {
        Self(map)
    }
}

impl From<JsonMap> for BTreeMap<String, Value> {
    fn from(map: JsonMap) -> Self {
        map.0
    }
}

/// a backend's own identifier for an object: an integer or a string.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BackendId {
    Int(u64),
    String(String),
}

impl fmt::Display for BackendId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackendId::Int(id) => write!(f, "{}", id),
            BackendId::String(id) => write!(f, "{}", id),
        }
    }
}

impl From<u64> for BackendId {
    fn from(id: u64) -> Self {
        BackendId::Int(id)
    }
}

impl From<String> for BackendId {
    fn from(id: String) -> Self {
        BackendId::String(id)
    }
}

pub const ALEMBIC_UID_NAMESPACE: Uuid = Uuid::from_bytes([
    0x45, 0x93, 0x1a, 0x5f, 0x6c, 0x2b, 0x49, 0x6a, 0x9b, 0x6f, 0x8f, 0x77, 0x7d, 0x4f, 0x3a, 0x1c,
]);

pub fn uid_v5(type_name: &str, stable: &str) -> Uid {
    let name = format!("{type_name}:{stable}");
    Uuid::new_v5(&ALEMBIC_UID_NAMESPACE, name.as_bytes())
}

/// canonical object type name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TypeName(String);

impl TypeName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Display for TypeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// field type definition in the schema.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldType {
    String,
    Text,
    Int,
    Float,
    Bool,
    Uuid,
    Date,
    Datetime,
    Time,
    Json,
    IpAddress,
    Cidr,
    Prefix,
    Mac,
    Slug,
    Enum { values: Vec<String> },
    List { item: Box<FieldType> },
    Map { value: Box<FieldType> },
    Ref { target: String },
    ListRef { target: String },
}

/// format constraints for string fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldFormat {
    Slug,
    IpAddress,
    Cidr,
    Prefix,
    Mac,
    Uuid,
}

impl Serialize for FieldType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;
        match self {
            FieldType::String => serializer.serialize_str("string"),
            FieldType::Text => serializer.serialize_str("text"),
            FieldType::Int => serializer.serialize_str("int"),
            FieldType::Float => serializer.serialize_str("float"),
            FieldType::Bool => serializer.serialize_str("bool"),
            FieldType::Uuid => serializer.serialize_str("uuid"),
            FieldType::Date => serializer.serialize_str("date"),
            FieldType::Datetime => serializer.serialize_str("datetime"),
            FieldType::Time => serializer.serialize_str("time"),
            FieldType::Json => serializer.serialize_str("json"),
            FieldType::IpAddress => serializer.serialize_str("ip_address"),
            FieldType::Cidr => serializer.serialize_str("cidr"),
            FieldType::Prefix => serializer.serialize_str("prefix"),
            FieldType::Mac => serializer.serialize_str("mac"),
            FieldType::Slug => serializer.serialize_str("slug"),
            FieldType::Enum { values } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "enum")?;
                map.serialize_entry("values", values)?;
                map.end()
            }
            FieldType::List { item } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "list")?;
                map.serialize_entry("item", item)?;
                map.end()
            }
            FieldType::Map { value } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "map")?;
                map.serialize_entry("value", value)?;
                map.end()
            }
            FieldType::Ref { target } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "ref")?;
                map.serialize_entry("target", target)?;
                map.end()
            }
            FieldType::ListRef { target } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("type", "list_ref")?;
                map.serialize_entry("target", target)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for FieldType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        parse_field_type_value(&value).map_err(serde::de::Error::custom)
    }
}

/// the metadata keys a field declaration accepts alongside its type.
const FIELD_SCHEMA_KEYS: [&str; 6] = [
    "type",
    "required",
    "nullable",
    "format",
    "pattern",
    "description",
];

/// the param a composite tag takes alongside `type`; `None` for a simple type, which
/// takes none.
fn composite_field_type_param(tag: &str) -> Option<&'static str> {
    match tag {
        "list" => Some("item"),
        "map" => Some("value"),
        "enum" => Some("values"),
        "ref" | "list_ref" => Some("target"),
        _ => None,
    }
}

/// the keys a declaration with this tag accepts: `base` plus the param the tag takes.
/// a tag that is neither composite nor simple is rejected here, so a typo'd tag reports
/// as an unknown type rather than as a stray key.
fn accepted_field_keys(tag: &str, base: &[&'static str]) -> Result<Vec<&'static str>, String> {
    let param = composite_field_type_param(tag);
    if param.is_none() {
        parse_simple_field_type(tag)?;
    }
    Ok(base.iter().copied().chain(param).collect())
}

fn reject_unknown_keys(
    map: &serde_json::Map<String, serde_json::Value>,
    expected: &[&str],
) -> Result<(), String> {
    match map.keys().find(|key| !expected.contains(&key.as_str())) {
        Some(key) => Err(unknown_key(key, expected)),
        None => Ok(()),
    }
}

/// serde's own phrasing, so a field declaration reports a stray key the way the levels
/// around it do.
fn unknown_key(key: &str, expected: &[&str]) -> String {
    let expected = match expected {
        [only] => format!("`{only}`"),
        [first, second] => format!("`{first}` or `{second}`"),
        many => {
            let names = many
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>();
            format!("one of {}", names.join(", "))
        }
    };
    format!("unknown field `{key}`, expected {expected}")
}

/// parse the five composite field-type tags (`list`/`map`/`enum`/`ref`/`list_ref`), whose
/// sibling params live in `map` alongside the `type` tag. returns `Ok(None)` for any other
/// tag, so each caller keeps its own simple-type fall-through.
fn parse_composite_field_type(
    tag: &str,
    map: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<FieldType>, String> {
    let field_type = match tag {
        "list" => {
            let item = map
                .get("item")
                .ok_or_else(|| "list type requires item".to_string())?;
            FieldType::List {
                item: Box::new(parse_field_type_value(item)?),
            }
        }
        "map" => {
            let value = map
                .get("value")
                .ok_or_else(|| "map type requires value".to_string())?;
            FieldType::Map {
                value: Box::new(parse_field_type_value(value)?),
            }
        }
        "enum" => {
            let values = map
                .get("values")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| "enum type requires values".to_string())?
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_string)
                        .ok_or_else(|| "enum values must be strings".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            FieldType::Enum { values }
        }
        "ref" => {
            let target = map
                .get("target")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| "ref type requires target".to_string())?;
            FieldType::Ref {
                target: target.to_string(),
            }
        }
        "list_ref" => {
            let target = map
                .get("target")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| "list_ref type requires target".to_string())?;
            FieldType::ListRef {
                target: target.to_string(),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(field_type))
}

fn parse_field_type_value(value: &serde_json::Value) -> Result<FieldType, String> {
    match value {
        serde_json::Value::String(raw) => parse_simple_field_type(raw),
        serde_json::Value::Object(map) => {
            let raw_type = map
                .get("type")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| "field type requires a string 'type' key".to_string())?;
            reject_unknown_keys(map, &accepted_field_keys(raw_type, &["type"])?)?;
            if let Some(field_type) = parse_composite_field_type(raw_type, map)? {
                return Ok(field_type);
            }
            parse_simple_field_type(raw_type)
        }
        _ => Err("field type must be a string or map".to_string()),
    }
}

fn parse_simple_field_type(raw: &str) -> Result<FieldType, String> {
    match raw {
        "string" => Ok(FieldType::String),
        "text" => Ok(FieldType::Text),
        "int" => Ok(FieldType::Int),
        "float" => Ok(FieldType::Float),
        "bool" => Ok(FieldType::Bool),
        "uuid" => Ok(FieldType::Uuid),
        "date" => Ok(FieldType::Date),
        "datetime" => Ok(FieldType::Datetime),
        "time" => Ok(FieldType::Time),
        "json" => Ok(FieldType::Json),
        "ip_address" => Ok(FieldType::IpAddress),
        "cidr" => Ok(FieldType::Cidr),
        "prefix" => Ok(FieldType::Prefix),
        "mac" => Ok(FieldType::Mac),
        "slug" => Ok(FieldType::Slug),
        _ => Err(format!("unknown field type {raw}")),
    }
}

fn parse_field_format(raw: &str) -> Result<FieldFormat, String> {
    match raw {
        "slug" => Ok(FieldFormat::Slug),
        "ip_address" => Ok(FieldFormat::IpAddress),
        "cidr" => Ok(FieldFormat::Cidr),
        "prefix" => Ok(FieldFormat::Prefix),
        "mac" => Ok(FieldFormat::Mac),
        "uuid" => Ok(FieldFormat::Uuid),
        _ => Err(format!("unknown field format {raw}")),
    }
}

/// schema metadata for a single field.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FieldSchema {
    pub r#type: FieldType,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<FieldFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl<'de> Deserialize<'de> for FieldSchema {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        let map = value
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("field schema must be an object"))?;

        let bool_field = |key: &str| -> Result<bool, D::Error> {
            match map.get(key) {
                None => Ok(false),
                Some(value) => value.as_bool().ok_or_else(|| {
                    serde::de::Error::custom(format!("field schema `{key}` must be a boolean"))
                }),
            }
        };
        let str_field = |key: &str| -> Result<Option<String>, D::Error> {
            match map.get(key) {
                None => Ok(None),
                Some(value) => value.as_str().map(|s| Some(s.to_string())).ok_or_else(|| {
                    serde::de::Error::custom(format!("field schema `{key}` must be a string"))
                }),
            }
        };

        let type_value = map
            .get("type")
            .ok_or_else(|| serde::de::Error::custom("field schema requires type"))?;
        // a composite tag written inline puts its param beside the metadata keys; a nested
        // type value carries its own, and checks them itself
        let expected = match type_value {
            serde_json::Value::String(raw) => {
                accepted_field_keys(raw, &FIELD_SCHEMA_KEYS).map_err(serde::de::Error::custom)?
            }
            _ => FIELD_SCHEMA_KEYS.to_vec(),
        };
        reject_unknown_keys(map, &expected).map_err(serde::de::Error::custom)?;

        let required = bool_field("required")?;
        let nullable = bool_field("nullable")?;
        let description = str_field("description")?;
        let pattern = str_field("pattern")?;
        let format = str_field("format")?
            .map(|raw| parse_field_format(&raw).map_err(serde::de::Error::custom))
            .transpose()?;

        let field_type = match type_value {
            serde_json::Value::String(raw) => {
                match parse_composite_field_type(raw, map).map_err(serde::de::Error::custom)? {
                    Some(field_type) => field_type,
                    None => parse_simple_field_type(raw).map_err(serde::de::Error::custom)?,
                }
            }
            _ => parse_field_type_value(type_value).map_err(serde::de::Error::custom)?,
        };

        Ok(FieldSchema {
            r#type: field_type,
            required,
            nullable,
            format,
            pattern,
            description,
        })
    }
}

/// schema metadata for a type: its fields, and the names of those that form
/// the key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypeSchema {
    #[serde(deserialize_with = "key_field_names")]
    pub key: Vec<String>,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldSchema>,
}

impl TypeSchema {
    /// whether `field` is one of the key fields.
    pub fn is_key(&self, field: &str) -> bool {
        self.key.iter().any(|name| name == field)
    }

    /// the key fields with their schemas, in key order. a name `fields` does
    /// not declare is left out, which validation reports.
    pub fn key_fields(&self) -> impl Iterator<Item = (&str, &FieldSchema)> {
        self.key
            .iter()
            .filter_map(|name| Some((name.as_str(), self.fields.get(name)?)))
    }
}

/// read a type's key: a list of field names. a map gets its own message, since
/// it reads as declaring the key fields in place.
fn key_field_names<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct KeyVisitor;

    impl<'de> serde::de::Visitor<'de> for KeyVisitor {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a list of field names")
        }

        fn visit_seq<A>(self, seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            Deserialize::deserialize(serde::de::value::SeqAccessDeserializer::new(seq))
        }

        fn visit_map<A>(self, _map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            Err(serde::de::Error::custom(
                "a key is a list of field names; declare each key field under `fields`",
            ))
        }
    }

    deserializer.deserialize_any(KeyVisitor)
}

/// collection of schema definitions.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    #[serde(default)]
    pub types: BTreeMap<String, TypeSchema>,
}

/// an object as an inventory file holds it: its fields as written, read by no
/// type yet.
#[derive(Debug, Clone, Serialize, Deserialize, Eq)]
#[serde(deny_unknown_fields)]
pub struct Object {
    /// stable identifier for the object.
    pub uid: Uid,
    /// canonical type for the object.
    #[serde(rename = "type", alias = "kind")]
    pub type_name: TypeName,
    /// every field the object holds, key fields included.
    #[serde(default)]
    pub fields: JsonMap,
    /// source location where this object was defined (not serialized).
    #[serde(skip)]
    pub source: Option<SourceLocation>,
}

impl PartialEq for Object {
    fn eq(&self, other: &Self) -> bool {
        // source location is intentionally excluded from equality
        self.uid == other.uid && self.type_name == other.type_name && self.fields == other.fields
    }
}

impl Hash for Object {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.uid.hash(hasher);
        self.type_name.hash(hasher);
        self.fields.hash(hasher);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectError {
    MissingType,
}

impl fmt::Display for ObjectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ObjectError::MissingType => f.write_str("object type must be set"),
        }
    }
}

impl std::error::Error for ObjectError {}

impl Object {
    /// create an object with a type name.
    pub fn new(uid: Uid, type_name: TypeName, fields: JsonMap) -> Result<Self, ObjectError> {
        if type_name.is_empty() {
            return Err(ObjectError::MissingType);
        }
        Ok(Self {
            uid,
            type_name,
            fields,
            source: None,
        })
    }

    /// set the source location for this object.
    pub fn with_source(mut self, source: SourceLocation) -> Self {
        self.source = Some(source);
        self
    }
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

impl Scope {
    /// the entry asserting completeness over `type_name`, if any.
    pub fn entry(&self, type_name: &str) -> Option<&ScopeEntry> {
        self.0.get(type_name)
    }
}

/// top-level inventory of objects.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    /// schema definitions for type metadata.
    pub schema: Schema,
    /// what this inventory asserts completeness over; see [`Scope`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Scope>,
    /// list of objects in this inventory.
    #[serde(default)]
    pub objects: Vec<Object>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_value_list_deserializes_as_many() {
        // untagged tries variants in order and `One(Value)` accepts any json,
        // so `Many` must come first or a list reads as one array-valued
        // constraint and every documented multi-value scope fails validation.
        let scope: Scope = serde_json::from_value(
            serde_json::json!({ "dcim.site": { "slug": ["fra1", "fra2"] } }),
        )
        .unwrap();
        let values = &scope.entry("dcim.site").unwrap()["slug"];
        assert!(
            matches!(values, ScopeValues::Many(v) if v.len() == 2),
            "{values:?}"
        );
        assert_eq!(
            values.values(),
            [serde_json::json!("fra1"), serde_json::json!("fra2")]
        );
    }

    #[test]
    fn a_scalar_scope_value_still_deserializes_as_one() {
        let scope: Scope =
            serde_json::from_value(serde_json::json!({ "dcim.site": { "slug": "fra1" } })).unwrap();
        let values = &scope.entry("dcim.site").unwrap()["slug"];
        assert!(matches!(values, ScopeValues::One(v) if v == "fra1"));
        assert_eq!(values.values(), [serde_json::json!("fra1")]);
    }

    #[test]
    fn object_rejects_an_unknown_key() {
        let err = serde_json::from_value::<Object>(serde_json::json!({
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
            let err = serde_json::from_value::<Object>(serde_json::json!({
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
    fn object_roundtrips_with_its_fields() {
        let json = serde_json::json!({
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
        let object: Object = serde_json::from_value(serde_json::json!({
            "uid": Uuid::from_u128(1).to_string(),
            "kind": "dcim.site",
            "fields": { "slug": "fra1" },
        }))
        .unwrap();
        assert_eq!(object.type_name.as_str(), "dcim.site");
        assert!(object.source.is_none());

        // `source` is `#[serde(skip)]`, so it is not an accepted input key.
        let err = serde_json::from_value::<Object>(serde_json::json!({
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
    fn type_schema_rejects_an_unknown_key() {
        // a typo'd `fields` must be reported against the schema, not the object
        let err = serde_json::from_value::<TypeSchema>(serde_json::json!({
            "key": ["slug"],
            "fieldz": { "name": { "type": "string" } },
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `fieldz`"), "{}", err);
    }

    #[test]
    fn field_schema_rejects_a_typod_constraint_key() {
        // a typo'd constraint key must be a parse error; dropping it would
        // validate `ok` against an inventory the constraint was written to reject.
        for typo in ["requried", "patern", "fromat", "nulable", "descripton"] {
            let err = serde_json::from_value::<FieldSchema>(serde_json::json!({
                "type": "string",
                typo: true,
            }))
            .unwrap_err()
            .to_string();
            assert!(err.contains(&format!("unknown field `{typo}`")), "{}", err);
        }
    }

    #[test]
    fn field_schema_rejects_a_composite_param_its_type_does_not_take() {
        let err = serde_json::from_value::<FieldSchema>(serde_json::json!({
            "type": "string",
            "target": "dcim.site",
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `target`"), "{}", err);

        // ... while the param the tag does take stays a sibling of the metadata
        let schema: FieldSchema = serde_json::from_value(serde_json::json!({
            "type": "ref",
            "target": "dcim.site",
            "required": true,
        }))
        .unwrap();
        assert_eq!(
            schema.r#type,
            FieldType::Ref {
                target: "dcim.site".to_string()
            }
        );
        assert!(schema.required);
    }

    #[test]
    fn field_schema_rejects_a_typod_composite_param() {
        let err = serde_json::from_value::<FieldSchema>(serde_json::json!({
            "type": "ref",
            "target": "dcim.site",
            "tarrget": "oops",
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `tarrget`"), "{}", err);
    }

    #[test]
    fn nested_field_type_rejects_an_unknown_key() {
        let err = parse_field_type_value(&serde_json::json!({
            "type": "ref",
            "target": "dcim.site",
            "bogus": 1,
        }))
        .unwrap_err();
        assert_eq!(err, "unknown field `bogus`, expected `type` or `target`");

        // a nested value reached through a field declaration is checked the same way
        let err = serde_json::from_value::<FieldSchema>(serde_json::json!({
            "type": "list",
            "item": { "type": "ref", "target": "dcim.site", "bogus": 1 },
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `bogus`"), "{}", err);
    }

    #[test]
    fn nested_field_type_rejects_a_stray_key_beside_a_simple_tag() {
        let err = parse_field_type_value(&serde_json::json!({
            "type": "string",
            "item": { "type": "string" },
        }))
        .unwrap_err();
        assert_eq!(err, "unknown field `item`, expected `type`");
    }

    #[test]
    fn a_typod_tag_reports_as_an_unknown_type_not_as_a_stray_key() {
        // `lst` for `list` leaves `item` looking stray; the tag is the real error
        let err = parse_field_type_value(&serde_json::json!({
            "type": "lst",
            "item": { "type": "string" },
        }))
        .unwrap_err();
        assert_eq!(err, "unknown field type lst");
    }

    #[test]
    fn inventory_rejects_an_unknown_key() {
        let err = serde_json::from_value::<Inventory>(serde_json::json!({
            "schema": { "types": {} },
            "object": [],
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `object`"), "{}", err);
    }

    #[test]
    fn field_type_roundtrip() {
        let cases = vec![
            FieldType::String,
            FieldType::Text,
            FieldType::Int,
            FieldType::Float,
            FieldType::Bool,
            FieldType::Uuid,
            FieldType::Date,
            FieldType::Datetime,
            FieldType::Time,
            FieldType::Json,
            FieldType::IpAddress,
            FieldType::Cidr,
            FieldType::Prefix,
            FieldType::Mac,
            FieldType::Slug,
            FieldType::Enum {
                values: vec!["active".to_string(), "planned".to_string()],
            },
            FieldType::Ref {
                target: "test".to_string(),
            },
            FieldType::List {
                item: Box::new(FieldType::Bool),
            },
            FieldType::List {
                item: Box::new(FieldType::List {
                    item: Box::new(FieldType::Int),
                }),
            },
            FieldType::Map {
                value: Box::new(FieldType::String),
            },
            FieldType::ListRef {
                target: "dcim.device".to_string(),
            },
        ];
        for case in cases {
            let json = serde_json::to_string(&case).unwrap();
            let back: FieldType = serde_json::from_str(&json).unwrap();
            assert_eq!(back, case, "roundtrip failed for {:?}", case);
        }
    }

    #[test]
    fn field_schema_deserialization() {
        let cases = vec![
            (serde_json::json!({ "type": "string" }), FieldType::String),
            (serde_json::json!({ "type": "text" }), FieldType::Text),
            (serde_json::json!({ "type": "int" }), FieldType::Int),
            (serde_json::json!({ "type": "float" }), FieldType::Float),
            (serde_json::json!({ "type": "bool" }), FieldType::Bool),
            (serde_json::json!({ "type": "uuid" }), FieldType::Uuid),
            (serde_json::json!({ "type": "date" }), FieldType::Date),
            (
                serde_json::json!({ "type": "datetime" }),
                FieldType::Datetime,
            ),
            (serde_json::json!({ "type": "time" }), FieldType::Time),
            (serde_json::json!({ "type": "json" }), FieldType::Json),
            (
                serde_json::json!({ "type": "ip_address" }),
                FieldType::IpAddress,
            ),
            (serde_json::json!({ "type": "cidr" }), FieldType::Cidr),
            (serde_json::json!({ "type": "prefix" }), FieldType::Prefix),
            (serde_json::json!({ "type": "mac" }), FieldType::Mac),
            (serde_json::json!({ "type": "slug" }), FieldType::Slug),
            (
                serde_json::json!({ "type": "map", "value": "int" }),
                FieldType::Map {
                    value: Box::new(FieldType::Int),
                },
            ),
            (
                serde_json::json!({ "type": "enum", "values": ["a", "b"] }),
                FieldType::Enum {
                    values: vec!["a".to_string(), "b".to_string()],
                },
            ),
            (
                serde_json::json!({
                    "type": "list",
                    "item": { "type": "ref", "target": "test" }
                }),
                FieldType::List {
                    item: Box::new(FieldType::Ref {
                        target: "test".to_string(),
                    }),
                },
            ),
            (
                serde_json::json!({ "type": "list_ref", "target": "dcim.device" }),
                FieldType::ListRef {
                    target: "dcim.device".to_string(),
                },
            ),
        ];
        for (json, expected) in cases {
            let schema: FieldSchema = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(schema.r#type, expected, "failed for {json}");
        }
    }

    #[test]
    fn test_field_schema_defaults() {
        let json = serde_json::json!({ "type": "string" });
        let schema: FieldSchema = serde_json::from_value(json).unwrap();
        assert!(!schema.required);
        assert!(!schema.nullable);
        assert!(schema.format.is_none());
        assert!(schema.pattern.is_none());
        assert!(schema.description.is_none());
    }

    #[test]
    fn field_schema_parse_errors_name_the_problem() {
        let cases = [
            (
                serde_json::json!({ "type": "unknown_type" }),
                "unknown field type unknown_type",
            ),
            (
                serde_json::json!({ "type": "list" }),
                "list type requires item",
            ),
            (
                serde_json::json!({ "type": "map" }),
                "map type requires value",
            ),
            (
                serde_json::json!({ "type": "ref" }),
                "ref type requires target",
            ),
            (
                serde_json::json!({ "type": "list_ref" }),
                "list_ref type requires target",
            ),
            (
                serde_json::json!({ "type": "string", "format": "nope" }),
                "unknown field format nope",
            ),
            (
                serde_json::json!({ "type": "string", "required": "true" }),
                "field schema `required` must be a boolean",
            ),
            (
                serde_json::json!({ "type": "string", "nullable": 1 }),
                "field schema `nullable` must be a boolean",
            ),
            (
                serde_json::json!({ "type": "string", "format": 1 }),
                "field schema `format` must be a string",
            ),
            (
                serde_json::json!({ "type": "string", "pattern": true }),
                "field schema `pattern` must be a string",
            ),
        ];
        for (json, message) in cases {
            let err = serde_json::from_value::<FieldSchema>(json.clone())
                .unwrap_err()
                .to_string();
            assert_eq!(err, message, "for {json}");
        }
    }

    #[test]
    fn field_type_enum_missing_values_error_is_consistent_across_encodings() {
        // pin that both encodings report one message for a missing `values`
        let nested = parse_field_type_value(&serde_json::json!({ "type": "enum" })).unwrap_err();
        let flattened =
            serde_json::from_value::<FieldSchema>(serde_json::json!({ "type": "enum" }))
                .unwrap_err()
                .to_string();
        assert_eq!(nested, "enum type requires values");
        assert_eq!(flattened, nested);
    }

    #[test]
    fn object_new_rejects_a_missing_type() {
        for type_name in ["", "   "] {
            let result = Object::new(
                Uuid::from_u128(1),
                TypeName::new(type_name),
                JsonMap::default(),
            );
            assert_eq!(
                result.unwrap_err(),
                ObjectError::MissingType,
                "type {type_name:?}"
            );
        }
    }

    #[test]
    fn object_error_display() {
        assert_eq!(
            ObjectError::MissingType.to_string(),
            "object type must be set"
        );
    }

    fn site(slug: &str) -> Object {
        let fields = BTreeMap::from([("slug".to_string(), serde_json::json!(slug))]);
        Object::new(
            Uuid::from_u128(1),
            TypeName::new("dcim.site"),
            JsonMap::from(fields),
        )
        .unwrap()
    }

    #[test]
    fn object_equality_ignores_source() {
        let a = site("x").with_source(SourceLocation::file("a.yaml"));
        let b = site("x").with_source(SourceLocation::file("b.yaml"));
        assert_eq!(a, b);
    }

    #[test]
    fn object_source_not_serialized() {
        let obj = site("x").with_source(SourceLocation::file_line("test.yaml", 10));
        let value = serde_json::to_value(&obj).unwrap();
        assert!(value.get("source").is_none());
    }

    #[test]
    fn source_location_display() {
        let cases = [
            (SourceLocation::file("test.yaml"), "test.yaml"),
            (SourceLocation::file_line("test.yaml", 42), "test.yaml:42"),
            (
                SourceLocation {
                    file: "test.yaml".into(),
                    line: Some(42),
                    column: Some(7),
                },
                "test.yaml:42:7",
            ),
        ];
        for (loc, expected) in cases {
            assert_eq!(loc.to_string(), expected);
        }
    }

    #[test]
    fn field_schema_with_all_fields_set() {
        let json = serde_json::json!({
            "type": "string",
            "required": true,
            "nullable": true,
            "format": "slug",
            "pattern": "^[a-z]+$",
            "description": "a slug field"
        });
        let schema: FieldSchema = serde_json::from_value(json).unwrap();
        assert!(schema.required);
        assert!(schema.nullable);
        assert_eq!(schema.format, Some(FieldFormat::Slug));
        assert_eq!(schema.pattern.as_deref(), Some("^[a-z]+$"));
        assert_eq!(schema.description.as_deref(), Some("a slug field"));
    }

    #[test]
    fn field_schema_roundtrip() {
        let schema = FieldSchema {
            r#type: FieldType::Ref {
                target: "dcim.site".to_string(),
            },
            required: true,
            nullable: false,
            format: None,
            pattern: None,
            description: Some("site ref".to_string()),
        };
        let json = serde_json::to_value(&schema).unwrap();
        let back: FieldSchema = serde_json::from_value(json).unwrap();
        assert_eq!(back, schema);
    }

    #[test]
    fn schema_unknown_field_errors() {
        let unknown = serde_json::json!({ "mode": "infrahubctl" });
        let err = serde_json::from_value::<Schema>(unknown)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field `mode`"), "{}", err);
        let types = serde_json::json!({ "types": {} });
        assert!(serde_json::from_value::<Schema>(types).is_ok());
    }

    #[test]
    fn field_type_invalid_value_type_errors() {
        let result = parse_field_type_value(&serde_json::json!(42));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("string or map"));
    }

    #[test]
    fn inventory_roundtrip() {
        let json = serde_json::json!({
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
    fn a_key_is_a_list_of_field_names() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "types": {
                "dcim.site": {
                    "key": ["version", "name"],
                    "fields": { "name": {"type": "string"}, "unrelated": {"type": "bool"}, "version": {"type": "int"} },
                }
            }
        }))
        .unwrap();
        let site = &schema.types["dcim.site"];
        assert_eq!(site.key, ["version", "name"]);
        assert!(site.is_key("name") && !site.is_key("unrelated"));
        let key_fields: Vec<_> = site
            .key_fields()
            .map(|(name, field)| (name, field.r#type.clone()))
            .collect();
        assert_eq!(
            key_fields,
            [("version", FieldType::Int), ("name", FieldType::String)]
        );
        assert_eq!(
            serde_json::to_value(site).unwrap()["key"],
            serde_json::json!(["version", "name"])
        );
    }

    #[test]
    fn key_fields_leaves_out_a_name_no_field_declares() {
        let site: TypeSchema = serde_json::from_value(serde_json::json!({
            "key": ["slug", "name"],
            "fields": { "name": {"type": "string"} },
        }))
        .unwrap();
        let names: Vec<_> = site.key_fields().map(|(name, _)| name).collect();
        assert_eq!(names, ["name"]);
    }

    #[test]
    fn a_key_written_as_a_map_is_refused_naming_fields() {
        let err = serde_json::from_value::<Schema>(serde_json::json!({
            "types": {
                "dcim.site": {
                    "key": {"name": {"type": "string"}},
                    "fields": { "name": {"type": "string"} },
                }
            }
        }))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("a key is a list of field names; declare each key field under `fields`"),
            "{err}"
        );
    }

    #[test]
    fn backend_id_reads_a_number_or_a_string() {
        let ids: Vec<BackendId> =
            serde_json::from_value(serde_json::json!([7, "host:leaf01"])).unwrap();
        assert_eq!(
            ids,
            [
                BackendId::Int(7),
                BackendId::String("host:leaf01".to_string())
            ]
        );
        assert_eq!(
            serde_json::to_value(&ids).unwrap(),
            serde_json::json!([7, "host:leaf01"])
        );
    }
}
