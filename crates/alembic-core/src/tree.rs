//! the converted tree: an inventory's objects joined with its schema, so each
//! value is held as its field's type reads it.
//!
//! a tree is generic over what a ref holds: a [`Uid`] in the tree the engine
//! works on, a [`BackendId`] in what a read returns. serialized, every value
//! says what it is, so a plan file or an adapter message is read without a
//! schema.

use crate::authored::Inventory;
use crate::ir::{
    uid_v5, BackendId, FieldType, JsonMap, Schema, SourceLocation, TypeName, TypeSchema, Uid,
};
use crate::validation::{self, ValidationReport};
use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

/// an integer a json number can hold: `i64::MIN..=u64::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Int(i128);

impl Int {
    pub fn get(self) -> i128 {
        self.0
    }

    /// the integer `number` holds; a float counts when it has no fraction.
    pub fn from_number(number: &serde_json::Number) -> Option<Self> {
        if let Some(value) = number.as_u64() {
            return Some(Self::from(value));
        }
        if let Some(value) = number.as_i64() {
            return Some(Self::from(value));
        }
        let float = number.as_f64()?;
        let whole = float.is_finite() && float.fract() == 0.0;
        // `u64::MAX as f64` rounds up to 2^64, the first value past the range.
        let fits = float >= i64::MIN as f64 && float < u64::MAX as f64;
        (whole && fits).then_some(Self(float as i128))
    }

    fn to_number(self) -> serde_json::Number {
        match u64::try_from(self.0) {
            Ok(value) => value.into(),
            // the range starts at `i64::MIN`, so what is not a `u64` is an `i64`.
            Err(_) => (self.0 as i64).into(),
        }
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

impl fmt::Display for Int {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// what a ref holds to name its target: a uid, or a backend's own id.
pub trait RefId: Clone + PartialEq + fmt::Debug {
    /// the id as a file or a backend spells it.
    fn to_json(&self) -> serde_json::Value;

    /// the id `raw` spells.
    fn from_json(raw: &serde_json::Value) -> Result<Self, NoId>;
}

impl RefId for Uid {
    fn to_json(&self) -> serde_json::Value {
        serde_json::Value::String(self.to_string())
    }

    /// a uuid string, or a `v5` mapping.
    fn from_json(raw: &serde_json::Value) -> Result<Self, NoId> {
        match raw {
            serde_json::Value::String(text) => Uid::parse_str(text).map_err(|_| NoId::NotAnId),
            serde_json::Value::Object(map) if map.contains_key("v5") => {
                serde_json::from_value::<UidExpr>(raw.clone())
                    .map_err(|err| err.to_string())
                    .and_then(|expr| expr.mint().map_err(str::to_string))
                    .map_err(NoId::Expression)
            }
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => Err(NoId::NotAnId),
        }
    }
}

impl RefId for BackendId {
    fn to_json(&self) -> serde_json::Value {
        match self {
            BackendId::Int(id) => serde_json::Value::Number((*id).into()),
            BackendId::String(id) => serde_json::Value::String(id.clone()),
        }
    }

    /// a number, a string, or the `id` of a nested object.
    fn from_json(raw: &serde_json::Value) -> Result<Self, NoId> {
        match raw {
            serde_json::Value::Number(number) => {
                number.as_u64().map(BackendId::Int).ok_or(NoId::NotAnId)
            }
            serde_json::Value::String(text) => Ok(BackendId::String(text.clone())),
            serde_json::Value::Object(map) => {
                map.get("id").ok_or(NoId::NotAnId).and_then(Self::from_json)
            }
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Array(_) => {
                Err(NoId::NotAnId)
            }
        }
    }
}

/// why a value written where an id goes names none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoId {
    /// no spelling of an id.
    NotAnId,
    /// a `v5` mapping that names no uid, with what is wrong with it.
    Expression(String),
}

/// a reference to another object: the type its field targets, and the id.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ref<I = Uid> {
    #[serde(rename = "type")]
    pub target: TypeName,
    pub id: I,
}

impl<I> Ref<I> {
    pub fn new(target: impl Into<String>, id: I) -> Self {
        Self {
            target: TypeName::new(target),
            id,
        }
    }
}

/// a field value as its type reads it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value<I = Uid> {
    /// the null a `nullable` field holds.
    Null,
    Bool(bool),
    Int(Int),
    Float(f64),
    /// a value of any type checked as text: `string`, `text`, `enum`, `slug`,
    /// `uuid`, the network types and the rfc 3339 ones.
    Str(String),
    /// a `json` field's value, as written. a read also holds here what a
    /// backend returned that its field's type cannot read.
    Json(serde_json::Value),
    /// a `list`, or a `list_ref` as a list of refs.
    List(Vec<Value<I>>),
    Map(BTreeMap<String, Value<I>>),
    Ref(Ref<I>),
}

/// a json number is never nan, so equality is total.
impl<I: Eq> Eq for Value<I> {}

impl<I: Hash> Hash for Value<I> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Null => {}
            Value::Bool(value) => value.hash(state),
            Value::Int(value) => value.hash(state),
            // `0.0 == -0.0`, so both hash as one.
            Value::Float(value) => (value + 0.0).to_bits().hash(state),
            Value::Str(value) => value.hash(state),
            Value::Json(value) => value.hash(state),
            Value::List(items) => items.hash(state),
            Value::Map(entries) => entries.hash(state),
            Value::Ref(reference) => reference.hash(state),
        }
    }
}

impl<I> Value<I> {
    pub fn str(value: impl Into<String>) -> Self {
        Value::Str(value.into())
    }

    pub fn int(value: i64) -> Self {
        Value::Int(Int::from(value))
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_int(&self) -> Option<i128> {
        match self {
            Value::Int(value) => Some(value.get()),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[Value<I>]> {
        match self {
            Value::List(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&BTreeMap<String, Value<I>>> {
        match self {
            Value::Map(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn as_ref(&self) -> Option<&Ref<I>> {
        match self {
            Value::Ref(reference) => Some(reference),
            _ => None,
        }
    }

    /// visit every ref the value holds, through lists and maps.
    pub fn for_each_ref<'a>(&'a self, visit: &mut impl FnMut(&'a Ref<I>)) {
        match self {
            Value::Ref(reference) => visit(reference),
            Value::List(items) => items.iter().for_each(|item| item.for_each_ref(visit)),
            Value::Map(entries) => entries.values().for_each(|item| item.for_each_ref(visit)),
            Value::Null
            | Value::Bool(_)
            | Value::Int(_)
            | Value::Float(_)
            | Value::Str(_)
            | Value::Json(_) => {}
        }
    }

    /// the same value with every ref replaced by what `map` returns for it.
    pub fn try_map_refs<J, E>(
        self,
        map: &mut impl FnMut(Ref<I>) -> Result<Value<J>, E>,
    ) -> Result<Value<J>, E> {
        Ok(match self {
            Value::Ref(reference) => map(reference)?,
            Value::List(items) => Value::List(
                items
                    .into_iter()
                    .map(|item| item.try_map_refs(map))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Map(entries) => Value::Map(
                entries
                    .into_iter()
                    .map(|(name, item)| Ok((name, item.try_map_refs(map)?)))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Null => Value::Null,
            Value::Bool(value) => Value::Bool(value),
            Value::Int(value) => Value::Int(value),
            Value::Float(value) => Value::Float(value),
            Value::Str(value) => Value::Str(value),
            Value::Json(value) => Value::Json(value),
        })
    }

    /// [`Value::try_map_refs`] for a `map` that cannot fail.
    pub fn map_refs<J>(self, map: &mut impl FnMut(Ref<I>) -> Value<J>) -> Value<J> {
        let mapped: Result<_, std::convert::Infallible> =
            self.try_map_refs(&mut |reference| Ok(map(reference)));
        match mapped {
            Ok(value) => value,
            Err(never) => match never {},
        }
    }
}

impl<I: RefId> Value<I> {
    /// the value as a plain tree spells it: what an inventory file holds, and
    /// what a backend is sent. a ref is its bare id.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(value) => serde_json::Value::Bool(*value),
            Value::Int(value) => serde_json::Value::Number(value.to_number()),
            Value::Float(value) => serde_json::Number::from_f64(*value)
                .map_or(serde_json::Value::Null, serde_json::Value::Number),
            Value::Str(value) => serde_json::Value::String(value.clone()),
            Value::Json(value) => value.clone(),
            Value::List(items) => {
                serde_json::Value::Array(items.iter().map(Value::to_json).collect())
            }
            Value::Map(entries) => serde_json::Value::Object(
                entries
                    .iter()
                    .map(|(name, item)| (name.clone(), item.to_json()))
                    .collect(),
            ),
            Value::Ref(reference) => reference.id.to_json(),
        }
    }
}

/// a value prints as its plain form, as json.
impl<I: RefId> fmt::Display for Value<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_json())
    }
}

impl<I: Serialize> Serialize for Value<I> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.is_null() {
            return serializer.serialize_unit();
        }
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Value::Null => {}
            Value::Bool(value) => map.serialize_entry("bool", value)?,
            Value::Int(value) => map.serialize_entry("int", &value.to_number())?,
            Value::Float(value) => map.serialize_entry("float", value)?,
            Value::Str(value) => map.serialize_entry("str", value)?,
            Value::Json(value) => map.serialize_entry("json", value)?,
            Value::List(items) => map.serialize_entry("list", items)?,
            Value::Map(entries) => map.serialize_entry("map", entries)?,
            Value::Ref(reference) => map.serialize_entry("ref", reference)?,
        }
        map.end()
    }
}

const VALUE_TAGS: [&str; 8] = ["bool", "int", "float", "str", "json", "list", "map", "ref"];

impl<'de, I: Deserialize<'de>> Deserialize<'de> for Value<I> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ValueVisitor<I>(PhantomData<I>);

        impl<'de, I: Deserialize<'de>> Visitor<'de> for ValueVisitor<I> {
            type Value = Value<I>;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("null, or a map of one value tag to its value")
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(Value::Null)
            }

            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(Value::Null)
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let Some(tag) = map.next_key::<String>()? else {
                    return Err(de::Error::custom("a value needs its tag"));
                };
                let value =
                    match tag.as_str() {
                        "bool" => Value::Bool(map.next_value()?),
                        "int" => {
                            let number: serde_json::Number = map.next_value()?;
                            Value::Int(Int::from_number(&number).ok_or_else(|| {
                                de::Error::custom(format!("{number} is not an integer"))
                            })?)
                        }
                        // read through a number, which a buffered document still holds
                        // whole when serde_json keeps arbitrary precision.
                        "float" => {
                            let number: serde_json::Number = map.next_value()?;
                            Value::Float(number.as_f64().ok_or_else(|| {
                                de::Error::custom(format!("{number} is not a float"))
                            })?)
                        }
                        "str" => Value::Str(map.next_value()?),
                        "json" => Value::Json(map.next_value()?),
                        "list" => Value::List(map.next_value()?),
                        "map" => Value::Map(map.next_value()?),
                        "ref" => Value::Ref(map.next_value()?),
                        other => return Err(de::Error::unknown_field(other, &VALUE_TAGS)),
                    };
                if let Some(extra) = map.next_key::<String>()? {
                    return Err(de::Error::custom(format!(
                        "a value holds one tag, found `{tag}` and `{extra}`"
                    )));
                }
                Ok(value)
            }
        }

        deserializer.deserialize_any(ValueVisitor(PhantomData))
    }
}

/// an object's fields by name, key fields included.
pub type Fields<I = Uid> = BTreeMap<String, Value<I>>;

/// the fields as a plain tree spells them.
pub fn fields_to_json<I: RefId>(fields: &Fields<I>) -> JsonMap {
    JsonMap(
        fields
            .iter()
            .map(|(name, value)| (name.clone(), value.to_json()))
            .collect(),
    )
}

/// what a node knows of its type: the name, which fields form the key, and
/// which fields an object of it cannot be created without.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Type {
    pub name: TypeName,
    /// key field names, in schema order.
    pub key: Vec<String>,
    /// the names of the fields the schema marks required, sorted.
    pub required: Vec<String>,
}

impl Type {
    /// a type that requires no field.
    pub fn new(name: impl Into<String>, key: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            name: TypeName::new(name),
            key: key.into_iter().map(Into::into).collect(),
            required: Vec::new(),
        }
    }

    /// the type `schema` declares under `name`.
    pub fn of(name: &str, schema: &TypeSchema) -> Arc<Self> {
        let required = schema.fields.iter().filter(|(_, field)| field.required);
        Arc::new(Self {
            name: TypeName::new(name),
            key: schema.key.clone(),
            required: required.map(|(name, _)| name.clone()).collect(),
        })
    }

    /// whether `field` is one of the key fields.
    pub fn is_key(&self, field: &str) -> bool {
        self.key.iter().any(|name| name == field)
    }

    /// whether the schema marks `field` required.
    pub fn requires(&self, field: &str) -> bool {
        self.required.iter().any(|name| name == field)
    }

    /// the key `fields` hold for this type.
    pub fn key_of<I: Clone>(&self, fields: &Fields<I>) -> Key<I> {
        Key(self
            .key
            .iter()
            .filter_map(|name| Some((name.clone(), fields.get(name)?.clone())))
            .collect())
    }
}

/// every type `schema` declares, by name.
pub fn types(schema: &Schema) -> BTreeMap<String, Arc<Type>> {
    schema
        .types
        .iter()
        .map(|(name, type_schema)| (name.clone(), Type::of(name, type_schema)))
        .collect()
}

/// the key fields of one object with their values: what identifies it among
/// the objects of its type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
#[serde(bound(serialize = "I: Serialize", deserialize = "I: Deserialize<'de>"))]
pub struct Key<I = Uid>(pub Fields<I>);

impl<I> Default for Key<I> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<I> Key<I> {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, field: &str) -> Option<&Value<I>> {
        self.0.get(field)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value<I>)> {
        self.0.iter()
    }
}

impl<I> From<Fields<I>> for Key<I> {
    fn from(fields: Fields<I>) -> Self {
        Self(fields)
    }
}

impl Key {
    /// the key of an authored object of `type_schema`, or `None` while a key
    /// field is missing or undeclared. each key field is read as its type
    /// reads it, so `3` and `3.0` in a float key are one key.
    pub fn read(type_schema: &TypeSchema, fields: &JsonMap) -> Option<Self> {
        let key: Option<Fields> = type_schema
            .key
            .iter()
            .map(|name| {
                let raw = fields.get(name)?;
                let field = type_schema.fields.get(name)?;
                Some((name.clone(), read_value(&field.r#type, raw)))
            })
            .collect();
        key.filter(|key| !key.is_empty()).map(Key)
    }
}

/// a uid written as what it derives from: `v5: { type, stable }` names
/// `uid_v5(type, stable)`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UidExpr {
    v5: UidV5,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UidV5 {
    #[serde(rename = "type", alias = "kind")]
    type_name: String,
    stable: String,
}

impl UidExpr {
    /// the uid the expression names.
    pub fn mint(&self) -> Result<Uid, &'static str> {
        let UidV5 { type_name, stable } = &self.v5;
        if type_name.trim().is_empty() || stable.trim().is_empty() {
            return Err("uid v5 requires non-empty type and stable values");
        }
        Ok(uid_v5(type_name, stable))
    }
}

/// a key prints as the plain json map of its fields, sorted by name. a uid
/// derived from a key is derived from this.
impl<I: RefId> fmt::Display for Key<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            serde_json::Value::Object(fields_to_json(&self.0).0.into_iter().collect())
        )
    }
}

/// one object of the tree.
#[derive(Debug, Clone)]
pub struct Node {
    pub uid: Uid,
    pub ty: Arc<Type>,
    /// every field the object holds, key fields included.
    pub fields: Fields,
    /// where the object was written, when it came from a file.
    pub source: Option<SourceLocation>,
}

impl Node {
    pub fn new(uid: Uid, ty: Arc<Type>, fields: Fields) -> Self {
        Self {
            uid,
            ty,
            fields,
            source: None,
        }
    }

    pub fn type_name(&self) -> &TypeName {
        &self.ty.name
    }

    /// the key fields with their values.
    pub fn key(&self) -> Key {
        self.ty.key_of(&self.fields)
    }

    /// whether `field` is one of the key fields.
    pub fn is_key(&self, field: &str) -> bool {
        self.ty.is_key(field)
    }

    /// every uid the node's fields reference.
    pub fn refs(&self) -> impl Iterator<Item = &Ref> {
        let mut refs = Vec::new();
        for value in self.fields.values() {
            value.for_each_ref(&mut |reference| refs.push(reference));
        }
        refs.into_iter()
    }
}

/// where a node was written is not part of what it is.
impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.uid == other.uid && self.ty == other.ty && self.fields == other.fields
    }
}

impl Eq for Node {}

impl Hash for Node {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.uid.hash(state);
        self.ty.hash(state);
        self.fields.hash(state);
    }
}

/// a node as it is written out: its type by name, beside the names of its key
/// fields and of the fields it requires.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeRepr<F> {
    uid: Uid,
    #[serde(rename = "type")]
    type_name: TypeName,
    key: Vec<String>,
    required: Vec<String>,
    fields: F,
}

impl Serialize for Node {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        NodeRepr {
            uid: self.uid,
            type_name: self.ty.name.clone(),
            key: self.ty.key.clone(),
            required: self.ty.required.clone(),
            fields: &self.fields,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Node {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let repr = NodeRepr::<Fields>::deserialize(deserializer)?;
        Ok(Node {
            uid: repr.uid,
            ty: Arc::new(Type {
                name: repr.type_name,
                key: repr.key,
                required: repr.required,
            }),
            fields: repr.fields,
            source: None,
        })
    }
}

/// an object a backend holds, as a read returns it: its refs name backend ids,
/// and it has no uid until the engine gives it one.
#[derive(Debug, Clone, PartialEq)]
pub struct Observed {
    pub ty: Arc<Type>,
    /// the backend's own id for the object, when it has one.
    pub backend_id: Option<BackendId>,
    pub fields: Fields<BackendId>,
}

impl Observed {
    /// read what a backend returned for one object of `ty`, field by field as
    /// `schema` types them. a field `schema` does not declare is kept as json.
    pub fn read(
        ty: &Arc<Type>,
        schema: &TypeSchema,
        backend_id: Option<BackendId>,
        raw: &JsonMap,
    ) -> Self {
        Self::read_with(ty, schema, backend_id, raw, &|target, raw| {
            read_ref(target, raw).ok()
        })
    }

    /// [`Observed::read`] for a backend whose refs say more than an id:
    /// `read_ref` gets the target the schema declares and the raw ref, and
    /// answers with the ref it is.
    pub fn read_with(
        ty: &Arc<Type>,
        schema: &TypeSchema,
        backend_id: Option<BackendId>,
        raw: &JsonMap,
        read_ref: &impl Fn(&str, &serde_json::Value) -> Option<Ref<BackendId>>,
    ) -> Self {
        let read_ref =
            |target: &str, raw: &serde_json::Value| read_ref(target, raw).ok_or(NoId::NotAnId);
        let fields = raw
            .iter()
            .map(|(name, value)| {
                let declared = schema.fields.get(name).map(|field| &field.r#type);
                let read = read_value_reporting(
                    declared.unwrap_or(&FieldType::Json),
                    value,
                    &read_ref,
                    &mut |_| {},
                );
                (name.clone(), read)
            })
            .collect();
        Self {
            ty: Arc::clone(ty),
            backend_id,
            fields,
        }
    }

    /// the key fields with their values, refs still naming backend ids.
    pub fn key(&self) -> Key<BackendId> {
        self.ty.key_of(&self.fields)
    }

    pub fn type_name(&self) -> &TypeName {
        &self.ty.name
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservedRepr<F> {
    #[serde(rename = "type")]
    type_name: TypeName,
    /// left out by a reader that was handed the schema: whoever reads the
    /// result back keys the object from it.
    #[serde(default)]
    key: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backend_id: Option<BackendId>,
    fields: F,
}

impl Serialize for Observed {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ObservedRepr {
            type_name: self.ty.name.clone(),
            key: self.ty.key.clone(),
            backend_id: self.backend_id.clone(),
            fields: &self.fields,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Observed {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let repr = ObservedRepr::<Fields<BackendId>>::deserialize(deserializer)?;
        Ok(Observed {
            // a read says how an object is keyed, not what creating one takes.
            ty: Arc::new(Type {
                name: repr.type_name,
                key: repr.key,
                required: Vec::new(),
            }),
            backend_id: repr.backend_id,
            fields: repr.fields,
        })
    }
}

/// read `raw` as `field_type` types it, refusing nothing: a number written as
/// text reads as the number, and what the type cannot read at all is kept as
/// json, where it equals no typed value.
pub fn read_value<I: RefId>(field_type: &FieldType, raw: &serde_json::Value) -> Value<I> {
    read_value_reporting(field_type, raw, &read_ref, &mut |_| {})
}

/// the ref `raw` spells, to the type its field targets.
pub(crate) fn read_ref<I: RefId>(target: &str, raw: &serde_json::Value) -> Result<Ref<I>, NoId> {
    I::from_json(raw).map(|id| Ref::new(target, id))
}

/// where a raw value and the type it is read as part ways.
pub(crate) enum Misfit<'a> {
    /// `raw` is not what `field_type` holds as written.
    Value {
        field_type: &'a FieldType,
        raw: &'a serde_json::Value,
    },
    /// a `v5` mapping that names no uid, with what is wrong with it.
    Expression(String),
}

impl NoId {
    fn at(self, raw: &serde_json::Value) -> Misfit<'_> {
        match self {
            // a string that is no uuid and a value that is no string take the
            // same split as the field types: the first is a format check.
            Self::NotAnId => Misfit::Value {
                field_type: &FieldType::Uuid,
                raw,
            },
            Self::Expression(reason) => Misfit::Expression(reason),
        }
    }
}

/// the one read of a raw value against a field type. it always answers a
/// value and tells `misfit` each place the two part ways: a number written as
/// text still reads as the number, text failing its type's format stays that
/// text, and what the type cannot read at all is kept as json. a top-level
/// null is null, since whether a field may be null is its schema's to say.
pub(crate) fn read_value_reporting<'a, I>(
    field_type: &'a FieldType,
    raw: &'a serde_json::Value,
    read_ref: &impl Fn(&str, &serde_json::Value) -> Result<Ref<I>, NoId>,
    misfit: &mut impl FnMut(Misfit<'a>),
) -> Value<I> {
    use serde_json::Value as Raw;
    if raw.is_null() {
        return Value::Null;
    }
    let mut element = |item: &'a FieldType, entry: &'a Raw| {
        if entry.is_null() {
            misfit(Misfit::Value {
                field_type: item,
                raw: entry,
            });
        }
        read_value_reporting(item, entry, read_ref, misfit)
    };
    // `Some(true)` fits, `Some(false)` reads all the same, `None` does not read.
    let read: Option<(Value<I>, bool)> = match field_type {
        FieldType::Ref { target } => match read_ref(target, raw) {
            Ok(reference) => Some((Value::Ref(reference), true)),
            Err(none) => {
                misfit(none.at(raw));
                return Value::Json(raw.clone());
            }
        },
        FieldType::ListRef { target } => raw.as_array().map(|items| {
            let items = items.iter().map(|item| match read_ref(target, item) {
                Ok(reference) => Value::Ref(reference),
                Err(none) => {
                    misfit(none.at(item));
                    if item.is_null() {
                        Value::Null
                    } else {
                        Value::Json(item.clone())
                    }
                }
            });
            (Value::List(items.collect()), true)
        }),
        FieldType::List { item } => raw.as_array().map(|items| {
            let items = items.iter().map(|entry| element(item, entry));
            (Value::List(items.collect()), true)
        }),
        FieldType::Map { value } => raw.as_object().map(|entries| {
            let entries = entries
                .iter()
                .map(|(name, entry)| (name.clone(), element(value, entry)));
            (Value::Map(entries.collect()), true)
        }),
        FieldType::Int => match raw {
            Raw::Number(number) => Int::from_number(number)
                .map(|int| (Value::Int(int), number.is_u64() || number.is_i64())),
            Raw::String(text) => text
                .trim()
                .parse::<i128>()
                .ok()
                .filter(|value| (i128::from(i64::MIN)..=i128::from(u64::MAX)).contains(value))
                .map(|value| (Value::Int(Int(value)), false)),
            Raw::Null | Raw::Bool(_) | Raw::Array(_) | Raw::Object(_) => None,
        },
        FieldType::Float => match raw {
            Raw::Number(number) => number.as_f64().map(|float| (Value::Float(float), true)),
            Raw::String(text) => text
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .map(|float| (Value::Float(float), false)),
            Raw::Null | Raw::Bool(_) | Raw::Array(_) | Raw::Object(_) => None,
        },
        FieldType::Bool => raw.as_bool().map(|flag| (Value::Bool(flag), true)),
        FieldType::Json => Some((Value::Json(raw.clone()), true)),
        FieldType::String
        | FieldType::Text
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => raw
            .as_str()
            .map(|text| (Value::str(text), validation::holds_text(field_type, text))),
    };
    let (value, fits) = read.unwrap_or_else(|| (Value::Json(raw.clone()), false));
    if !fits {
        misfit(Misfit::Value { field_type, raw });
    }
    value
}

/// what an inventory asserts completeness over, per type: each named key field
/// with the values it may hold, read as the field's type reads them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scope(pub BTreeMap<String, BTreeMap<String, Vec<Value>>>);

impl Scope {
    /// whether an object of `type_name` holding `fields` falls inside the
    /// scope. a type without an entry asserts nothing, an empty entry covers
    /// the whole type, and an absent key field fails the match.
    pub fn contains(&self, type_name: &str, fields: &Fields) -> bool {
        let Some(entry) = self.0.get(type_name) else {
            return false;
        };
        entry.iter().all(|(field, allowed)| {
            fields
                .get(field)
                .is_some_and(|value| allowed.contains(value))
        })
    }
}

/// an inventory that passed validation: its schema, and its objects as nodes.
#[derive(Debug, Clone, Default)]
pub struct Tree {
    schema: Schema,
    scope: Option<Scope>,
    nodes: Vec<Node>,
}

impl Tree {
    /// read an authored inventory against its schema.
    pub fn join(inventory: Inventory) -> Result<Self, ValidationReport> {
        Self::join_with(inventory, &BTreeMap::new())
    }

    /// [`join`](Self::join), where a ref that writes a key of `aliases` names
    /// the object the entry maps it to.
    pub fn join_with(
        inventory: Inventory,
        aliases: &BTreeMap<Uid, Uid>,
    ) -> Result<Self, ValidationReport> {
        let (scope, nodes) = validation::join(&inventory, aliases)?;
        Ok(Self {
            schema: inventory.schema,
            scope,
            nodes,
        })
    }

    /// a tree of nodes that were not read from a file, held to what
    /// [`join`](Self::join) holds a file's objects to.
    pub fn of(schema: Schema, nodes: Vec<Node>) -> Result<Self, ValidationReport> {
        validation::check(&schema, &nodes)?;
        Ok(Self {
            schema,
            scope: None,
            nodes,
        })
    }

    /// the tree with its nodes ordered by type and key.
    pub fn sorted(mut self) -> Self {
        self.nodes
            .sort_by_cached_key(|node| (node.type_name().to_string(), node.key().to_string()));
        self
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// what the inventory asserts completeness over, if it says.
    pub fn scope(&self) -> Option<&Scope> {
        self.scope.as_ref()
    }

    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }
}

/// a tree is written as the inventory file it reads back from.
impl Serialize for Tree {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Inventory::from(self).serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::hash_map::DefaultHasher;

    const SITE: &str = "00000000-0000-0000-0000-000000000001";
    const DEVICE: &str = "00000000-0000-0000-0000-000000000002";

    fn uid(raw: &str) -> Uid {
        Uid::parse_str(raw).unwrap()
    }

    fn schema() -> serde_json::Value {
        json!({ "types": {
            "site": {
                "key": ["slug"],
                "fields": { "slug": { "type": "slug" }, "name": { "type": "string" } }
            },
            "device": {
                "key": ["site", "name"],
                "fields": {
                    "site": { "type": "ref", "target": "site" },
                    "name": { "type": "slug" },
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
        } })
    }

    /// a site and a device on it; `device` is merged over the device's key.
    fn inventory(device: serde_json::Value) -> Inventory {
        let mut fields = json!({ "site": SITE, "name": "leaf01" });
        for (name, value) in device.as_object().unwrap() {
            fields[name] = value.clone();
        }
        serde_json::from_value(json!({
            "schema": schema(),
            "objects": [
                { "uid": SITE, "type": "site", "fields": { "slug": "fra1", "name": "FRA1" } },
                { "uid": DEVICE, "type": "device", "fields": fields }
            ]
        }))
        .unwrap()
    }

    fn device_schema() -> TypeSchema {
        serde_json::from_value(schema()["types"]["device"].clone()).unwrap()
    }

    fn node(tree: &Tree, uid: Uid) -> &Node {
        tree.nodes().iter().find(|node| node.uid == uid).unwrap()
    }

    fn read_observed(field_type: &FieldType, raw: &serde_json::Value) -> Value<BackendId> {
        read_value(field_type, raw)
    }

    fn site_ref() -> Value {
        Value::Ref(Ref::new("site", uid(SITE)))
    }

    fn backend_ref(id: impl Into<BackendId>) -> Value<BackendId> {
        Value::Ref(Ref::new("site", id.into()))
    }

    /// one of each kind of value, with `reference` bare, in a list and in a map.
    fn every_value<I: Clone>(reference: Ref<I>) -> Vec<Value<I>> {
        vec![
            Value::Null,
            Value::Bool(true),
            Value::int(-3),
            Value::Int(Int::from(u64::MAX)),
            Value::Float(1.5),
            Value::Float(2.0),
            Value::str("eth0"),
            Value::Json(json!({ "any": [1, "two", null] })),
            Value::List(vec![Value::str("a"), Value::Ref(reference.clone())]),
            Value::Map(BTreeMap::from([
                ("rack".to_string(), Value::int(12)),
                ("at".to_string(), Value::Ref(reference.clone())),
            ])),
            Value::Ref(reference),
        ]
    }

    fn hash_of(value: &Value) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn a_uid_is_read_from_a_uuid_string_or_a_v5_mapping() {
        let minted = uid_v5("site", "fra1");
        let cases = [
            (json!(SITE), Ok(uid(SITE))),
            (
                json!({ "v5": { "type": "site", "stable": "fra1" } }),
                Ok(minted),
            ),
            (
                json!({ "v5": { "kind": "site", "stable": "fra1" } }),
                Ok(minted),
            ),
            (json!("fra1"), Err(NoId::NotAnId)),
            (json!(7), Err(NoId::NotAnId)),
            (json!({ "name": "fra1" }), Err(NoId::NotAnId)),
            (
                json!({ "v5": { "type": "site", "stable": " " } }),
                Err(NoId::Expression(
                    "uid v5 requires non-empty type and stable values".to_string(),
                )),
            ),
            (
                json!({ "v5": { "type": "site" } }),
                Err(NoId::Expression("missing field `stable`".to_string())),
            ),
        ];
        for (raw, expected) in cases {
            assert_eq!(Uid::from_json(&raw), expected, "{raw}");
        }
    }

    #[test]
    fn join_reads_a_v5_mapping_wherever_a_ref_goes() {
        let slug = json!({ "v5": { "type": "site", "stable": "fra1" } });
        let mut inventory = inventory(json!({
            "site": slug,
            "sites": [slug],
            // a json field is no ref, so its `v5` key is data.
            "extra": slug
        }));
        inventory.objects[0].uid = uid_v5("site", "fra1");
        let minted = Value::Ref(Ref::new("site", uid_v5("site", "fra1")));

        let tree = Tree::join(inventory.clone()).unwrap();

        let device = node(&tree, uid(DEVICE));
        assert_eq!(device.fields["site"], minted);
        assert_eq!(device.fields["sites"], Value::List(vec![minted.clone()]));
        assert_eq!(device.fields["extra"], Value::Json(slug));
        assert_eq!(device.key().get("site"), Some(&minted));
        // written back, the ref is the uid the mapping named.
        assert_eq!(
            device.fields.get("site").map(Value::to_json),
            Some(json!(uid_v5("site", "fra1").to_string()))
        );
    }

    #[test]
    fn join_refuses_a_v5_mapping_that_names_no_uid() {
        let inventory = inventory(json!({
            "site": { "v5": { "type": "site", "stable": "fra1", "extra": 1 } }
        }));

        let report = Tree::join(inventory.clone()).unwrap_err();

        assert_eq!(
            report
                .errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["invalid uid expression in device.site: unknown field `extra`, expected one of `kind`, `type`, `stable`"]
        );
    }

    #[test]
    fn join_reads_a_ref_through_an_alias_of_its_target() {
        const OLD: &str = "00000000-0000-0000-0000-0000000000aa";
        let inventory = inventory(json!({ "site": OLD, "sites": [OLD, SITE] }));
        let aliases = BTreeMap::from([(uid(OLD), uid(SITE))]);

        let tree = Tree::join_with(inventory.clone(), &aliases).unwrap();

        let device = node(&tree, uid(DEVICE));
        assert_eq!(device.fields["site"], site_ref());
        assert_eq!(
            device.fields["sites"],
            Value::List(vec![site_ref(), site_ref()])
        );
        assert_eq!(device.key().get("site"), Some(&site_ref()));
        assert_eq!(
            device.fields.get("site").map(Value::to_json),
            Some(json!(SITE))
        );
        // without the alias the uid names nothing.
        assert_eq!(
            Tree::join(inventory.clone()).unwrap_err().errors[0].to_string(),
            format!("missing reference device.site -> {OLD}")
        );
    }

    #[test]
    fn an_alias_wins_over_the_object_whose_uid_it_is() {
        const OTHER: &str = "00000000-0000-0000-0000-0000000000bb";
        let mut inventory = inventory(json!({ "site": OTHER }));
        inventory.objects.push(
            serde_json::from_value(json!({
                "uid": OTHER, "type": "site", "fields": { "slug": "muc1", "name": "MUC1" }
            }))
            .unwrap(),
        );
        let aliases = BTreeMap::from([(uid(OTHER), uid(SITE))]);

        let tree = Tree::join_with(inventory.clone(), &aliases).unwrap();

        assert_eq!(node(&tree, uid(DEVICE)).fields["site"], site_ref());
    }

    #[test]
    fn two_keys_that_differ_only_by_an_alias_are_one_key() {
        const OLD: &str = "00000000-0000-0000-0000-0000000000aa";
        const TWIN: &str = "00000000-0000-0000-0000-0000000000dd";
        let mut inventory = inventory(json!({ "site": OLD }));
        inventory.objects.push(
            serde_json::from_value(json!({
                "uid": TWIN, "type": "device", "fields": { "site": SITE, "name": "leaf01" }
            }))
            .unwrap(),
        );
        let aliases = BTreeMap::from([(uid(OLD), uid(SITE))]);

        let report = Tree::join_with(inventory.clone(), &aliases).unwrap_err();

        assert_eq!(
            report
                .errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [format!(
                r#"duplicate key: device::{{"name":"leaf01","site":"{SITE}"}}"#
            )]
        );
    }

    #[test]
    fn an_alias_of_an_alias_is_not_followed() {
        const A: &str = "00000000-0000-0000-0000-0000000000aa";
        const B: &str = "00000000-0000-0000-0000-0000000000bb";
        let mut inventory = inventory(json!({ "site": A }));
        inventory.objects.push(
            serde_json::from_value(json!({
                "uid": B, "type": "site", "fields": { "slug": "muc1", "name": "MUC1" }
            }))
            .unwrap(),
        );
        // whichever way the entries sort, `A` names the object whose uid is `B`.
        for (first, second) in [(A, B), (B, A)] {
            let mut inventory = inventory.clone();
            inventory.objects[1]
                .fields
                .insert("site".into(), json!(first));
            inventory.objects[2].uid = uid(second);
            let aliases = BTreeMap::from([(uid(first), uid(second)), (uid(second), uid(SITE))]);

            let tree = Tree::join_with(inventory.clone(), &aliases).unwrap();

            assert_eq!(
                node(&tree, uid(DEVICE)).fields["site"],
                Value::Ref(Ref::new("site", uid(second)))
            );
        }
    }

    #[test]
    fn join_says_what_a_field_holds_in_place_of_its_type() {
        let cases = [
            (
                json!({ "mtu": "1500" }),
                "device.mtu: expected int, got string",
            ),
            (
                json!({ "mtu": 1500.0 }),
                "device.mtu: expected int, got number",
            ),
            (
                json!({ "weight": "1.5" }),
                "device.weight: expected float, got string",
            ),
            (
                json!({ "up": "yes" }),
                "device.up: expected bool, got string",
            ),
            (
                json!({ "name": "Leaf 01" }),
                "device.name: expected slug, got Leaf 01",
            ),
            (
                json!({ "name": 7 }),
                "device.name: expected slug, got number",
            ),
            (
                json!({ "status": "retired" }),
                "device.status: expected enum(active|planned), got retired",
            ),
            (
                json!({ "status": 3 }),
                "device.status: expected enum, got number",
            ),
            (
                json!({ "tags": "core" }),
                "device.tags: expected list, got string",
            ),
            (
                json!({ "tags": [null] }),
                "device.tags: expected string, got null",
            ),
            (
                json!({ "labels": { "a": "1" } }),
                "device.labels: expected int, got string",
            ),
            (
                json!({ "sites": SITE }),
                "device.sites: expected list_ref, got string",
            ),
            (
                json!({ "sites": ["fra1"] }),
                "device.sites: expected uuid, got fra1",
            ),
            (
                json!({ "sites": [3] }),
                "device.sites: expected uuid, got number",
            ),
            (
                json!({ "site": 3 }),
                "device.site: expected uuid, got number",
            ),
            (json!({ "up": null }), "device.up: expected bool, got null"),
        ];
        for (device, said) in cases {
            let report = Tree::join(inventory(device.clone())).unwrap_err();
            let errors: Vec<_> = report.errors.iter().map(ToString::to_string).collect();
            assert_eq!(errors, [format!("invalid value for {said}")], "{device}");
        }
    }

    #[test]
    fn an_alias_of_no_object_names_nothing() {
        const GONE: &str = "00000000-0000-0000-0000-0000000000cc";
        let inventory = inventory(json!({}));
        let aliases = BTreeMap::from([(uid(SITE), uid(GONE))]);

        let report = Tree::join_with(inventory.clone(), &aliases).unwrap_err();

        assert_eq!(
            report
                .errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [format!("missing reference device.site -> {GONE}")]
        );
    }

    #[test]
    fn an_alias_of_an_object_of_another_type_is_a_mismatch() {
        const OLD: &str = "00000000-0000-0000-0000-0000000000aa";
        let inventory = inventory(json!({ "site": OLD }));
        let aliases = BTreeMap::from([(uid(OLD), uid(DEVICE))]);

        let report = Tree::join_with(inventory.clone(), &aliases).unwrap_err();

        assert_eq!(
            report
                .errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [format!(
                "reference type mismatch device.site -> {DEVICE} (expected site, got device)"
            )]
        );
    }

    #[test]
    fn join_reads_each_value_by_its_type() {
        let tree = Tree::join(inventory(json!({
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

        let device = node(&tree, uid(DEVICE));
        assert_eq!(device.type_name().as_str(), "device");
        let expected = BTreeMap::from([
            ("site".to_string(), site_ref()),
            ("name".to_string(), Value::str("leaf01")),
            ("mtu".to_string(), Value::int(1500)),
            ("weight".to_string(), Value::Float(2.0)),
            ("up".to_string(), Value::Bool(true)),
            ("status".to_string(), Value::str("active")),
            ("note".to_string(), Value::Null),
            (
                "tags".to_string(),
                Value::List(vec![Value::str("a"), Value::str("b")]),
            ),
            (
                "labels".to_string(),
                Value::Map(BTreeMap::from([("rack".to_string(), Value::int(12))])),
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
        let tree = Tree::join(inventory(json!({ "mtu": u64::MAX }))).unwrap();
        let device = node(&tree, uid(DEVICE));
        assert_eq!(
            device.fields.get("mtu"),
            Some(&Value::Int(Int::from(u64::MAX)))
        );
        assert_eq!(Int::from(u64::MAX).get(), i128::from(u64::MAX));
    }

    #[test]
    fn a_ref_names_a_node_of_its_target_type() {
        let tree = Tree::join(inventory(json!({}))).unwrap();
        let device = node(&tree, uid(DEVICE));
        let site = device.fields["site"].as_ref().unwrap();
        let target = node(&tree, site.id);
        assert_eq!(target.ty.name, site.target);
        assert_eq!(tree.nodes().len(), 2);
        assert_eq!(tree.schema().types.len(), 2);
    }

    #[test]
    fn a_node_names_its_key_fields_among_its_fields() {
        let tree = Tree::join(inventory(json!({ "mtu": 1500 }))).unwrap();
        let device = node(&tree, uid(DEVICE));
        assert_eq!(device.ty.key, ["site", "name"]);
        assert!(device.is_key("site") && !device.is_key("mtu"));
        assert_eq!(
            device.key(),
            Key(BTreeMap::from([
                ("site".to_string(), site_ref()),
                ("name".to_string(), Value::str("leaf01")),
            ]))
        );
    }

    #[test]
    fn a_key_prints_as_sorted_plain_json() {
        let tree = Tree::join(inventory(json!({}))).unwrap();
        let key = node(&tree, uid(DEVICE)).key();
        assert_eq!(
            key.to_string(),
            format!(r#"{{"name":"leaf01","site":"{SITE}"}}"#)
        );
    }

    // a lossy float would collapse `u64::MAX` and `u64::MAX - 1` onto one key,
    // and so onto one derived uid.
    #[test]
    fn a_key_prints_a_large_int_exactly() {
        for (id, expected) in [
            (u64::MAX, r#"{"id":18446744073709551615}"#),
            (u64::MAX - 1, r#"{"id":18446744073709551614}"#),
        ] {
            let key: Key = Key(BTreeMap::from([(
                "id".to_string(),
                Value::Int(Int::from(id)),
            )]));
            assert_eq!(key.to_string(), expected);
        }
    }

    #[test]
    fn key_of_leaves_out_a_key_field_the_object_lacks() {
        let ty = Type::new("device", ["site", "name"]);
        let fields: Fields = BTreeMap::from([
            ("name".to_string(), Value::str("leaf01")),
            ("mtu".to_string(), Value::int(1500)),
        ]);
        let key = ty.key_of(&fields);
        assert_eq!(key.to_string(), r#"{"name":"leaf01"}"#);
        assert!(key.get("site").is_none() && !key.is_empty());
    }

    #[test]
    fn a_node_lists_every_ref_it_holds() {
        let tree = Tree::join(inventory(json!({ "sites": [SITE, SITE] }))).unwrap();
        let device = node(&tree, uid(DEVICE));
        let refs: Vec<_> = device.refs().collect();
        assert_eq!(refs, vec![&Ref::new("site", uid(SITE)); 3]);
        assert_eq!(node(&tree, uid(SITE)).refs().count(), 0);
    }

    #[test]
    fn a_tree_is_written_as_the_inventory_it_was_joined_from() {
        let mut inventory = inventory(json!({
            "mtu": 1500,
            "weight": 2.5,
            "note": null,
            "tags": ["a"],
            "labels": { "rack": 12 },
            "sites": [SITE],
            "extra": { "any": [1, "two"] }
        }));
        inventory.scope = serde_json::from_value(json!({
            "site": { "slug": ["fra1", "fra2"] },
            "device": { "site": SITE }
        }))
        .unwrap();
        let written = serde_json::to_value(Tree::join(inventory.clone()).unwrap()).unwrap();
        assert_eq!(written, serde_json::to_value(&inventory).unwrap());
    }

    #[test]
    fn a_tree_of_nodes_holds_them_to_what_a_file_is_held_to() {
        let joined = Tree::join(inventory(json!({}))).unwrap();
        let mut nodes = joined.nodes().to_vec();
        let tree = Tree::of(joined.schema().clone(), nodes.clone()).unwrap();
        assert_eq!(tree.nodes(), joined.nodes());

        // a value under another tag, and a ref to a node that is not there.
        nodes.retain(|node| node.uid == uid(DEVICE));
        nodes[0].fields.insert("mtu".into(), Value::str("1500"));
        let report = Tree::of(joined.schema().clone(), nodes).unwrap_err();
        let errors: Vec<_> = report.errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            errors,
            [
                r#"invalid value for device.mtu: expected int, got {"str":"1500"}"#.to_string(),
                format!("missing reference device.site -> {SITE}"),
            ]
        );
    }

    #[test]
    fn a_sorted_tree_is_ordered_by_type_and_key() {
        let mut inventory = inventory(json!({}));
        inventory.objects.insert(
            0,
            serde_json::from_value(json!({
                "uid": "00000000-0000-0000-0000-0000000000bb",
                "type": "site",
                "fields": { "slug": "ams1", "name": "AMS1" }
            }))
            .unwrap(),
        );
        inventory.objects.reverse();
        let tree = Tree::join(inventory).unwrap().sorted();
        let order: Vec<_> = tree
            .nodes()
            .iter()
            .map(|n| n.fields["name"].to_json())
            .collect();
        assert_eq!(order, [json!("leaf01"), json!("AMS1"), json!("FRA1")]);
    }

    #[test]
    fn types_names_each_declared_type_and_its_key() {
        let schema: Schema = serde_json::from_value(schema()).unwrap();
        let types = types(&schema);
        assert_eq!(*types["site"], Type::new("site", ["slug"]));
        assert_eq!(*types["device"], Type::new("device", ["site", "name"]));
    }

    #[test]
    fn every_value_round_trips_tagged() {
        for value in every_value(Ref::new("site", uid(SITE))) {
            let wire = serde_json::to_string(&value).unwrap();
            let back: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(back, value, "{wire}");
            let through: Value =
                serde_json::from_value(serde_json::to_value(&value).unwrap()).unwrap();
            assert_eq!(through, value, "{wire}");
        }
    }

    #[test]
    fn a_value_is_written_under_the_tag_of_its_kind() {
        let wire: Vec<_> = every_value(Ref::new("site", uid(SITE)))
            .iter()
            .map(|value| serde_json::to_value(value).unwrap())
            .collect();
        assert_eq!(
            serde_json::Value::Array(wire),
            json!([
                null,
                { "bool": true },
                { "int": -3 },
                { "int": u64::MAX },
                { "float": 1.5 },
                { "float": 2.0 },
                { "str": "eth0" },
                { "json": { "any": [1, "two", null] } },
                { "list": [{ "str": "a" }, { "ref": { "type": "site", "id": SITE } }] },
                { "map": {
                    "at": { "ref": { "type": "site", "id": SITE } },
                    "rack": { "int": 12 }
                } },
                { "ref": { "type": "site", "id": SITE } }
            ])
        );
    }

    #[test]
    fn a_float_keeps_its_kind_when_it_holds_a_whole_number() {
        let wire = serde_json::to_string(&Value::<Uid>::Float(2.0)).unwrap();
        assert_eq!(wire, r#"{"float":2.0}"#);
        assert_eq!(
            serde_json::from_str::<Value>(r#"{"float":2}"#).unwrap(),
            Value::Float(2.0)
        );
        assert_ne!(Value::<Uid>::Float(2.0), Value::int(2));
    }

    #[test]
    fn a_value_with_two_tags_is_refused() {
        let err = serde_json::from_str::<Value>(r#"{"str":"a","int":1}"#)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("a value holds one tag, found `str` and `int`"),
            "{err}"
        );
    }

    #[test]
    fn a_value_with_an_unknown_tag_is_refused() {
        let err = serde_json::from_str::<Value>(r#"{"uid":"x"}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field `uid`"), "{err}");
        assert!(err.contains("`ref`"), "{err}");
    }

    #[test]
    fn a_value_without_a_tag_is_refused() {
        for bare in [r#""eth0""#, "true", "{}", "[]"] {
            assert!(serde_json::from_str::<Value>(bare).is_err(), "{bare}");
        }
    }

    #[test]
    fn an_int_tag_refuses_a_fraction() {
        let err = serde_json::from_str::<Value>(r#"{"int":1.5}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("1.5 is not an integer"), "{err}");
    }

    #[test]
    fn a_ref_refuses_a_field_it_does_not_have() {
        let wire = json!({ "ref": { "type": "site", "id": SITE, "uid": SITE } });
        let err = serde_json::from_value::<Value>(wire)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field `uid`"), "{err}");
    }

    #[test]
    fn a_node_round_trips_with_its_type_its_key_and_what_it_requires() {
        let mut inventory = inventory(json!({ "mtu": 1500, "sites": [SITE] }));
        let device = inventory.schema.types.get_mut("device").unwrap();
        for required in ["sites", "mtu"] {
            device.fields.get_mut(required).unwrap().required = true;
        }
        let tree = Tree::join(inventory.clone()).unwrap();
        let mut device = node(&tree, uid(DEVICE)).clone();
        device.source = Some(SourceLocation::file_line("inventory.yaml", 7));

        let wire = serde_json::to_value(&device).unwrap();
        assert_eq!(
            wire,
            json!({
                "uid": DEVICE,
                "type": "device",
                "key": ["site", "name"],
                "required": ["mtu", "sites"],
                "fields": {
                    "site": { "ref": { "type": "site", "id": SITE } },
                    "name": { "str": "leaf01" },
                    "mtu": { "int": 1500 },
                    "sites": { "list": [{ "ref": { "type": "site", "id": SITE } }] }
                }
            })
        );
        let back: Node = serde_json::from_value(wire).unwrap();
        assert_eq!(back, device);
        assert!(back.source.is_none());
    }

    #[test]
    fn where_a_node_was_written_is_not_part_of_what_it_is() {
        let tree = Tree::join(inventory(json!({}))).unwrap();
        let site = node(&tree, uid(SITE));
        let mut moved = site.clone();
        moved.source = Some(SourceLocation::file("other.yaml"));
        assert_eq!(&moved, site);
        let mut renamed = site.clone();
        renamed
            .fields
            .insert("name".to_string(), Value::str("FRA2"));
        assert_ne!(&renamed, site);
    }

    #[test]
    fn an_observed_object_round_trips_with_backend_id_refs() {
        let observed = Observed {
            ty: Type::of("device", &device_schema()),
            backend_id: Some(BackendId::Int(42)),
            fields: BTreeMap::from([
                ("site".to_string(), backend_ref(7)),
                (
                    "sites".to_string(),
                    Value::List(vec![backend_ref("site:fra1".to_string())]),
                ),
                ("name".to_string(), Value::str("leaf01")),
            ]),
        };
        let wire = serde_json::to_value(&observed).unwrap();
        assert_eq!(
            wire,
            json!({
                "type": "device",
                "key": ["site", "name"],
                "backend_id": 42,
                "fields": {
                    "site": { "ref": { "type": "site", "id": 7 } },
                    "sites": { "list": [{ "ref": { "type": "site", "id": "site:fra1" } }] },
                    "name": { "str": "leaf01" }
                }
            })
        );
        let back: Observed = serde_json::from_value(wire).unwrap();
        assert_eq!(back, observed);
        assert_eq!(back.type_name().as_str(), "device");
    }

    #[test]
    fn an_observed_object_without_a_backend_id_writes_none() {
        let observed = Observed {
            ty: Type::of("device", &device_schema()),
            backend_id: None,
            fields: BTreeMap::new(),
        };
        let wire = serde_json::to_value(&observed).unwrap();
        assert!(wire.get("backend_id").is_none(), "{wire}");
        assert_eq!(serde_json::from_value::<Observed>(wire).unwrap(), observed);
    }

    #[test]
    fn to_json_writes_the_plain_tree() {
        let plain: Vec<_> = every_value(Ref::new("site", uid(SITE)))
            .iter()
            .map(Value::to_json)
            .collect();
        assert_eq!(
            serde_json::Value::Array(plain),
            json!([
                null,
                true,
                -3,
                u64::MAX,
                1.5,
                2.0,
                "eth0",
                { "any": [1, "two", null] },
                ["a", SITE],
                { "at": SITE, "rack": 12 },
                SITE
            ])
        );
    }

    #[test]
    fn to_json_writes_a_backend_id_ref_as_the_bare_id() {
        assert_eq!(backend_ref(7).to_json(), json!(7));
        assert_eq!(
            backend_ref("site:fra1".to_string()).to_json(),
            json!("site:fra1")
        );
    }

    #[test]
    fn a_value_prints_as_its_plain_json() {
        assert_eq!(Value::<Uid>::str("eth0").to_string(), r#""eth0""#);
        assert_eq!(Value::<Uid>::int(1500).to_string(), "1500");
        assert_eq!(site_ref().to_string(), format!(r#""{SITE}""#));
        assert_eq!(
            Value::<Uid>::List(vec![Value::str("a")]).to_string(),
            r#"["a"]"#
        );
    }

    #[test]
    fn fields_to_json_writes_each_field_plain() {
        let fields = BTreeMap::from([
            ("site".to_string(), site_ref()),
            ("mtu".to_string(), Value::int(1500)),
        ]);
        assert_eq!(
            serde_json::to_value(fields_to_json(&fields)).unwrap(),
            json!({ "site": SITE, "mtu": 1500 })
        );
    }

    /// refs to backend ids 7 and 8, bare, in a list and in a map.
    fn nested_backend_refs() -> Value<BackendId> {
        Value::Map(BTreeMap::from([
            (
                "peers".to_string(),
                Value::List(vec![backend_ref(7), Value::str("kept")]),
            ),
            ("home".to_string(), backend_ref(8)),
        ]))
    }

    #[test]
    fn map_refs_swaps_every_ref_and_keeps_the_rest() {
        let lifted: Value =
            nested_backend_refs().map_refs(&mut |reference: Ref<BackendId>| match reference.id {
                BackendId::Int(7) => site_ref(),
                other => Value::Json(json!({ "backend_id": other })),
            });
        assert_eq!(
            lifted,
            Value::Map(BTreeMap::from([
                (
                    "peers".to_string(),
                    Value::List(vec![site_ref(), Value::str("kept")]),
                ),
                ("home".to_string(), Value::Json(json!({ "backend_id": 8 }))),
            ]))
        );
    }

    #[test]
    fn try_map_refs_fails_with_the_first_ref_its_map_refuses() {
        let lifted: Result<Value, BackendId> = nested_backend_refs().try_map_refs(
            &mut |reference: Ref<BackendId>| match reference.id {
                BackendId::Int(7) => Ok(site_ref()),
                other => Err(other),
            },
        );
        assert_eq!(lifted, Err(BackendId::Int(8)));
    }

    #[test]
    fn for_each_ref_visits_refs_under_lists_and_maps() {
        let value = Value::List(vec![
            backend_ref(1),
            Value::Map(BTreeMap::from([("at".to_string(), backend_ref(2))])),
            Value::Json(json!({ "id": 3 })),
        ]);
        let mut ids = Vec::new();
        value.for_each_ref(&mut |reference| ids.push(reference.id.clone()));
        assert_eq!(ids, [BackendId::Int(1), BackendId::Int(2)]);
    }

    #[test]
    fn an_observed_value_reads_a_number_however_the_backend_spells_it() {
        // (type, what the backend returned, what it reads as)
        let cases = [
            (FieldType::Int, json!(3), Value::int(3)),
            (FieldType::Int, json!(3.0), Value::int(3)),
            (FieldType::Int, json!("3"), Value::int(3)),
            (FieldType::Int, json!(" -7 "), Value::int(-7)),
            (
                FieldType::Int,
                json!(u64::MAX),
                Value::Int(Int::from(u64::MAX)),
            ),
            (FieldType::Float, json!(2), Value::Float(2.0)),
            (FieldType::Float, json!("1.5"), Value::Float(1.5)),
            (FieldType::Bool, json!(false), Value::Bool(false)),
            (FieldType::Slug, json!("fra1"), Value::str("fra1")),
            (FieldType::Json, json!("fra1"), Value::Json(json!("fra1"))),
            (FieldType::String, json!(null), Value::Null),
            (FieldType::Json, json!(null), Value::Null),
        ];
        for (field_type, raw, expected) in cases {
            assert_eq!(
                read_observed(&field_type, &raw),
                expected,
                "{field_type:?}: {raw}"
            );
        }
    }

    #[test]
    fn an_observed_value_keeps_what_its_type_cannot_read_as_json() {
        let cases = [
            (FieldType::Int, json!("abc")),
            (FieldType::Int, json!(1.5)),
            (FieldType::Int, json!("18446744073709551616")),
            (FieldType::Int, json!(true)),
            (FieldType::Float, json!("nan")),
            (FieldType::Bool, json!("true")),
            (FieldType::String, json!(5)),
            (
                FieldType::List {
                    item: Box::new(FieldType::Int),
                },
                json!("1,2"),
            ),
            (
                FieldType::Map {
                    value: Box::new(FieldType::Int),
                },
                json!([1]),
            ),
            (
                FieldType::Ref {
                    target: "site".to_string(),
                },
                json!(-1),
            ),
            (
                FieldType::ListRef {
                    target: "site".to_string(),
                },
                json!(7),
            ),
        ];
        for (field_type, raw) in cases {
            assert_eq!(
                read_observed(&field_type, &raw),
                Value::Json(raw.clone()),
                "{field_type:?}: {raw}"
            );
        }
    }

    #[test]
    fn an_observed_value_keeps_an_unreadable_element_beside_its_neighbours() {
        let list = FieldType::List {
            item: Box::new(FieldType::Int),
        };
        assert_eq!(
            read_observed(&list, &json!([1, "2", "x"])),
            Value::List(vec![Value::int(1), Value::int(2), Value::Json(json!("x"))])
        );
    }

    #[test]
    fn an_observed_value_reads_a_ref_as_the_backend_id_of_its_target() {
        let site = FieldType::Ref {
            target: "site".to_string(),
        };
        assert_eq!(read_observed(&site, &json!(7)), backend_ref(7));
        assert_eq!(
            read_observed(&site, &json!("site:fra1")),
            backend_ref("site:fra1".to_string())
        );
        assert_eq!(
            read_observed(
                &site,
                &json!({ "id": 7, "url": "/sites/7/", "slug": "fra1" })
            ),
            backend_ref(7)
        );
        let sites = FieldType::ListRef {
            target: "site".to_string(),
        };
        assert_eq!(
            read_observed(&sites, &json!([7, { "id": 8 }])),
            Value::List(vec![backend_ref(7), backend_ref(8)])
        );
    }

    #[test]
    fn a_read_answers_a_value_and_tells_where_it_parts_from_its_type() {
        // the value read, and what was told: each misfit as its raw value.
        fn read(field_type: &FieldType, raw: serde_json::Value) -> (Value, Vec<String>) {
            let mut told = Vec::new();
            let value = read_value_reporting(field_type, &raw, &read_ref, &mut |misfit| {
                told.push(match misfit {
                    Misfit::Value { raw, .. } => raw.to_string(),
                    Misfit::Expression(reason) => reason,
                })
            });
            (value, told)
        }
        let fits = |value: Value| (value, Vec::<String>::new());
        let list = |item: FieldType| FieldType::List {
            item: Box::new(item),
        };
        let refs = FieldType::ListRef {
            target: "site".to_string(),
        };
        let kind = FieldType::Enum {
            values: vec!["leaf".to_string()],
        };

        assert_eq!(read(&FieldType::Int, json!(1500)), fits(Value::int(1500)));
        assert_eq!(
            read(&FieldType::Int, json!("1500")),
            (Value::int(1500), vec![r#""1500""#.to_string()])
        );
        assert_eq!(
            read(&FieldType::Int, json!(2.0)),
            (Value::int(2), vec!["2.0".to_string()])
        );
        assert_eq!(
            read(&FieldType::Int, json!(true)),
            (Value::Json(json!(true)), vec!["true".to_string()])
        );
        assert_eq!(read(&FieldType::Float, json!(3)), fits(Value::Float(3.0)));
        assert_eq!(
            read(&FieldType::Float, json!("1.5")),
            (Value::Float(1.5), vec![r#""1.5""#.to_string()])
        );
        assert_eq!(
            read(&FieldType::Slug, json!("FRA 1")),
            (Value::str("FRA 1"), vec![r#""FRA 1""#.to_string()])
        );
        assert_eq!(read(&kind, json!("leaf")), fits(Value::str("leaf")));
        assert_eq!(
            read(&kind, json!("spine")),
            (Value::str("spine"), vec![r#""spine""#.to_string()])
        );
        assert_eq!(
            read(&FieldType::Json, json!({"a": 1})),
            fits(Value::Json(json!({"a": 1})))
        );
        assert_eq!(read(&FieldType::Int, json!(null)), fits(Value::Null));
        // an element is read on its own: the rest of the list stays typed.
        assert_eq!(
            read(&list(FieldType::Int), json!([1, null, "x"])),
            (
                Value::List(vec![Value::int(1), Value::Null, Value::Json(json!("x"))]),
                vec!["null".to_string(), r#""x""#.to_string()]
            )
        );
        // and so is a ref among refs.
        assert_eq!(
            read(&refs, json!([SITE, "fra1"])),
            (
                Value::List(vec![site_ref(), Value::Json(json!("fra1"))]),
                vec![r#""fra1""#.to_string()]
            )
        );
        assert_eq!(
            read(&refs, json!([SITE])),
            fits(Value::List(vec![site_ref()]))
        );
        assert_eq!(
            read(&refs, json!(SITE)),
            (Value::Json(json!(SITE)), vec![format!("{SITE:?}")])
        );
    }

    /// what a backend returned for a device, `serial` being a field the schema
    /// does not declare.
    fn observed_device() -> Observed {
        let schema = device_schema();
        let raw: JsonMap = serde_json::from_value(json!({
            "site": { "id": 7 },
            "name": "leaf01",
            "mtu": "1500",
            "note": null,
            "serial": "abc123"
        }))
        .unwrap();
        Observed::read(
            &Type::of("device", &schema),
            &schema,
            Some(BackendId::Int(42)),
            &raw,
        )
    }

    #[test]
    fn observed_read_types_each_declared_field_it_was_handed() {
        let observed = observed_device();
        assert_eq!(*observed.ty, Type::new("device", ["site", "name"]));
        assert_eq!(observed.backend_id, Some(BackendId::Int(42)));
        assert_eq!(observed.fields["site"], backend_ref(7));
        assert_eq!(observed.fields["mtu"], Value::int(1500));
        assert_eq!(observed.fields["note"], Value::Null);
        assert!(!observed.fields.contains_key("weight"));
    }

    #[test]
    fn observed_read_keeps_an_undeclared_field_as_json() {
        let observed = observed_device();
        assert_eq!(observed.fields["serial"], Value::Json(json!("abc123")));
        assert_eq!(observed.fields.len(), 5);
    }

    #[test]
    fn an_observed_key_holds_its_refs_as_backend_ids() {
        assert_eq!(
            observed_device().key(),
            Key(BTreeMap::from([
                ("site".to_string(), backend_ref(7)),
                ("name".to_string(), Value::str("leaf01")),
            ]))
        );
    }

    #[test]
    fn a_backend_id_is_read_from_a_number_a_string_or_a_nested_id() {
        assert_eq!(BackendId::from_json(&json!(7)), Ok(BackendId::Int(7)));
        assert_eq!(
            BackendId::from_json(&json!("abc")),
            Ok(BackendId::String("abc".to_string()))
        );
        assert_eq!(
            BackendId::from_json(&json!({ "id": { "id": 7 } })),
            Ok(BackendId::Int(7))
        );
        for raw in [json!(null), json!(true), json!([7]), json!(1.5), json!({})] {
            assert_eq!(BackendId::from_json(&raw), Err(NoId::NotAnId), "{raw}");
        }
    }

    #[test]
    fn int_from_number_takes_whole_numbers_in_range() {
        let number = |raw: serde_json::Value| raw.as_number().cloned().unwrap();
        assert_eq!(
            Int::from_number(&number(json!(3.0))),
            Some(Int::from(3_i64))
        );
        assert_eq!(
            Int::from_number(&number(json!(i64::MIN))),
            Some(Int::from(i64::MIN))
        );
        assert_eq!(Int::from_number(&number(json!(1.5))), None);
        // 2^64 is one past `u64::MAX`.
        assert_eq!(
            Int::from_number(&number(json!(18446744073709551616.0))),
            None
        );
        assert_eq!(Int::from_number(&number(json!(-1e30))), None);
    }

    /// a rack keyed on an int `unit`, in an inventory declaring `scope`.
    fn scoped(scope: serde_json::Value) -> Tree {
        let inventory: Inventory = serde_json::from_value(json!({
            "schema": { "types": {
                "rack": { "key": ["unit"], "fields": { "unit": { "type": "int" } } },
                "site": { "key": ["slug"], "fields": { "slug": { "type": "slug" } } }
            } },
            "scope": scope,
            "objects": []
        }))
        .unwrap();
        Tree::join(inventory.clone()).unwrap()
    }

    fn unit(value: i64) -> Fields {
        BTreeMap::from([("unit".to_string(), Value::int(value))])
    }

    #[test]
    fn a_scope_value_is_read_as_its_key_field_types_it() {
        let tree = scoped(json!({ "rack": { "unit": 3 } }));
        let scope = tree.scope().unwrap();
        assert!(scope.contains("rack", &unit(3)));
        assert!(!scope.contains("rack", &unit(4)));
    }

    #[test]
    fn a_scope_of_many_values_holds_each() {
        let tree = scoped(json!({ "rack": { "unit": [3, 4] } }));
        let scope = tree.scope().unwrap();
        assert!(scope.contains("rack", &unit(3)) && scope.contains("rack", &unit(4)));
        assert!(!scope.contains("rack", &unit(5)));
    }

    #[test]
    fn an_empty_scope_entry_covers_its_whole_type() {
        let tree = scoped(json!({ "rack": {} }));
        let scope = tree.scope().unwrap();
        assert!(scope.contains("rack", &unit(3)));
        assert!(scope.contains("rack", &BTreeMap::new()));
    }

    #[test]
    fn a_type_the_scope_does_not_name_is_outside_it() {
        let tree = scoped(json!({ "rack": {} }));
        assert!(!tree.scope().unwrap().contains("site", &BTreeMap::new()));
    }

    #[test]
    fn an_object_without_the_scoped_key_field_is_outside_the_scope() {
        let tree = scoped(json!({ "rack": { "unit": 3 } }));
        assert!(!tree.scope().unwrap().contains("rack", &BTreeMap::new()));
    }

    #[test]
    fn a_tree_without_a_scope_has_none() {
        assert!(Tree::join(inventory(json!({}))).unwrap().scope().is_none());
    }

    #[test]
    fn a_ref_scope_value_reads_as_a_ref_to_the_key_fields_target() {
        let inventory: Inventory = serde_json::from_value(json!({
            "schema": schema(),
            "scope": { "device": { "site": SITE } },
            "objects": []
        }))
        .unwrap();
        let tree = Tree::join(inventory.clone()).unwrap();
        let on_site = BTreeMap::from([("site".to_string(), site_ref())]);
        let elsewhere = BTreeMap::from([(
            "site".to_string(),
            Value::Ref(Ref::new("site", uid(DEVICE))),
        )]);
        let scope = tree.scope().unwrap();
        assert!(scope.contains("device", &on_site));
        assert!(!scope.contains("device", &elsewhere));
    }

    #[test]
    fn zero_and_negative_zero_are_one_value_and_hash_alike() {
        let (zero, negative) = (Value::Float(0.0), Value::Float(-0.0));
        assert_eq!(zero, negative);
        assert_eq!(hash_of(&zero), hash_of(&negative));
        assert_ne!(hash_of(&zero), hash_of(&Value::Float(1.0)));
    }

    #[test]
    fn values_of_different_kinds_hash_apart() {
        assert_ne!(hash_of(&Value::str("1")), hash_of(&Value::int(1)));
        assert_ne!(hash_of(&Value::int(1)), hash_of(&Value::Float(1.0)));
        assert_eq!(hash_of(&site_ref()), hash_of(&site_ref()));
    }

    #[test]
    fn a_key_is_read_by_its_fields_types_and_only_whole() {
        let schema: TypeSchema = serde_json::from_value(json!({
            "key": ["weight", "name"],
            "fields": {"weight": {"type": "float"}, "name": {"type": "string"}},
        }))
        .unwrap();
        let key = |fields: serde_json::Value| {
            Key::read(&schema, &serde_json::from_value(fields).unwrap())
        };
        let whole = key(json!({"weight": 3, "name": "a", "other": 1})).unwrap();
        assert_eq!(whole.to_string(), r#"{"name":"a","weight":3.0}"#);
        assert_eq!(Some(whole), key(json!({"weight": 3.0, "name": "a"})));
        assert_eq!(key(json!({"weight": 3})), None);
        let keyless = TypeSchema {
            key: Vec::new(),
            ..schema.clone()
        };
        assert_eq!(Key::read(&keyless, &JsonMap::default()), None);
    }
}
