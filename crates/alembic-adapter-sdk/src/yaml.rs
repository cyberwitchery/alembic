//! yaml in and out. every yaml file alembic reads or writes goes through here,
//! so one set of parsing rules holds for inventories, map specs, configs, plans
//! and adapter files. it lives in the sdk so an adapter gets the same rules
//! without linking the engine.

use serde::de::DeserializeOwned;
use serde::ser::{self, Serialize, Serializer};

/// a yaml read or write failure. it carries a line and column but never the
/// source, and names no yaml library, so swapping one is not a breaking change.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Error(Box<dyn std::error::Error + Send + Sync>);

impl Error {
    fn new(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(source.into())
    }
}

/// parse a yaml document. only `true`/`false` are booleans, so `no` or `on`
/// stay strings, a quoted value is never a number or a bool, a duplicate key is
/// an error, and errors carry a line and column but never echo the source (a
/// config can hold a token).
pub fn from_str<T: DeserializeOwned>(raw: &str) -> Result<T, Error> {
    let options = serde_saphyr::options! {
        strict_booleans: true,
        with_snippet: false,
    };
    // the multi-document reader rejects content after the first node that
    // `from_str` would silently drop, such as a dedent after an indented root.
    let mut documents =
        serde_saphyr::from_multiple_with_options(raw, options.clone()).map_err(Error::new)?;
    match documents.len() {
        0 => serde_saphyr::from_str_with_options(raw, options).map_err(Error::new),
        1 => Ok(documents.remove(0)),
        n => Err(Error::new(format!("expected one yaml document, found {n}"))),
    }
}

/// serialize a value as a yaml document. a serde_json number is written as the
/// number it holds, also under serde_json's `arbitrary_precision`.
pub fn to_string<T: Serialize>(value: &T) -> Result<String, Error> {
    serde_saphyr::to_string(&PlainNumbers(value)).map_err(Error::new)
}

/// under its `arbitrary_precision` feature, which starlark turns on, serde_json
/// serializes a number as a one-field struct of this name holding its digits.
/// only serde_json's own writer knows it; any other writes it as a mapping.
const JSON_NUMBER: &str = "$serde_json::private::Number";

/// `T`, serialized through [`Plain`].
struct PlainNumbers<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Serialize for PlainNumbers<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(Plain(serializer))
    }
}

/// a serializer, or one of its compound states, that passes everything through
/// but writes a [`JSON_NUMBER`] struct as the number it holds.
struct Plain<S>(S);

/// a struct as it passes through [`Plain`]: an ordinary one, or a serde_json
/// number waiting for its digits.
enum PlainStruct<S: Serializer> {
    Struct(S::SerializeStruct),
    Number(S, Option<String>),
}

fn write_number<S: Serializer>(serializer: S, digits: &str) -> Result<S::Ok, S::Error> {
    if let Ok(n) = digits.parse::<i64>() {
        serializer.serialize_i64(n)
    } else if let Ok(n) = digits.parse::<u64>() {
        serializer.serialize_u64(n)
    } else if let Ok(n) = digits.parse::<i128>() {
        serializer.serialize_i128(n)
    } else if let Ok(n) = digits.parse::<u128>() {
        serializer.serialize_u128(n)
    } else {
        let n = digits.parse::<f64>().map_err(ser::Error::custom)?;
        serializer.serialize_f64(n)
    }
}

macro_rules! forward {
    ($($method:ident($ty:ty)),* $(,)?) => {
        $(fn $method(self, v: $ty) -> Result<S::Ok, S::Error> {
            self.0.$method(v)
        })*
    };
}

impl<S: Serializer> Serializer for Plain<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Plain<S::SerializeSeq>;
    type SerializeTuple = Plain<S::SerializeTuple>;
    type SerializeTupleStruct = Plain<S::SerializeTupleStruct>;
    type SerializeTupleVariant = Plain<S::SerializeTupleVariant>;
    type SerializeMap = Plain<S::SerializeMap>;
    type SerializeStruct = PlainStruct<S>;
    type SerializeStructVariant = Plain<S::SerializeStructVariant>;

    forward!(
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_i128(i128),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_u128(u128),
        serialize_f32(f32),
        serialize_f64(f64),
        serialize_char(char),
        serialize_str(&str),
        serialize_bytes(&[u8]),
        serialize_unit_struct(&'static str),
    );

    fn serialize_none(self) -> Result<S::Ok, S::Error> {
        self.0.serialize_none()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> Result<S::Ok, S::Error> {
        self.0.serialize_some(&PlainNumbers(v))
    }

    fn serialize_unit(self) -> Result<S::Ok, S::Error> {
        self.0.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
    ) -> Result<S::Ok, S::Error> {
        self.0.serialize_unit_variant(name, index, variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        v: &T,
    ) -> Result<S::Ok, S::Error> {
        self.0.serialize_newtype_struct(name, &PlainNumbers(v))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        v: &T,
    ) -> Result<S::Ok, S::Error> {
        self.0
            .serialize_newtype_variant(name, index, variant, &PlainNumbers(v))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, S::Error> {
        self.0.serialize_seq(len).map(Plain)
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, S::Error> {
        self.0.serialize_tuple(len).map(Plain)
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, S::Error> {
        self.0.serialize_tuple_struct(name, len).map(Plain)
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, S::Error> {
        self.0
            .serialize_tuple_variant(name, index, variant, len)
            .map(Plain)
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, S::Error> {
        self.0.serialize_map(len).map(Plain)
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, S::Error> {
        if name == JSON_NUMBER {
            Ok(PlainStruct::Number(self.0, None))
        } else {
            self.0.serialize_struct(name, len).map(PlainStruct::Struct)
        }
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, S::Error> {
        self.0
            .serialize_struct_variant(name, index, variant, len)
            .map(Plain)
    }

    fn is_human_readable(&self) -> bool {
        self.0.is_human_readable()
    }
}

impl<C: ser::SerializeSeq> ser::SerializeSeq for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), C::Error> {
        self.0.serialize_element(&PlainNumbers(v))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<C: ser::SerializeTuple> ser::SerializeTuple for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), C::Error> {
        self.0.serialize_element(&PlainNumbers(v))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<C: ser::SerializeTupleStruct> ser::SerializeTupleStruct for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), C::Error> {
        self.0.serialize_field(&PlainNumbers(v))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<C: ser::SerializeTupleVariant> ser::SerializeTupleVariant for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), C::Error> {
        self.0.serialize_field(&PlainNumbers(v))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<C: ser::SerializeMap> ser::SerializeMap for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, k: &T) -> Result<(), C::Error> {
        self.0.serialize_key(&PlainNumbers(k))
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), C::Error> {
        self.0.serialize_value(&PlainNumbers(v))
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<C: ser::SerializeStructVariant> ser::SerializeStructVariant for Plain<C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        v: &T,
    ) -> Result<(), C::Error> {
        self.0.serialize_field(key, &PlainNumbers(v))
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), C::Error> {
        self.0.skip_field(key)
    }

    fn end(self) -> Result<C::Ok, C::Error> {
        self.0.end()
    }
}

impl<S: Serializer> ser::SerializeStruct for PlainStruct<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        v: &T,
    ) -> Result<(), S::Error> {
        match self {
            PlainStruct::Struct(inner) => inner.serialize_field(key, &PlainNumbers(v)),
            PlainStruct::Number(_, digits) => match serde_json::to_value(v) {
                Ok(serde_json::Value::String(text)) => {
                    *digits = Some(text);
                    Ok(())
                }
                _ => Err(ser::Error::custom("a json number without its digits")),
            },
        }
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), S::Error> {
        match self {
            PlainStruct::Struct(inner) => inner.skip_field(key),
            PlainStruct::Number(..) => Ok(()),
        }
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        match self {
            PlainStruct::Struct(inner) => inner.end(),
            PlainStruct::Number(serializer, Some(digits)) => write_number(serializer, &digits),
            PlainStruct::Number(_, None) => {
                Err(ser::Error::custom("a json number without its digits"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn yaml_1_1_booleans_stay_strings() {
        let value: Value = from_str("a: no\nb: on\nc: y\nd: true\ne: False\n").unwrap();
        assert_eq!(
            value,
            json!({"a": "no", "b": "on", "c": "y", "d": true, "e": false})
        );
    }

    #[test]
    fn a_quoted_value_is_never_a_number_or_a_bool() {
        assert!(from_str::<u16>("\"16\"\n").is_err());
        assert!(from_str::<bool>("'true'\n").is_err());
    }

    // serde_json keeps it exactly with its `arbitrary_precision` feature, which
    // starlark turns on in the engine, and refuses it without; neither rounds.
    #[test]
    fn an_integer_past_64_bits_is_never_rounded() {
        for n in ["18446744073709551616", "-9223372036854775809"] {
            if let Ok(value) = from_str::<Value>(&format!("a: {n}\n")) {
                assert_eq!(value["a"].to_string(), n);
            }
        }
    }

    #[test]
    fn a_duplicate_key_is_an_error() {
        let err = from_str::<Value>("a: 1\na: 2\n").unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");
    }

    #[test]
    fn content_after_the_first_node_is_an_error() {
        assert!(from_str::<Value>("  x: 1\ny: 2\n").is_err());
        assert!(from_str::<Value>("a: 1\n---\nb: 2\n").is_err());
    }

    #[test]
    fn an_empty_document_is_null() {
        assert_eq!(from_str::<Value>("# nothing\n").unwrap(), Value::Null);
    }

    #[test]
    fn errors_do_not_echo_the_source() {
        let err = from_str::<Vec<String>>("token: hunter2\n").unwrap_err();
        assert!(!format!("{err:#}").contains("hunter2"), "{err:#}");
    }

    #[test]
    fn a_json_number_writes_as_a_number() {
        let value = json!({"a": 5, "b": -1, "c": 1.5, "d": u64::MAX});
        assert_eq!(
            to_string(&value).unwrap(),
            "a: 5\nb: -1\nc: 1.5\nd: 18446744073709551615\n"
        );
    }

    #[test]
    fn strings_that_read_as_other_scalars_round_trip() {
        let value = json!(["no", "017", "1.0", "null", "~", "true", "", "a: b"]);
        let back: Value = from_str(&to_string(&value).unwrap()).unwrap();
        assert_eq!(back, value);
    }
}
