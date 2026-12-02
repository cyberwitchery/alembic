use alembic_adapter_sdk::BackendId;
use serde_json::Value;
use std::fmt::{Debug, Display};

pub trait BackendKey: Ord + Clone + Debug + Display + Send + Sync + 'static {
    type Lookup: ?Sized + Ord;

    const KIND: &'static str;

    fn from_backend(id: &BackendId) -> Option<Self>;

    fn into_backend(self) -> BackendId;

    fn to_value(&self) -> Value;

    fn from_value(value: &Value) -> Option<Self>;
}

impl BackendKey for u64 {
    type Lookup = u64;

    const KIND: &'static str = "integer";

    fn from_backend(id: &BackendId) -> Option<Self> {
        match id {
            BackendId::Int(id) => Some(*id),
            BackendId::String(_) => None,
        }
    }

    fn into_backend(self) -> BackendId {
        BackendId::Int(self)
    }

    fn to_value(&self) -> Value {
        Value::Number((*self).into())
    }

    fn from_value(value: &Value) -> Option<Self> {
        value.as_u64()
    }
}

impl BackendKey for String {
    type Lookup = str;

    const KIND: &'static str = "string";

    fn from_backend(id: &BackendId) -> Option<Self> {
        match id {
            BackendId::String(id) => Some(id.clone()),
            BackendId::Int(_) => None,
        }
    }

    fn into_backend(self) -> BackendId {
        BackendId::String(self)
    }

    fn to_value(&self) -> Value {
        Value::String(self.clone())
    }

    fn from_value(value: &Value) -> Option<Self> {
        value.as_str().map(str::to_string)
    }
}
