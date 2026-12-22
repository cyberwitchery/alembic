//! core ir and validation primitives for alembic.

pub mod authored;
pub mod ir;
pub mod tree;
pub mod validation;

pub use ir::{
    uid_v5, BackendId, FieldFormat, FieldSchema, FieldType, JsonMap, Schema, SourceLocation,
    TypeName, TypeSchema, Uid, ALEMBIC_UID_NAMESPACE,
};
pub use tree::{Fields, Key, Node, Observed, Ref, Tree, Type, Value};
pub use validation::{
    format_for_field_type, format_regex, LocatedError, ValidationError, ValidationReport,
};
