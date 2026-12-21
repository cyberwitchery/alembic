//! core ir and validation primitives for alembic.

pub mod ir;
pub mod tree;
pub mod validation;

pub use ir::{
    key_string, uid_v5, FieldFormat, FieldSchema, FieldType, Inventory, JsonMap, Key, Object,
    ObjectError, Schema, Scope, ScopeEntry, ScopeValues, SourceLocation, TypeName, TypeSchema, Uid,
    ALEMBIC_UID_NAMESPACE,
};
pub use validation::{
    format_for_field_type, format_regex, validate_inventory, LocatedError, LocatedReport,
    ValidationError, ValidationReport,
};
