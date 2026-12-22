//! validation utilities for the ir.

use crate::authored::{self, Inventory};
use crate::ir::{
    BackendId, FieldFormat, FieldSchema, FieldType, JsonMap, Schema, SourceLocation, TypeName,
    TypeSchema, Uid,
};
use crate::tree::{self, Fields, Misfit, Node, Observed, Ref, RefId, Type, Value as Read};
use ipnet::IpNet;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::IpAddr;
use std::sync::OnceLock;
use thiserror::Error;

/// validation errors emitted during graph validation.
///
/// the serialized form is adjacently tagged, so a consumer switches on `kind`
/// and reads the named fields out of `detail` rather than parsing the message.
#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum ValidationError {
    #[error("duplicate uid: {0}")]
    DuplicateUid(Uid),
    #[error("duplicate key: {0}")]
    DuplicateKey(String),
    #[error("missing type on object")]
    MissingType,
    #[error("missing key field {type_name}.{field}")]
    MissingKeyField { type_name: String, field: String },
    #[error("missing field {type_name}.{field}")]
    MissingField { type_name: String, field: String },
    #[error("extra field {type_name}.{field}")]
    ExtraField { type_name: String, field: String },
    #[error("invalid value for {field}: expected {expected}, got {actual}")]
    InvalidValue {
        field: String,
        expected: String,
        actual: String,
    },
    #[error("invalid uid expression in {field}: {reason}")]
    InvalidUidExpression { field: String, reason: String },
    #[error("unknown type: {0}")]
    UnknownType(String),
    #[error("missing reference {field} -> {target}")]
    MissingReference { field: String, target: Uid },
    #[error("reference type mismatch {field} -> {target} (expected {expected}, got {actual})")]
    ReferenceTypeMismatch {
        field: String,
        target: Uid,
        expected: String,
        actual: String,
    },
    #[error("unknown ref target {type_name}.{field} -> {target}")]
    UnknownRefTarget {
        type_name: String,
        field: String,
        target: String,
    },
    #[error("invalid pattern for {type_name}.{field}: {error} (pattern: {pattern})")]
    InvalidSchemaPattern {
        type_name: String,
        field: String,
        pattern: String,
        error: String,
    },
    #[error("{constraint} constraint on non-string field {type_name}.{field} (type {field_type})")]
    ConstraintOnNonStringField {
        type_name: String,
        field: String,
        constraint: String,
        field_type: String,
    },
    #[error(
        "conflicting format on {type_name}.{field}: declared {format}, but a {field_type} type already checks {type_check} (docs/ir.md)"
    )]
    ConflictingFormat {
        type_name: String,
        field: String,
        field_type: String,
        format: String,
        type_check: String,
    },
    #[error("empty enum for {type_name}.{field}: an enum with no values is unsatisfiable")]
    EmptyEnum { type_name: String, field: String },
    #[error(
        "non-scalar key field {type_name}.{field}: a {field_type} key has no scalar identity form (docs/ir.md)"
    )]
    NonScalarKeyField {
        type_name: String,
        field: String,
        field_type: String,
    },
    #[error(
        "nullable key field {type_name}.{field}: a null identity component has no stable identity (docs/ir.md)"
    )]
    NullableKeyField { type_name: String, field: String },
    #[error("type {type_name} names no key field (docs/ir.md)")]
    EmptyKey { type_name: String },
    #[error("key field {type_name}.{field} is not declared in fields (docs/ir.md)")]
    UnknownKeyField { type_name: String, field: String },
    #[error("key field {type_name}.{field} is named twice")]
    DuplicateKeyField { type_name: String, field: String },
    #[error("scope names undeclared type {type_name} (docs/inventory.md)")]
    ScopeUnknownType { type_name: String },
    #[error("scope field {type_name}.{field} is not a key field of the type (docs/inventory.md)")]
    ScopeNonKeyField { type_name: String, field: String },
    #[error("invalid scope value for {type_name}.{field}: expected {expected}, got {actual}")]
    ScopeInvalidValue {
        type_name: String,
        field: String,
        expected: String,
        actual: String,
    },
}

impl ValidationError {
    /// the type whose declaration, or whose scope, the error is about.
    fn declared_type(&self) -> Option<&str> {
        match self {
            Self::UnknownRefTarget { type_name, .. }
            | Self::InvalidSchemaPattern { type_name, .. }
            | Self::ConstraintOnNonStringField { type_name, .. }
            | Self::ConflictingFormat { type_name, .. }
            | Self::EmptyEnum { type_name, .. }
            | Self::NonScalarKeyField { type_name, .. }
            | Self::NullableKeyField { type_name, .. }
            | Self::EmptyKey { type_name, .. }
            | Self::UnknownKeyField { type_name, .. }
            | Self::DuplicateKeyField { type_name, .. }
            | Self::ScopeUnknownType { type_name, .. }
            | Self::ScopeNonKeyField { type_name, .. }
            | Self::ScopeInvalidValue { type_name, .. } => Some(type_name),
            Self::DuplicateUid(_)
            | Self::DuplicateKey(_)
            | Self::MissingType
            | Self::MissingKeyField { .. }
            | Self::MissingField { .. }
            | Self::ExtraField { .. }
            | Self::InvalidValue { .. }
            | Self::InvalidUidExpression { .. }
            | Self::UnknownType(_)
            | Self::MissingReference { .. }
            | Self::ReferenceTypeMismatch { .. } => None,
        }
    }
}

/// a validation error with optional source location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocatedError {
    pub error: ValidationError,
    pub source: Option<SourceLocation>,
}

impl fmt::Display for LocatedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(source) = &self.source {
            write!(f, "{}: {}", source, self.error)
        } else {
            write!(f, "{}", self.error)
        }
    }
}

/// everything validation found, each error with the place it is about. it is
/// also the document `alembic validate --output` writes.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationReport {
    pub errors: Vec<LocatedError>,
}

impl fmt::Display for ValidationReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("validation failed:\n")?;
        self.errors
            .iter()
            .try_for_each(|error| writeln!(f, "- {error}"))
    }
}

impl std::error::Error for ValidationReport {}

/// read every object of `inventory` into a node. a ref that writes a key of
/// `aliases` names the object the entry maps it to.
pub(crate) fn join(
    inventory: &Inventory,
    aliases: &BTreeMap<Uid, Uid>,
) -> Result<(Option<tree::Scope>, Vec<Node>), ValidationReport> {
    let schema = &inventory.schema;
    let mut declared = Vec::new();
    let patterns = validate_schema(schema, &mut declared);
    let scope = inventory
        .scope
        .as_ref()
        .map(|scope| read_scope(scope, schema, &patterns, &mut declared));

    let types = tree::types(schema);
    let mut errors = Vec::new();
    let mut nodes = Vec::with_capacity(inventory.objects.len());
    for (position, object) in inventory.objects.iter().enumerate() {
        let mut found = Vec::new();
        let name = object.type_name.as_str();
        // an object that does not read is still a node, so what refers to it
        // is not reported for it.
        let (ty, fields) = match (types.get(name), schema.types.get(name)) {
            (Some(ty), Some(type_schema)) => {
                let raw = &object.fields;
                let read = read_fields(&object.type_name, type_schema, raw, &patterns, &mut found);
                (ty.clone(), renamed(read, aliases))
            }
            _ => {
                found.push(undeclared(&object.type_name));
                (Type::new(name, Vec::<String>::new()).into(), Fields::new())
            }
        };
        errors.extend(found.into_iter().map(|error| (position, error)));
        nodes.push(Node {
            uid: object.uid,
            ty,
            fields,
            source: object.source.clone(),
        });
    }
    errors.extend(link(&nodes));
    report(declared, errors, &nodes)?;
    Ok((scope, nodes))
}

/// hold nodes that were not read from a file to what [`join`] holds a file's
/// objects to.
pub(crate) fn check(schema: &Schema, nodes: &[Node]) -> Result<(), ValidationReport> {
    let mut declared = Vec::new();
    validate_schema(schema, &mut declared);
    let mut errors = check_nodes(schema, nodes);
    errors.extend(link(nodes));
    report(declared, errors, nodes)
}

/// the errors as a report: those about a declaration first, at an object of
/// the type, then each node's own, where it is written.
fn report(
    declared: Vec<ValidationError>,
    mut errors: Vec<(usize, ValidationError)>,
    nodes: &[Node],
) -> Result<(), ValidationReport> {
    if declared.is_empty() && errors.is_empty() {
        return Ok(());
    }
    errors.sort_by_key(|(position, _)| *position);
    let of_type = |name: &str| nodes.iter().find(|node| node.type_name().as_str() == name);
    let declared = declared.into_iter().map(|error| LocatedError {
        source: error
            .declared_type()
            .and_then(of_type)
            .and_then(|node| node.source.clone()),
        error,
    });
    let own = errors.into_iter().map(|(position, error)| LocatedError {
        error,
        source: nodes[position].source.clone(),
    });
    Err(ValidationReport {
        errors: declared.chain(own).collect(),
    })
}

/// `fields` with each ref naming what `aliases` maps it to.
fn renamed(fields: Fields, aliases: &BTreeMap<Uid, Uid>) -> Fields {
    if aliases.is_empty() {
        return fields;
    }
    let rename = &mut |reference: Ref| {
        Read::Ref(Ref {
            id: aliases.get(&reference.id).copied().unwrap_or(reference.id),
            ..reference
        })
    };
    fields
        .into_iter()
        .map(|(field, value)| (field, value.map_refs(rename)))
        .collect()
}

/// what `nodes` are to each other: no two share a uid or a key, and every ref
/// names one of them, of the type its field targets.
fn link(nodes: &[Node]) -> Vec<(usize, ValidationError)> {
    let mut errors = Vec::new();
    let mut by_uid = BTreeMap::new();
    let mut keys = BTreeSet::new();
    for (position, node) in nodes.iter().enumerate() {
        if by_uid.insert(node.uid, node.type_name()).is_some() {
            errors.push((position, ValidationError::DuplicateUid(node.uid)));
        }
        let key = node.key();
        // a key short of a field is reported for the field.
        let whole = !key.is_empty() && key.iter().count() == node.ty.key.len();
        let label = format!("{}::{key}", node.type_name());
        if whole && !keys.insert(label.clone()) {
            errors.push((position, ValidationError::DuplicateKey(label)));
        }
    }
    for (position, node) in nodes.iter().enumerate() {
        for (field, value) in &node.fields {
            value.for_each_ref(&mut |reference| {
                let field = || format!("{}.{field}", node.type_name());
                let error = match by_uid.get(&reference.id) {
                    None => ValidationError::MissingReference {
                        field: field(),
                        target: reference.id,
                    },
                    Some(actual) if **actual != reference.target => {
                        ValidationError::ReferenceTypeMismatch {
                            field: field(),
                            target: reference.id,
                            expected: reference.target.to_string(),
                            actual: actual.to_string(),
                        }
                    }
                    Some(_) => return,
                };
                errors.push((position, error));
            });
        }
    }
    errors
}

fn undeclared(type_name: &TypeName) -> ValidationError {
    if type_name.is_empty() {
        ValidationError::MissingType
    } else {
        ValidationError::UnknownType(type_name.to_string())
    }
}

/// check a schema on its own, before any object is read by it.
pub fn check_schema(schema: &Schema) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    validate_schema(schema, &mut errors);
    errors
}

/// check a schema, answering its compiled patterns.
fn validate_schema(schema: &Schema, errors: &mut Vec<ValidationError>) -> BTreeMap<String, Regex> {
    validate_schema_ref_targets(schema, errors);
    let patterns = compile_schema_patterns(schema, errors);
    validate_schema_constraint_types(schema, errors);
    validate_schema_format_agreement(schema, errors);
    validate_schema_enums(schema, errors);
    validate_schema_keys(schema, errors);
    patterns
}

/// walk every declared field in the schema. the schema-level validators share
/// this traversal.
fn for_each_schema_field(schema: &Schema, mut visit: impl FnMut(&str, &str, &FieldSchema)) {
    for (type_name, type_schema) in &schema.types {
        for (field, field_schema) in &type_schema.fields {
            visit(type_name, field, field_schema);
        }
    }
}

/// validate that every `ref`/`list_ref` target declared in the schema names a
/// declared type.
///
/// targets are free-form strings, so a typo (`tenant` for `tenancy.tenant`)
/// would otherwise pass schema validation and only surface later as misleading
/// per-object reference errors. this catches the mistake at the schema level,
/// attributed to the declaring type and field.
fn validate_schema_ref_targets(schema: &Schema, errors: &mut Vec<ValidationError>) {
    for_each_schema_field(schema, |type_name, field, field_schema| {
        validate_field_ref_targets(schema, type_name, field, &field_schema.r#type, errors);
    });
}

/// recursively check ref targets within a field type, descending into `list`
/// and `map` item types so refs nested inside them are validated too.
fn validate_field_ref_targets(
    schema: &Schema,
    type_name: &str,
    field: &str,
    field_type: &FieldType,
    errors: &mut Vec<ValidationError>,
) {
    match field_type {
        FieldType::Ref { target } | FieldType::ListRef { target } => {
            if !schema.types.contains_key(target) {
                errors.push(ValidationError::UnknownRefTarget {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                    target: target.to_string(),
                });
            }
        }
        FieldType::List { item } => {
            validate_field_ref_targets(schema, type_name, field, item, errors);
        }
        FieldType::Map { value } => {
            validate_field_ref_targets(schema, type_name, field, value, errors);
        }
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => {}
    }
}

/// compile every field `pattern:` once, keyed by pattern string. a malformed one is
/// reported here as `InvalidSchemaPattern` and left out, so the per-object pass skips it.
fn compile_schema_patterns(
    schema: &Schema,
    errors: &mut Vec<ValidationError>,
) -> BTreeMap<String, Regex> {
    let mut cache = BTreeMap::new();
    for_each_schema_field(schema, |type_name, field, field_schema| {
        let Some(pattern) = &field_schema.pattern else {
            return;
        };
        if cache.contains_key(pattern) {
            return;
        }
        match Regex::new(pattern) {
            Ok(regex) => {
                cache.insert(pattern.clone(), regex);
            }
            Err(err) => errors.push(ValidationError::InvalidSchemaPattern {
                type_name: type_name.to_string(),
                field: field.to_string(),
                pattern: pattern.to_string(),
                error: err.to_string(),
            }),
        }
    });
    cache
}

/// reject a top-level `format:`/`pattern:` on a field whose type can never hold
/// a string; otherwise it is silently accepted at load and only fails per-object
/// as a misleading `expected string` error (never at all for an empty type).
///
/// `format`/`pattern` live only on the top-level `FieldSchema`, so a flat walk
/// over key and attr fields is complete.
fn validate_schema_constraint_types(schema: &Schema, errors: &mut Vec<ValidationError>) {
    for_each_schema_field(schema, |type_name, field, field_schema| {
        validate_field_constraint_type(type_name, field, field_schema, errors);
    });
}

/// flag each `format:`/`pattern:` present on a never-string field, one error per
/// constraint.
fn validate_field_constraint_type(
    type_name: &str,
    field: &str,
    field_schema: &FieldSchema,
    errors: &mut Vec<ValidationError>,
) {
    if !is_never_string_type(&field_schema.r#type) {
        return;
    }
    let field_type = field_type_label(&field_schema.r#type);
    for (present, constraint) in [
        (field_schema.format.is_some(), "format"),
        (field_schema.pattern.is_some(), "pattern"),
    ] {
        if present {
            errors.push(ValidationError::ConstraintOnNonStringField {
                type_name: type_name.to_string(),
                field: field.to_string(),
                constraint: constraint.to_string(),
                field_type: field_type.clone(),
            });
        }
    }
}

/// true when a field's type can never hold a json string, so a `format:` or
/// `pattern:` on it is meaningless. `ref`/`json` can carry a string; only the
/// scalar non-string and collection types are rejected.
fn is_never_string_type(field_type: &FieldType) -> bool {
    match field_type {
        FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::List { .. }
        | FieldType::Map { .. }
        | FieldType::ListRef { .. } => true,
        FieldType::String
        | FieldType::Text
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::IpAddress
        | FieldType::Uuid
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. }
        | FieldType::Ref { .. }
        | FieldType::Json => false,
    }
}

/// reject a declared `format:` that disagrees with the check the field's own type
/// already applies. core holds the value to both while a backend provisions the
/// declared one alone (`validation_regex_for_schema`), so alembic and the backend
/// it provisioned mean different things by the field; otherwise it is accepted at
/// load and only fails per-object, naming the shape the type asked for.
fn validate_schema_format_agreement(schema: &Schema, errors: &mut Vec<ValidationError>) {
    for_each_schema_field(schema, |type_name, field, field_schema| {
        let Some(format) = field_schema.format.as_ref() else {
            return;
        };
        // off `text_check` rather than a table beside it, so a type whose check
        // changes cannot fall out of the rule. the other types carry no shape.
        let Some(check) = text_check(&field_schema.r#type) else {
            return;
        };
        if check.is(format) {
            return;
        }
        errors.push(ValidationError::ConflictingFormat {
            type_name: type_name.to_string(),
            field: field.to_string(),
            field_type: field_type_label(&field_schema.r#type),
            format: format_label(format),
            type_check: check.label(),
        });
    });
}

/// reject an `enum` field declared with an empty `values` list. an empty enum is
/// unsatisfiable, so every value fails per-object with a confusing
/// `expected: enum()` message (and never at all for a type with no objects). this
/// catches the mistake at the schema level, attributed to the declaring type and
/// field.
///
/// `list`/`map` item types can nest an enum, and per-object validation recurses
/// into them keeping the same field label, so this walk recurses the same way.
fn validate_schema_enums(schema: &Schema, errors: &mut Vec<ValidationError>) {
    for_each_schema_field(schema, |type_name, field, field_schema| {
        validate_field_enum(type_name, field, &field_schema.r#type, errors);
    });
}

/// recursively check for an empty-values enum within a field type, descending
/// into `list` and `map` item types so enums nested inside them are caught too.
fn validate_field_enum(
    type_name: &str,
    field: &str,
    field_type: &FieldType,
    errors: &mut Vec<ValidationError>,
) {
    match field_type {
        FieldType::Enum { values } => {
            if values.is_empty() {
                errors.push(ValidationError::EmptyEnum {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                });
            }
        }
        FieldType::List { item } => {
            validate_field_enum(type_name, field, item, errors);
        }
        FieldType::Map { value } => {
            validate_field_enum(type_name, field, value, errors);
        }
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Ref { .. }
        | FieldType::ListRef { .. } => {}
    }
}

/// check each type's key: it names at least one field, each once, and each a
/// declared one that can identify an object. a composite type (`list`,
/// `list_ref`, `map`) has no scalar form to match or filter a backend by, and
/// a null has no identity at all, so neither can be a key field (docs/ir.md).
/// only the top-level type matters; `ref` is scalar, a uid.
fn validate_schema_keys(schema: &Schema, errors: &mut Vec<ValidationError>) {
    for (type_name, type_schema) in &schema.types {
        if type_schema.key.is_empty() {
            errors.push(ValidationError::EmptyKey {
                type_name: type_name.to_string(),
            });
        }
        let mut seen = BTreeSet::new();
        for field in &type_schema.key {
            if !seen.insert(field) {
                errors.push(ValidationError::DuplicateKeyField {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                });
                continue;
            }
            let Some(field_schema) = type_schema.fields.get(field) else {
                errors.push(ValidationError::UnknownKeyField {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                });
                continue;
            };
            if is_composite_type(&field_schema.r#type) {
                errors.push(ValidationError::NonScalarKeyField {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                    field_type: field_type_label(&field_schema.r#type),
                });
            }
            if field_schema.nullable {
                errors.push(ValidationError::NullableKeyField {
                    type_name: type_name.to_string(),
                    field: field.to_string(),
                });
            }
        }
    }
}

/// true when a field's type is composite (`list`, `list_ref`, or `map`) and so
/// has no scalar string form. `ref` is scalar (a uid string); every other
/// built-in is scalar or coerces to one.
fn is_composite_type(field_type: &FieldType) -> bool {
    match field_type {
        FieldType::List { .. } | FieldType::ListRef { .. } | FieldType::Map { .. } => true,
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. }
        | FieldType::Ref { .. } => false,
    }
}

/// read the scope: each entry names a declared type and constrains its key
/// fields with values those fields could hold (`docs/inventory.md`). a
/// ref-typed key field is constrained by uid: the target may be an object the
/// inventory does not manage, so nothing here requires the uid to resolve.
fn read_scope(
    scope: &authored::Scope,
    schema: &Schema,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) -> tree::Scope {
    let mut read = tree::Scope::default();
    for (type_name, entry) in &scope.0 {
        let Some(type_schema) = schema.types.get(type_name) else {
            errors.push(ValidationError::ScopeUnknownType {
                type_name: type_name.clone(),
            });
            continue;
        };
        let fields = read.0.entry(type_name.clone()).or_default();
        for (field, values) in entry {
            let Some(field_schema) = type_schema
                .fields
                .get(field)
                .filter(|_| type_schema.is_key(field))
            else {
                errors.push(ValidationError::ScopeNonKeyField {
                    type_name: type_name.clone(),
                    field: field.clone(),
                });
                continue;
            };
            let allowed = values
                .values()
                .iter()
                .filter_map(|value| {
                    read_scope_value(type_name, field, field_schema, value, patterns, errors)
                })
                .collect();
            fields.insert(field.clone(), allowed);
        }
    }
    read
}

/// read one scope value as the key field it constrains types it, reporting
/// through `ScopeInvalidValue` so the message names the scope rather than an
/// object. refs check only uid shape (see [`read_scope`]). a constraint
/// value must be a scalar: an array at the constraint position always reads as
/// a list of allowed values, so a composite value there could only be the
/// ambiguous spelling of a constraint the syntax cannot express — a `json` key
/// holding composites is scoped whole-type or not at all.
fn read_scope_value(
    type_name: &str,
    field: &str,
    field_schema: &FieldSchema,
    value: &Value,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) -> Option<Read> {
    if value.is_array() || value.is_object() {
        errors.push(ValidationError::ScopeInvalidValue {
            type_name: type_name.to_string(),
            field: field.to_string(),
            expected: "a scalar value".to_string(),
            actual: value_type_label(value),
        });
        return None;
    }
    if let FieldType::Ref { target } = &field_schema.r#type {
        let Some(uid) = parse_uid(value) else {
            errors.push(ValidationError::ScopeInvalidValue {
                type_name: type_name.to_string(),
                field: field.to_string(),
                expected: "uuid".to_string(),
                actual: value_type_label(value),
            });
            return None;
        };
        return Some(Read::Ref(Ref::new(target.as_str(), uid)));
    }
    let mut scratch = Vec::new();
    let read = read_field_value("", field_schema, value, patterns, &mut scratch);
    for error in scratch {
        if let ValidationError::InvalidValue {
            expected, actual, ..
        } = error
        {
            errors.push(ValidationError::ScopeInvalidValue {
                type_name: type_name.to_string(),
                field: field.to_string(),
                expected,
                actual,
            });
        }
    }
    Some(read)
}

/// check nodes that were not read from a file, such as a plan's, each on its
/// own: it holds the fields its type declares, each a value of the field's
/// type. answers what does not hold, with the position of the node it is about.
pub fn check_nodes<'a>(
    schema: &Schema,
    nodes: impl IntoIterator<Item = &'a Node>,
) -> Vec<(usize, ValidationError)> {
    let patterns = compile_schema_patterns(schema, &mut Vec::new());
    let mut errors = Vec::new();
    for (position, node) in nodes.into_iter().enumerate() {
        let name = node.type_name();
        let found = match schema.types.get(name.as_str()) {
            Some(type_schema) => {
                let mut found = missing_fields(name, type_schema, &node.fields);
                found.extend(extra_fields(name, type_schema, &node.fields));
                let checked = |fault: &Fault<'_, Uid>| match fault {
                    Fault::Tag | Fault::Target | Fault::Unfit { .. } => true,
                };
                let fields = &node.fields;
                found.extend(field_errors(name, type_schema, fields, &patterns, checked));
                found
            }
            None => vec![undeclared(name)],
        };
        errors.extend(found.into_iter().map(|error| (position, error)));
    }
    errors
}

/// check what a read answered against the type `schema` declares for it: each
/// declared field sits under its type's own tag, or under `json` where the
/// type cannot read it. a ref may name any type, and a value need not fit.
pub fn check_observed(schema: &TypeSchema, observed: &Observed) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    for (field, value) in &observed.fields {
        let Some(field_schema) = schema.fields.get(field) else {
            continue;
        };
        let mut mistagged = false;
        let field_type = &field_schema.r#type;
        for_each_fault(field_type, value, &mut |fault| {
            mistagged |= matches!(fault, Fault::Tag);
        });
        if mistagged {
            let label = format!("{}.{field}", observed.type_name());
            errors.push(mistagged_value(&label, field_type, value));
        }
    }
    errors
}

/// check that a read answered fields its type holds: what [`check_observed`]
/// lets sit under `json`, this reports, and a field that is missing. what the
/// schema does not declare is not judged.
pub fn check_fit(schema: &Schema, observed: &Observed) -> Vec<ValidationError> {
    let name = observed.type_name();
    let Some(type_schema) = schema.types.get(name.as_str()) else {
        return Vec::new();
    };
    let patterns = compile_schema_patterns(schema, &mut Vec::new());
    let mut errors = missing_fields(name, type_schema, &observed.fields);
    let checked = |fault: &Fault<'_, BackendId>| match fault {
        Fault::Tag | Fault::Unfit { .. } => true,
        Fault::Target => false,
    };
    let fields = &observed.fields;
    errors.extend(field_errors(name, type_schema, fields, &patterns, checked));
    errors
}

/// where a value and the type of its field part ways.
enum Fault<'a, I> {
    /// it is held under another tag than the type gives it.
    Tag,
    /// a ref to another type than the field targets.
    Target,
    /// `value` is no value `field_type` takes.
    Unfit {
        field_type: &'a FieldType,
        value: &'a Read<I>,
    },
}

/// tell `fault` each place `value` is not what `field_type` holds. a top-level
/// null is its field's schema's to judge.
fn for_each_fault<'a, I: RefId>(
    field_type: &'a FieldType,
    value: &'a Read<I>,
    fault: &mut dyn FnMut(Fault<'a, I>),
) {
    let unfit = Fault::Unfit { field_type, value };
    match (field_type, value) {
        (_, Read::Null)
        | (FieldType::Json, Read::Json(_))
        | (FieldType::Int, Read::Int(_))
        | (FieldType::Float, Read::Float(_))
        | (FieldType::Bool, Read::Bool(_)) => {}
        // json holds what the type cannot read, and nothing it can.
        (_, Read::Json(raw)) => match tree::read_value::<I>(field_type, raw) {
            Read::Json(_) => fault(unfit),
            _ => fault(Fault::Tag),
        },
        (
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
            | FieldType::Enum { .. },
            Read::Str(text),
        ) => {
            if !holds_text(field_type, text) {
                fault(unfit);
            }
        }
        (FieldType::List { item }, Read::List(entries)) => {
            for entry in entries {
                for_each_element_fault(item, entry, fault);
            }
        }
        (FieldType::Map { value: item }, Read::Map(entries)) => {
            for entry in entries.values() {
                for_each_element_fault(item, entry, fault);
            }
        }
        (FieldType::Ref { target }, Read::Ref(reference)) => {
            if reference.target.as_str() != target {
                fault(Fault::Target);
            }
        }
        (FieldType::ListRef { target }, Read::List(entries)) => {
            for entry in entries {
                match entry {
                    Read::Ref(reference) if reference.target.as_str() == target => {}
                    Read::Ref(_) => fault(Fault::Target),
                    _ if entry.is_null() || unread_ref(entry) => fault(Fault::Unfit {
                        field_type: &FieldType::Uuid,
                        value: entry,
                    }),
                    _ => fault(Fault::Tag),
                }
            }
        }
        _ => fault(Fault::Tag),
    }
}

/// whether `value` is json no ref reads from.
fn unread_ref<I: RefId>(value: &Read<I>) -> bool {
    matches!(value, Read::Json(raw) if I::from_json(raw).is_err())
}

/// [`for_each_fault`] of a list or map entry, which is never null.
fn for_each_element_fault<'a, I: RefId>(
    field_type: &'a FieldType,
    value: &'a Read<I>,
    fault: &mut dyn FnMut(Fault<'a, I>),
) {
    if value.is_null() {
        fault(Fault::Unfit { field_type, value });
    } else {
        for_each_fault(field_type, value, fault);
    }
}

/// the errors in the values of the declared `fields`: a null its field does not
/// take, a failed text constraint, and each fault `checked` picks.
fn field_errors<I: RefId + Serialize>(
    type_name: &TypeName,
    type_schema: &TypeSchema,
    fields: &Fields<I>,
    patterns: &BTreeMap<String, Regex>,
    checked: impl Fn(&Fault<'_, I>) -> bool,
) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    for (field, value) in fields {
        let Some(field_schema) = type_schema.fields.get(field) else {
            continue;
        };
        let label = format!("{type_name}.{field}");
        let field_type = &field_schema.r#type;
        if value.is_null() && !field_schema.nullable {
            errors.push(null_value(&label, field_type));
        }
        for_each_fault(field_type, value, &mut |fault| {
            if checked(&fault) {
                errors.push(match fault {
                    Fault::Tag | Fault::Target => mistagged_value(&label, field_type, value),
                    Fault::Unfit { field_type, value } => {
                        invalid_value(&label, field_type, &value.to_json())
                    }
                });
            }
        });
        if let Read::Str(text) = value {
            check_text_constraints(&label, field_schema, text, patterns, &mut errors);
        }
    }
    errors
}

/// a value held under another tag than its field's type gives it.
fn mistagged_value<I: Serialize + RefId>(
    label: &str,
    field_type: &FieldType,
    value: &Read<I>,
) -> ValidationError {
    ValidationError::InvalidValue {
        field: label.to_string(),
        expected: field_type_label(field_type),
        actual: serde_json::to_value(value)
            .map_or_else(|_| value.to_string(), |tagged| tagged.to_string()),
    }
}

fn null_value(label: &str, field_type: &FieldType) -> ValidationError {
    ValidationError::InvalidValue {
        field: label.to_string(),
        expected: field_type_label(field_type),
        actual: "null".to_string(),
    }
}

/// the fields an object of the type cannot do without that `held` lacks: a key
/// field always, any other when it is `required`.
fn missing_fields<V>(
    type_name: &TypeName,
    type_schema: &TypeSchema,
    held: &BTreeMap<String, V>,
) -> Vec<ValidationError> {
    let absent = type_schema
        .fields
        .iter()
        .filter(|(field, _)| !held.contains_key(*field));
    absent
        .filter_map(|(field, field_schema)| {
            let (type_name, field) = (type_name.to_string(), field.clone());
            if type_schema.is_key(&field) {
                Some(ValidationError::MissingKeyField { type_name, field })
            } else if field_schema.required {
                Some(ValidationError::MissingField { type_name, field })
            } else {
                None
            }
        })
        .collect()
}

/// the fields `held` has that the type does not declare.
fn extra_fields<V>(
    type_name: &TypeName,
    type_schema: &TypeSchema,
    held: &BTreeMap<String, V>,
) -> Vec<ValidationError> {
    held.keys()
        .filter(|field| !type_schema.fields.contains_key(*field))
        .map(|field| ValidationError::ExtraField {
            type_name: type_name.to_string(),
            field: field.clone(),
        })
        .collect()
}

/// read one object's fields as its type types them, reporting what does not
/// fit. what the type does not declare is left out.
fn read_fields(
    type_name: &TypeName,
    type_schema: &TypeSchema,
    raw: &JsonMap,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) -> Fields {
    errors.extend(missing_fields(type_name, type_schema, raw));
    errors.extend(extra_fields(type_name, type_schema, raw));
    let mut fields = Fields::new();
    for (field, value) in raw.iter() {
        let Some(field_schema) = type_schema.fields.get(field) else {
            continue;
        };
        let label = format!("{type_name}.{field}");
        let read = read_field_value(&label, field_schema, value, patterns, errors);
        fields.insert(field.clone(), read);
    }
    fields
}

/// read `value` as its field's schema types it. where it does not fit, `errors`
/// says so of the field `label` names.
fn read_field_value(
    label: &str,
    field_schema: &FieldSchema,
    value: &Value,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) -> Read {
    if value.is_null() {
        if !field_schema.nullable {
            errors.push(null_value(label, &field_schema.r#type));
        }
        return Read::Null;
    }

    let read = tree::read_value_reporting(
        &field_schema.r#type,
        value,
        &tree::read_ref,
        &mut |misfit| {
            errors.push(match misfit {
                Misfit::Value { field_type, raw } => invalid_value(label, field_type, raw),
                Misfit::Expression(reason) => ValidationError::InvalidUidExpression {
                    field: label.to_string(),
                    reason,
                },
            })
        },
    );
    validate_string_constraints(label, field_schema, value, patterns, errors);
    read
}

/// a value its type does not hold as written, as the error it is: a string
/// names itself where its type checks text, anything else its json type.
fn invalid_value(field: &str, field_type: &FieldType, raw: &Value) -> ValidationError {
    let (expected, actual) = match (field_type, raw) {
        (FieldType::Enum { values }, Value::String(raw)) => {
            (format!("enum({})", values.join("|")), raw.clone())
        }
        (FieldType::ListRef { .. }, raw) => ("list_ref".to_string(), value_type_label(raw)),
        (field_type, raw) => (
            field_type_label(field_type),
            mismatch_actual(raw, field_type),
        ),
    };
    ValidationError::InvalidValue {
        field: field.to_string(),
        expected,
        actual,
    }
}

fn parse_uid(value: &Value) -> Option<Uid> {
    let raw = value.as_str()?;
    Uid::parse_str(raw).ok()
}

fn validate_string_constraints(
    label: &str,
    field_schema: &FieldSchema,
    value: &Value,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) {
    if field_schema.format.is_none() && field_schema.pattern.is_none() {
        return;
    }
    match value.as_str() {
        Some(text) => check_text_constraints(label, field_schema, text, patterns, errors),
        None => errors.push(ValidationError::InvalidValue {
            field: label.to_string(),
            expected: "string".to_string(),
            actual: value_type_label(value),
        }),
    }
}

/// hold `text` to its field's `format` and `pattern`.
fn check_text_constraints(
    label: &str,
    field_schema: &FieldSchema,
    text: &str,
    patterns: &BTreeMap<String, Regex>,
    errors: &mut Vec<ValidationError>,
) {
    let mut refuse = |expected: String| {
        errors.push(ValidationError::InvalidValue {
            field: label.to_string(),
            expected,
            actual: text.to_string(),
        });
    };
    if let Some(format) = &field_schema.format {
        if !matches_format(format, text) {
            refuse(format_label(format));
        }
    }
    if let Some(pattern) = &field_schema.pattern {
        // malformed patterns are absent from the cache (already reported); skip.
        if patterns
            .get(pattern)
            .is_some_and(|regex| !regex.is_match(text))
        {
            refuse(format!("pattern({pattern})"));
        }
    }
}

fn slug_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(format_regex(&FieldFormat::Slug)).unwrap())
}

fn mac_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(format_regex(&FieldFormat::Mac)).unwrap())
}

// rfc 3339 spells every numeric field as `DIGIT`, which is ascii 0-9. `\d` in the
// `regex` crate is unicode by default, so it would also match `٥` and every other
// `\p{Nd}`; the classes are written out like `slug_regex` and `mac_regex` already
// do. this is not only a spec point: every group but the fractional seconds is
// re-read by `parse::<u32>()`, which refuses a non-ascii digit, so the fraction
// was the one place a `\d` reached the verdict on its own.
fn date_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})$").unwrap())
}

fn time_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.[0-9]+)?$").unwrap())
}

fn datetime_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        // a lowercase zone is rejected like a leap second is: django takes any
        // separator character, but only an uppercase `Z` (measured, see the
        // module comment on `is_rfc3339_date`).
        Regex::new(
            r"^([0-9]{4}-[0-9]{2}-[0-9]{2})[Tt]([0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?)(?:Z|([+-][0-9]{2}:[0-9]{2}))?$",
        )
        .unwrap()
    })
}

/// rfc 3339 `full-date`, calendar included: a shape alone accepts `2026-02-30`.
///
/// rfc 3339 is the whole rule, and the ir stays vendor-neutral by fixing one
/// canonical shape rather than tracking any backend's parser. that makes the ir
/// deliberately **tighter** than the backends in places, which is the point: the
/// django adapter writes a fixture that `manage.py loaddata` parses, and django
/// 6.0 also takes `2026-8-1`, `22:00`, a space separator and `+0200`. none of
/// those are rfc 3339 and none are accepted here.
///
/// three values rfc 3339 itself permits are refused, and there the reason is the
/// backend rather than the spec: they pass `validate` and then fail at apply.
/// measured against django 6.0.8, `<Date|Time|DateTime>Field::to_python`, which
/// is the call `loaddata` makes:
///
/// | value | django |
/// | --- | --- |
/// | `0000-01-01` | refused |
/// | `23:59:60` | refused |
/// | `2026-08-01T22:00:00z` | refused (only the separator may be lowercase) |
///
/// `crates/alembic-cli/tests/django_e2e.rs` drives the accepted shapes through a
/// real `loaddata`, so the half of this that says "django takes it" is a test and
/// not a claim.
fn is_rfc3339_date(raw: &str) -> bool {
    let Some(caps) = date_regex().captures(raw) else {
        return false;
    };
    let (Ok(year), Ok(month), Ok(day)) = (
        caps[1].parse::<u32>(),
        caps[2].parse::<u32>(),
        caps[3].parse::<u32>(),
    ) else {
        return false;
    };
    // year 0 is rejected like a leap second is, and for the same reason: django's
    // date columns cannot hold it. `[0-9]{4}` already caps the top end at 9999,
    // which django takes.
    // a month outside 1..=12 has no days, so the day check rejects it too.
    year != 0 && (1..=days_in_month(year, month)).contains(&day)
}

/// rfc 3339 `partial-time`, with optional fractional seconds.
fn is_rfc3339_time(raw: &str) -> bool {
    let Some(caps) = time_regex().captures(raw) else {
        return false;
    };
    // a leap second (`:60`) is rejected: django's `TimeField` and `DateTimeField`
    // cannot hold one (see `is_rfc3339_date`).
    digits_within(&caps[1], 23) && digits_within(&caps[2], 59) && digits_within(&caps[3], 59)
}

/// rfc 3339 `date-time`, except that the offset is optional (see `text_check`).
fn is_rfc3339_datetime(raw: &str) -> bool {
    let Some(caps) = datetime_regex().captures(raw) else {
        return false;
    };
    is_rfc3339_date(&caps[1])
        && is_rfc3339_time(&caps[2])
        && caps
            .get(3)
            .is_none_or(|offset| is_rfc3339_offset(offset.as_str()))
}

/// the shape (`+HH:MM`) is fixed by the regex; only the ranges are left open.
fn is_rfc3339_offset(raw: &str) -> bool {
    let Some((hour, minute)) = raw[1..].split_once(':') else {
        return false;
    };
    digits_within(hour, 23) && digits_within(minute, 59)
}

fn digits_within(raw: &str, max: u32) -> bool {
    matches!(raw.parse::<u32>(), Ok(value) if value <= max)
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        // the full gregorian rule: 2100 is not a leap year, 2000 is.
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        _ => 0,
    }
}

fn matches_format(format: &FieldFormat, raw: &str) -> bool {
    match format_check(format) {
        FormatCheck::Slug => slug_regex().is_match(raw),
        FormatCheck::IpAddress => raw.parse::<IpAddr>().is_ok(),
        FormatCheck::IpNet => raw.parse::<IpNet>().is_ok(),
        FormatCheck::Mac => mac_regex().is_match(raw),
        FormatCheck::Uuid => Uid::parse_str(raw).is_ok(),
    }
}

/// the check a format resolves to. `matches_format` dispatches on this rather
/// than on the format, so two formats sharing a variant are one predicate under
/// two names, and `TextCheck::is` compares checks without a second table to keep
/// in step.
#[derive(PartialEq, Eq)]
enum FormatCheck {
    Slug,
    IpAddress,
    IpNet,
    Mac,
    Uuid,
}

fn format_check(format: &FieldFormat) -> FormatCheck {
    match format {
        FieldFormat::Slug => FormatCheck::Slug,
        FieldFormat::IpAddress => FormatCheck::IpAddress,
        FieldFormat::Cidr | FieldFormat::Prefix => FormatCheck::IpNet,
        FieldFormat::Mac => FormatCheck::Mac,
        FieldFormat::Uuid => FormatCheck::Uuid,
    }
}

/// the regex a backend with no native type for `format` should install to
/// enforce it. the contract: every entry is the widest regex that still accepts
/// everything `matches_format` accepts. looser is safe (core rejected a bad
/// value long before the backend saw it); stricter is a bug, because the
/// backend would then reject a value alembic's own validator passed, and the
/// operator would only learn at apply time. a test below walks a corpus to hold
/// the two sides to that.
pub fn format_regex(format: &FieldFormat) -> &'static str {
    match format {
        FieldFormat::Slug => r"^[a-z0-9]+(?:[a-z0-9_-]*[a-z0-9])?$",
        // `IpAddr` parses ipv4-mapped ipv6 (`::ffff:192.168.0.1`), which mixes
        // colons and dots, so the ipv6 arm takes both.
        FieldFormat::IpAddress => r"^([0-9]{1,3}\.){3}[0-9]{1,3}$|^[0-9a-fA-F:.]+$",
        FieldFormat::Cidr | FieldFormat::Prefix => r"^[0-9a-fA-F:\./]+$",
        FieldFormat::Mac => r"^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$",
        // `Uuid::parse_str` takes the simple, braced and urn spellings as well
        // as the hyphenated one, so the canonical 8-4-4-4-12 form alone would
        // be stricter than the check.
        FieldFormat::Uuid => {
            r"^(?:urn:uuid:)?\{?[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}\}?$"
        }
    }
}

/// the format a field type carries in its own right, for the types `text_check`
/// validates through `matches_format`. `None` for the rest, `ip_address`
/// included: core checks that one as a plain string, so any regex would be
/// stricter than the check.
pub fn format_for_field_type(field_type: &FieldType) -> Option<FieldFormat> {
    match field_type {
        FieldType::Uuid => Some(FieldFormat::Uuid),
        FieldType::Cidr => Some(FieldFormat::Cidr),
        FieldType::Prefix => Some(FieldFormat::Prefix),
        FieldType::Mac => Some(FieldFormat::Mac),
        FieldType::Slug => Some(FieldFormat::Slug),
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Enum { .. }
        | FieldType::List { .. }
        | FieldType::Map { .. }
        | FieldType::Ref { .. }
        | FieldType::ListRef { .. } => None,
    }
}

fn format_label(format: &FieldFormat) -> String {
    match format {
        FieldFormat::Slug => "format(slug)".to_string(),
        FieldFormat::IpAddress => "format(ip_address)".to_string(),
        FieldFormat::Cidr => "format(cidr)".to_string(),
        FieldFormat::Prefix => "format(prefix)".to_string(),
        FieldFormat::Mac => "format(mac)".to_string(),
        FieldFormat::Uuid => "format(uuid)".to_string(),
    }
}

/// the textual shape a field type holds its value to. `text_check` answers
/// this rather than a bare predicate so `validate_schema_format_agreement` can read
/// what a type checks off that one table instead of keeping its own.
enum TextCheck {
    Format(FieldFormat),
    Rfc3339Date,
    Rfc3339Datetime,
    Rfc3339Time,
}

impl TextCheck {
    fn matches(&self, raw: &str) -> bool {
        match self {
            TextCheck::Format(format) => matches_format(format, raw),
            TextCheck::Rfc3339Date => is_rfc3339_date(raw),
            TextCheck::Rfc3339Datetime => is_rfc3339_datetime(raw),
            TextCheck::Rfc3339Time => is_rfc3339_time(raw),
        }
    }

    /// whether a declared format is this same check. no `FieldFormat` is the rfc
    /// 3339 check, so every format disagrees with one of those types.
    fn is(&self, format: &FieldFormat) -> bool {
        match self {
            TextCheck::Format(own) => format_check(own) == format_check(format),
            TextCheck::Rfc3339Date | TextCheck::Rfc3339Datetime | TextCheck::Rfc3339Time => false,
        }
    }

    fn label(&self) -> String {
        match self {
            TextCheck::Format(format) => format_label(format),
            TextCheck::Rfc3339Date | TextCheck::Rfc3339Datetime | TextCheck::Rfc3339Time => {
                "rfc 3339".to_string()
            }
        }
    }
}

/// the textual check a field type holds a string to, if it has one. the one
/// list the reader, `mismatch_actual` and the format agreement rule read.
fn text_check(field_type: &FieldType) -> Option<TextCheck> {
    match field_type {
        // format-typed fields with an unambiguous textual format must hold a
        // string that matches it, mirroring how the `format:` constraint validates.
        FieldType::Uuid => Some(TextCheck::Format(FieldFormat::Uuid)),
        FieldType::Cidr => Some(TextCheck::Format(FieldFormat::Cidr)),
        FieldType::Prefix => Some(TextCheck::Format(FieldFormat::Prefix)),
        FieldType::Mac => Some(TextCheck::Format(FieldFormat::Mac)),
        FieldType::Slug => Some(TextCheck::Format(FieldFormat::Slug)),
        // rfc 3339. the offset on `datetime` is optional: the ir is vendor-neutral and
        // django and netbox both take a naive one, so requiring it would reject what they accept.
        FieldType::Date => Some(TextCheck::Rfc3339Date),
        FieldType::Datetime => Some(TextCheck::Rfc3339Datetime),
        FieldType::Time => Some(TextCheck::Rfc3339Time),
        FieldType::String
        | FieldType::Text
        // `ip_address` stays a plain string check: the canonical IPAM examples
        // carry NetBox-style masked addresses (`10.0.0.10/24`) that the strict
        // `IpAddr` format rejects, so whether it should accept a mask is a
        // convention decision left to the maintainer rather than guessed here.
        | FieldType::IpAddress
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Json
        | FieldType::Enum { .. }
        | FieldType::List { .. }
        | FieldType::Map { .. }
        | FieldType::Ref { .. }
        | FieldType::ListRef { .. } => None,
    }
}

/// whether `text` is what `field_type` holds: its textual check passes, and an
/// enum names one of its values.
pub(crate) fn holds_text(field_type: &FieldType, text: &str) -> bool {
    match field_type {
        FieldType::Enum { values } => values.iter().any(|allowed| allowed == text),
        other => text_check(other).is_none_or(|check| check.matches(text)),
    }
}

fn field_type_label(field_type: &FieldType) -> String {
    match field_type {
        FieldType::String => "string".to_string(),
        FieldType::Text => "text".to_string(),
        FieldType::Int => "int".to_string(),
        FieldType::Float => "float".to_string(),
        FieldType::Bool => "bool".to_string(),
        FieldType::Uuid => "uuid".to_string(),
        FieldType::Date => "date".to_string(),
        FieldType::Datetime => "datetime".to_string(),
        FieldType::Time => "time".to_string(),
        FieldType::Json => "json".to_string(),
        FieldType::IpAddress => "ip_address".to_string(),
        FieldType::Cidr => "cidr".to_string(),
        FieldType::Prefix => "prefix".to_string(),
        FieldType::Mac => "mac".to_string(),
        FieldType::Slug => "slug".to_string(),
        FieldType::Enum { .. } => "enum".to_string(),
        FieldType::List { .. } => "list".to_string(),
        FieldType::Map { .. } => "map".to_string(),
        FieldType::Ref { target } => format!("ref({target})"),
        FieldType::ListRef { target } => format!("list_ref({target})"),
    }
}

fn value_type_label(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(_) => "bool".to_string(),
        Value::Number(_) => "number".to_string(),
        Value::String(_) => "string".to_string(),
        Value::Array(_) => "array".to_string(),
        Value::Object(_) => "object".to_string(),
    }
}

/// which half of a failed check to name: a string failing a textual check failed
/// the format, so it echoes the value; anything else names its json type.
fn mismatch_actual(value: &Value, field_type: &FieldType) -> String {
    match (value.as_str(), text_check(field_type)) {
        (Some(raw), Some(_)) => raw.to_string(),
        (Some(_), None) | (None, _) => value_type_label(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authored::Object;
    use serde_json::json;
    use std::collections::BTreeMap;
    use uuid::Uuid;

    fn uid(value: u128) -> Uid {
        Uuid::from_u128(value)
    }

    /// a type keyed on `key`'s fields, with `fields` beside them.
    fn keyed(
        key: BTreeMap<String, FieldSchema>,
        mut fields: BTreeMap<String, FieldSchema>,
    ) -> TypeSchema {
        let names = key.keys().cloned().collect();
        fields.extend(key);
        TypeSchema { key: names, fields }
    }

    /// a type keyed on an `id` string, for a test about its other `fields`.
    fn fields_only(fields: BTreeMap<String, FieldSchema>) -> TypeSchema {
        keyed(
            BTreeMap::from([("id".to_string(), schema_field(FieldType::String))]),
            fields,
        )
    }

    /// an object of `type_name` holding `fields`, a json map.
    fn object(uid: Uid, type_name: &str, fields: serde_json::Value) -> Object {
        Object::new(
            uid,
            TypeName::new(type_name),
            serde_json::from_value(fields).unwrap(),
        )
    }

    fn at(object: Object, line: usize) -> Object {
        Object {
            source: Some(SourceLocation::file_line("inventory.yaml", line)),
            ..object
        }
    }

    fn located(inventory: &Inventory) -> Vec<LocatedError> {
        join(inventory, &BTreeMap::new())
            .err()
            .map_or_else(Vec::new, |report| report.errors)
    }

    fn validate(inventory: &Inventory) -> Vec<ValidationError> {
        located(inventory).into_iter().map(|e| e.error).collect()
    }

    fn slug_key_schema() -> TypeSchema {
        keyed(
            BTreeMap::from([("slug".to_string(), typed_field(FieldType::Slug))]),
            BTreeMap::new(),
        )
    }

    /// validate `objects` against a schema of the one type `site`.
    fn validate_sites(site: TypeSchema, objects: Vec<Object>) -> Vec<ValidationError> {
        validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("site".to_string(), site)]),
            },
            objects,
        })
    }

    #[test]
    fn detects_duplicate_keys() {
        let report = validate_sites(
            slug_key_schema(),
            vec![
                object(uid(1), "site", json!({"slug": "fra1"})),
                object(uid(2), "site", json!({"slug": "fra1"})),
            ],
        );
        assert_eq!(
            report,
            vec![ValidationError::DuplicateKey(
                r#"site::{"slug":"fra1"}"#.to_string()
            )]
        );
    }

    #[test]
    fn a_duplicate_key_is_one_value_however_it_is_written() {
        let weight = keyed(
            BTreeMap::from([("weight".to_string(), typed_field(FieldType::Float))]),
            BTreeMap::new(),
        );
        let report = validate_sites(
            weight,
            vec![
                object(uid(1), "site", json!({"weight": 3})),
                object(uid(2), "site", json!({"weight": 3.0})),
            ],
        );
        assert_eq!(
            report,
            vec![ValidationError::DuplicateKey(
                r#"site::{"weight":3.0}"#.to_string()
            )]
        );
    }

    #[test]
    fn detects_missing_kind() {
        let objects = vec![Object {
            uid: uid(31),
            type_name: TypeName::new(""),
            fields: serde_json::from_value(json!({"slug": "fra1"})).unwrap(),
            source: None,
        }];
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::new(),
            },
            objects,
        });
        assert!(report
            .iter()
            .any(|err| matches!(err, ValidationError::MissingType)));
    }

    #[test]
    fn detects_unknown_type() {
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::new(),
            },
            objects: vec![object(uid(40), "device", json!({"slug": "leaf01"}))],
        });
        assert_eq!(
            report,
            vec![ValidationError::UnknownType("device".to_string())]
        );
    }

    #[test]
    fn detects_duplicate_uid() {
        // same uid, distinct keys -> DuplicateUid fires but DuplicateKey does not
        let report = validate_sites(
            slug_key_schema(),
            vec![
                object(uid(1), "site", json!({"slug": "fra1"})),
                object(uid(1), "site", json!({"slug": "ber1"})),
            ],
        );
        assert_eq!(report, vec![ValidationError::DuplicateUid(uid(1))]);
    }

    #[test]
    fn detects_missing_key_field() {
        let report = validate_sites(slug_key_schema(), vec![object(uid(50), "site", json!({}))]);
        assert_eq!(
            report,
            vec![ValidationError::MissingKeyField {
                type_name: "site".to_string(),
                field: "slug".to_string(),
            }]
        );
    }

    #[test]
    fn a_key_field_is_required_whatever_its_schema_says() {
        let site = keyed(
            BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
            BTreeMap::new(),
        );
        assert!(!site.fields["slug"].required);
        let report = validate_sites(site, vec![object(uid(50), "site", json!({}))]);
        assert_eq!(
            report,
            vec![ValidationError::MissingKeyField {
                type_name: "site".to_string(),
                field: "slug".to_string(),
            }]
        );
    }

    #[test]
    fn detects_missing_field() {
        let site = keyed(
            slug_key_schema().fields,
            BTreeMap::from([("name".to_string(), typed_field(FieldType::String))]),
        );
        let report = validate_sites(site, vec![object(uid(52), "site", json!({"slug": "fra1"}))]);
        assert_eq!(
            report,
            vec![ValidationError::MissingField {
                type_name: "site".to_string(),
                field: "name".to_string(),
            }]
        );
    }

    #[test]
    fn detects_extra_field() {
        let report = validate_sites(
            slug_key_schema(),
            vec![object(
                uid(53),
                "site",
                json!({"slug": "fra1", "color": "blue"}),
            )],
        );
        assert_eq!(
            report,
            vec![ValidationError::ExtraField {
                type_name: "site".to_string(),
                field: "color".to_string(),
            }]
        );
    }

    #[test]
    fn detects_a_type_without_a_key() {
        let site = TypeSchema {
            key: vec![],
            fields: BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
        };
        let report = validate_schema(BTreeMap::from([("site".to_string(), site)]));
        assert_eq!(
            report,
            vec![ValidationError::EmptyKey {
                type_name: "site".to_string(),
            }]
        );
    }

    #[test]
    fn detects_a_key_field_no_field_declares() {
        let site = TypeSchema {
            key: vec!["slug".to_string()],
            fields: BTreeMap::from([("name".to_string(), schema_field(FieldType::String))]),
        };
        let report = validate_schema(BTreeMap::from([("site".to_string(), site)]));
        assert_eq!(
            report,
            vec![ValidationError::UnknownKeyField {
                type_name: "site".to_string(),
                field: "slug".to_string(),
            }]
        );
    }

    #[test]
    fn detects_a_key_field_named_twice() {
        let site = TypeSchema {
            key: vec!["slug".to_string(), "slug".to_string()],
            fields: BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
        };
        let report = validate_schema(BTreeMap::from([("site".to_string(), site)]));
        assert_eq!(
            report,
            vec![ValidationError::DuplicateKeyField {
                type_name: "site".to_string(),
                field: "slug".to_string(),
            }]
        );
    }

    #[test]
    fn detects_missing_references_with_schema() {
        let device = keyed(
            slug_key_schema().fields,
            BTreeMap::from([(
                "owner".to_string(),
                schema_field(FieldType::Ref {
                    target: "person".to_string(),
                }),
            )]),
        );
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("device".to_string(), device)]),
            },
            objects: vec![object(
                uid(41),
                "device",
                json!({"slug": "leaf01", "owner": uid(99).to_string()}),
            )],
        });
        assert!(report
            .iter()
            .any(|err| matches!(err, ValidationError::MissingReference { .. })));
    }

    /// build a non-required field of the given type, for schema-shape tests.
    fn schema_field(r#type: FieldType) -> FieldSchema {
        FieldSchema {
            r#type,
            required: false,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        }
    }

    fn nullable_field(r#type: FieldType) -> FieldSchema {
        FieldSchema {
            nullable: true,
            ..schema_field(r#type)
        }
    }

    /// run schema-only validation (no objects) and return the report.
    fn validate_schema(types: BTreeMap<String, TypeSchema>) -> Vec<ValidationError> {
        validate(&Inventory {
            scope: None,
            schema: Schema { types },
            objects: vec![],
        })
    }

    /// a `dcim.site` keyed on a `slug` field, with the given scope, no objects.
    fn validate_scoped(scope: authored::Scope) -> Vec<ValidationError> {
        let site = keyed(
            BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
            BTreeMap::new(),
        );
        validate(&Inventory {
            schema: Schema {
                types: BTreeMap::from([("dcim.site".to_string(), site)]),
            },
            scope: Some(scope),
            objects: vec![],
        })
    }

    fn scope_of(type_name: &str, entry: &[(&str, serde_json::Value)]) -> authored::Scope {
        authored::Scope(BTreeMap::from([(
            type_name.to_string(),
            entry
                .iter()
                .map(|(field, value)| {
                    (field.to_string(), authored::ScopeValues::One(value.clone()))
                })
                .collect(),
        )]))
    }

    #[test]
    fn accepts_a_scope_on_a_declared_key_field() {
        let report = validate_scoped(scope_of(
            "dcim.site",
            &[("slug", serde_json::json!("fra1"))],
        ));
        assert!(report.is_empty(), "{:?}", report);
    }

    #[test]
    fn accepts_an_empty_scope_entry() {
        // an empty entry asserts completeness over the whole type.
        let report = validate_scoped(scope_of("dcim.site", &[]));
        assert!(report.is_empty(), "{:?}", report);
    }

    #[test]
    fn rejects_a_scope_on_an_undeclared_type() {
        let report = validate_scoped(scope_of("dcim.device", &[]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ScopeUnknownType { type_name } if type_name == "dcim.device"
        )));
    }

    #[test]
    fn rejects_a_scope_on_a_non_key_field() {
        let report = validate_scoped(scope_of(
            "dcim.site",
            &[("name", serde_json::json!("FRA1"))],
        ));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ScopeNonKeyField { type_name, field }
                if type_name == "dcim.site" && field == "name"
        )));
    }

    #[test]
    fn rejects_a_scope_value_the_key_field_could_not_hold() {
        let report = validate_scoped(scope_of(
            "dcim.site",
            &[("slug", serde_json::json!("FRA 1"))],
        ));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ScopeInvalidValue { type_name, field, .. }
                if type_name == "dcim.site" && field == "slug"
        )));
    }

    #[test]
    fn rejects_a_composite_scope_value() {
        // a `json` key can hold an array, but an array at the constraint
        // position is always a list of allowed values — so a composite value
        // inside one is rejected rather than silently matching the scalars it
        // contains and widening delete authority.
        let window = keyed(
            BTreeMap::from([("identity".to_string(), schema_field(FieldType::Json))]),
            BTreeMap::new(),
        );
        let schema = Schema {
            types: BTreeMap::from([("ops.window".to_string(), window)]),
        };
        let scope: authored::Scope =
            serde_json::from_value(serde_json::json!({ "ops.window": { "identity": [[1, 2]] } }))
                .unwrap();
        let report = validate(&Inventory {
            schema: schema.clone(),
            scope: Some(scope),
            objects: vec![],
        });
        assert!(
            report.iter().any(|e| matches!(
                e,
                ValidationError::ScopeInvalidValue { field, expected, .. }
                    if field == "identity" && expected == "a scalar value"
            )),
            "{:?}",
            report
        );
        // an object-valued constraint is the same ambiguity through `One`.
        let scope: authored::Scope =
            serde_json::from_value(serde_json::json!({ "ops.window": { "identity": {"a": 1} } }))
                .unwrap();
        let report = validate(&Inventory {
            schema: schema.clone(),
            scope: Some(scope),
            objects: vec![],
        });
        assert!(report
            .iter()
            .any(|e| matches!(e, ValidationError::ScopeInvalidValue { .. })));
        // scalar json values stay legal.
        let scope: authored::Scope =
            serde_json::from_value(serde_json::json!({ "ops.window": { "identity": [1, 2] } }))
                .unwrap();
        let report = validate(&Inventory {
            schema,
            scope: Some(scope),
            objects: vec![],
        });
        assert!(report.is_empty(), "{:?}", report);
    }

    #[test]
    fn a_ref_scope_value_needs_only_uid_shape() {
        // the target may be an object the inventory does not manage, so the uid
        // is not required to resolve; a non-uid still fails.
        let device = keyed(
            BTreeMap::from([(
                "site".to_string(),
                schema_field(FieldType::Ref {
                    target: "dcim.site".to_string(),
                }),
            )]),
            BTreeMap::new(),
        );
        let site = keyed(
            BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
            BTreeMap::new(),
        );
        let schema = Schema {
            types: BTreeMap::from([
                ("dcim.device".to_string(), device),
                ("dcim.site".to_string(), site),
            ]),
        };
        let ok = validate(&Inventory {
            schema: schema.clone(),
            scope: Some(scope_of(
                "dcim.device",
                &[("site", serde_json::json!(uid(7).to_string()))],
            )),
            objects: vec![],
        });
        assert!(ok.is_empty(), "{:?}", ok);
        let bad = validate(&Inventory {
            schema,
            scope: Some(scope_of(
                "dcim.device",
                &[("site", serde_json::json!("not-a-uid"))],
            )),
            objects: vec![],
        });
        assert!(bad.iter().any(|e| matches!(
            e,
            ValidationError::ScopeInvalidValue { field, .. } if field == "site"
        )));
    }

    #[test]
    fn detects_unknown_ref_target_in_attr_field() {
        let device = fields_only(BTreeMap::from([(
            "owner".to_string(),
            schema_field(FieldType::Ref {
                target: "person".to_string(),
            }),
        )]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::UnknownRefTarget { type_name, field, target }
                if type_name == "device" && field == "owner" && target == "person"
        )));
    }

    #[test]
    fn detects_unknown_ref_target_in_key_field() {
        let device = keyed(
            BTreeMap::from([(
                "site".to_string(),
                schema_field(FieldType::Ref {
                    target: "place".to_string(),
                }),
            )]),
            BTreeMap::new(),
        );
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::UnknownRefTarget { field, target, .. }
                if field == "site" && target == "place"
        )));
    }

    #[test]
    fn detects_unknown_ref_target_nested_in_list_and_map() {
        let group = fields_only(BTreeMap::from([
            (
                "members".to_string(),
                schema_field(FieldType::List {
                    item: Box::new(FieldType::Ref {
                        target: "ghost".to_string(),
                    }),
                }),
            ),
            (
                "roles".to_string(),
                schema_field(FieldType::Map {
                    value: Box::new(FieldType::ListRef {
                        target: "phantom".to_string(),
                    }),
                }),
            ),
        ]));
        let report = validate_schema(BTreeMap::from([("group".to_string(), group)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::UnknownRefTarget { target, .. } if target == "ghost"
        )));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::UnknownRefTarget { target, .. } if target == "phantom"
        )));
    }

    #[test]
    fn valid_ref_targets_pass_schema_validation() {
        let device = fields_only(BTreeMap::from([
            (
                "owner".to_string(),
                schema_field(FieldType::Ref {
                    target: "person".to_string(),
                }),
            ),
            (
                "watchers".to_string(),
                schema_field(FieldType::List {
                    item: Box::new(FieldType::ListRef {
                        target: "person".to_string(),
                    }),
                }),
            ),
        ]));
        let person = fields_only(BTreeMap::new());
        let report = validate_schema(BTreeMap::from([
            ("device".to_string(), device),
            ("person".to_string(), person),
        ]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::UnknownRefTarget { .. })));
    }

    #[test]
    fn detects_composite_key_field_type() {
        // schema-load rejects all three composite key types (see
        // validate_schema_keys)
        let group = keyed(
            BTreeMap::from([(
                "members".to_string(),
                schema_field(FieldType::List {
                    item: Box::new(FieldType::String),
                }),
            )]),
            BTreeMap::new(),
        );
        let dict = keyed(
            BTreeMap::from([(
                "labels".to_string(),
                schema_field(FieldType::Map {
                    value: Box::new(FieldType::String),
                }),
            )]),
            BTreeMap::new(),
        );
        let device = keyed(
            BTreeMap::from([(
                "peers".to_string(),
                schema_field(FieldType::ListRef {
                    target: "device".to_string(),
                }),
            )]),
            BTreeMap::new(),
        );
        let report = validate_schema(BTreeMap::from([
            ("group".to_string(), group),
            ("dict".to_string(), dict),
            ("device".to_string(), device),
        ]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::NonScalarKeyField { type_name, field, field_type }
                if type_name == "group" && field == "members" && field_type == "list"
        )));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::NonScalarKeyField { type_name, field, field_type }
                if type_name == "dict" && field == "labels" && field_type == "map"
        )));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::NonScalarKeyField { type_name, field, field_type }
                if type_name == "device"
                    && field == "peers"
                    && field_type == "list_ref(device)"
        )));
    }

    #[test]
    fn accepts_scalar_key_field_types() {
        // every scalar-producing built-in stays legal as a key field type.
        let widget = keyed(
            BTreeMap::from([
                ("s".to_string(), schema_field(FieldType::String)),
                ("i".to_string(), schema_field(FieldType::Int)),
                ("g".to_string(), schema_field(FieldType::Slug)),
                ("u".to_string(), schema_field(FieldType::Uuid)),
                (
                    "e".to_string(),
                    schema_field(FieldType::Enum {
                        values: vec!["a".to_string()],
                    }),
                ),
            ]),
            BTreeMap::new(),
        );
        let report = validate_schema(BTreeMap::from([("widget".to_string(), widget)]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::NonScalarKeyField { .. })));
    }

    #[test]
    fn scalar_key_field_with_composite_value_is_rejected() {
        // the type-level check is not the only guard: a scalar-typed key whose
        // object supplies a composite value is already rejected by per-object
        // value-type validation, so a composite key value never reaches uid
        // derivation either. the schema is scalar-keyed, so no type-level error
        // fires here -- only the per-object value error.
        let device = keyed(
            BTreeMap::from([("name".to_string(), schema_field(FieldType::String))]),
            BTreeMap::new(),
        );
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("device".to_string(), device)]),
            },
            objects: vec![object(uid(1), "device", json!({"name": ["a", "b"]}))],
        });
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::InvalidValue { field, expected, actual }
                if field == "device.name" && expected == "string" && actual == "array"
        )));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::NonScalarKeyField { .. })));
    }

    #[test]
    fn detects_nullable_key_field() {
        // schema-load rejects a nullable key field (see validate_schema_keys)
        let device = keyed(
            BTreeMap::from([("slug".to_string(), nullable_field(FieldType::String))]),
            BTreeMap::new(),
        );
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::NullableKeyField { type_name, field }
                if type_name == "device" && field == "slug"
        )));
    }

    #[test]
    fn accepts_nullable_non_key_field() {
        // `nullable: true` stays legal on a regular (non-key) field: only a key
        // component must render to a scalar identity, so a nullable attr is fine.
        let device = keyed(
            BTreeMap::from([("name".to_string(), schema_field(FieldType::String))]),
            BTreeMap::from([("label".to_string(), nullable_field(FieldType::String))]),
        );
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::NullableKeyField { .. })));
    }

    #[test]
    fn detects_invalid_pattern_in_attr_field() {
        let device = fields_only(BTreeMap::from([(
            "name".to_string(),
            pattern_field("[unclosed"),
        )]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        let count = report
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    ValidationError::InvalidSchemaPattern { type_name, field, .. }
                        if type_name == "device" && field == "name"
                )
            })
            .count();
        assert_eq!(count, 1);
    }

    #[test]
    fn detects_invalid_pattern_in_key_field() {
        let device = keyed(
            BTreeMap::from([("slug".to_string(), pattern_field("(unbalanced"))]),
            BTreeMap::new(),
        );
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::InvalidSchemaPattern { type_name, field, .. }
                if type_name == "device" && field == "slug"
        )));
    }

    #[test]
    fn accumulates_invalid_patterns_across_fields_and_types() {
        let device = keyed(
            BTreeMap::from([("slug".to_string(), pattern_field("(bad"))]),
            BTreeMap::from([("name".to_string(), pattern_field("[bad"))]),
        );
        let site = fields_only(BTreeMap::from([(
            "code".to_string(),
            pattern_field("*bad"),
        )]));
        let report = validate_schema(BTreeMap::from([
            ("device".to_string(), device),
            ("site".to_string(), site),
        ]));
        let count = report
            .iter()
            .filter(|e| matches!(e, ValidationError::InvalidSchemaPattern { .. }))
            .count();
        assert_eq!(count, 3);
    }

    #[test]
    fn valid_and_absent_patterns_pass_schema_validation() {
        let device = keyed(
            BTreeMap::from([("slug".to_string(), pattern_field("^[a-z0-9-]+$"))]),
            BTreeMap::from([
                ("name".to_string(), pattern_field("^[A-Za-z ]+$")),
                ("count".to_string(), schema_field(FieldType::Int)),
            ]),
        );
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::InvalidSchemaPattern { .. })));
    }

    #[test]
    fn detects_format_on_int_field() {
        let mut count = schema_field(FieldType::Int);
        count.format = Some(FieldFormat::Slug);
        let device = fields_only(BTreeMap::from([("count".to_string(), count)]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ConstraintOnNonStringField { type_name, field, constraint, field_type }
                if type_name == "device"
                    && field == "count"
                    && constraint == "format"
                    && field_type == "int"
        )));
    }

    #[test]
    fn detects_pattern_on_list_field() {
        let mut tags = schema_field(FieldType::List {
            item: Box::new(FieldType::String),
        });
        tags.pattern = Some("^x$".to_string());
        let device = fields_only(BTreeMap::from([("tags".to_string(), tags)]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ConstraintOnNonStringField { type_name, field, constraint, field_type }
                if type_name == "device"
                    && field == "tags"
                    && constraint == "pattern"
                    && field_type == "list"
        )));
    }

    #[test]
    fn format_and_pattern_on_non_string_field_yield_two_errors() {
        let mut flag = schema_field(FieldType::Bool);
        flag.format = Some(FieldFormat::Slug);
        flag.pattern = Some("^x$".to_string());
        let device = fields_only(BTreeMap::from([("flag".to_string(), flag)]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        let count = report
            .iter()
            .filter(|e| matches!(e, ValidationError::ConstraintOnNonStringField { .. }))
            .count();
        assert_eq!(count, 2);
    }

    #[test]
    fn string_valued_fields_accept_format_and_pattern() {
        // string, slug, enum, and ref can all hold a string, so a format/pattern
        // on them is not a malformed schema.
        let mut name = schema_field(FieldType::String);
        name.pattern = Some("^[a-z]+$".to_string());
        let mut handle = schema_field(FieldType::Slug);
        handle.format = Some(FieldFormat::Slug);
        let mut role = schema_field(FieldType::Enum {
            values: vec!["leaf".to_string()],
        });
        role.pattern = Some("^[a-z]+$".to_string());
        let mut owner = schema_field(FieldType::Ref {
            target: "person".to_string(),
        });
        owner.format = Some(FieldFormat::Uuid);
        let device = fields_only(BTreeMap::from([
            ("name".to_string(), name),
            ("handle".to_string(), handle),
            ("role".to_string(), role),
            ("owner".to_string(), owner),
        ]));
        let person = fields_only(BTreeMap::new());
        let report = validate_schema(BTreeMap::from([
            ("device".to_string(), device),
            ("person".to_string(), person),
        ]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::ConstraintOnNonStringField { .. })));
    }

    /// build a one-type schema whose single attr field carries `format`.
    fn formatted_field_schema(
        field_type: FieldType,
        format: FieldFormat,
    ) -> BTreeMap<String, TypeSchema> {
        let mut value = schema_field(field_type);
        value.format = Some(format);
        BTreeMap::from([(
            "device".to_string(),
            fields_only(BTreeMap::from([("value".to_string(), value)])),
        )])
    }

    fn conflicting_formats(report: &[ValidationError]) -> Vec<&ValidationError> {
        report
            .iter()
            .filter(|e| matches!(e, ValidationError::ConflictingFormat { .. }))
            .collect()
    }

    #[test]
    fn detects_format_disagreeing_with_its_field_type() {
        let report = validate_schema(formatted_field_schema(FieldType::Mac, FieldFormat::Uuid));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::ConflictingFormat {
                type_name,
                field,
                field_type,
                format,
                type_check,
            } if type_name == "device"
                && field == "value"
                && field_type == "mac"
                && format == "format(uuid)"
                && type_check == "format(mac)"
        )));
    }

    #[test]
    fn detects_format_disagreeing_with_its_field_type_in_a_key_field() {
        for (name, field_type) in [("slug", FieldType::Slug), ("day", FieldType::Date)] {
            let mut field = schema_field(field_type);
            field.format = Some(FieldFormat::Uuid);
            let device = keyed(BTreeMap::from([(name.to_string(), field)]), BTreeMap::new());
            let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
            assert!(
                report.iter().any(|e| matches!(
                    e,
                    ValidationError::ConflictingFormat { type_name, field, .. }
                        if type_name == "device" && field == name
                )),
                "{name}: {:?}",
                report
            );
        }
    }

    #[test]
    fn a_satisfiable_disagreement_is_still_refused() {
        // the rule is the disagreement, not unsatisfiability: `aa-bb-cc-dd-ee-ff`
        // is both a mac and a slug, so the field holds values and alembic simply
        // means something the backend it provisioned does not.
        assert!(matches_format(&FieldFormat::Mac, "aa-bb-cc-dd-ee-ff"));
        assert!(matches_format(&FieldFormat::Slug, "aa-bb-cc-dd-ee-ff"));
        let report = validate_schema(formatted_field_schema(FieldType::Mac, FieldFormat::Slug));
        assert_eq!(conflicting_formats(&report).len(), 1, "{:?}", report);
    }

    #[test]
    fn a_format_agreeing_with_its_field_type_is_accepted() {
        let device_ref = || FieldType::Ref {
            target: "device".to_string(),
        };
        for (field_type, format) in [
            // a format restating its field type
            (FieldType::Uuid, FieldFormat::Uuid),
            (FieldType::Cidr, FieldFormat::Cidr),
            (FieldType::Prefix, FieldFormat::Prefix),
            (FieldType::Mac, FieldFormat::Mac),
            (FieldType::Slug, FieldFormat::Slug),
            // cidr and prefix do not conflict with each other
            (FieldType::Cidr, FieldFormat::Prefix),
            (FieldType::Prefix, FieldFormat::Cidr),
            // a type carrying no format of its own
            (FieldType::String, FieldFormat::Uuid),
            (FieldType::Text, FieldFormat::Uuid),
            (FieldType::IpAddress, FieldFormat::Uuid),
            (FieldType::Json, FieldFormat::Uuid),
            (device_ref(), FieldFormat::Uuid),
        ] {
            let report =
                validate_schema(formatted_field_schema(field_type.clone(), format.clone()));
            assert!(
                conflicting_formats(&report).is_empty(),
                "{field_type:?} conflicts with {format:?}: {:?}",
                report
            );
        }
    }

    #[test]
    fn a_pattern_on_a_format_typed_field_is_untouched() {
        // a pattern narrows the type rather than contradicting it, and core
        // stacking the two is the settled behaviour.
        let mut value = schema_field(FieldType::Mac);
        value.pattern = Some("^00:".to_string());
        let device = fields_only(BTreeMap::from([("value".to_string(), value)]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.is_empty(), "{:?}", report);
    }

    #[test]
    fn detects_a_format_on_an_rfc_3339_typed_field() {
        for (field_type, label, format) in [
            (FieldType::Time, "time", FieldFormat::Uuid),
            (FieldType::Date, "date", FieldFormat::Slug),
            (FieldType::Datetime, "datetime", FieldFormat::Mac),
        ] {
            let report = validate_schema(formatted_field_schema(field_type, format.clone()));
            let conflicts = conflicting_formats(&report);
            assert_eq!(conflicts.len(), 1, "{label}: {:?}", report);
            assert!(
                matches!(
                    conflicts[0],
                    ValidationError::ConflictingFormat { type_name, field, field_type, format: declared, .. }
                        if type_name == "device"
                            && field == "value"
                            && field_type == label
                            && *declared == format_label(&format)
                ),
                "{label}: {:?}",
                conflicts[0]
            );
            // an rfc 3339 check has no `format(...)` spelling, so it is named for
            // what it is rather than forced into one.
            assert_eq!(
                conflicts[0].to_string(),
                format!(
                    "conflicting format on device.value: declared {}, but a {label} type already checks rfc 3339 (docs/ir.md)",
                    format_label(&format)
                )
            );
        }
    }

    #[test]
    fn every_format_disagrees_with_an_rfc_3339_type() {
        // none of the six formats is the rfc 3339 check, so unlike `cidr`/`prefix`
        // there is no agreeing pair to except.
        for field_type in [FieldType::Date, FieldType::Datetime, FieldType::Time] {
            for format in [
                FieldFormat::Slug,
                FieldFormat::IpAddress,
                FieldFormat::Cidr,
                FieldFormat::Prefix,
                FieldFormat::Mac,
                FieldFormat::Uuid,
            ] {
                let report =
                    validate_schema(formatted_field_schema(field_type.clone(), format.clone()));
                assert_eq!(
                    conflicting_formats(&report).len(),
                    1,
                    "{field_type:?} accepts {format:?}: {:?}",
                    report
                );
            }
        }
    }

    #[test]
    fn detects_empty_enum_in_attr_field() {
        let device = fields_only(BTreeMap::from([(
            "role".to_string(),
            schema_field(FieldType::Enum { values: vec![] }),
        )]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::EmptyEnum { type_name, field }
                if type_name == "device" && field == "role"
        )));
    }

    #[test]
    fn detects_empty_enum_nested_in_list_field() {
        let device = fields_only(BTreeMap::from([(
            "roles".to_string(),
            schema_field(FieldType::List {
                item: Box::new(FieldType::Enum { values: vec![] }),
            }),
        )]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::EmptyEnum { type_name, field }
                if type_name == "device" && field == "roles"
        )));
    }

    #[test]
    fn non_empty_enum_passes_schema_validation() {
        let device = fields_only(BTreeMap::from([
            (
                "role".to_string(),
                schema_field(FieldType::Enum {
                    values: vec!["leaf".to_string(), "spine".to_string()],
                }),
            ),
            (
                "roles".to_string(),
                schema_field(FieldType::List {
                    item: Box::new(FieldType::Enum {
                        values: vec!["a".to_string()],
                    }),
                }),
            ),
        ]));
        let report = validate_schema(BTreeMap::from([("device".to_string(), device)]));
        assert!(!report
            .iter()
            .any(|e| matches!(e, ValidationError::EmptyEnum { .. })));
    }

    #[test]
    fn detects_empty_enum_for_type_with_no_objects() {
        // see detects_invalid_pattern_for_type_with_no_objects; here for an
        // empty enum, on a key field.
        let ghost = keyed(
            BTreeMap::from([(
                "role".to_string(),
                schema_field(FieldType::Enum { values: vec![] }),
            )]),
            BTreeMap::new(),
        );
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("ghost".to_string(), ghost)]),
            },
            objects: vec![],
        });
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::EmptyEnum { type_name, field }
                if type_name == "ghost" && field == "role"
        )));
    }

    #[test]
    fn accumulates_errors_for_multiple_invalid_fields() {
        let field = |r#type| FieldSchema {
            r#type,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        let type_schema = keyed(
            BTreeMap::from([("slug".to_string(), field(FieldType::Slug))]),
            BTreeMap::from([
                ("count".to_string(), field(FieldType::Int)),
                ("enabled".to_string(), field(FieldType::Bool)),
            ]),
        );
        let objects = vec![object(
            uid(1),
            "device",
            json!({"slug": "leaf01", "count": "not-an-int", "enabled": "not-a-bool"}),
        )];
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("device".to_string(), type_schema)]),
            },
            objects,
        });
        let invalid = report
            .iter()
            .filter(|e| matches!(e, ValidationError::InvalidValue { .. }))
            .count();
        assert_eq!(invalid, 2);
    }

    #[test]
    fn an_error_of_an_object_is_located_at_that_object() {
        let device = keyed(
            BTreeMap::from([("name".to_string(), schema_field(FieldType::Slug))]),
            BTreeMap::from([(
                "owner".to_string(),
                schema_field(FieldType::Ref {
                    target: "device".to_string(),
                }),
            )]),
        );
        let inventory = Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([
                    ("device".to_string(), device),
                    ("site".to_string(), slug_key_schema()),
                ]),
            },
            objects: vec![
                at(object(uid(1), "site", json!({"slug": "fra1"})), 5),
                at(object(uid(2), "device", json!({"name": "leaf1"})), 9),
                at(
                    object(
                        uid(3),
                        "device",
                        json!({"name": "leaf2", "owner": uid(1).to_string()}),
                    ),
                    20,
                ),
                at(object(uid(4), "device", json!({"name": "Leaf 3"})), 30),
                at(object(uid(5), "rack", json!({"name": "r1"})), 40),
            ],
        };
        let lines: Vec<_> = located(&inventory)
            .into_iter()
            .map(|e| (e.source.and_then(|s| s.line), e.error.to_string()))
            .collect();
        assert_eq!(
            lines,
            [
                (
                    Some(20),
                    format!(
                        "reference type mismatch device.owner -> {} (expected device, got site)",
                        uid(1)
                    )
                ),
                (
                    Some(30),
                    "invalid value for device.name: expected slug, got Leaf 3".to_string()
                ),
                (Some(40), "unknown type: rack".to_string()),
            ]
        );
    }

    #[test]
    fn an_error_in_a_field_hides_no_other() {
        let site = keyed(
            BTreeMap::from([("slug".to_string(), schema_field(FieldType::Slug))]),
            BTreeMap::from([(
                "peers".to_string(),
                schema_field(FieldType::ListRef {
                    target: "site".to_string(),
                }),
            )]),
        );
        let peers = json!([uid(9).to_string(), "nope", 3]);
        let errors = validate_sites(
            site,
            vec![object(
                uid(1),
                "site",
                json!({"slug": "fra1", "peers": peers}),
            )],
        );
        let said: Vec<_> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            said,
            [
                "invalid value for site.peers: expected uuid, got nope".to_string(),
                "invalid value for site.peers: expected uuid, got number".to_string(),
                format!("missing reference site.peers -> {}", uid(9)),
            ]
        );
    }

    #[test]
    fn a_duplicate_key_is_located_at_the_object_that_repeats_it() {
        let inventory = Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("site".to_string(), slug_key_schema())]),
            },
            objects: vec![
                at(object(uid(1), "site", json!({"slug": "fra1"})), 3),
                at(object(uid(2), "site", json!({"slug": "fra1"})), 9),
            ],
        };
        let located = located(&inventory);
        assert_eq!(located.len(), 1);
        assert!(matches!(located[0].error, ValidationError::DuplicateKey(_)));
        assert_eq!(
            located[0].source,
            Some(SourceLocation::file_line("inventory.yaml", 9))
        );
    }

    #[test]
    fn a_schema_error_is_located_at_an_object_of_the_type() {
        let name_key = || BTreeMap::from([("name".to_string(), schema_field(FieldType::String))]);
        let name_field = name_key;
        let mut asset = schema_field(FieldType::Mac);
        asset.format = Some(FieldFormat::Uuid);
        type Matcher = fn(&ValidationError) -> bool;
        let cases: Vec<(TypeSchema, serde_json::Value, Matcher, usize)> = vec![
            (
                keyed(
                    name_key(),
                    BTreeMap::from([(
                        "role".to_string(),
                        schema_field(FieldType::Enum { values: vec![] }),
                    )]),
                ),
                json!({"name": "leaf1"}),
                |e| matches!(e, ValidationError::EmptyEnum { .. }),
                7,
            ),
            (
                keyed(name_key(), BTreeMap::from([("asset".to_string(), asset)])),
                json!({"name": "leaf1", "asset": "aa:bb:cc:dd:ee:ff"}),
                |e| matches!(e, ValidationError::ConflictingFormat { .. }),
                7,
            ),
            (
                keyed(
                    name_key(),
                    BTreeMap::from([(
                        "site".to_string(),
                        schema_field(FieldType::Ref {
                            target: "dcim.site".to_string(),
                        }),
                    )]),
                ),
                json!({"name": "leaf1"}),
                |e| matches!(e, ValidationError::UnknownRefTarget { .. }),
                12,
            ),
            (
                keyed(
                    BTreeMap::from([(
                        "members".to_string(),
                        schema_field(FieldType::List {
                            item: Box::new(FieldType::String),
                        }),
                    )]),
                    BTreeMap::new(),
                ),
                json!({"members": ["leaf1"]}),
                |e| matches!(e, ValidationError::NonScalarKeyField { .. }),
                5,
            ),
            (
                keyed(
                    BTreeMap::from([("slug".to_string(), nullable_field(FieldType::String))]),
                    BTreeMap::new(),
                ),
                json!({"slug": "leaf1"}),
                |e| matches!(e, ValidationError::NullableKeyField { .. }),
                7,
            ),
            (
                TypeSchema {
                    key: vec![],
                    fields: name_field(),
                },
                json!({"name": "leaf1"}),
                |e| matches!(e, ValidationError::EmptyKey { .. }),
                3,
            ),
            (
                TypeSchema {
                    key: vec!["slug".to_string()],
                    fields: name_field(),
                },
                json!({"name": "leaf1"}),
                |e| matches!(e, ValidationError::UnknownKeyField { .. }),
                4,
            ),
            (
                TypeSchema {
                    key: vec!["name".to_string(), "name".to_string()],
                    fields: name_field(),
                },
                json!({"name": "leaf1"}),
                |e| matches!(e, ValidationError::DuplicateKeyField { .. }),
                6,
            ),
        ];
        for (device, fields, matcher, line) in cases {
            let object = at(object(uid(1), "device", fields), line);
            let inventory = Inventory {
                scope: None,
                schema: Schema {
                    types: BTreeMap::from([("device".to_string(), device)]),
                },
                objects: vec![object],
            };
            let located = located(&inventory);
            let found = located
                .iter()
                .find(|l| matcher(&l.error))
                .unwrap_or_else(|| panic!("line {line}: no matching error in {located:?}"));
            assert_eq!(
                found.source,
                Some(SourceLocation::file_line("inventory.yaml", line)),
                "{:?}",
                found.error
            );
        }
    }

    #[test]
    fn test_field_value_validation() {
        let invalid = |expected: &str, actual: &str| ValidationError::InvalidValue {
            field: "test.field".to_string(),
            expected: expected.to_string(),
            actual: actual.to_string(),
        };
        let cases = vec![
            (
                FieldType::Enum {
                    values: vec!["a".to_string(), "b".to_string()],
                },
                json!("c"),
                vec![invalid("enum(a|b)", "c")],
            ),
            (
                FieldType::ListRef {
                    target: "target".to_string(),
                },
                json!([uid(1).to_string()]),
                vec![],
            ),
            (
                FieldType::Map {
                    value: Box::new(FieldType::Int),
                },
                json!({"a": 1, "b": "not-int"}),
                vec![invalid("int", "string")],
            ),
            (
                FieldType::List {
                    item: Box::new(FieldType::Ref {
                        target: "target".to_string(),
                    }),
                },
                json!([uid(1).to_string()]),
                vec![],
            ),
        ];
        for (field_type, value, expected) in cases {
            let mut report = Vec::new();
            read_field_value(
                "test.field",
                &typed_field(field_type.clone()),
                &value,
                &BTreeMap::new(),
                &mut report,
            );
            assert_eq!(report, expected, "{field_type:?}");
        }
    }

    #[test]
    fn validate_field_value_null_tristate() {
        let nullable = FieldSchema {
            r#type: FieldType::String,
            required: false,
            nullable: true,
            description: None,
            format: None,
            pattern: None,
        };
        assert!(check(&nullable, &json!(null)).is_empty());

        let non_nullable = FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        };
        assert!(check(&non_nullable, &json!(null)).iter().any(|e| matches!(
            e,
            ValidationError::InvalidValue { actual, .. } if actual == "null"
        )));
    }

    // ----- string constraint (format / pattern) tests -----

    /// build a string-typed field carrying a `format` constraint.
    fn fmt_field(format: FieldFormat) -> FieldSchema {
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: Some(format),
            pattern: None,
        }
    }

    /// build a string-typed field carrying a `pattern` constraint.
    fn pattern_field(pattern: &str) -> FieldSchema {
        FieldSchema {
            r#type: FieldType::String,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: Some(pattern.to_string()),
        }
    }

    /// build a field whose `FieldType` carries an implicit format and no
    /// separate `format:` constraint, so validation comes solely from the type.
    fn typed_field(field_type: FieldType) -> FieldSchema {
        FieldSchema {
            r#type: field_type,
            required: true,
            nullable: false,
            description: None,
            format: None,
            pattern: None,
        }
    }

    /// run `read_field_value` against a value and return the report.
    fn check(schema: &FieldSchema, value: &serde_json::Value) -> Vec<ValidationError> {
        let mut report = Vec::new();
        let mut pattern_cache = BTreeMap::new();
        if let Some(pattern) = &schema.pattern {
            match Regex::new(pattern) {
                Ok(regex) => {
                    pattern_cache.insert(pattern.clone(), regex);
                }
                Err(err) => report.push(ValidationError::InvalidSchemaPattern {
                    type_name: "test".to_string(),
                    field: "field".to_string(),
                    pattern: pattern.clone(),
                    error: err.to_string(),
                }),
            }
        }
        read_field_value("test.field", schema, value, &pattern_cache, &mut report);
        report
    }

    fn has_invalid_value(report: &[ValidationError]) -> bool {
        report
            .iter()
            .any(|e| matches!(e, ValidationError::InvalidValue { .. }))
    }

    /// the `expected`/`actual` pair of the first `InvalidValue` in the report.
    fn invalid_value_pair(report: &[ValidationError]) -> (String, String) {
        report
            .iter()
            .find_map(|e| match e {
                ValidationError::InvalidValue {
                    expected, actual, ..
                } => Some((expected.clone(), actual.clone())),
                _ => None,
            })
            .expect("expected an InvalidValue")
    }

    fn accepts(field_type: FieldType, value: &str) -> bool {
        check(&typed_field(field_type), &json!(value)).is_empty()
    }

    fn rejects(field_type: FieldType, value: &str) -> bool {
        has_invalid_value(&check(&typed_field(field_type), &json!(value)))
    }

    #[test]
    fn formats_and_format_types_accept_valid_and_reject_invalid() {
        let valid_uid = uid(1).to_string();
        let cases = [
            (fmt_field(FieldFormat::Slug), "leaf-01", true),
            // trailing hyphen is not allowed by the slug regex.
            (fmt_field(FieldFormat::Slug), "leaf01-", false),
            // uppercase is not allowed either.
            (fmt_field(FieldFormat::Slug), "Leaf01", false),
            (fmt_field(FieldFormat::IpAddress), "10.0.0.1", true),
            (fmt_field(FieldFormat::IpAddress), "not-an-ip", false),
            (fmt_field(FieldFormat::Cidr), "10.0.0.0/24", true),
            (fmt_field(FieldFormat::Prefix), "10.0.0.0/24", true),
            (fmt_field(FieldFormat::Cidr), "not-a-cidr", false),
            (fmt_field(FieldFormat::Mac), "aa:bb:cc:dd:ee:ff", true),
            // too short to be a full mac address.
            (fmt_field(FieldFormat::Mac), "aa:bb", false),
            (fmt_field(FieldFormat::Uuid), valid_uid.as_str(), true),
            (fmt_field(FieldFormat::Uuid), "not-a-uuid", false),
            (typed_field(FieldType::Uuid), valid_uid.as_str(), true),
            (typed_field(FieldType::Uuid), "not-a-uuid", false),
            // `ip_address` is a plain string check (see type_check)
            (typed_field(FieldType::IpAddress), "10.0.0.10/24", true),
            (typed_field(FieldType::IpAddress), "10.0.0.1", true),
            (typed_field(FieldType::Cidr), "10.0.0.0/24", true),
            (typed_field(FieldType::Prefix), "10.0.0.0/24", true),
            (typed_field(FieldType::Cidr), "not-a-cidr", false),
            (typed_field(FieldType::Prefix), "10.0.0.1", false),
            (typed_field(FieldType::Mac), "aa:bb:cc:dd:ee:ff", true),
            (typed_field(FieldType::Mac), "aa:bb", false),
            (typed_field(FieldType::Slug), "leaf-01", true),
            // uppercase is rejected by the slug regex.
            (typed_field(FieldType::Slug), "Leaf01", false),
        ];
        for (schema, value, accepted) in cases {
            let report = check(&schema, &json!(value));
            if accepted {
                assert!(report.is_empty(), "{schema:?} {value}: {:?}", report);
            } else {
                assert!(
                    has_invalid_value(&report),
                    "{schema:?} {value}: {:?}",
                    report
                );
            }
        }
    }

    // every value a `format_regex` entry has to keep accepting, mixed across
    // formats on purpose: a regex only has to be wide enough for the values its
    // own `matches_format` arm passes, so the corpus is shared and the
    // invariant filters it.
    const FORMAT_CORPUS: &[&str] = &[
        // slug
        "a",
        "9",
        "web-01",
        "web_01",
        "a-b_c-9",
        "0000",
        "Web-01",
        "-lead",
        "trail-",
        // ipv4 and ipv6, including the ipv4-mapped spelling that mixes both
        "10.0.0.10",
        "0.0.0.0",
        "255.255.255.255",
        "::1",
        "::",
        "2001:db8::1",
        "2001:0db8:0000:0000:0000:0000:0000:0001",
        "fe80::a00:27ff:fe4e:66a1",
        "::ffff:192.168.0.1",
        "::ffff:0:0",
        "10.0.0.10/24",
        // prefixes at both ends of the mask range
        "10.0.0.0/8",
        "0.0.0.0/0",
        "192.168.1.1/32",
        "2001:db8::/32",
        "::/0",
        "2001:db8::1/128",
        // mac, both separators and both cases
        "aa:bb:cc:dd:ee:ff",
        "AA:BB:CC:DD:EE:FF",
        "aa-bb-cc-dd-ee-ff",
        "00:00:00:00:00:00",
        "aA:bB:cC:dD:eE:fF",
        "aa:bb:cc:dd:ee",
        // every uuid spelling `Uuid::parse_str` takes
        "67e55044-10b1-426f-9247-bb680e5fe0c8",
        "67E55044-10B1-426F-9247-BB680E5FE0C8",
        "00000000-0000-0000-0000-000000000000",
        "67e5504410b1426f9247bb680e5fe0c8",
        "67E5504410B1426F9247BB680E5FE0C8",
        "{67e55044-10b1-426f-9247-bb680e5fe0c8}",
        "urn:uuid:67e55044-10b1-426f-9247-bb680e5fe0c8",
        // neither a format nor a regex should take these
        "",
        " ",
        "not-a-uuid",
        "hello world",
        "10.0.0.256",
    ];

    // the contract on `format_regex`: looser than `matches_format` is safe,
    // stricter installs a backend constraint that rejects what core accepts.
    #[test]
    fn format_regex_accepts_everything_matches_format_does() {
        for format in [
            FieldFormat::Slug,
            FieldFormat::IpAddress,
            FieldFormat::Cidr,
            FieldFormat::Prefix,
            FieldFormat::Mac,
            FieldFormat::Uuid,
        ] {
            let re = Regex::new(format_regex(&format)).unwrap();
            for value in FORMAT_CORPUS {
                if matches_format(&format, value) {
                    assert!(
                        re.is_match(value),
                        "{format:?} accepts {value:?} but its regex rejects it"
                    );
                }
            }
        }
    }

    // the other side of `format_check`: two formats sharing a variant are one
    // predicate by construction, so what needs holding is that two formats given
    // *different* variants really do differ. otherwise a duplicated arm would
    // have `validate_schema_format_agreement` report a conflict between two
    // spellings of the same check.

    // the type-implied table may only name types core itself checks through
    // `matches_format`; a type checked some other way has no format to carry.
    #[test]
    fn type_implied_format_agrees_with_the_type_check() {
        for (field_type, expected) in [
            (FieldType::Uuid, Some(FieldFormat::Uuid)),
            (FieldType::Cidr, Some(FieldFormat::Cidr)),
            (FieldType::Prefix, Some(FieldFormat::Prefix)),
            (FieldType::Mac, Some(FieldFormat::Mac)),
            (FieldType::Slug, Some(FieldFormat::Slug)),
            (FieldType::IpAddress, None),
            (FieldType::Time, None),
            (FieldType::String, None),
            (FieldType::Text, None),
            (FieldType::Int, None),
            (FieldType::Json, None),
            (FieldType::Enum { values: vec![] }, None),
        ] {
            assert_eq!(format_for_field_type(&field_type), expected);
            if let Some(format) = expected {
                for value in FORMAT_CORPUS {
                    assert_eq!(
                        check(&typed_field(field_type.clone()), &json!(value)).is_empty(),
                        matches_format(&format, value),
                        "type {field_type:?} and format {format:?} disagree on {value:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn format_typed_mismatch_names_the_value() {
        // a string reaching the error path failed the format, not the json type,
        // so the message names it the way a `format:` constraint does.
        let cases = [
            (FieldType::Uuid, "not-a-uuid", "uuid"),
            (FieldType::Cidr, "not-a-cidr", "cidr"),
            (FieldType::Prefix, "10.0.0.1", "prefix"),
            (FieldType::Mac, "not-a-mac", "mac"),
            (FieldType::Slug, "Leaf01", "slug"),
            (FieldType::Date, "2026-02-30", "date"),
            (FieldType::Datetime, "2026-08-01T22:00:00z", "datetime"),
            (FieldType::Time, "23:59:60", "time"),
        ];
        for (field_type, raw, expected) in cases {
            let report = check(&typed_field(field_type.clone()), &json!(raw));
            assert_eq!(
                invalid_value_pair(&report),
                (expected.to_string(), raw.to_string()),
                "{field_type:?}"
            );
        }
    }

    #[test]
    fn wrong_json_type_names_the_type() {
        // the naive "echo every string" fix breaks this one: an int field holding
        // "7" failed on the json type, and `got 7` would hide that.
        assert_eq!(
            invalid_value_pair(&check(&typed_field(FieldType::Int), &json!("7"))),
            ("int".to_string(), "string".to_string())
        );
        // and a format-typed field can still fail on the json type.
        assert_eq!(
            invalid_value_pair(&check(&typed_field(FieldType::Mac), &json!(42))),
            ("mac".to_string(), "number".to_string())
        );
    }

    #[test]
    fn ref_mismatch_names_the_malformed_uuid() {
        let target = "device".to_string();
        let field = typed_field(FieldType::Ref {
            target: target.clone(),
        });
        assert_eq!(
            invalid_value_pair(&check(&field, &json!("not-a-uuid"))),
            ("uuid".to_string(), "not-a-uuid".to_string())
        );
        assert_eq!(
            invalid_value_pair(&check(&field, &json!(42))),
            ("uuid".to_string(), "number".to_string())
        );
        // list_ref reaches the same check per element.
        assert_eq!(
            invalid_value_pair(&check(
                &typed_field(FieldType::ListRef { target }),
                &json!(["not-a-uuid"])
            )),
            ("uuid".to_string(), "not-a-uuid".to_string())
        );
    }

    #[test]
    fn type_float_rejects_a_numeric_string() {
        // a backend that stores a float as text reads it back quoted, and import
        // hard-validates what it writes, so such a backend field is lossy.
        assert!(rejects(FieldType::Float, "1.5"));
        assert!(check(&typed_field(FieldType::Float), &json!(1.5)).is_empty());
    }

    #[test]
    fn type_date_enforces_rfc3339() {
        assert!(accepts(FieldType::Date, "2026-08-01"));
        assert!(rejects(FieldType::Date, "not a timestamp"));
        assert!(rejects(FieldType::Date, "2026-8-1"));
        assert!(rejects(FieldType::Date, "2026-08-01T22:00:00Z"));
        // ascii digits only, as rfc 3339 spells `DIGIT`.
        assert!(rejects(FieldType::Date, "٢٠٢٦-٠٨-٠١"));
        // a non-string is rejected as it was before the format check.
        assert!(has_invalid_value(&check(
            &typed_field(FieldType::Date),
            &json!(20260801)
        )));
    }

    #[test]
    fn type_date_checks_the_calendar() {
        // the shape alone accepts every one of these.
        assert!(rejects(FieldType::Date, "2026-13-01"));
        assert!(rejects(FieldType::Date, "2026-00-01"));
        assert!(rejects(FieldType::Date, "2026-02-30"));
        assert!(rejects(FieldType::Date, "2026-04-31"));
        assert!(rejects(FieldType::Date, "2026-01-00"));
        // leap years by the full gregorian rule.
        assert!(rejects(FieldType::Date, "2026-02-29"));
        assert!(accepts(FieldType::Date, "2024-02-29"));
        assert!(rejects(FieldType::Date, "2100-02-29"));
        assert!(accepts(FieldType::Date, "2000-02-29"));
        // year 0 is rejected (see `is_rfc3339_date`), and the gregorian rule
        // would otherwise call it a leap year.
        assert!(rejects(FieldType::Date, "0000-01-01"));
        assert!(rejects(FieldType::Date, "0000-02-29"));
        // the bounds themselves validate; this is not a narrower range check.
        assert!(accepts(FieldType::Date, "0001-01-01"));
        assert!(accepts(FieldType::Date, "9999-12-31"));
    }

    #[test]
    fn type_time_enforces_rfc3339() {
        assert!(accepts(FieldType::Time, "22:00:00"));
        assert!(accepts(FieldType::Time, "22:00:00.123456"));
        assert!(rejects(FieldType::Time, "25:00:00"));
        assert!(rejects(FieldType::Time, "12:60:00"));
        // a leap second is rejected (see `is_rfc3339_time`).
        assert!(rejects(FieldType::Time, "23:59:60"));
        assert!(rejects(FieldType::Time, "22:00"));
        assert!(rejects(FieldType::Time, "not a timestamp"));
        // rfc 3339's `DIGIT` is ascii. the hour/minute/second groups are re-read
        // by `parse::<u32>()`, which refuses these anyway, but the fractional
        // seconds are only ever shape-checked, so a unicode-aware `\d` there
        // decided the verdict on its own.
        assert!(rejects(FieldType::Time, "22:00:00.٥"));
        assert!(rejects(FieldType::Time, "٢٢:00:00"));
        assert!(has_invalid_value(&check(
            &typed_field(FieldType::Time),
            &json!(2200)
        )));
    }

    #[test]
    fn type_datetime_enforces_rfc3339() {
        // the value `examples/walkthroughs/custom-model.yaml` carries.
        assert!(accepts(FieldType::Datetime, "2026-08-01T22:00:00Z"));
        // rfc 3339 permits both in lowercase; python takes the separator, not the zone.
        assert!(accepts(FieldType::Datetime, "2026-08-01t22:00:00Z"));
        assert!(rejects(FieldType::Datetime, "2026-08-01T22:00:00z"));
        assert!(rejects(FieldType::Datetime, "2026-08-01t22:00:00z"));
        assert!(accepts(FieldType::Datetime, "2026-08-01T22:00:00+02:00"));
        assert!(accepts(FieldType::Datetime, "2026-08-01T22:00:00-05:30"));
        // the offset is optional here, deliberately (see `type_check`).
        assert!(accepts(FieldType::Datetime, "2026-08-01T22:00:00"));
        assert!(rejects(FieldType::Datetime, "not a timestamp"));
        assert!(rejects(FieldType::Datetime, "2026-08-01 22:00:00"));
        assert!(rejects(FieldType::Datetime, "2026-08-01"));
        // both halves are checked as they are on their own types.
        assert!(rejects(FieldType::Datetime, "2026-02-30T22:00:00Z"));
        assert!(rejects(FieldType::Datetime, "0000-01-01T22:00:00Z"));
        assert!(accepts(FieldType::Datetime, "0001-01-01T22:00:00Z"));
        assert!(rejects(FieldType::Datetime, "2026-08-01T25:00:00Z"));
        assert!(rejects(FieldType::Datetime, "2026-08-01T22:00:00+24:00"));
        assert!(rejects(FieldType::Datetime, "2026-08-01T22:00:00+02:60"));
        // ascii digits only, in the fraction as everywhere else. this one is a
        // no-regression pin rather than a red-green case: the time half is
        // re-checked by `is_rfc3339_time`, so `datetime_regex`'s own digit
        // classes could rot without it going red. they are written out anyway,
        // so the three regexes do not disagree about what a digit is.
        assert!(rejects(FieldType::Datetime, "2026-08-01T22:00:00.٥Z"));
        assert!(has_invalid_value(&check(
            &typed_field(FieldType::Datetime),
            &json!(true)
        )));
    }

    #[test]
    fn type_datetime_accepts_what_import_reads_back() {
        // netbox and nautobot return fractional seconds and an explicit offset,
        // and `import` writes them into ir that is validated on the next load.
        assert!(accepts(FieldType::Datetime, "2026-08-04T20:11:22.123456Z"));
        assert!(accepts(
            FieldType::Datetime,
            "2026-08-04T20:11:22.123456+00:00"
        ));
        assert!(accepts(FieldType::Datetime, "2026-08-04T20:11:22+00:00"));
    }

    #[test]
    fn pattern_matches_and_mismatches() {
        assert!(check(&pattern_field(r"^[a-z]+$"), &json!("abc")).is_empty());
        assert!(has_invalid_value(&check(
            &pattern_field(r"^[a-z]+$"),
            &json!("ABC")
        )));
    }

    #[test]
    fn malformed_pattern_reported_once_across_many_objects() {
        // reported once at the schema level, not once per object.
        let device = keyed(
            BTreeMap::from([("name".to_string(), schema_field(FieldType::String))]),
            BTreeMap::from([("code".to_string(), pattern_field("["))]),
        );
        let objects: Vec<Object> = (0..3u128)
            .map(|i| {
                object(
                    uid(i + 1),
                    "device",
                    json!({"name": format!("leaf{i}"), "code": format!("c{i}")}),
                )
            })
            .collect();
        let report = validate(&Inventory {
            scope: None,
            schema: Schema {
                types: BTreeMap::from([("device".to_string(), device)]),
            },
            objects,
        });
        assert_eq!(
            report
                .iter()
                .filter(|e| matches!(e, ValidationError::InvalidSchemaPattern { .. }))
                .count(),
            1
        );
        assert_eq!(
            report
                .iter()
                .filter(|e| matches!(
                    e,
                    ValidationError::InvalidValue { actual, .. } if actual.contains("invalid pattern")
                ))
                .count(),
            0
        );
    }

    #[test]
    fn format_or_pattern_requires_string_value() {
        // a json base type accepts the number through the type check, so the
        // only error comes from the string-constraint `as_str` else-branch.
        let mut schema = fmt_field(FieldFormat::Slug);
        schema.r#type = FieldType::Json;
        let report = check(&schema, &json!(42));
        assert_eq!(report.len(), 1);
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::InvalidValue { expected, .. } if expected == "string"
        )));

        let mut schema = pattern_field(r"^\d+$");
        schema.r#type = FieldType::Json;
        let report = check(&schema, &json!(42));
        assert_eq!(report.len(), 1);
        assert!(report.iter().any(|e| matches!(
            e,
            ValidationError::InvalidValue { expected, .. } if expected == "string"
        )));
    }

    /// the `kind` every variant serializes as. exhaustive on purpose (see uid()):
    /// a new variant is a compile error here, so it cannot be added without its
    /// wire name being decided. that arm is all the compiler forces, though: the
    /// table below is what compares the name against the serialization.
    fn wire_kind(error: &ValidationError) -> &'static str {
        match error {
            ValidationError::DuplicateUid(_) => "duplicate_uid",
            ValidationError::DuplicateKey(_) => "duplicate_key",
            ValidationError::MissingType => "missing_type",
            ValidationError::MissingKeyField { .. } => "missing_key_field",
            ValidationError::MissingField { .. } => "missing_field",
            ValidationError::ExtraField { .. } => "extra_field",
            ValidationError::InvalidValue { .. } => "invalid_value",
            ValidationError::InvalidUidExpression { .. } => "invalid_uid_expression",
            ValidationError::UnknownType(_) => "unknown_type",
            ValidationError::MissingReference { .. } => "missing_reference",
            ValidationError::ReferenceTypeMismatch { .. } => "reference_type_mismatch",
            ValidationError::UnknownRefTarget { .. } => "unknown_ref_target",
            ValidationError::InvalidSchemaPattern { .. } => "invalid_schema_pattern",
            ValidationError::ConstraintOnNonStringField { .. } => "constraint_on_non_string_field",
            ValidationError::ConflictingFormat { .. } => "conflicting_format",
            ValidationError::EmptyEnum { .. } => "empty_enum",
            ValidationError::NonScalarKeyField { .. } => "non_scalar_key_field",
            ValidationError::NullableKeyField { .. } => "nullable_key_field",
            ValidationError::EmptyKey { .. } => "empty_key",
            ValidationError::UnknownKeyField { .. } => "unknown_key_field",
            ValidationError::DuplicateKeyField { .. } => "duplicate_key_field",
            ValidationError::ScopeUnknownType { .. } => "scope_unknown_type",
            ValidationError::ScopeNonKeyField { .. } => "scope_non_key_field",
            ValidationError::ScopeInvalidValue { .. } => "scope_invalid_value",
        }
    }

    #[test]
    fn every_error_variant_serializes_its_pinned_kind() {
        // `kind` is the consumer contract (docs/cli.md), so renaming a variant is
        // a breaking change to the wire format rather than a refactor. the table
        // is hand-maintained: a new variant gets its wire_kind arm from the
        // compiler, but is neither serialized nor compared until it is added here.
        let all: [ValidationError; 24] = [
            ValidationError::InvalidUidExpression {
                field: "dcim.device.site".into(),
                reason: "missing field `stable`".into(),
            },
            ValidationError::DuplicateUid(uid(1)),
            ValidationError::DuplicateKey("dcim.site::fra1".into()),
            ValidationError::MissingType,
            ValidationError::MissingKeyField {
                type_name: "dcim.site".into(),
                field: "site".into(),
            },
            ValidationError::MissingField {
                type_name: "dcim.site".into(),
                field: "name".into(),
            },
            ValidationError::ExtraField {
                type_name: "dcim.site".into(),
                field: "bogus".into(),
            },
            ValidationError::InvalidValue {
                field: "dcim.site.name".into(),
                expected: "string".into(),
                actual: "42".into(),
            },
            ValidationError::UnknownType("dcim.nope".into()),
            ValidationError::MissingReference {
                field: "dcim.device.site".into(),
                target: uid(2),
            },
            ValidationError::ReferenceTypeMismatch {
                field: "dcim.device.site".into(),
                target: uid(2),
                expected: "dcim.site".into(),
                actual: "dcim.device".into(),
            },
            ValidationError::UnknownRefTarget {
                type_name: "dcim.device".into(),
                field: "site".into(),
                target: "dcim.nope".into(),
            },
            ValidationError::InvalidSchemaPattern {
                type_name: "dcim.site".into(),
                field: "site".into(),
                pattern: "[".into(),
                error: "unclosed character class".into(),
            },
            ValidationError::ConstraintOnNonStringField {
                type_name: "dcim.site".into(),
                field: "count".into(),
                constraint: "pattern".into(),
                field_type: "int".into(),
            },
            ValidationError::ConflictingFormat {
                type_name: "dcim.site".into(),
                field: "asset".into(),
                field_type: "mac".into(),
                format: "format(uuid)".into(),
                type_check: "format(mac)".into(),
            },
            ValidationError::EmptyEnum {
                type_name: "dcim.site".into(),
                field: "status".into(),
            },
            ValidationError::NonScalarKeyField {
                type_name: "dcim.site".into(),
                field: "members".into(),
                field_type: "list".into(),
            },
            ValidationError::NullableKeyField {
                type_name: "dcim.site".into(),
                field: "site".into(),
            },
            ValidationError::EmptyKey {
                type_name: "dcim.site".into(),
            },
            ValidationError::UnknownKeyField {
                type_name: "dcim.site".into(),
                field: "slug".into(),
            },
            ValidationError::DuplicateKeyField {
                type_name: "dcim.site".into(),
                field: "slug".into(),
            },
            ValidationError::ScopeUnknownType {
                type_name: "dcim.site".into(),
            },
            ValidationError::ScopeNonKeyField {
                type_name: "dcim.site".into(),
                field: "name".into(),
            },
            ValidationError::ScopeInvalidValue {
                type_name: "dcim.site".into(),
                field: "slug".into(),
                expected: "slug".into(),
                actual: "FRA 1".into(),
            },
        ];

        for error in &all {
            let value = serde_json::to_value(error).unwrap();
            assert_eq!(value["kind"], json!(wire_kind(error)), "{error:?}");
        }
        let kinds: BTreeSet<&str> = all.iter().map(wire_kind).collect();
        assert_eq!(kinds.len(), all.len(), "one value per variant");
    }

    #[test]
    fn newtype_errors_carry_the_bare_inner_value_as_detail() {
        // what adjacent tagging buys: internally tagged, a newtype variant over a
        // scalar cannot serialize at all.
        assert_eq!(
            serde_json::to_value(ValidationError::DuplicateUid(uid(1))).unwrap(),
            json!({ "kind": "duplicate_uid", "detail": uid(1).to_string() })
        );
        assert_eq!(
            serde_json::to_value(ValidationError::DuplicateKey("dcim.site::fra1".into())).unwrap(),
            json!({ "kind": "duplicate_key", "detail": "dcim.site::fra1" })
        );
        assert_eq!(
            serde_json::to_value(ValidationError::UnknownType("dcim.nope".into())).unwrap(),
            json!({ "kind": "unknown_type", "detail": "dcim.nope" })
        );
    }

    /// what each check of nodes and reads says of a `device` holding `value` in
    /// a `members` field of `field_type`: `(check_nodes, check_observed, check_fit)`.
    fn judged(field_type: FieldType, value: Read<BackendId>) -> (bool, bool, bool) {
        let device = fields_only(BTreeMap::from([(
            "members".to_string(),
            schema_field(field_type),
        )]));
        let ty = Type::of("device", &device);
        let schema = Schema {
            types: BTreeMap::from([("device".to_string(), device.clone())]),
        };
        let fields = BTreeMap::from([
            ("id".to_string(), Read::str("d1")),
            ("members".to_string(), value),
        ]);
        let observed = Observed {
            ty: ty.clone(),
            fields: fields.clone(),
            backend_id: None,
        };
        let named =
            |reference: Ref<BackendId>| Read::Ref(Ref::new(reference.target.as_str(), uid(7)));
        let fields = fields
            .into_iter()
            .map(|(field, value)| (field, value.map_refs(&mut |r| named(r))))
            .collect();
        (
            check_nodes(&schema, [&Node::new(uid(1), ty, fields)]).is_empty(),
            check_observed(&device, &observed).is_empty(),
            check_fit(&schema, &observed).is_empty(),
        )
    }

    #[test]
    fn a_value_is_held_to_its_fields_type_under_its_own_tag() {
        let list = |item| FieldType::List {
            item: Box::new(item),
        };
        let map = |value| FieldType::Map {
            value: Box::new(value),
        };
        let entry = |value| Read::Map(BTreeMap::from([("a".to_string(), value)]));
        let site = || FieldType::Ref {
            target: "site".to_string(),
        };
        let sites = || FieldType::ListRef {
            target: "site".to_string(),
        };
        let to = |target: &str| Read::Ref(Ref::new(target, BackendId::Int(7)));
        let holds = (true, true, true);
        // another tag, which no read may answer either.
        let mistagged = (false, false, false);
        // under its tag, or json its type cannot read: data a read may answer.
        let unfit = (false, true, false);
        // a read may name any type.
        let elsewhere = (false, true, true);
        let cases = [
            (FieldType::Int, Read::int(3), holds),
            (FieldType::Int, Read::Float(3.0), mistagged),
            (FieldType::Int, Read::str("3"), mistagged),
            (FieldType::Int, Read::Json(json!("3")), mistagged),
            (FieldType::Int, Read::Json(json!("x")), unfit),
            (FieldType::Int, Read::Null, unfit),
            (FieldType::Float, Read::int(3), mistagged),
            (FieldType::Bool, Read::Bool(true), holds),
            (FieldType::Slug, Read::str("fra1"), holds),
            (FieldType::Slug, Read::str("FRA 1"), unfit),
            (FieldType::Json, Read::Json(json!({"a": [null]})), holds),
            (FieldType::Json, Read::str("a"), mistagged),
            (list(FieldType::Int), Read::List(vec![Read::int(1)]), holds),
            (
                list(FieldType::Int),
                Read::List(vec![Read::str("1")]),
                mistagged,
            ),
            (list(FieldType::Int), Read::List(vec![Read::Null]), unfit),
            (list(FieldType::Int), Read::int(1), mistagged),
            (map(FieldType::Slug), entry(Read::str("a")), holds),
            (map(FieldType::Slug), entry(Read::str("A b")), unfit),
            (map(FieldType::Slug), entry(Read::Null), unfit),
            (site(), to("site"), holds),
            (site(), to("rack"), elsewhere),
            (site(), Read::str("fra1"), mistagged),
            (sites(), Read::List(vec![to("site")]), holds),
            (sites(), Read::List(vec![to("site"), to("rack")]), elsewhere),
            (
                sites(),
                Read::List(vec![to("site"), Read::int(1)]),
                mistagged,
            ),
            (sites(), Read::List(vec![to("site"), Read::Null]), unfit),
            (
                sites(),
                Read::List(vec![to("site"), Read::Json(json!(true))]),
                unfit,
            ),
            (list(site()), Read::List(vec![to("rack")]), elsewhere),
        ];
        for (field_type, value, expected) in cases {
            let said = format!("{field_type:?}: {value:?}");
            assert_eq!(judged(field_type, value), expected, "{said}");
        }
    }

    #[test]
    fn check_fit_judges_neither_an_undeclared_field_nor_an_undeclared_type() {
        let device = keyed(
            BTreeMap::from([("id".to_string(), schema_field(FieldType::String))]),
            BTreeMap::from([("serial".to_string(), typed_field(FieldType::String))]),
        );
        let schema = Schema {
            types: BTreeMap::from([("device".to_string(), device.clone())]),
        };
        let observed = |ty| Observed {
            ty,
            fields: BTreeMap::from([("extra".to_string(), Read::int(1))]),
            backend_id: None,
        };
        let said: Vec<_> = check_fit(&schema, &observed(Type::of("device", &device)))
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            said,
            ["missing key field device.id", "missing field device.serial"]
        );
        let rack = Type::new("rack", ["name"]);
        assert!(check_fit(&schema, &observed(rack.into())).is_empty());
    }

    #[test]
    fn a_report_prints_each_error_on_a_line_with_its_place() {
        let error = |line| LocatedError {
            error: ValidationError::UnknownType("rack".to_string()),
            source: line,
        };
        let report = ValidationReport {
            errors: vec![
                error(Some(SourceLocation::file_line("a.yaml", 3))),
                error(None),
            ],
        };
        assert_eq!(
            report.to_string(),
            "validation failed:\n- a.yaml:3: unknown type: rack\n- unknown type: rack\n"
        );
    }

    #[test]
    fn objects_with_no_key_do_not_share_one() {
        let rack = |id| object(uid(id), "rack", json!({"name": "r1"}));
        let unknown = ValidationError::UnknownType("rack".to_string());
        assert_eq!(
            validate_sites(slug_key_schema(), vec![rack(1), rack(2)]),
            [unknown.clone(), unknown]
        );
    }

    #[test]
    fn check_schema_reports_a_bad_declaration_with_no_object_of_it() {
        let schema = |key: &str| Schema {
            types: BTreeMap::from([(
                "site".to_string(),
                TypeSchema {
                    key: vec![key.to_string()],
                    ..slug_key_schema()
                },
            )]),
        };
        assert_eq!(check_schema(&schema("slug")), []);
        assert_eq!(
            check_schema(&schema("name")),
            [ValidationError::UnknownKeyField {
                type_name: "site".to_string(),
                field: "name".to_string(),
            }]
        );
    }
}
