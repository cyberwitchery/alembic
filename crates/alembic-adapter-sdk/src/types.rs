pub use alembic_core::BackendId;
use alembic_core::{Key, Node, TypeName, Uid, Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;

/// plan operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Hash, Eq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    /// create a new backend object.
    Create {
        uid: Uid,
        type_name: TypeName,
        desired: Node,
    },
    /// update an existing backend object.
    Update {
        uid: Uid,
        type_name: TypeName,
        desired: Node,
        changes: Vec<FieldChange>,
        #[serde(skip_serializing_if = "Option::is_none")]
        backend_id: Option<BackendId>,
    },
    /// delete a backend object.
    Delete {
        uid: Uid,
        type_name: TypeName,
        key: Key,
        #[serde(skip_serializing_if = "Option::is_none")]
        backend_id: Option<BackendId>,
        /// the uids the object references outside its key, which must outlive it.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        refs: BTreeSet<Uid>,
    },
}

impl Op {
    /// returns the ir uid for this operation.
    pub fn uid(&self) -> Uid {
        match self {
            Op::Create { uid, .. } => *uid,
            Op::Update { uid, .. } => *uid,
            Op::Delete { uid, .. } => *uid,
        }
    }

    /// returns the type name for this operation.
    pub fn type_name(&self) -> &TypeName {
        match self {
            Op::Create { type_name, .. } => type_name,
            Op::Update { type_name, .. } => type_name,
            Op::Delete { type_name, .. } => type_name,
        }
    }

    pub fn hashed(&self) -> u64 {
        stable_json_hash(self)
    }
}

/// hash a value's json serialization via the same v5 uuid mechanism ir
/// identity is built on. journal identity (file names, per-op hashes) is
/// persisted to disk and compared across runs, so it must not depend on
/// `DefaultHasher`, whose algorithm is not stable across rust releases.
pub(crate) fn stable_json_hash<T: Serialize>(value: &T) -> u64 {
    // serializing engine types cannot fail: plain structs and enums whose only
    // maps are string-keyed.
    let bytes = serde_json::to_vec(value).expect("engine value serializes to json");
    uuid::Uuid::new_v5(&alembic_core::ALEMBIC_UID_NAMESPACE, &bytes)
        .as_u64_pair()
        .0
}

/// field-level change for an update op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Hash, Eq)]
#[serde(deny_unknown_fields)]
pub struct FieldChange {
    /// the field that changes.
    pub field: String,
    /// previous value from observed state.
    pub from: Value,
    /// desired value from the ir.
    pub to: Value,
}

/// result for a single applied operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppliedOp {
    /// ir uid for the operation.
    pub uid: Uid,
    /// type for the operation.
    pub type_name: TypeName,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// backend id returned by the adapter, if any.
    pub backend_id: Option<BackendId>,
    /// the create met an existing object with the same key, and `backend_id` is that
    /// object's. apply refuses it when the plan does not adopt by key: a built-in
    /// writer before its next op, an external adapter after its whole write.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adopted: bool,
}

/// aggregated apply report.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplyReport {
    /// list of operations applied by the adapter.
    #[serde(default)]
    pub applied: Vec<AppliedOp>,
    /// operations an interrupted run applied, recovered from its journal on resume,
    /// with the backend id each one returned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resumed: Vec<AppliedOp>,
    /// number of previously applied operations, only set when apply is accompanied by a journal
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previously_applied_count: Option<usize>,
    /// provisioning report, merged from both passes: `ensure_schema` and `write`.
    #[serde(default)]
    pub provision: ProvisionReport,
}

/// report of what an apply provisioned, across `ensure_schema` and `write`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProvisionReport {
    /// custom fields created on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_fields: Vec<String>,
    /// custom fields the backend already had, converged onto their declared
    /// properties.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub updated_fields: Vec<String>,
    /// tags created on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_tags: Vec<String>,
    /// custom object types created on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_object_types: Vec<String>,
    /// custom object fields created on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_object_fields: Vec<String>,
    /// custom object fields the backend already had, converged onto their declared
    /// properties. its own category because creates and deletes are split
    /// native/object here too.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub updated_object_fields: Vec<String>,
    /// object types deprecated on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deprecated_object_types: Vec<String>,
    /// object fields deprecated on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deprecated_object_fields: Vec<String>,
    /// object types deleted on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_object_types: Vec<String>,
    /// object fields deleted on the backend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_object_fields: Vec<String>,
}

impl ProvisionReport {
    /// fold another report in. one apply provisions in two passes -- `ensure_schema`
    /// fills the schema categories, `write` fills the tags it creates from the ops --
    /// so both have to reach the same report.
    pub fn merge(&mut self, other: ProvisionReport) {
        // every reader of these categories destructures without `..`: a category
        // added later has to answer in each rather than be dropped in silence.
        let ProvisionReport {
            created_fields,
            updated_fields,
            created_tags,
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types,
            deprecated_object_fields,
            deleted_object_types,
            deleted_object_fields,
        } = other;
        self.created_fields.extend(created_fields);
        self.updated_fields.extend(updated_fields);
        self.created_tags.extend(created_tags);
        self.created_object_types.extend(created_object_types);
        self.created_object_fields.extend(created_object_fields);
        self.updated_object_fields.extend(updated_object_fields);
        self.deprecated_object_types.extend(deprecated_object_types);
        self.deprecated_object_fields
            .extend(deprecated_object_fields);
        self.deleted_object_types.extend(deleted_object_types);
        self.deleted_object_fields.extend(deleted_object_fields);
    }

    /// the schema changes a run made, labelled for the operator.
    pub fn named_changes(&self, tense: Tense) -> Vec<(&'static str, &str)> {
        // destructured without `..`, like the folds above: a category added later
        // has to answer whether it names what it touched.
        let ProvisionReport {
            created_fields,
            updated_fields,
            created_tags,
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types,
            deprecated_object_fields,
            deleted_object_types,
            deleted_object_fields,
        } = self;
        let (created, updated, deprecated, deleted) = match tense {
            Tense::Past => ("created", "updated", "deprecated", "deleted"),
            Tense::Would => (
                "would create",
                "would update",
                "would deprecate",
                "would delete",
            ),
        };
        [
            (created, created_fields),
            (created, created_tags),
            (created, created_object_types),
            (created, created_object_fields),
            (updated, updated_fields),
            (updated, updated_object_fields),
            (deprecated, deprecated_object_types),
            (deprecated, deprecated_object_fields),
            (deleted, deleted_object_types),
            (deleted, deleted_object_fields),
        ]
        .into_iter()
        .flat_map(|(label, names)| names.iter().map(move |name| (label, name.as_str())))
        .collect()
    }

    /// count summary for provisioning output, phrased for an applied run or a preview.
    pub fn summary(&self, tense: Tense) -> String {
        if self.is_empty() {
            return "no schema changes".to_string();
        }

        let ProvisionReport {
            created_fields,
            updated_fields,
            created_tags,
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types,
            deprecated_object_fields,
            deleted_object_types,
            deleted_object_fields,
        } = self;
        let (created, updated, deprecated, deleted) = match tense {
            Tense::Past => ("created", "updated", "deprecated", "deleted"),
            Tense::Would => (
                "would be created",
                "would be updated",
                "would be deprecated",
                "would be deleted",
            ),
        };
        [
            ("fields", created_fields, created),
            ("fields", updated_fields, updated),
            ("tags", created_tags, created),
            ("object types", created_object_types, created),
            ("object fields", created_object_fields, created),
            ("object fields", updated_object_fields, updated),
            ("object types", deprecated_object_types, deprecated),
            ("object fields", deprecated_object_fields, deprecated),
            ("object types", deleted_object_types, deleted),
            ("object fields", deleted_object_fields, deleted),
        ]
        .into_iter()
        .filter(|(_, items, _)| !items.is_empty())
        .map(|(kind, items, verb)| format!("{} {kind} {verb}", items.len()))
        .collect::<Vec<_>>()
        .join(", ")
    }

    pub fn is_empty(&self) -> bool {
        let ProvisionReport {
            created_fields,
            updated_fields,
            created_tags,
            created_object_types,
            created_object_fields,
            updated_object_fields,
            deprecated_object_types,
            deprecated_object_fields,
            deleted_object_types,
            deleted_object_fields,
        } = self;
        created_fields.is_empty()
            && updated_fields.is_empty()
            && created_tags.is_empty()
            && created_object_types.is_empty()
            && created_object_fields.is_empty()
            && updated_object_fields.is_empty()
            && deprecated_object_types.is_empty()
            && deprecated_object_fields.is_empty()
            && deleted_object_types.is_empty()
            && deleted_object_fields.is_empty()
    }
}

impl fmt::Display for ProvisionReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.summary(Tense::Past))
    }
}

/// how provisioning output words a change: what a run did, or what a preview says
/// it would do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tense {
    Past,
    Would,
}

/// a node of `type_name` keyed on `name`, holding no fields, for tests that
/// need an op and nothing of what it writes.
#[cfg(test)]
pub(crate) fn test_node(uid: Uid, type_name: &str) -> Node {
    Node::new(
        uid,
        std::sync::Arc::new(alembic_core::Type::new(type_name, ["name"])),
        Default::default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{Fields, Ref, Type};
    use serde_json::json;
    use std::sync::Arc;

    const SITE: Uid = Uid::from_u128(0x11111111_1111_1111_1111_111111111111);
    const DEVICE: Uid = Uid::from_u128(0x22222222_2222_2222_2222_222222222222);

    /// a device keyed on `name`, holding one value of each kind an op's wire
    /// form has to tell apart.
    fn device() -> Node {
        let fields: Fields = [
            ("name".to_string(), Value::str("leaf1")),
            ("site".to_string(), Value::Ref(Ref::new("dcim.site", SITE))),
            ("units".to_string(), Value::int(2)),
            ("weight".to_string(), Value::Float(1.5)),
        ]
        .into();
        Node::new(DEVICE, Arc::new(Type::new("dcim.device", ["name"])), fields)
    }

    fn device_json() -> serde_json::Value {
        json!({
            "uid": "22222222-2222-2222-2222-222222222222",
            "type": "dcim.device",
            "key": ["name"],
            "required": [],
            "fields": {
                "name": {"str": "leaf1"},
                "site": {"ref": {
                    "type": "dcim.site",
                    "id": "11111111-1111-1111-1111-111111111111"
                }},
                "units": {"int": 2},
                "weight": {"float": 1.5}
            }
        })
    }

    /// `op` writes as `wire` and reads back from it unchanged.
    fn assert_wire(op: &Op, wire: serde_json::Value) {
        assert_eq!(serde_json::to_value(op).unwrap(), wire);
        let from_value: Op = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(&from_value, op);
        // through text, which is how a plan file and the adapter pipe carry it.
        let from_text: Op = serde_json::from_str(&wire.to_string()).unwrap();
        assert_eq!(&from_text, op);
    }

    #[test]
    fn a_create_is_written_as_its_tagged_node() {
        let op = Op::Create {
            uid: DEVICE,
            type_name: TypeName::new("dcim.device"),
            desired: device(),
        };
        assert_wire(
            &op,
            json!({
                "op": "create",
                "uid": "22222222-2222-2222-2222-222222222222",
                "type_name": "dcim.device",
                "desired": device_json()
            }),
        );
    }

    #[test]
    fn an_update_is_written_with_tagged_changes() {
        let op = Op::Update {
            uid: DEVICE,
            type_name: TypeName::new("dcim.device"),
            desired: device(),
            changes: vec![
                FieldChange {
                    field: "units".to_string(),
                    from: Value::int(1),
                    to: Value::int(2),
                },
                FieldChange {
                    field: "weight".to_string(),
                    from: Value::Null,
                    to: Value::Float(1.5),
                },
                FieldChange {
                    field: "site".to_string(),
                    from: Value::Ref(Ref::new("dcim.site", DEVICE)),
                    to: Value::Ref(Ref::new("dcim.site", SITE)),
                },
            ],
            backend_id: Some(BackendId::Int(7)),
        };
        assert_wire(
            &op,
            json!({
                "op": "update",
                "uid": "22222222-2222-2222-2222-222222222222",
                "type_name": "dcim.device",
                "desired": device_json(),
                "changes": [
                    {"field": "units", "from": {"int": 1}, "to": {"int": 2}},
                    {"field": "weight", "from": null, "to": {"float": 1.5}},
                    {
                        "field": "site",
                        "from": {"ref": {
                            "type": "dcim.site",
                            "id": "22222222-2222-2222-2222-222222222222"
                        }},
                        "to": {"ref": {
                            "type": "dcim.site",
                            "id": "11111111-1111-1111-1111-111111111111"
                        }}
                    }
                ],
                "backend_id": 7
            }),
        );
    }

    #[test]
    fn a_delete_is_written_with_its_tagged_key() {
        let op = Op::Delete {
            uid: DEVICE,
            type_name: TypeName::new("dcim.device"),
            key: Key([
                ("name".to_string(), Value::str("leaf1")),
                ("site".to_string(), Value::Ref(Ref::new("dcim.site", SITE))),
            ]
            .into()),
            backend_id: Some(BackendId::String("abc".to_string())),
            refs: [SITE].into(),
        };
        assert_wire(
            &op,
            json!({
                "op": "delete",
                "uid": "22222222-2222-2222-2222-222222222222",
                "type_name": "dcim.device",
                "key": {
                    "name": {"str": "leaf1"},
                    "site": {"ref": {
                        "type": "dcim.site",
                        "id": "11111111-1111-1111-1111-111111111111"
                    }}
                },
                "backend_id": "abc",
                "refs": ["11111111-1111-1111-1111-111111111111"]
            }),
        );
    }

    #[test]
    fn an_op_keeps_an_int_above_i64_and_a_float_that_looks_whole() {
        // `Op` is internally tagged, so serde buffers it before the value is
        // read: a u64 above i64::MAX has to survive the buffer, and `2.0` has
        // to come back a float under its own tag.
        let fields: Fields = [
            ("name".to_string(), Value::str("leaf1")),
            ("asn".to_string(), Value::Int(u64::MAX.into())),
            ("weight".to_string(), Value::Float(2.0)),
        ]
        .into();
        let op = Op::Create {
            uid: DEVICE,
            type_name: TypeName::new("dcim.device"),
            desired: Node::new(DEVICE, Arc::new(Type::new("dcim.device", ["name"])), fields),
        };
        let text = serde_json::to_string(&op).unwrap();
        assert!(
            text.contains(r#""asn":{"int":18446744073709551615}"#),
            "{text}"
        );
        assert!(text.contains(r#""weight":{"float":2.0}"#), "{text}");
        let back: Op = serde_json::from_str(&text).unwrap();
        assert_eq!(back, op);
    }

    #[test]
    fn an_untagged_value_in_an_op_is_refused() {
        let err = serde_json::from_value::<Op>(json!({
            "op": "create",
            "uid": "22222222-2222-2222-2222-222222222222",
            "type_name": "dcim.device",
            "desired": {
                "uid": "22222222-2222-2222-2222-222222222222",
                "type": "dcim.device",
                "key": ["name"],
                "required": [],
                "fields": {"name": "leaf1"}
            }
        }))
        .unwrap_err();
        assert!(err.to_string().contains("value tag"), "{err}");
    }

    #[test]
    fn backend_id_serialization() {
        let int_id = BackendId::Int(123);
        let json = serde_json::to_string(&int_id).unwrap();
        assert_eq!(json, "123");
        let back: BackendId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, int_id);

        let str_id = BackendId::String("uuid".to_string());
        let json = serde_json::to_string(&str_id).unwrap();
        assert_eq!(json, "\"uuid\"");
        let back: BackendId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, str_id);
    }

    #[test]
    fn provision_report_defaults_omitted_lists() {
        // a non-Rust ensure_schema adapter that provisioned an object type but no
        // custom fields/tags naturally omits the empty lists; that must deserialize.
        let report: ProvisionReport =
            serde_json::from_value(serde_json::json!({"created_object_types": ["dcim.site"]}))
                .unwrap();
        assert!(report.created_fields.is_empty());
        assert!(report.created_tags.is_empty());
        assert_eq!(report.created_object_types, ["dcim.site"]);

        // the whole report deserializes from an empty object.
        assert!(serde_json::from_str::<ProvisionReport>("{}")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn apply_report_defaults_omitted_applied() {
        // apply calls write on every run, including a converged one whose plan has
        // no ops, and a non-Rust adapter answers that with an empty result.
        let report: ApplyReport = serde_json::from_str("{}").unwrap();
        assert!(report.applied.is_empty());
        assert!(report.resumed.is_empty());
        assert_eq!(report.previously_applied_count, None);
        assert!(report.provision.is_empty());
    }

    #[test]
    fn an_op_may_still_omit_its_backend_id() {
        let op: Op = serde_json::from_str(
            r#"{"op":"delete","uid":"11111111-1111-1111-1111-111111111111","type_name":"device","key":{}}"#,
        )
        .unwrap();
        assert!(matches!(
            op,
            Op::Delete {
                backend_id: None,
                ..
            }
        ));
    }

    #[test]
    fn named_changes_names_every_schema_change() {
        // one entry per category, so a category dropped from the classification
        // shows up as a missing pair rather than passing on a count.
        let report = ProvisionReport {
            created_fields: vec!["site.tier".to_string()],
            updated_fields: vec!["site.owner".to_string()],
            created_tags: vec!["managed".to_string()],
            created_object_types: vec!["dcim.widget".to_string()],
            created_object_fields: vec!["dcim.widget.size".to_string()],
            updated_object_fields: vec!["dcim.widget.color".to_string()],
            deprecated_object_types: vec!["dcim.gadget".to_string()],
            deprecated_object_fields: vec!["dcim.gadget.color".to_string()],
            deleted_object_types: vec!["dcim.relic".to_string()],
            deleted_object_fields: vec!["dcim.relic.age".to_string()],
        };

        assert_eq!(
            report.named_changes(Tense::Past),
            [
                ("created", "site.tier"),
                ("created", "managed"),
                ("created", "dcim.widget"),
                ("created", "dcim.widget.size"),
                ("updated", "site.owner"),
                ("updated", "dcim.widget.color"),
                ("deprecated", "dcim.gadget"),
                ("deprecated", "dcim.gadget.color"),
                ("deleted", "dcim.relic"),
                ("deleted", "dcim.relic.age"),
            ]
        );
        assert_eq!(
            report.named_changes(Tense::Would),
            [
                ("would create", "site.tier"),
                ("would create", "managed"),
                ("would create", "dcim.widget"),
                ("would create", "dcim.widget.size"),
                ("would update", "site.owner"),
                ("would update", "dcim.widget.color"),
                ("would deprecate", "dcim.gadget"),
                ("would deprecate", "dcim.gadget.color"),
                ("would delete", "dcim.relic"),
                ("would delete", "dcim.relic.age"),
            ]
        );

        let creates_only = ProvisionReport {
            created_object_types: vec!["dcim.widget".to_string()],
            ..Default::default()
        };
        assert_eq!(
            creates_only.named_changes(Tense::Past),
            [("created", "dcim.widget")]
        );
    }

    #[test]
    fn provision_summary_respects_tense() {
        let report = ProvisionReport {
            updated_fields: vec!["site.owner".to_string()],
            created_object_types: vec!["dcim.widget".to_string()],
            ..Default::default()
        };

        assert_eq!(
            report.summary(Tense::Past),
            "1 fields updated, 1 object types created"
        );
        assert_eq!(
            report.summary(Tense::Would),
            "1 fields would be updated, 1 object types would be created"
        );
        assert_eq!(report.to_string(), report.summary(Tense::Past));
        assert_eq!(
            ProvisionReport::default().summary(Tense::Would),
            "no schema changes"
        );
    }
}
