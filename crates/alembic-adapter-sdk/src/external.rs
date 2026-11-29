//! helpers for implementing external adapters.

use crate::journal::JournalSpec;
use crate::state::StateData;
use crate::types::{ApplyReport, BackendId, Op, ProvisionReport};
use alembic_core::{JsonMap, Key, Schema, TypeName};
use serde::de::{DeserializeOwned, Visitor};
use serde::{de, Deserialize, Deserializer, Serialize};
use std::fmt;
use std::io::{self, BufReader, Read, Write};

/// current external adapter protocol version.
pub const EXTERNAL_PROTOCOL_VERSION: u8 = 1;

/// request envelope sent to external adapters.
#[derive(Debug, Serialize, Deserialize)]
pub struct ExternalEnvelope {
    /// protocol version.
    pub version: u8,
    /// custom plugin configuration.
    pub setup: serde_json::Value,
    /// request payload.
    #[serde(flatten)]
    pub request: ExternalRequest,
}

/// external adapter request variants.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum ExternalRequest {
    /// read inventory for the requested types.
    Read {
        schema: Schema,
        types: Vec<TypeName>,
        state: StateData,
    },
    /// apply a set of operations.
    Write {
        schema: Schema,
        ops: Vec<Op>,
        state: StateData,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        journal: Option<JournalSpec>,
    },
    /// ensure the backend schema exists.
    EnsureSchema { schema: Schema },
    /// preview what ensuring the backend schema would provision, writing nothing.
    PreviewSchema { schema: Schema },
    /// report which role the adapter implements and whether it journals.
    Capabilities,
}

/// borrowed host-side serializer; keep field-compatible with [`ExternalEnvelope`].
#[derive(Debug, Serialize)]
pub struct ExternalEnvelopeRef<'a> {
    /// protocol version.
    pub version: u8,
    /// custom plugin configuration.
    pub setup: serde_json::Value,
    /// request payload.
    #[serde(flatten)]
    pub request: ExternalRequestRef<'a>,
}

/// borrowed host-side serializer; keep field-compatible with [`ExternalRequest`].
#[derive(Debug, Serialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum ExternalRequestRef<'a> {
    /// read inventory for the requested types.
    Read {
        schema: &'a Schema,
        types: &'a [TypeName],
        state: StateData,
    },
    /// apply a set of operations.
    Write {
        schema: &'a Schema,
        ops: &'a [Op],
        state: StateData,
        #[serde(skip_serializing_if = "Option::is_none")]
        journal: Option<JournalSpec>,
    },
    /// ensure the backend schema exists.
    EnsureSchema { schema: &'a Schema },
    /// preview what ensuring the backend schema would provision, writing nothing.
    PreviewSchema { schema: &'a Schema },
    /// report which role the adapter implements and whether it journals.
    Capabilities,
}

impl ExternalRequestRef<'_> {
    /// the `method` this request carries on the wire.
    pub fn method(&self) -> &'static str {
        match self {
            Self::Read { .. } => "read",
            Self::Write { .. } => "write",
            Self::EnsureSchema { .. } => "ensure_schema",
            Self::PreviewSchema { .. } => "preview_schema",
            Self::Capabilities => "capabilities",
        }
    }
}

/// the role an external adapter reports through the capabilities method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalRole {
    /// read-only: the adapter observes state but cannot apply changes.
    Observer,
    /// write-only: the adapter applies changes but cannot observe state.
    Emitter,
    /// read+write; the default for an adapter that does not answer capabilities.
    #[default]
    Adapter,
}

/// result payload of the capabilities method.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCapabilities {
    /// which side of the adapter contract the adapter implements.
    #[serde(default)]
    pub role: ExternalRole,
    /// whether the adapter resumes a partial apply from a journal. the host names one
    /// in a write only when this is true.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub journal: bool,
}

/// observed object representation for external adapters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalObject {
    /// object type.
    pub type_name: TypeName,
    /// natural key for matching.
    pub key: Key,
    /// observed attributes.
    #[serde(default)]
    pub attrs: JsonMap,
    /// backend id when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend_id: Option<BackendId>,
}

/// response wrapper for external adapters.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalResponse<T> {
    /// whether the request succeeded.
    pub ok: bool,
    /// payload on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<T>,
    /// error message on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl<T> ExternalResponse<T> {
    /// build a success response.
    pub fn ok(result: T) -> Self {
        Self {
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    /// build an error response.
    pub fn error(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            result: None,
            error: Some(message.into()),
        }
    }

    /// convert a result into a response. the error is rendered with `{:#}`, so an
    /// `anyhow::Error` carries its whole context chain.
    pub fn from_result<E: fmt::Display>(result: Result<T, E>) -> Self {
        match result {
            Ok(value) => Self::ok(value),
            Err(err) => Self::error(format!("{err:#}")),
        }
    }
}

/// external adapter helper trait.
pub trait ExternalAdapter {
    /// error returned by the adapter's methods; only its `Display` reaches the host.
    type Error: fmt::Display;

    /// the type passed to `setup`.
    type Config: DeserializeOwned;

    /// set this to false in derived adapters to use manual key checking of the `Config` type passed
    /// to `setup` (useful when using a `Value` config).
    const CHECK_SETUP_KEYS: bool = true;

    /// initial configuration of the adapter
    fn setup(&mut self, configuration: Self::Config) -> Result<(), Self::Error>;

    /// read objects from the backend. the default panics: only an adapter that leaves
    /// `read` out without reporting [`ExternalRole::Emitter`] reaches it, since the sdk
    /// refuses an emitter's read before calling it.
    fn read(
        &mut self,
        schema: &Schema,
        types: &[TypeName],
        state: &StateData,
    ) -> Result<Vec<ExternalObject>, Self::Error> {
        let _ = (schema, types, state);
        unimplemented!(
            "this adapter does not implement read; a write-only adapter reports the emitter role"
        )
    }

    /// apply operations to the backend.
    fn write(
        &mut self,
        schema: &Schema,
        ops: &[Op],
        state: &StateData,
    ) -> Result<ApplyReport, Self::Error>;

    /// like [`ExternalAdapter::write`], for a write that names a journal. override it to
    /// resume a partial apply. the default returns `None`, and the sdk refuses the write.
    fn write_journaled(
        &mut self,
        schema: &Schema,
        ops: &[Op],
        state: &StateData,
        journal: &JournalSpec,
    ) -> Option<Result<ApplyReport, Self::Error>> {
        let _ = (schema, ops, state, journal);
        None
    }

    /// provision backend schema elements.
    fn ensure_schema(&mut self, schema: &Schema) -> Result<ProvisionReport, Self::Error> {
        let _ = schema;
        Ok(ProvisionReport::default())
    }

    /// preview schema provisioning, writing nothing. the default pairs with
    /// [`ExternalAdapter::ensure_schema`]'s: nothing to provision. `None` means
    /// "cannot preview", and refuses to provision at all.
    fn preview_schema(&mut self, schema: &Schema) -> Result<Option<ProvisionReport>, Self::Error> {
        let _ = schema;
        Ok(Some(ProvisionReport::default()))
    }

    /// report which role this adapter implements. the default, the full read+write
    /// [`ExternalRole::Adapter`], keeps existing adapters unchanged; an emit-only
    /// adapter overrides this to report [`ExternalRole::Emitter`] so the host
    /// errors on observe instead of reading nothing; a read-only one reports
    /// [`ExternalRole::Observer`] so the host errors on apply instead of writing.
    /// an adapter that overrides [`ExternalAdapter::write_journaled`] reports `journal`
    /// too, or the host never sends it a journal.
    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities::default()
    }
}

/// run an external adapter using stdin/stdout for a single request.
pub fn run_external_adapter<A: ExternalAdapter>(
    mut adapter: A,
    (reader, mut writer): (impl Read, impl Write),
) -> io::Result<()> {
    let mut input = String::new();
    BufReader::new(reader).read_to_string(&mut input)?;

    let envelope: ExternalEnvelope = match serde_json::from_str(&input) {
        Ok(envelope) => envelope,
        Err(err) => return write_error(&mut writer, format!("invalid request: {err}")),
    };

    if envelope.version != EXTERNAL_PROTOCOL_VERSION {
        return write_error(
            &mut writer,
            format!(
                "unsupported protocol version {} (expected {})",
                envelope.version, EXTERNAL_PROTOCOL_VERSION
            ),
        );
    }

    let setup = match envelope.setup {
        serde_json::Value::Null => serde_json::Value::Object(Default::default()),
        setup @ serde_json::Value::Object(_) => setup,
        serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_)
        | serde_json::Value::Array(_) => {
            return write_error(
                &mut writer,
                "invalid setup: expected a mapping of configuration keys".to_string(),
            )
        }
    };

    if let Some(map) = setup.as_object() {
        if !A::CHECK_SETUP_KEYS {
            // perform no checking
        } else if let Some(expected_fields) = struct_fields::<<A>::Config>() {
            for (key, _) in map {
                if !expected_fields.contains(&key.as_str()) {
                    return write_error(
                        &mut writer,
                        format!(
                            "invalid setup: unknown field `{key}`, expected one of: {}",
                            expected_fields.join(", ")
                        ),
                    );
                }
            }
        } else {
            return write_error(
                &mut writer,
                "adapter `Config` is not a plain struct; set `CHECK_SETUP_KEYS = false`"
                    .to_string(),
            );
        }
    }

    let config = match serde_path_to_error::deserialize(&setup) {
        Ok(config) => config,
        Err(e) => return write_error(&mut writer, setup_error(&e, &setup)),
    };

    if let Err(e) = adapter.setup(config) {
        return write_error(&mut writer, format!("invalid setup: {e:#}"));
    }

    match envelope.request {
        ExternalRequest::Read {
            schema,
            types,
            state,
        } => {
            let response = if adapter.capabilities().role == ExternalRole::Emitter {
                ExternalResponse::error("this adapter is write-only; it cannot observe state")
            } else {
                ExternalResponse::from_result(adapter.read(&schema, &types, &state))
            };
            write_response(&mut writer, response)
        }
        ExternalRequest::Write {
            schema,
            ops,
            state,
            journal,
        } => {
            let response = match journal {
                None => ExternalResponse::from_result(adapter.write(&schema, &ops, &state)),
                Some(journal) => match adapter.write_journaled(&schema, &ops, &state, &journal) {
                    Some(result) => ExternalResponse::from_result(result),
                    // falling back to `write` would leave a re-run nothing to resume from
                    None => ExternalResponse::error(
                        "this adapter cannot keep the journal the write names, so it applied nothing",
                    ),
                },
            };
            write_response(&mut writer, response)
        }
        ExternalRequest::EnsureSchema { schema } => {
            let response = ExternalResponse::from_result(adapter.ensure_schema(&schema));
            write_response(&mut writer, response)
        }
        ExternalRequest::PreviewSchema { schema } => {
            let response = ExternalResponse::from_result(adapter.preview_schema(&schema));
            write_response(&mut writer, response)
        }
        ExternalRequest::Capabilities => {
            write_response(&mut writer, ExternalResponse::ok(adapter.capabilities()))
        }
    }
}

fn setup_error(
    error: &serde_path_to_error::Error<serde_json::Error>,
    setup: &serde_json::Value,
) -> String {
    let hint = error
        .inner()
        .to_string()
        .contains("expected a boolean")
        .then(|| value_at(setup, error.path()))
        .flatten()
        .and_then(yaml11_bool_hint)
        .unwrap_or_default();
    format!("invalid setup: {error}{hint}")
}

fn value_at<'a>(
    value: &'a serde_json::Value,
    path: &serde_path_to_error::Path,
) -> Option<&'a serde_json::Value> {
    path.iter().try_fold(value, |value, segment| match segment {
        serde_path_to_error::Segment::Map { key } => value.get(key),
        serde_path_to_error::Segment::Seq { index } => value.get(index),
        serde_path_to_error::Segment::Enum { .. } | serde_path_to_error::Segment::Unknown => None,
    })
}

fn struct_fields<'de, T: Deserialize<'de>>() -> Option<&'static [&'static str]> {
    struct FieldsDeserializer<'a> {
        out: &'a mut Option<&'static [&'static str]>,
    }

    impl<'de, 'a> Deserializer<'de> for FieldsDeserializer<'a> {
        type Error = de::value::Error;

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
            Err(de::Error::custom("not a struct"))
        }

        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            *self.out = Some(fields);
            Err(de::Error::custom("stop"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }

    let mut out = None;
    let _ = T::deserialize(FieldsDeserializer { out: &mut out });
    out
}

/// a hint for a string that YAML 1.1 reads as a boolean but YAML 1.2 keeps as a string.
fn yaml11_bool_hint(value: &serde_json::Value) -> Option<String> {
    let text = value.as_str()?;
    let fix = match text.to_ascii_lowercase().as_str() {
        "y" | "yes" | "on" => "true",
        "n" | "no" | "off" => "false",
        _ => return None,
    };
    Some(format!(
        "; `{text}` is a YAML 1.1 boolean that YAML 1.2 reads as a string, write `{fix}` instead"
    ))
}

fn write_error(out: &mut impl Write, message: String) -> io::Result<()> {
    let response = ExternalResponse::<serde_json::Value>::error(message);
    write_response(out, response)
}

fn write_response<T: Serialize>(
    out: &mut impl Write,
    response: ExternalResponse<T>,
) -> io::Result<()> {
    serde_json::to_writer(&mut *out, &response).map_err(io::Error::other)?;
    out.write_all(b"\n")?;
    out.flush()
}

/// convenience macro to define an external adapter main.
#[macro_export]
macro_rules! alembic_external_main {
    ($adapter:expr) => {
        fn main() -> std::io::Result<()> {
            let stdin = std::io::stdin();
            let mut stdout = std::io::BufWriter::new(std::io::stdout());
            $crate::external::run_external_adapter($adapter, (stdin, stdout))
        }
    };
}

#[cfg(test)]
mod tests {
    use super::{
        run_external_adapter, struct_fields, ExternalAdapter, ExternalCapabilities,
        ExternalEnvelope, ExternalEnvelopeRef, ExternalObject, ExternalRequest, ExternalRequestRef,
        ExternalResponse, ExternalRole, EXTERNAL_PROTOCOL_VERSION,
    };
    use crate::apply_retry::{apply_non_delete_with_requested_journal, RetryApplyDriver};
    use crate::journal::{JournalSpec, PostgresTlsMode};
    use crate::state::StateData;
    use crate::types::{AppliedOp, ApplyReport, BackendId, FieldChange, Op, ProvisionReport};
    use alembic_core::{Key, Object, Schema, TypeName, TypeSchema, Uid};
    use serde_json::json;
    use serde_json::Value;
    use std::cell::RefCell;
    use std::io::BufReader;
    use std::io::{BufRead, Write};
    use std::rc::Rc;

    #[test]
    fn a_misspelled_protocol_key_is_rejected() {
        fn rejects<T: serde::de::DeserializeOwned + std::fmt::Debug>(json: &str, typo: &str) {
            let err = serde_json::from_str::<T>(json).unwrap_err();
            assert!(err.to_string().contains(typo), "{typo}: {err}");
        }
        // `attrs` defaults, so a typo would otherwise observe the object with no
        // attributes and replan every one of them as a change, forever.
        rejects::<ExternalObject>(
            r#"{"type_name":"device","key":{"name":"fra1"},"atrs":{"name":"FRA1"}}"#,
            "atrs",
        );
        rejects::<ExternalCapabilities>(r#"{"rol":"adapter"}"#, "rol");
        rejects::<ApplyReport>(r#"{"aplied":[]}"#, "aplied");
        // a typo'd id reads as the adapter returning none, and the run drops a
        // mapping it was told to keep.
        rejects::<AppliedOp>(
            r#"{"uid":"11111111-1111-1111-1111-111111111111","type_name":"device","bakcend_id":"7"}"#,
            "bakcend_id",
        );
        // every category defaults, so a typo'd delete reads as an empty report and
        // provisions past the --allow-delete gate.
        rejects::<ProvisionReport>(
            r#"{"deleted_obejct_types":["dcim.site"]}"#,
            "deleted_obejct_types",
        );
        // a typo'd `result` reads as an absent one, which preview_schema takes for
        // "cannot preview" and refuses the run.
        rejects::<ExternalResponse<ProvisionReport>>(
            r#"{"ok":true,"reslt":{"deleted_object_types":["dcim.site"]}}"#,
            "reslt",
        );
        // a create carries no backend id; one spelled onto it was dropped, and the
        // plan the operator read named a backend object the run never looked at.
        rejects::<Op>(
            r#"{"op":"create","uid":"11111111-1111-1111-1111-111111111111","type_name":"device","desired":{"uid":"11111111-1111-1111-1111-111111111111","type":"device","key":{},"attrs":{}},"backend_id":"7"}"#,
            "backend_id",
        );
        rejects::<FieldChange>(r#"{"field":"tier","form":1,"from":1,"to":2}"#, "form");
    }

    #[test]
    fn an_applied_op_may_still_omit_backend_id() {
        let applied: AppliedOp = serde_json::from_str(
            r#"{"uid":"11111111-1111-1111-1111-111111111111","type_name":"device"}"#,
        )
        .unwrap();
        assert!(applied.backend_id.is_none());
    }

    #[test]
    fn an_applied_op_says_adopted_only_when_it_adopted() {
        let created: AppliedOp = serde_json::from_str(
            r#"{"uid":"11111111-1111-1111-1111-111111111111","type_name":"device","backend_id":7}"#,
        )
        .unwrap();
        assert!(!created.adopted);
        assert!(!serde_json::to_string(&created).unwrap().contains("adopted"));
        let adopted = AppliedOp {
            adopted: true,
            ..created
        };
        let json = serde_json::to_string(&adopted).unwrap();
        assert!(json.contains(r#""adopted":true"#), "{json}");
        assert!(serde_json::from_str::<AppliedOp>(&json).unwrap().adopted);
    }

    #[test]
    fn a_response_may_still_omit_result() {
        let response: ExternalResponse<ProvisionReport> =
            serde_json::from_str(r#"{"ok":true}"#).unwrap();
        assert!(response.result.is_none());
    }

    #[test]
    fn external_response_ok_serializes() {
        let response = ExternalResponse::ok(vec!["one".to_string()]);
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value, json!({"ok": true, "result": ["one"]}));
    }

    #[test]
    fn external_response_error_serializes() {
        let response: ExternalResponse<Vec<String>> = ExternalResponse::error("boom");
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value, json!({"ok": false, "error": "boom"}));
    }

    #[test]
    fn external_response_from_result_renders_error_chain() {
        let err = anyhow::anyhow!("connection refused")
            .context("connecting to backend")
            .context("reading inventory");
        let response: ExternalResponse<()> = ExternalResponse::from_result(Err(err));
        let error = response.error.unwrap();
        assert!(error.contains("reading inventory"));
        assert!(error.contains("connecting to backend"));
        assert!(error.contains("connection refused"));
    }

    #[test]
    fn ref_and_owned_request_types_serialize_identically() {
        let schema = Schema {
            types: [(
                "dcim.device".to_string(),
                TypeSchema {
                    key: [].into(),
                    fields: [].into(),
                },
            )]
            .into(),
        };
        let types = vec![TypeName::new("dcim.device")];
        let ops = vec![Op::Create {
            uid: Uid::from_u128(1),
            type_name: TypeName::new("dcim.device"),
            desired: Object {
                uid: Uid::from_u128(1),
                type_name: TypeName::new("dcim.device"),
                key: Key::default(),
                attrs: Default::default(),
                source: None,
            },
        }];
        let state = StateData::default();

        let owned_read = serde_json::to_value(ExternalRequest::Read {
            schema: schema.clone(),
            types: types.clone(),
            state: state.clone(),
        })
        .unwrap();
        let ref_read = serde_json::to_value(ExternalRequestRef::Read {
            schema: &schema,
            types: &types,
            state: state.clone(),
        })
        .unwrap();
        assert_eq!(owned_read, ref_read);

        let journal = JournalSpec::Postgres {
            key: "default/external-1a2b3c4d/external-1a2b3c4d_journal_7".into(),
            tls: PostgresTlsMode::Require,
        };
        let owned_write = serde_json::to_value(ExternalRequest::Write {
            schema: schema.clone(),
            ops: ops.clone(),
            state: state.clone(),
            journal: Some(journal.clone()),
        })
        .unwrap();
        let ref_write = serde_json::to_value(ExternalRequestRef::Write {
            schema: &schema,
            ops: &ops,
            state: state.clone(),
            journal: Some(journal),
        })
        .unwrap();
        assert_eq!(owned_write, ref_write);

        let owned_ensure = serde_json::to_value(ExternalRequest::EnsureSchema {
            schema: schema.clone(),
        })
        .unwrap();
        let ref_ensure =
            serde_json::to_value(ExternalRequestRef::EnsureSchema { schema: &schema }).unwrap();
        assert_eq!(owned_ensure, ref_ensure);

        let owned_preview = serde_json::to_value(ExternalRequest::PreviewSchema {
            schema: schema.clone(),
        })
        .unwrap();
        let ref_preview =
            serde_json::to_value(ExternalRequestRef::PreviewSchema { schema: &schema }).unwrap();
        assert_eq!(owned_preview, ref_preview);

        let owned_capabilities = serde_json::to_value(ExternalRequest::Capabilities).unwrap();
        let ref_capabilities = serde_json::to_value(ExternalRequestRef::Capabilities).unwrap();
        assert_eq!(owned_capabilities, ref_capabilities);
        assert_eq!(owned_capabilities, json!({"method": "capabilities"}));

        let owned_envelope = serde_json::to_value(ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Read {
                schema: schema.clone(),
                types: types.clone(),
                state: state.clone(),
            },
        })
        .unwrap();
        let ref_envelope = serde_json::to_value(ExternalEnvelopeRef {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequestRef::Read {
                schema: &schema,
                types: &types,
                state,
            },
        })
        .unwrap();
        assert_eq!(owned_envelope, ref_envelope);
    }

    #[test]
    fn a_write_without_a_journal_still_parses() {
        let request: ExternalRequest = serde_json::from_value(json!({
            "method": "write",
            "schema": {"types": {}},
            "ops": [],
            "state": {"mappings": {}}
        }))
        .unwrap();
        assert!(matches!(
            request,
            ExternalRequest::Write { journal: None, .. }
        ));
    }

    #[test]
    fn journal_spec_names_its_storage() {
        let file = JournalSpec::File {
            path: "/work/.alembic/external-1a2b3c4d_journal_7.yaml".into(),
        };
        assert_eq!(
            serde_json::to_value(&file).unwrap(),
            json!({"storage": "file", "path": "/work/.alembic/external-1a2b3c4d_journal_7.yaml"})
        );
        let postgres = JournalSpec::Postgres {
            key: "default/external-1a2b3c4d/external-1a2b3c4d_journal_7".into(),
            tls: PostgresTlsMode::Disable,
        };
        let value = serde_json::to_value(&postgres).unwrap();
        assert_eq!(
            value,
            json!({
                "storage": "postgres",
                "key": "default/external-1a2b3c4d/external-1a2b3c4d_journal_7",
                "tls": "disable"
            })
        );
        assert_eq!(
            serde_json::from_value::<JournalSpec>(value).unwrap(),
            postgres
        );
    }

    #[test]
    fn request_method_names_the_serde_tag() {
        // the error context an unreadable result is reported under comes from
        // method(), so it must keep saying what the request said.
        let schema = Schema::default();
        let types = Vec::new();
        let ops = Vec::new();
        let state = StateData::default();
        let requests = [
            ExternalRequestRef::Read {
                schema: &schema,
                types: &types,
                state: state.clone(),
            },
            ExternalRequestRef::Write {
                schema: &schema,
                ops: &ops,
                state: state.clone(),
                journal: None,
            },
            ExternalRequestRef::EnsureSchema { schema: &schema },
            ExternalRequestRef::PreviewSchema { schema: &schema },
            ExternalRequestRef::Capabilities,
        ];
        for request in requests {
            let value = serde_json::to_value(&request).unwrap();
            assert_eq!(value["method"], request.method(), "{value}");
        }
    }

    #[test]
    fn external_object_defaults_omitted_attrs() {
        // a key-only object has nothing to put in attrs, and a non-Rust adapter
        // answers that by leaving the key out.
        let object: ExternalObject =
            serde_json::from_value(json!({"type_name": "dcim.site", "key": {"site": "fra1"}}))
                .unwrap();
        assert!(object.attrs.is_empty());
        assert!(object.backend_id.is_none());
    }

    #[test]
    fn external_response_from_result_renders_any_display_error() {
        let err = std::io::Error::other("backend unreachable");
        let response: ExternalResponse<()> = ExternalResponse::from_result(Err(err));
        assert_eq!(response.error.as_deref(), Some("backend unreachable"));
    }

    #[derive(Debug, Default)]
    struct TestExternalAdapter {
        pub x: i64,
    }

    #[derive(Debug, serde::Deserialize)]
    struct TestConfig {
        #[serde(default)]
        x: i64,
        #[serde(default)]
        #[allow(dead_code)]
        yes_or_no: bool,
        #[serde(default)]
        #[allow(dead_code)]
        name: String,
        #[serde(default)]
        #[allow(dead_code)]
        tls: Option<TestTls>,
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TestTls {
        #[allow(dead_code)]
        verify: bool,
    }

    impl ExternalAdapter for TestExternalAdapter {
        type Error = anyhow::Error;
        type Config = TestConfig;

        fn setup(&mut self, configuration: TestConfig) -> anyhow::Result<()> {
            self.x = configuration.x;
            Ok(())
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> anyhow::Result<Vec<ExternalObject>> {
            let mut result = vec![];
            for _ in 0..self.x {
                result.push(ExternalObject {
                    type_name: TypeName::new(""),
                    key: Default::default(),
                    attrs: Default::default(),
                    backend_id: None,
                })
            }
            Ok(result)
        }

        fn write(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
        ) -> anyhow::Result<ApplyReport> {
            Err(anyhow::anyhow!("unsupported operation"))
        }

        fn ensure_schema(&mut self, schema: &Schema) -> anyhow::Result<ProvisionReport> {
            let mut created_fields = vec![];
            for ty_name in schema.types.keys() {
                created_fields.push(ty_name.clone());
            }
            Ok(ProvisionReport {
                created_fields,
                ..Default::default()
            })
        }

        fn preview_schema(&mut self, schema: &Schema) -> anyhow::Result<Option<ProvisionReport>> {
            // read-only mirror of ensure_schema: report the same fields, provision none.
            Ok(Some(ProvisionReport {
                created_fields: schema.types.keys().cloned().collect(),
                ..Default::default()
            }))
        }
    }

    #[test]
    fn external_adapter_communication_over_stdio() {
        let dummy_type_schema = TypeSchema {
            key: [].into(),
            fields: [].into(),
        };

        let request = ExternalRequest::EnsureSchema {
            schema: Schema {
                types: [
                    ("a".to_string(), dummy_type_schema.clone()),
                    ("b".to_string(), dummy_type_schema.clone()),
                ]
                .into(),
            },
        };
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request,
        };

        let response: ExternalResponse<ProvisionReport> = send_to_test_adapter(&envelope);
        assert!(response.ok);
        assert_eq!(
            response.result.unwrap().created_fields,
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[test]
    fn external_adapter_preview_schema_roundtrip() {
        let dummy_type_schema = TypeSchema {
            key: [].into(),
            fields: [].into(),
        };
        let request = ExternalRequest::PreviewSchema {
            schema: Schema {
                types: [
                    ("a".to_string(), dummy_type_schema.clone()),
                    ("b".to_string(), dummy_type_schema.clone()),
                ]
                .into(),
            },
        };
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request,
        };

        let response: ExternalResponse<Option<ProvisionReport>> = send_to_test_adapter(&envelope);
        assert!(response.ok);
        // preview returned Some(report) with the same fields ensure_schema would create.
        assert_eq!(
            response.result.flatten().unwrap().created_fields,
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[test]
    fn preview_schema_none_roundtrips_as_null_result() {
        // the honesty-critical case: an adapter that cannot preview returns Ok(None),
        // which must survive the wire as an explicit null result (not a missing one)
        // so the host reads it back as None, never as an empty "no schema changes".
        let response: ExternalResponse<Option<ProvisionReport>> =
            ExternalResponse::from_result(Ok::<_, anyhow::Error>(None));
        let wire = serde_json::to_value(&response).unwrap();
        assert_eq!(wire, json!({"ok": true, "result": null}));
        let back: ExternalResponse<Option<ProvisionReport>> = serde_json::from_value(wire).unwrap();
        assert!(back.ok);
        assert!(back.result.flatten().is_none());
    }

    /// applies every op but `fail`, the way a backend refusing one object would.
    struct RefusingDriver {
        fail: Option<Uid>,
    }

    #[async_trait::async_trait]
    impl RetryApplyDriver for RefusingDriver {
        type Error = anyhow::Error;

        async fn apply_non_delete(&mut self, op: &Op) -> anyhow::Result<AppliedOp> {
            if Some(op.uid()) == self.fail {
                anyhow::bail!("backend refused {}", op.uid());
            }
            Ok(AppliedOp {
                uid: op.uid(),
                type_name: op.type_name().clone(),
                backend_id: Some(BackendId::Int(op.uid().as_u128() as u64)),
                adopted: false,
            })
        }

        fn is_retryable(&self, _err: &anyhow::Error) -> bool {
            false
        }
    }

    struct JournalingAdapter(RefusingDriver);

    impl JournalingAdapter {
        fn apply(
            &mut self,
            ops: &[Op],
            journal: Option<&JournalSpec>,
        ) -> anyhow::Result<ApplyReport> {
            let creates_updates: Vec<Op> = ops
                .iter()
                .filter(|op| !matches!(op, Op::Delete { .. }))
                .cloned()
                .collect();
            let runtime = tokio::runtime::Builder::new_current_thread().build()?;
            runtime.block_on(async {
                let (result, previously_applied_count, journal) =
                    apply_non_delete_with_requested_journal(journal, &creates_updates, &mut self.0)
                        .await?;
                journal.finish().await?;
                Ok(ApplyReport {
                    applied: result.applied,
                    resumed: result.resumed,
                    previously_applied_count,
                    ..ApplyReport::default()
                })
            })
        }
    }

    impl ExternalAdapter for JournalingAdapter {
        type Error = anyhow::Error;
        type Config = Value;
        const CHECK_SETUP_KEYS: bool = false;

        fn setup(&mut self, _configuration: Value) -> anyhow::Result<()> {
            Ok(())
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> anyhow::Result<Vec<ExternalObject>> {
            Ok(Vec::new())
        }

        fn write(
            &mut self,
            _schema: &Schema,
            ops: &[Op],
            _state: &StateData,
        ) -> anyhow::Result<ApplyReport> {
            self.apply(ops, None)
        }

        fn write_journaled(
            &mut self,
            _schema: &Schema,
            ops: &[Op],
            _state: &StateData,
            journal: &JournalSpec,
        ) -> Option<anyhow::Result<ApplyReport>> {
            Some(self.apply(ops, Some(journal)))
        }

        fn capabilities(&mut self) -> ExternalCapabilities {
            ExternalCapabilities {
                journal: true,
                ..Default::default()
            }
        }
    }

    fn create(n: u128) -> Op {
        Op::Create {
            uid: Uid::from_u128(n),
            type_name: TypeName::new("dcim.site"),
            desired: Object {
                uid: Uid::from_u128(n),
                type_name: TypeName::new("dcim.site"),
                key: Key::default(),
                attrs: Default::default(),
                source: None,
            },
        }
    }

    fn write_through(fail: Option<Uid>, journal: &JournalSpec) -> ExternalResponse<ApplyReport> {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Write {
                schema: Schema::default(),
                ops: vec![create(1), create(2)],
                state: StateData::default(),
                journal: Some(journal.clone()),
            },
        };
        let request = serde_json::to_vec(&envelope).unwrap();
        let mut response = Vec::new();
        let adapter = JournalingAdapter(RefusingDriver { fail });
        run_external_adapter(adapter, (request.as_slice(), &mut response)).unwrap();
        serde_json::from_slice(&response).unwrap()
    }

    #[test]
    fn a_journaling_adapter_resumes_from_the_journal_the_request_names() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("external-1a2b3c4d_journal_7.yaml");
        let journal = JournalSpec::File { path: path.clone() };

        let failed = write_through(Some(Uid::from_u128(2)), &journal);
        let error = failed.error.unwrap();
        assert!(error.contains("apply stopped after 1 of 2"), "{error}");
        assert!(path.is_file(), "the interrupted run keeps its journal");

        let resumed = write_through(None, &journal).result.unwrap();
        assert_eq!(resumed.previously_applied_count, Some(1));
        assert_eq!(
            resumed.resumed.iter().map(|op| op.uid).collect::<Vec<_>>(),
            vec![Uid::from_u128(1)]
        );
        assert_eq!(
            resumed.applied.iter().map(|op| op.uid).collect::<Vec<_>>(),
            vec![Uid::from_u128(2)]
        );
        assert!(!path.exists(), "a finished write removes its journal");
    }

    type Calls = Rc<RefCell<Vec<&'static str>>>;

    /// records the write methods the sdk calls, and reports `journal` when told to.
    /// it keeps the default `write_journaled`.
    struct WriteRecorder {
        journal: bool,
        calls: Calls,
    }

    impl WriteRecorder {
        fn new(journal: bool, calls: &Calls) -> Self {
            Self {
                journal,
                calls: Rc::clone(calls),
            }
        }
    }

    impl ExternalAdapter for WriteRecorder {
        type Error = String;
        type Config = Value;
        const CHECK_SETUP_KEYS: bool = false;

        fn setup(&mut self, _configuration: Value) -> Result<(), String> {
            Ok(())
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> Result<Vec<ExternalObject>, String> {
            Ok(Vec::new())
        }

        fn write(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
        ) -> Result<ApplyReport, String> {
            self.calls.borrow_mut().push("write");
            Ok(ApplyReport::default())
        }

        fn capabilities(&mut self) -> ExternalCapabilities {
            ExternalCapabilities {
                journal: self.journal,
                ..Default::default()
            }
        }
    }

    /// a [`WriteRecorder`] that overrides `write_journaled`.
    struct JournaledWriteRecorder(WriteRecorder);

    impl ExternalAdapter for JournaledWriteRecorder {
        type Error = String;
        type Config = Value;
        const CHECK_SETUP_KEYS: bool = false;

        fn setup(&mut self, configuration: Value) -> Result<(), String> {
            self.0.setup(configuration)
        }

        fn read(
            &mut self,
            schema: &Schema,
            types: &[TypeName],
            state: &StateData,
        ) -> Result<Vec<ExternalObject>, String> {
            self.0.read(schema, types, state)
        }

        fn write(
            &mut self,
            schema: &Schema,
            ops: &[Op],
            state: &StateData,
        ) -> Result<ApplyReport, String> {
            self.0.write(schema, ops, state)
        }

        fn write_journaled(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
            _journal: &JournalSpec,
        ) -> Option<Result<ApplyReport, String>> {
            self.0.calls.borrow_mut().push("write_journaled");
            Some(Ok(ApplyReport::default()))
        }

        fn capabilities(&mut self) -> ExternalCapabilities {
            self.0.capabilities()
        }
    }

    /// sends `adapter` a write that names `journal`, if any, and returns its response.
    fn dispatch_write(
        adapter: impl ExternalAdapter,
        journal: Option<JournalSpec>,
    ) -> ExternalResponse<ApplyReport> {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Write {
                schema: Schema::default(),
                ops: vec![create(1)],
                state: StateData::default(),
                journal,
            },
        };
        let request = serde_json::to_vec(&envelope).unwrap();
        let mut response = Vec::new();
        run_external_adapter(adapter, (request.as_slice(), &mut response)).unwrap();
        serde_json::from_slice(&response).unwrap()
    }

    fn file_journal() -> JournalSpec {
        JournalSpec::File {
            path: "/work/.alembic/external-1a2b3c4d_journal_7.yaml".into(),
        }
    }

    #[test]
    fn a_write_without_a_journal_calls_write() {
        for reports_journal in [false, true] {
            let calls = Calls::default();
            let response = dispatch_write(WriteRecorder::new(reports_journal, &calls), None);
            assert!(response.ok, "{:?}", response.error);
            let response = dispatch_write(
                JournaledWriteRecorder(WriteRecorder::new(reports_journal, &calls)),
                None,
            );
            assert!(response.ok, "{:?}", response.error);
            assert_eq!(
                calls.take(),
                ["write", "write"],
                "reports journal: {reports_journal}"
            );
        }
    }

    #[test]
    fn a_journaled_write_calls_write_journaled_whatever_the_adapter_reports() {
        // a host that ignores capabilities may send a journal to an adapter that does
        // not report `journal`
        for reports_journal in [false, true] {
            let calls = Calls::default();
            let response = dispatch_write(
                JournaledWriteRecorder(WriteRecorder::new(reports_journal, &calls)),
                Some(file_journal()),
            );
            assert!(response.ok, "{:?}", response.error);
            assert_eq!(
                calls.take(),
                ["write_journaled"],
                "reports journal: {reports_journal}"
            );
        }
    }

    #[test]
    fn a_journaled_write_to_an_adapter_that_keeps_the_default_is_refused() {
        for reports_journal in [false, true] {
            let calls = Calls::default();
            let response = dispatch_write(
                WriteRecorder::new(reports_journal, &calls),
                Some(file_journal()),
            );
            assert!(!response.ok, "reports journal: {reports_journal}");
            let error = response.error.unwrap();
            assert!(error.contains("cannot keep the journal"), "{error}");
            let calls = calls.take();
            assert!(calls.is_empty(), "{calls:?}");
        }
    }

    #[test]
    fn an_adapter_that_reports_journal_but_keeps_the_default_refuses_a_journaled_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("external-1a2b3c4d_journal_7.yaml");
        let calls = Calls::default();
        let response = dispatch_write(
            WriteRecorder::new(true, &calls),
            Some(JournalSpec::File { path: path.clone() }),
        );
        let calls = calls.take();
        assert!(!response.ok, "answered ok after calling {calls:?}");
        assert!(calls.is_empty(), "{calls:?}");
        assert!(!path.exists(), "a refused write leaves no journal");
    }

    /// sends `envelope` to a `TestExternalAdapter` over stdio and returns its response.
    fn send_to_test_adapter<T: serde::de::DeserializeOwned>(
        envelope: &ExternalEnvelope,
    ) -> ExternalResponse<T> {
        send_to_adapter(TestExternalAdapter::default(), envelope)
    }

    /// sends `envelope` to `adapter` over stdio and returns its response.
    fn send_to_adapter<A: ExternalAdapter + Send + 'static, T: serde::de::DeserializeOwned>(
        adapter: A,
        envelope: &ExternalEnvelope,
    ) -> ExternalResponse<T> {
        let (in_reader, mut in_writer) = std::io::pipe().unwrap();
        let (out_reader, out_writer) = std::io::pipe().unwrap();

        let t = std::thread::spawn(move || {
            assert!(run_external_adapter(adapter, (in_reader, out_writer)).is_ok());
        });

        writeln!(in_writer, "{}", serde_json::to_string(envelope).unwrap()).unwrap();
        drop(in_writer);

        let mut response = String::new();
        BufReader::new(out_reader).read_line(&mut response).unwrap();
        t.join().unwrap();
        serde_json::from_str(&response).unwrap()
    }

    #[test]
    fn external_adapter_communication_error() {
        // the 'Write' request is booby trapped on TestExternalAdapter
        let request = ExternalRequest::Write {
            schema: Default::default(),
            ops: vec![],
            state: Default::default(),
            journal: None,
        };
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request,
        };

        let response: ExternalResponse<ProvisionReport> = send_to_test_adapter(&envelope);
        assert_eq!(response.error.as_deref(), Some("unsupported operation"));
        assert!(!response.ok);
    }

    #[test]
    fn external_adapter_rejects_invalid_request() {
        let adapter = TestExternalAdapter::default();

        let (in_reader, mut in_writer) = std::io::pipe().unwrap();
        let (out_reader, out_writer) = std::io::pipe().unwrap();

        let t = std::thread::spawn(move || {
            assert!(run_external_adapter(adapter, (in_reader, out_writer)).is_ok());
        });

        writeln!(in_writer, "this is not json").unwrap();
        drop(in_writer);

        let mut response = String::new();
        BufReader::new(out_reader).read_line(&mut response).unwrap();

        let response: ExternalResponse<serde_json::Value> =
            serde_json::from_str(&response).unwrap();
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("invalid request"));

        t.join().unwrap();
    }

    #[test]
    fn external_adapter_rejects_unknown_extra_key() {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: json!({
                "extra": "I'm an extra string"
            }),
            request: ExternalRequest::Read {
                schema: Default::default(),
                types: vec![],
                state: Default::default(),
            },
        };

        let response: ExternalResponse<Vec<ExternalObject>> = send_to_test_adapter(&envelope);
        assert!(!response.ok);

        let error = response.error.unwrap();
        assert!(
            error.contains("invalid setup: unknown field `extra`"),
            "{error}"
        );
    }

    #[test]
    fn external_adapter_rejects_invalid_config_type() {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: json!({ "x": "I'm a string" }),
            request: ExternalRequest::Read {
                schema: Default::default(),
                types: vec![],
                state: Default::default(),
            },
        };

        let response: ExternalResponse<Vec<ExternalObject>> = send_to_test_adapter(&envelope);
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(
            error.contains("x: invalid type: string \"I'm a string\", expected i64"),
            "{error}"
        );
    }

    struct RequiredKeyAdapter;

    #[derive(Debug, serde::Deserialize)]
    struct RequiredKeyConfig {
        #[allow(dead_code)]
        url: String,
    }

    impl ExternalAdapter for RequiredKeyAdapter {
        type Error = String;
        type Config = RequiredKeyConfig;

        fn setup(&mut self, _configuration: Self::Config) -> Result<(), Self::Error> {
            Ok(())
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> Result<Vec<ExternalObject>, Self::Error> {
            unreachable!()
        }

        fn write(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
        ) -> Result<ApplyReport, Self::Error> {
            unreachable!()
        }
    }

    #[test]
    fn external_adapter_with_misspelled_non_default_key() {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: json!({ "urll": "x" }),
            request: ExternalRequest::Capabilities,
        };

        let response: ExternalResponse<Value> = send_to_adapter(RequiredKeyAdapter, &envelope);
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(error.contains("unknown field `urll`"), "{error}");
        assert!(!error.contains("missing field"), "{error}");
    }

    fn read_with_setup(setup: Value) -> ExternalResponse<Vec<ExternalObject>> {
        send_to_test_adapter(&ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup,
            request: ExternalRequest::Read {
                schema: Default::default(),
                types: vec![],
                state: Default::default(),
            },
        })
    }

    #[test]
    fn external_adapter_hints_at_yaml11_booleans() {
        let response = read_with_setup(json!({ "yes_or_no": "Yes" }));
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(error.contains("yes_or_no: invalid type"), "{error}");
        assert!(error.contains("`Yes` is a YAML 1.1 boolean"), "{error}");
        assert!(error.contains("write `true` instead"), "{error}");
    }

    #[test]
    fn external_adapter_gives_no_yaml11_hint_for_other_strings() {
        let response = read_with_setup(json!({ "yes_or_no": "I'm a string" }));
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(error.contains("expected a boolean"), "{error}");
        assert!(!error.contains("YAML 1.1"), "{error}");
    }

    #[test]
    fn external_adapter_hints_only_at_the_failing_value() {
        let response = read_with_setup(json!({ "yes_or_no": "maybe", "name": "no" }));
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(!error.contains("YAML 1.1"), "{error}");
    }

    #[test]
    fn external_adapter_hints_at_nested_yaml11_booleans() {
        let response = read_with_setup(json!({ "tls": { "verify": "off" } }));
        assert!(!response.ok);
        let error = response.error.unwrap();
        assert!(error.contains("tls.verify: invalid type"), "{error}");
        assert!(error.contains("write `false` instead"), "{error}");
    }

    #[test]
    fn external_adapter_accepts_a_real_boolean() {
        let response = read_with_setup(json!({ "yes_or_no": false }));
        assert!(response.ok, "{:?}", response.error);
    }

    #[test]
    fn external_adapter_rejects_a_setup_that_is_not_a_mapping() {
        let response = read_with_setup(json!([5, true]));
        assert!(!response.ok);
        assert_eq!(
            response.error.as_deref(),
            Some("invalid setup: expected a mapping of configuration keys")
        );
    }

    #[test]
    fn external_adapter_outdated() {
        let request = ExternalRequest::EnsureSchema {
            schema: Default::default(),
        };
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION + 1,
            setup: Default::default(),
            request,
        };

        let response: ExternalResponse<ProvisionReport> = send_to_test_adapter(&envelope);
        assert_eq!(
            response.error,
            Some(format!(
                "unsupported protocol version {} (expected {})",
                EXTERNAL_PROTOCOL_VERSION + 1,
                EXTERNAL_PROTOCOL_VERSION
            ))
        );
        assert!(!response.ok);
    }

    #[test]
    fn external_adapter_configuration() {
        let request = ExternalRequest::Read {
            schema: Default::default(),
            types: vec![],
            state: Default::default(),
        };
        const MAGIC_NUMBER: usize = 13;

        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: json!({ "x": MAGIC_NUMBER }),
            request,
        };

        let response: ExternalResponse<Vec<ExternalObject>> = send_to_test_adapter(&envelope);
        assert!(response.ok);
        assert_eq!(response.result.unwrap().len(), MAGIC_NUMBER,);
    }

    #[test]
    fn capabilities_role_wire_shape() {
        // the wire contract for the capabilities result: a lowercase role string,
        // defaulting to the full read+write role when omitted.
        let value = serde_json::to_value(ExternalCapabilities {
            role: ExternalRole::Emitter,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(value, json!({"role": "emitter"}));

        let empty: ExternalCapabilities = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty.role, ExternalRole::Adapter);

        // an unknown role is a deserialization error; the host maps it to the
        // default role rather than failing construction.
        assert!(
            serde_json::from_value::<ExternalCapabilities>(json!({"role": "frobnicator"})).is_err()
        );
    }

    #[test]
    fn capabilities_journal_wire_shape() {
        // `journal` is left out when false, so a host that does not know the key still
        // reads the answer of an adapter that does not journal.
        let round_trip = |answer: Value| {
            let capabilities: ExternalCapabilities = serde_json::from_value(answer).unwrap();
            serde_json::to_value(capabilities).unwrap()
        };
        assert_eq!(
            round_trip(json!({"role": "emitter", "journal": true})),
            json!({"role": "emitter", "journal": true})
        );
        assert_eq!(
            round_trip(json!({"role": "emitter", "journal": false})),
            json!({"role": "emitter"})
        );
        assert_eq!(
            round_trip(json!({"role": "emitter"})),
            json!({"role": "emitter"})
        );
        assert_eq!(
            serde_json::to_value(ExternalCapabilities::default()).unwrap(),
            json!({"role": "adapter"})
        );
        assert!(serde_json::from_value::<ExternalCapabilities>(json!({"journal": "yes"})).is_err());
    }

    fn capabilities_over_stdio<A: ExternalAdapter + Send + 'static>(
        adapter: A,
    ) -> ExternalResponse<ExternalCapabilities> {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Capabilities,
        };
        send_to_adapter(adapter, &envelope)
    }

    #[test]
    fn capabilities_defaults_to_the_adapter_role() {
        // TestExternalAdapter does not override capabilities, so the sdk answers
        // for it with the full read+write role.
        let response = capabilities_over_stdio(TestExternalAdapter::default());
        assert!(response.ok);
        assert_eq!(response.result.unwrap().role, ExternalRole::Adapter);
    }

    #[test]
    fn capabilities_override_reports_the_emitter_role() {
        // the one-line override an emit-only adapter ships.
        #[derive(Default)]
        struct EmitOnly;
        impl ExternalAdapter for EmitOnly {
            type Error = anyhow::Error;
            type Config = Value;
            const CHECK_SETUP_KEYS: bool = false;

            fn setup(&mut self, _configuration: Value) -> anyhow::Result<()> {
                Ok(())
            }
            fn read(
                &mut self,
                _schema: &Schema,
                _types: &[TypeName],
                _state: &StateData,
            ) -> anyhow::Result<Vec<ExternalObject>> {
                Err(anyhow::anyhow!("read is not supported"))
            }
            fn write(
                &mut self,
                _schema: &Schema,
                _ops: &[Op],
                _state: &StateData,
            ) -> anyhow::Result<ApplyReport> {
                Ok(ApplyReport::default())
            }
            fn capabilities(&mut self) -> ExternalCapabilities {
                ExternalCapabilities {
                    role: ExternalRole::Emitter,
                    ..Default::default()
                }
            }
        }

        let response = capabilities_over_stdio(EmitOnly);
        assert!(response.ok);
        assert_eq!(response.result.unwrap().role, ExternalRole::Emitter);
    }

    #[derive(Debug, Default)]
    struct TestExternalAdapterWithFlatten;

    impl ExternalAdapter for TestExternalAdapterWithFlatten {
        type Error = String;
        type Config = TestConfigWithFlatten;

        fn setup(&mut self, _configuration: Self::Config) -> Result<(), Self::Error> {
            Ok(())
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> Result<Vec<ExternalObject>, Self::Error> {
            unreachable!()
        }

        fn write(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
        ) -> Result<ApplyReport, Self::Error> {
            unreachable!()
        }
    }

    #[derive(Default, Debug, serde::Deserialize)]
    struct Point {
        #[allow(dead_code)]
        x: i64,
        #[allow(dead_code)]
        y: i64,
    }

    #[derive(Debug, serde::Deserialize)]
    struct TestConfigWithFlatten {
        #[allow(dead_code)]
        #[serde(default, flatten)]
        point: Point,
    }

    #[test]
    fn fields_for_flattened_struct() {
        let fields = struct_fields::<TestConfigWithFlatten>();
        assert_eq!(fields, None);
    }

    #[test]
    fn fields_for_non_flattened_struct() {
        let fields = struct_fields::<TestConfig>();
        assert!(fields.is_some());
    }

    #[test]
    fn error_when_external_adapter_config_has_no_fields() {
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: json!({ "x": 1, "y": 2 }),
            request: ExternalRequest::Capabilities,
        };
        let external_response: ExternalResponse<ExternalCapabilities> =
            send_to_adapter(TestExternalAdapterWithFlatten, &envelope);

        assert!(!external_response.ok);
        assert!(external_response.error.is_some());
        assert!(external_response
            .error
            .unwrap()
            .contains("adapter `Config` is not a plain struct; set `CHECK_SETUP_KEYS = false`"));
    }

    #[derive(Debug, Default)]
    struct TestExternalAdapterWithValueConfig {
        expected_setup_value: serde_json::Value,
    }

    impl ExternalAdapter for TestExternalAdapterWithValueConfig {
        type Error = String;
        type Config = serde_json::Value;

        const CHECK_SETUP_KEYS: bool = false;

        fn setup(&mut self, configuration: Self::Config) -> Result<(), Self::Error> {
            if configuration == self.expected_setup_value {
                Ok(())
            } else {
                Err(format!("invalid configuration value: {}", configuration))
            }
        }

        fn read(
            &mut self,
            _schema: &Schema,
            _types: &[TypeName],
            _state: &StateData,
        ) -> Result<Vec<ExternalObject>, Self::Error> {
            unreachable!()
        }

        fn write(
            &mut self,
            _schema: &Schema,
            _ops: &[Op],
            _state: &StateData,
        ) -> Result<ApplyReport, Self::Error> {
            unreachable!()
        }
    }

    #[test]
    fn value_config_with_check_turned_off_receives_setup() {
        let setup = json!({ "x": 123, "s": "foo" });
        let adapter = TestExternalAdapterWithValueConfig {
            expected_setup_value: setup.clone(),
        };
        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup,
            request: ExternalRequest::Capabilities,
        };
        let external_response: ExternalResponse<ExternalCapabilities> =
            send_to_adapter(adapter, &envelope);

        assert!(external_response.ok);
    }

    #[test]
    fn emitter_without_read_refuses_a_read() {
        // the default `read` panics, so an answer at all shows the sdk refused the
        // read without calling it.
        struct EmitOnly;
        impl ExternalAdapter for EmitOnly {
            type Error = anyhow::Error;
            type Config = Value;
            const CHECK_SETUP_KEYS: bool = false;

            fn setup(&mut self, _configuration: Value) -> anyhow::Result<()> {
                Ok(())
            }
            fn write(
                &mut self,
                _schema: &Schema,
                _ops: &[Op],
                _state: &StateData,
            ) -> anyhow::Result<ApplyReport> {
                Ok(ApplyReport::default())
            }
            fn capabilities(&mut self) -> ExternalCapabilities {
                ExternalCapabilities {
                    role: ExternalRole::Emitter,
                    ..Default::default()
                }
            }
        }

        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Read {
                schema: Default::default(),
                types: vec![],
                state: Default::default(),
            },
        };
        let response: ExternalResponse<Vec<ExternalObject>> = send_to_adapter(EmitOnly, &envelope);
        assert!(!response.ok);
        assert!(response.result.is_none());
        assert_eq!(
            response.error.as_deref(),
            Some("this adapter is write-only; it cannot observe state")
        );
    }

    #[test]
    #[should_panic(
        expected = "this adapter does not implement read; a write-only adapter reports the emitter role"
    )]
    fn adapter_without_read_panics_on_a_read() {
        // it keeps the default `adapter` role, so the sdk calls the default `read`.
        struct NoRead;
        impl ExternalAdapter for NoRead {
            type Error = anyhow::Error;
            type Config = Value;
            const CHECK_SETUP_KEYS: bool = false;

            fn setup(&mut self, _configuration: Value) -> anyhow::Result<()> {
                Ok(())
            }
            fn write(
                &mut self,
                _schema: &Schema,
                _ops: &[Op],
                _state: &StateData,
            ) -> anyhow::Result<ApplyReport> {
                Ok(ApplyReport::default())
            }
        }

        let envelope = ExternalEnvelope {
            version: EXTERNAL_PROTOCOL_VERSION,
            setup: Default::default(),
            request: ExternalRequest::Read {
                schema: Default::default(),
                types: vec![],
                state: Default::default(),
            },
        };
        let input = serde_json::to_vec(&envelope).unwrap();
        run_external_adapter(NoRead, (input.as_slice(), std::io::sink())).unwrap();
    }
}
