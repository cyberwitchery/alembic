use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{
    ApplyReport, BackendId, ExternalAdapter, ExternalCapabilities, ExternalObject, ExternalRole,
    Op, StateData, StateMappings,
};
use alembic_core::{JsonMap, Schema, TypeName};
use alembic_engine::{
    build_key_from_schema, normalize_attrs_refs, resolve_ref_keyed_identity, RawNode,
};
use anyhow::{anyhow, Result};
use serde_json::json;

alembic_external_main!(RefChainAdapter::default());

/// a backend holding a site, a device keyed on a ref to it, and an interface
/// keyed on a ref to the device, with every ref stored as a backend id. reads
/// resolve those ids through the engine's `resolve_ref_keyed_identity`, like
/// the built-in adapters do.
#[derive(Debug, Default)]
pub struct RefChainAdapter {}

/// appends each read to `$REF_CHAIN_ADAPTER_LOG`, so a test can count them; a
/// no-op when the variable is unset.
fn record(method: &str) {
    use std::io::Write;
    let Ok(path) = std::env::var("REF_CHAIN_ADAPTER_LOG") else {
        return;
    };
    if let Ok(mut log) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(log, "{method}");
    }
}

fn rows() -> Vec<(&'static str, u64, serde_json::Value)> {
    vec![
        ("dcim.site", 1, json!({ "slug": "fra1", "name": "FRA1" })),
        ("dcim.device", 2, json!({ "site": 1, "name": "leaf01" })),
        ("dcim.interface", 3, json!({ "device": 2, "name": "eth0" })),
    ]
}

fn attrs_of(value: serde_json::Value) -> JsonMap {
    let serde_json::Value::Object(map) = value else {
        unreachable!("rows are objects");
    };
    map.into_iter()
        .collect::<std::collections::BTreeMap<_, _>>()
        .into()
}

impl ExternalAdapter for RefChainAdapter {
    type Error = anyhow::Error;
    type Config = serde_json::Value;
    const CHECK_SETUP_KEYS: bool = false;

    fn setup(&mut self, _configuration: serde_json::Value) -> Result<()> {
        Ok(())
    }

    fn read(
        &mut self,
        schema: &Schema,
        _types: &[TypeName],
        state: &StateData,
    ) -> Result<Vec<ExternalObject>> {
        record("read");
        let by_type = state.mappings.iter().map(|(type_name, ids)| {
            let uids = ids.iter().map(|(uid, id)| (id.clone(), *uid)).collect();
            (type_name.to_string(), uids)
        });
        let mut mappings = StateMappings::from_by_type(by_type.collect());

        let raw: Vec<RawNode> = rows()
            .into_iter()
            .map(|(type_name, backend_id, attrs)| RawNode {
                type_name: TypeName::new(type_name),
                backend_id: BackendId::Int(backend_id),
                attrs: attrs_of(attrs),
            })
            .collect();

        Ok(resolve_ref_keyed_identity(
            &raw,
            schema,
            &mut mappings,
            |node, type_schema, mappings| normalize_attrs_refs(&node.attrs, type_schema, mappings),
            |node, type_schema, attrs| {
                build_key_from_schema(type_schema, attrs)
                    .map_err(|err| anyhow!("build key for {}: {err}", node.type_name))
            },
        )?
        .into_iter()
        .map(|object| ExternalObject {
            type_name: object.type_name,
            key: object.key,
            attrs: object.attrs,
            backend_id: object.backend_id,
        })
        .collect())
    }

    fn write(&mut self, _schema: &Schema, _ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        Err(anyhow!("read-only"))
    }

    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities {
            role: ExternalRole::Observer,
            ..Default::default()
        }
    }
}
