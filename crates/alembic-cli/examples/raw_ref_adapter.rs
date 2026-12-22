use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{
    ApplyReport, BackendId, ExternalAdapter, ExternalCapabilities, ExternalRole, Op, StateData,
};
use alembic_core::{JsonMap, Observed, Schema, Type, TypeName};
use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::BTreeMap;

alembic_external_main!(RawRefAdapter::default());

/// the backend `ref_chain_adapter` reads, with the site left out of the read:
/// the device's `site` names a backend id no object returned answers to. the
/// schema decides what that costs, by whether `site` is in the device's key.
#[derive(Debug, Default)]
pub struct RawRefAdapter {}

fn rows() -> Vec<(&'static str, u64, serde_json::Value)> {
    vec![
        ("dcim.device", 2, json!({ "site": 1, "name": "leaf01" })),
        ("dcim.interface", 3, json!({ "device": 2, "name": "eth0" })),
    ]
}

/// one row as the read returns it, each field typed as `schema` declares it.
fn observed(
    schema: &Schema,
    type_name: &str,
    backend_id: u64,
    row: serde_json::Value,
) -> Result<Observed> {
    let type_schema = schema
        .types
        .get(type_name)
        .ok_or_else(|| anyhow!("{type_name} is not declared"))?;
    let serde_json::Value::Object(row) = row else {
        return Err(anyhow!("a {type_name} row is not an object"));
    };
    let row: JsonMap = row.into_iter().collect::<BTreeMap<_, _>>().into();
    Ok(Observed::read(
        &Type::of(type_name, type_schema),
        type_schema,
        Some(BackendId::Int(backend_id)),
        &row,
    ))
}

impl ExternalAdapter for RawRefAdapter {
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
        _state: &StateData,
    ) -> Result<Vec<Observed>> {
        rows()
            .into_iter()
            .map(|(type_name, backend_id, row)| observed(schema, type_name, backend_id, row))
            .collect()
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
