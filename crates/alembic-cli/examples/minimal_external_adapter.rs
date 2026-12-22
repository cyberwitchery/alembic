use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{ApplyReport, ExternalAdapter, Op, StateData};
use alembic_core::{Observed, Schema, TypeName};
use anyhow::Result;

alembic_external_main!(MinimalAdapter::default());

#[derive(Debug, Default)]
pub struct MinimalAdapter {}

impl MinimalAdapter {}

impl ExternalAdapter for MinimalAdapter {
    type Error = anyhow::Error;
    type Config = serde_json::Value;
    const CHECK_SETUP_KEYS: bool = false;

    fn setup(&mut self, _configuration: serde_json::Value) -> Result<()> {
        Ok(())
    }

    fn read(
        &mut self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateData,
    ) -> Result<Vec<Observed>> {
        Ok(vec![])
    }

    fn write(&mut self, _schema: &Schema, _ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        Ok(ApplyReport::default())
    }
}
