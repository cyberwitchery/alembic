use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{
    ApplyReport, ExternalAdapter, ExternalCapabilities, ExternalRole, Op, StateData,
};
use alembic_core::Schema;
use anyhow::Result;

alembic_external_main!(EmitterRoleAdapter::default());

#[derive(Debug, Default)]
pub struct EmitterRoleAdapter {}

impl ExternalAdapter for EmitterRoleAdapter {
    type Error = anyhow::Error;
    type Config = serde_json::Value;
    const CHECK_SETUP_KEYS: bool = false;

    fn setup(&mut self, _configuration: serde_json::Value) -> Result<()> {
        Ok(())
    }

    fn write(&mut self, _schema: &Schema, _ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        Ok(ApplyReport::default())
    }

    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities {
            role: ExternalRole::Emitter,
            ..Default::default()
        }
    }
}
