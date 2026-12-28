use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{
    AppliedOp, ApplyReport, Consequence, ExternalAdapter, ExternalCapabilities, ExternalObject, Op,
    OpRef, StateData,
};
use alembic_core::{Schema, TypeName};
use anyhow::Result;

alembic_external_main!(AppliedOpsAdapter::default());

#[derive(Debug, Default)]
pub struct AppliedOpsAdapter {}

impl ExternalAdapter for AppliedOpsAdapter {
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
    ) -> Result<Vec<ExternalObject>> {
        Ok(vec![])
    }

    // reports back every op it was handed, so `applied N operations` counts what
    // actually reached the backend.
    fn write(&mut self, _schema: &Schema, ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        Ok(ApplyReport {
            applied: ops
                .iter()
                .map(|op| AppliedOp {
                    uid: op.uid(),
                    type_name: op.type_name().clone(),
                    backend_id: None,
                    adopted: false,
                })
                .collect(),
            ..ApplyReport::default()
        })
    }

    fn preview_write(
        &mut self,
        _schema: &Schema,
        ops: &[Op],
        _state: &StateData,
    ) -> Result<Vec<Consequence>> {
        Ok(vec![Consequence {
            message: "restarts every service on the backend".to_string(),
            ops: ops.iter().map(OpRef::from).collect(),
        }])
    }

    fn capabilities(&mut self) -> ExternalCapabilities {
        ExternalCapabilities {
            preview_write: true,
            ..ExternalCapabilities::default()
        }
    }
}
