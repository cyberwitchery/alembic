use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{
    AppliedOp, ApplyReport, BackendId, ExternalAdapter, ExternalObject, Op, StateData,
};
use alembic_core::{Schema, TypeName};
use anyhow::Result;

alembic_external_main!(TwinAdapter::default());

#[derive(Debug, Default)]
pub struct TwinAdapter {}

impl ExternalAdapter for TwinAdapter {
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

    // answers a `dcim.site` create as having met an existing object of the same
    // key, as an adapter that adopts on a conflict would, and every other op as
    // created. ids count up from 101 in the order the ops arrive.
    fn write(&mut self, _schema: &Schema, ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        Ok(ApplyReport {
            applied: ops
                .iter()
                .zip(101..)
                .map(|(op, id)| AppliedOp {
                    uid: op.uid(),
                    type_name: op.type_name().clone(),
                    backend_id: Some(BackendId::Int(id)),
                    adopted: matches!(op, Op::Create { .. })
                        && op.type_name().as_str() == "dcim.site",
                })
                .collect(),
            ..ApplyReport::default()
        })
    }
}
