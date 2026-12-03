use alembic_adapter_sdk::alembic_external_main;
use alembic_adapter_sdk::{ApplyReport, ExternalAdapter, ExternalObject, Op, StateData};
use alembic_core::{Schema, TypeName};
use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::path::PathBuf;

alembic_external_main!(ObservedObjectsAdapter::default());

/// the backend config's `setup:` block: `objects` names a json file holding the
/// observed objects, as an array in `read`'s wire format.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedObjectsConfig {
    objects: PathBuf,
}

/// observes the objects its setup names and refuses every write. schema and
/// capabilities keep the sdk defaults: nothing to provision, the `adapter` role.
#[derive(Debug, Default)]
pub struct ObservedObjectsAdapter {
    objects: PathBuf,
}

impl ExternalAdapter for ObservedObjectsAdapter {
    type Error = anyhow::Error;
    type Config = ObservedObjectsConfig;

    fn setup(&mut self, configuration: ObservedObjectsConfig) -> Result<()> {
        self.objects = configuration.objects;
        Ok(())
    }

    fn read(
        &mut self,
        _schema: &Schema,
        _types: &[TypeName],
        _state: &StateData,
    ) -> Result<Vec<ExternalObject>> {
        let data = std::fs::read_to_string(&self.objects)
            .with_context(|| format!("read {}", self.objects.display()))?;
        serde_json::from_str(&data).with_context(|| format!("parse {}", self.objects.display()))
    }

    fn write(&mut self, _schema: &Schema, _ops: &[Op], _state: &StateData) -> Result<ApplyReport> {
        bail!("unsupported")
    }
}
