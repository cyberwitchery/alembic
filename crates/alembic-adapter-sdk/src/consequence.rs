//! what applying a plan does beyond the ops it holds.

use crate::types::Op;
use alembic_core::{TypeName, Uid};
use serde::{Deserialize, Serialize};

/// one thing applying a plan does beyond its ops, such as a restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consequence {
    /// what happens, as `plan` prints it.
    pub message: String,
    /// the ops that cause it, or none when it follows from applying at all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ops: Vec<OpRef>,
}

/// names an op of the plan. an object the plan creates and then updates is one name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpRef {
    pub uid: Uid,
    pub type_name: TypeName,
}

impl From<&Op> for OpRef {
    fn from(op: &Op) -> Self {
        Self {
            uid: op.uid(),
            type_name: op.type_name().clone(),
        }
    }
}
