//! what applying a plan does beyond its ops, as the backend says at plan time.

use crate::drift::{DriftConsequence, DriftEntry};
use crate::plan_view::MAX_LISTED;
use crate::planner::sort_ops_for_apply;
use crate::pretty_printing::bullet_list;
use crate::state::StateStore;
use crate::types::{Emitter, Plan};
use alembic_adapter_sdk::{Consequence, Op, OpRef};
use alembic_core::{key_string, Key};
use anyhow::{anyhow, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// ask the backend what applying `plan` does beyond its ops, which go over as the
/// apply sends them.
pub(crate) async fn preview_write(
    emitter: &dyn Emitter,
    plan: &Plan,
    state: &StateStore,
) -> Result<Vec<Consequence>> {
    let ops = sort_ops_for_apply(&plan.ops, &plan.schema);
    let consequences = emitter
        .preview_write(&plan.schema, &ops, state)
        .await
        .context("the backend could not say what applying this plan does beyond its ops")?;
    guard_consequences(&consequences, &ops)?;
    Ok(consequences)
}

/// refuse a `preview_write` answer that holds an entry without a message, or one that
/// names an op `ops` does not hold.
pub fn guard_consequences(consequences: &[Consequence], ops: &[Op]) -> Result<()> {
    if consequences.iter().any(|c| c.message.trim().is_empty()) {
        return Err(anyhow!(
            "the backend reported a consequence of applying this plan without saying what it is"
        ));
    }
    let planned: BTreeSet<OpRef> = ops.iter().map(OpRef::from).collect();
    let stray: Vec<String> = consequences
        .iter()
        .flat_map(|consequence| &consequence.ops)
        .filter(|op| !planned.contains(op))
        .map(|op| format!("{} {}", op.type_name, op.uid))
        .collect();
    if stray.is_empty() {
        return Ok(());
    }
    Err(anyhow!(
        "the backend reported consequences of ops this plan does not hold:\n{}",
        bullet_list(&stray)
    ))
}

/// the plan's consequences, each op named once by its type and key.
pub(crate) fn consequences_by_key(plan: &Plan) -> Vec<DriftConsequence> {
    let keys: BTreeMap<OpRef, &Key> = plan
        .ops
        .iter()
        .map(|op| match op {
            Op::Create { desired, .. } | Op::Update { desired, .. } => {
                (OpRef::from(op), &desired.key)
            }
            Op::Delete { key, .. } => (OpRef::from(op), key),
        })
        .collect();
    let by_key = |consequence: &Consequence| {
        // an object created and then updated has two ops under one name.
        let mut named = BTreeSet::new();
        let ops = consequence.ops.iter().filter(|op| named.insert(*op));
        DriftConsequence {
            message: consequence.message.clone(),
            // `guard_consequences` let no op through that the plan does not hold.
            ops: ops
                .filter_map(|op| {
                    keys.get(op).map(|key| DriftEntry {
                        type_name: op.type_name.clone(),
                        key: (*key).clone(),
                    })
                })
                .collect(),
        }
    };
    let summary = plan.summary.iter();
    summary
        .flat_map(|summary| &summary.consequences)
        .map(by_key)
        .collect()
}

/// the block `plan` and the drift report end with; nothing when there is nothing to say.
pub(crate) fn write_consequences(
    out: &mut impl fmt::Write,
    consequences: &[DriftConsequence],
) -> fmt::Result {
    if consequences.is_empty() {
        return Ok(());
    }
    write!(out, "\n\nconsequences:")?;
    for DriftConsequence { message, ops } in consequences {
        write!(out, "\n  {}", message.trim_end().replace('\n', "\n  "))?;
        for op in ops.iter().take(MAX_LISTED) {
            write!(out, "\n    {} {}", op.type_name, key_string(&op.key))?;
        }
        if ops.len() > MAX_LISTED {
            write!(out, "\n    ... and {} more", ops.len() - MAX_LISTED)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::plan_view::MAX_LISTED;
    use crate::{render_plan, DriftReport, Plan};
    use alembic_adapter_sdk::{Consequence, Op, OpRef};
    use alembic_core::{Key, Object, Schema, TypeName, Uid};
    use serde_json::json;
    use std::collections::BTreeMap;

    fn key(name: &str) -> Key {
        Key::from(BTreeMap::from([("name".to_string(), json!(name))]))
    }

    fn device(n: u128) -> Object {
        Object::new(
            Uid::from_u128(n),
            TypeName::new("dcim.device"),
            key(&format!("leaf{n:02}")),
            Default::default(),
        )
        .unwrap()
    }

    fn create(n: u128) -> Op {
        Op::Create {
            uid: Uid::from_u128(n),
            type_name: TypeName::new("dcim.device"),
            desired: device(n),
        }
    }

    /// a plan holding `ops`, all of which cause a restart, and a reload none causes.
    fn plan_with(ops: Vec<Op>) -> Plan {
        let restart = Consequence {
            message: "restarts every service on the backend\nand drops its sessions".to_string(),
            ops: ops.iter().map(OpRef::from).collect(),
        };
        let reload = Consequence {
            message: "reloads the config".to_string(),
            ops: vec![],
        };
        let mut plan = Plan {
            schema: Schema::default(),
            ops,
            summary: None,
            schema_preview: None,
            effects: None,
            adopt_by_key: None,
        };
        let mut summary = plan.summary();
        summary.consequences = vec![restart, reload];
        plan.summary = Some(summary);
        plan
    }

    #[test]
    fn plan_and_drift_report_end_with_the_same_block() {
        let update = |n| Op::Update {
            uid: Uid::from_u128(n),
            type_name: TypeName::new("dcim.device"),
            desired: device(n),
            changes: vec![],
            backend_id: None,
        };
        // leaf01 is created and then updated, to set a ref the create left out: two
        // ops, one object, one line. leaf02 is only updated.
        let plan = plan_with(vec![
            create(1),
            update(1),
            update(2),
            Op::Delete {
                uid: Uid::from_u128(3),
                type_name: TypeName::new("dcim.site"),
                key: key("fra1"),
                backend_id: None,
                refs: Default::default(),
            },
        ]);
        let block = "\n\nconsequences:\n  \
                     restarts every service on the backend\n  \
                     and drops its sessions\n    \
                     dcim.device {\"name\":\"leaf01\"}\n    \
                     dcim.device {\"name\":\"leaf02\"}\n    \
                     dcim.site {\"name\":\"fra1\"}\n  \
                     reloads the config";
        let rendered = render_plan(&plan);
        assert!(rendered.ends_with(block), "{rendered}");

        let report = DriftReport::from_plan(&plan);
        assert!(report.to_string().ends_with(block), "{report}");
        assert_eq!(
            serde_json::to_value(&report).unwrap()["consequences"],
            json!([
                {
                    "message": "restarts every service on the backend\nand drops its sessions",
                    "ops": [
                        {"type_name": "dcim.device", "key": {"name": "leaf01"}},
                        {"type_name": "dcim.device", "key": {"name": "leaf02"}},
                        {"type_name": "dcim.site", "key": {"name": "fra1"}},
                    ],
                },
                {"message": "reloads the config"},
            ])
        );
    }

    #[test]
    fn a_consequence_is_no_drift() {
        let report = DriftReport::from_plan(&plan_with(vec![]));
        assert!(report.is_empty());
        assert_eq!(report.len(), 0);
        let text = report.to_string();
        assert!(text.starts_with("no drift"), "{text}");
        assert!(text.ends_with("\n  reloads the config"), "{text}");
    }

    #[test]
    fn a_plan_without_ops_still_ends_with_the_block() {
        let text = render_plan(&plan_with(vec![]));
        let block = "\n\nconsequences:\n  \
                     restarts every service on the backend\n  \
                     and drops its sessions\n  \
                     reloads the config";
        assert!(text.ends_with(block), "{text}");
    }

    #[test]
    fn a_long_list_of_ops_is_cut() {
        let ops = (0..MAX_LISTED as u128 + 5).map(create).collect();
        let text = render_plan(&plan_with(ops));
        let block = text.split_once("consequences:").unwrap().1;
        assert_eq!(block.matches("dcim.device").count(), MAX_LISTED);
        assert!(block.contains("\n    ... and 5 more\n"), "{block}");
    }
}
