//! diff and plan generation.

use crate::pretty_printing::bullet_list;
use crate::state::StateStore;
use crate::types::{Adoption, BootstrapReport, MatchSummary, ObservedState, Plan, PlanSummary};
use alembic_adapter_sdk::{FieldChange, Op};
use alembic_core::tree::Scope;
use alembic_core::{Fields, Node, Schema, Uid, Value};
use anyhow::{Context, Result};
use std::collections::{BTreeMap, BTreeSet};

/// build a deterministic plan from desired and observed state. `match_by_key`
/// gates the key fallback: off (--no-adopt), only state-known objects match,
/// so an unbound declared object plans as a create rather than converging
/// against a backend object the run refused to identify with. dereferencing an
/// ambiguous key is the one failure: alembic never picks among same-key
/// backend objects, so a desired object whose key several of them share is an
/// error naming every candidate. `scope` bounds what the inventory asserts
/// completeness over (`docs/inventory.md`): with one, delete candidates (and
/// so the drift report's `extra`, which is defined off them) are the observed
/// objects inside it; without one, every observed object of a declared type.
#[cfg(test)]
pub(crate) fn plan(
    desired: &[Node],
    observed: &ObservedState,
    state: &StateStore,
    schema: &alembic_core::Schema,
    scope: Option<&Scope>,
    allow_delete: bool,
    match_by_key: bool,
) -> Result<Plan> {
    build(
        desired,
        observed,
        state,
        schema,
        scope,
        allow_delete,
        match_by_key,
        true,
        &[],
    )
}

/// `plan` after bootstrap: an object the run adopted counts as a key match,
/// though its binding is in state by the time the planner reads it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_with_bootstrap(
    desired: &[Node],
    observed: &ObservedState,
    state: &StateStore,
    schema: &Schema,
    scope: Option<&Scope>,
    allow_delete: bool,
    match_by_key: bool,
    bootstrap: &BootstrapReport,
) -> Result<Plan> {
    build(
        desired,
        observed,
        state,
        schema,
        scope,
        allow_delete,
        match_by_key,
        true,
        &bootstrap.adoptions,
    )
}

/// `plan` for a write-only backend: every object a whole create. an emitter
/// writes all of them at once and resolves no ref against a backend, so a
/// reference cycle needs no deferred ref.
pub(crate) fn plan_whole_creates(
    desired: &[Node],
    state: &StateStore,
    schema: &alembic_core::Schema,
    scope: Option<&Scope>,
) -> Result<Plan> {
    let mut plan = build(
        desired,
        &ObservedState::default(),
        state,
        schema,
        scope,
        false,
        true,
        false,
        &[],
    )?;
    // an emitter observes nothing, so nothing was matched.
    if let Some(summary) = &mut plan.summary {
        summary.matching = None;
    }
    Ok(plan)
}

// `plan`'s seven arguments, the one switch only `plan_whole_creates` flips, and
// the adoptions only `plan_with_bootstrap` passes.
#[allow(clippy::too_many_arguments)]
fn build(
    desired: &[Node],
    observed: &ObservedState,
    state: &StateStore,
    schema: &alembic_core::Schema,
    scope: Option<&Scope>,
    allow_delete: bool,
    match_by_key: bool,
    defer_cycle_refs: bool,
    adoptions: &[Adoption],
) -> Result<Plan> {
    let adopted: BTreeSet<_> = adoptions
        .iter()
        .map(|a| (a.type_name.clone(), a.uid))
        .collect();
    let mut matching = MatchSummary::default();
    let mut ops = Vec::new();
    let mut matched = BTreeSet::new();

    let mut desired_sorted: Vec<(&Node, String)> = desired
        .iter()
        .map(|node| (node, node.key().to_string()))
        .collect();
    desired_sorted.sort_by(|(a, a_key), (b, b_key)| {
        (a.type_name().as_str(), a_key).cmp(&(b.type_name().as_str(), b_key))
    });

    for (object, key) in desired_sorted {
        let type_name = object.type_name();
        let state_match = state
            .backend_id(type_name.clone(), object.uid)
            .and_then(|id| observed.by_backend_id(type_name, &id));
        let by_state = state_match.is_some();
        let observed_object = match state_match {
            Some(found) => Some(found),
            None if match_by_key => observed
                .unique_by_key(type_name, &key)
                .with_context(|| format!("cannot match {type_name} {key} by key"))?,
            None => None,
        };

        if let Some(obs) = observed_object {
            if adopted.contains(&(type_name.clone(), object.uid)) {
                matching.by_key += 1;
                matching.adopted += 1;
            } else if by_state {
                matching.by_state += 1;
            } else {
                matching.by_key += 1;
            }
            let changes = diff_fields(&obs.node.fields, &object.fields);
            if !changes.is_empty() {
                ops.push(Op::Update {
                    uid: object.uid,
                    type_name: type_name.clone(),
                    desired: object.clone(),
                    changes,
                    backend_id: obs.backend_id.clone(),
                });
            }
            if let Some(backend_id) = &obs.backend_id {
                matched.insert((type_name.clone(), backend_id.clone()));
            }
        } else {
            matching.to_create += 1;
            ops.push(Op::Create {
                uid: object.uid,
                type_name: type_name.clone(),
                desired: object.clone(),
            });
        }
    }

    if allow_delete {
        for (type_name, backend_id, obs) in observed.backend_indexed() {
            if matched.contains(&(type_name.clone(), backend_id.clone())) {
                continue;
            }
            if let Some(scope) = scope {
                if !scope.contains(type_name.as_str(), &obs.node.fields) {
                    continue;
                }
            }
            let uid = obs.node.uid;
            let mut refs: BTreeSet<Uid> = obs.node.refs().map(|reference| reference.id).collect();
            refs.remove(&uid);
            ops.push(Op::Delete {
                uid,
                type_name: type_name.clone(),
                key: obs.node.key(),
                backend_id: Some(backend_id.clone()),
                refs,
            });
        }
    }

    if defer_cycle_refs {
        break_create_cycles(&mut ops);
    }
    ops.sort_by_cached_key(op_order_key);

    let mut plan = Plan {
        schema: schema.clone(),
        ops,
        summary: None,
        schema_preview: None,
        effects: None,
        adopt_by_key: None,
    };
    plan.summary = Some(PlanSummary {
        matching: Some(matching),
        ..plan.summary()
    });
    Ok(plan)
}

/// the fields `desired` holds that `existing` holds differently or not at
/// all. a field only the backend holds is left alone. both sides were read by
/// the field's type, so a value's spelling (`1`, `1.0`, `"1"` for an int) is
/// no difference.
fn diff_fields(existing: &Fields, desired: &Fields) -> Vec<FieldChange> {
    desired
        .iter()
        .filter_map(|(field, to)| {
            let from = existing.get(field).unwrap_or(&Value::Null);
            (from != to).then(|| FieldChange {
                field: field.clone(),
                from: from.clone(),
                to: to.clone(),
            })
        })
        .collect()
}

/// deterministic ordering key for a plan op: (type name, op weight, key string).
type OrderKey = (String, u8, String);

/// stable sort key for plan operations.
fn op_order_key(op: &Op) -> OrderKey {
    let (type_name, key, weight) = match op {
        Op::Create {
            type_name, desired, ..
        } => (type_name, desired.key().to_string(), 0u8),
        Op::Update {
            type_name, desired, ..
        } => (type_name, desired.key().to_string(), 1u8),
        Op::Delete { type_name, key, .. } => (type_name, key.to_string(), 2u8),
    };
    (type_name.as_str().to_string(), weight, key)
}

/// a create's dependency on another create in the same plan, and whether it can
/// wait: it can when every field carrying it is an optional non-key field, so the
/// create may go out without it and an update set it afterwards.
struct CreateDep {
    deferrable: bool,
    fields: BTreeSet<String>,
}

/// creates that reference each other in a cycle cannot be applied in any order:
/// each needs the others' backend ids first (netbox's device -> primary_ip4 ->
/// interface -> device). break every such cycle at a deferrable ref: the create
/// goes out without it, and an update for the same uid, with no backend id since
/// the object does not exist yet, sets it once the targets exist. a cycle held
/// together by key or required refs alone is left as it is.
fn break_create_cycles(ops: &mut Vec<Op>) {
    let creates: Vec<usize> = ops
        .iter()
        .enumerate()
        .filter(|(_, op)| matches!(op, Op::Create { .. }))
        .map(|(i, _)| i)
        .collect();
    let node_of: BTreeMap<Uid, usize> = creates
        .iter()
        .enumerate()
        .map(|(node, &i)| (ops[i].uid(), node))
        .collect();
    let mut deps: Vec<BTreeMap<usize, CreateDep>> = creates
        .iter()
        .map(|&i| create_deps(&ops[i], &node_of))
        .collect();

    let deferred = deferred_fields(&mut deps, &creates, ops);
    for (node, fields) in deferred {
        let Op::Create { desired, .. } = &mut ops[creates[node]] else {
            unreachable!("nodes are creates");
        };
        let full = desired.clone();
        let changes = fields
            .iter()
            .filter_map(|field| {
                desired.fields.remove(field).map(|to| FieldChange {
                    field: field.clone(),
                    from: Value::Null,
                    to,
                })
            })
            .collect();
        ops.push(Op::Update {
            uid: full.uid,
            type_name: full.type_name().clone(),
            desired: full,
            changes,
            backend_id: None,
        });
    }
}

/// the creates `op` references, by node, with the fields that carry each ref.
fn create_deps(op: &Op, node_of: &BTreeMap<Uid, usize>) -> BTreeMap<usize, CreateDep> {
    let mut deps: BTreeMap<usize, CreateDep> = BTreeMap::new();
    let Op::Create { desired, .. } = op else {
        return deps;
    };
    for (field, value) in &desired.fields {
        let deferrable = !desired.ty.is_key(field) && !desired.ty.requires(field);
        value.for_each_ref(&mut |reference| {
            if let Some(&node) = node_of.get(&reference.id) {
                let dep = deps.entry(node).or_insert(CreateDep {
                    deferrable: true,
                    fields: BTreeSet::new(),
                });
                dep.deferrable &= deferrable;
                dep.fields.insert(field.clone());
            }
        });
    }
    deps
}

/// walk the creates in dependency order. when the walk stalls, every node left
/// waits on a cycle; pick the first node, by plan order, that sits in a cycle and
/// can defer all its refs into it, drop those edges, and carry on. returns the
/// fields each chosen node defers.
fn deferred_fields(
    deps: &mut [BTreeMap<usize, CreateDep>],
    creates: &[usize],
    ops: &[Op],
) -> BTreeMap<usize, BTreeSet<String>> {
    let n = deps.len();
    let mut placed = vec![false; n];
    let mut deferred: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    loop {
        let mut progressed = true;
        while progressed {
            progressed = false;
            for node in 0..n {
                if !placed[node] && deps[node].keys().all(|&dep| placed[dep]) {
                    placed[node] = true;
                    progressed = true;
                }
            }
        }
        if placed.iter().all(|&p| p) {
            return deferred;
        }

        let next: Vec<Vec<usize>> = deps
            .iter()
            .map(|edges| edges.keys().copied().collect())
            .collect();
        let component = strongly_connected(&next, &placed);
        let candidate = (0..n)
            .filter(|&node| !placed[node])
            .filter(|&node| {
                let mut inner = deps[node]
                    .iter()
                    .filter(|(&dep, _)| component[dep] == component[node])
                    .peekable();
                inner.peek().is_some() && inner.all(|(_, dep)| dep.deferrable)
            })
            .min_by_key(|&node| op_order_key(&ops[creates[node]]));
        let Some(node) = candidate else {
            return deferred;
        };
        let inner: Vec<usize> = deps[node]
            .keys()
            .copied()
            .filter(|&dep| component[dep] == component[node])
            .collect();
        for dep in inner {
            if let Some(edge) = deps[node].remove(&dep) {
                deferred.entry(node).or_default().extend(edge.fields);
            }
        }
    }
}

/// strongly connected components among the unplaced nodes (iterative kosaraju),
/// as a component id per node, over the edges `next` gives for each node. placed
/// nodes get their own id each.
fn strongly_connected(next: &[Vec<usize>], placed: &[bool]) -> Vec<usize> {
    let n = next.len();
    let live = |node: usize| !placed[node];
    let mut reverse: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (node, edges) in next.iter().enumerate() {
        for &dep in edges {
            if live(node) && live(dep) {
                reverse[dep].push(node);
            }
        }
    }

    let mut visited = vec![false; n];
    let mut finished = Vec::with_capacity(n);
    for start in (0..n).filter(|&node| live(node)) {
        if visited[start] {
            continue;
        }
        visited[start] = true;
        let mut stack = vec![(start, next[start].clone())];
        while let Some((node, pending)) = stack.last_mut() {
            match pending.pop() {
                Some(node) if live(node) && !visited[node] => {
                    visited[node] = true;
                    stack.push((node, next[node].clone()));
                }
                Some(_) => {}
                None => {
                    finished.push(*node);
                    stack.pop();
                }
            }
        }
    }

    let mut component: Vec<usize> = (0..n).collect();
    let mut assigned = vec![false; n];
    for &root in finished.iter().rev() {
        if assigned[root] {
            continue;
        }
        assigned[root] = true;
        component[root] = root;
        let mut stack = vec![root];
        while let Some(node) = stack.pop() {
            for &prev in &reverse[node] {
                if !assigned[prev] {
                    assigned[prev] = true;
                    component[prev] = root;
                    stack.push(prev);
                }
            }
        }
    }
    component
}

/// the uids an op depends on. creates and updates draw them from the desired
/// fields; a delete from its key and the `refs` the planner recorded from the
/// object it deletes.
fn op_referenced_uids(op: &Op) -> BTreeSet<Uid> {
    match op {
        Op::Create { desired, .. } | Op::Update { desired, .. } => {
            desired.refs().map(|reference| reference.id).collect()
        }
        Op::Delete { key, refs, .. } => {
            let mut uids = refs.clone();
            for (_, value) in key.iter() {
                value.for_each_ref(&mut |reference| {
                    uids.insert(reference.id);
                });
            }
            uids
        }
    }
}

/// Kahn's algorithm, a level at a time: every node whose predecessors are placed
/// goes next, in `op_order_key` order, so no node in a level depends on another
/// and a level's ops of one type stay together for an adapter to batch.
/// `edges[a]` holds the nodes that must come *after* node `a`. it runs over the
/// graph's strongly connected components, so the nodes of a reference cycle go
/// together, in key order, once everything outside the cycle they depend on is
/// placed (the apply_retry fixpoint resolves the rest at apply time).
fn stable_toposort(ops: &[&Op], edges: &[BTreeSet<usize>]) -> Vec<usize> {
    let keys: Vec<OrderKey> = ops.iter().map(|&op| op_order_key(op)).collect();
    let by_key = |a: &usize, b: &usize| keys[*a].cmp(&keys[*b]).then(a.cmp(b));
    let next: Vec<Vec<usize>> = edges
        .iter()
        .map(|succs| succs.iter().copied().collect())
        .collect();
    let roots = strongly_connected(&next, &vec![false; ops.len()]);
    let mut ids: BTreeMap<usize, usize> = BTreeMap::new();
    let mut components: Vec<Vec<usize>> = Vec::new();
    let mut component_of = vec![0usize; ops.len()];
    for (i, root) in roots.into_iter().enumerate() {
        let c = *ids.entry(root).or_insert_with(|| {
            components.push(Vec::new());
            components.len() - 1
        });
        components[c].push(i);
        component_of[i] = c;
    }
    let mut successors = vec![BTreeSet::new(); components.len()];
    let mut indegree = vec![0usize; components.len()];
    for (a, succs) in edges.iter().enumerate() {
        for &b in succs {
            let (ca, cb) = (component_of[a], component_of[b]);
            if ca != cb && successors[ca].insert(cb) {
                indegree[cb] += 1;
            }
        }
    }

    let mut level: Vec<usize> = (0..components.len())
        .filter(|&c| indegree[c] == 0)
        .collect();
    let mut order = Vec::with_capacity(ops.len());
    while !level.is_empty() {
        let mut nodes: Vec<usize> = level
            .iter()
            .flat_map(|&c| components[c].iter().copied())
            .collect();
        nodes.sort_by(by_key);
        order.extend(nodes);
        let mut next = Vec::new();
        for &c in &level {
            for &d in &successors[c] {
                indegree[d] -= 1;
                if indegree[d] == 0 {
                    next.push(d);
                }
            }
        }
        level = next;
    }
    order
}

/// order ops by reference dependency. when `reverse` is false (creates/updates)
/// an op is placed after the ops that create the uids it references; when true
/// (deletes) an op is placed before the ops it references, so an object is
/// removed only after everything referencing it.
fn ordered_by_refs(ops: &[&Op], reverse: bool) -> Vec<Op> {
    // a uid both created and updated is a create with a deferred ref
    // (`break_create_cycles`): refs to it wait for the create, and the update
    // runs after it.
    let mut uid_to_node: BTreeMap<Uid, usize> = BTreeMap::new();
    for (i, op) in ops.iter().enumerate() {
        if matches!(op, Op::Create { .. }) || !uid_to_node.contains_key(&op.uid()) {
            uid_to_node.insert(op.uid(), i);
        }
    }

    let mut edges: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); ops.len()];
    for (i, op) in ops.iter().enumerate() {
        if let Some(&j) = uid_to_node.get(&op.uid()) {
            if i != j {
                edges[j].insert(i);
            }
        }
    }
    for (i, &op) in ops.iter().enumerate() {
        for referenced in op_referenced_uids(op) {
            let Some(&j) = uid_to_node.get(&referenced) else {
                continue;
            };
            if i == j {
                continue;
            }
            if reverse {
                edges[i].insert(j); // i references j -> delete i before j
            } else {
                edges[j].insert(i); // i references j -> create j before i
            }
        }
    }

    stable_toposort(ops, &edges)
        .into_iter()
        .map(|i| ops[i].clone())
        .collect()
}

/// order operations for apply: creates/updates first (topologically sorted so
/// referenced objects are created before the objects that reference them),
/// then deletes (reverse-toposorted so an object is deleted only after
/// everything referencing it). reference cycles fall back to a stable order.
pub fn sort_ops_for_apply(ops: &[Op]) -> Vec<Op> {
    let (non_deletes, deletes): (Vec<&Op>, Vec<&Op>) =
        ops.iter().partition(|op| !matches!(op, Op::Delete { .. }));

    let mut result = ordered_by_refs(&non_deletes, false);
    result.extend(ordered_by_refs(&deletes, true));
    result
}

/// split `ops` into those whose uid is in `only` and those left out, for applying
/// part of a plan. every op of a selected uid comes along, so a retype or a
/// deferred-ref create and its update stay together. refuses, naming both uids,
/// a uid the ops do not hold and a selection that would leave a selected op
/// without one it depends on: a create or update referencing a planned create
/// left out, or a delete of an object whose referrer's delete is left out.
pub fn select_ops(ops: &[Op], only: &BTreeSet<Uid>) -> Result<(Vec<Op>, Vec<Op>)> {
    let planned: BTreeSet<Uid> = ops.iter().map(Op::uid).collect();
    let unknown: Vec<&Uid> = only.difference(&planned).collect();
    if !unknown.is_empty() {
        return Err(crate::InputError::Usage(format!(
            "--only names uids the plan has no operation for:\n{}",
            bullet_list(&unknown)
        ))
        .into());
    }

    let describe = |uid: &Uid| {
        let type_name = ops
            .iter()
            .find(|op| op.uid() == *uid)
            .map(|op| op.type_name().as_str())
            .unwrap_or_default();
        format!("{type_name} {uid}")
    };
    let mut created = BTreeSet::new();
    let mut deleted = BTreeSet::new();
    for op in ops {
        match op {
            Op::Create { uid, .. } => created.insert(*uid),
            Op::Delete { uid, .. } => deleted.insert(*uid),
            Op::Update { .. } => false,
        };
    }
    let mut missing = BTreeSet::new();
    for op in ops {
        let selected = only.contains(&op.uid());
        for referenced in op_referenced_uids(op) {
            let needs = match op {
                // the referenced object has to exist before this one is written
                Op::Create { .. } | Op::Update { .. } => {
                    selected && created.contains(&referenced) && !only.contains(&referenced)
                }
                // this referrer has to be gone before the referenced one is deleted
                Op::Delete { .. } => {
                    !selected && deleted.contains(&referenced) && only.contains(&referenced)
                }
            };
            if needs {
                let line = match op {
                    Op::Delete { .. } => format!(
                        "deleting {} needs {} deleted first",
                        describe(&referenced),
                        describe(&op.uid())
                    ),
                    _ => format!(
                        "{} references {}, which the plan creates",
                        describe(&op.uid()),
                        describe(&referenced)
                    ),
                };
                missing.insert(line);
            }
        }
    }
    if !missing.is_empty() {
        let missing: Vec<String> = missing.into_iter().collect();
        return Err(crate::InputError::Usage(format!(
            "--only leaves out operations the selected ones depend on; add them or leave out their dependents:\n{}",
            bullet_list(&missing)
        ))
        .into());
    }

    Ok(ops.iter().cloned().partition(|op| only.contains(&op.uid())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lift::lift;
    use crate::state::StateStore;
    use crate::types::{Observation, ObservedObject, ObservedState};
    use alembic_adapter_sdk::{BackendId, StateData};
    use alembic_core::tree::{read_value, uid_from_json};
    use alembic_core::{
        uid_v5, FieldSchema, FieldType, Inventory, Key, Observed, Ref, Schema, Tree, Type,
        TypeName, TypeSchema, Uid,
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn make_key(slug: &str) -> Key {
        Key(make_attrs(&[("slug", Value::str(slug))]))
    }

    fn make_attrs<I: Clone>(pairs: &[(&str, Value<I>)]) -> Fields<I> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    /// a node keyed by `slug`, holding `attrs` beside it.
    fn make_object(uid: u128, type_name: &str, slug: &str, mut attrs: Fields) -> Node {
        attrs.insert("slug".to_string(), Value::str(slug));
        Node::new(
            Uid::from_u128(uid),
            Arc::new(Type::new(type_name, ["slug"])),
            attrs,
        )
    }

    /// an object a backend holds that state does not bind: it answers to the
    /// uid its key derives.
    fn seen(type_name: &str, slug: &str, attrs: Fields, id: u64) -> ObservedObject {
        let mut node = make_object(0, type_name, slug, attrs);
        node.uid = uid_v5(type_name, &node.key().to_string());
        ObservedObject {
            node,
            backend_id: Some(BackendId::Int(id)),
        }
    }

    /// an object as a read returns it, keyed by `slug`.
    fn read(type_name: &str, slug: &str, attrs: Fields<BackendId>, id: u64) -> Observed {
        let mut fields = attrs;
        fields.insert("slug".to_string(), Value::str(slug));
        Observed {
            ty: Arc::new(Type::new(type_name, ["slug"])),
            backend_id: Some(BackendId::Int(id)),
            fields,
        }
    }

    /// what a read of `objects` lifts to under `state`.
    fn lifted(state: &StateStore, objects: Vec<Observed>) -> ObservedState {
        lift(&Observation::from_objects(objects).unwrap(), state)
            .unwrap()
            .identified()
            .unwrap()
    }

    fn empty_schema() -> Schema {
        Schema {
            types: BTreeMap::new(),
        }
    }

    fn empty_state() -> StateStore {
        StateStore::new(None, StateData::default())
    }

    // --- diff_fields ---

    /// both sides are read by the field's type, so only what the type tells
    /// apart is a change.
    #[test]
    fn diff_fields_compares_values_as_their_type_reads_them() {
        let list_of_int = FieldType::List {
            item: Box::new(FieldType::Int),
        };
        let map_of_int = FieldType::Map {
            value: Box::new(FieldType::Int),
        };
        let uuid = |uid: u128| json!(Uid::from_u128(uid).to_string());
        // (field type, observed, desired, whether it is a change)
        let cases: Vec<(FieldType, serde_json::Value, serde_json::Value, bool)> = vec![
            (FieldType::String, json!("FRA1"), json!("FRA1"), false),
            (FieldType::Int, json!(1.0), json!(1), false),
            (FieldType::Int, json!("1"), json!(1), false),
            (FieldType::Int, json!(1), json!(1), false),
            (FieldType::Int, json!(3), json!(4), true),
            // a json field holds what was written: 3.0 and 3 differ.
            (FieldType::Json, json!(3.0), json!(3), true),
            (FieldType::Float, json!(2), json!(2.0), false),
            (list_of_int.clone(), json!([1.0, 2.0]), json!([1, 2]), false),
            (list_of_int, json!([1.0, 2.0]), json!([1, 9]), true),
            (
                map_of_int.clone(),
                json!({"a": 1, "b": 2}),
                json!({"a": 1.0, "b": 2}),
                false,
            ),
            (
                map_of_int.clone(),
                json!({"a": 1, "b": 2}),
                json!({"a": 1}),
                true,
            ),
            // same length, differing key set.
            (
                map_of_int,
                json!({"a": 1, "b": 2}),
                json!({"a": 1, "c": 2}),
                true,
            ),
            (ref_t(), uuid(7), uuid(7), false),
            (ref_t(), uuid(7), uuid(8), true),
            (
                list_ref_t(),
                json!([uuid(7), uuid(8)]),
                json!([uuid(7), uuid(8)]),
                false,
            ),
            (
                list_ref_t(),
                json!([uuid(7), uuid(8)]),
                json!([uuid(7), uuid(9)]),
                true,
            ),
            (
                FieldType::Json,
                json!({"nested": true}),
                json!({"nested": false}),
                true,
            ),
        ];
        for (r#type, existing, desired, changed) in cases {
            let typed = |raw: &serde_json::Value| read_value(&r#type, raw, &uid_from_json);
            let changes = diff_fields(
                &make_attrs(&[("f", typed(&existing))]),
                &make_attrs(&[("f", typed(&desired))]),
            );
            assert_eq!(
                changes.len(),
                usize::from(changed),
                "{type:?}: {existing} -> {desired}: {changes:?}"
            );
        }
    }

    #[test]
    fn diff_fields_field_changed() {
        let existing = make_attrs(&[("name", Value::str("FRA1"))]);
        let desired = make_attrs(&[("name", Value::str("FRA2"))]);
        let changes = diff_fields(&existing, &desired);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field, "name");
        assert_eq!(changes[0].from, Value::str("FRA1"));
        assert_eq!(changes[0].to, Value::str("FRA2"));
    }

    #[test]
    fn diff_fields_field_added() {
        let existing = make_attrs(&[]);
        let desired = make_attrs(&[("name", Value::str("FRA1"))]);
        let changes = diff_fields(&existing, &desired);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field, "name");
        assert_eq!(changes[0].from, Value::Null);
        assert_eq!(changes[0].to, Value::str("FRA1"));
    }

    #[test]
    fn diff_fields_leaves_a_backend_only_field_alone() {
        let existing = make_attrs(&[("name", Value::str("FRA1")), ("extra", Value::Bool(true))]);
        let desired = make_attrs(&[("name", Value::str("FRA1"))]);
        let changes = diff_fields(&existing, &desired);
        assert!(changes.is_empty());
    }

    #[test]
    fn diff_fields_multiple_changes() {
        let existing = make_attrs(&[("a", Value::int(1)), ("b", Value::int(2))]);
        let desired = make_attrs(&[("a", Value::int(10)), ("b", Value::int(20))]);
        let changes = diff_fields(&existing, &desired);
        assert_eq!(changes.len(), 2);
        let fields: Vec<&str> = changes.iter().map(|c| c.field.as_str()).collect();
        assert!(fields.contains(&"a"));
        assert!(fields.contains(&"b"));
    }

    /// an inventory of sites keyed by `slug` with an int `asn`, joined.
    fn asn_tree(asn: serde_json::Value) -> Tree {
        let inventory: Inventory = serde_json::from_value(json!({
            "schema": { "types": { "dcim.site": {
                "key": ["slug"],
                "fields": { "slug": { "type": "slug" }, "asn": { "type": "int" } },
            } } },
            "objects": [{
                "uid": Uid::from_u128(1).to_string(),
                "type": "dcim.site",
                "fields": { "slug": "fra1", "asn": asn },
            }],
        }))
        .unwrap();
        Tree::join(&inventory).unwrap()
    }

    /// what a backend returns for the site of `asn_tree`, read by the schema.
    fn asn_read(tree: &Tree, raw: serde_json::Value) -> ObservedState {
        let observed = Observed::read(
            tree.ty("dcim.site").unwrap(),
            &tree.schema().types["dcim.site"],
            Some(BackendId::Int(100)),
            &serde_json::from_value(raw).unwrap(),
        );
        lifted(&empty_state(), vec![observed])
    }

    /// however the backend spells an int, the plan sees the int.
    #[test]
    fn plan_reads_an_int_as_its_type_however_the_backend_spells_it() {
        let tree = asn_tree(json!(1));
        for spelled in [json!(1), json!(1.0), json!("1")] {
            let observed = asn_read(&tree, json!({ "slug": "fra1", "asn": spelled }));
            let result = plan(
                tree.nodes(),
                &observed,
                &empty_state(),
                tree.schema(),
                None,
                false,
                true,
            )
            .unwrap();
            assert!(result.ops.is_empty(), "{spelled}: {:?}", result.ops);
        }
        let observed = asn_read(&tree, json!({ "slug": "fra1", "asn": 2 }));
        let result = plan(
            tree.nodes(),
            &observed,
            &empty_state(),
            tree.schema(),
            None,
            false,
            true,
        )
        .unwrap();
        let [Op::Update { changes, .. }] = result.ops.as_slice() else {
            panic!("expected one update, got {:?}", result.ops);
        };
        assert_eq!(
            changes,
            &vec![FieldChange {
                field: "asn".to_string(),
                from: Value::int(2),
                to: Value::int(1),
            }]
        );
    }

    /// a field only the backend holds is not the inventory's to change.
    #[test]
    fn plan_leaves_a_backend_only_field_alone() {
        let tree = asn_tree(json!(1));
        let observed = asn_read(
            &tree,
            json!({ "slug": "fra1", "asn": 1, "last_updated": "2026-01-01" }),
        );
        let result = plan(
            tree.nodes(),
            &observed,
            &empty_state(),
            tree.schema(),
            None,
            false,
            true,
        )
        .unwrap();
        assert!(result.ops.is_empty(), "{:?}", result.ops);
    }

    // --- plan() ---

    #[test]
    fn plan_creates_for_new_objects() {
        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1",
            make_attrs(&[("name", Value::str("FRA1"))]),
        )];
        let observed = ObservedState::default();
        let result = plan(
            &desired,
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            false,
            true,
        )
        .unwrap();
        assert_eq!(result.ops.len(), 1);
        assert!(matches!(&result.ops[0], Op::Create { uid, type_name, .. }
            if *uid == Uid::from_u128(1) && type_name.as_str() == "dcim.site"));
        let summary = result.summary.unwrap();
        assert_eq!(summary.create, 1);
        assert_eq!(summary.update, 0);
        assert_eq!(summary.delete, 0);
    }

    #[test]
    fn plan_updates_when_attrs_differ() {
        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1",
            make_attrs(&[("name", Value::str("FRA2"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(seen(
                "dcim.site",
                "fra1",
                make_attrs(&[("name", Value::str("FRA1"))]),
                100,
            ))
            .unwrap();
        let result = plan(
            &desired,
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            false,
            true,
        )
        .unwrap();
        assert_eq!(result.ops.len(), 1);
        match &result.ops[0] {
            Op::Update {
                changes,
                backend_id,
                ..
            } => {
                assert_eq!(changes.len(), 1);
                assert_eq!(changes[0].field, "name");
                assert_eq!(backend_id, &Some(BackendId::Int(100)));
            }
            other => panic!("expected Update, got {:?}", other),
        }
    }

    /// two observed sites, one inside a `slug: fra1` scope. only that one is a
    /// delete candidate; the neighbor is another inventory's business.
    #[test]
    fn plan_scope_bounds_delete_candidates() {
        let mut observed = ObservedState::default();
        for (slug, id) in [("fra1", 100), ("ams1", 101)] {
            observed
                .insert(seen("dcim.site", slug, make_attrs(&[]), id))
                .unwrap();
        }
        let scope = Scope(BTreeMap::from([(
            "dcim.site".to_string(),
            BTreeMap::from([("slug".to_string(), vec![Value::str("fra1")])]),
        )]));
        let result = plan(
            &[],
            &observed,
            &empty_state(),
            &empty_schema(),
            Some(&scope),
            true,
            true,
        )
        .unwrap();
        assert_eq!(result.ops.len(), 1);
        assert!(matches!(
            &result.ops[0],
            Op::Delete {
                backend_id: Some(BackendId::Int(100)),
                ..
            }
        ));
    }

    /// a type without a scope entry carries no completeness assertion, and an
    /// empty entry covers the whole type.
    #[test]
    fn plan_scope_entry_presence_decides_the_type() {
        let mut observed = ObservedState::default();
        observed
            .insert(seen("dcim.site", "fra1", make_attrs(&[]), 100))
            .unwrap();
        observed
            .insert(seen("dcim.device", "leaf01", make_attrs(&[]), 200))
            .unwrap();
        let scope = Scope(BTreeMap::from([(
            "dcim.device".to_string(),
            BTreeMap::new(),
        )]));
        let result = plan(
            &[],
            &observed,
            &empty_state(),
            &empty_schema(),
            Some(&scope),
            true,
            true,
        )
        .unwrap();
        assert_eq!(result.ops.len(), 1);
        assert!(matches!(
            &result.ops[0],
            Op::Delete { type_name, .. } if type_name.as_str() == "dcim.device"
        ));
    }

    #[test]
    fn plan_no_deletes_when_disallowed() {
        let desired = vec![];
        let mut observed = ObservedState::default();
        observed
            .insert(seen(
                "dcim.site",
                "fra1",
                make_attrs(&[("name", Value::str("FRA1"))]),
                100,
            ))
            .unwrap();
        let result = plan(
            &desired,
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            false,
            true,
        )
        .unwrap();
        assert!(result.ops.is_empty());
    }

    #[test]
    fn plan_deletes_cross_type_id_collision() {
        // both types carry backend id 100; declaring only the site must not
        // suppress the undeclared device's delete.
        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1",
            make_attrs(&[("name", Value::str("FRA1"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(seen(
                "dcim.site",
                "fra1",
                make_attrs(&[("name", Value::str("FRA1"))]),
                100,
            ))
            .unwrap();
        observed
            .insert(seen("dcim.device", "leaf01", make_attrs(&[]), 100))
            .unwrap();
        let result = plan(
            &desired,
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            true,
            true,
        )
        .unwrap();
        let deletes: Vec<&Op> = result
            .ops
            .iter()
            .filter(|op| matches!(op, Op::Delete { .. }))
            .collect();
        assert_eq!(deletes.len(), 1);
        assert!(matches!(
            deletes[0],
            Op::Delete { type_name, .. } if type_name.as_str() == "dcim.device"
        ));
    }

    #[test]
    fn plan_mixed_create_update_delete() {
        let desired = vec![
            make_object(
                1,
                "dcim.site",
                "fra1",
                make_attrs(&[("name", Value::str("FRA1-new"))]),
            ),
            make_object(
                2,
                "dcim.site",
                "ams1",
                make_attrs(&[("name", Value::str("AMS1"))]),
            ),
        ];
        let mut observed = ObservedState::default();
        observed
            .insert(seen(
                "dcim.site",
                "fra1",
                make_attrs(&[("name", Value::str("FRA1"))]),
                100,
            ))
            .unwrap();
        observed
            .insert(seen(
                "dcim.site",
                "lhr1",
                make_attrs(&[("name", Value::str("LHR1"))]),
                200,
            ))
            .unwrap();
        let result = plan(
            &desired,
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            true,
            true,
        )
        .unwrap();

        let creates: Vec<_> = result
            .ops
            .iter()
            .filter(|op| matches!(op, Op::Create { .. }))
            .collect();
        let updates: Vec<_> = result
            .ops
            .iter()
            .filter(|op| matches!(op, Op::Update { .. }))
            .collect();
        let deletes: Vec<_> = result
            .ops
            .iter()
            .filter(|op| matches!(op, Op::Delete { .. }))
            .collect();
        assert_eq!(creates.len(), 1);
        assert_eq!(updates.len(), 1);
        assert_eq!(deletes.len(), 1);

        let summary = result.summary.unwrap();
        assert_eq!(summary.create, 1);
        assert_eq!(summary.update, 1);
        assert_eq!(summary.delete, 1);
    }

    #[test]
    fn plan_matches_renamed_object_by_backend_id() {
        let mut state_data = StateData::default();
        state_data
            .mappings
            .entry(TypeName::new("dcim.site"))
            .or_default()
            .insert(Uid::from_u128(1), BackendId::Int(100));
        let state = StateStore::new(None, state_data);

        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1-renamed",
            make_attrs(&[("name", Value::str("FRA2"))]),
        )];
        let observed = lifted(
            &state,
            vec![read(
                "dcim.site",
                "fra1-old",
                make_attrs(&[("name", Value::str("FRA1"))]),
                100,
            )],
        );
        let result = plan(
            &desired,
            &observed,
            &state,
            &empty_schema(),
            None,
            true,
            true,
        )
        .unwrap();
        // the key moved with the rename, so it is part of the update.
        let [Op::Update {
            backend_id: Some(BackendId::Int(100)),
            changes,
            ..
        }] = result.ops.as_slice()
        else {
            panic!("expected one update, got {:?}", result.ops);
        };
        let changed: Vec<&str> = changes.iter().map(|c| c.field.as_str()).collect();
        assert_eq!(changed, ["name", "slug"]);
        let slug = changes.iter().find(|c| c.field == "slug").unwrap();
        assert_eq!(slug.from, Value::str("fra1-old"));
        assert_eq!(slug.to, Value::str("fra1-renamed"));
    }

    #[test]
    fn plan_delete_uses_tracked_uid() {
        let mut state_data = StateData::default();
        state_data
            .mappings
            .entry(TypeName::new("dcim.site"))
            .or_default()
            .insert(Uid::from_u128(42), BackendId::Int(100));
        let state = StateStore::new(None, state_data);

        let observed = lifted(
            &state,
            vec![read("dcim.site", "fra1", make_attrs(&[]), 100)],
        );

        let result = plan(&[], &observed, &state, &empty_schema(), None, true, true).unwrap();
        assert_eq!(result.ops.len(), 1);
        match &result.ops[0] {
            Op::Delete { uid, .. } => {
                assert_eq!(*uid, Uid::from_u128(42));
                assert_ne!(*uid, uid_v5("dcim.site", &make_key("fra1").to_string()));
            }
            other => panic!("expected delete, got {other:?}"),
        }
    }

    #[test]
    fn plan_delete_untracked_uses_v5_fallback() {
        // no state mapping (empty_state): the delete uid falls back to the
        // deterministic key-derived v5 uid. the untracked twin of
        // plan_delete_uses_tracked_uid.
        let observed = lifted(
            &empty_state(),
            vec![read("dcim.site", "fra1", make_attrs(&[]), 100)],
        );

        let result = plan(
            &[],
            &observed,
            &empty_state(),
            &empty_schema(),
            None,
            true,
            true,
        )
        .unwrap();
        assert_eq!(
            result.ops,
            vec![Op::Delete {
                // the uid dcim.site keyed slug=fra1 mints, pinned.
                uid: Uid::parse_str("8c998348-947f-568d-bbb0-efbed3c3f903").unwrap(),
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                backend_id: Some(BackendId::Int(100)),
                refs: Default::default(),
            }]
        );
    }

    // --- sort_ops_for_apply ---

    #[test]
    fn sort_ops_puts_creates_before_updates_of_one_type() {
        // the update sorts first by key, so only the kind of op can put it last.
        let ops = vec![
            Op::Update {
                uid: Uid::from_u128(2),
                type_name: TypeName::new("dcim.site"),
                desired: make_object(2, "dcim.site", "aaa1", make_attrs(&[])),
                changes: vec![],
                backend_id: None,
            },
            Op::Create {
                uid: Uid::from_u128(1),
                type_name: TypeName::new("dcim.site"),
                desired: make_object(1, "dcim.site", "zzz1", make_attrs(&[])),
            },
        ];
        let sorted = sort_ops_for_apply(&ops);
        assert!(matches!(&sorted[0], Op::Create { .. }));
        assert!(matches!(&sorted[1], Op::Update { .. }));
    }

    // --- sort_ops_for_apply: topological ordering by reference (issue #47) ---

    fn field(r#type: FieldType) -> FieldSchema {
        FieldSchema {
            r#type,
            required: false,
            nullable: true,
            format: None,
            pattern: None,
            description: None,
        }
    }

    fn ref_t() -> FieldType {
        FieldType::Ref {
            target: "node".to_string(),
        }
    }

    fn list_ref_t() -> FieldType {
        FieldType::ListRef {
            target: "node".to_string(),
        }
    }

    /// schema with a single type `node` keyed by `slug` plus the given fields.
    fn node_schema(fields: &[(&str, FieldType)]) -> Schema {
        let mut field_map = BTreeMap::new();
        for (name, ty) in fields {
            field_map.insert(name.to_string(), field(ty.clone()));
        }
        field_map.insert("slug".to_string(), field(FieldType::Slug));
        let mut types = BTreeMap::new();
        types.insert(
            "node".to_string(),
            TypeSchema {
                key: vec!["slug".to_string()],
                fields: field_map,
            },
        );
        Schema { types }
    }

    /// a ref to the `node` with the given uid.
    fn uref(uid: u128) -> Value {
        Value::Ref(Ref::new("node", Uid::from_u128(uid)))
    }

    fn create_node(uid: u128, slug: &str, attrs: Fields) -> Op {
        Op::Create {
            uid: Uid::from_u128(uid),
            type_name: TypeName::new("node"),
            desired: make_object(uid, "node", slug, attrs),
        }
    }

    /// position of the op carrying `uid` in the ordered output.
    fn order_index(ops: &[Op], uid: u128) -> usize {
        ops.iter()
            .position(|op| op.uid().as_u128() == uid)
            .expect("uid present in ordered ops")
    }

    #[test]
    fn toposort_linear_ref_chain() {
        let ops = vec![
            create_node(1, "a", make_attrs(&[("next", uref(2))])),
            create_node(2, "b", make_attrs(&[("next", uref(3))])),
            create_node(3, "c", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        // referenced objects are created before the objects referencing them.
        assert!(order_index(&sorted, 3) < order_index(&sorted, 2));
        assert!(order_index(&sorted, 2) < order_index(&sorted, 1));
    }

    /// a node goes only after every node of the level before it, so ops that do
    /// not depend on each other stay together for an adapter to batch.
    #[test]
    fn toposort_places_a_level_at_a_time() {
        let ops = vec![
            create_node(1, "a", make_attrs(&[("next", uref(3))])),
            create_node(2, "b", make_attrs(&[("next", uref(4))])),
            create_node(3, "c", make_attrs(&[])),
            create_node(4, "d", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        let uids: Vec<u128> = sorted.iter().map(|op| op.uid().as_u128()).collect();
        assert_eq!(uids, [3, 4, 1, 2]);
    }

    /// a node depending on a cycle waits for the whole cycle, whatever its key.
    #[test]
    fn toposort_places_a_cycle_before_what_depends_on_it() {
        let ops = vec![
            create_node(1, "m", make_attrs(&[("next", uref(2))])),
            create_node(2, "n", make_attrs(&[("next", uref(1))])),
            create_node(3, "a", make_attrs(&[("next", uref(1))])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        assert!(order_index(&sorted, 1) < order_index(&sorted, 3));
        assert!(order_index(&sorted, 2) < order_index(&sorted, 3));
    }

    fn delete_node(uid: u128, slug: &str, refs: &[u128]) -> Op {
        Op::Delete {
            uid: Uid::from_u128(uid),
            type_name: TypeName::new("node"),
            key: make_key(slug),
            backend_id: None,
            refs: refs.iter().map(|&uid| Uid::from_u128(uid)).collect(),
        }
    }

    /// a delete goes before the deletes of what it references outside its key.
    #[test]
    fn a_delete_precedes_the_deletes_of_its_refs() {
        let ops = vec![delete_node(1, "a", &[]), delete_node(2, "z", &[1])];
        let sorted = sort_ops_for_apply(&ops);
        assert!(order_index(&sorted, 2) < order_index(&sorted, 1));
    }

    #[test]
    fn a_planned_delete_records_the_refs_of_the_object() {
        let schema = node_schema(&[("next", ref_t())]);
        let mut state = empty_state();
        state.set_backend_id(TypeName::new("node"), Uid::from_u128(1), BackendId::Int(1));
        state.set_backend_id(TypeName::new("node"), Uid::from_u128(2), BackendId::Int(2));
        // the backend names the role by its own id; the lift gives the uid.
        let role = Value::Ref(Ref::new("node", BackendId::Int(1)));
        let observed = lifted(
            &state,
            vec![
                read("node", "role", make_attrs(&[]), 1),
                read("node", "device", make_attrs(&[("next", role)]), 2),
            ],
        );

        let plan = plan(&[], &observed, &state, &schema, None, true, true).unwrap();

        let refs = |uid: u128| {
            plan.ops
                .iter()
                .find_map(|op| match op {
                    Op::Delete { uid: u, refs, .. } if *u == Uid::from_u128(uid) => {
                        Some(refs.clone())
                    }
                    _ => None,
                })
                .unwrap()
        };
        assert_eq!(refs(2), BTreeSet::from([Uid::from_u128(1)]));
        assert!(refs(1).is_empty());
    }

    #[test]
    fn toposort_diamond_shared_dep() {
        let ops = vec![
            create_node(1, "d", make_attrs(&[("left", uref(2)), ("right", uref(3))])),
            create_node(2, "b", make_attrs(&[("parent", uref(4))])),
            create_node(3, "c", make_attrs(&[("parent", uref(4))])),
            create_node(4, "a", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        let (a, b, c, d) = (
            order_index(&sorted, 4),
            order_index(&sorted, 2),
            order_index(&sorted, 3),
            order_index(&sorted, 1),
        );
        assert!(a < b && a < c, "shared dep created first");
        assert!(b < d && c < d, "both branches created before the joiner");
    }

    #[test]
    fn toposort_list_ref_fan_out() {
        let ops = vec![
            create_node(
                1,
                "a",
                make_attrs(&[("members", Value::List(vec![uref(2), uref(3), uref(4)]))]),
            ),
            create_node(2, "b", make_attrs(&[])),
            create_node(3, "c", make_attrs(&[])),
            create_node(4, "d", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        let a = order_index(&sorted, 1);
        assert!(order_index(&sorted, 2) < a);
        assert!(order_index(&sorted, 3) < a);
        assert!(order_index(&sorted, 4) < a);
    }

    #[test]
    fn toposort_refs_nested_in_list_and_map() {
        let ops = vec![
            create_node(
                1,
                "a",
                make_attrs(&[
                    ("group", Value::List(vec![uref(2)])),
                    (
                        "lookup",
                        Value::Map(BTreeMap::from([("k".to_string(), uref(3))])),
                    ),
                ]),
            ),
            create_node(2, "b", make_attrs(&[])),
            create_node(3, "c", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        let a = order_index(&sorted, 1);
        assert!(order_index(&sorted, 2) < a, "ref nested in list");
        assert!(order_index(&sorted, 3) < a, "ref nested in map");
    }

    #[test]
    fn toposort_reference_cycle_falls_back_to_stable_order() {
        let ops = vec![
            create_node(1, "aaa", make_attrs(&[("next", uref(2))])),
            create_node(2, "bbb", make_attrs(&[("next", uref(1))])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        // a cycle still yields a total order without panicking or dropping ops.
        assert_eq!(sorted.len(), 2);
        // the cyclic remainder is emitted in stable op_order_key (slug) order.
        assert_eq!(order_index(&sorted, 1), 0);
        assert_eq!(order_index(&sorted, 2), 1);
    }

    #[test]
    fn reverse_toposort_deletes_child_before_parent() {
        // `child` is keyed by a reference to `node`, so deleting the parent
        // node must wait until the referencing child is gone.
        let parent_key = make_key("p");
        let child_key_val = Key(make_attrs(&[
            ("parent", uref(1)),
            ("slug", Value::str("c")),
        ]));
        let ops = vec![
            Op::Delete {
                uid: Uid::from_u128(1),
                type_name: TypeName::new("node"),
                key: parent_key,
                backend_id: None,
                refs: Default::default(),
            },
            Op::Delete {
                uid: Uid::from_u128(2),
                type_name: TypeName::new("child"),
                key: child_key_val,
                backend_id: None,
                refs: Default::default(),
            },
        ];
        let sorted = sort_ops_for_apply(&ops);
        assert!(
            order_index(&sorted, 2) < order_index(&sorted, 1),
            "child deleted before the parent it references"
        );
        assert!(sorted.iter().all(|op| matches!(op, Op::Delete { .. })));
    }

    #[test]
    fn toposort_keeps_deletes_after_creates_and_updates() {
        let ops = vec![
            Op::Delete {
                uid: Uid::from_u128(9),
                type_name: TypeName::new("node"),
                key: make_key("z"),
                backend_id: None,
                refs: Default::default(),
            },
            create_node(1, "a", make_attrs(&[("next", uref(2))])),
            create_node(2, "b", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops);
        let non_delete_count = sorted
            .iter()
            .filter(|op| !matches!(op, Op::Delete { .. }))
            .count();
        let delete_pos = sorted
            .iter()
            .position(|op| matches!(op, Op::Delete { .. }))
            .unwrap();
        // every create/update precedes the single delete.
        assert_eq!(delete_pos, non_delete_count);
        // and the create chain is still toposorted within its block.
        assert!(order_index(&sorted, 2) < order_index(&sorted, 1));
    }

    // --- select_ops (issue #468) ---

    fn device_op(uid: u128, delete: bool) -> Op {
        let fields = make_attrs(&[("name", Value::str("leaf1"))]);
        selection_op(uid, Type::new("dcim.device", ["name"]), fields, delete)
    }

    /// an interface keyed by its device.
    fn interface_op(uid: u128, device: u128, delete: bool) -> Op {
        let device = Value::Ref(Ref::new("dcim.device", Uid::from_u128(device)));
        let fields = make_attrs(&[("device", device), ("name", Value::str("eth0"))]);
        let ty = Type::new("dcim.interface", ["device", "name"]);
        selection_op(uid, ty, fields, delete)
    }

    fn selection_op(uid: u128, ty: Type, fields: Fields, delete: bool) -> Op {
        let uid = Uid::from_u128(uid);
        let type_name = ty.name.clone();
        if delete {
            return Op::Delete {
                uid,
                type_name,
                key: ty.key_of(&fields),
                backend_id: None,
                refs: Default::default(),
            };
        }
        Op::Create {
            uid,
            type_name,
            desired: Node::new(uid, Arc::new(ty), fields),
        }
    }

    fn only(uids: &[u128]) -> BTreeSet<Uid> {
        uids.iter().copied().map(Uid::from_u128).collect()
    }

    #[test]
    fn select_ops_splits_by_uid() {
        let ops = vec![
            device_op(1, false),
            interface_op(2, 1, false),
            device_op(3, false),
        ];
        let (selected, skipped) = select_ops(&ops, &only(&[1, 2])).unwrap();
        let uids = |ops: &[Op]| ops.iter().map(|op| op.uid().as_u128()).collect::<Vec<_>>();
        assert_eq!(uids(&selected), vec![1, 2]);
        assert_eq!(uids(&skipped), vec![3]);
    }

    #[test]
    fn select_ops_refuses_a_create_whose_planned_ref_is_left_out() {
        let ops = vec![device_op(1, false), interface_op(2, 1, false)];
        let err = select_ops(&ops, &only(&[2])).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&format!(
                "dcim.interface {} references dcim.device {}",
                Uid::from_u128(2),
                Uid::from_u128(1)
            )),
            "{msg}"
        );
    }

    #[test]
    fn select_ops_refuses_a_delete_whose_referrers_delete_is_left_out() {
        let ops = vec![device_op(1, true), interface_op(2, 1, true)];
        let err = select_ops(&ops, &only(&[1])).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&format!(
                "deleting dcim.device {} needs dcim.interface {} deleted first",
                Uid::from_u128(1),
                Uid::from_u128(2)
            )),
            "{msg}"
        );
        // the referrer alone is fine: it goes first anyway
        select_ops(&ops, &only(&[2])).unwrap();
    }

    #[test]
    fn select_ops_refuses_a_uid_the_plan_does_not_hold() {
        let ops = vec![device_op(1, false)];
        let err = select_ops(&ops, &only(&[1, 9])).unwrap_err();
        assert!(
            err.to_string().contains(&Uid::from_u128(9).to_string()),
            "{err}"
        );
    }

    // --- reference cycles among creates (issue #477) ---

    fn ref_to(target: &str) -> FieldType {
        FieldType::Ref {
            target: target.to_string(),
        }
    }

    fn keyed(key: &[&str], fields: &[(&str, FieldType)]) -> TypeSchema {
        TypeSchema {
            key: key.iter().map(|name| name.to_string()).collect(),
            fields: fields
                .iter()
                .map(|(name, r#type)| (name.to_string(), field(r#type.clone())))
                .collect(),
        }
    }

    /// netbox's primary_ip4 cycle: a device names its primary ip, the ip is
    /// assigned to an interface, and the interface is keyed by the device.
    fn device_ip_schema() -> Schema {
        let device = keyed(
            &["name"],
            &[
                ("name", FieldType::String),
                ("primary_ip4", ref_to("ipam.ip_address")),
            ],
        );
        let interface = keyed(
            &["device", "name"],
            &[
                ("device", ref_to("dcim.device")),
                ("name", FieldType::String),
            ],
        );
        let ip = keyed(
            &["address"],
            &[
                ("address", FieldType::String),
                ("assigned_object", ref_to("dcim.interface")),
            ],
        );
        Schema {
            types: BTreeMap::from([
                ("dcim.device".to_string(), device),
                ("dcim.interface".to_string(), interface),
                ("ipam.ip_address".to_string(), ip),
            ]),
        }
    }

    fn device_ip_objects() -> Vec<Node> {
        let to = |target: &str, uid: u128| Value::Ref(Ref::new(target, Uid::from_u128(uid)));
        let schema = device_ip_schema();
        let node = |uid: u128, type_name: &str, fields: Fields| {
            let ty = Type::of(type_name, &schema.types[type_name]);
            Node::new(Uid::from_u128(uid), ty, fields)
        };
        vec![
            node(
                1,
                "dcim.device",
                make_attrs(&[
                    ("name", Value::str("leaf01")),
                    ("primary_ip4", to("ipam.ip_address", 3)),
                ]),
            ),
            node(
                2,
                "dcim.interface",
                make_attrs(&[
                    ("device", to("dcim.device", 1)),
                    ("name", Value::str("eth0")),
                ]),
            ),
            node(
                3,
                "ipam.ip_address",
                make_attrs(&[
                    ("address", Value::str("10.0.0.10/24")),
                    ("assigned_object", to("dcim.interface", 2)),
                ]),
            ),
        ]
    }

    fn plan_new(desired: &[Node], schema: &Schema) -> Plan {
        plan(
            desired,
            &ObservedState::default(),
            &empty_state(),
            schema,
            None,
            false,
            true,
        )
        .unwrap()
    }

    /// `nodes` under the types `schema` declares for them, as the join hands
    /// them over.
    fn typed(schema: &Schema, nodes: Vec<Node>) -> Vec<Node> {
        let types = alembic_core::tree::types(schema);
        nodes
            .into_iter()
            .map(|mut node| {
                node.ty = Arc::clone(&types[node.type_name().as_str()]);
                node
            })
            .collect()
    }

    fn create_attrs(plan: &Plan, uid: u128) -> &Fields {
        plan.ops
            .iter()
            .find_map(|op| match op {
                Op::Create {
                    uid: u, desired, ..
                } if u.as_u128() == uid => Some(&desired.fields),
                _ => None,
            })
            .expect("create present")
    }

    #[test]
    fn plan_breaks_a_create_cycle_at_an_optional_ref() {
        let schema = device_ip_schema();
        let plan = plan_new(&device_ip_objects(), &schema);

        // the device is created without the ref that closes the cycle...
        assert!(!create_attrs(&plan, 1).contains_key("primary_ip4"));
        assert_eq!(
            create_attrs(&plan, 1).get("name"),
            Some(&Value::str("leaf01"))
        );
        // ...the key ref and the ip's assignment stay on their creates...
        assert!(create_attrs(&plan, 2).contains_key("device"));
        assert!(create_attrs(&plan, 3).contains_key("assigned_object"));
        // ...and an update sets it once the ip exists.
        let updates: Vec<&Op> = plan
            .ops
            .iter()
            .filter(|op| matches!(op, Op::Update { .. }))
            .collect();
        assert_eq!(updates.len(), 1);
        let Op::Update {
            uid,
            desired,
            changes,
            backend_id,
            ..
        } = updates[0]
        else {
            unreachable!()
        };
        assert_eq!(uid.as_u128(), 1);
        let primary = Value::Ref(Ref::new("ipam.ip_address", Uid::from_u128(3)));
        assert_eq!(desired.fields.get("primary_ip4"), Some(&primary));
        assert_eq!(
            changes,
            &vec![FieldChange {
                field: "primary_ip4".to_string(),
                from: Value::Null,
                to: primary,
            }]
        );
        assert!(backend_id.is_none());
    }

    #[test]
    fn apply_order_runs_the_completing_update_after_the_cycle() {
        let schema = device_ip_schema();
        let plan = plan_new(&device_ip_objects(), &schema);
        let sorted = sort_ops_for_apply(&plan.ops);

        let pos = |want_update: bool, uid: u128| {
            sorted
                .iter()
                .position(|op| {
                    op.uid().as_u128() == uid && matches!(op, Op::Update { .. }) == want_update
                })
                .unwrap()
        };
        assert!(pos(false, 1) < pos(false, 2), "device before its interface");
        assert!(pos(false, 2) < pos(false, 3), "interface before its ip");
        assert!(
            pos(false, 3) < pos(true, 1),
            "primary ip set after the ip exists"
        );
    }

    #[test]
    fn plan_never_strips_a_required_ref() {
        // a.next is required, b.back is not: the cycle is broken at b even
        // though a sorts first.
        let mut schema = node_schema(&[("next", ref_t()), ("back", ref_t())]);
        schema
            .types
            .get_mut("node")
            .unwrap()
            .fields
            .get_mut("next")
            .unwrap()
            .required = true;
        let desired = vec![
            make_object(1, "node", "a", make_attrs(&[("next", uref(2))])),
            make_object(2, "node", "b", make_attrs(&[("back", uref(1))])),
        ];
        let plan = plan_new(&typed(&schema, desired), &schema);

        assert!(create_attrs(&plan, 1).contains_key("next"));
        assert!(!create_attrs(&plan, 2).contains_key("back"));
        assert!(plan
            .ops
            .iter()
            .any(|op| matches!(op, Op::Update { uid, .. } if uid.as_u128() == 2)));
    }

    #[test]
    fn plan_leaves_a_cycle_it_cannot_break() {
        // both refs required: there is nothing to defer, so the creates stay
        // whole and no completing update is invented.
        let mut schema = node_schema(&[("next", ref_t())]);
        schema
            .types
            .get_mut("node")
            .unwrap()
            .fields
            .get_mut("next")
            .unwrap()
            .required = true;
        let desired = vec![
            make_object(1, "node", "a", make_attrs(&[("next", uref(2))])),
            make_object(2, "node", "b", make_attrs(&[("next", uref(1))])),
        ];
        let plan = plan_new(&typed(&schema, desired), &schema);

        assert_eq!(plan.ops.len(), 2);
        assert!(plan.ops.iter().all(|op| matches!(op, Op::Create { .. })));
        assert!(create_attrs(&plan, 1).contains_key("next"));
        assert!(create_attrs(&plan, 2).contains_key("next"));
    }

    #[test]
    fn a_write_only_plan_keeps_cycle_creates_whole() {
        let schema = device_ip_schema();
        let plan = plan_whole_creates(&device_ip_objects(), &empty_state(), &schema, None).unwrap();
        assert_eq!(plan.ops.len(), 3);
        assert!(plan.ops.iter().all(|op| matches!(op, Op::Create { .. })));
        assert!(create_attrs(&plan, 1).contains_key("primary_ip4"));
    }

    #[test]
    fn a_write_only_plan_reports_no_matching() {
        let schema = device_ip_schema();
        let plan = plan_whole_creates(&device_ip_objects(), &empty_state(), &schema, None).unwrap();
        assert!(plan.summary.unwrap().matching.is_none());
    }

    #[test]
    fn plan_without_a_cycle_adds_no_update() {
        let schema = node_schema(&[("next", ref_t())]);
        let desired = vec![
            make_object(1, "node", "a", make_attrs(&[("next", uref(2))])),
            make_object(2, "node", "b", make_attrs(&[])),
        ];
        let plan = plan_new(&desired, &schema);
        assert!(plan.ops.iter().all(|op| matches!(op, Op::Create { .. })));
        assert!(create_attrs(&plan, 1).contains_key("next"));
    }
}
