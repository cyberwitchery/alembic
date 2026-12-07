//! diff and plan generation.

use crate::pretty_printing::bullet_list;
use crate::state::StateStore;
use crate::types::{Adoption, BootstrapReport, MatchSummary, ObservedState, Plan, PlanSummary};
use alembic_adapter_sdk::{FieldChange, Op};
use alembic_core::{
    key_string, uid_v5, FieldType, JsonMap, Key, Object, Schema, Scope, TypeName, TypeSchema, Uid,
};
use anyhow::{Context, Result};
use serde_json::Value;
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
    desired: &[Object],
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
    desired: &[Object],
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
    desired: &[Object],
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
    desired: &[Object],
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

    let mut desired_sorted: Vec<&Object> = desired.iter().collect();
    desired_sorted.sort_by_cached_key(|a| op_sort_key(&a.type_name, &a.key));

    for object in desired_sorted {
        let state_match = state
            .backend_id(object.type_name.clone(), object.uid)
            .and_then(|id| observed.by_backend_id(&object.type_name, &id));
        let by_state = state_match.is_some();
        let observed_object = match state_match {
            Some(found) => Some(found),
            None if match_by_key => observed
                .unique_by_key(&object.type_name, &key_string(&object.key))
                .with_context(|| {
                    format!(
                        "cannot match {} {} by key",
                        object.type_name,
                        key_string(&object.key)
                    )
                })?,
            None => None,
        };

        if let Some(obs) = observed_object {
            if adopted.contains(&(object.type_name.clone(), object.uid)) {
                matching.by_key += 1;
                matching.adopted += 1;
            } else if by_state {
                matching.by_state += 1;
            } else {
                matching.by_key += 1;
            }
            let type_schema = schema.types.get(object.type_name.as_str());
            let changes = diff_object(obs, object, type_schema);
            if !changes.is_empty() {
                ops.push(Op::Update {
                    uid: object.uid,
                    type_name: object.type_name.clone(),
                    desired: object.clone(),
                    changes,
                    backend_id: obs.backend_id.clone(),
                });
            }
            if let Some(backend_id) = &obs.backend_id {
                matched.insert((object.type_name.clone(), backend_id.clone()));
            }
        } else {
            matching.to_create += 1;
            ops.push(Op::Create {
                uid: object.uid,
                type_name: object.type_name.clone(),
                desired: object.clone(),
            });
        }
    }

    if allow_delete {
        let mut backend_to_uid = BTreeMap::new();
        for (type_name, index) in state.backend_ids() {
            for (backend_id, uid) in index {
                backend_to_uid.insert((type_name.clone(), backend_id.clone()), *uid);
            }
        }
        for (type_name, backend_id, obs) in observed.backend_indexed() {
            if matched.contains(&(type_name.clone(), backend_id.clone())) {
                continue;
            }
            if let Some(scope) = scope {
                if !scope.contains(type_name.as_str(), &obs.key) {
                    continue;
                }
            }
            let uid = backend_to_uid
                .get(&(type_name.clone(), backend_id.clone()))
                .copied()
                .unwrap_or_else(|| uid_v5(type_name.as_str(), &key_string(&obs.key)));
            let mut refs = schema
                .types
                .get(type_name.as_str())
                .map(|type_schema| collect_referenced_uids(type_schema, &obs.attrs))
                .unwrap_or_default();
            refs.remove(&uid);
            ops.push(Op::Delete {
                uid,
                type_name: type_name.clone(),
                key: obs.key.clone(),
                backend_id: Some(backend_id.clone()),
                refs,
            });
        }
    }

    if defer_cycle_refs {
        break_create_cycles(&mut ops, schema);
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

/// compute field-level diffs for attrs. `type_schema` drives type-aware value
/// comparison so a field's representation (int vs float, numeric string) does
/// not produce a spurious update; an unknown field falls back to raw equality.
fn diff_attrs(
    existing: &JsonMap,
    desired: &JsonMap,
    type_schema: Option<&TypeSchema>,
) -> Vec<FieldChange> {
    let mut changes = Vec::new();
    let null = Value::Null; // borrowed for absent fields; no per-field allocation
    for (field, to) in desired.iter() {
        let from = existing.get(field).unwrap_or(&null);
        let field_type = type_schema.and_then(|ts| {
            ts.fields
                .get(field)
                .or_else(|| ts.key.get(field))
                .map(|fs| &fs.r#type)
        });
        if !field_values_equal(field_type, from, to) {
            changes.push(FieldChange {
                field: field.clone(),
                from: from.clone(),
                to: to.clone(),
            });
        }
    }
    changes
}

fn diff_object(
    existing: &crate::types::ObservedObject,
    desired: &Object,
    type_schema: Option<&TypeSchema>,
) -> Vec<FieldChange> {
    diff_attrs(&existing.attrs, &desired.attrs, type_schema)
}

/// whether observed and desired values are equal for a field of the given
/// declared type. numeric fields compare by value, so a backend that returns
/// `1.0` (or `"1"`) for an int the inventory writes as `1` does not produce a
/// perpetual update; list/map fields compare elementwise under the item/value
/// type. every other type, and an unknown field, compares structurally.
fn field_values_equal(field_type: Option<&FieldType>, from: &Value, to: &Value) -> bool {
    match field_type {
        Some(FieldType::Int) => match (value_as_int(from), value_as_int(to)) {
            (Some(a), Some(b)) => a == b,
            _ => from == to,
        },
        Some(FieldType::Float) => match (value_as_float(from), value_as_float(to)) {
            (Some(a), Some(b)) => a == b,
            _ => from == to,
        },
        Some(FieldType::List { item }) => match (from, to) {
            (Value::Array(a), Value::Array(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|(x, y)| field_values_equal(Some(item), x, y))
            }
            _ => from == to,
        },
        Some(FieldType::Map { value }) => match (from, to) {
            (Value::Object(a), Value::Object(b)) => {
                a.len() == b.len()
                    && a.iter().all(|(k, x)| {
                        b.get(k)
                            .is_some_and(|y| field_values_equal(Some(value), x, y))
                    })
            }
            _ => from == to,
        },
        _ => from == to,
    }
}

/// interpret a value as an integer (json number or numeric string). `i128`
/// covers the full `u64`/`i64` range exactly, unlike an `f64` round-trip.
fn value_as_int(value: &Value) -> Option<i128> {
    match value {
        Value::Number(n) => n
            .as_u64()
            .map(i128::from)
            .or_else(|| n.as_i64().map(i128::from))
            .or_else(|| {
                n.as_f64()
                    .filter(|f| f.is_finite() && f.fract() == 0.0)
                    .map(|f| f as i128)
            }),
        Value::String(s) => s.trim().parse::<i128>().ok(),
        _ => None,
    }
}

/// interpret a value as a float (json number or numeric string).
fn value_as_float(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// stable sort key for desired objects.
fn op_sort_key(type_name: &TypeName, key: &Key) -> (String, String) {
    (type_name.as_str().to_string(), key_string(key))
}

/// deterministic ordering key for a plan op: (type name, op weight, key string).
type OrderKey = (String, u8, String);

/// stable sort key for plan operations.
fn op_order_key(op: &Op) -> OrderKey {
    let (type_name, key, weight) = match op {
        Op::Create {
            type_name, desired, ..
        } => (type_name, key_string(&desired.key), 0u8),
        Op::Update {
            type_name, desired, ..
        } => (type_name, key_string(&desired.key), 1u8),
        Op::Delete { type_name, key, .. } => (type_name, key_string(key), 2u8),
    };
    (type_name.as_str().to_string(), weight, key)
}

/// a create's dependency on another create in the same plan, and whether it can
/// wait: it can when every attr carrying it is an optional non-key field, so the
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
fn break_create_cycles(ops: &mut Vec<Op>, schema: &Schema) {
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
        .map(|&i| create_deps(&ops[i], schema, &node_of))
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
                desired.attrs.remove(field).map(|to| FieldChange {
                    field: field.clone(),
                    from: Value::Null,
                    to,
                })
            })
            .collect();
        ops.push(Op::Update {
            uid: full.uid,
            type_name: full.type_name.clone(),
            desired: full,
            changes,
            backend_id: None,
        });
    }
}

/// the creates `op` references, by node, with the attrs that carry each ref.
fn create_deps(
    op: &Op,
    schema: &Schema,
    node_of: &BTreeMap<Uid, usize>,
) -> BTreeMap<usize, CreateDep> {
    let mut deps: BTreeMap<usize, CreateDep> = BTreeMap::new();
    let (Op::Create { desired, .. }, Some(type_schema)) =
        (op, schema.types.get(op.type_name().as_str()))
    else {
        return deps;
    };
    let mut add = |uids: BTreeSet<Uid>, field: &str, deferrable: bool| {
        for uid in uids {
            if let Some(&node) = node_of.get(&uid) {
                let dep = deps.entry(node).or_insert(CreateDep {
                    deferrable: true,
                    fields: BTreeSet::new(),
                });
                dep.deferrable &= deferrable;
                dep.fields.insert(field.to_string());
            }
        }
    };
    for (field, value) in desired.key.iter() {
        if let Some(field_schema) = type_schema.key.get(field) {
            let mut uids = BTreeSet::new();
            collect_refs_in_value(&field_schema.r#type, value, &mut uids);
            add(uids, field, false);
        }
    }
    for (field, value) in desired.attrs.iter() {
        let Some(field_schema) = type_schema
            .fields
            .get(field)
            .or_else(|| type_schema.key.get(field))
        else {
            continue;
        };
        let mut uids = BTreeSet::new();
        collect_refs_in_value(&field_schema.r#type, value, &mut uids);
        let deferrable = !type_schema.key.contains_key(field) && !field_schema.required;
        add(uids, field, deferrable);
    }
    deps
}

/// walk the creates in dependency order. when the walk stalls, every node left
/// waits on a cycle; pick the first node, by plan order, that sits in a cycle and
/// can defer all its refs into it, drop those edges, and carry on. returns the
/// attrs each chosen node defers.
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

/// collect the referenced uids carried by a value, recursing through list and
/// map containers, using the field's schema to know where refs live.
fn collect_refs_in_value(field_type: &FieldType, value: &Value, out: &mut BTreeSet<Uid>) {
    match field_type {
        FieldType::Ref { .. } => {
            if let Some(uid) = value.as_str().and_then(|raw| Uid::parse_str(raw).ok()) {
                out.insert(uid);
            }
        }
        FieldType::ListRef { .. } => {
            if let Value::Array(items) = value {
                for item in items {
                    if let Some(uid) = item.as_str().and_then(|raw| Uid::parse_str(raw).ok()) {
                        out.insert(uid);
                    }
                }
            }
        }
        FieldType::List { item } => {
            if let Value::Array(items) = value {
                for item_value in items {
                    collect_refs_in_value(item, item_value, out);
                }
            }
        }
        FieldType::Map { value: inner } => {
            if let Value::Object(map) = value {
                for entry in map.values() {
                    collect_refs_in_value(inner, entry, out);
                }
            }
        }
        // scalar leaves carry no refs; enumerated explicitly so a new
        // ref-bearing FieldType variant forces a compile error here.
        FieldType::String
        | FieldType::Text
        | FieldType::Int
        | FieldType::Float
        | FieldType::Bool
        | FieldType::Uuid
        | FieldType::Date
        | FieldType::Datetime
        | FieldType::Time
        | FieldType::Json
        | FieldType::IpAddress
        | FieldType::Cidr
        | FieldType::Prefix
        | FieldType::Mac
        | FieldType::Slug
        | FieldType::Enum { .. } => {}
    }
}

/// collect every uid referenced by an object's attrs (or key) given its schema.
/// fields are looked up in `fields` first, falling back to `key` so that
/// reference-typed key components are picked up too.
fn collect_referenced_uids(
    type_schema: &TypeSchema,
    attrs: &BTreeMap<String, Value>,
) -> BTreeSet<Uid> {
    let mut uids = BTreeSet::new();
    for (field, value) in attrs {
        if let Some(field_schema) = type_schema
            .fields
            .get(field)
            .or_else(|| type_schema.key.get(field))
        {
            collect_refs_in_value(&field_schema.r#type, value, &mut uids);
        }
    }
    uids
}

/// the uids an op depends on. creates/updates draw refs from the desired attrs
/// and key; a delete from its key and the `refs` the planner recorded from the
/// object it deletes.
fn op_referenced_uids(op: &Op, schema: &Schema) -> BTreeSet<Uid> {
    let Some(type_schema) = schema.types.get(op.type_name().as_str()) else {
        return BTreeSet::new();
    };
    match op {
        Op::Create { desired, .. } | Op::Update { desired, .. } => {
            let mut uids = collect_referenced_uids(type_schema, &desired.attrs);
            uids.extend(collect_referenced_uids(type_schema, &desired.key));
            uids
        }
        Op::Delete { key, refs, .. } => {
            let mut uids = collect_referenced_uids(type_schema, key);
            uids.extend(refs.iter().copied());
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
fn ordered_by_refs(ops: &[&Op], schema: &Schema, reverse: bool) -> Vec<Op> {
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
        for referenced in op_referenced_uids(op, schema) {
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
pub fn sort_ops_for_apply(ops: &[Op], schema: &Schema) -> Vec<Op> {
    let (non_deletes, deletes): (Vec<&Op>, Vec<&Op>) =
        ops.iter().partition(|op| !matches!(op, Op::Delete { .. }));

    let mut result = ordered_by_refs(&non_deletes, schema, false);
    result.extend(ordered_by_refs(&deletes, schema, true));
    result
}

/// split `ops` into those whose uid is in `only` and those left out, for applying
/// part of a plan. every op of a selected uid comes along, so a retype or a
/// deferred-ref create and its update stay together. refuses, naming both uids,
/// a uid the ops do not hold and a selection that would leave a selected op
/// without one it depends on: a create or update referencing a planned create
/// left out, or a delete of an object whose referrer's delete is left out.
pub fn select_ops(ops: &[Op], schema: &Schema, only: &BTreeSet<Uid>) -> Result<(Vec<Op>, Vec<Op>)> {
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
        for referenced in op_referenced_uids(op, schema) {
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
    use crate::state::StateStore;
    use crate::types::{ObservedObject, ObservedState};
    use alembic_adapter_sdk::{BackendId, StateData};
    use alembic_core::{
        FieldSchema, FieldType, JsonMap, Key, Object, Schema, TypeName, TypeSchema, Uid,
    };
    use serde_json::json;
    use std::collections::BTreeMap;

    fn make_key(slug: &str) -> Key {
        let mut k = BTreeMap::new();
        k.insert("slug".to_string(), json!(slug));
        Key::from(k)
    }

    fn make_attrs(pairs: &[(&str, serde_json::Value)]) -> JsonMap {
        let mut m = BTreeMap::new();
        for (k, v) in pairs {
            m.insert(k.to_string(), v.clone());
        }
        JsonMap::from(m)
    }

    fn make_object(uid: u128, type_name: &str, slug: &str, attrs: JsonMap) -> Object {
        Object::new(
            Uid::from_u128(uid),
            TypeName::new(type_name),
            make_key(slug),
            attrs,
        )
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

    // --- diff_attrs ---

    #[test]
    fn diff_attrs_compares_by_field_type() {
        let list_of_int = FieldType::List {
            item: Box::new(FieldType::Int),
        };
        let map_of_int = FieldType::Map {
            value: Box::new(FieldType::Int),
        };
        // (field type, observed, desired, whether it is a change)
        let cases: Vec<(
            Option<FieldType>,
            serde_json::Value,
            serde_json::Value,
            bool,
        )> = vec![
            (None, json!("FRA1"), json!("FRA1"), false),
            (Some(FieldType::Int), json!(3.0), json!(3), false),
            (Some(FieldType::Int), json!("3"), json!(3), false),
            (Some(FieldType::Int), json!(3), json!(4), true),
            // no type info: 3.0 vs 3 differ structurally.
            (None, json!(3.0), json!(3), true),
            (Some(FieldType::Float), json!(2), json!(2.0), false),
            (
                Some(list_of_int.clone()),
                json!([1.0, 2.0]),
                json!([1, 2]),
                false,
            ),
            (Some(list_of_int), json!([1.0, 2.0]), json!([1, 9]), true),
            (
                Some(map_of_int.clone()),
                json!({"a": 1, "b": 2}),
                json!({"a": 1.0, "b": 2}),
                false,
            ),
            (
                Some(map_of_int.clone()),
                json!({"a": 1, "b": 2}),
                json!({"a": 1}),
                true,
            ),
            // same length, differing key set.
            (
                Some(map_of_int),
                json!({"a": 1, "b": 2}),
                json!({"a": 1, "c": 2}),
                true,
            ),
            (Some(ref_t()), uref(7), uref(7), false),
            (Some(ref_t()), uref(7), uref(8), true),
            (
                Some(list_ref_t()),
                json!([uref(7), uref(8)]),
                json!([uref(7), uref(8)]),
                false,
            ),
            (
                Some(list_ref_t()),
                json!([uref(7), uref(8)]),
                json!([uref(7), uref(9)]),
                true,
            ),
            (
                Some(FieldType::Json),
                json!({"nested": true}),
                json!({"nested": false}),
                true,
            ),
        ];
        for (r#type, existing, desired, changed) in cases {
            let ts = r#type.clone().map(|r#type| TypeSchema {
                key: BTreeMap::new(),
                fields: BTreeMap::from([("f".to_string(), field(r#type))]),
            });
            let changes = diff_attrs(
                &make_attrs(&[("f", existing.clone())]),
                &make_attrs(&[("f", desired.clone())]),
                ts.as_ref(),
            );
            assert_eq!(
                changes.len(),
                usize::from(changed),
                "{type:?}: {existing} -> {desired}: {changes:?}"
            );
        }
    }

    #[test]
    fn diff_attrs_field_changed() {
        let existing = make_attrs(&[("name", json!("FRA1"))]);
        let desired = make_attrs(&[("name", json!("FRA2"))]);
        let changes = diff_attrs(&existing, &desired, None);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field, "name");
        assert_eq!(changes[0].from, json!("FRA1"));
        assert_eq!(changes[0].to, json!("FRA2"));
    }

    #[test]
    fn diff_attrs_field_added() {
        let existing = make_attrs(&[]);
        let desired = make_attrs(&[("name", json!("FRA1"))]);
        let changes = diff_attrs(&existing, &desired, None);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field, "name");
        assert_eq!(changes[0].from, json!(null));
        assert_eq!(changes[0].to, json!("FRA1"));
    }

    #[test]
    fn diff_attrs_field_removed_in_desired_is_ignored() {
        let existing = make_attrs(&[("name", json!("FRA1")), ("extra", json!(true))]);
        let desired = make_attrs(&[("name", json!("FRA1"))]);
        let changes = diff_attrs(&existing, &desired, None);
        assert!(changes.is_empty());
    }

    #[test]
    fn diff_attrs_multiple_changes() {
        let existing = make_attrs(&[("a", json!(1)), ("b", json!(2))]);
        let desired = make_attrs(&[("a", json!(10)), ("b", json!(20))]);
        let changes = diff_attrs(&existing, &desired, None);
        assert_eq!(changes.len(), 2);
        let fields: Vec<&str> = changes.iter().map(|c| c.field.as_str()).collect();
        assert!(fields.contains(&"a"));
        assert!(fields.contains(&"b"));
    }

    // --- plan() ---

    #[test]
    fn plan_creates_for_new_objects() {
        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1",
            make_attrs(&[("name", json!("FRA1"))]),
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
            make_attrs(&[("name", json!("FRA2"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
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
                .insert(ObservedObject {
                    type_name: TypeName::new("dcim.site"),
                    key: make_key(slug),
                    attrs: make_attrs(&[]),
                    backend_id: Some(BackendId::Int(id)),
                })
                .unwrap();
        }
        let scope = Scope(BTreeMap::from([(
            "dcim.site".to_string(),
            BTreeMap::from([(
                "slug".to_string(),
                alembic_core::ScopeValues::One(json!("fra1")),
            )]),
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
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.device"),
                key: make_key("leaf01"),
                attrs: make_attrs(&[]),
                backend_id: Some(BackendId::Int(200)),
            })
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
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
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
    fn plan_matched_objects_not_deleted() {
        let desired = vec![make_object(
            1,
            "dcim.site",
            "fra1",
            make_attrs(&[("name", json!("FRA1"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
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
            make_attrs(&[("name", json!("FRA1"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.device"),
                key: make_key("leaf01"),
                attrs: make_attrs(&[]),
                backend_id: Some(BackendId::Int(100)),
            })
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
                make_attrs(&[("name", json!("FRA1-new"))]),
            ),
            make_object(
                2,
                "dcim.site",
                "ams1",
                make_attrs(&[("name", json!("AMS1"))]),
            ),
        ];
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("lhr1"),
                attrs: make_attrs(&[("name", json!("LHR1"))]),
                backend_id: Some(BackendId::Int(200)),
            })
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
            make_attrs(&[("name", json!("FRA2"))]),
        )];
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1-old"),
                attrs: make_attrs(&[("name", json!("FRA1"))]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();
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
        assert_eq!(result.ops.len(), 1);
        assert!(matches!(
            &result.ops[0],
            Op::Update {
                backend_id: Some(BackendId::Int(100)),
                ..
            }
        ));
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

        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();

        let result = plan(&[], &observed, &state, &empty_schema(), None, true, true).unwrap();
        assert_eq!(result.ops.len(), 1);
        match &result.ops[0] {
            Op::Delete { uid, .. } => {
                assert_eq!(*uid, Uid::from_u128(42));
                assert_ne!(*uid, uid_v5("dcim.site", &key_string(&make_key("fra1"))));
            }
            other => panic!("expected delete, got {other:?}"),
        }
    }

    #[test]
    fn plan_delete_untracked_uses_v5_fallback() {
        // no state mapping (empty_state): the delete uid falls back to the
        // deterministic key-derived v5 uid. the untracked twin of
        // plan_delete_uses_tracked_uid.
        let mut observed = ObservedState::default();
        observed
            .insert(ObservedObject {
                type_name: TypeName::new("dcim.site"),
                key: make_key("fra1"),
                attrs: make_attrs(&[]),
                backend_id: Some(BackendId::Int(100)),
            })
            .unwrap();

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
    fn sort_ops_deletes_last() {
        let ops = vec![
            Op::Delete {
                uid: Uid::from_u128(1),
                type_name: TypeName::new("a.type"),
                key: make_key("a"),
                backend_id: None,
                refs: Default::default(),
            },
            Op::Delete {
                uid: Uid::from_u128(2),
                type_name: TypeName::new("z.type"),
                key: make_key("z"),
                backend_id: None,
                refs: Default::default(),
            },
        ];
        let sorted = sort_ops_for_apply(&ops, &empty_schema());
        // both deletes come last, sorted alphabetically by type
        assert!(
            matches!(&sorted[0], Op::Delete { type_name, .. } if type_name.as_str() == "a.type")
        );
        assert!(
            matches!(&sorted[1], Op::Delete { type_name, .. } if type_name.as_str() == "z.type")
        );
    }

    #[test]
    fn sort_ops_empty_input() {
        let sorted = sort_ops_for_apply(&[], &empty_schema());
        assert!(sorted.is_empty());
    }

    #[test]
    fn sort_ops_preserves_create_update_order() {
        let ops = vec![
            Op::Update {
                uid: Uid::from_u128(2),
                type_name: TypeName::new("dcim.site"),
                desired: make_object(2, "dcim.site", "ams1", make_attrs(&[])),
                changes: vec![],
                backend_id: None,
            },
            Op::Create {
                uid: Uid::from_u128(1),
                type_name: TypeName::new("dcim.site"),
                desired: make_object(1, "dcim.site", "aaa1", make_attrs(&[])),
            },
        ];
        let sorted = sort_ops_for_apply(&ops, &empty_schema());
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
        let mut key = BTreeMap::new();
        key.insert("slug".to_string(), field(FieldType::Slug));
        let mut types = BTreeMap::new();
        types.insert(
            "node".to_string(),
            TypeSchema {
                key,
                fields: field_map,
            },
        );
        Schema { types }
    }

    /// a uuid string ref value for the given uid.
    fn uref(uid: u128) -> serde_json::Value {
        json!(Uid::from_u128(uid).to_string())
    }

    fn create_node(uid: u128, slug: &str, attrs: JsonMap) -> Op {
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
        let schema = node_schema(&[("next", ref_t())]);
        let ops = vec![
            create_node(1, "a", make_attrs(&[("next", uref(2))])),
            create_node(2, "b", make_attrs(&[("next", uref(3))])),
            create_node(3, "c", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
        // referenced objects are created before the objects referencing them.
        assert!(order_index(&sorted, 3) < order_index(&sorted, 2));
        assert!(order_index(&sorted, 2) < order_index(&sorted, 1));
    }

    /// a node goes only after every node of the level before it, so ops that do
    /// not depend on each other stay together for an adapter to batch.
    #[test]
    fn toposort_places_a_level_at_a_time() {
        let schema = node_schema(&[("next", ref_t())]);
        let ops = vec![
            create_node(1, "a", make_attrs(&[("next", uref(3))])),
            create_node(2, "b", make_attrs(&[("next", uref(4))])),
            create_node(3, "c", make_attrs(&[])),
            create_node(4, "d", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
        let uids: Vec<u128> = sorted.iter().map(|op| op.uid().as_u128()).collect();
        assert_eq!(uids, [3, 4, 1, 2]);
    }

    /// a node depending on a cycle waits for the whole cycle, whatever its key.
    #[test]
    fn toposort_places_a_cycle_before_what_depends_on_it() {
        let schema = node_schema(&[("next", ref_t())]);
        let ops = vec![
            create_node(1, "m", make_attrs(&[("next", uref(2))])),
            create_node(2, "n", make_attrs(&[("next", uref(1))])),
            create_node(3, "a", make_attrs(&[("next", uref(1))])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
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
        let schema = node_schema(&[("next", ref_t())]);
        let ops = vec![delete_node(1, "a", &[]), delete_node(2, "z", &[1])];
        let sorted = sort_ops_for_apply(&ops, &schema);
        assert!(order_index(&sorted, 2) < order_index(&sorted, 1));
    }

    #[test]
    fn a_planned_delete_records_the_refs_of_the_object() {
        let schema = node_schema(&[("next", ref_t())]);
        let mut state = empty_state();
        state.set_backend_id(TypeName::new("node"), Uid::from_u128(1), BackendId::Int(1));
        state.set_backend_id(TypeName::new("node"), Uid::from_u128(2), BackendId::Int(2));
        let mut observed = ObservedState::default();
        for (id, slug, attrs) in [
            (1, "role", make_attrs(&[])),
            (2, "device", make_attrs(&[("next", uref(1))])),
        ] {
            observed
                .insert(ObservedObject {
                    type_name: TypeName::new("node"),
                    key: make_key(slug),
                    attrs,
                    backend_id: Some(BackendId::Int(id)),
                })
                .unwrap();
        }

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
        let schema = node_schema(&[("parent", ref_t()), ("left", ref_t()), ("right", ref_t())]);
        let ops = vec![
            create_node(1, "d", make_attrs(&[("left", uref(2)), ("right", uref(3))])),
            create_node(2, "b", make_attrs(&[("parent", uref(4))])),
            create_node(3, "c", make_attrs(&[("parent", uref(4))])),
            create_node(4, "a", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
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
        let schema = node_schema(&[("members", list_ref_t())]);
        let ops = vec![
            create_node(
                1,
                "a",
                make_attrs(&[("members", json!([uref(2), uref(3), uref(4)]))]),
            ),
            create_node(2, "b", make_attrs(&[])),
            create_node(3, "c", make_attrs(&[])),
            create_node(4, "d", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
        let a = order_index(&sorted, 1);
        assert!(order_index(&sorted, 2) < a);
        assert!(order_index(&sorted, 3) < a);
        assert!(order_index(&sorted, 4) < a);
    }

    #[test]
    fn toposort_refs_nested_in_list_and_map() {
        let schema = node_schema(&[
            (
                "group",
                FieldType::List {
                    item: Box::new(ref_t()),
                },
            ),
            (
                "lookup",
                FieldType::Map {
                    value: Box::new(ref_t()),
                },
            ),
        ]);
        let ops = vec![
            create_node(
                1,
                "a",
                make_attrs(&[
                    ("group", json!([uref(2)])),
                    ("lookup", json!({ "k": uref(3) })),
                ]),
            ),
            create_node(2, "b", make_attrs(&[])),
            create_node(3, "c", make_attrs(&[])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
        let a = order_index(&sorted, 1);
        assert!(order_index(&sorted, 2) < a, "ref nested in list");
        assert!(order_index(&sorted, 3) < a, "ref nested in map");
    }

    #[test]
    fn toposort_reference_cycle_falls_back_to_stable_order() {
        let schema = node_schema(&[("next", ref_t())]);
        let ops = vec![
            create_node(1, "aaa", make_attrs(&[("next", uref(2))])),
            create_node(2, "bbb", make_attrs(&[("next", uref(1))])),
        ];
        let sorted = sort_ops_for_apply(&ops, &schema);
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
        let mut node_key = BTreeMap::new();
        node_key.insert("slug".to_string(), field(FieldType::Slug));
        let mut child_key = BTreeMap::new();
        child_key.insert("parent".to_string(), field(ref_t()));
        child_key.insert("slug".to_string(), field(FieldType::Slug));
        let mut types = BTreeMap::new();
        types.insert(
            "node".to_string(),
            TypeSchema {
                key: node_key,
                fields: BTreeMap::new(),
            },
        );
        types.insert(
            "child".to_string(),
            TypeSchema {
                key: child_key,
                fields: BTreeMap::new(),
            },
        );
        let schema = Schema { types };

        let parent_key = Key::from(BTreeMap::from([("slug".to_string(), json!("p"))]));
        let child_key_val = Key::from(BTreeMap::from([
            ("parent".to_string(), uref(1)),
            ("slug".to_string(), json!("c")),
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
        let sorted = sort_ops_for_apply(&ops, &schema);
        assert!(
            order_index(&sorted, 2) < order_index(&sorted, 1),
            "child deleted before the parent it references"
        );
        assert!(sorted.iter().all(|op| matches!(op, Op::Delete { .. })));
    }

    #[test]
    fn toposort_keeps_deletes_after_creates_and_updates() {
        let schema = node_schema(&[("next", ref_t())]);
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
        let sorted = sort_ops_for_apply(&ops, &schema);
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

    /// an interface keyed by its device.
    fn device_interface_schema() -> Schema {
        let device = TypeSchema {
            key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
            fields: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
        };
        let interface = TypeSchema {
            key: BTreeMap::from([
                ("device".to_string(), field(ref_to("dcim.device"))),
                ("name".to_string(), field(FieldType::String)),
            ]),
            fields: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
        };
        Schema {
            types: BTreeMap::from([
                ("dcim.device".to_string(), device),
                ("dcim.interface".to_string(), interface),
            ]),
        }
    }

    fn device_op(uid: u128, delete: bool) -> Op {
        let key = Key::from(BTreeMap::from([("name".to_string(), json!("leaf1"))]));
        selection_op(uid, "dcim.device", key, delete)
    }

    fn interface_op(uid: u128, device: u128, delete: bool) -> Op {
        let key = Key::from(BTreeMap::from([
            (
                "device".to_string(),
                json!(Uid::from_u128(device).to_string()),
            ),
            ("name".to_string(), json!("eth0")),
        ]));
        selection_op(uid, "dcim.interface", key, delete)
    }

    fn selection_op(uid: u128, type_name: &str, key: Key, delete: bool) -> Op {
        let uid = Uid::from_u128(uid);
        let type_name = TypeName::new(type_name);
        if delete {
            return Op::Delete {
                uid,
                type_name,
                key,
                backend_id: None,
                refs: Default::default(),
            };
        }
        Op::Create {
            uid,
            type_name: type_name.clone(),
            desired: Object::new(uid, type_name, key, JsonMap::default()).unwrap(),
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
        let (selected, skipped) =
            select_ops(&ops, &device_interface_schema(), &only(&[1, 2])).unwrap();
        let uids = |ops: &[Op]| ops.iter().map(|op| op.uid().as_u128()).collect::<Vec<_>>();
        assert_eq!(uids(&selected), vec![1, 2]);
        assert_eq!(uids(&skipped), vec![3]);
    }

    #[test]
    fn select_ops_refuses_a_create_whose_planned_ref_is_left_out() {
        let ops = vec![device_op(1, false), interface_op(2, 1, false)];
        let err = select_ops(&ops, &device_interface_schema(), &only(&[2])).unwrap_err();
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
        let err = select_ops(&ops, &device_interface_schema(), &only(&[1])).unwrap_err();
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
        select_ops(&ops, &device_interface_schema(), &only(&[2])).unwrap();
    }

    #[test]
    fn select_ops_refuses_a_uid_the_plan_does_not_hold() {
        let ops = vec![device_op(1, false)];
        let err = select_ops(&ops, &device_interface_schema(), &only(&[1, 9])).unwrap_err();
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

    /// netbox's primary_ip4 cycle: a device names its primary ip, the ip is
    /// assigned to an interface, and the interface is keyed by the device.
    fn device_ip_schema() -> Schema {
        let device = TypeSchema {
            key: BTreeMap::from([("name".to_string(), field(FieldType::String))]),
            fields: BTreeMap::from([
                ("name".to_string(), field(FieldType::String)),
                ("primary_ip4".to_string(), field(ref_to("ipam.ip_address"))),
            ]),
        };
        let interface = TypeSchema {
            key: BTreeMap::from([
                ("device".to_string(), field(ref_to("dcim.device"))),
                ("name".to_string(), field(FieldType::String)),
            ]),
            fields: BTreeMap::from([
                ("device".to_string(), field(ref_to("dcim.device"))),
                ("name".to_string(), field(FieldType::String)),
            ]),
        };
        let ip = TypeSchema {
            key: BTreeMap::from([("address".to_string(), field(FieldType::String))]),
            fields: BTreeMap::from([
                ("address".to_string(), field(FieldType::String)),
                (
                    "assigned_object".to_string(),
                    field(ref_to("dcim.interface")),
                ),
            ]),
        };
        Schema {
            types: BTreeMap::from([
                ("dcim.device".to_string(), device),
                ("dcim.interface".to_string(), interface),
                ("ipam.ip_address".to_string(), ip),
            ]),
        }
    }

    fn device_ip_objects() -> Vec<Object> {
        let device = Object::new(
            Uid::from_u128(1),
            TypeName::new("dcim.device"),
            Key::from(BTreeMap::from([("name".to_string(), json!("leaf01"))])),
            make_attrs(&[("name", json!("leaf01")), ("primary_ip4", uref(3))]),
        )
        .unwrap();
        let interface = Object::new(
            Uid::from_u128(2),
            TypeName::new("dcim.interface"),
            Key::from(BTreeMap::from([
                ("device".to_string(), uref(1)),
                ("name".to_string(), json!("eth0")),
            ])),
            make_attrs(&[("device", uref(1)), ("name", json!("eth0"))]),
        )
        .unwrap();
        let ip = Object::new(
            Uid::from_u128(3),
            TypeName::new("ipam.ip_address"),
            Key::from(BTreeMap::from([(
                "address".to_string(),
                json!("10.0.0.10/24"),
            )])),
            make_attrs(&[
                ("address", json!("10.0.0.10/24")),
                ("assigned_object", uref(2)),
            ]),
        )
        .unwrap();
        vec![device, interface, ip]
    }

    fn plan_new(desired: &[Object], schema: &Schema) -> Plan {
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

    fn create_attrs(plan: &Plan, uid: u128) -> &JsonMap {
        plan.ops
            .iter()
            .find_map(|op| match op {
                Op::Create {
                    uid: u, desired, ..
                } if u.as_u128() == uid => Some(&desired.attrs),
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
        assert_eq!(create_attrs(&plan, 1).get("name"), Some(&json!("leaf01")));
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
        assert_eq!(desired.attrs.get("primary_ip4"), Some(&uref(3)));
        assert_eq!(
            changes,
            &vec![FieldChange {
                field: "primary_ip4".to_string(),
                from: Value::Null,
                to: uref(3),
            }]
        );
        assert!(backend_id.is_none());
    }

    #[test]
    fn apply_order_runs_the_completing_update_after_the_cycle() {
        let schema = device_ip_schema();
        let plan = plan_new(&device_ip_objects(), &schema);
        let sorted = sort_ops_for_apply(&plan.ops, &schema);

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
        let plan = plan_new(&desired, &schema);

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
        let plan = plan_new(&desired, &schema);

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
