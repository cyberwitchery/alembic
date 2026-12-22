//! bringing a read into uid space. a read returns each object as the backend
//! holds it, its refs naming backend ids; a plan and its ops name uids.
//!
//! an object answers to the uid state binds its backend id to, or else to the
//! one its key derives. a ref resolves the same way through its target: by
//! state, or by the target as this read returned it.

use alembic_core::tree::RefId;
use alembic_core::{uid_v5, BackendId, Fields, Node, Observed, Ref, TypeName, Uid, Value};
use std::collections::BTreeMap;
use std::fmt;
use thiserror::Error;

/// a read returned an object without the key matching and a derived uid go by.
#[derive(Debug, Error)]
pub enum LiftError {
    #[error("the read returned {object} with no key fields named")]
    Keyless { object: String },
    #[error("the read returned {object} without its key field `{field}`: a key field must be declared in `fields:` and returned by the backend")]
    MissingKeyField { object: String, field: String },
}

/// a ref a read returned whose target has no uid.
#[derive(Debug, Clone, PartialEq)]
pub struct UnresolvedRef {
    /// the field holding the ref, as `<type>.<field>`.
    pub field: String,
    pub target: TypeName,
    pub id: BackendId,
    pub cause: UnresolvedCause,
    /// the ref is in the key of an object state does not bind, so that object's
    /// own uid cannot be derived.
    pub identity: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnresolvedCause {
    /// state does not bind the id and the read did not return the object.
    Unobserved,
    /// the target was read, but its key and this object's reference each other,
    /// so neither derives a uid first.
    KeyCycle,
}

impl fmt::Display for UnresolvedRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} -> {} {}: ", self.field, self.target, self.id)?;
        match self.cause {
            UnresolvedCause::Unobserved => write!(
                f,
                "state binds no {} to that backend id and the read did not return one, so there is no uid to point at",
                self.target
            ),
            UnresolvedCause::KeyCycle => write!(
                f,
                "the {} it names was read, but the two are keyed on each other, so neither derives a uid",
                self.target
            ),
        }
    }
}

/// a read in uid space, with the refs that could not be brought there. such a
/// ref is held as the bare backend id, as json, where it equals no uid.
#[derive(Debug, Clone)]
pub struct Lifted {
    /// a node per object of the read, in its order.
    pub nodes: Vec<Node>,
    pub unresolved: Vec<UnresolvedRef>,
}

/// where the walk stands on one object's uid.
#[derive(Clone, Copy)]
enum Slot {
    Unvisited,
    /// its key is being lifted; reaching it again means a key cycle.
    Deriving,
    Known(Uid),
}

struct Lifter<'a> {
    objects: &'a [Observed],
    by_id: BTreeMap<(&'a TypeName, &'a BackendId), usize>,
    bound: &'a BTreeMap<TypeName, BTreeMap<BackendId, Uid>>,
    uids: Vec<Slot>,
    unresolved: Vec<UnresolvedRef>,
}

impl Lifter<'_> {
    /// the uid state binds `id` to.
    fn bound(&self, ty: &TypeName, id: &BackendId) -> Option<Uid> {
        self.bound.get(ty)?.get(id).copied()
    }

    /// the uid object `index` answers to: the one state binds, else the one
    /// its lifted key derives.
    fn settle(&mut self, index: usize) -> Uid {
        let object = &self.objects[index];
        let id = object.backend_id.as_ref();
        let uid = match id.and_then(|id| self.bound(&object.ty.name, id)) {
            Some(uid) => uid,
            None => {
                self.uids[index] = Slot::Deriving;
                let key = self.lift_fields(object, &object.key().0, true);
                uid_v5(object.ty.name.as_str(), &object.ty.key_of(&key).to_string())
            }
        };
        self.uids[index] = Slot::Known(uid);
        uid
    }

    /// the uid a ref's target answers to, or why it has none.
    fn resolve(&mut self, reference: &Ref<BackendId>) -> Result<Uid, UnresolvedCause> {
        if let Some(uid) = self.bound(&reference.target, &reference.id) {
            return Ok(uid);
        }
        let index = *self
            .by_id
            .get(&(&reference.target, &reference.id))
            .ok_or(UnresolvedCause::Unobserved)?;
        match self.uids[index] {
            Slot::Known(uid) => Ok(uid),
            Slot::Deriving => Err(UnresolvedCause::KeyCycle),
            Slot::Unvisited => Ok(self.settle(index)),
        }
    }

    /// `fields` of `object` with every ref lifted. `identity` says the fields
    /// are a key a uid is being derived from.
    fn lift_fields(
        &mut self,
        object: &Observed,
        fields: &Fields<BackendId>,
        identity: bool,
    ) -> Fields {
        fields
            .iter()
            .map(|(name, value)| {
                let lifted =
                    value
                        .clone()
                        .map_refs(&mut |reference| match self.resolve(&reference) {
                            Ok(uid) => Value::Ref(Ref {
                                target: reference.target,
                                id: uid,
                            }),
                            Err(cause) => {
                                let unresolved = UnresolvedRef {
                                    field: format!("{}.{name}", object.ty.name),
                                    target: reference.target,
                                    id: reference.id.clone(),
                                    cause,
                                    identity,
                                };
                                // a key is lifted for its uid and again with the
                                // rest of the fields, and two objects can hold
                                // the same ref: one report, which says it decides
                                // identity if it does for any of them.
                                match self.unresolved.iter_mut().find(|seen| {
                                    seen.field == unresolved.field
                                        && seen.target == unresolved.target
                                        && seen.id == unresolved.id
                                }) {
                                    Some(seen) => seen.identity |= identity,
                                    None => self.unresolved.push(unresolved),
                                }
                                Value::Json(reference.id.to_json())
                            }
                        });
                (name.clone(), lifted)
            })
            .collect()
    }
}

/// refuse an object the read returned without its key.
fn keyed(object: &Observed) -> Result<(), LiftError> {
    let name = &object.ty.name;
    let at = || match &object.backend_id {
        Some(id) => format!("{name} {id}"),
        None => name.to_string(),
    };
    if object.ty.key.is_empty() {
        return Err(LiftError::Keyless { object: at() });
    }
    let mut key = object.ty.key.iter();
    match key.find(|field| !object.fields.contains_key(*field)) {
        Some(field) => Err(LiftError::MissingKeyField {
            object: at(),
            field: field.clone(),
        }),
        None => Ok(()),
    }
}

/// bring `objects` into uid space under what state binds, given as
/// [`StateData::by_backend_id`](crate::StateData::by_backend_id) indexes it.
pub fn lift(
    objects: &[Observed],
    bound: &BTreeMap<TypeName, BTreeMap<BackendId, Uid>>,
) -> Result<Lifted, LiftError> {
    objects.iter().try_for_each(keyed)?;
    let mut lifter = Lifter {
        objects,
        by_id: objects
            .iter()
            .enumerate()
            .filter_map(|(index, object)| {
                Some(((&object.ty.name, object.backend_id.as_ref()?), index))
            })
            .collect(),
        bound,
        uids: vec![Slot::Unvisited; objects.len()],
        unresolved: Vec::new(),
    };
    let nodes = objects
        .iter()
        .enumerate()
        .map(|(index, object)| {
            let uid = match lifter.uids[index] {
                Slot::Known(uid) => uid,
                Slot::Unvisited | Slot::Deriving => lifter.settle(index),
            };
            let fields = lifter.lift_fields(object, &object.fields, false);
            Node::new(uid, object.ty.clone(), fields)
        })
        .collect();
    Ok(Lifted {
        nodes,
        unresolved: lifter.unresolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_core::{Key, Type};
    use serde_json::json;
    use std::sync::Arc;

    type Read = Value<BackendId>;

    fn id(n: u64) -> BackendId {
        BackendId::Int(n)
    }

    /// a ref as a backend holds it: the target's own id.
    fn to(target: &str, n: u64) -> Read {
        Value::Ref(Ref::new(target, id(n)))
    }

    /// a ref as the engine holds it.
    fn uref(target: &str, uid: Uid) -> Value {
        Value::Ref(Ref::new(target, uid))
    }

    fn read(type_name: &str, key: &[&str], n: u64, fields: &[(&str, Read)]) -> Observed {
        Observed {
            ty: Arc::new(Type::new(type_name, key.iter().copied())),
            backend_id: Some(id(n)),
            fields: fields
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect(),
        }
    }

    fn site(n: u64, slug: &str) -> Observed {
        read("dcim.site", &["slug"], n, &[("slug", Value::str(slug))])
    }

    /// a device keyed by its site and name.
    fn device(n: u64, site: u64, name: &str) -> Observed {
        read(
            "dcim.device",
            &["site", "name"],
            n,
            &[("site", to("dcim.site", site)), ("name", Value::str(name))],
        )
    }

    /// an interface keyed by its device and name.
    fn interface(n: u64, device: u64, name: &str) -> Observed {
        read(
            "dcim.interface",
            &["device", "name"],
            n,
            &[
                ("device", to("dcim.device", device)),
                ("name", Value::str(name)),
            ],
        )
    }

    type Bound = BTreeMap<TypeName, BTreeMap<BackendId, Uid>>;

    fn state(bindings: &[(&str, u128, u64)]) -> Bound {
        let mut bound = Bound::new();
        for &(type_name, uid, n) in bindings {
            let ids = bound.entry(TypeName::new(type_name)).or_default();
            ids.insert(id(n), Uid::from_u128(uid));
        }
        bound
    }

    /// a lifted read, its nodes under the backend ids they were read with.
    struct ById {
        nodes: BTreeMap<(String, Option<BackendId>), Node>,
        unresolved: Vec<UnresolvedRef>,
    }

    fn lifted(objects: Vec<Observed>, bound: &Bound) -> ById {
        let Lifted { nodes, unresolved } = lift(&objects, bound).unwrap();
        let ids = objects
            .iter()
            .map(|object| (object.ty.name.to_string(), object.backend_id.clone()));
        ById {
            nodes: ids.zip(nodes).collect(),
            unresolved,
        }
    }

    /// the uid `fields` derive as the key of a `type_name`.
    fn key_uid(type_name: &str, fields: &[(&str, Value)]) -> Uid {
        let key = Key(fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect());
        uid_v5(type_name, &key.to_string())
    }

    fn node<'a>(lifted: &'a ById, type_name: &str, n: u64) -> &'a Node {
        &lifted.nodes[&(type_name.to_string(), Some(id(n)))]
    }

    #[test]
    fn a_state_bound_object_keeps_its_uid() {
        let state = state(&[("dcim.site", 42, 100)]);
        let lifted = lifted(vec![site(100, "fra1")], &state);

        let site = node(&lifted, "dcim.site", 100);
        assert_eq!(site.uid, Uid::from_u128(42));
        assert_eq!(site.fields["slug"], Value::str("fra1"));
        assert!(lifted.unresolved.is_empty());
    }

    #[test]
    fn an_unbound_object_answers_to_the_uid_its_key_derives() {
        let lifted = lifted(vec![site(100, "fra1")], &state(&[]));

        let uid = node(&lifted, "dcim.site", 100).uid;
        assert_eq!(uid, key_uid("dcim.site", &[("slug", Value::str("fra1"))]));
        // the uid dcim.site keyed slug=fra1 mints, pinned.
        assert_eq!(
            uid,
            Uid::parse_str("8c998348-947f-568d-bbb0-efbed3c3f903").unwrap()
        );
    }

    /// a bound-only read returns the device without the site it points at.
    #[test]
    fn a_ref_resolves_through_state() {
        let state = state(&[("dcim.site", 42, 100), ("dcim.device", 7, 2)]);
        let lifted = lifted(vec![device(2, 100, "leaf01")], &state);

        let device = node(&lifted, "dcim.device", 2);
        assert_eq!(device.uid, Uid::from_u128(7));
        assert_eq!(device.fields["site"], uref("dcim.site", Uid::from_u128(42)));
        assert!(lifted.unresolved.is_empty());
    }

    #[test]
    fn a_ref_to_an_unbound_object_resolves_through_the_read() {
        let lifted = lifted(
            vec![device(2, 100, "leaf01"), site(100, "fra1")],
            &state(&[]),
        );

        let site_uid = node(&lifted, "dcim.site", 100).uid;
        assert_eq!(
            node(&lifted, "dcim.device", 2).fields["site"],
            uref("dcim.site", site_uid)
        );
        assert!(lifted.unresolved.is_empty());
    }

    /// a binding only holds under its type: the same id under another type
    /// names another object.
    #[test]
    fn a_ref_resolves_under_its_target_type() {
        let state = state(&[("dcim.rack", 9, 100)]);
        let lifted = lifted(vec![device(2, 100, "leaf01"), site(100, "fra1")], &state);

        let site_uid = node(&lifted, "dcim.site", 100).uid;
        assert_ne!(site_uid, Uid::from_u128(9));
        assert_eq!(
            node(&lifted, "dcim.device", 2).fields["site"],
            uref("dcim.site", site_uid)
        );
    }

    #[test]
    fn a_ref_keyed_chain_derives_in_any_read_order() {
        let site_uid = key_uid("dcim.site", &[("slug", Value::str("fra1"))]);
        let device_uid = key_uid(
            "dcim.device",
            &[
                ("site", uref("dcim.site", site_uid)),
                ("name", Value::str("leaf01")),
            ],
        );
        let interface_uid = key_uid(
            "dcim.interface",
            &[
                ("device", uref("dcim.device", device_uid)),
                ("name", Value::str("eth0")),
            ],
        );
        let objects = [
            site(1, "fra1"),
            device(2, 1, "leaf01"),
            interface(3, 2, "eth0"),
        ];
        for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0], [2, 0, 1]] {
            let read = order.iter().map(|&i| objects[i].clone()).collect();
            let lifted = lifted(read, &state(&[]));
            assert!(lifted.unresolved.is_empty(), "{order:?}");
            assert_eq!(node(&lifted, "dcim.site", 1).uid, site_uid, "{order:?}");
            assert_eq!(node(&lifted, "dcim.device", 2).uid, device_uid, "{order:?}");
            let interface = node(&lifted, "dcim.interface", 3);
            assert_eq!(interface.uid, interface_uid, "{order:?}");
            assert_eq!(
                interface.fields["device"],
                uref("dcim.device", device_uid),
                "{order:?}"
            );
        }
    }

    /// a chain bound part of the way: the bound parent's uid is state's, and
    /// the child's key derives from it.
    #[test]
    fn an_unbound_child_derives_from_its_bound_parent() {
        let state = state(&[("dcim.site", 42, 1)]);
        let lifted = lifted(vec![device(2, 1, "leaf01"), site(1, "fra1")], &state);

        assert_eq!(
            node(&lifted, "dcim.device", 2).uid,
            key_uid(
                "dcim.device",
                &[
                    ("site", uref("dcim.site", Uid::from_u128(42))),
                    ("name", Value::str("leaf01")),
                ],
            )
        );
    }

    /// a device points at its primary ip, and the ip is keyed on the device:
    /// only the ip's key depends on the other object, so both get a uid.
    #[test]
    fn a_ref_outside_the_key_holds_nothing_back() {
        let device = read(
            "dcim.device",
            &["name"],
            2,
            &[
                ("name", Value::str("leaf01")),
                ("primary_ip", to("ipam.ip", 5)),
            ],
        );
        let ip = read(
            "ipam.ip",
            &["device", "address"],
            5,
            &[
                ("device", to("dcim.device", 2)),
                ("address", Value::str("10.0.0.1/32")),
            ],
        );
        for read in [vec![device.clone(), ip.clone()], vec![ip, device]] {
            let lifted = lifted(read, &state(&[]));
            assert!(lifted.unresolved.is_empty());
            let device_uid = key_uid("dcim.device", &[("name", Value::str("leaf01"))]);
            let ip_uid = key_uid(
                "ipam.ip",
                &[
                    ("device", uref("dcim.device", device_uid)),
                    ("address", Value::str("10.0.0.1/32")),
                ],
            );
            let device = node(&lifted, "dcim.device", 2);
            assert_eq!(device.uid, device_uid);
            assert_eq!(device.fields["primary_ip"], uref("ipam.ip", ip_uid));
            assert_eq!(node(&lifted, "ipam.ip", 5).uid, ip_uid);
        }
    }

    #[test]
    fn refs_in_lists_and_maps_are_lifted() {
        let tagged = read(
            "dcim.device",
            &["name"],
            2,
            &[
                ("name", Value::str("leaf01")),
                (
                    "tags",
                    Value::List(vec![to("extras.tag", 1), to("extras.tag", 2)]),
                ),
                (
                    "uplinks",
                    Value::Map([("a".to_string(), to("extras.tag", 1))].into()),
                ),
                // what the field's type could not read is carried as it came.
                ("comments", Value::Json(json!({ "id": 1 }))),
            ],
        );
        let state = state(&[("extras.tag", 11, 1), ("extras.tag", 12, 2)]);
        let lifted = lifted(vec![tagged], &state);

        let tag = |uid: u128| uref("extras.tag", Uid::from_u128(uid));
        let device = node(&lifted, "dcim.device", 2);
        assert_eq!(device.fields["tags"], Value::List(vec![tag(11), tag(12)]));
        assert_eq!(
            device.fields["uplinks"],
            Value::Map([("a".to_string(), tag(11))].into())
        );
        assert_eq!(device.fields["comments"], Value::Json(json!({ "id": 1 })));
    }

    /// two objects keyed on each other: neither key is whole before the other
    /// has a uid.
    #[test]
    fn a_key_cycle_is_reported_as_identity() {
        let peer =
            |n: u64, other: u64| read("net.peer", &["peer"], n, &[("peer", to("net.peer", other))]);
        let lifted = lifted(vec![peer(1, 2), peer(2, 1)], &state(&[]));

        assert_eq!(
            lifted.unresolved,
            vec![UnresolvedRef {
                field: "net.peer.peer".to_string(),
                target: TypeName::new("net.peer"),
                id: id(1),
                cause: UnresolvedCause::KeyCycle,
                identity: true,
            }]
        );
    }

    /// state breaks a key cycle: a bound object's uid is not derived.
    #[test]
    fn a_key_cycle_through_a_bound_object_resolves() {
        let peer =
            |n: u64, other: u64| read("net.peer", &["peer"], n, &[("peer", to("net.peer", other))]);
        let state = state(&[("net.peer", 7, 1)]);
        let lifted = lifted(vec![peer(1, 2), peer(2, 1)], &state);

        assert!(lifted.unresolved.is_empty(), "{:?}", lifted.unresolved);
        assert_eq!(node(&lifted, "net.peer", 1).uid, Uid::from_u128(7));
        assert_eq!(
            node(&lifted, "net.peer", 2).uid,
            key_uid("net.peer", &[("peer", uref("net.peer", Uid::from_u128(7)))])
        );
    }

    /// a ref outside the key to something neither state nor the read knows is
    /// held as the bare id, and the object is still identified.
    #[test]
    fn an_unobserved_target_outside_the_key_is_held_as_the_bare_id() {
        let device = read(
            "dcim.device",
            &["name"],
            2,
            &[
                ("name", Value::str("leaf01")),
                ("tenant", to("tenancy.tenant", 9)),
            ],
        );
        let lifted = lifted(vec![device], &state(&[]));

        assert_eq!(
            lifted.unresolved,
            vec![UnresolvedRef {
                field: "dcim.device.tenant".to_string(),
                target: TypeName::new("tenancy.tenant"),
                id: id(9),
                cause: UnresolvedCause::Unobserved,
                identity: false,
            }]
        );
        let text = lifted.unresolved[0].to_string();
        assert!(
            text.starts_with("dcim.device.tenant -> tenancy.tenant 9: "),
            "{text}"
        );
        let device = node(&lifted, "dcim.device", 2);
        assert_eq!(device.fields["tenant"], Value::Json(json!(9)));
        assert_eq!(
            device.uid,
            key_uid("dcim.device", &[("name", Value::str("leaf01"))])
        );
    }

    #[test]
    fn an_unobserved_target_in_an_unbound_objects_key_has_no_identity() {
        let lifted = lifted(vec![device(2, 9, "leaf01")], &state(&[]));

        assert_eq!(lifted.unresolved.len(), 1);
        assert_eq!(lifted.unresolved[0].cause, UnresolvedCause::Unobserved);
        assert!(lifted.unresolved[0].identity);
    }

    /// a bound object's uid is state's, so a key ref it cannot resolve does
    /// not cost it its identity.
    #[test]
    fn an_unobserved_target_in_a_bound_objects_key_leaves_its_identity() {
        let state = state(&[("dcim.device", 7, 2)]);
        let lifted = lifted(vec![device(2, 9, "leaf01")], &state);

        assert_eq!(lifted.unresolved.len(), 1);
        assert!(!lifted.unresolved[0].identity);
        assert_eq!(node(&lifted, "dcim.device", 2).uid, Uid::from_u128(7));
    }

    /// one report per ref, which says it decides identity if it does for any
    /// object holding it, whichever was read first.
    #[test]
    fn a_ref_a_bound_and_an_unbound_object_share_is_reported_once_as_identity() {
        let state = state(&[("dcim.device", 7, 1)]);
        let bound = device(1, 9, "leaf01");
        let unbound = device(2, 9, "leaf02");
        for read in [vec![bound.clone(), unbound.clone()], vec![unbound, bound]] {
            let lifted = lifted(read, &state);
            assert_eq!(
                lifted.unresolved,
                vec![UnresolvedRef {
                    field: "dcim.device.site".to_string(),
                    target: TypeName::new("dcim.site"),
                    id: id(9),
                    cause: UnresolvedCause::Unobserved,
                    identity: true,
                }]
            );
        }
    }

    #[test]
    fn a_read_without_a_key_field_is_refused() {
        let nameless = read(
            "dcim.device",
            &["site", "name"],
            2,
            &[("site", to("dcim.site", 1))],
        );
        let err = lift(&[nameless], &state(&[])).unwrap_err().to_string();
        assert!(
            err.contains("the read returned dcim.device 2 without its key field `name`"),
            "{err}"
        );
    }

    #[test]
    fn a_read_of_a_type_with_no_key_fields_is_refused() {
        let keyless = read("dcim.site", &[], 100, &[("slug", Value::str("fra1"))]);
        let err = lift(&[keyless], &state(&[])).unwrap_err().to_string();
        assert!(
            err.contains("the read returned dcim.site 100 with no key fields named"),
            "{err}"
        );
    }

    /// an object the backend gives no id cannot be bound or pointed at, and is
    /// named by its type alone when its key is missing.
    #[test]
    fn an_object_without_a_backend_id_lifts_by_its_key() {
        let mut anonymous = site(1, "fra1");
        anonymous.backend_id = None;
        let lifted = lift(&[anonymous.clone()], &state(&[])).unwrap();
        assert_eq!(
            lifted.nodes[0].uid,
            key_uid("dcim.site", &[("slug", Value::str("fra1"))])
        );

        anonymous.fields.clear();
        let err = lift(&[anonymous], &state(&[])).unwrap_err().to_string();
        assert!(
            err.contains("the read returned dcim.site without its key field `slug`"),
            "{err}"
        );
    }
}
