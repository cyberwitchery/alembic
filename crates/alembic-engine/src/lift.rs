//! lifting a read into uid space. a read returns each object as the backend
//! holds it, its refs naming backend ids; everything after it works on uids.
//!
//! an object answers to the uid state binds its backend id to, or else to the
//! one its key derives. a ref resolves the same way through its target: by
//! state, or by the target as this read returned it. since state only grows
//! while a run adopts, lifting the same read again after an adoption points
//! every ref at the uid adopted.

use crate::pretty_printing::bullet_list;
use crate::types::{Observation, ObservedObject, ObservedState};
use crate::StateStore;
use alembic_core::tree::RefId;
use alembic_core::{uid_v5, BackendId, Fields, Node, Observed, Ref, TypeName, Uid, Value};
use anyhow::{anyhow, Result};
use std::fmt;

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
    pub observed: ObservedState,
    pub unresolved: Vec<UnresolvedRef>,
}

impl Lifted {
    /// the observation, unless an object in it has no identity: one state does
    /// not bind, whose key holds a ref that has no uid. plan matches by key
    /// and addresses a delete by uid, and such an object has neither.
    pub fn identified(self) -> Result<ObservedState> {
        let nameless: Vec<&UnresolvedRef> = self.unresolved.iter().filter(|r| r.identity).collect();
        if nameless.is_empty() {
            return Ok(self.observed);
        }
        Err(anyhow!(
            "alembic cannot identify every object the read returned: {} key reference(s) name an object with no uid:\n{}\nsee docs/external-adapters.md for the read contract.",
            nameless.len(),
            bullet_list(&nameless)
        ))
    }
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
    observation: &'a Observation,
    state: &'a StateStore,
    uids: Vec<Slot>,
    unresolved: Vec<UnresolvedRef>,
}

impl Lifter<'_> {
    /// the uid object `index` answers to: the one state binds, else the one
    /// its lifted key derives.
    fn uid_of(&mut self, index: usize) -> Option<Uid> {
        match self.uids[index] {
            Slot::Known(uid) => return Some(uid),
            Slot::Deriving => return None,
            Slot::Unvisited => {}
        }
        let object = &self.observation.objects()[index];
        let bound = object
            .backend_id
            .as_ref()
            .and_then(|id| self.state.uid_for_backend_id(&object.ty.name, id));
        let uid = match bound {
            Some(uid) => uid,
            None => {
                self.uids[index] = Slot::Deriving;
                let key = self.lift_fields(object, &object.key().0, true);
                uid_v5(object.ty.name.as_str(), &object.ty.key_of(&key).to_string())
            }
        };
        self.uids[index] = Slot::Known(uid);
        Some(uid)
    }

    /// the uid a ref's target answers to, or why it has none.
    fn resolve(&mut self, reference: &Ref<BackendId>) -> Result<Uid, UnresolvedCause> {
        if let Some(uid) = self
            .state
            .uid_for_backend_id(&reference.target, &reference.id)
        {
            return Ok(uid);
        }
        let index = self
            .observation
            .index_of(&reference.target, &reference.id)
            .ok_or(UnresolvedCause::Unobserved)?;
        self.uid_of(index).ok_or(UnresolvedCause::KeyCycle)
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

/// refuse an object the read returned without its key: matching and a derived
/// uid both read it.
fn keyed(object: &Observed) -> Result<()> {
    let name = &object.ty.name;
    let at = match &object.backend_id {
        Some(id) => format!("{name} {id}"),
        None => name.to_string(),
    };
    if object.ty.key.is_empty() {
        return Err(anyhow!("the read returned {at} with no key fields named"));
    }
    match object
        .ty
        .key
        .iter()
        .find(|field| !object.fields.contains_key(*field))
    {
        Some(field) => Err(anyhow!(
            "the read returned {at} without its key field `{field}`: a key field must be declared in `fields:` and returned by the backend"
        )),
        None => Ok(()),
    }
}

/// bring `observation` into uid space under what `state` binds now.
pub fn lift(observation: &Observation, state: &StateStore) -> Result<Lifted> {
    let mut lifter = Lifter {
        observation,
        state,
        uids: vec![Slot::Unvisited; observation.len()],
        unresolved: Vec::new(),
    };
    for object in observation.objects() {
        keyed(object)?;
    }
    let mut observed = ObservedState::default();
    for (index, object) in observation.objects().iter().enumerate() {
        let Some(uid) = lifter.uid_of(index) else {
            // `uid_of` only answers `None` for an object it is still deriving,
            // and none is between two calls from here.
            return Err(anyhow!(
                "no uid derives for {} {:?}",
                object.ty.name,
                object.backend_id
            ));
        };
        let fields = lifter.lift_fields(object, &object.fields, false);
        observed.insert(ObservedObject {
            node: Node::new(uid, object.ty.clone(), fields),
            backend_id: object.backend_id.clone(),
        })?;
    }
    Ok(Lifted {
        observed,
        unresolved: lifter.unresolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::StateData;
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

    fn state(bindings: &[(&str, u128, u64)]) -> StateStore {
        let mut state = StateStore::new(None, StateData::default());
        for &(type_name, uid, n) in bindings {
            state.set_backend_id(TypeName::new(type_name), Uid::from_u128(uid), id(n));
        }
        state
    }

    fn lifted(objects: Vec<Observed>, state: &StateStore) -> Lifted {
        lift(&Observation::from_objects(objects).unwrap(), state).unwrap()
    }

    /// the uid `fields` derive as the key of a `type_name`.
    fn key_uid(type_name: &str, fields: &[(&str, Value)]) -> Uid {
        let key = Key(fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect());
        uid_v5(type_name, &key.to_string())
    }

    fn node<'a>(lifted: &'a Lifted, type_name: &str, n: u64) -> &'a Node {
        &lifted
            .observed
            .by_backend_id(&TypeName::new(type_name), &id(n))
            .unwrap()
            .node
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
        // and the object is found under the key it was read with.
        let found = lifted
            .observed
            .unique_by_key(&TypeName::new("dcim.site"), r#"{"slug":"fra1"}"#)
            .unwrap()
            .unwrap();
        assert_eq!(found.backend_id, Some(id(100)));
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
    fn a_key_cycle_is_reported_and_has_no_identity() {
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
        let err = lifted.identified().unwrap_err().to_string();
        assert!(err.contains("cannot identify"), "{err}");
        assert!(err.contains("net.peer.peer -> net.peer 1"), "{err}");
        assert!(err.contains("keyed on each other"), "{err}");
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
        assert_eq!(lifted.identified().unwrap().len(), 1);
    }

    /// a string id is held as a string.
    #[test]
    fn an_unresolved_string_id_is_held_as_text() {
        let tenant = Value::Ref(Ref::new(
            "tenancy.tenant",
            BackendId::String("t-9".to_string()),
        ));
        let device = read(
            "dcim.device",
            &["name"],
            2,
            &[("name", Value::str("leaf01")), ("tenant", tenant)],
        );
        let lifted = lifted(vec![device], &state(&[]));
        assert_eq!(
            node(&lifted, "dcim.device", 2).fields["tenant"],
            Value::Json(json!("t-9"))
        );
    }

    #[test]
    fn an_unobserved_target_in_an_unbound_objects_key_has_no_identity() {
        let lifted = lifted(vec![device(2, 9, "leaf01")], &state(&[]));

        assert_eq!(lifted.unresolved.len(), 1);
        assert_eq!(lifted.unresolved[0].cause, UnresolvedCause::Unobserved);
        assert!(lifted.unresolved[0].identity);
        assert!(lifted.identified().is_err());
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
        assert!(lifted.identified().is_ok());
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
            assert!(lifted.identified().is_err());
        }
    }

    /// state only grows while a run adopts: the same read, lifted again after
    /// a binding, answers to the adopted uid, and so does every ref to it.
    #[test]
    fn lifting_again_after_a_binding_moves_the_object_and_its_refs() {
        let observation =
            Observation::from_objects(vec![site(100, "fra1"), device(2, 100, "leaf01")]).unwrap();
        let mut state = state(&[]);

        let before = lift(&observation, &state).unwrap();
        let derived = node(&before, "dcim.site", 100).uid;
        assert_eq!(
            node(&before, "dcim.device", 2).fields["site"],
            uref("dcim.site", derived)
        );

        let adopted = Uid::from_u128(42);
        state.set_backend_id(TypeName::new("dcim.site"), adopted, id(100));
        let after = lift(&observation, &state).unwrap();
        assert_eq!(node(&after, "dcim.site", 100).uid, adopted);
        let device = node(&after, "dcim.device", 2);
        assert_eq!(device.fields["site"], uref("dcim.site", adopted));
        // the device is keyed on the site, so its derived uid follows.
        assert_ne!(device.uid, node(&before, "dcim.device", 2).uid);
        assert_eq!(
            device.uid,
            key_uid(
                "dcim.device",
                &[
                    ("site", uref("dcim.site", adopted)),
                    ("name", Value::str("leaf01")),
                ],
            )
        );
    }

    #[test]
    fn a_read_without_a_key_field_is_refused() {
        let nameless = read(
            "dcim.device",
            &["site", "name"],
            2,
            &[("site", to("dcim.site", 1))],
        );
        let observation = Observation::from_objects(vec![nameless]).unwrap();
        let err = lift(&observation, &state(&[])).unwrap_err().to_string();
        assert!(
            err.contains("the read returned dcim.device 2 without its key field `name`"),
            "{err}"
        );
    }

    /// state binding the object does not excuse it: matching reads the key too.
    #[test]
    fn a_bound_read_without_a_key_field_is_refused() {
        let nameless = read("dcim.site", &["slug"], 100, &[]);
        let observation = Observation::from_objects(vec![nameless]).unwrap();
        let err = lift(&observation, &state(&[("dcim.site", 42, 100)]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("without its key field `slug`"), "{err}");
    }

    #[test]
    fn a_read_of_a_type_with_no_key_fields_is_refused() {
        let keyless = read("dcim.site", &[], 100, &[("slug", Value::str("fra1"))]);
        let observation = Observation::from_objects(vec![keyless]).unwrap();
        let err = lift(&observation, &state(&[])).unwrap_err().to_string();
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
        let observation = Observation::from_objects(vec![anonymous.clone()]).unwrap();
        let lifted = lift(&observation, &state(&[])).unwrap();
        let object = lifted.observed.objects().next().unwrap();
        assert_eq!(object.backend_id, None);
        assert_eq!(
            object.node.uid,
            key_uid("dcim.site", &[("slug", Value::str("fra1"))])
        );

        anonymous.fields.clear();
        let observation = Observation::from_objects(vec![anonymous]).unwrap();
        let err = lift(&observation, &state(&[])).unwrap_err().to_string();
        assert!(
            err.contains("the read returned dcim.site without its key field `slug`"),
            "{err}"
        );
    }

    #[test]
    fn an_observation_refuses_a_backend_id_twice_under_one_type() {
        let mut observation = Observation::default();
        observation.insert(site(100, "fra1")).unwrap();
        // the same id under another type is another object.
        observation.insert(device(100, 100, "leaf01")).unwrap();
        let err = observation.insert(site(100, "ams1")).unwrap_err();
        assert!(
            err.to_string()
                .contains("the read returned backend id 100 twice for type dcim.site"),
            "{err}"
        );
        assert_eq!(observation.len(), 2);

        let twice = Observation::from_objects(vec![site(1, "fra1"), site(1, "fra1")]);
        assert!(twice.is_err());
    }

    /// two backend objects under one key derive one uid; the key is ambiguous,
    /// which is for whoever dereferences it to refuse.
    #[test]
    fn same_key_objects_lift_to_one_uid_and_stay_two_objects() {
        let lifted = lifted(vec![site(1, "fra1"), site(2, "fra1")], &state(&[]));
        assert_eq!(lifted.observed.len(), 2);
        assert_eq!(
            node(&lifted, "dcim.site", 1).uid,
            node(&lifted, "dcim.site", 2).uid
        );
        assert_eq!(lifted.observed.ambiguities().count(), 1);
    }
}
