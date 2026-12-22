//! the engine's lift: a read taken into uid space by [`alembic_adapter_sdk::lift`]
//! under what the state store binds now, and indexed for matching. since state
//! only grows while a run adopts, lifting the same read again after an adoption
//! points every ref at the uid adopted.

use crate::pretty_printing::bullet_list;
use crate::types::{Observation, ObservedObject, ObservedState};
use crate::StateStore;
use anyhow::{anyhow, Result};

pub use alembic_adapter_sdk::{UnresolvedCause, UnresolvedRef};

/// a read in uid space, with the refs that could not be brought there.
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

/// bring `observation` into uid space under what `state` binds now.
pub fn lift(observation: &Observation, state: &StateStore) -> Result<Lifted> {
    let objects = observation.objects();
    let lifted = alembic_adapter_sdk::lift(objects, state.backend_ids())?;
    let mut observed = ObservedState::default();
    for (node, object) in lifted.nodes.into_iter().zip(objects) {
        observed.insert(ObservedObject {
            node,
            backend_id: object.backend_id.clone(),
        })?;
    }
    Ok(Lifted {
        observed,
        unresolved: lifted.unresolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alembic_adapter_sdk::StateData;
    use alembic_core::{uid_v5, BackendId, Key, Node, Observed, Ref, Type, TypeName, Uid, Value};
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

    /// an object whose key holds a ref with no uid has none itself; a ref anywhere
    /// else leaves it identified.
    #[test]
    fn identified_refuses_only_an_object_whose_key_does_not_resolve() {
        let peer =
            |n: u64, other: u64| read("net.peer", &["peer"], n, &[("peer", to("net.peer", other))]);
        let err = lifted(vec![peer(1, 2), peer(2, 1)], &state(&[]))
            .identified()
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot identify"), "{err}");
        assert!(err.contains("net.peer.peer -> net.peer 1"), "{err}");
        assert!(err.contains("keyed on each other"), "{err}");

        let mut tenanted = site(1, "fra1");
        tenanted
            .fields
            .insert("tenant".into(), to("tenancy.tenant", 9));
        let lifted = lifted(vec![tenanted], &state(&[]));
        assert_eq!(lifted.unresolved.len(), 1);
        assert_eq!(lifted.identified().unwrap().len(), 1);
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
