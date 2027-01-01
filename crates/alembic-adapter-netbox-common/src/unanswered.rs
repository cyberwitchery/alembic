use alembic_adapter_sdk::BackendId;
use alembic_core::TypeName;
use anyhow::{Error, Result};
use std::fmt;

/// what came of a create the backend did not refuse.
pub enum Sent<T> {
    Made(T),
    /// no usable answer came back, only this, so the objects may exist.
    Unanswered(Error),
}

/// the error of creates that got no answer saying what became of them.
#[derive(Debug)]
pub struct Unanswered {
    pub host: &'static str,
    pub creates: usize,
    pub type_name: TypeName,
    /// whether the plan adopts by key.
    pub adopt_by_key: bool,
    /// whether the host may still be at work on the request.
    pub under_way: bool,
}

impl Unanswered {
    /// settles the creates by the objects `found` under their keys, all of them or none:
    /// the ids to adopt, or the error to stop with. the host's own `answer` is that error
    /// where none was made.
    pub fn settle(self, answer: Error, found: Result<Vec<BackendId>>) -> Result<Vec<BackendId>> {
        match found {
            Ok(ids) => match ids.first() {
                Some(_) if self.adopt_by_key => Ok(ids),
                Some(id) => {
                    let there =
                        format!("objects are there under these keys now, such as backend id {id}");
                    Err(Error::msg(format!("{answer:#}"))
                        .context(there)
                        .context(self))
                }
                None if self.under_way => Err(answer.context(self)),
                None => Err(answer),
            },
            // the lookup may find the host down, which an answer does not say
            Err(lookup) if !self.under_way => {
                Err(lookup.context(format!("{answer:#}")).context(self))
            }
            Err(_) => Err(answer.context(self)),
        }
    }
}

impl fmt::Display for Unanswered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            host,
            creates,
            type_name,
            ..
        } = self;
        write!(
            f,
            "{host} did not say whether it created {creates} {type_name} object(s), so they may exist; "
        )?;
        if self.under_way {
            write!(f, "wait until it is through with the request, then ")?;
        }
        // the stale check of a re-run finds what was made, but only by key
        f.write_str(if self.adopt_by_key {
            "run the same apply again, without --no-stale-check"
        } else {
            "look for them there: the plan was made with --no-adopt, so the same apply would \
             create them again. if they exist, plan again without --no-adopt, and if not, run \
             the same apply again"
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    /// what two creates answered with `504` come to. `found` is what the lookup says.
    fn settled(
        adopt_by_key: bool,
        under_way: bool,
        found: Result<Vec<BackendId>>,
    ) -> Result<Vec<BackendId>> {
        let unanswered = Unanswered {
            host: "netbox",
            creates: 2,
            type_name: TypeName::new("ipam.vlan"),
            adopt_by_key,
            under_way,
        };
        unanswered.settle(anyhow!("504"), found)
    }

    #[test]
    fn what_was_found_is_adopted_or_named() {
        let ids = || vec![BackendId::Int(11), BackendId::Int(12)];
        assert_eq!(settled(true, true, Ok(ids())).unwrap(), ids());
        assert_eq!(
            format!("{:#}", settled(false, true, Ok(ids())).unwrap_err()),
            "netbox did not say whether it created 2 ipam.vlan object(s), so they may exist; wait \
             until it is through with the request, then look for them there: the plan was made \
             with --no-adopt, so the same apply would create them again. if they exist, plan \
             again without --no-adopt, and if not, run the same apply again: objects are there under these keys now, such as backend \
             id 11: 504"
        );
    }

    #[test]
    fn nothing_found_settles_it_only_once_the_host_is_through() {
        assert_eq!(
            format!("{:#}", settled(true, true, Ok(vec![])).unwrap_err()),
            "netbox did not say whether it created 2 ipam.vlan object(s), so they may exist; wait \
             until it is through with the request, then run the same apply again, without \
             --no-stale-check: 504"
        );
        let err = settled(false, false, Ok(vec![])).unwrap_err();
        assert!(!err.is::<Unanswered>(), "{err:#}");
        assert_eq!(err.to_string(), "504");
    }

    #[test]
    fn a_failed_lookup_leaves_it_open() {
        for (under_way, causes) in [(true, "504"), (false, "504: down")] {
            let err = settled(true, under_way, Err(anyhow!("down"))).unwrap_err();
            assert!(err.is::<Unanswered>(), "{err:#}");
            let chain = format!("{err:#}");
            assert_eq!(chain.contains("until it is through"), under_way);
            assert!(
                chain.ends_with(&format!("stale-check: {causes}")),
                "{chain}"
            );
        }
    }
}
