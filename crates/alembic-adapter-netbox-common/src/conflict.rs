use alembic_core::{key_string, Key, TypeName};
use anyhow::Error;

/// the error of a create that conflicts under a `--no-adopt` plan. the type is not listed then,
/// so whether an object has its key stays open.
pub fn conflict_not_looked_up(type_name: &TypeName, key: &Key, refusal: impl Into<Error>) -> Error {
    refusal.into().context(format!(
        "create {type_name} {} was refused; the plan was made with --no-adopt, so apply did not \
         look for an object to adopt",
        key_string(key)
    ))
}

/// whether a refused create says that the object is there already: a 400 or a 409 with
/// `already exists` or `unique` in its message or its body.
pub fn is_conflict(status: u16, message: &str, body: &str) -> bool {
    matches!(status, 400 | 409)
        && [message, body].iter().any(|text| {
            let text = text.to_lowercase();
            text.contains("already exists") || text.contains("unique")
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conflict_is_a_400_or_a_409_that_says_so() {
        for (status, message, body, expected) in [
            (400, "slug: This field must be unique.", "", true),
            (409, "", r#"{"detail": "Already Exists"}"#, true),
            (400, "ALREADY EXISTS", "", true),
            (
                400,
                "",
                "duplicate key value violates UNIQUE constraint",
                true,
            ),
            (400, "name: This field is required.", "{}", false),
            (409, "conflict", "conflict", false),
            (403, "already exists", "unique", false),
            (500, "already exists", "unique", false),
        ] {
            assert_eq!(
                is_conflict(status, message, body),
                expected,
                "{status} {message} {body}"
            );
        }
    }
}
