//! string inflection for rest-api endpoint segments, and slugs.

/// pluralize a django/drf endpoint segment, the way django's url router does.
/// the django emitter names the routes it generates with it.
pub fn pluralize(value: &str) -> String {
    if value.ends_with("address") {
        return format!("{value}es");
    }
    if let Some(stripped) = value.strip_suffix('y') {
        // consonant + y -> ies (city -> cities); vowel + y -> +s (bay -> bays)
        if !stripped.ends_with(['a', 'e', 'i', 'o', 'u']) {
            return format!("{stripped}ies");
        }
    }
    if value.ends_with('s')
        || value.ends_with('x')
        || value.ends_with('z')
        || value.ends_with("ch")
        || value.ends_with("sh")
    {
        return format!("{value}es");
    }
    format!("{value}s")
}

/// convert a human-readable label into a URL-safe slug.
///
/// lowercases all characters, replaces runs of non-alphanumeric characters
/// with a single dash, and strips leading/trailing dashes.
pub fn slugify(input: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for ch in input.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            out.push(lower);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    while out.starts_with('-') {
        out.remove(0);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pluralize_covers_every_branch() {
        // x/z/ch/sh -> +es
        assert_eq!(pluralize("prefix"), "prefixes");
        assert_eq!(pluralize("box"), "boxes");
        assert_eq!(pluralize("buzz"), "buzzes");
        assert_eq!(pluralize("branch"), "branches");
        assert_eq!(pluralize("dish"), "dishes");
        // consonant + y -> ies
        assert_eq!(pluralize("city"), "cities");
        // vowel + y -> +s
        assert_eq!(pluralize("gateway"), "gateways");
        assert_eq!(pluralize("bay"), "bays");
        // address -> addresses, special-cased ahead of the +es rule
        assert_eq!(pluralize("address"), "addresses");
        assert_eq!(pluralize("ip-address"), "ip-addresses");
        // already ends in s -> +es
        assert_eq!(pluralize("status"), "statuses");
        // default -> +s
        assert_eq!(pluralize("device"), "devices");
        assert_eq!(pluralize("device-bay"), "device-bays");
    }
}
