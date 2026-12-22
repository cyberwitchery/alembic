use std::fmt::Display;

pub fn bullet_list(elems: &[impl Display]) -> String {
    format!("- {}", separated(elems, "\n- "))
}

pub(crate) fn separated(elems: &[impl Display], separator: &str) -> String {
    elems
        .iter()
        .map(|e| e.to_string())
        .collect::<Vec<_>>()
        .join(separator)
}
