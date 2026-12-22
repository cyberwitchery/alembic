//! inventory file loading with include/import support.

use crate::{explain_parse_error, DocumentKind, InputError};
use alembic_core::authored::{Inventory, Object, Scope};
use alembic_core::tree::UidExpr;
use alembic_core::{Schema, SourceLocation, Tree, Uid};
use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

/// raw on-disk representation for a inventory file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryFile {
    #[serde(default)]
    include: Vec<String>,
    #[serde(default)]
    imports: Vec<String>,
    #[serde(default)]
    schema: Option<Schema>,
    #[serde(default)]
    scope: Option<Scope>,
    #[serde(default)]
    objects: Vec<Object>,
}

/// load an inventory file (yaml or json), merge any includes, and join it with
/// its schema. [`InputError::Refused`] carries what validation reports.
pub fn load_inventory(path: impl AsRef<Path>) -> Result<Tree> {
    let mut visited = BTreeSet::new();
    let mut objects = Vec::new();
    let mut schema: Option<Schema> = None;
    let mut scope: Option<Scope> = None;
    let path = path.as_ref();
    load_recursive(path, &mut visited, &mut objects, &mut schema, &mut scope)?;
    let schema = schema
        .ok_or_else(|| InputError::Invalid("inventory is missing a schema block".to_string()))?;
    let inventory = Inventory {
        schema,
        scope,
        objects,
    };
    Ok(Tree::join(inventory).map_err(InputError::Refused)?)
}

/// recursive loader with cycle-safe include handling.
fn load_recursive(
    path: &Path,
    visited: &mut BTreeSet<PathBuf>,
    objects: &mut Vec<Object>,
    schema: &mut Option<Schema>,
    scope: &mut Option<Scope>,
) -> Result<()> {
    let canonical = fs::canonicalize(path)
        .with_context(|| InputError::Usage(format!("load inventory: {}", path.display())))?;
    if !visited.insert(canonical.clone()) {
        return Ok(());
    }

    let content = fs::read_to_string(&canonical)
        .with_context(|| InputError::Usage(format!("read inventory: {}", canonical.display())))?;
    let json = canonical.extension().and_then(|s| s.to_str()) == Some("json");
    let parsed: Result<InventoryFile> = if json {
        serde_json::from_str(&content).map_err(Into::into)
    } else {
        crate::yaml::from_str(&content).map_err(Into::into)
    };
    let inventory = parsed
        .map_err(|err| explain_parse_error(DocumentKind::Inventory, &content, err))
        .with_context(|| {
            let format = if json { "json" } else { "yaml" };
            InputError::Invalid(format!("parse {format}: {}", canonical.display()))
        })?;

    let base = canonical
        .parent()
        .ok_or_else(|| anyhow!("missing parent dir for {}", canonical.display()))?;

    let mut includes = inventory.include;
    includes.extend(inventory.imports);

    for entry in includes {
        let include_path = base.join(entry);
        load_recursive(&include_path, visited, objects, schema, scope)?;
    }

    merge_schema(schema, inventory.schema)?;
    merge_scope(scope, inventory.scope)?;

    // set source location on each object from this file, with line numbers.
    // the uid->line index is built once per file (one pass), not rescanned per
    // object, so loading is linear in file size rather than objects x lines.
    let uid_lines = index_uid_lines(&content);
    for mut object in inventory.objects {
        object.source = Some(match uid_lines.get(&object.uid) {
            Some(&n) => SourceLocation::file_line(&canonical, n),
            None => SourceLocation::file(&canonical),
        });
        objects.push(object);
    }

    Ok(())
}

/// map each object's `uid` value to the 1-indexed line where it is defined (its
/// own `uid:` key), keeping the first occurrence. built in a single pass so the
/// caller can resolve every object's source line without rescanning the file.
fn index_uid_lines(content: &str) -> HashMap<Uid, usize> {
    let lines: Vec<&str> = content.lines().collect();
    let mut index = HashMap::new();
    for (idx, line) in lines.iter().enumerate() {
        let Some(value) = uid_key_value(line) else {
            continue;
        };
        let uid = Uid::parse_str(value)
            .ok()
            .or_else(|| uid_expression_at(&lines, idx, value));
        if let Some(uid) = uid {
            index.entry(uid).or_insert(idx + 1);
        }
    }
    index
}

/// the uid a `v5:` expression minted at `lines[idx]` resolves to, whether it is
/// written inline or continues on the lines indented under its `uid` key.
fn uid_expression_at(lines: &[&str], idx: usize, value: &str) -> Option<Uid> {
    let column = key_column(lines[idx]);
    let mut text = value.to_string();
    for line in &lines[idx + 1..] {
        if line.trim().is_empty() || key_column(line) <= column {
            if text.matches('{').count() > text.matches('}').count() {
                text.push('\n');
                text.push_str(line);
            }
            break;
        }
        text.push('\n');
        text.push_str(line);
    }
    let text = text.trim_end().trim_end_matches(',');
    let expr: UidExpr = crate::yaml::from_str(text).ok()?;
    expr.mint().ok()
}

/// the column a line's key starts at, past indentation and a yaml `- `.
fn key_column(line: &str) -> usize {
    let rest = line.trim_start();
    let rest = rest.strip_prefix('-').map_or(rest, str::trim_start);
    line.len() - rest.len()
}

/// if `line`'s key is `uid`, the declared value with surrounding quotes and a
/// trailing json comma stripped; otherwise `None`. handles yaml `uid:` /
/// `- uid:` and json `"uid":`.
fn uid_key_value(line: &str) -> Option<&str> {
    let rest = line.trim_start();
    let rest = rest.strip_prefix('-').map_or(rest, str::trim_start);
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let after = rest.strip_prefix("uid")?.trim_start();
    let after = after.strip_prefix('"').unwrap_or(after).trim_start();
    let value = after.strip_prefix(':')?.trim().trim_end_matches(',').trim();
    let value = value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(value);
    Some(value)
}

/// merge an included file's scope the way schemas merge: disjoint types
/// combine, a type scoped twice is an error rather than a silent winner.
fn merge_scope(current: &mut Option<Scope>, incoming: Option<Scope>) -> Result<()> {
    let Some(incoming) = incoming else {
        return Ok(());
    };
    match current {
        Some(existing) => {
            for (name, entry) in incoming.0 {
                if existing.0.contains_key(&name) {
                    return Err(InputError::Invalid(format!("duplicate scope type {name}")).into());
                }
                existing.0.insert(name, entry);
            }
        }
        None => {
            *current = Some(incoming);
        }
    }
    Ok(())
}

fn merge_schema(current: &mut Option<Schema>, incoming: Option<Schema>) -> Result<()> {
    let Some(incoming) = incoming else {
        return Ok(());
    };
    match current {
        Some(existing) => {
            for (name, schema) in incoming.types {
                if existing.types.contains_key(&name) {
                    return Err(InputError::Invalid(format!("duplicate schema type {name}")).into());
                }
                existing.types.insert(name, schema);
            }
        }
        None => {
            *current = Some(incoming);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{index_uid_lines, load_inventory, merge_schema};
    use crate::InputError;
    use alembic_core::{uid_v5, Ref, Schema, TypeSchema, Uid, Value};
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    const SITE_AND_DEVICE: &str = r#"schema:
  types:
    dcim.site:
      key: [slug]
      fields:
        slug: { type: slug }
        name: { type: string }
    dcim.device:
      key: [name]
      fields:
        name: { type: slug }
        site: { type: ref, target: dcim.site }
        peers: { type: list_ref, target: dcim.site }
        extra: { type: json }
"#;

    fn write_inventory(objects: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        std::fs::write(&path, format!("{SITE_AND_DEVICE}objects:\n{objects}")).unwrap();
        (dir, path)
    }

    #[test]
    fn a_v5_uid_and_ref_resolve_to_the_uid_map_mints() {
        let (_dir, path) = write_inventory(
            r#"  - uid: { v5: { type: dcim.site, stable: fra1 } }
    type: dcim.site
    fields: { slug: fra1, name: FRA1 }
  - uid:
      v5:
        type: dcim.device
        stable: leaf1
    type: dcim.device
    fields:
      name: leaf1
      site: { v5: { type: dcim.site, stable: fra1 } }
      peers: [{ v5: { type: dcim.site, stable: fra1 } }]
      extra: { v5: { type: dcim.site, stable: fra1 } }
"#,
        );
        let inventory = load_inventory(&path).unwrap();
        let site_uid = uid_v5("dcim.site", "fra1");
        let site = &inventory.nodes()[0];
        let device = &inventory.nodes()[1];
        assert_eq!(site.uid, site_uid);
        assert_eq!(device.uid, uid_v5("dcim.device", "leaf1"));
        let site_ref = Value::Ref(Ref::new("dcim.site", site_uid));
        assert_eq!(device.fields["site"], site_ref);
        assert_eq!(device.fields["peers"], Value::List(vec![site_ref]));
        // a json field is not a ref, so its `v5` key is data.
        assert_eq!(
            device.fields["extra"],
            Value::Json(serde_json::json!({ "v5": { "type": "dcim.site", "stable": "fra1" } }))
        );
        // both spellings, inline and block, keep their definition line.
        let lines: Vec<_> = inventory
            .nodes()
            .iter()
            .map(|object| object.source.as_ref().and_then(|source| source.line))
            .collect();
        assert_eq!(lines, vec![Some(16), Some(19)]);
    }

    #[test]
    fn a_v5_ref_in_a_key_field_resolves() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        let content = r#"schema:
  types:
    dcim.site:
      key: [slug]
      fields:
        slug: { type: slug }
    dcim.rack:
      key: [site, name]
      fields:
        site: { type: ref, target: dcim.site }
        name: { type: slug }
objects:
  - uid: { v5: { type: dcim.site, stable: fra1 } }
    type: dcim.site
    fields: { slug: fra1 }
  - uid: { v5: { type: dcim.rack, stable: fra1-r1 } }
    type: dcim.rack
    fields:
      site: { v5: { type: dcim.site, stable: fra1 } }
      name: r1
"#;
        std::fs::write(&path, content).unwrap();
        let inventory = load_inventory(&path).unwrap();
        assert_eq!(
            inventory.nodes()[1].fields["site"],
            Value::Ref(Ref::new("dcim.site", uid_v5("dcim.site", "fra1")))
        );
    }

    #[test]
    fn a_v5_uid_in_json_keeps_its_line() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.json");
        let content = r#"{
  "schema": { "types": { "dcim.site": { "key": ["slug"], "fields": { "slug": { "type": "slug" } } } } },
  "objects": [
    {
      "uid": {
        "v5": { "type": "dcim.site", "stable": "fra1" }
      },
      "type": "dcim.site",
      "fields": { "slug": "fra1" }
    }
  ]
}
"#;
        std::fs::write(&path, content).unwrap();
        let inventory = load_inventory(&path).unwrap();
        let object = &inventory.nodes()[0];
        assert_eq!(object.uid, uid_v5("dcim.site", "fra1"));
        assert_eq!(
            object.source.as_ref().and_then(|source| source.line),
            Some(5)
        );
    }

    #[test]
    fn a_malformed_v5_uid_names_the_file_and_line() {
        let (_dir, path) = write_inventory(
            "  - uid: { v5: { type: dcim.site } }\n    type: dcim.site\n    fields: { slug: fra1 }\n",
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("inv.yaml"), "{err}");
        assert!(err.contains("missing field `stable`"), "{err}");
        assert!(err.contains("line 16"), "{err}");

        let (_dir, path) = write_inventory(
            "  - uid: { v5: { type: dcim.site, stable: \"\" } }\n    type: dcim.site\n    fields: { slug: fra1 }\n",
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("non-empty type and stable"), "{err}");
    }

    #[test]
    fn a_malformed_v5_ref_names_the_file_line_and_field() {
        let (_dir, path) = write_inventory(
            r#"  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    fields:
      name: leaf1
      site: { v5: { type: dcim.site, stable: fra1, extra: 1 } }
"#,
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(
            err.contains(
                "inv.yaml:16: invalid uid expression in dcim.device.site: unknown field `extra`"
            ),
            "{err}"
        );

        let (_dir, path) = write_inventory(
            r#"  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    fields:
      name: leaf1
      site: { v5: { type: dcim.site, stable: fra1 }, name: fra1 }
"#,
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(
            err.contains("invalid uid expression in dcim.device.site: unknown field `name`"),
            "{err}"
        );
    }

    #[test]
    fn a_mapping_without_v5_in_a_ref_is_left_to_validation() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        let content = r#"schema:
  types:
    dcim.site:
      key: [slug]
      fields:
        slug: { type: slug }
    dcim.device:
      key: [name]
      fields:
        name: { type: slug }
        site: { type: ref, target: dcim.site }
        peers: { type: list_ref, target: dcim.site }
        hops: { type: list, item: { type: ref, target: dcim.site } }
        by_role: { type: map, value: { type: ref, target: dcim.site } }
    dcim.rack:
      key: [site, name]
      fields:
        site: { type: ref, target: dcim.site }
        name: { type: slug }
objects:
  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    fields:
      name: leaf1
      site: { name: fra1 }
      peers: [{ name: fra1 }]
      hops: [{ name: fra1 }]
      by_role: { spine: { name: fra1 } }
  - uid: "33333333-3333-3333-3333-333333333333"
    type: dcim.rack
    fields:
      site: { name: fra1 }
      name: r1
"#;
        std::fs::write(&path, content).unwrap();
        let err = load_inventory(&path).unwrap_err();
        let Some(InputError::Refused(report)) = err.downcast_ref() else {
            panic!("{err:#}");
        };
        let mut invalid: Vec<_> = report
            .errors
            .iter()
            .map(|located| located.error.to_string())
            .collect();
        invalid.sort();
        assert_eq!(
            invalid,
            [
                "invalid value for dcim.device.by_role: expected uuid, got object",
                "invalid value for dcim.device.hops: expected uuid, got object",
                "invalid value for dcim.device.peers: expected uuid, got object",
                "invalid value for dcim.device.site: expected uuid, got object",
                "invalid value for dcim.rack.site: expected uuid, got object",
            ]
        );
    }

    #[test]
    fn an_unquoted_all_digit_uid_says_to_quote_it() {
        let object = "    type: dcim.site\n    fields: { slug: fra1 }\n";
        for uid in [
            "11111111111111111111111111111111",
            "12345678901234567890123456789e12",
        ] {
            let (_dir, path) = write_inventory(&format!("  - uid: {uid}\n{object}"));
            let err = format!("{:#}", load_inventory(&path).unwrap_err());
            assert!(err.contains("inv.yaml"), "{uid}: {err}");
            assert!(
                err.contains("uid reads as a number; quote it"),
                "{uid}: {err}"
            );
            assert!(err.contains("line 16"), "{uid}: {err}");
        }

        let (_dir, path) = write_inventory(&format!(
            "  - uid: \"11111111111111111111111111111111\"\n{object}"
        ));
        assert_eq!(
            load_inventory(&path).unwrap().nodes()[0].uid,
            Uid::parse_str("11111111111111111111111111111111").unwrap()
        );
    }

    #[test]
    fn a_loaded_scope_survives_and_merges_across_includes() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("inv.yaml");
        std::fs::write(
            dir.path().join("other.yaml"),
            "schema: { types: { dcim.device: { key: [name], fields: { name: { type: slug } } } } }\nscope: { dcim.device: {} }\n",
        )
        .unwrap();
        std::fs::write(
            &root,
            "include: [other.yaml]\nschema: { types: { dcim.site: { key: [slug], fields: { slug: { type: slug } } } } }\nscope: { dcim.site: { slug: fra1 } }\n",
        )
        .unwrap();
        let inventory = load_inventory(&root).unwrap();
        let scope = inventory.scope().expect("scope loaded");
        let scoped: Vec<&String> = scope.0.keys().collect();
        assert_eq!(scoped, ["dcim.device", "dcim.site"]);
    }

    #[test]
    fn a_type_scoped_twice_across_includes_is_an_error() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("inv.yaml");
        std::fs::write(dir.path().join("other.yaml"), "scope: { dcim.site: {} }\n").unwrap();
        std::fs::write(
            &root,
            "include: [other.yaml]\nschema: { types: { dcim.site: { key: [slug], fields: { slug: { type: slug } } } } }\nscope: { dcim.site: { slug: fra1 } }\n",
        )
        .unwrap();
        let err = format!("{:#}", load_inventory(&root).unwrap_err());
        assert!(err.contains("duplicate scope type dcim.site"), "{}", err);
    }

    #[test]
    fn rejects_an_unknown_key_in_an_inventory_file() {
        // a typo'd `includes` must be rejected, not load nothing and report ok.
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        std::fs::write(&path, "includes: [other.yaml]\nschema: { types: {} }\n").unwrap();
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("unknown field `includes`"), "{}", err);
    }

    #[test]
    fn locates_uid_definition_not_an_earlier_reference() {
        let content = r#"objects:
  - uid: "11111111-1111-1111-1111-111111111111"
    fields:
      site: "22222222-2222-2222-2222-222222222222"
  - uid: "22222222-2222-2222-2222-222222222222"
"#;
        let index = index_uid_lines(content);
        let dev = Uid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let site = Uid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
        // site resolves to its own `uid:` line (5), not the field line (4) above it.
        assert_eq!(index.get(&site).copied(), Some(5));
        assert_eq!(index.get(&dev).copied(), Some(2));
    }

    #[test]
    fn locates_uid_key_in_json() {
        let content = r#"{
  "objects": [
    {
      "uid": "11111111-1111-1111-1111-111111111111",
      "fields": { "site": "22222222-2222-2222-2222-222222222222" }
    },
    {
      "uid": "22222222-2222-2222-2222-222222222222"
    }
  ]
}
"#;
        let index = index_uid_lines(content);
        let site = Uid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
        assert_eq!(index.get(&site).copied(), Some(8));
    }

    #[test]
    fn non_canonical_uid_keeps_its_error_line() {
        // an uppercase uid is legal but not canonical; its validation errors must
        // still carry its definition line, like the lowercase control.
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        let content = r#"schema:
  types:
    dcim.site:
      key: [site]
      fields:
        site:
          type: slug
        name:
          type: string
    dcim.rack:
      key: [rack]
      fields:
        rack:
          type: slug
        name:
          type: string
objects:
  - uid: "3F2504E0-4F89-11D3-9A0C-0305E82C3301"
    type: dcim.site
    fields:
      site: "fra1"
      name: "FRA1"
      extra: "boom"
  - uid: "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    type: dcim.rack
    fields:
      rack: "r1"
      name: "R1"
      extra: "boom"
"#;
        std::fs::write(&path, content).unwrap();

        let err = load_inventory(&path).unwrap_err().to_string();
        // uppercase uid on line 18, lowercase control on line 24.
        assert!(err.contains(":18:"), "uppercase uid lost its line: {err}");
        assert!(err.contains(":24:"), "lowercase uid lost its line: {err}");
    }

    fn schema_with_type(name: &str) -> Schema {
        let mut schema = Schema::default();
        schema.types.insert(
            name.to_string(),
            TypeSchema {
                key: Vec::new(),
                fields: BTreeMap::new(),
            },
        );
        schema
    }

    #[test]
    fn merge_schema_rejects_duplicate_type() {
        let mut current = Some(schema_with_type("dcim.site"));
        let err = merge_schema(&mut current, Some(schema_with_type("dcim.site"))).unwrap_err();
        assert_eq!(err.to_string(), "duplicate schema type dcim.site");
    }
}
