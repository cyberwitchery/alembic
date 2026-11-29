//! inventory file loading with include/import support.

use crate::render::UidV5Spec;
use crate::transform::resolve_ref_exprs;
use crate::{
    explain_parse_error, report_to_result_with_sources, validate, DocumentKind, InputError,
};
use alembic_core::{Inventory, Schema, Scope, SourceLocation, Uid};
use anyhow::{anyhow, Context, Result};
use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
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
    objects: Vec<AuthoredObject>,
}

/// an object as written in an inventory file: its uid may be a `v5:` expression.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthoredObject {
    uid: AuthoredUid,
    #[serde(rename = "type", alias = "kind")]
    type_name: alembic_core::TypeName,
    key: alembic_core::Key,
    #[serde(default)]
    attrs: alembic_core::JsonMap,
}

/// a uuid string, or `{ v5: { type, stable } }` minted to `uid_v5(type, stable)`,
/// the uid a map spec mints for the same pair.
#[derive(Debug)]
struct AuthoredUid(Uid);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UidExpr {
    v5: UidV5Spec,
}

impl UidExpr {
    fn mint(&self) -> std::result::Result<Uid, &'static str> {
        let UidV5Spec { type_name, stable } = &self.v5;
        if type_name.trim().is_empty() || stable.trim().is_empty() {
            return Err("uid v5 requires non-empty type and stable values");
        }
        Ok(alembic_core::uid_v5(type_name, stable))
    }
}

// dispatched on the value's shape, like map's `EmitUid`, so a typo inside `v5:`
// reports the field rather than "did not match any variant".
impl<'de> Deserialize<'de> for AuthoredUid {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct AuthoredUidVisitor;

        impl<'de> Visitor<'de> for AuthoredUidVisitor {
            type Value = AuthoredUid;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a uuid string or a `v5:` mapping")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<AuthoredUid, E> {
                Uid::deserialize(de::value::StrDeserializer::<E>::new(value)).map(AuthoredUid)
            }

            // a uuid of 32 digits overflows an integer, so unquoted it arrives here
            // with its text already lost.
            fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<AuthoredUid, E> {
                Err(E::custom("uid reads as a number; quote it"))
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<AuthoredUid, A::Error> {
                let expr = UidExpr::deserialize(de::value::MapAccessDeserializer::new(map))?;
                expr.mint().map(AuthoredUid).map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_any(AuthoredUidVisitor)
    }
}

/// load a inventory file (yaml or json) and merge any includes.
pub fn load_inventory(path: impl AsRef<Path>) -> Result<Inventory> {
    let inventory = load_inventory_unvalidated(path)?;
    report_to_result_with_sources(validate(&inventory), &inventory.objects)?;
    Ok(inventory)
}

/// load and merge an inventory without validating it, for a caller that reports
/// the validation errors itself rather than failing on the load.
pub fn load_inventory_unvalidated(path: impl AsRef<Path>) -> Result<Inventory> {
    let mut visited = BTreeSet::new();
    let mut objects = Vec::new();
    let mut schema: Option<Schema> = None;
    let mut scope: Option<Scope> = None;
    let path = path.as_ref();
    load_recursive(path, &mut visited, &mut objects, &mut schema, &mut scope)?;
    let schema = schema
        .ok_or_else(|| InputError::Invalid("inventory is missing a schema block".to_string()))?;
    for object in &mut objects {
        resolve_ref_expressions(object, &schema)?;
    }
    Ok(Inventory {
        schema,
        scope,
        objects,
    })
}

/// recursive loader with cycle-safe include handling.
fn load_recursive(
    path: &Path,
    visited: &mut BTreeSet<PathBuf>,
    objects: &mut Vec<alembic_core::Object>,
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
    for object in inventory.objects {
        let uid = object.uid.0;
        let source = match uid_lines.get(&uid) {
            Some(&n) => SourceLocation::file_line(&canonical, n),
            None => SourceLocation::file(&canonical),
        };
        objects.push(alembic_core::Object {
            uid,
            type_name: object.type_name,
            key: object.key,
            attrs: object.attrs,
            source: Some(source),
        });
    }

    Ok(())
}

/// resolve `v5:` expressions in an object's ref-typed key fields and attrs. it
/// runs on the merged schema, which any included file may have declared; a json
/// attr holding a `v5` key stays json.
fn resolve_ref_expressions(object: &mut alembic_core::Object, schema: &Schema) -> Result<()> {
    let Some(type_schema) = schema.types.get(object.type_name.as_str()) else {
        // validation reports an undeclared type.
        return Ok(());
    };
    let place = match &object.source {
        Some(source) => format!("{source}: "),
        None => String::new(),
    };
    let uid = object.uid;
    let mut mint = |value: &JsonValue, context: &str| -> Result<Option<Uid>> {
        if value.get("v5").is_none() {
            // not an expression: validation reports it as a ref that is not a uuid.
            return Ok(None);
        }
        serde_json::from_value::<UidExpr>(value.clone())
            .map_err(|err| err.to_string())
            .and_then(|expr| expr.mint().map(Some).map_err(str::to_string))
            .map_err(|err| {
                InputError::Invalid(format!(
                    "{place}object {uid}: invalid uid expression in {context}: {err}"
                ))
                .into()
            })
    };
    for (field, value) in object.key.0.iter_mut() {
        if let Some(field_schema) = type_schema.key.get(field) {
            resolve_ref_exprs(
                &field_schema.r#type,
                value,
                &format!("key.{field}"),
                &mut mint,
            )?;
        }
    }
    for (field, value) in object.attrs.0.iter_mut() {
        let Some(field_schema) = type_schema
            .fields
            .get(field)
            .or_else(|| type_schema.key.get(field))
        else {
            // validation reports undeclared attrs.
            continue;
        };
        resolve_ref_exprs(
            &field_schema.r#type,
            value,
            &format!("attrs.{field}"),
            &mut mint,
        )?;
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
    use super::{index_uid_lines, load_inventory, load_inventory_unvalidated, merge_schema};
    use alembic_core::{uid_v5, Schema, TypeSchema, Uid, ValidationError};
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    const SITE_AND_DEVICE: &str = r#"schema:
  types:
    dcim.site:
      key:
        slug: { type: slug }
      fields:
        name: { type: string }
    dcim.device:
      key:
        name: { type: slug }
      fields:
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
    key: { slug: fra1 }
    attrs: { name: FRA1 }
  - uid:
      v5:
        type: dcim.device
        stable: leaf1
    type: dcim.device
    key: { name: leaf1 }
    attrs:
      site: { v5: { type: dcim.site, stable: fra1 } }
      peers: [{ v5: { type: dcim.site, stable: fra1 } }]
      extra: { v5: { type: dcim.site, stable: fra1 } }
"#,
        );
        let inventory = load_inventory(&path).unwrap();
        let site_uid = uid_v5("dcim.site", "fra1");
        let site = &inventory.objects[0];
        let device = &inventory.objects[1];
        assert_eq!(site.uid, site_uid);
        assert_eq!(device.uid, uid_v5("dcim.device", "leaf1"));
        assert_eq!(device.attrs.0["site"], site_uid.to_string());
        assert_eq!(
            device.attrs.0["peers"],
            serde_json::json!([site_uid.to_string()])
        );
        // a json attr is not a ref, so its `v5` key is data.
        assert_eq!(
            device.attrs.0["extra"],
            serde_json::json!({ "v5": { "type": "dcim.site", "stable": "fra1" } })
        );
        // both spellings, inline and block, keep their definition line.
        let lines: Vec<_> = inventory
            .objects
            .iter()
            .map(|object| object.source.as_ref().and_then(|source| source.line))
            .collect();
        assert_eq!(lines, vec![Some(16), Some(20)]);
    }

    #[test]
    fn a_v5_ref_in_a_key_field_resolves() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.yaml");
        let content = r#"schema:
  types:
    dcim.site:
      key:
        slug: { type: slug }
      fields: {}
    dcim.rack:
      key:
        site: { type: ref, target: dcim.site }
        name: { type: slug }
      fields: {}
objects:
  - uid: { v5: { type: dcim.site, stable: fra1 } }
    type: dcim.site
    key: { slug: fra1 }
  - uid: { v5: { type: dcim.rack, stable: fra1-r1 } }
    type: dcim.rack
    key:
      site: { v5: { type: dcim.site, stable: fra1 } }
      name: r1
"#;
        std::fs::write(&path, content).unwrap();
        let inventory = load_inventory(&path).unwrap();
        assert_eq!(
            inventory.objects[1].key.0["site"],
            uid_v5("dcim.site", "fra1").to_string()
        );
    }

    #[test]
    fn a_v5_uid_matches_the_uid_a_map_objects_entry_mints() {
        let dir = tempdir().unwrap();
        let spec_path = dir.path().join("map.yaml");
        std::fs::write(
            &spec_path,
            format!(
                "{}objects:\n  - uid: {{ v5: {{ type: dcim.site, stable: fra1 }} }}\n    type: dcim.site\n    key: {{ slug: fra1 }}\n    attrs: {{ name: FRA1 }}\n",
                SITE_AND_DEVICE
            ),
        )
        .unwrap();
        let spec = crate::load_map_spec(&spec_path).unwrap();
        let empty = alembic_core::Inventory {
            schema: Schema::default(),
            scope: None,
            objects: Vec::new(),
        };
        let mapped = crate::compile_map(&empty, &spec).unwrap();
        let (_dir, path) = write_inventory(
            "  - uid: { v5: { type: dcim.site, stable: fra1 } }\n    type: dcim.site\n    key: { slug: fra1 }\n",
        );
        let inventory = load_inventory(&path).unwrap();
        assert_eq!(inventory.objects[0].uid, mapped.objects[0].uid);
    }

    #[test]
    fn a_v5_uid_in_json_keeps_its_line() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("inv.json");
        let content = r#"{
  "schema": { "types": { "dcim.site": { "key": { "slug": { "type": "slug" } }, "fields": {} } } },
  "objects": [
    {
      "uid": {
        "v5": { "type": "dcim.site", "stable": "fra1" }
      },
      "type": "dcim.site",
      "key": { "slug": "fra1" }
    }
  ]
}
"#;
        std::fs::write(&path, content).unwrap();
        let inventory = load_inventory(&path).unwrap();
        let object = &inventory.objects[0];
        assert_eq!(object.uid, uid_v5("dcim.site", "fra1"));
        assert_eq!(
            object.source.as_ref().and_then(|source| source.line),
            Some(5)
        );
    }

    #[test]
    fn a_literal_uid_and_ref_still_load() {
        let (_dir, path) = write_inventory(
            r#"  - uid: "11111111-1111-1111-1111-111111111111"
    type: dcim.site
    key: { slug: fra1 }
  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    key: { name: leaf1 }
    attrs: { site: "11111111-1111-1111-1111-111111111111" }
"#,
        );
        let inventory = load_inventory(&path).unwrap();
        assert_eq!(
            inventory.objects[1].attrs.0["site"],
            "11111111-1111-1111-1111-111111111111"
        );
    }

    #[test]
    fn a_malformed_v5_uid_names_the_file_and_line() {
        let (_dir, path) = write_inventory(
            "  - uid: { v5: { type: dcim.site } }\n    type: dcim.site\n    key: { slug: fra1 }\n",
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("inv.yaml"), "{err}");
        assert!(err.contains("missing field `stable`"), "{err}");
        assert!(err.contains("line 16"), "{err}");

        let (_dir, path) = write_inventory(
            "  - uid: { v5: { type: dcim.site, stable: \"\" } }\n    type: dcim.site\n    key: { slug: fra1 }\n",
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("non-empty type and stable"), "{err}");
    }

    #[test]
    fn a_malformed_v5_ref_names_the_file_object_and_field() {
        let (_dir, path) = write_inventory(
            r#"  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    key: { name: leaf1 }
    attrs:
      site: { v5: { type: dcim.site, stable: fra1, extra: 1 } }
"#,
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("inv.yaml:16: object 22222222-2222-2222-2222-222222222222: invalid uid expression in attrs.site: unknown field `extra`"), "{err}");

        let (_dir, path) = write_inventory(
            r#"  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    key: { name: leaf1 }
    attrs:
      site: { v5: { type: dcim.site, stable: fra1 }, name: fra1 }
"#,
        );
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(
            err.contains("invalid uid expression in attrs.site: unknown field `name`"),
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
      key:
        slug: { type: slug }
      fields: {}
    dcim.device:
      key:
        name: { type: slug }
      fields:
        site: { type: ref, target: dcim.site }
        peers: { type: list_ref, target: dcim.site }
        hops: { type: list, item: { type: ref, target: dcim.site } }
        by_role: { type: map, value: { type: ref, target: dcim.site } }
    dcim.rack:
      key:
        site: { type: ref, target: dcim.site }
        name: { type: slug }
      fields: {}
objects:
  - uid: "22222222-2222-2222-2222-222222222222"
    type: dcim.device
    key: { name: leaf1 }
    attrs:
      site: { name: fra1 }
      peers: [{ name: fra1 }]
      hops: [{ name: fra1 }]
      by_role: { spine: { name: fra1 } }
  - uid: "33333333-3333-3333-3333-333333333333"
    type: dcim.rack
    key:
      site: { name: fra1 }
      name: r1
"#;
        std::fs::write(&path, content).unwrap();
        let inventory = load_inventory_unvalidated(&path).unwrap();
        let mut invalid: Vec<_> = crate::validate(&inventory)
            .errors
            .into_iter()
            .map(|error| match error {
                ValidationError::InvalidValue {
                    field,
                    expected,
                    actual,
                } => format!("{field}: expected {expected}, got {actual}"),
                other => panic!("{other}"),
            })
            .collect();
        invalid.sort();
        assert_eq!(
            invalid,
            [
                "dcim.device.by_role: expected uuid, got object",
                "dcim.device.hops: expected uuid, got object",
                "dcim.device.peers: expected uuid, got object",
                "dcim.device.site: expected uuid, got object",
                "dcim.rack.key.site: expected uuid, got object",
            ]
        );
    }

    #[test]
    fn an_unquoted_all_digit_uid_says_to_quote_it() {
        let object = "    type: dcim.site\n    key: { slug: fra1 }\n";
        let (_dir, path) = write_inventory(&format!(
            "  - uid: 11111111111111111111111111111111\n{object}"
        ));
        let err = format!("{:#}", load_inventory(&path).unwrap_err());
        assert!(err.contains("inv.yaml"), "{err}");
        assert!(err.contains("uid reads as a number; quote it"), "{err}");
        assert!(err.contains("line 16"), "{err}");

        let (_dir, path) = write_inventory(&format!(
            "  - uid: \"11111111111111111111111111111111\"\n{object}"
        ));
        assert_eq!(
            load_inventory(&path).unwrap().objects[0].uid,
            Uid::parse_str("11111111111111111111111111111111").unwrap()
        );
    }

    #[test]
    fn a_loaded_scope_survives_and_merges_across_includes() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("inv.yaml");
        std::fs::write(
            dir.path().join("other.yaml"),
            "schema: { types: { dcim.device: { key: { name: { type: slug } }, fields: {} } } }\nscope: { dcim.device: {} }\n",
        )
        .unwrap();
        std::fs::write(
            &root,
            "include: [other.yaml]\nschema: { types: { dcim.site: { key: { slug: { type: slug } }, fields: {} } } }\nscope: { dcim.site: { slug: fra1 } }\n",
        )
        .unwrap();
        let inventory = load_inventory(&root).unwrap();
        let scope = inventory.scope.expect("scope loaded");
        assert!(scope.entry("dcim.site").is_some());
        assert!(scope.entry("dcim.device").is_some());
    }

    #[test]
    fn a_type_scoped_twice_across_includes_is_an_error() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("inv.yaml");
        std::fs::write(dir.path().join("other.yaml"), "scope: { dcim.site: {} }\n").unwrap();
        std::fs::write(
            &root,
            "include: [other.yaml]\nschema: { types: { dcim.site: { key: { slug: { type: slug } }, fields: {} } } }\nscope: { dcim.site: { slug: fra1 } }\n",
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
    attrs:
      site: "22222222-2222-2222-2222-222222222222"
  - uid: "22222222-2222-2222-2222-222222222222"
"#;
        let index = index_uid_lines(content);
        let dev = Uid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let site = Uid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
        // site resolves to its own `uid:` line (5), not the attr line (4) above it.
        assert_eq!(index.get(&site).copied(), Some(5));
        assert_eq!(index.get(&dev).copied(), Some(2));
    }

    #[test]
    fn locates_uid_key_in_json() {
        let content = r#"{
  "objects": [
    {
      "uid": "11111111-1111-1111-1111-111111111111",
      "attrs": { "site": "22222222-2222-2222-2222-222222222222" }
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
    fn skips_a_non_uuid_uid_value() {
        // keyed by parsed uid, a `uid:` line whose value is not a uuid is not indexed.
        let content = r#"objects:
  - uid: "not-a-uuid"
"#;
        assert!(index_uid_lines(content).is_empty());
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
      key:
        site:
          type: slug
      fields:
        name:
          type: string
    dcim.rack:
      key:
        rack:
          type: slug
      fields:
        name:
          type: string
objects:
  - uid: "3F2504E0-4F89-11D3-9A0C-0305E82C3301"
    type: dcim.site
    key:
      site: "fra1"
    attrs:
      name: "FRA1"
      extra: "boom"
  - uid: "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    type: dcim.rack
    key:
      rack: "r1"
    attrs:
      name: "R1"
      extra: "boom"
"#;
        std::fs::write(&path, content).unwrap();

        let err = load_inventory(&path).unwrap_err().to_string();
        // uppercase uid on line 18, lowercase control on line 25.
        assert!(err.contains(":18:"), "uppercase uid lost its line: {err}");
        assert!(err.contains(":25:"), "lowercase uid lost its line: {err}");
    }

    fn schema_with_type(name: &str) -> Schema {
        let mut schema = Schema::default();
        schema.types.insert(
            name.to_string(),
            TypeSchema {
                key: BTreeMap::new(),
                fields: BTreeMap::new(),
            },
        );
        schema
    }

    #[test]
    fn merge_schema_combines_disjoint_types() {
        let mut current = Some(schema_with_type("dcim.site"));
        merge_schema(&mut current, Some(schema_with_type("dcim.device"))).unwrap();
        let types = current.unwrap().types;
        assert!(types.contains_key("dcim.site"));
        assert!(types.contains_key("dcim.device"));
    }

    #[test]
    fn merge_schema_rejects_duplicate_type() {
        let mut current = Some(schema_with_type("dcim.site"));
        let err = merge_schema(&mut current, Some(schema_with_type("dcim.site"))).unwrap_err();
        assert_eq!(err.to_string(), "duplicate schema type dcim.site");
    }
}
