//! Per-file column binding: which name map a file uses, and which DuckLake
//! column each Parquet leaf column belongs to.

use crate::columns::FieldIndex;
use dlm_model::footer::{FooterColumn, FooterInfo};
use dlm_model::schema::{DataType, Field};
use dlm_model::table::{ColumnBinding, DataFile, NameMap, NameMapEntry};
use std::collections::HashMap;

/// Name maps shared per table, deduplicated by `NameMap::content_hash` with
/// an equality check on collision (the extension does the same:
/// test/sql/add_files/add_files_name_map_hash_collision.test).
#[derive(Debug, Default)]
pub(crate) struct NameMaps {
    pub maps: Vec<NameMap>,
    by_hash: HashMap<u64, Vec<u32>>,
}

impl NameMaps {
    pub fn intern(&mut self, map: &NameMap) -> u32 {
        let h = map.content_hash();
        let bucket = self.by_hash.entry(h).or_default();
        for &i in bucket.iter() {
            if self.maps[i as usize] == *map {
                return i;
            }
        }
        let i = self.maps.len() as u32;
        self.maps.push(map.clone());
        bucket.push(i);
        i
    }
}

/// How a file's columns bind after looking at its footer.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Effective<'a> {
    FieldIds,
    ByName(&'a NameMap),
}

/// `FieldIds` files whose footer shows no field ids switch to the table's
/// fallback name map (Iceberg `schema.name-mapping.default`); iceberg_to_ducklake
/// ignored that property. Errors carry a refuse reason.
pub(crate) fn effective_binding<'a>(
    file: &'a DataFile,
    footer: &FooterInfo,
    fallback: Option<&'a NameMap>,
) -> Result<Effective<'a>, String> {
    match &file.binding {
        ColumnBinding::FieldIds if footer.has_field_ids => Ok(Effective::FieldIds),
        ColumnBinding::FieldIds => fallback.map(Effective::ByName).ok_or_else(|| {
            format!(
                "data file {} has no Parquet field ids and the table has no name mapping \
                 (schema.name-mapping.default) to bind it by name",
                file.key
            )
        }),
        ColumnBinding::ByName(m) => Ok(Effective::ByName(m)),
        ColumnBinding::NeedsRewrite(r) => Err(format!("data file {} needs a rewrite: {r}", file.key)),
    }
}

/// The DuckLake column id of a Parquet leaf column, or `None` when the column
/// doesn't bind to any field (meta columns, dropped fields' unknown names).
pub(crate) fn column_id_of(col: &FooterColumn, binding: Effective<'_>, idx: &FieldIndex<'_>) -> Option<i64> {
    match binding {
        Effective::FieldIds => col.field_id.map(i64::from),
        Effective::ByName(map) => resolve_by_name(&col.path, map, idx),
    }
}

/// Walk a physical Parquet path through the name map and the schema. The
/// intermediate levels Parquet adds for lists and maps are consumed so they
/// land on DuckLake's `element` / `key` / `value` child columns:
///
/// * 3-level lists: `l.list.element` (any name for the inner leaf: Arrow
///   writes `item`); Hive/Avro: `l.bag.array_element`.
/// * legacy 2-level lists: `l.array`, `l.element`, `l.<name>_tuple` (the
///   repeated field is itself the element).
/// * maps: `m.key_value.key|value`, legacy `m.map.key|value`.
///
/// ducklake_multi_file_reader.cpp treats `array` and `element` under a list
/// the same way (renames them to `list`).
fn resolve_by_name(path: &[String], map: &NameMap, idx: &FieldIndex<'_>) -> Option<i64> {
    let (first, rest) = path.split_first()?;
    let entry = map.entries.iter().find(|e| &e.source_name == first)?;
    if entry.is_partition {
        return None;
    }
    let field = idx.get(entry.field_id.0)?;
    descend(field, Some(entry), rest, idx)
}

fn descend(field: &Field, entry: Option<&NameMapEntry>, rest: &[String], idx: &FieldIndex<'_>) -> Option<i64> {
    match &field.ty {
        DataType::Struct { fields } => {
            let (seg, tail) = rest.split_first()?;
            // Prefer the file's own name map children; fall back to the
            // schema's physical names when the map doesn't spell them out.
            if let Some(e) = entry.filter(|e| !e.children.is_empty()) {
                let child_entry = e.children.iter().find(|c| &c.source_name == seg)?;
                let child = idx.get(child_entry.field_id.0)?;
                descend(child, Some(child_entry), tail, idx)
            } else {
                let child = fields.iter().find(|f| f.physical() == seg)?;
                descend(child, None, tail, idx)
            }
        }
        DataType::List { element } => {
            let consumed = list_levels(element, rest)?;
            let child_entry = child_entry_for(entry, element);
            descend(element, child_entry, &rest[consumed..], idx)
        }
        DataType::Map { key, value } => {
            if rest.len() < 2 {
                return None;
            }
            let child: &Field = match rest[1].as_str() {
                "key" => key,
                "value" => value,
                _ => return None,
            };
            let child_entry = child_entry_for(entry, child);
            descend(child, child_entry, &rest[2..], idx)
        }
        _ => {
            if rest.is_empty() {
                Some(field.id.0)
            } else {
                None
            }
        }
    }
}

/// How many path segments the list's repeated levels take.
fn list_levels(element: &Field, rest: &[String]) -> Option<usize> {
    if rest.is_empty() {
        return None;
    }
    if !element.ty.is_nested() {
        // The leaf is reached: 2-level has one segment left, 3-level two.
        return match rest.len() {
            1 | 2 => Some(rest.len()),
            _ => None,
        };
    }
    let three_level_wrapper = matches!(rest[0].as_str(), "list" | "bag");
    if three_level_wrapper && rest.len() >= 2 {
        let looks_like_element = matches!(rest[1].as_str(), "element" | "item" | "array_element" | "array");
        let is_struct_child = match &element.ty {
            DataType::Struct { fields } => fields.iter().any(|f| f.physical() == rest[1]),
            _ => false,
        };
        if looks_like_element || !is_struct_child {
            return Some(2);
        }
    }
    Some(1)
}

fn child_entry_for<'e>(entry: Option<&'e NameMapEntry>, child: &Field) -> Option<&'e NameMapEntry> {
    let e = entry?;
    e.children
        .iter()
        .find(|c| c.field_id == child.id)
        .or(if e.children.len() == 1 {
            e.children.first()
        } else {
            None
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::*;
    use dlm_model::schema::FieldId;

    fn nm(name: &str, id: i64, children: Vec<NameMapEntry>) -> NameMapEntry {
        NameMapEntry {
            source_name: name.into(),
            field_id: FieldId(id),
            is_partition: false,
            children,
        }
    }

    fn path(p: &[&str]) -> Vec<String> {
        p.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn interning_dedups_and_survives_collisions() {
        let mut maps = NameMaps::default();
        let a = NameMap {
            entries: vec![nm("a", 1, vec![])],
        };
        let b = NameMap {
            entries: vec![nm("b", 1, vec![])],
        };
        assert_eq!(maps.intern(&a), 0);
        assert_eq!(maps.intern(&a.clone()), 0);
        assert_eq!(maps.intern(&b), 1);
        // Force a collision: put `b` under `a`'s hash bucket.
        let h = a.content_hash();
        maps.by_hash.insert(h, vec![1]);
        assert_eq!(maps.intern(&a), 2, "equal hash but different content gets its own map");
        assert_eq!(maps.maps.len(), 3);
    }

    #[test]
    fn resolves_nested_paths_including_list_and_map_levels() {
        let t = nested_table();
        let idx = FieldIndex::build(&t);
        let map = nested_name_map();
        let b = Effective::ByName(&map);
        let c = |p: &[&str]| column_id_of(&footer_col(path(p), None), b, &idx);
        assert_eq!(c(&["ID"]), Some(1));
        // struct
        assert_eq!(c(&["s", "x"]), Some(3));
        // 3-level list of primitives (standard and Arrow 'item')
        assert_eq!(c(&["tags", "list", "element"]), Some(5));
        assert_eq!(c(&["tags", "list", "item"]), Some(5));
        // legacy 2-level list
        assert_eq!(c(&["tags", "array"]), Some(5));
        assert_eq!(c(&["tags", "tags_tuple"]), Some(5));
        // map
        assert_eq!(c(&["m", "key_value", "key"]), Some(7));
        assert_eq!(c(&["m", "key_value", "value"]), Some(8));
        assert_eq!(c(&["m", "map", "value"]), Some(8));
        // list of struct: 3-level and 2-level
        assert_eq!(c(&["pts", "list", "element", "px"]), Some(11));
        assert_eq!(c(&["pts", "array", "px"]), Some(11));
        assert_eq!(c(&["pts", "bag", "array_element", "px"]), Some(11));
        // unknown
        assert_eq!(c(&["_hoodie_commit_time"]), None);
        assert_eq!(c(&["s", "nope"]), None);
    }

    #[test]
    fn field_ids_binding_uses_leaf_id() {
        let t = nested_table();
        let idx = FieldIndex::build(&t);
        let col = footer_col(path(&["whatever", "list", "element"]), Some(5));
        assert_eq!(column_id_of(&col, Effective::FieldIds, &idx), Some(5));
    }

    #[test]
    fn fallback_name_map_when_footer_has_no_ids() {
        let f = data_file("s3://b/t/data/a.parquet", 10);
        let mut footer = footer_for(&f, true);
        let fb = nested_name_map();
        assert!(matches!(
            effective_binding(&f, &footer, Some(&fb)).unwrap(),
            Effective::FieldIds
        ));
        footer.has_field_ids = false;
        assert!(matches!(
            effective_binding(&f, &footer, Some(&fb)).unwrap(),
            Effective::ByName(_)
        ));
        assert!(effective_binding(&f, &footer, None).is_err());
    }
}
