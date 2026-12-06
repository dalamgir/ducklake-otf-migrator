//! Hive schemas: from catalog columns or inferred from footers, per-file
//! name maps, and the per-file drift check.

use crate::duck::{DuckType, accepts, widen};
use dlm_discovery::hive_types::{HiveColumn, parse_hive_type};
use dlm_model::footer::{FileStats, FooterColumn, FooterInfo};
use dlm_model::schema::{DataType, Field, FieldId};
use dlm_model::table::{NameMap, NameMapEntry};
use std::collections::{BTreeMap, HashMap};

/// Fields for catalog columns (ids 0; allocated later). Hive names are
/// case-insensitive and stored lowercase.
pub fn catalog_fields(cols: &[HiveColumn]) -> Vec<Field> {
    cols.iter()
        .map(|c| {
            let mut f = Field::new(0, c.name.to_ascii_lowercase(), parse_hive_type(&c.ty), true);
            f.doc = c.comment.clone().filter(|s| !s.is_empty());
            f
        })
        .collect()
}

/// A leaf-path tree built from footer columns, for footer-only schemas.
#[derive(Debug, Default)]
struct Node {
    children: Vec<(String, Node)>,
    leaf: Option<DuckType>,
}

impl Node {
    fn child(&mut self, name: &str) -> &mut Node {
        if let Some(i) = self.children.iter().position(|(n, _)| n.eq_ignore_ascii_case(name)) {
            return &mut self.children[i].1;
        }
        self.children.push((name.to_string(), Node::default()));
        &mut self.children.last_mut().expect("pushed").1
    }

    /// Heuristic nested type from Parquet group shapes (footers only carry
    /// leaves): `x.list.<element>` and `x.bag.array_element` are lists,
    /// `x.key_value.{key,value}` / `x.map.{key,value}` maps, other groups
    /// structs.
    fn data_type(&self) -> DataType {
        if let Some(t) = &self.leaf {
            return t.to_data_type();
        }
        if self.children.len() == 1 {
            let (n, c) = &self.children[0];
            let n = n.to_ascii_lowercase();
            if (n == "list" || n == "bag") && c.children.len() == 1 {
                let el = &c.children[0].1;
                return DataType::List {
                    element: Box::new(Field::new(0, "element", el.data_type(), true)),
                };
            }
            if (n == "key_value" || n == "map") && c.children.len() == 2 {
                let k = c.children.iter().find(|(n, _)| n == "key");
                let v = c.children.iter().find(|(n, _)| n == "value");
                if let (Some((_, k)), Some((_, v))) = (k, v) {
                    return DataType::Map {
                        key: Box::new(Field::new(0, "key", k.data_type(), false)),
                        value: Box::new(Field::new(0, "value", v.data_type(), true)),
                    };
                }
            }
        }
        DataType::Struct {
            fields: self
                .children
                .iter()
                .map(|(n, c)| Field::new(0, n.to_ascii_lowercase(), c.data_type(), true))
                .collect(),
        }
    }
}

/// Infer top-level fields from footers (catalog-less tables): the union of
/// all files' columns in first-seen order; a top-level primitive column
/// whose type differs across files takes the narrowest type DuckLake's
/// add-files check accepts every file into. Incompatible columns keep the
/// first file's type (those files then fail the drift check).
pub fn infer_fields<'a>(footers: impl IntoIterator<Item = &'a FooterInfo>) -> Vec<Field> {
    let mut root = Node::default();
    for f in footers {
        for c in &f.columns {
            let mut n = &mut root;
            for seg in &c.path {
                n = n.child(seg);
            }
            let t = DuckType::from_footer(c);
            n.leaf = Some(match &n.leaf {
                None => t,
                Some(old) => widen(old, &t).unwrap_or_else(|| old.clone()),
            });
        }
    }
    root.children
        .iter()
        .map(|(n, c)| Field::new(0, n.to_ascii_lowercase(), c.data_type(), true))
        .collect()
}

/// Lowercase → physical spelling of every path segment in a footer.
fn spellings(footer: &FooterInfo) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for c in &footer.columns {
        for s in &c.path {
            m.entry(s.to_ascii_lowercase()).or_insert_with(|| s.clone());
        }
    }
    m
}

/// The name map for one file: data columns by their physical spelling in
/// this file (Hive matches names case-insensitively; Spark keeps the
/// writer's case in Parquet), list children as `element`, map children as
/// `key`/`value` (the shape add-files' MapColumn builds), and partition
/// keys as `is_partition` entries named as in the file's path.
pub fn name_map(data: &[Field], partitions: &[(FieldId, String)], footer: &FooterInfo) -> NameMap {
    let sp = spellings(footer);
    fn entry(f: &Field, sp: &HashMap<String, String>, fixed: Option<&str>) -> NameMapEntry {
        let children = match &f.ty {
            DataType::Struct { fields } => fields.iter().map(|c| entry(c, sp, None)).collect(),
            DataType::List { element } => vec![entry(element, sp, Some("element"))],
            DataType::Map { key, value } => vec![entry(key, sp, Some("key")), entry(value, sp, Some("value"))],
            _ => vec![],
        };
        let source_name = match fixed {
            Some(n) => n.to_string(),
            None => sp
                .get(&f.name.to_ascii_lowercase())
                .cloned()
                .unwrap_or_else(|| f.name.clone()),
        };
        NameMapEntry {
            source_name,
            field_id: f.id,
            is_partition: false,
            children,
        }
    }
    let mut entries: Vec<NameMapEntry> = data.iter().map(|f| entry(f, &sp, None)).collect();
    for (id, key) in partitions {
        entries.push(NameMapEntry {
            source_name: key.clone(),
            field_id: *id,
            is_partition: true,
            children: vec![],
        });
    }
    NameMap { entries }
}

/// Walk a footer leaf path down a field; `Err` when the shapes disagree,
/// `Ok(None)` when the path names something the schema doesn't have.
fn resolve<'f>(field: &'f Field, rest: &[String]) -> Result<Option<&'f Field>, String> {
    match &field.ty {
        DataType::Struct { fields } => {
            let Some((seg, tail)) = rest.split_first() else {
                return Err(format!(
                    "column {} is a STRUCT but the file has a primitive",
                    field.name
                ));
            };
            match fields.iter().find(|c| c.name.eq_ignore_ascii_case(seg)) {
                Some(c) => resolve(c, tail),
                None => Ok(None),
            }
        }
        DataType::List { element } => {
            if rest.is_empty() {
                return Err(format!("column {} is a LIST but the file has a primitive", field.name));
            }
            let consumed = if !element.ty.is_nested() {
                rest.len().min(2)
            } else if matches!(rest[0].as_str(), "list" | "bag") && rest.len() >= 2 {
                let child_of_struct = match &element.ty {
                    DataType::Struct { fields } => fields.iter().any(|c| c.name.eq_ignore_ascii_case(&rest[1])),
                    _ => false,
                };
                if matches!(rest[1].as_str(), "element" | "item" | "array_element" | "array") || !child_of_struct {
                    2
                } else {
                    1
                }
            } else {
                1
            };
            resolve(element, &rest[consumed..])
        }
        DataType::Map { key, value } => {
            if rest.len() < 2 {
                return Err(format!("column {} is a MAP but the file has another shape", field.name));
            }
            match rest[1].as_str() {
                "key" => resolve(key, &rest[2..]),
                "value" => resolve(value, &rest[2..]),
                _ => Ok(None),
            }
        }
        _ => {
            if rest.is_empty() {
                Ok(Some(field))
            } else {
                Err(format!(
                    "column {} is {:?} but the file has a nested column {}",
                    field.name,
                    field.ty,
                    rest.join(".")
                ))
            }
        }
    }
}

/// Type problems of one file against the table schema, by DuckLake's
/// add-files rules. Columns the file lacks are fine (they read as NULL);
/// columns the schema lacks are ignored; partition keys stored in the file
/// are ignored (DuckLake reads them from the path).
pub fn drift(data: &[Field], footer: &FooterInfo) -> Vec<String> {
    let mut out = vec![];
    for c in &footer.columns {
        let Some((top, rest)) = c.path.split_first() else {
            continue;
        };
        let Some(f) = data.iter().find(|f| f.name.eq_ignore_ascii_case(top)) else {
            continue;
        };
        match resolve(f, rest) {
            Ok(Some(leaf)) => {
                let target = DuckType::from_data_type(&leaf.ty);
                let source = DuckType::from_footer(c);
                if let Err(e) = accepts(&target, &source) {
                    out.push(format!("column {}: {e}", c.path.join(".")));
                }
            }
            Ok(None) => {}
            Err(e) => out.push(e),
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Footer stats of top-level primitive columns keyed by field id (a cross-
/// check for the planner, which takes footer stats as canonical anyway).
pub fn file_stats(data: &[Field], footer: &FooterInfo) -> Option<FileStats> {
    let mut columns = BTreeMap::new();
    for f in data.iter().filter(|f| !f.ty.is_nested()) {
        let found: Option<&FooterColumn> = footer
            .columns
            .iter()
            .find(|c| c.path.len() == 1 && c.path[0].eq_ignore_ascii_case(&f.name));
        if let Some(c) = found {
            columns.insert(f.id, c.stats.clone());
        }
    }
    (!columns.is_empty()).then_some(FileStats { columns })
}
