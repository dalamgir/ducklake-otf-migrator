//! Column trees, reserved column ids and per-type stats rules.

use dlm_model::plan::PlannedColumn;
use dlm_model::schema::{DataType, Field, Schema};
use dlm_model::table::SourceTable;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// A live column (or a leaf from any schema) by field id, with the top-level
/// column it belongs to.
#[derive(Debug, Clone)]
pub(crate) struct FieldIndex<'a> {
    /// Every field in every schema; the current schema wins, then the newest
    /// historical schema that had the id.
    pub fields: HashMap<i64, &'a Field>,
    /// Field ids in the current schema.
    pub live: BTreeSet<i64>,
    /// Live field id -> its top-level ancestor's id (itself for top level).
    pub top_level_of: HashMap<i64, i64>,
}

impl<'a> FieldIndex<'a> {
    pub fn build(table: &'a SourceTable) -> Self {
        let mut fields: HashMap<i64, &'a Field> = HashMap::new();
        // Oldest first, so newer schemas overwrite; the current schema last.
        for (id, schema) in &table.schemas {
            if *id == table.current_schema {
                continue;
            }
            for f in schema.all_fields() {
                fields.insert(f.id.0, f);
            }
        }
        let mut live = BTreeSet::new();
        let mut top_level_of = HashMap::new();
        if let Some(current) = table.schemas.get(&table.current_schema) {
            for top in &current.fields {
                walk_top(top, top.id.0, &mut top_level_of);
            }
            for f in current.all_fields() {
                fields.insert(f.id.0, f);
                live.insert(f.id.0);
            }
        }
        FieldIndex {
            fields,
            live,
            top_level_of,
        }
    }

    pub fn get(&self, id: i64) -> Option<&'a Field> {
        self.fields.get(&id).copied()
    }
}

fn walk_top(f: &Field, top: i64, out: &mut HashMap<i64, i64>) {
    out.insert(f.id.0, top);
    for c in f.children() {
        walk_top(c, top, out);
    }
}

/// The DuckLake column tree for a field. List children are named `element`
/// and map children `key` / `value` whatever the source called them: that is
/// what DuckLake itself writes (`LogicalType::GetNamedChildTypes` via
/// ducklake_field_data.cpp FieldIdFromType; the ducklake test
/// data_inlining_transaction_local_add_nested_column.test looks up
/// `column_name = 'element'`).
pub(crate) fn planned_column(f: &Field) -> PlannedColumn {
    planned_column_named(f, f.name.clone())
}

fn planned_column_named(f: &Field, name: String) -> PlannedColumn {
    let children = match &f.ty {
        DataType::Struct { fields } => fields.iter().map(planned_column).collect(),
        DataType::List { element } => vec![planned_column_named(element, "element".into())],
        DataType::Map { key, value } => vec![
            planned_column_named(key, "key".into()),
            planned_column_named(value, "value".into()),
        ],
        _ => vec![],
    };
    PlannedColumn {
        column_id: f.id.0,
        name,
        ty: f.ty.clone(),
        nullable: f.nullable,
        initial_default: f.initial_default.clone(),
        default_value: f.write_default.clone(),
        children,
    }
}

pub(crate) fn live_columns(schema: &Schema) -> Vec<PlannedColumn> {
    schema.fields.iter().map(planned_column).collect()
}

/// Field ids that appear more than once in one schema (tier 1: field ids unique).
pub(crate) fn duplicate_field_ids(schema: &Schema) -> Vec<i64> {
    let mut seen = BTreeSet::new();
    let mut dup = BTreeSet::new();
    for f in schema.all_fields() {
        if !seen.insert(f.id.0) {
            dup.insert(f.id.0);
        }
    }
    dup.into_iter().collect()
}

/// Every field id seen in any historical schema that is not live, as a flat
/// list sorted by id (children empty: each reserved id is its own row). Name
/// and type come from the newest schema that had the id. These feed
/// ducklake_metadata_manager.cpp GetNextColumnId, which takes MAX(column_id)
/// over ducklake_column and ducklake_file_column_stats, so new DuckLake
/// columns can never reuse an id still present in old files.
///
/// Also returns notes for live columns whose type differs between a
/// historical schema and the current one. iceberg_to_ducklake.cpp AddTable
/// compared a column with itself (`existing_column != it.second` where both
/// are the new column), so it never saw type changes; here the plan always
/// carries the current type and the change is reported.
pub(crate) fn reserved_columns(table: &SourceTable) -> (Vec<PlannedColumn>, Vec<String>) {
    let live: BTreeSet<i64> = table
        .schemas
        .get(&table.current_schema)
        .map(|s| s.all_fields().iter().map(|f| f.id.0).collect())
        .unwrap_or_default();
    let current: HashMap<i64, &Field> = table
        .schemas
        .get(&table.current_schema)
        .map(|s| s.all_fields().into_iter().map(|f| (f.id.0, f)).collect())
        .unwrap_or_default();
    let mut reserved: BTreeMap<i64, PlannedColumn> = BTreeMap::new();
    let mut notes = Vec::new();
    let mut noted: BTreeSet<(i64, String)> = BTreeSet::new();
    for (sid, schema) in &table.schemas {
        for f in schema.all_fields() {
            if live.contains(&f.id.0) {
                let cur = match current.get(&f.id.0) {
                    Some(cur) if *sid != table.current_schema => cur,
                    _ => continue,
                };
                if !same_shallow_type(&f.ty, &cur.ty) {
                    let from = type_name(&f.ty);
                    if noted.insert((f.id.0, from.clone())) {
                        notes.push(format!(
                            "column '{}' (id {}) changed type from {} in schema {} to {} in the current schema; \
                             the plan uses the current type",
                            cur.name,
                            f.id.0,
                            from,
                            sid.0,
                            type_name(&cur.ty)
                        ));
                    }
                }
                continue;
            }
            let mut col = planned_column(f);
            col.children.clear();
            reserved.insert(f.id.0, col);
        }
    }
    (reserved.into_values().collect(), notes)
}

/// Types equal at this level: nested types compare by kind only (their
/// children are compared as fields of their own).
fn same_shallow_type(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Struct { .. }, DataType::Struct { .. })
        | (DataType::List { .. }, DataType::List { .. })
        | (DataType::Map { .. }, DataType::Map { .. }) => true,
        _ => a == b,
    }
}

pub(crate) fn type_name(t: &DataType) -> String {
    match t {
        DataType::Struct { .. } => "struct".into(),
        DataType::List { .. } => "list".into(),
        DataType::Map { .. } => "map".into(),
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::Unsupported { name } => format!("unsupported({name})"),
        other => serde_json::to_value(other)
            .ok()
            .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_string))
            .unwrap_or_else(|| format!("{other:?}")),
    }
}

/// Live fields whose type DuckLake can't store.
pub(crate) fn unsupported_types(schema: &Schema) -> Vec<String> {
    schema
        .all_fields()
        .into_iter()
        .filter_map(|f| match &f.ty {
            DataType::Unsupported { name } => Some(format!("column '{}' (id {}) has type {name}", f.name, f.id.0)),
            _ => None,
        })
        .collect()
}

/// Whether DuckLake keeps min/max for a column of this type. Mirrors
/// ducklake_stats.cpp DuckLakeColumnStats::StatsFromBounds plus VARCHAR
/// (JSON is a VARCHAR alias in DuckDB). Other types keep counts only.
pub(crate) fn keeps_bounds(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal { .. }
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp { .. }
            | DataType::TimestampTz { .. }
            | DataType::Uuid
            | DataType::String
            | DataType::Json
    )
}

/// GEOMETRY and VARIANT stats can't be skipped in DuckLake
/// (ducklake_table_entry.cpp FindStatsUnsupportedField / ValidateStatsCanBeSkipped).
pub(crate) fn stats_unskippable(f: &Field) -> bool {
    matches!(f.ty, DataType::Geometry | DataType::Variant) || f.children().into_iter().any(stats_unskippable)
}

/// Leaf fields under (and including) `f`.
pub(crate) fn leaves(f: &Field) -> Vec<&Field> {
    if f.ty.is_nested() {
        f.children().into_iter().flat_map(leaves).collect()
    } else {
        vec![f]
    }
}
