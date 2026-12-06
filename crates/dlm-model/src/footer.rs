//! What a Parquet footer tells us about a data file. Filled by `dlm-parquet`
//! from a ranged read of the file tail; footer stats are canonical for the
//! catalog (design: "Stats source"), source stats are a cross-check.

use crate::schema::FieldId;
use crate::value::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FooterInfo {
    /// Length of the serialized FileMetaData (the 4 bytes before `PAR1`).
    pub footer_size: u64,
    pub file_size: u64,
    pub num_rows: u64,
    pub row_group_count: u64,
    /// True if every leaf column carries a Parquet field_id.
    pub has_field_ids: bool,
    /// One entry per leaf column, in schema order.
    pub columns: Vec<FooterColumn>,
    pub created_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FooterColumn {
    /// Physical path from the root, e.g. `["m", "key_value", "key"]`.
    pub path: Vec<String>,
    /// Field id of the leaf, if the writer set one.
    pub field_id: Option<i32>,
    /// Field ids of the path's ancestors and itself, root first, where set.
    pub path_field_ids: Vec<Option<i32>>,
    /// Parquet physical type name (BOOLEAN, INT32, INT64, INT96, FLOAT,
    /// DOUBLE, BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY).
    pub physical_type: String,
    /// Logical/converted type annotation, rendered (e.g. `STRING`,
    /// `DECIMAL(10,2)`, `TIMESTAMP(MICROS,true)`), if any.
    pub logical_type: Option<String>,
    pub stats: ColumnStats,
}

/// Aggregated statistics for one column of one file. Min/max are typed values
/// already converted to the column's logical type.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ColumnStats {
    pub value_count: Option<u64>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    pub min: Option<Value>,
    pub max: Option<Value>,
    /// Spec 1.1 exactness flags: false when the writer truncated the bound.
    pub min_is_exact: Option<bool>,
    pub max_is_exact: Option<bool>,
    /// Compressed size of the column chunks, bytes.
    pub column_size_bytes: Option<u64>,
}

/// Source-side stats keyed by field id (Iceberg manifest bounds, Delta
/// `stats` JSON). Used only to cross-check footer stats.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct FileStats {
    pub columns: BTreeMap<FieldId, ColumnStats>,
}
