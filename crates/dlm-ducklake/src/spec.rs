//! Spec adapters: one per DuckLake catalog spec version.
//!
//! The adapter is chosen from `ducklake_metadata` key `version` read from the
//! live catalog; unknown versions are refused. Versions follow
//! `src/common/ducklake_version.cpp` (v2.0-cyanoptera: 0.1 ... 1.1; main adds
//! `2.0-dev1`, which moves file visibility into `ducklake_*_visibility` event
//! tables and so needs its own adapter overriding the `*_file` hooks).
//!
//! The adapter lists, per catalog table, every column the writer may write
//! and whether the writer needs it. At connect the writer intersects that
//! list with the catalog's real columns (information_schema / PRAGMA
//! table_info): a missing required column is an error, a missing optional
//! one is skipped, and catalog columns the writer does not know stay NULL.
//! Every INSERT names its columns.

use crate::backend::SqlValue;
use dlm_model::plan::TargetFeatures;
use dlm_model::schema::{DataType, TimeUnit};
use dlm_model::spec::SpecVersion;
use dlm_model::table::Transform;
use dlm_model::{DlmError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CatalogTable {
    Metadata,
    Snapshot,
    SnapshotChanges,
    Schema,
    Table,
    Column,
    DataFile,
    FileColumnStats,
    DeleteFile,
    TableStats,
    TableColumnStats,
    PartitionInfo,
    PartitionColumn,
    FilePartitionValue,
    ColumnMapping,
    NameMapping,
    SchemaVersions,
}

impl CatalogTable {
    pub const ALL: [CatalogTable; 17] = [
        CatalogTable::Metadata,
        CatalogTable::Snapshot,
        CatalogTable::SnapshotChanges,
        CatalogTable::Schema,
        CatalogTable::Table,
        CatalogTable::Column,
        CatalogTable::DataFile,
        CatalogTable::FileColumnStats,
        CatalogTable::DeleteFile,
        CatalogTable::TableStats,
        CatalogTable::TableColumnStats,
        CatalogTable::PartitionInfo,
        CatalogTable::PartitionColumn,
        CatalogTable::FilePartitionValue,
        CatalogTable::ColumnMapping,
        CatalogTable::NameMapping,
        CatalogTable::SchemaVersions,
    ];

    pub fn name(self) -> &'static str {
        match self {
            CatalogTable::Metadata => "ducklake_metadata",
            CatalogTable::Snapshot => "ducklake_snapshot",
            CatalogTable::SnapshotChanges => "ducklake_snapshot_changes",
            CatalogTable::Schema => "ducklake_schema",
            CatalogTable::Table => "ducklake_table",
            CatalogTable::Column => "ducklake_column",
            CatalogTable::DataFile => "ducklake_data_file",
            CatalogTable::FileColumnStats => "ducklake_file_column_stats",
            CatalogTable::DeleteFile => "ducklake_delete_file",
            CatalogTable::TableStats => "ducklake_table_stats",
            CatalogTable::TableColumnStats => "ducklake_table_column_stats",
            CatalogTable::PartitionInfo => "ducklake_partition_info",
            CatalogTable::PartitionColumn => "ducklake_partition_column",
            CatalogTable::FilePartitionValue => "ducklake_file_partition_value",
            CatalogTable::ColumnMapping => "ducklake_column_mapping",
            CatalogTable::NameMapping => "ducklake_name_mapping",
            CatalogTable::SchemaVersions => "ducklake_schema_versions",
        }
    }
}

/// A column the writer may write, and whether it must exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColSpec {
    pub name: &'static str,
    pub required: bool,
}

const fn req(name: &'static str) -> ColSpec {
    ColSpec { name, required: true }
}
const fn opt(name: &'static str) -> ColSpec {
    ColSpec { name, required: false }
}

/// A row to insert: named columns. Columns the catalog lacks (optional ones)
/// are dropped when the row is written.
pub type Row = Vec<(&'static str, SqlValue)>;

/// Visibility and schema details that differ between spec versions.
pub trait SpecAdapter: Send + Sync + std::fmt::Debug {
    fn version(&self) -> SpecVersion;

    /// Columns the writer may write into `table`, by name.
    fn columns(&self, table: CatalogTable) -> &'static [ColSpec];

    fn target_features(&self) -> TargetFeatures;

    /// The `ducklake_partition_column.transform` string for a source
    /// transform, or `None` if this spec can't store it.
    fn transform_name(&self, t: &Transform) -> Option<String>;

    /// The `ducklake_column.column_type` string.
    fn type_name(&self, ty: &DataType) -> Result<String>;

    /// SQL (with `$1` = end snapshot, `$2` = id) that ends a data file. 2.0
    /// replaces this with a `ducklake_file_visibility` event.
    fn end_data_file_sql(&self) -> &'static str {
        "UPDATE {T:ducklake_data_file} SET end_snapshot = $1 WHERE data_file_id = $2 AND end_snapshot IS NULL"
    }

    /// SQL (with `$1` = end snapshot, `$2` = id) that ends a delete file.
    fn end_delete_file_sql(&self) -> &'static str {
        "UPDATE {T:ducklake_delete_file} SET end_snapshot = $1 WHERE delete_file_id = $2 AND end_snapshot IS NULL"
    }
}

/// Pick the adapter for a catalog's `ducklake_metadata.version`.
pub fn adapter_for(version: &str) -> Result<Box<dyn SpecAdapter>> {
    match version {
        "1.1" => Ok(Box::new(V1_1)),
        "1.0" => Ok(Box::new(V1_0)),
        "2.0-dev1" => Err(DlmError::Unsupported(
            "DuckLake catalog is at spec 2.0-dev1; the 2.0 adapter (visibility event tables) is not built yet".into(),
        )),
        other => Err(DlmError::Unsupported(format!(
            "DuckLake catalog spec version '{other}' is not supported (expected 1.0 or 1.1); \
             migrate it with the extension (AUTOMATIC_MIGRATION) first"
        ))),
    }
}

pub fn adapter_for_spec(spec: SpecVersion) -> Box<dyn SpecAdapter> {
    match spec {
        SpecVersion::V1_0 => Box::new(V1_0),
        SpecVersion::V1_1 => Box::new(V1_1),
    }
}

/// Spec 1.1 (DuckLake v2.0-cyanoptera, the default target).
#[derive(Debug, Clone, Copy)]
pub struct V1_1;

/// Spec 1.0. Same row model without the 1.1 additions
/// (`ducklake_metadata_manager.cpp` V1_1_ADDED_COLUMNS: parent_schema_id,
/// row_group_count, min/max_is_exact) and without epoch transforms or
/// TIMESTAMPTZ_NS (`ducklake_types.cpp` CheckSupportedType).
#[derive(Debug, Clone, Copy)]
pub struct V1_0;

const METADATA: &[ColSpec] = &[req("key"), req("value"), req("scope"), req("scope_id")];
const SNAPSHOT: &[ColSpec] = &[
    req("snapshot_id"),
    req("snapshot_time"),
    req("schema_version"),
    req("next_catalog_id"),
    req("next_file_id"),
];
const SNAPSHOT_CHANGES: &[ColSpec] = &[
    req("snapshot_id"),
    req("changes_made"),
    req("author"),
    req("commit_message"),
    req("commit_extra_info"),
];
const SCHEMA_1_1: &[ColSpec] = &[
    req("schema_id"),
    req("schema_uuid"),
    req("begin_snapshot"),
    req("end_snapshot"),
    req("schema_name"),
    req("path"),
    req("path_is_relative"),
    opt("parent_schema_id"),
];
const SCHEMA_1_0: &[ColSpec] = &[
    req("schema_id"),
    req("schema_uuid"),
    req("begin_snapshot"),
    req("end_snapshot"),
    req("schema_name"),
    req("path"),
    req("path_is_relative"),
];
const TABLE: &[ColSpec] = &[
    req("table_id"),
    req("table_uuid"),
    req("begin_snapshot"),
    req("end_snapshot"),
    req("schema_id"),
    req("table_name"),
    req("path"),
    req("path_is_relative"),
];
const COLUMN: &[ColSpec] = &[
    req("column_id"),
    req("begin_snapshot"),
    req("end_snapshot"),
    req("table_id"),
    req("column_order"),
    req("column_name"),
    req("column_type"),
    req("initial_default"),
    req("default_value"),
    req("nulls_allowed"),
    req("parent_column"),
    opt("default_value_type"),
    opt("default_value_dialect"),
];
const DATA_FILE_1_1: &[ColSpec] = &[
    req("data_file_id"),
    req("table_id"),
    req("begin_snapshot"),
    req("end_snapshot"),
    opt("file_order"),
    req("path"),
    req("path_is_relative"),
    req("file_format"),
    req("record_count"),
    req("file_size_bytes"),
    req("footer_size"),
    req("row_id_start"),
    req("partition_id"),
    opt("encryption_key"),
    req("mapping_id"),
    opt("partial_max"),
    req("row_group_count"),
];
const DATA_FILE_1_0: &[ColSpec] = &[
    req("data_file_id"),
    req("table_id"),
    req("begin_snapshot"),
    req("end_snapshot"),
    opt("file_order"),
    req("path"),
    req("path_is_relative"),
    req("file_format"),
    req("record_count"),
    req("file_size_bytes"),
    req("footer_size"),
    req("row_id_start"),
    req("partition_id"),
    opt("encryption_key"),
    req("mapping_id"),
    opt("partial_max"),
];
const FILE_COLUMN_STATS_1_1: &[ColSpec] = &[
    req("data_file_id"),
    req("table_id"),
    req("column_id"),
    req("column_size_bytes"),
    req("value_count"),
    req("null_count"),
    req("min_value"),
    req("max_value"),
    req("contains_nan"),
    opt("extra_stats"),
    req("min_is_exact"),
    req("max_is_exact"),
];
const FILE_COLUMN_STATS_1_0: &[ColSpec] = &[
    req("data_file_id"),
    req("table_id"),
    req("column_id"),
    req("column_size_bytes"),
    req("value_count"),
    req("null_count"),
    req("min_value"),
    req("max_value"),
    req("contains_nan"),
    opt("extra_stats"),
];
const DELETE_FILE: &[ColSpec] = &[
    req("delete_file_id"),
    req("table_id"),
    req("begin_snapshot"),
    req("end_snapshot"),
    req("data_file_id"),
    req("path"),
    req("path_is_relative"),
    req("format"),
    req("delete_count"),
    req("file_size_bytes"),
    req("footer_size"),
    opt("encryption_key"),
    opt("partial_max"),
    opt("row_group_count"),
];
const TABLE_STATS: &[ColSpec] = &[
    req("table_id"),
    req("record_count"),
    req("next_row_id"),
    req("file_size_bytes"),
];
const TABLE_COLUMN_STATS_1_1: &[ColSpec] = &[
    req("table_id"),
    req("column_id"),
    req("contains_null"),
    req("contains_nan"),
    req("min_value"),
    req("max_value"),
    opt("extra_stats"),
    req("min_is_exact"),
    req("max_is_exact"),
];
const TABLE_COLUMN_STATS_1_0: &[ColSpec] = &[
    req("table_id"),
    req("column_id"),
    req("contains_null"),
    req("contains_nan"),
    req("min_value"),
    req("max_value"),
    opt("extra_stats"),
];
const PARTITION_INFO: &[ColSpec] = &[
    req("partition_id"),
    req("table_id"),
    req("begin_snapshot"),
    req("end_snapshot"),
];
const PARTITION_COLUMN: &[ColSpec] = &[
    req("partition_id"),
    req("table_id"),
    req("partition_key_index"),
    req("column_id"),
    req("transform"),
];
const FILE_PARTITION_VALUE: &[ColSpec] = &[
    req("data_file_id"),
    req("table_id"),
    req("partition_key_index"),
    req("partition_value"),
];
const COLUMN_MAPPING: &[ColSpec] = &[req("mapping_id"), req("table_id"), req("type")];
const NAME_MAPPING: &[ColSpec] = &[
    req("mapping_id"),
    req("column_id"),
    req("source_name"),
    req("target_field_id"),
    req("parent_column"),
    req("is_partition"),
];
const SCHEMA_VERSIONS: &[ColSpec] = &[req("begin_snapshot"), req("schema_version"), req("table_id")];

fn common_columns(table: CatalogTable) -> &'static [ColSpec] {
    match table {
        CatalogTable::Metadata => METADATA,
        CatalogTable::Snapshot => SNAPSHOT,
        CatalogTable::SnapshotChanges => SNAPSHOT_CHANGES,
        CatalogTable::Table => TABLE,
        CatalogTable::Column => COLUMN,
        CatalogTable::DeleteFile => DELETE_FILE,
        CatalogTable::TableStats => TABLE_STATS,
        CatalogTable::PartitionInfo => PARTITION_INFO,
        CatalogTable::PartitionColumn => PARTITION_COLUMN,
        CatalogTable::FilePartitionValue => FILE_PARTITION_VALUE,
        CatalogTable::ColumnMapping => COLUMN_MAPPING,
        CatalogTable::NameMapping => NAME_MAPPING,
        CatalogTable::SchemaVersions => SCHEMA_VERSIONS,
        // version specific
        CatalogTable::Schema
        | CatalogTable::DataFile
        | CatalogTable::FileColumnStats
        | CatalogTable::TableColumnStats => &[],
    }
}

/// DuckLake type strings, `src/common/ducklake_types.cpp` DUCKLAKE_TYPES and
/// `DuckLakeTypes::ToString`.
fn base_type_name(ty: &DataType, allow_tz_ns: bool) -> Result<String> {
    Ok(match ty {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "int8".into(),
        DataType::Int16 => "int16".into(),
        DataType::Int32 => "int32".into(),
        DataType::Int64 => "int64".into(),
        DataType::UInt8 => "uint8".into(),
        DataType::UInt16 => "uint16".into(),
        DataType::UInt32 => "uint32".into(),
        DataType::UInt64 => "uint64".into(),
        DataType::Float32 => "float32".into(),
        DataType::Float64 => "float64".into(),
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::Date => "date".into(),
        DataType::Time => "time".into(),
        DataType::Timestamp { unit } => match unit {
            TimeUnit::Millis => "timestamp_ms".into(),
            TimeUnit::Micros => "timestamp".into(),
            TimeUnit::Nanos => "timestamp_ns".into(),
        },
        DataType::TimestampTz { unit } => match unit {
            // There is no millisecond TIMESTAMPTZ type; the Parquet reader
            // reads TIMESTAMP(MILLIS, true) as TIMESTAMPTZ.
            TimeUnit::Millis | TimeUnit::Micros => "timestamptz".into(),
            TimeUnit::Nanos if allow_tz_ns => "timestamptz_ns".into(),
            TimeUnit::Nanos => {
                return Err(DlmError::Unsupported(
                    "TIMESTAMPTZ with nanoseconds needs DuckLake spec 1.1".into(),
                ));
            }
        },
        DataType::String => "varchar".into(),
        DataType::Binary | DataType::FixedBinary { .. } => "blob".into(),
        DataType::Uuid => "uuid".into(),
        DataType::Json => "json".into(),
        DataType::Variant => "variant".into(),
        DataType::Geometry => "geometry".into(),
        DataType::Interval => "interval".into(),
        DataType::Struct { fields } => {
            if fields.is_empty() {
                return Err(DlmError::Unsupported(
                    "DuckLake can't store a struct without fields".into(),
                ));
            }
            "struct".into()
        }
        DataType::List { .. } => "list".into(),
        DataType::Map { .. } => "map".into(),
        DataType::Unsupported { name } => {
            return Err(DlmError::Unsupported(format!(
                "type {name} can't be stored in DuckLake"
            )));
        }
    })
}

/// DuckLake transform strings (`ducklake_partition_data.cpp` TRANSFORM_NAMES,
/// `ducklake_transaction.cpp` "bucket(%d)"). Iceberg's year/month/day/hour
/// count from 1970, which is DuckLake's `epoch_*` (1.1 only); DuckLake's own
/// `year`/`month`/... are calendar fields and must not be used for them.
fn transform_name(t: &Transform, epoch: bool) -> Option<String> {
    match t {
        Transform::Identity => Some("identity".into()),
        Transform::Bucket(n) if *n > 0 && *n <= i32::MAX as u32 => Some(format!("bucket({n})")),
        Transform::Year if epoch => Some("epoch_year".into()),
        Transform::Month if epoch => Some("epoch_month".into()),
        Transform::Day if epoch => Some("epoch_day".into()),
        Transform::Hour if epoch => Some("epoch_hour".into()),
        _ => None,
    }
}

fn transforms(epoch: bool) -> Vec<Transform> {
    let mut v = vec![Transform::Identity, Transform::Bucket(0)];
    if epoch {
        v.extend([Transform::Year, Transform::Month, Transform::Day, Transform::Hour]);
    }
    v
}

impl SpecAdapter for V1_1 {
    fn version(&self) -> SpecVersion {
        SpecVersion::V1_1
    }
    fn columns(&self, table: CatalogTable) -> &'static [ColSpec] {
        match table {
            CatalogTable::Schema => SCHEMA_1_1,
            CatalogTable::DataFile => DATA_FILE_1_1,
            CatalogTable::FileColumnStats => FILE_COLUMN_STATS_1_1,
            CatalogTable::TableColumnStats => TABLE_COLUMN_STATS_1_1,
            t => common_columns(t),
        }
    }
    fn target_features(&self) -> TargetFeatures {
        TargetFeatures {
            spec: SpecVersion::V1_1,
            // Bucket(0) stands for "bucket with any count".
            partition_transforms: transforms(true),
            // The extension still marks Puffin writes experimental.
            puffin_deletes: false,
            exactness_stats: true,
        }
    }
    fn transform_name(&self, t: &Transform) -> Option<String> {
        transform_name(t, true)
    }
    fn type_name(&self, ty: &DataType) -> Result<String> {
        base_type_name(ty, true)
    }
}

impl SpecAdapter for V1_0 {
    fn version(&self) -> SpecVersion {
        SpecVersion::V1_0
    }
    fn columns(&self, table: CatalogTable) -> &'static [ColSpec] {
        match table {
            CatalogTable::Schema => SCHEMA_1_0,
            CatalogTable::DataFile => DATA_FILE_1_0,
            CatalogTable::FileColumnStats => FILE_COLUMN_STATS_1_0,
            CatalogTable::TableColumnStats => TABLE_COLUMN_STATS_1_0,
            t => common_columns(t),
        }
    }
    fn target_features(&self) -> TargetFeatures {
        TargetFeatures {
            spec: SpecVersion::V1_0,
            partition_transforms: transforms(false),
            puffin_deletes: false,
            exactness_stats: false,
        }
    }
    fn transform_name(&self, t: &Transform) -> Option<String> {
        transform_name(t, false)
    }
    fn type_name(&self, ty: &DataType) -> Result<String> {
        base_type_name(ty, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        assert_eq!(adapter_for("1.1").unwrap().version(), SpecVersion::V1_1);
        assert_eq!(adapter_for("1.0").unwrap().version(), SpecVersion::V1_0);
        assert!(adapter_for("0.4").is_err());
        assert!(adapter_for("2.0-dev1").is_err());
        assert!(adapter_for("1.1-dev1").is_err());
    }

    #[test]
    fn transforms_map_to_epoch() {
        let a = V1_1;
        assert_eq!(a.transform_name(&Transform::Day).unwrap(), "epoch_day");
        assert_eq!(a.transform_name(&Transform::Bucket(16)).unwrap(), "bucket(16)");
        assert!(a.transform_name(&Transform::Truncate(4)).is_none());
        assert!(V1_0.transform_name(&Transform::Day).is_none());
    }

    #[test]
    fn type_names() {
        let a = V1_1;
        assert_eq!(
            a.type_name(&DataType::Decimal {
                precision: 10,
                scale: 2
            })
            .unwrap(),
            "decimal(10,2)"
        );
        assert_eq!(
            a.type_name(&DataType::TimestampTz { unit: TimeUnit::Micros }).unwrap(),
            "timestamptz"
        );
        assert!(
            V1_0.type_name(&DataType::TimestampTz { unit: TimeUnit::Nanos })
                .is_err()
        );
    }
}
