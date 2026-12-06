//! Plan types: what the planner hands to the catalog writer.
//!
//! A plan is logical. It names tables, columns (column ids are already
//! decided: they are field ids), partition specs, name maps and files, but
//! not catalog-global ids (`table_id`, `data_file_id`, `snapshot_id`, ...)
//! nor `row_id_start`. The writer allocates those inside the commit
//! transaction from the latest `ducklake_snapshot` row, so a retry after a
//! conflict just re-allocates (the extension's own optimistic scheme).
//!
//! A plan is serialisable so `plan` can stop for review and `apply` can
//! resume after a crash. It never contains credentials.

use crate::Result;
use crate::caps::CatalogCaps;
use crate::footer::{ColumnStats, FooterInfo};
use crate::ids::{ObjectUrl, TimestampMicros};
use crate::schema::DataType;
use crate::spec::SpecVersion;
use crate::table::{
    Blocker, DataFile, DroppedCommit, NameMap, PositionSource, RewriteReason, SourceFormat, SourceRef, SpecId,
    TableLocator, Transform,
};
use crate::value::Value;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Index of a table within `MigrationPlan::tables`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableKey(pub u32);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MigrationPlan {
    pub plan_id: uuid::Uuid,
    pub created_at: TimestampMicros,
    pub tool_version: String,
    pub spec: SpecVersion,
    pub caps: CatalogCaps,
    /// DuckLake DATA_PATH; re-emitted delete files go under
    /// `<data_path>/__dlm_deletes/<table_uuid>/`.
    pub data_path: ObjectUrl,
    pub tables: Vec<TablePlan>,
    /// In commit order. Each becomes exactly one DuckLake snapshot.
    pub snapshots: Vec<PlannedSnapshot>,
    pub report: PlanReport,
    /// Catalog-scoped DuckLake options the writer sets on apply (e.g.
    /// `expire_older_than`, which DuckLake only accepts globally:
    /// ducklake_util.cpp ValidateConfigOptionScope). Each value is a
    /// minimum: the writer must not shorten a longer existing setting.
    #[serde(default)]
    pub catalog_options: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TablePlan {
    pub key: TableKey,
    pub source: TableLocator,
    pub source_format: SourceFormat,
    pub source_uuid: Option<String>,
    /// DuckLake schema and table name.
    pub target_schema: String,
    pub target_table: String,
    /// DuckLake table_uuid; deterministic from the source uuid when present.
    pub table_uuid: uuid::Uuid,
    /// `ducklake_table.path`: the source table root with a trailing slash.
    pub path: ObjectUrl,
    /// Live columns at the end of the plan, top level, children nested.
    pub columns: Vec<PlannedColumn>,
    /// Field ids from historical schemas that are no longer live. Written as
    /// column rows that begin and end at the table's first snapshot, so
    /// DuckLake's GetNextColumnId stays above every id present in old files.
    /// (With history, an id live in the first change's `columns` gets its own
    /// row there instead, ended when a later change drops it.)
    pub reserved_columns: Vec<PlannedColumn>,
    pub partition_specs: Vec<PlannedPartitionSpec>,
    /// Shared name maps, referenced by index from `PlannedFile::name_map`.
    pub name_maps: Vec<NameMap>,
    pub route: Route,
    /// DuckLake table options set on apply (auto_compact=false, ...).
    pub options: BTreeMap<String, String>,
    pub refs: Vec<SourceRef>,
    /// Source id of the newest commit included.
    pub source_watermark: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// = source field id.
    pub column_id: i64,
    pub name: String,
    pub ty: DataType,
    pub nullable: bool,
    pub initial_default: Option<Value>,
    pub default_value: Option<Value>,
    /// Children for struct/list/map, in order (list: `element`; map: `key`, `value`).
    pub children: Vec<PlannedColumn>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedPartitionSpec {
    /// Index within `TablePlan::partition_specs`.
    pub index: u32,
    /// The source spec it was derived from (truncate/void fields dropped).
    pub source_spec: SpecId,
    pub fields: Vec<PlannedPartitionField>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedPartitionField {
    /// `partition_key_index` in DuckLake.
    pub key_index: u32,
    pub column_id: i64,
    pub transform: Transform,
    /// Position of this field in the source partition tuple, so the writer
    /// can pick the value out of `DataFile::partition`.
    pub source_position: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "reason")]
pub enum Route {
    MetadataOnly,
    Rewrite(RewriteReason),
    Refuse(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedSnapshot {
    pub ordinal: u64,
    pub committed_at: TimestampMicros,
    pub author: String,
    pub commit_message: Option<String>,
    /// `{format, table, source_id, ref, run_id}`; enough to rebuild the
    /// source-id map if the ledger is lost.
    pub extra_info: serde_json::Value,
    pub changes: Vec<TableChange>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableChange {
    pub table: TableKey,
    /// First snapshot of this table: create schema (if new), table, columns,
    /// partition specs and name maps.
    pub create_table: bool,
    pub source_id: String,
    pub files_added: Vec<PlannedFile>,
    /// Data files ended by this change.
    pub files_ended: Vec<ObjectUrl>,
    /// New cumulative delete sets, one per data file. Any earlier delete
    /// file on the same data file is ended.
    pub deletes: Vec<PlannedDelete>,
    /// Data files whose deletes are cleared without replacement.
    pub deletes_cleared: Vec<ObjectUrl>,
    /// The table's live column tree after this change, when it differs from
    /// the previous change's (history plans: columns added, dropped, renamed
    /// or retyped between source commits). On a `create_table` change it is
    /// the table's first schema; `None` there means `TablePlan::columns`.
    /// The writer ends the column rows that are gone or changed and begins
    /// the new ones at this snapshot (`altered_table:`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<PlannedColumn>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedFile {
    pub file: DataFile,
    pub footer: Option<FooterInfo>,
    /// Index into `TablePlan::partition_specs`, `None` when unpartitioned.
    pub partition_spec: Option<u32>,
    /// Index into `TablePlan::name_maps`; `None` means bind by field id.
    pub name_map: Option<u32>,
    /// Per-column stats keyed by column_id, from the footer (capped by
    /// `max_stats_columns_per_file`; columns past it get none).
    pub column_stats: BTreeMap<i64, ColumnStats>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedDelete {
    /// The data file (already registered or added in this change).
    pub target: ObjectUrl,
    /// Union of these is the full cumulative delete set for the target.
    pub sources: Vec<PositionSource>,
    /// Expected size of the union, when the source states it (DV
    /// cardinality); a mismatch stops the commit.
    pub expected_cardinality: Option<u64>,
    /// Record count of the target, for the `position < record_count` check.
    pub target_record_count: u64,
}

/// A DuckLake delete file written by the migrator, ready to register.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WrittenDeleteFile {
    pub target: ObjectUrl,
    pub path: ObjectUrl,
    /// `parquet` (v1 default) or `puffin`.
    pub format: String,
    pub delete_count: u64,
    pub file_size: u64,
    pub footer_size: Option<u64>,
}

/// Materialises a planned delete into a DuckLake-layout delete file.
/// Implemented by `dlm-deletes`; the writer calls it inside apply so the
/// catalog writer never depends on source formats.
#[async_trait]
pub trait DeleteWriter: Send + Sync {
    /// `resolved_target_path` is the path the DuckLake reader will resolve
    /// for the data file (written into the delete file's `file_path` column).
    async fn write(
        &self,
        table: &TablePlan,
        delete: &PlannedDelete,
        resolved_target_path: &str,
        out_dir: &ObjectUrl,
    ) -> Result<WrittenDeleteFile>;
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct PlanReport {
    pub blockers: Vec<(TableKey, Blocker)>,
    pub dropped_history: Vec<(TableKey, DroppedCommit)>,
    pub warnings: Vec<String>,
    /// Files seen but not registered (Hive `_SUCCESS`, temp dirs, ...).
    pub excluded_files: Vec<ObjectUrl>,
    /// Non-main refs (branches, tags) not migrated as DuckLake objects, with
    /// the reason. They stay in `TablePlan::refs` for the ledger.
    #[serde(default)]
    pub dropped_refs: Vec<(TableKey, SourceRef, String)>,
}

/// What the target catalog can express. Provided by the writer's spec
/// adapter so the planner can reduce partition specs and pick delete
/// formats without depending on `dlm-ducklake`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetFeatures {
    pub spec: SpecVersion,
    /// Transforms DuckLake can store in `ducklake_partition_column`.
    pub partition_transforms: Vec<Transform>,
    pub puffin_deletes: bool,
    pub exactness_stats: bool,
}

impl MigrationPlan {
    pub fn table(&self, key: TableKey) -> &TablePlan {
        &self.tables[key.0 as usize]
    }
    pub fn file_count(&self) -> usize {
        self.snapshots
            .iter()
            .flat_map(|s| &s.changes)
            .map(|c| c.files_added.len())
            .sum()
    }
}

/// What the target catalog holds now, read by the writer before planning so
/// the planner can enforce `CatalogCaps` on the catalog after the migration.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CatalogUsage {
    pub spec: Option<SpecVersion>,
    pub snapshots: u64,
    pub data_file_rows: u64,
    pub table_column_stats_rows: u64,
    /// Live files per existing table, keyed by `schema.table`.
    pub live_files_per_table: BTreeMap<String, u64>,
    /// True when the six M0 secondary indexes exist.
    pub has_catalog_indexes: bool,
    /// Existing `schema.table` names, so the planner can refuse collisions.
    pub existing_tables: Vec<String>,
}
