//! Applying a [`MigrationPlan`]: one DuckLake snapshot per
//! [`PlannedSnapshot`], each in one database transaction.
//!
//! Per snapshot the writer
//!
//! 1. writes the snapshot's new delete files through the [`DeleteWriter`]
//!    (outside the transaction: the files don't depend on catalog ids, so a
//!    retry reuses them);
//! 2. opens a transaction, takes the commit lock, reads the latest
//!    `ducklake_snapshot` row and allocates ids from its `next_catalog_id`
//!    (schemas, tables, partitions) and `next_file_id` (name maps, data
//!    files, delete files) in plan order, as `ducklake_transaction.cpp` /
//!    `ducklake_transaction_state.cpp` do (note: the extension takes
//!    `mapping_id` from `next_file_id`, `GetNewNameMaps`);
//! 3. inserts the snapshot row first, so a concurrent writer that took the
//!    same snapshot id makes the primary key fail early; the writer then
//!    rolls back, re-reads and re-allocates (bounded retries), the
//!    extension's own optimistic scheme;
//! 4. writes every other row and commits.
//!
//! Snapshots already committed for this plan (matched by `plan_id` and
//! `ordinal` in `commit_extra_info`) are skipped, so apply resumes after a
//! crash at the first snapshot without a row.

use crate::backend::{CatalogBackend, ColumnInfo, InsertOutcome, SqlRow, SqlValue, quote_literal};
use crate::connection::CatalogConnection;
use crate::encode::{
    compare, has_bounds, normalize, parse_timestamp, parse_value, render_value, requires_value_comparison,
    snapshot_time_text,
};
use crate::options::{apply_catalog_options, is_global_only, normalize_catalog_option, parse_interval};
use crate::prepare::has_catalog_indexes;
use crate::spec::{CatalogTable, Row};
use dlm_model::footer::ColumnStats;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{
    DeleteWriter, MigrationPlan, PlannedColumn, PlannedDelete, PlannedFile, PlannedPartitionSpec, PlannedSnapshot,
    Route, TableChange, TableKey, TablePlan, WrittenDeleteFile,
};
use dlm_model::schema::{DataType, FieldId};
use dlm_model::table::{NameMap, NameMapEntry, Transform};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Author written into `ducklake_snapshot_changes`.
pub const AUTHOR: &str = "ducklake-migrate";

/// Which time a migrated snapshot gets in `ducklake_snapshot.snapshot_time`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotTimePolicy {
    /// The source commit time, raised to just after the latest catalog
    /// snapshot time when not later, so snapshot times strictly increase.
    /// On a fresh catalog the empty bootstrap snapshot 0 is moved back
    /// before the first migrated commit instead.
    #[default]
    Source,
    /// The wall clock at commit, as the extension does.
    Now,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ApplyOptions {
    /// Attempts per snapshot after a snapshot-id conflict.
    pub max_retries: u32,
    /// Row count from which data-file and file-stats rows take the bulk path
    /// (binary COPY on Postgres).
    pub bulk_threshold: usize,
    /// Apply even if the M0 catalog indexes are missing although the plan's
    /// caps require them.
    pub allow_missing_indexes: bool,
    pub snapshot_time: SnapshotTimePolicy,
}

impl Default for ApplyOptions {
    fn default() -> Self {
        ApplyOptions {
            max_retries: 8,
            bulk_threshold: 1_000,
            allow_missing_indexes: false,
            snapshot_time: SnapshotTimePolicy::Source,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CommittedSnapshot {
    pub ordinal: u64,
    pub snapshot_id: i64,
    pub files_added: u64,
    pub delete_files_written: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ApplyReport {
    pub committed: Vec<CommittedSnapshot>,
    /// Ordinals skipped because a snapshot for them already exists.
    pub skipped: Vec<u64>,
    /// Snapshot-id conflicts retried.
    pub retries: u32,
    /// `schema.table` -> DuckLake table_id, for every table touched.
    pub table_ids: BTreeMap<String, i64>,
    /// Global options set from the plan's `catalog_options` (and any
    /// global-only key found among table options).
    #[serde(default)]
    pub catalog_options: Vec<crate::options::OptionOutcome>,
    pub warnings: Vec<String>,
}

/// The path DuckLake stores and resolves for an object: a local path for
/// `file://` URLs (DuckDB reads plain paths), the URL otherwise.
pub fn catalog_path(url: &ObjectUrl) -> String {
    match url.to_file_path() {
        Some(p) => p.to_string_lossy().into_owned(),
        None => url.as_str().to_string(),
    }
}

/// How a file path is stored for a table: relative to the table path when
/// under it, absolute otherwise (design: "Files, paths and name maps").
fn stored_path(url: &ObjectUrl, table_root: &ObjectUrl) -> (String, bool) {
    match url.relative_to(table_root) {
        Some(rel) => (rel.to_string(), true),
        None => (catalog_path(url), false),
    }
}

/// Apply `plan` to the catalog. See the module docs for the protocol.
pub async fn apply(
    plan: &MigrationPlan,
    conn: &mut CatalogConnection,
    delete_writer: &dyn DeleteWriter,
    opts: &ApplyOptions,
) -> Result<ApplyReport> {
    let mut report = ApplyReport::default();
    if plan.spec != conn.spec() {
        return Err(DlmError::Config(format!(
            "plan targets DuckLake spec {} but the catalog is at {}",
            plan.spec,
            conn.version_string()
        )));
    }
    if plan.caps.require_catalog_indexes && !opts.allow_missing_indexes && !has_catalog_indexes(conn).await? {
        return Err(DlmError::CapExceeded(
            "the catalog lacks the milestone-0 secondary indexes; run prepare first or override".into(),
        ));
    }
    validate_plan(plan)?;
    let plan_data_path = ObjectUrl::parse(plan.data_path.as_str())?;
    if !conn.data_path().is_empty() && catalog_path(&plan_data_path.as_dir()) != conn.data_path() {
        report.warnings.push(format!(
            "plan data_path {} differs from the catalog's DATA_PATH {}",
            plan.data_path,
            conn.data_path()
        ));
    }
    for t in &plan.tables {
        if !matches!(t.route, Route::MetadataOnly) {
            report.warnings.push(format!(
                "table {}.{} is routed {:?}; its changes are not registered by the catalog writer",
                t.target_schema, t.target_table, t.route
            ));
        }
    }
    // Global options first, in their own transaction: they are not
    // snapshot-versioned (ducklake_metadata has no snapshot columns).
    let catalog_options = merged_catalog_options(plan)?;
    report.catalog_options = apply_catalog_options(conn.backend.as_mut(), &catalog_options).await?;
    let first_ordinal = first_ordinal_per_table(plan);
    let columns_before = columns_before_changes(plan);
    let committed = committed_ordinals(conn.backend.as_mut(), plan.plan_id).await?;

    for snap in &plan.snapshots {
        if committed.contains(&snap.ordinal) {
            report.skipped.push(snap.ordinal);
            continue;
        }
        // 1. Delete files, outside the transaction.
        let written = write_delete_files(plan, snap, delete_writer, &plan_data_path).await?;
        // 2-4. The transaction, retried on snapshot-id conflicts.
        let mut attempt = 0;
        loop {
            let ctx = SnapshotCtx {
                written: &written,
                first_ordinal: &first_ordinal,
                columns_before: &columns_before,
            };
            match commit_snapshot(conn, plan, snap, &ctx, opts, &mut report).await? {
                Attempt::Committed(c) => {
                    report.committed.push(c);
                    break;
                }
                Attempt::AlreadyCommitted => {
                    report.skipped.push(snap.ordinal);
                    break;
                }
                Attempt::Conflict => {
                    attempt += 1;
                    report.retries += 1;
                    if attempt > opts.max_retries {
                        return Err(DlmError::Catalog(format!(
                            "snapshot for plan ordinal {} kept conflicting with other writers after {} retries",
                            snap.ordinal, opts.max_retries
                        )));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10 * (1 << attempt.min(6)))).await;
                }
            }
        }
    }
    Ok(report)
}

/// The plan's catalog options plus global-only keys (`expire_older_than`,
/// `delete_older_than`) a table plan carries: DuckLake refuses those per
/// table, so they are lifted to the catalog. Per key the longest window wins.
fn merged_catalog_options(plan: &MigrationPlan) -> Result<BTreeMap<String, String>> {
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    let table_globals = plan
        .tables
        .iter()
        .flat_map(|t| t.options.iter())
        .filter(|(k, _)| is_global_only(k));
    for (key, value) in plan.catalog_options.iter().chain(table_globals) {
        let (key, value) = normalize_catalog_option(key, value)?;
        let len = |v: &str| parse_interval(v).map(|i| i.total_micros()).unwrap_or(i128::MIN);
        match out.get(&key) {
            Some(prev) if len(prev) >= len(&value) => {}
            _ => {
                out.insert(key, value);
            }
        }
    }
    Ok(out)
}

/// Per (ordinal, change index): the table's live column tree before that
/// change, following `TableChange::columns` through the plan (a create
/// change without columns starts from `TablePlan::columns`).
type ColumnsBefore<'a> = HashMap<(u64, usize), &'a [PlannedColumn]>;

fn columns_before_changes(plan: &MigrationPlan) -> ColumnsBefore<'_> {
    let mut live: HashMap<TableKey, &[PlannedColumn]> = HashMap::new();
    let mut out = HashMap::new();
    for s in &plan.snapshots {
        for (ci, c) in s.changes.iter().enumerate() {
            let tp = plan.table(c.table);
            let before = *live.entry(c.table).or_insert(tp.columns.as_slice());
            out.insert((s.ordinal, ci), before);
            if let Some(cols) = &c.columns {
                live.insert(c.table, cols.as_slice());
            }
        }
    }
    out
}

/// What `commit_snapshot` needs besides the plan and the snapshot.
struct SnapshotCtx<'a> {
    written: &'a WrittenDeletes,
    first_ordinal: &'a HashMap<TableKey, u64>,
    columns_before: &'a ColumnsBefore<'a>,
}

fn first_ordinal_per_table(plan: &MigrationPlan) -> HashMap<TableKey, u64> {
    let mut out = HashMap::new();
    for s in &plan.snapshots {
        for c in &s.changes {
            out.entry(c.table).or_insert(s.ordinal);
        }
    }
    out
}

/// Checks the writer relies on: table keys resolve, spec and name-map
/// indexes resolve, and nested column ids load in the extension's order.
fn validate_plan(plan: &MigrationPlan) -> Result<()> {
    for (i, t) in plan.tables.iter().enumerate() {
        if t.key.0 as usize != i {
            return Err(DlmError::Invariant(format!("table key {} at position {i}", t.key.0)));
        }
        let mut ids = HashSet::new();
        for c in all_columns(&t.columns).chain(all_columns(&t.reserved_columns)) {
            if !ids.insert(c.column_id) {
                return Err(DlmError::Invariant(format!(
                    "column id {} appears twice in {}.{}",
                    c.column_id, t.target_schema, t.target_table
                )));
            }
        }
        for top in t.columns.iter().chain(&t.reserved_columns) {
            check_nested_order(top, None, t)?;
        }
    }
    let mut seen = HashSet::new();
    for s in &plan.snapshots {
        if !seen.insert(s.ordinal) {
            return Err(DlmError::Invariant(format!(
                "snapshot ordinal {} appears twice",
                s.ordinal
            )));
        }
        for c in &s.changes {
            let t = plan
                .tables
                .get(c.table.0 as usize)
                .ok_or_else(|| DlmError::Invariant(format!("change references unknown table key {}", c.table.0)))?;
            if let Some(cols) = &c.columns {
                let mut ids = HashSet::new();
                for col in all_columns(cols) {
                    if !ids.insert(col.column_id) {
                        return Err(DlmError::Invariant(format!(
                            "column id {} appears twice in a column change of {}.{}",
                            col.column_id, t.target_schema, t.target_table
                        )));
                    }
                }
                for top in cols {
                    check_nested_order(top, None, t)?;
                }
            }
            for f in &c.files_added {
                if let Some(i) = f.partition_spec
                    && !t.partition_specs.iter().any(|s| s.index == i)
                {
                    return Err(DlmError::Invariant(format!(
                        "file {} references partition spec {i}",
                        f.file.key
                    )));
                }
                if let Some(i) = f.name_map
                    && (i as usize) >= t.name_maps.len()
                {
                    return Err(DlmError::Invariant(format!(
                        "file {} references name map {i}",
                        f.file.key
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The extension loads columns `ORDER BY parent_column, column_order` and
/// attaches each to an already-loaded parent (`BuildCatalogForSnapshot`), so
/// a nested column with children must have a larger id than its own parent.
fn check_nested_order(c: &PlannedColumn, parent: Option<i64>, t: &TablePlan) -> Result<()> {
    if let Some(p) = parent
        && !c.children.is_empty()
        && c.column_id <= p
    {
        return Err(DlmError::Unsupported(format!(
            "{}.{}: nested column {} (id {}) has a smaller id than its parent (id {p}); \
             the DuckLake loader can't attach its children",
            t.target_schema, t.target_table, c.name, c.column_id
        )));
    }
    for ch in &c.children {
        check_nested_order(ch, Some(c.column_id), t)?;
    }
    Ok(())
}

fn all_columns(cols: &[PlannedColumn]) -> impl Iterator<Item = &PlannedColumn> {
    fn walk<'a>(c: &'a PlannedColumn, out: &mut Vec<&'a PlannedColumn>) {
        out.push(c);
        for ch in &c.children {
            walk(ch, out);
        }
    }
    let mut out = Vec::new();
    for c in cols {
        walk(c, &mut out);
    }
    out.into_iter()
}

async fn committed_ordinals(backend: &mut dyn CatalogBackend, plan_id: uuid::Uuid) -> Result<BTreeSet<u64>> {
    let rows = backend
        .query(
            "SELECT commit_extra_info FROM {T:ducklake_snapshot_changes} WHERE commit_extra_info LIKE $1",
            &[SqlValue::Text(format!("%{plan_id}%"))],
        )
        .await?;
    let mut out = BTreeSet::new();
    for r in rows {
        let Some(text) = r[0].as_str() else { continue };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(text) else {
            continue;
        };
        if v.get("plan_id").and_then(|p| p.as_str()) == Some(plan_id.to_string().as_str())
            && let Some(o) = v.get("ordinal").and_then(|o| o.as_u64())
        {
            out.insert(o);
        }
    }
    Ok(out)
}

/// Delete files written for one snapshot: (change index, delete index).
type WrittenDeletes = HashMap<(usize, usize), WrittenDeleteFile>;

async fn write_delete_files(
    plan: &MigrationPlan,
    snap: &PlannedSnapshot,
    writer: &dyn DeleteWriter,
    data_path: &ObjectUrl,
) -> Result<WrittenDeletes> {
    let mut out = HashMap::new();
    for (ci, change) in snap.changes.iter().enumerate() {
        let table = plan.table(change.table);
        if !matches!(table.route, Route::MetadataOnly) || change.deletes.is_empty() {
            continue;
        }
        let out_dir = data_path
            .as_dir()
            .join(&format!("__dlm_deletes/{}/", table.table_uuid))?;
        for (di, delete) in change.deletes.iter().enumerate() {
            let resolved = catalog_path(&delete.target);
            let written = writer.write(table, delete, &resolved, &out_dir).await?;
            if written.target != delete.target {
                return Err(DlmError::Invariant(format!(
                    "delete writer returned a file for {} instead of {}",
                    written.target, delete.target
                )));
            }
            out.insert((ci, di), written);
        }
    }
    Ok(out)
}

enum Attempt {
    Committed(CommittedSnapshot),
    AlreadyCommitted,
    Conflict,
}

/// Row operations of one snapshot, executed after the snapshot row.
#[derive(Default)]
struct Batch {
    /// UPDATE/DELETE statements on rows committed before this snapshot.
    statements: Vec<(String, Vec<SqlValue>)>,
    inserts: Vec<(CatalogTable, Row)>,
}

impl Batch {
    fn insert(&mut self, table: CatalogTable, row: Row) {
        self.inserts.push((table, row));
    }
    fn exec(&mut self, sql: impl Into<String>, params: Vec<SqlValue>) {
        self.statements.push((sql.into(), params));
    }
}

/// Id counters read from the latest snapshot.
struct Alloc {
    next_catalog_id: i64,
    next_file_id: i64,
}

impl Alloc {
    fn catalog(&mut self) -> i64 {
        let id = self.next_catalog_id;
        self.next_catalog_id += 1;
        id
    }
    fn file(&mut self) -> i64 {
        let id = self.next_file_id;
        self.next_file_id += 1;
        id
    }
}

/// Running min/max/null state of one column, merged as typed values like
/// `DuckLakeColumnStats::MergeStats`.
#[derive(Debug, Clone, PartialEq)]
enum Bound {
    /// No non-null value seen yet.
    NotSet,
    Known {
        value: Value,
        exact: bool,
    },
    /// Some file had values but no bound: unknown for good.
    Unknown,
}

#[derive(Debug, Clone)]
struct ColAgg {
    ty: DataType,
    contains_null: Option<bool>,
    contains_nan: Option<bool>,
    min: Bound,
    max: Bound,
    /// A row exists in ducklake_table_column_stats.
    persisted: bool,
    dirty: bool,
}

impl ColAgg {
    fn new(ty: DataType) -> Self {
        ColAgg {
            ty,
            contains_null: Some(false),
            contains_nan: Some(false),
            min: Bound::NotSet,
            max: Bound::NotSet,
            persisted: false,
            dirty: true,
        }
    }

    fn unknown(ty: DataType) -> Self {
        ColAgg {
            contains_null: None,
            contains_nan: None,
            min: Bound::Unknown,
            max: Bound::Unknown,
            ..ColAgg::new(ty)
        }
    }

    fn merge_file(&mut self, s: &ColumnStats) {
        self.dirty = true;
        self.contains_null = match (self.contains_null, s.null_count) {
            (Some(c), Some(n)) => Some(c || n > 0),
            _ => None,
        };
        self.contains_nan = match (self.contains_nan, s.nan_count) {
            (Some(c), Some(n)) => Some(c || n > 0),
            _ => None,
        };
        let all_null = matches!((s.value_count, s.null_count), (Some(v), Some(n)) if v == n);
        if all_null {
            return;
        }
        let vc = requires_value_comparison(&self.ty);
        let exact = |flag: Option<bool>| vc || flag.unwrap_or(false);
        let min = s.min.as_ref().and_then(|v| file_bound(v, &self.ty));
        let max = s.max.as_ref().and_then(|v| file_bound(v, &self.ty));
        merge_bound(&mut self.min, min.map(|v| (v, exact(s.min_is_exact))), Ordering::Less);
        merge_bound(
            &mut self.max,
            max.map(|v| (v, exact(s.max_is_exact))),
            Ordering::Greater,
        );
    }

    fn row(&self, table_id: i64, column_id: i64) -> Row {
        let (min, min_exact) = bound_text(&self.min, &self.ty);
        let (max, max_exact) = bound_text(&self.max, &self.ty);
        vec![
            ("table_id", SqlValue::Int(table_id)),
            ("column_id", SqlValue::Int(column_id)),
            ("contains_null", SqlValue::opt_bool(self.contains_null)),
            ("contains_nan", SqlValue::opt_bool(self.contains_nan)),
            ("min_value", SqlValue::opt_text(min)),
            ("max_value", SqlValue::opt_text(max)),
            ("min_is_exact", SqlValue::opt_bool(min_exact)),
            ("max_is_exact", SqlValue::opt_bool(max_exact)),
        ]
    }
}

/// A file bound usable for this column, or `None` (unknown).
fn file_bound(v: &Value, ty: &DataType) -> Option<Value> {
    if !has_bounds(ty) {
        return None;
    }
    // Only bounds DuckLake can store as text are usable.
    render_value(v, ty)?;
    normalize(v, ty)
}

fn merge_bound(cur: &mut Bound, new: Option<(Value, bool)>, better: Ordering) {
    match (std::mem::replace(cur, Bound::Unknown), new) {
        (Bound::Unknown, _) | (_, None) => {}
        (Bound::NotSet, Some((value, exact))) => *cur = Bound::Known { value, exact },
        (Bound::Known { value, exact }, Some((nv, nexact))) => match compare(&nv, &value) {
            Some(Ordering::Equal) => {
                *cur = Bound::Known {
                    value,
                    exact: exact && nexact,
                }
            }
            Some(o) if o == better => {
                *cur = Bound::Known {
                    value: nv,
                    exact: nexact,
                }
            }
            Some(_) => *cur = Bound::Known { value, exact },
            None => {}
        },
    }
}

fn bound_text(b: &Bound, ty: &DataType) -> (Option<String>, Option<bool>) {
    match b {
        Bound::Known { value, exact } => match render_value(value, ty) {
            Some(s) => (Some(s), Some(*exact)),
            None => (None, None),
        },
        _ => (None, None),
    }
}

/// A data file known to the writer during one attempt.
#[derive(Debug, Clone)]
struct KnownFile {
    data_file_id: i64,
    record_count: i64,
    file_size: i64,
    /// Data file added in this snapshot (not yet in the catalog).
    new: bool,
}

/// Per-table state during one attempt.
struct TableState {
    table_id: i64,
    root: ObjectUrl,
    created: bool,
    record_count: i64,
    next_row_id: i64,
    file_size: i64,
    stats_row_exists: bool,
    col_types: HashMap<i64, DataType>,
    col_stats: BTreeMap<i64, ColAgg>,
    /// name map index -> mapping_id
    mappings: HashMap<u32, i64>,
    /// existing mapping rows of the table, for content matching.
    existing_maps: Vec<(i64, NameMap)>,
    /// partition spec index -> partition_id
    partitions: HashMap<u32, i64>,
    files: HashMap<ObjectUrl, KnownFile>,
    /// data_file_id -> live delete_file_id
    live_deletes: HashMap<i64, i64>,
}

#[allow(clippy::too_many_arguments)]
async fn commit_snapshot(
    conn: &mut CatalogConnection,
    plan: &MigrationPlan,
    snap: &PlannedSnapshot,
    ctx: &SnapshotCtx<'_>,
    opts: &ApplyOptions,
    report: &mut ApplyReport,
) -> Result<Attempt> {
    conn.backend.begin().await?;
    let result = build_and_write(conn, plan, snap, ctx, opts, report).await;
    match result {
        Ok(Attempt::Committed(c)) => {
            conn.backend.commit().await?;
            Ok(Attempt::Committed(c))
        }
        Ok(other) => {
            conn.backend.rollback().await?;
            Ok(other)
        }
        Err(e) => {
            let _ = conn.backend.rollback().await;
            Err(e)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_and_write(
    conn: &mut CatalogConnection,
    plan: &MigrationPlan,
    snap: &PlannedSnapshot,
    ctx: &SnapshotCtx<'_>,
    opts: &ApplyOptions,
    report: &mut ApplyReport,
) -> Result<Attempt> {
    let SnapshotCtx {
        written,
        first_ordinal,
        columns_before,
    } = *ctx;
    conn.backend.lock_for_commit().await?;
    // Another worker may have committed this ordinal while we waited.
    if committed_ordinals(conn.backend.as_mut(), plan.plan_id)
        .await?
        .contains(&snap.ordinal)
    {
        return Ok(Attempt::AlreadyCommitted);
    }
    let latest = conn
        .backend
        .query(
            "SELECT snapshot_id, schema_version, next_catalog_id, next_file_id, CAST(snapshot_time AS VARCHAR) \
             FROM {T:ducklake_snapshot} WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM {T:ducklake_snapshot})",
            &[],
        )
        .await?;
    let latest = latest
        .first()
        .ok_or_else(|| DlmError::Catalog("catalog has no snapshot row".into()))?;
    let prev_snapshot = latest[0].as_i64().unwrap_or(0);
    let prev_schema_version = latest[1].as_i64().unwrap_or(0);
    let mut alloc = Alloc {
        next_catalog_id: latest[2].as_i64().unwrap_or(0),
        next_file_id: latest[3].as_i64().unwrap_or(0),
    };
    let prev_time = latest[4]
        .as_str()
        .and_then(|s| parse_timestamp(s, 1_000_000))
        .map(|t| t.0);
    let snapshot_id = prev_snapshot + 1;
    let wanted = match opts.snapshot_time {
        SnapshotTimePolicy::Now => TimestampMicros::now().0,
        SnapshotTimePolicy::Source => snap.committed_at.0,
    };
    let mut batch = Batch::default();
    // Time travel by timestamp picks `ORDER BY snapshot_time DESC LIMIT 1`
    // among snapshots at or before the time (ducklake_metadata_manager.cpp
    // GetSnapshot), so snapshot times must strictly increase with the id:
    // ties (two source commits in one millisecond) would make the choice
    // arbitrary. A later snapshot is raised to 1 microsecond after the
    // previous one. On a fresh catalog (only the bootstrap snapshot 0, which
    // holds nothing) snapshot 0 is moved back before the first migrated
    // commit instead, so migrated history keeps its source times.
    let snapshot_time = match prev_time {
        Some(prev) if prev_snapshot == 0 && wanted <= prev => {
            batch.exec(
                format!(
                    "UPDATE {{T:ducklake_snapshot}} SET snapshot_time = {} WHERE snapshot_id = 0",
                    quote_literal(&snapshot_time_text(wanted - 1))
                ),
                vec![],
            );
            wanted
        }
        Some(prev) => wanted.max(prev + 1),
        None => wanted,
    };

    let mut states: HashMap<TableKey, TableState> = HashMap::new();
    let mut created_schemas: Vec<String> = Vec::new();
    let mut new_schema_ids: HashMap<String, i64> = HashMap::new();
    let mut changes_created_tables = Vec::new();
    let mut inserted_into = BTreeSet::new();
    let mut deleted_from = BTreeSet::new();
    let mut altered = BTreeSet::new();
    let mut schema_changed = false;
    let mut files_added = 0u64;
    let mut delete_files_written = 0u64;

    for (ci, change) in snap.changes.iter().enumerate() {
        let tp = plan.table(change.table);
        if !matches!(tp.route, Route::MetadataOnly) {
            continue;
        }
        let before: &[PlannedColumn] = columns_before
            .get(&(snap.ordinal, ci))
            .copied()
            .unwrap_or(tp.columns.as_slice());
        if let std::collections::hash_map::Entry::Vacant(slot) = states.entry(change.table) {
            let state = if change.create_table {
                schema_changed = true;
                let schema_id = match new_schema_ids.get(&tp.target_schema) {
                    Some(id) => *id,
                    None => match lookup_schema(conn.backend.as_mut(), &tp.target_schema).await? {
                        Some(id) => id,
                        None => {
                            let id = alloc.catalog();
                            write_schema(&mut batch, id, &tp.target_schema, snapshot_id);
                            new_schema_ids.insert(tp.target_schema.clone(), id);
                            created_schemas.push(tp.target_schema.clone());
                            id
                        }
                    },
                };
                if lookup_table(conn.backend.as_mut(), &tp.target_schema, &tp.target_table)
                    .await?
                    .is_some()
                {
                    return Err(DlmError::Catalog(format!(
                        "table {}.{} already exists in the catalog",
                        tp.target_schema, tp.target_table
                    )));
                }
                let table_id = alloc.catalog();
                let initial = change.columns.as_deref().unwrap_or(&tp.columns);
                let state = create_table(
                    conn,
                    &mut batch,
                    &mut alloc,
                    tp,
                    initial,
                    schema_id,
                    table_id,
                    snapshot_id,
                )?;
                changes_created_tables.push(format!(
                    "{}.{}",
                    quote_ident_dl(&tp.target_schema),
                    quote_ident_dl(&tp.target_table)
                ));
                state
            } else {
                let Some((table_id, _)) =
                    lookup_table(conn.backend.as_mut(), &tp.target_schema, &tp.target_table).await?
                else {
                    return Err(DlmError::Catalog(format!(
                        "table {}.{} is not in the catalog (its creating snapshot is missing)",
                        tp.target_schema, tp.target_table
                    )));
                };
                load_table_state(conn, tp, before, table_id).await?
            };
            if first_ordinal.get(&change.table) == Some(&snap.ordinal) {
                write_table_options(&mut batch, tp, state.table_id, state.created, report);
            }
            report
                .table_ids
                .insert(format!("{}.{}", tp.target_schema, tp.target_table), state.table_id);
            slot.insert(state);
        }
        let state = states.get_mut(&change.table).expect("state inserted above");
        load_targets(conn, state, change).await?;

        // Column changes (history: added, dropped, renamed, retyped).
        if let Some(cols) = change.columns.as_deref().filter(|_| !change.create_table)
            && apply_column_change(conn, &mut batch, state, cols, snapshot_id).await?
        {
            altered.insert(state.table_id);
            schema_changed = true;
        }

        // Name maps, data files.
        for f in &change.files_added {
            if let Some(idx) = f.name_map {
                ensure_mapping(&mut batch, &mut alloc, state, tp, idx);
            }
        }
        for f in &change.files_added {
            add_data_file(&mut batch, &mut alloc, state, tp, f, snapshot_id, report)?;
            files_added += 1;
        }
        if !change.files_added.is_empty() {
            inserted_into.insert(state.table_id);
        }
        // Ended data files.
        for url in &change.files_ended {
            let Some(kf) = state.files.get(url).cloned() else {
                return Err(DlmError::Invariant(format!(
                    "{}.{}: data file to end is not live in the catalog: {url}",
                    tp.target_schema, tp.target_table
                )));
            };
            if kf.new {
                return Err(DlmError::Invariant(format!(
                    "data file {url} is added and ended in one change"
                )));
            }
            batch.exec(
                conn.adapter.end_data_file_sql(),
                vec![SqlValue::Int(snapshot_id), SqlValue::Int(kf.data_file_id)],
            );
            if let Some(del) = state.live_deletes.remove(&kf.data_file_id) {
                batch.exec(
                    conn.adapter.end_delete_file_sql(),
                    vec![SqlValue::Int(snapshot_id), SqlValue::Int(del)],
                );
            }
            state.record_count -= kf.record_count;
            state.file_size -= kf.file_size;
            state.files.remove(url);
            deleted_from.insert(state.table_id);
        }
        // New cumulative delete files; each replaces the previous one.
        for (di, delete) in change.deletes.iter().enumerate() {
            let w = written
                .get(&(ci, di))
                .ok_or_else(|| DlmError::Invariant("delete file was not written".into()))?;
            register_delete(conn, &mut batch, &mut alloc, state, tp, delete, w, snapshot_id)?;
            delete_files_written += 1;
            deleted_from.insert(state.table_id);
        }
        for url in &change.deletes_cleared {
            let kf = state.files.get(url).ok_or_else(|| {
                DlmError::Invariant(format!("data file whose deletes are cleared is not live: {url}"))
            })?;
            if let Some(del) = state.live_deletes.remove(&kf.data_file_id) {
                batch.exec(
                    conn.adapter.end_delete_file_sql(),
                    vec![SqlValue::Int(snapshot_id), SqlValue::Int(del)],
                );
            }
            deleted_from.insert(state.table_id);
        }
    }

    // Table stats and table column stats.
    for state in states.values() {
        let stats_row: Row = vec![
            ("table_id", SqlValue::Int(state.table_id)),
            ("record_count", SqlValue::Int(state.record_count)),
            ("next_row_id", SqlValue::Int(state.next_row_id)),
            ("file_size_bytes", SqlValue::Int(state.file_size)),
        ];
        if state.stats_row_exists {
            batch.exec(
                "UPDATE {T:ducklake_table_stats} SET record_count = $1, next_row_id = $2, file_size_bytes = $3 \
                 WHERE table_id = $4",
                vec![
                    SqlValue::Int(state.record_count),
                    SqlValue::Int(state.next_row_id),
                    SqlValue::Int(state.file_size),
                    SqlValue::Int(state.table_id),
                ],
            );
        } else {
            batch.insert(CatalogTable::TableStats, stats_row);
        }
        for (col, agg) in &state.col_stats {
            if !agg.dirty {
                continue;
            }
            if agg.persisted {
                batch.exec(
                    "DELETE FROM {T:ducklake_table_column_stats} WHERE table_id = $1 AND column_id = $2",
                    vec![SqlValue::Int(state.table_id), SqlValue::Int(*col)],
                );
            }
            batch.insert(CatalogTable::TableColumnStats, agg.row(state.table_id, *col));
        }
    }

    // Snapshot changes in the extension's vocabulary and order
    // (ducklake_transaction_state.cpp WriteSnapshotChanges).
    let mut changes = Vec::new();
    for s in &created_schemas {
        changes.push(format!("created_schema:{}", quote_ident_dl(s)));
    }
    for t in &changes_created_tables {
        changes.push(format!("created_table:{t}"));
    }
    for id in &inserted_into {
        changes.push(format!("inserted_into_table:{id}"));
    }
    for id in &deleted_from {
        changes.push(format!("deleted_from_table:{id}"));
    }
    for id in &altered {
        changes.push(format!("altered_table:{id}"));
    }
    let mut extra = match &snap.extra_info {
        serde_json::Value::Object(m) => m.clone(),
        serde_json::Value::Null => serde_json::Map::new(),
        other => {
            let mut m = serde_json::Map::new();
            m.insert("extra".into(), other.clone());
            m
        }
    };
    extra.insert("plan_id".into(), serde_json::Value::String(plan.plan_id.to_string()));
    extra.insert("ordinal".into(), serde_json::Value::from(snap.ordinal));
    if !snap.author.is_empty() && !extra.contains_key("source_author") {
        extra.insert("source_author".into(), serde_json::Value::String(snap.author.clone()));
    }
    let schema_version = prev_schema_version + i64::from(schema_changed);

    // The snapshot row goes first: a concurrent commit of the same id fails here.
    let snapshot_row: Row = vec![
        ("snapshot_id", SqlValue::Int(snapshot_id)),
        ("snapshot_time", SqlValue::Text(snapshot_time_text(snapshot_time))),
        ("schema_version", SqlValue::Int(schema_version)),
        ("next_catalog_id", SqlValue::Int(alloc.next_catalog_id)),
        ("next_file_id", SqlValue::Int(alloc.next_file_id)),
    ];
    if try_insert_row(conn, CatalogTable::Snapshot, &snapshot_row).await? == InsertOutcome::UniqueViolation {
        return Ok(Attempt::Conflict);
    }
    // The source commit's author is kept in commit_extra_info; the DuckLake
    // author column always names the tool.
    let author = AUTHOR;
    batch.insert(
        CatalogTable::SnapshotChanges,
        vec![
            ("snapshot_id", SqlValue::Int(snapshot_id)),
            (
                "changes_made",
                if changes.is_empty() {
                    SqlValue::Null
                } else {
                    SqlValue::Text(changes.join(","))
                },
            ),
            ("author", SqlValue::Text(author.into())),
            ("commit_message", SqlValue::opt_text(snap.commit_message.clone())),
            (
                "commit_extra_info",
                SqlValue::Text(serde_json::Value::Object(extra).to_string()),
            ),
        ],
    );
    if schema_changed {
        for state in states.values().filter(|s| s.created || altered.contains(&s.table_id)) {
            batch.insert(
                CatalogTable::SchemaVersions,
                vec![
                    ("begin_snapshot", SqlValue::Int(snapshot_id)),
                    ("schema_version", SqlValue::Int(schema_version)),
                    ("table_id", SqlValue::Int(state.table_id)),
                ],
            );
        }
    }
    execute_batch(conn, batch, opts).await?;
    Ok(Attempt::Committed(CommittedSnapshot {
        ordinal: snap.ordinal,
        snapshot_id,
        files_added,
        delete_files_written,
    }))
}

/// DuckDB's `SQLQuotedIdentifier::ToString`: always double-quoted.
fn quote_ident_dl(s: &str) -> String {
    crate::backend::quote_ident(s)
}

async fn lookup_schema(backend: &mut dyn CatalogBackend, name: &str) -> Result<Option<i64>> {
    let rows = backend
        .query(
            "SELECT schema_id FROM {T:ducklake_schema} WHERE schema_name = $1 AND end_snapshot IS NULL",
            &[SqlValue::Text(name.into())],
        )
        .await?;
    Ok(rows.first().and_then(|r| r[0].as_i64()))
}

async fn lookup_table(backend: &mut dyn CatalogBackend, schema: &str, table: &str) -> Result<Option<(i64, String)>> {
    let rows = backend
        .query(
            "SELECT t.table_id, t.path FROM {T:ducklake_table} t \
             JOIN {T:ducklake_schema} s ON s.schema_id = t.schema_id \
             WHERE s.schema_name = $1 AND t.table_name = $2 AND t.end_snapshot IS NULL AND s.end_snapshot IS NULL",
            &[SqlValue::Text(schema.into()), SqlValue::Text(table.into())],
        )
        .await?;
    Ok(rows
        .first()
        .map(|r| (r[0].as_i64().unwrap_or(0), r[1].as_string().unwrap_or_default())))
}

fn write_schema(batch: &mut Batch, id: i64, name: &str, snapshot_id: i64) {
    // WriteNewSchemas: path '<name>/' relative to DATA_PATH.
    batch.insert(
        CatalogTable::Schema,
        vec![
            ("schema_id", SqlValue::Int(id)),
            ("schema_uuid", SqlValue::Text(uuid::Uuid::new_v4().to_string())),
            ("begin_snapshot", SqlValue::Int(snapshot_id)),
            ("end_snapshot", SqlValue::Null),
            ("schema_name", SqlValue::Text(name.into())),
            ("path", SqlValue::Text(format!("{name}/"))),
            ("path_is_relative", SqlValue::Bool(true)),
            ("parent_schema_id", SqlValue::Null),
        ],
    );
}

#[allow(clippy::too_many_arguments)]
fn create_table(
    conn: &CatalogConnection,
    batch: &mut Batch,
    alloc: &mut Alloc,
    tp: &TablePlan,
    initial: &[PlannedColumn],
    schema_id: i64,
    table_id: i64,
    snapshot_id: i64,
) -> Result<TableState> {
    let root = tp.path.as_dir();
    batch.insert(
        CatalogTable::Table,
        vec![
            ("table_id", SqlValue::Int(table_id)),
            ("table_uuid", SqlValue::Text(tp.table_uuid.to_string())),
            ("begin_snapshot", SqlValue::Int(snapshot_id)),
            ("end_snapshot", SqlValue::Null),
            ("schema_id", SqlValue::Int(schema_id)),
            ("table_name", SqlValue::Text(tp.target_table.clone())),
            // Trailing slash: DuckLake concatenates table path and file path
            // (delta2ducklake IMPLEMENTATION.md bug 2).
            ("path", SqlValue::Text(catalog_path(&root))),
            ("path_is_relative", SqlValue::Bool(false)),
        ],
    );
    // Columns: column_id = planned (source field) id. column_order is the
    // position in a depth-first walk, which keeps source order; it stays
    // below every id the extension hands out later (max id + 1), because
    // ids are distinct and positive.
    let mut order = 0i64;
    for c in initial {
        write_column(conn, batch, c, table_id, None, snapshot_id, None, &mut order)?;
    }
    // Reserved ids begin and end at this snapshot, so GetNextColumnId stays
    // above every field id in old files. With history, a reserved id that is
    // live in the first schema is a column dropped later: its own row ends
    // when it is dropped.
    let initial_ids: HashSet<i64> = all_columns(initial).map(|c| c.column_id).collect();
    for c in tp
        .reserved_columns
        .iter()
        .filter(|c| !initial_ids.contains(&c.column_id))
    {
        write_column(
            conn,
            batch,
            c,
            table_id,
            None,
            snapshot_id,
            Some(snapshot_id),
            &mut order,
        )?;
    }
    // Partition specs. The last spec is current; earlier ones begin and end
    // here (WriteNewPartitionKeys does the same for specs replaced within
    // one commit) so their files keep a valid partition_id.
    let mut partitions = HashMap::new();
    let mut specs: Vec<&PlannedPartitionSpec> = tp.partition_specs.iter().filter(|s| !s.fields.is_empty()).collect();
    specs.sort_by_key(|s| s.index);
    let n = specs.len();
    for (i, spec) in specs.into_iter().enumerate() {
        let partition_id = alloc.catalog();
        partitions.insert(spec.index, partition_id);
        batch.insert(
            CatalogTable::PartitionInfo,
            vec![
                ("partition_id", SqlValue::Int(partition_id)),
                ("table_id", SqlValue::Int(table_id)),
                ("begin_snapshot", SqlValue::Int(snapshot_id)),
                (
                    "end_snapshot",
                    if i + 1 == n {
                        SqlValue::Null
                    } else {
                        SqlValue::Int(snapshot_id)
                    },
                ),
            ],
        );
        for f in &spec.fields {
            let transform = conn.adapter.transform_name(&f.transform).ok_or_else(|| {
                DlmError::Unsupported(format!(
                    "{}.{}: DuckLake spec {} can't store partition transform {:?}",
                    tp.target_schema,
                    tp.target_table,
                    conn.spec(),
                    f.transform
                ))
            })?;
            batch.insert(
                CatalogTable::PartitionColumn,
                vec![
                    ("partition_id", SqlValue::Int(partition_id)),
                    ("table_id", SqlValue::Int(table_id)),
                    ("partition_key_index", SqlValue::Int(f.key_index as i64)),
                    ("column_id", SqlValue::Int(f.column_id)),
                    ("transform", SqlValue::Text(transform)),
                ],
            );
        }
    }
    Ok(TableState {
        table_id,
        root,
        created: true,
        record_count: 0,
        next_row_id: 0,
        file_size: 0,
        stats_row_exists: false,
        col_types: column_types(tp, initial),
        col_stats: BTreeMap::new(),
        mappings: HashMap::new(),
        existing_maps: Vec::new(),
        partitions,
        files: HashMap::new(),
        live_deletes: HashMap::new(),
    })
}

/// Column id -> type for stats: every column the plan knows, with the
/// types of `live` (the table's columns at this point of its history) winning.
fn column_types(tp: &TablePlan, live: &[PlannedColumn]) -> HashMap<i64, DataType> {
    all_columns(&tp.columns)
        .chain(all_columns(&tp.reserved_columns))
        .chain(all_columns(live))
        .map(|c| (c.column_id, c.ty.clone()))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn write_column(
    conn: &CatalogConnection,
    batch: &mut Batch,
    c: &PlannedColumn,
    table_id: i64,
    parent: Option<i64>,
    begin: i64,
    end: Option<i64>,
    order: &mut i64,
) -> Result<()> {
    *order += 1;
    // ColumnToSQLRecursive: no default is the text 'NULL' typed 'literal'.
    let ColumnDef {
        ty,
        initial_default,
        default_value,
        ..
    } = ColumnDef::of(conn, c, parent)?;
    // Every list gets an element child and every map key/value children, or
    // the extension crashes reading it (delta2ducklake bug 1).
    let expected_children = match &c.ty {
        DataType::List { .. } => Some(1),
        DataType::Map { .. } => Some(2),
        DataType::Struct { fields } => Some(fields.len()),
        _ => None,
    };
    if let Some(n) = expected_children
        && c.children.len() != n
    {
        return Err(DlmError::Invariant(format!(
            "column {} (id {}) of type {ty} has {} child columns, expected {n}",
            c.name,
            c.column_id,
            c.children.len()
        )));
    }
    let def = ColumnDef {
        name: c.name.clone(),
        ty,
        nullable: c.nullable,
        parent,
        initial_default,
        default_value,
    };
    batch.insert(CatalogTable::Column, def.row(c.column_id, table_id, begin, end, *order));
    for ch in &c.children {
        write_column(conn, batch, ch, table_id, Some(c.column_id), begin, end, order)?;
    }
    Ok(())
}

/// The parts of a `ducklake_column` row that define a column version. Two
/// rows of one column id with equal definitions are the same column.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ColumnDef {
    name: String,
    ty: String,
    nullable: bool,
    parent: Option<i64>,
    initial_default: Option<String>,
    default_value: String,
}

impl ColumnDef {
    fn of(conn: &CatalogConnection, c: &PlannedColumn, parent: Option<i64>) -> Result<Self> {
        Ok(ColumnDef {
            name: c.name.clone(),
            ty: conn.adapter.type_name(&c.ty)?,
            nullable: c.nullable,
            parent,
            initial_default: c.initial_default.as_ref().and_then(|v| render_value(v, &c.ty)),
            default_value: c
                .default_value
                .as_ref()
                .and_then(|v| render_value(v, &c.ty))
                .unwrap_or_else(|| "NULL".to_string()),
        })
    }

    fn row(&self, column_id: i64, table_id: i64, begin: i64, end: Option<i64>, order: i64) -> Row {
        vec![
            ("column_id", SqlValue::Int(column_id)),
            ("begin_snapshot", SqlValue::Int(begin)),
            ("end_snapshot", SqlValue::opt_int(end)),
            ("table_id", SqlValue::Int(table_id)),
            ("column_order", SqlValue::Int(order)),
            ("column_name", SqlValue::Text(self.name.clone())),
            ("column_type", SqlValue::Text(self.ty.clone())),
            ("initial_default", SqlValue::opt_text(self.initial_default.clone())),
            ("default_value", SqlValue::Text(self.default_value.clone())),
            ("nulls_allowed", SqlValue::Bool(self.nullable)),
            ("parent_column", SqlValue::opt_int(self.parent)),
            ("default_value_type", SqlValue::Text("literal".into())),
            ("default_value_dialect", SqlValue::Text("duckdb".into())),
        ]
    }
}

/// Move the table's live column rows to `cols`, as the extension does for
/// ALTER TABLE (ducklake_transaction_state.cpp: a dropped field gets
/// `end_snapshot` (ducklake_metadata_manager.cpp ExpireDroppedColumns); a
/// renamed, retyped or otherwise altered field is dropped and re-inserted
/// under the same column id (CancelOrDropField + new column); an added field
/// is inserted). Unchanged rows stay. A re-inserted column keeps its
/// `column_order`; new ones go after every existing order. Returns whether
/// anything changed.
async fn apply_column_change(
    conn: &mut CatalogConnection,
    batch: &mut Batch,
    state: &mut TableState,
    cols: &[PlannedColumn],
    snapshot_id: i64,
) -> Result<bool> {
    let rows = conn
        .backend
        .query(
            "SELECT column_id, column_order, column_name, column_type, nulls_allowed, parent_column, \
             initial_default, default_value, end_snapshot FROM {T:ducklake_column} WHERE table_id = $1",
            &[SqlValue::Int(state.table_id)],
        )
        .await?;
    let mut max_order = 0i64;
    let mut live: HashMap<i64, (i64, ColumnDef)> = HashMap::new();
    for r in &rows {
        let order = r[1].as_i64().unwrap_or(0);
        max_order = max_order.max(order);
        if !matches!(r[8], SqlValue::Null) {
            continue;
        }
        let Some(id) = r[0].as_i64() else { continue };
        live.insert(
            id,
            (
                order,
                ColumnDef {
                    name: r[2].as_string().unwrap_or_default(),
                    ty: r[3].as_string().unwrap_or_default(),
                    nullable: r[4].as_bool().unwrap_or(true),
                    parent: r[5].as_i64(),
                    initial_default: r[6].as_string(),
                    default_value: r[7].as_string().unwrap_or_else(|| "NULL".to_string()),
                },
            ),
        );
    }
    let end_sql = "UPDATE {T:ducklake_column} SET end_snapshot = $1 \
                   WHERE table_id = $2 AND column_id = $3 AND end_snapshot IS NULL";
    let mut changed = false;
    let mut wanted: HashSet<i64> = HashSet::new();
    let mut stack: Vec<(&PlannedColumn, Option<i64>)> = cols.iter().rev().map(|c| (c, None)).collect();
    while let Some((c, parent)) = stack.pop() {
        stack.extend(c.children.iter().rev().map(|ch| (ch, Some(c.column_id))));
        wanted.insert(c.column_id);
        let def = ColumnDef::of(conn, c, parent)?;
        let order = match live.get(&c.column_id) {
            Some((_, have)) if *have == def => continue,
            Some((order, have)) => {
                batch.exec(
                    end_sql,
                    vec![
                        SqlValue::Int(snapshot_id),
                        SqlValue::Int(state.table_id),
                        SqlValue::Int(c.column_id),
                    ],
                );
                if have.ty != def.ty {
                    // Retyped: earlier table-level bounds don't carry over.
                    state.col_stats.insert(
                        c.column_id,
                        ColAgg {
                            persisted: state.col_stats.get(&c.column_id).is_some_and(|a| a.persisted),
                            ..ColAgg::unknown(c.ty.clone())
                        },
                    );
                }
                *order
            }
            None => {
                max_order += 1;
                if state.record_count > 0 && !c.ty.is_nested() {
                    // Rows already in the table read NULL (or the initial
                    // default) for a new column: bounds unknown.
                    state.col_stats.entry(c.column_id).or_insert_with(|| ColAgg {
                        persisted: false,
                        ..ColAgg::unknown(c.ty.clone())
                    });
                }
                max_order
            }
        };
        batch.insert(
            CatalogTable::Column,
            def.row(c.column_id, state.table_id, snapshot_id, None, order),
        );
        state.col_types.insert(c.column_id, c.ty.clone());
        changed = true;
    }
    let mut gone: Vec<i64> = live.keys().copied().filter(|id| !wanted.contains(id)).collect();
    gone.sort_unstable();
    for id in gone {
        batch.exec(
            end_sql,
            vec![
                SqlValue::Int(snapshot_id),
                SqlValue::Int(state.table_id),
                SqlValue::Int(id),
            ],
        );
        // Dropped columns keep no table-level stats.
        if let Some(agg) = state.col_stats.remove(&id)
            && agg.persisted
        {
            batch.exec(
                "DELETE FROM {T:ducklake_table_column_stats} WHERE table_id = $1 AND column_id = $2",
                vec![SqlValue::Int(state.table_id), SqlValue::Int(id)],
            );
        }
        changed = true;
    }
    Ok(changed)
}

async fn load_table_state(
    conn: &mut CatalogConnection,
    tp: &TablePlan,
    live: &[PlannedColumn],
    table_id: i64,
) -> Result<TableState> {
    let col_types = column_types(tp, live);
    let b = conn.backend.as_mut();
    let stats = b
        .query(
            "SELECT record_count, next_row_id, file_size_bytes FROM {T:ducklake_table_stats} WHERE table_id = $1",
            &[SqlValue::Int(table_id)],
        )
        .await?;
    let (stats_row_exists, record_count, next_row_id, file_size) = match stats.first() {
        Some(r) => (
            true,
            r[0].as_i64().unwrap_or(0),
            r[1].as_i64().unwrap_or(0),
            r[2].as_i64().unwrap_or(0),
        ),
        None => (false, 0, 0, 0),
    };
    let has_exactness = conn
        .columns
        .get(&CatalogTable::TableColumnStats)
        .is_some_and(|c| c.iter().any(|c| c.name == "min_is_exact"));
    let sql = if has_exactness {
        "SELECT column_id, contains_null, contains_nan, min_value, max_value, min_is_exact, max_is_exact \
         FROM {T:ducklake_table_column_stats} WHERE table_id = $1"
    } else {
        "SELECT column_id, contains_null, contains_nan, min_value, max_value \
         FROM {T:ducklake_table_column_stats} WHERE table_id = $1"
    };
    let b = conn.backend.as_mut();
    let mut col_stats = BTreeMap::new();
    for r in b.query(sql, &[SqlValue::Int(table_id)]).await? {
        let Some(col) = r[0].as_i64() else { continue };
        let Some(ty) = col_types.get(&col).cloned() else {
            continue;
        };
        let vc = requires_value_comparison(&ty);
        let bound = |v: &SqlValue, exact: Option<&SqlValue>| match v.as_str().and_then(|s| parse_value(s, &ty)) {
            Some(value) => Bound::Known {
                value,
                exact: vc || exact.and_then(|e| e.as_bool()).unwrap_or(false),
            },
            None => Bound::Unknown,
        };
        col_stats.insert(
            col,
            ColAgg {
                min: bound(&r[3], r.get(5)),
                max: bound(&r[4], r.get(6)),
                contains_null: r[1].as_bool(),
                contains_nan: r[2].as_bool(),
                ty: ty.clone(),
                persisted: true,
                dirty: false,
            },
        );
    }
    // Name maps of the table, to reuse identical ones.
    let rows = b
        .query(
            "SELECT m.mapping_id, n.column_id, n.source_name, n.target_field_id, n.parent_column, n.is_partition \
             FROM {T:ducklake_column_mapping} m JOIN {T:ducklake_name_mapping} n ON n.mapping_id = m.mapping_id \
             WHERE m.table_id = $1 AND m.type = 'map_by_name' ORDER BY m.mapping_id, n.column_id",
            &[SqlValue::Int(table_id)],
        )
        .await?;
    let existing_maps = rebuild_name_maps(&rows);
    // Partition specs, matched by content.
    let rows = b
        .query(
            "SELECT pc.partition_id, pc.partition_key_index, pc.column_id, pc.transform \
             FROM {T:ducklake_partition_column} pc WHERE pc.table_id = $1 ORDER BY pc.partition_id, pc.partition_key_index",
            &[SqlValue::Int(table_id)],
        )
        .await?;
    let mut existing_specs: BTreeMap<i64, Vec<(i64, i64, String)>> = BTreeMap::new();
    for r in rows {
        existing_specs.entry(r[0].as_i64().unwrap_or(-1)).or_default().push((
            r[1].as_i64().unwrap_or(-1),
            r[2].as_i64().unwrap_or(-1),
            r[3].as_string().unwrap_or_default(),
        ));
    }
    let mut partitions = HashMap::new();
    for spec in &tp.partition_specs {
        let want: Vec<(i64, i64, String)> = spec
            .fields
            .iter()
            .map(|f| {
                (
                    f.key_index as i64,
                    f.column_id,
                    conn.adapter.transform_name(&f.transform).unwrap_or_default(),
                )
            })
            .collect();
        if let Some((id, _)) = existing_specs.iter().rev().find(|(_, have)| **have == want) {
            partitions.insert(spec.index, *id);
        }
    }
    // A table with rows but no stats row for a column has unknown stats.
    if record_count > 0 {
        for (col, ty) in &col_types {
            col_stats.entry(*col).or_insert_with(|| ColAgg {
                persisted: false,
                dirty: false,
                ..ColAgg::unknown(ty.clone())
            });
        }
    }
    let (_, path) = lookup_table(conn.backend.as_mut(), &tp.target_schema, &tp.target_table)
        .await?
        .unwrap_or_default();
    let root = tp.path.as_dir();
    if !path.is_empty() && path != catalog_path(&root) {
        return Err(DlmError::Catalog(format!(
            "{}.{} has path {path} in the catalog but the plan says {}",
            tp.target_schema, tp.target_table, root
        )));
    }
    Ok(TableState {
        table_id,
        root,
        created: false,
        record_count,
        next_row_id,
        file_size,
        stats_row_exists,
        col_types,
        col_stats,
        mappings: HashMap::new(),
        existing_maps,
        partitions,
        files: HashMap::new(),
        live_deletes: HashMap::new(),
    })
}

fn rebuild_name_maps(rows: &[SqlRow]) -> Vec<(i64, NameMap)> {
    // DuckLakeNameMap::FromColumnMapping: rows ordered by column_id, each
    // child after its parent.
    let mut out: Vec<(i64, NameMap)> = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        let mapping_id = rows[i][0].as_i64().unwrap_or(-1);
        let mut j = i;
        let mut nodes: Vec<(i64, Option<i64>, NameMapEntry)> = Vec::new();
        while j < rows.len() && rows[j][0].as_i64() == Some(mapping_id) {
            let r = &rows[j];
            nodes.push((
                r[1].as_i64().unwrap_or(-1),
                r[4].as_i64(),
                NameMapEntry {
                    source_name: r[2].as_string().unwrap_or_default(),
                    field_id: FieldId(r[3].as_i64().unwrap_or(-1)),
                    is_partition: r[5].as_bool().unwrap_or(false),
                    children: vec![],
                },
            ));
            j += 1;
        }
        // Attach children bottom-up.
        fn build(id: i64, nodes: &[(i64, Option<i64>, NameMapEntry)]) -> Vec<NameMapEntry> {
            nodes
                .iter()
                .filter(|(_, p, _)| *p == Some(id))
                .map(|(cid, _, e)| NameMapEntry {
                    children: build(*cid, nodes),
                    ..e.clone()
                })
                .collect()
        }
        let entries = nodes
            .iter()
            .filter(|(_, p, _)| p.is_none())
            .map(|(cid, _, e)| NameMapEntry {
                children: build(*cid, &nodes),
                ..e.clone()
            })
            .collect();
        out.push((mapping_id, NameMap { entries }));
        i = j;
    }
    out
}

/// Look up, in the catalog, the live data files (and their live delete
/// files) that this change ends or deletes from.
async fn load_targets(conn: &mut CatalogConnection, state: &mut TableState, change: &TableChange) -> Result<()> {
    let mut wanted: Vec<&ObjectUrl> = change
        .files_ended
        .iter()
        .chain(change.deletes.iter().map(|d| &d.target))
        .chain(change.deletes_cleared.iter())
        .filter(|u| !state.files.contains_key(*u))
        .filter(|u| !change.files_added.iter().any(|f| &f.file.key == *u))
        .collect();
    wanted.sort();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(());
    }
    let by_stored: HashMap<(String, bool), &ObjectUrl> =
        wanted.iter().map(|u| (stored_path(u, &state.root), *u)).collect();
    let mut found_ids = Vec::new();
    for chunk in wanted.chunks(500) {
        let mut params = vec![SqlValue::Int(state.table_id)];
        let mut ph = Vec::new();
        for u in chunk {
            params.push(SqlValue::Text(stored_path(u, &state.root).0));
            ph.push(format!("${}", params.len()));
        }
        let sql = format!(
            "SELECT data_file_id, path, path_is_relative, record_count, file_size_bytes FROM {{T:ducklake_data_file}} \
             WHERE table_id = $1 AND end_snapshot IS NULL AND path IN ({})",
            ph.join(", ")
        );
        for r in conn.backend.query(&sql, &params).await? {
            let key = (r[1].as_string().unwrap_or_default(), r[2].as_bool().unwrap_or(false));
            if let Some(url) = by_stored.get(&key) {
                let id = r[0].as_i64().unwrap_or(-1);
                found_ids.push(id);
                state.files.insert(
                    (*url).clone(),
                    KnownFile {
                        data_file_id: id,
                        record_count: r[3].as_i64().unwrap_or(0),
                        file_size: r[4].as_i64().unwrap_or(0),
                        new: false,
                    },
                );
            }
        }
    }
    for chunk in found_ids.chunks(500) {
        let mut params = vec![SqlValue::Int(state.table_id)];
        let mut ph = Vec::new();
        for id in chunk {
            params.push(SqlValue::Int(*id));
            ph.push(format!("${}", params.len()));
        }
        let sql = format!(
            "SELECT delete_file_id, data_file_id FROM {{T:ducklake_delete_file}} \
             WHERE table_id = $1 AND end_snapshot IS NULL AND data_file_id IN ({})",
            ph.join(", ")
        );
        for r in conn.backend.query(&sql, &params).await? {
            if let (Some(del), Some(df)) = (r[0].as_i64(), r[1].as_i64()) {
                state.live_deletes.insert(df, del);
            }
        }
    }
    Ok(())
}

fn ensure_mapping(batch: &mut Batch, alloc: &mut Alloc, state: &mut TableState, tp: &TablePlan, idx: u32) {
    if state.mappings.contains_key(&idx) {
        return;
    }
    let map = &tp.name_maps[idx as usize];
    // Identical maps are written once per table (shared by hash in the plan,
    // by content against the catalog).
    if let Some((id, _)) = state.existing_maps.iter().find(|(_, m)| m == map) {
        state.mappings.insert(idx, *id);
        return;
    }
    // GetNewNameMaps: mapping ids come from next_file_id.
    let mapping_id = alloc.file();
    batch.insert(
        CatalogTable::ColumnMapping,
        vec![
            ("mapping_id", SqlValue::Int(mapping_id)),
            ("table_id", SqlValue::Int(state.table_id)),
            ("type", SqlValue::Text("map_by_name".into())),
        ],
    );
    // FlattenNameMapEntry: pre-order, column_id = position in the mapping.
    fn flatten(e: &NameMapEntry, parent: Option<i64>, next: &mut i64, mapping_id: i64, batch: &mut Batch) {
        let id = *next;
        *next += 1;
        batch.insert(
            CatalogTable::NameMapping,
            vec![
                ("mapping_id", SqlValue::Int(mapping_id)),
                ("column_id", SqlValue::Int(id)),
                ("source_name", SqlValue::Text(e.source_name.clone())),
                ("target_field_id", SqlValue::Int(e.field_id.0)),
                ("parent_column", SqlValue::opt_int(parent)),
                ("is_partition", SqlValue::Bool(e.is_partition)),
            ],
        );
        for c in &e.children {
            flatten(c, Some(id), next, mapping_id, batch);
        }
    }
    let mut next = 0;
    for e in &map.entries {
        flatten(e, None, &mut next, mapping_id, batch);
    }
    state.existing_maps.push((mapping_id, map.clone()));
    state.mappings.insert(idx, mapping_id);
}

/// `ducklake_file_partition_value.partition_value`: the text of the
/// transformed value (identity: the value as DuckDB prints it; epoch_* and
/// bucket: the integer).
fn partition_value_text(v: &Value, transform: &Transform, ty: &DataType) -> Result<Option<String>> {
    if v.is_null() {
        return Ok(None);
    }
    match transform {
        Transform::Identity => render_value(v, ty)
            .map(Some)
            .ok_or_else(|| DlmError::Unsupported(format!("partition value {v:?} of type {ty:?} has no DuckLake text"))),
        _ => match v {
            Value::Int(i) => Ok(Some(i.to_string())),
            Value::UInt(u) => Ok(Some(u.to_string())),
            Value::Date(d) => Ok(Some(d.to_string())),
            other => Err(DlmError::Unsupported(format!(
                "partition value {other:?} for transform {transform:?} is not an integer"
            ))),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn add_data_file(
    batch: &mut Batch,
    alloc: &mut Alloc,
    state: &mut TableState,
    tp: &TablePlan,
    f: &PlannedFile,
    snapshot_id: i64,
    report: &mut ApplyReport,
) -> Result<()> {
    let key = &f.file.key;
    if state.files.contains_key(key) {
        return Err(DlmError::Invariant(format!("data file {key} is registered twice")));
    }
    let data_file_id = alloc.file();
    let (path, relative) = stored_path(key, &state.root);
    let record_count = f.footer.as_ref().map(|ft| ft.num_rows).unwrap_or(f.file.record_count) as i64;
    let file_size = f.footer.as_ref().map(|ft| ft.file_size).unwrap_or(f.file.size) as i64;
    let row_id_start = state.next_row_id;
    let partition_spec = f
        .partition_spec
        .and_then(|i| tp.partition_specs.iter().find(|s| s.index == i))
        .filter(|s| !s.fields.is_empty());
    let partition_id = match partition_spec {
        Some(spec) => Some(*state.partitions.get(&spec.index).ok_or_else(|| {
            DlmError::Catalog(format!(
                "{}.{}: partition spec {} is not in the catalog",
                tp.target_schema, tp.target_table, spec.index
            ))
        })?),
        None => None,
    };
    let mapping_id = f.name_map.map(|i| state.mappings[&i]);
    batch.insert(
        CatalogTable::DataFile,
        vec![
            ("data_file_id", SqlValue::Int(data_file_id)),
            ("table_id", SqlValue::Int(state.table_id)),
            ("begin_snapshot", SqlValue::Int(snapshot_id)),
            ("end_snapshot", SqlValue::Null),
            ("file_order", SqlValue::Null),
            ("path", SqlValue::Text(path)),
            ("path_is_relative", SqlValue::Bool(relative)),
            ("file_format", SqlValue::Text("parquet".into())),
            ("record_count", SqlValue::Int(record_count)),
            ("file_size_bytes", SqlValue::Int(file_size)),
            (
                "footer_size",
                SqlValue::opt_int(f.footer.as_ref().map(|ft| ft.footer_size as i64)),
            ),
            ("row_id_start", SqlValue::Int(row_id_start)),
            ("partition_id", SqlValue::opt_int(partition_id)),
            ("encryption_key", SqlValue::Null),
            // NULL binds Parquet columns by field_id (ducklake_multi_file_reader.cpp).
            ("mapping_id", SqlValue::opt_int(mapping_id)),
            ("partial_max", SqlValue::Null),
            (
                "row_group_count",
                SqlValue::opt_int(f.footer.as_ref().map(|ft| ft.row_group_count as i64)),
            ),
        ],
    );
    if let Some(spec) = partition_spec {
        for field in &spec.fields {
            let v = f.file.partition.get(field.source_position as usize).ok_or_else(|| {
                DlmError::Invariant(format!(
                    "file {key} has {} partition values, spec field needs position {}",
                    f.file.partition.len(),
                    field.source_position
                ))
            })?;
            let ty = state
                .col_types
                .get(&field.column_id)
                .ok_or_else(|| DlmError::Invariant(format!("partition column {} is not a column", field.column_id)))?;
            batch.insert(
                CatalogTable::FilePartitionValue,
                vec![
                    ("data_file_id", SqlValue::Int(data_file_id)),
                    ("table_id", SqlValue::Int(state.table_id)),
                    ("partition_key_index", SqlValue::Int(field.key_index as i64)),
                    (
                        "partition_value",
                        SqlValue::opt_text(partition_value_text(v, &field.transform, ty)?),
                    ),
                ],
            );
        }
    }
    // File column stats (DuckLakeColumnStatsInfo::FromColumnStats).
    for (col, s) in &f.column_stats {
        let Some(ty) = state.col_types.get(col).cloned() else {
            report
                .warnings
                .push(format!("file {key}: stats for unknown column id {col} dropped"));
            continue;
        };
        if ty.is_nested() {
            continue;
        }
        let vc = requires_value_comparison(&ty);
        let min = s
            .min
            .as_ref()
            .filter(|_| has_bounds(&ty))
            .and_then(|v| render_value(v, &ty));
        let max = s
            .max
            .as_ref()
            .filter(|_| has_bounds(&ty))
            .and_then(|v| render_value(v, &ty));
        let (value_count, null_count) = match (s.value_count, s.null_count) {
            (Some(v), Some(n)) if n <= v => (Some((v - n) as i64), Some(n as i64)),
            _ => (None, None),
        };
        let min_exact = min.as_ref().map(|_| vc || s.min_is_exact.unwrap_or(false));
        let max_exact = max.as_ref().map(|_| vc || s.max_is_exact.unwrap_or(false));
        batch.insert(
            CatalogTable::FileColumnStats,
            vec![
                ("data_file_id", SqlValue::Int(data_file_id)),
                ("table_id", SqlValue::Int(state.table_id)),
                ("column_id", SqlValue::Int(*col)),
                (
                    "column_size_bytes",
                    SqlValue::Int(s.column_size_bytes.unwrap_or(0) as i64),
                ),
                ("value_count", SqlValue::opt_int(value_count)),
                ("null_count", SqlValue::opt_int(null_count)),
                ("min_value", SqlValue::opt_text(min)),
                ("max_value", SqlValue::opt_text(max)),
                ("contains_nan", SqlValue::opt_bool(s.nan_count.map(|n| n > 0))),
                ("extra_stats", SqlValue::Null),
                ("min_is_exact", SqlValue::opt_bool(min_exact)),
                ("max_is_exact", SqlValue::opt_bool(max_exact)),
            ],
        );
    }
    // Table column stats: every leaf column with stats in some file. A file
    // without stats for a column makes that column's table stats unknown.
    let leaf_cols: Vec<i64> = state
        .col_types
        .iter()
        .filter(|(_, t)| !t.is_nested())
        .map(|(c, _)| *c)
        .collect();
    for col in leaf_cols {
        let ty = state.col_types[&col].clone();
        match f.column_stats.get(&col) {
            Some(s) => state
                .col_stats
                .entry(col)
                .or_insert_with(|| {
                    if state.record_count > 0 {
                        ColAgg::unknown(ty.clone())
                    } else {
                        ColAgg::new(ty.clone())
                    }
                })
                .merge_file(s),
            None => {
                if let Some(agg) = state.col_stats.get_mut(&col) {
                    agg.merge_file(&ColumnStats::default());
                }
            }
        }
    }
    state.next_row_id += record_count;
    state.record_count += record_count;
    state.file_size += file_size;
    state.files.insert(
        key.clone(),
        KnownFile {
            data_file_id,
            record_count,
            file_size,
            new: true,
        },
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn register_delete(
    conn: &CatalogConnection,
    batch: &mut Batch,
    alloc: &mut Alloc,
    state: &mut TableState,
    tp: &TablePlan,
    delete: &PlannedDelete,
    w: &WrittenDeleteFile,
    snapshot_id: i64,
) -> Result<()> {
    let kf = state.files.get(&delete.target).cloned().ok_or_else(|| {
        DlmError::Invariant(format!(
            "{}.{}: delete target is not a live data file: {}",
            tp.target_schema, tp.target_table, delete.target
        ))
    })?;
    if w.delete_count > kf.record_count.max(0) as u64 {
        return Err(DlmError::Invariant(format!(
            "delete file for {} deletes {} rows of {}",
            delete.target, w.delete_count, kf.record_count
        )));
    }
    if let Some(expected) = delete.expected_cardinality
        && expected != w.delete_count
    {
        return Err(DlmError::Invariant(format!(
            "delete set for {} has {} positions, the source says {expected}",
            delete.target, w.delete_count
        )));
    }
    if let Some(prev) = state.live_deletes.get(&kf.data_file_id).copied() {
        batch.exec(
            conn.adapter.end_delete_file_sql(),
            vec![SqlValue::Int(snapshot_id), SqlValue::Int(prev)],
        );
    }
    let delete_file_id = alloc.file();
    let (path, relative) = stored_path(&w.path, &state.root);
    batch.insert(
        CatalogTable::DeleteFile,
        vec![
            ("delete_file_id", SqlValue::Int(delete_file_id)),
            ("table_id", SqlValue::Int(state.table_id)),
            ("begin_snapshot", SqlValue::Int(snapshot_id)),
            ("end_snapshot", SqlValue::Null),
            ("data_file_id", SqlValue::Int(kf.data_file_id)),
            ("path", SqlValue::Text(path)),
            ("path_is_relative", SqlValue::Bool(relative)),
            ("format", SqlValue::Text(w.format.clone())),
            ("delete_count", SqlValue::Int(w.delete_count as i64)),
            ("file_size_bytes", SqlValue::Int(w.file_size as i64)),
            ("footer_size", SqlValue::opt_int(w.footer_size.map(|v| v as i64))),
            ("encryption_key", SqlValue::Null),
            ("partial_max", SqlValue::Null),
            ("row_group_count", SqlValue::Null),
        ],
    );
    state.live_deletes.insert(kf.data_file_id, delete_file_id);
    Ok(())
}

/// Table-scoped options as `CALL ducklake_set_option(..., table_name => t)`
/// stores them: `ducklake_metadata(key, value, 'table', table_id)`
/// (ducklake_metadata_manager.cpp SetConfigOption / WriteNewTableOptions),
/// values normalised like `ducklake_util.cpp` ConfigOptionParsers.
fn write_table_options(batch: &mut Batch, tp: &TablePlan, table_id: i64, created: bool, report: &mut ApplyReport) {
    for (key, value) in &tp.options {
        let key_l = key.to_ascii_lowercase();
        if is_global_only(&key_l) {
            // Lifted to a global option by `merged_catalog_options`.
            continue;
        }
        match normalize_option(&key_l, value) {
            Ok(v) => {
                if !created {
                    batch.exec(
                        "DELETE FROM {T:ducklake_metadata} WHERE key = $1 AND scope = 'table' AND scope_id = $2",
                        vec![SqlValue::Text(key_l.clone()), SqlValue::Int(table_id)],
                    );
                }
                batch.insert(
                    CatalogTable::Metadata,
                    vec![
                        ("key", SqlValue::Text(key_l)),
                        ("value", SqlValue::Text(v)),
                        ("scope", SqlValue::Text("table".into())),
                        ("scope_id", SqlValue::Int(table_id)),
                    ],
                );
            }
            Err(why) => report.warnings.push(format!(
                "{}.{}: option {key} not set: {why}",
                tp.target_schema, tp.target_table
            )),
        }
    }
}

/// Validate and normalise a table option value.
pub fn normalize_option(key: &str, value: &str) -> std::result::Result<String, String> {
    let boolean = |v: &str| match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "t" | "yes" | "on" => Ok("true".to_string()),
        "false" | "0" | "f" | "no" | "off" => Ok("false".to_string()),
        other => Err(format!("'{other}' is not a boolean")),
    };
    let unsigned = |v: &str| {
        v.trim()
            .parse::<u64>()
            .map(|n| n.to_string())
            .map_err(|_| format!("'{v}' is not an unsigned integer"))
    };
    match key {
        "expire_older_than" | "delete_older_than" => Err(
            "DuckLake allows this option only globally, not per table (ducklake_util.cpp ValidateConfigOptionScope)"
                .into(),
        ),
        "skip_stats_columns" => {
            Err("set skip_stats_columns through the extension; its value is resolved per table".into())
        }
        "auto_compact"
        | "require_commit_message"
        | "hive_file_pattern"
        | "per_thread_output"
        | "write_deletion_vectors"
        | "sort_on_insert" => boolean(value),
        "data_inlining_row_limit" => unsigned(value),
        "parquet_row_group_size" => match unsigned(value)? {
            v if v == "0" => Err("row group size cannot be 0".into()),
            v => Ok(v),
        },
        "rewrite_delete_threshold" => {
            let t: f64 = value.trim().parse().map_err(|_| format!("'{value}' is not a number"))?;
            if (0.0..=1.0).contains(&t) {
                // C++ std::to_string(double)
                Ok(format!("{t:.6}"))
            } else {
                Err("rewrite_delete_threshold must be between 0 and 1".into())
            }
        }
        "parquet_compression"
        | "parquet_version"
        | "parquet_compression_level"
        | "parquet_row_group_size_bytes"
        | "target_file_size" => Ok(value.to_string()),
        other => Err(format!("unknown DuckLake option '{other}'")),
    }
}

async fn try_insert_row(conn: &mut CatalogConnection, table: CatalogTable, row: &Row) -> Result<InsertOutcome> {
    let cols: Vec<ColumnInfo> = conn.writable(table).to_vec();
    let (sql, params) = insert_sql(conn, table, &cols, row);
    conn.backend.try_insert(&sql, &params).await
}

fn insert_sql(
    conn: &CatalogConnection,
    table: CatalogTable,
    cols: &[ColumnInfo],
    row: &Row,
) -> (String, Vec<SqlValue>) {
    let pg = conn.backend.kind() == crate::backend::BackendKind::Postgres;
    let mut names = Vec::new();
    let mut ph = Vec::new();
    let mut params = Vec::new();
    for (i, c) in cols.iter().enumerate() {
        let v = row
            .iter()
            .find(|(n, _)| *n == c.name)
            .map(|(_, v)| v.clone())
            .unwrap_or(SqlValue::Null);
        names.push(crate::backend::quote_ident(&c.name));
        if pg {
            ph.push(format!("CAST(${}::text AS {})", i + 1, c.data_type));
            params.push(match v {
                SqlValue::Null => SqlValue::Null,
                other => SqlValue::Text(other.as_string().unwrap_or_default()),
            });
        } else {
            ph.push(format!("${}", i + 1));
            params.push(v);
        }
    }
    (
        format!(
            "INSERT INTO {{T:{}}} ({}) VALUES ({})",
            table.name(),
            names.join(", "),
            ph.join(", ")
        ),
        params,
    )
}

async fn execute_batch(conn: &mut CatalogConnection, batch: Batch, opts: &ApplyOptions) -> Result<()> {
    for (sql, params) in &batch.statements {
        conn.backend.execute(sql, params).await?;
    }
    // Group inserts per table, keeping each table's first-appearance order.
    let mut order: Vec<CatalogTable> = Vec::new();
    let mut grouped: HashMap<CatalogTable, Vec<Row>> = HashMap::new();
    for (t, row) in batch.inserts {
        if !grouped.contains_key(&t) {
            order.push(t);
        }
        grouped.entry(t).or_default().push(row);
    }
    for t in order {
        let rows = grouped.remove(&t).unwrap_or_default();
        let cols: Vec<ColumnInfo> = conn.writable(t).to_vec();
        let values: Vec<SqlRow> = rows
            .iter()
            .map(|row| {
                cols.iter()
                    .map(|c| {
                        row.iter()
                            .find(|(n, _)| *n == c.name)
                            .map(|(_, v)| v.clone())
                            .unwrap_or(SqlValue::Null)
                    })
                    .collect()
            })
            .collect();
        let bulk =
            matches!(t, CatalogTable::DataFile | CatalogTable::FileColumnStats) && values.len() >= opts.bulk_threshold;
        conn.backend.insert_rows(t.name(), &cols, &values, bulk).await?;
    }
    Ok(())
}
