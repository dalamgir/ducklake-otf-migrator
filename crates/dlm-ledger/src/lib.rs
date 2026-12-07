//! Migration state inside the catalog database: plans, runs, file ownership,
//! source refs, source-id maps, watermarks, field-id allocations and
//! validation reports (design doc: "Architecture overview", "File ownership
//! and GC safety", "Validation", "Scale > Resumability").
//!
//! The ledger lives next to the DuckLake tables so it shares their backup,
//! their transactions' durability and their access control:
//!
//! * Postgres: schema `dlm` (or another name, see [`Ledger::open`]), tables
//!   `dlm.plan`, `dlm.run`, `dlm.file`, ...
//! * SQLite: tables prefixed `dlm_` in the catalog file (`dlm_plan`, ...).
//!
//! Schema creation is idempotent and versioned through the `meta` table
//! (`schema_version`); a ledger written by a newer tool is refused.
//!
//! The connection is a second connection of dlm-ducklake's
//! [`CatalogBackend`] (tokio-postgres / rusqlite), so the ledger never needs
//! its own driver. It is never used inside the writer's transaction: ledger
//! rows are written after a snapshot commits, and the writer's own resume
//! rule (snapshots matched by `plan_id` and `ordinal` in
//! `commit_extra_info`) stays the source of truth for what was applied.
//!
//! Every value travels as BIGINT, BOOLEAN or TEXT. Nullable BIGINTs are bound
//! as text and cast in SQL (`CAST(CAST($n AS TEXT) AS BIGINT)`), because
//! tokio-postgres refuses a text-typed NULL for a BIGINT parameter.

use dlm_ducklake::backend::{BackendKind, CatalogBackend, SqlRow, SqlValue, quote_ident};
use dlm_ducklake::connection::CatalogConfig;
use dlm_model::ids::TimestampMicros;
use dlm_model::plan::MigrationPlan;
use dlm_model::table::{RefKind, SourceFormat};
use dlm_model::{DlmError, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Version of the ledger schema this crate writes.
pub const SCHEMA_VERSION: i64 = 1;

/// Default Postgres schema of the ledger.
pub const DEFAULT_SCHEMA: &str = "dlm";

/// Lifecycle of a stored plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    /// Planned and tier 1 passed; ready to apply.
    Planned,
    /// Tier 1 failed or a table was refused outright; apply needs `--force`.
    Blocked,
    /// Apply started but has not finished (a crash leaves it here; apply
    /// resumes at the first snapshot without a row).
    Applying,
    Applied,
    Validated,
    ValidationFailed,
}

impl PlanStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            PlanStatus::Planned => "planned",
            PlanStatus::Blocked => "blocked",
            PlanStatus::Applying => "applying",
            PlanStatus::Applied => "applied",
            PlanStatus::Validated => "validated",
            PlanStatus::ValidationFailed => "validation_failed",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "planned" => PlanStatus::Planned,
            "blocked" => PlanStatus::Blocked,
            "applying" => PlanStatus::Applying,
            "applied" => PlanStatus::Applied,
            "validated" => PlanStatus::Validated,
            "validation_failed" => PlanStatus::ValidationFailed,
            _ => return None,
        })
    }
}

/// Who may delete a registered object (design: "File ownership and GC
/// safety"). Migrated data files start `Shared`; re-emitted delete files and
/// rewrite output start `Ducklake`; cutover flips `Shared` to `Ducklake`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Owner {
    Source,
    Shared,
    Ducklake,
}

impl Owner {
    pub fn as_str(self) -> &'static str {
        match self {
            Owner::Source => "source",
            Owner::Shared => "shared",
            Owner::Ducklake => "ducklake",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "source" => Owner::Source,
            "shared" => Owner::Shared,
            "ducklake" => Owner::Ducklake,
            _ => return None,
        })
    }
}

/// Data file or DuckLake delete file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    Data,
    Delete,
}

impl FileKind {
    fn as_str(self) -> &'static str {
        match self {
            FileKind::Data => "data",
            FileKind::Delete => "delete",
        }
    }
}

/// One `file` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRecord {
    /// Absolute object URL.
    pub path: String,
    /// DuckLake `schema.table`.
    pub table: String,
    pub kind: FileKind,
    pub size: u64,
    pub etag: Option<String>,
    pub source_format: Option<SourceFormat>,
    /// `data_file_id` or `delete_file_id`.
    pub ducklake_file_id: Option<i64>,
    pub owner: Owner,
    pub plan_id: Option<String>,
}

/// How a source ref is represented in DuckLake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefStatus {
    /// Mapped onto a DuckLake snapshot (main).
    Mapped,
    /// Kept in the ledger only (tags on spec 1.x).
    LedgerOnly,
    /// Not migrated (non-main branches until DuckLake branches ship, or a
    /// ref whose snapshot was not kept by the history policy).
    Dropped,
}

impl RefStatus {
    fn as_str(self) -> &'static str {
        match self {
            RefStatus::Mapped => "mapped",
            RefStatus::LedgerOnly => "ledger_only",
            RefStatus::Dropped => "dropped",
        }
    }
    fn parse(s: &str) -> Self {
        match s {
            "mapped" => RefStatus::Mapped,
            "ledger_only" => RefStatus::LedgerOnly,
            _ => RefStatus::Dropped,
        }
    }
}

/// One `source_ref` row (`dlm.source_ref(table, ref_name, kind, source_id,
/// ducklake_snapshot_id)` in the design).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRefRecord {
    pub table: String,
    pub ref_name: String,
    pub kind: RefKind,
    pub source_id: String,
    pub ducklake_snapshot_id: Option<i64>,
    pub status: RefStatus,
    pub detail: Option<String>,
}

/// One source commit or history entry that was not migrated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DroppedRecord {
    pub table: String,
    pub source_id: String,
    pub reason: String,
}

/// One row of the source-id map: which DuckLake snapshot represents which
/// source commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdRecord {
    pub table: String,
    pub source_id: String,
    pub ducklake_snapshot_id: i64,
    pub plan_id: String,
    pub ordinal: u64,
}

/// Incremental-sync watermark of one table (milestone 5 reads it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    pub table: String,
    pub source_id: String,
    pub committed_at: Option<TimestampMicros>,
    pub updated_at: TimestampMicros,
}

/// A stored plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredPlan {
    pub plan_id: String,
    pub run_id: Option<String>,
    pub created_at: TimestampMicros,
    pub status: PlanStatus,
    pub plan: MigrationPlan,
    /// Tier 1 reports per table, as JSON, when planned through the CLI.
    pub tier1: Option<serde_json::Value>,
    /// Free-form plan summary (counts) as JSON.
    pub summary: Option<serde_json::Value>,
    pub updated_at: TimestampMicros,
}

/// One `run` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub plan_id: Option<String>,
    pub command: String,
    pub started_at: TimestampMicros,
    pub finished_at: Option<TimestampMicros>,
    pub status: String,
    pub detail: Option<String>,
}

/// A stored validation report of one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidationRecord {
    pub run_id: String,
    pub table: String,
    pub validated_at: TimestampMicros,
    pub passed: bool,
    pub source_watermark: Option<String>,
    pub source_committed_at: Option<TimestampMicros>,
    /// `dlm_validate::TableReport` as JSON.
    pub report: serde_json::Value,
}

/// Ledger counts for `status`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerSummary {
    pub plans_by_status: BTreeMap<String, u64>,
    pub files_by_owner: BTreeMap<String, u64>,
    pub tables: Vec<TableStatus>,
}

/// Per-table view for `status`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TableStatus {
    pub table: String,
    pub data_files: u64,
    pub delete_files: u64,
    pub watermark: Option<String>,
    pub last_validation_passed: Option<bool>,
    pub last_validated_at: Option<TimestampMicros>,
}

/// SQL for a nullable BIGINT parameter `$n` (bound with [`opt_int`]).
fn ni(n: usize) -> String {
    format!("CAST(CAST(${n} AS TEXT) AS BIGINT)")
}

/// Bind a nullable BIGINT as text (see the module docs).
fn opt_int(v: Option<i64>) -> SqlValue {
    v.map(|v| SqlValue::Text(v.to_string())).unwrap_or(SqlValue::Null)
}

fn opt_text(v: Option<&str>) -> SqlValue {
    v.map(|s| SqlValue::Text(s.to_string())).unwrap_or(SqlValue::Null)
}

fn text(v: impl Into<String>) -> SqlValue {
    SqlValue::Text(v.into())
}

fn col_str(r: &SqlRow, i: usize) -> Option<String> {
    r.get(i).and_then(SqlValue::as_string)
}

fn col_i64(r: &SqlRow, i: usize) -> Option<i64> {
    r.get(i).and_then(SqlValue::as_i64)
}

fn ref_kind_str(k: RefKind) -> &'static str {
    match k {
        RefKind::Main => "main",
        RefKind::Branch => "branch",
        RefKind::Tag => "tag",
    }
}

fn parse_ref_kind(s: &str) -> RefKind {
    match s {
        "main" => RefKind::Main,
        "tag" => RefKind::Tag,
        _ => RefKind::Branch,
    }
}

fn parse_format(s: &str) -> Option<SourceFormat> {
    Some(match s {
        "iceberg" => SourceFormat::Iceberg,
        "delta" => SourceFormat::Delta,
        "hudi" => SourceFormat::Hudi,
        "hive" => SourceFormat::Hive,
        _ => return None,
    })
}

/// The migration ledger of one catalog.
pub struct Ledger {
    backend: Box<dyn CatalogBackend>,
    kind: BackendKind,
    schema: String,
}

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("kind", &self.kind)
            .field("schema", &self.schema)
            .finish()
    }
}

impl Ledger {
    /// Open the ledger of `catalog` and create or upgrade its schema.
    /// `schema` is the Postgres schema (default [`DEFAULT_SCHEMA`]); it is
    /// ignored on SQLite, where tables are prefixed `dlm_`.
    pub async fn open(catalog: &CatalogConfig, schema: Option<&str>) -> Result<Self> {
        let backend = catalog.open_backend().await?;
        Self::with_backend(backend, schema).await
    }

    /// Like [`open`](Self::open) on an already opened backend connection.
    pub async fn with_backend(backend: Box<dyn CatalogBackend>, schema: Option<&str>) -> Result<Self> {
        let kind = backend.kind();
        let mut l = Ledger {
            backend,
            kind,
            schema: schema.unwrap_or(DEFAULT_SCHEMA).to_string(),
        };
        l.ensure_schema().await?;
        Ok(l)
    }

    /// Qualified name of a ledger table.
    pub fn table(&self, name: &str) -> String {
        match self.kind {
            BackendKind::Postgres => format!("{}.{}", quote_ident(&self.schema), quote_ident(name)),
            BackendKind::Sqlite => quote_ident(&format!("dlm_{name}")),
        }
    }

    /// Replace `{L:name}` with qualified ledger table names.
    fn sql(&self, sql: &str) -> String {
        let mut out = String::with_capacity(sql.len() + 32);
        let mut rest = sql;
        while let Some(pos) = rest.find("{L:") {
            out.push_str(&rest[..pos]);
            let after = &rest[pos + 3..];
            let end = after.find('}').unwrap_or(after.len());
            out.push_str(&self.table(&after[..end]));
            rest = after.get(end + 1..).unwrap_or("");
        }
        out.push_str(rest);
        out
    }

    async fn exec(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        let sql = self.sql(sql);
        self.backend.execute(&sql, params).await
    }

    async fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        let sql = self.sql(sql);
        self.backend.query(&sql, params).await
    }

    /// Run `stmts` in one transaction.
    async fn in_tx(&mut self, stmts: Vec<(String, Vec<SqlValue>)>) -> Result<()> {
        if stmts.is_empty() {
            return Ok(());
        }
        self.backend.begin().await?;
        for (sql, params) in &stmts {
            if let Err(e) = self.exec(sql, params).await {
                let _ = self.backend.rollback().await;
                return Err(e);
            }
        }
        self.backend.commit().await
    }

    async fn ensure_schema(&mut self) -> Result<()> {
        let mut ddl = String::new();
        if self.kind == BackendKind::Postgres {
            ddl.push_str(&format!("CREATE SCHEMA IF NOT EXISTS {};\n", quote_ident(&self.schema)));
        }
        ddl.push_str(&self.sql(DDL_V1));
        self.backend.execute_batch(&ddl).await?;
        let rows = self
            .query("SELECT value FROM {L:meta} WHERE key = 'schema_version'", &[])
            .await?;
        match rows.first().and_then(|r| col_i64(r, 0)) {
            None => {
                self.exec(
                    "INSERT INTO {L:meta} (key, value) VALUES ('schema_version', $1) ON CONFLICT (key) DO NOTHING",
                    &[text(SCHEMA_VERSION.to_string())],
                )
                .await?;
            }
            Some(v) if v > SCHEMA_VERSION => {
                return Err(DlmError::Config(format!(
                    "the migration ledger is at schema version {v}, newer than this tool's {SCHEMA_VERSION}; upgrade ducklake-migrate"
                )));
            }
            Some(_) => {} // Future upgrades from older versions go here.
        }
        Ok(())
    }

    /// Ledger schema version stored in the catalog.
    pub async fn schema_version(&mut self) -> Result<i64> {
        let rows = self
            .query("SELECT value FROM {L:meta} WHERE key = 'schema_version'", &[])
            .await?;
        Ok(rows.first().and_then(|r| col_i64(r, 0)).unwrap_or(0))
    }

    // ---- plans -----------------------------------------------------------

    /// Store (or replace) a plan.
    pub async fn save_plan(
        &mut self,
        plan: &MigrationPlan,
        run_id: Option<&str>,
        status: PlanStatus,
        tier1: Option<&serde_json::Value>,
        summary: Option<&serde_json::Value>,
    ) -> Result<()> {
        let now = TimestampMicros::now().0;
        let json = serde_json::to_string(plan)?;
        let sql = "INSERT INTO {L:plan} (plan_id, run_id, created_at, updated_at, status, spec, plan_json, tier1_json, summary_json) \
             VALUES ($1, $2, $3, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (plan_id) DO UPDATE SET run_id = excluded.run_id, updated_at = excluded.updated_at, \
             status = excluded.status, spec = excluded.spec, plan_json = excluded.plan_json, \
             tier1_json = excluded.tier1_json, summary_json = excluded.summary_json";
        self.exec(
            sql,
            &[
                text(plan.plan_id.to_string()),
                opt_text(run_id),
                SqlValue::Int(now),
                text(status.as_str()),
                text(plan.spec.as_str()),
                text(json),
                opt_text(tier1.map(|v| v.to_string()).as_deref()),
                opt_text(summary.map(|v| v.to_string()).as_deref()),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn set_plan_status(&mut self, plan_id: &str, status: PlanStatus) -> Result<()> {
        let n = self
            .exec(
                "UPDATE {L:plan} SET status = $1, updated_at = $2 WHERE plan_id = $3",
                &[
                    text(status.as_str()),
                    SqlValue::Int(TimestampMicros::now().0),
                    text(plan_id),
                ],
            )
            .await?;
        if n == 0 {
            return Err(DlmError::Config(format!("no plan {plan_id} in the ledger")));
        }
        Ok(())
    }

    fn plan_from_row(r: &SqlRow) -> Result<StoredPlan> {
        let plan_json = col_str(r, 4).unwrap_or_default();
        let plan: MigrationPlan = serde_json::from_str(&plan_json)?;
        Ok(StoredPlan {
            plan_id: col_str(r, 0).unwrap_or_default(),
            run_id: col_str(r, 1),
            created_at: TimestampMicros(col_i64(r, 2).unwrap_or(0)),
            status: col_str(r, 3)
                .and_then(|s| PlanStatus::parse(&s))
                .unwrap_or(PlanStatus::Planned),
            plan,
            tier1: col_str(r, 5).and_then(|s| serde_json::from_str(&s).ok()),
            summary: col_str(r, 6).and_then(|s| serde_json::from_str(&s).ok()),
            updated_at: TimestampMicros(col_i64(r, 7).unwrap_or(0)),
        })
    }

    const PLAN_COLS: &'static str =
        "plan_id, run_id, created_at, status, plan_json, tier1_json, summary_json, updated_at";

    pub async fn load_plan(&mut self, plan_id: &str) -> Result<Option<StoredPlan>> {
        let sql = format!("SELECT {} FROM {{L:plan}} WHERE plan_id = $1", Self::PLAN_COLS);
        let rows = self.query(&sql, &[text(plan_id)]).await?;
        rows.first().map(Self::plan_from_row).transpose()
    }

    /// The most recently updated plan whose status is one of `statuses`
    /// (any status when empty).
    pub async fn latest_plan(&mut self, statuses: &[PlanStatus]) -> Result<Option<StoredPlan>> {
        let filter = if statuses.is_empty() {
            String::new()
        } else {
            format!(
                " WHERE status IN ({})",
                statuses
                    .iter()
                    .map(|s| format!("'{}'", s.as_str()))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let sql = format!(
            "SELECT {} FROM {{L:plan}}{filter} ORDER BY updated_at DESC, created_at DESC LIMIT 1",
            Self::PLAN_COLS
        );
        let rows = self.query(&sql, &[]).await?;
        rows.first().map(Self::plan_from_row).transpose()
    }

    /// `(plan_id, status, created_at, tables, files)` for every plan, newest first.
    pub async fn list_plans(&mut self) -> Result<Vec<(String, PlanStatus, TimestampMicros)>> {
        let rows = self
            .query(
                "SELECT plan_id, status, created_at FROM {L:plan} ORDER BY created_at DESC",
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                (
                    col_str(r, 0).unwrap_or_default(),
                    col_str(r, 1)
                        .and_then(|s| PlanStatus::parse(&s))
                        .unwrap_or(PlanStatus::Planned),
                    TimestampMicros(col_i64(r, 2).unwrap_or(0)),
                )
            })
            .collect())
    }

    // ---- runs ------------------------------------------------------------

    pub async fn start_run(&mut self, run_id: &str, plan_id: Option<&str>, command: &str) -> Result<()> {
        self.exec(
            "INSERT INTO {L:run} (run_id, plan_id, command, started_at, status) VALUES ($1, $2, $3, $4, 'running') \
             ON CONFLICT (run_id) DO UPDATE SET plan_id = excluded.plan_id, command = excluded.command, \
             started_at = excluded.started_at, status = 'running', finished_at = NULL, detail = NULL",
            &[
                text(run_id),
                opt_text(plan_id),
                text(command),
                SqlValue::Int(TimestampMicros::now().0),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn finish_run(&mut self, run_id: &str, status: &str, detail: Option<&str>) -> Result<()> {
        self.exec(
            &format!(
                "UPDATE {{L:run}} SET finished_at = {}, status = $2, detail = $3 WHERE run_id = $4",
                ni(1)
            ),
            &[
                opt_int(Some(TimestampMicros::now().0)),
                text(status),
                opt_text(detail),
                text(run_id),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn list_runs(&mut self, limit: u32) -> Result<Vec<RunRecord>> {
        let rows = self
            .query(
                &format!(
                    "SELECT run_id, plan_id, command, started_at, finished_at, status, detail FROM {{L:run}} \
                     ORDER BY started_at DESC LIMIT {limit}"
                ),
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| RunRecord {
                run_id: col_str(r, 0).unwrap_or_default(),
                plan_id: col_str(r, 1),
                command: col_str(r, 2).unwrap_or_default(),
                started_at: TimestampMicros(col_i64(r, 3).unwrap_or(0)),
                finished_at: col_i64(r, 4).map(TimestampMicros),
                status: col_str(r, 5).unwrap_or_default(),
                detail: col_str(r, 6),
            })
            .collect())
    }

    // ---- files -----------------------------------------------------------

    /// Upsert file rows. A row that already exists keeps its owner unless
    /// it was `source` (cutover owns the shared -> ducklake flip).
    pub async fn record_files(&mut self, files: &[FileRecord]) -> Result<()> {
        let now = TimestampMicros::now().0;
        let sql = format!(
            "INSERT INTO {{L:file}} AS f (table_name, path, kind, size, etag, source_format, ducklake_file_id, owner, plan_id, recorded_at) \
             VALUES ($1, $2, $3, $4, $5, $6, {}, $8, $9, $10) \
             ON CONFLICT (table_name, path) DO UPDATE SET kind = excluded.kind, size = excluded.size, \
             etag = excluded.etag, source_format = excluded.source_format, \
             ducklake_file_id = excluded.ducklake_file_id, plan_id = excluded.plan_id, \
             recorded_at = excluded.recorded_at, \
             owner = CASE WHEN f.owner = 'source' THEN excluded.owner ELSE f.owner END",
            ni(7)
        );
        let stmts = files
            .iter()
            .map(|f| {
                (
                    sql.clone(),
                    vec![
                        text(&f.table),
                        text(&f.path),
                        text(f.kind.as_str()),
                        SqlValue::Int(f.size as i64),
                        opt_text(f.etag.as_deref()),
                        opt_text(f.source_format.map(|s| s.to_string()).as_deref()),
                        opt_int(f.ducklake_file_id),
                        text(f.owner.as_str()),
                        opt_text(f.plan_id.as_deref()),
                        SqlValue::Int(now),
                    ],
                )
            })
            .collect();
        self.in_tx(stmts).await
    }

    pub async fn list_files(&mut self, table: Option<&str>) -> Result<Vec<FileRecord>> {
        let (filter, params) = match table {
            Some(t) => (" WHERE table_name = $1", vec![text(t)]),
            None => ("", vec![]),
        };
        let rows = self
            .query(
                &format!(
                    "SELECT table_name, path, kind, size, etag, source_format, ducklake_file_id, owner, plan_id \
                     FROM {{L:file}}{filter} ORDER BY table_name, kind, path"
                ),
                &params,
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| FileRecord {
                table: col_str(r, 0).unwrap_or_default(),
                path: col_str(r, 1).unwrap_or_default(),
                kind: if col_str(r, 2).as_deref() == Some("delete") {
                    FileKind::Delete
                } else {
                    FileKind::Data
                },
                size: col_i64(r, 3).unwrap_or(0).max(0) as u64,
                etag: col_str(r, 4),
                source_format: col_str(r, 5).and_then(|s| parse_format(&s)),
                ducklake_file_id: col_i64(r, 6),
                owner: col_str(r, 7).and_then(|s| Owner::parse(&s)).unwrap_or(Owner::Shared),
                plan_id: col_str(r, 8),
            })
            .collect())
    }

    /// Change the owner of every file of `table` currently owned by `from`.
    pub async fn set_owner(&mut self, table: &str, from: Owner, to: Owner) -> Result<u64> {
        self.exec(
            "UPDATE {L:file} SET owner = $1 WHERE table_name = $2 AND owner = $3",
            &[text(to.as_str()), text(table), text(from.as_str())],
        )
        .await
    }

    // ---- refs, dropped history, source ids, watermarks --------------------

    pub async fn record_refs(&mut self, refs: &[SourceRefRecord]) -> Result<()> {
        let now = TimestampMicros::now().0;
        let sql = format!(
            "INSERT INTO {{L:source_ref}} (table_name, ref_name, kind, source_id, ducklake_snapshot_id, status, detail, recorded_at) \
             VALUES ($1, $2, $3, $4, {}, $6, $7, $8) \
             ON CONFLICT (table_name, ref_name) DO UPDATE SET kind = excluded.kind, source_id = excluded.source_id, \
             ducklake_snapshot_id = excluded.ducklake_snapshot_id, status = excluded.status, \
             detail = excluded.detail, recorded_at = excluded.recorded_at",
            ni(5)
        );
        let stmts = refs
            .iter()
            .map(|r| {
                (
                    sql.clone(),
                    vec![
                        text(&r.table),
                        text(&r.ref_name),
                        text(ref_kind_str(r.kind)),
                        text(&r.source_id),
                        opt_int(r.ducklake_snapshot_id),
                        text(r.status.as_str()),
                        opt_text(r.detail.as_deref()),
                        SqlValue::Int(now),
                    ],
                )
            })
            .collect();
        self.in_tx(stmts).await
    }

    pub async fn list_refs(&mut self, table: Option<&str>) -> Result<Vec<SourceRefRecord>> {
        let (filter, params) = match table {
            Some(t) => (" WHERE table_name = $1", vec![text(t)]),
            None => ("", vec![]),
        };
        let rows = self
            .query(
                &format!(
                    "SELECT table_name, ref_name, kind, source_id, ducklake_snapshot_id, status, detail \
                     FROM {{L:source_ref}}{filter} ORDER BY table_name, ref_name"
                ),
                &params,
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| SourceRefRecord {
                table: col_str(r, 0).unwrap_or_default(),
                ref_name: col_str(r, 1).unwrap_or_default(),
                kind: parse_ref_kind(&col_str(r, 2).unwrap_or_default()),
                source_id: col_str(r, 3).unwrap_or_default(),
                ducklake_snapshot_id: col_i64(r, 4),
                status: RefStatus::parse(&col_str(r, 5).unwrap_or_default()),
                detail: col_str(r, 6),
            })
            .collect())
    }

    pub async fn record_dropped(&mut self, rows: &[DroppedRecord]) -> Result<()> {
        let now = TimestampMicros::now().0;
        let stmts = rows
            .iter()
            .map(|d| {
                (
                    "INSERT INTO {L:dropped_commit} (table_name, source_id, reason, recorded_at) VALUES ($1, $2, $3, $4) \
                     ON CONFLICT (table_name, source_id) DO UPDATE SET reason = excluded.reason, recorded_at = excluded.recorded_at"
                        .to_string(),
                    vec![text(&d.table), text(&d.source_id), text(&d.reason), SqlValue::Int(now)],
                )
            })
            .collect();
        self.in_tx(stmts).await
    }

    pub async fn list_dropped(&mut self, table: Option<&str>) -> Result<Vec<DroppedRecord>> {
        let (filter, params) = match table {
            Some(t) => (" WHERE table_name = $1", vec![text(t)]),
            None => ("", vec![]),
        };
        let rows = self
            .query(
                &format!(
                    "SELECT table_name, source_id, reason FROM {{L:dropped_commit}}{filter} ORDER BY table_name, source_id"
                ),
                &params,
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| DroppedRecord {
                table: col_str(r, 0).unwrap_or_default(),
                source_id: col_str(r, 1).unwrap_or_default(),
                reason: col_str(r, 2).unwrap_or_default(),
            })
            .collect())
    }

    pub async fn record_source_ids(&mut self, rows: &[SourceIdRecord]) -> Result<()> {
        let stmts = rows
            .iter()
            .map(|s| {
                (
                    "INSERT INTO {L:source_id_map} (table_name, source_id, ducklake_snapshot_id, plan_id, ordinal) \
                     VALUES ($1, $2, $3, $4, $5) \
                     ON CONFLICT (table_name, source_id, ducklake_snapshot_id) DO NOTHING"
                        .to_string(),
                    vec![
                        text(&s.table),
                        text(&s.source_id),
                        SqlValue::Int(s.ducklake_snapshot_id),
                        text(&s.plan_id),
                        SqlValue::Int(s.ordinal as i64),
                    ],
                )
            })
            .collect();
        self.in_tx(stmts).await
    }

    pub async fn source_ids(&mut self, table: &str) -> Result<Vec<SourceIdRecord>> {
        let rows = self
            .query(
                "SELECT table_name, source_id, ducklake_snapshot_id, plan_id, ordinal FROM {L:source_id_map} \
                 WHERE table_name = $1 ORDER BY ducklake_snapshot_id",
                &[text(table)],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| SourceIdRecord {
                table: col_str(r, 0).unwrap_or_default(),
                source_id: col_str(r, 1).unwrap_or_default(),
                ducklake_snapshot_id: col_i64(r, 2).unwrap_or(0),
                plan_id: col_str(r, 3).unwrap_or_default(),
                ordinal: col_i64(r, 4).unwrap_or(0).max(0) as u64,
            })
            .collect())
    }

    pub async fn set_watermark(
        &mut self,
        table: &str,
        source_id: &str,
        committed_at: Option<TimestampMicros>,
    ) -> Result<()> {
        self.exec(
            &format!(
                "INSERT INTO {{L:watermark}} (table_name, source_id, committed_at, updated_at) VALUES ($1, $2, {}, $4) \
                 ON CONFLICT (table_name) DO UPDATE SET source_id = excluded.source_id, \
                 committed_at = excluded.committed_at, updated_at = excluded.updated_at",
                ni(3)
            ),
            &[
                text(table),
                text(source_id),
                opt_int(committed_at.map(|t| t.0)),
                SqlValue::Int(TimestampMicros::now().0),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn watermark(&mut self, table: &str) -> Result<Option<Watermark>> {
        let rows = self
            .query(
                "SELECT table_name, source_id, committed_at, updated_at FROM {L:watermark} WHERE table_name = $1",
                &[text(table)],
            )
            .await?;
        Ok(rows.first().map(|r| Watermark {
            table: col_str(r, 0).unwrap_or_default(),
            source_id: col_str(r, 1).unwrap_or_default(),
            committed_at: col_i64(r, 2).map(TimestampMicros),
            updated_at: TimestampMicros(col_i64(r, 3).unwrap_or(0)),
        }))
    }

    // ---- field ids for id-less formats ----------------------------------

    /// Stable field ids for `paths` (dot-joined column paths) of the source
    /// table `table_key` (its location URL): paths seen before keep their
    /// id; new paths get ids above every id allocated for the table so far,
    /// in the order given. Re-plans of Hive/Hudi tables are thus stable.
    pub async fn allocate_field_ids(&mut self, table_key: &str, paths: &[String]) -> Result<BTreeMap<String, i64>> {
        self.backend.begin().await?;
        let res = self.allocate_inner(table_key, paths).await;
        match res {
            Ok(v) => {
                self.backend.commit().await?;
                Ok(v)
            }
            Err(e) => {
                let _ = self.backend.rollback().await;
                Err(e)
            }
        }
    }

    async fn allocate_inner(&mut self, table_key: &str, paths: &[String]) -> Result<BTreeMap<String, i64>> {
        let rows = self
            .query(
                "SELECT path, field_id FROM {L:field_id} WHERE table_key = $1",
                &[text(table_key)],
            )
            .await?;
        let mut known: BTreeMap<String, i64> = rows
            .iter()
            .filter_map(|r| Some((col_str(r, 0)?, col_i64(r, 1)?)))
            .collect();
        let mut next = known.values().copied().max().unwrap_or(0) + 1;
        let mut out = BTreeMap::new();
        for p in paths {
            let id = match known.get(p) {
                Some(id) => *id,
                None => {
                    let id = next;
                    next += 1;
                    self.exec(
                        "INSERT INTO {L:field_id} (table_key, path, field_id) VALUES ($1, $2, $3)",
                        &[text(table_key), text(p), SqlValue::Int(id)],
                    )
                    .await?;
                    known.insert(p.clone(), id);
                    id
                }
            };
            out.insert(p.clone(), id);
        }
        Ok(out)
    }

    // ---- validation ------------------------------------------------------

    pub async fn save_validation(&mut self, v: &ValidationRecord) -> Result<()> {
        self.exec(
            &format!(
                "INSERT INTO {{L:validation}} (run_id, table_name, validated_at, passed, source_watermark, source_committed_at, report_json) \
                 VALUES ($1, $2, $3, $4, $5, {}, $7) \
                 ON CONFLICT (run_id, table_name) DO UPDATE SET validated_at = excluded.validated_at, \
                 passed = excluded.passed, source_watermark = excluded.source_watermark, \
                 source_committed_at = excluded.source_committed_at, report_json = excluded.report_json",
                ni(6)
            ),
            &[
                text(&v.run_id),
                text(&v.table),
                SqlValue::Int(v.validated_at.0),
                SqlValue::Bool(v.passed),
                opt_text(v.source_watermark.as_deref()),
                opt_int(v.source_committed_at.map(|t| t.0)),
                text(v.report.to_string()),
            ],
        )
        .await?;
        Ok(())
    }

    /// The newest validation of `table` (the cutover freshness rule reads it).
    pub async fn latest_validation(&mut self, table: &str) -> Result<Option<ValidationRecord>> {
        let rows = self
            .query(
                "SELECT run_id, table_name, validated_at, passed, source_watermark, source_committed_at, report_json \
                 FROM {L:validation} WHERE table_name = $1 ORDER BY validated_at DESC LIMIT 1",
                &[text(table)],
            )
            .await?;
        rows.first()
            .map(|r| {
                Ok(ValidationRecord {
                    run_id: col_str(r, 0).unwrap_or_default(),
                    table: col_str(r, 1).unwrap_or_default(),
                    validated_at: TimestampMicros(col_i64(r, 2).unwrap_or(0)),
                    passed: r.get(3).and_then(SqlValue::as_bool).unwrap_or(false),
                    source_watermark: col_str(r, 4),
                    source_committed_at: col_i64(r, 5).map(TimestampMicros),
                    report: serde_json::from_str(&col_str(r, 6).unwrap_or_else(|| "null".into()))?,
                })
            })
            .transpose()
    }

    // ---- status ----------------------------------------------------------

    pub async fn summary(&mut self) -> Result<LedgerSummary> {
        let mut s = LedgerSummary::default();
        for r in self
            .query("SELECT status, COUNT(*) FROM {L:plan} GROUP BY status", &[])
            .await?
        {
            s.plans_by_status
                .insert(col_str(&r, 0).unwrap_or_default(), col_i64(&r, 1).unwrap_or(0) as u64);
        }
        for r in self
            .query("SELECT owner, COUNT(*) FROM {L:file} GROUP BY owner", &[])
            .await?
        {
            s.files_by_owner
                .insert(col_str(&r, 0).unwrap_or_default(), col_i64(&r, 1).unwrap_or(0) as u64);
        }
        let mut tables: BTreeMap<String, TableStatus> = BTreeMap::new();
        for r in self
            .query(
                "SELECT table_name, kind, COUNT(*) FROM {L:file} GROUP BY table_name, kind",
                &[],
            )
            .await?
        {
            let name = col_str(&r, 0).unwrap_or_default();
            let t = tables.entry(name.clone()).or_insert_with(|| TableStatus {
                table: name,
                ..Default::default()
            });
            let n = col_i64(&r, 2).unwrap_or(0) as u64;
            if col_str(&r, 1).as_deref() == Some("delete") {
                t.delete_files = n;
            } else {
                t.data_files = n;
            }
        }
        for r in self
            .query("SELECT table_name, source_id FROM {L:watermark}", &[])
            .await?
        {
            let name = col_str(&r, 0).unwrap_or_default();
            tables
                .entry(name.clone())
                .or_insert_with(|| TableStatus {
                    table: name,
                    ..Default::default()
                })
                .watermark = col_str(&r, 1);
        }
        let names: Vec<String> = tables.keys().cloned().collect();
        for name in names {
            if let Some(v) = self.latest_validation(&name).await? {
                let t = tables.get_mut(&name).expect("key exists");
                t.last_validation_passed = Some(v.passed);
                t.last_validated_at = Some(v.validated_at);
            }
        }
        s.tables = tables.into_values().collect();
        Ok(s)
    }
}

/// Ledger schema version 1. `{L:name}` is replaced by the qualified name.
const DDL_V1: &str = "
CREATE TABLE IF NOT EXISTS {L:meta} (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS {L:plan} (
    plan_id TEXT PRIMARY KEY,
    run_id TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    status TEXT NOT NULL,
    spec TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    tier1_json TEXT,
    summary_json TEXT
);
CREATE TABLE IF NOT EXISTS {L:run} (
    run_id TEXT PRIMARY KEY,
    plan_id TEXT,
    command TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    finished_at BIGINT,
    status TEXT NOT NULL,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS {L:file} (
    table_name TEXT NOT NULL,
    path TEXT NOT NULL,
    kind TEXT NOT NULL,
    size BIGINT NOT NULL,
    etag TEXT,
    source_format TEXT,
    ducklake_file_id BIGINT,
    owner TEXT NOT NULL,
    plan_id TEXT,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (table_name, path)
);
CREATE TABLE IF NOT EXISTS {L:source_ref} (
    table_name TEXT NOT NULL,
    ref_name TEXT NOT NULL,
    kind TEXT NOT NULL,
    source_id TEXT NOT NULL,
    ducklake_snapshot_id BIGINT,
    status TEXT NOT NULL,
    detail TEXT,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (table_name, ref_name)
);
CREATE TABLE IF NOT EXISTS {L:dropped_commit} (
    table_name TEXT NOT NULL,
    source_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    recorded_at BIGINT NOT NULL,
    PRIMARY KEY (table_name, source_id)
);
CREATE TABLE IF NOT EXISTS {L:source_id_map} (
    table_name TEXT NOT NULL,
    source_id TEXT NOT NULL,
    ducklake_snapshot_id BIGINT NOT NULL,
    plan_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL,
    PRIMARY KEY (table_name, source_id, ducklake_snapshot_id)
);
CREATE TABLE IF NOT EXISTS {L:watermark} (
    table_name TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    committed_at BIGINT,
    updated_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS {L:field_id} (
    table_key TEXT NOT NULL,
    path TEXT NOT NULL,
    field_id BIGINT NOT NULL,
    PRIMARY KEY (table_key, path)
);
CREATE TABLE IF NOT EXISTS {L:validation} (
    run_id TEXT NOT NULL,
    table_name TEXT NOT NULL,
    validated_at BIGINT NOT NULL,
    passed BOOLEAN NOT NULL,
    source_watermark TEXT,
    source_committed_at BIGINT,
    report_json TEXT NOT NULL,
    PRIMARY KEY (run_id, table_name)
);
";

#[cfg(test)]
mod tests;
