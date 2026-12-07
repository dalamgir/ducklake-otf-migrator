//! The executor: drives the DuckDB CLI with the DuckLake extension.

use crate::batch::{Batch, BatchLimits, BatchScope, DistinctValue, file_batches, relation_batches};
use crate::cli::{DuckDb, cell, cell_bool, cell_u64};
use crate::progress::{JsonFileProgress, ProgressStore, RewriteProgress, catalog_progress};
use crate::source::{RelationKind, SourceRelation};
use crate::sql::{self, LAKE, sql_str};
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{Route, TablePlan};
use dlm_model::table::RewriteReason;
use dlm_model::{DlmError, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub const AUTHOR: &str = "ducklake-migrate";
pub const DEFAULT_REFERENCE_PYTHON: &str = "/opt/dlm-venv/bin/python";

#[derive(Clone)]
pub struct RewriteConfig {
    pub duckdb_bin: PathBuf,
    /// Extra CLI arguments (`-unsigned` for locally built extensions).
    pub duckdb_args: Vec<String>,
    /// Per CLI invocation (one batch); the process is killed after it.
    pub timeout: Duration,
    /// DuckLake catalog: `sqlite:/path`, `postgres:dbname=...`, a DuckDB
    /// file; the `ducklake:` prefix is optional.
    pub catalog: String,
    /// DuckLake DATA_PATH. Rewrite output goes under it, so it's
    /// DuckLake-owned from birth.
    pub data_path: String,
    pub metadata_schema: Option<String>,
    /// Run first in every session (CREATE SECRET, LOAD, SET ...).
    pub setup_sql: Vec<String>,
    pub author: String,
    pub run_id: uuid::Uuid,
    pub limits: BatchLimits,
    /// Staged Parquet goes to `<staging_dir>/<table_uuid>/`.
    pub staging_dir: PathBuf,
    /// Keep staged files after a completed rewrite.
    pub keep_staged: bool,
    pub reference_python: PathBuf,
    pub reference_script: PathBuf,
    /// Set the table option `data_inlining_row_limit = 0` so every batch
    /// lands in Parquet files (which the ledger tracks) rather than inlined
    /// catalog rows.
    pub disable_inlining: bool,
    pub progress: Arc<dyn ProgressStore>,
}

impl std::fmt::Debug for RewriteConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The catalog string may hold a password: never print it.
        f.debug_struct("RewriteConfig")
            .field("duckdb_bin", &self.duckdb_bin)
            .field("data_path", &self.data_path)
            .field("limits", &self.limits)
            .field("staging_dir", &self.staging_dir)
            .field("progress", &self.progress)
            .finish_non_exhaustive()
    }
}

impl RewriteConfig {
    /// Defaults: progress as JSON files under `<staging_dir>/progress`,
    /// reference reader from `DLM_REFERENCE_PYTHON` / `DLM_REFERENCE_READER`
    /// (defaults `/opt/dlm-venv/bin/python`, `scripts/reference_reader.py`).
    pub fn new(
        duckdb_bin: impl Into<PathBuf>,
        catalog: impl Into<String>,
        data_path: impl Into<String>,
        staging_dir: impl Into<PathBuf>,
    ) -> Self {
        let staging_dir = staging_dir.into();
        let env = |k: &str, d: &str| {
            std::env::var(k)
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| d.to_string())
        };
        RewriteConfig {
            duckdb_bin: duckdb_bin.into(),
            duckdb_args: vec![],
            timeout: Duration::from_secs(6 * 3600),
            catalog: catalog.into(),
            data_path: data_path.into(),
            metadata_schema: None,
            setup_sql: vec![],
            author: AUTHOR.into(),
            run_id: uuid::Uuid::new_v4(),
            limits: BatchLimits::default(),
            progress: Arc::new(JsonFileProgress::new(staging_dir.join("progress"))),
            staging_dir,
            keep_staged: false,
            reference_python: env("DLM_REFERENCE_PYTHON", DEFAULT_REFERENCE_PYTHON).into(),
            reference_script: env("DLM_REFERENCE_READER", "scripts/reference_reader.py").into(),
            disable_inlining: true,
        }
    }

    fn duckdb(&self) -> DuckDb {
        DuckDb {
            bin: self.duckdb_bin.clone(),
            timeout: self.timeout,
            extra_args: self.duckdb_args.clone(),
        }
    }
}

/// Who may delete a file (the ledger's `owner`). Rewrite output is always
/// DuckLake's: it was written by the extension under DATA_PATH.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileOwner {
    Ducklake,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WrittenFile {
    pub path: ObjectUrl,
    pub size: u64,
    pub footer_size: Option<u64>,
    pub owner: FileOwner,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RewriteReport {
    pub target: String,
    pub table_uuid: uuid::Uuid,
    pub reason: RewriteReason,
    pub source: String,
    /// `SET PARTITIONED BY` keys applied.
    pub partition_keys: Vec<String>,
    pub batches_total: usize,
    pub batches_run: usize,
    /// Already committed by an earlier run.
    pub batches_skipped: usize,
    pub resumed: bool,
    /// Rows in the DuckLake table after the rewrite.
    pub rows: u64,
    /// Every live data file of the table (all written by the extension).
    pub files: Vec<WrittenFile>,
    /// A rewrite never carries rows masked by deletes or columns dropped in
    /// the source, so GDPR-scope tables are purged by construction.
    pub soft_deleted_data_purged: bool,
    pub warnings: Vec<String>,
    pub started_at: TimestampMicros,
    pub finished_at: TimestampMicros,
}

/// `commit_extra_info` for a rewrite snapshot: the direct writer's keys
/// (`format, table, target, source_id, ref, policy, run_id`) plus a
/// `rewrite` object that makes the catalog itself the resume record.
pub fn extra_info(
    cfg_run_id: uuid::Uuid,
    table: &TablePlan,
    source: &SourceRelation,
    limits: &BatchLimits,
    batch: Option<&Batch>,
) -> serde_json::Value {
    let reason = match &table.route {
        Route::Rewrite(r) => r.to_string(),
        other => format!("{other:?}"),
    };
    let mut rw = serde_json::json!({
        "table_uuid": table.table_uuid.to_string(),
        "reason": reason,
        "source_relation": source.label(),
    });
    match batch {
        None => {
            rw["phase"] = "create".into();
            rw["limits"] = serde_json::to_value(limits).unwrap_or_default();
        }
        Some(b) => {
            rw["phase"] = "batch".into();
            rw["batch"] = b.key.clone().into();
            rw["batch_index"] = b.index.into();
            rw["batches"] = b.of.into();
            rw["partition"] = b.label.clone().into();
        }
    }
    serde_json::json!({
        "format": table.source_format.to_string(),
        "table": table.source.ident.to_string(),
        "target": format!("{}.{}", table.target_schema, table.target_table),
        "source_id": table.source_watermark.clone().unwrap_or_else(|| "unknown".into()),
        "ref": "main",
        "policy": "latest",
        "run_id": cfg_run_id.to_string(),
        "rewrite": rw,
    })
}

struct Session {
    db: DuckDb,
    prelude: String,
}

impl Session {
    async fn run(&self, body: &str) -> Result<String> {
        self.db.run(&format!("{}{body}", self.prelude)).await
    }
    async fn query(&self, body: &str) -> Result<Vec<crate::cli::JsonRow>> {
        self.db.query(&format!("{}{body}", self.prelude)).await
    }
}

fn prelude(cfg: &RewriteConfig, source: &SourceRelation) -> String {
    let mut s = String::new();
    for l in cfg.setup_sql.iter().chain(sql::source_setup(source).iter()) {
        let l = l.trim_end();
        s.push_str(l);
        if !l.ends_with(';') {
            s.push(';');
        }
        s.push('\n');
    }
    // Implicit TIMESTAMP -> TIMESTAMPTZ casts read the session zone.
    s.push_str("SET TimeZone = 'UTC';\n");
    s.push_str(&sql::attach_sql(
        &cfg.catalog,
        &cfg.data_path,
        cfg.metadata_schema.as_deref(),
    ));
    s.push('\n');
    s
}

/// Rewrite one table into DuckLake through the extension.
///
/// Idempotent and resumable: committed batches (from the progress store or
/// the catalog's commit_extra_info) are skipped. Refuses a target table that
/// exists but wasn't created by a rewrite of this `table_uuid`. Never writes
/// to the source: every source access is a DuckDB read function or the
/// reference reader writing into `staging_dir`.
pub async fn rewrite_table(cfg: &RewriteConfig, table: &TablePlan, source: &SourceRelation) -> Result<RewriteReport> {
    let started_at = TimestampMicros::now();
    let reason = match &table.route {
        Route::Rewrite(r) => r.clone(),
        other => {
            return Err(DlmError::Config(format!(
                "{}.{} is routed {other:?}, not Rewrite",
                table.target_schema, table.target_table
            )));
        }
    };
    for c in &table.columns {
        sql::column_type(c)?;
    }
    let target = format!("{}.{}", table.target_schema, table.target_table);
    let mut warnings = vec![];
    let (partition_keys, pw) = sql::partition_keys(table);
    warnings.extend(pw);

    let s = Session {
        db: cfg.duckdb(),
        prelude: prelude(cfg, source),
    };

    // What already happened: progress store + catalog.
    let stored = cfg.progress.load(table.table_uuid).await?;
    let state = s
        .query(&format!(
            "SELECT
               (SELECT count(*) FROM duckdb_tables() WHERE database_name = {db}
                  AND schema_name = {sch} AND table_name = {tbl}) > 0 AS table_exists,
               (SELECT list(commit_extra_info) FROM {LAKE}.snapshots()
                  WHERE commit_extra_info LIKE {pat}) AS infos;",
            db = sql_str(LAKE),
            sch = sql_str(&table.target_schema),
            tbl = sql_str(&table.target_table),
            pat = sql_str(&format!("%{}%", table.table_uuid)),
        ))
        .await?;
    let row = state
        .first()
        .ok_or_else(|| DlmError::Catalog("empty catalog state query".into()))?;
    let exists = cell_bool(row, "table_exists");
    let infos: Vec<String> = match row.get("infos") {
        Some(serde_json::Value::Array(a)) => a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect(),
        _ => vec![],
    };
    let cat = catalog_progress(table.table_uuid, infos.iter().map(String::as_str))?;
    if exists && !cat.created {
        return Err(DlmError::Config(format!(
            "target table {target} already exists and was not created by a rewrite of table {}; \
             the rewrite never overwrites or drops tables",
            table.table_uuid
        )));
    }
    if !exists && cat.created {
        return Err(DlmError::Config(format!(
            "a rewrite created {target} earlier but the table is gone; clear its progress before retrying"
        )));
    }
    let limits = cat.limits.or(stored.as_ref().map(|p| p.limits)).unwrap_or(cfg.limits);
    let mut progress = stored
        .clone()
        .filter(|p| p.created || cat.created)
        .unwrap_or_else(|| RewriteProgress::new(table.table_uuid, target.clone(), limits));
    progress.limits = limits;
    progress.created = cat.created;
    progress.done_batches.extend(cat.done_batches.iter().cloned());
    if !cat.created {
        // Nothing of an older attempt is in the catalog: start over.
        progress.done_batches.clear();
        progress.complete = false;
    }
    let resumed = cat.created;

    // Staging (reference reader) for formats DuckDB can't read here.
    let staged = stage_if_needed(cfg, table, source).await?;
    let staged_str = staged.as_ref().map(|p| p.display().to_string());

    // Batches.
    let batches = match source.files() {
        Some(files) => {
            if files.is_empty() {
                vec![]
            } else {
                file_batches(files, &limits)
            }
        }
        None => {
            let cols = source
                .batch_by
                .clone()
                .unwrap_or_else(|| sql::identity_partition_columns(table));
            if cols.is_empty() {
                relation_batches(&[], &[])
            } else {
                let rel = sql::relation_sql(source, &BatchScope::All, staged_str.as_deref())?;
                let rows = s.query(&format!("{};", sql::distinct_values_sql(&rel, &cols))).await?;
                let vals: Vec<Vec<DistinctValue>> = rows
                    .iter()
                    .map(|r| {
                        (0..cols.len())
                            .map(|i| DistinctValue {
                                text: if cell_bool(r, &format!("n{i}")) {
                                    None
                                } else {
                                    Some(cell(r, &format!("v{i}")).unwrap_or_default())
                                },
                            })
                            .collect()
                    })
                    .collect();
                relation_batches(&cols, &vals)
            }
        }
    };
    let planned: std::collections::BTreeSet<&str> = batches.iter().map(|b| b.key.as_str()).collect();
    let unknown: Vec<&String> = progress
        .done_batches
        .iter()
        .filter(|k| !planned.contains(k.as_str()))
        .collect();
    if !unknown.is_empty() {
        return Err(DlmError::Drift(format!(
            "{target}: committed rewrite batches {unknown:?} don't match the source any more; \
             the source changed since the rewrite started"
        )));
    }

    // Create.
    if !progress.created {
        let extra = extra_info(cfg.run_id, table, source, &limits, None);
        s.run(&sql::create_table_sql(table, &cfg.author, &extra)?).await?;
        progress.created = true;
        progress.updated_at = TimestampMicros::now();
        cfg.progress.save(&progress).await?;
    }
    if let Some(o) = sql::options_sql(table, cfg.disable_inlining) {
        s.run(&o).await?;
    }

    // Batches.
    let mut run = 0usize;
    let mut skipped = 0usize;
    let mut relation_cols: Option<Vec<String>> = None;
    for b in &batches {
        if progress.done_batches.contains(&b.key) {
            skipped += 1;
            continue;
        }
        let extra = extra_info(cfg.run_id, table, source, &limits, Some(b));
        let attempt = async {
            // Which planned columns this batch's source actually has (files
            // written before a column was added lack it: typed NULL instead).
            let available = match (&b.scope, &relation_cols) {
                (BatchScope::Files(_), _) | (_, None) => {
                    let rel = sql::relation_sql(source, &b.scope, staged_str.as_deref())?;
                    describe(&s, &rel).await?
                }
                (_, Some(c)) => c.clone(),
            };
            let txn = sql::insert_batch_sql(
                table,
                source,
                b,
                staged_str.as_deref(),
                Some(&available),
                &cfg.author,
                &extra,
            )?;
            s.run(&txn).await?;
            Ok::<_, DlmError>(available)
        };
        let available = attempt.await.map_err(|e| {
            DlmError::Other(format!(
                "{target}: rewrite batch {}/{} ({}) failed; committed batches are kept and a rerun resumes: {e}",
                b.index + 1,
                b.of,
                b.label
            ))
        })?;
        if !matches!(b.scope, BatchScope::Files(_)) {
            relation_cols = Some(available);
        }
        run += 1;
        progress.done_batches.insert(b.key.clone());
        progress.updated_at = TimestampMicros::now();
        cfg.progress.save(&progress).await?;
        tracing::info!(target = %target, batch = b.index + 1, of = b.of, label = %b.label, "rewrite batch committed");
    }

    // Result: rows and files.
    let rows = s
        .query(&format!("SELECT count(*) AS n FROM {};", sql::table_ref(table)))
        .await?
        .first()
        .and_then(|r| cell_u64(r, "n"))
        .unwrap_or(0);
    let files = s
        .query(&format!(
            "SELECT data_file, data_file_size_bytes, data_file_footer_size FROM ducklake_list_files({}, {}, schema => {});",
            sql_str(LAKE),
            sql_str(&table.target_table),
            sql_str(&table.target_schema)
        ))
        .await?
        .iter()
        .filter_map(|r| {
            let p = cell(r, "data_file")?;
            Some(WrittenFile {
                path: ObjectUrl::parse(&p).ok()?,
                size: cell_u64(r, "data_file_size_bytes").unwrap_or(0),
                footer_size: cell_u64(r, "data_file_footer_size"),
                owner: FileOwner::Ducklake,
            })
        })
        .collect();

    progress.complete = true;
    progress.updated_at = TimestampMicros::now();
    cfg.progress.save(&progress).await?;
    if let Some(p) = &staged {
        if !cfg.keep_staged {
            if let Some(dir) = p.parent() {
                let _ = tokio::fs::remove_dir_all(dir).await;
            }
        }
    }

    Ok(RewriteReport {
        target,
        table_uuid: table.table_uuid,
        reason,
        source: source.label(),
        partition_keys,
        batches_total: batches.len(),
        batches_run: run,
        batches_skipped: skipped,
        resumed,
        rows,
        files,
        soft_deleted_data_purged: true,
        warnings,
        started_at,
        finished_at: TimestampMicros::now(),
    })
}

async fn describe(s: &Session, relation: &str) -> Result<Vec<String>> {
    let rows = s
        .query(&format!("DESCRIBE SELECT * FROM {relation} AS {};", sql::SRC))
        .await?;
    Ok(rows.iter().filter_map(|r| cell(r, "column_name")).collect())
}

/// Materialise a `Staged` source with the reference reader into
/// `<staging_dir>/<table_uuid>/stage.parquet` (written to a temp name and
/// renamed, so a crash never leaves a half file that looks complete).
async fn stage_if_needed(cfg: &RewriteConfig, table: &TablePlan, source: &SourceRelation) -> Result<Option<PathBuf>> {
    let RelationKind::Staged {
        format,
        location,
        metadata,
        partitions,
    } = &source.kind
    else {
        return Ok(None);
    };
    let dir = cfg.staging_dir.join(table.table_uuid.to_string());
    let out = dir.join("stage.parquet");
    if out.exists() {
        return Ok(Some(out));
    }
    tokio::fs::create_dir_all(&dir).await?;
    let tmp = dir.join("stage.tmp.parquet");
    run_reference_reader(cfg, format, location, metadata.as_deref(), partitions.as_deref(), &tmp).await?;
    tokio::fs::rename(&tmp, &out).await?;
    Ok(Some(out))
}

async fn run_reference_reader(
    cfg: &RewriteConfig,
    format: &str,
    location: &str,
    metadata: Option<&str>,
    partitions: Option<&str>,
    out: &Path,
) -> Result<()> {
    let mut cmd = tokio::process::Command::new(&cfg.reference_python);
    cmd.arg("-I")
        .arg(&cfg.reference_script)
        .args(["--format", format, "--location", location]);
    if let Some(m) = metadata {
        cmd.args(["--metadata", m]);
    }
    if let Some(p) = partitions {
        cmd.args(["--partitions", p]);
    }
    cmd.arg("--out").arg(out).kill_on_drop(true);
    let res = tokio::time::timeout(cfg.timeout, cmd.output())
        .await
        .map_err(|_| DlmError::Other("reference reader timed out".into()))?
        .map_err(|e| {
            DlmError::Config(format!(
                "cannot run reference reader {}: {e}",
                cfg.reference_python.display()
            ))
        })?;
    if !res.status.success() {
        let err = String::from_utf8_lossy(&res.stderr);
        return Err(if res.status.code() == Some(2) {
            DlmError::Unsupported(format!("reference reader: {}", err.trim()))
        } else {
            DlmError::Other(format!("reference reader failed ({}): {}", res.status, err.trim()))
        });
    }
    Ok(())
}
