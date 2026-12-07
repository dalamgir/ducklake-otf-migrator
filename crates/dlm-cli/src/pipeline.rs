//! The four phases (design: "Architecture overview"): discover, plan, apply,
//! validate. Each writes its output to the ledger, so a run can stop after
//! plan for review and resume after a crash.

use crate::args::ReaderChoice;
use crate::config::{CatalogSettings, TableSpec};
use anyhow::{Context, Result, anyhow, bail};
use dlm_deletes::DuckLakeDeleteWriter;
use dlm_ducklake::backend::SqlValue;
use dlm_ducklake::{ApplyOptions, ApplyReport, CatalogConfig, CatalogConnection};
use dlm_ledger::{
    DroppedRecord, FileKind, FileRecord, Ledger, Owner, PlanStatus, RefStatus, SourceIdRecord, SourceRefRecord,
    ValidationRecord,
};
use dlm_model::caps::CatalogCaps;
use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{CatalogUsage, MigrationPlan, Route, TableKey, TablePlan};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::table::{FileFormat, RefKind, SourceFormat, SourceTable};
use dlm_planner::{PlannerInput, PlannerOptions};
use dlm_storage::Storage;
use dlm_validate::tier3::{ParityConfig, ReferenceReader};
use dlm_validate::{
    LakeTarget, TableExpectation, TableReport, Tier, Tier1Options, Tier2Options, TierReport, ValidationReport,
};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What every phase needs.
pub struct Ctx {
    pub storage: Arc<Storage>,
    pub settings: CatalogSettings,
}

impl Ctx {
    pub fn catalog_config(&self) -> Result<CatalogConfig> {
        CatalogConfig::parse(self.settings.catalog_url()?, self.settings.metadata_schema.as_deref())
            .map_err(|e| anyhow!("{e}"))
    }

    pub async fn ledger(&self) -> Result<Ledger> {
        let cfg = self.catalog_config()?;
        if let dlm_ducklake::CatalogUrl::Sqlite { path } = &cfg.url
            && let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        Ledger::open(&cfg, self.settings.ledger_schema.as_deref())
            .await
            .map_err(|e| anyhow!("opening the migration ledger: {e}"))
    }

    /// The catalog connection, or `None` if no DuckLake catalog exists yet.
    pub async fn catalog(&self) -> Result<Option<CatalogConnection>> {
        let cfg = self.catalog_config()?;
        if let dlm_ducklake::CatalogUrl::Sqlite { path } = &cfg.url
            && !path.exists()
        {
            return Ok(None);
        }
        let mut backend = cfg.open_backend().await.map_err(|e| anyhow!("{e}"))?;
        if backend
            .table_columns("ducklake_metadata")
            .await
            .map_err(|e| anyhow!("{e}"))?
            .is_empty()
        {
            return Ok(None);
        }
        drop(backend);
        Ok(Some(CatalogConnection::open(cfg).await.map_err(|e| anyhow!("{e}"))?))
    }
}

// ---------------------------------------------------------------- plan ----

#[derive(Debug, Clone)]
pub struct PlanSettings {
    pub history: HistoryPolicy,
    pub caps: CatalogCaps,
    pub check_files: bool,
    pub footer_concurrency: usize,
    pub skip_stats_columns: Vec<String>,
    pub rollback_window: Option<String>,
}

/// Per-table line of the plan summary.
#[derive(Debug, Clone, Serialize)]
pub struct TableSummary {
    pub source: String,
    pub target: String,
    pub format: String,
    pub route: String,
    pub route_reason: Option<String>,
    pub files: u64,
    pub bytes: u64,
    pub records: u64,
    pub deletes: u64,
    pub snapshots: u64,
    pub blockers: Vec<String>,
    pub tier1: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CapHeadroom {
    pub cap: String,
    pub after: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanSummary {
    pub plan_id: String,
    pub status: String,
    pub spec: String,
    pub data_path: String,
    pub catalog_exists: bool,
    pub tables: Vec<TableSummary>,
    pub snapshots: u64,
    pub files: u64,
    pub warnings: Vec<String>,
    pub dropped_history: u64,
    pub caps: Vec<CapHeadroom>,
}

pub struct PlanOutcome {
    pub plan: MigrationPlan,
    pub tier1: BTreeMap<String, TierReport>,
    pub status: PlanStatus,
    pub summary: PlanSummary,
}

impl PlanOutcome {
    /// Tables refused outright (route `Refuse`).
    pub fn refused(&self) -> Vec<&TablePlan> {
        self.plan
            .tables
            .iter()
            .filter(|t| matches!(t.route, Route::Refuse(_) | Route::Rewrite(_)))
            .collect()
    }
}

fn reader_for(storage: &Arc<Storage>, format: SourceFormat) -> Result<Box<dyn SourceReader>> {
    match format {
        #[cfg(feature = "iceberg")]
        SourceFormat::Iceberg => Ok(Box::new(dlm_source_iceberg::IcebergReader::new(storage.clone()))),
        #[cfg(feature = "delta")]
        SourceFormat::Delta => Ok(Box::new(dlm_source_delta::DeltaReader::new(storage.clone()))),
        other => {
            let _ = storage;
            bail!(
                "no {other} reader in this build (the {other} reader arrives in a later milestone or is disabled by cargo features)"
            )
        }
    }
}

/// Load one source table, resolve its position-delete files and read the
/// footers of its live data files.
async fn load_table(ctx: &Ctx, spec: &TableSpec, opts: &PlanSettings, notes: &mut Vec<String>) -> Result<PlannerInput> {
    let format = spec.format.unwrap_or(spec.locator.format);
    let reader = reader_for(&ctx.storage, format)?;
    let load = LoadOptions {
        history: opts.history.clone(),
        check_files: opts.check_files,
        ..Default::default()
    };
    let mut table = reader
        .load(&spec.locator, &load)
        .await
        .map_err(|e| anyhow!("loading {} table {}: {e}", format, spec.source_name()))?;
    let rr = dlm_deletes::resolve_position_files(&ctx.storage, &mut table)
        .await
        .map_err(|e| anyhow!("resolving position deletes of {}: {e}", spec.source_name()))?;
    if rr.dropped_positions > 0 {
        // Iceberg allows deletes against files that are no longer live; they
        // delete nothing.
        tracing::info!(
            table = %spec.source_name(),
            positions = rr.dropped_positions,
            "delete positions target files that are no longer live; dropped"
        );
    }
    let urls: Vec<ObjectUrl> = table
        .commits
        .iter()
        .flat_map(|c| &c.files_added)
        .filter(|f| f.format == FileFormat::Parquet)
        .map(|f| f.key.clone())
        .collect();
    let mut footers: HashMap<ObjectUrl, FooterInfo> = HashMap::with_capacity(urls.len());
    for (url, r) in dlm_parquet::read_footers(&ctx.storage, &urls, opts.footer_concurrency.max(1)).await {
        match r {
            Ok(f) => {
                footers.insert(url, f);
            }
            Err(e) => notes.push(format!("{}: footer of {url}: {e}", spec.source_name())),
        }
    }
    tracing::info!(
        table = %spec.source_name(),
        files = urls.len(),
        position_files_read = rr.files_read,
        "loaded source table"
    );
    Ok(PlannerInput {
        table,
        footers,
        target_schema: spec.target_schema.clone(),
        target_table: spec.target_table.clone(),
    })
}

/// Plan the migration of `tables`.
pub async fn plan(ctx: &Ctx, tables: &[TableSpec], opts: &PlanSettings) -> Result<PlanOutcome> {
    if tables.is_empty() {
        bail!("no tables to plan: pass --table or list [[tables]] in the config file");
    }
    let mut tables = tables.to_vec();
    crate::discover::resolve_formats(&ctx.storage, &mut tables).await?;

    // Target catalog: what it holds and what it can express.
    let catalog = ctx.catalog().await?;
    let catalog_exists = catalog.is_some();
    let (usage, spec, data_path) = match catalog {
        Some(mut conn) => {
            let spec = conn.spec();
            if let Some(want) = ctx.settings.spec
                && want != spec
            {
                bail!("--spec {want} was requested but the catalog is at DuckLake spec {spec}");
            }
            let usage = dlm_ducklake::catalog_usage(&mut conn)
                .await
                .map_err(|e| anyhow!("{e}"))?;
            let dp = if conn.data_path().is_empty() {
                ctx.settings
                    .data_path
                    .clone()
                    .ok_or_else(|| anyhow!("the catalog has no data_path; pass --data-path"))?
            } else {
                if let Some(given) = &ctx.settings.data_path
                    && dlm_ducklake::bootstrap::normalize_data_path(given).ok().as_deref() != Some(conn.data_path())
                {
                    tracing::warn!(given = %given, catalog = %conn.data_path(), "--data-path differs from the catalog's DATA_PATH; using the catalog's");
                }
                conn.data_path().to_string()
            };
            (usage, spec, dp)
        }
        None => {
            let dp = ctx.settings.data_path.clone().ok_or_else(|| {
                anyhow!("the catalog does not exist yet; pass --data-path (DuckLake DATA_PATH) so apply can create it")
            })?;
            (CatalogUsage::default(), ctx.settings.spec.unwrap_or_default(), dp)
        }
    };
    let data_path = crate::config::object_url(&data_path)?.as_dir();
    let features = dlm_ducklake::target_features(spec);

    // Sources.
    let mut notes = Vec::new();
    let mut inputs = Vec::with_capacity(tables.len());
    for t in &tables {
        inputs.push(load_table(ctx, t, opts, &mut notes).await?);
    }
    let sources: HashMap<(String, String), SourceTable> = inputs
        .iter()
        .map(|i| ((i.target_schema.clone(), i.target_table.clone()), i.table.clone()))
        .collect();

    let run_id = uuid::Uuid::new_v4();
    let mut popts = PlannerOptions::new(data_path.clone(), run_id);
    popts.caps = opts.caps.clone();
    popts.history = opts.history.clone();
    // apply creates the milestone-0 indexes (prepare_catalog) before it
    // writes, and refuses to write without them.
    popts.allow_missing_indexes = true;
    if !opts.skip_stats_columns.is_empty() {
        popts.skip_stats_columns = Some(opts.skip_stats_columns.clone());
    }
    if let Some(w) = &opts.rollback_window {
        popts.rollback_window = w.clone();
    }
    let mut plan = dlm_planner::plan(inputs, &features, &usage, &popts).map_err(|e| anyhow!("planning: {e}"))?;
    plan.report.warnings.extend(notes);
    if !catalog_exists {
        plan.report
            .warnings
            .push("the catalog does not exist yet; apply will create it".into());
    } else if !usage.has_catalog_indexes {
        plan.report
            .warnings
            .push("the catalog lacks the milestone-0 indexes; apply will create them".into());
    }

    // Tier 1.
    let arities = dlm_validate::tier1::spec_arities(plan.tables.iter().filter_map(|t| {
        sources
            .get(&(t.target_schema.clone(), t.target_table.clone()))
            .map(|s| (t.key, s))
    }));
    let t1opts = Tier1Options {
        source_spec_arity: arities,
        ..Default::default()
    };
    let tier1 = dlm_validate::check_plan(&ctx.storage, &plan, &t1opts).await;
    let tier1_ok = plan
        .tables
        .iter()
        .filter(|t| t.route == Route::MetadataOnly)
        .all(|t| tier1.get(&target_name(t)).is_none_or(|r| r.passed()));
    let status = if tier1_ok {
        PlanStatus::Planned
    } else {
        PlanStatus::Blocked
    };
    let summary = summarize(&plan, &tier1, status, &usage, catalog_exists);

    // Ledger.
    let mut ledger = ctx.ledger().await?;
    let tier1_json = serde_json::to_value(&tier1)?;
    let summary_json = serde_json::to_value(&summary)?;
    ledger
        .save_plan(
            &plan,
            Some(&run_id.to_string()),
            status,
            Some(&tier1_json),
            Some(&summary_json),
        )
        .await
        .map_err(|e| anyhow!("storing the plan: {e}"))?;
    let mut dropped = Vec::new();
    for (key, d) in &plan.report.dropped_history {
        dropped.push(DroppedRecord {
            table: target_name(plan.table(*key)),
            source_id: d.source_id.clone(),
            reason: d.reason.clone(),
        });
    }
    ledger.record_dropped(&dropped).await.map_err(|e| anyhow!("{e}"))?;

    Ok(PlanOutcome {
        plan,
        tier1,
        status,
        summary,
    })
}

pub fn target_name(t: &TablePlan) -> String {
    format!("{}.{}", t.target_schema, t.target_table)
}

fn route_str(r: &Route) -> (String, Option<String>) {
    match r {
        Route::MetadataOnly => ("metadata_only".into(), None),
        Route::Rewrite(why) => ("rewrite".into(), Some(why.to_string())),
        Route::Refuse(why) => ("refuse".into(), Some(why.clone())),
    }
}

pub fn summarize(
    plan: &MigrationPlan,
    tier1: &BTreeMap<String, TierReport>,
    status: PlanStatus,
    usage: &CatalogUsage,
    catalog_exists: bool,
) -> PlanSummary {
    let mut per: BTreeMap<TableKey, TableSummary> = BTreeMap::new();
    for t in &plan.tables {
        let (route, route_reason) = route_str(&t.route);
        let name = target_name(t);
        per.insert(
            t.key,
            TableSummary {
                source: t.source.ident.to_string(),
                target: name.clone(),
                format: t.source_format.to_string(),
                route,
                route_reason,
                files: 0,
                bytes: 0,
                records: 0,
                deletes: 0,
                snapshots: 0,
                blockers: vec![],
                tier1: match tier1.get(&name) {
                    Some(r) if r.passed() => "pass".into(),
                    Some(_) => "FAIL".into(),
                    None => "not run".into(),
                },
            },
        );
    }
    for (k, b) in &plan.report.blockers {
        if let Some(s) = per.get_mut(k) {
            s.blockers.push(format!("{:?}: {}", b.kind, b.detail));
        }
    }
    for s in &plan.snapshots {
        for c in &s.changes {
            if let Some(t) = per.get_mut(&c.table) {
                t.snapshots += 1;
                t.files += c.files_added.len() as u64;
                t.bytes += c.files_added.iter().map(|f| f.file.size).sum::<u64>();
                t.records += c.files_added.iter().map(|f| f.file.record_count).sum::<u64>();
                t.deletes += c.deletes.len() as u64;
            }
        }
    }
    let files = plan.file_count() as u64;
    let mut caps = vec![
        CapHeadroom {
            cap: "max_snapshots".into(),
            after: usage.snapshots + plan.snapshots.len() as u64,
            limit: plan.caps.max_snapshots,
        },
        CapHeadroom {
            cap: "max_data_file_rows".into(),
            after: usage.data_file_rows + files,
            limit: plan.caps.max_data_file_rows,
        },
    ];
    if let Some(max) = per.values().map(|t| t.files).max() {
        caps.push(CapHeadroom {
            cap: "max_live_files_per_table".into(),
            after: max,
            limit: plan.caps.max_live_files_per_table,
        });
    }
    PlanSummary {
        plan_id: plan.plan_id.to_string(),
        status: status.as_str().into(),
        spec: plan.spec.to_string(),
        data_path: plan.data_path.to_string(),
        catalog_exists,
        tables: per.into_values().collect(),
        snapshots: plan.snapshots.len() as u64,
        files,
        warnings: plan.report.warnings.clone(),
        dropped_history: plan.report.dropped_history.len() as u64,
        caps,
    }
}

// --------------------------------------------------------------- apply ----

#[derive(Debug, Clone, Default)]
pub struct ApplySettings {
    pub duckdb_bin: Option<PathBuf>,
    pub bootstrap_ddl: bool,
    pub force: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApplySummary {
    pub plan_id: String,
    pub run_id: String,
    pub bootstrapped: bool,
    pub indexes_created: Vec<String>,
    pub committed: u64,
    pub skipped: u64,
    pub retries: u32,
    pub table_ids: BTreeMap<String, i64>,
    pub files_recorded: u64,
    pub warnings: Vec<String>,
}

/// Read a plan from a file path or the ledger.
pub async fn load_plan(ctx: &Ctx, plan_ref: &str) -> Result<(MigrationPlan, Option<PlanStatus>)> {
    let p = Path::new(plan_ref);
    if p.exists() {
        let text = std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
        let plan: MigrationPlan = serde_json::from_str(&text).with_context(|| format!("parsing {}", p.display()))?;
        let status = match ctx.ledger().await {
            Ok(mut l) => l
                .load_plan(&plan.plan_id.to_string())
                .await
                .ok()
                .flatten()
                .map(|s| s.status),
            Err(_) => None,
        };
        return Ok((plan, status));
    }
    if uuid::Uuid::parse_str(plan_ref).is_err() {
        bail!("--plan '{plan_ref}' is neither an existing file nor a plan id");
    }
    let mut l = ctx.ledger().await?;
    let stored = l
        .load_plan(plan_ref)
        .await
        .map_err(|e| anyhow!("{e}"))?
        .ok_or_else(|| anyhow!("no plan {plan_ref} in the ledger"))?;
    Ok((stored.plan, Some(stored.status)))
}

/// Create the catalog if it does not exist yet.
async fn ensure_catalog(ctx: &Ctx, plan: &MigrationPlan, opts: &ApplySettings) -> Result<bool> {
    if ctx.catalog().await?.is_some() {
        return Ok(false);
    }
    let cfg = ctx.catalog_config()?;
    let data_path = plan.data_path.as_str();
    if let Some(bin) = opts.duckdb_bin.as_ref().filter(|b| b.exists()) {
        tracing::info!(catalog = %cfg.url.redacted(), "creating the DuckLake catalog through the extension");
        dlm_ducklake::bootstrap_with_duckdb(bin, &cfg, data_path, plan.spec)
            .await
            .map_err(|e| anyhow!("bootstrapping the catalog: {e}"))?;
    } else if opts.bootstrap_ddl {
        tracing::info!(catalog = %cfg.url.redacted(), "creating the DuckLake catalog with the extension's DDL");
        dlm_ducklake::bootstrap_with_ddl(&cfg, data_path, plan.spec)
            .await
            .map_err(|e| anyhow!("bootstrapping the catalog: {e}"))?;
    } else {
        bail!(
            "{} holds no DuckLake catalog. Pass --duckdb-bin (or DLM_DUCKDB_BIN) so the DuckLake extension \
             creates it, or --bootstrap-ddl to create it with the extension's DDL",
            cfg.url.redacted()
        );
    }
    Ok(true)
}

/// Apply a plan: bootstrap if needed, prepare, write, record in the ledger.
pub async fn apply(
    ctx: &Ctx,
    plan: &MigrationPlan,
    status: Option<PlanStatus>,
    opts: &ApplySettings,
) -> Result<ApplySummary> {
    if status == Some(PlanStatus::Blocked) && !opts.force {
        bail!(
            "plan {} is blocked (tier 1 failed); fix the source or pass --force",
            plan.plan_id
        );
    }
    let bootstrapped = ensure_catalog(ctx, plan, opts).await?;
    let mut conn = ctx
        .catalog()
        .await?
        .ok_or_else(|| anyhow!("the catalog is still missing after bootstrap"))?;
    let indexes_created = dlm_ducklake::prepare_catalog(&mut conn)
        .await
        .map_err(|e| anyhow!("preparing the catalog: {e}"))?;

    let mut ledger = ctx.ledger().await?;
    let plan_id = plan.plan_id.to_string();
    let run_id = uuid::Uuid::new_v4().to_string();
    match ledger.load_plan(&plan_id).await.map_err(|e| anyhow!("{e}"))? {
        Some(_) => ledger
            .set_plan_status(&plan_id, PlanStatus::Applying)
            .await
            .map_err(|e| anyhow!("{e}"))?,
        None => ledger
            .save_plan(plan, None, PlanStatus::Applying, None, None)
            .await
            .map_err(|e| anyhow!("{e}"))?,
    }
    ledger
        .start_run(&run_id, Some(&plan_id), "apply")
        .await
        .map_err(|e| anyhow!("{e}"))?;

    let writer = DuckLakeDeleteWriter::new(ctx.storage.clone());
    let report = match dlm_ducklake::apply(plan, &mut conn, &writer, &ApplyOptions::default()).await {
        Ok(r) => r,
        Err(e) => {
            let msg = e.to_string();
            let _ = ledger.finish_run(&run_id, "failed", Some(&msg)).await;
            bail!("apply failed (rerun apply to resume): {msg}");
        }
    };
    let files_recorded = record_applied(&mut conn, &mut ledger, plan, &report).await?;
    ledger
        .set_plan_status(&plan_id, PlanStatus::Applied)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    ledger
        .finish_run(
            &run_id,
            "ok",
            Some(&format!(
                "{} snapshot(s) committed, {} already present",
                report.committed.len(),
                report.skipped.len()
            )),
        )
        .await
        .map_err(|e| anyhow!("{e}"))?;
    Ok(ApplySummary {
        plan_id,
        run_id,
        bootstrapped,
        indexes_created,
        committed: report.committed.len() as u64,
        skipped: report.skipped.len() as u64,
        retries: report.retries,
        table_ids: report.table_ids.clone(),
        files_recorded,
        warnings: report.warnings.clone(),
    })
}

fn sql_err(e: dlm_model::DlmError) -> anyhow::Error {
    anyhow!("{e}")
}

/// Ordinal -> DuckLake snapshot id for every committed snapshot of the plan.
async fn snapshot_ids(conn: &mut CatalogConnection, plan: &MigrationPlan) -> Result<BTreeMap<u64, i64>> {
    let pid = plan.plan_id.to_string();
    let rows = conn
        .backend_mut()
        .query(
            "SELECT snapshot_id, commit_extra_info FROM {T:ducklake_snapshot_changes} WHERE commit_extra_info LIKE $1",
            &[SqlValue::Text(format!("%{pid}%"))],
        )
        .await
        .map_err(sql_err)?;
    let mut out = BTreeMap::new();
    for r in rows {
        let (Some(id), Some(info)) = (r[0].as_i64(), r[1].as_string()) else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&info) else {
            continue;
        };
        if v.get("plan_id").and_then(|p| p.as_str()) == Some(pid.as_str())
            && let Some(o) = v.get("ordinal").and_then(|o| o.as_u64())
        {
            out.insert(o, id);
        }
    }
    Ok(out)
}

/// Resolve a stored DuckLake path to an absolute URL string.
fn resolve_stored(path: &str, relative: bool, table_root: &ObjectUrl) -> String {
    if relative {
        table_root
            .join(path)
            .map(|u| u.to_string())
            .unwrap_or_else(|_| path.to_string())
    } else {
        ObjectUrl::parse(path)
            .map(|u| u.to_string())
            .unwrap_or_else(|_| path.to_string())
    }
}

/// Write files, refs, the source-id map and watermarks to the ledger.
async fn record_applied(
    conn: &mut CatalogConnection,
    ledger: &mut Ledger,
    plan: &MigrationPlan,
    report: &ApplyReport,
) -> Result<u64> {
    let snaps = snapshot_ids(conn, plan).await?;
    let plan_id = plan.plan_id.to_string();
    let mut files = Vec::new();
    let mut ids = Vec::new();
    let mut refs = Vec::new();
    for t in &plan.tables {
        let name = target_name(t);
        let ordinals: Vec<(u64, &dlm_model::plan::TableChange)> = plan
            .snapshots
            .iter()
            .flat_map(|s| {
                s.changes
                    .iter()
                    .filter(|c| c.table == t.key)
                    .map(move |c| (s.ordinal, c))
            })
            .collect();
        if ordinals.is_empty() {
            continue;
        }
        let table_id = match report.table_ids.get(&name) {
            Some(id) => Some(*id),
            None => {
                let rows = conn
                    .backend_mut()
                    .query(
                        "SELECT t.table_id FROM {T:ducklake_table} t JOIN {T:ducklake_schema} s \
                         ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL \
                         WHERE t.end_snapshot IS NULL AND s.schema_name = $1 AND t.table_name = $2",
                        &[
                            SqlValue::Text(t.target_schema.clone()),
                            SqlValue::Text(t.target_table.clone()),
                        ],
                    )
                    .await
                    .map_err(sql_err)?;
                rows.first().and_then(|r| r[0].as_i64())
            }
        };
        let Some(table_id) = table_id else {
            tracing::warn!(table = %name, "applied table not found in the catalog; ledger rows skipped");
            continue;
        };
        // Data files.
        let mut by_path: HashMap<String, i64> = HashMap::new();
        for r in conn
            .backend_mut()
            .query(
                "SELECT data_file_id, path, path_is_relative FROM {T:ducklake_data_file} \
                 WHERE table_id = $1 AND end_snapshot IS NULL",
                &[SqlValue::Int(table_id)],
            )
            .await
            .map_err(sql_err)?
        {
            let path = r[1].as_string().unwrap_or_default();
            let rel = r[2].as_bool().unwrap_or(false);
            if let Some(id) = r[0].as_i64() {
                by_path.insert(resolve_stored(&path, rel, &t.path), id);
            }
        }
        for (_, c) in &ordinals {
            for f in &c.files_added {
                let key = f.file.key.to_string();
                files.push(FileRecord {
                    ducklake_file_id: by_path.get(&key).copied(),
                    path: key,
                    table: name.clone(),
                    kind: FileKind::Data,
                    size: f.file.size,
                    etag: f.file.etag.clone(),
                    source_format: Some(t.source_format),
                    owner: Owner::Shared,
                    plan_id: Some(plan_id.clone()),
                });
            }
        }
        // Delete files written by the migrator.
        for r in conn
            .backend_mut()
            .query(
                "SELECT delete_file_id, path, path_is_relative, file_size_bytes FROM {T:ducklake_delete_file} \
                 WHERE table_id = $1 AND end_snapshot IS NULL",
                &[SqlValue::Int(table_id)],
            )
            .await
            .map_err(sql_err)?
        {
            let path = r[1].as_string().unwrap_or_default();
            let rel = r[2].as_bool().unwrap_or(false);
            files.push(FileRecord {
                path: resolve_stored(&path, rel, &t.path),
                table: name.clone(),
                kind: FileKind::Delete,
                size: r[3].as_i64().unwrap_or(0).max(0) as u64,
                etag: None,
                source_format: None,
                ducklake_file_id: r[0].as_i64(),
                owner: Owner::Ducklake,
                plan_id: Some(plan_id.clone()),
            });
        }
        // Source-id map.
        let mut last_snapshot = None;
        let mut committed_at = None;
        for (ord, c) in &ordinals {
            if let Some(sid) = snaps.get(ord) {
                ids.push(SourceIdRecord {
                    table: name.clone(),
                    source_id: c.source_id.clone(),
                    ducklake_snapshot_id: *sid,
                    plan_id: plan_id.clone(),
                    ordinal: *ord,
                });
                last_snapshot = Some(*sid);
            }
            if let Some(s) = plan.snapshots.iter().find(|s| s.ordinal == *ord) {
                committed_at = s
                    .extra_info
                    .get("source_committed_at")
                    .and_then(|v| v.as_i64())
                    .map(TimestampMicros)
                    .or(committed_at);
            }
        }
        // Refs: main maps onto the table's last snapshot; tags stay in the
        // ledger on spec 1.x; other branches are dropped until DuckLake
        // branches ship (design: "Designed so tags and branches can map later").
        let migrated_source = t.source_watermark.clone();
        for r in &t.refs {
            let points_at_migrated = migrated_source.as_deref() == Some(r.source_id.as_str());
            let (status, snap, detail) = match r.kind {
                RefKind::Main => (RefStatus::Mapped, last_snapshot, None),
                RefKind::Tag if points_at_migrated => (
                    RefStatus::LedgerOnly,
                    last_snapshot,
                    Some(format!(
                        "DuckLake {} has no snapshot tags; kept in the ledger",
                        plan.spec
                    )),
                ),
                RefKind::Tag => (
                    RefStatus::LedgerOnly,
                    None,
                    Some("tag points at a source snapshot the history policy did not keep".into()),
                ),
                RefKind::Branch => (
                    RefStatus::Dropped,
                    None,
                    Some("non-main branches need DuckLake branches (spec 2.0); not migrated".into()),
                ),
            };
            refs.push(SourceRefRecord {
                table: name.clone(),
                ref_name: r.name.clone(),
                kind: r.kind,
                source_id: r.source_id.clone(),
                ducklake_snapshot_id: snap,
                status,
                detail,
            });
        }
        if let Some(w) = &t.source_watermark {
            ledger.set_watermark(&name, w, committed_at).await.map_err(sql_err)?;
        }
    }
    let n = files.len() as u64;
    ledger.record_files(&files).await.map_err(sql_err)?;
    ledger.record_source_ids(&ids).await.map_err(sql_err)?;
    ledger.record_refs(&refs).await.map_err(sql_err)?;
    Ok(n)
}

// ------------------------------------------------------------ validate ----

#[derive(Debug, Clone, Default)]
pub struct ValidateSettings {
    pub reader: ReaderChoice,
    pub duckdb_bin: Option<PathBuf>,
    pub lenient_name_maps: bool,
    pub no_parity: bool,
    pub only: Vec<String>,
}

/// The reference reader: `DLM_REFERENCE_READER` / `DLM_REFERENCE_PYTHON`,
/// else `scripts/reference_reader.py` found from the working directory or
/// the executable's location (a repo checkout).
fn reference_reader() -> ReferenceReader {
    let mut rr = ReferenceReader::from_env();
    if !rr.script.is_absolute() || !rr.script.exists() {
        let mut candidates = vec![];
        if let Ok(cwd) = std::env::current_dir() {
            candidates.extend(cwd.ancestors().map(|a| a.join("scripts/reference_reader.py")));
        }
        if let Ok(exe) = std::env::current_exe() {
            candidates.extend(exe.ancestors().map(|a| a.join("scripts/reference_reader.py")));
        }
        candidates.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/reference_reader.py"));
        if let Some(found) = candidates.into_iter().find(|c| c.exists()) {
            rr.script = found;
        }
    }
    rr
}

fn sources_for(t: &TablePlan, choice: ReaderChoice) -> Vec<dlm_validate::SourceReader> {
    use dlm_validate::SourceReader as S;
    let location = t.source.location.to_string();
    let metadata = t.source.metadata_location.as_ref().map(|m| m.to_string());
    let extension = match t.source_format {
        SourceFormat::Iceberg => S::IcebergScan {
            location: location.clone(),
            metadata: metadata.clone(),
        },
        SourceFormat::Delta => S::DeltaScan {
            location: location.clone(),
        },
        f => S::Auto {
            format: f,
            location: location.clone(),
            metadata: metadata.clone(),
        },
    };
    let reference = S::Reference {
        format: t.source_format,
        location: location.clone(),
        metadata: metadata.clone(),
    };
    match choice {
        ReaderChoice::Auto => vec![S::Auto {
            format: t.source_format,
            location,
            metadata,
        }],
        ReaderChoice::Extension => vec![extension],
        ReaderChoice::Reference => vec![reference],
        ReaderChoice::Both => vec![extension, reference],
    }
}

/// Live rows the source holds for `t` according to the plan: footer record
/// counts minus the cardinality of every planned delete set, materialised
/// from the *source* delete files (not from what apply wrote).
async fn expected_live_rows(storage: &Arc<Storage>, plan: &MigrationPlan, t: &TablePlan) -> Result<u64> {
    let writer = DuckLakeDeleteWriter::new(storage.clone());
    let mut rows = 0u64;
    let mut deleted = 0u64;
    for s in &plan.snapshots {
        for c in s.changes.iter().filter(|c| c.table == t.key) {
            rows += c
                .files_added
                .iter()
                .map(|f| f.footer.as_ref().map(|x| x.num_rows).unwrap_or(f.file.record_count))
                .sum::<u64>();
            for d in &c.deletes {
                let set = writer.union(t, d).await.map_err(|e| anyhow!("{e}"))?;
                deleted += set.0.len();
            }
        }
    }
    Ok(rows.saturating_sub(deleted))
}

fn all_ids(cols: &[dlm_model::plan::PlannedColumn], out: &mut Vec<i64>) {
    for c in cols {
        out.push(c.column_id);
        all_ids(&c.children, out);
    }
}

/// Validate the applied tables of `plan`: tier 1 (stored at plan time, or
/// re-run), tier 2 on the catalog database, tier 3 against independent readers.
pub async fn validate(ctx: &Ctx, plan: &MigrationPlan, opts: &ValidateSettings) -> Result<ValidationReport> {
    let catalog_url = ctx.settings.catalog_url()?.to_string();
    let mut ledger = ctx.ledger().await?;
    let stored = ledger
        .load_plan(&plan.plan_id.to_string())
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let run_id = uuid::Uuid::new_v4();
    ledger
        .start_run(&run_id.to_string(), Some(&plan.plan_id.to_string()), "validate")
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let data_path = match ctx.catalog().await? {
        Some(c) => Some(c.data_path().to_string()).filter(|d| !d.is_empty()),
        None => bail!("the catalog holds no DuckLake catalog; apply the plan first"),
    };

    let tables: Vec<&TablePlan> = plan
        .tables
        .iter()
        .filter(|t| t.route == Route::MetadataOnly)
        .filter(|t| {
            plan.snapshots
                .iter()
                .any(|s| s.changes.iter().any(|c| c.table == t.key))
        })
        .filter(|t| opts.only.is_empty() || opts.only.contains(&target_name(t)))
        .collect();
    if tables.is_empty() {
        bail!("plan {} has no applied metadata-only tables to validate", plan.plan_id);
    }

    // Tier 1: stored with the plan, else re-run (HEADs every file again).
    let stored_t1: Option<BTreeMap<String, TierReport>> = stored
        .as_ref()
        .and_then(|s| s.tier1.clone())
        .and_then(|v| serde_json::from_value(v).ok());
    let tier1 = match stored_t1 {
        Some(t) => t,
        None => dlm_validate::check_plan(&ctx.storage, plan, &Tier1Options::default()).await,
    };

    // Tier 2.
    let mut exps = Vec::new();
    for t in &tables {
        let mut ids = Vec::new();
        all_ids(&t.columns, &mut ids);
        all_ids(&t.reserved_columns, &mut ids);
        let expected = match expected_live_rows(&ctx.storage, plan, t).await {
            Ok(n) => Some(n),
            Err(e) => {
                tracing::warn!(table = %target_name(t), "can't compute the expected live row count: {e}");
                None
            }
        };
        exps.push(TableExpectation {
            schema: t.target_schema.clone(),
            table: t.target_table.clone(),
            expected_live_rows: expected,
            reserved_column_ids: ids,
        });
    }
    let t2opts = Tier2Options {
        metadata_schema: ctx.settings.metadata_schema.clone(),
        strict_name_maps: !opts.lenient_name_maps,
    };
    let tier2 = dlm_validate::check_catalog(&catalog_url, &exps, &t2opts).await;

    // Tier 3.
    let duckdb = opts
        .duckdb_bin
        .clone()
        .filter(|b| b.exists())
        .map(dlm_validate::duckdb::DuckDbCli::new);
    let mut report = ValidationReport::new(run_id);
    for t in &tables {
        let name = target_name(t);
        let mut tr = TableReport::new(name.clone());
        tr.set_tier(
            tier1
                .get(&name)
                .cloned()
                .unwrap_or_else(|| TierReport::error(Tier::PlanInvariants, "no tier 1 report for this table")),
        );
        tr.set_tier(
            tier2
                .get(&name)
                .cloned()
                .unwrap_or_else(|| TierReport::error(Tier::CatalogInvariants, "tier 2 did not run")),
        );
        let t3 = if opts.no_parity {
            TierReport::error(Tier::Parity, "skipped (--no-parity)")
        } else if let Some(cli) = &duckdb {
            let mut cfg = ParityConfig::new(cli.clone());
            cfg.reference = Some(reference_reader());
            let lake = LakeTarget {
                catalog: catalog_url.clone(),
                data_path: data_path.clone(),
                metadata_schema: ctx.settings.metadata_schema.clone(),
                schema: t.target_schema.clone(),
                table: t.target_table.clone(),
                as_of_snapshot: None,
            };
            dlm_validate::check_parity(&cfg, &lake, &sources_for(t, opts.reader)).await
        } else {
            TierReport::error(
                Tier::Parity,
                "no DuckDB CLI with the DuckLake extension: pass --duckdb-bin or set DLM_DUCKDB_BIN",
            )
        };
        tr.set_tier(t3);
        tr.source_watermark = t.source_watermark.clone();
        tr.source_committed_at = plan
            .snapshots
            .iter()
            .filter(|s| s.changes.iter().any(|c| c.table == t.key))
            .filter_map(|s| s.extra_info.get("source_committed_at").and_then(|v| v.as_i64()))
            .max()
            .map(TimestampMicros);
        let tr = tr.finish();
        ledger
            .save_validation(&ValidationRecord {
                run_id: run_id.to_string(),
                table: name.clone(),
                validated_at: tr.validated_at,
                passed: tr.passed,
                source_watermark: tr.source_watermark.clone(),
                source_committed_at: tr.source_committed_at,
                report: serde_json::to_value(&tr)?,
            })
            .await
            .map_err(|e| anyhow!("{e}"))?;
        report.tables.push(tr);
    }
    let passed = report.passed();
    if stored.is_some() {
        ledger
            .set_plan_status(
                &plan.plan_id.to_string(),
                if passed {
                    PlanStatus::Validated
                } else {
                    PlanStatus::ValidationFailed
                },
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
    }
    ledger
        .finish_run(&run_id.to_string(), if passed { "ok" } else { "failed" }, None)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    Ok(report)
}

/// The plan `validate` works on when none is given: the newest applied one.
pub async fn latest_applied_plan(ctx: &Ctx) -> Result<MigrationPlan> {
    let mut l = ctx.ledger().await?;
    l.latest_plan(&[PlanStatus::Applied, PlanStatus::Validated, PlanStatus::ValidationFailed])
        .await
        .map_err(|e| anyhow!("{e}"))?
        .map(|s| s.plan)
        .ok_or_else(|| anyhow!("no applied plan in the ledger; pass --plan"))
}
