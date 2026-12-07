//! Command dispatch and human/JSON output.

use crate::args::*;
use crate::config::{CatalogSettings, ConfigFile, catalog_secret, parse_history, parse_reader, resolve_tables, scrub};
use crate::pipeline::{
    self, ApplySettings, ApplySummary, Ctx, PlanOutcome, PlanSettings, PlanSummary, ValidateSettings,
};
use anyhow::{Result, anyhow};
use dlm_ledger::PlanStatus;
use dlm_model::plan::Route;
use dlm_storage::{Storage, StorageConfig};
use dlm_validate::ValidationReport;
use serde::Serialize;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

/// Prints to stdout with the catalog password scrubbed.
struct Out {
    json: bool,
    secret: Option<String>,
}

impl Out {
    fn text(&self, s: &str) {
        if !self.json {
            print!("{}", scrub(s, self.secret.as_deref()));
        }
    }
    fn json<T: Serialize>(&self, v: &T) -> Result<()> {
        if self.json {
            let s = serde_json::to_string_pretty(v)?;
            println!("{}", scrub(&s, self.secret.as_deref()));
        }
        Ok(())
    }
}

fn storage(file: &ConfigFile) -> Arc<Storage> {
    let cfg = StorageConfig {
        options: file.storage.clone(),
        ..Default::default()
    };
    Arc::new(Storage::new(cfg))
}

fn ctx(file: &ConfigFile, catalog: &CatalogArgs) -> Result<Ctx> {
    Ok(Ctx {
        storage: storage(file),
        settings: CatalogSettings::resolve(catalog, file)?,
    })
}

fn plan_settings(file: &ConfigFile, opts: &PlanOpts) -> Result<PlanSettings> {
    let mut skip = file.skip_stats_columns.clone();
    skip.extend(opts.skip_stats_columns.iter().cloned());
    Ok(PlanSettings {
        history: parse_history(opts.history.as_deref().or(file.history.as_deref()))?,
        caps: file.caps.clone().unwrap_or_default(),
        check_files: !opts.no_check_files,
        footer_concurrency: opts.footer_concurrency,
        skip_stats_columns: skip,
        rollback_window: opts.rollback_window.clone().or(file.rollback_window.clone()),
    })
}

fn target_schema(file: &ConfigFile, opts: &PlanOpts) -> String {
    opts.target_schema
        .clone()
        .or(file.target_schema.clone())
        .unwrap_or_else(|| "main".to_string())
}

fn write_json<T: Serialize>(path: &Path, v: &T) -> Result<()> {
    if let Some(dir) = path.parent()
        && !dir.as_os_str().is_empty()
    {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(path, serde_json::to_string_pretty(v)?)?;
    Ok(())
}

/// Run a parsed command line; returns the process exit code.
pub async fn run(cli: Cli) -> Result<i32> {
    let file = ConfigFile::load(cli.config.as_deref())?;
    let secret_src = |c: &CatalogArgs| c.catalog.clone().or(file.catalog.clone());
    let mk_out = |c: Option<&CatalogArgs>| Out {
        json: cli.json,
        secret: c.and_then(&secret_src).and_then(|u| catalog_secret(&u)),
    };
    match &cli.command {
        Command::Caps => {
            let caps = file.caps.clone().unwrap_or_default();
            let out = mk_out(None);
            out.text(&format!("{}\n", caps.describe()));
            out.json(&caps)?;
            Ok(EXIT_OK)
        }
        Command::Guard | Command::Cutover | Command::Sync => {
            anyhow::bail!("not implemented yet: this command lands in milestone 5")
        }
        Command::Discover(a) => {
            let out = mk_out(None);
            let mut tables = resolve_tables(&file, &a.tables, &target_schema(&file, &PlanOpts::default()), &[])?;
            let st = storage(&file);
            let d = crate::discover::ExplicitTables(tables.clone());
            use crate::discover::Discoverer;
            tables = d.discover(&st).await?;
            crate::discover::resolve_formats(&st, &mut tables).await?;
            let rows: Vec<serde_json::Value> = tables
                .iter()
                .map(|t| {
                    serde_json::json!({
                        "source": t.source_name(),
                        "format": t.locator.format.to_string(),
                        "location": t.locator.location.to_string(),
                        "metadata": t.locator.metadata_location.as_ref().map(|m| m.to_string()),
                        "target": t.target(),
                    })
                })
                .collect();
            let mut s = String::new();
            for t in &tables {
                let _ = writeln!(
                    s,
                    "{:<32} {:<8} {} -> {}",
                    t.source_name(),
                    t.locator.format.to_string(),
                    t.locator.location,
                    t.target()
                );
            }
            if tables.is_empty() {
                s.push_str("no tables: pass --table or list [[tables]] in the config file\n");
            }
            out.text(&s);
            out.json(&rows)?;
            Ok(EXIT_OK)
        }
        Command::Plan(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            let tables = resolve_tables(&file, &a.tables, &target_schema(&file, &a.opts), &a.opts.renames)?;
            let p = pipeline::plan(&ctx, &tables, &plan_settings(&file, &a.opts)?).await?;
            if let Some(path) = &a.out {
                write_json(path, &p.plan)?;
            }
            out.text(&render_plan(&p.summary, a.out.as_deref()));
            out.json(&p.summary)?;
            Ok(plan_exit(&p))
        }
        Command::Apply(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            let (plan, status) = pipeline::load_plan(&ctx, &a.plan).await?;
            let s = pipeline::apply(&ctx, &plan, status, &apply_settings(&file, &a.opts)).await?;
            out.text(&render_apply(&s));
            out.json(&s)?;
            Ok(EXIT_OK)
        }
        Command::Validate(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            let plan = match &a.plan {
                Some(p) => pipeline::load_plan(&ctx, p).await?.0,
                None => pipeline::latest_applied_plan(&ctx).await?,
            };
            let vs = ValidateSettings {
                reader: parse_reader(a.opts.reader, &file)?,
                duckdb_bin: a.opts.duckdb_bin.clone().or(file.duckdb_bin.clone()),
                lenient_name_maps: a.opts.lenient_name_maps,
                no_parity: a.opts.no_parity,
                only: a.only.clone(),
            };
            let report = pipeline::validate(&ctx, &plan, &vs).await?;
            if let Some(p) = &a.opts.report_out {
                write_json(p, &report)?;
            }
            out.text(&report.to_markdown());
            out.json(&report)?;
            Ok(if report.passed() {
                EXIT_OK
            } else {
                EXIT_VALIDATION_FAILED
            })
        }
        Command::Migrate(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            migrate(&ctx, &file, a, &out).await
        }
        Command::Refs(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            let mut l = ctx.ledger().await?;
            let refs = l.list_refs(a.table.as_deref()).await.map_err(|e| anyhow!("{e}"))?;
            let dropped = l.list_dropped(a.table.as_deref()).await.map_err(|e| anyhow!("{e}"))?;
            let mut s = String::new();
            let _ = writeln!(s, "Source refs ({}):", refs.len());
            for r in &refs {
                let _ = writeln!(
                    s,
                    "  {:<32} {:<16} {:<7} source {:<22} -> {:<12} {}{}",
                    r.table,
                    r.ref_name,
                    format!("{:?}", r.kind).to_lowercase(),
                    r.source_id,
                    r.ducklake_snapshot_id
                        .map(|i| format!("snapshot {i}"))
                        .unwrap_or_else(|| "-".into()),
                    format!("{:?}", r.status).to_lowercase(),
                    r.detail.as_deref().map(|d| format!(" ({d})")).unwrap_or_default()
                );
            }
            let _ = writeln!(s, "Dropped history ({}):", dropped.len());
            for d in &dropped {
                let _ = writeln!(s, "  {:<32} source {:<22} {}", d.table, d.source_id, d.reason);
            }
            out.text(&s);
            out.json(&serde_json::json!({"refs": refs, "dropped": dropped}))?;
            Ok(EXIT_OK)
        }
        Command::Status(a) => {
            let out = mk_out(Some(&a.catalog));
            let ctx = ctx(&file, &a.catalog)?;
            let mut l = ctx.ledger().await?;
            let summary = l.summary().await.map_err(|e| anyhow!("{e}"))?;
            let plans = l.list_plans().await.map_err(|e| anyhow!("{e}"))?;
            let runs = l.list_runs(10).await.map_err(|e| anyhow!("{e}"))?;
            let mut s = String::new();
            let _ = writeln!(
                s,
                "Catalog {} (ledger schema version {})",
                ctx.catalog_config()?.url.redacted(),
                l.schema_version().await.map_err(|e| anyhow!("{e}"))?
            );
            let _ = writeln!(s, "Plans:");
            for (id, st, _) in &plans {
                let _ = writeln!(s, "  {id}  {}", st.as_str());
            }
            let _ = writeln!(s, "Recent runs:");
            for r in &runs {
                let _ = writeln!(
                    s,
                    "  {}  {:<8} {:<8} {}",
                    r.run_id,
                    r.command,
                    r.status,
                    r.detail.as_deref().unwrap_or("")
                );
            }
            let _ = writeln!(s, "Tables:");
            for t in &summary.tables {
                let _ = writeln!(
                    s,
                    "  {:<32} data files {:<6} delete files {:<6} watermark {:<22} validation {}",
                    t.table,
                    t.data_files,
                    t.delete_files,
                    t.watermark.as_deref().unwrap_or("-"),
                    match t.last_validation_passed {
                        Some(true) => "passed",
                        Some(false) => "FAILED",
                        None => "never",
                    }
                );
            }
            let _ = writeln!(s, "Files by owner: {:?}", summary.files_by_owner);
            out.text(&s);
            out.json(&serde_json::json!({"summary": summary, "plans": plans.iter().map(|(id, st, at)| serde_json::json!({"plan_id": id, "status": st.as_str(), "created_at": at.0})).collect::<Vec<_>>(), "runs": runs}))?;
            Ok(EXIT_OK)
        }
    }
}

fn apply_settings(file: &ConfigFile, a: &ApplyOpts) -> ApplySettings {
    ApplySettings {
        duckdb_bin: a.duckdb_bin.clone().or(file.duckdb_bin.clone()),
        bootstrap_ddl: a.bootstrap_ddl,
        force: a.force,
    }
}

fn plan_exit(p: &PlanOutcome) -> i32 {
    if p.status == PlanStatus::Blocked || !p.refused().is_empty() {
        EXIT_REFUSED
    } else {
        EXIT_OK
    }
}

#[derive(Serialize)]
struct MigrateOutput {
    plan: PlanSummary,
    apply: Option<ApplySummary>,
    validation: Option<ValidationReport>,
    exit_code: i32,
}

async fn migrate(ctx: &Ctx, file: &ConfigFile, a: &MigrateArgs, out: &Out) -> Result<i32> {
    let tables = resolve_tables(file, &a.tables, &target_schema(file, &a.plan), &a.plan.renames)?;
    let p = pipeline::plan(ctx, &tables, &plan_settings(file, &a.plan)?).await?;
    if let Some(path) = &a.out {
        write_json(path, &p.plan)?;
    }
    out.text(&render_plan(&p.summary, a.out.as_deref()));
    let has_work = p.plan.tables.iter().any(|t| {
        t.route == Route::MetadataOnly
            && p.plan
                .snapshots
                .iter()
                .any(|s| s.changes.iter().any(|c| c.table == t.key))
    });
    let mut result = MigrateOutput {
        plan: p.summary.clone(),
        apply: None,
        validation: None,
        exit_code: plan_exit(&p),
    };
    if p.status == PlanStatus::Blocked && !a.apply.force {
        out.text("\nThe plan is blocked by tier 1; not applying (pass --force to apply anyway).\n");
        out.json(&result)?;
        return Ok(EXIT_REFUSED);
    }
    if !has_work {
        out.text("\nNothing to apply: no table can be migrated metadata-only.\n");
        out.json(&result)?;
        return Ok(result.exit_code);
    }
    let s = pipeline::apply(ctx, &p.plan, Some(p.status), &apply_settings(file, &a.apply)).await?;
    out.text(&format!("\n{}", render_apply(&s)));
    result.apply = Some(s);
    let vs = ValidateSettings {
        reader: parse_reader(a.reader, file)?,
        duckdb_bin: a.apply.duckdb_bin.clone().or(file.duckdb_bin.clone()),
        lenient_name_maps: a.lenient_name_maps,
        no_parity: a.no_parity,
        only: vec![],
    };
    let report = pipeline::validate(ctx, &p.plan, &vs).await?;
    if let Some(path) = &a.report_out {
        write_json(path, &report)?;
    }
    out.text(&format!("\n{}", report.to_markdown()));
    if !report.passed() {
        result.exit_code = EXIT_VALIDATION_FAILED;
    }
    result.validation = Some(report);
    out.json(&result)?;
    Ok(result.exit_code)
}

fn pct(after: u64, limit: u64) -> String {
    if limit == 0 {
        return "-".into();
    }
    format!("{:.3}%", after as f64 * 100.0 / limit as f64)
}

pub fn render_plan(s: &PlanSummary, out: Option<&Path>) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "Plan {} ({}; DuckLake {}; data path {}{})",
        s.plan_id,
        s.status,
        s.spec,
        s.data_path,
        if s.catalog_exists { "" } else { "; new catalog" }
    );
    if let Some(p) = out {
        let _ = writeln!(o, "Written to {}", p.display());
    }
    let _ = writeln!(
        o,
        "\n{:<36} {:<8} {:<14} {:>7} {:>10} {:>12} {:>8} {:>6}",
        "Table", "Format", "Route", "Files", "Records", "Bytes", "Deletes", "Tier1"
    );
    for t in &s.tables {
        let _ = writeln!(
            o,
            "{:<36} {:<8} {:<14} {:>7} {:>10} {:>12} {:>8} {:>6}",
            t.target, t.format, t.route, t.files, t.records, t.bytes, t.deletes, t.tier1
        );
    }
    let refused: Vec<_> = s.tables.iter().filter(|t| t.route_reason.is_some()).collect();
    if !refused.is_empty() {
        let _ = writeln!(o, "\nNot migrated metadata-only:");
        for t in refused {
            let _ = writeln!(o, "  {}: {}", t.target, t.route_reason.as_deref().unwrap_or(""));
        }
    }
    let blockers: Vec<_> = s.tables.iter().filter(|t| !t.blockers.is_empty()).collect();
    if !blockers.is_empty() {
        let _ = writeln!(o, "\nBlockers reported by the readers:");
        for t in blockers {
            for b in &t.blockers {
                let _ = writeln!(o, "  {}: {b}", t.target);
            }
        }
    }
    if !s.warnings.is_empty() {
        let _ = writeln!(o, "\nWarnings:");
        for w in &s.warnings {
            let _ = writeln!(o, "  {w}");
        }
    }
    if s.dropped_history > 0 {
        let _ = writeln!(
            o,
            "\n{} source commit(s) are not migrated (see `ducklake-migrate refs`).",
            s.dropped_history
        );
    }
    let _ = writeln!(
        o,
        "\n{} snapshot(s), {} data file(s). Cap headroom:",
        s.snapshots, s.files
    );
    for c in &s.caps {
        let _ = writeln!(
            o,
            "  {:<26} {:>10} / {:<10} ({})",
            c.cap,
            c.after,
            c.limit,
            pct(c.after, c.limit)
        );
    }
    o
}

pub fn render_apply(s: &ApplySummary) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "Applied plan {}: {} snapshot(s) committed, {} already present{}{}.",
        s.plan_id,
        s.committed,
        s.skipped,
        if s.bootstrapped { ", catalog created" } else { "" },
        if s.indexes_created.is_empty() {
            String::new()
        } else {
            format!(", {} catalog index(es) created", s.indexes_created.len())
        }
    );
    for (t, id) in &s.table_ids {
        let _ = writeln!(o, "  {t} (table_id {id})");
    }
    let _ = writeln!(o, "{} file(s) recorded in the ledger.", s.files_recorded);
    for w in &s.warnings {
        let _ = writeln!(o, "warning: {w}");
    }
    o
}

/// Used by `main` for error messages.
pub fn secret_for_errors(cli: &Cli) -> Option<String> {
    let file = ConfigFile::load(cli.config.as_deref()).ok().unwrap_or_default();
    let c = match &cli.command {
        Command::Plan(a) => a.catalog.catalog.clone(),
        Command::Apply(a) => a.catalog.catalog.clone(),
        Command::Validate(a) => a.catalog.catalog.clone(),
        Command::Migrate(a) => a.catalog.catalog.clone(),
        Command::Refs(a) => a.catalog.catalog.clone(),
        Command::Status(a) => a.catalog.catalog.clone(),
        _ => None,
    };
    c.or(file.catalog).and_then(|u| catalog_secret(&u))
}
