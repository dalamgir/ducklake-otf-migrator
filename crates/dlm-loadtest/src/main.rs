//! Milestone 0 load test: how many tables, files and snapshots a DuckLake
//! catalog on Postgres can carry before attach, commit and scan planning get
//! slow. See `docs/loadtest/README.md`.

mod ddl;
mod e2e;
mod replay;
mod synth;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use dlm_model::spec::SpecVersion;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio_postgres::{Client, NoTls};

#[derive(Parser)]
#[command(name = "dlm-loadtest", about = "Synthetic DuckLake catalog load test on Postgres")]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Build one synthetic catalog, measure it, and write a JSON result.
    Run(Box<RunArgs>),
    /// Render all JSON results in a directory as a Markdown table.
    Report {
        #[arg(long, default_value = "docs/loadtest/results")]
        dir: PathBuf,
    },
}

#[derive(Clone, Copy, ValueEnum, Serialize, Deserialize, Debug, PartialEq)]
enum Bootstrap {
    /// Create the catalog with DDL copied from the DuckLake source (no DuckDB needed).
    Ddl,
    /// Let the DuckLake extension create the catalog through `--duckdb-bin`.
    Duckdb,
}

#[derive(clap::Args)]
struct RunArgs {
    /// libpq-style connection string for the catalog database.
    #[arg(
        long,
        env = "DLM_PG_DSN",
        default_value = "host=127.0.0.1 port=5433 user=postgres dbname=lake"
    )]
    pg_dsn: String,
    /// Postgres schema that holds the catalog. Dropped and recreated.
    #[arg(long, default_value = "dlm_loadtest")]
    schema: String,
    #[arg(long, default_value = "1.1")]
    spec: SpecVersion,
    #[arg(long, value_enum, default_value = "ddl")]
    bootstrap: Bootstrap,
    /// DuckDB CLI that can load the ducklake and postgres extensions. Enables
    /// the end-to-end measurements.
    #[arg(long)]
    duckdb_bin: Option<String>,
    /// SQL the DuckDB CLI runs before timing, e.g. to LOAD a locally built extension.
    #[arg(long, default_value = "")]
    duckdb_preamble: String,
    /// DATA_PATH for the catalog (local directory, used by the e2e run).
    #[arg(long, default_value = "/tmp/dlm-loadtest-data/")]
    data_path: String,
    /// Timed runs per query (after one warm-up).
    #[arg(long, default_value_t = 5)]
    runs: usize,
    /// Parallel COPY connections for data files.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Also measure with the secondary indexes in ddl::MITIGATION_INDEXES.
    #[arg(long)]
    with_indexes: bool,
    #[arg(long, default_value = "docs/loadtest/results")]
    out: PathBuf,
    #[command(flatten)]
    scale: synth::Scale,
}

#[derive(Serialize, Deserialize)]
struct RunResult {
    label: String,
    started_at: String,
    postgres: String,
    bootstrap: Bootstrap,
    generated: synth::Generated,
    measured: Vec<replay::Measured>,
    e2e: Option<e2e::E2e>,
    e2e_error: Option<String>,
}

async fn connect(dsn: &str) -> Result<Client> {
    let (client, conn) = tokio_postgres::connect(dsn, NoTls)
        .await
        .with_context(|| format!("connecting to {dsn}"))?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("postgres connection error: {e}");
        }
    });
    Ok(client)
}

fn log(msg: impl AsRef<str>) {
    eprintln!("[dlm-loadtest] {}", msg.as_ref());
}

#[allow(clippy::too_many_arguments)]
async fn run_e2e(
    o: Option<&e2e::Opts<'_>>,
    c: &Client,
    probes: &[(String, i64)],
    probe_files: [u64; 2],
    columns: u32,
    runs: usize,
    with_indexes: bool,
    e2e: &mut Option<e2e::E2e>,
    e2e_error: &mut Option<String>,
) {
    let Some(o) = o else { return };
    if e2e_error.is_some() {
        return;
    }
    let res: Result<()> = async {
        if e2e.is_none() {
            log("end-to-end: attach and catalog load through the extension");
            *e2e = Some(e2e::session(o)?);
        }
        for ((label, tid), files) in probes.iter().zip(probe_files) {
            log(format!(
                "end-to-end: insert and pruned scan on {label} table (indexes: {with_indexes})"
            ));
            let p = e2e::probe(o, c, label, *tid, files, columns, runs, with_indexes).await?;
            e2e.as_mut().unwrap().probes.push(p);
        }
        Ok(())
    }
    .await;
    if let Err(err) = res {
        *e2e_error = Some(format!("{err:#}"));
    }
}

async fn run(a: RunArgs) -> Result<()> {
    let label = format!("{}-{}", a.spec, a.scale.label());
    let started_at = String::from_utf8(
        std::process::Command::new("date")
            .arg("-u")
            .arg("+%Y-%m-%dT%H:%M:%SZ")
            .output()?
            .stdout,
    )?
    .trim()
    .to_string();
    let c = connect(&a.pg_dsn).await?;
    let postgres: String = c.query_one("SHOW server_version", &[]).await?.get(0);
    let s = &a.schema;
    anyhow::ensure!(
        s.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_'),
        "schema must be a plain identifier"
    );
    c.batch_execute(&format!("DROP SCHEMA IF EXISTS {s} CASCADE")).await?;
    let e2e_opts = a.duckdb_bin.as_deref().map(|bin| e2e::Opts {
        duckdb_bin: bin,
        preamble: &a.duckdb_preamble,
        pg_dsn: &a.pg_dsn,
        schema: s,
        data_path: &a.data_path,
        spec: a.spec.as_str(),
    });
    match a.bootstrap {
        Bootstrap::Ddl => {
            log(format!("creating spec {} catalog in schema {s} from DDL", a.spec));
            c.batch_execute(&ddl::create_catalog(s, a.spec, &a.data_path)).await?;
        }
        Bootstrap::Duckdb => {
            let o = e2e_opts.as_ref().context("--bootstrap duckdb needs --duckdb-bin")?;
            log("creating catalog through the DuckLake extension");
            e2e::bootstrap(o)?;
        }
    }

    log(format!("generating {label}"));
    let mut clients = vec![c];
    for _ in 1..a.workers.max(1) {
        clients.push(connect(&a.pg_dsn).await?);
    }
    let generated = synth::generate(&clients, s, a.spec, &a.scale).await?;
    log(format!(
        "generated {} rows in {:.1}s ({:.0} rows/s)",
        generated.total_rows, generated.generate_secs, generated.rows_per_sec
    ));
    let c = &clients[0];
    let ctx = replay::Ctx {
        client: c,
        schema: s,
        spec: a.spec,
        columns: a.scale.columns,
        stats_columns: a.scale.stats_columns,
    };
    let probes = vec![
        ("largest".to_string(), generated.largest_table.0),
        ("median".to_string(), generated.median_table.0),
    ];
    let probe_files = [generated.largest_table.1, generated.median_table.1];
    // End-to-end timings go before each replay pass: replayed commits add
    // catalog rows for files that do not exist (pruned away by their stats).
    let mut e2e: Option<e2e::E2e> = None;
    let mut e2e_error: Option<String> = None;
    run_e2e(
        e2e_opts.as_ref(),
        c,
        &probes,
        probe_files,
        a.scale.columns,
        a.runs,
        false,
        &mut e2e,
        &mut e2e_error,
    )
    .await;
    log("measuring replayed extension queries");
    let mut measured = vec![replay::measure(&ctx, &probes, a.runs, false).await?];
    if a.with_indexes {
        log("adding mitigation indexes and measuring again");
        for stmt in ddl::MITIGATION_INDEXES {
            c.batch_execute(&stmt.replace("{S}", s)).await?;
        }
        c.batch_execute(&format!(
            "ANALYZE {s}.ducklake_data_file; ANALYZE {s}.ducklake_file_column_stats;"
        ))
        .await?;
        run_e2e(
            e2e_opts.as_ref(),
            c,
            &probes,
            probe_files,
            a.scale.columns,
            a.runs,
            true,
            &mut e2e,
            &mut e2e_error,
        )
        .await;
        measured.push(replay::measure(&ctx, &probes, a.runs, true).await?);
    }
    let result = RunResult {
        label: label.clone(),
        started_at,
        postgres,
        bootstrap: a.bootstrap,
        generated,
        measured,
        e2e,
        e2e_error,
    };
    std::fs::create_dir_all(&a.out)?;
    let path = a.out.join(format!("{label}.json"));
    std::fs::write(&path, serde_json::to_string_pretty(&result)?)?;
    log(format!("wrote {}", path.display()));
    println!("{}", render_one(&result));
    Ok(())
}

fn fmt_ms(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{:.2} s", ms / 1000.0)
    } else {
        format!("{ms:.1} ms")
    }
}

fn fmt_bytes(b: i64) -> String {
    let b = b as f64;
    if b >= 1e9 {
        format!("{:.1} GB", b / 1e9)
    } else {
        format!("{:.0} MB", b / 1e6)
    }
}

fn render_one(r: &RunResult) -> String {
    let sc = &r.generated.scale;
    let mut out = format!(
        "### {}\n\nSpec {}, Postgres {}, bootstrap {:?}. {} live + {} dropped tables, {} columns ({} with file stats), {} live + {} ended files, {} snapshots. Generated {} rows in {:.0} s.\n\n",
        r.label,
        r.generated.spec,
        r.postgres,
        r.bootstrap,
        sc.tables,
        sc.dropped_tables,
        sc.columns,
        sc.stats_columns,
        sc.files,
        sc.ended_files + sc.dropped_tables as u64 * sc.files_per_dropped_table as u64,
        sc.snapshots,
        r.generated.total_rows,
        r.generated.generate_secs
    );
    out.push_str(&format!(
        "Largest table t{} has {} live files; median table t{} has {}.\n\n",
        r.generated.largest_table.0,
        r.generated.largest_table.1,
        r.generated.median_table.0,
        r.generated.median_table.1
    ));
    let header: Vec<String> = r
        .measured
        .iter()
        .map(|m| {
            if m.with_indexes {
                "p50 with indexes".into()
            } else {
                "p50 as created".to_string()
            }
        })
        .collect();
    out.push_str(&format!(
        "| Query | rows | {} |\n|---|---|{}\n",
        header.join(" | "),
        "---|".repeat(header.len())
    ));
    for (i, t) in r.measured[0].timings.iter().enumerate() {
        let cells: Vec<String> = r
            .measured
            .iter()
            .map(|m| m.timings.get(i).map(|t| fmt_ms(t.p50_ms)).unwrap_or_default())
            .collect();
        out.push_str(&format!("| {} | {} | {} |\n", t.name, t.rows, cells.join(" | ")));
    }
    out.push_str("\n| Catalog table | rows | size |\n|---|---|---|\n");
    for s in r.measured[0].sizes.iter().take(6) {
        out.push_str(&format!(
            "| {} | {} | {} |\n",
            s.table,
            s.rows,
            fmt_bytes(s.total_bytes)
        ));
    }
    let med = |v: &Vec<f64>| {
        let mut v = v.clone();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v.get(v.len() / 2).copied().unwrap_or(f64::NAN)
    };
    if let Some(e) = &r.e2e {
        out.push_str(&format!(
            "\nThrough the extension (DuckDB {}): attach {}, first catalog access {}.\n\n| Table | live files | indexes | one-file insert | pruned scan |\n|---|---|---|---|---|\n",
            e.duckdb_version,
            fmt_ms(e.attach_ms),
            fmt_ms(e.list_tables_ms)
        ));
        for p in &e.probes {
            out.push_str(&format!(
                "| {} (t{}) | {} | {} | {} | {} |\n",
                p.label,
                p.table_id,
                p.live_files,
                if p.with_indexes { "yes" } else { "no" },
                fmt_ms(med(&p.insert_one_file_ms)),
                fmt_ms(med(&p.pruned_scan_ms))
            ));
        }
    }
    match (&r.e2e, &r.e2e_error) {
        (_, Some(err)) => out.push_str(&format!("\nEnd-to-end run failed: {err}\n")),
        (None, None) => out.push_str("\nNo end-to-end run (no --duckdb-bin).\n"),
        _ => {}
    }
    out
}

fn report(dir: PathBuf) -> Result<()> {
    let mut results: Vec<RunResult> = Vec::new();
    for entry in std::fs::read_dir(&dir)? {
        let p = entry?.path();
        if p.extension().is_some_and(|e| e == "json") {
            results.push(serde_json::from_str(&std::fs::read_to_string(&p)?).with_context(|| p.display().to_string())?);
        }
    }
    results.sort_by_key(|r| {
        (
            r.generated.scale.files,
            r.generated.scale.snapshots,
            r.generated.scale.tables,
            r.generated.scale.dropped_tables,
        )
    });
    for r in &results {
        println!("{}", render_one(r));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Cmd::Run(a) => run(*a).await,
        Cmd::Report { dir } => report(dir),
    }
}
