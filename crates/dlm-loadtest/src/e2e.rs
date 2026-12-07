//! End-to-end timings through the real DuckLake extension, driven through a
//! DuckDB CLI binary (`--duckdb-bin`) that can load the `ducklake` and
//! `postgres` extensions.
//!
//! Uses the CLI's `.timer on` output, so each statement's time is measured by
//! DuckDB itself. Measures attach plus catalog listing, a one-row insert
//! (written as a one-file commit, with data inlining off), and a pruned scan of
//! a synthetic table. For the scan, it writes one real Parquet file, with field
//! ids matching the catalog's column ids, at the path of the single synthetic
//! file the filter selects. Any other file being opened fails the scan, which
//! checks that pruning happened.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::process::{Command, Stdio};

use crate::synth::{C0_STRIDE, ROWS_PER_FILE};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct E2e {
    pub duckdb_version: String,
    /// ATTACH itself (the catalog loads lazily, on first use)
    pub attach_ms: f64,
    /// first catalog access after attach: loads every schema, table and column
    pub list_tables_ms: f64,
    pub probes: Vec<Probe>,
}

/// Timings for one table, measured after the catalog is loaded in the same
/// process, so they exclude attach and catalog load.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Probe {
    pub label: String,
    pub table_id: i64,
    pub live_files: u64,
    pub with_indexes: bool,
    pub insert_one_file_ms: Vec<f64>,
    pub pruned_scan_ms: Vec<f64>,
}

pub struct Opts<'a> {
    pub duckdb_bin: &'a str,
    /// SQL run before timing starts, e.g. `LOAD '/path/postgres_scanner.duckdb_extension';`
    pub preamble: &'a str,
    pub pg_dsn: &'a str,
    pub schema: &'a str,
    pub data_path: &'a str,
    pub spec: &'a str,
}

pub fn attach_sql(o: &Opts) -> String {
    format!(
        "ATTACH 'ducklake:postgres:{}' AS lake (METADATA_SCHEMA '{}', DATA_PATH '{}', DUCKLAKE_VERSION '{}', DATA_INLINING_ROW_LIMIT 0);",
        o.pg_dsn.replace('\'', "''"),
        o.schema,
        o.data_path,
        o.spec
    )
}

/// Runs a script and returns each statement's `Run Time (s): real` in ms.
pub fn run_timed(o: &Opts, script: &str) -> Result<(Vec<f64>, String)> {
    let mut child = Command::new(o.duckdb_bin)
        .env_remove("AI_AGENT")
        // -unsigned: allows a locally built postgres_scanner in the preamble
        .args(["-no-agent", "-unsigned", "-batch"])
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("starting {}", o.duckdb_bin))?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!(".bail on\n{}\n.timer on\n{script}\n", o.preamble).as_bytes())?;
    let out = child.wait_with_output()?;
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    anyhow::ensure!(out.status.success(), "duckdb failed: {stderr}\n{stdout}");
    let times = stdout
        .lines()
        .filter_map(|l| l.strip_prefix("Run Time (s): real "))
        .filter_map(|r| r.split_whitespace().next()?.parse::<f64>().ok())
        .map(|s| s * 1e3)
        .collect();
    Ok((times, stdout))
}

/// Lets the extension create an empty catalog (the production bootstrap path).
pub fn bootstrap(o: &Opts) -> Result<()> {
    run_timed(o, &format!("{} DETACH lake;", attach_sql(o)))?;
    Ok(())
}

pub fn session(o: &Opts) -> Result<E2e> {
    let (_, v) = run_timed(o, "SELECT version();")?;
    let duckdb_version = v
        .split(|c: char| c.is_whitespace() || c == '│' || c == '|')
        .find(|t| t.starts_with('v') && t[1..].starts_with(|c: char| c.is_ascii_digit()))
        .unwrap_or("unknown")
        .to_string();
    let (t, _) = run_timed(o, &format!("{}\n{LIST_TABLES}", attach_sql(o)))?;
    anyhow::ensure!(t.len() >= 2, "expected two timings, got {t:?}");
    Ok(E2e {
        duckdb_version,
        attach_ms: t[0],
        list_tables_ms: t[1],
        probes: Vec::new(),
    })
}

const LIST_TABLES: &str = "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake';";

#[allow(clippy::too_many_arguments)]
pub async fn probe(
    o: &Opts<'_>,
    pg: &tokio_postgres::Client,
    label: &str,
    table_id: i64,
    live_files: u64,
    columns: u32,
    runs: usize,
    with_indexes: bool,
) -> Result<Probe> {
    let warm = format!("{}\n{LIST_TABLES}", attach_sql(o));
    let mut insert_one_file_ms = Vec::new();
    for _ in 0..runs {
        let (t, _) = run_timed(
            o,
            &format!("{warm}\nINSERT INTO lake.main.t{table_id} (c0) VALUES (-1);"),
        )?;
        insert_one_file_ms.push(*t.last().unwrap());
    }

    // The single live synthetic file holding the probe value.
    let s = o.schema;
    let row = pg
        .query_one(
            &format!(
                "SELECT d.data_file_id, d.path, s.min_value::BIGINT FROM {s}.ducklake_data_file d \
                 JOIN {s}.ducklake_file_column_stats s ON s.data_file_id = d.data_file_id AND s.column_id = 1 \
                 WHERE d.table_id = $1 AND d.end_snapshot IS NULL AND d.path LIKE 'f%' ORDER BY d.data_file_id DESC LIMIT 1"
            ),
            &[&table_id],
        )
        .await?;
    let (path, lo): (String, i64) = (row.get(1), row.get(2));
    let file = format!("{}main/t{table_id}/{path}", o.data_path);
    if !std::path::Path::new(&file).exists() {
        std::fs::create_dir_all(std::path::Path::new(&file).parent().unwrap())?;
        let select: Vec<String> = (0..columns)
            .map(|c| {
                if c == 0 {
                    format!("{lo} + (i % {C0_STRIDE})::BIGINT AS c0")
                } else {
                    format!("i::BIGINT AS c{c}")
                }
            })
            .collect();
        let field_ids: Vec<String> = (0..columns).map(|c| format!("c{c}: {}", c + 1)).collect();
        run_timed(
            o,
            &format!(
                "COPY (SELECT {} FROM range({ROWS_PER_FILE}) t(i)) TO '{file}' (FORMAT parquet, FIELD_IDS {{{}}});",
                select.join(", "),
                field_ids.join(", ")
            ),
        )?;
    }
    // The catalog must carry the real footer length and size, or the reader refuses the file.
    let bytes = std::fs::read(&file)?;
    anyhow::ensure!(
        bytes.len() > 12 && &bytes[bytes.len() - 4..] == b"PAR1",
        "not a Parquet file: {file}"
    );
    let footer_len = u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as i64;
    let data_file_id: i64 = row.get(0);
    pg.execute(
        &format!("UPDATE {s}.ducklake_data_file SET footer_size = $1, file_size_bytes = $2 WHERE data_file_id = $3"),
        &[&footer_len, &(bytes.len() as i64), &data_file_id],
    )
    .await?;
    let x = lo + C0_STRIDE / 2;
    let mut pruned_scan_ms = Vec::new();
    for _ in 0..runs {
        let (t, out) = run_timed(
            o,
            &format!("{warm}\nSELECT count(*) FROM lake.main.t{table_id} WHERE c0 = {x};"),
        )?;
        anyhow::ensure!(
            out.contains(&(ROWS_PER_FILE / C0_STRIDE).to_string()),
            "unexpected scan result: {out}"
        );
        pruned_scan_ms.push(*t.last().unwrap());
    }
    Ok(Probe {
        label: label.to_string(),
        table_id,
        live_files,
        with_indexes,
        insert_one_file_ms,
        pruned_scan_ms,
    })
}
