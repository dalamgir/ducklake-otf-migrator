//! Milestone 1 gate: every Iceberg fixture through `ducklake-migrate migrate`
//! into a SQLite and a Postgres catalog, validated against DuckDB's
//! `iceberg_scan` and the pyiceberg reference reader, plus row count and
//! `sum(id)` from `fixtures.json` read back through the DuckLake extension.
//! Delta fixtures run too, as a milestone 2 preview (not gating).
//!
//! Ignored by default. Run with `scripts/m1-gate.sh`, or
//! `cargo test -p dlm-cli --test m1_gate -- --ignored m1_gate`, or set
//! `DLM_GATE=1`. Needs `DLM_ICEBERG_FIXTURES` (and `DLM_FIXTURES` for Delta),
//! `DLM_DUCKDB_BIN`, `DLM_TEST_PG` and `DLM_REFERENCE_PYTHON`. Writes the
//! results table to `DLM_GATE_REPORT` (default `docs/gates/M1.md`).

use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

const ICEBERG: &[&str] = &[
    "v1_simple",
    "v2_unpartitioned",
    "v2_partitioned",
    "v2_pos_deletes",
    "v3_dv",
    "v2_partition_evolution",
    "v2_schema_evolution",
    "v2_nested",
    "name_mapped",
    "v2_many_snapshots",
    "v2_equality_deletes",
];

/// Refused until milestone 4 (equality deletes).
const EXPECT_REFUSED: &[&str] = &["v2_equality_deletes"];

#[derive(Debug, Clone)]
struct Env {
    bin: PathBuf,
    duckdb: PathBuf,
    pg: String,
    iceberg: PathBuf,
    delta: Option<PathBuf>,
    report: PathBuf,
}

fn env() -> Result<Env, String> {
    let need = |k: &str| {
        std::env::var(k)
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or(format!("{k} is not set"))
    };
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bin = std::env::var("DLM_GATE_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_BIN_EXE_ducklake-migrate")));
    let delta = std::env::var("DLM_FIXTURES")
        .ok()
        .map(|f| PathBuf::from(f).join("delta"))
        .filter(|p| p.exists());
    need("DLM_REFERENCE_PYTHON")?;
    Ok(Env {
        bin,
        duckdb: PathBuf::from(need("DLM_DUCKDB_BIN")?),
        pg: need("DLM_TEST_PG")?,
        iceberg: PathBuf::from(need("DLM_ICEBERG_FIXTURES")?),
        delta,
        report: std::env::var("DLM_GATE_REPORT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| repo.join("docs/gates/M1.md")),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cat {
    Sqlite,
    Postgres,
}

impl Cat {
    fn name(self) -> &'static str {
        match self {
            Cat::Sqlite => "sqlite",
            Cat::Postgres => "postgres",
        }
    }
}

#[derive(Debug, Clone)]
struct Row {
    format: &'static str,
    table: String,
    catalog: Cat,
    reader: String,
    result: String,
    pass: bool,
    rows: Option<u64>,
    expected_rows: Option<u64>,
    lake_check: String,
    notes: String,
}

struct Fixture {
    format: &'static str,
    name: String,
    dir: PathBuf,
    rows: Option<u64>,
    id_sum: Option<i128>,
}

fn fixture(format: &'static str, dir: &Path) -> Fixture {
    let meta: Value = std::fs::read_to_string(dir.join("fixtures.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null);
    Fixture {
        format,
        name: dir.file_name().unwrap().to_string_lossy().into_owned(),
        dir: dir.to_path_buf(),
        rows: meta.get("row_count").and_then(Value::as_u64),
        id_sum: meta.get("id_sum").and_then(|v| v.as_i64()).map(i128::from),
    }
}

struct Target {
    catalog: String,
    metadata_schema: Option<String>,
    data_path: PathBuf,
}

fn pg_reset(dsn: &str, schemas: &[String]) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (client, conn) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect to DLM_TEST_PG");
        tokio::spawn(conn);
        for s in schemas {
            client
                .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{s}\" CASCADE"))
                .await
                .unwrap();
        }
    });
}

fn target(env: &Env, work: &Path, cat: Cat, f: &Fixture) -> Target {
    let tag = format!("m1_{}_{}", f.format, f.name);
    let data_path = work.join(cat.name()).join(format!("{tag}_data"));
    let _ = std::fs::remove_dir_all(&data_path);
    match cat {
        Cat::Sqlite => {
            let db = work.join(cat.name()).join(format!("{tag}.sqlite"));
            let _ = std::fs::remove_file(&db);
            Target {
                catalog: format!("sqlite:{}", db.display()),
                metadata_schema: None,
                data_path,
            }
        }
        Cat::Postgres => {
            pg_reset(&env.pg, &[tag.clone(), format!("{tag}_dlm")]);
            Target {
                catalog: format!("postgres:{}", env.pg),
                metadata_schema: Some(tag),
                data_path,
            }
        }
    }
}

struct RunOut {
    code: i32,
    json: Value,
    stderr: String,
}

fn run(env: &Env, args: &[String]) -> RunOut {
    let out = Command::new(&env.bin)
        .args(args)
        .env("DLM_DUCKDB_BIN", &env.duckdb)
        .env_remove("AI_AGENT")
        .env_remove("DLM_CATALOG")
        .output()
        .expect("run ducklake-migrate");
    let stdout = String::from_utf8_lossy(&out.stdout);
    RunOut {
        code: out.status.code().unwrap_or(-1),
        json: serde_json::from_str(&stdout).unwrap_or(Value::Null),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

fn catalog_args(t: &Target) -> Vec<String> {
    let mut a = vec!["--catalog".to_string(), t.catalog.clone()];
    if let Some(m) = &t.metadata_schema {
        a.push("--metadata-schema".into());
        a.push(m.clone());
    }
    a
}

/// Verdict for one validation report (one reader).
fn verdict(report: &Value) -> (bool, Option<u64>, String) {
    let Some(t) = report.get("tables").and_then(|t| t.get(0)) else {
        return (false, None, "no validation report".into());
    };
    let passed = t.get("passed").and_then(Value::as_bool).unwrap_or(false);
    let mut notes = vec![];
    for tier in ["tier1", "tier2", "tier3"] {
        let r = &t[tier];
        let status = r["status"]["status"].as_str().unwrap_or("missing");
        if status != "passed" {
            let mut n = format!("{tier} {status}");
            if let Some(reason) = r["status"]["reason"].as_str() {
                n.push_str(&format!(": {reason}"));
            }
            for c in r["checks"].as_array().into_iter().flatten() {
                if c["passed"].as_bool() == Some(false) {
                    n.push_str(&format!(
                        "; {}: {}",
                        c["name"].as_str().unwrap_or(""),
                        c["detail"].as_str().unwrap_or("")
                    ));
                }
            }
            for p in r["parity"].as_array().into_iter().flatten() {
                for part in p["partitions"].as_array().into_iter().flatten() {
                    for m in part["mismatches"].as_array().into_iter().flatten() {
                        n.push_str(&format!(
                            "; {} {} lake={} source={}",
                            m["metric"].as_str().unwrap_or(""),
                            m["column"].as_str().unwrap_or(""),
                            m["ducklake"],
                            m["source"]
                        ));
                    }
                }
            }
            notes.push(n);
        }
    }
    let rows = t["tier3"]["parity"]
        .as_array()
        .and_then(|p| p.first())
        .and_then(|p| p["partitions"].as_array())
        .map(|parts| {
            parts
                .iter()
                .filter_map(|x| x["lake_rows"].as_str().and_then(|s| s.parse::<u64>().ok()))
                .sum()
        });
    (passed, rows, notes.join(" | "))
}

/// count(*) and sum(id) through the DuckLake extension.
fn lake_check(env: &Env, t: &Target, table: &str, f: &Fixture) -> (bool, String) {
    let attach = t.catalog.clone();
    let mut opts = vec!["READ_ONLY".to_string()];
    if let Some(m) = &t.metadata_schema {
        opts.push(format!("METADATA_SCHEMA '{m}'"));
    }
    let sql = format!(
        "ATTACH 'ducklake:{}' AS lake ({});\nSELECT count(*)::VARCHAR AS n, sum(id)::VARCHAR AS s FROM lake.main.\"{table}\";\n",
        attach.replace('\'', "''"),
        opts.join(", ")
    );
    let out = Command::new(&env.duckdb)
        .args(["-batch", "-bail", "-json", ":memory:"])
        .env_remove("AI_AGENT")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut c| {
            use std::io::Write;
            c.stdin.take().unwrap().write_all(sql.as_bytes())?;
            c.wait_with_output()
        });
    let Ok(out) = out else {
        return (false, "duckdb did not run".into());
    };
    let stdout = String::from_utf8_lossy(&out.stdout);
    let rows = dlm_validate::duckdb::parse_last_result(&stdout).unwrap_or_default();
    let Some(r) = rows.first() else {
        return (
            false,
            format!(
                "query failed: {}",
                String::from_utf8_lossy(&out.stderr)
                    .trim()
                    .chars()
                    .take(200)
                    .collect::<String>()
            ),
        );
    };
    let n: Option<u64> = r["n"].as_str().and_then(|s| s.parse().ok());
    let s: Option<i128> = r["s"].as_str().and_then(|s| s.parse().ok());
    let ok = n.is_some() && n == f.rows && (f.id_sum.is_none() || s == f.id_sum);
    (
        ok,
        format!(
            "{} {}/{}",
            if ok { "ok" } else { "MISMATCH" },
            n.map(|v| v.to_string()).unwrap_or("-".into()),
            s.map(|v| v.to_string()).unwrap_or("-".into())
        ),
    )
}

fn short(s: &str) -> String {
    let s: String = s.replace('|', "\\|").replace('\n', " ");
    if s.chars().count() > 300 {
        format!("{}...", s.chars().take(300).collect::<String>())
    } else {
        s
    }
}

fn last_error(stderr: &str) -> String {
    stderr
        .lines()
        .rev()
        .find(|l| l.contains("error"))
        .unwrap_or("")
        .to_string()
}

fn gate_one(env: &Env, work: &Path, cat: Cat, f: &Fixture) -> Vec<Row> {
    let t = target(env, work, cat, f);
    let table = f.name.clone();
    let spec = format!("gate.{}={}:{}", f.name, f.format, f.dir.display());
    let (first_reader, second_reader): (&str, Option<&str>) = match f.format {
        "iceberg" => ("extension", Some("reference")),
        _ => ("reference", None),
    };
    let mut args = vec!["-q".to_string(), "--json".into(), "migrate".into()];
    args.extend(catalog_args(&t));
    args.extend([
        "--data-path".into(),
        t.data_path.display().to_string(),
        "--table".into(),
        spec,
        "--reader".into(),
        first_reader.into(),
    ]);
    let m = run(env, &args);
    let row = |reader: &str, result: String, pass: bool, rows, lake: String, notes: String| Row {
        format: f.format,
        table: table.clone(),
        catalog: cat,
        reader: reader.to_string(),
        result,
        pass,
        rows,
        expected_rows: f.rows,
        lake_check: lake,
        notes,
    };
    let reader_name = |r: &str| match (f.format, r) {
        ("iceberg", "extension") => "iceberg_scan".to_string(),
        (fmt, "reference") => format!(
            "reference ({})",
            if fmt == "iceberg" { "pyiceberg" } else { "deltalake" }
        ),
        (_, r) => r.to_string(),
    };

    if EXPECT_REFUSED.contains(&f.name.as_str()) {
        let route = m.json["plan"]["tables"][0]["route"].as_str().unwrap_or("").to_string();
        let reason = m.json["plan"]["tables"][0]["route_reason"]
            .as_str()
            .unwrap_or("")
            .to_string();
        let ok = m.code == 3 && route == "refuse" && reason.contains("equality");
        return vec![row(
            "-",
            if ok {
                "refused (expected until M4)".into()
            } else {
                format!("UNEXPECTED (exit {}, route {route})", m.code)
            },
            ok,
            None,
            "-".into(),
            short(&reason),
        )];
    }

    let mut rows = vec![];
    if m.json.is_null() || m.json["validation"].is_null() {
        rows.push(row(
            &reader_name(first_reader),
            format!("ERROR (exit {})", m.code),
            false,
            None,
            "-".into(),
            short(&last_error(&m.stderr)),
        ));
        return rows;
    }
    let (lake_ok, lake) = lake_check(env, &t, &table, f);
    let (p, n, notes) = verdict(&m.json["validation"]);
    let pass = p && lake_ok;
    // A reader that can't read the source at all (deltalake and
    // typeWidening-preview) verifies nothing: say so instead of "FAIL".
    let result = if pass {
        "pass".to_string()
    } else if notes.contains("UNSUPPORTED") {
        "unverified (reader can't read the source)".to_string()
    } else {
        "FAIL".to_string()
    };
    rows.push(row(
        &reader_name(first_reader),
        result,
        pass,
        n,
        lake.clone(),
        short(&notes),
    ));
    if let Some(second) = second_reader {
        let mut a = vec!["-q".to_string(), "--json".into(), "validate".into()];
        a.extend(catalog_args(&t));
        a.extend(["--reader".into(), second.into()]);
        let v = run(env, &a);
        let (p, n, notes) = if v.json.is_null() {
            (false, None, last_error(&v.stderr))
        } else {
            verdict(&v.json)
        };
        let pass = p && lake_ok;
        rows.push(row(
            &reader_name(second),
            if pass { "pass".into() } else { "FAIL".into() },
            pass,
            n,
            lake,
            short(&notes),
        ));
    } else if f.format == "delta" {
        rows.push(row(
            "delta_scan",
            "n/a".into(),
            true,
            None,
            lake,
            "the toolchain's DuckDB has no delta extension".into(),
        ));
    }
    rows
}

fn render(rows: &[Row], env: &Env, started: &str) -> String {
    let mut o = String::new();
    let _ = writeln!(o, "# Milestone 1 gate\n");
    let _ = writeln!(
        o,
        "Generated by `scripts/m1-gate.sh` (test `crates/dlm-cli/tests/m1_gate.rs`) on {started}. \
         Each fixture is migrated with `ducklake-migrate migrate` (latest state, DuckLake 1.1) into a fresh \
         SQLite catalog and a fresh Postgres catalog (own METADATA_SCHEMA), then validated: tier 1 \
         (plan invariants), tier 2 (catalog invariants) and tier 3 (parity: count, null counts, min/max, \
         order-independent checksum) against each reader. *Rows* is the DuckLake row count from tier 3; \
         *DuckLake count/id_sum* re-reads the table through the DuckLake extension and compares \
         `count(*)` and `sum(id)` with the fixture's `fixtures.json`.\n"
    );
    let _ = writeln!(
        o,
        "DuckDB: `{}`. Fixtures: `{}`.\n",
        env.duckdb.display(),
        env.iceberg.display()
    );
    for (title, fmt) in [
        ("Iceberg (gating)", "iceberg"),
        ("Delta (milestone 2 preview, not gating)", "delta"),
    ] {
        let sel: Vec<&Row> = rows.iter().filter(|r| r.format == fmt).collect();
        if sel.is_empty() {
            continue;
        }
        let passed = sel.iter().filter(|r| r.pass).count();
        let _ = writeln!(o, "## {title}\n\n{passed} of {} checks passed.\n", sel.len());
        let _ = writeln!(
            o,
            "| Table | Catalog | Reader | Result | Rows | Expected rows | DuckLake count/id_sum | Notes |"
        );
        let _ = writeln!(o, "|---|---|---|---|---|---|---|---|");
        for r in sel {
            let _ = writeln!(
                o,
                "| `{}` | {} | {} | {} | {} | {} | {} | {} |",
                r.table,
                r.catalog.name(),
                r.reader,
                if r.pass {
                    r.result.clone()
                } else {
                    format!("**{}**", r.result)
                },
                r.rows.map(|n| n.to_string()).unwrap_or("-".into()),
                r.expected_rows.map(|n| n.to_string()).unwrap_or("-".into()),
                r.lake_check,
                r.notes
            );
        }
        let _ = writeln!(o);
    }
    o
}

fn gate() {
    let env = match env() {
        Ok(e) => e,
        Err(e) => panic!("m1 gate needs its environment: {e} (see scripts/m1-gate.sh)"),
    };
    let work = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(work.path().join("sqlite")).unwrap();
    std::fs::create_dir_all(work.path().join("postgres")).unwrap();
    let started = std::process::Command::new("date")
        .arg("-u")
        .arg("+%Y-%m-%d %H:%M UTC")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let mut fixtures: Vec<Fixture> = ICEBERG
        .iter()
        .map(|n| fixture("iceberg", &env.iceberg.join(n)))
        .collect();
    if let Some(d) = &env.delta {
        let mut names: Vec<PathBuf> = std::fs::read_dir(d)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.join("_delta_log").exists())
            .collect();
        names.sort();
        fixtures.extend(names.iter().map(|p| fixture("delta", p)));
    }
    let mut rows = vec![];
    for f in &fixtures {
        assert!(f.dir.exists(), "fixture {} missing at {}", f.name, f.dir.display());
        for cat in [Cat::Sqlite, Cat::Postgres] {
            let r = gate_one(&env, work.path(), cat, f);
            for x in &r {
                eprintln!(
                    "{:<8} {:<24} {:<9} {:<20} {:<28} {}",
                    x.format,
                    x.table,
                    x.catalog.name(),
                    x.reader,
                    x.result,
                    x.notes.chars().take(160).collect::<String>()
                );
            }
            rows.extend(r);
        }
    }
    let md = render(&rows, &env, &started);
    if let Some(dir) = env.report.parent() {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::write(&env.report, &md).unwrap();
    eprintln!("wrote {}", env.report.display());
    let failed: BTreeMap<String, String> = rows
        .iter()
        .filter(|r| r.format == "iceberg" && !r.pass)
        .map(|r| {
            (
                format!("{} {} {}", r.table, r.catalog.name(), r.reader),
                r.notes.clone(),
            )
        })
        .collect();
    assert!(failed.is_empty(), "M1 gate failed for: {failed:#?}");
    // Passed: drop the Postgres schemas (kept on failure for inspection).
    let schemas: Vec<String> = fixtures
        .iter()
        .flat_map(|f| {
            let tag = format!("m1_{}_{}", f.format, f.name);
            [format!("{tag}_dlm"), tag]
        })
        .collect();
    pg_reset(&env.pg, &schemas);
}

#[test]
#[ignore = "M1 gate: run scripts/m1-gate.sh or `cargo test -p dlm-cli --test m1_gate -- --ignored`"]
fn m1_gate() {
    gate();
}

#[test]
fn m1_gate_when_enabled() {
    if std::env::var("DLM_GATE").as_deref() != Ok("1") {
        eprintln!("DLM_GATE != 1; skipping the M1 gate (it is also the ignored test m1_gate)");
        return;
    }
    gate();
}
