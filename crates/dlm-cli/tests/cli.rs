//! End-to-end tests of the `ducklake-migrate` binary that need no Postgres.
//! The fixture tests use `DLM_ICEBERG_FIXTURES` (skipped when unset) and
//! `DLM_DUCKDB_BIN` for tier 3 (validated with `--no-parity` without it).

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn bin() -> PathBuf {
    std::env::var("DLM_GATE_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_BIN_EXE_ducklake-migrate")))
}

fn run(args: &[&str]) -> Output {
    Command::new(bin())
        .args(args)
        .env_remove("AI_AGENT")
        .env_remove("DLM_CATALOG")
        .env_remove("DLM_CONFIG")
        .output()
        .unwrap()
}

fn json(o: &Output) -> Value {
    serde_json::from_slice(&o.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not JSON ({e}): {}\nstderr: {}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    })
}

fn fixture(name: &str) -> Option<PathBuf> {
    let root = std::env::var("DLM_ICEBERG_FIXTURES").ok()?;
    let p = Path::new(&root).join(name);
    p.exists().then_some(p)
}

#[test]
fn stubs_and_caps() {
    let o = run(&["guard"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("milestone 5"));
    let o = run(&["--json", "caps"]);
    assert!(o.status.success());
    assert_eq!(json(&o)["max_snapshots"], 1_000_000);
}

#[test]
fn errors_never_show_the_password() {
    let o = run(&[
        "status",
        "--catalog",
        "postgres:host=127.0.0.1 port=1 user=x password=sekrit-pw dbname=x connect_timeout=2",
    ]);
    assert_eq!(o.status.code(), Some(1));
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(!all.contains("sekrit-pw"), "{all}");
}

#[test]
fn plan_needs_tables_and_history_is_latest_only() {
    let dir = tempfile::tempdir().unwrap();
    let cat = format!("sqlite:{}", dir.path().join("c.db").display());
    let o = run(&["plan", "--catalog", &cat, "--data-path", "/tmp/x/"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("no tables"));
    let o = run(&[
        "plan",
        "--catalog",
        &cat,
        "--data-path",
        "/tmp/x/",
        "--history",
        "full",
        "--table",
        "a=iceberg:/tmp/nowhere",
    ]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("milestone 3"));
}

#[test]
fn plan_apply_resume_validate_refs_status() {
    let Some(src) = fixture("v2_pos_deletes") else {
        eprintln!("DLM_ICEBERG_FIXTURES not set; skipping");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let cat = format!("sqlite:{}", dir.path().join("lake.sqlite").display());
    let data = dir.path().join("data");
    let plan_file = dir.path().join("plan.json");
    // Config file with the table; the target is renamed by flag.
    let cfg = dir.path().join("dlm.toml");
    std::fs::write(
        &cfg,
        format!(
            "catalog = \"{cat}\"\ndata_path = \"{}\"\n[[tables]]\nname = \"db.pos\"\nformat = \"auto\"\nlocation = \"{}\"\n",
            data.display(),
            src.display()
        ),
    )
    .unwrap();
    let cfg = cfg.to_str().unwrap();

    let o = run(&[
        "-c",
        cfg,
        "--json",
        "plan",
        "--rename",
        "db.pos=lake.orders",
        "-o",
        plan_file.to_str().unwrap(),
    ]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let p = json(&o);
    assert_eq!(p["status"], "planned");
    assert_eq!(p["tables"][0]["target"], "lake.orders");
    assert_eq!(p["tables"][0]["format"], "iceberg");
    assert_eq!(p["tables"][0]["route"], "metadata_only");
    assert!(p["tables"][0]["deletes"].as_u64().unwrap() > 0);
    let plan_id = p["plan_id"].as_str().unwrap().to_string();

    // Without a DuckDB binary or --bootstrap-ddl, apply refuses to create a catalog.
    let o = Command::new(bin())
        .args(["-c", cfg, "apply", "--plan", plan_file.to_str().unwrap()])
        .env_remove("DLM_DUCKDB_BIN")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("--bootstrap-ddl"));

    let o = Command::new(bin())
        .args([
            "-c",
            cfg,
            "--json",
            "apply",
            "--plan",
            plan_file.to_str().unwrap(),
            "--bootstrap-ddl",
        ])
        .env_remove("DLM_DUCKDB_BIN")
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let a = json(&o);
    assert_eq!(a["committed"], 1);
    assert_eq!(a["bootstrapped"], true);
    assert!(a["files_recorded"].as_u64().unwrap() > 5);

    // Resume: the same plan by id applies nothing twice.
    let o = run(&["-c", cfg, "--json", "apply", "--plan", &plan_id]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let a = json(&o);
    assert_eq!(a["committed"], 0);
    assert_eq!(a["skipped"], 1);

    // Validate (tier 3 only when a DuckDB binary is available).
    let has_duckdb = std::env::var("DLM_DUCKDB_BIN").is_ok_and(|b| Path::new(&b).exists());
    let mut args = vec!["-c", cfg, "--json", "validate", "--reader", "extension"];
    if !has_duckdb {
        args.push("--no-parity");
    }
    let o = run(&args);
    let v = json(&o);
    let t = &v["tables"][0];
    assert_eq!(t["table"], "lake.orders");
    assert_eq!(t["tier1"]["status"]["status"], "passed");
    assert_eq!(t["tier2"]["status"]["status"], "passed", "{t:#}");
    if has_duckdb {
        assert_eq!(o.status.code(), Some(0), "{t:#}");
        assert_eq!(t["tier3"]["parity"][0]["partitions"][0]["lake_rows"], "839");
    } else {
        assert_eq!(o.status.code(), Some(2));
    }

    let o = run(&["-c", cfg, "--json", "refs"]);
    let r = json(&o);
    assert_eq!(r["refs"][0]["ref_name"], "main");
    assert_eq!(r["refs"][0]["status"], "mapped");
    assert_eq!(r["refs"][0]["ducklake_snapshot_id"], 1);

    let o = run(&["-c", cfg, "--json", "status"]);
    let s = json(&o);
    let tables = &s["summary"]["tables"];
    assert_eq!(tables[0]["table"], "lake.orders");
    assert_eq!(tables[0]["data_files"], 5);
    assert!(tables[0]["delete_files"].as_u64().unwrap() > 0);
    assert_eq!(s["summary"]["files_by_owner"]["shared"], 5);

    // Planning the same table again is refused (it exists now): exit 3.
    let o = run(&["-c", cfg, "--json", "plan", "--rename", "db.pos=lake.orders"]);
    assert_eq!(o.status.code(), Some(3));
    assert_eq!(json(&o)["tables"][0]["route"], "refuse");
}
