//! The rewrite executor against a real DuckDB CLI with the DuckLake
//! extension, into a SQLite DuckLake catalog, each table validated with
//! dlm-validate tier 3 parity against an independent reading of the source.
//!
//! Needs `DLM_DUCKDB_BIN`; skips (passes with a note) when it's unset. The
//! ORC/CSV/non-k=v fixtures come from scripts/fixtures/make_rewrite_fixtures.py
//! (python from `DLM_REFERENCE_PYTHON`, default /opt/dlm-venv/bin/python);
//! Iceberg and Delta fixtures from `DLM_ICEBERG_FIXTURES` / `DLM_FIXTURES`.

use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::plan::{
    CatalogUsage, PlannedColumn, PlannedPartitionField, PlannedPartitionSpec, Route, TableKey, TablePlan,
};
use dlm_model::reader::{LoadOptions, SourceReader as _};
use dlm_model::schema::{DataType, Field, TimeUnit};
use dlm_model::spec::SpecVersion;
use dlm_model::table::{Blocker, BlockerKind, RewriteReason, SourceFormat, SpecId, TableLocator, Transform};
use dlm_model::value::Value;
use dlm_planner::{PlannerInput, PlannerOptions};
use dlm_rewrite::{BatchLimits, RewriteConfig, RewriteReport, SourceFile, SourceRelation, rewrite_table};
use dlm_validate::TierReport;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier3::{LakeTarget, ParityConfig, Partitioning, SourceReader, check_parity};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn duckdb() -> Option<PathBuf> {
    match std::env::var("DLM_DUCKDB_BIN").ok().filter(|s| !s.trim().is_empty()) {
        Some(b) => Some(b.into()),
        None => {
            eprintln!("DLM_DUCKDB_BIN unset; skipping DuckDB rewrite test");
            None
        }
    }
}

fn python() -> Option<PathBuf> {
    let p: PathBuf = std::env::var("DLM_REFERENCE_PYTHON")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "/opt/dlm-venv/bin/python".into())
        .into();
    if p.exists() {
        Some(p)
    } else {
        eprintln!("no reference python at {}; skipping", p.display());
        None
    }
}

fn repo_file(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(rel)
}

fn fixture_dir(env: &str, default: &str, name: &str) -> Option<PathBuf> {
    let root: PathBuf = std::env::var(env).unwrap_or_else(|_| default.into()).into();
    let d = root.join(name);
    if d.exists() {
        Some(d)
    } else {
        eprintln!("fixture {} missing; skipping", d.display());
        None
    }
}

/// Generated ORC / CSV / non-k=v fixtures in a temp dir.
fn make_fixtures(py: &Path) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let out = std::process::Command::new(py)
        .arg("-I")
        .arg(repo_file("scripts/fixtures/make_rewrite_fixtures.py"))
        .arg("--out")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "fixture generator failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    dir
}

struct Lake {
    dir: tempfile::TempDir,
    catalog: String,
    data: String,
}

fn lake() -> Lake {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("data")).unwrap();
    let catalog = format!("sqlite:{}", dir.path().join("cat.sqlite").display());
    let data = format!("{}/", dir.path().join("data").display());
    Lake { dir, catalog, data }
}

fn config(bin: &Path, l: &Lake) -> RewriteConfig {
    let mut c = RewriteConfig::new(bin, l.catalog.clone(), l.data.clone(), l.dir.path().join("staging"));
    c.reference_script = repo_file("scripts/reference_reader.py");
    if let Some(py) = python() {
        c.reference_python = py;
    }
    c
}

fn col(id: i64, name: &str, ty: DataType) -> PlannedColumn {
    PlannedColumn {
        column_id: id,
        name: name.into(),
        ty,
        nullable: true,
        initial_default: None,
        default_value: None,
        children: vec![],
    }
}

fn hand_plan(
    table: &str,
    format: SourceFormat,
    location: &Path,
    columns: Vec<PlannedColumn>,
    spec: &[(i64, Transform)],
    reason: RewriteReason,
) -> TablePlan {
    let loc = ObjectUrl::parse(&location.display().to_string()).unwrap();
    TablePlan {
        key: TableKey(0),
        source: TableLocator::new(TableIdent::new(["src"], table), format, loc.clone()),
        source_format: format,
        source_uuid: None,
        target_schema: "rw".into(),
        target_table: table.into(),
        table_uuid: uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, loc.as_str().as_bytes()),
        path: loc.as_dir(),
        columns,
        reserved_columns: vec![],
        partition_specs: if spec.is_empty() {
            vec![]
        } else {
            vec![PlannedPartitionSpec {
                index: 0,
                source_spec: SpecId(0),
                fields: spec
                    .iter()
                    .enumerate()
                    .map(|(i, (c, t))| PlannedPartitionField {
                        key_index: i as u32,
                        column_id: *c,
                        transform: t.clone(),
                        source_position: i as u32,
                    })
                    .collect(),
            }]
        },
        name_maps: vec![],
        route: Route::Rewrite(reason),
        options: BTreeMap::from([("auto_compact".to_string(), "false".to_string())]),
        refs: vec![],
        source_watermark: Some("snapshot-1".into()),
    }
}

/// Plan a real source table through dlm-planner with rewrites enabled.
async fn planned(format: SourceFormat, dir: &Path, name: &str, force: Option<&str>) -> TablePlan {
    let storage = Arc::new(dlm_storage::Storage::local());
    let loc = TableLocator::new(
        TableIdent::new(["fx"], name),
        format,
        ObjectUrl::parse(&dir.display().to_string()).unwrap(),
    );
    let mut st = match format {
        SourceFormat::Iceberg => dlm_source_iceberg::IcebergReader::new(storage)
            .load(&loc, &LoadOptions::default())
            .await
            .unwrap(),
        SourceFormat::Delta => dlm_source_delta::DeltaReader::new(storage)
            .load(&loc, &LoadOptions::default())
            .await
            .unwrap(),
        _ => unreachable!(),
    };
    if let Some(f) = force {
        // Exercise the rewrite route on a table that would otherwise go
        // metadata-only (the blocker a Hive drift check would raise).
        st.blockers.push(Blocker::table(BlockerKind::TypeDrift, f));
    }
    let input = PlannerInput {
        table: st,
        footers: HashMap::new(),
        target_schema: "rw".into(),
        target_table: name.into(),
    };
    let mut opts = PlannerOptions::new(
        ObjectUrl::parse("/tmp/unused-data-path").unwrap(),
        uuid::Uuid::from_u128(9),
    );
    opts.rewrite = true;
    let usage = CatalogUsage {
        has_catalog_indexes: true,
        ..Default::default()
    };
    let p = dlm_planner::plan(
        vec![input],
        &dlm_ducklake::target_features(SpecVersion::V1_1),
        &usage,
        &opts,
    )
    .unwrap();
    let t = p.tables.into_iter().next().unwrap();
    assert!(matches!(t.route, Route::Rewrite(_)), "{:?}", t.route);
    assert!(p.snapshots.is_empty(), "rewrite tables get no planned snapshots");
    t
}

fn target(l: &Lake, t: &TablePlan) -> LakeTarget {
    LakeTarget {
        catalog: l.catalog.clone(),
        data_path: Some(l.data.clone()),
        metadata_schema: None,
        schema: t.target_schema.clone(),
        table: t.target_table.clone(),
        as_of_snapshot: None,
    }
}

async fn parity(bin: &Path, l: &Lake, t: &TablePlan, src: SourceReader, part: Partitioning) -> TierReport {
    let mut cfg = ParityConfig::new(DuckDbCli::new(bin));
    cfg.partitioning = part;
    cfg.reference = Some(dlm_validate::tier3::ReferenceReader {
        python: python().unwrap_or_else(|| "/opt/dlm-venv/bin/python".into()),
        script: repo_file("scripts/reference_reader.py"),
        timeout: std::time::Duration::from_secs(600),
    });
    check_parity(&cfg, &target(l, t), &[src]).await
}

fn parquet_relation(name: &str, path: &Path) -> SourceReader {
    SourceReader::Relation {
        name: name.into(),
        setup_sql: vec![],
        relation: format!("read_parquet('{}')", path.display()),
    }
}

/// Query the lake (read-only) through the CLI.
async fn lake_query(bin: &Path, l: &Lake, sql: &str) -> Vec<dlm_validate::duckdb::JsonRow> {
    let cli = DuckDbCli::new(bin);
    cli.query_json(&format!(
        "ATTACH 'ducklake:{}' AS l (READ_ONLY, DATA_PATH '{}');\n{sql}",
        l.catalog, l.data
    ))
    .await
    .unwrap()
}

fn cell(r: &dlm_validate::duckdb::JsonRow, k: &str) -> String {
    dlm_validate::duckdb::cell(r, k).unwrap_or_default()
}

/// Every rewrite file is DuckLake-owned and lives under DATA_PATH.
fn check_files(l: &Lake, r: &RewriteReport) {
    assert!(!r.files.is_empty());
    let data = ObjectUrl::parse(&l.data).unwrap();
    for f in &r.files {
        assert!(
            f.path.as_str().starts_with(data.as_str()),
            "{} outside {}",
            f.path,
            data
        );
        assert_eq!(f.owner, dlm_rewrite::FileOwner::Ducklake);
        assert!(f.size > 0);
    }
    assert!(r.soft_deleted_data_purged);
}

/// (path, size, mtime) of every file under `dir`: the source must not change.
fn tree(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut out = vec![];
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                stack.push(e.path());
            } else {
                out.push((e.path(), m.len(), m.modified().unwrap()));
            }
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn orc_table_staged_through_pyarrow() {
    let (Some(bin), Some(py)) = (duckdb(), python()) else {
        return;
    };
    let fx = make_fixtures(&py);
    let l = lake();
    let orc_dir = fx.path().join("orc");
    let t = hand_plan(
        "orc_events",
        SourceFormat::Hive,
        &orc_dir,
        vec![
            col(1, "id", DataType::Int64),
            col(2, "name", DataType::String),
            col(
                3,
                "amount",
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            col(4, "day", DataType::Date),
            col(5, "ts", DataType::Timestamp { unit: TimeUnit::Micros }),
            col(6, "score", DataType::Float64),
            col(
                7,
                "tags",
                DataType::List {
                    element: Box::new(Field::new(8, "element", DataType::String, true)),
                },
            ),
        ],
        &[(4, Transform::Month)],
        RewriteReason::NonParquet("2 ORC files".into()),
    );
    let before = tree(&orc_dir);
    let cfg = config(&bin, &l);
    let src = SourceRelation::staged("orc", orc_dir.display().to_string());
    let r = rewrite_table(&cfg, &t, &src).await.unwrap();
    assert_eq!(r.rows, 120);
    assert_eq!(r.partition_keys, vec!["month(\"day\")"]);
    assert_eq!((r.batches_total, r.batches_run), (1, 1));
    check_files(&l, &r);
    assert!(
        r.files.iter().all(|f| f.path.as_str().contains("/month=")),
        "{:?}",
        r.files
    );
    // Staged copy is removed after success; the source is untouched.
    assert!(!cfg.staging_dir.join(t.table_uuid.to_string()).exists());
    assert_eq!(before, tree(&orc_dir));

    let rep = parity(
        &bin,
        &l,
        &t,
        parquet_relation("pyarrow-written truth", &fx.path().join("expected/orc.parquet")),
        Partitioning::WholeTable,
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
}

#[tokio::test]
async fn csv_text_table_in_batches() {
    let (Some(bin), Some(py)) = (duckdb(), python()) else {
        return;
    };
    let fx = make_fixtures(&py);
    let l = lake();
    let csv = fx.path().join("csv");
    let t = hand_plan(
        "csv_orders",
        SourceFormat::Hive,
        &csv,
        vec![
            col(1, "id", DataType::Int64),
            col(2, "label", DataType::String),
            col(3, "qty", DataType::Int32),
            col(4, "price", DataType::Float64),
            col(5, "day", DataType::Date),
            col(6, "ok", DataType::Boolean),
        ],
        &[],
        RewriteReason::NonParquet("TextInputFormat".into()),
    );
    let files: Vec<SourceFile> = ["a.csv", "b.csv"]
        .iter()
        .map(|f| SourceFile::new(ObjectUrl::parse(&csv.join(f).display().to_string()).unwrap()))
        .collect();
    let mut cfg = config(&bin, &l);
    cfg.limits = BatchLimits {
        max_files_per_batch: 1,
        ..Default::default()
    };
    let r = rewrite_table(&cfg, &t, &SourceRelation::csv(files, vec!["header = true".into()]))
        .await
        .unwrap();
    assert_eq!((r.rows, r.batches_total, r.batches_run), (50, 2, 2));
    check_files(&l, &r);
    let rep = parity(
        &bin,
        &l,
        &t,
        parquet_relation("pyarrow-written truth", &fx.path().join("expected/csv.parquet")),
        Partitioning::WholeTable,
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
}

fn days(iso: &str) -> i32 {
    // Days since 1970-01-01 for YYYY-MM-DD (civil-from-days inverse).
    let p: Vec<i64> = iso.split('-').map(|x| x.parse().unwrap()).collect();
    let (y, m, d) = (p[0] - if p[1] <= 2 { 1 } else { 0 }, p[1], p[2]);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146097 + doe - 719468) as i32
}

#[tokio::test]
async fn non_kv_parquet_layout_with_catalog_partitions_resumes_after_failure() {
    let (Some(bin), Some(py)) = (duckdb(), python()) else {
        return;
    };
    let fx = make_fixtures(&py);
    let l = lake();
    let root = fx.path().join("nonkv");
    let catalog: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(root.join("catalog.json")).unwrap()).unwrap();
    let mut files = vec![];
    for p in catalog["partitions"].as_array().unwrap() {
        let vals = vec![
            ("dt".to_string(), Value::Date(days(p["values"]["dt"].as_str().unwrap()))),
            (
                "region".to_string(),
                Value::String(p["values"]["region"].as_str().unwrap().into()),
            ),
        ];
        for f in p["files"].as_array().unwrap() {
            let path = f.as_str().unwrap();
            let size = std::fs::metadata(path).unwrap().len();
            files.push(
                SourceFile::new(ObjectUrl::parse(path).unwrap())
                    .with_partition(vals.clone())
                    .with_size(size),
            );
        }
    }
    let t = hand_plan(
        "nonkv_events",
        SourceFormat::Hive,
        &root,
        vec![
            col(1, "id", DataType::Int64),
            col(2, "event", DataType::String),
            col(3, "weight", DataType::Float64),
            col(4, "dt", DataType::Date),
            col(5, "region", DataType::String),
        ],
        &[(4, Transform::Identity), (5, Transform::Identity)],
        RewriteReason::NonHivePartitionLayout,
    );
    let src = SourceRelation::parquet(files);
    let mut cfg = config(&bin, &l);
    cfg.limits = BatchLimits {
        max_files_per_batch: 2,
        ..Default::default()
    };

    // Simulated failure: the last partition's file is unreadable mid-table.
    let victim = root.join("2024/03/apac/part-0.parquet");
    let hidden = root.join("hidden.bin");
    std::fs::rename(&victim, &hidden).unwrap();
    let err = rewrite_table(&cfg, &t, &src).await.unwrap_err();
    eprintln!("expected failure: {err}");
    std::fs::rename(&hidden, &victim).unwrap();
    let before = tree(&root);

    // Three of four batches committed, each its own snapshot.
    let rows = lake_query(&bin, &l, "SELECT count(*) AS n FROM l.rw.nonkv_events;").await;
    let committed: u64 = cell(&rows[0], "n").parse().unwrap();
    assert!(committed > 0 && committed < 86, "{committed}");

    // Lose the local progress record: the catalog's commit_extra_info alone
    // must be enough to resume without duplicating rows.
    let progress = l
        .dir
        .path()
        .join("staging/progress")
        .join(format!("{}.json", t.table_uuid));
    assert!(progress.exists());
    std::fs::remove_file(&progress).unwrap();
    // Different limits on resume are ignored: the recorded ones keep keys stable.
    cfg.limits.max_files_per_batch = 100;

    let r = rewrite_table(&cfg, &t, &src).await.unwrap();
    assert!(r.resumed);
    assert_eq!((r.batches_total, r.batches_skipped, r.batches_run), (4, 3, 1), "{r:#?}");
    assert_eq!(r.rows, 86);
    assert_eq!(r.partition_keys, vec!["\"dt\"", "\"region\""]);
    check_files(&l, &r);
    assert!(
        r.files
            .iter()
            .any(|f| f.path.as_str().contains("dt=2024-03-01/region=apac/")),
        "{:?}",
        r.files
    );
    assert_eq!(before, tree(&root), "the source must not change");

    // Idempotent: a third run does nothing.
    let again = rewrite_table(&cfg, &t, &src).await.unwrap();
    assert_eq!((again.batches_run, again.batches_skipped, again.rows), (0, 4, 86));

    // commit_extra_info carries the source ids on every rewrite snapshot.
    let snaps = lake_query(
        &bin,
        &l,
        "SELECT author, commit_extra_info FROM l.snapshots() WHERE author IS NOT NULL ORDER BY snapshot_id;",
    )
    .await;
    assert_eq!(snaps.len(), 5, "1 create + 4 batches: {snaps:?}");
    for s in &snaps {
        assert_eq!(cell(s, "author"), "ducklake-migrate");
        let info: serde_json::Value = serde_json::from_str(&cell(s, "commit_extra_info")).unwrap();
        assert_eq!(info["source_id"], "snapshot-1");
        assert_eq!(info["format"], "hive");
        assert_eq!(info["rewrite"]["table_uuid"], t.table_uuid.to_string());
    }

    let rep = parity(
        &bin,
        &l,
        &t,
        parquet_relation("generator truth", &fx.path().join("expected/nonkv.parquet")),
        Partitioning::GroupBy(vec!["dt".into(), "region".into()]),
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
    assert_eq!(rep.parity[0].partitions.len(), 4);
}

#[tokio::test]
async fn iceberg_equality_deletes_through_iceberg_scan() {
    let Some(bin) = duckdb() else { return };
    let Some(dir) = fixture_dir(
        "DLM_ICEBERG_FIXTURES",
        "/tmp/dlm-fixtures/iceberg",
        "v2_equality_deletes",
    ) else {
        return;
    };
    let fx: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("fixtures.json")).unwrap()).unwrap();
    let t = planned(SourceFormat::Iceberg, &dir, "v2_equality_deletes", None).await;
    assert!(
        matches!(&t.route, Route::Rewrite(RewriteReason::KeyBasedDeletes(r)) if r.contains("equality")),
        "{:?}",
        t.route
    );
    let l = lake();
    let meta = dir.join(fx["metadata"].as_str().unwrap());
    let src = SourceRelation::iceberg(meta.display().to_string());
    let before = tree(&dir);
    let r = rewrite_table(&config(&bin, &l), &t, &src).await.unwrap();
    assert_eq!(r.rows, fx["row_count"].as_u64().unwrap());
    check_files(&l, &r);
    assert_eq!(before, tree(&dir));

    // Spark's own numbers for the table (deletes applied).
    let rows = lake_query(&bin, &l, "SELECT sum(id) AS s FROM l.rw.v2_equality_deletes;").await;
    assert_eq!(cell(&rows[0], "s"), fx["id_sum"].to_string());
    // pyiceberg can't read equality deletes yet, so parity runs against
    // iceberg_scan (single-reader verified, as the design notes).
    let rep = parity(
        &bin,
        &l,
        &t,
        SourceReader::IcebergScan {
            location: dir.display().to_string(),
            metadata: Some(meta.display().to_string()),
        },
        Partitioning::GroupBy(vec!["category".into()]),
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
}

#[tokio::test]
async fn iceberg_partitioned_batches_by_identity_partition() {
    let Some(bin) = duckdb() else { return };
    let Some(dir) = fixture_dir("DLM_ICEBERG_FIXTURES", "/tmp/dlm-fixtures/iceberg", "v2_partitioned") else {
        return;
    };
    let t = planned(SourceFormat::Iceberg, &dir, "v2_partitioned", Some("forced for test")).await;
    let l = lake();
    let fx: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("fixtures.json")).unwrap()).unwrap();
    let meta = fx["metadata"]
        .as_str()
        .map(|m| dir.join(m).display().to_string())
        .unwrap_or_else(|| dir.display().to_string());
    let r = rewrite_table(&config(&bin, &l), &t, &SourceRelation::iceberg(meta.clone()))
        .await
        .unwrap();
    assert_eq!(r.rows, fx["row_count"].as_u64().unwrap());
    assert!(
        r.partition_keys.contains(&"\"category\"".to_string()),
        "{:?}",
        r.partition_keys
    );
    assert!(r.batches_total > 1, "one batch per category: {r:#?}");
    check_files(&l, &r);
    // Independent reader: pyiceberg through the reference reader.
    let rep = parity(
        &bin,
        &l,
        &t,
        SourceReader::Reference {
            format: SourceFormat::Iceberg,
            location: dir.display().to_string(),
            metadata: Some(meta),
        },
        Partitioning::GroupBy(vec!["category".into()]),
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
}

#[tokio::test]
async fn delta_table_staged_by_reference_reader() {
    let (Some(bin), Some(_py)) = (duckdb(), python()) else {
        return;
    };
    let Some(dir) = fixture_dir("DLM_FIXTURES", "/tmp/dlm-fixtures", "delta/dv") else {
        return;
    };
    let t = planned(SourceFormat::Delta, &dir, "dv", Some("forced: stage through deltalake")).await;
    let l = lake();
    let src = SourceRelation::staged("delta", dir.display().to_string());
    let before = tree(&dir);
    let r = rewrite_table(&config(&bin, &l), &t, &src).await.unwrap();
    assert_eq!(r.source, "reference_reader:delta");
    // Spark's numbers (deletion vectors applied).
    assert_eq!(r.rows, 533);
    let rows = lake_query(&bin, &l, "SELECT sum(id) AS s FROM l.rw.dv;").await;
    assert_eq!(cell(&rows[0], "s"), "266332");
    check_files(&l, &r);
    assert_eq!(before, tree(&dir));
    let rep = parity(
        &bin,
        &l,
        &t,
        SourceReader::Reference {
            format: SourceFormat::Delta,
            location: dir.display().to_string(),
            metadata: None,
        },
        Partitioning::WholeTable,
    )
    .await;
    assert!(rep.passed(), "{rep:#?}");
}

#[tokio::test]
async fn refuses_a_table_it_did_not_create() {
    let Some(bin) = duckdb() else { return };
    let l = lake();
    let cli = DuckDbCli::new(&bin);
    cli.run(&format!(
        "ATTACH 'ducklake:{}' AS l (DATA_PATH '{}'); CREATE SCHEMA l.rw; CREATE TABLE l.rw.taken (id BIGINT);",
        l.catalog, l.data
    ))
    .await
    .unwrap();
    let t = hand_plan(
        "taken",
        SourceFormat::Hive,
        l.dir.path(),
        vec![col(1, "id", DataType::Int64)],
        &[],
        RewriteReason::Other("x".into()),
    );
    let src = SourceRelation::new(dlm_rewrite::RelationKind::Sql {
        name: "values".into(),
        setup_sql: vec![],
        relation: "(VALUES (1)) AS v(id)".into(),
    });
    let err = rewrite_table(&config(&bin, &l), &t, &src).await.unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");
    // And a metadata-only route is not ours to execute.
    let mut m = t.clone();
    m.route = Route::MetadataOnly;
    assert!(rewrite_table(&config(&bin, &l), &m, &src).await.is_err());
}
