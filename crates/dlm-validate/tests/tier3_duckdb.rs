//! Tier 3 (and tier 2 on an extension-built catalog) through a real DuckDB
//! CLI with the DuckLake extension. Skips unless `DLM_DUCKDB_BIN` is set.
//!
//! The DuckLake table is created by the CLI itself, the same rows are
//! written to Parquet as the "source", parity must pass, and must fail once
//! one value is changed.

use dlm_model::table::SourceFormat;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier2::{TableExpectation, Tier2Options, check_catalog};
use dlm_validate::tier3::*;
use dlm_validate::{TableReport, TierStatus, ValidationReport};
use std::path::Path;

fn cli() -> Option<DuckDbCli> {
    let c = DuckDbCli::from_env();
    if c.is_none() {
        eprintln!("DLM_DUCKDB_BIN unset; skipping DuckDB tier 3 test");
    }
    c
}

const ROWS: &str = "
    (1, 1.5, 'a', {'a': 1, 'b': 'x'}, [1, 2], 1),
    (2, 'NaN'::DOUBLE, NULL, NULL, [], 1),
    (3, -0.0, 'c', {'a': NULL, 'b': 'z'}, NULL, 2),
    (4, NULL, 'd''q', {'a': 4, 'b': NULL}, [NULL, 3], 2),
    (5, 0.0, '', {'a': 5, 'b': ''}, [5], NULL),
    (6, 1e300, 'f', {'a': 6, 'b': 'w'}, [6, 6, 6], 3)";

struct Lake {
    dir: tempfile::TempDir,
    catalog: String,
}

impl Lake {
    fn path(&self, p: &str) -> String {
        self.dir.path().join(p).display().to_string()
    }
}

async fn build(cli: &DuckDbCli) -> Lake {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir_all(d.join("data")).unwrap();
    let catalog = format!("sqlite:{}", d.join("cat.sqlite").display());
    let sql = format!(
        "ATTACH 'ducklake:{catalog}' AS l (DATA_PATH '{data}/', DATA_INLINING_ROW_LIMIT 0);
         CREATE TABLE l.main.t(id BIGINT, x DOUBLE, s VARCHAR, st STRUCT(a INTEGER, b VARCHAR), li INTEGER[], p INTEGER);
         INSERT INTO l.main.t VALUES {ROWS};
         INSERT INTO l.main.t VALUES (7, 2.5, 'g', NULL, [7], 3), (8, 3.5, 'h', NULL, [8], 3);
         DELETE FROM l.main.t WHERE id = 8;
         COPY (SELECT * FROM l.main.t) TO '{src}' (FORMAT parquet);
         COPY (SELECT * FROM l.main.t ORDER BY id DESC) TO '{rev}' (FORMAT parquet);
         COPY (SELECT *, 'x' AS _hoodie_commit_time FROM l.main.t) TO '{hud}' (FORMAT parquet);
         COPY (SELECT * REPLACE (CASE WHEN id = 3 THEN 'C' ELSE s END AS s) FROM l.main.t) TO '{bad}' (FORMAT parquet);
         COPY (SELECT * FROM l.main.t WHERE p IS NOT NULL) TO '{hive}' (FORMAT parquet, PARTITION_BY (p));
         SELECT 1 AS ok;",
        data = d.join("data").display(),
        src = d.join("src.parquet").display(),
        rev = d.join("rev.parquet").display(),
        hud = d.join("hudi.parquet").display(),
        bad = d.join("bad.parquet").display(),
        hive = d.join("hive").display(),
    );
    cli.query_json(&sql).await.expect("build DuckLake fixture");
    Lake { dir, catalog }
}

fn lake_target(l: &Lake) -> LakeTarget {
    LakeTarget {
        catalog: l.catalog.clone(),
        data_path: Some(format!("{}/", l.path("data"))),
        metadata_schema: None,
        schema: "main".into(),
        table: "t".into(),
        as_of_snapshot: None,
    }
}

fn parquet(p: impl AsRef<Path>) -> SourceReader {
    SourceReader::Parquet {
        paths: vec![p.as_ref().display().to_string()],
        hive_partitioning: false,
    }
}

#[tokio::test]
async fn parity_passes_then_fails_on_one_changed_value() {
    let Some(cli) = cli() else { return };
    let l = build(&cli).await;
    let lake = lake_target(&l);
    let mut cfg = ParityConfig::new(cli.clone());

    // Same rows, same order / reversed order / extra hidden column: pass.
    for src in ["src.parquet", "rev.parquet", "hudi.parquet"] {
        let r = check_parity(&cfg, &lake, &[parquet(l.dir.path().join(src))]).await;
        assert!(r.passed(), "{src}: {r:#?}");
        assert_eq!(r.parity[0].partitions[0].lake_rows.as_deref(), Some("7"));
    }
    let r = check_parity(&cfg, &lake, &[parquet(l.dir.path().join("hudi.parquet"))]).await;
    assert_eq!(r.parity[0].excluded_source_columns, vec!["_hoodie_commit_time"]);

    // Per-partition variants and sampling.
    cfg.partitioning = Partitioning::GroupBy(vec!["p".into()]);
    let r = check_parity(&cfg, &lake, &[parquet(l.dir.path().join("rev.parquet"))]).await;
    assert!(r.passed(), "{r:#?}");
    assert_eq!(r.parity[0].partitions.len(), 4, "{r:#?}");
    cfg.partitioning = Partitioning::Filters(vec![
        PartitionFilter {
            label: "small".into(),
            predicate: "id <= 3".into(),
        },
        PartitionFilter {
            label: "big".into(),
            predicate: "id > 3".into(),
        },
    ]);
    cfg.sample = Some(Sample {
        key_column: "id".into(),
        one_in: 2,
    });
    let r = check_parity(&cfg, &lake, &[parquet(l.dir.path().join("src.parquet"))]).await;
    assert!(r.passed(), "{r:#?}");

    // One changed value: count passes, min/max/checksum mismatch in the
    // partition holding it only.
    cfg.sample = None;
    let r = check_parity(&cfg, &lake, &[parquet(l.dir.path().join("bad.parquet"))]).await;
    assert_eq!(r.status, TierStatus::Failed, "{r:#?}");
    let small = r.parity[0].partitions.iter().find(|p| p.label == "small").unwrap();
    let big = r.parity[0].partitions.iter().find(|p| p.label == "big").unwrap();
    assert!(big.mismatches.is_empty(), "{big:#?}");
    let metrics: Vec<&str> = small.mismatches.iter().map(|m| m.metric.as_str()).collect();
    assert!(metrics.contains(&"checksum"), "{small:#?}");
    assert!(!metrics.contains(&"count"));

    // The report carries both values and renders.
    let mut t = TableReport::new("main.t");
    t.set_tier(r);
    let mut rep = ValidationReport::new(uuid::Uuid::nil());
    rep.tables.push(t.finish());
    assert!(!rep.passed());
    let md = rep.to_markdown();
    assert!(md.contains("| small | checksum |"), "{md}");
}

#[tokio::test]
async fn hive_auto_reader_and_schema_differences() {
    let Some(cli) = cli() else { return };
    let l = build(&cli).await;
    let lake = lake_target(&l);
    let mut cfg = ParityConfig::new(cli.clone());
    cfg.partitioning = Partitioning::Filters(vec![PartitionFilter {
        label: "partitioned".into(),
        predicate: "p IS NOT NULL".into(),
    }]);
    let src = SourceReader::Auto {
        format: SourceFormat::Hive,
        location: l.path("hive"),
        metadata: None,
    };
    let r = check_parity(&cfg, &lake, &[src]).await;
    // Hive partition values come back typed by inference (BIGINT vs
    // INTEGER): a type warning, but values agree.
    assert!(r.passed(), "{r:#?}");

    // A source missing a column fails the column alignment.
    let rel = SourceReader::Relation {
        name: "projection".into(),
        setup_sql: vec![],
        relation: format!("(SELECT * EXCLUDE (li) FROM read_parquet('{}'))", l.path("src.parquet")),
    };
    cfg.partitioning = Partitioning::WholeTable;
    let r = check_parity(&cfg, &lake, &[rel]).await;
    assert_eq!(r.status, TierStatus::Failed);
    assert!(
        r.checks
            .iter()
            .any(|c| !c.passed && c.name.starts_with("columns_aligned"))
    );
}

#[tokio::test]
async fn tier2_on_extension_built_catalog() {
    let Some(cli) = cli() else { return };
    let l = build(&cli).await;
    let exp = vec![TableExpectation {
        schema: "main".into(),
        table: "t".into(),
        expected_live_rows: Some(7),
        reserved_column_ids: vec![],
    }];
    let r = check_catalog(&l.catalog, &exp, &Tier2Options::default()).await;
    assert!(r["main.t"].passed(), "{:#?}", r["main.t"]);
    let exp = vec![TableExpectation {
        expected_live_rows: Some(8),
        ..exp[0].clone()
    }];
    let r = check_catalog(&l.catalog, &exp, &Tier2Options::default()).await;
    assert!(!r["main.t"].passed());
}

#[tokio::test]
async fn missing_reader_is_an_error() {
    let Some(cli) = cli() else { return };
    let l = build(&cli).await;
    let mut cfg = ParityConfig::new(cli);
    cfg.reference = Some(ReferenceReader {
        python: "/nonexistent/python".into(),
        script: "/nonexistent/reference_reader.py".into(),
        timeout: std::time::Duration::from_secs(5),
    });
    let src = SourceReader::Reference {
        format: SourceFormat::Hudi,
        location: l.path("hive"),
        metadata: None,
    };
    let r = check_parity(&cfg, &lake_target(&l), &[src]).await;
    assert!(!r.passed());
    let r = check_parity(&cfg, &lake_target(&l), &[]).await;
    assert!(matches!(r.status, TierStatus::Error(_)));
}

/// Tier 2 counts inlined data the way DuckLake does: inlined rows (minus
/// inlined rows deleted later) and inlined deletions of file rows, on SQLite
/// and (with `DLM_TEST_PG`) Postgres catalogs written by the extension.
#[tokio::test]
async fn tier2_counts_inlined_data() {
    let Some(cli) = cli() else { return };
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir_all(d.join("data")).unwrap();
    let mut catalogs = vec![(format!("sqlite:{}", d.join("cat.sqlite").display()), None)];
    if let Ok(dsn) = std::env::var("DLM_TEST_PG") {
        catalogs.push((
            format!("postgres:{dsn}"),
            Some(format!("inl_{}", uuid::Uuid::new_v4().simple())),
        ));
    } else {
        eprintln!("note: DLM_TEST_PG is unset; Postgres variant skipped");
    }
    for (catalog, schema) in catalogs {
        let meta = schema
            .as_ref()
            .map(|s| format!(", METADATA_SCHEMA '{s}'"))
            .unwrap_or_default();
        let data = d.join("data").join(schema.as_deref().unwrap_or("sqlite"));
        std::fs::create_dir_all(&data).unwrap();
        let sql = format!(
            "ATTACH 'ducklake:{catalog}' AS l (DATA_PATH '{data}/', DATA_INLINING_ROW_LIMIT 0{meta});
             CREATE TABLE l.main.f AS SELECT range AS id FROM range(10);
             DETACH l;
             ATTACH 'ducklake:{catalog}' AS l (DATA_INLINING_ROW_LIMIT 100{meta});
             DELETE FROM l.main.f WHERE id < 3;
             CREATE TABLE l.main.i (id INTEGER);
             INSERT INTO l.main.i SELECT range FROM range(5);
             INSERT INTO l.main.i SELECT range FROM range(5, 9);
             DELETE FROM l.main.i WHERE id = 1;
             INSERT INTO l.main.f VALUES (100), (101);
             SELECT (SELECT count(*) FROM l.main.f) AS f, (SELECT count(*) FROM l.main.i) AS i;",
            data = data.display(),
        );
        let rows = cli.query_json(&sql).await.expect("build inlined catalog");
        assert_eq!(dlm_validate::duckdb::cell(&rows[0], "f").as_deref(), Some("9"));
        assert_eq!(dlm_validate::duckdb::cell(&rows[0], "i").as_deref(), Some("8"));
        let exp = |table: &str, n| TableExpectation {
            schema: "main".into(),
            table: table.into(),
            expected_live_rows: Some(n),
            reserved_column_ids: vec![],
        };
        let opts = Tier2Options {
            metadata_schema: schema.clone(),
            ..Tier2Options::default()
        };
        let url = catalog.clone();
        let r = check_catalog(&url, &[exp("f", 9), exp("i", 8)], &opts).await;
        for t in ["main.f", "main.i"] {
            let live = r[t].checks.iter().find(|c| c.name == "live_row_count").unwrap();
            assert!(live.passed, "{catalog} {t}: {live:#?}");
        }
        let live_f = r["main.f"].checks.iter().find(|c| c.name == "live_row_count").unwrap();
        assert!(live_f.detail.contains("3 inlined deletions"), "{}", live_f.detail);
        assert!(live_f.detail.contains("+ 2 inlined rows"), "{}", live_f.detail);
        let r = check_catalog(&url, &[exp("i", 9)], &opts).await;
        assert!(!r["main.i"].passed());
    }
}
