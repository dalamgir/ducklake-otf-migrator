//! End to end: Hive reader → dlm-planner → dlm-ducklake (SQLite catalog) →
//! dlm-validate tier 3 against `read_parquet(..., hive_partitioning = true)`.
//! Skips unless `DLM_DUCKDB_BIN` points at a DuckDB CLI with DuckLake.

use crate::common::*;
use dlm_deletes::DuckLakeDeleteWriter;
use dlm_ducklake::{
    ApplyOptions, CatalogConfig, CatalogConnection, apply, bootstrap_with_ddl, catalog_usage, prepare_catalog,
    target_features,
};
use dlm_model::plan::Route;
use dlm_model::spec::SpecVersion;
use dlm_planner::{PlannerInput, PlannerOptions, plan};
use dlm_source_hive::HiveLoad;
use dlm_storage::Storage;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier3::{LakeTarget, ParityConfig, Partitioning, SourceReader, check_parity};
use dlm_validate::{TierReport, TierStatus};
use std::path::Path;
use std::sync::Arc;

fn cli() -> Option<DuckDbCli> {
    let c = DuckDbCli::from_env();
    if c.is_none() {
        eprintln!("note: DLM_DUCKDB_BIN is unset; skipping the Hive end-to-end parity test");
    }
    c
}

/// Plan, apply into a fresh SQLite catalog under `work`, and run tier 3.
async fn migrate_and_check(
    cli: DuckDbCli,
    work: &Path,
    name: &str,
    h: HiveLoad,
    partitioning: Partitioning,
    sources: Vec<SourceReader>,
) -> TierReport {
    let data = work.join("lake");
    std::fs::create_dir_all(&data).unwrap();
    let cat_path = work.join(format!("{name}.sqlite"));
    let catalog = format!("sqlite:{}", cat_path.display());
    let config = CatalogConfig::parse(&catalog, None).unwrap();
    bootstrap_with_ddl(&config, data.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    let mut conn = CatalogConnection::open(config).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    let usage = catalog_usage(&mut conn).await.unwrap();
    let features = target_features(SpecVersion::V1_1);
    let opts = PlannerOptions::new(url(&data).as_dir(), uuid::Uuid::new_v4());
    let excluded: Vec<_> = h.excluded.iter().map(|e| e.url.clone()).collect();
    let input = PlannerInput {
        table: h.table,
        footers: h.footers,
        target_schema: "main".into(),
        target_table: name.into(),
    };
    let mut p = plan(vec![input], &features, &usage, &opts).unwrap();
    // The planner doesn't read the Hive excluded list yet; the CLI does this.
    p.report.excluded_files = excluded;
    assert_eq!(p.tables[0].route, Route::MetadataOnly, "{:#?}", p.report);
    let writer = DuckLakeDeleteWriter::new(Arc::new(Storage::local()));
    apply(&p, &mut conn, &writer, &ApplyOptions::default()).await.unwrap();
    let mut cfg = ParityConfig::new(cli);
    cfg.partitioning = partitioning;
    let lake = LakeTarget {
        catalog,
        data_path: Some(format!("{}/", data.display())),
        metadata_schema: None,
        schema: "main".into(),
        table: name.into(),
        as_of_snapshot: None,
    };
    check_parity(&cfg, &lake, &sources).await
}

#[tokio::test]
async fn catalog_layout_parity() {
    let Some(cli) = cli() else { return };
    let d = tempfile::tempdir().unwrap();
    let l = orders_layout(d.path());
    let locations: Vec<String> = l
        .hive_partitions
        .as_ref()
        .unwrap()
        .iter()
        .map(|p| format!("{}/part-*.parquet", p.location.to_file_path().unwrap().display()))
        .collect();
    let h = load(&l).await;
    assert_eq!(h.excluded.len(), 5);
    let r = migrate_and_check(
        cli,
        d.path(),
        "orders",
        h,
        Partitioning::GroupBy(vec!["dt".into(), "region".into()]),
        vec![SourceReader::Parquet {
            paths: locations,
            hive_partitioning: true,
        }],
    )
    .await;
    assert_eq!(r.status, TierStatus::Passed, "{r:#?}");
    assert_eq!(r.parity[0].partitions.len(), 3, "{r:#?}");
}

#[tokio::test]
async fn catalog_less_layout_parity() {
    let Some(cli) = cli() else { return };
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("events");
    pq(
        &root.join("region=eu/n=1/a.parquet"),
        vec![("id", i32s(&[1, 2])), ("v", strs(&["a", "b"]))],
    );
    pq(
        &root.join("region=us/n=1/b.parquet"),
        vec![("id", i64s(&[3])), ("v", strs(&["c"])), ("extra", f64s(&[0.5]))],
    );
    pq(
        &root.join("region=__HIVE_DEFAULT_PARTITION__/n=2/c.parquet"),
        vec![("id", i64s(&[4])), ("v", strs(&["d"]))],
    );
    touch(&root.join("region=eu/n=1/_SUCCESS"), b"");
    let h = load(&bare_locator("events", &root)).await;
    let r = migrate_and_check(
        cli,
        d.path(),
        "events",
        h,
        Partitioning::GroupBy(vec!["region".into(), "n".into()]),
        vec![SourceReader::Parquet {
            paths: vec![format!("{}/**/*.parquet", root.display())],
            hive_partitioning: true,
        }],
    )
    .await;
    assert_eq!(r.status, TierStatus::Passed, "{r:#?}");
    assert_eq!(r.parity[0].partitions.len(), 3, "{r:#?}");
}

#[tokio::test]
async fn spark_fixture_parity() {
    let Some(cli) = cli() else { return };
    let root = std::env::var("DLM_FIXTURES").unwrap_or_else(|_| "/tmp/dlm-fixtures".into());
    let dir = Path::new(&root).join("hive/partitioned");
    if !dir.join("fixtures.json").exists() {
        eprintln!("no Spark Hive fixture; skipping");
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let h = load(&bare_locator("partitioned", &dir)).await;
    let r = migrate_and_check(
        cli,
        d.path(),
        "spark_partitioned",
        h,
        Partitioning::GroupBy(vec!["region".into()]),
        vec![SourceReader::Auto {
            format: dlm_model::table::SourceFormat::Hive,
            location: dir.display().to_string(),
            metadata: None,
        }],
    )
    .await;
    assert_eq!(r.status, TierStatus::Passed, "{r:#?}");
    assert_eq!(r.parity[0].partitions.len(), 4, "{r:#?}");
}
