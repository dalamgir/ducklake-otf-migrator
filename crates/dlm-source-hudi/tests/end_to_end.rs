//! Hudi → DuckLake end to end: read with `HudiReader`, plan with
//! dlm-planner, apply to a SQLite catalog with dlm-ducklake, then tier 3
//! parity (dlm-validate) between the DuckLake extension and the reference
//! reader (`scripts/reference_reader.py --format hudi`, hudi-rs's Python
//! package). Needs `DLM_DUCKDB_BIN`; skips without it.

mod common;

use async_trait::async_trait;
use common::*;
use dlm_ducklake::{
    ApplyOptions, CatalogConfig, CatalogConnection, apply, bootstrap_with_ddl, catalog_usage, prepare_catalog,
    target_features,
};
use dlm_model::Result;
use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{DeleteWriter, PlannedDelete, Route, TablePlan, WrittenDeleteFile};
use dlm_model::reader::LoadOptions;
use dlm_model::spec::SpecVersion;
use dlm_model::table::SourceTable;
use dlm_planner::{PlannerInput, PlannerOptions, plan};
use dlm_storage::Storage;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier3::{LakeTarget, ParityConfig, ReferenceReader, SourceReader, check_parity};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

struct NoDeletes;

#[async_trait]
impl DeleteWriter for NoDeletes {
    async fn write(&self, _: &TablePlan, _: &PlannedDelete, _: &str, _: &ObjectUrl) -> Result<WrittenDeleteFile> {
        panic!("Hudi COW tables have no position deletes")
    }
}

fn cli() -> Option<DuckDbCli> {
    let c = DuckDbCli::from_env();
    if c.is_none() {
        eprintln!("DLM_DUCKDB_BIN unset; skipping Hudi end-to-end test");
    }
    c
}

fn reference() -> ReferenceReader {
    let mut r = ReferenceReader::from_env();
    if !r.script.is_absolute() {
        r.script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(&r.script);
    }
    r
}

async fn footers(t: &SourceTable) -> HashMap<ObjectUrl, FooterInfo> {
    let storage = Storage::local();
    let urls: Vec<ObjectUrl> = t
        .commits
        .iter()
        .flat_map(|c| c.files_added.iter().map(|f| f.key.clone()))
        .collect();
    dlm_parquet::read_footers(&storage, &urls, 8)
        .await
        .into_iter()
        .map(|(u, r)| (u, r.unwrap()))
        .collect()
}

struct Migrated {
    _dir: tempfile::TempDir,
    catalog: String,
    data: PathBuf,
    plan: dlm_model::plan::MigrationPlan,
}

/// Plan and apply `t` as `main.<name>` into a fresh SQLite catalog.
async fn migrate(t: SourceTable, name: &str) -> Migrated {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let catalog = format!("sqlite:{}", dir.path().join("cat.sqlite").display());
    let config = CatalogConfig::parse(&catalog, None).unwrap();
    bootstrap_with_ddl(&config, data.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    let mut conn = CatalogConnection::open(config).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    let usage = catalog_usage(&mut conn).await.unwrap();
    let features = target_features(conn.spec());
    let fs = footers(&t).await;
    let mut opts = PlannerOptions::new(
        ObjectUrl::parse(data.to_str().unwrap()).unwrap().as_dir(),
        uuid::Uuid::nil(),
    );
    opts.migration_time = Some(TimestampMicros(1_800_000_000_000_000));
    let input = PlannerInput {
        table: t,
        footers: fs,
        target_schema: "main".into(),
        target_table: name.into(),
    };
    let p = plan(vec![input], &features, &usage, &opts).unwrap();
    if p.tables[0].route == Route::MetadataOnly {
        let report = apply(&p, &mut conn, &NoDeletes, &ApplyOptions::default())
            .await
            .unwrap();
        assert!(!report.committed.is_empty());
    }
    Migrated {
        _dir: dir,
        catalog,
        data,
        plan: p,
    }
}

fn lake(m: &Migrated, name: &str) -> LakeTarget {
    LakeTarget {
        catalog: m.catalog.clone(),
        data_path: Some(format!("{}/", m.data.display())),
        metadata_schema: None,
        schema: "main".into(),
        table: name.into(),
        as_of_snapshot: None,
    }
}

async fn parity_with_reference(cli: &DuckDbCli, m: &Migrated, name: &str, root: &Path, rows: u64) {
    let mut cfg = ParityConfig::new(cli.clone());
    let r = reference();
    assert!(r.available(), "reference reader missing: {r:?}");
    cfg.reference = Some(r);
    let src = SourceReader::Reference {
        format: dlm_model::table::SourceFormat::Hudi,
        location: format!("file://{}", root.display()),
        metadata: None,
    };
    let rep = check_parity(&cfg, &lake(m, name), &[src]).await;
    assert!(rep.passed(), "{name}: {rep:#?}");
    let part = &rep.parity[0].partitions[0];
    assert_eq!(
        part.lake_rows.as_deref(),
        Some(rows.to_string().as_str()),
        "{name}: {rep:#?}"
    );
    assert!(!rep.checks.is_empty());
    assert!(
        rep.parity[0]
            .excluded_source_columns
            .iter()
            .all(|c| c.starts_with("_hoodie_")),
        "{:?}",
        rep.parity[0].excluded_source_columns
    );
}

#[tokio::test]
async fn cow_tables_migrate_and_match_the_reference_reader() {
    let Some(cli) = cli() else { return };
    // Hive-style two-field partitions with nested types (v8), plain
    // segments (v8, the Hudi default layout), and a v9 table.
    for (fixture, rows) in [
        ("cow_v8_complexkeygen_hivestyle", 4u64),
        ("cow_v8_simplekeygen_nonhivestyle", 4),
        ("cow_v9_txns_simple_nometa", 12),
    ] {
        let (_g, root) = unpack(fixture);
        let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
        let m = migrate(t, fixture).await;
        assert_eq!(
            m.plan.tables[0].route,
            Route::MetadataOnly,
            "{fixture}: {:?}",
            m.plan.report
        );
        // Files stay where Hudi wrote them: the table path is the Hudi root.
        assert!(m.plan.tables[0].path.as_str().ends_with(&format!("{fixture}/")));
        let out = cli
            .query_json(&format!(
                "{} SELECT count(*) AS n FROM {};",
                lake(&m, fixture).attach_sql(),
                lake(&m, fixture).relation()
            ))
            .await
            .unwrap();
        assert_eq!(
            dlm_validate::duckdb::cell(&out[0], "n").as_deref(),
            Some(rows.to_string().as_str())
        );
        parity_with_reference(&cli, &m, fixture, &root, rows).await;
    }
}

#[tokio::test]
async fn partition_values_prune_correctly() {
    let Some(cli) = cli() else { return };
    let (_g, root) = unpack("cow_v8_simplekeygen_nonhivestyle");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let m = migrate(t, "t").await;
    let l = lake(&m, "t");
    let out = cli
        .query_json(&format!(
            "{} SELECT (SELECT count(*) FROM {r} WHERE byteField = 10) AS a, \
             (SELECT count(*) FROM {r} WHERE byteField = 20) AS b, \
             (SELECT count(*) FROM {r} WHERE byteField = 30) AS c;",
            l.attach_sql(),
            r = l.relation()
        ))
        .await
        .unwrap();
    let get = |k: &str| dlm_validate::duckdb::cell(&out[0], k).unwrap().parse::<u64>().unwrap();
    assert_eq!(get("a") + get("b") + get("c"), 4);
    assert!(get("a") > 0 && get("b") > 0 && get("c") > 0);
}

#[tokio::test]
async fn mor_with_logs_is_refused_by_the_planner() {
    let (_g, root) = unpack("mor_v6_nonpartitioned");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let m = migrate(t, "mor").await;
    let Route::Refuse(why) = &m.plan.tables[0].route else {
        panic!("{:?}", m.plan.tables[0].route)
    };
    assert!(why.contains("log files"), "{why}");
}

/// The Spark `schema_rename` table (`.hoodie/.schema`, `name` renamed to
/// `full_name` between two inserts): every row keeps its value in DuckLake,
/// which reads the old file by its old physical name. The hudi-rs Python
/// reader reads by name and returns NULLs for the old file, so the check is
/// against Spark's own count (fixtures.json `non_null_full_name`).
#[tokio::test]
async fn renamed_column_stays_metadata_only() {
    let Some(cli) = cli() else { return };
    let Some(fx) = std::env::var("DLM_FIXTURES").ok() else {
        eprintln!("DLM_FIXTURES unset; skipping");
        return;
    };
    let root = PathBuf::from(fx).join("hudi/schema_rename");
    if !root.exists() {
        eprintln!("{} missing; skipping", root.display());
        return;
    }
    let meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(root.join("fixtures.json")).unwrap()).unwrap();
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let m = migrate(t, "renamed").await;
    assert_eq!(m.plan.tables[0].route, Route::MetadataOnly, "{:?}", m.plan.report);
    let l = lake(&m, "renamed");
    let out = cli
        .query_json(&format!(
            "{} SELECT count(*) AS n, count(full_name) AS f, count(note) AS note, sum(id) AS s FROM {};",
            l.attach_sql(),
            l.relation()
        ))
        .await
        .unwrap();
    let cell = |k: &str| dlm_validate::duckdb::cell(&out[0], k).unwrap();
    assert_eq!(cell("n"), meta["row_count"].as_u64().unwrap().to_string());
    assert_eq!(cell("f"), meta["non_null_full_name"].as_u64().unwrap().to_string());
    assert_eq!(cell("s"), meta["id_sum"].as_u64().unwrap().to_string());
    assert_eq!(cell("note"), "20");
}
