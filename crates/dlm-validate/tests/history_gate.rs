//! Milestone 3 gate: history migrations of the Spark fixtures through the
//! whole pipeline (reader -> dlm-deletes -> footers -> planner -> apply ->
//! validation tiers 2, 3 and 4), on SQLite and Postgres catalogs created by
//! the real DuckLake extension at spec 1.1 and 1.0.
//!
//! Needs `DLM_DUCKDB_BIN` and `DLM_FIXTURES` (Spark tables with
//! `fixtures.json`); Postgres variants need `DLM_TEST_PG`; Delta parity needs
//! the reference reader (`DLM_REFERENCE_PYTHON`). Each test skips with a note
//! when what it needs is unset. Every run prints one `GATE |` line for the
//! results table.

use dlm_ducklake::{ApplyOptions, CatalogConfig, CatalogConnection, apply, bootstrap_with_duckdb, catalog_usage};
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::plan::{MigrationPlan, Route};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader as _};
use dlm_model::spec::SpecVersion;
use dlm_model::table::{SourceFormat, SourceTable, TableLocator};
use dlm_planner::{PlannerInput, PlannerOptions, footer_files, policy_label};
use dlm_storage::Storage;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier3::{ReferenceReader, SourceReader};
use dlm_validate::tier4::points_for;
use dlm_validate::{
    LakeTarget, ParityConfig, TableExpectation, Tier2Options, check_catalog, check_parity, check_time_travel,
    migrated_snapshots, sample_snapshots,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
enum Backend {
    Sqlite,
    Postgres,
}

struct Env {
    duckdb: PathBuf,
    fixtures: PathBuf,
}

fn env() -> Option<Env> {
    let duckdb = dlm_ducklake::duckdb_bin_from_env();
    let fixtures = std::env::var_os("DLM_FIXTURES").map(PathBuf::from);
    match (duckdb, fixtures) {
        (Some(duckdb), Some(fixtures)) if fixtures.join("fixtures.json").exists() => Some(Env { duckdb, fixtures }),
        _ => {
            eprintln!("note: DLM_DUCKDB_BIN or DLM_FIXTURES unset; skipping the history gate");
            None
        }
    }
}

fn reference_reader() -> ReferenceReader {
    let mut rr = ReferenceReader::from_env();
    // Tests run from the crate directory.
    rr.script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/reference_reader.py");
    rr
}

async fn load(env: &Env, format: SourceFormat, rel: &str, policy: &HistoryPolicy) -> (Arc<Storage>, SourceTable) {
    let storage = Arc::new(Storage::local());
    let root = env.fixtures.join(rel);
    let location = ObjectUrl::parse(root.to_str().unwrap()).unwrap();
    let name = rel.rsplit('/').next().unwrap();
    let locator = TableLocator::new(TableIdent::new(["db"], name), format, location);
    let opts = LoadOptions {
        history: policy.clone(),
        ..Default::default()
    };
    let mut table = match format {
        SourceFormat::Iceberg => dlm_source_iceberg::IcebergReader::new(storage.clone())
            .load(&locator, &opts)
            .await
            .unwrap(),
        SourceFormat::Delta => dlm_source_delta::DeltaReader::new(storage.clone())
            .load(&locator, &opts)
            .await
            .unwrap(),
        other => panic!("{other} not in the history gate"),
    };
    dlm_deletes::resolve_position_files(&storage, &mut table).await.unwrap();
    (storage, table)
}

struct Catalog {
    _dir: tempfile::TempDir,
    config: CatalogConfig,
    /// For the validator: `sqlite:<path>` or `postgres:<dsn>`.
    url: String,
    metadata_schema: Option<String>,
    data_path: PathBuf,
}

async fn catalog(env: &Env, backend: Backend, spec: SpecVersion) -> Option<Catalog> {
    let dir = tempfile::tempdir().unwrap();
    let data_path = dir.path().join("lake");
    std::fs::create_dir_all(&data_path).unwrap();
    let (url, schema) = match backend {
        Backend::Sqlite => (format!("sqlite:{}", dir.path().join("catalog.sqlite").display()), None),
        Backend::Postgres => {
            let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
                eprintln!("note: DLM_TEST_PG unset; skipping the Postgres variant");
                return None;
            };
            (
                format!("postgres:{dsn}"),
                Some(format!("h_{}", uuid::Uuid::new_v4().simple())),
            )
        }
    };
    let config = CatalogConfig::parse(&url, schema.as_deref()).unwrap();
    bootstrap_with_duckdb(&env.duckdb, &config, data_path.to_str().unwrap(), spec)
        .await
        .unwrap();
    Some(Catalog {
        _dir: dir,
        config,
        url,
        metadata_schema: schema,
        data_path,
    })
}

struct Outcome {
    plan: MigrationPlan,
    snapshots: usize,
    sampled: usize,
    tier1: bool,
    tier2: bool,
    tier3: Tier,
    tier4: Tier,
}

/// A parity tier's outcome; `Unsupported` when the independent reader
/// refuses the table (reference reader without a table feature).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    Pass,
    Fail,
    Unsupported,
    NotApplicable,
}

impl Tier {
    fn of(r: &dlm_validate::TierReport) -> Tier {
        let unsupported = |s: &str| s.contains("UNSUPPORTED");
        if r.passed() {
            Tier::Pass
        } else if matches!(&r.status, dlm_validate::TierStatus::Error(e) if unsupported(e))
            || (r.parity.iter().all(|p| p.passed())
                && r.checks.iter().filter(|c| !c.passed).all(|c| {
                    unsupported(&c.detail) || c.violations.iter().all(|v| unsupported(v)) && !c.violations.is_empty()
                }))
        {
            Tier::Unsupported
        } else {
            Tier::Fail
        }
    }
    fn label(self) -> &'static str {
        match self {
            Tier::Pass => "pass",
            Tier::Fail => "FAIL",
            Tier::Unsupported => "n/a (reader unsupported)",
            Tier::NotApplicable => "n/a",
        }
    }
    fn ok(self) -> bool {
        self != Tier::Fail
    }
}

async fn run(
    env: &Env,
    format: SourceFormat,
    rel: &str,
    policy: HistoryPolicy,
    backend: Backend,
    spec: SpecVersion,
) -> Option<Outcome> {
    let cat = catalog(env, backend, spec).await?;
    let (storage, table) = load(env, format, rel, &policy).await;
    let metadata = table
        .locator
        .metadata_location
        .as_ref()
        .map(|u| u.to_file_path().unwrap().display().to_string());
    let location = env.fixtures.join(rel).display().to_string();

    // Footers of every file any kept commit adds.
    let urls = footer_files(&table);
    let footers: HashMap<ObjectUrl, _> = dlm_parquet::read_footers(&storage, &urls, 16)
        .await
        .into_iter()
        .map(|(u, r)| (u, r.unwrap()))
        .collect();

    let mut conn = CatalogConnection::open(cat.config.clone()).await.unwrap();
    dlm_ducklake::prepare_catalog(&mut conn).await.unwrap();
    let usage = catalog_usage(&mut conn).await.unwrap();
    let features = dlm_ducklake::target_features(spec);
    let mut opts = PlannerOptions::new(
        ObjectUrl::parse(cat.data_path.to_str().unwrap()).unwrap().as_dir(),
        uuid::Uuid::new_v4(),
    );
    opts.history = policy.clone();
    opts.migration_time = Some(TimestampMicros::now());
    let name = rel.rsplit('/').next().unwrap().to_string();
    let plan = dlm_planner::plan(
        vec![PlannerInput {
            table,
            footers,
            target_schema: "main".into(),
            target_table: name.clone(),
        }],
        &features,
        &usage,
        &opts,
    )
    .unwrap();
    assert_eq!(
        plan.tables[0].route,
        Route::MetadataOnly,
        "{rel}: {:?}",
        plan.tables[0].route
    );
    let t1 = dlm_validate::check_plan(&storage, &plan, &dlm_validate::Tier1Options::default()).await;
    let tier1 = t1.values().all(|r| r.passed());
    if !tier1 {
        eprintln!("{rel}: tier 1: {t1:#?}");
    }
    let writer = dlm_deletes::DuckLakeDeleteWriter::new(storage.clone());
    let report = apply(&plan, &mut conn, &writer, &ApplyOptions::default())
        .await
        .unwrap();
    assert_eq!(report.committed.len(), plan.snapshots.len());

    // Tier 2.
    let t2 = check_catalog(
        &cat.url,
        &[TableExpectation {
            schema: "main".into(),
            table: name.clone(),
            expected_live_rows: None,
            reserved_column_ids: plan.tables[0].reserved_columns.iter().map(|c| c.column_id).collect(),
        }],
        &Tier2Options {
            metadata_schema: cat.metadata_schema.clone(),
            // With history, files written before a column was added
            // legitimately lack it.
            strict_name_maps: policy == HistoryPolicy::Latest,
        },
    )
    .await;
    let t2r = &t2[&format!("main.{name}")];
    let tier2 = t2r.passed();
    if !tier2 {
        eprintln!("{rel}: tier 2: {t2r:#?}");
    }

    // Tier 3 (latest) and tier 4 (sampled history).
    let mut cfg = ParityConfig::new(DuckDbCli::new(&env.duckdb));
    cfg.reference = Some(reference_reader());
    let lake = LakeTarget {
        catalog: cat.url.clone(),
        data_path: Some(format!("{}/", cat.data_path.display())),
        metadata_schema: cat.metadata_schema.clone(),
        schema: "main".into(),
        table: name.clone(),
        as_of_snapshot: None,
    };
    let latest = SourceReader::Auto {
        format,
        location: location.clone(),
        metadata: metadata.clone(),
    };
    let t3 = check_parity(&cfg, &lake, &[latest]).await;
    let tier3 = Tier::of(&t3);
    if tier3 != Tier::Pass {
        eprintln!("{rel}: tier 3: {t3:#?}");
    }
    let (tier4, snapshots, sampled) = if policy == HistoryPolicy::Latest {
        (Tier::NotApplicable, plan.snapshots.len(), 0)
    } else {
        let all = migrated_snapshots(&cat.url, cat.metadata_schema.as_deref(), "main", &name)
            .await
            .unwrap();
        // Every migrated snapshot reads back through the extension.
        let counts: Vec<String> = all
            .iter()
            .map(|s| {
                format!(
                    "SELECT {v} AS v, count(*) AS n FROM {} AT (VERSION => {v})",
                    lake_rel(&lake),
                    v = s.ducklake_snapshot_id
                )
            })
            .collect();
        let sql = format!("{}\n{};", lake.attach_sql(), counts.join(" UNION ALL "));
        let rows = cfg
            .duckdb
            .query_json(&sql)
            .await
            .unwrap_or_else(|e| panic!("{rel}: time travel: {e}"));
        assert_eq!(rows.len(), all.len());
        let sample = sample_snapshots(&all, 4);
        let points = points_for(format, &location, metadata.as_deref(), &sample);
        let t4 = check_time_travel(&cfg, &lake, &points).await;
        let tier4 = Tier::of(&t4);
        // Negative control: the first and last snapshots compared with each
        // other's source state must fail.
        if tier4 == Tier::Pass && matches!(backend, Backend::Sqlite) && sample.len() >= 2 {
            let mut wrong = vec![sample[0].clone(), sample[sample.len() - 1].clone()];
            let first = wrong[0].source_id.clone();
            wrong[0].source_id = wrong[1].source_id.clone();
            wrong[1].source_id = first;
            let bad = check_time_travel(&cfg, &lake, &points_for(format, &location, metadata.as_deref(), &wrong)).await;
            assert!(!bad.passed(), "{rel}: tier 4 passed with a wrong snapshot mapping");
        }
        if tier4 != Tier::Pass {
            eprintln!("{rel}: tier 4: {t4:#?}");
        }
        (tier4, all.len(), points.len())
    };
    println!(
        "GATE | {format} {rel} | {} | {backend:?} | {spec} | {} snapshots ({} source states) | sampled {sampled} | tier1 {} | tier2 {} | tier3 {} | tier4 {} |",
        policy_label(&policy),
        plan.snapshots.len(),
        snapshots,
        ok(tier1),
        ok(tier2),
        tier3.label(),
        tier4.label(),
    );
    Some(Outcome {
        snapshots: plan.snapshots.len(),
        plan,
        sampled,
        tier1,
        tier2,
        tier3,
        tier4,
    })
}

fn lake_rel(lake: &LakeTarget) -> String {
    format!("{}.\"{}\".\"{}\"", LakeTarget::ALIAS, lake.schema, lake.table)
}

fn ok(b: bool) -> &'static str {
    if b { "pass" } else { "FAIL" }
}

fn assert_passed(o: &Option<Outcome>, what: &str) {
    if let Some(o) = o {
        assert!(
            o.tier1 && o.tier2 && o.tier3.ok() && o.tier4.ok(),
            "{what}: tier1 {} tier2 {} tier3 {:?} tier4 {:?}",
            o.tier1,
            o.tier2,
            o.tier3,
            o.tier4
        );
    }
}

const MATRIX: [(Backend, SpecVersion); 4] = [
    (Backend::Sqlite, SpecVersion::V1_1),
    (Backend::Postgres, SpecVersion::V1_1),
    (Backend::Sqlite, SpecVersion::V1_0),
    (Backend::Postgres, SpecVersion::V1_0),
];

async fn full_history(format: SourceFormat, rel: &str, min_snapshots: usize) {
    let Some(env) = env() else { return };
    for (backend, spec) in MATRIX {
        let o = run(&env, format, rel, HistoryPolicy::Full, backend, spec).await;
        if let Some(o) = &o {
            assert!(o.snapshots >= min_snapshots, "{rel}: {} snapshots", o.snapshots);
            assert!(o.sampled >= 2.min(o.snapshots));
            // The gate's own tables must be fully verified, not skipped.
            assert_eq!((o.tier3, o.tier4), (Tier::Pass, Tier::Pass), "{rel}");
        }
        assert_passed(&o, &format!("{rel} full on {backend:?} {spec}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_many_snapshots_full_history() {
    full_history(SourceFormat::Iceberg, "iceberg/v2_many_snapshots", 20).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iceberg_pos_deletes_full_history() {
    full_history(SourceFormat::Iceberg, "iceberg/v2_pos_deletes", 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delta_dv_updates_full_history() {
    full_history(SourceFormat::Delta, "delta/dv", 4).await;
}

/// Column changes between commits (add, rename, drop, widen) replayed as
/// DuckLake column rows, checked at sampled versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_evolution_full_history() {
    let Some(env) = env() else { return };
    for (format, rel) in [
        (SourceFormat::Iceberg, "iceberg/v2_schema_evolution"),
        (SourceFormat::Delta, "delta/colmap_name"),
        (SourceFormat::Delta, "delta/schema_evolution"),
    ] {
        let o = run(
            &env,
            format,
            rel,
            HistoryPolicy::Full,
            Backend::Sqlite,
            SpecVersion::V1_1,
        )
        .await;
        assert_passed(&o, rel);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn squash_and_last_policies() {
    let Some(env) = env() else { return };
    for (format, rel) in [
        (SourceFormat::Iceberg, "iceberg/v2_many_snapshots"),
        (SourceFormat::Delta, "delta/dv"),
    ] {
        for policy in [HistoryPolicy::Squash(3_600_000_000), HistoryPolicy::Last(5)] {
            for (backend, spec) in [
                (Backend::Sqlite, SpecVersion::V1_1),
                (Backend::Postgres, SpecVersion::V1_0),
            ] {
                let o = run(&env, format, rel, policy.clone(), backend, spec).await;
                if let (Some(o), HistoryPolicy::Last(n)) = (&o, &policy) {
                    assert_eq!(o.snapshots, *n as usize, "{rel} last:{n}");
                }
                if let (Some(o), HistoryPolicy::Squash(_)) = (&o, &policy) {
                    assert!(
                        o.plan.snapshots.len() <= 2,
                        "{rel} squash:1h: {}",
                        o.plan.snapshots.len()
                    );
                }
                assert_passed(&o, &format!("{rel} {}", policy_label(&policy)));
            }
        }
    }
}

/// Spec 1.0: latest-state plans through the 1.0 adapter, read back by the
/// extension.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spec_1_0_latest_state() {
    let Some(env) = env() else { return };
    for (format, rel) in [
        (SourceFormat::Iceberg, "iceberg/v2_partitioned"),
        (SourceFormat::Iceberg, "iceberg/v2_pos_deletes"),
        (SourceFormat::Delta, "delta/dv"),
        (SourceFormat::Delta, "delta/partitioned"),
    ] {
        for backend in [Backend::Sqlite, Backend::Postgres] {
            let o = run(&env, format, rel, HistoryPolicy::Latest, backend, SpecVersion::V1_0).await;
            assert_passed(&o, &format!("{rel} latest on 1.0"));
        }
    }
}
