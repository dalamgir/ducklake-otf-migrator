//! The Spark/Iceberg-Java fixture `v2_equality_deletes` end to end:
//! read with `dlm-source-iceberg`, resolve equality deletes, check the live
//! row count and id sum against `fixtures.json` and DuckDB's `iceberg_scan`,
//! then plan, apply to a SQLite DuckLake catalog and run tier 3 parity
//! against `iceberg_scan`.
//!
//! Needs `DLM_ICEBERG_FIXTURES`; the DuckDB parts need `DLM_DUCKDB_BIN`.
//! Each part skips with a note when its variable is unset.
//!
//! Single-reader note: pyiceberg can't read this table ("PyIceberg does not
//! yet support equality deletes", recorded in the fixtures'
//! `reference_reader.json`), so the only second reader is DuckDB's
//! `iceberg_scan`, which agreed with Spark on this fixture when it was made.
//! The design's "second opinion" therefore comes from fixtures.json
//! (Spark's counts) plus `iceberg_scan`; validation reports mark such tables
//! single-reader verified.

use dlm_deletes::{DuckLakeDeleteWriter, EqualityOptions, resolve_equality_deletes, resolve_position_files};
use dlm_ducklake::{
    ApplyOptions, CatalogConfig, CatalogConnection, apply, bootstrap_with_ddl, catalog_usage, prepare_catalog,
    target_features,
};
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::plan::Route;
use dlm_model::reader::{LoadOptions, SourceReader as _};
use dlm_model::spec::SpecVersion;
use dlm_model::table::{BlockerKind, DeleteChange, PositionSource, SourceFormat, SourceTable, TableLocator};
use dlm_planner::{PlannerInput, PlannerOptions};
use dlm_source_iceberg::IcebergReader;
use dlm_storage::Storage;
use dlm_validate::duckdb::DuckDbCli;
use dlm_validate::tier3::{
    LakeTarget, ParityConfig, ReferenceReader, SourceReader, check_parity, has_equality_deletes, single_reader_verified,
};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn fixture() -> Option<PathBuf> {
    let Ok(root) = std::env::var("DLM_ICEBERG_FIXTURES") else {
        eprintln!("DLM_ICEBERG_FIXTURES not set; skipping the v2_equality_deletes fixture test");
        return None;
    };
    let dir = Path::new(&root).join("v2_equality_deletes");
    assert!(dir.is_dir(), "{} missing", dir.display());
    Some(dir)
}

/// Live rows and their id sum after applying every `Positions` change.
fn live_count_and_id_sum(t: &SourceTable) -> (u64, i64) {
    let mut deleted: HashMap<&ObjectUrl, roaring::RoaringTreemap> = HashMap::new();
    for c in &t.commits {
        for d in &c.deletes {
            match d {
                DeleteChange::Positions {
                    target,
                    source: PositionSource::Materialized(s),
                    ..
                } => *deleted.entry(target).or_default() |= &s.0,
                other => panic!("unexpected delete after resolution: {other:?}"),
            }
        }
    }
    let (mut rows, mut sum) = (0u64, 0i64);
    for c in &t.commits {
        for f in &c.files_added {
            let path = f.key.to_file_path().unwrap();
            let b = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap()).unwrap();
            let id_leaf = b
                .parquet_schema()
                .columns()
                .iter()
                .position(|c| c.name() == "id")
                .unwrap();
            let mask = ProjectionMask::leaves(b.parquet_schema(), [id_leaf]);
            let del = deleted.get(&f.key);
            let mut pos = 0u64;
            for batch in b.with_projection(mask).build().unwrap() {
                let batch = batch.unwrap();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .unwrap();
                for i in 0..ids.len() {
                    if !del.is_some_and(|d| d.contains(pos)) {
                        rows += 1;
                        sum += ids.value(i) as i64;
                    }
                    pos += 1;
                }
            }
        }
    }
    (rows, sum)
}

fn json_i64(v: &serde_json::Value) -> i64 {
    match v {
        serde_json::Value::Number(n) => n.as_i64().unwrap(),
        serde_json::Value::String(s) => s.parse().unwrap(),
        other => panic!("not a number: {other}"),
    }
}

#[tokio::test]
async fn v2_equality_deletes_fixture_end_to_end() {
    let Some(dir) = fixture() else { return };
    let fx: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("fixtures.json")).unwrap()).unwrap();
    let want_rows = fx["row_count"].as_u64().unwrap();
    let want_sum = fx["id_sum"].as_i64().unwrap();
    let metadata = dir.join(fx["metadata"].as_str().unwrap());

    // Read.
    let storage = Arc::new(Storage::local());
    let reader = IcebergReader::new(storage.clone());
    let loc = TableLocator::new(
        TableIdent::new(["fx"], "v2_equality_deletes"),
        SourceFormat::Iceberg,
        ObjectUrl::parse(dir.to_str().unwrap()).unwrap(),
    );
    let mut t = reader.load(&loc, &LoadOptions::default()).await.unwrap();
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::EqualityDeletes));
    let eq: Vec<_> = t.commits[0]
        .deletes
        .iter()
        .filter_map(|d| match d {
            DeleteChange::Equality { equality_ids, .. } => Some(equality_ids.len()),
            _ => None,
        })
        .collect();
    assert_eq!(eq.len(), 2, "on (id) and on (category, name)");
    let had_equality = has_equality_deletes(&t);

    // Resolve: position files first, then equality deletes.
    resolve_position_files(&storage, &mut t).await.unwrap();
    let report = resolve_equality_deletes(&storage, &mut t, &EqualityOptions::default())
        .await
        .unwrap();
    eprintln!("equality report: {report:?}");
    assert!(report.unresolved.is_empty(), "{report:?}");
    assert_eq!(report.delete_files, 2);
    assert_eq!(report.delete_rows, 53);
    assert!(report.had_equality_deletes() && had_equality);
    assert!(report.no_positions.is_empty(), "{report:?}");
    assert!(!t.blockers.iter().any(|b| b.kind == BlockerKind::EqualityDeletes));

    // Live rows against Spark's numbers. The two rows re-added after the
    // deletes (sequence 4) must stay live.
    let (rows, sum) = live_count_and_id_sum(&t);
    assert_eq!(
        (rows, sum),
        (want_rows, want_sum),
        "live rows / id sum vs fixtures.json"
    );
    let total: u64 = t.commits[0].files_added.iter().map(|f| f.record_count).sum();
    assert_eq!(total - report.positions, want_rows);

    let cli = DuckDbCli::from_env();
    if let Some(cli) = &cli {
        let sql = format!(
            "LOAD iceberg; SELECT count(*) AS n, sum(id) AS s FROM iceberg_scan('{}');",
            metadata.display()
        );
        let r = cli.query_json(&sql).await.unwrap();
        assert_eq!(
            (json_i64(&r[0]["n"]) as u64, json_i64(&r[0]["s"])),
            (want_rows, want_sum),
            "iceberg_scan"
        );
    } else {
        eprintln!("DLM_DUCKDB_BIN unset; skipping the iceberg_scan cross-check");
    }

    // Plan (the blocker is gone, so the table is metadata-only) and apply
    // to a SQLite catalog.
    let tmp = tempfile::tempdir().unwrap();
    let data_path = tmp.path().join("data");
    std::fs::create_dir_all(&data_path).unwrap();
    let data_path_str = format!("{}/", data_path.display());
    let catalog = format!("sqlite:{}", tmp.path().join("catalog.sqlite").display());
    let cfg = CatalogConfig::parse(&catalog, None).unwrap();
    bootstrap_with_ddl(&cfg, &data_path_str, SpecVersion::V1_1)
        .await
        .unwrap();
    let mut conn = CatalogConnection::open(cfg).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    let usage = catalog_usage(&mut conn).await.unwrap();
    let features = target_features(conn.spec());

    let urls: Vec<ObjectUrl> = t.commits[0].files_added.iter().map(|f| f.key.clone()).collect();
    let footers: HashMap<_, _> = dlm_parquet::read_footers(&storage, &urls, 8)
        .await
        .into_iter()
        .map(|(u, r)| (u, r.unwrap()))
        .collect();
    let input = PlannerInput {
        table: t,
        footers,
        target_schema: "main".into(),
        target_table: "eq".into(),
    };
    let opts = PlannerOptions::new(ObjectUrl::parse(&data_path_str).unwrap(), uuid::Uuid::new_v4());
    let plan = dlm_planner::plan(vec![input], &features, &usage, &opts).unwrap();
    assert_eq!(plan.tables[0].route, Route::MetadataOnly, "{:#?}", plan.report);
    let writer = DuckLakeDeleteWriter::new(storage.clone());
    let applied = apply(&plan, &mut conn, &writer, &ApplyOptions::default())
        .await
        .unwrap();
    let delete_files: u64 = applied.committed.iter().map(|c| c.delete_files_written).sum();
    assert!(delete_files > 0, "{applied:?}");
    drop(conn);

    // Tier 3 against iceberg_scan.
    let Some(cli) = cli else {
        eprintln!("DLM_DUCKDB_BIN unset; skipping tier 3");
        return;
    };
    let lake = LakeTarget {
        catalog: catalog.clone(),
        data_path: Some(data_path_str.clone()),
        metadata_schema: None,
        schema: "main".into(),
        table: "eq".into(),
        as_of_snapshot: None,
    };
    let rows = cli
        .query_json(&format!(
            "{} SELECT count(*) AS n, sum(id) AS s FROM {};",
            lake.attach_sql(),
            lake.relation()
        ))
        .await
        .unwrap();
    assert_eq!(
        (json_i64(&rows[0]["n"]) as u64, json_i64(&rows[0]["s"])),
        (want_rows, want_sum),
        "DuckLake table"
    );
    let mut cfg = ParityConfig::new(cli.clone());
    let src = SourceReader::IcebergScan {
        location: dir.display().to_string(),
        metadata: Some(metadata.display().to_string()),
    };
    let tier3 = check_parity(&cfg, &lake, std::slice::from_ref(&src)).await;
    assert!(tier3.passed(), "{tier3:#?}");
    assert!(
        single_reader_verified(had_equality, &tier3),
        "one reader: the report must say single-reader verified"
    );

    // pyiceberg as the second reader: expected to refuse this table.
    let reference = ReferenceReader::from_env();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/reference_reader.py");
    let reference = ReferenceReader {
        script: if reference.script.exists() {
            reference.script
        } else {
            script
        },
        ..reference
    };
    if reference.available() {
        cfg.reference = Some(reference);
        let r = check_parity(
            &cfg,
            &lake,
            &[SourceReader::Reference {
                format: SourceFormat::Iceberg,
                location: dir.display().to_string(),
                metadata: Some(metadata.display().to_string()),
            }],
        )
        .await;
        let checks: BTreeMap<_, _> = r.checks.iter().map(|c| (c.name.clone(), c.detail.clone())).collect();
        if r.passed() {
            eprintln!("note: the reference reader now reads equality deletes and agrees: {checks:?}");
        } else {
            eprintln!("note: reference reader (pyiceberg) can't verify this table (single-reader): {checks:?}");
        }
    } else {
        eprintln!("reference reader unavailable; single-reader verification only");
    }
}
