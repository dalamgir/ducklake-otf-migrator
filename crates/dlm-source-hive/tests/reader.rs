//! Hive reader on local layouts and on the Spark Hive fixture.

mod common;
mod parity;

use common::*;
use dlm_discovery::props;
use dlm_model::schema::{DataType, FieldId};
use dlm_model::table::{BlockerKind, BlockerScope, ColumnBinding, FileFormat, RewriteReason, Transform};
use dlm_model::value::Value;
use dlm_source_hive::excluded_files;
use std::collections::BTreeMap;

fn by_name(b: &ColumnBinding) -> &dlm_model::table::NameMap {
    match b {
        ColumnBinding::ByName(m) => m,
        other => panic!("expected ByName, got {other:?}"),
    }
}

#[tokio::test]
async fn catalog_partitions_drift_ok_junk_excluded() {
    let d = tempfile::tempdir().unwrap();
    let l = orders_layout(d.path());
    let h = load(&l).await;
    let t = &h.table;
    assert!(t.blockers.is_empty(), "{:#?}", t.blockers);

    // Schema: data columns then partition keys, ids allocated in order.
    let s = t.schema();
    let names: Vec<(&str, i64)> = s.fields.iter().map(|f| (f.name.as_str(), f.id.0)).collect();
    assert_eq!(names, [("id", 1), ("name", 2), ("score", 3), ("dt", 4), ("region", 5)]);
    assert_eq!(s.fields[0].ty, DataType::Int64);
    let spec = &t.specs[&t.default_spec];
    assert_eq!(spec.fields.len(), 2);
    assert_eq!(spec.fields[0].source_field, FieldId(4));
    assert_eq!(spec.fields[1].transform, Transform::Identity);

    // Files: only inside registered locations; the unregistered partition
    // directory and junk are not there.
    let files = &t.commits[0].files_added;
    assert_eq!(files.len(), 3, "{files:#?}");
    assert!(files.iter().all(|f| f.format == FileFormat::Parquet));
    assert!(!files.iter().any(|f| f.key.as_str().contains("2024-01-09")));
    assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 6);
    let outside = files.iter().find(|f| f.key.as_str().contains("archive")).unwrap();
    assert!(outside.key.relative_to(&l.location).is_none(), "kept absolute");
    assert_eq!(outside.partition, vec![date("2024-01-03"), Value::String("us".into())]);
    let null_part = files.iter().find(|f| f.key.as_str().contains("DEFAULT")).unwrap();
    assert_eq!(null_part.partition[1], Value::Null);

    // Bindings: by the file's spelling (`Name`), partition keys from the path.
    let m = by_name(&files[0].binding);
    let e: Vec<(&str, i64, bool)> = m
        .entries
        .iter()
        .map(|e| (e.source_name.as_str(), e.field_id.0, e.is_partition))
        .collect();
    assert_eq!(
        e,
        [
            ("id", 1, false),
            ("Name", 2, false),
            ("score", 3, false),
            ("dt", 4, true),
            ("region", 5, true)
        ]
    );
    assert!(files.iter().all(|f| f.stats.is_some()));
    assert_eq!(h.footers.len(), 3);

    // Excluded objects are recorded for the plan report.
    let ex = excluded_files(t);
    let reasons: BTreeMap<String, String> = ex
        .iter()
        .map(|e| (e.url.as_str().rsplit('/').next().unwrap().to_string(), e.reason.clone()))
        .collect();
    assert_eq!(reasons["_SUCCESS"], "job marker");
    assert_eq!(reasons[".part-0.parquet.crc"], "hidden file");
    assert_eq!(reasons["empty.parquet"], "zero-byte file");
    assert_eq!(reasons["part-9.parquet"], "temporary directory");
    assert_eq!(reasons["000000_0"], "staging directory");
    assert_eq!(ex.len(), 5);
    assert_eq!(ex, h.excluded);
}

#[tokio::test]
async fn known_ids_survive_a_replan() {
    let d = tempfile::tempdir().unwrap();
    let l = orders_layout(d.path());
    let mut known = BTreeMap::new();
    known.insert("name".to_string(), FieldId(10));
    known.insert("dt".to_string(), FieldId(11));
    let h = dlm_source_hive::HiveReader::new(std::sync::Arc::new(dlm_storage::Storage::local()))
        .with_known_field_ids(known)
        .load_with_footers(&l, &Default::default())
        .await
        .unwrap();
    let ids: Vec<(String, i64)> = h
        .table
        .schema()
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.id.0))
        .collect();
    assert_eq!(
        ids,
        [
            ("id".to_string(), 12),
            ("name".to_string(), 10),
            ("score".to_string(), 13),
            ("dt".to_string(), 11),
            ("region".to_string(), 14)
        ]
    );
}

#[tokio::test]
async fn incompatible_drift_is_a_type_drift_blocker() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("t");
    // int32 into bigint: accepted. int into string: not. int64 into int: not.
    pq(
        &root.join("a.parquet"),
        vec![("id", i32s(&[1])), ("v", strs(&["x"])), ("n", i32s(&[1]))],
    );
    pq(
        &root.join("b.parquet"),
        vec![("id", i64s(&[2])), ("v", i32s(&[7])), ("n", i32s(&[1]))],
    );
    pq(
        &root.join("c.parquet"),
        vec![("id", i64s(&[3])), ("v", strs(&["z"])), ("n", i64s(&[1]))],
    );
    let l = catalog_locator(
        "t",
        &root,
        &[("id", "bigint"), ("v", "string"), ("n", "int")],
        &[],
        vec![],
    );
    let h = load(&l).await;
    let t = &h.table;
    let drift: Vec<_> = t.blockers.iter().filter(|b| b.kind == BlockerKind::TypeDrift).collect();
    assert_eq!(drift.len(), 2, "{:#?}", t.blockers);
    let files = &t.commits[0].files_added;
    let f = |n: &str| files.iter().find(|f| f.key.as_str().ends_with(n)).unwrap();
    assert!(matches!(f("a.parquet").binding, ColumnBinding::ByName(_)));
    match &f("b.parquet").binding {
        ColumnBinding::NeedsRewrite(RewriteReason::TypeDrift(d)) => {
            assert!(d.contains("column v") && d.contains("VARCHAR"), "{d}")
        }
        other => panic!("{other:?}"),
    }
    match &f("c.parquet").binding {
        ColumnBinding::NeedsRewrite(RewriteReason::TypeDrift(d)) => assert!(d.contains("column n"), "{d}"),
        other => panic!("{other:?}"),
    }
    assert!(matches!(&drift[0].scope, BlockerScope::File(_)));
}

#[tokio::test]
async fn non_kv_partition_locations_are_blocked() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("t");
    let good = root.join("dt=2024-01-01");
    let bad = root.join("2024/01/02");
    let wrong = root.join("dt=2024-01-05");
    pq(&good.join("f.parquet"), vec![("id", i64s(&[1]))]);
    pq(&bad.join("f.parquet"), vec![("id", i64s(&[2]))]);
    pq(&wrong.join("f.parquet"), vec![("id", i64s(&[3]))]);
    let l = catalog_locator(
        "t",
        &root,
        &[("id", "bigint")],
        &[("dt", "date")],
        vec![
            (vec![date("2024-01-01")], good),
            (vec![date("2024-01-02")], bad),
            // k=v, but the path value disagrees with the catalog value.
            (vec![date("2024-01-04")], wrong),
        ],
    );
    let t = load(&l).await.table;
    let layout: Vec<_> = t
        .blockers
        .iter()
        .filter(|b| b.kind == BlockerKind::NonHivePartitionLayout)
        .collect();
    assert_eq!(layout.len(), 2, "{:#?}", t.blockers);
    assert!(layout.iter().any(|b| b.detail.contains("no dt=<value>")));
    assert!(layout.iter().any(|b| b.detail.contains("dt=2024-01-05")));
    let files = &t.commits[0].files_added;
    assert_eq!(
        files
            .iter()
            .filter(|f| f.binding == ColumnBinding::NeedsRewrite(RewriteReason::NonHivePartitionLayout))
            .count(),
        2
    );
}

#[tokio::test]
async fn catalog_less_layout_infers_partitions_and_widens_schema() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("t");
    pq(
        &root.join("region=eu/n=1/a.parquet"),
        vec![("id", i32s(&[1, 2])), ("v", strs(&["a", "b"]))],
    );
    pq(
        &root.join("region=__HIVE_DEFAULT_PARTITION__/n=2/b.parquet"),
        vec![("id", i64s(&[3])), ("v", strs(&["c"])), ("extra", f64s(&[0.5]))],
    );
    touch(&root.join("region=eu/n=1/_SUCCESS"), b"");
    let h = load(&bare_locator("t", &root)).await;
    let t = &h.table;
    assert_eq!(t.properties[props::PARTITIONS_INFERRED], "true");
    let kinds: Vec<BlockerKind> = t.blockers.iter().map(|b| b.kind.clone()).collect();
    assert_eq!(kinds, vec![BlockerKind::LostFeature], "{:#?}", t.blockers);
    let s = t.schema();
    let f: Vec<(&str, &DataType)> = s.fields.iter().map(|f| (f.name.as_str(), &f.ty)).collect();
    assert_eq!(
        f,
        [
            ("id", &DataType::Int64),
            ("v", &DataType::String),
            ("extra", &DataType::Float64),
            ("region", &DataType::String),
            ("n", &DataType::Int64)
        ]
    );
    let files = &t.commits[0].files_added;
    assert_eq!(files.len(), 2);
    let b = files.iter().find(|f| f.key.as_str().ends_with("b.parquet")).unwrap();
    assert_eq!(b.partition, vec![Value::Null, Value::Int(2)]);
    assert!(files.iter().all(|f| matches!(f.binding, ColumnBinding::ByName(_))));
    assert_eq!(excluded_files(t).len(), 1);
}

#[tokio::test]
async fn acid_orc_and_non_parquet_files() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("acid");
    touch(&root.join("delta_0000001_0000001/bucket_00000"), b"ORC...");
    let mut l = catalog_locator("acid", &root, &[("id", "bigint")], &[], vec![]);
    l.properties.insert("transactional".into(), "true".into());
    let t = load(&l).await.table;
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::HiveAcid));
    assert!(t.commits[0].files_added.is_empty());

    let root = d.path().join("orc");
    touch(&root.join("000000_0"), b"ORC...");
    let mut l = catalog_locator("orc", &root, &[("id", "bigint")], &[], vec![]);
    l.properties.insert(
        props::INPUT_FORMAT.into(),
        "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat".into(),
    );
    let t = load(&l).await.table;
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::NonParquetFiles));

    // A stray text file inside a Parquet table.
    let root = d.path().join("mixed");
    pq(&root.join("a.parquet"), vec![("id", i64s(&[1]))]);
    touch(&root.join("notes.txt"), b"hello, not parquet");
    let t = load(&catalog_locator("mixed", &root, &[("id", "bigint")], &[], vec![]))
        .await
        .table;
    let np: Vec<_> = t
        .blockers
        .iter()
        .filter(|b| b.kind == BlockerKind::NonParquetFiles)
        .collect();
    assert_eq!(np.len(), 1, "{:#?}", t.blockers);
    assert!(matches!(&np[0].scope, BlockerScope::File(u) if u.as_str().ends_with("notes.txt")));
}

#[tokio::test]
async fn missing_partition_directory_is_empty() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("t");
    let p = root.join("dt=2024-01-01");
    pq(&p.join("f.parquet"), vec![("id", i64s(&[1]))]);
    let l = catalog_locator(
        "t",
        &root,
        &[("id", "bigint")],
        &[("dt", "date")],
        vec![
            (vec![date("2024-01-01")], p),
            (vec![date("2024-01-02")], root.join("dt=2024-01-02")),
        ],
    );
    let t = load(&l).await.table;
    assert!(t.blockers.is_empty(), "{:#?}", t.blockers);
    assert_eq!(t.commits[0].files_added.len(), 1);
}

#[tokio::test]
async fn spark_hive_fixture() {
    let root = std::env::var("DLM_FIXTURES").unwrap_or_else(|_| "/tmp/dlm-fixtures".into());
    let dir = std::path::Path::new(&root).join("hive/partitioned");
    if !dir.join("fixtures.json").exists() {
        eprintln!("no Spark Hive fixture at {}; skipping", dir.display());
        return;
    }
    let meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("fixtures.json")).unwrap()).unwrap();
    let t = load(&bare_locator("partitioned", &dir)).await.table;
    let kinds: Vec<BlockerKind> = t.blockers.iter().map(|b| b.kind.clone()).collect();
    assert_eq!(kinds, vec![BlockerKind::LostFeature], "{:#?}", t.blockers);
    let rows: u64 = t.commits[0].files_added.iter().map(|f| f.record_count).sum();
    assert_eq!(rows, meta["row_count"].as_u64().unwrap());
    let s = t.schema();
    let names: Vec<&str> = s.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "amount", "ts", "region", "dt"]);
    assert_eq!(s.fields[4].ty, DataType::String);
    assert_eq!(s.fields[5].ty, DataType::Date);
    assert_eq!(
        s.fields[2].ty,
        DataType::Decimal {
            precision: 12,
            scale: 2
        }
    );
}
