//! End-to-end tests for dlm-deletes over `file://` storage.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use dlm_deletes::{
    DropReason, DuckLakeDeleteWriter, delete_file_name, dv, materialize, resolve_position_files, split_position_file,
};
use dlm_model::DlmError;
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::plan::{DeleteWriter, PlannedDelete, Route, TableKey, TablePlan};
use dlm_model::schema::SchemaId;
use dlm_model::table::{
    ColumnBinding, Commit, DataFile, DeleteChange, DeltaDvDescriptor, FileFormat, OpKind, PositionSet, PositionSource,
    SourceFormat, SourceTable, SpecId, TableLocator, TsSource,
};
use dlm_storage::Storage;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn url(p: &Path) -> ObjectUrl {
    ObjectUrl::parse(p.to_str().unwrap()).unwrap()
}

fn set(v: impl IntoIterator<Item = u64>) -> PositionSet {
    PositionSet(v.into_iter().collect())
}

fn positions(s: &PositionSet) -> Vec<u64> {
    s.0.iter().collect()
}

fn with_id(f: Field, id: i32) -> Field {
    f.with_metadata(HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]))
}

/// An Iceberg v2 position-delete file, rows in the given order. With
/// `with_row`, adds the optional `row` struct column (field id 2147483544).
fn iceberg_position_file(rows: &[(&str, i64)], with_row: bool) -> Vec<u8> {
    let mut fields = vec![
        with_id(Field::new("file_path", DataType::Utf8, false), 2147483546),
        with_id(Field::new("pos", DataType::Int64, false), 2147483545),
    ];
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
    ];
    if with_row {
        let inner = Fields::from(vec![with_id(Field::new("id", DataType::Int64, true), 1)]);
        let row = StructArray::new(
            inner.clone(),
            vec![Arc::new(Int64Array::from(vec![7i64; rows.len()])) as ArrayRef],
            None,
        );
        fields.push(with_id(Field::new("row", DataType::Struct(inner), true), 2147483544));
        cols.push(Arc::new(row));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    buf
}

async fn put(storage: &Storage, u: &ObjectUrl, b: Vec<u8>) {
    storage.put(u, Bytes::from(b)).await.unwrap();
}

fn data_file(key: &str, records: u64) -> DataFile {
    DataFile {
        key: ObjectUrl::parse(key).unwrap(),
        format: FileFormat::Parquet,
        size: 100,
        record_count: records,
        spec: SpecId(0),
        partition: vec![],
        binding: ColumnBinding::FieldIds,
        writer_schema: None,
        stats: None,
        etag: None,
        sequence_number: None,
    }
}

fn commit(
    id: &str,
    parent: Option<&str>,
    added: Vec<DataFile>,
    removed: Vec<&str>,
    deletes: Vec<DeleteChange>,
) -> Commit {
    Commit {
        source_id: id.into(),
        parent: parent.map(Into::into),
        sequence_number: 1,
        committed_at: TimestampMicros(0),
        timestamp_source: TsSource::Metadata,
        schema: SchemaId(0),
        operation: OpKind::Append,
        files_added: added,
        files_removed: removed.into_iter().map(|r| ObjectUrl::parse(r).unwrap()).collect(),
        deletes,
        summary: BTreeMap::new(),
    }
}

fn source_table(commits: Vec<Commit>) -> SourceTable {
    let root = ObjectUrl::parse("s3://b/t").unwrap();
    SourceTable {
        locator: TableLocator::new(TableIdent::new(["db"], "t"), SourceFormat::Iceberg, root),
        format_version: "2".into(),
        source_uuid: None,
        current_schema: SchemaId(0),
        schemas: BTreeMap::new(),
        specs: BTreeMap::new(),
        default_spec: SpecId(0),
        commits,
        refs: vec![],
        properties: BTreeMap::new(),
        fallback_name_map: None,
        blockers: vec![],
        dropped_history: vec![],
    }
}

fn table_plan() -> TablePlan {
    let root = ObjectUrl::parse("s3://b/t").unwrap();
    TablePlan {
        key: TableKey(0),
        source: TableLocator::new(TableIdent::new(["db"], "t"), SourceFormat::Iceberg, root.clone()),
        source_format: SourceFormat::Iceberg,
        source_uuid: None,
        target_schema: "db".into(),
        target_table: "t".into(),
        table_uuid: uuid::Uuid::nil(),
        path: root.as_dir(),
        columns: vec![],
        reserved_columns: vec![],
        partition_specs: vec![],
        name_maps: vec![],
        route: Route::MetadataOnly,
        options: BTreeMap::new(),
        refs: vec![],
        source_watermark: None,
    }
}

// ---------------------------------------------------------------- Iceberg position files

#[tokio::test]
async fn position_file_split_normalises_schemes_and_sorts() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let f = url(&dir.path().join("del.parquet"));
    // Unsorted, mixed s3a/s3 spellings and a key containing a literal `%3D` (kept raw), plus `row`.
    let rows = [
        ("s3a://b/t/data/a.parquet", 9),
        ("s3://b/t/data/b.parquet", 4),
        ("s3://b/t/data/a.parquet", 2),
        ("s3a://b/t/data/k%3D1/c.parquet", 0),
        ("s3://b/t/data/b.parquet", 1),
        ("s3a://b/t/data/a.parquet", 2),
    ];
    put(&storage, &f, iceberg_position_file(&rows, true)).await;

    let split = split_position_file(&storage, &f).await.unwrap();
    let keys: Vec<&str> = split.keys().map(|k| k.as_str()).collect();
    assert_eq!(
        keys,
        [
            "s3://b/t/data/a.parquet",
            "s3://b/t/data/b.parquet",
            "s3://b/t/data/k%3D1/c.parquet"
        ]
    );
    assert_eq!(
        positions(&split[&ObjectUrl::parse("s3://b/t/data/a.parquet").unwrap()]),
        [2, 9]
    );
    assert_eq!(
        positions(&split[&ObjectUrl::parse("s3://b/t/data/b.parquet").unwrap()]),
        [1, 4]
    );

    // materialize keeps only the target's rows; an s3a target matches s3 rows.
    let src = PositionSource::IcebergPositionFile {
        path: f.clone(),
        file_size: 0,
        record_count: rows.len() as u64,
    };
    let got = materialize(&storage, &src, &ObjectUrl::parse("s3a://b/t/data/b.parquet").unwrap())
        .await
        .unwrap();
    assert_eq!(positions(&got), [1, 4]);
    let none = materialize(&storage, &src, &ObjectUrl::parse("s3://b/t/data/zzz.parquet").unwrap())
        .await
        .unwrap();
    assert!(none.0.is_empty());
}

#[tokio::test]
async fn position_file_rejects_negative_positions() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let f = url(&dir.path().join("neg.parquet"));
    put(&storage, &f, iceberg_position_file(&[("s3://b/x.parquet", -1)], false)).await;
    assert!(matches!(
        split_position_file(&storage, &f).await,
        Err(DlmError::InvalidSource(_))
    ));
}

#[tokio::test]
async fn resolve_rewrites_position_files_per_live_target() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let multi = url(&dir.path().join("multi.parquet"));
    let single = url(&dir.path().join("single.parquet"));
    let stale = url(&dir.path().join("stale.parquet"));
    put(
        &storage,
        &multi,
        iceberg_position_file(
            &[
                ("s3a://b/t/a.parquet", 3),
                ("s3://b/t/a.parquet", 1),
                ("s3://b/t/b.parquet", 0),
                ("s3://b/t/gone.parquet", 5),
                ("s3://b/t/gone.parquet", 6),
            ],
            false,
        ),
    )
    .await;
    // Not read by resolve (single target named by the manifest).
    put(
        &storage,
        &single,
        iceberg_position_file(&[("s3://b/t/b.parquet", 2)], false),
    )
    .await;
    let pf = |file: &ObjectUrl, n: u64, r: Option<&str>| DeleteChange::PositionFile {
        file: file.clone(),
        file_size: 0,
        record_count: n,
        sequence_number: 2,
        referenced_data_file: r.map(|r| ObjectUrl::parse(r).unwrap()),
    };
    let mut t = source_table(vec![
        commit(
            "1",
            None,
            vec![
                data_file("s3://b/t/a.parquet", 10),
                data_file("s3://b/t/b.parquet", 10),
                data_file("s3://b/t/gone.parquet", 10),
            ],
            vec![],
            vec![],
        ),
        // gone.parquet is removed in the same commit that adds the deletes.
        commit(
            "2",
            Some("1"),
            vec![],
            vec!["s3://b/t/gone.parquet"],
            vec![pf(&multi, 5, None), pf(&single, 1, Some("s3://b/t/b.parquet"))],
        ),
        // A single-target file against a file that is not live: dropped unread.
        commit(
            "3",
            Some("2"),
            vec![],
            vec![],
            vec![pf(&stale, 4, Some("s3://b/t/gone.parquet"))],
        ),
    ]);
    let report = resolve_position_files(&storage, &mut t).await.unwrap();
    assert_eq!(report.files_read, 1);
    assert_eq!(report.files_single_target, 1);
    assert_eq!(report.dropped_positions, 2 + 4);
    assert_eq!(report.dropped.len(), 2);
    assert_eq!(report.dropped[0].target.as_str(), "s3://b/t/gone.parquet");
    assert_eq!(report.dropped[0].commit, "2");
    assert_eq!(report.dropped[0].reason, DropReason::NotLive);

    let d = &t.commits[1].deletes;
    assert_eq!(d.len(), 3);
    match &d[0] {
        DeleteChange::Positions {
            target,
            source: PositionSource::Materialized(s),
            cardinality,
        } => {
            assert_eq!(target.as_str(), "s3://b/t/a.parquet");
            assert_eq!(positions(s), [1, 3]);
            assert_eq!(*cardinality, 2);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(
        matches!(&d[1], DeleteChange::Positions { target, cardinality: 1, .. } if target.as_str() == "s3://b/t/b.parquet")
    );
    match &d[2] {
        DeleteChange::Positions {
            target,
            source: PositionSource::IcebergPositionFile { path, .. },
            cardinality,
        } => {
            assert_eq!(target.as_str(), "s3://b/t/b.parquet");
            assert_eq!(path, &single);
            assert_eq!(*cardinality, 1);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(t.commits[2].deletes.is_empty());
}

#[tokio::test]
async fn resolve_checks_record_count() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let f = url(&dir.path().join("d.parquet"));
    put(&storage, &f, iceberg_position_file(&[("s3://b/t/a.parquet", 1)], false)).await;
    let mut t = source_table(vec![commit(
        "1",
        None,
        vec![data_file("s3://b/t/a.parquet", 10)],
        vec![],
        vec![DeleteChange::PositionFile {
            file: f,
            file_size: 0,
            record_count: 2,
            sequence_number: 1,
            referenced_data_file: None,
        }],
    )]);
    assert!(matches!(
        resolve_position_files(&storage, &mut t).await,
        Err(DlmError::Invariant(_))
    ));
}

#[tokio::test]
async fn resolve_follows_branches() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let f = url(&dir.path().join("d.parquet"));
    put(
        &storage,
        &f,
        iceberg_position_file(&[("s3://b/t/a.parquet", 1), ("s3://b/t/c.parquet", 2)], false),
    )
    .await;
    let pf = DeleteChange::PositionFile {
        file: f,
        file_size: 0,
        record_count: 2,
        sequence_number: 1,
        referenced_data_file: None,
    };
    // 1 -> 2 (adds c) and 1 -> 3 (no c): only branch 2 sees c live.
    let mut t = source_table(vec![
        commit("1", None, vec![data_file("s3://b/t/a.parquet", 10)], vec![], vec![]),
        commit(
            "2",
            Some("1"),
            vec![data_file("s3://b/t/c.parquet", 10)],
            vec![],
            vec![pf.clone()],
        ),
        commit("3", Some("1"), vec![], vec![], vec![pf]),
    ]);
    let r = resolve_position_files(&storage, &mut t).await.unwrap();
    assert_eq!(t.commits[1].deletes.len(), 2);
    assert_eq!(t.commits[2].deletes.len(), 1);
    assert_eq!(r.dropped.len(), 1);
    assert_eq!(r.dropped[0].commit, "3");
}

/// The sequence-number rule: a position delete applies only to data files
/// whose data sequence number is <= its own. `a.parquet` is removed and
/// re-added at sequence 3; a multi-target delete file carried at sequence 2
/// (as a rewrite that keeps data sequence numbers would) still deletes from
/// `b.parquet` (sequence 1) but not from the re-added `a.parquet`.
#[tokio::test]
async fn resolve_applies_sequence_number_rule() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let multi = url(&dir.path().join("multi.parquet"));
    put(
        &storage,
        &multi,
        iceberg_position_file(&[("s3://b/t/a.parquet", 1), ("s3://b/t/b.parquet", 4)], false),
    )
    .await;
    let single = url(&dir.path().join("single.parquet"));
    put(
        &storage,
        &single,
        iceberg_position_file(&[("s3://b/t/a.parquet", 0)], false),
    )
    .await;
    let seq = |key: &str, n: i64| DataFile {
        sequence_number: Some(n),
        ..data_file(key, 10)
    };
    let pf = |file: &ObjectUrl, n: u64, seq: i64, r: Option<&str>| DeleteChange::PositionFile {
        file: file.clone(),
        file_size: 0,
        record_count: n,
        sequence_number: seq,
        referenced_data_file: r.map(|r| ObjectUrl::parse(r).unwrap()),
    };
    let mut t = source_table(vec![
        commit(
            "1",
            None,
            vec![seq("s3://b/t/a.parquet", 1), seq("s3://b/t/b.parquet", 1)],
            vec![],
            vec![],
        ),
        commit("2", Some("1"), vec![], vec!["s3://b/t/a.parquet"], vec![]),
        // a.parquet comes back at sequence 3 with older deletes alongside.
        commit(
            "3",
            Some("2"),
            vec![seq("s3://b/t/a.parquet", 3)],
            vec![],
            vec![
                pf(&multi, 2, 2, None),
                pf(&single, 1, 2, Some("s3://b/t/a.parquet")),
                // Same sequence number as the data file: applies.
                pf(&single, 1, 3, Some("s3://b/t/a.parquet")),
            ],
        ),
    ]);
    let r = resolve_position_files(&storage, &mut t).await.unwrap();
    let d = &t.commits[2].deletes;
    assert_eq!(d.len(), 2, "{d:?}");
    match &d[0] {
        DeleteChange::Positions {
            target,
            source: PositionSource::Materialized(s),
            cardinality: 1,
        } => {
            assert_eq!(target.as_str(), "s3://b/t/b.parquet");
            assert_eq!(positions(s), [4]);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(matches!(
        &d[1],
        DeleteChange::Positions { target, source: PositionSource::IcebergPositionFile { .. }, cardinality: 1 }
            if target.as_str() == "s3://b/t/a.parquet"
    ));
    assert_eq!(r.dropped_positions, 2);
    assert_eq!(r.dropped.len(), 2);
    for dropped in &r.dropped {
        assert_eq!(dropped.target.as_str(), "s3://b/t/a.parquet");
        assert_eq!(
            dropped.reason,
            DropReason::NewerDataFile {
                data_sequence: 3,
                delete_sequence: 2
            }
        );
    }
    // A file without a sequence number always matches.
    let mut t = source_table(vec![commit(
        "1",
        None,
        vec![data_file("s3://b/t/a.parquet", 10), data_file("s3://b/t/b.parquet", 10)],
        vec![],
        vec![pf(&multi, 2, 0, None)],
    )]);
    let r = resolve_position_files(&storage, &mut t).await.unwrap();
    assert_eq!(t.commits[0].deletes.len(), 2);
    assert!(r.dropped.is_empty());
}

// ---------------------------------------------------------------- Iceberg DVs

#[tokio::test]
async fn iceberg_dv_from_iceberg_rust_puffin_fixture() {
    // Written by iceberg-rust's PuffinWriter (delta-kernel-rs fixture): one
    // deletion-vector-v1 blob at offset 4, length 44, positions {0, 9}.
    let storage = Storage::local();
    let p = url(&fixtures().join("iceberg/deletion-vector-puffin/deletion-vector-61d16c75.puffin"));
    let src = PositionSource::IcebergDv {
        puffin: p.clone(),
        offset: 4,
        length: 44,
    };
    let got = materialize(&storage, &src, &ObjectUrl::parse("s3://x/data_file_1.parquet").unwrap())
        .await
        .unwrap();
    assert_eq!(positions(&got), [0, 9]);
    // Wrong length: the length prefix no longer matches.
    let bad = PositionSource::IcebergDv {
        puffin: p,
        offset: 4,
        length: 40,
    };
    assert!(
        materialize(&storage, &bad, &ObjectUrl::parse("s3://x/y").unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn iceberg_dv_built_per_spec_at_nonzero_offset() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let s = set([0, 3, 70_000, (1 << 32) + 1]);
    let blob = dv::encode_framed_blob(&s);
    let mut file = b"PFA1".to_vec();
    file.extend_from_slice(&[0xEE; 13]); // another blob
    let offset = file.len() as u64;
    file.extend_from_slice(&blob);
    file.extend_from_slice(b"footer...PFA1");
    let p = url(&dir.path().join("x.puffin"));
    put(&storage, &p, file).await;
    let src = PositionSource::IcebergDv {
        puffin: p,
        offset,
        length: blob.len() as u64,
    };
    let got = materialize(&storage, &src, &ObjectUrl::parse("s3://x/y").unwrap())
        .await
        .unwrap();
    assert_eq!(got, s);
}

/// Cross-check against Spark-written Iceberg v3 tables (stream S5 fixtures).
/// Walks `$DLM_ICEBERG_FIXTURES` for `.puffin` files, reads each footer and
/// checks every `deletion-vector-v1` blob decodes to its `cardinality`.
#[tokio::test]
async fn iceberg_dv_spark_fixtures() {
    let Ok(root) = std::env::var("DLM_ICEBERG_FIXTURES") else {
        eprintln!("skipping: DLM_ICEBERG_FIXTURES is not set");
        return;
    };
    let storage = Storage::local();
    let mut puffins = vec![];
    let mut stack = vec![PathBuf::from(root)];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "puffin") {
                puffins.push(p);
            }
        }
    }
    let mut blobs = 0;
    for p in &puffins {
        let bytes = std::fs::read(p).unwrap();
        let n = bytes.len();
        assert_eq!(&bytes[n - 4..], b"PFA1", "{p:?}");
        let flags = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap());
        assert_eq!(flags & 1, 0, "compressed footer in {p:?}");
        let len = u32::from_le_bytes(bytes[n - 12..n - 8].try_into().unwrap()) as usize;
        let footer: serde_json::Value = serde_json::from_slice(&bytes[n - 12 - len..n - 12]).unwrap();
        for b in footer["blobs"].as_array().unwrap() {
            if b["type"] != "deletion-vector-v1" {
                continue;
            }
            let src = PositionSource::IcebergDv {
                puffin: url(p),
                offset: b["offset"].as_u64().unwrap(),
                length: b["length"].as_u64().unwrap(),
            };
            let target = ObjectUrl::parse(b["properties"]["referenced-data-file"].as_str().unwrap()).unwrap();
            let got = materialize(&storage, &src, &target).await.unwrap();
            let card: u64 = b["properties"]["cardinality"].as_str().unwrap().parse().unwrap();
            assert_eq!(got.0.len(), card, "{p:?} {b}");
            blobs += 1;
        }
    }
    eprintln!("checked {blobs} deletion vectors in {} puffin files", puffins.len());
    assert!(
        blobs > 0,
        "no deletion-vector-v1 blobs found under DLM_ICEBERG_FIXTURES"
    );
}

// ---------------------------------------------------------------- Delta DVs

fn delta_dv(root: &Path, ty: &str, p: &str, offset: Option<i32>, size: i32, card: i64) -> PositionSource {
    PositionSource::DeltaDv(DeltaDvDescriptor {
        storage_type: ty.into(),
        path_or_inline_dv: p.into(),
        offset,
        size_in_bytes: size,
        cardinality: card,
        table_root: url(root),
    })
}

#[tokio::test]
async fn delta_dv_table_with_dv_small() {
    // kernel deletion_vector.rs test_deletion_vector_read: {0, 9}.
    let storage = Storage::local();
    let root = fixtures().join("delta/table-with-dv-small");
    let t = ObjectUrl::parse("s3://x/f").unwrap();
    let got = materialize(
        &storage,
        &delta_dv(&root, "u", "vBn[lx{q8@P<9BNH/isA", Some(1), 36, 2),
        &t,
    )
    .await
    .unwrap();
    assert_eq!(positions(&got), [0, 9]);
    // The same file through an absolute `p` descriptor.
    let abs = format!(
        "file://{}",
        root.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin")
            .display()
    );
    let got = materialize(&storage, &delta_dv(&root, "p", &abs, Some(1), 36, 2), &t)
        .await
        .unwrap();
    assert_eq!(positions(&got), [0, 9]);
    // A `p` descriptor is URI-encoded: a copy under "my dv dir" is named
    // ".../my%20dv%20dir/..." in the log and found by decoding once.
    let dir = tempfile::tempdir().unwrap();
    let spaced = dir.path().join("my dv dir");
    std::fs::create_dir_all(&spaced).unwrap();
    std::fs::copy(
        root.join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"),
        spaced.join("dv 1.bin"),
    )
    .unwrap();
    let encoded = format!("file://{}/my%20dv%20dir/dv%201.bin", dir.path().display());
    let got = materialize(&storage, &delta_dv(&root, "p", &encoded, Some(1), 36, 2), &t)
        .await
        .unwrap();
    assert_eq!(positions(&got), [0, 9]);
    // Size and cardinality mismatches.
    let e = materialize(
        &storage,
        &delta_dv(&root, "u", "vBn[lx{q8@P<9BNH/isA", Some(1), 35, 2),
        &t,
    )
    .await;
    assert!(e.unwrap_err().to_string().contains("size mismatch"));
    let e = materialize(
        &storage,
        &delta_dv(&root, "u", "vBn[lx{q8@P<9BNH/isA", Some(1), 36, 3),
        &t,
    )
    .await;
    assert!(matches!(e, Err(DlmError::Invariant(_))));
}

#[tokio::test]
async fn delta_dv_with_short_dv() {
    // kernel tests/integration/read short_dv: ids 0..=2 of part-00000 are deleted.
    let storage = Storage::local();
    let root = fixtures().join("delta/with-short-dv");
    let log = std::fs::read_to_string(root.join("_delta_log/00000000000000000000.json")).unwrap();
    let dv = log
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find_map(|v| v["add"]["deletionVector"].as_object().cloned())
        .unwrap();
    let src = delta_dv(
        &root,
        dv["storageType"].as_str().unwrap(),
        dv["pathOrInlineDv"].as_str().unwrap(),
        dv["offset"].as_i64().map(|o| o as i32),
        dv["sizeInBytes"].as_i64().unwrap() as i32,
        dv["cardinality"].as_i64().unwrap(),
    );
    let got = materialize(&storage, &src, &ObjectUrl::parse("s3://x/f").unwrap())
        .await
        .unwrap();
    assert_eq!(positions(&got), [0, 1, 2]);
}

#[tokio::test]
async fn delta_dv_inline_kernel_example() {
    // kernel deletion_vector.rs dv_inline / test_inline_read.
    let storage = Storage::local();
    let src = delta_dv(
        Path::new("/unused"),
        "i",
        "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
        None,
        44,
        6,
    );
    let got = materialize(&storage, &src, &ObjectUrl::parse("s3://x/f").unwrap())
        .await
        .unwrap();
    assert_eq!(positions(&got), [3, 4, 7, 11, 18, 29]);
}

#[tokio::test]
async fn delta_dv_puffin_framed_and_corrupt() {
    let storage = Storage::local();
    // Kernel test_deletion_vector_read_puffin_framed: offset 4, size 36.
    let p = fixtures().join("iceberg/deletion-vector-puffin/deletion-vector-61d16c75.puffin");
    let t = ObjectUrl::parse("s3://x/f").unwrap();
    let abs = format!("file://{}", p.display());
    let got = materialize(&storage, &delta_dv(Path::new("/"), "p", &abs, Some(4), 36, 2), &t)
        .await
        .unwrap();
    assert_eq!(positions(&got), [0, 9]);

    // A DV file with one flipped bitmap byte fails the CRC check.
    let dir = tempfile::tempdir().unwrap();
    let src = fixtures().join("delta/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin");
    let mut bytes = std::fs::read(src).unwrap();
    bytes[12] ^= 0x01;
    let bad = dir
        .path()
        .join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin");
    std::fs::write(&bad, &bytes).unwrap();
    let e = materialize(
        &storage,
        &delta_dv(dir.path(), "u", "vBn[lx{q8@P<9BNH/isA", Some(1), 36, 2),
        &t,
    )
    .await;
    assert!(e.unwrap_err().to_string().contains("CRC"));
    // Bad version byte.
    bytes[12] ^= 0x01;
    bytes[0] = 2;
    std::fs::write(&bad, &bytes).unwrap();
    let e = materialize(
        &storage,
        &delta_dv(dir.path(), "u", "vBn[lx{q8@P<9BNH/isA", Some(1), 36, 2),
        &t,
    )
    .await;
    assert!(e.unwrap_err().to_string().contains("version"));
}

#[tokio::test]
async fn delta_dv_multiple_blobs_in_one_file_with_prefix() {
    // A shared .bin with two DVs, under a random-prefix directory.
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::local();
    let uuid = uuid::Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
    let enc = format!("ab{}", dv::z85_encode(uuid.as_bytes()).unwrap());
    let a = set([1, 2, 3]);
    let b = set([5, 1 << 33]);
    let mut file = vec![1u8];
    let off_a = file.len();
    let blob_a = dv::encode_framed_blob(&a);
    file.extend_from_slice(&blob_a);
    let off_b = file.len();
    let blob_b = dv::encode_framed_blob(&b);
    file.extend_from_slice(&blob_b);
    std::fs::create_dir_all(dir.path().join("ab")).unwrap();
    std::fs::write(dir.path().join(format!("ab/deletion_vector_{uuid}.bin")), &file).unwrap();
    let t = ObjectUrl::parse("s3://x/f").unwrap();
    let ga = materialize(
        &storage,
        &delta_dv(dir.path(), "u", &enc, Some(off_a as i32), blob_a.len() as i32 - 8, 3),
        &t,
    )
    .await
    .unwrap();
    let gb = materialize(
        &storage,
        &delta_dv(dir.path(), "u", &enc, Some(off_b as i32), blob_b.len() as i32 - 8, 2),
        &t,
    )
    .await
    .unwrap();
    assert_eq!((ga, gb), (a, b));
}

// ---------------------------------------------------------------- writer

fn planned(target: &str, sources: Vec<PositionSource>, expected: Option<u64>, records: u64) -> PlannedDelete {
    PlannedDelete {
        target: ObjectUrl::parse(target).unwrap(),
        sources,
        expected_cardinality: expected,
        target_record_count: records,
    }
}

#[tokio::test]
async fn writer_round_trips_in_ducklake_layout() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::local());
    let w = DuckLakeDeleteWriter::new(storage.clone());
    let out = url(&dir.path().join("__dlm_deletes/tbl"));
    let target = "s3://b/t/data/a.parquet";
    // A Delta DV unioned with a materialised set, overlapping at 3; more
    // than one row group's worth of positions.
    let big: Vec<u64> = (200_000..330_000).collect();
    let mut expected = set(big.iter().copied());
    expected.0.extend([3, 4, 7, 11, 18, 29, 100]);
    let d = planned(
        target,
        vec![
            delta_dv(
                Path::new("/unused"),
                "i",
                "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
                None,
                44,
                6,
            ),
            PositionSource::Materialized(set(big.iter().copied().chain([3, 100]))),
        ],
        Some(expected.0.len()),
        400_000,
    );
    let written = w.write(&table_plan(), &d, target, &out).await.unwrap();
    assert_eq!(written.delete_count, expected.0.len());
    assert_eq!(written.format, "parquet");
    assert!(written.path.as_str().starts_with(out.as_str()));
    let name = written.path.as_str().rsplit('/').next().unwrap();
    assert!(
        name.starts_with("ducklake-") && name.ends_with("-delete.parquet"),
        "{name}"
    );

    let bytes = std::fs::read(written.path.to_file_path().unwrap()).unwrap();
    assert_eq!(bytes.len() as u64, written.file_size);
    let n = bytes.len();
    assert_eq!(
        u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as u64,
        written.footer_size.unwrap()
    );

    // Physical schema: what ducklake_delete.cpp writes.
    let reader = SerializedFileReader::new(Bytes::from(bytes.clone())).unwrap();
    let md = reader.metadata();
    let schema = md.file_metadata().schema_descr();
    assert_eq!(schema.root_schema().name(), "duckdb_schema");
    let cols: Vec<_> = schema
        .columns()
        .iter()
        .map(|c| {
            let t = c.self_type();
            (
                c.name().to_string(),
                c.physical_type().to_string(),
                t.get_basic_info().logical_type_ref().cloned(),
                t.get_basic_info().repetition().to_string(),
                t.get_basic_info().id(),
            )
        })
        .collect();
    assert_eq!(
        cols,
        [
            (
                "file_path".to_string(),
                "BYTE_ARRAY".to_string(),
                Some(parquet::basic::LogicalType::String),
                "REQUIRED".to_string(),
                2147483546
            ),
            (
                "pos".to_string(),
                "INT64".to_string(),
                None,
                "REQUIRED".to_string(),
                2147483545
            ),
        ]
    );
    assert!(md.num_row_groups() >= 2);
    for rg in md.row_groups() {
        assert!(rg.num_rows() <= 122_880);
        for c in rg.columns() {
            assert_eq!(c.compression(), parquet::basic::Compression::SNAPPY);
        }
    }
    assert!(
        md.file_metadata()
            .key_value_metadata()
            .is_none_or(|kv| kv.iter().all(|k| k.key != "ARROW:schema"))
    );

    // Values: constant file_path, strictly increasing pos equal to the union.
    let rows = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let mut got = vec![];
    for b in rows {
        let b = b.unwrap();
        let paths = arrow_array::cast::AsArray::as_string::<i32>(b.column(0));
        assert!(paths.iter().all(|p| p == Some(target)));
        let pos = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(b.column(1));
        got.extend(pos.values().iter().map(|v| *v as u64));
    }
    assert!(got.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(got, positions(&expected));
}

#[tokio::test]
async fn writer_names_are_deterministic() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::local());
    let w = DuckLakeDeleteWriter::new(storage.clone());
    let out = url(dir.path());
    let t = "s3://b/t/a.parquet";
    let d = planned(t, vec![PositionSource::Materialized(set([1, 5]))], Some(2), 10);
    let a = w.write(&table_plan(), &d, t, &out).await.unwrap();
    let b = w.write(&table_plan(), &d, t, &out).await.unwrap();
    assert_eq!(a, b);
    assert_eq!(storage.list(&out).await.unwrap().len(), 1);
    // Same positions split differently across sources: same name.
    let d2 = planned(
        t,
        vec![
            PositionSource::Materialized(set([5])),
            PositionSource::Materialized(set([1])),
        ],
        None,
        10,
    );
    assert_eq!(w.write(&table_plan(), &d2, t, &out).await.unwrap().path, a.path);
    // Different positions, target or resolved path: different names.
    let target = ObjectUrl::parse(t).unwrap();
    let n = delete_file_name(&target, t, &set([1, 5]));
    assert_eq!(a.path.as_str().rsplit('/').next().unwrap(), n);
    assert_ne!(n, delete_file_name(&target, t, &set([1, 6])));
    assert_ne!(n, delete_file_name(&target, "data/a.parquet", &set([1, 5])));
    assert_ne!(
        n,
        delete_file_name(&ObjectUrl::parse("s3://b/t/b.parquet").unwrap(), t, &set([1, 5]))
    );
}

#[tokio::test]
async fn writer_invariants() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::local());
    let w = DuckLakeDeleteWriter::new(storage.clone());
    let out = url(dir.path());
    let t = "s3://b/t/a.parquet";
    let tp = table_plan();
    let err = |r: dlm_model::Result<_>| match r {
        Err(DlmError::Invariant(m)) => m,
        other => panic!("expected invariant error, got {other:?}"),
    };
    // Position past the record count.
    let m = err(w
        .write(
            &tp,
            &planned(t, vec![PositionSource::Materialized(set([3, 10]))], None, 10),
            t,
            &out,
        )
        .await);
    assert!(m.contains("s3://b/t/a.parquet") && m.contains("10"), "{m}");
    // Cardinality mismatch.
    let m = err(w
        .write(
            &tp,
            &planned(t, vec![PositionSource::Materialized(set([3]))], Some(2), 10),
            t,
            &out,
        )
        .await);
    assert!(m.contains("db.t") && m.contains("s3://b/t/a.parquet"), "{m}");
    // Empty.
    err(w.write(&tp, &planned(t, vec![], None, 10), t, &out).await);
    err(w
        .write(
            &tp,
            &planned(t, vec![PositionSource::Materialized(set([]))], None, 10),
            t,
            &out,
        )
        .await);
    assert!(storage.list(&out).await.unwrap().is_empty());
}

/// DuckDB's own Parquet reader accepts the file and sees the DuckLake schema.
/// Needs `DLM_DUCKDB_BIN` (stream S5's build); skips when unset.
#[tokio::test]
async fn writer_output_reads_in_duckdb() {
    let Ok(bin) = std::env::var("DLM_DUCKDB_BIN") else {
        eprintln!("skipping: DLM_DUCKDB_BIN is not set");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Storage::local());
    let w = DuckLakeDeleteWriter::new(storage);
    let t = "s3://b/t/a.parquet";
    let d = planned(t, vec![PositionSource::Materialized(set([0, 2, 7]))], Some(3), 10);
    let written = w.write(&table_plan(), &d, t, &url(dir.path())).await.unwrap();
    let path = written.path.to_file_path().unwrap();
    let sql = format!(
        "SELECT name, type, repetition_type, field_id FROM parquet_schema('{p}') WHERE name <> 'duckdb_schema' ORDER BY field_id DESC; \
         SELECT file_path, pos FROM read_parquet('{p}') ORDER BY pos;",
        p = path.display()
    );
    let out = std::process::Command::new(bin)
        .env_remove("AI_AGENT")
        .args(["-csv", "-c", &sql])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("file_path,BYTE_ARRAY,REQUIRED,2147483546"), "{text}");
    assert!(text.contains("pos,INT64,REQUIRED,2147483545"), "{text}");
    assert!(text.contains(&format!("{t},0\n{t},2\n{t},7")), "{text}");
}
