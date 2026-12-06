//! A v3 table built by hand with iceberg-rust's writers (test-only use of its
//! FileIO): data files, a deletion vector, a legacy position-delete file and an
//! equality delete, plus refusal cases. Data and delete file contents are never
//! read by the reader, so they don't exist on disk.

use dlm_model::DlmError;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::schema::FieldId;
use dlm_model::table::{
    BlockerKind, DeleteChange, OpKind, PartitionScope, PositionSource, SourceFormat, SourceTable, TableLocator,
};
use dlm_source_iceberg::IcebergReader;
use dlm_storage::Storage;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, ManifestFile, ManifestListWriter,
    ManifestWriterBuilder, NestedField, PartitionSpec, PrimitiveType, Schema, Type,
};
use std::path::Path;
use std::sync::Arc;

const S1: i64 = 1001;
const S2: i64 = 1002;

fn schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(2, "v", Type::Primitive(PrimitiveType::String))),
        ])
        .build()
        .unwrap()
}

fn data_file(root: &str, name: &str, rows: u64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!("{root}/data/{name}"))
        .file_format(DataFileFormat::Parquet)
        .record_count(rows)
        .file_size_in_bytes(1000 + rows)
        .build()
        .unwrap()
}

async fn write_manifest(
    io: &FileIO,
    path: &str,
    snap: i64,
    files: Vec<DataFile>,
    deletes: bool,
    seq: i64,
) -> ManifestFile {
    let b = ManifestWriterBuilder::new(
        io.new_output(path).unwrap(),
        Some(snap),
        Arc::new(schema()),
        PartitionSpec::unpartition_spec(),
    );
    let mut w = if deletes {
        b.build_v3_deletes()
    } else {
        b.build_v3_data()
    };
    for f in files {
        w.add_file(f, seq).unwrap();
    }
    w.write_manifest_file().await.unwrap()
}

async fn write_list(
    io: &FileIO,
    path: &str,
    snap: i64,
    parent: Option<i64>,
    seq: i64,
    first_row_id: u64,
    m: Vec<ManifestFile>,
) {
    let out = io.new_output(path).unwrap();
    let mut w = ManifestListWriter::v3(out.writer().await.unwrap(), snap, parent, seq, Some(first_row_id));
    w.add_manifests(m.into_iter()).unwrap();
    w.close().await.unwrap();
}

/// Build the table under `dir`; returns its root path. `tweak` edits the
/// metadata JSON before it is written.
async fn build(dir: &Path, tweak: impl FnOnce(&mut serde_json::Value)) -> String {
    let root = dir.to_str().unwrap().to_string();
    let io = FileIO::new_with_fs();
    let md = format!("{root}/metadata");
    std::fs::create_dir_all(&md).unwrap();

    let mut m1 = write_manifest(
        &io,
        &format!("{md}/m1.avro"),
        S1,
        vec![
            data_file(&root, "a.parquet", 10),
            data_file(&root, "b.parquet", 5),
            data_file(&root, "c.parquet", 7),
        ],
        false,
        1,
    )
    .await;
    write_list(&io, &format!("{md}/snap-1.avro"), S1, None, 1, 0, vec![m1.clone()]).await;
    // what committing snapshot 1 assigned to m1, as carried into later lists
    m1.sequence_number = 1;
    m1.min_sequence_number = 1;
    m1.first_row_id = Some(0);

    let dv = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(format!("{root}/data/dv-1.puffin"))
        .file_format(DataFileFormat::Puffin)
        .record_count(2)
        .file_size_in_bytes(200)
        .referenced_data_file(Some(format!("{root}/data/a.parquet")))
        .content_offset(Some(4))
        .content_size_in_bytes(Some(42))
        .build()
        .unwrap();
    let pos = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(format!("{root}/data/pos-1.parquet"))
        .file_format(DataFileFormat::Parquet)
        .record_count(1)
        .file_size_in_bytes(300)
        .referenced_data_file(Some(format!("{root}/data/b.parquet")))
        .build()
        .unwrap();
    let eq = DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(format!("{root}/data/eq-1.parquet"))
        .file_format(DataFileFormat::Parquet)
        .record_count(3)
        .file_size_in_bytes(400)
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap();
    let m2 = write_manifest(&io, &format!("{md}/m2.avro"), S2, vec![dv, pos, eq], true, 2).await;
    write_list(&io, &format!("{md}/snap-2.avro"), S2, Some(S1), 2, 22, vec![m1, m2]).await;

    let mut meta = serde_json::json!({
        "format-version": 3,
        "table-uuid": "5b0e3c2a-1d4f-4a8e-9a31-0c2b7d6e8f10",
        "location": root,
        "last-sequence-number": 2,
        "last-updated-ms": 1_700_000_002_000i64,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "v", "required": false, "type": "string"}
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": S2,
        "next-row-id": 22,
        "snapshots": [
            {"snapshot-id": S1, "sequence-number": 1, "timestamp-ms": 1_700_000_001_000i64,
             "manifest-list": format!("{md}/snap-1.avro"), "summary": {"operation": "append"},
             "schema-id": 0, "first-row-id": 0, "added-rows": 22},
            {"snapshot-id": S2, "parent-snapshot-id": S1, "sequence-number": 2, "timestamp-ms": 1_700_000_002_000i64,
             "manifest-list": format!("{md}/snap-2.avro"), "summary": {"operation": "delete"},
             "schema-id": 0, "first-row-id": 22, "added-rows": 0}
        ],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {"main": {"snapshot-id": S2, "type": "branch"}}
    });
    tweak(&mut meta);
    std::fs::write(format!("{md}/v2.metadata.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    std::fs::write(format!("{md}/version-hint.text"), "2").unwrap();
    root
}

async fn load(root: &str, history: HistoryPolicy) -> dlm_model::Result<SourceTable> {
    let loc = TableLocator::new(
        TableIdent::new(["db"], "v3"),
        SourceFormat::Iceberg,
        ObjectUrl::parse(root).unwrap(),
    );
    let opts = LoadOptions {
        history,
        ..Default::default()
    };
    IcebergReader::new(Arc::new(Storage::local())).load(&loc, &opts).await
}

fn u(root: &str, rel: &str) -> ObjectUrl {
    ObjectUrl::parse(&format!("{root}/{rel}")).unwrap()
}

#[tokio::test]
async fn v3_latest_state_with_dv_position_and_equality_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let root = build(dir.path(), |_| {}).await;
    let t = load(&root, HistoryPolicy::Latest).await.unwrap();
    assert_eq!(t.format_version, "3");
    assert!(
        t.locator
            .metadata_location
            .as_ref()
            .unwrap()
            .as_str()
            .ends_with("v2.metadata.json")
    );
    assert_eq!(t.commits.len(), 1);
    let c = &t.commits[0];
    assert_eq!(c.operation, OpKind::LatestState);
    assert_eq!(c.source_id, S2.to_string());
    assert_eq!(c.files_added.len(), 3);
    assert!(c.files_added.iter().all(|f| f.sequence_number == Some(1)));
    assert_eq!(
        c.deletes,
        vec![
            DeleteChange::Positions {
                target: u(&root, "data/a.parquet"),
                source: PositionSource::IcebergDv {
                    puffin: u(&root, "data/dv-1.puffin"),
                    offset: 4,
                    length: 42
                },
                cardinality: 2,
            },
            DeleteChange::PositionFile {
                file: u(&root, "data/pos-1.parquet"),
                file_size: 300,
                record_count: 1,
                sequence_number: 2,
                referenced_data_file: Some(u(&root, "data/b.parquet")),
            },
            DeleteChange::Equality {
                file: u(&root, "data/eq-1.parquet"),
                file_size: 400,
                record_count: 3,
                equality_ids: vec![FieldId(1)],
                sequence_number: 2,
                scope: PartitionScope::Global,
            },
        ]
    );
    let kinds: Vec<_> = t.blockers.iter().map(|b| b.kind.clone()).collect();
    assert!(kinds.contains(&BlockerKind::EqualityDeletes), "{kinds:?}");
    assert!(kinds.contains(&BlockerKind::LostFeature), "row lineage: {kinds:?}");
}

#[tokio::test]
async fn v3_full_history_emits_per_snapshot_changes() {
    let dir = tempfile::tempdir().unwrap();
    let root = build(dir.path(), |_| {}).await;
    let t = load(&root, HistoryPolicy::Full).await.unwrap();
    assert_eq!(t.commits.len(), 2);
    assert_eq!(t.commits[0].files_added.len(), 3);
    assert!(t.commits[0].deletes.is_empty());
    let c = &t.commits[1];
    assert_eq!(c.operation, OpKind::Delete);
    assert_eq!(c.parent.as_deref(), Some(S1.to_string().as_str()));
    assert!(c.files_added.is_empty(), "m1 was added by S1, not S2");
    assert_eq!(c.deletes.len(), 3);
}

#[tokio::test]
async fn refuses_unknown_format_version_and_encryption() {
    let dir = tempfile::tempdir().unwrap();
    let root = build(dir.path(), |m| m["format-version"] = 4.into()).await;
    assert!(matches!(
        load(&root, HistoryPolicy::Latest).await,
        Err(DlmError::Unsupported(_))
    ));

    let dir = tempfile::tempdir().unwrap();
    let root = build(dir.path(), |m| {
        m["encryption-keys"] = serde_json::json!([{"key-id": "k", "encrypted-key-metadata": "AA=="}])
    })
    .await;
    assert!(matches!(
        load(&root, HistoryPolicy::Latest).await,
        Err(DlmError::Unsupported(_))
    ));
}

#[tokio::test]
async fn check_files_reports_missing_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = build(dir.path(), |_| {}).await;
    let loc = TableLocator::new(
        TableIdent::new(["db"], "v3"),
        SourceFormat::Iceberg,
        ObjectUrl::parse(&root).unwrap(),
    );
    let opts = LoadOptions {
        check_files: true,
        ..Default::default()
    };
    let r = IcebergReader::new(Arc::new(Storage::local())).load(&loc, &opts).await;
    assert!(matches!(r, Err(DlmError::Storage(_))), "data files don't exist");

    // with real files of the wrong size: InvalidSource
    std::fs::create_dir_all(format!("{root}/data")).unwrap();
    for (n, size) in [
        ("a.parquet", 1010),
        ("b.parquet", 1005),
        ("c.parquet", 9),
        ("dv-1.puffin", 1),
        ("pos-1.parquet", 300),
        ("eq-1.parquet", 400),
    ] {
        std::fs::write(format!("{root}/data/{n}"), vec![0u8; size]).unwrap();
    }
    let r = IcebergReader::new(Arc::new(Storage::local())).load(&loc, &opts).await;
    assert!(
        matches!(r, Err(DlmError::InvalidSource(ref m)) if m.contains("c.parquet")),
        "{r:?}"
    );
    std::fs::write(format!("{root}/data/c.parquet"), vec![0u8; 1007]).unwrap();
    let t = IcebergReader::new(Arc::new(Storage::local()))
        .load(&loc, &opts)
        .await
        .unwrap();
    assert!(t.commits[0].files_added.iter().all(|f| f.etag.is_some()));
}
