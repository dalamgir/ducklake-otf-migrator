//! Equality-delete resolution on hand-built tables (files written with
//! arrow-rs into a temp dir, read back through `Storage::local()`).

use arrow_array::{
    ArrayRef, BinaryArray, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType as A, Field as AField, Fields, Schema as ASchema, TimeUnit as AUnit};
use dlm_deletes::{EqualityOptions, resolve_equality_deletes};
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, Schema, SchemaId, TimeUnit};
use dlm_model::table::{
    Blocker, BlockerKind, ColumnBinding, Commit, DataFile, DeleteChange, FileFormat, NameMap, NameMapEntry, OpKind,
    PartitionField, PartitionScope, PartitionSpec, PositionSource, SourceFormat, SourceTable, SpecId, TableLocator,
    Transform, TsSource,
};
use dlm_model::value::Value;
use dlm_storage::Storage;
use parquet::arrow::ArrowWriter;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

fn with_id(f: AField, id: Option<i32>) -> AField {
    match id {
        Some(id) => f.with_metadata(HashMap::from([("PARQUET:field_id".to_string(), id.to_string())])),
        None => f,
    }
}

fn col(name: &str, ty: A, id: Option<i32>) -> AField {
    with_id(AField::new(name, ty, true), id)
}

/// Write a Parquet file; returns its URL and size.
fn write(dir: &Path, name: &str, fields: Vec<AField>, cols: Vec<ArrayRef>) -> (ObjectUrl, u64) {
    let p = dir.join(name);
    let schema = Arc::new(ASchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    std::fs::write(&p, &buf).unwrap();
    (ObjectUrl::parse(p.to_str().unwrap()).unwrap(), buf.len() as u64)
}

fn ids(v: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn strs(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

/// Data file with column `id` (field 1) and, if given, `cat` (field 2).
fn data(dir: &Path, name: &str, seq: i64, id: &[Option<i64>], cat: Option<&[Option<&str>]>) -> DataFile {
    let mut f = vec![col("id", A::Int64, Some(1))];
    let mut c = vec![ids(id)];
    if let Some(cat) = cat {
        f.push(col("cat", A::Utf8, Some(2)));
        c.push(strs(cat));
    }
    data_from(write(dir, name, f, c), id.len() as u64, seq)
}

fn data_from((key, size): (ObjectUrl, u64), rows: u64, seq: i64) -> DataFile {
    DataFile {
        key,
        format: FileFormat::Parquet,
        size,
        record_count: rows,
        spec: SpecId(0),
        partition: vec![],
        binding: ColumnBinding::FieldIds,
        writer_schema: None,
        stats: None,
        etag: None,
        sequence_number: Some(seq),
    }
}

fn eq_delete(
    (file, size): (ObjectUrl, u64),
    rows: u64,
    equality_ids: &[i64],
    seq: i64,
    scope: PartitionScope,
) -> DeleteChange {
    DeleteChange::Equality {
        file,
        file_size: size,
        record_count: rows,
        equality_ids: equality_ids.iter().map(|i| FieldId(*i)).collect(),
        sequence_number: seq,
        scope,
    }
}

/// Equality delete on `id` (field 1).
fn id_delete(dir: &Path, name: &str, seq: i64, keys: &[Option<i64>]) -> DeleteChange {
    let f = write(dir, name, vec![col("id", A::Int64, Some(1))], vec![ids(keys)]);
    eq_delete(f, keys.len() as u64, &[1], seq, PartitionScope::Global)
}

fn schema(fields: Vec<Field>) -> Schema {
    Schema {
        id: SchemaId(0),
        fields,
        id_source: FieldIdSource::Native,
    }
}

fn base_schema() -> Schema {
    schema(vec![
        Field::new(1, "id", DataType::Int64, true),
        Field::new(2, "cat", DataType::String, true),
    ])
}

fn commit(id: &str, parent: Option<&str>, added: Vec<DataFile>, deletes: Vec<DeleteChange>) -> Commit {
    Commit {
        source_id: id.into(),
        parent: parent.map(Into::into),
        sequence_number: 1,
        committed_at: TimestampMicros(0),
        timestamp_source: TsSource::Metadata,
        schema: SchemaId(0),
        operation: OpKind::LatestState,
        files_added: added,
        files_removed: vec![],
        deletes,
        summary: BTreeMap::new(),
    }
}

fn table(schema: Schema, commits: Vec<Commit>) -> SourceTable {
    let root = ObjectUrl::parse("s3://b/t").unwrap();
    SourceTable {
        locator: TableLocator::new(TableIdent::new(["db"], "t"), SourceFormat::Iceberg, root),
        format_version: "2".into(),
        source_uuid: None,
        current_schema: schema.id,
        schemas: BTreeMap::from([(schema.id, schema)]),
        specs: BTreeMap::from([(SpecId(0), PartitionSpec::unpartitioned(0))]),
        default_spec: SpecId(0),
        commits,
        refs: vec![],
        properties: BTreeMap::new(),
        fallback_name_map: None,
        blockers: vec![Blocker::table(BlockerKind::EqualityDeletes, "eq")],
        dropped_history: vec![],
    }
}

/// Latest-state table: all files and deletes in one commit.
fn latest(schema: Schema, files: Vec<DataFile>, deletes: Vec<DeleteChange>) -> SourceTable {
    table(schema, vec![commit("1", None, files, deletes)])
}

/// target file name -> positions, over all commits.
fn positions(t: &SourceTable) -> BTreeMap<String, Vec<u64>> {
    let mut out = BTreeMap::new();
    for c in &t.commits {
        for d in &c.deletes {
            match d {
                DeleteChange::Positions {
                    target,
                    source: PositionSource::Materialized(s),
                    cardinality,
                } => {
                    assert_eq!(*cardinality, s.0.len());
                    let name = target.as_str().rsplit('/').next().unwrap().to_string();
                    out.entry(name).or_insert_with(Vec::new).extend(s.0.iter());
                }
                DeleteChange::Equality { .. } => panic!("an Equality change survived"),
                other => panic!("unexpected {other:?}"),
            }
        }
    }
    out
}

fn has_blocker(t: &SourceTable) -> bool {
    t.blockers.iter().any(|b| b.kind == BlockerKind::EqualityDeletes)
}

async fn resolve(t: &mut SourceTable) -> dlm_deletes::EqualityReport {
    resolve_equality_deletes(&Storage::local(), t, &EqualityOptions::default())
        .await
        .unwrap()
}

fn expect(pairs: &[(&str, &[u64])]) -> BTreeMap<String, Vec<u64>> {
    pairs.iter().map(|(k, v)| (k.to_string(), v.to_vec())).collect()
}

#[tokio::test]
async fn deletes_apply_only_to_older_data() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let old = data(p, "old.parquet", 1, &[Some(1), Some(2), Some(3), Some(4)], None);
    let same = data(p, "same.parquet", 2, &[Some(2)], None);
    let newer = data(p, "newer.parquet", 3, &[Some(4), Some(2)], None);
    let del = id_delete(p, "del.parquet", 2, &[Some(2), Some(4)]);
    let mut t = latest(base_schema(), vec![old, same, newer], vec![del]);
    let r = resolve(&mut t).await;
    // Written with the delete (seq 2) or after it: untouched.
    assert_eq!(positions(&t), expect(&[("old.parquet", &[1, 3])]));
    assert!(!has_blocker(&t));
    assert_eq!(r.delete_files, 1);
    assert_eq!(r.delete_rows, 2);
    assert_eq!(r.data_files_scanned, 1, "only old.parquet is in scope");
    assert_eq!(r.positions, 2);
    assert!(r.bytes_read > 0);
    assert!(r.no_positions.is_empty());
}

#[tokio::test]
async fn newest_delete_decides_against_each_file() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let a = data(p, "a.parquet", 1, &[Some(1), Some(2)], None);
    let b = data(p, "b.parquet", 3, &[Some(1), Some(2)], None);
    // del2 (seq 2) hits a only; del4 (seq 4) hits a and b.
    let del2 = id_delete(p, "del2.parquet", 2, &[Some(1)]);
    let del4 = id_delete(p, "del4.parquet", 4, &[Some(2)]);
    let mut t = latest(base_schema(), vec![a, b], vec![del2, del4]);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("a.parquet", &[0, 1]), ("b.parquet", &[1])]));
}

fn partitioned_table(p: &Path, scope: PartitionScope, spec_fields: Vec<PartitionField>) -> SourceTable {
    let mut f0 = data(p, "p0.parquet", 1, &[Some(100), Some(999)], None);
    f0.spec = SpecId(1);
    f0.partition = vec![Value::Int(0)];
    let mut f1 = data(p, "p1.parquet", 1, &[Some(100), Some(888)], None);
    f1.spec = SpecId(1);
    f1.partition = vec![Value::Int(1)];
    let del = write(
        p,
        "del.parquet",
        vec![col("id", A::Int64, Some(1))],
        vec![ids(&[Some(100)])],
    );
    let mut t = latest(base_schema(), vec![f0, f1], vec![eq_delete(del, 1, &[1], 2, scope)]);
    t.specs.insert(
        SpecId(1),
        PartitionSpec {
            id: SpecId(1),
            fields: spec_fields,
        },
    );
    t
}

fn identity_part() -> Vec<PartitionField> {
    vec![PartitionField {
        source_field: FieldId(2),
        partition_field_id: 1000,
        name: "part".into(),
        transform: Transform::Identity,
    }]
}

#[tokio::test]
async fn partition_scope_and_global_scope() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    // Same partition only (duckdb-iceberg equality_delete_cross_partition).
    let scope = PartitionScope::Partition {
        spec: SpecId(1),
        values: vec![Value::Int(0)],
    };
    let mut t = partitioned_table(p, scope, identity_part());
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("p0.parquet", &[0])]));

    // Same tuple under another spec id: no match.
    let scope = PartitionScope::Partition {
        spec: SpecId(7),
        values: vec![Value::Int(0)],
    };
    let mut t = partitioned_table(p, scope, identity_part());
    let r = resolve(&mut t).await;
    assert!(positions(&t).is_empty());
    assert_eq!(r.no_positions.len(), 1);

    // Global (unpartitioned spec): every file.
    let mut t = partitioned_table(p, PartitionScope::Global, identity_part());
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("p0.parquet", &[0]), ("p1.parquet", &[0])]));

    // A spec whose fields are all void is unpartitioned: global too.
    let void = vec![PartitionField {
        transform: Transform::Void,
        ..identity_part()[0].clone()
    }];
    let mut t = partitioned_table(
        p,
        PartitionScope::Partition {
            spec: SpecId(1),
            values: vec![Value::Null],
        },
        void,
    );
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("p0.parquet", &[0]), ("p1.parquet", &[0])]));
}

#[tokio::test]
async fn null_keys_and_multi_column_keys() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let f = data(
        p,
        "f.parquet",
        1,
        &[Some(1), None, Some(3), Some(4), Some(4), None],
        Some(&[Some("a"), Some("a"), None, None, Some("x"), None]),
    );
    // id IS NULL (single column).
    let del_null = id_delete(p, "d1.parquet", 2, &[None]);
    // (id, cat) in {(4, NULL), (NULL, NULL)}: rows 3 and 5, not row 4 (4,'x') or 1 (NULL,'a').
    let fields = vec![col("cat", A::Utf8, Some(2)), col("id", A::Int64, Some(1))];
    let del2 = write(
        p,
        "d2.parquet",
        fields,
        vec![strs(&[None, None]), ids(&[Some(4), None])],
    );
    // equality_ids given out of order on purpose.
    let del2 = eq_delete(del2, 2, &[2, 1], 2, PartitionScope::Global);

    let mut t = latest(base_schema(), vec![f.clone()], vec![del_null]);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("f.parquet", &[1, 5])]));

    let mut t = latest(base_schema(), vec![f], vec![del2]);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("f.parquet", &[3, 5])]));
}

fn nested_schema() -> Schema {
    schema(vec![
        Field::new(1, "id", DataType::Int64, true),
        Field::new(
            2,
            "s",
            DataType::Struct {
                fields: vec![
                    Field::new(3, "x", DataType::Int32, true),
                    Field::new(4, "y", DataType::String, true),
                ],
            },
            true,
        ),
    ])
}

fn nested_struct(x: &[Option<i32>], y: &[Option<&str>], valid: Option<Vec<bool>>) -> (AField, ArrayRef) {
    let fields = Fields::from(vec![col("x", A::Int32, Some(3)), col("y", A::Utf8, Some(4))]);
    let arr = StructArray::new(
        fields.clone(),
        vec![Arc::new(Int32Array::from(x.to_vec())) as ArrayRef, strs(y)],
        valid.map(Into::into),
    );
    (col("s", A::Struct(fields), Some(2)), Arc::new(arr))
}

#[tokio::test]
async fn nested_key_field_with_null_parents() {
    // duckdb-iceberg equality_delete_nested_field: s.x = 2 deletes rows with
    // s.x = 2; s.x = NULL deletes rows where s.x is null and where s is null.
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let (sf, sa) = nested_struct(
        &[Some(2), None, Some(9), Some(3), Some(2)],
        &[Some("a"), Some("b"), Some("c"), Some("d"), Some("e")],
        Some(vec![true, true, false, true, true]),
    );
    let f = data_from(
        write(
            p,
            "f.parquet",
            vec![col("id", A::Int64, Some(1)), sf],
            vec![ids(&[Some(1), Some(2), Some(3), Some(4), Some(5)]), sa],
        ),
        5,
        1,
    );
    let (df, da) = nested_struct(&[Some(2)], &[None], None);
    let del_two = eq_delete(
        write(p, "d1.parquet", vec![df], vec![da]),
        1,
        &[3],
        2,
        PartitionScope::Global,
    );
    let (df, da) = nested_struct(&[None], &[None], None);
    let del_null = eq_delete(
        write(p, "d2.parquet", vec![df], vec![da]),
        1,
        &[3],
        2,
        PartitionScope::Global,
    );

    let mut t = latest(nested_schema(), vec![f.clone()], vec![del_two]);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("f.parquet", &[0, 4])]));

    let mut t = latest(nested_schema(), vec![f.clone()], vec![del_null]);
    resolve(&mut t).await;
    // Row 2 has s = NULL (its stored x of 9 doesn't count).
    assert_eq!(positions(&t), expect(&[("f.parquet", &[1, 2])]));

    // (id, s.y) key across a top-level and a nested column.
    let (df, da) = nested_struct(&[None], &[Some("d")], None);
    let del = write(
        p,
        "d3.parquet",
        vec![col("id", A::Int64, Some(1)), df],
        vec![ids(&[Some(4)]), da],
    );
    let mut t = latest(
        nested_schema(),
        vec![f],
        vec![eq_delete(del, 1, &[1, 4], 2, PartitionScope::Global)],
    );
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("f.parquet", &[3])]));
}

#[tokio::test]
async fn keys_matching_nothing_still_resolve() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let f = data(p, "f.parquet", 1, &[Some(1), Some(2)], None);
    let del = id_delete(p, "del.parquet", 2, &[Some(42), None]);
    let mut t = latest(base_schema(), vec![f], vec![del]);
    let r = resolve(&mut t).await;
    assert!(positions(&t).is_empty());
    assert!(t.commits[0].deletes.is_empty());
    assert!(!has_blocker(&t), "resolved even though nothing matched");
    assert_eq!(r.no_positions.len(), 1);
    assert!(r.no_positions[0].as_str().ends_with("del.parquet"));
    assert!(r.had_equality_deletes());
}

fn renamed_map() -> NameMap {
    let e = |n: &str, id| NameMapEntry {
        source_name: n.into(),
        field_id: FieldId(id),
        is_partition: false,
        children: vec![],
    };
    NameMap {
        entries: vec![e("legacy_id", 1), e("legacy_cat", 2)],
    }
}

#[tokio::test]
async fn file_without_field_ids_uses_the_name_mapping() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let noid = data_from(
        write(
            p,
            "noid.parquet",
            vec![col("legacy_cat", A::Utf8, None), col("legacy_id", A::Int64, None)],
            vec![
                strs(&[Some("a"), Some("b"), Some("c")]),
                ids(&[Some(1), Some(2), Some(3)]),
            ],
        ),
        3,
        1,
    );
    let del = id_delete(p, "del.parquet", 2, &[Some(3), Some(1)]);

    // Without a name mapping: unresolved, the table is left alone.
    let mut t = latest(base_schema(), vec![noid.clone()], vec![del.clone()]);
    let before = t.clone();
    let r = resolve(&mut t).await;
    assert_eq!(r.unresolved.len(), 1, "{r:?}");
    assert!(r.unresolved[0].reason.contains("name mapping"), "{r:?}");
    assert_eq!(t, before);
    assert!(has_blocker(&t));

    // With the table's fallback name map.
    t.fallback_name_map = Some(renamed_map());
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("noid.parquet", &[0, 2])]));

    // With an explicit ByName binding.
    let mut f = noid;
    f.binding = ColumnBinding::ByName(renamed_map());
    let mut t = latest(base_schema(), vec![f], vec![del]);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("noid.parquet", &[0, 2])]));
}

#[tokio::test]
async fn typed_comparison() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let sch = schema(vec![
        Field::new(
            1,
            "dec",
            DataType::Decimal {
                precision: 10,
                scale: 2,
            },
            true,
        ),
        Field::new(2, "ts", DataType::Timestamp { unit: TimeUnit::Micros }, true),
        Field::new(3, "u", DataType::Uuid, true),
        Field::new(4, "b", DataType::Binary, true),
        Field::new(5, "f", DataType::Float64, true),
    ]);
    let u = |b: u8| [b; 16];
    let fields = |ts_unit: AUnit| {
        vec![
            col("dec", A::Decimal128(10, 2), Some(1)),
            col("ts", A::Timestamp(ts_unit, None), Some(2)),
            col("u", A::FixedSizeBinary(16), Some(3)),
            col("b", A::Binary, Some(4)),
            col("f", A::Float64, Some(5)),
        ]
    };
    // Data timestamps in millis, delete timestamps in micros: compared in the
    // table's unit (micros).
    let n = 5;
    let data_cols: Vec<ArrayRef> = vec![
        Arc::new(
            Decimal128Array::from(vec![Some(12345i128), Some(100), Some(1), Some(2), Some(3)])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(TimestampMillisecondArray::from(vec![
            Some(1_000),
            Some(2_000),
            Some(3_000),
            Some(4_000),
            Some(5_000),
        ])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [u(1), u(2), u(3), u(4), u(5)].iter().map(|x| Some(x.to_vec())),
                16,
            )
            .unwrap(),
        ),
        Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"x"),
            Some(b"y"),
            Some(b""),
            Some(b"z"),
            Some(b"w"),
        ])),
        Arc::new(Float64Array::from(vec![
            Some(f64::NAN),
            Some(0.0),
            Some(-0.0),
            Some(1.5),
            Some(2.5),
        ])),
    ];
    let f = data_from(write(p, "f.parquet", fields(AUnit::Millisecond), data_cols), n, 1);

    let one = |field: AField, arr: ArrayRef, id: i64, name: &str| {
        eq_delete(
            write(p, name, vec![field], vec![arr]),
            1,
            &[id],
            2,
            PartitionScope::Global,
        )
    };
    let cases: Vec<(DeleteChange, &[u64])> = vec![
        (
            one(
                col("dec", A::Decimal128(10, 2), Some(1)),
                Arc::new(
                    Decimal128Array::from(vec![Some(12345i128)])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                1,
                "dec.parquet",
            ),
            &[0],
        ),
        (
            one(
                col("ts", A::Timestamp(AUnit::Microsecond, None), Some(2)),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(2_000_000)])),
                2,
                "ts.parquet",
            ),
            &[1],
        ),
        (
            one(
                col("u", A::FixedSizeBinary(16), Some(3)),
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size([Some(u(3).to_vec())].into_iter(), 16)
                        .unwrap(),
                ),
                3,
                "u.parquet",
            ),
            &[2],
        ),
        (
            one(
                col("b", A::Binary, Some(4)),
                Arc::new(BinaryArray::from_opt_vec(vec![Some(b"z")])),
                4,
                "b.parquet",
            ),
            &[3],
        ),
        // NaN matches NaN (Java Double.compareTo); -0.0 matches only -0.0.
        (
            one(
                col("f", A::Float64, Some(5)),
                Arc::new(Float64Array::from(vec![Some(-f64::NAN)])),
                5,
                "nan.parquet",
            ),
            &[0],
        ),
        (
            one(
                col("f", A::Float64, Some(5)),
                Arc::new(Float64Array::from(vec![Some(-0.0)])),
                5,
                "negzero.parquet",
            ),
            &[2],
        ),
    ];
    for (del, want) in cases {
        let name = match &del {
            DeleteChange::Equality { file, .. } => file.as_str().to_string(),
            _ => unreachable!(),
        };
        let mut t = latest(sch.clone(), vec![f.clone()], vec![del]);
        resolve(&mut t).await;
        assert_eq!(positions(&t), expect(&[("f.parquet", want)]), "{name}");
    }
}

#[tokio::test]
async fn dropped_and_missing_key_columns() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    // Schema 0 had `cat` (field 2); schema 1 dropped it. The delete on cat
    // still applies (spec: "must still be used when applying").
    let s0 = base_schema();
    let s1 = Schema {
        id: SchemaId(1),
        fields: vec![Field::new(1, "id", DataType::Int64, true)],
        id_source: FieldIdSource::Native,
    };
    let f = data(p, "f.parquet", 1, &[Some(1), Some(2)], Some(&[Some("a"), Some("b")]));
    let del = write(
        p,
        "d.parquet",
        vec![col("cat", A::Utf8, Some(2))],
        vec![strs(&[Some("b")])],
    );
    let mut t = latest(
        s0.clone(),
        vec![f],
        vec![eq_delete(del, 1, &[2], 2, PartitionScope::Global)],
    );
    t.schemas.insert(SchemaId(1), s1);
    t.current_schema = SchemaId(1);
    resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("f.parquet", &[1])]));

    // A file written before `cat` existed reads it as null: a `cat IS NULL`
    // delete removes all of its rows, and `cat = 'a'` none.
    let old = data(p, "old.parquet", 1, &[Some(7), Some(8)], None);
    let del = write(
        p,
        "dn.parquet",
        vec![col("cat", A::Utf8, Some(2))],
        vec![strs(&[None, Some("a")])],
    );
    let mut t = latest(s0, vec![old], vec![eq_delete(del, 2, &[2], 2, PartitionScope::Global)]);
    let r = resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("old.parquet", &[0, 1])]));
    assert!(r.bytes_read > 0, "the footer is still read");
}

#[tokio::test]
async fn history_rescans_files_that_old_deletes_still_cover() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let a = data(p, "a.parquet", 1, &[Some(1), Some(2)], None);
    let del = id_delete(p, "del.parquet", 2, &[Some(2)]);
    // A compaction that kept data sequence number 1: the delete still applies.
    let kept_seq = data(p, "compacted.parquet", 1, &[Some(2), Some(3)], None);
    // A normal append after the delete: it doesn't.
    let fresh = data(p, "fresh.parquet", 3, &[Some(2)], None);
    let mut t = table(
        base_schema(),
        vec![
            commit("1", None, vec![a], vec![]),
            commit("2", Some("1"), vec![], vec![del]),
            commit("3", Some("2"), vec![kept_seq, fresh], vec![]),
        ],
    );
    let r = resolve(&mut t).await;
    let per_commit: Vec<Vec<String>> = t
        .commits
        .iter()
        .map(|c| {
            c.deletes
                .iter()
                .map(|d| match d {
                    DeleteChange::Positions { target, .. } => target.as_str().rsplit('/').next().unwrap().to_string(),
                    _ => panic!(),
                })
                .collect()
        })
        .collect();
    assert_eq!(
        per_commit,
        vec![
            vec![],
            vec!["a.parquet".to_string()],
            vec!["compacted.parquet".to_string()]
        ]
    );
    assert_eq!(
        positions(&t),
        expect(&[("a.parquet", &[1]), ("compacted.parquet", &[0])])
    );
    assert_eq!(r.data_files_scanned, 2);
}

#[tokio::test]
async fn non_parquet_file_in_scope_is_unresolved() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let mut orc = data(p, "f.parquet", 1, &[Some(1)], None);
    orc.format = FileFormat::Orc;
    let del = id_delete(p, "del.parquet", 2, &[Some(1)]);
    let mut t = latest(base_schema(), vec![orc], vec![del]);
    let r = resolve(&mut t).await;
    assert_eq!(r.unresolved.len(), 1);
    assert!(has_blocker(&t));
    assert!(matches!(t.commits[0].deletes[0], DeleteChange::Equality { .. }));
}

#[tokio::test]
async fn delete_record_count_mismatch_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let f = data(p, "f.parquet", 1, &[Some(1)], None);
    let del = write(
        p,
        "del.parquet",
        vec![col("id", A::Int64, Some(1))],
        vec![ids(&[Some(1)])],
    );
    let mut t = latest(
        base_schema(),
        vec![f],
        vec![eq_delete(del, 5, &[1], 2, PartitionScope::Global)],
    );
    let e = resolve_equality_deletes(&Storage::local(), &mut t, &EqualityOptions::default())
        .await
        .unwrap_err();
    assert!(e.to_string().contains("record_count"), "{e}");
}

#[tokio::test]
async fn only_key_column_chunks_are_fetched() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let n = 2_000usize;
    // A 1 KiB incompressible-ish payload per row next to the key.
    let payload: Vec<String> = (0..n)
        .map(|i| {
            let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            (0..128)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    format!("{:08x}", x as u32)
                })
                .collect()
        })
        .collect();
    let id: Vec<Option<i64>> = (0..n as i64).map(Some).collect();
    let f = data_from(
        write(
            p,
            "wide.parquet",
            vec![col("id", A::Int64, Some(1)), col("cat", A::Utf8, Some(2))],
            vec![ids(&id), Arc::new(StringArray::from(payload))],
        ),
        n as u64,
        1,
    );
    let size = f.size;
    assert!(size > 1_000_000, "{size}");
    let del = id_delete(p, "del.parquet", 2, &[Some(5), Some(1999)]);
    let mut t = latest(base_schema(), vec![f], vec![del]);
    let r = resolve(&mut t).await;
    assert_eq!(positions(&t), expect(&[("wide.parquet", &[5, 1999])]));
    assert!(r.bytes_read < size / 4, "read {} of {size} bytes", r.bytes_read);
}
