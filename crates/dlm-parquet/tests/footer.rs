//! Footer reads against files written by parquet-rs (ArrowWriter and the
//! low-level SerializedFileWriter) on the local filesystem.

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, MapFieldNames, StringBuilder};
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use dlm_model::footer::{FooterColumn, FooterInfo};
use dlm_model::ids::ObjectUrl;
use dlm_model::value::Value;
use dlm_parquet::{FOOTER_PREFETCH, footer_stream, read_footer, read_footers};
use dlm_storage::Storage;
use futures_util::StreamExt;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType};
use parquet::data_type::{
    ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int32Type as PqInt32, Int64Type, Int96,
    Int96Type,
};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

fn field(name: &str, dt: DataType, nullable: bool, id: Option<i32>) -> Field {
    let f = Field::new(name, dt, nullable);
    match id {
        Some(id) => f.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])),
        None => f,
    }
}

fn write_batches(path: &Path, batches: &[RecordBatch], props: WriterProperties) {
    let file = std::fs::File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(file, batches[0].schema(), Some(props)).unwrap();
    for b in batches {
        w.write(b).unwrap();
        w.flush().unwrap();
    }
    w.close().unwrap();
}

async fn footer(path: &Path) -> FooterInfo {
    let s = Storage::local();
    let url = ObjectUrl::parse(path.to_str().unwrap()).unwrap();
    let a = read_footer(&s, &url, None).await.unwrap();
    let size = std::fs::metadata(path).unwrap().len();
    let b = read_footer(&s, &url, Some(size)).await.unwrap();
    assert_eq!(a, b, "known-size and suffix reads disagree");
    assert_eq!(a.file_size, size);
    a
}

fn col<'a>(f: &'a FooterInfo, path: &[&str]) -> &'a FooterColumn {
    f.columns.iter().find(|c| c.path == path).unwrap_or_else(|| {
        panic!(
            "no column {path:?} in {:?}",
            f.columns.iter().map(|c| &c.path).collect::<Vec<_>>()
        )
    })
}

fn nested_batch(with_ids: bool) -> RecordBatch {
    let id = |n: i32| with_ids.then_some(n);
    // struct s { a: int32 (3), b: utf8 (4) } (2)
    let s_fields = vec![
        field("a", DataType::Int32, true, id(3)),
        field("b", DataType::Utf8, true, id(4)),
    ];
    let s = StructArray::try_new(
        s_fields.clone().into(),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None, Some(7)])),
            Arc::new(StringArray::from(vec![Some("x"), Some("y"), None])),
        ],
        None,
    )
    .unwrap();
    // list<int32> l (5), element (6)
    let mut lb =
        ListBuilder::new(Int32Builder::new()).with_field(Arc::new(field("element", DataType::Int32, true, id(6))));
    lb.append_value([Some(10), Some(-4)]);
    lb.append_null();
    lb.append_value([Some(99), None]);
    let l = lb.finish();
    // map<utf8, int32> m (7), key (8), value (9)
    let names = MapFieldNames {
        entry: "key_value".into(),
        key: "key".into(),
        value: "value".into(),
    };
    let mut mb = MapBuilder::new(Some(names), StringBuilder::new(), Int32Builder::new())
        .with_keys_field(Arc::new(field("key", DataType::Utf8, false, id(8))))
        .with_values_field(Arc::new(field("value", DataType::Int32, true, id(9))));
    mb.keys().append_value("k1");
    mb.values().append_value(1);
    mb.append(true).unwrap();
    mb.append(true).unwrap();
    mb.keys().append_value("k0");
    mb.values().append_null();
    mb.keys().append_value("k2");
    mb.values().append_value(3);
    mb.append(true).unwrap();
    let m = mb.finish();
    let schema = Schema::new(vec![
        field("id", DataType::Int64, false, id(1)),
        field("s", s.data_type().clone(), true, id(2)),
        field("l", l.data_type().clone(), true, id(5)),
        field("m", m.data_type().clone(), true, id(7)),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(s),
            Arc::new(l),
            Arc::new(m),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn nested_with_field_ids() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("nested.parquet");
    write_batches(&p, &[nested_batch(true)], WriterProperties::builder().build());
    let f = footer(&p).await;
    assert!(f.has_field_ids);
    assert_eq!(f.num_rows, 3);
    assert_eq!(f.row_group_count, 1);
    assert!(f.created_by.as_deref().unwrap().starts_with("parquet-rs"));
    let paths: Vec<Vec<&str>> = f
        .columns
        .iter()
        .map(|c| c.path.iter().map(String::as_str).collect())
        .collect();
    assert_eq!(
        paths,
        vec![
            vec!["id"],
            vec!["s", "a"],
            vec!["s", "b"],
            vec!["l", "list", "element"],
            vec!["m", "key_value", "key"],
            vec!["m", "key_value", "value"],
        ]
    );
    let el = col(&f, &["l", "list", "element"]);
    assert_eq!(el.field_id, Some(6));
    assert_eq!(el.path_field_ids, vec![Some(5), None, Some(6)]);
    assert_eq!(el.stats.min, Some(Value::Int(-4)));
    assert_eq!(el.stats.max, Some(Value::Int(99)));
    // Leaf slots: [10,-4], null list, [99,null] = 5 values, 2 nulls.
    assert_eq!(el.stats.value_count, Some(5));
    assert_eq!(el.stats.null_count, Some(2));
    let v = col(&f, &["m", "key_value", "value"]);
    assert_eq!(v.path_field_ids, vec![Some(7), None, Some(9)]);
    let k = col(&f, &["m", "key_value", "key"]);
    assert_eq!(k.stats.min, Some(Value::String("k0".into())));
    assert_eq!(k.stats.max, Some(Value::String("k2".into())));
    assert_eq!(k.logical_type.as_deref(), Some("STRING"));
    assert_eq!(k.stats.min_is_exact, Some(true));
    let a = col(&f, &["s", "a"]);
    assert_eq!(
        (a.field_id, a.path_field_ids.clone()),
        (Some(3), vec![Some(2), Some(3)])
    );
    assert_eq!(a.physical_type, "INT32");
    assert_eq!(a.stats.null_count, Some(1));
    assert!(f.footer_size > 0 && f.footer_size < f.file_size);
    assert!(a.stats.column_size_bytes.unwrap() > 0);
}

#[tokio::test]
async fn nested_without_field_ids() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("noids.parquet");
    write_batches(&p, &[nested_batch(false)], WriterProperties::builder().build());
    let f = footer(&p).await;
    assert!(!f.has_field_ids);
    assert!(
        f.columns
            .iter()
            .all(|c| c.field_id.is_none() && c.path_field_ids.iter().all(Option::is_none))
    );
}

#[tokio::test]
async fn partial_field_ids_are_not_has_field_ids() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("partial.parquet");
    let schema = Schema::new(vec![
        field("a", DataType::Int32, false, Some(1)),
        field("b", DataType::Int32, false, None),
    ]);
    let b = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(Int32Array::from(vec![1])), Arc::new(Int32Array::from(vec![2]))],
    )
    .unwrap();
    write_batches(&p, &[b], WriterProperties::builder().build());
    let f = footer(&p).await;
    assert!(!f.has_field_ids);
    assert_eq!(f.columns[0].field_id, Some(1));
}

#[tokio::test]
async fn decimals_of_each_width() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("dec.parquet");
    let d9 = Decimal128Array::from(vec![12345, -99999, 0])
        .with_precision_and_scale(9, 2)
        .unwrap();
    let d18 = Decimal128Array::from(vec![123456789012345678, -5, 1])
        .with_precision_and_scale(18, 4)
        .unwrap();
    let d38 = Decimal128Array::from(vec![i128::MAX / 10, -(10i128.pow(37)), 7])
        .with_precision_and_scale(38, 0)
        .unwrap();
    let schema = Schema::new(vec![
        field("d9", d9.data_type().clone(), false, Some(1)),
        field("d18", d18.data_type().clone(), false, Some(2)),
        field("d38", d38.data_type().clone(), false, Some(3)),
    ]);
    let b = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(d9), Arc::new(d18), Arc::new(d38)]).unwrap();
    write_batches(&p, &[b], WriterProperties::builder().build());
    let f = footer(&p).await;
    let c = col(&f, &["d9"]);
    assert_eq!(
        (c.physical_type.as_str(), c.logical_type.as_deref()),
        ("INT32", Some("DECIMAL(9,2)"))
    );
    assert_eq!(
        (c.stats.min.clone(), c.stats.max.clone()),
        (Some(Value::Decimal(-99999)), Some(Value::Decimal(12345)))
    );
    let c = col(&f, &["d18"]);
    assert_eq!(c.physical_type, "INT64");
    assert_eq!(c.stats.max, Some(Value::Decimal(123456789012345678)));
    let c = col(&f, &["d38"]);
    assert_eq!(c.physical_type, "FIXED_LEN_BYTE_ARRAY");
    assert_eq!(c.stats.min, Some(Value::Decimal(-(10i128.pow(37)))));
    assert_eq!(c.stats.max, Some(Value::Decimal(i128::MAX / 10)));
    assert_eq!(c.stats.min_is_exact, Some(true));
}

#[tokio::test]
async fn timestamps_dates_times_and_unsigned() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("ts.parquet");
    let utc: Option<Arc<str>> = Some("UTC".into());
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("ms", Arc::new(TimestampMillisecondArray::from(vec![1_000, -2_000]))),
        (
            "ms_tz",
            Arc::new(TimestampMillisecondArray::from(vec![1_000, 5]).with_timezone_opt(utc.clone())),
        ),
        ("us", Arc::new(TimestampMicrosecondArray::from(vec![7, 8]))),
        (
            "us_tz",
            Arc::new(TimestampMicrosecondArray::from(vec![7, 9]).with_timezone_opt(utc.clone())),
        ),
        ("ns", Arc::new(TimestampNanosecondArray::from(vec![1_500, 2_500]))),
        (
            "ns_tz",
            Arc::new(TimestampNanosecondArray::from(vec![1, 2]).with_timezone_opt(utc.clone())),
        ),
        ("date", Arc::new(Date32Array::from(vec![19000, -1]))),
        ("t_ms", Arc::new(Time32MillisecondArray::from(vec![1_000, 2_000]))),
        ("t_us", Arc::new(Time64MicrosecondArray::from(vec![3, 4]))),
        ("t_ns", Arc::new(Time64NanosecondArray::from(vec![1_001, 5_999]))),
        ("u8", Arc::new(UInt8Array::from(vec![200, 3]))),
        ("u32", Arc::new(UInt32Array::from(vec![u32::MAX, 1]))),
        ("u64", Arc::new(UInt64Array::from(vec![u64::MAX, 1]))),
        ("i8", Arc::new(Int8Array::from(vec![-128, 1]))),
        ("f", Arc::new(Float32Array::from(vec![f32::NAN, 1.5, -2.5]).slice(0, 2))),
        ("d", Arc::new(Float64Array::from(vec![0.0, 3.25]))),
        ("bool", Arc::new(BooleanArray::from(vec![false, true]))),
        ("bin", Arc::new(BinaryArray::from(vec![&b"\x00\xff"[..], &b"\x01"[..]]))),
    ];
    let schema = Schema::new(
        cols.iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), false))
            .collect::<Vec<_>>(),
    );
    let b = RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    write_batches(&p, &[b], WriterProperties::builder().build());
    let f = footer(&p).await;
    let mm = |n: &str| {
        let c = col(&f, &[n]);
        (c.stats.min.clone().unwrap(), c.stats.max.clone().unwrap())
    };
    assert_eq!(mm("ms"), (Value::Timestamp(-2_000_000), Value::Timestamp(1_000_000)));
    assert_eq!(
        col(&f, &["ms"]).logical_type.as_deref(),
        Some("TIMESTAMP(MILLIS,false)")
    );
    assert_eq!(mm("ms_tz"), (Value::TimestampTz(5_000), Value::TimestampTz(1_000_000)));
    assert_eq!(
        col(&f, &["ms_tz"]).logical_type.as_deref(),
        Some("TIMESTAMP(MILLIS,true)")
    );
    assert_eq!(mm("us"), (Value::Timestamp(7), Value::Timestamp(8)));
    assert_eq!(mm("us_tz"), (Value::TimestampTz(7), Value::TimestampTz(9)));
    assert_eq!(mm("ns"), (Value::TimestampNanos(1_500), Value::TimestampNanos(2_500)));
    assert_eq!(mm("ns_tz"), (Value::TimestampNanos(1), Value::TimestampNanos(2)));
    assert_eq!(
        col(&f, &["ns_tz"]).logical_type.as_deref(),
        Some("TIMESTAMP(NANOS,true)")
    );
    assert_eq!(mm("date"), (Value::Date(-1), Value::Date(19000)));
    assert_eq!(mm("t_ms"), (Value::Time(1_000_000), Value::Time(2_000_000)));
    assert_eq!(mm("t_us"), (Value::Time(3), Value::Time(4)));
    // 1001 ns floors to 1 µs, 5999 ns ceils to 6 µs; both inexact.
    assert_eq!(mm("t_ns"), (Value::Time(1), Value::Time(6)));
    let tns = col(&f, &["t_ns"]);
    assert_eq!(
        (tns.stats.min_is_exact, tns.stats.max_is_exact),
        (Some(false), Some(false))
    );
    assert_eq!(mm("u8"), (Value::Int(3), Value::Int(200)));
    assert_eq!(col(&f, &["u8"]).logical_type.as_deref(), Some("INT(8,false)"));
    assert_eq!(mm("u32"), (Value::Int(1), Value::Int(u32::MAX as i64)));
    assert_eq!(mm("u64"), (Value::Int(1), Value::UInt(u64::MAX)));
    assert_eq!(mm("i8"), (Value::Int(-128), Value::Int(1)));
    // NaN is not part of min/max.
    assert_eq!(mm("f"), (Value::Float32(1.5), Value::Float32(1.5)));
    // A +0.0 min reads as -0.0 (parquet.thrift ColumnOrder rules).
    assert_eq!(mm("d"), (Value::Float64(-0.0), Value::Float64(3.25)));
    assert_eq!(mm("bool"), (Value::Boolean(false), Value::Boolean(true)));
    assert_eq!(mm("bin"), (Value::Binary(vec![0, 255]), Value::Binary(vec![1])));
    assert_eq!(col(&f, &["bin"]).logical_type, None);
}

#[tokio::test]
async fn truncated_string_stats_are_inexact() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("trunc.parquet");
    let long = StringArray::from(vec!["aaaaaaaaaaZ", "zzzzzzzzzz", "mmm"]);
    let short = StringArray::from(vec!["ab", "cd", "ef"]);
    let schema = Schema::new(vec![
        Field::new("long", DataType::Utf8, false),
        Field::new("short", DataType::Utf8, false),
    ]);
    let b = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(long), Arc::new(short)]).unwrap();
    let props = WriterProperties::builder()
        .set_statistics_truncate_length(Some(4))
        .build();
    write_batches(&p, &[b], props);
    let f = footer(&p).await;
    let l = col(&f, &["long"]);
    assert_eq!(l.stats.min, Some(Value::String("aaaa".into())));
    assert_eq!(l.stats.max, Some(Value::String("zzz{".into())));
    assert_eq!((l.stats.min_is_exact, l.stats.max_is_exact), (Some(false), Some(false)));
    let s = col(&f, &["short"]);
    assert_eq!((s.stats.min_is_exact, s.stats.max_is_exact), (Some(true), Some(true)));
    assert_eq!(s.stats.max, Some(Value::String("ef".into())));
}

#[tokio::test]
async fn multiple_row_groups_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("rgs.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let batch = |x: Vec<Option<i32>>, s: Vec<Option<&str>>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(x)), Arc::new(StringArray::from(s))],
        )
        .unwrap()
    };
    let batches = vec![
        batch(vec![Some(5), None, Some(9)], vec![Some("m"), Some("n"), None]),
        batch(vec![Some(-3), Some(4), None], vec![None, None, None]),
        batch(
            vec![Some(100), Some(0), Some(1)],
            vec![Some("a"), Some("zz"), Some("b")],
        ),
    ];
    write_batches(&p, &batches, WriterProperties::builder().build());
    let f = footer(&p).await;
    assert_eq!(f.row_group_count, 3);
    assert_eq!(f.num_rows, 9);
    let x = col(&f, &["x"]);
    assert_eq!(
        (x.stats.min.clone(), x.stats.max.clone()),
        (Some(Value::Int(-3)), Some(Value::Int(100)))
    );
    assert_eq!(x.stats.null_count, Some(2));
    assert_eq!(x.stats.value_count, Some(9));
    let s = col(&f, &["s"]);
    // The all-null row group contributes no bound and doesn't poison the others.
    assert_eq!(
        (s.stats.min.clone(), s.stats.max.clone()),
        (Some(Value::String("a".into())), Some(Value::String("zz".into())))
    );
    assert_eq!(s.stats.null_count, Some(4));
}

#[tokio::test]
async fn file_without_stats() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("nostats.parquet");
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
    let b = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int32Array::from(vec![Some(1), None]))]).unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    write_batches(&p, &[b], props);
    let f = footer(&p).await;
    let x = &f.columns[0];
    assert_eq!(x.stats.min, None);
    assert_eq!(x.stats.max, None);
    assert_eq!(x.stats.null_count, None);
    assert_eq!(x.stats.min_is_exact, None);
    assert_eq!(x.stats.value_count, Some(2));
    assert!(x.stats.column_size_bytes.is_some());
}

#[tokio::test]
async fn footer_larger_than_prefetch() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("wide.parquet");
    let n = 1200;
    let fields: Vec<Field> = (0..n)
        .map(|i| {
            field(
                &format!("a_rather_long_column_name_to_inflate_the_footer_{i:05}"),
                DataType::Int32,
                false,
                Some(i + 1),
            )
        })
        .collect();
    let arrays: Vec<ArrayRef> = (0..n)
        .map(|i| Arc::new(Int32Array::from(vec![i, i * 2])) as ArrayRef)
        .collect();
    let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    write_batches(&p, &[b], WriterProperties::builder().build());
    let f = footer(&p).await;
    assert!(f.footer_size > FOOTER_PREFETCH, "footer only {} bytes", f.footer_size);
    assert_eq!(f.columns.len(), n as usize);
    assert!(f.has_field_ids);
    let last = &f.columns[n as usize - 1];
    assert_eq!(last.field_id, Some(n));
    assert_eq!(last.stats.max, Some(Value::Int(i64::from((n - 1) * 2))));
}

fn prim(name: &str, t: PhysicalType) -> parquet::schema::types::PrimitiveTypeBuilder<'_> {
    Type::primitive_type_builder(name, t).with_repetition(Repetition::REQUIRED)
}

fn write_low_level(
    path: &Path,
    schema: Type,
    write: impl FnOnce(&mut parquet::file::writer::SerializedRowGroupWriter<'_, std::fs::File>),
) {
    let file = std::fs::File::create(path).unwrap();
    let mut w =
        SerializedFileWriter::new(file, Arc::new(schema), Arc::new(WriterProperties::builder().build())).unwrap();
    let mut rg = w.next_row_group().unwrap();
    write(&mut rg);
    rg.close().unwrap();
    w.close().unwrap();
}

#[tokio::test]
async fn int96_legacy_and_byte_array_decimal() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("legacy.parquet");
    let schema = Type::group_type_builder("schema")
        .with_fields(vec![
            Arc::new(prim("t96", PhysicalType::INT96).build().unwrap()),
            Arc::new(
                prim("s", PhysicalType::BYTE_ARRAY)
                    .with_converted_type(ConvertedType::UTF8)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                prim("ts", PhysicalType::INT64)
                    .with_converted_type(ConvertedType::TIMESTAMP_MILLIS)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                prim("dec", PhysicalType::INT32)
                    .with_converted_type(ConvertedType::DECIMAL)
                    .with_precision(9)
                    .with_scale(2)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                prim("date", PhysicalType::INT32)
                    .with_converted_type(ConvertedType::DATE)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                prim("bdec", PhysicalType::BYTE_ARRAY)
                    .with_logical_type(Some(LogicalType::Decimal {
                        scale: 1,
                        precision: 30,
                    }))
                    .with_precision(30)
                    .with_scale(1)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                prim("uuid", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                    .with_length(16)
                    .with_logical_type(Some(LogicalType::Uuid))
                    .build()
                    .unwrap(),
            ),
        ])
        .build()
        .unwrap();
    write_low_level(&p, schema, |rg| {
        let mut c = rg.next_column().unwrap().unwrap();
        let mut a = Int96::new();
        a.set_data(0, 0, 2_440_589); // 1970-01-02
        let mut b = Int96::new();
        b.set_data(0, 0, 2_440_588);
        c.typed::<Int96Type>().write_batch(&[a, b], None, None).unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        c.typed::<ByteArrayType>()
            .write_batch(&[ByteArray::from("héllo"), ByteArray::from("abc")], None, None)
            .unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        c.typed::<Int64Type>().write_batch(&[1_000, 3], None, None).unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        c.typed::<PqInt32>().write_batch(&[-150, 99], None, None).unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        c.typed::<PqInt32>().write_batch(&[10, 20], None, None).unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        // -200 twice: parquet-rs writes BYTE_ARRAY decimal stats only to the
        // deprecated min/max fields (signed sort order), usable when min == max.
        let v = ByteArray::from(vec![0xffu8, 0x38]);
        c.typed::<ByteArrayType>()
            .write_batch(&[v.clone(), v], None, None)
            .unwrap();
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        let u1 = FixedLenByteArray::from(vec![0u8; 16]);
        let u2 = FixedLenByteArray::from(vec![0xab; 16]);
        c.typed::<FixedLenByteArrayType>()
            .write_batch(&[u1, u2], None, None)
            .unwrap();
        c.close().unwrap();
    });
    let f = footer(&p).await;
    let t = col(&f, &["t96"]);
    assert_eq!(t.physical_type, "INT96");
    // INT96 has no defined order under TYPE_ORDER: bounds ignored, counts kept.
    assert_eq!((t.stats.min.clone(), t.stats.max.clone()), (None, None));
    assert_eq!(t.stats.value_count, Some(2));
    let s = col(&f, &["s"]);
    assert_eq!(s.logical_type.as_deref(), Some("UTF8"));
    assert_eq!(s.stats.max, Some(Value::String("héllo".into())));
    let ts = col(&f, &["ts"]);
    assert_eq!(ts.logical_type.as_deref(), Some("TIMESTAMP_MILLIS"));
    // Legacy TIMESTAMP_MILLIS is UTC-adjusted.
    assert_eq!(ts.stats.min, Some(Value::TimestampTz(3_000)));
    let d = col(&f, &["dec"]);
    assert_eq!(d.logical_type.as_deref(), Some("DECIMAL(9,2)"));
    assert_eq!(d.stats.min, Some(Value::Decimal(-150)));
    assert_eq!(col(&f, &["date"]).stats.max, Some(Value::Date(20)));
    let bd = col(&f, &["bdec"]);
    assert_eq!(bd.physical_type, "BYTE_ARRAY");
    assert_eq!(bd.stats.min, Some(Value::Decimal(-200)));
    assert_eq!(bd.stats.max, Some(Value::Decimal(-200)));
    let u = col(&f, &["uuid"]);
    assert_eq!(u.stats.min, Some(Value::Uuid([0; 16])));
    assert_eq!(u.stats.max, Some(Value::Uuid([0xab; 16])));
}

#[tokio::test]
async fn bulk_reads_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let s = Storage::local();
    let mut urls = Vec::new();
    for i in 0..5 {
        let p = dir.path().join(format!("f{i}.parquet"));
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
        let b = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![i; (i + 1) as usize]))],
        )
        .unwrap();
        write_batches(&p, &[b], WriterProperties::builder().build());
        urls.push(ObjectUrl::parse(p.to_str().unwrap()).unwrap());
    }
    let junk = dir.path().join("junk.parquet");
    std::fs::write(&junk, b"definitely not parquet at all").unwrap();
    urls.push(ObjectUrl::parse(junk.to_str().unwrap()).unwrap());
    let tiny = dir.path().join("tiny.parquet");
    std::fs::write(&tiny, b"PAR1").unwrap();
    urls.push(ObjectUrl::parse(tiny.to_str().unwrap()).unwrap());
    urls.push(ObjectUrl::parse(dir.path().join("missing.parquet").to_str().unwrap()).unwrap());

    let res = read_footers(&s, &urls, 3).await;
    assert_eq!(res.len(), 8);
    for (i, (u, r)) in res.iter().enumerate().take(5) {
        assert_eq!(u, &urls[i]);
        assert_eq!(r.as_ref().unwrap().num_rows, i as u64 + 1);
    }
    assert!(matches!(res[5].1, Err(dlm_model::DlmError::InvalidSource(_))));
    assert!(matches!(res[6].1, Err(dlm_model::DlmError::InvalidSource(_))));
    assert!(matches!(res[7].1, Err(dlm_model::DlmError::Storage(_))));

    let mut streamed: Vec<_> = footer_stream(&s, urls.iter().take(5).map(|u| (u.clone(), None)), 2)
        .map(|(u, r)| (u, r.unwrap().num_rows))
        .collect()
        .await;
    streamed.sort_by_key(|(_, n)| *n);
    assert_eq!(
        streamed.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
}

#[tokio::test]
async fn encrypted_footer_is_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("enc.parquet");
    let mut bytes = b"PARE".to_vec();
    bytes.extend_from_slice(&[0u8; 32]);
    bytes.extend_from_slice(&10u32.to_le_bytes());
    bytes.extend_from_slice(b"PARE");
    std::fs::write(&p, bytes).unwrap();
    let s = Storage::local();
    let e = read_footer(&s, &ObjectUrl::parse(p.to_str().unwrap()).unwrap(), None)
        .await
        .unwrap_err();
    assert!(matches!(e, dlm_model::DlmError::Unsupported(_)), "{e}");
}

#[tokio::test]
async fn deprecated_byte_array_bounds_are_dropped_unless_equal() {
    // parquet-rs (column/writer/mod.rs `truncate_statistics`) passes the
    // signed-sort flag as `is_min_max_deprecated`, so a BYTE_ARRAY DECIMAL's
    // differing bounds land only in the deprecated fields. Those are bounds
    // under signed byte order for legacy writers, so we drop them.
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("bdec.parquet");
    let schema = Type::group_type_builder("schema")
        .with_fields(vec![Arc::new(
            prim("bdec", PhysicalType::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::Decimal {
                    scale: 0,
                    precision: 30,
                }))
                .with_precision(30)
                .with_scale(0)
                .build()
                .unwrap(),
        )])
        .build()
        .unwrap();
    write_low_level(&p, schema, |rg| {
        let mut c = rg.next_column().unwrap().unwrap();
        let big = 10i128.pow(25) + 1;
        c.typed::<ByteArrayType>()
            .write_batch(
                &[
                    ByteArray::from(big.to_be_bytes().to_vec()),
                    ByteArray::from(vec![0xffu8, 0x38]),
                ],
                None,
                None,
            )
            .unwrap();
        c.close().unwrap();
    });
    let f = footer(&p).await;
    let c = &f.columns[0];
    assert_eq!((c.stats.min.clone(), c.stats.max.clone()), (None, None));
    assert_eq!(c.stats.null_count, Some(0));
}
