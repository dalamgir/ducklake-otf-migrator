//! Shared helpers: Hive-style layouts on local disk with Parquet written by
//! arrow, and locators that look like what dlm-discovery produces.
#![allow(dead_code)]

use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use dlm_discovery::{HiveColumn, props};
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::LoadOptions;
use dlm_model::table::{HivePartition, SourceFormat, TableLocator};
use dlm_model::value::Value;
use dlm_source_hive::{HiveLoad, HiveReader};
use dlm_storage::Storage;
use std::path::Path;
use std::sync::Arc;

pub fn i32s(v: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(v.to_vec()))
}
pub fn i64s(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}
pub fn f64s(v: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(v.to_vec()))
}
pub fn strs(v: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

/// Write one Parquet file with these columns (all nullable).
pub fn pq(path: &Path, cols: Vec<(&str, ArrayRef)>) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let batch = RecordBatch::try_from_iter(cols.into_iter().map(|(n, a)| (n.to_string(), a))).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

pub fn touch(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

pub fn url(p: &Path) -> ObjectUrl {
    ObjectUrl::parse(p.to_str().unwrap()).unwrap()
}

/// A locator as Glue/HMS discovery would build it.
pub fn catalog_locator(
    name: &str,
    root: &Path,
    cols: &[(&str, &str)],
    keys: &[(&str, &str)],
    partitions: Vec<(Vec<Value>, std::path::PathBuf)>,
) -> TableLocator {
    let mut l = TableLocator::new(TableIdent::new(["db"], name), SourceFormat::Hive, url(root));
    let hc = |c: &[(&str, &str)]| -> Vec<HiveColumn> { c.iter().map(|(n, t)| HiveColumn::new(*n, *t)).collect() };
    l.properties
        .insert(props::COLUMNS.into(), serde_json::to_string(&hc(cols)).unwrap());
    l.properties
        .insert(props::PARTITION_KEYS.into(), serde_json::to_string(&hc(keys)).unwrap());
    l.properties.insert(
        props::INPUT_FORMAT.into(),
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat".into(),
    );
    l.hive_partitions = Some(
        partitions
            .into_iter()
            .map(|(values, loc)| HivePartition {
                values,
                location: url(&loc),
                input_format: None,
            })
            .collect(),
    );
    l
}

/// A catalog-less locator (prefix scan).
pub fn bare_locator(name: &str, root: &Path) -> TableLocator {
    TableLocator::new(
        TableIdent::new(Vec::<String>::new(), name),
        SourceFormat::Hive,
        url(root),
    )
}

pub async fn load(l: &TableLocator) -> HiveLoad {
    HiveReader::new(Arc::new(Storage::local()))
        .load_with_footers(l, &LoadOptions::default())
        .await
        .unwrap()
}

pub fn date(s: &str) -> Value {
    Value::Date(dlm_discovery::hive_types::parse_date(s).unwrap())
}

/// The "orders" layout: three registered partitions (one with a NULL
/// region, one outside the table root), junk files, an unregistered
/// partition directory, and int32 → int64 drift on `id`. Returns the
/// catalog locator. Rows: 3 + 2 + 1 = 6.
pub fn orders_layout(base: &Path) -> TableLocator {
    let root = base.join("orders");
    let p1 = root.join("dt=2024-01-01/region=eu");
    let p2 = root.join("dt=2024-01-02/region=__HIVE_DEFAULT_PARTITION__");
    let p3 = base.join("archive/dt=2024-01-03/region=us");
    pq(
        &p1.join("part-0.parquet"),
        vec![
            ("id", i32s(&[1, 2, 3])),
            ("Name", strs(&["a", "b", "c"])),
            ("score", f64s(&[1.5, 2.5, 3.5])),
        ],
    );
    pq(
        &p2.join("part-0.parquet"),
        vec![
            ("id", i64s(&[4, 5])),
            ("Name", strs(&["d", "e"])),
            ("score", f64s(&[4.0, 5.0])),
        ],
    );
    // A file without `score` (added later in the catalog): fine.
    pq(
        &p3.join("part-0.parquet"),
        vec![("id", i64s(&[6])), ("Name", strs(&["f"]))],
    );
    // Junk.
    touch(&p1.join("_SUCCESS"), b"");
    touch(&p1.join(".part-0.parquet.crc"), b"crc");
    touch(&p1.join("empty.parquet"), b"");
    pq(&p1.join("_temporary/0/part-9.parquet"), vec![("id", i64s(&[99]))]);
    pq(
        &p2.join(".hive-staging_hive_2024/-ext-10000/000000_0"),
        vec![("id", i64s(&[98]))],
    );
    // A partition directory the catalog doesn't know: never listed.
    pq(
        &root.join("dt=2024-01-09/region=xx/part-0.parquet"),
        vec![("id", i64s(&[97]))],
    );
    catalog_locator(
        "orders",
        &root,
        &[("id", "bigint"), ("name", "string"), ("score", "double")],
        &[("dt", "date"), ("region", "string")],
        vec![
            (vec![date("2024-01-01"), Value::String("eu".into())], p1),
            (vec![date("2024-01-02"), Value::Null], p2),
            (vec![date("2024-01-03"), Value::String("us".into())], p3),
        ],
    )
}
