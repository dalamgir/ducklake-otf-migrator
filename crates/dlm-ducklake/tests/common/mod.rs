//! Shared test helpers: tiny Parquet files, plan builders, a stub delete
//! writer and per-backend catalog setup.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use dlm_ducklake::backend::SqlValue;
use dlm_ducklake::{ApplyOptions, CatalogConfig, CatalogConnection, bootstrap_with_ddl, prepare_catalog};
use dlm_model::caps::CatalogCaps;
use dlm_model::footer::{ColumnStats, FooterInfo};
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::plan::{
    DeleteWriter, MigrationPlan, PlanReport, PlannedColumn, PlannedDelete, PlannedFile, PlannedSnapshot, Route,
    TableChange, TableKey, TablePlan, WrittenDeleteFile,
};
use dlm_model::schema::{DataType, Field};
use dlm_model::spec::SpecVersion;
use dlm_model::table::{ColumnBinding, DataFile, FileFormat, PositionSource, SourceFormat, SpecId, TableLocator};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use parquet::basic::Compression;
use parquet::data_type::{ByteArray, ByteArrayType, Int32Type, Int64Type};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

// ---------------------------------------------------------------- Parquet

/// Values of one leaf column with explicit definition/repetition levels.
pub enum Leaf {
    I64(Vec<i64>),
    I32(Vec<i32>),
    Str(Vec<String>),
}

pub struct LeafCol {
    pub values: Leaf,
    pub def: Option<Vec<i16>>,
    pub rep: Option<Vec<i16>>,
}

pub fn flat(values: Leaf) -> LeafCol {
    LeafCol {
        values,
        def: None,
        rep: None,
    }
}

pub fn leveled(values: Leaf, def: Vec<i16>, rep: Option<Vec<i16>>) -> LeafCol {
    LeafCol {
        values,
        def: Some(def),
        rep,
    }
}

/// Write a one-row-group Parquet file and return its footer facts. The
/// footer size is the Thrift metadata length from the file tail (the value
/// DuckDB's reader accepts as `footer_size`).
pub fn write_parquet(path: &Path, schema: &str, num_rows: u64, cols: Vec<LeafCol>) -> FooterInfo {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(parse_message_type(schema).expect("schema"));
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build(),
    );
    let file = std::fs::File::create(path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut cols = cols.into_iter();
    while let Some(mut col) = rg.next_column().unwrap() {
        let c = cols.next().expect("a value set per leaf column");
        let def = c.def.as_deref();
        let rep = c.rep.as_deref();
        match c.values {
            Leaf::I64(v) => {
                col.typed::<Int64Type>().write_batch(&v, def, rep).unwrap();
            }
            Leaf::I32(v) => {
                col.typed::<Int32Type>().write_batch(&v, def, rep).unwrap();
            }
            Leaf::Str(v) => {
                let v: Vec<ByteArray> = v.into_iter().map(|s| ByteArray::from(s.into_bytes())).collect();
                col.typed::<ByteArrayType>().write_batch(&v, def, rep).unwrap();
            }
        }
        col.close().unwrap();
    }
    rg.close().unwrap();
    writer.close().unwrap();
    footer_info(path, num_rows)
}

pub fn footer_info(path: &Path, num_rows: u64) -> FooterInfo {
    let bytes = std::fs::read(path).unwrap();
    let n = bytes.len();
    assert_eq!(&bytes[n - 4..], b"PAR1");
    let footer_size = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as u64;
    FooterInfo {
        footer_size,
        file_size: n as u64,
        num_rows,
        row_group_count: 1,
        has_field_ids: true,
        columns: Vec::new(),
        created_by: None,
    }
}

/// A flat file `id INT64 = 1, name STRING = 2` (field ids optional).
pub fn simple_file(path: &Path, ids: &[i64], with_field_ids: bool) -> FooterInfo {
    let schema = if with_field_ids {
        "message schema { required int64 id = 1; optional binary name (STRING) = 2; }"
    } else {
        "message schema { required int64 id; optional binary name (STRING); }"
    };
    let names: Vec<String> = ids
        .iter()
        .map(|i| if i % 2 == 0 { "even" } else { "odd" }.to_string())
        .collect();
    write_parquet(
        path,
        schema,
        ids.len() as u64,
        vec![
            flat(Leaf::I64(ids.to_vec())),
            leveled(Leaf::Str(names), vec![1; ids.len()], None),
        ],
    )
}

/// Two rows of `id INT64=1, s STRUCT(a INT32=5, b VARCHAR=6)=2,
/// l LIST(INT64=7)=3, m MAP(VARCHAR=8, INT64=9)=4`:
/// `(1, {10,'x'}, [1,2], {k:1})` and `(2, {20,'y'}, [3], {j:2})`.
pub fn write_nested_file(path: &Path) -> FooterInfo {
    write_parquet(
        path,
        "message schema {
            required int64 id = 1;
            optional group s = 2 { optional int32 a = 5; optional binary b (STRING) = 6; }
            optional group l (LIST) = 3 { repeated group list { optional int64 element = 7; } }
            optional group m (MAP) = 4 { repeated group key_value { required binary key (STRING) = 8; optional int64 value = 9; } }
        }",
        2,
        vec![
            flat(Leaf::I64(vec![1, 2])),
            leveled(Leaf::I32(vec![10, 20]), vec![2, 2], None),
            leveled(Leaf::Str(vec!["x".into(), "y".into()]), vec![2, 2], None),
            leveled(Leaf::I64(vec![1, 2, 3]), vec![3, 3, 3], Some(vec![0, 1, 0])),
            leveled(Leaf::Str(vec!["k".into(), "j".into()]), vec![2, 2], Some(vec![0, 0])),
            leveled(Leaf::I64(vec![1, 2]), vec![3, 3], Some(vec![0, 0])),
        ],
    )
}

/// The planned columns matching [`write_nested_file`].
pub fn nested_columns() -> Vec<PlannedColumn> {
    let a = Field::new(5, "a", DataType::Int32, true);
    let b = Field::new(6, "b", DataType::String, true);
    let el = Field::new(7, "element", DataType::Int64, true);
    let k = Field::new(8, "key", DataType::String, false);
    let v = Field::new(9, "value", DataType::Int64, true);
    vec![
        col(1, "id", DataType::Int64),
        nested(
            2,
            "s",
            DataType::Struct { fields: vec![a, b] },
            vec![col(5, "a", DataType::Int32), col(6, "b", DataType::String)],
        ),
        nested(
            3,
            "l",
            DataType::List { element: Box::new(el) },
            vec![col(7, "element", DataType::Int64)],
        ),
        nested(
            4,
            "m",
            DataType::Map {
                key: Box::new(k),
                value: Box::new(v),
            },
            vec![col(8, "key", DataType::String), col(9, "value", DataType::Int64)],
        ),
    ]
}

// ---------------------------------------------------------------- plans

pub fn col(id: i64, name: &str, ty: DataType) -> PlannedColumn {
    PlannedColumn {
        column_id: id,
        name: name.into(),
        ty,
        nullable: true,
        initial_default: None,
        default_value: None,
        children: Vec::new(),
    }
}

pub fn nested(id: i64, name: &str, ty: DataType, children: Vec<PlannedColumn>) -> PlannedColumn {
    PlannedColumn {
        children,
        ..col(id, name, ty)
    }
}

pub fn url(p: &Path) -> ObjectUrl {
    ObjectUrl::parse(p.to_str().unwrap()).unwrap()
}

pub fn table_plan(key: u32, schema: &str, name: &str, root: &Path, columns: Vec<PlannedColumn>) -> TablePlan {
    let location = url(root);
    TablePlan {
        key: TableKey(key),
        source: TableLocator::new(TableIdent::new([schema], name), SourceFormat::Iceberg, location.clone()),
        source_format: SourceFormat::Iceberg,
        source_uuid: None,
        target_schema: schema.into(),
        target_table: name.into(),
        table_uuid: uuid::Uuid::new_v4(),
        path: location.as_dir(),
        columns,
        reserved_columns: Vec::new(),
        partition_specs: Vec::new(),
        name_maps: Vec::new(),
        route: Route::MetadataOnly,
        options: BTreeMap::new(),
        refs: Vec::new(),
        source_watermark: None,
    }
}

pub fn planned_file(path: &Path, footer: FooterInfo, stats: BTreeMap<i64, ColumnStats>) -> PlannedFile {
    PlannedFile {
        file: DataFile {
            key: url(path),
            format: FileFormat::Parquet,
            size: footer.file_size,
            record_count: footer.num_rows,
            spec: SpecId(0),
            partition: Vec::new(),
            binding: ColumnBinding::FieldIds,
            writer_schema: None,
            stats: None,
            etag: None,
            sequence_number: None,
        },
        footer: Some(footer),
        partition_spec: None,
        name_map: None,
        column_stats: stats,
    }
}

pub fn int_stats(count: u64, nulls: u64, min: i64, max: i64) -> ColumnStats {
    ColumnStats {
        value_count: Some(count),
        null_count: Some(nulls),
        nan_count: None,
        min: Some(Value::Int(min)),
        max: Some(Value::Int(max)),
        min_is_exact: None,
        max_is_exact: None,
        column_size_bytes: Some(10),
    }
}

pub fn str_stats(count: u64, min: &str, max: &str) -> ColumnStats {
    ColumnStats {
        value_count: Some(count),
        null_count: Some(0),
        nan_count: None,
        min: Some(Value::String(min.into())),
        max: Some(Value::String(max.into())),
        min_is_exact: Some(true),
        max_is_exact: Some(true),
        column_size_bytes: Some(10),
    }
}

pub fn change(table: u32, create: bool) -> TableChange {
    TableChange {
        table: TableKey(table),
        create_table: create,
        source_id: "s".into(),
        files_added: Vec::new(),
        files_ended: Vec::new(),
        deletes: Vec::new(),
        deletes_cleared: Vec::new(),
        columns: None,
    }
}

pub fn snapshot(ordinal: u64, millis: i64, changes: Vec<TableChange>) -> PlannedSnapshot {
    PlannedSnapshot {
        ordinal,
        committed_at: TimestampMicros::from_millis(millis),
        author: "alice".into(),
        commit_message: Some(format!("commit {ordinal}")),
        extra_info: serde_json::json!({"format": "iceberg", "source_id": ordinal.to_string()}),
        changes,
    }
}

pub fn positions(p: &[u64]) -> PositionSource {
    PositionSource::Materialized(dlm_model::table::PositionSet(p.iter().copied().collect()))
}

pub fn delete(target: &Path, p: &[u64], record_count: u64) -> PlannedDelete {
    PlannedDelete {
        target: url(target),
        sources: vec![positions(p)],
        expected_cardinality: Some(p.len() as u64),
        target_record_count: record_count,
    }
}

pub fn plan(data_path: &Path, tables: Vec<TablePlan>, snapshots: Vec<PlannedSnapshot>) -> MigrationPlan {
    MigrationPlan {
        plan_id: uuid::Uuid::new_v4(),
        created_at: TimestampMicros::now(),
        tool_version: "test".into(),
        catalog_options: Default::default(),
        spec: SpecVersion::V1_1,
        caps: CatalogCaps::default(),
        data_path: url(data_path).as_dir(),
        tables,
        snapshots,
        report: PlanReport::default(),
    }
}

// ---------------------------------------------------------------- deletes

/// Writes a DuckLake position-delete file: `file_path VARCHAR, pos BIGINT`,
/// sorted by pos (the layout `ducklake_delete_file` points at).
pub struct StubDeleteWriter;

#[async_trait]
impl DeleteWriter for StubDeleteWriter {
    async fn write(
        &self,
        table: &TablePlan,
        delete: &PlannedDelete,
        resolved_target_path: &str,
        out_dir: &ObjectUrl,
    ) -> Result<WrittenDeleteFile> {
        let mut set = roaring::RoaringTreemap::new();
        for s in &delete.sources {
            match s {
                PositionSource::Materialized(p) => set |= &p.0,
                other => return Err(DlmError::Unsupported(format!("stub writer: {other:?}"))),
            }
        }
        let pos: Vec<i64> = set.iter().map(|p| p as i64).collect();
        let dir = out_dir.to_file_path().expect("local out_dir");
        let name = format!("{}-{}.parquet", table.target_table, uuid::Uuid::new_v4());
        let path = dir.join(name);
        let paths = vec![resolved_target_path.to_string(); pos.len()];
        let footer = write_parquet(
            &path,
            "message schema { required binary file_path (STRING); required int64 pos; }",
            pos.len() as u64,
            vec![flat(Leaf::Str(paths)), flat(Leaf::I64(pos.clone()))],
        );
        Ok(WrittenDeleteFile {
            target: delete.target.clone(),
            path: url(&path),
            format: "parquet".into(),
            delete_count: pos.len() as u64,
            file_size: footer.file_size,
            footer_size: Some(footer.footer_size),
        })
    }
}

// ---------------------------------------------------------------- catalogs

pub enum Backend {
    Sqlite,
    Postgres,
}

/// A fresh catalog: SQLite file in `dir`, or a new metadata schema in the
/// `DLM_TEST_PG` database. `None` when Postgres is asked for but unset.
pub async fn fresh_catalog(backend: Backend, dir: &Path, data_path: &Path) -> Option<CatalogConfig> {
    let config = match backend {
        Backend::Sqlite => {
            let p = dir.join("catalog.sqlite");
            CatalogConfig::parse(&format!("sqlite:{}", p.display()), None).unwrap()
        }
        Backend::Postgres => {
            let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
                eprintln!("note: DLM_TEST_PG is unset; skipping the Postgres variant");
                return None;
            };
            let schema = format!("t_{}", uuid::Uuid::new_v4().simple());
            CatalogConfig::parse(&format!("postgres:{dsn}"), Some(&schema)).unwrap()
        }
    };
    bootstrap_with_ddl(&config, data_path.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    Some(config)
}

pub fn opts() -> ApplyOptions {
    ApplyOptions::default()
}

/// Run a query and render each row as strings (`NULL` for nulls).
pub async fn rows(conn: &mut CatalogConnection, sql: &str) -> Vec<Vec<String>> {
    conn.backend_mut()
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| match v {
                    SqlValue::Null => "NULL".to_string(),
                    SqlValue::Int(i) => i.to_string(),
                    SqlValue::Bool(b) => b.to_string(),
                    SqlValue::Text(t) => t,
                })
                .collect()
        })
        .collect()
}

pub async fn scalar(conn: &mut CatalogConnection, sql: &str) -> String {
    rows(conn, sql).await.remove(0).remove(0)
}

pub fn tmp() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("lake");
    let src = dir.path().join("src");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&src).unwrap();
    (dir, data, src)
}
