//! Hand-built source tables and footers for unit tests (no I/O).

use crate::{PlannerInput, PlannerOptions};
use dlm_model::footer::{ColumnStats, FooterColumn, FooterInfo};
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::plan::{CatalogUsage, TargetFeatures};
use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, Schema, SchemaId};
use dlm_model::spec::SpecVersion;
use dlm_model::table::*;
use dlm_model::value::Value;
use std::collections::{BTreeMap, HashMap};

pub const NOW: TimestampMicros = TimestampMicros(1_765_000_000_000_000);

pub fn url(s: &str) -> ObjectUrl {
    ObjectUrl::parse(s).unwrap()
}

pub fn features() -> TargetFeatures {
    TargetFeatures {
        spec: SpecVersion::V1_1,
        partition_transforms: vec![
            Transform::Identity,
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour,
            Transform::Bucket(0),
        ],
        puffin_deletes: false,
        exactness_stats: true,
    }
}

pub fn schema(id: i64, fields: Vec<Field>) -> Schema {
    Schema {
        id: SchemaId(id),
        fields,
        id_source: FieldIdSource::Native,
    }
}

pub fn latest_commit(files: Vec<DataFile>, deletes: Vec<DeleteChange>) -> Commit {
    Commit {
        source_id: "8000".into(),
        parent: None,
        sequence_number: 7,
        committed_at: TimestampMicros(1_700_000_000_000_000),
        timestamp_source: TsSource::MigrationTime,
        schema: SchemaId(0),
        operation: OpKind::LatestState,
        files_added: files,
        files_removed: vec![],
        deletes,
        summary: BTreeMap::new(),
    }
}

/// `id BIGINT (1), name VARCHAR (2)`, unpartitioned spec 0, one empty
/// latest-state commit.
pub fn simple_table(name: &str) -> SourceTable {
    let mut schemas = BTreeMap::new();
    schemas.insert(
        SchemaId(0),
        schema(
            0,
            vec![
                Field::new(1, "id", DataType::Int64, false),
                Field::new(2, "name", DataType::String, true),
            ],
        ),
    );
    let mut specs = BTreeMap::new();
    specs.insert(SpecId(0), PartitionSpec::unpartitioned(0));
    SourceTable {
        locator: TableLocator::new(
            TableIdent::new(["db"], name),
            SourceFormat::Iceberg,
            url(&format!("s3://b/wh/{name}")),
        ),
        format_version: "2".into(),
        source_uuid: Some(format!("00000000-0000-0000-0000-{:0>12}", name.len())),
        current_schema: SchemaId(0),
        schemas,
        specs,
        default_spec: SpecId(0),
        commits: vec![latest_commit(vec![], vec![])],
        refs: vec![SourceRef {
            name: "main".into(),
            kind: RefKind::Main,
            source_id: "8000".into(),
            max_ref_age_ms: None,
        }],
        properties: BTreeMap::new(),
        fallback_name_map: None,
        blockers: vec![],
        dropped_history: vec![],
    }
}

/// Fields: 1 id; 2 s{3 x int, 4 y string}; 6 tags list<5 int>;
/// 9 m map<7 string, 8 bigint>; 10 pts list<12 struct{11 px, 13 py}>.
pub fn nested_table() -> SourceTable {
    let mut t = simple_table("nested");
    let f = |id, n: &str, ty| Field::new(id, n, ty, true);
    t.schemas.insert(
        SchemaId(0),
        schema(
            0,
            vec![
                f(1, "id", DataType::Int64),
                f(
                    2,
                    "s",
                    DataType::Struct {
                        fields: vec![f(3, "x", DataType::Int32), f(4, "y", DataType::String)],
                    },
                ),
                f(
                    6,
                    "tags",
                    DataType::List {
                        element: Box::new(f(5, "item", DataType::Int32)),
                    },
                ),
                f(
                    9,
                    "m",
                    DataType::Map {
                        key: Box::new(Field::new(7, "k", DataType::String, false)),
                        value: Box::new(f(8, "v", DataType::Int64)),
                    },
                ),
                f(
                    10,
                    "pts",
                    DataType::List {
                        element: Box::new(f(
                            12,
                            "element",
                            DataType::Struct {
                                fields: vec![f(11, "px", DataType::Float64), f(13, "py", DataType::Float64)],
                            },
                        )),
                    },
                ),
            ],
        ),
    );
    t
}

fn nme(name: &str, id: i64, children: Vec<NameMapEntry>) -> NameMapEntry {
    NameMapEntry {
        source_name: name.into(),
        field_id: FieldId(id),
        is_partition: false,
        children,
    }
}

pub fn nested_name_map() -> NameMap {
    NameMap {
        entries: vec![
            nme("ID", 1, vec![]),
            nme("s", 2, vec![nme("x", 3, vec![]), nme("y", 4, vec![])]),
            nme("tags", 6, vec![nme("element", 5, vec![])]),
            nme("m", 9, vec![nme("key", 7, vec![]), nme("value", 8, vec![])]),
            nme(
                "pts",
                10,
                vec![nme("element", 12, vec![nme("px", 11, vec![]), nme("py", 13, vec![])])],
            ),
        ],
    }
}

pub fn simple_name_map(id_name: &str) -> NameMap {
    NameMap {
        entries: vec![nme(id_name, 1, vec![]), nme("name", 2, vec![])],
    }
}

pub fn data_file(key: &str, rows: u64) -> DataFile {
    DataFile {
        key: url(key),
        format: FileFormat::Parquet,
        size: 1000 + rows,
        record_count: rows,
        spec: SpecId(0),
        partition: vec![],
        binding: ColumnBinding::FieldIds,
        writer_schema: None,
        stats: None,
        etag: None,
        sequence_number: None,
    }
}

pub fn footer_col(path: Vec<String>, field_id: Option<i32>) -> FooterColumn {
    FooterColumn {
        path_field_ids: vec![None; path.len()],
        path,
        field_id,
        physical_type: "INT64".into(),
        logical_type: None,
        stats: ColumnStats::default(),
    }
}

pub fn footer_col_stats(path: Vec<String>, field_id: Option<i32>, nulls: u64, min: Value, max: Value) -> FooterColumn {
    let mut c = footer_col(path, field_id);
    c.stats = ColumnStats {
        value_count: Some(10),
        null_count: Some(nulls),
        nan_count: None,
        min: Some(min),
        max: Some(max),
        min_is_exact: Some(true),
        max_is_exact: Some(true),
        column_size_bytes: Some(64),
    };
    c
}

/// A footer matching the file; columns for `id` (1) and `name` (2).
pub fn footer_for(f: &DataFile, has_field_ids: bool) -> FooterInfo {
    let (a, b) = if has_field_ids {
        (Some(1), Some(2))
    } else {
        (None, None)
    };
    FooterInfo {
        footer_size: 100,
        file_size: f.size,
        num_rows: f.record_count,
        row_group_count: 1,
        has_field_ids,
        columns: vec![
            footer_col_stats(
                vec!["id".into()],
                a,
                0,
                Value::Int(1),
                Value::Int(f.record_count as i64),
            ),
            footer_col_stats(
                vec!["name".into()],
                b,
                1,
                Value::String("a".into()),
                Value::String("z".into()),
            ),
        ],
        created_by: Some("test".into()),
    }
}

/// Input with a footer for every live file.
pub fn input(table: SourceTable, schema_name: &str, table_name: &str) -> PlannerInput {
    let mut footers = HashMap::new();
    for c in &table.commits {
        for f in &c.files_added {
            let ids = !matches!(f.binding, ColumnBinding::ByName(_));
            footers.insert(f.key.clone(), footer_for(f, ids));
        }
    }
    PlannerInput {
        table,
        footers,
        target_schema: schema_name.into(),
        target_table: table_name.into(),
    }
}

pub fn opts() -> PlannerOptions {
    let mut o = PlannerOptions::new(url("s3://lake/data"), uuid::Uuid::from_u128(42));
    o.migration_time = Some(NOW);
    o
}

pub fn usage() -> CatalogUsage {
    CatalogUsage {
        has_catalog_indexes: true,
        ..Default::default()
    }
}

/// A simple table with `n` files of 10 rows each.
pub fn table_with_files(name: &str, n: usize) -> SourceTable {
    let mut t = simple_table(name);
    t.commits[0].files_added = (0..n)
        .map(|i| data_file(&format!("s3://b/wh/{name}/data/f{i}.parquet"), 10))
        .collect();
    t
}
