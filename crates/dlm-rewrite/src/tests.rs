//! Unit tests: SQL generation and batching, no DuckDB.

use crate::batch::{BatchLimits, BatchScope, DistinctValue, file_batches, relation_batches};
use crate::exec::extra_info;
use crate::progress::catalog_progress;
use crate::source::{SourceFile, SourceRelation};
use crate::sql::*;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::plan::{PlannedColumn, PlannedPartitionField, PlannedPartitionSpec, Route, TableKey, TablePlan};
use dlm_model::schema::{DataType, Field, TimeUnit};
use dlm_model::table::{RewriteReason, SourceFormat, SpecId, TableLocator, Transform};
use dlm_model::value::Value;
use std::collections::BTreeMap;

fn col(id: i64, name: &str, ty: DataType, nullable: bool) -> PlannedColumn {
    PlannedColumn {
        column_id: id,
        name: name.into(),
        ty,
        nullable,
        initial_default: None,
        default_value: None,
        children: vec![],
    }
}

pub(crate) fn plan() -> TablePlan {
    let loc = ObjectUrl::parse("/data/src/events").unwrap();
    let mut options = BTreeMap::new();
    options.insert("auto_compact".to_string(), "false".to_string());
    options.insert("skip_stats_columns".to_string(), "3".to_string());
    TablePlan {
        key: TableKey(0),
        source: TableLocator::new(TableIdent::new(["db"], "events"), SourceFormat::Hive, loc.clone()),
        source_format: SourceFormat::Hive,
        source_uuid: None,
        target_schema: "db".into(),
        target_table: "events".into(),
        table_uuid: uuid::Uuid::from_u128(7),
        path: loc.as_dir(),
        columns: vec![
            col(1, "id", DataType::Int64, false),
            col(2, "name", DataType::String, true),
            col(3, "dt", DataType::Date, true),
            col(4, "region", DataType::String, true),
        ],
        reserved_columns: vec![],
        partition_specs: vec![PlannedPartitionSpec {
            index: 0,
            source_spec: SpecId(0),
            fields: vec![
                PlannedPartitionField {
                    key_index: 0,
                    column_id: 3,
                    transform: Transform::Identity,
                    source_position: 0,
                },
                PlannedPartitionField {
                    key_index: 1,
                    column_id: 4,
                    transform: Transform::Truncate(4),
                    source_position: 1,
                },
            ],
        }],
        name_maps: vec![],
        route: Route::Rewrite(RewriteReason::NonHivePartitionLayout),
        options,
        refs: vec![],
        source_watermark: Some("hive".into()),
    }
}

fn file(p: &str, dt: i32, size: u64) -> SourceFile {
    SourceFile::new(ObjectUrl::parse(p).unwrap())
        .with_partition(vec![("dt".into(), Value::Date(dt))])
        .with_size(size)
}

#[test]
fn types_cover_the_model() {
    use DataType::*;
    let cases = [
        (Int8, "TINYINT"),
        (UInt64, "UBIGINT"),
        (
            Decimal {
                precision: 38,
                scale: 2,
            },
            "DECIMAL(38,2)",
        ),
        (Timestamp { unit: TimeUnit::Millis }, "TIMESTAMP_MS"),
        (Timestamp { unit: TimeUnit::Nanos }, "TIMESTAMP_NS"),
        (TimestampTz { unit: TimeUnit::Micros }, "TIMESTAMPTZ"),
        (TimestampTz { unit: TimeUnit::Nanos }, "TIMESTAMPTZ_NS"),
        (FixedBinary { length: 16 }, "BLOB"),
        (Uuid, "UUID"),
        (Interval, "INTERVAL"),
    ];
    for (t, want) in cases {
        assert_eq!(duckdb_type(&t).unwrap(), want);
    }
    let nested = Map {
        key: Box::new(Field::new(5, "key", String, false)),
        value: Box::new(Field::new(
            6,
            "value",
            Struct {
                fields: vec![
                    Field::new(7, "a b", Int32, true),
                    Field::new(
                        8,
                        "l",
                        List {
                            element: Box::new(Field::new(9, "element", Float64, true)),
                        },
                        true,
                    ),
                ],
            },
            true,
        )),
    };
    assert_eq!(
        duckdb_type(&nested).unwrap(),
        "MAP(VARCHAR, STRUCT(\"a b\" INTEGER, \"l\" DOUBLE[]))"
    );
    assert!(duckdb_type(&Unsupported { name: "x".into() }).is_err());
    assert!(
        duckdb_type(&Decimal {
            precision: 40,
            scale: 0
        })
        .is_err()
    );
}

#[test]
fn planned_children_define_nested_types() {
    let mut c = col(1, "s", DataType::Struct { fields: vec![] }, true);
    c.children = vec![col(2, "x", DataType::Int32, true), col(3, "y", DataType::String, true)];
    assert_eq!(column_type(&c).unwrap(), "STRUCT(\"x\" INTEGER, \"y\" VARCHAR)");
}

#[test]
fn literals() {
    assert_eq!(
        value_literal(&Value::Date(19000), &DataType::Date).unwrap(),
        "CAST(DATE '1970-01-01' + 19000 AS DATE)"
    );
    assert_eq!(
        value_literal(&Value::Decimal(-5), &DataType::Decimal { precision: 9, scale: 3 }).unwrap(),
        "CAST('-0.005' AS DECIMAL(9,3))"
    );
    assert_eq!(
        value_literal(&Value::Decimal(12345), &DataType::Decimal { precision: 9, scale: 2 }).unwrap(),
        "CAST('123.45' AS DECIMAL(9,2))"
    );
    assert_eq!(
        value_literal(&Value::String("it's".into()), &DataType::String).unwrap(),
        "CAST('it''s' AS VARCHAR)"
    );
    assert_eq!(
        value_literal(&Value::Null, &DataType::Int32).unwrap(),
        "CAST(NULL AS INTEGER)"
    );
    assert_eq!(
        value_literal(&Value::Float64(f64::NAN), &DataType::Float64).unwrap(),
        "CAST('NaN' AS DOUBLE)"
    );
    assert_eq!(
        value_literal(
            &Value::Timestamp(1_000_000),
            &DataType::TimestampTz { unit: TimeUnit::Micros }
        )
        .unwrap(),
        "CAST(make_timestamp(1000000::BIGINT) AS TIMESTAMPTZ)"
    );
    assert_eq!(
        value_literal(&Value::Binary(vec![0, 255]), &DataType::Binary).unwrap(),
        "CAST(from_hex('00ff') AS BLOB)"
    );
}

#[test]
fn attach_strips_prefix_and_file_scheme() {
    assert_eq!(
        attach_sql("ducklake:sqlite:/c.sqlite", "file:///lake/data", Some("m")),
        "ATTACH 'ducklake:sqlite:/c.sqlite' AS __dlm_rw (DATA_PATH '/lake/data/', METADATA_SCHEMA 'm');"
    );
}

#[test]
fn create_drops_inexpressible_partition_fields() {
    let t = plan();
    let (keys, warnings) = partition_keys(&t);
    assert_eq!(keys, vec!["\"dt\""]);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let extra = serde_json::json!({"k": "it's"});
    let s = create_table_sql(&t, "ducklake-migrate", &extra).unwrap();
    assert_eq!(
        s,
        "BEGIN;\n\
         CREATE SCHEMA IF NOT EXISTS __dlm_rw.\"db\";\n\
         CREATE TABLE __dlm_rw.\"db\".\"events\" (\"id\" BIGINT NOT NULL, \"name\" VARCHAR, \"dt\" DATE, \"region\" VARCHAR);\n\
         ALTER TABLE __dlm_rw.\"db\".\"events\" SET PARTITIONED BY (\"dt\");\n\
         CALL __dlm_rw.set_commit_message('ducklake-migrate', 'rewrite hive table db.events: create', extra_info => '{\"k\":\"it''s\"}');\n\
         COMMIT;\n"
    );
}

#[test]
fn transforms_map_to_ducklake_functions() {
    let mut t = plan();
    t.columns
        .push(col(5, "ts", DataType::Timestamp { unit: TimeUnit::Micros }, true));
    t.partition_specs[0].fields = [
        (5, Transform::Year),
        (5, Transform::Month),
        (5, Transform::Day),
        (5, Transform::Hour),
        (1, Transform::Bucket(16)),
        (4, Transform::Void),
        (99, Transform::Identity),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (c, tr))| PlannedPartitionField {
        key_index: i as u32,
        column_id: c,
        transform: tr,
        source_position: i as u32,
    })
    .collect();
    let (keys, warnings) = partition_keys(&t);
    assert_eq!(
        keys,
        vec![
            "year(\"ts\")",
            "month(\"ts\")",
            "day(\"ts\")",
            "hour(\"ts\")",
            "bucket(16, \"id\")"
        ]
    );
    assert_eq!(warnings.len(), 2);
}

#[test]
fn options_get_their_own_transaction_without_field_id_options() {
    let s = options_sql(&plan(), true).unwrap();
    assert!(s.starts_with("BEGIN;\n"));
    assert!(s.contains("CALL __dlm_rw.set_option('auto_compact', 'false', schema => 'db', table_name => 'events');"));
    assert!(s.contains("'data_inlining_row_limit', '0'"));
    assert!(!s.contains("skip_stats_columns"));
    let mut t = plan();
    t.options.clear();
    assert_eq!(options_sql(&t, false), None);
}

#[test]
fn file_batches_group_and_coalesce_partitions() {
    let files = vec![
        file("/s/2024/02/b.parquet", 2, 10),
        file("/s/2024/01/a.parquet", 1, 10),
        file("/s/2024/01/c.parquet", 1, 10),
        file("/s/2024/03/d.parquet", 3, 10),
        file("/s/2024/03/e.parquet", 3, 10),
        file("/s/2024/03/f.parquet", 3, 10),
    ];
    let lim = BatchLimits {
        max_files_per_batch: 3,
        max_bytes_per_batch: 1 << 40,
    };
    let b = file_batches(&files, &lim);
    // dt=1 (2 files) + dt=2 (1 file) coalesce; dt=3 (3 files) alone.
    assert_eq!(b.len(), 2);
    assert_eq!(b[0].of, 2);
    let names = |i: usize| match &b[i].scope {
        BatchScope::Files(f) => f.iter().map(|f| f.path.as_str().to_string()).collect::<Vec<_>>(),
        _ => panic!(),
    };
    assert_eq!(
        names(0),
        vec![
            "file:///s/2024/01/a.parquet",
            "file:///s/2024/01/c.parquet",
            "file:///s/2024/02/b.parquet"
        ]
    );
    assert_eq!(names(1).len(), 3);
    // Same input in another order: same keys (resume safety).
    let mut rev = files.clone();
    rev.reverse();
    let b2 = file_batches(&rev, &lim);
    assert_eq!(
        b.iter().map(|x| &x.key).collect::<Vec<_>>(),
        b2.iter().map(|x| &x.key).collect::<Vec<_>>()
    );
    // A partition bigger than the limit is split.
    let small = BatchLimits {
        max_files_per_batch: 2,
        max_bytes_per_batch: 1 << 40,
    };
    let b3 = file_batches(&files, &small);
    assert_eq!(b3.len(), 4, "{b3:#?}");
    // Byte limit.
    let bytes = BatchLimits {
        max_files_per_batch: 100,
        max_bytes_per_batch: 25,
    };
    assert_eq!(file_batches(&files, &bytes).len(), 4);
}

#[test]
fn batch_insert_joins_catalog_partition_values() {
    let t = plan();
    let mut src = SourceRelation::parquet(vec![
        file("/s/x/a.parquet", 19000, 1),
        SourceFile::new(ObjectUrl::parse("/s/y/b.parquet").unwrap()),
    ]);
    src.column_exprs.insert("name".into(), "upper(__s.\"nm\")".into());
    let b = &file_batches(src.files().unwrap(), &BatchLimits::default())[0];
    let avail = vec!["id".to_string(), "nm".to_string(), "__dlm_file".to_string()];
    let sel = batch_select_sql(&t, &src, b, None, Some(&avail)).unwrap();
    assert_eq!(
        sel,
        "SELECT __s.\"id\", upper(__s.\"nm\"), __p.\"dt\", CAST(NULL AS VARCHAR) \
         FROM read_parquet(['/s/y/b.parquet', '/s/x/a.parquet'], union_by_name = true, hive_partitioning = false, filename = '__dlm_file') AS __s \
         JOIN (VALUES ('/s/y/b.parquet', CAST(NULL AS DATE)), ('/s/x/a.parquet', CAST(DATE '1970-01-01' + 19000 AS DATE))) \
         AS __p(\"__dlm_file\", \"dt\") ON __s.\"__dlm_file\" = __p.\"__dlm_file\""
    );
    let extra = serde_json::json!({});
    let txn = insert_batch_sql(&t, &src, b, None, Some(&avail), "a", &extra).unwrap();
    assert!(txn.starts_with("BEGIN;\nCALL __dlm_rw.set_commit_message('a', 'rewrite hive table db.events: batch 1/1"));
    assert!(txn.contains("INSERT INTO __dlm_rw.\"db\".\"events\" (\"id\", \"name\", \"dt\", \"region\") SELECT "));
    assert!(txn.ends_with("COMMIT;\n"));
}

#[test]
fn csv_casts_text_columns() {
    let mut t = plan();
    t.partition_specs.clear();
    let src = SourceRelation::csv(
        vec![SourceFile::new(ObjectUrl::parse("/s/t.csv").unwrap())],
        vec!["header = true".into()],
    );
    let b = &file_batches(src.files().unwrap(), &BatchLimits::default())[0];
    let sel = batch_select_sql(&t, &src, b, None, None).unwrap();
    assert!(
        sel.starts_with("SELECT CAST(__s.\"id\" AS BIGINT), CAST(__s.\"name\" AS VARCHAR), CAST(__s.\"dt\" AS DATE)"),
        "{sel}"
    );
    assert!(sel.contains("read_csv(['/s/t.csv'], union_by_name = true, hive_partitioning = false, filename = '__dlm_file', all_varchar = true, header = true)"));
    assert!(!sel.contains("JOIN"));
}

#[test]
fn relation_batches_filter_by_distinct_values() {
    let cols = vec!["category".to_string()];
    let rows = vec![
        vec![DistinctValue { text: None }],
        vec![DistinctValue {
            text: Some("o'k".into()),
        }],
    ];
    let b = relation_batches(&cols, &rows);
    assert_eq!(b.len(), 2);
    assert_eq!(
        b[1].scope,
        BatchScope::Filter {
            predicate: "CAST(__s.\"category\" AS VARCHAR) = 'o''k'".into()
        }
    );
    assert_eq!(
        b[0].scope,
        BatchScope::Filter {
            predicate: "__s.\"category\" IS NULL".into()
        }
    );
    assert_ne!(b[0].key, b[1].key);
    let all = relation_batches(&[], &[]);
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].scope, BatchScope::All);

    let mut t = plan();
    t.partition_specs.clear();
    let src = SourceRelation::iceberg("file:///w/meta/v5.metadata.json");
    let sel = batch_select_sql(&t, &src, &b[1], None, None).unwrap();
    assert!(sel.ends_with(
        "FROM iceberg_scan('/w/meta/v5.metadata.json') AS __s WHERE CAST(__s.\"category\" AS VARCHAR) = 'o''k'"
    ));
    assert_eq!(
        distinct_values_sql("iceberg_scan('x')", &cols),
        "SELECT DISTINCT CAST(__s.\"category\" AS VARCHAR) AS v0, (__s.\"category\" IS NULL) AS n0 \
         FROM iceberg_scan('x') AS __s ORDER BY n0, v0"
    );
}

#[test]
fn staged_relation_needs_a_staged_path() {
    let t = plan();
    let src = SourceRelation::staged("orc", "/s/orc");
    let all = &relation_batches(&[], &[])[0];
    assert!(batch_select_sql(&t, &src, all, None, None).is_err());
    let sel = batch_select_sql(&t, &src, all, Some("/stage/x.parquet"), None).unwrap();
    assert!(sel.ends_with("FROM read_parquet('/stage/x.parquet') AS __s"));
}

#[test]
fn extra_info_round_trips_into_catalog_progress() {
    let t = plan();
    let src = SourceRelation::parquet(vec![file("/s/a.parquet", 1, 1)]);
    let lim = BatchLimits::default();
    let b = file_batches(src.files().unwrap(), &lim);
    let run = uuid::Uuid::from_u128(1);
    let create = extra_info(run, &t, &src, &lim, None);
    let batch = extra_info(run, &t, &src, &lim, Some(&b[0]));
    assert_eq!(batch["source_id"], "hive");
    assert_eq!(batch["format"], "hive");
    assert_eq!(batch["rewrite"]["phase"], "batch");
    let other = extra_info(
        run,
        &TablePlan {
            table_uuid: uuid::Uuid::from_u128(8),
            ..t.clone()
        },
        &src,
        &lim,
        Some(&b[0]),
    );
    let strs = [
        create.to_string(),
        batch.to_string(),
        other.to_string(),
        "not json".into(),
    ];
    let p = catalog_progress(t.table_uuid, strs.iter().map(String::as_str)).unwrap();
    assert!(p.created);
    assert_eq!(p.limits, Some(lim));
    assert_eq!(p.done_batches.len(), 1);
    assert!(p.done_batches.contains(&b[0].key));
}

#[test]
fn build_rewrite_sql_lists_every_transaction() {
    let t = plan();
    let src = SourceRelation::parquet(vec![file("/s/a.parquet", 1, 1), file("/s/b.parquet", 2, 1)]);
    let lim = BatchLimits {
        max_files_per_batch: 1,
        max_bytes_per_batch: 1 << 40,
    };
    let batches = file_batches(src.files().unwrap(), &lim);
    let run = uuid::Uuid::from_u128(1);
    let extra = |b: Option<&crate::Batch>| extra_info(run, &t, &src, &lim, b);
    let all = build_rewrite_sql(&t, &src, &batches, None, "ducklake-migrate", &extra, true).unwrap();
    assert_eq!(all.batches.len(), 2);
    assert!(all.create.contains("CREATE TABLE"));
    assert!(all.options.is_some());
    for (k, s) in &all.batches {
        assert!(s.contains(k.as_str()), "batch key recorded in extra_info");
    }
}

#[test]
fn partition_labels_are_readable() {
    use crate::batch::partition_label;
    assert_eq!(
        partition_label(&[
            ("dt".into(), Value::Date(19723)),
            ("r".into(), Value::String("eu".into()))
        ]),
        "dt=2024-01-01/r=eu"
    );
    assert_eq!(partition_label(&[("d".into(), Value::Date(-1))]), "d=1969-12-31");
    assert_eq!(partition_label(&[]), "<unpartitioned>");
}
