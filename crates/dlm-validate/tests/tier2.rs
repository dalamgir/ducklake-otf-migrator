//! Tier 2 against hand-built catalogs (the extension's DDL, rows inserted
//! by hand). SQLite always; Postgres when `DLM_TEST_PG` is set.

use dlm_validate::catalog::Catalog;
use dlm_validate::tier2::{TableExpectation, Tier2Options, check_catalog, check_catalog_with};

/// Table definitions from duckdb/ducklake v2.0-cyanoptera
/// ducklake_metadata_manager.cpp GetCreateTableStatements (subset we read).
const DDL: &[&str] = &[
    "CREATE TABLE ducklake_metadata(key VARCHAR NOT NULL, value VARCHAR NOT NULL, scope VARCHAR, scope_id BIGINT)",
    "CREATE TABLE ducklake_snapshot(snapshot_id BIGINT PRIMARY KEY, snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT)",
    "CREATE TABLE ducklake_schema(schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN)",
    "CREATE TABLE ducklake_table(table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN)",
    "CREATE TABLE ducklake_data_file(data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT)",
    "CREATE TABLE ducklake_delete_file(delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT)",
    "CREATE TABLE ducklake_file_column_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR)",
    "CREATE TABLE ducklake_column(column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, table_id BIGINT, column_order BIGINT, column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value VARCHAR, nulls_allowed BOOLEAN, parent_column BIGINT, default_value_type VARCHAR, default_value_dialect VARCHAR)",
    "CREATE TABLE ducklake_table_stats(table_id BIGINT, record_count BIGINT, next_row_id BIGINT, file_size_bytes BIGINT)",
    "CREATE TABLE ducklake_partition_info(partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT)",
    "CREATE TABLE ducklake_column_mapping(mapping_id BIGINT, table_id BIGINT, type VARCHAR)",
    "CREATE TABLE ducklake_name_mapping(mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT, is_partition BOOLEAN)",
];

/// A valid catalog after one migrated table `main.t`:
/// columns id(1), s(2){a(3), b(4)}, reserved 5 (ended);
/// files 10 (100 rows), 11 (50 rows, name map 13), 12 (ended, 7 rows);
/// delete file 14 on file 10 with 3 deletes. Live rows 147.
const ROWS: &[&str] = &[
    "INSERT INTO ducklake_metadata VALUES ('version', '1.0', NULL, NULL), ('data_path', '/lake/', NULL, NULL)",
    "INSERT INTO ducklake_snapshot VALUES (0, NULL, 0, 1, 0), (1, NULL, 1, 3, 15)",
    "INSERT INTO ducklake_schema VALUES (0, NULL, 0, NULL, 'main', 'main/', TRUE)",
    "INSERT INTO ducklake_table VALUES (1, NULL, 1, NULL, 0, 't', 'file:///src/t/', FALSE)",
    "INSERT INTO ducklake_partition_info VALUES (2, 1, 1, NULL)",
    "INSERT INTO ducklake_column VALUES \
     (1, 1, NULL, 1, 0, 'id', 'int64', NULL, NULL, FALSE, NULL, NULL, NULL), \
     (2, 1, NULL, 1, 1, 's', 'struct', NULL, NULL, TRUE, NULL, NULL, NULL), \
     (3, 1, NULL, 1, 0, 'a', 'int32', NULL, NULL, TRUE, 2, NULL, NULL), \
     (4, 1, NULL, 1, 1, 'b', 'varchar', NULL, NULL, TRUE, 2, NULL, NULL), \
     (5, 1, 1, 1, 2, 'gone', 'int32', NULL, NULL, TRUE, NULL, NULL, NULL)",
    "INSERT INTO ducklake_data_file VALUES \
     (10, 1, 1, NULL, NULL, 'data/a.parquet', TRUE, 'parquet', 100, 1000, 10, 0, NULL, NULL, NULL, NULL), \
     (11, 1, 1, NULL, NULL, 'data/b.parquet', TRUE, 'parquet', 50, 500, 10, 100, NULL, NULL, 13, NULL), \
     (12, 1, 1, 1, NULL, 's3://elsewhere/c.parquet', FALSE, 'parquet', 7, 70, 10, 150, NULL, NULL, NULL, NULL)",
    "INSERT INTO ducklake_delete_file VALUES (14, 1, 1, NULL, 10, '__dlm_deletes/x.parquet', TRUE, 'parquet', 3, 100, 10, NULL, NULL)",
    "INSERT INTO ducklake_file_column_stats VALUES (10, 1, 4, NULL, 100, 0, '1', '9', NULL, NULL)",
    "INSERT INTO ducklake_table_stats VALUES (1, 147, 157, 1570)",
    "INSERT INTO ducklake_column_mapping VALUES (13, 1, 'map_by_name')",
    "INSERT INTO ducklake_name_mapping VALUES \
     (13, 0, 'ID', 1, NULL, FALSE), (13, 1, 'S', 2, NULL, FALSE), \
     (13, 2, 'A', 3, 1, FALSE), (13, 3, 'B', 4, 1, FALSE)",
];

fn expectation() -> Vec<TableExpectation> {
    vec![TableExpectation {
        schema: "main".into(),
        table: "t".into(),
        expected_live_rows: Some(147),
        reserved_column_ids: vec![1, 2, 3, 4, 5],
    }]
}

fn sqlite_catalog(extra: &[&str]) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cat.db");
    let c = rusqlite::Connection::open(&path).unwrap();
    for s in DDL.iter().chain(ROWS).chain(extra) {
        c.execute_batch(s).unwrap_or_else(|e| panic!("{e}: {s}"));
    }
    (dir, format!("sqlite:{}", path.display()))
}

fn failed(r: &dlm_validate::TierReport) -> Vec<String> {
    let mut v: Vec<String> = r.failed_checks().map(|c| c.name.clone()).collect();
    v.sort();
    v
}

#[tokio::test]
async fn valid_sqlite_catalog_passes() {
    let (_d, url) = sqlite_catalog(&[]);
    let r = check_catalog(&url, &expectation(), &Tier2Options::default()).await;
    let t = &r["main.t"];
    assert!(t.passed(), "{t:#?}");
    let names: Vec<_> = t.checks.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "next_ids",
            "table_exists",
            "live_row_count",
            "column_ids_unique",
            "column_ids_cover_reserved",
            "name_maps_bind_live_columns",
            "name_maps_unbound_nullable",
            "file_paths_resolve",
            "next_row_id"
        ]
    );
    // Also via the ducklake: prefix.
    let r = check_catalog(&format!("ducklake:{url}"), &expectation(), &Tier2Options::default()).await;
    assert!(r["main.t"].passed());
}

/// Each corruption must trip exactly the expected check(s).
#[tokio::test]
async fn corruptions_are_caught() {
    let cases: &[(&str, &[&str], &[&str])] = &[
        (
            "wrong count",
            &["UPDATE ducklake_delete_file SET delete_count = 4"],
            &["live_row_count"],
        ),
        (
            "duplicate live column id",
            &[
                "INSERT INTO ducklake_column VALUES (3, 1, NULL, 1, 9, 'a2', 'int32', NULL, NULL, TRUE, NULL, NULL, NULL)",
            ],
            &["column_ids_unique"],
        ),
        (
            "reserved id missing",
            &["DELETE FROM ducklake_column WHERE column_id = 5"],
            &["column_ids_cover_reserved"],
        ),
        (
            "stats column above max column id",
            &["INSERT INTO ducklake_file_column_stats VALUES (10, 1, 9, NULL, 1, 0, NULL, NULL, NULL, NULL)"],
            &["column_ids_cover_reserved"],
        ),
        (
            "name map misses a leaf",
            &["DELETE FROM ducklake_name_mapping WHERE target_field_id = 4"],
            &["name_maps_bind_live_columns"],
        ),
        (
            "name map targets unknown id",
            &["UPDATE ducklake_name_mapping SET target_field_id = 99 WHERE target_field_id = 4"],
            &["name_maps_bind_live_columns"],
        ),
        (
            "used mapping has no header",
            &["DELETE FROM ducklake_column_mapping"],
            &["name_maps_bind_live_columns"],
        ),
        (
            "next_file_id too low",
            &["UPDATE ducklake_snapshot SET next_file_id = 14 WHERE snapshot_id = 1"],
            &["next_ids"],
        ),
        (
            "next_catalog_id too low",
            &["UPDATE ducklake_snapshot SET next_catalog_id = 2 WHERE snapshot_id = 1"],
            &["next_ids"],
        ),
        (
            "mapping id at next_file_id",
            &["UPDATE ducklake_snapshot SET next_file_id = 13 WHERE snapshot_id = 1"],
            &["next_ids"],
        ),
        (
            "relative path escapes root",
            &["UPDATE ducklake_data_file SET path = '../x.parquet' WHERE data_file_id = 10"],
            &["file_paths_resolve"],
        ),
        (
            "absolute flag on relative path",
            &["UPDATE ducklake_data_file SET path_is_relative = FALSE WHERE data_file_id = 10"],
            &["file_paths_resolve"],
        ),
        (
            "table path without trailing slash",
            &["UPDATE ducklake_table SET path = 'file:///src/t'"],
            &["file_paths_resolve"],
        ),
        (
            "next_row_id too low",
            &["UPDATE ducklake_table_stats SET next_row_id = 140"],
            &["next_row_id"],
        ),
        (
            "overlapping row ids",
            &["UPDATE ducklake_data_file SET row_id_start = 50 WHERE data_file_id = 11"],
            &["next_row_id"],
        ),
        (
            "table missing",
            &["UPDATE ducklake_table SET end_snapshot = 1"],
            &["table_exists"],
        ),
    ];
    for (what, sql, want) in cases {
        let (_d, url) = sqlite_catalog(sql);
        let r = check_catalog(&url, &expectation(), &Tier2Options::default()).await;
        let t = &r["main.t"];
        assert_eq!(failed(t), *want, "case '{what}': {t:#?}");
    }
}

#[tokio::test]
async fn lenient_name_maps_warn_on_nullable_columns() {
    let (_d, url) = sqlite_catalog(&["DELETE FROM ducklake_name_mapping WHERE target_field_id = 4"]);
    let opts = Tier2Options {
        strict_name_maps: false,
        ..Default::default()
    };
    let r = check_catalog(&url, &expectation(), &opts).await;
    let t = &r["main.t"];
    assert!(t.passed(), "{t:#?}");
    let w = t
        .checks
        .iter()
        .find(|c| c.name == "name_maps_unbound_nullable")
        .unwrap();
    assert!(w.warning && w.violations[0].contains("'b'"), "{w:?}");
    // A NOT NULL column without a default still fails.
    let (_d, url) = sqlite_catalog(&["DELETE FROM ducklake_name_mapping WHERE target_field_id = 1"]);
    let r = check_catalog(&url, &expectation(), &opts).await;
    assert_eq!(failed(&r["main.t"]), vec!["name_maps_bind_live_columns"]);
}

#[tokio::test]
async fn unreachable_catalog_is_an_error_not_a_pass() {
    let r = check_catalog("sqlite:/nonexistent/x.db", &expectation(), &Tier2Options::default()).await;
    assert!(matches!(r["main.t"].status, dlm_validate::TierStatus::Error(_)));
    let r = check_catalog("mysql:x", &expectation(), &Tier2Options::default()).await;
    assert!(!r["main.t"].passed());
}

#[tokio::test]
async fn postgres_catalog() {
    let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
        eprintln!("DLM_TEST_PG unset; skipping the Postgres tier 2 test");
        return;
    };
    let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    let schema = format!("t2_{}", uuid::Uuid::new_v4().simple());
    client.batch_execute(&format!("CREATE SCHEMA {schema}")).await.unwrap();
    client
        .batch_execute(&format!("SET search_path = {schema}"))
        .await
        .unwrap();
    for s in DDL.iter().chain(ROWS) {
        client.batch_execute(s).await.unwrap_or_else(|e| panic!("{e}: {s}"));
    }
    let opts = Tier2Options {
        metadata_schema: Some(schema.clone()),
        ..Default::default()
    };
    let r = check_catalog(&format!("postgres:{dsn}"), &expectation(), &opts).await;
    assert!(r["main.t"].passed(), "{:#?}", r["main.t"]);

    client
        .batch_execute("UPDATE ducklake_table_stats SET next_row_id = 1")
        .await
        .unwrap();
    let cat = Catalog::connect(&format!("ducklake:postgres:{dsn}"), Some(&schema))
        .await
        .unwrap();
    let r = check_catalog_with(&cat, &expectation(), &opts).await;
    assert_eq!(failed(&r["main.t"]), vec!["next_row_id"]);
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
}
