//! DuckLake catalog DDL for spec 1.0 and 1.1, used only by
//! [`crate::bootstrap::bootstrap_with_ddl`] (tests and machines without a
//! DuckDB binary). Production catalogs are created by the extension itself
//! through [`crate::bootstrap::bootstrap_with_duckdb`].
//!
//! The statements are copied verbatim from duckdb/ducklake branch
//! `v2.0-cyanoptera` at 1f386d5: `src/storage/ducklake_metadata_manager.cpp`
//! (`GetCreateTableStatements`, `Get*TableStatement`) and
//! `src/metadata_manager/ducklake_metadata_manager_v1_1.cpp` (the 1.1
//! overrides and `ducklake_view_column_tag`). Neither the Postgres nor the
//! SQLite metadata manager overrides the DDL; the extension runs it through
//! DuckDB's postgres/sqlite scanners, which map the DuckDB types to backend
//! types. For Postgres the DuckDB type names are valid as they are. For
//! SQLite the scanner rewrites each column type with
//! `SQLiteUtils::ToSQLiteType` (duckdb-sqlite `src/sqlite_utils.cpp`):
//! BOOLEAN becomes BIGINT, and UUID and TIMESTAMPTZ become VARCHAR, which
//! [`sqlite_type_rewrite`] reproduces.
//!
//! The initial rows follow `DuckLakeMetadataManager::InitializeDuckLake`.

use crate::backend::{BackendKind, quote_literal};
use dlm_model::spec::SpecVersion;

const COMMON: &[&str] = &[
    "CREATE TABLE {P}ducklake_metadata(key VARCHAR NOT NULL, value VARCHAR NOT NULL, scope VARCHAR, scope_id BIGINT);",
    "CREATE TABLE {P}ducklake_snapshot(snapshot_id BIGINT PRIMARY KEY, snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT);",
    "CREATE TABLE {P}ducklake_snapshot_changes(snapshot_id BIGINT PRIMARY KEY, changes_made VARCHAR, author VARCHAR, commit_message VARCHAR, commit_extra_info VARCHAR);",
    "@SCHEMA",
    "CREATE TABLE {P}ducklake_table(table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);",
    "CREATE TABLE {P}ducklake_view(view_id BIGINT, view_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, view_name VARCHAR, dialect VARCHAR, sql VARCHAR, column_aliases VARCHAR);",
    "CREATE TABLE {P}ducklake_tag(object_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);",
    "CREATE TABLE {P}ducklake_column_tag(table_id BIGINT, column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);",
    "@DATA_FILE",
    "@FILE_COLUMN_STATS",
    "CREATE TABLE {P}ducklake_file_variant_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, variant_path VARCHAR, shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);",
    "@DELETE_FILE",
    "CREATE TABLE {P}ducklake_column(column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, table_id BIGINT, column_order BIGINT, column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value VARCHAR, nulls_allowed BOOLEAN, parent_column BIGINT, default_value_type VARCHAR, default_value_dialect VARCHAR);",
    "CREATE TABLE {P}ducklake_table_stats(table_id BIGINT, record_count BIGINT, next_row_id BIGINT, file_size_bytes BIGINT);",
    "@TABLE_COLUMN_STATS",
    "CREATE TABLE {P}ducklake_partition_info(partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {P}ducklake_partition_column(partition_id BIGINT, table_id BIGINT, partition_key_index BIGINT, column_id BIGINT, transform VARCHAR);",
    "CREATE TABLE {P}ducklake_file_partition_value(data_file_id BIGINT, table_id BIGINT, partition_key_index BIGINT, partition_value VARCHAR);",
    "CREATE TABLE {P}ducklake_files_scheduled_for_deletion(data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ);",
    "CREATE TABLE {P}ducklake_inlined_data_tables(table_id BIGINT, table_name VARCHAR, schema_version BIGINT);",
    "CREATE TABLE {P}ducklake_column_mapping(mapping_id BIGINT, table_id BIGINT, type VARCHAR);",
    "CREATE TABLE {P}ducklake_name_mapping(mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT, is_partition BOOLEAN);",
    "CREATE TABLE {P}ducklake_schema_versions(begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT);",
    "CREATE TABLE {P}ducklake_macro(schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {P}ducklake_macro_impl(macro_id BIGINT, impl_id BIGINT, dialect VARCHAR, sql VARCHAR, type VARCHAR);",
    "CREATE TABLE {P}ducklake_macro_parameters(macro_id BIGINT, impl_id BIGINT,column_id BIGINT, parameter_name VARCHAR, parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR);",
    "CREATE TABLE {P}ducklake_sort_info(sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {P}ducklake_sort_expression(sort_id BIGINT, table_id BIGINT, sort_key_index BIGINT, expression VARCHAR, dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR);",
];

fn variant(slot: &str, v: SpecVersion) -> &'static str {
    use SpecVersion::*;
    match (slot, v) {
        ("@SCHEMA", V1_0) => {
            "CREATE TABLE {P}ducklake_schema(schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);"
        }
        ("@SCHEMA", V1_1) => {
            "CREATE TABLE {P}ducklake_schema(schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN, parent_schema_id BIGINT);"
        }
        ("@DATA_FILE", V1_0) => {
            "CREATE TABLE {P}ducklake_data_file(data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR,  mapping_id BIGINT, partial_max BIGINT);"
        }
        ("@DATA_FILE", V1_1) => {
            "CREATE TABLE {P}ducklake_data_file(data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT, row_group_count BIGINT);"
        }
        ("@DELETE_FILE", V1_0) => {
            "CREATE TABLE {P}ducklake_delete_file(delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT);"
        }
        ("@DELETE_FILE", V1_1) => {
            "CREATE TABLE {P}ducklake_delete_file(delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT, row_group_count BIGINT);"
        }
        ("@FILE_COLUMN_STATS", V1_0) => {
            "CREATE TABLE {P}ducklake_file_column_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);"
        }
        ("@FILE_COLUMN_STATS", V1_1) => {
            "CREATE TABLE {P}ducklake_file_column_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN);"
        }
        ("@TABLE_COLUMN_STATS", V1_0) => {
            "CREATE TABLE {P}ducklake_table_column_stats(table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR);"
        }
        ("@TABLE_COLUMN_STATS", V1_1) => {
            "CREATE TABLE {P}ducklake_table_column_stats(table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN);"
        }
        _ => unreachable!("unknown DDL slot {slot}"),
    }
}

/// The extension's DDL with `{P}` (the table prefix) substituted.
fn statements(v: SpecVersion) -> Vec<&'static str> {
    let mut out = Vec::new();
    for stmt in COMMON {
        out.push(if stmt.starts_with('@') { variant(stmt, v) } else { stmt });
    }
    if v == SpecVersion::V1_1 {
        out.push(
            "CREATE TABLE {P}ducklake_view_column_tag(view_id BIGINT, column_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);",
        );
    }
    out
}

/// Column types as DuckDB's sqlite scanner declares them
/// (`SQLiteUtils::ToSQLiteType`: integers and BOOLEAN -> BIGINT, FLOAT/DOUBLE
/// -> DOUBLE, BLOB -> BLOB, everything else -> VARCHAR).
pub fn sqlite_type_rewrite(stmt: &str) -> String {
    let mut out = String::with_capacity(stmt.len());
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String| {
        let w = match word.as_str() {
            "BOOLEAN" => "BIGINT",
            "UUID" | "TIMESTAMPTZ" => "VARCHAR",
            other => other,
        };
        out.push_str(w);
        word.clear();
    };
    for c in stmt.chars() {
        if c.is_ascii_alphanumeric() || c == '_' || c == '{' || c == '}' {
            word.push(c);
        } else {
            flush(&mut word, &mut out);
            out.push(c);
        }
    }
    flush(&mut word, &mut out);
    out
}

/// SQL that creates an empty catalog and its initial rows, as the extension
/// does on first ATTACH. `prefix` qualifies table names (`"schema".` on
/// Postgres, empty on SQLite). `now` is the snapshot time literal text and
/// `schema_uuid` the uuid of the `main` schema.
pub fn create_catalog_sql(
    kind: BackendKind,
    prefix: &str,
    v: SpecVersion,
    data_path: &str,
    now: &str,
    schema_uuid: &str,
) -> String {
    let mut out = String::new();
    for stmt in statements(v) {
        let s = match kind {
            BackendKind::Postgres => stmt.to_string(),
            BackendKind::Sqlite => sqlite_type_rewrite(stmt),
        };
        out.push_str(&s.replace("{P}", prefix));
        out.push('\n');
    }
    let (time_lit, uuid_lit, true_lit) = match kind {
        BackendKind::Postgres => (
            format!("CAST({} AS TIMESTAMPTZ)", quote_literal(now)),
            format!("CAST({} AS UUID)", quote_literal(schema_uuid)),
            "true",
        ),
        BackendKind::Sqlite => (quote_literal(now), quote_literal(schema_uuid), "1"),
    };
    // ducklake_metadata_manager.cpp InitializeDuckLake: snapshot 0 with
    // next_catalog_id 1 (schema 0 is `main`) and next_file_id 0.
    out.push_str(&format!(
        "INSERT INTO {prefix}ducklake_snapshot VALUES (0, {time_lit}, 0, 1, 0);\n\
         INSERT INTO {prefix}ducklake_snapshot_changes VALUES (0, 'created_schema:\"main\"', NULL, NULL, NULL);\n\
         INSERT INTO {prefix}ducklake_metadata (key, value) VALUES ('version', '{v}'), ('created_by', 'ducklake-migrate (DDL bootstrap)'), ('data_path', {}), ('encrypted', 'false');\n\
         INSERT INTO {prefix}ducklake_schema (schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative) VALUES (0, {uuid_lit}, 0, NULL, 'main', 'main/', {true_lit});\n",
        quote_literal(data_path)
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v11_adds_exactness_and_row_groups() {
        let v10 = create_catalog_sql(
            BackendKind::Postgres,
            "lake.",
            SpecVersion::V1_0,
            "/d/",
            "2026-01-01 00:00:00+00",
            "u",
        );
        let v11 = create_catalog_sql(
            BackendKind::Postgres,
            "lake.",
            SpecVersion::V1_1,
            "/d/",
            "2026-01-01 00:00:00+00",
            "u",
        );
        assert!(!v10.contains("min_is_exact"));
        assert!(v11.contains("min_is_exact"));
        assert!(v11.contains("row_group_count"));
        assert!(v11.contains("lake.ducklake_view_column_tag"));
        assert!(!v11.contains("{P}"));
        assert_eq!(
            v11.matches("CREATE TABLE").count(),
            v10.matches("CREATE TABLE").count() + 1
        );
    }

    #[test]
    fn sqlite_types_follow_the_scanner() {
        let s = sqlite_type_rewrite(
            "CREATE TABLE {P}ducklake_table(table_id BIGINT, table_uuid UUID, path_is_relative BOOLEAN, t TIMESTAMPTZ);",
        );
        assert_eq!(
            s,
            "CREATE TABLE {P}ducklake_table(table_id BIGINT, table_uuid VARCHAR, path_is_relative BIGINT, t VARCHAR);"
        );
    }
}
