//! DuckLake catalog DDL for spec 1.0 and 1.1.
//!
//! Copied verbatim from duckdb/ducklake branch `v2.0-cyanoptera` at
//! 1f386d5 (2026-11-25): `src/storage/ducklake_metadata_manager.cpp`
//! (`GetCreateTableStatements`, `InitializeDuckLake`) and
//! `src/metadata_manager/ducklake_metadata_manager_v1_1.cpp`.
//!
//! This is only the fallback for when no DuckDB binary with the DuckLake
//! extension is available. The real bootstrap path (`--bootstrap duckdb`) lets
//! the extension create the catalog, as the design doc requires for the
//! production writer. Note that the extension creates no secondary indexes:
//! only the primary keys below exist.

use dlm_model::spec::SpecVersion;

const COMMON: &[&str] = &[
    "CREATE TABLE {S}.ducklake_metadata(key VARCHAR NOT NULL, value VARCHAR NOT NULL, scope VARCHAR, scope_id BIGINT);",
    "CREATE TABLE {S}.ducklake_snapshot(snapshot_id BIGINT PRIMARY KEY, snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT);",
    "CREATE TABLE {S}.ducklake_snapshot_changes(snapshot_id BIGINT PRIMARY KEY, changes_made VARCHAR, author VARCHAR, commit_message VARCHAR, commit_extra_info VARCHAR);",
    "@SCHEMA",
    "CREATE TABLE {S}.ducklake_table(table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);",
    "CREATE TABLE {S}.ducklake_view(view_id BIGINT, view_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, view_name VARCHAR, dialect VARCHAR, sql VARCHAR, column_aliases VARCHAR);",
    "CREATE TABLE {S}.ducklake_tag(object_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);",
    "CREATE TABLE {S}.ducklake_column_tag(table_id BIGINT, column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);",
    "@DATA_FILE",
    "@FILE_COLUMN_STATS",
    "CREATE TABLE {S}.ducklake_file_variant_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, variant_path VARCHAR, shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);",
    "@DELETE_FILE",
    "CREATE TABLE {S}.ducklake_column(column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, table_id BIGINT, column_order BIGINT, column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value VARCHAR, nulls_allowed BOOLEAN, parent_column BIGINT, default_value_type VARCHAR, default_value_dialect VARCHAR);",
    "CREATE TABLE {S}.ducklake_table_stats(table_id BIGINT, record_count BIGINT, next_row_id BIGINT, file_size_bytes BIGINT);",
    "@TABLE_COLUMN_STATS",
    "CREATE TABLE {S}.ducklake_partition_info(partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {S}.ducklake_partition_column(partition_id BIGINT, table_id BIGINT, partition_key_index BIGINT, column_id BIGINT, transform VARCHAR);",
    "CREATE TABLE {S}.ducklake_file_partition_value(data_file_id BIGINT, table_id BIGINT, partition_key_index BIGINT, partition_value VARCHAR);",
    "CREATE TABLE {S}.ducklake_files_scheduled_for_deletion(data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ);",
    "CREATE TABLE {S}.ducklake_inlined_data_tables(table_id BIGINT, table_name VARCHAR, schema_version BIGINT);",
    "CREATE TABLE {S}.ducklake_column_mapping(mapping_id BIGINT, table_id BIGINT, type VARCHAR);",
    "CREATE TABLE {S}.ducklake_name_mapping(mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT, is_partition BOOLEAN);",
    "CREATE TABLE {S}.ducklake_schema_versions(begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT);",
    "CREATE TABLE {S}.ducklake_macro(schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {S}.ducklake_macro_impl(macro_id BIGINT, impl_id BIGINT, dialect VARCHAR, sql VARCHAR, type VARCHAR);",
    "CREATE TABLE {S}.ducklake_macro_parameters(macro_id BIGINT, impl_id BIGINT,column_id BIGINT, parameter_name VARCHAR, parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR);",
    "CREATE TABLE {S}.ducklake_sort_info(sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);",
    "CREATE TABLE {S}.ducklake_sort_expression(sort_id BIGINT, table_id BIGINT, sort_key_index BIGINT, expression VARCHAR, dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR);",
];

fn variant(slot: &str, v: SpecVersion) -> &'static str {
    use SpecVersion::*;
    match (slot, v) {
        ("@SCHEMA", V1_0) => {
            "CREATE TABLE {S}.ducklake_schema(schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);"
        }
        ("@SCHEMA", V1_1) => {
            "CREATE TABLE {S}.ducklake_schema(schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN, parent_schema_id BIGINT);"
        }
        ("@DATA_FILE", V1_0) => {
            "CREATE TABLE {S}.ducklake_data_file(data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR,  mapping_id BIGINT, partial_max BIGINT);"
        }
        ("@DATA_FILE", V1_1) => {
            "CREATE TABLE {S}.ducklake_data_file(data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT, row_group_count BIGINT);"
        }
        ("@DELETE_FILE", V1_0) => {
            "CREATE TABLE {S}.ducklake_delete_file(delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT);"
        }
        ("@DELETE_FILE", V1_1) => {
            "CREATE TABLE {S}.ducklake_delete_file(delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT, row_group_count BIGINT);"
        }
        ("@FILE_COLUMN_STATS", V1_0) => {
            "CREATE TABLE {S}.ducklake_file_column_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);"
        }
        ("@FILE_COLUMN_STATS", V1_1) => {
            "CREATE TABLE {S}.ducklake_file_column_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN);"
        }
        ("@TABLE_COLUMN_STATS", V1_0) => {
            "CREATE TABLE {S}.ducklake_table_column_stats(table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR);"
        }
        ("@TABLE_COLUMN_STATS", V1_1) => {
            "CREATE TABLE {S}.ducklake_table_column_stats(table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN);"
        }
        _ => unreachable!("unknown DDL slot {slot}"),
    }
}

/// All statements that create an empty catalog in `schema` at spec `v`,
/// including the initial snapshot and `main` schema rows the extension writes.
pub fn create_catalog(schema: &str, v: SpecVersion, data_path: &str) -> String {
    let mut out = format!("CREATE SCHEMA IF NOT EXISTS {schema};\n");
    for stmt in COMMON {
        let s = if stmt.starts_with('@') { variant(stmt, v) } else { stmt };
        out.push_str(s);
        out.push('\n');
    }
    if v == SpecVersion::V1_1 {
        out.push_str("CREATE TABLE {S}.ducklake_view_column_tag(view_id BIGINT, column_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR);\n");
    }
    out.push_str(&format!(
        "INSERT INTO {{S}}.ducklake_metadata (key, value) VALUES ('version', '{v}'), ('created_by', 'dlm-loadtest (DDL fallback)'), ('data_path', '{}'), ('encrypted', 'false');\n",
        data_path.replace('\'', "''")
    ));
    out.replace("{S}", schema)
}

/// Optional secondary indexes, measured as a mitigation variant. The extension
/// does not create these; an operator could add them to the catalog database.
pub const MITIGATION_INDEXES: &[&str] = &[
    "CREATE INDEX IF NOT EXISTS dlm_lt_data_file_table ON {S}.ducklake_data_file(table_id, begin_snapshot)",
    "CREATE INDEX IF NOT EXISTS dlm_lt_fcs_table_col ON {S}.ducklake_file_column_stats(table_id, column_id, data_file_id)",
    "CREATE INDEX IF NOT EXISTS dlm_lt_delete_file_table ON {S}.ducklake_delete_file(table_id)",
    "CREATE INDEX IF NOT EXISTS dlm_lt_tcs_table ON {S}.ducklake_table_column_stats(table_id, column_id)",
    "CREATE INDEX IF NOT EXISTS dlm_lt_table_stats_table ON {S}.ducklake_table_stats(table_id)",
    "CREATE INDEX IF NOT EXISTS dlm_lt_column_table ON {S}.ducklake_column(table_id)",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v11_adds_exactness_and_row_groups() {
        let v10 = create_catalog("lake", SpecVersion::V1_0, "/d/");
        let v11 = create_catalog("lake", SpecVersion::V1_1, "/d/");
        assert!(!v10.contains("min_is_exact"));
        assert!(v11.contains("min_is_exact"));
        assert!(v11.contains("row_group_count"));
        assert!(v11.contains("ducklake_view_column_tag"));
        assert!(!v11.contains("{S}"));
        assert_eq!(
            v11.matches("CREATE TABLE").count(),
            v10.matches("CREATE TABLE").count() + 1
        );
    }
}
