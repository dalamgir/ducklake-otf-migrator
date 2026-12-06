//! Preparing a catalog for migration and describing what it holds.

use crate::connection::CatalogConnection;
use crate::spec::adapter_for_spec;
use dlm_model::Result;
use dlm_model::plan::{CatalogUsage, TargetFeatures};
use dlm_model::spec::SpecVersion;

/// The six secondary indexes from milestone 0 (docs/loadtest/RESULTS.md,
/// "Mitigation indexes"): `(name, table, columns)`. The extension creates
/// only primary keys and ignores extra indexes, so adding them is reversible
/// and changes no spec.
pub const CATALOG_INDEXES: [(&str, &str, &[&str]); 6] = [
    (
        "dlm_data_file_table_begin",
        "ducklake_data_file",
        &["table_id", "begin_snapshot"],
    ),
    (
        "dlm_file_column_stats_table_column_file",
        "ducklake_file_column_stats",
        &["table_id", "column_id", "data_file_id"],
    ),
    ("dlm_delete_file_table", "ducklake_delete_file", &["table_id"]),
    (
        "dlm_table_column_stats_table_column",
        "ducklake_table_column_stats",
        &["table_id", "column_id"],
    ),
    ("dlm_table_stats_table", "ducklake_table_stats", &["table_id"]),
    ("dlm_column_table", "ducklake_column", &["table_id"]),
];

/// Create the M0 secondary indexes where no index with the same leading
/// columns exists yet. Returns the names of the indexes created.
pub async fn prepare_catalog(conn: &mut CatalogConnection) -> Result<Vec<String>> {
    let mut created = Vec::new();
    for (name, table, cols) in CATALOG_INDEXES {
        if has_index(conn, table, cols).await? {
            continue;
        }
        let sql = format!(
            "CREATE INDEX IF NOT EXISTS {} ON {{T:{table}}} ({})",
            crate::backend::quote_ident(name),
            cols.join(", ")
        );
        conn.backend.execute_batch(&sql).await?;
        created.push(name.to_string());
    }
    Ok(created)
}

async fn has_index(conn: &mut CatalogConnection, table: &str, cols: &[&str]) -> Result<bool> {
    let indexes = conn.backend.index_columns(table).await?;
    Ok(indexes
        .iter()
        .any(|idx| idx.len() >= cols.len() && idx.iter().zip(cols).all(|(have, want)| have.eq_ignore_ascii_case(want))))
}

/// True when all six M0 indexes (or equivalents with the same leading
/// columns) exist.
pub async fn has_catalog_indexes(conn: &mut CatalogConnection) -> Result<bool> {
    for (_, table, cols) in CATALOG_INDEXES {
        if !has_index(conn, table, cols).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn count(conn: &mut CatalogConnection, table: &str) -> Result<u64> {
    let rows = conn
        .backend
        .query(&format!("SELECT COUNT(*) FROM {{T:{table}}}"), &[])
        .await?;
    Ok(rows.first().and_then(|r| r[0].as_i64()).unwrap_or(0).max(0) as u64)
}

/// What the catalog holds now, for the planner's cap checks.
pub async fn catalog_usage(conn: &mut CatalogConnection) -> Result<CatalogUsage> {
    let snapshots = count(conn, "ducklake_snapshot").await?;
    let data_file_rows = count(conn, "ducklake_data_file").await?;
    let table_column_stats_rows = count(conn, "ducklake_table_column_stats").await?;
    let rows = conn
        .backend
        .query(
            "SELECT s.schema_name, t.table_name, \
                    (SELECT COUNT(*) FROM {T:ducklake_data_file} df \
                      WHERE df.table_id = t.table_id AND df.end_snapshot IS NULL) \
             FROM {T:ducklake_table} t \
             JOIN {T:ducklake_schema} s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL \
             WHERE t.end_snapshot IS NULL \
             ORDER BY s.schema_name, t.table_name",
            &[],
        )
        .await?;
    let mut usage = CatalogUsage {
        spec: Some(conn.spec()),
        snapshots,
        data_file_rows,
        table_column_stats_rows,
        has_catalog_indexes: has_catalog_indexes(conn).await?,
        ..Default::default()
    };
    for r in rows {
        let name = format!(
            "{}.{}",
            r[0].as_string().unwrap_or_default(),
            r[1].as_string().unwrap_or_default()
        );
        usage
            .live_files_per_table
            .insert(name.clone(), r[2].as_i64().unwrap_or(0).max(0) as u64);
        usage.existing_tables.push(name);
    }
    Ok(usage)
}

/// What a catalog at `spec` can express, for the planner.
pub fn target_features(spec: SpecVersion) -> TargetFeatures {
    adapter_for_spec(spec).target_features()
}
