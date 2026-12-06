//! Catalog caps: hard limits the planner enforces so a migration never pushes
//! a DuckLake catalog past the envelope measured by the milestone 0 load test.
//!
//! The defaults are provisional until the full load-test matrix has run. See
//! `docs/loadtest/RESULTS.md` for the numbers behind each value.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CatalogCaps {
    /// Snapshots in the whole catalog after the migration. Every snapshot adds
    /// a `ducklake_snapshot` and a `ducklake_snapshot_changes` row.
    pub max_snapshots: u64,
    /// Live data files in one table. Scan planning reads every live file row
    /// of the table being scanned.
    pub max_live_files_per_table: u64,
    /// Data file rows (live and ended) in the whole catalog.
    pub max_data_file_rows: u64,
    /// Columns with min/max stats per data file. Columns past this get
    /// count-only stats (design doc: skip_stats_columns).
    pub max_stats_columns_per_file: u32,
    /// Rows in `ducklake_table_column_stats`, live and dropped tables together.
    /// Every commit reads all of them (the PostHog bottleneck).
    pub max_table_column_stats_rows: u64,
    /// Files registered per catalog transaction during import.
    pub import_chunk_files: u64,
}

impl Default for CatalogCaps {
    fn default() -> Self {
        // Provisional values from the small-scale run; see docs/loadtest/RESULTS.md.
        CatalogCaps {
            max_snapshots: 1_000_000,
            max_live_files_per_table: 5_000_000,
            max_data_file_rows: 50_000_000,
            max_stats_columns_per_file: 32,
            max_table_column_stats_rows: 2_000_000,
            import_chunk_files: 50_000,
        }
    }
}

impl CatalogCaps {
    pub fn describe(&self) -> String {
        format!(
            "max_snapshots              {}\n\
             max_live_files_per_table   {}\n\
             max_data_file_rows         {}\n\
             max_stats_columns_per_file {}\n\
             max_table_column_stats_rows {}\n\
             import_chunk_files         {}",
            self.max_snapshots,
            self.max_live_files_per_table,
            self.max_data_file_rows,
            self.max_stats_columns_per_file,
            self.max_table_column_stats_rows,
            self.import_chunk_files
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_config_keeps_defaults() {
        let caps: CatalogCaps = serde_json::from_str("{\"max_snapshots\": 10}").unwrap();
        assert_eq!(caps.max_snapshots, 10);
        assert_eq!(caps.import_chunk_files, CatalogCaps::default().import_chunk_files);
    }
}
