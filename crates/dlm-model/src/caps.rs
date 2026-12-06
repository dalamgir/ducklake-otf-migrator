//! Catalog caps: hard limits the planner enforces so a migration never pushes
//! a DuckLake catalog past the envelope measured by the milestone 0 load test.
//!
//! The defaults come from the small matrix in `docs/loadtest/RESULTS.md`
//! (Postgres 16, 4 cores, DuckLake extension at v2.0-cyanoptera 1f386d5).
//! Each one is the largest value that was measured and stayed within the
//! latency budget there; none is extrapolated. Raise them only with a new
//! load-test result.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CatalogCaps {
    /// Snapshots in the whole catalog after the migration. 10k to 1M made no
    /// measurable difference to any query; 1M is the largest value tested.
    pub max_snapshots: u64,
    /// Live data files in one table. With the catalog indexes, planning a
    /// pruned scan costs about 1 s per million live files in the table.
    pub max_live_files_per_table: u64,
    /// Data file rows (live and ended) in the whole catalog. With the catalog
    /// indexes, other tables' files do not slow a scan; 10M is the largest
    /// value tested on the test machine's disk.
    pub max_data_file_rows: u64,
    /// Columns with min/max stats per data file. Columns past this get
    /// count-only stats (design doc: skip_stats_columns). Not yet varied.
    pub max_stats_columns_per_file: u32,
    /// Rows in `ducklake_table_column_stats`, live and dropped tables
    /// together. The extension reads all of them on the first scan or insert
    /// in each connection and on every commit retry: about 1 s per million.
    pub max_table_column_stats_rows: u64,
    /// Files registered per catalog transaction during import. Not yet measured.
    pub import_chunk_files: u64,
    /// Refuse to apply a plan unless the catalog database has the secondary
    /// indexes from `docs/loadtest/RESULTS.md`. Without them, planning a scan
    /// of any table reads every file row in the catalog.
    pub require_catalog_indexes: bool,
}

impl Default for CatalogCaps {
    fn default() -> Self {
        CatalogCaps {
            max_snapshots: 1_000_000,
            max_live_files_per_table: 1_000_000,
            max_data_file_rows: 10_000_000,
            max_stats_columns_per_file: 32,
            max_table_column_stats_rows: 1_000_000,
            import_chunk_files: 50_000,
            require_catalog_indexes: true,
        }
    }
}

impl CatalogCaps {
    pub fn describe(&self) -> String {
        format!(
            "max_snapshots                {}\n\
             max_live_files_per_table     {}\n\
             max_data_file_rows           {}\n\
             max_stats_columns_per_file   {}\n\
             max_table_column_stats_rows  {}\n\
             import_chunk_files           {}\n\
             require_catalog_indexes      {}",
            self.max_snapshots,
            self.max_live_files_per_table,
            self.max_data_file_rows,
            self.max_stats_columns_per_file,
            self.max_table_column_stats_rows,
            self.import_chunk_files,
            self.require_catalog_indexes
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
        assert!(caps.require_catalog_indexes);
    }
}
