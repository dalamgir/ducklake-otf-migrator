//! Fallback rewrite path: rewrite a table into DuckLake through the official
//! DuckLake extension, for tables the metadata-only writer can't express
//! (design doc, "Architecture overview": the third executor).
//!
//! Routes here (planner `Route::Rewrite`): non-Parquet files (ORC, Avro,
//! text), types DuckLake can't bind metadata-only, physical type drift,
//! non-`k=v` partition layouts (until upstream fix #1), Hudi MOR log files
//! and Hive ACID deltas (design answers 9 and 10: key-based deletes need new
//! rows), equality deletes before milestone 4, and GDPR-scope tables whose
//! soft-deleted rows must not survive the migration.
//!
//! How: the DuckDB CLI (`DLM_DUCKDB_BIN`) runs
//!
//! ```text
//! ATTACH 'ducklake:<catalog>' AS __dlm_rw (DATA_PATH ...);
//! BEGIN; CREATE SCHEMA IF NOT EXISTS ...; CREATE TABLE ... (planned columns);
//!        ALTER TABLE ... SET PARTITIONED BY (...); CALL set_commit_message(...); COMMIT;
//! BEGIN; CALL set_option(...); COMMIT;
//! -- per batch (partition group), one transaction = one DuckLake snapshot:
//! BEGIN; CALL __dlm_rw.set_commit_message('ducklake-migrate', ..., extra_info => '{...}');
//!        INSERT INTO __dlm_rw.s.t (cols) SELECT <projection> FROM <source relation>; COMMIT;
//! ```
//!
//! where the source relation is `iceberg_scan(...)`, `read_parquet([...])`
//! with catalog partition values joined per file (non-`k=v` layouts),
//! `read_csv`/`read_json` for text tables, or a Parquet file staged by
//! `scripts/reference_reader.py` (Delta, Hudi MOR snapshots, ORC).
//!
//! Output is DuckLake-owned from birth: [`RewriteReport::files`] lists every
//! file written so the ledger records `owner = ducklake`. The source is never
//! written. [`sql`] builds every statement without DuckDB.

pub mod batch;
pub mod cli;
pub mod exec;
pub mod progress;
pub mod source;
pub mod sql;

#[cfg(test)]
mod tests;

pub use batch::{Batch, BatchLimits, BatchScope};
pub use exec::{FileOwner, RewriteConfig, RewriteReport, WrittenFile, extra_info, rewrite_table};
pub use progress::{CatalogOnlyProgress, JsonFileProgress, ProgressStore, RewriteProgress};
pub use source::{RelationKind, SourceFile, SourceRelation};
pub use sql::{RewriteSql, build_rewrite_sql};
