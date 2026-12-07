//! DuckLake catalog writer: spec adapters (1.0, 1.1, later 2.0), backends
//! (Postgres, SQLite; DuckDB file later), stats encoding and the commit
//! protocol that turns a [`dlm_model::plan::MigrationPlan`] into DuckLake
//! snapshots.
//!
//! Entry points used by the CLI:
//! - [`CatalogConnection::connect`] / [`CatalogConnection::open`]
//! - [`bootstrap_with_duckdb`] / [`bootstrap_with_ddl`]
//! - [`prepare_catalog`], [`catalog_usage`], [`target_features`]
//! - [`apply()`]

pub mod apply;
pub mod backend;
pub mod bootstrap;
pub mod connection;
pub mod ddl;
pub mod encode;
pub mod options;
pub mod prepare;
pub mod spec;

pub use apply::{AUTHOR, ApplyOptions, ApplyReport, CommittedSnapshot, SnapshotTimePolicy, apply, catalog_path};
pub use backend::{BackendKind, CatalogBackend};
pub use bootstrap::{DUCKDB_BIN_ENV, bootstrap_with_ddl, bootstrap_with_duckdb, duckdb_bin_from_env};
pub use connection::{CatalogConfig, CatalogConnection, CatalogUrl};
pub use options::{OptionOutcome, apply_catalog_options, parse_interval};
pub use prepare::{CATALOG_INDEXES, catalog_usage, has_catalog_indexes, prepare_catalog, target_features};
pub use spec::{CatalogTable, SpecAdapter, adapter_for, adapter_for_spec};
