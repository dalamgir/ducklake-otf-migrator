//! Validation: invariant checks, independent-reader parity and reports.
//!
//! A table is marked migrated only after it passes every tier (design doc,
//! "Validation"):
//!
//! 1. [`tier1::check_plan`]: plan invariants, before commit (dlm-storage HEADs).
//! 2. [`tier2::check_catalog`]: catalog invariants, after commit (SQL on the
//!    catalog database through a small local connector, never the writer's code).
//! 3. [`tier3::check_parity`]: DuckLake vs an independent reader through the
//!    DuckDB CLI.
//! 4. [`tier4::check_time_travel`]: tier 3 at sampled historical snapshots
//!    (`AT (VERSION => n)` vs the source as of the mapped source id).
//!
//! Results go into a [`report::ValidationReport`] (JSON for `dlm.validation`,
//! Markdown for people).

pub mod catalog;
pub mod duckdb;
pub mod report;
pub mod tier1;
pub mod tier2;
pub mod tier3;
pub mod tier4;

pub use report::{Check, TableReport, Tier, TierReport, TierStatus, ValidationReport};
pub use tier1::{Tier1Options, check_plan};
pub use tier2::{TableExpectation, Tier2Options, check_catalog};
pub use tier3::{LakeTarget, ParityConfig, Partitioning, SourceReader, check_parity};
pub use tier4::{MigratedSnapshot, TimeTravelPoint, check_time_travel, migrated_snapshots, sample_snapshots};
