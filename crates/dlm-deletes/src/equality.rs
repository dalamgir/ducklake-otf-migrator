//! Iceberg equality deletes (milestone 4).
//!
//! TODO(M4): resolve `DeleteChange::Equality` into per-data-file position
//! sets by scanning only the key columns (`equality_ids`) of the data files
//! in scope: data sequence number < the delete's sequence number, and the
//! same partition unless the scope is `PartitionScope::Global` (iceberg-rust
//! `delete_file_index.rs` rules). Match with null = null, record matching
//! positions, and emit `DeleteChange::Positions { source: Materialized(..) }`.
//! In full-history mode this repeats per historical point. Until then the
//! readers raise `BlockerKind::EqualityDeletes` and the planner routes such
//! tables to rewrite or refuse.
