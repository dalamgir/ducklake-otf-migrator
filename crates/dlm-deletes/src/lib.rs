//! Turns every source delete into per-data-file position sets and writes
//! DuckLake delete files (design doc, "Delete handling").
//!
//! Source delete files are never registered in DuckLake. Each one is
//! materialised into a [`PositionSet`] per data file and re-emitted as a new
//! DuckLake-layout Parquet delete file, because:
//!
//! * DuckLake applies Parquet deletes by `pos` only and ignores `file_path`
//!   (ducklake `src/storage/ducklake_delete_filter.cpp` `ScanDeleteFile`), so
//!   a multi-target Iceberg file would delete the wrong rows;
//! * it ORs every blob of a Puffin file whose blobs lack
//!   `ducklake-snapshot-id` (`ScanDeletionVectorFile`), so an Iceberg Puffin
//!   file holding one DV per data file can't be registered as is;
//! * re-emitted files can't be destroyed by the source's GC.
//!
//! Entry points: [`materialize`], [`split_position_file`],
//! [`resolve_position_files`], [`resolve_equality_deletes`] and
//! [`DuckLakeDeleteWriter`].
//!
//! Pipeline order: reader -> [`resolve_position_files`] ->
//! [`resolve_equality_deletes`] -> footers -> planner -> apply (with
//! [`DuckLakeDeleteWriter`]).

pub mod delta;
pub mod dv;
pub mod equality;
pub mod iceberg;
mod resolve;
mod writer;

pub use equality::{
    EqualityContext, EqualityIndex, EqualityOptions, EqualityReport, LoadedEqualityDelete, ScanResult,
    UnresolvedEquality, load_equality_delete, resolve_equality_deletes,
};
pub use resolve::{DropReason, DroppedPositions, ResolveReport, resolve_position_files, resolve_position_files_from};
pub use writer::{DuckLakeDeleteWriter, delete_file_name, encode_delete_parquet};

use dlm_model::Result;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::{PositionSet, PositionSource};
use dlm_storage::Storage;
use std::collections::BTreeMap;

/// The positions `source` deletes from the data file `target`.
///
/// * `IcebergPositionFile`: reads the Parquet delete file and keeps rows
///   whose `file_path` normalises (via [`ObjectUrl::parse`], so `s3a://`
///   matches `s3://`) to `target`.
/// * `IcebergDv`: one ranged read, then length, magic and CRC checks.
/// * `DeltaDv`: inline, relative-uuid or absolute; one ranged read; size,
///   magic, CRC and descriptor cardinality checks.
/// * `Materialized`: a clone.
pub async fn materialize(storage: &Storage, source: &PositionSource, target: &ObjectUrl) -> Result<PositionSet> {
    match source {
        PositionSource::IcebergPositionFile { path, .. } => {
            let bytes = storage.get(path).await?;
            let mut split = iceberg::parse_position_file(bytes, path, Some(target))?;
            Ok(split.targets.remove(target).unwrap_or_default())
        }
        PositionSource::IcebergDv { puffin, offset, length } => {
            iceberg::read_iceberg_dv(storage, puffin, *offset, *length).await
        }
        PositionSource::DeltaDv(d) => delta::read_delta_dv(storage, d).await,
        PositionSource::Materialized(set) => Ok(set.clone()),
    }
}

/// Every target of an Iceberg position-delete file with its positions.
pub async fn split_position_file(storage: &Storage, file: &ObjectUrl) -> Result<BTreeMap<ObjectUrl, PositionSet>> {
    Ok(iceberg::read_position_file(storage, file).await?.targets)
}
