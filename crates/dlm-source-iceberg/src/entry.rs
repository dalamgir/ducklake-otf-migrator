//! Manifest lists and manifests: fetched through `dlm-storage`, parsed with
//! iceberg-rust's spec types, flattened into [`Entry`] with the manifest-list
//! inheritance rules applied.

use crate::convert;
use bytes::Bytes;
use dlm_model::footer::{ColumnStats, FileStats};
use dlm_model::ids::ObjectUrl;
use dlm_model::schema::FieldId;
use dlm_model::table::{ColumnBinding, DataFile, FileFormat, SpecId};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use futures_util::{StreamExt, TryStreamExt};
use iceberg::spec::{
    DataContentType, DataFileFormat, FormatVersion, Manifest, ManifestEntry, ManifestFile, ManifestList,
    ManifestStatus, Struct,
};
use std::collections::BTreeMap;

/// Iceberg reserved field id of `file_path` in position-delete files
/// (metadata_columns.rs RESERVED_FIELD_ID_DELETE_FILE_PATH).
pub const DELETE_FILE_PATH_FIELD_ID: i32 = 2147483546;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Existing,
    Added,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Content {
    Data,
    PositionDeletes,
    EqualityDeletes,
}

/// One manifest entry, with everything the reader needs and nothing tied to
/// iceberg-rust's lifetimes. Built from a parsed entry by [`Entry::from_manifest_entry`]
/// and directly in unit tests.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub status: Status,
    /// Snapshot that added (or, for DELETED, removed) the file; inherited.
    pub snapshot_id: i64,
    pub content: Content,
    pub key: ObjectUrl,
    pub format: DataFileFormat,
    pub file_size: u64,
    pub record_count: u64,
    pub spec_id: i32,
    /// Raw partition tuple, used for "same partition" comparisons.
    pub partition: Struct,
    /// Typed partition tuple in spec field order.
    pub partition_values: Vec<Value>,
    /// Data sequence number (inherited; 0 for v1).
    pub seq: i64,
    /// Data file a delete targets: `referenced_data_file`, or the
    /// `file_path` bounds of a position file when lower == upper.
    pub referenced: Option<ObjectUrl>,
    pub content_offset: Option<i64>,
    pub content_size: Option<i64>,
    pub equality_ids: Vec<i32>,
    pub stats: FileStats,
    pub first_row_id: Option<i64>,
}

/// Resolve a path from metadata: absolute URLs and paths are normalised,
/// relative paths are joined to the table location.
pub fn resolve(location: &ObjectUrl, path: &str) -> Result<ObjectUrl> {
    location.join(path)
}

impl Entry {
    /// Flatten a parsed manifest entry. Applies manifest-list inheritance
    /// (spec "Sequence Number Inheritance"; entry.rs `inherit_data`): a null
    /// snapshot id comes from the manifest's `added_snapshot_id`; a null data
    /// sequence number is inherited for ADDED entries, or for any entry when
    /// the manifest's sequence number is 0 (v1 and the initial sequence number).
    pub fn from_manifest_entry(
        e: &ManifestEntry,
        mf: &ManifestFile,
        partition_type: &iceberg::spec::StructType,
        location: &ObjectUrl,
    ) -> Result<Entry> {
        let df = e.data_file();
        if df.key_metadata().is_some_and(|k| !k.is_empty()) {
            return Err(DlmError::Unsupported(format!(
                "encrypted Iceberg file {} (key_metadata is set)",
                df.file_path()
            )));
        }
        let status = match e.status {
            ManifestStatus::Existing => Status::Existing,
            ManifestStatus::Added => Status::Added,
            ManifestStatus::Deleted => Status::Deleted,
        };
        let snapshot_id = e.snapshot_id.unwrap_or(mf.added_snapshot_id);
        let seq = match e.sequence_number {
            Some(s) => s,
            None if status == Status::Added || mf.sequence_number == 0 => mf.sequence_number,
            None => {
                return Err(DlmError::InvalidSource(format!(
                    "manifest entry {} in {} has no data sequence number and can't inherit one",
                    df.file_path(),
                    mf.manifest_path
                )));
            }
        };
        let content = match df.content_type() {
            DataContentType::Data => Content::Data,
            DataContentType::PositionDeletes => Content::PositionDeletes,
            DataContentType::EqualityDeletes => Content::EqualityDeletes,
        };
        let referenced = match df.referenced_data_file() {
            Some(p) => Some(resolve(location, &p)?),
            None if content == Content::PositionDeletes => {
                // delete_file_index.rs referenced_data_file(): a position file
                // whose file_path bounds are equal targets exactly that file.
                match (
                    df.lower_bounds().get(&DELETE_FILE_PATH_FIELD_ID),
                    df.upper_bounds().get(&DELETE_FILE_PATH_FIELD_ID),
                ) {
                    (Some(lo), Some(hi)) if lo == hi => match lo.literal() {
                        iceberg::spec::PrimitiveLiteral::String(p) => Some(resolve(location, p)?),
                        _ => None,
                    },
                    _ => None,
                }
            }
            None => None,
        };
        let stats = if content == Content::Data {
            file_stats(df)
        } else {
            FileStats::default()
        };
        Ok(Entry {
            status,
            snapshot_id,
            content,
            key: resolve(location, df.file_path())?,
            format: df.file_format(),
            file_size: df.file_size_in_bytes(),
            record_count: df.record_count(),
            spec_id: mf.partition_spec_id,
            partition_values: convert::partition_tuple(df.partition(), partition_type),
            partition: df.partition().clone(),
            seq,
            referenced,
            content_offset: df.content_offset(),
            content_size: df.content_size_in_bytes(),
            equality_ids: df.equality_ids().unwrap_or_default(),
            stats,
            first_row_id: df.first_row_id(),
        })
    }

    pub fn file_format(&self) -> FileFormat {
        match self.format {
            DataFileFormat::Parquet => FileFormat::Parquet,
            DataFileFormat::Orc => FileFormat::Orc,
            DataFileFormat::Avro => FileFormat::Avro,
            DataFileFormat::Puffin => FileFormat::Other,
        }
    }

    pub fn to_data_file(&self) -> DataFile {
        DataFile {
            key: self.key.clone(),
            format: self.file_format(),
            size: self.file_size,
            record_count: self.record_count,
            spec: SpecId(self.spec_id as i64),
            partition: self.partition_values.clone(),
            binding: ColumnBinding::FieldIds,
            writer_schema: None,
            stats: if self.stats.columns.is_empty() {
                None
            } else {
                Some(self.stats.clone())
            },
            etag: None,
            sequence_number: Some(self.seq),
        }
    }
}

/// Source stats from manifest metrics. Bounds were decoded from Iceberg's
/// single-value binary serialization by the manifest parser (against the
/// manifest's own schema); counts are copied. Bound exactness is unknown
/// (writers truncate strings and binaries), so the flags stay `None`.
fn file_stats(df: &iceberg::spec::DataFile) -> FileStats {
    let mut cols: BTreeMap<FieldId, ColumnStats> = BTreeMap::new();
    let mut ids: Vec<i32> = Vec::new();
    ids.extend(df.value_counts().keys());
    ids.extend(df.null_value_counts().keys());
    ids.extend(df.nan_value_counts().keys());
    ids.extend(df.lower_bounds().keys());
    ids.extend(df.upper_bounds().keys());
    ids.extend(df.column_sizes().keys());
    ids.sort_unstable();
    ids.dedup();
    for id in ids {
        let s = ColumnStats {
            value_count: df.value_counts().get(&id).copied(),
            null_count: df.null_value_counts().get(&id).copied(),
            nan_count: df.nan_value_counts().get(&id).copied(),
            min: df.lower_bounds().get(&id).map(convert::datum),
            max: df.upper_bounds().get(&id).map(convert::datum),
            min_is_exact: None,
            max_is_exact: None,
            column_size_bytes: df.column_sizes().get(&id).copied(),
        };
        cols.insert(FieldId(id as i64), s);
    }
    FileStats { columns: cols }
}

/// Fetch and parse a snapshot's manifest list.
pub async fn read_manifest_list(
    storage: &Storage,
    location: &ObjectUrl,
    path: &str,
    version: FormatVersion,
) -> Result<Vec<ManifestFile>> {
    let url = resolve(location, path)?;
    let bytes = storage.get(&url).await?;
    let list = ManifestList::parse_with_version(&bytes, version)
        .map_err(|e| DlmError::InvalidSource(format!("manifest list {url}: {e}")))?;
    let files: Vec<ManifestFile> = list.consume_entries().into_iter().collect();
    for mf in &files {
        if mf.key_metadata.as_ref().is_some_and(|k| !k.is_empty()) {
            return Err(DlmError::Unsupported(format!(
                "encrypted Iceberg manifest {} (key_metadata is set)",
                mf.manifest_path
            )));
        }
    }
    Ok(files)
}

/// Parse one manifest's bytes into entries.
pub fn parse_manifest(bytes: &Bytes, mf: &ManifestFile, location: &ObjectUrl) -> Result<Vec<Entry>> {
    let manifest = Manifest::parse_avro(bytes)
        .map_err(|e| DlmError::InvalidSource(format!("manifest {}: {e}", mf.manifest_path)))?;
    let (entries, meta) = manifest.into_parts();
    let ptype = meta
        .partition_spec
        .partition_type(&meta.schema)
        .map_err(|e| DlmError::InvalidSource(format!("manifest {}: partition type: {e}", mf.manifest_path)))?;
    entries
        .iter()
        .map(|e| Entry::from_manifest_entry(e, mf, &ptype, location))
        .collect()
}

/// Read many manifests with bounded concurrency, keeping manifest-list order.
/// Returns, per manifest, its entries.
pub async fn read_manifests(
    storage: &Storage,
    location: &ObjectUrl,
    manifests: &[ManifestFile],
    concurrency: usize,
) -> Result<Vec<Vec<Entry>>> {
    let futs: Vec<_> = manifests
        .iter()
        .map(|mf| async move {
            let url = resolve(location, &mf.manifest_path)?;
            let bytes = storage.get(&url).await?;
            parse_manifest(&bytes, mf, location)
        })
        .collect();
    futures_util::stream::iter(futs)
        .buffered(concurrency.max(1))
        .try_collect()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{DataFileBuilder, Datum, ManifestContentType, StructType};

    fn mf(seq: i64, snap: i64) -> ManifestFile {
        ManifestFile {
            manifest_path: "s3://b/t/metadata/m.avro".into(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: ManifestContentType::Deletes,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: snap,
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    #[test]
    fn inherits_sequence_and_resolves_position_file_target_from_bounds() {
        let loc = ObjectUrl::parse("s3://b/t").unwrap();
        let path = Datum::string("s3a://b/t/data/a.parquet");
        let df = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("data/del-1.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .record_count(3)
            .file_size_in_bytes(100)
            .lower_bounds([(DELETE_FILE_PATH_FIELD_ID, path.clone())].into())
            .upper_bounds([(DELETE_FILE_PATH_FIELD_ID, path)].into())
            .build()
            .unwrap();
        let e = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(df)
            .build();
        let got = Entry::from_manifest_entry(&e, &mf(7, 42), &StructType::new(vec![]), &loc).unwrap();
        assert_eq!(got.seq, 7);
        assert_eq!(got.snapshot_id, 42);
        assert_eq!(got.key.as_str(), "s3://b/t/data/del-1.parquet");
        assert_eq!(got.referenced.unwrap().as_str(), "s3://b/t/data/a.parquet");

        // EXISTING entry without a sequence number in a seq>0 manifest is invalid
        let df = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://b/t/data/x.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .record_count(1)
            .file_size_in_bytes(1)
            .build()
            .unwrap();
        let e = ManifestEntry::builder()
            .status(ManifestStatus::Existing)
            .data_file(df.clone())
            .build();
        assert!(Entry::from_manifest_entry(&e, &mf(7, 42), &StructType::new(vec![]), &loc).is_err());
        // ... but inherits 0 from a v1 (seq 0) manifest
        let got = Entry::from_manifest_entry(&e, &mf(0, 42), &StructType::new(vec![]), &loc).unwrap();
        assert_eq!(got.seq, 0);

        // key_metadata => refused
        let enc = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(df.file_path().into())
            .file_format(DataFileFormat::Parquet)
            .record_count(1)
            .file_size_in_bytes(1)
            .key_metadata(Some(vec![1, 2]))
            .build()
            .unwrap();
        let e = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(enc)
            .build();
        assert!(matches!(
            Entry::from_manifest_entry(&e, &mf(1, 1), &StructType::new(vec![]), &loc),
            Err(DlmError::Unsupported(_))
        ));
    }
}
