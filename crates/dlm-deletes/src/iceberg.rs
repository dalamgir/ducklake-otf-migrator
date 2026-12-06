//! Iceberg v2 position-delete files and v3 deletion vectors.
//!
//! A position-delete file has `file_path: string` (field id 2147483546) and
//! `pos: long` (2147483545), optionally `row`. Only `file_path` and `pos` are
//! read. DuckLake's reader applies Parquet deletes by `pos` alone
//! (ducklake `src/storage/ducklake_delete_filter.cpp` `ScanDeleteFile` reads
//! column 1 and never compares column 0), so a multi-target file must be
//! split per data file before it reaches DuckLake.

use crate::dv;
use arrow_array::{Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use bytes::Bytes;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::PositionSet;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use std::collections::BTreeMap;

/// Iceberg reserved field id of `file_path` in position deletes.
pub const DELETE_FILE_PATH_FIELD_ID: i32 = 2147483546;
/// Iceberg reserved field id of `pos` in position deletes.
pub const DELETE_POS_FIELD_ID: i32 = 2147483545;

/// Every row of a position-delete file, grouped by normalised `file_path`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SplitPositionFile {
    pub targets: BTreeMap<ObjectUrl, PositionSet>,
    /// Rows read (duplicates included), to compare with the manifest's
    /// `record_count`.
    pub rows: u64,
}

/// Read a position-delete file and group its positions by target.
pub async fn read_position_file(storage: &Storage, file: &ObjectUrl) -> Result<SplitPositionFile> {
    let bytes = storage.get(file).await?;
    parse_position_file(bytes, file, None)
}

/// Parse a position-delete file. With `only`, rows for other targets are
/// skipped (they are still counted in `rows`).
pub fn parse_position_file(bytes: Bytes, file: &ObjectUrl, only: Option<&ObjectUrl>) -> Result<SplitPositionFile> {
    let perr = |e: parquet::errors::ParquetError| DlmError::InvalidSource(format!("position delete file {file}: {e}"));
    // Skip any embedded Arrow schema so strings always come back as Utf8,
    // whatever dictionary/view type the writer used.
    let opts = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, opts).map_err(perr)?;
    let schema = builder.parquet_schema();
    let mut path_idx = None;
    let mut pos_idx = None;
    for (i, col) in schema.columns().iter().enumerate() {
        // Top-level leaves only (`row` is a struct and is skipped).
        if col.path().parts().len() != 1 {
            continue;
        }
        let basic = col.self_type().get_basic_info();
        let id = basic.has_id().then(|| basic.id());
        let name = col.name();
        if id == Some(DELETE_FILE_PATH_FIELD_ID) || (id.is_none() && name == "file_path") {
            path_idx = Some(i);
        } else if id == Some(DELETE_POS_FIELD_ID) || (id.is_none() && name == "pos") {
            pos_idx = Some(i);
        }
    }
    let (Some(path_idx), Some(pos_idx)) = (path_idx, pos_idx) else {
        return Err(DlmError::InvalidSource(format!(
            "position delete file {file}: no file_path/pos columns"
        )));
    };
    let mask = ProjectionMask::leaves(schema, [path_idx, pos_idx]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(64 * 1024)
        .build()
        .map_err(perr)?;
    // Projected columns keep file order.
    let (pcol, poscol) = if path_idx < pos_idx { (0, 1) } else { (1, 0) };

    let mut out = SplitPositionFile::default();
    // Delete files are sorted by file_path, so normalise each distinct run once.
    let mut last_raw: Option<String> = None;
    let mut last_url: Option<ObjectUrl> = None;
    for batch in reader {
        let batch: RecordBatch =
            batch.map_err(|e| DlmError::InvalidSource(format!("position delete file {file}: {e}")))?;
        let paths = batch.column(pcol);
        let pos = batch
            .column(poscol)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DlmError::InvalidSource(format!("position delete file {file}: pos is not int64")))?;
        let path_at = string_accessor(paths.as_ref(), file)?;
        for row in 0..batch.num_rows() {
            out.rows += 1;
            if paths.is_null(row) || pos.is_null(row) {
                return Err(DlmError::InvalidSource(format!(
                    "position delete file {file}: null file_path or pos at row {}",
                    out.rows - 1
                )));
            }
            let raw = path_at(row);
            if last_raw.as_deref() != Some(raw) {
                last_url = Some(ObjectUrl::parse(raw)?);
                last_raw = Some(raw.to_string());
            }
            let url = last_url.as_ref().unwrap();
            if only.is_some_and(|t| t != url) {
                continue;
            }
            let p = pos.value(row);
            if p < 0 {
                return Err(DlmError::InvalidSource(format!(
                    "position delete file {file}: negative pos {p} for {url}"
                )));
            }
            if let Some(set) = out.targets.get_mut(url) {
                set.0.insert(p as u64);
            } else {
                let mut set = PositionSet::default();
                set.0.insert(p as u64);
                out.targets.insert(url.clone(), set);
            }
        }
    }
    Ok(out)
}

fn string_accessor<'a>(a: &'a dyn Array, file: &ObjectUrl) -> Result<Box<dyn Fn(usize) -> &'a str + 'a>> {
    if let Some(s) = a.as_any().downcast_ref::<StringArray>() {
        return Ok(Box::new(move |i| s.value(i)));
    }
    if let Some(s) = a.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Box::new(move |i| s.value(i)));
    }
    if let Some(s) = a.as_any().downcast_ref::<StringViewArray>() {
        return Ok(Box::new(move |i| s.value(i)));
    }
    Err(DlmError::InvalidSource(format!(
        "position delete file {file}: file_path has type {}, expected string",
        a.data_type()
    )))
}

/// One ranged read of `[offset, offset + length)` from a Puffin file, then
/// length, magic and CRC checks and the portable roaring decode.
pub async fn read_iceberg_dv(storage: &Storage, puffin: &ObjectUrl, offset: u64, length: u64) -> Result<PositionSet> {
    if length < 12 {
        return Err(DlmError::InvalidSource(format!(
            "deletion vector {puffin}@{offset}: blob length {length} is shorter than 12"
        )));
    }
    let blob = storage.get_range(puffin, offset..offset + length).await?;
    if blob.len() as u64 != length {
        return Err(DlmError::InvalidSource(format!(
            "deletion vector {puffin}@{offset}: read {} bytes, expected {length}",
            blob.len()
        )));
    }
    dv::decode_framed_blob(&blob, &format!("{puffin}@{offset}"))
}
