//! Footer-only Parquet reads: physical schema, field ids, row groups,
//! footer_size and column stats with exactness flags.
//!
//! [`read_footer`] issues one suffix read of [`FOOTER_PREFETCH`] bytes (one
//! ranged read when the size is known) and a second ranged read only when the
//! serialized `FileMetaData` is larger. The footer is decoded with
//! `parquet`'s metadata decoder (`ParquetMetaDataReader::decode_metadata`);
//! no page index, no data pages, no Arrow.
//!
//! Version: `parquet` 58, the major `iceberg` 0.11 depends on
//! (`parquet = "^58.4"`), so the workspace builds one parquet.
//!
//! Footer columns are reported by physical path and Parquet field id only.
//! Mapping them to table columns is the planner's job.
//!
//! Statistic conversion and exactness rules are documented in `stats.rs`.

mod raw;
mod stats;

use bytes::{Bytes, BytesMut};
use dlm_model::footer::{FooterColumn, FooterInfo};
use dlm_model::ids::ObjectUrl;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use futures_util::Stream;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::schema::types::Type as SchemaType;

/// Bytes fetched from the end of the file in the first request.
pub const FOOTER_PREFETCH: u64 = 64 * 1024;

const MAGIC: &[u8; 4] = b"PAR1";
const MAGIC_ENCRYPTED: &[u8; 4] = b"PARE";

/// Read and decode the footer of the Parquet file at `url`. Pass the file
/// size when the source metadata already has it: the first read is then a
/// plain ranged GET and `FooterInfo::file_size` is that size.
pub async fn read_footer(storage: &Storage, url: &ObjectUrl, known_size: Option<u64>) -> Result<FooterInfo> {
    let (tail, file_size) = match known_size {
        Some(size) => {
            if size < 12 {
                return Err(invalid(url, format!("file of {size} bytes is too small for Parquet")));
            }
            let start = size.saturating_sub(FOOTER_PREFETCH);
            (storage.get_range(url, start..size).await?, size)
        }
        None => storage.get_suffix(url, FOOTER_PREFETCH).await?,
    };
    let meta_len = footer_len(url, &tail, file_size)?;
    let needed = meta_len + 8;
    let metadata = if needed <= tail.len() as u64 {
        tail.slice(tail.len() - needed as usize..tail.len() - 8)
    } else {
        let start = file_size - needed;
        let end = file_size - tail.len() as u64;
        let head = storage.get_range(url, start..end).await?;
        if head.len() as u64 != end - start {
            return Err(invalid(url, "short read of footer"));
        }
        let mut buf = BytesMut::with_capacity(needed as usize - 8);
        buf.extend_from_slice(&head);
        buf.extend_from_slice(&tail[..tail.len() - 8]);
        buf.freeze()
    };
    parse_metadata(&metadata, file_size).map_err(|e| prefix_err(url, e))
}

/// Read footers of many files with at most `concurrency` in flight. Results
/// are in input order. Sizes come from the suffix reads; use
/// [`footer_stream`] to pass known sizes.
pub async fn read_footers(
    storage: &Storage,
    urls: &[ObjectUrl],
    concurrency: usize,
) -> Vec<(ObjectUrl, Result<FooterInfo>)> {
    dlm_storage::map_concurrent(urls.iter(), concurrency, |u| async move {
        (u.clone(), read_footer(storage, u, None).await)
    })
    .await
}

/// Stream footers as they complete (unordered), at most `concurrency` in
/// flight, for scans too large to hold in memory at once.
pub fn footer_stream<'a, I>(
    storage: &'a Storage,
    files: I,
    concurrency: usize,
) -> impl Stream<Item = (ObjectUrl, Result<FooterInfo>)> + 'a
where
    I: IntoIterator<Item = (ObjectUrl, Option<u64>)> + 'a,
    I::IntoIter: 'a,
{
    dlm_storage::stream_concurrent(files, concurrency, move |(u, size)| async move {
        let r = read_footer(storage, &u, size).await;
        (u, r)
    })
}

fn invalid(url: &ObjectUrl, msg: impl std::fmt::Display) -> DlmError {
    DlmError::InvalidSource(format!("{url}: {msg}"))
}

fn prefix_err(url: &ObjectUrl, e: DlmError) -> DlmError {
    match e {
        DlmError::InvalidSource(m) => DlmError::InvalidSource(format!("{url}: {m}")),
        DlmError::Unsupported(m) => DlmError::Unsupported(format!("{url}: {m}")),
        other => other,
    }
}

/// Validate the 8-byte trailer and return the metadata length.
fn footer_len(url: &ObjectUrl, tail: &Bytes, file_size: u64) -> Result<u64> {
    if tail.len() < 8 || file_size < 12 {
        return Err(invalid(url, "file too small for Parquet"));
    }
    let trailer = &tail[tail.len() - 8..];
    let magic: &[u8; 4] = trailer[4..].try_into().expect("4 bytes");
    if magic == MAGIC_ENCRYPTED {
        return Err(DlmError::Unsupported(format!("{url}: encrypted Parquet footer (PARE)")));
    }
    if magic != MAGIC {
        return Err(invalid(url, "not a Parquet file (missing PAR1 trailer)"));
    }
    let len = u64::from(u32::from_le_bytes(trailer[..4].try_into().expect("4 bytes")));
    // Leading magic (4) + metadata + length (4) + magic (4).
    if len + 12 > file_size {
        return Err(invalid(
            url,
            format!("footer length {len} exceeds file size {file_size}"),
        ));
    }
    Ok(len)
}

/// Decode serialized `FileMetaData` (the `footer_size` bytes before the
/// trailer). Exposed for callers that already hold the bytes.
pub fn parse_metadata(metadata: &[u8], file_size: u64) -> Result<FooterInfo> {
    let md = ParquetMetaDataReader::decode_metadata(metadata)
        .map_err(|e| DlmError::InvalidSource(format!("parquet footer: {e}")))?;
    let raw = raw::scan(metadata)?;
    let fmd = md.file_metadata();
    let schema = fmd.schema_descr();
    let created_by = fmd.created_by().map(str::to_string);
    let never_truncates = stats::writer_never_truncates(created_by.as_deref());

    let leaves = leaf_paths(schema.root_schema());
    if leaves.len() != schema.num_columns() {
        return Err(DlmError::InvalidSource(format!(
            "parquet footer: schema walk found {} leaves, descriptor has {}",
            leaves.len(),
            schema.num_columns()
        )));
    }
    let num_rgs = md.num_row_groups();
    if raw.chunks.len() != num_rgs {
        return Err(DlmError::InvalidSource(
            "parquet footer: row group count mismatch".into(),
        ));
    }

    let mut columns = Vec::with_capacity(leaves.len());
    for (i, (path, path_ids)) in leaves.into_iter().enumerate() {
        let descr = schema.column(i);
        let order = raw.column_orders.as_ref().and_then(|o| o.get(i).copied());
        let mut agg = stats::Agg::new(stats::ColumnContext::new(&descr, order, never_truncates));
        for (rg_idx, rg) in md.row_groups().iter().enumerate() {
            let cc = rg.columns().get(i).ok_or_else(|| {
                DlmError::InvalidSource(format!("parquet footer: row group {rg_idx} lacks column {i}"))
            })?;
            let raw_cc = raw.chunks[rg_idx].get(i).copied().unwrap_or_default();
            agg.add(cc, raw_cc);
        }
        let self_type = descr.self_type();
        let field_id = self_type
            .get_basic_info()
            .has_id()
            .then(|| self_type.get_basic_info().id());
        columns.push(FooterColumn {
            path,
            field_id,
            path_field_ids: path_ids,
            physical_type: descr.physical_type().to_string(),
            logical_type: stats::render_logical(&descr),
            stats: agg.finish(),
        });
    }

    let has_field_ids = !columns.is_empty() && columns.iter().all(|c| c.field_id.is_some());
    Ok(FooterInfo {
        footer_size: metadata.len() as u64,
        file_size,
        num_rows: u64::try_from(fmd.num_rows()).unwrap_or(0),
        row_group_count: num_rgs as u64,
        has_field_ids,
        columns,
        created_by,
    })
}

/// Leaves in schema order with their physical name path and the field ids
/// along it (root's children first; the unnamed schema root is excluded).
fn leaf_paths(root: &SchemaType) -> Vec<(Vec<String>, Vec<Option<i32>>)> {
    fn walk(
        t: &SchemaType,
        names: &mut Vec<String>,
        ids: &mut Vec<Option<i32>>,
        out: &mut Vec<(Vec<String>, Vec<Option<i32>>)>,
    ) {
        let info = t.get_basic_info();
        names.push(t.name().to_string());
        ids.push(info.has_id().then(|| info.id()));
        if t.is_primitive() {
            out.push((names.clone(), ids.clone()));
        } else {
            for f in t.get_fields() {
                walk(f, names, ids, out);
            }
        }
        names.pop();
        ids.pop();
    }
    let mut out = Vec::new();
    for f in root.get_fields() {
        walk(f, &mut Vec::new(), &mut Vec::new(), &mut out);
    }
    out
}
