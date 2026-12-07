//! Reading equality key columns from Parquet: locate a key field in a file
//! (by field id, or by a name map for files without ids), fetch only the
//! column chunks that hold it, and turn Arrow values into normalised
//! [`Value`]s that compare the way Iceberg's Java reader does.
//!
//! Value semantics follow Java `StructLikeSet`/`StructLikeWrapper`, which
//! compares with `Comparators.forType` (api/.../types/Comparators.java):
//! `Comparator.naturalOrder()` for primitives, so floats compare like
//! `Double.compareTo` (NaN equals NaN, -0.0 differs from 0.0), strings by
//! content, binary/fixed/uuid by bytes. Nulls match nulls: the spec's
//! "Equality Delete Files" example (`id = 4 AND category IS NULL`) and
//! iceberg-rust `caching_delete_file_loader.rs`
//! `parse_equality_deletes_record_batch_stream` (`IS NULL` for a null delete
//! value). A field under a null struct reads as null (spec: "if a parent
//! struct column is null it implies the leaf column is null"; iceberg-rust
//! `push_struct_nulls_down`).

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType as ArrowType, TimeUnit as ArrowUnit};
use bytes::{Buf, Bytes};
use dlm_model::ids::ObjectUrl;
use dlm_model::schema::{DataType, Field, FieldId, TimeUnit};
use dlm_model::table::{NameMap, NameMapEntry};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use parquet::schema::types::{SchemaDescriptor, Type};
use std::sync::Arc;

/// Bytes fetched from the end of a file for its footer on the first try.
const FOOTER_GUESS: u64 = 64 * 1024;
/// Column-chunk ranges closer than this are fetched in one request.
const COALESCE_GAP: u64 = 256 * 1024;
const BATCH_ROWS: usize = 64 * 1024;

/// A key field of the table: its ancestors (outermost first, for fields
/// nested in structs) and itself.
#[derive(Debug, Clone)]
pub(crate) struct KeyField {
    pub path: Vec<Field>,
}

impl KeyField {
    pub fn id(&self) -> FieldId {
        self.path.last().expect("non-empty path").id
    }
    pub fn leaf(&self) -> &Field {
        self.path.last().expect("non-empty path")
    }
}

/// How a file's columns are found.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Naming<'a> {
    /// Parquet field ids; when the file has none, use the map if given.
    FieldIds(Option<&'a NameMap>),
    /// Physical names from this map (Iceberg name mapping).
    Map(&'a NameMap),
    /// Field ids, then the map, then the schema's physical names. Used for
    /// delete files, which Iceberg writers always write with field ids.
    Lenient(Option<&'a NameMap>),
}

/// Where a key field is in one file.
#[derive(Debug, Clone)]
enum Located {
    /// Leaf column index and the physical name path.
    Column { leaf: usize, names: Vec<String> },
    /// The file doesn't have the field: every row reads its initial default
    /// (or null), per the spec's projection rules.
    Absent(Value),
}

/// Key values of a batch of rows: one column of values per key field.
pub(crate) struct KeyBatch {
    /// Position of the first row in the file.
    pub first_row: u64,
    pub rows: usize,
    pub columns: Vec<Vec<Value>>,
}

/// A remote file of which only some byte ranges were fetched.
struct SparseFile {
    len: u64,
    /// Sorted, non-overlapping (start, bytes).
    chunks: Vec<(u64, Bytes)>,
}

impl SparseFile {
    fn slice(&self, start: u64, length: Option<usize>) -> parquet::errors::Result<Bytes> {
        let i = self.chunks.partition_point(|(s, _)| *s <= start);
        if i > 0 {
            let (s, b) = &self.chunks[i - 1];
            let off = (start - s) as usize;
            let end = match length {
                Some(l) => off + l,
                None => b.len(),
            };
            if off <= b.len() && end <= b.len() {
                return Ok(b.slice(off..end));
            }
        }
        Err(parquet::errors::ParquetError::General(format!(
            "equality scan: byte range at {start} (+{length:?}) was not fetched"
        )))
    }
}

impl Length for SparseFile {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for SparseFile {
    type T = bytes::buf::Reader<Bytes>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.slice(start, None)?.reader())
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.slice(start, Some(length))
    }
}

fn perr(file: &ObjectUrl) -> impl Fn(parquet::errors::ParquetError) -> DlmError + '_ {
    move |e| DlmError::InvalidSource(format!("equality scan of {file}: {e}"))
}

/// Read the footer with one suffix request (two if the footer is large).
async fn read_metadata(
    storage: &Storage,
    file: &ObjectUrl,
    known_size: Option<u64>,
    bytes_read: &mut u64,
) -> Result<(ParquetMetaData, u64)> {
    let (tail, size) = match known_size {
        Some(size) if size > 0 => {
            let start = size.saturating_sub(FOOTER_GUESS);
            (storage.get_range(file, start..size).await?, size)
        }
        _ => storage.get_suffix(file, FOOTER_GUESS).await?,
    };
    *bytes_read += tail.len() as u64;
    if tail.len() < 8 || &tail[tail.len() - 4..] != b"PAR1" {
        return Err(DlmError::InvalidSource(format!(
            "{file} is not a Parquet file (no PAR1 footer)"
        )));
    }
    let n = tail.len();
    let meta_len = u32::from_le_bytes(tail[n - 8..n - 4].try_into().expect("4 bytes")) as u64;
    let buf = if meta_len + 8 <= n as u64 {
        tail.slice(n - 8 - meta_len as usize..n - 8)
    } else {
        if meta_len + 8 > size {
            return Err(DlmError::InvalidSource(format!(
                "{file}: footer length {meta_len} exceeds the file size {size}"
            )));
        }
        let b = storage.get_range(file, size - 8 - meta_len..size - 8).await?;
        *bytes_read += b.len() as u64;
        b
    };
    let meta = ParquetMetaDataReader::decode_metadata(&buf).map_err(perr(file))?;
    Ok((meta, size))
}

/// True when the file's top-level columns carry Parquet field ids.
fn has_field_ids(schema: &SchemaDescriptor) -> bool {
    schema
        .root_schema()
        .get_fields()
        .iter()
        .any(|f| f.get_basic_info().has_id())
}

fn child_by_id(group: &Type, id: FieldId) -> Option<&Arc<Type>> {
    if !group.is_group() {
        return None;
    }
    group.get_fields().iter().find(|f| {
        let b = f.get_basic_info();
        b.has_id() && b.id() as i64 == id.0
    })
}

fn map_entry(entries: &[NameMapEntry], id: FieldId) -> Option<&NameMapEntry> {
    entries.iter().find(|e| e.field_id == id && !e.is_partition)
}

/// Physical name path of `key` in a file, or None if the file lacks it.
fn physical_path(schema: &SchemaDescriptor, key: &KeyField, naming: Naming<'_>) -> Result<Option<Vec<String>>> {
    let by_ids = || {
        let mut group: &Type = schema.root_schema();
        let mut names = vec![];
        for f in &key.path {
            let c = child_by_id(group, f.id)?;
            names.push(c.name().to_string());
            group = c.as_ref();
        }
        Some(names)
    };
    let by_map = |map: &NameMap| {
        let mut entries: &[NameMapEntry] = &map.entries;
        let mut names = vec![];
        for f in &key.path {
            let e = map_entry(entries, f.id)?;
            names.push(e.source_name.clone());
            entries = &e.children;
        }
        Some(names)
    };
    let ids = has_field_ids(schema);
    Ok(match naming {
        Naming::FieldIds(_) if ids => by_ids(),
        Naming::Lenient(_) if ids => by_ids(),
        Naming::FieldIds(Some(map)) | Naming::Map(map) | Naming::Lenient(Some(map)) => by_map(map),
        Naming::FieldIds(None) => {
            return Err(DlmError::InvalidSource(
                "the file has no Parquet field ids and the table has no name mapping \
                 (schema.name-mapping.default)"
                    .into(),
            ));
        }
        Naming::Lenient(None) => Some(key.path.iter().map(|f| f.physical().to_string()).collect()),
    })
}

fn locate(schema: &SchemaDescriptor, key: &KeyField, naming: Naming<'_>) -> Result<Located> {
    let absent = || Located::Absent(normalise(key.leaf().initial_default.clone().unwrap_or(Value::Null)));
    let Some(names) = physical_path(schema, key, naming)? else {
        return Ok(absent());
    };
    for (i, col) in schema.columns().iter().enumerate() {
        let parts = col.path().parts();
        if parts.len() == names.len() && parts.iter().zip(&names).all(|(a, b)| a == b) {
            if col.max_rep_level() > 0 {
                return Err(DlmError::Unsupported(format!(
                    "equality key field {} is inside a list or map",
                    key.id().0
                )));
            }
            return Ok(Located::Column { leaf: i, names });
        }
    }
    // The name exists as a group (e.g. a struct where a primitive was
    // expected) or not at all.
    if schema.columns().iter().any(|c| c.path().parts().starts_with(&names)) {
        return Err(DlmError::InvalidSource(format!(
            "equality key field {} ({}) is not a primitive column in the file",
            key.id().0,
            names.join(".")
        )));
    }
    Ok(absent())
}

/// Scan the key columns of `file`, calling `f` per batch. Only the column
/// chunks of the key columns are fetched, plus the footer. Returns the
/// file's row count.
pub(crate) async fn scan_remote(
    storage: &Storage,
    file: &ObjectUrl,
    known_size: Option<u64>,
    keys: &[KeyField],
    naming: Naming<'_>,
    bytes_read: &mut u64,
    f: impl FnMut(KeyBatch) -> Result<()>,
) -> Result<u64> {
    let (meta, size) = read_metadata(storage, file, known_size, bytes_read).await?;
    let located = keys
        .iter()
        .map(|k| locate(meta.file_metadata().schema_descr(), k, naming))
        .collect::<Result<Vec<_>>>()
        .map_err(|e| prefix(file, e))?;
    let leaves: Vec<usize> = located
        .iter()
        .filter_map(|l| match l {
            Located::Column { leaf, .. } => Some(*leaf),
            Located::Absent(_) => None,
        })
        .collect();
    let mut ranges: Vec<(u64, u64)> = vec![];
    for rg in meta.row_groups() {
        for &leaf in &leaves {
            let (s, l) = rg.column(leaf).byte_range();
            ranges.push((s, s + l));
        }
    }
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = vec![];
    for (s, e) in ranges {
        match merged.last_mut() {
            Some(last) if s <= last.1 + COALESCE_GAP => last.1 = last.1.max(e),
            _ => merged.push((s, e)),
        }
    }
    let fetched = futures_util::future::try_join_all(merged.iter().map(|(s, e)| async move {
        if *e > size {
            return Err(DlmError::InvalidSource(format!(
                "{file}: column chunk {s}..{e} lies past the end of the file ({size} bytes)"
            )));
        }
        Ok((*s, storage.get_range(file, *s..*e).await?))
    }))
    .await?;
    *bytes_read += fetched.iter().map(|(_, b)| b.len() as u64).sum::<u64>();
    let sparse = SparseFile {
        len: size,
        chunks: fetched,
    };
    scan_with(sparse, Arc::new(meta), &located, keys, file, f)
}

/// Like [`scan_remote`] for a file already in memory (delete files).
pub(crate) fn scan_bytes(
    bytes: Bytes,
    file: &ObjectUrl,
    keys: &[KeyField],
    naming: Naming<'_>,
    f: impl FnMut(KeyBatch) -> Result<()>,
) -> Result<u64> {
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .map_err(perr(file))?;
    let located = keys
        .iter()
        .map(|k| locate(meta.file_metadata().schema_descr(), k, naming))
        .collect::<Result<Vec<_>>>()
        .map_err(|e| prefix(file, e))?;
    scan_with(bytes, Arc::new(meta), &located, keys, file, f)
}

fn prefix(file: &ObjectUrl, e: DlmError) -> DlmError {
    match e {
        DlmError::InvalidSource(m) => DlmError::InvalidSource(format!("{file}: {m}")),
        DlmError::Unsupported(m) => DlmError::Unsupported(format!("{file}: {m}")),
        e => e,
    }
}

fn scan_with<R: ChunkReader + 'static>(
    reader: R,
    meta: Arc<ParquetMetaData>,
    located: &[Located],
    keys: &[KeyField],
    file: &ObjectUrl,
    mut f: impl FnMut(KeyBatch) -> Result<()>,
) -> Result<u64> {
    let total = meta.file_metadata().num_rows().max(0) as u64;
    let leaves: Vec<usize> = located
        .iter()
        .filter_map(|l| match l {
            Located::Column { leaf, .. } => Some(*leaf),
            Located::Absent(_) => None,
        })
        .collect();
    if leaves.is_empty() {
        // Every key column is absent: constant keys, no data read.
        let mut first = 0u64;
        while first < total {
            let rows = (total - first).min(BATCH_ROWS as u64) as usize;
            let columns = located
                .iter()
                .map(|l| match l {
                    Located::Absent(v) => vec![v.clone(); rows],
                    Located::Column { .. } => unreachable!(),
                })
                .collect();
            f(KeyBatch {
                first_row: first,
                rows,
                columns,
            })?;
            first += rows as u64;
        }
        return Ok(total);
    }
    let schema = meta.file_metadata().schema_descr_ptr();
    // Skip any embedded Arrow schema: strings come back as Utf8 and
    // timestamps keep the Parquet unit, whatever the writer's Arrow types.
    let opts = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let arrow_meta = ArrowReaderMetadata::try_new(meta, opts).map_err(perr(file))?;
    let batches = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, arrow_meta)
        .with_projection(ProjectionMask::leaves(&schema, leaves))
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(perr(file))?;
    let mut first = 0u64;
    for batch in batches {
        let batch = batch.map_err(|e| DlmError::InvalidSource(format!("equality scan of {file}: {e}")))?;
        let rows = batch.num_rows();
        let mut columns = Vec::with_capacity(located.len());
        for (l, key) in located.iter().zip(keys) {
            columns.push(match l {
                Located::Absent(v) => vec![v.clone(); rows],
                Located::Column { names, .. } => {
                    column_values(&batch, names, &key.leaf().ty).map_err(|e| prefix(file, e))?
                }
            });
        }
        f(KeyBatch {
            first_row: first,
            rows,
            columns,
        })?;
        first += rows as u64;
    }
    if first != total {
        return Err(DlmError::InvalidSource(format!(
            "equality scan of {file}: read {first} rows but the footer says {total}"
        )));
    }
    Ok(total)
}

/// Values of the leaf at `names`, with nulls of enclosing structs applied.
fn column_values(batch: &RecordBatch, names: &[String], ty: &DataType) -> Result<Vec<Value>> {
    let missing = || DlmError::Invariant(format!("projected column {} not in the batch", names.join(".")));
    let mut arr: ArrayRef = batch.column_by_name(&names[0]).ok_or_else(missing)?.clone();
    let mut parent_valid: Option<Vec<bool>> = None;
    for name in &names[1..] {
        let s: &StructArray = arr
            .as_struct_opt()
            .ok_or_else(|| DlmError::InvalidSource(format!("{} is not a struct", names.join("."))))?;
        if let Some(n) = s.nulls() {
            let v = parent_valid.get_or_insert_with(|| vec![true; s.len()]);
            for (i, ok) in v.iter_mut().enumerate() {
                *ok &= n.is_valid(i);
            }
        }
        arr = s.column_by_name(name).ok_or_else(missing)?.clone();
    }
    let mut out = to_values(&arr, ty)?;
    if let Some(v) = parent_valid {
        for (val, ok) in out.iter_mut().zip(v) {
            if !ok {
                *val = Value::Null;
            }
        }
    }
    Ok(out)
}

fn canonical_f64(v: f64) -> Value {
    // Java Double.compareTo: every NaN is equal; -0.0 != 0.0 (bits kept).
    Value::Float64(if v.is_nan() { f64::NAN } else { v })
}

/// Bring a value to the form keys are compared in: integers as `Int`,
/// floats as canonical `Float64`, timestamps without the zone flag.
pub(crate) fn normalise(v: Value) -> Value {
    match v {
        Value::Float32(f) => canonical_f64(f as f64),
        Value::Float64(f) => canonical_f64(f),
        Value::UInt(u) if u <= i64::MAX as u64 => Value::Int(u as i64),
        Value::TimestampTz(t) => Value::Timestamp(t),
        v => v,
    }
}

fn prim<T: ArrowPrimitiveType>(a: &ArrayRef, f: impl Fn(T::Native) -> Value) -> Vec<Value> {
    let a = a.as_primitive::<T>();
    (0..a.len())
        .map(|i| if a.is_null(i) { Value::Null } else { f(a.value(i)) })
        .collect()
}

fn try_prim<T: ArrowPrimitiveType>(a: &ArrayRef, f: impl Fn(T::Native) -> Result<Value>) -> Result<Vec<Value>> {
    let a = a.as_primitive::<T>();
    (0..a.len())
        .map(|i| if a.is_null(i) { Ok(Value::Null) } else { f(a.value(i)) })
        .collect()
}

/// Unscaled decimal `v` at scale `from` brought to scale `to`. Iceberg only
/// widens precision, never changes scale, so a mismatch is an error unless
/// the value converts exactly.
fn rescale(v: i128, from: i8, to: u8) -> Result<Value> {
    let (from, to) = (from as i32, to as i32);
    let err = || {
        DlmError::InvalidSource(format!(
            "decimal value {v} at scale {from} can't be compared at the table's scale {to}"
        ))
    };
    let r = if to >= from {
        10i128
            .checked_pow((to - from) as u32)
            .and_then(|m| v.checked_mul(m))
            .ok_or_else(err)?
    } else {
        let d = 10i128.checked_pow((from - to) as u32).ok_or_else(err)?;
        if v % d != 0 {
            return Err(err());
        }
        v / d
    };
    Ok(Value::Decimal(r))
}

/// Normalised values of one Arrow column whose logical (table) type is `ty`.
fn to_values(a: &ArrayRef, ty: &DataType) -> Result<Vec<Value>> {
    use ArrowType as A;
    let nanos_table = matches!(
        ty,
        DataType::Timestamp { unit: TimeUnit::Nanos } | DataType::TimestampTz { unit: TimeUnit::Nanos }
    );
    // Timestamps go to the table's unit: nanoseconds for timestamp_ns,
    // microseconds otherwise (INT96 nanos and millis included).
    let ts = move |ns: i128| -> Value {
        if nanos_table {
            Value::TimestampNanos(ns as i64)
        } else {
            Value::Timestamp(ns.div_euclid(1000) as i64)
        }
    };
    let table_scale = match ty {
        DataType::Decimal { scale, .. } => Some(*scale),
        _ => None,
    };
    let dec = move |v: i128, s: i8| match table_scale {
        Some(ts) => rescale(v, s, ts),
        None => Ok(Value::Decimal(v)),
    };
    let uuid = matches!(ty, DataType::Uuid);
    Ok(match a.data_type() {
        A::Null => vec![Value::Null; a.len()],
        A::Boolean => {
            let b = a.as_boolean();
            (0..b.len())
                .map(|i| {
                    if b.is_null(i) {
                        Value::Null
                    } else {
                        Value::Boolean(b.value(i))
                    }
                })
                .collect()
        }
        A::Int8 => prim::<Int8Type>(a, |v| Value::Int(v as i64)),
        A::Int16 => prim::<Int16Type>(a, |v| Value::Int(v as i64)),
        A::Int32 => prim::<Int32Type>(a, |v| Value::Int(v as i64)),
        A::Int64 => prim::<Int64Type>(a, Value::Int),
        A::UInt8 => prim::<UInt8Type>(a, |v| Value::Int(v as i64)),
        A::UInt16 => prim::<UInt16Type>(a, |v| Value::Int(v as i64)),
        A::UInt32 => prim::<UInt32Type>(a, |v| Value::Int(v as i64)),
        A::UInt64 => prim::<UInt64Type>(a, |v| normalise(Value::UInt(v))),
        A::Float16 => prim::<Float16Type>(a, |v| canonical_f64(v.to_f64())),
        A::Float32 => prim::<Float32Type>(a, |v| canonical_f64(v as f64)),
        A::Float64 => prim::<Float64Type>(a, canonical_f64),
        A::Decimal32(_, s) => try_prim::<Decimal32Type>(a, |v| dec(v as i128, *s))?,
        A::Decimal64(_, s) => try_prim::<Decimal64Type>(a, |v| dec(v as i128, *s))?,
        A::Decimal128(_, s) => try_prim::<Decimal128Type>(a, |v| dec(v, *s))?,
        A::Date32 => prim::<Date32Type>(a, Value::Date),
        A::Time32(ArrowUnit::Millisecond) => prim::<Time32MillisecondType>(a, |v| Value::Time(v as i64 * 1000)),
        A::Time64(ArrowUnit::Microsecond) => prim::<Time64MicrosecondType>(a, Value::Time),
        A::Time64(ArrowUnit::Nanosecond) => prim::<Time64NanosecondType>(a, |v| Value::Time(v.div_euclid(1000))),
        A::Timestamp(ArrowUnit::Second, _) => prim::<TimestampSecondType>(a, |v| ts(v as i128 * 1_000_000_000)),
        A::Timestamp(ArrowUnit::Millisecond, _) => prim::<TimestampMillisecondType>(a, |v| ts(v as i128 * 1_000_000)),
        A::Timestamp(ArrowUnit::Microsecond, _) => prim::<TimestampMicrosecondType>(a, |v| ts(v as i128 * 1000)),
        A::Timestamp(ArrowUnit::Nanosecond, _) => prim::<TimestampNanosecondType>(a, |v| ts(v as i128)),
        A::Utf8 => strings(a.as_string::<i32>().iter()),
        A::LargeUtf8 => strings(a.as_string::<i64>().iter()),
        A::Utf8View => strings(a.as_string_view().iter()),
        A::Binary => binaries(a.as_binary::<i32>().iter(), uuid),
        A::LargeBinary => binaries(a.as_binary::<i64>().iter(), uuid),
        A::BinaryView => binaries(a.as_binary_view().iter(), uuid),
        A::FixedSizeBinary(_) => binaries(a.as_fixed_size_binary().iter(), uuid),
        other => {
            return Err(DlmError::Unsupported(format!(
                "equality key column of Arrow type {other} is not supported"
            )));
        }
    })
}

fn strings<'a>(it: impl Iterator<Item = Option<&'a str>>) -> Vec<Value> {
    it.map(|s| s.map_or(Value::Null, |s| Value::String(s.to_string())))
        .collect()
}

fn binaries<'a>(it: impl Iterator<Item = Option<&'a [u8]>>, uuid: bool) -> Vec<Value> {
    it.map(|s| match s {
        None => Value::Null,
        Some(b) if uuid && b.len() == 16 => Value::Uuid(b.try_into().expect("16 bytes")),
        Some(b) => Value::Binary(b.to_vec()),
    })
    .collect()
}
