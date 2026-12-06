//! DuckLake-layout Parquet delete files.
//!
//! Layout copied from how the extension writes its own
//! (ducklake `src/storage/ducklake_delete.cpp` `WriteDeleteFileInternal`):
//!
//! * two columns, `file_path VARCHAR` with Parquet field id 2147483546 and
//!   `pos BIGINT` with field id 2147483545 (DuckDB
//!   `MultiFileReader::DELETE_FILE_PATH_FIELD_ID` / `DELETE_POS_FIELD_ID`,
//!   the Iceberg reserved ids);
//! * both `REQUIRED` ("the delete file columns never hold NULL, so they are
//!   written as required");
//! * `file_path` is the data file path, constant for the whole file;
//! * `pos` strictly increasing (the reader rejects anything else:
//!   `ducklake_delete_filter.cpp` "row ids must be sorted and strictly
//!   increasing");
//! * DuckDB's COPY defaults: Snappy, row groups of 122880 rows, root schema
//!   `duckdb_schema`, no embedded Arrow schema;
//! * name `ducklake-<uuid>-delete.parquet`. Ours uses a UUIDv5 of the
//!   content so a resumed apply rewrites the same object.

use crate::materialize;
use arrow_array::types::Int32Type;
use arrow_array::{DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use dlm_model::ids::ObjectUrl;
use dlm_model::plan::{DeleteWriter, PlannedDelete, TablePlan, WrittenDeleteFile};
use dlm_model::table::PositionSet;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use parquet::arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions};
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use std::collections::HashMap;
use std::sync::Arc;

use crate::iceberg::{DELETE_FILE_PATH_FIELD_ID, DELETE_POS_FIELD_ID};

/// DuckDB's default Parquet row group size.
const ROW_GROUP_ROWS: usize = 122_880;
/// Namespace for content-derived delete file names.
const NAME_NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0x6a1e_5d3c_40d4_4f0e_9a52_8d1c_7f3b_2e01);

/// Writes one DuckLake Parquet delete file per data file.
#[derive(Debug, Clone)]
pub struct DuckLakeDeleteWriter {
    pub storage: Arc<Storage>,
}

impl DuckLakeDeleteWriter {
    pub fn new(storage: Arc<Storage>) -> Self {
        DuckLakeDeleteWriter { storage }
    }

    /// The union of a planned delete's sources, checked against its
    /// invariants. Errors name the table and the data file.
    pub async fn union(&self, table: &TablePlan, delete: &PlannedDelete) -> Result<PositionSet> {
        let mut set = PositionSet::default();
        for s in &delete.sources {
            let part = materialize(&self.storage, s, &delete.target).await?;
            set.0 |= part.0;
        }
        check_invariants(table, delete, &set)?;
        Ok(set)
    }
}

fn check_invariants(table: &TablePlan, delete: &PlannedDelete, set: &PositionSet) -> Result<()> {
    let who = format!(
        "{}.{} data file {}",
        table.target_schema, table.target_table, delete.target
    );
    if set.0.is_empty() {
        return Err(DlmError::Invariant(format!("{who}: planned delete has no positions")));
    }
    let max = set.0.max().expect("non-empty");
    if max >= delete.target_record_count {
        return Err(DlmError::Invariant(format!(
            "{who}: delete position {max} is not below the file's record count {}",
            delete.target_record_count
        )));
    }
    if let Some(expected) = delete.expected_cardinality
        && expected != set.0.len()
    {
        return Err(DlmError::Invariant(format!(
            "{who}: source states {expected} deleted rows but the delete set holds {}",
            set.0.len()
        )));
    }
    Ok(())
}

/// `ducklake-<uuidv5(target, resolved path, positions)>-delete.parquet`.
pub fn delete_file_name(target: &ObjectUrl, resolved_target_path: &str, set: &PositionSet) -> String {
    let mut buf = Vec::with_capacity(target.as_str().len() + resolved_target_path.len() + 2 + set.0.serialized_size());
    buf.extend_from_slice(target.as_str().as_bytes());
    buf.push(0);
    buf.extend_from_slice(resolved_target_path.as_bytes());
    buf.push(0);
    set.0.serialize_into(&mut buf).expect("writing to a Vec cannot fail");
    format!("ducklake-{}-delete.parquet", uuid::Uuid::new_v5(&NAME_NAMESPACE, &buf))
}

fn field(name: &str, ty: DataType, id: i32) -> Field {
    Field::new(name, ty, false).with_metadata(HashMap::from([(
        parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )]))
}

/// Encode a DuckLake Parquet delete file. Returns the bytes and the footer
/// length (the `u32` before the trailing `PAR1`).
pub fn encode_delete_parquet(resolved_target_path: &str, set: &PositionSet) -> Result<(Vec<u8>, u64)> {
    let schema = Arc::new(Schema::new(vec![
        field(
            "file_path",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            DELETE_FILE_PATH_FIELD_ID,
        ),
        field("pos", DataType::Int64, DELETE_POS_FIELD_ID),
    ]));
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_dictionary_enabled(ColumnPath::from("pos"), false)
        .set_created_by(format!("ducklake-migrate {}", env!("CARGO_PKG_VERSION")))
        .build();
    let opts = ArrowWriterOptions::new()
        .with_properties(props)
        .with_skip_arrow_metadata(true)
        .with_schema_root("duckdb_schema".to_string());
    let perr = |e: parquet::errors::ParquetError| DlmError::Other(format!("writing delete file: {e}"));
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new_with_options(&mut buf, schema.clone(), opts).map_err(perr)?;
    let values = Arc::new(StringArray::from(vec![resolved_target_path]));
    // RoaringTreemap iterates in ascending order, so `pos` is strictly increasing.
    let mut iter = set.0.iter().peekable();
    let mut chunk: Vec<i64> = Vec::with_capacity(ROW_GROUP_ROWS.min(set.0.len() as usize));
    while iter.peek().is_some() {
        chunk.clear();
        for p in iter.by_ref().take(ROW_GROUP_ROWS) {
            chunk.push(i64::try_from(p).map_err(|_| DlmError::Invariant(format!("position {p} exceeds i64")))?);
        }
        let keys = Int32Array::from(vec![0i32; chunk.len()]);
        let paths = DictionaryArray::<Int32Type>::try_new(keys, values.clone()).map_err(DlmError::other)?;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(paths), Arc::new(Int64Array::from(chunk.clone()))],
        )
        .map_err(DlmError::other)?;
        w.write(&batch).map_err(perr)?;
    }
    w.close().map_err(perr)?;
    let n = buf.len();
    if n < 12 || &buf[n - 4..] != b"PAR1" {
        return Err(DlmError::Other("writing delete file: missing PAR1 trailer".into()));
    }
    let footer = u32::from_le_bytes(buf[n - 8..n - 4].try_into().unwrap()) as u64;
    Ok((buf, footer))
}

#[async_trait]
impl DeleteWriter for DuckLakeDeleteWriter {
    async fn write(
        &self,
        table: &TablePlan,
        delete: &PlannedDelete,
        resolved_target_path: &str,
        out_dir: &ObjectUrl,
    ) -> Result<WrittenDeleteFile> {
        let set = self.union(table, delete).await?;
        let name = delete_file_name(&delete.target, resolved_target_path, &set);
        let path = out_dir.as_dir().join(&name)?;
        let (bytes, footer) = encode_delete_parquet(resolved_target_path, &set)?;
        let file_size = bytes.len() as u64;
        self.storage.put(&path, Bytes::from(bytes)).await?;
        Ok(WrittenDeleteFile {
            target: delete.target.clone(),
            path,
            format: "parquet".into(),
            delete_count: set.0.len(),
            file_size,
            footer_size: Some(footer),
        })
    }
}
