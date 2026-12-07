//! A source table as a lineage of commits, each a delta of files, deletes and
//! schema. Starting point: XTable's InternalSnapshot + TableChange, changed in
//! three ways: deletes are first-class, each file says how its columns bind,
//! and commits keep their parents and refs.

use crate::footer::FileStats;
use crate::ids::{ObjectUrl, TableIdent, TimestampMicros};
use crate::schema::{FieldId, Schema, SchemaId};
use crate::value::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceFormat {
    Iceberg,
    Delta,
    Hudi,
    Hive,
}

impl std::fmt::Display for SourceFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            SourceFormat::Iceberg => "iceberg",
            SourceFormat::Delta => "delta",
            SourceFormat::Hudi => "hudi",
            SourceFormat::Hive => "hive",
        })
    }
}

/// Where a table lives and how to read it. Produced by discovery (or given on
/// the command line) and handed to a reader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableLocator {
    pub ident: TableIdent,
    pub format: SourceFormat,
    /// Table root directory.
    pub location: ObjectUrl,
    /// Format-specific pointer, e.g. the Iceberg metadata.json URL. `None`
    /// lets the reader find the current one (version-hint, `_delta_log`, ...).
    pub metadata_location: Option<ObjectUrl>,
    /// Catalog-provided properties (Glue/HMS parameters, REST config).
    pub properties: BTreeMap<String, String>,
    /// Hive only: partitions as registered in the catalog.
    pub hive_partitions: Option<Vec<HivePartition>>,
}

impl TableLocator {
    pub fn new(ident: TableIdent, format: SourceFormat, location: ObjectUrl) -> Self {
        TableLocator {
            ident,
            format,
            location,
            metadata_location: None,
            properties: BTreeMap::new(),
            hive_partitions: None,
        }
    }
}

/// A Hive partition from Glue/HMS: typed values in partition-key order and its
/// storage location (which need not be `k=v` or under the table root).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HivePartition {
    pub values: Vec<Value>,
    pub location: ObjectUrl,
    pub input_format: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceTable {
    pub locator: TableLocator,
    /// Iceberg format-version, Delta (reader, writer) protocol rendered,
    /// Hudi table version, or "hive".
    pub format_version: String,
    /// Stable table uuid from the source when it has one (Iceberg
    /// table-uuid, Delta metaData.id, Hudi table name hash otherwise none).
    pub source_uuid: Option<String>,
    pub current_schema: SchemaId,
    /// Every schema ever seen, for column-id reservation.
    pub schemas: BTreeMap<SchemaId, Schema>,
    pub specs: BTreeMap<SpecId, PartitionSpec>,
    pub default_spec: SpecId,
    /// Topologically ordered (parents before children). For the `latest`
    /// history policy this is one synthetic commit holding the whole live
    /// state (all live files as `files_added`, all live deletes).
    pub commits: Vec<Commit>,
    /// Refs: main, other branches, tags.
    pub refs: Vec<SourceRef>,
    pub properties: BTreeMap<String, String>,
    /// Name map for data files that turn out to have no Parquet field ids
    /// (Iceberg `schema.name-mapping.default`). The reader marks such files
    /// `FieldIds`; the planner switches them to this map when the footer
    /// shows no field ids.
    pub fallback_name_map: Option<NameMap>,
    /// What parts of this table can't be migrated metadata-only, and why.
    pub blockers: Vec<Blocker>,
    /// Snapshots or versions the reader saw but dropped (unreachable from any
    /// ref, rolled back, files already cleaned), for the report.
    pub dropped_history: Vec<DroppedCommit>,
}

impl SourceTable {
    pub fn schema(&self) -> &Schema {
        &self.schemas[&self.current_schema]
    }

    /// The highest field id in any schema the table ever had.
    pub fn max_field_id(&self) -> Option<FieldId> {
        self.schemas.values().filter_map(|s| s.max_field_id()).max()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SpecId(pub i64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub id: SpecId,
    pub fields: Vec<PartitionField>,
}

impl PartitionSpec {
    pub fn unpartitioned(id: i64) -> Self {
        PartitionSpec {
            id: SpecId(id),
            fields: vec![],
        }
    }
    pub fn is_unpartitioned(&self) -> bool {
        self.fields.iter().all(|f| f.transform == Transform::Void)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionField {
    pub source_field: FieldId,
    /// Iceberg partition field id (>= 1000); readers without one use 1000 + index.
    pub partition_field_id: i64,
    pub name: String,
    pub transform: Transform,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "arg")]
pub enum Transform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
    Void,
    Unknown(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TsSource {
    /// Delta inCommitTimestamp.
    InCommit,
    /// Iceberg timestamp-ms, Delta commitInfo/file mtime from the log, Hudi
    /// completion time.
    Metadata,
    /// Object LastModified (low confidence).
    ObjectLastModified,
    /// The time the migrator read the table (synthetic latest-state commit).
    MigrationTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    Append,
    Overwrite,
    Delete,
    /// Rewrites without data change (Delta dataChange=false, Iceberg replace).
    Compaction,
    SchemaOnly,
    /// Synthetic commit that carries the whole live state.
    LatestState,
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Commit {
    /// Iceberg snapshot id, Delta version, Hudi instant.
    pub source_id: String,
    pub parent: Option<String>,
    /// Iceberg sequence number, Delta version, Hudi instant ordinal.
    pub sequence_number: i64,
    pub committed_at: TimestampMicros,
    pub timestamp_source: TsSource,
    pub schema: SchemaId,
    pub operation: OpKind,
    pub files_added: Vec<DataFile>,
    /// Keys of files removed by this commit.
    pub files_removed: Vec<ObjectUrl>,
    /// First-class deletes: never inferred from add/remove pairs.
    pub deletes: Vec<DeleteChange>,
    pub summary: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileFormat {
    Parquet,
    Orc,
    Avro,
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataFile {
    /// Normalised absolute URL.
    pub key: ObjectUrl,
    /// Only Parquet can be registered metadata-only.
    pub format: FileFormat,
    pub size: u64,
    pub record_count: u64,
    pub spec: SpecId,
    /// Typed partition tuple in spec field order, from metadata, never a path.
    pub partition: Vec<Value>,
    pub binding: ColumnBinding,
    /// The schema this file was written under, when known (Hudi, Delta
    /// history); used to build ByName bindings and report drift.
    pub writer_schema: Option<SchemaId>,
    /// Source stats; footer stats are attached later by the planner.
    pub stats: Option<FileStats>,
    /// Captured at plan time for drift checks.
    pub etag: Option<String>,
    /// Iceberg data sequence number (equality-delete scoping).
    pub sequence_number: Option<i64>,
}

/// How a file's physical columns bind to the table's field ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "map")]
pub enum ColumnBinding {
    /// Parquet field_id equals the field id (Iceberg; Delta id mode).
    FieldIds,
    /// Bind physical names to field ids (Delta name mode, Iceberg name
    /// mapping, Hudi, Hive). Becomes a DuckLake `map_by_name` column mapping.
    ByName(NameMap),
    NeedsRewrite(RewriteReason),
}

/// A nested physical-name → field-id map, the shape of DuckLake's
/// `ducklake_name_mapping` rows. Identical maps are shared per table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NameMap {
    pub entries: Vec<NameMapEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NameMapEntry {
    /// Physical name in the file.
    pub source_name: String,
    pub field_id: FieldId,
    /// True when the value comes from the partition path (`k=v`) rather than
    /// the file (DuckLake `is_partition`).
    pub is_partition: bool,
    pub children: Vec<NameMapEntry>,
}

impl NameMap {
    /// Stable 64-bit content hash (FNV-1a over a canonical rendering), used
    /// to share one mapping row set across files with the same binding.
    pub fn content_hash(&self) -> u64 {
        fn render(e: &NameMapEntry, out: &mut String) {
            out.push_str(&e.source_name);
            out.push('\u{1}');
            out.push_str(&e.field_id.0.to_string());
            out.push(if e.is_partition { 'p' } else { 'f' });
            out.push('(');
            for c in &e.children {
                render(c, out);
            }
            out.push(')');
        }
        let mut s = String::new();
        for e in &self.entries {
            render(e, &mut s);
        }
        let mut h: u64 = 0xcbf29ce484222325;
        for b in s.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "detail")]
pub enum RewriteReason {
    NonParquet(String),
    UnsupportedType(String),
    TypeDrift(String),
    NonHivePartitionLayout,
    KeyBasedDeletes(String),
    Other(String),
}

impl std::fmt::Display for RewriteReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RewriteReason::NonParquet(s) => write!(f, "non-Parquet file format: {s}"),
            RewriteReason::UnsupportedType(s) => write!(f, "unsupported type: {s}"),
            RewriteReason::TypeDrift(s) => write!(f, "physical type drift: {s}"),
            RewriteReason::NonHivePartitionLayout => f.write_str("partition directories are not k=v"),
            RewriteReason::KeyBasedDeletes(s) => write!(f, "key-based deletes: {s}"),
            RewriteReason::Other(s) => f.write_str(s),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum DeleteChange {
    /// Row positions deleted from one data file.
    Positions {
        target: ObjectUrl,
        source: PositionSource,
        cardinality: u64,
    },
    /// An Iceberg v2 position-delete file whose targets aren't resolved yet.
    /// It may name many data files; `dlm-deletes` splits it into one
    /// `Positions` per target before planning. `referenced_data_file` is set
    /// when the manifest says it targets exactly one file.
    PositionFile {
        file: ObjectUrl,
        file_size: u64,
        record_count: u64,
        sequence_number: i64,
        referenced_data_file: Option<ObjectUrl>,
    },
    /// Iceberg equality delete file.
    Equality {
        file: ObjectUrl,
        file_size: u64,
        record_count: u64,
        equality_ids: Vec<FieldId>,
        sequence_number: i64,
        scope: PartitionScope,
    },
    /// Hudi log blocks, Hive ACID deltas: not translatable metadata-only.
    KeyBased { reason: RewriteReason },
    /// All deletes on `target` are replaced (DV replaced or file rewritten).
    Clear { target: ObjectUrl },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum PositionSource {
    /// An Iceberg v2 position-delete file; only rows whose `file_path`
    /// normalises to the target apply.
    IcebergPositionFile {
        path: ObjectUrl,
        file_size: u64,
        record_count: u64,
    },
    /// An Iceberg v3 deletion vector blob inside a Puffin file.
    IcebergDv {
        puffin: ObjectUrl,
        offset: u64,
        length: u64,
    },
    DeltaDv(DeltaDvDescriptor),
    /// Already materialised positions.
    Materialized(PositionSet),
}

/// Delta `deletionVector` descriptor, as in the protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaDvDescriptor {
    /// `u` (relative uuid path), `i` (inline Z85), `p` (absolute path).
    pub storage_type: String,
    pub path_or_inline_dv: String,
    pub offset: Option<i32>,
    pub size_in_bytes: i32,
    pub cardinality: i64,
    /// Table root, to resolve `u` paths.
    pub table_root: ObjectUrl,
}

/// A set of row positions (a 64-bit roaring bitmap, serialised portably).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PositionSet(pub roaring::RoaringTreemap);

// Serialised as `{"roaring": "<hex of the portable roaring format>"}`: a
// map, not raw bytes, because `PositionSet` sits inside the internally
// tagged `PositionSource::Materialized`, and serde can't serialise a tagged
// newtype variant whose content is a byte array (plans holding materialised
// deletes failed to serialise). Raw byte arrays are still accepted.
impl Serialize for PositionSet {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut buf = Vec::with_capacity(self.0.serialized_size());
        self.0.serialize_into(&mut buf).map_err(serde::ser::Error::custom)?;
        let mut hex = String::with_capacity(buf.len() * 2);
        for b in &buf {
            hex.push_str(&format!("{b:02x}"));
        }
        let mut st = s.serialize_struct("PositionSet", 1)?;
        st.serialize_field("roaring", &hex)?;
        st.end()
    }
}

impl<'de> Deserialize<'de> for PositionSet {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Hex { roaring: String },
            Bytes(Vec<u8>),
        }
        let buf = match Repr::deserialize(d)? {
            Repr::Bytes(b) => b,
            Repr::Hex { roaring } => {
                if roaring.len() % 2 != 0 {
                    return Err(serde::de::Error::custom("odd-length roaring hex"));
                }
                (0..roaring.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&roaring[i..i + 2], 16))
                    .collect::<std::result::Result<Vec<u8>, _>>()
                    .map_err(serde::de::Error::custom)?
            }
        };
        roaring::RoaringTreemap::deserialize_from(&buf[..])
            .map(PositionSet)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum PartitionScope {
    Global,
    Partition { spec: SpecId, values: Vec<Value> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRef {
    pub name: String,
    pub kind: RefKind,
    pub source_id: String,
    /// Iceberg max-ref-age-ms; becomes a DuckLake tag's expires_at later.
    pub max_ref_age_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefKind {
    Main,
    Branch,
    Tag,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DroppedCommit {
    pub source_id: String,
    pub reason: String,
}

/// Something a table (or part of it) can't do metadata-only. The planner
/// chooses rewrite, drop or refuse per policy, and the plan records why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Blocker {
    pub kind: BlockerKind,
    pub scope: BlockerScope,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockerKind {
    NonParquetFiles,
    UnsupportedType,
    EqualityDeletes,
    /// Hudi MOR file slices with log files.
    MorLogs,
    HiveAcid,
    TruncateTransform,
    UnknownTransform,
    NonHivePartitionLayout,
    TypeDrift,
    /// Feature recorded as lost, e.g. Delta CHECK constraints, generated or
    /// identity columns, Iceberg row lineage.
    LostFeature,
    Encrypted,
    UnsupportedFormatVersion,
    CatalogManaged,
    /// Files or history the source has already cleaned up.
    MissingFiles,
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "id")]
pub enum BlockerScope {
    Table,
    File(ObjectUrl),
    Column(FieldId),
    Commit(String),
}

impl Blocker {
    pub fn table(kind: BlockerKind, detail: impl Into<String>) -> Self {
        Blocker {
            kind,
            scope: BlockerScope::Table,
            detail: detail.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_map_hash_is_stable_and_order_sensitive() {
        let e = |n: &str, id| NameMapEntry {
            source_name: n.into(),
            field_id: FieldId(id),
            is_partition: false,
            children: vec![],
        };
        let a = NameMap {
            entries: vec![e("a", 1), e("b", 2)],
        };
        let b = NameMap {
            entries: vec![e("a", 1), e("b", 2)],
        };
        let c = NameMap {
            entries: vec![e("a", 2), e("b", 1)],
        };
        assert_eq!(a.content_hash(), b.content_hash());
        assert_ne!(a.content_hash(), c.content_hash());
    }

    #[test]
    fn position_set_round_trips() {
        let mut t = roaring::RoaringTreemap::new();
        t.insert(3);
        t.insert(1 << 40);
        let p = PositionSet(t);
        let j = serde_json::to_string(&p).unwrap();
        let back: PositionSet = serde_json::from_str(&j).unwrap();
        assert_eq!(p, back);
        // Inside the internally tagged enum (plans hold these).
        let src = PositionSource::Materialized(p.clone());
        let j = serde_json::to_string(&src).unwrap();
        let back: PositionSource = serde_json::from_str(&j).unwrap();
        assert_eq!(back, src);
        // Legacy raw-byte form still reads.
        let mut raw = Vec::new();
        p.0.serialize_into(&mut raw).unwrap();
        let back: PositionSet = serde_json::from_str(&serde_json::to_string(&raw).unwrap()).unwrap();
        assert_eq!(back, p);
    }
}
