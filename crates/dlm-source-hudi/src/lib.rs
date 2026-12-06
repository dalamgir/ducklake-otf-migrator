//! Hudi reader (hudi-rs / hudi-core 0.6): file slices per instant, replace
//! commits applied by hudi-rs's file-system view, `.hoodie/.schema` column
//! ids, completion-time ordering.
//!
//! ```text
//! let reader = HudiReader::new(storage);
//! let table = reader.load(&locator, &LoadOptions::default()).await?;
//! ```
//!
//! Design: "Per-format readers > Hudi". Decisions made here:
//!
//! * Live files are `Table::get_file_slices` as of the latest completed
//!   instant (hudi-rs table/mod.rs). A copy-on-write slice, or a merge-on-read
//!   slice without log files, becomes a [`DataFile`] for its base file. A slice
//!   with log files becomes a [`BlockerKind::MorLogs`] blocker naming its file
//!   group, and its base file is left out: the table is refused with a report
//!   (the tool never compacts the source).
//! * Refused with an error, as hudi-rs refuses them: table versions other than
//!   6, 8, 9 (table/validation.rs, raised by hudi-core when the table opens),
//!   and METADATA_ONLY bootstrap skeletons (hudi-rs main table/mod.rs
//!   `refuse_bootstrap_skeletons`; 0.6.0 doesn't check, so we do).
//! * Record counts come from the commit metadata of the instant that wrote the
//!   base file (`HoodieWriteStat.numWrites`). When that instant is archived or
//!   its stats lack the file, the footer is read (dlm-parquet) instead, and the
//!   commit summary counts those files under `dlm.files_record_count_from_footer`:
//!   the planner refuses any file whose footer disagrees with `record_count`,
//!   so a placeholder count would refuse the table.
//! * Schema: with `.hoodie/.schema`, InternalSchema column ids (+1) are the
//!   field ids and every base file gets a by-name binding from the version in
//!   effect at its commit instant, so renamed tables stay metadata-only.
//!   hudi-rs main refuses such renames outright (schema/history.rs), which is
//!   one reason this crate pins hudi-core 0.6.0, which doesn't. Without the
//!   history, the Avro writer schema of each base file's commit is used, ids
//!   are allocated by path, and rename-shaped differences (a path gone and
//!   another added between a file's writer schema and the current schema) are
//!   refused: by name they would read as NULLs.
//! * Partitions: identity specs over `hoodie.table.partition.fields` when the
//!   key generator writes field values as path segments (see [`partition`]).
//!   Plain (non `k=v`) segments are fine: Hudi base files carry the partition
//!   columns, so DuckLake never reads values from paths, and the values only
//!   drive pruning. Timestamp/custom generators and string default partitions
//!   get no spec and a `LostFeature` note instead.
//! * Timestamps: completion time (v8+ `<requested>_<completed>.<action>`), or
//!   the requested time on v6 timelines, which record no completion time.

pub mod partition;
pub mod schema;

use crate::partition::{KeyGenKind, keygen_kind, path_typed, split_segments, typed_value};
use crate::schema::{
    InternalVersion, avro_to_fields, field_paths, name_map, parse_internal_history, rename_shaped, unsupported_types,
    version_at,
};
use async_trait::async_trait;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::schema::{Field, FieldId, FieldIdSource, Schema, SchemaId, allocate_field_ids};
use dlm_model::table::{
    Blocker, BlockerKind, BlockerScope, ColumnBinding, Commit, DataFile, DroppedCommit, FileFormat, OpKind,
    PartitionField, PartitionSpec, RefKind, RewriteReason, SourceFormat, SourceRef, SourceTable, SpecId, TableLocator,
    Transform, TsSource,
};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use hudi_core::config::read_options::ReadOptions;
use hudi_core::error::CoreError;
use hudi_core::file_group::file_slice::FileSlice;
use hudi_core::table::Table;
use hudi_core::timeline::instant::Instant;
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// Java `HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS`: the instant of a
/// METADATA_ONLY bootstrap skeleton base file (hudi-rs timeline/instant.rs).
const METADATA_BOOTSTRAP_INSTANT_TS: &str = "00000000000001";
const BOOTSTRAP_BASE_PATH: &str = "hoodie.bootstrap.base.path";
const SCHEMA_HISTORY_DIR: &str = ".hoodie/.schema";

/// Commit summary key: files whose record count came from the footer.
pub const SUMMARY_COUNT_FROM_FOOTER: &str = "dlm.files_record_count_from_footer";
/// Commit summary key: merge-on-read file groups left out for log files.
pub const SUMMARY_MOR_LOG_GROUPS: &str = "dlm.hudi.file_groups_with_logs";

/// Reads Hudi tables through hudi-core. Read-only.
#[derive(Debug, Clone)]
pub struct HudiReader {
    storage: Arc<Storage>,
    storage_options: BTreeMap<String, String>,
}

impl HudiReader {
    pub fn new(storage: Arc<Storage>) -> Self {
        HudiReader {
            storage,
            storage_options: BTreeMap::new(),
        }
    }

    /// object_store options for hudi-core (`aws_region`, ...). Locator
    /// properties are added per table; `hoodie.*` keys are Hudi read configs.
    pub fn with_storage_options(mut self, options: BTreeMap<String, String>) -> Self {
        self.storage_options = options;
        self
    }
}

#[async_trait]
impl SourceReader for HudiReader {
    fn format(&self) -> SourceFormat {
        SourceFormat::Hudi
    }

    async fn load(&self, locator: &TableLocator, opts: &LoadOptions) -> Result<SourceTable> {
        let mut options = self.storage_options.clone();
        options.extend(locator.properties.iter().map(|(k, v)| (k.clone(), v.clone())));
        let storage = self.storage.clone();
        let locator = locator.clone();
        let opts = opts.clone();
        let handle = tokio::runtime::Handle::current();
        // hudi-core's futures hold non-`Send` borrows across awaits in places,
        // so the load runs on a blocking thread that drives it itself.
        tokio::task::spawn_blocking(move || {
            handle.block_on(async move { Loader::open(storage, locator, opts, options).await?.load().await })
        })
        .await
        .map_err(|e| DlmError::Other(format!("hudi reader task failed: {e}")))?
    }
}

fn herr(ident: &str, e: CoreError) -> DlmError {
    match e {
        CoreError::Unsupported(m) => DlmError::Unsupported(format!("Hudi table {ident}: {m}")),
        CoreError::Storage(m) => DlmError::Storage(format!("Hudi table {ident}: {m}")),
        other => DlmError::InvalidSource(format!("Hudi table {ident}: {other}")),
    }
}

/// What a commit's metadata says, as far as this reader needs it.
#[derive(Debug, Clone, Default)]
struct CommitInfo {
    /// Base file name → (numWrites, fileSizeInBytes).
    files: HashMap<String, (Option<u64>, Option<u64>)>,
    /// Base files this instant wrote, relative to the table root.
    written: Vec<String>,
    /// `extraMetadata.schema` (Avro).
    schema: Option<String>,
    operation: Option<String>,
}

fn parse_commit_info(json: &str) -> Result<CommitInfo> {
    let v: Json = serde_json::from_str(json)?;
    let mut info = CommitInfo {
        operation: v.get("operationType").and_then(Json::as_str).map(str::to_string),
        schema: v
            .get("extraMetadata")
            .and_then(|m| m.get("schema"))
            .and_then(Json::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string),
        ..Default::default()
    };
    if let Some(parts) = v.get("partitionToWriteStats").and_then(Json::as_object) {
        for stats in parts.values() {
            for s in stats.as_array().into_iter().flatten() {
                let Some(path) = s.get("path").and_then(Json::as_str) else {
                    continue;
                };
                let name = path.rsplit('/').next().unwrap_or(path);
                // Log files are dot-prefixed (`.<fileId>_<instant>.log.<n>_<token>`).
                if name.starts_with('.') || name.is_empty() {
                    continue;
                }
                let u = |k: &str| s.get(k).and_then(Json::as_i64).filter(|n| *n >= 0).map(|n| n as u64);
                info.files
                    .insert(name.to_string(), (u("numWrites"), u("fileSizeInBytes")));
                info.written.push(path.to_string());
            }
        }
    }
    Ok(info)
}

/// One version of the table schema, with its writer-side name map.
#[derive(Debug, Clone)]
struct SchemaVersion {
    id: SchemaId,
    fields: Vec<Field>,
}

/// Where field ids come from for this table.
enum SchemaSource {
    /// `.hoodie/.schema` versions, oldest first.
    History(Vec<InternalVersion>),
    /// Commit Avro schemas with allocated ids, keyed by the Avro string.
    Allocated {
        known: BTreeMap<String, FieldId>,
        by_avro: HashMap<String, SchemaVersion>,
    },
}

struct Loader {
    storage: Arc<Storage>,
    locator: TableLocator,
    opts: LoadOptions,
    ident: String,
    root: ObjectUrl,
    table: Table,
    props: HashMap<String, String>,
    timezone: String,
    /// Completed commits in completion-time order.
    instants: Vec<Instant>,
    commit_info: HashMap<String, Option<CommitInfo>>,
    schema_source: SchemaSource,
    schemas: BTreeMap<SchemaId, Schema>,
    blockers: Vec<Blocker>,
    footer_counts: u64,
}

impl Loader {
    async fn open(
        storage: Arc<Storage>,
        locator: TableLocator,
        opts: LoadOptions,
        options: BTreeMap<String, String>,
    ) -> Result<Self> {
        let ident = locator.ident.to_string();
        let root = locator.location.as_dir();
        let uri = root.as_str().trim_end_matches('/').to_string();
        let table = Table::new_with_options(&uri, options)
            .await
            .map_err(|e| herr(&ident, e))?;
        let props = table.hudi_options();
        let timezone = table.timezone();
        let mut instants = table.get_timeline().completed_commits.clone();
        // Completion-time order (v8+); v6 has only requested times, already sorted.
        instants.sort_by_key(completion_key);
        let mut loader = Loader {
            storage,
            locator,
            opts,
            ident,
            root,
            table,
            props,
            timezone,
            instants,
            commit_info: HashMap::new(),
            schema_source: SchemaSource::Allocated {
                known: BTreeMap::new(),
                by_avro: HashMap::new(),
            },
            schemas: BTreeMap::new(),
            blockers: vec![],
            footer_counts: 0,
        };
        if let Some(history) = loader.read_schema_history().await? {
            loader.schema_source = SchemaSource::History(history);
        }
        Ok(loader)
    }

    /// The newest committed `.hoodie/.schema` history file, as hudi-rs main
    /// schema/history.rs `find_unsupported_schema_evolution` picks it
    /// (`<instant>.schemacommit` or `<instant>_<completion>.schemacommit`
    /// whose instant is a completed commit).
    async fn read_schema_history(&self) -> Result<Option<Vec<InternalVersion>>> {
        let dir = self.root.join(SCHEMA_HISTORY_DIR)?;
        let listed = match self.storage.list(&dir).await {
            Ok(l) => l,
            Err(_) => return Ok(None),
        };
        let committed: BTreeSet<&str> = self.instants.iter().map(|i| i.timestamp.as_str()).collect();
        let latest = listed
            .iter()
            .filter_map(|m| {
                let name = m.url.as_str().rsplit('/').next()?;
                let ts = name.strip_suffix(".schemacommit")?.split('_').next()?;
                committed.contains(ts).then(|| (ts.to_string(), m.url.clone()))
            })
            .max();
        let Some((_, url)) = latest else { return Ok(None) };
        let bytes = self.storage.get(&url).await?;
        let versions = parse_internal_history(&bytes)?;
        Ok((!versions.is_empty()).then_some(versions))
    }

    fn instant(&self, ts: &str) -> Option<&Instant> {
        self.instants.iter().find(|i| i.timestamp == ts)
    }

    async fn commit_info(&mut self, ts: &str) -> Result<Option<CommitInfo>> {
        if let Some(c) = self.commit_info.get(ts) {
            return Ok(c.clone());
        }
        let info = match self.instant(ts).cloned() {
            Some(instant) => {
                let json = self
                    .table
                    .get_timeline()
                    .get_instant_metadata_in_json(&instant)
                    .await
                    .map_err(|e| herr(&self.ident, e))?;
                Some(parse_commit_info(&json)?)
            }
            None => None,
        };
        self.commit_info.insert(ts.to_string(), info.clone());
        Ok(info)
    }

    fn committed_at(&self, instant: &Instant) -> TimestampMicros {
        let ts = instant.completion_timestamp.as_deref().unwrap_or(&instant.timestamp);
        match Instant::parse_datetime(ts, &self.timezone) {
            Ok(dt) => TimestampMicros(dt.timestamp_micros()),
            Err(_) => TimestampMicros::from_millis(instant.epoch_millis),
        }
    }

    async fn slices(&self, as_of: Option<&str>) -> Result<Vec<FileSlice>> {
        let mut ro = ReadOptions::new();
        if let Some(ts) = as_of {
            ro = ro.with_as_of_timestamp(ts);
        }
        let mut slices = self
            .table
            .get_file_slices(&ro)
            .await
            .map_err(|e| herr(&self.ident, e))?;
        slices.sort_by(|a, b| (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id())));
        // hudi-rs main table/mod.rs refuse_bootstrap_skeletons.
        if self.props.contains_key(BOOTSTRAP_BASE_PATH)
            && let Some(s) = slices.iter().find(|s| {
                s.base_file
                    .as_ref()
                    .is_some_and(|b| b.commit_timestamp == METADATA_BOOTSTRAP_INSTANT_TS)
            })
        {
            return Err(DlmError::Unsupported(format!(
                "Hudi table {}: METADATA_ONLY bootstrap skeleton file slices are not supported: file group \
                 '{}' in partition '{}' still has its bootstrap base file, whose data columns are under {}",
                self.ident,
                s.file_id(),
                s.partition_path,
                BOOTSTRAP_BASE_PATH
            )));
        }
        Ok(slices)
    }

    // ------------------------------------------------------------------ schema

    /// The schema version a file written at `instant` (requested time) was
    /// written under, registering it in `self.schemas`.
    async fn writer_schema(&mut self, instant: &str) -> Result<SchemaVersion> {
        match &self.schema_source {
            SchemaSource::History(versions) => {
                // Files older than the first recorded version were written
                // before schema-on-read was on; the oldest version describes them.
                let v = version_at(versions, instant).unwrap_or(&versions[0]).clone();
                Ok(self.register_native(&v))
            }
            SchemaSource::Allocated { .. } => {
                let avro = match self.commit_info(instant).await? {
                    Some(CommitInfo { schema: Some(s), .. }) => Some(s),
                    _ => None,
                };
                match avro {
                    Some(a) => self.register_avro(&a, instant),
                    None => self.current_schema_version().await,
                }
            }
        }
    }

    fn register_native(&mut self, v: &InternalVersion) -> SchemaVersion {
        let id = SchemaId(v.version_id);
        self.schemas.entry(id).or_insert_with(|| Schema {
            id,
            fields: v.fields.clone(),
            id_source: FieldIdSource::Native,
        });
        SchemaVersion {
            id,
            fields: v.fields.clone(),
        }
    }

    fn register_avro(&mut self, avro: &str, instant: &str) -> Result<SchemaVersion> {
        let SchemaSource::Allocated { known, by_avro } = &mut self.schema_source else {
            unreachable!("register_avro without allocated ids")
        };
        if let Some(v) = by_avro.get(avro) {
            return Ok(v.clone());
        }
        let mut fields = avro_to_fields(avro)?;
        allocate_field_ids(&mut fields, known);
        // The same field list under another Avro rendering shares the id.
        let existing = self.schemas.values().find(|s| s.fields == fields).map(|s| s.id);
        let id = existing.unwrap_or_else(|| SchemaId(instant.parse().unwrap_or(self.schemas.len() as i64)));
        self.schemas.entry(id).or_insert_with(|| Schema {
            id,
            fields: fields.clone(),
            id_source: FieldIdSource::Allocated,
        });
        let v = SchemaVersion { id, fields };
        by_avro.insert(avro.to_string(), v.clone());
        Ok(v)
    }

    /// The table schema now: the last `.hoodie/.schema` version, or the
    /// latest commit's Avro schema (hudi-core falls back to the create schema).
    async fn current_schema_version(&mut self) -> Result<SchemaVersion> {
        if let SchemaSource::History(versions) = &self.schema_source {
            let v = versions.last().expect("non-empty history").clone();
            return Ok(self.register_native(&v));
        }
        let latest = self.instants.last().map(|i| i.timestamp.clone());
        let mut avro = None;
        if let Some(ts) = &latest
            && let Some(CommitInfo { schema: Some(s), .. }) = self.commit_info(ts).await?
        {
            avro = Some(s);
        }
        if avro.is_none() {
            avro = self.table.get_schema_in_avro_str().await.ok();
        }
        match avro {
            Some(a) => self.register_avro(&a, latest.as_deref().unwrap_or("0")),
            None => {
                let id = SchemaId(0);
                self.schemas.entry(id).or_insert_with(|| Schema {
                    id,
                    fields: vec![],
                    id_source: FieldIdSource::Allocated,
                });
                Ok(SchemaVersion { id, fields: vec![] })
            }
        }
    }

    // --------------------------------------------------------------- partitions

    /// The partition spec, or why there is none.
    fn partition_spec(&mut self, current: &SchemaVersion) -> PartitionPlan {
        let fields: Vec<String> = self
            .props
            .get("hoodie.table.partition.fields")
            .map(|v| {
                v.split(',')
                    .map(str::trim)
                    .filter(|f| !f.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let flag = |k: &str| self.props.get(k).is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
        let hive_style = flag("hoodie.datasource.write.hive_style_partitioning");
        let url_encoded = flag("hoodie.datasource.write.partitionpath.urlencode");
        let (kind, keygen) = keygen_kind(&self.props, &fields);
        let none = |reason: Option<String>| PartitionPlan {
            spec: PartitionSpec::unpartitioned(0),
            fields: vec![],
            types: vec![],
            hive_style,
            url_encoded,
            lost: reason,
        };
        if fields.is_empty() || kind == KeyGenKind::NonPartitioned {
            return none(None);
        }
        if kind == KeyGenKind::DerivedPaths {
            return none(Some(format!(
                "partitioning by {} is not carried over: key generator {keygen} derives partition paths from \
                 the values, so they are not column values DuckLake could prune on",
                fields.join(",")
            )));
        }
        let mut spec_fields = vec![];
        let mut types = vec![];
        for (i, name) in fields.iter().enumerate() {
            let Some(f) = current.fields.iter().find(|f| &f.name == name) else {
                return none(Some(format!(
                    "partitioning is not carried over: partition field '{name}' is not a top-level column"
                )));
            };
            if !path_typed(&f.ty) {
                return none(Some(format!(
                    "partitioning is not carried over: partition field '{name}' is {:?}, whose path rendering \
                     depends on the writer",
                    f.ty
                )));
            }
            spec_fields.push(PartitionField {
                source_field: f.id,
                partition_field_id: 1000 + i as i64,
                name: name.clone(),
                transform: Transform::Identity,
            });
            types.push(f.ty.clone());
        }
        PartitionPlan {
            spec: PartitionSpec {
                id: SpecId(0),
                fields: spec_fields,
            },
            fields,
            types,
            hive_style,
            url_encoded,
            lost: None,
        }
    }

    // -------------------------------------------------------------------- files

    async fn data_file(&mut self, slice: &FileSlice, pp: &PartitionPlan) -> Result<DataFile> {
        let base = slice.base_file.as_ref().expect("slice with a base file");
        let name = base.file_name();
        let rel = if slice.partition_path.is_empty() {
            name.clone()
        } else {
            format!("{}/{}", slice.partition_path, name)
        };
        let key = self.root.join(&rel)?;
        let format = match base.extension.to_ascii_lowercase().as_str() {
            "parquet" => FileFormat::Parquet,
            "orc" => FileFormat::Orc,
            _ => FileFormat::Other,
        };
        let info = self.commit_info(&base.commit_timestamp).await?;
        let (stat_rows, stat_size) = info
            .as_ref()
            .and_then(|i| i.files.get(&name).copied())
            .unwrap_or((None, None));
        let mut size = base
            .file_metadata
            .as_ref()
            .map(|m| m.size)
            .filter(|s| *s > 0)
            .or(stat_size);
        let record_count = match stat_rows {
            Some(n) if format == FileFormat::Parquet => n,
            _ if format == FileFormat::Parquet => {
                let footer = dlm_parquet::read_footer(&self.storage, &key, size).await?;
                self.footer_counts += 1;
                size = Some(footer.file_size);
                footer.num_rows
            }
            _ => stat_rows.unwrap_or(0),
        };
        let size = match size {
            Some(s) => s,
            None => self.storage.head(&key).await?.size,
        };
        let writer = self.writer_schema(&base.commit_timestamp).await?;
        let binding = if format == FileFormat::Parquet {
            ColumnBinding::ByName(name_map(&writer.fields))
        } else {
            ColumnBinding::NeedsRewrite(RewriteReason::NonParquet(format!("{} base file", base.extension)))
        };
        let partition = if pp.spec.fields.is_empty() {
            vec![]
        } else {
            let raw = split_segments(&slice.partition_path, &pp.fields, pp.hive_style, pp.url_encoded)
                .map_err(|e| DlmError::InvalidSource(format!("Hudi table {}: {e}", self.ident)))?;
            raw.iter()
                .zip(&pp.types)
                .map(|(r, t)| typed_value(r.as_deref(), t))
                .collect::<std::result::Result<Vec<Value>, String>>()
                .map_err(|e| DlmError::InvalidSource(format!("Hudi table {}: {}: {e}", self.ident, rel)))?
        };
        Ok(DataFile {
            key,
            format,
            size,
            record_count,
            spec: pp.spec.id,
            partition,
            binding,
            writer_schema: Some(writer.id),
            stats: None,
            etag: None,
            sequence_number: None,
        })
    }

    /// Files of one table state. Slices with log files become blockers (when
    /// `blockers` is set) and are left out; returns them as `(file id,
    /// partition, log count)`.
    async fn state_files(
        &mut self,
        slices: &[FileSlice],
        pp: &PartitionPlan,
        report: bool,
    ) -> Result<(Vec<DataFile>, Vec<(String, String, usize)>)> {
        let mut files = vec![];
        let mut logged = vec![];
        for s in slices {
            if s.has_log_file() || s.base_file.is_none() {
                logged.push((s.file_id().to_string(), s.partition_path.clone(), s.log_files.len()));
                if report {
                    let scope = match s.log_files.iter().next() {
                        Some(l) => {
                            let rel = s.log_file_relative_path(l).unwrap_or_else(|_| l.file_name());
                            BlockerScope::File(self.root.join(&rel)?)
                        }
                        None => BlockerScope::Table,
                    };
                    self.blockers.push(Blocker {
                        kind: BlockerKind::MorLogs,
                        scope,
                        detail: format!(
                            "file group {} in partition '{}' has {} log file(s){}; compact it in the source, or \
                             rewrite the table through the Hudi reader",
                            s.file_id(),
                            s.partition_path,
                            s.log_files.len(),
                            if s.base_file.is_none() { " and no base file" } else { "" }
                        ),
                    });
                }
                continue;
            }
            files.push(self.data_file(s, pp).await?);
        }
        Ok((files, logged))
    }

    fn validate_partitions(&mut self, files: &mut [DataFile], pp: &mut PartitionPlan, slices: &[FileSlice]) {
        if pp.spec.fields.is_empty() {
            return;
        }
        // A string field's default partition holds nulls and empty strings
        // alike, so no single partition value is right for it.
        let ambiguous = slices.iter().find(|s| {
            split_segments(&s.partition_path, &pp.fields, pp.hive_style, pp.url_encoded).is_ok_and(|raw| {
                raw.iter()
                    .zip(&pp.types)
                    .any(|(r, t)| r.is_none() && *t == dlm_model::schema::DataType::String)
            })
        });
        if let Some(s) = ambiguous {
            pp.lost = Some(format!(
                "partitioning is not carried over: partition '{}' is the default partition of a string field, \
                 which holds both nulls and empty strings",
                s.partition_path
            ));
            pp.spec = PartitionSpec::unpartitioned(0);
            for f in files.iter_mut() {
                f.partition.clear();
            }
        }
    }

    // --------------------------------------------------------------------- load

    async fn load(mut self) -> Result<SourceTable> {
        let latest_slices = self.slices(None).await?;
        let current = self.current_schema_version().await?;
        let mut pp = self.partition_spec(&current);

        let mut dropped = vec![];
        let commits = match self.opts.history.clone() {
            HistoryPolicy::Latest => {
                let (mut files, logged) = self.state_files(&latest_slices, &pp, true).await?;
                self.validate_partitions(&mut files, &mut pp, &latest_slices);
                match self.instants.last().cloned() {
                    None => vec![],
                    Some(last) => {
                        let mut summary = BTreeMap::new();
                        summary.insert("hudi.instant".to_string(), last.timestamp.clone());
                        summary.insert("hudi.action".to_string(), last.action.as_ref().to_string());
                        if self.footer_counts > 0 {
                            summary.insert(SUMMARY_COUNT_FROM_FOOTER.into(), self.footer_counts.to_string());
                        }
                        if !logged.is_empty() {
                            summary.insert(SUMMARY_MOR_LOG_GROUPS.into(), logged.len().to_string());
                        }
                        vec![Commit {
                            source_id: last.timestamp.clone(),
                            parent: None,
                            sequence_number: self.instants.len() as i64,
                            committed_at: self.committed_at(&last),
                            timestamp_source: TsSource::Metadata,
                            schema: current.id,
                            operation: OpKind::LatestState,
                            files_added: files,
                            files_removed: vec![],
                            deletes: vec![],
                            summary,
                        }]
                    }
                }
            }
            policy => {
                // Blockers for the live state still apply.
                let (_, _) = self.state_files(&latest_slices, &pp, true).await?;
                self.validate_partitions(&mut [], &mut pp, &latest_slices);
                self.history(policy, &pp, &mut dropped).await?
            }
        };

        // Rename-shaped differences between writer schemas and the current one
        // (only without `.hoodie/.schema`, where ids can't tell).
        if matches!(self.schema_source, SchemaSource::Allocated { .. }) {
            let mut seen = BTreeSet::new();
            for c in &commits {
                for f in &c.files_added {
                    let Some(w) = f.writer_schema else { continue };
                    if w == current.id || !seen.insert(w) {
                        continue;
                    }
                    if let Some((gone, new)) = rename_shaped(&self.schemas[&w].fields, &current.fields) {
                        self.blockers.push(Blocker::table(
                            BlockerKind::Other,
                            format!(
                                "rename-shaped schema change without .hoodie/.schema: column(s) {gone:?} of the schema \
                                 files like {} were written with are gone and {new:?} were added; by name those files \
                                 would read NULLs (hudi-rs refuses renames too)",
                                f.key
                            ),
                        ));
                    }
                }
            }
        }
        for (path, ty) in unsupported_types(&current.fields) {
            let id = field_paths(&current.fields)
                .into_iter()
                .find(|(p, _)| *p == path)
                .map(|(_, id)| id)
                .unwrap_or(FieldId(0));
            self.blockers.push(Blocker {
                kind: BlockerKind::UnsupportedType,
                scope: BlockerScope::Column(id),
                detail: format!("column '{path}' has type {ty}"),
            });
        }
        let non_parquet = commits
            .iter()
            .flat_map(|c| &c.files_added)
            .filter(|f| f.format != FileFormat::Parquet)
            .count();
        if non_parquet > 0 {
            self.blockers.push(Blocker::table(
                BlockerKind::NonParquetFiles,
                format!("{non_parquet} base file(s) are not Parquet"),
            ));
        }
        if let Some(reason) = &pp.lost {
            self.blockers
                .push(Blocker::table(BlockerKind::LostFeature, reason.clone()));
        }

        let mut properties: BTreeMap<String, String> = self.props.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        properties.insert("dlm.hudi.table_type".into(), self.table.table_type());
        let format_version = self.props.get("hoodie.table.version").cloned().unwrap_or_default();
        let refs = self
            .instants
            .last()
            .map(|i| {
                vec![SourceRef {
                    name: "main".into(),
                    kind: RefKind::Main,
                    source_id: i.timestamp.clone(),
                    max_ref_age_ms: None,
                }]
            })
            .unwrap_or_default();
        let mut specs = BTreeMap::new();
        specs.insert(pp.spec.id, pp.spec.clone());
        let mut table = SourceTable {
            locator: self.locator.clone(),
            format_version,
            source_uuid: None,
            current_schema: current.id,
            schemas: std::mem::take(&mut self.schemas),
            default_spec: pp.spec.id,
            specs,
            commits,
            refs,
            properties,
            fallback_name_map: None,
            blockers: std::mem::take(&mut self.blockers),
            dropped_history: dropped,
        };
        if self.opts.check_files {
            self.check_files(&mut table).await;
        }
        Ok(table)
    }

    /// HEAD every data file: fill `etag`, report unreadable files.
    async fn check_files(&self, table: &mut SourceTable) {
        let keys: Vec<ObjectUrl> = table
            .commits
            .iter()
            .flat_map(|c| c.files_added.iter().map(|f| f.key.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let heads = self.storage.head_many(&keys).await;
        let mut etags = HashMap::new();
        for (k, h) in keys.into_iter().zip(heads) {
            match h {
                Ok(m) => {
                    etags.insert(k, m.etag);
                }
                Err(e) => table.blockers.push(Blocker {
                    kind: BlockerKind::MissingFiles,
                    scope: BlockerScope::File(k),
                    detail: format!("data file not readable: {e}"),
                }),
            }
        }
        for c in &mut table.commits {
            for f in &mut c.files_added {
                if let Some(e) = etags.get(&f.key) {
                    f.etag = e.clone();
                }
            }
        }
    }

    // ------------------------------------------------------------------ history

    /// Completed commits in completion-time order; each instant's file slices
    /// (as of that instant) are diffed against the previous instant's. States
    /// that still have log files are folded into the next representable one,
    /// and instants whose base files the cleaner removed (and everything
    /// before them) are dropped: replaying them would reference missing files.
    async fn history(
        &mut self,
        policy: HistoryPolicy,
        pp: &PartitionPlan,
        dropped: &mut Vec<DroppedCommit>,
    ) -> Result<Vec<Commit>> {
        let present: BTreeSet<ObjectUrl> = self
            .storage
            .list(&self.root)
            .await?
            .into_iter()
            .map(|m| m.url)
            .collect();
        let instants = self.instants.clone();

        // The last instant some of whose base files are gone.
        let mut first_replayable = 0;
        for (i, inst) in instants.iter().enumerate() {
            if let Some(info) = self.commit_info(&inst.timestamp).await? {
                let mut missing = None;
                for rel in &info.written {
                    let key = self.root.join(rel)?;
                    if !present.contains(&key) {
                        missing = Some(key);
                        break;
                    }
                }
                if let Some(m) = missing {
                    first_replayable = i + 1;
                    tracing::debug!(instant = %inst.timestamp, file = %m, "hudi history: base file cleaned");
                }
            }
        }
        for inst in &instants[..first_replayable] {
            dropped.push(DroppedCommit {
                source_id: inst.timestamp.clone(),
                reason: "base files written by this instant (or a later one before the replayable range) were \
                         removed by the cleaner"
                    .into(),
            });
        }

        let mut kept: Vec<&Instant> = instants[first_replayable..].iter().collect();
        match policy {
            HistoryPolicy::Last(n) => {
                let n = n.max(1) as usize;
                if kept.len() > n {
                    for inst in &kept[..kept.len() - n] {
                        dropped.push(DroppedCommit {
                            source_id: inst.timestamp.clone(),
                            reason: "outside the history policy (squashed into the first kept commit)".into(),
                        });
                    }
                    kept.drain(..kept.len() - n);
                }
            }
            HistoryPolicy::Since(t) => {
                let cut = kept
                    .iter()
                    .position(|i| self.committed_at(i) >= t)
                    .unwrap_or(kept.len());
                // The commit just before `t` becomes the base state.
                let start = cut.saturating_sub(1);
                for inst in &kept[..start] {
                    dropped.push(DroppedCommit {
                        source_id: inst.timestamp.clone(),
                        reason: "outside the history policy (squashed into the first kept commit)".into(),
                    });
                }
                kept.drain(..start);
            }
            _ => {}
        }

        let mut commits: Vec<Commit> = vec![];
        let mut prev: BTreeMap<ObjectUrl, DataFile> = BTreeMap::new();
        for inst in kept {
            let slices = self.slices(Some(&inst.timestamp)).await?;
            let before = self.footer_counts;
            let (files, logged) = self.state_files(&slices, pp, false).await?;
            if !logged.is_empty() {
                dropped.push(DroppedCommit {
                    source_id: inst.timestamp.clone(),
                    reason: format!(
                        "{} file group(s) have log files at this instant (merge-on-read before compaction); the \
                         next representable instant carries the change",
                        logged.len()
                    ),
                });
                continue;
            }
            let state: BTreeMap<ObjectUrl, DataFile> = files.into_iter().map(|f| (f.key.clone(), f)).collect();
            let added: Vec<DataFile> = state
                .iter()
                .filter(|(k, _)| !prev.contains_key(*k))
                .map(|(_, f)| f.clone())
                .collect();
            let removed: Vec<ObjectUrl> = prev.keys().filter(|k| !state.contains_key(*k)).cloned().collect();
            let info = self.commit_info(&inst.timestamp).await?;
            let op = info.as_ref().and_then(|i| i.operation.clone()).unwrap_or_default();
            let schema = self.writer_schema(&inst.timestamp).await?;
            let operation = op_kind(&op, inst.action.as_ref(), !added.is_empty(), !removed.is_empty());
            let mut summary = BTreeMap::new();
            summary.insert("hudi.action".to_string(), inst.action.as_ref().to_string());
            if !op.is_empty() {
                summary.insert("hudi.operation".to_string(), op);
            }
            if self.footer_counts > before {
                summary.insert(
                    SUMMARY_COUNT_FROM_FOOTER.into(),
                    (self.footer_counts - before).to_string(),
                );
            }
            commits.push(Commit {
                source_id: inst.timestamp.clone(),
                parent: commits.last().map(|c| c.source_id.clone()),
                sequence_number: commits.len() as i64 + 1,
                committed_at: self.committed_at(inst),
                timestamp_source: TsSource::Metadata,
                schema: schema.id,
                operation,
                files_added: added,
                files_removed: removed,
                deletes: vec![],
                summary,
            });
            prev = state;
        }
        Ok(commits)
    }
}

/// Sort key: completion time when the timeline records it (v8+), else the
/// requested time. Both are yyyyMMddHHmmssSSS strings in the same zone.
fn completion_key(i: &Instant) -> (String, String) {
    (
        i.completion_timestamp.clone().unwrap_or_else(|| i.timestamp.clone()),
        i.timestamp.clone(),
    )
}

/// Java `WriteOperationType` names to the neutral op kind.
fn op_kind(op: &str, action: &str, added: bool, removed: bool) -> OpKind {
    let op = op.to_ascii_lowercase();
    match op.as_str() {
        "cluster" | "compact" | "log_compact" => OpKind::Compaction,
        "delete" | "delete_prepped" | "delete_partition" => OpKind::Delete,
        "insert_overwrite" | "insert_overwrite_table" => OpKind::Overwrite,
        _ if action == "commit" && op.is_empty() && added && removed => OpKind::Overwrite,
        _ if added && !removed => OpKind::Append,
        _ if removed => OpKind::Overwrite,
        _ if !added => OpKind::SchemaOnly,
        _ => OpKind::Other,
    }
}

/// The partition layout this load uses.
#[derive(Debug, Clone)]
struct PartitionPlan {
    spec: PartitionSpec,
    fields: Vec<String>,
    types: Vec<dlm_model::schema::DataType>,
    hive_style: bool,
    url_encoded: bool,
    /// Why partitioning is not carried over, for the report.
    lost: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_info_skips_log_files() {
        let j = r#"{"partitionToWriteStats":{"p=1":[
            {"fileId":"f1","path":"p=1/f1-0_0-1-2_20250101000000000.parquet","numWrites":5,"fileSizeInBytes":100},
            {"fileId":"f2","path":"p=1/.f2-0_20250101000000000.log.1_0-1-2","numWrites":3}]},
            "operationType":"UPSERT","extraMetadata":{"schema":"{}"}}"#;
        let c = parse_commit_info(j).unwrap();
        assert_eq!(c.files.len(), 1);
        assert_eq!(c.files["f1-0_0-1-2_20250101000000000.parquet"], (Some(5), Some(100)));
        assert_eq!(c.written, vec!["p=1/f1-0_0-1-2_20250101000000000.parquet"]);
        assert_eq!(c.operation.as_deref(), Some("UPSERT"));
    }

    #[test]
    fn op_kinds() {
        assert_eq!(op_kind("insert", "commit", true, false), OpKind::Append);
        assert_eq!(op_kind("upsert", "commit", true, true), OpKind::Overwrite);
        assert_eq!(op_kind("cluster", "replacecommit", true, true), OpKind::Compaction);
        assert_eq!(op_kind("delete", "commit", true, true), OpKind::Delete);
    }
}
