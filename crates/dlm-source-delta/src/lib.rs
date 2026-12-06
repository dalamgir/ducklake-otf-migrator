//! Delta reader (delta-kernel-rs 0.31): latest state from a kernel snapshot
//! scan, history from a kernel `CommitRange`, deletion vectors as first-class
//! deletes, column mapping as field ids / name maps, ICT timestamps.
//!
//! ```text
//! let reader = DeltaReader::new(storage);
//! let table = reader.load(&locator, &LoadOptions::default()).await?;
//! ```
//!
//! Design: "Per-format readers > Delta". Decisions made here:
//!
//! * Live files come from kernel's scan metadata (`Scan::scan_metadata`),
//!   visited with our own row visitor over kernel's scan-row schema: kernel's
//!   `ScanFile` drops the stats JSON after reading `numRecords`, and we need
//!   min/max/nullCount too.
//! * A file whose stats lack `numRecords` gets `record_count = 0` and no
//!   stats; the commit summary counts them under
//!   `dlm.files_missing_num_records`. The planner reads every footer anyway
//!   and must take `num_rows` from it for those files. (The protocol requires
//!   `numRecords` whenever DVs are on, so DV files always have it.)
//! * Bindings: no column mapping and name mode use `ByName`; id mode uses
//!   `FieldIds` unless the table is partitioned or has list/map children
//!   without native ids, which `FieldIds` can't express (partition columns are
//!   not in the files and DuckLake reads them only through `is_partition` name
//!   map entries, ducklake_multi_file_reader.cpp MapColumns).
//! * Partition columns appear in name maps as `is_partition` entries keyed by
//!   the path key (the physical name). A file whose path lacks `key=value`
//!   segments for every partition column (column mapping's random prefixes)
//!   gets `NeedsRewrite(NonHivePartitionLayout)` and the table a
//!   `NonHivePartitionLayout` blocker.

pub mod kernel;
pub mod schema;
pub mod values;

use crate::kernel::{ActionCollector, RawDv, RawFile, ScanFileCollector, build_engine, dv_file, kerr};
use crate::schema::{CmMode, DeltaSchema, convert_schema, name_map};
use async_trait::async_trait;
use chrono_tz::Tz;
use delta_kernel::actions::Metadata;
use delta_kernel::commit_range::{CommitRange, DeltaAction};
use delta_kernel::engine_data::{FilteredRowVisitor, RowVisitor};
use delta_kernel::scan::StatsOptions;
use delta_kernel::{Engine, KernelError, Snapshot, SnapshotRef};
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::schema::{DataType, FieldId, Schema, SchemaId};
use dlm_model::table::{
    Blocker, BlockerKind, BlockerScope, ColumnBinding, Commit, DataFile, DeleteChange, DeltaDvDescriptor,
    DroppedCommit, FileFormat, NameMap, OpKind, PartitionField, PartitionSpec, PositionSource, RefKind, RewriteReason,
    SourceFormat, SourceRef, SourceTable, SpecId, TableLocator, Transform, TsSource,
};
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use tokio::runtime::Handle;
use url::Url;

/// Reads Delta tables through delta-kernel-rs. Read-only.
#[derive(Debug, Clone)]
pub struct DeltaReader {
    storage: Arc<Storage>,
    storage_options: BTreeMap<String, String>,
}

impl DeltaReader {
    pub fn new(storage: Arc<Storage>) -> Self {
        DeltaReader {
            storage,
            storage_options: BTreeMap::new(),
        }
    }

    /// object_store options for the kernel engine (`aws_region`,
    /// `aws_access_key_id`, ...). Locator properties are added per table.
    pub fn with_storage_options(mut self, options: BTreeMap<String, String>) -> Self {
        self.storage_options = options;
        self
    }
}

#[async_trait]
impl SourceReader for DeltaReader {
    fn format(&self) -> SourceFormat {
        SourceFormat::Delta
    }

    async fn load(&self, locator: &TableLocator, opts: &LoadOptions) -> Result<SourceTable> {
        let handle = Handle::current();
        let storage = self.storage.clone();
        let mut options = self.storage_options.clone();
        options.extend(locator.properties.iter().map(|(k, v)| (k.clone(), v.clone())));
        let locator = locator.clone();
        let opts = opts.clone();
        // Kernel APIs are synchronous and block on the default engine's own
        // executor, so run them off the async workers.
        tokio::task::spawn_blocking(move || {
            let loader = Loader {
                handle,
                storage,
                options,
                locator,
                opts,
            };
            loader.load()
        })
        .await
        .map_err(|e| DlmError::Other(format!("delta reader task failed: {e}")))?
    }
}

/// The `metaData` action fields we use.
#[derive(Debug, Clone)]
struct MetaInfo {
    id: String,
    schema_string: String,
    partition_columns: Vec<String>,
    configuration: BTreeMap<String, String>,
}

impl MetaInfo {
    fn from_kernel(m: &Metadata) -> Self {
        MetaInfo {
            id: m.id().to_string(),
            schema_string: m.schema_string().clone(),
            partition_columns: m.partition_columns().to_vec(),
            configuration: m.configuration().iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        }
    }

    fn ict_enabled(&self) -> bool {
        self.configuration
            .get("delta.enableInCommitTimestamps")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    }
}

/// Everything needed to turn file actions into neutral files under one
/// `metaData` version.
struct TableCtx {
    schema_id: SchemaId,
    schema: DeltaSchema,
    /// (logical name, physical/path key, field id, type) in `partitionColumns` order.
    partition_cols: Vec<(String, String, FieldId, DataType)>,
    spec: SpecId,
    binding: ColumnBinding,
    /// Name map without partition entries, for id-mode files whose footer
    /// turns out to lack field ids.
    fallback: Option<NameMap>,
}

/// Accumulates schemas/specs/blockers across metadata versions.
struct Model {
    known_ids: BTreeMap<String, FieldId>,
    schemas: BTreeMap<SchemaId, Schema>,
    specs: BTreeMap<SpecId, PartitionSpec>,
    blockers: Vec<Blocker>,
    non_hive_files: u64,
    missing_num_records: u64,
    tz: Tz,
}

impl Model {
    fn ctx(&mut self, meta: &MetaInfo, schema_id: SchemaId) -> Result<TableCtx> {
        let mode = CmMode::from_config(&meta.configuration);
        let schema = convert_schema(&meta.schema_string, mode, &mut self.known_ids)?;
        for b in &schema.blockers {
            if !self.blockers.contains(b) {
                self.blockers.push(b.clone());
            }
        }
        for (k, v) in &meta.configuration {
            if let Some(name) = k.strip_prefix("delta.constraints.") {
                let b = Blocker::table(
                    BlockerKind::LostFeature,
                    format!("CHECK constraint '{name}' ({v}) is not carried over"),
                );
                if !self.blockers.contains(&b) {
                    self.blockers.push(b);
                }
            }
        }
        let mut partition_cols = vec![];
        for p in &meta.partition_columns {
            let f = schema.fields.iter().find(|f| &f.name == p).ok_or_else(|| {
                DlmError::InvalidSource(format!("partition column '{p}' is not a top-level schema field"))
            })?;
            partition_cols.push((p.clone(), f.physical().to_string(), f.id, f.ty.clone()));
        }
        let fields: Vec<PartitionField> = partition_cols
            .iter()
            .enumerate()
            .map(|(i, (name, _, id, _))| PartitionField {
                source_field: *id,
                partition_field_id: 1000 + i as i64,
                name: name.clone(),
                transform: Transform::Identity,
            })
            .collect();
        let spec = match self.specs.values().find(|s| s.fields == fields) {
            Some(s) => s.id,
            None => {
                let id = SpecId(self.specs.len() as i64);
                self.specs.insert(id, PartitionSpec { id, fields });
                id
            }
        };
        let keys: Vec<(FieldId, String)> = partition_cols.iter().map(|(_, k, id, _)| (*id, k.clone())).collect();
        let full_map = name_map(&schema.fields, &keys);
        let (binding, fallback) = match mode {
            CmMode::Id if partition_cols.is_empty() && !schema.synthetic_nested => {
                (ColumnBinding::FieldIds, Some(name_map(&schema.fields, &[])))
            }
            _ => (ColumnBinding::ByName(full_map), None),
        };
        self.schemas.entry(schema_id).or_insert_with(|| Schema {
            id: schema_id,
            fields: schema.fields.clone(),
            id_source: schema.id_source,
        });
        Ok(TableCtx {
            schema_id,
            schema,
            partition_cols,
            spec,
            binding,
            fallback,
        })
    }

    /// One live/added file to a neutral data file (+ its DV delete).
    fn data_file(
        &mut self,
        ctx: &TableCtx,
        root: &ObjectUrl,
        raw: &RawFile,
    ) -> Result<(DataFile, Option<DeleteChange>)> {
        let key = root.join_uri_encoded(&raw.path)?;
        let mut partition = Vec::with_capacity(ctx.partition_cols.len());
        for (name, phys, _, ty) in &ctx.partition_cols {
            // partitionValues is keyed by physical name under column mapping
            // (delta2ducklake convert.py _partition_physical_names).
            let raw_v = raw
                .partition_values
                .get(phys)
                .or_else(|| raw.partition_values.get(name))
                .map(String::as_str);
            partition.push(
                values::partition_value(raw_v, ty, &self.tz)
                    .map_err(|e| DlmError::InvalidSource(format!("{key}: partition column '{name}': {e}")))?,
            );
        }
        let parsed = raw
            .stats
            .as_deref()
            .and_then(|s| values::parse_stats(s, &ctx.schema.fields));
        let num_records = parsed.as_ref().and_then(|p| p.num_records);
        if num_records.is_none() {
            self.missing_num_records += 1;
        }
        let mut binding = ctx.binding.clone();
        if !ctx.partition_cols.is_empty() && !hive_layout_ok(&key, &ctx.partition_cols) {
            self.non_hive_files += 1;
            binding = ColumnBinding::NeedsRewrite(RewriteReason::NonHivePartitionLayout);
        }
        let file = DataFile {
            key: key.clone(),
            format: FileFormat::Parquet,
            size: raw.size.max(0) as u64,
            record_count: num_records.unwrap_or(0),
            spec: ctx.spec,
            partition,
            binding,
            writer_schema: None,
            stats: num_records.and(parsed.map(|p| p.stats)),
            etag: None,
            sequence_number: None,
        };
        let del = raw.dv.as_ref().map(|dv| dv_delete(&key, dv, root));
        Ok((file, del))
    }
}

fn dv_delete(target: &ObjectUrl, dv: &RawDv, root: &ObjectUrl) -> DeleteChange {
    DeleteChange::Positions {
        target: target.clone(),
        source: PositionSource::DeltaDv(DeltaDvDescriptor {
            storage_type: dv.storage_type.clone(),
            path_or_inline_dv: dv.path_or_inline_dv.clone(),
            offset: dv.offset,
            size_in_bytes: dv.size_in_bytes,
            cardinality: dv.cardinality,
            table_root: root.clone(),
        }),
        cardinality: dv.cardinality.max(0) as u64,
    }
}

/// Every partition column must appear as a `key=value` directory segment for
/// DuckLake to read it (ducklake_multi_file_reader.cpp MapColumns parses
/// `HivePartitioning::Parse(file.path)` and looks up the name map's
/// source_name).
fn hive_layout_ok(key: &ObjectUrl, cols: &[(String, String, FieldId, DataType)]) -> bool {
    let s = key.as_str();
    let path = s.split_once("://").map(|(_, r)| r).unwrap_or(s);
    let mut segs: Vec<&str> = path.split('/').collect();
    segs.pop(); // file name
    cols.iter().all(|(_, phys, _, _)| {
        segs.iter()
            .any(|seg| seg.split_once('=').is_some_and(|(k, _)| k == phys))
    })
}

fn format_version(snapshot: &SnapshotRef) -> String {
    let p = snapshot.table_configuration().protocol();
    let mut s = format!("reader={},writer={}", p.min_reader_version(), p.min_writer_version());
    if let Some(f) = p.reader_features() {
        let names: Vec<String> = f.iter().map(|f| f.to_string()).collect();
        s.push_str(&format!(";readerFeatures=[{}]", names.join(",")));
    }
    if let Some(f) = p.writer_features() {
        let names: Vec<String> = f.iter().map(|f| f.to_string()).collect();
        s.push_str(&format!(";writerFeatures=[{}]", names.join(",")));
    }
    s
}

fn is_catalog_managed(snapshot: &SnapshotRef) -> bool {
    let p = snapshot.table_configuration().protocol();
    p.reader_features()
        .into_iter()
        .flatten()
        .chain(p.writer_features().into_iter().flatten())
        .any(|f| f.to_string().to_ascii_lowercase().starts_with("catalog"))
}

/// What `_delta_log/` holds.
#[derive(Debug, Default)]
struct LogListing {
    commits: BTreeMap<u64, TimestampMicros>,
    checkpoints: BTreeMap<u64, TimestampMicros>,
}

impl LogListing {
    /// The earliest version a snapshot can be rebuilt at with every later
    /// commit present.
    fn earliest_reconstructable(&self, end: u64) -> Option<u64> {
        let all_commits_from = |v: u64| (v + 1..=end).all(|c| self.commits.contains_key(&c));
        let mut candidates: Vec<u64> = self.checkpoints.keys().copied().filter(|v| *v <= end).collect();
        if self.commits.contains_key(&0) {
            candidates.push(0);
        }
        candidates.sort();
        candidates.into_iter().find(|v| all_commits_from(*v))
    }
}

fn parse_log_name(name: &str) -> Option<(u64, bool)> {
    let (num, rest) = name.split_once('.')?;
    if num.len() != 20 || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let v: u64 = num.parse().ok()?;
    if rest == "json" {
        Some((v, false))
    } else if rest.starts_with("checkpoint") && (rest.ends_with(".parquet") || rest.ends_with(".json")) {
        Some((v, true))
    } else {
        None
    }
}

/// A commit read from the log, before conversion.
struct ReadCommit {
    version: u64,
    file_timestamp: i64,
    actions: ActionCollector,
    metadata: Option<MetaInfo>,
}

struct Loader {
    handle: Handle,
    storage: Arc<Storage>,
    options: BTreeMap<String, String>,
    locator: TableLocator,
    opts: LoadOptions,
}

impl Loader {
    fn root(&self) -> ObjectUrl {
        self.locator.location.as_dir()
    }

    fn list_log(&self) -> Result<LogListing> {
        let log = self.root().join("_delta_log/")?;
        let items = self.handle.block_on(self.storage.list(&log))?;
        let mut l = LogListing::default();
        for m in items {
            let Some(rel) = m.url.relative_to(&log) else { continue };
            if rel.contains('/') {
                continue;
            }
            if let Some((v, cp)) = parse_log_name(rel) {
                let ts = m.last_modified.unwrap_or_default();
                if cp {
                    l.checkpoints.insert(v, ts);
                } else {
                    l.commits.insert(v, ts);
                }
            }
        }
        Ok(l)
    }

    fn snapshot(&self, engine: &dyn Engine, url: &Url, version: Option<u64>) -> Result<SnapshotRef> {
        let mut b = Snapshot::builder_for(url.as_str());
        if let Some(v) = version {
            b = b.at_version(v);
        }
        b.build(engine).map_err(|e| {
            let msg = e.to_string();
            match &e {
                delta_kernel::Error::Kernel(KernelError::Unsupported(m)) => {
                    DlmError::Unsupported(format!("Delta table {}: {m}", self.locator.ident))
                }
                // Types and features kernel can't read (e.g. geometry/geography
                // without kernel's in-development geo types, unknown reader
                // features): nothing here can list the table, so refuse.
                _ if msg.contains("not supported") || msg.contains("Unsupported") => {
                    DlmError::Unsupported(format!("Delta table {}: {msg}", self.locator.ident))
                }
                _ => kerr(format!("{}: {msg}", self.locator.location)),
            }
        })
    }

    fn scan_files(&self, engine: &dyn Engine, snapshot: &SnapshotRef) -> Result<Vec<RawFile>> {
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_stats(StatsOptions::json_only())
            .without_row_transforms()
            .build()
            .map_err(kerr)?;
        let mut collector = ScanFileCollector::default();
        for meta in scan.scan_metadata(engine).map_err(kerr)? {
            let meta = meta.map_err(kerr)?;
            collector.visit_rows_of(&meta.scan_files).map_err(kerr)?;
        }
        Ok(collector.files)
    }

    fn load(self) -> Result<SourceTable> {
        let root = self.root();
        let url = Url::parse(root.as_str()).map_err(|e| DlmError::InvalidSource(format!("{root}: {e}")))?;
        let engine = build_engine(&url, &self.options)?;
        let tz = values::parse_time_zone(&self.opts.partition_time_zone)?;
        let mut model = Model {
            known_ids: BTreeMap::new(),
            schemas: BTreeMap::new(),
            specs: BTreeMap::new(),
            blockers: vec![],
            non_hive_files: 0,
            missing_num_records: 0,
            tz,
        };

        // Latest snapshot. A catalog-managed table refuses a filesystem-only
        // latest read (snapshot/builder.rs validate_catalog_managed_build_result);
        // read its last published version to report it, then refuse.
        let latest = match self.snapshot(engine.as_ref(), &url, None) {
            Ok(s) => s,
            Err(e) if e.to_string().contains("Max catalog version") => {
                let listing = self.list_log()?;
                let v = *listing
                    .commits
                    .keys()
                    .next_back()
                    .ok_or_else(|| DlmError::InvalidSource(format!("{root}: no published commits")))?;
                self.snapshot(engine.as_ref(), &url, Some(v))?
            }
            Err(e) => return Err(e),
        };
        if is_catalog_managed(&latest) {
            model.blockers.push(Blocker::table(
                BlockerKind::CatalogManaged,
                "catalogManaged table: the filesystem log may lag the catalog's ratified commits; \
                 reading it needs a catalog client (deferred)",
            ));
        }
        let end = latest.version();
        let latest_meta = MetaInfo::from_kernel(latest.table_configuration().metadata());
        if latest_meta
            .configuration
            .get("delta.enableRowTracking")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            model.blockers.push(Blocker::table(
                BlockerKind::LostFeature,
                "row tracking (delta.enableRowTracking): row ids and commit versions are not carried over",
            ));
        }

        let mut dropped = vec![];
        let commits = match &self.opts.history {
            HistoryPolicy::Latest => {
                let ctx = model.ctx(&latest_meta, SchemaId(end as i64))?;
                let ts = latest.reader().get_timestamp(engine.as_ref()).map_err(kerr)?;
                let ts_source = if latest_meta.ict_enabled() {
                    TsSource::InCommit
                } else {
                    TsSource::Metadata
                };
                let files = self.scan_files(engine.as_ref(), &latest)?;
                vec![self.state_commit(
                    &mut model,
                    &ctx,
                    end,
                    TimestampMicros::from_millis(ts),
                    ts_source,
                    &files,
                )?]
            }
            policy => self.history(&engine, &url, &mut model, &latest, policy.clone(), &mut dropped)?,
        };

        let current_schema = commits
            .last()
            .map(|c| c.schema)
            .unwrap_or_else(|| *model.schemas.keys().next_back().unwrap());
        // The current spec and fallback map are the latest metadata's.
        let cur_ctx = model.ctx(&latest_meta, current_schema)?;
        let mut table = SourceTable {
            locator: self.locator.clone(),
            format_version: format_version(&latest),
            source_uuid: Some(latest_meta.id.clone()),
            current_schema,
            schemas: std::mem::take(&mut model.schemas),
            default_spec: cur_ctx.spec,
            specs: std::mem::take(&mut model.specs),
            commits,
            refs: vec![SourceRef {
                name: "main".into(),
                kind: RefKind::Main,
                source_id: end.to_string(),
                max_ref_age_ms: None,
            }],
            properties: latest_meta.configuration.clone(),
            fallback_name_map: cur_ctx.fallback.clone(),
            blockers: vec![],
            dropped_history: dropped,
        };
        if model.non_hive_files > 0 {
            model.blockers.push(Blocker::table(
                BlockerKind::NonHivePartitionLayout,
                format!(
                    "{} data file(s) are not under key=value partition directories (column mapping \
                     writes random prefixes); DuckLake reads partition columns only from k=v paths",
                    model.non_hive_files
                ),
            ));
        }
        if self.opts.check_files {
            self.check_files(&mut table, &mut model.blockers)?;
        }
        table.blockers = model.blockers;
        Ok(table)
    }

    /// A synthetic commit holding a whole table state.
    fn state_commit(
        &self,
        model: &mut Model,
        ctx: &TableCtx,
        version: u64,
        committed_at: TimestampMicros,
        ts_source: TsSource,
        files: &[RawFile],
    ) -> Result<Commit> {
        let root = self.root();
        let before = model.missing_num_records;
        let mut files_added = Vec::with_capacity(files.len());
        let mut deletes = vec![];
        for f in files {
            let (df, del) = model.data_file(ctx, &root, f)?;
            files_added.push(df);
            deletes.extend(del);
        }
        let mut summary = BTreeMap::new();
        summary.insert("delta.version".into(), version.to_string());
        let missing = model.missing_num_records - before;
        if missing > 0 {
            summary.insert("dlm.files_missing_num_records".into(), missing.to_string());
        }
        Ok(Commit {
            source_id: version.to_string(),
            parent: None,
            sequence_number: version as i64,
            committed_at,
            timestamp_source: ts_source,
            schema: ctx.schema_id,
            operation: OpKind::LatestState,
            files_added,
            files_removed: vec![],
            deletes,
            summary,
        })
    }

    /// Read commits `(from, to]` through kernel's CommitRange (fail-on-data-loss on).
    fn read_commits(&self, engine: &Arc<dyn Engine>, url: &Url, from: u64, to: u64) -> Result<Vec<ReadCommit>> {
        if from >= to {
            return Ok(vec![]);
        }
        let range = CommitRange::builder_for(url.as_str(), from + 1)
            .with_end_version(to)
            .build(engine.as_ref())
            .map_err(kerr)?;
        let mut out = vec![];
        let iter = range
            .commits(
                engine.clone(),
                None,
                &[
                    DeltaAction::Add,
                    DeltaAction::Remove,
                    DeltaAction::Metadata,
                    DeltaAction::CommitInfo,
                ],
            )
            .map_err(kerr)?;
        for c in iter {
            let c = c.map_err(kerr)?;
            let mut actions = ActionCollector::default();
            let mut metadata = None;
            for batch in c.get_actions(engine.as_ref()).map_err(kerr)? {
                let batch = batch.map_err(kerr)?;
                actions.visit_rows_of(batch.as_ref()).map_err(kerr)?;
                if let Some(m) = Metadata::try_new_from_data(batch.as_ref()).map_err(kerr)? {
                    metadata = Some(MetaInfo::from_kernel(&m));
                }
            }
            out.push(ReadCommit {
                version: c.version(),
                file_timestamp: c.timestamp(),
                actions,
                metadata,
            });
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn history(
        &self,
        engine: &Arc<dyn Engine>,
        url: &Url,
        model: &mut Model,
        latest: &SnapshotRef,
        policy: HistoryPolicy,
        dropped: &mut Vec<DroppedCommit>,
    ) -> Result<Vec<Commit>> {
        let end = latest.version();
        let listing = self.list_log()?;
        let earliest = listing.earliest_reconstructable(end).unwrap_or(end);
        let read = self.read_commits(engine, url, earliest, end)?;
        let ts_of = |rc: &ReadCommit| rc.actions.in_commit_timestamp.unwrap_or(rc.file_timestamp);
        let requested = match policy {
            HistoryPolicy::Full | HistoryPolicy::Squash(_) | HistoryPolicy::Latest => 0,
            HistoryPolicy::Last(n) => end.saturating_sub(n.max(1) as u64 - 1),
            HistoryPolicy::Since(t) => {
                let earliest_ts = self
                    .snapshot(engine.as_ref(), url, Some(earliest))
                    .ok()
                    .and_then(|s| s.reader().get_timestamp(engine.as_ref()).ok())
                    .map(TimestampMicros::from_millis)
                    .or_else(|| listing.commits.get(&earliest).copied());
                if earliest_ts.is_some_and(|ts| ts >= t) {
                    earliest
                } else {
                    read.iter()
                        .find(|rc| TimestampMicros::from_millis(ts_of(rc)) >= t)
                        .map(|rc| rc.version)
                        .unwrap_or(end)
                }
            }
        };
        let mut start = requested.max(earliest);
        if requested < earliest {
            for v in listing
                .commits
                .keys()
                .copied()
                .filter(|v| *v >= requested && *v < earliest)
            {
                dropped.push(DroppedCommit {
                    source_id: v.to_string(),
                    reason: "log no longer replayable from here (checkpoint/log cleanup)".into(),
                });
            }
        }

        // Earliest replayable version = earliest version whose data and DV
        // files (for every file live at or after it) still exist.
        loop {
            let missing_from = self.missing_file_floor(engine, url, start, &read, latest)?;
            match missing_from {
                Some(v) if v > start => {
                    for d in start..v {
                        dropped.push(DroppedCommit {
                            source_id: d.to_string(),
                            reason: "data or DV files already removed (vacuum)".into(),
                        });
                    }
                    start = v;
                }
                _ => break,
            }
        }

        // Base state at `start`.
        let base = self.snapshot(engine.as_ref(), url, Some(start))?;
        let base_meta = MetaInfo::from_kernel(base.table_configuration().metadata());
        let mut ctx = model.ctx(&base_meta, SchemaId(start as i64))?;
        let (base_ts, base_src) = match base.reader().get_timestamp(engine.as_ref()) {
            Ok(ms) => (
                TimestampMicros::from_millis(ms),
                if base_meta.ict_enabled() {
                    TsSource::InCommit
                } else {
                    TsSource::Metadata
                },
            ),
            Err(_) => (
                listing.checkpoints.get(&start).copied().unwrap_or_default(),
                TsSource::ObjectLastModified,
            ),
        };
        let files = self.scan_files(engine.as_ref(), &base)?;
        let mut out = vec![self.state_commit(model, &ctx, start, base_ts, base_src, &files)?];
        let mut meta = base_meta;
        let root = self.root();
        let mut parent = start;
        for rc in read.iter().filter(|rc| rc.version > start) {
            let mut schema_changed = false;
            if let Some(m) = &rc.metadata {
                meta = m.clone();
                ctx = model.ctx(&meta, SchemaId(rc.version as i64))?;
                schema_changed = true;
            }
            let (committed_at, ts_source) = match rc.actions.in_commit_timestamp {
                Some(ict) if meta.ict_enabled() => (TimestampMicros::from_millis(ict), TsSource::InCommit),
                _ => (TimestampMicros::from_millis(rc.file_timestamp), TsSource::Metadata),
            };
            out.push(self.replay_commit(model, &ctx, &root, rc, parent, committed_at, ts_source, schema_changed)?);
            parent = rc.version;
        }
        Ok(out)
    }

    /// Convert one commit's actions. A remove+add of the same path is the same
    /// physical file: its DV changed (DELETE/UPDATE/MERGE with DVs) or only
    /// metadata changed. The file row stays and the DV change becomes
    /// `Clear` + `Positions` (design "Delete handling"); XTable's
    /// DeltaConversionSource.getTableChangeForCommit instead drops both
    /// actions and loses the delete.
    #[allow(clippy::too_many_arguments)]
    fn replay_commit(
        &self,
        model: &mut Model,
        ctx: &TableCtx,
        root: &ObjectUrl,
        rc: &ReadCommit,
        parent: u64,
        committed_at: TimestampMicros,
        ts_source: TsSource,
        schema_changed: bool,
    ) -> Result<Commit> {
        let before = model.missing_num_records;
        // Last action per path wins within a commit.
        let mut adds: BTreeMap<ObjectUrl, &kernel::RawAdd> = BTreeMap::new();
        for a in &rc.actions.adds {
            adds.insert(root.join_uri_encoded(&a.file.path)?, a);
        }
        let mut removes: BTreeMap<ObjectUrl, &kernel::RawRemove> = BTreeMap::new();
        for r in &rc.actions.removes {
            removes.insert(root.join_uri_encoded(&r.path)?, r);
        }
        let mut files_added = vec![];
        let mut files_removed = vec![];
        let mut deletes = vec![];
        let mut dv_changes = 0usize;
        for (key, add) in &adds {
            if let Some(rem) = removes.get(key) {
                if rem.dv != add.file.dv {
                    if rem.dv.is_some() {
                        deletes.push(DeleteChange::Clear { target: key.clone() });
                    }
                    if let Some(dv) = &add.file.dv {
                        deletes.push(dv_delete(key, dv, root));
                    }
                    dv_changes += 1;
                }
                continue;
            }
            let (df, del) = model.data_file(ctx, root, &add.file)?;
            files_added.push(df);
            deletes.extend(del);
        }
        for key in removes.keys() {
            if !adds.contains_key(key) {
                files_removed.push(key.clone());
            }
        }
        let any_data_change =
            rc.actions.adds.iter().any(|a| a.data_change) || rc.actions.removes.iter().any(|r| r.data_change);
        let has_files = !rc.actions.adds.is_empty() || !rc.actions.removes.is_empty();
        let operation = if has_files && !any_data_change {
            OpKind::Compaction
        } else if !has_files {
            if schema_changed {
                OpKind::SchemaOnly
            } else {
                OpKind::Other
            }
        } else if files_added.is_empty() && files_removed.is_empty() && dv_changes > 0 {
            OpKind::Delete
        } else if files_removed.is_empty() && dv_changes == 0 {
            OpKind::Append
        } else if files_added.is_empty() && dv_changes == 0 {
            OpKind::Delete
        } else {
            OpKind::Overwrite
        };
        let mut summary = BTreeMap::new();
        summary.insert("delta.version".into(), rc.version.to_string());
        if let Some(op) = &rc.actions.operation {
            summary.insert("delta.operation".into(), op.clone());
        }
        let missing = model.missing_num_records - before;
        if missing > 0 {
            summary.insert("dlm.files_missing_num_records".into(), missing.to_string());
        }
        Ok(Commit {
            source_id: rc.version.to_string(),
            parent: Some(parent.to_string()),
            sequence_number: rc.version as i64,
            committed_at,
            timestamp_source: ts_source,
            schema: ctx.schema_id,
            operation,
            files_added,
            files_removed,
            deletes,
            summary,
        })
    }

    /// HEAD-check every data/DV file that is live at some version in
    /// `[start, end]` but not at `end`; return the smallest version from
    /// which no missing file is needed (the version that removed the last
    /// missing file), or `None` if nothing is missing.
    fn missing_file_floor(
        &self,
        engine: &Arc<dyn Engine>,
        url: &Url,
        start: u64,
        read: &[ReadCommit],
        latest: &SnapshotRef,
    ) -> Result<Option<u64>> {
        let root = self.root();
        let end = latest.version();
        if start >= end {
            return Ok(None);
        }
        let live_at_end: BTreeSet<ObjectUrl> = self
            .scan_files(engine.as_ref(), latest)?
            .iter()
            .flat_map(|f| {
                let mut v = vec![root.join_uri_encoded(&f.path).ok()];
                v.extend(f.dv.as_ref().and_then(dv_file).map(|p| root.join_uri_encoded(&p).ok()));
                v
            })
            .flatten()
            .collect();
        // object -> version that removed it (None = still live at end)
        let mut removed_at: HashMap<ObjectUrl, Option<u64>> = HashMap::new();
        let base = self.snapshot(engine.as_ref(), url, Some(start))?;
        let mark = |obj: ObjectUrl, map: &mut HashMap<ObjectUrl, Option<u64>>| {
            map.entry(obj).or_insert(None);
        };
        for f in self.scan_files(engine.as_ref(), &base)? {
            mark(root.join_uri_encoded(&f.path)?, &mut removed_at);
            if let Some(p) = f.dv.as_ref().and_then(dv_file) {
                mark(root.join_uri_encoded(&p)?, &mut removed_at);
            }
        }
        for rc in read.iter().filter(|rc| rc.version > start) {
            for a in &rc.actions.adds {
                mark(root.join_uri_encoded(&a.file.path)?, &mut removed_at);
                if let Some(p) = a.file.dv.as_ref().and_then(dv_file) {
                    mark(root.join_uri_encoded(&p)?, &mut removed_at);
                }
            }
            for r in &rc.actions.removes {
                let key = root.join_uri_encoded(&r.path)?;
                if !live_at_end.contains(&key) {
                    removed_at.insert(key, Some(rc.version));
                }
                if let Some(p) = r.dv.as_ref().and_then(dv_file) {
                    let k = root.join_uri_encoded(&p)?;
                    if !live_at_end.contains(&k) {
                        removed_at.insert(k, Some(rc.version));
                    }
                }
            }
        }
        let to_check: Vec<(ObjectUrl, u64)> = removed_at
            .into_iter()
            .filter(|(k, _)| !live_at_end.contains(k))
            .map(|(k, r)| (k, r.unwrap_or(end)))
            .collect();
        let storage = self.storage.clone();
        let results = self.handle.block_on(async move {
            let mut out = vec![];
            for chunk in to_check.chunks(64) {
                let futs = chunk.iter().map(|(k, _)| storage.exists(k));
                let res = futures_util::future::join_all(futs).await;
                out.extend(chunk.iter().cloned().zip(res));
            }
            out
        });
        let mut floor = None;
        for ((_, removed), exists) in results {
            if !exists? {
                floor = Some(floor.map_or(removed, |f: u64| f.max(removed)));
            }
        }
        Ok(floor)
    }

    /// HEAD every data file in the plan and fill `etag`; existence-check DV
    /// files. Missing files become `MissingFiles` blockers.
    fn check_files(&self, table: &mut SourceTable, blockers: &mut Vec<Blocker>) -> Result<()> {
        let root = self.root();
        let storage = self.storage.clone();
        let mut keys: Vec<ObjectUrl> = vec![];
        let mut dvs: BTreeSet<ObjectUrl> = BTreeSet::new();
        for c in &table.commits {
            keys.extend(c.files_added.iter().map(|f| f.key.clone()));
            for d in &c.deletes {
                if let DeleteChange::Positions {
                    source: PositionSource::DeltaDv(desc),
                    ..
                } = d
                {
                    let raw = RawDv {
                        storage_type: desc.storage_type.clone(),
                        path_or_inline_dv: desc.path_or_inline_dv.clone(),
                        offset: desc.offset,
                        size_in_bytes: desc.size_in_bytes,
                        cardinality: desc.cardinality,
                    };
                    if let Some(p) = dv_file(&raw) {
                        dvs.insert(root.join_uri_encoded(&p)?);
                    }
                }
            }
        }
        let dv_list: Vec<ObjectUrl> = dvs.into_iter().collect();
        let (heads, dv_exists) = self.handle.block_on(async move {
            let mut heads = vec![];
            for chunk in keys.chunks(64) {
                heads.extend(
                    chunk
                        .iter()
                        .cloned()
                        .zip(futures_util::future::join_all(chunk.iter().map(|k| storage.head(k))).await),
                );
            }
            let mut ex = vec![];
            for chunk in dv_list.chunks(64) {
                ex.extend(
                    chunk
                        .iter()
                        .cloned()
                        .zip(futures_util::future::join_all(chunk.iter().map(|k| storage.exists(k))).await),
                );
            }
            (heads, ex)
        });
        let mut etags: HashMap<ObjectUrl, Option<String>> = HashMap::new();
        for (k, h) in heads {
            match h {
                Ok(m) => {
                    etags.insert(k, m.etag);
                }
                Err(e) => blockers.push(Blocker {
                    kind: BlockerKind::MissingFiles,
                    scope: BlockerScope::File(k.clone()),
                    detail: format!("data file not readable: {e}"),
                }),
            }
        }
        for (k, e) in dv_exists {
            if !e? {
                blockers.push(Blocker {
                    kind: BlockerKind::MissingFiles,
                    scope: BlockerScope::File(k),
                    detail: "deletion vector file is missing".into(),
                });
            }
        }
        for c in &mut table.commits {
            for f in &mut c.files_added {
                if let Some(e) = etags.get(&f.key) {
                    f.etag = e.clone();
                }
            }
        }
        Ok(())
    }
}
