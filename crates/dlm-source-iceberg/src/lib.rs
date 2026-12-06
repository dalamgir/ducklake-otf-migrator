//! Iceberg reader: snapshot lineage, manifests, schemas, name mapping,
//! delete files and deletion vectors.
//!
//! iceberg-rust's spec types parse metadata.json, manifest lists and
//! manifests; every byte is fetched through [`dlm_storage::Storage`] (no
//! iceberg FileIO or catalog). Data file contents are never read.
//!
//! * `latest` (default): one synthetic [`OpKind::LatestState`] commit holding
//!   every live data file of the current snapshot plus the delete files that
//!   apply to them ([`deletes::live_state`]).
//! * `full` / `last:n` / `since:t` / `squash`: the main lineage, walked by
//!   parent-snapshot-id back from `refs.main` (not the snapshot-log, not all
//!   snapshots sorted by time). The first kept snapshot carries its whole live
//!   state (`summary["dlm.base_state"] = "true"`, no parent); each later one
//!   carries what its own manifests (`added_snapshot_id == snapshot`) added
//!   and deleted, as iceberg_to_ducklake.cpp `AddTable` does. Snapshots no ref
//!   reaches, and those only on side branches/tags, go to `dropped_history`.

pub mod convert;
pub mod deletes;
pub mod entry;
pub mod locate;

use async_trait::async_trait;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::schema::SchemaId;
use dlm_model::table::{
    Blocker, BlockerKind, Commit, DeleteChange, DroppedCommit, OpKind, PositionSource, RefKind, SourceFormat,
    SourceRef, SourceTable, SpecId, TableLocator, Transform, TsSource,
};
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use entry::{Content, Entry, Status};
use futures_util::{StreamExt, TryStreamExt};
use iceberg::spec::{FormatVersion, Operation, Snapshot, SnapshotReference, SnapshotRetention, TableMetadata};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Table property holding the default name mapping (spec "Column Projection").
pub const NAME_MAPPING_PROPERTY: &str = "schema.name-mapping.default";

pub struct IcebergReader {
    storage: Arc<Storage>,
    manifest_concurrency: usize,
    head_concurrency: usize,
}

impl IcebergReader {
    pub fn new(storage: Arc<Storage>) -> Self {
        IcebergReader {
            storage,
            manifest_concurrency: 16,
            head_concurrency: 64,
        }
    }

    /// Manifests fetched in parallel per snapshot (default 16).
    pub fn with_manifest_concurrency(mut self, n: usize) -> Self {
        self.manifest_concurrency = n.max(1);
        self
    }

    /// HEAD requests in flight for `check_files` (default 64).
    pub fn with_head_concurrency(mut self, n: usize) -> Self {
        self.head_concurrency = n.max(1);
        self
    }
}

/// What load() learned from metadata.json before reading any manifest.
struct Loaded {
    meta: TableMetadata,
    location: ObjectUrl,
    refs: Vec<(String, SnapshotReference)>,
    main: Option<i64>,
}

/// Parse metadata.json, refusing what we can't migrate.
fn parse_metadata(bytes: &[u8], locator: &TableLocator, url: &ObjectUrl) -> Result<Loaded> {
    let json: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| DlmError::InvalidSource(format!("{url}: {e}")))?;
    match json.get("format-version").and_then(|v| v.as_i64()) {
        Some(1..=3) => {}
        Some(v) => {
            return Err(DlmError::Unsupported(format!(
                "Iceberg format-version {v} at {url} (only 1, 2 and 3 are supported)"
            )));
        }
        None => return Err(DlmError::InvalidSource(format!("{url}: missing format-version"))),
    }
    if json
        .get("encryption-keys")
        .and_then(|k| k.as_array())
        .is_some_and(|a| !a.is_empty())
    {
        return Err(DlmError::Unsupported(format!(
            "encrypted Iceberg table at {url} (encryption-keys present)"
        )));
    }
    let meta: TableMetadata =
        serde_json::from_value(json.clone()).map_err(|e| DlmError::InvalidSource(format!("{url}: {e}")))?;
    if let Some(k) = meta.properties().get("encryption.key-id") {
        return Err(DlmError::Unsupported(format!(
            "encrypted Iceberg table at {url} (encryption.key-id = {k})"
        )));
    }
    if let Some(s) = meta.snapshots().find(|s| s.encryption_key_id().is_some()) {
        return Err(DlmError::Unsupported(format!(
            "encrypted Iceberg snapshot {} at {url} (key-id set)",
            s.snapshot_id()
        )));
    }
    let location = ObjectUrl::parse(meta.location()).unwrap_or_else(|_| locator.location.clone());

    // TableMetadata keeps refs private; read them from the JSON with the
    // spec type. v1 metadata (and v2 without refs) implies main = current.
    let mut refs: Vec<(String, SnapshotReference)> = match json.get("refs") {
        Some(r) if !r.is_null() => {
            let m: HashMap<String, SnapshotReference> =
                serde_json::from_value(r.clone()).map_err(|e| DlmError::InvalidSource(format!("{url}: refs: {e}")))?;
            m.into_iter().collect()
        }
        _ => vec![],
    };
    let main = match refs.iter().find(|(n, _)| n == "main") {
        Some((_, r)) => Some(r.snapshot_id),
        None => {
            let cur = meta.current_snapshot_id();
            if let Some(id) = cur {
                refs.push((
                    "main".into(),
                    SnapshotReference::new(id, SnapshotRetention::branch(None, None, None)),
                ));
            }
            cur
        }
    };
    refs.sort_by(|a, b| (a.0 != "main", &a.0).cmp(&(b.0 != "main", &b.0)));
    Ok(Loaded {
        meta,
        location,
        refs,
        main,
    })
}

fn source_refs(refs: &[(String, SnapshotReference)]) -> Vec<SourceRef> {
    refs.iter()
        .map(|(name, r)| {
            let (kind, max_ref_age_ms) = match &r.retention {
                SnapshotRetention::Branch { max_ref_age_ms, .. } => (
                    if name == "main" { RefKind::Main } else { RefKind::Branch },
                    *max_ref_age_ms,
                ),
                SnapshotRetention::Tag { max_ref_age_ms } => (RefKind::Tag, *max_ref_age_ms),
            };
            SourceRef {
                name: name.clone(),
                kind,
                source_id: r.snapshot_id.to_string(),
                max_ref_age_ms,
            }
        })
        .collect()
}

fn op_kind(op: &Operation) -> OpKind {
    match op {
        Operation::Append => OpKind::Append,
        Operation::Overwrite => OpKind::Overwrite,
        Operation::Delete => OpKind::Delete,
        Operation::Replace => OpKind::Compaction,
    }
}

/// Snapshot ids from `start` back along parent-snapshot-id, oldest first.
/// Stops at the first parent no longer in metadata (expired).
fn ancestry(meta: &TableMetadata, start: i64) -> Vec<i64> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut cur = Some(start);
    while let Some(id) = cur {
        if !seen.insert(id) {
            break; // a cycle would be malformed metadata; stop rather than loop
        }
        let Some(s) = meta.snapshot_by_id(id) else { break };
        out.push(id);
        cur = s.parent_snapshot_id();
    }
    out.reverse();
    out
}

fn commit_shell(meta: &TableMetadata, s: &Snapshot) -> Commit {
    let mut summary: BTreeMap<String, String> = s
        .summary()
        .additional_properties
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    summary.insert("operation".into(), s.summary().operation.as_str().into());
    Commit {
        source_id: s.snapshot_id().to_string(),
        parent: s.parent_snapshot_id().map(|p| p.to_string()),
        sequence_number: s.sequence_number(),
        committed_at: TimestampMicros::from_millis(s.timestamp_ms()),
        timestamp_source: TsSource::Metadata,
        schema: SchemaId(s.schema_id().unwrap_or(meta.current_schema_id()) as i64),
        operation: op_kind(&s.summary().operation),
        files_added: vec![],
        files_removed: vec![],
        deletes: vec![],
        summary,
    }
}

/// Facts gathered while building commits, turned into blockers at the end.
#[derive(Default)]
struct Findings {
    equality_files: usize,
    non_parquet: usize,
    row_lineage_files: usize,
}

impl Findings {
    fn see_data(&mut self, e: &Entry) {
        if e.format != iceberg::spec::DataFileFormat::Parquet {
            self.non_parquet += 1;
        }
        if e.first_row_id.is_some() {
            self.row_lineage_files += 1;
        }
    }
}

impl IcebergReader {
    async fn snapshot_entries(&self, loaded: &Loaded, s: &Snapshot, only_added_by_self: bool) -> Result<Vec<Entry>> {
        let fv = loaded.meta.format_version();
        let mut manifests = entry::read_manifest_list(&self.storage, &loaded.location, s.manifest_list(), fv).await?;
        if only_added_by_self {
            manifests.retain(|m| m.added_snapshot_id == s.snapshot_id());
        }
        let per = entry::read_manifests(&self.storage, &loaded.location, &manifests, self.manifest_concurrency).await?;
        Ok(per.into_iter().flatten().collect())
    }

    /// A commit carrying the whole live state of snapshot `s`.
    async fn state_commit(&self, loaded: &Loaded, s: &Snapshot, findings: &mut Findings) -> Result<Commit> {
        let entries = self.snapshot_entries(loaded, s, false).await?;
        let st = deletes::live_state(entries)?;
        let mut c = commit_shell(&loaded.meta, s);
        c.parent = None;
        for d in &st.data {
            findings.see_data(d);
        }
        findings.equality_files += st.equality_files;
        c.files_added = st.data.iter().map(Entry::to_data_file).collect();
        c.deletes = st.deletes;
        c.summary
            .insert("dlm.live_data_files".into(), st.data.len().to_string());
        c.summary
            .insert("dlm.position_delete_files".into(), st.position_files.to_string());
        c.summary
            .insert("dlm.deletion_vectors".into(), st.deletion_vectors.to_string());
        c.summary
            .insert("dlm.equality_delete_files".into(), st.equality_files.to_string());
        if !st.dangling_deletes.is_empty() {
            c.summary.insert(
                "dlm.dangling_delete_files".into(),
                st.dangling_deletes.len().to_string(),
            );
        }
        Ok(c)
    }

    /// A commit carrying what snapshot `s` itself added and removed.
    async fn delta_commit(&self, loaded: &Loaded, s: &Snapshot, findings: &mut Findings) -> Result<Commit> {
        let entries = self.snapshot_entries(loaded, s, true).await?;
        let mut c = commit_shell(&loaded.meta, s);
        let mut removed_deletes = 0usize;
        for e in &entries {
            // Manifests written by this snapshot may carry EXISTING entries
            // (merged manifests); those changed nothing here.
            match (e.content, e.status) {
                (_, Status::Existing) => {}
                (Content::Data, Status::Added) if e.snapshot_id == s.snapshot_id() => {
                    findings.see_data(e);
                    c.files_added.push(e.to_data_file());
                }
                (Content::Data, Status::Deleted) => c.files_removed.push(e.key.clone()),
                (_, Status::Added) if e.snapshot_id == s.snapshot_id() => {
                    if e.content == Content::EqualityDeletes {
                        findings.equality_files += 1;
                    }
                    c.deletes.push(deletes::delete_change(e)?);
                }
                // A removed delete file never un-deletes rows: Iceberg removes
                // one only when its data file goes, or when a replacement (a
                // merged DV, a rewritten position file) carries its positions.
                (_, Status::Deleted) => removed_deletes += 1,
                (_, Status::Added) => {}
            }
        }
        if removed_deletes > 0 {
            c.summary
                .insert("dlm.removed_delete_files".into(), removed_deletes.to_string());
        }
        Ok(c)
    }

    async fn check_files(&self, commits: &mut [Commit]) -> Result<()> {
        // url -> expected size (None when unknown, e.g. a Puffin file)
        let mut want: BTreeMap<ObjectUrl, Option<u64>> = BTreeMap::new();
        for c in commits.iter() {
            for f in &c.files_added {
                want.insert(f.key.clone(), Some(f.size));
            }
            for d in &c.deletes {
                match d {
                    DeleteChange::PositionFile { file, file_size, .. }
                    | DeleteChange::Equality { file, file_size, .. } => {
                        want.insert(file.clone(), Some(*file_size));
                    }
                    DeleteChange::Positions {
                        source: PositionSource::IcebergDv { puffin, .. },
                        ..
                    } => {
                        want.entry(puffin.clone()).or_insert(None);
                    }
                    _ => {}
                }
            }
        }
        let storage = &self.storage;
        let futs: Vec<_> = want
            .into_iter()
            .map(|(url, size)| async move {
                let m = storage.head(&url).await?;
                if let Some(size) = size
                    && m.size != size
                {
                    return Err(DlmError::InvalidSource(format!(
                        "{url}: size {} in storage but {size} in Iceberg metadata",
                        m.size
                    )));
                }
                Ok::<_, DlmError>((url, m.etag))
            })
            .collect();
        let etags: HashMap<ObjectUrl, Option<String>> = futures_util::stream::iter(futs)
            .buffer_unordered(self.head_concurrency)
            .try_collect()
            .await?;
        for c in commits.iter_mut() {
            for f in &mut c.files_added {
                f.etag = etags.get(&f.key).cloned().flatten();
            }
        }
        Ok(())
    }
}

/// Snapshots the main lineage doesn't replay: unreachable from every ref, or
/// only reachable from side branches and tags.
fn dropped_history(
    meta: &TableMetadata,
    refs: &[(String, SnapshotReference)],
    main: &BTreeSet<i64>,
) -> Vec<DroppedCommit> {
    let mut side: BTreeMap<i64, Vec<&str>> = BTreeMap::new();
    for (name, r) in refs {
        if name == "main" {
            continue;
        }
        for id in ancestry(meta, r.snapshot_id) {
            if !main.contains(&id) {
                side.entry(id).or_default().push(name);
            }
        }
    }
    let mut ids: Vec<i64> = meta.snapshots().map(|s| s.snapshot_id()).collect();
    ids.sort_by_key(|id| {
        meta.snapshot_by_id(*id)
            .map(|s| (s.sequence_number(), s.timestamp_ms()))
    });
    ids.into_iter()
        .filter(|id| !main.contains(id))
        .map(|id| DroppedCommit {
            source_id: id.to_string(),
            reason: match side.get(&id) {
                Some(names) => format!("only on side ref(s) {} (not replayed)", names.join(", ")),
                None => "unreachable from any ref (rolled back, staged or orphaned)".into(),
            },
        })
        .collect()
}

#[async_trait]
impl SourceReader for IcebergReader {
    fn format(&self) -> SourceFormat {
        SourceFormat::Iceberg
    }

    async fn load(&self, locator: &TableLocator, opts: &LoadOptions) -> Result<SourceTable> {
        let url = locate::find_metadata(&self.storage, locator).await?;
        let bytes = locate::read_metadata(&self.storage, &url).await?;
        let loaded = parse_metadata(&bytes, locator, &url)?;
        let meta = &loaded.meta;

        let schemas = meta
            .schemas_iter()
            .map(|s| (SchemaId(s.schema_id() as i64), convert::schema(s)))
            .collect();
        let specs: BTreeMap<SpecId, _> = meta
            .partition_specs_iter()
            .map(|s| (SpecId(s.spec_id() as i64), convert::partition_spec(s)))
            .collect();
        let properties: BTreeMap<String, String> =
            meta.properties().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let fallback_name_map = properties
            .get(NAME_MAPPING_PROPERTY)
            .map(|j| convert::name_map(j))
            .transpose()?;

        let mut blockers = Vec::new();
        for spec in specs.values() {
            for f in &spec.fields {
                match &f.transform {
                    Transform::Truncate(w) => blockers.push(Blocker::table(
                        BlockerKind::TruncateTransform,
                        format!("partition spec {} field {} uses truncate[{w}]", spec.id.0, f.name),
                    )),
                    Transform::Unknown(t) => blockers.push(Blocker::table(
                        BlockerKind::UnknownTransform,
                        format!(
                            "partition spec {} field {} uses unknown transform {t}",
                            spec.id.0, f.name
                        ),
                    )),
                    _ => {}
                }
            }
        }

        // Main lineage and the commits the policy keeps.
        let lineage = loaded.main.map(|m| ancestry(meta, m)).unwrap_or_default();
        let main_set: BTreeSet<i64> = lineage.iter().copied().collect();
        let mut findings = Findings::default();
        let mut commits = Vec::new();
        if let Some(&head) = lineage.last() {
            let snap = |id: i64| {
                meta.snapshot_by_id(id)
                    .cloned()
                    .ok_or_else(|| DlmError::InvalidSource(format!("snapshot {id} missing")))
            };
            match &opts.history {
                HistoryPolicy::Latest => {
                    let s = snap(head)?;
                    let mut c = self.state_commit(&loaded, &s, &mut findings).await?;
                    c.operation = OpKind::LatestState;
                    commits.push(c);
                }
                policy => {
                    let kept: Vec<i64> = match policy {
                        HistoryPolicy::Last(n) => {
                            let n = (*n as usize).max(1);
                            lineage[lineage.len().saturating_sub(n)..].to_vec()
                        }
                        HistoryPolicy::Since(t) => {
                            let first = lineage
                                .iter()
                                .position(|id| {
                                    meta.snapshot_by_id(*id)
                                        .is_some_and(|s| TimestampMicros::from_millis(s.timestamp_ms()) >= *t)
                                })
                                .unwrap_or(lineage.len() - 1);
                            lineage[first..].to_vec()
                        }
                        _ => lineage.clone(),
                    };
                    let first = snap(kept[0])?;
                    let mut base = self.state_commit(&loaded, &first, &mut findings).await?;
                    base.summary.insert("dlm.base_state".into(), "true".into());
                    if first.parent_snapshot_id().is_some() {
                        base.summary.insert(
                            "dlm.squashed_history".into(),
                            "earlier snapshots squashed or expired".into(),
                        );
                    }
                    commits.push(base);
                    let rest: Vec<Arc<Snapshot>> = kept[1..].iter().map(|id| snap(*id)).collect::<Result<_>>()?;
                    let loaded = &loaded;
                    let futs: Vec<_> = rest
                        .iter()
                        .map(|s| async move {
                            let mut f = Findings::default();
                            let c = self.delta_commit(loaded, s, &mut f).await?;
                            Ok::<_, DlmError>((c, f))
                        })
                        .collect();
                    let deltas: Vec<(Commit, Findings)> =
                        futures_util::stream::iter(futs).buffered(4).try_collect().await?;
                    for (c, f) in deltas {
                        findings.equality_files += f.equality_files;
                        findings.non_parquet += f.non_parquet;
                        findings.row_lineage_files += f.row_lineage_files;
                        commits.push(c);
                    }
                }
            }
        }

        if findings.equality_files > 0 {
            blockers.push(Blocker::table(
                BlockerKind::EqualityDeletes,
                format!(
                    "{} equality delete file(s) apply; they must be resolved to positions by scanning key columns",
                    findings.equality_files
                ),
            ));
        }
        if findings.non_parquet > 0 {
            blockers.push(Blocker::table(
                BlockerKind::NonParquetFiles,
                format!("{} data file(s) are not Parquet", findings.non_parquet),
            ));
        }
        if meta.format_version() == FormatVersion::V3 && (meta.next_row_id() > 0 || findings.row_lineage_files > 0) {
            blockers.push(Blocker::table(
                BlockerKind::LostFeature,
                format!(
                    "Iceberg v3 row lineage (_row_id, _last_updated_sequence_number; next-row-id {}) is not carried into DuckLake; readers that depend on it lose it",
                    meta.next_row_id()
                ),
            ));
        }

        if opts.check_files {
            self.check_files(&mut commits).await?;
        }

        let mut out_locator = locator.clone();
        out_locator.metadata_location = Some(url);
        Ok(SourceTable {
            locator: out_locator,
            format_version: (meta.format_version() as u8).to_string(),
            source_uuid: Some(meta.uuid().to_string()),
            current_schema: SchemaId(meta.current_schema_id() as i64),
            schemas,
            specs,
            default_spec: SpecId(meta.default_partition_spec_id() as i64),
            commits,
            refs: source_refs(&loaded.refs),
            properties,
            fallback_name_map,
            blockers,
            dropped_history: dropped_history(meta, &loaded.refs, &main_set),
        })
    }
}
