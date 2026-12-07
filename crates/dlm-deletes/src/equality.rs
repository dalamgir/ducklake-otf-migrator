//! Iceberg equality deletes (milestone 4): resolve every
//! `DeleteChange::Equality` into per-data-file position sets by scanning only
//! the key columns of the data files it applies to (design doc, "Delete
//! handling", and Answer 6: positions from key scans with spec-exact scoping).
//!
//! Scoping follows iceberg-rust `crates/iceberg/src/delete_file_index.rs`
//! (`get_deletes_for_data_file`) and the spec's "Scan Planning":
//!
//! * an equality delete applies to data files whose data sequence number is
//!   strictly lower than the delete's (`delete seq > data seq`), so rows
//!   written after (or with) the delete stay live;
//! * it is global when stored with an unpartitioned spec ("Equality delete
//!   files stored with an unpartitioned spec are applied as global
//!   deletes"); a spec whose fields are all `void` counts as unpartitioned,
//!   as in Java's `PartitionSpec.isUnpartitioned`;
//! * otherwise it applies only to data files of the same spec id and an
//!   equal partition tuple.
//!
//! Matching (details in `equality/scan.rs`): null = null, struct nulls push
//! down to their leaves, values compare by type (integers across int/long
//! promotion, decimals at the table's scale, timestamps in the table's
//! unit, floats like Java's `Double.compareTo`). A data file without the key
//! column reads the field's initial default (or null). A key field dropped
//! from the current schema is found in older schemas: the spec says it must
//! still be applied.
//!
//! Memory: delete keys are hashed per (key columns, scope) group as
//! `key -> newest delete sequence number`, so a row is deleted iff the
//! newest delete holding its key is newer than the row's data file. Data
//! files are streamed with bounded concurrency and only their key column
//! chunks are fetched.
//!
//! # Where the pipeline calls it
//!
//! After [`resolve_position_files`](crate::resolve_position_files) and before
//! planning (`dlm_planner::plan`). When every equality delete resolved, the
//! `EqualityDeletes` blocker is removed and the planner treats the table like
//! any other table with position deletes. Run tier-3 validation's
//! "single-reader verified" check on the report ([`EqualityReport::had_equality_deletes`]),
//! since the resolved table no longer carries `Equality` changes.
//!
//! # History
//!
//! [`resolve_equality_deletes`] replays `table.commits` along parent links,
//! so it handles a latest-state commit and a full lineage alike: at each
//! commit, the data files touched by a new equality delete, and new data
//! files that older live deletes still apply to (e.g. a compaction that kept
//! an old data sequence number), are rescanned and get their full
//! cumulative equality set as a `Positions` change in that commit (the
//! planner unions sets per target). [`EqualityIndex`] and
//! [`EqualityIndex::positions_for`] are the building blocks for callers
//! that drive kept points themselves.

mod scan;

use crate::equality::scan::{KeyField, Naming, scan_bytes, scan_remote};
use dlm_model::ids::ObjectUrl;
use dlm_model::schema::{DataType, Field, FieldId, Schema, SchemaId};
use dlm_model::table::{
    BlockerKind, ColumnBinding, DataFile, DeleteChange, FileFormat, NameMap, PartitionScope, PartitionSpec,
    PositionSet, PositionSource, SourceTable, SpecId,
};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use futures_util::StreamExt;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Options for [`resolve_equality_deletes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EqualityOptions {
    /// Files (delete files, then data files) read concurrently.
    pub concurrency: usize,
}

impl Default for EqualityOptions {
    fn default() -> Self {
        EqualityOptions { concurrency: 8 }
    }
}

/// What [`resolve_equality_deletes`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EqualityReport {
    /// Distinct equality delete files read.
    pub delete_files: u64,
    /// Rows in those files.
    pub delete_rows: u64,
    /// Data-file scans (a file rescanned at several history points counts
    /// each time).
    pub data_files_scanned: u64,
    pub rows_scanned: u64,
    /// Bytes fetched: whole delete files, data-file footers and key column
    /// chunks.
    pub bytes_read: u64,
    /// `Positions` changes emitted.
    pub targets: u64,
    /// Sum of their cardinalities.
    pub positions: u64,
    /// Delete files to which no deleted row was attributed (a row matched by
    /// several deletes counts for the newest one).
    pub no_positions: Vec<ObjectUrl>,
    /// Why some equality deletes couldn't be resolved. When non-empty the
    /// table is left unchanged and keeps its `EqualityDeletes` blocker.
    pub unresolved: Vec<UnresolvedEquality>,
}

impl EqualityReport {
    /// The table had equality deletes (tier 3 then wants a second reader;
    /// design: "A second opinion for equality deletes").
    pub fn had_equality_deletes(&self) -> bool {
        self.delete_files > 0 || !self.unresolved.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedEquality {
    /// The delete or data file that couldn't be handled.
    pub file: ObjectUrl,
    pub reason: String,
}

/// The parts of a table that equality matching needs.
#[derive(Debug, Clone)]
pub struct EqualityContext {
    schemas: BTreeMap<SchemaId, Schema>,
    current_schema: SchemaId,
    specs: BTreeMap<SpecId, PartitionSpec>,
    fallback_name_map: Option<NameMap>,
}

impl EqualityContext {
    pub fn new(table: &SourceTable) -> Self {
        EqualityContext {
            schemas: table.schemas.clone(),
            current_schema: table.current_schema,
            specs: table.specs.clone(),
            fallback_name_map: table.fallback_name_map.clone(),
        }
    }

    /// The field with `id` and its ancestors, from the current schema, else
    /// the newest schema that has it (dropped key columns still apply).
    fn key_field(&self, id: FieldId) -> Result<KeyField> {
        fn find(fields: &[Field], id: FieldId, path: &mut Vec<Field>) -> bool {
            for f in fields {
                path.push(f.clone());
                if f.id == id {
                    return true;
                }
                if let DataType::Struct { fields } = &f.ty
                    && find(fields, id, path)
                {
                    return true;
                }
                path.pop();
            }
            false
        }
        let order = std::iter::once(self.current_schema).chain(self.schemas.keys().rev().copied());
        for sid in order {
            let Some(s) = self.schemas.get(&sid) else { continue };
            let mut path = vec![];
            if find(&s.fields, id, &mut path) {
                let leaf = path.last().expect("found");
                if leaf.ty.is_nested() {
                    return Err(DlmError::InvalidSource(format!(
                        "equality field id {} ({}) is not a primitive field",
                        id.0, leaf.name
                    )));
                }
                return Ok(KeyField { path });
            }
        }
        Err(DlmError::InvalidSource(format!(
            "equality field id {} is in no schema of the table (or is inside a list or map)",
            id.0
        )))
    }

    /// `None` = global.
    fn scope_key(&self, scope: &PartitionScope) -> Option<(SpecId, Vec<Value>)> {
        match scope {
            PartitionScope::Global => None,
            PartitionScope::Partition { spec, values } => {
                if values.is_empty() || self.specs.get(spec).is_some_and(|s| s.is_unpartitioned()) {
                    None
                } else {
                    Some((*spec, values.clone()))
                }
            }
        }
    }
}

/// An equality delete file with its keys read.
#[derive(Debug, Clone)]
pub struct LoadedEqualityDelete {
    pub file: ObjectUrl,
    pub sequence_number: i64,
    /// Sorted, deduplicated.
    pub equality_ids: Vec<FieldId>,
    /// `None` = global.
    pub scope: Option<(SpecId, Vec<Value>)>,
    /// Distinct keys in `equality_ids` order.
    pub keys: HashSet<Vec<Value>>,
    pub rows: u64,
    pub bytes_read: u64,
}

/// Read the key rows of one `DeleteChange::Equality`. Errors for anything
/// else.
pub async fn load_equality_delete(
    storage: &Storage,
    ctx: &EqualityContext,
    change: &DeleteChange,
) -> Result<LoadedEqualityDelete> {
    let DeleteChange::Equality {
        file,
        record_count,
        equality_ids,
        sequence_number,
        scope,
        ..
    } = change
    else {
        return Err(DlmError::Invariant(
            "load_equality_delete needs an Equality change".into(),
        ));
    };
    let mut ids = equality_ids.clone();
    ids.sort_unstable();
    ids.dedup();
    if ids.is_empty() {
        return Err(DlmError::InvalidSource(format!(
            "equality delete file {file} has no equality_ids"
        )));
    }
    let keys_fields = ids.iter().map(|id| ctx.key_field(*id)).collect::<Result<Vec<_>>>()?;
    let bytes = storage.get(file).await?;
    let bytes_read = bytes.len() as u64;
    let mut keys = HashSet::new();
    let rows = scan_bytes(
        bytes,
        file,
        &keys_fields,
        Naming::Lenient(ctx.fallback_name_map.as_ref()),
        |b| {
            for r in 0..b.rows {
                keys.insert(b.columns.iter().map(|c| c[r].clone()).collect::<Vec<_>>());
            }
            Ok(())
        },
    )?;
    if rows != *record_count {
        return Err(DlmError::Invariant(format!(
            "equality delete file {file}: manifest record_count {record_count} but the file holds {rows} rows"
        )));
    }
    Ok(LoadedEqualityDelete {
        file: file.clone(),
        sequence_number: *sequence_number,
        equality_ids: ids,
        scope: ctx.scope_key(scope),
        keys,
        rows,
        bytes_read,
    })
}

/// Keys of every delete with the same key columns and scope:
/// key -> (newest delete seq holding it, that delete's index).
#[derive(Debug, Clone, Default)]
struct Group {
    ids: Vec<FieldId>,
    keys: HashMap<Vec<Value>, (i64, u32)>,
    max_seq: i64,
}

/// The equality deletes live at one point of a table's history, indexed for
/// matching. Deletes only accumulate: Iceberg drops an equality delete file
/// only when it no longer applies to any live row.
#[derive(Debug, Clone, Default)]
pub struct EqualityIndex {
    /// Scope (`None` = global) -> groups by key columns.
    groups: HashMap<Option<(SpecId, Vec<Value>)>, Vec<Group>>,
    files: Vec<ObjectUrl>,
}

/// Positions an equality scan found in one data file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScanResult {
    pub positions: PositionSet,
    pub rows_scanned: u64,
    pub bytes_read: u64,
    /// Delete files (as in [`EqualityIndex::files`]) rows were attributed to.
    pub attributed: Vec<ObjectUrl>,
}

impl EqualityIndex {
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Delete files added, in order.
    pub fn files(&self) -> &[ObjectUrl] {
        &self.files
    }

    pub fn add(&mut self, d: &LoadedEqualityDelete) {
        let idx = self.files.len() as u32;
        self.files.push(d.file.clone());
        let groups = self.groups.entry(d.scope.clone()).or_default();
        let g = match groups.iter_mut().position(|g| g.ids == d.equality_ids) {
            Some(i) => &mut groups[i],
            None => {
                groups.push(Group {
                    ids: d.equality_ids.clone(),
                    keys: HashMap::new(),
                    max_seq: i64::MIN,
                });
                groups.last_mut().expect("pushed")
            }
        };
        g.max_seq = g.max_seq.max(d.sequence_number);
        for k in &d.keys {
            let e = g.keys.entry(k.clone()).or_insert((d.sequence_number, idx));
            if d.sequence_number > e.0 {
                *e = (d.sequence_number, idx);
            }
        }
    }

    fn applicable(&self, f: &DataFile) -> Vec<&Group> {
        let seq = data_seq(f);
        let part = Some((f.spec, f.partition.clone()));
        [None, part]
            .iter()
            .filter_map(|s| self.groups.get(s))
            .flatten()
            .filter(|g| g.max_seq > seq)
            .collect()
    }

    /// Whether any delete in the index applies to `f` (scope and sequence
    /// number; keys not checked).
    pub fn applies_to(&self, f: &DataFile) -> bool {
        !self.applicable(f).is_empty()
    }

    /// Every position of `f` that a delete in the index removes.
    pub async fn positions_for(&self, storage: &Storage, ctx: &EqualityContext, f: &DataFile) -> Result<ScanResult> {
        let groups = self.applicable(f);
        let mut out = ScanResult::default();
        if groups.is_empty() {
            return Ok(out);
        }
        if f.format != FileFormat::Parquet {
            return Err(DlmError::Unsupported(format!(
                "data file {} is {:?}; only Parquet can be scanned for equality deletes",
                f.key, f.format
            )));
        }
        let naming = match &f.binding {
            ColumnBinding::FieldIds => Naming::FieldIds(ctx.fallback_name_map.as_ref()),
            ColumnBinding::ByName(m) => Naming::Map(m),
            ColumnBinding::NeedsRewrite(r) => {
                return Err(DlmError::Unsupported(format!(
                    "data file {} needs a rewrite: {r}",
                    f.key
                )));
            }
        };
        let mut ids: Vec<FieldId> = groups.iter().flat_map(|g| g.ids.iter().copied()).collect();
        ids.sort_unstable();
        ids.dedup();
        let keys = ids.iter().map(|id| ctx.key_field(*id)).collect::<Result<Vec<_>>>()?;
        // Per group: indexes of its columns among `ids`.
        let cols: Vec<Vec<usize>> = groups
            .iter()
            .map(|g| {
                g.ids
                    .iter()
                    .map(|id| ids.binary_search(id).expect("in union"))
                    .collect()
            })
            .collect();
        let seq = data_seq(f);
        let mut attributed: HashSet<u32> = HashSet::new();
        let mut set = roaring::RoaringTreemap::new();
        let mut key = Vec::new();
        let rows = scan_remote(storage, &f.key, Some(f.size), &keys, naming, &mut out.bytes_read, |b| {
            for r in 0..b.rows {
                for (g, c) in groups.iter().zip(&cols) {
                    key.clear();
                    key.extend(c.iter().map(|i| b.columns[*i][r].clone()));
                    if let Some((s, idx)) = g.keys.get(&key)
                        && *s > seq
                    {
                        set.insert(b.first_row + r as u64);
                        attributed.insert(*idx);
                        break;
                    }
                }
            }
            Ok(())
        })
        .await?;
        if rows != f.record_count {
            return Err(DlmError::Invariant(format!(
                "data file {}: manifest record_count {} but the footer says {rows} rows",
                f.key, f.record_count
            )));
        }
        out.rows_scanned = rows;
        out.positions = PositionSet(set);
        let mut a: Vec<u32> = attributed.into_iter().collect();
        a.sort_unstable();
        out.attributed = a.into_iter().map(|i| self.files[i as usize].clone()).collect();
        Ok(out)
    }
}

/// Data sequence number; files without one (v1) have 0 (spec,
/// "Sequence Numbers": v1 data files inherit 0).
fn data_seq(f: &DataFile) -> i64 {
    f.sequence_number.unwrap_or(0)
}

fn in_scope(d: &LoadedEqualityDelete, f: &DataFile) -> bool {
    d.sequence_number > data_seq(f)
        && match &d.scope {
            None => true,
            Some((spec, values)) => f.spec == *spec && f.partition == *values,
        }
}

/// Errors that mean "this table can't be resolved" rather than "the run
/// failed".
fn is_unresolvable(e: &DlmError) -> bool {
    matches!(e, DlmError::InvalidSource(_) | DlmError::Unsupported(_))
}

#[derive(Clone, Default)]
struct State {
    live: HashMap<ObjectUrl, DataFile>,
    index: EqualityIndex,
}

/// Rewrite every `Equality` change of `table` into `Positions { target,
/// source: Materialized(set), cardinality }` per affected data file, and
/// remove the `EqualityDeletes` blocker. See the module docs for scoping,
/// matching and history.
///
/// All or nothing: if any equality delete can't be resolved (a key in a
/// list, a non-Parquet data file in scope, an id-less file without a name
/// mapping, ...), `table` is left unchanged and the reasons are in
/// [`EqualityReport::unresolved`]. Storage errors and invariant violations
/// (record counts) are returned as errors.
pub async fn resolve_equality_deletes(
    storage: &Storage,
    table: &mut SourceTable,
    opts: &EqualityOptions,
) -> Result<EqualityReport> {
    let mut report = EqualityReport::default();
    let ctx = EqualityContext::new(table);
    let concurrency = opts.concurrency.max(1);

    // 1. Read every equality delete file once.
    let mut changes: Vec<&DeleteChange> = vec![];
    let mut seen = HashSet::new();
    for c in &table.commits {
        for d in &c.deletes {
            if let DeleteChange::Equality { file, .. } = d
                && seen.insert(file.clone())
            {
                changes.push(d);
            }
        }
    }
    if changes.is_empty() {
        drop_blocker(table);
        return Ok(report);
    }
    let loaded: Vec<(ObjectUrl, Result<LoadedEqualityDelete>)> = futures_util::stream::iter(changes)
        .map(|d| {
            let ctx = &ctx;
            async move {
                let DeleteChange::Equality { file, .. } = d else {
                    unreachable!()
                };
                (file.clone(), load_equality_delete(storage, ctx, d).await)
            }
        })
        .buffer_unordered(concurrency)
        .collect()
        .await;
    let mut deletes: HashMap<ObjectUrl, Arc<LoadedEqualityDelete>> = HashMap::new();
    for (file, r) in loaded {
        match r {
            Ok(d) => {
                report.delete_files += 1;
                report.delete_rows += d.rows;
                report.bytes_read += d.bytes_read;
                deletes.insert(file, Arc::new(d));
            }
            Err(e) if is_unresolvable(&e) => report.unresolved.push(UnresolvedEquality {
                file,
                reason: e.to_string(),
            }),
            Err(e) => return Err(e),
        }
    }
    if !report.unresolved.is_empty() {
        return Ok(report);
    }

    // 2. Replay the lineage; collect the Positions each commit gets.
    let index_of: HashMap<&str, usize> = table
        .commits
        .iter()
        .enumerate()
        .map(|(i, c)| (c.source_id.as_str(), i))
        .collect();
    let mut children: HashMap<&str, usize> = HashMap::new();
    for c in &table.commits {
        if let Some(p) = c.parent.as_deref()
            && index_of.contains_key(p)
        {
            *children.entry(p).or_default() += 1;
        }
    }
    let mut states: HashMap<&str, State> = HashMap::new();
    let mut emitted: Vec<Vec<DeleteChange>> = vec![vec![]; table.commits.len()];
    let mut attributed: HashSet<ObjectUrl> = HashSet::new();
    for (ci, commit) in table.commits.iter().enumerate() {
        let mut st = match commit.parent.as_deref().filter(|p| index_of.contains_key(p)) {
            Some(p) => {
                let left = children.get_mut(p).expect("counted above");
                *left -= 1;
                let s = if *left == 0 {
                    states.remove(p)
                } else {
                    states.get(p).cloned()
                };
                s.ok_or_else(|| {
                    DlmError::InvalidSource(format!(
                        "commit {} comes before its parent {p}; commits must be topologically ordered",
                        commit.source_id
                    ))
                })?
            }
            None => State::default(),
        };
        for f in &commit.files_added {
            st.live.insert(f.key.clone(), f.clone());
        }
        for f in &commit.files_removed {
            st.live.remove(f);
        }
        let new: Vec<Arc<LoadedEqualityDelete>> = commit
            .deletes
            .iter()
            .filter_map(|d| match d {
                DeleteChange::Equality { file, .. } => Some(deletes[file].clone()),
                _ => None,
            })
            .collect();
        for d in &new {
            st.index.add(d);
        }
        if !st.index.is_empty() {
            let added: HashSet<&ObjectUrl> = commit.files_added.iter().map(|f| &f.key).collect();
            let mut touched: Vec<&DataFile> = st
                .live
                .values()
                .filter(|f| new.iter().any(|d| in_scope(d, f)) || (added.contains(&f.key) && st.index.applies_to(f)))
                .collect();
            touched.sort_by(|a, b| a.key.cmp(&b.key));
            let index = &st.index;
            let ctx = &ctx;
            let results: Vec<(ObjectUrl, Result<ScanResult>)> = futures_util::stream::iter(touched)
                .map(|f| async move { (f.key.clone(), index.positions_for(storage, ctx, f).await) })
                .buffered(concurrency)
                .collect()
                .await;
            for (key, r) in results {
                match r {
                    Ok(s) => {
                        report.data_files_scanned += 1;
                        report.rows_scanned += s.rows_scanned;
                        report.bytes_read += s.bytes_read;
                        attributed.extend(s.attributed);
                        let n = s.positions.0.len();
                        if n > 0 {
                            report.targets += 1;
                            report.positions += n;
                            emitted[ci].push(DeleteChange::Positions {
                                target: key,
                                source: PositionSource::Materialized(s.positions),
                                cardinality: n,
                            });
                        }
                    }
                    Err(e) if is_unresolvable(&e) => report.unresolved.push(UnresolvedEquality {
                        file: key,
                        reason: e.to_string(),
                    }),
                    Err(e) => return Err(e),
                }
            }
        }
        if children.get(commit.source_id.as_str()).is_some_and(|n| *n > 0) {
            states.insert(commit.source_id.as_str(), st);
        }
    }
    if !report.unresolved.is_empty() {
        return Ok(report);
    }
    let mut no_pos: Vec<ObjectUrl> = deletes.into_keys().filter(|f| !attributed.contains(f)).collect();
    no_pos.sort();
    report.no_positions = no_pos;

    // 3. Swap Equality changes for the computed Positions.
    for (commit, out) in table.commits.iter_mut().zip(emitted) {
        commit.deletes.retain(|d| !matches!(d, DeleteChange::Equality { .. }));
        commit.deletes.extend(out);
    }
    drop_blocker(table);
    tracing::info!(
        delete_files = report.delete_files,
        data_files_scanned = report.data_files_scanned,
        positions = report.positions,
        bytes_read = report.bytes_read,
        "equality deletes resolved to positions"
    );
    Ok(report)
}

/// Remove the `EqualityDeletes` blocker once no `Equality` change is left.
fn drop_blocker(table: &mut SourceTable) {
    let left = table
        .commits
        .iter()
        .any(|c| c.deletes.iter().any(|d| matches!(d, DeleteChange::Equality { .. })));
    if !left {
        table.blockers.retain(|b| b.kind != BlockerKind::EqualityDeletes);
    }
}
