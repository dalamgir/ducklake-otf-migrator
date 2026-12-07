//! History policy, global timeline merge, id allocation, column binding and
//! rewrite routing. Produces a [`MigrationPlan`] and enforces the catalog
//! caps set by milestone 0.
//!
//! * `latest`: one synthetic latest-state commit per table becomes
//!   `ceil(files / import_chunk_files)` DuckLake snapshots at migration time.
//! * `full`, `last:n`, `since:t`, `squash:<interval>` ([`history`]): the
//!   table's kept commits are replayed; the first kept state becomes a base
//!   snapshot (create table, every live file and delete set), each later
//!   commit (or squash window) a snapshot with the files it added and ended,
//!   new cumulative delete sets, cleared ones, and the column tree when the
//!   schema changed ([`TableChange::columns`]). Snapshots keep the source
//!   commit time.
//!
//! Every table's changes are merged into one catalog-wide order by
//! [`timeline::merge_timelines`]. Each snapshot's `extra_info` names the
//! source commit whose state it holds (`source_id`, plus `source_ids` when
//! several were folded), so the source-id map survives without the ledger.
//!
//! Nothing here does I/O: footers are read by the caller (`dlm-parquet`) for
//! every file [`footer_files`] lists, and position-delete files are resolved
//! by `dlm-deletes` before planning.

mod binding;
mod caps;
mod columns;
mod deletes;
mod history;
mod partition;
mod route;
mod stats;
pub mod timeline;

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

use crate::binding::{Effective, NameMaps, effective_binding};
use crate::columns::{FieldIndex, duplicate_field_ids, live_columns, reserved_columns, unsupported_types};
use crate::deletes::{DeleteIssue, DeletePlan, plan_deletes};
use crate::history::{Entry, plan_history};
use crate::partition::{ReducedSpecs, reduce_specs};
use crate::route::{Disposition, classify, rewrite_or_refuse};
use crate::stats::{disagreements, file_stats, stats_policy};
use dlm_model::caps::CatalogCaps;
use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{
    CatalogUsage, MigrationPlan, PlanReport, PlannedColumn, PlannedFile, PlannedSnapshot, Route, TableChange, TableKey,
    TablePlan, TargetFeatures,
};
use dlm_model::reader::HistoryPolicy;
use dlm_model::schema::{FieldIdSource, Schema, SchemaId};
use dlm_model::table::{Commit, DataFile, FileFormat, RefKind, RewriteReason, SourceTable, SpecId};
use dlm_model::{DlmError, Result};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use timeline::{TableTimeline, TimelineEntry, merge_timelines};

pub use timeline::{Merged, chunk_ranges};

/// Namespace for deterministic DuckLake table uuids (uuid v5).
const TABLE_UUID_NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0x3c1e_7a52_9d4b_4f0e_8b61_2f5a_d7c0_e914);

pub const AUTHOR: &str = "ducklake-migrate";

/// One source table to plan, with the footers of every data file it adds
/// ([`footer_files`]): with history that includes files added by later commits.
#[derive(Debug, Clone)]
pub struct PlannerInput {
    pub table: SourceTable,
    pub footers: HashMap<ObjectUrl, FooterInfo>,
    pub target_schema: String,
    pub target_table: String,
}

#[derive(Debug, Clone)]
pub struct PlannerOptions {
    pub caps: CatalogCaps,
    /// DuckLake DATA_PATH.
    pub data_path: ObjectUrl,
    /// Top-level column names whose min/max are not kept (counts still are),
    /// applied to every table that has them.
    pub skip_stats_columns: Option<Vec<String>>,
    /// Plan even if the catalog lacks the milestone 0 indexes.
    pub allow_missing_indexes: bool,
    pub run_id: uuid::Uuid,
    /// How much of each table's history becomes DuckLake snapshots. Must
    /// match the policy the tables were loaded with (a reader may load more
    /// than the policy keeps: the extra prefix is folded into the base).
    pub history: HistoryPolicy,
    /// DuckLake `expire_older_than` (an interval string). Catalog-scoped:
    /// DuckLake refuses it per table (ducklake_util.cpp ValidateConfigOptionScope).
    pub rollback_window: String,
    /// DuckLake table option `auto_compact`.
    pub auto_compact: bool,
    /// DuckLake table option `rewrite_delete_threshold` (0..=1).
    pub rewrite_delete_threshold: f64,
    /// Time used for latest-state snapshots and `created_at`; `None` = now.
    pub migration_time: Option<TimestampMicros>,
    /// Route tables whose only obstacles a rewrite can solve (non-Parquet
    /// files, type drift, non-`k=v` layouts, key-based or equality deletes)
    /// to `Route::Rewrite` instead of refusing them. Rewrite tables get no
    /// planned snapshots: `dlm-rewrite` commits its own, one per batch.
    pub rewrite: bool,
}

impl PlannerOptions {
    /// Defaults from the design ("File ownership and GC safety"):
    /// auto_compact=false, expire_older_than=14 days, rewrite_delete_threshold=1.
    pub fn new(data_path: ObjectUrl, run_id: uuid::Uuid) -> Self {
        PlannerOptions {
            caps: CatalogCaps::default(),
            data_path,
            skip_stats_columns: None,
            allow_missing_indexes: false,
            run_id,
            history: HistoryPolicy::Latest,
            rollback_window: "14 days".into(),
            auto_compact: false,
            rewrite_delete_threshold: 1.0,
            migration_time: None,
            rewrite: false,
        }
    }
}

/// The DuckLake table uuid for a source table: uuid v5 of the source uuid
/// when there is one, else of format + table root, so re-plans are stable.
pub fn table_uuid(table: &SourceTable) -> uuid::Uuid {
    let name = match &table.source_uuid {
        Some(u) => format!("{}:uuid:{}", table.locator.format, u.trim().to_ascii_lowercase()),
        None => format!("{}:location:{}", table.locator.format, table.locator.location.as_dir()),
    };
    uuid::Uuid::new_v5(&TABLE_UUID_NAMESPACE, name.as_bytes())
}

/// Plan the migration of `inputs` into a catalog that can express `features`
/// and currently holds `usage`.
///
/// Tables are keyed in `schema.table` order. Tables that can't be migrated
/// metadata-only in this milestone get `Route::Refuse` with the reasons and
/// no snapshots; they still appear in `tables` and the report. The whole
/// plan fails with `DlmError::CapExceeded` if the catalog would pass a cap.
pub fn plan(
    mut inputs: Vec<PlannerInput>,
    features: &TargetFeatures,
    usage: &CatalogUsage,
    opts: &PlannerOptions,
) -> Result<MigrationPlan> {
    if let HistoryPolicy::Squash(i) = opts.history
        && i <= 0
    {
        return Err(DlmError::Config(format!(
            "squash interval must be positive, got {i} microseconds"
        )));
    }
    if let Some(spec) = usage.spec {
        if spec != features.spec {
            return Err(DlmError::Config(format!(
                "the catalog is at DuckLake spec {spec} but the target features are for {}",
                features.spec
            )));
        }
    }
    if !(0.0..=1.0).contains(&opts.rewrite_delete_threshold) {
        return Err(DlmError::Config(
            "rewrite_delete_threshold must be between 0 and 1".into(),
        ));
    }
    let now = opts.migration_time.unwrap_or_else(TimestampMicros::now);
    let plan_id = uuid::Uuid::new_v5(&opts.run_id, b"dlm-plan");

    inputs.sort_by(|a, b| (&a.target_schema, &a.target_table).cmp(&(&b.target_schema, &b.target_table)));

    let mut report = PlanReport::default();
    let mut tables = Vec::with_capacity(inputs.len());
    let mut timelines = Vec::new();
    let mut taken: HashSet<String> = HashSet::new();
    let existing: HashSet<&str> = usage.existing_tables.iter().map(String::as_str).collect();
    let mut totals = caps::PlanTotals::default();

    for (i, input) in inputs.iter().enumerate() {
        let key = TableKey(i as u32);
        let out = plan_table(key, input, features, &existing, &mut taken, opts, now, &mut report)?;
        if out.plan.route == Route::MetadataOnly {
            let label = format!("{}.{}", input.target_schema, input.target_table);
            totals.live_files_per_table.push((label, out.max_live_files));
            totals.data_files += out.file_count;
            totals.table_column_stats_rows += out.live_leaves;
            timelines.push(TableTimeline {
                table: key,
                entries: out
                    .changes
                    .into_iter()
                    .map(|item| TimelineEntry {
                        committed_at: item.committed_at,
                        item,
                    })
                    .collect(),
            });
        }
        tables.push(out.plan);
    }

    let snapshots: Vec<PlannedSnapshot> = merge_timelines(timelines)
        .into_iter()
        .enumerate()
        .map(|(ordinal, m)| snapshot_for(ordinal as u64, m, &tables, opts, plan_id))
        .collect();
    totals.snapshots = snapshots.len() as u64;
    caps::check_caps(&opts.caps, usage, opts.allow_missing_indexes, &totals)?;

    let mut catalog_options = BTreeMap::new();
    catalog_options.insert("expire_older_than".to_string(), opts.rollback_window.clone());

    Ok(MigrationPlan {
        plan_id,
        created_at: now,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        spec: features.spec,
        caps: opts.caps.clone(),
        data_path: opts.data_path.clone(),
        tables,
        snapshots,
        report,
        catalog_options,
    })
}

/// Every data file whose Parquet footer the planner needs for `table`: the
/// files added by any of its commits (with history, files added by later
/// commits too, not only the live ones). The caller reads these footers
/// (`dlm-parquet`) and passes them in [`PlannerInput::footers`].
pub fn footer_files(table: &SourceTable) -> Vec<ObjectUrl> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for c in &table.commits {
        for f in &c.files_added {
            if seen.insert(&f.key) {
                out.push(f.key.clone());
            }
        }
    }
    out
}

/// The policy as written on the command line (`full`, `last:5`, ...).
pub fn policy_label(p: &HistoryPolicy) -> String {
    match p {
        HistoryPolicy::Latest => "latest".into(),
        HistoryPolicy::Full => "full".into(),
        HistoryPolicy::Last(n) => format!("last:{n}"),
        HistoryPolicy::Since(t) => format!("since:{}", t.0),
        HistoryPolicy::Squash(us) => {
            let (n, u) = [
                (86_400_000_000, "d"),
                (3_600_000_000, "h"),
                (60_000_000, "m"),
                (1_000_000, "s"),
            ]
            .into_iter()
            .find(|(m, _)| us % m == 0)
            .map(|(m, u)| (us / m, u))
            .unwrap_or((*us, "us"));
            format!("squash:{n}{u}")
        }
    }
}

/// One table change on the timeline, with what its snapshot records.
struct ChangeItem {
    change: TableChange,
    committed_at: TimestampMicros,
    chunk: usize,
    chunks: usize,
    /// Source commits this change represents (the last is its state).
    source_ids: Vec<String>,
    source_committed_at: Option<TimestampMicros>,
    base: bool,
    /// Non-main refs pointing at this change's source state.
    refs: Vec<String>,
    /// Only moves the columns to the current schema (no source commit).
    schema_only: bool,
}

fn snapshot_for(
    ordinal: u64,
    m: Merged<ChangeItem>,
    tables: &[TablePlan],
    opts: &PlannerOptions,
    plan_id: uuid::Uuid,
) -> PlannedSnapshot {
    let t = &tables[m.table.0 as usize];
    let ChangeItem {
        change,
        chunk,
        chunks,
        source_ids,
        source_committed_at,
        base,
        refs,
        schema_only,
        ..
    } = m.item;
    let policy = policy_label(&opts.history);
    let latest = opts.history == HistoryPolicy::Latest;
    let mut extra = serde_json::json!({
        "format": t.source_format.to_string(),
        "table": t.source.ident.to_string(),
        "target": format!("{}.{}", t.target_schema, t.target_table),
        "source_id": change.source_id,
        "ref": "main",
        "policy": policy,
        "run_id": opts.run_id.to_string(),
        "plan_id": plan_id.to_string(),
        "chunk": chunk,
        "chunks": chunks,
    });
    if let Some(ts) = source_committed_at {
        extra["source_committed_at"] = serde_json::json!(ts.0);
    }
    if !latest {
        if source_ids.len() > 1 {
            extra["source_ids"] = serde_json::json!(source_ids);
        }
        if base {
            extra["base_state"] = serde_json::json!(true);
        }
    }
    if !refs.is_empty() {
        extra["refs"] = serde_json::json!(refs);
    }
    if schema_only {
        extra["schema_only"] = serde_json::json!(true);
    }
    let what = if schema_only {
        format!("{policy}, current schema after source commit {}", change.source_id)
    } else if latest {
        "latest state".to_string()
    } else if base {
        format!("{policy}, base state at source commit {}", change.source_id)
    } else {
        format!("{policy}, source commit {}", change.source_id)
    };
    let chunk_note = if latest || chunks > 1 {
        format!(", chunk {}/{}", chunk + 1, chunks)
    } else {
        String::new()
    };
    PlannedSnapshot {
        ordinal,
        committed_at: m.committed_at,
        author: AUTHOR.to_string(),
        commit_message: Some(format!(
            "migrate {} table {} ({what}{chunk_note})",
            t.source_format, t.source.ident
        )),
        extra_info: extra,
        changes: vec![change],
    }
}

struct TableOutcome {
    plan: TablePlan,
    changes: Vec<ChangeItem>,
    /// Data file rows the plan writes for this table (live and ended).
    file_count: u64,
    /// Most files live at once.
    max_live_files: u64,
    live_leaves: u64,
}

/// Delta files whose `numRecords` is missing from the log come with
/// `record_count = 0` and the commit summary counts them under
/// `dlm.files_missing_num_records`; their row count is the footer's
/// `num_rows` (dlm-source-delta lib docs). Returns the table with those
/// counts filled in, borrowed when nothing needed it.
fn patch_record_counts<'a>(
    t: &'a SourceTable,
    footers: &HashMap<ObjectUrl, FooterInfo>,
    warnings: &mut Vec<String>,
) -> Cow<'a, SourceTable> {
    const KEY: &str = "dlm.files_missing_num_records";
    let needs = |c: &Commit| {
        c.summary.contains_key(KEY)
            && c.files_added
                .iter()
                .any(|f| f.record_count == 0 && footers.contains_key(&f.key))
    };
    if !t.commits.iter().any(needs) {
        return Cow::Borrowed(t);
    }
    let mut out = t.clone();
    let mut patched = 0usize;
    for c in out.commits.iter_mut().filter(|c| c.summary.contains_key(KEY)) {
        for f in c.files_added.iter_mut().filter(|f| f.record_count == 0) {
            if let Some(ft) = footers.get(&f.key) {
                f.record_count = ft.num_rows;
                patched += 1;
            }
        }
    }
    warnings.push(format!(
        "{patched} data file(s) have no numRecords in the source log; their record counts come from the Parquet footer"
    ));
    Cow::Owned(out)
}

#[allow(clippy::too_many_arguments)]
fn plan_table(
    key: TableKey,
    input: &PlannerInput,
    features: &TargetFeatures,
    existing: &HashSet<&str>,
    taken: &mut HashSet<String>,
    opts: &PlannerOptions,
    now: TimestampMicros,
    report: &mut PlanReport,
) -> Result<TableOutcome> {
    let label = format!("{}.{}", input.target_schema, input.target_table);
    let mut warnings: Vec<String> = Vec::new();
    let mut refuse: Vec<String> = Vec::new();
    let history = opts.history != HistoryPolicy::Latest;
    let t: &SourceTable = &patch_record_counts(&input.table, &input.footers, &mut warnings);
    // Obstacles a rewrite can solve; they refuse unless `opts.rewrite`.
    let mut rewrite: Vec<RewriteReason> = Vec::new();
    // Per-file metadata-only checks (footers, sizes): irrelevant to a rewrite.
    let mut file_refuse: Vec<String> = Vec::new();

    if existing.contains(label.as_str()) {
        refuse.push(format!(
            "target table {label} already exists; milestone 1 never overwrites or drops tables"
        ));
    }
    if !taken.insert(label.clone()) {
        refuse.push(format!("another source table in this plan already targets {label}"));
    }

    for b in &t.blockers {
        report.blockers.push((key, b.clone()));
        match classify(b) {
            Disposition::Warn => warnings.push(format!("{:?}: {}", b.kind, b.detail)),
            Disposition::Handled => {}
            Disposition::Refuse(r) => refuse.push(r),
            Disposition::RewriteCandidate(r) => rewrite.push(r),
        }
    }
    for d in &t.dropped_history {
        report.dropped_history.push((key, d.clone()));
    }

    // Columns.
    let empty_schema = Schema {
        id: SchemaId(-1),
        fields: vec![],
        id_source: FieldIdSource::Native,
    };
    let schema = match t.schemas.get(&t.current_schema) {
        Some(s) => s,
        None => {
            refuse.push(format!(
                "current schema {} is not among the table's schemas",
                t.current_schema.0
            ));
            &empty_schema
        }
    };
    let columns = live_columns(schema);
    let dups = duplicate_field_ids(schema);
    if !dups.is_empty() {
        refuse.push(format!("field ids repeat in the current schema: {dups:?}"));
    }
    // A type with no DuckLake equivalent can't be rewritten either.
    for u in unsupported_types(schema) {
        refuse.push(format!("unsupported type: {u}; DuckLake has no equivalent type"));
    }
    let (reserved, type_notes) = reserved_columns(t);
    warnings.extend(type_notes);
    let idx = FieldIndex::build(t);

    // Timeline entries: one latest-state entry, or the replayed history.
    let entries: Vec<Entry> = if history {
        if t.commits.is_empty() {
            vec![]
        } else {
            match plan_history(&t.commits, &opts.history) {
                Ok(h) => {
                    warnings.extend(h.notes);
                    h.entries
                }
                Err(DeleteIssue::Refuse(r)) => {
                    refuse.push(r);
                    vec![]
                }
                Err(DeleteIssue::Rewrite(r)) => {
                    rewrite.push(r);
                    vec![]
                }
                Err(DeleteIssue::Fatal(e)) => return Err(e),
            }
        }
    } else {
        latest_entry(t, &mut refuse, &mut rewrite)?.into_iter().collect()
    };

    // Schemas of historical entries.
    if history {
        let mut checked = BTreeSet::new();
        for e in &entries {
            if !checked.insert(e.schema) || e.schema == t.current_schema {
                continue;
            }
            match t.schemas.get(&e.schema) {
                None => refuse.push(format!(
                    "source commit {} uses schema {}, which is not among the table's schemas",
                    e.source_id(),
                    e.schema.0
                )),
                Some(s) => {
                    let dups = duplicate_field_ids(s);
                    if !dups.is_empty() {
                        refuse.push(format!("field ids repeat in schema {}: {dups:?}", s.id.0));
                    }
                    for u in unsupported_types(s) {
                        // No DuckLake equivalent: a rewrite can't help either.
                        refuse.push(format!(
                            "unsupported type: {u} (schema {}); DuckLake has no equivalent type",
                            s.id.0
                        ));
                    }
                }
            }
        }
    }

    // Per-file checks (tier 1 invariants the planner can see).
    for e in &entries {
        let mut seen: HashSet<&ObjectUrl> = HashSet::new();
        for f in &e.added {
            if !seen.insert(&f.key) {
                refuse.push(format!("data file {} is listed twice", f.key));
            }
            check_file(t, f, &input.footers, &mut rewrite, &mut file_refuse);
        }
    }

    // Partition specs.
    let used: BTreeSet<SpecId> = entries.iter().flat_map(|e| e.added.iter().map(|f| f.spec)).collect();
    let reduced = match reduce_specs(t, &used, &idx.live, features) {
        Ok(r) => r,
        Err(e) => {
            refuse.push(e);
            ReducedSpecs::default()
        }
    };

    // Stats and table options.
    let skip_names = opts.skip_stats_columns.clone().unwrap_or_default();
    let policy = stats_policy(
        schema,
        &idx,
        &reduced.partition_columns,
        opts.caps.max_stats_columns_per_file,
        &skip_names,
    );
    let mut options = BTreeMap::new();
    // Values as DuckLake stores them (ducklake_util.cpp ParseBoolean /
    // ParseDeleteThreshold, which renders with std::to_string).
    options.insert("auto_compact".to_string(), opts.auto_compact.to_string());
    options.insert(
        "rewrite_delete_threshold".to_string(),
        format!("{:.6}", opts.rewrite_delete_threshold),
    );
    if !policy.skipped_top_level.is_empty() {
        // Stored as comma-separated top-level field ids
        // (ducklake_table_entry.cpp ResolveSkippedStatsColumns).
        let ids: Vec<String> = policy.skipped_top_level.iter().map(i64::to_string).collect();
        options.insert("skip_stats_columns".to_string(), ids.join(","));
    }

    // Files.
    let mut name_maps = NameMaps::default();
    let mut planned: Vec<Vec<PlannedFile>> = Vec::with_capacity(entries.len());
    if refuse.is_empty() && rewrite.is_empty() && file_refuse.is_empty() {
        for e in &entries {
            let mut files = Vec::with_capacity(e.added.len());
            for f in &e.added {
                let footer = &input.footers[&f.key];
                let eff = match effective_binding(f, footer, t.fallback_name_map.as_ref()) {
                    Ok(e) => e,
                    Err(r) => {
                        refuse.push(r);
                        continue;
                    }
                };
                let name_map = match eff {
                    Effective::FieldIds => None,
                    Effective::ByName(m) => Some(name_maps.intern(m)),
                };
                let (raw, capped) = file_stats(footer, eff, &idx, &policy);
                if let Some(src) = &f.stats {
                    let d = disagreements(&raw, src);
                    if !d.is_empty() {
                        warnings.push(format!(
                            "footer and source stats disagree for {} ({}); flag it for a full parity scan",
                            f.key,
                            d.join("; ")
                        ));
                    }
                }
                files.push(PlannedFile {
                    file: f.clone(),
                    footer: Some(footer.clone()),
                    partition_spec: reduced.index_of.get(&f.spec).copied().flatten(),
                    name_map,
                    column_stats: capped,
                });
            }
            planned.push(files);
        }
    }

    let route = if refuse.is_empty() && rewrite.is_empty() && file_refuse.is_empty() {
        warnings.extend(reduced.warnings.iter().cloned());
        warnings.extend(policy.warnings.iter().cloned());
        Route::MetadataOnly
    } else if opts.rewrite && refuse.is_empty() && !rewrite.is_empty() {
        // Footer checks don't matter: the rewrite reads through a reader.
        for r in &rewrite {
            warnings.push(format!("routed to rewrite: {r}"));
        }
        name_maps = NameMaps::default();
        planned.clear();
        Route::Rewrite(rewrite[0].clone())
    } else {
        refuse.extend(file_refuse);
        refuse.extend(rewrite.iter().map(rewrite_or_refuse));
        planned.clear();
        name_maps = NameMaps::default();
        Route::Refuse(refuse.join("; "))
    };
    for w in warnings {
        report.warnings.push(format!("{label}: {w}"));
    }

    // Refs: main is replayed; the others are kept for the ledger only.
    let migrated: HashSet<&str> = entries.iter().map(Entry::source_id).collect();
    let mut refs_at: HashMap<&str, Vec<String>> = HashMap::new();
    for r in &t.refs {
        if r.kind == RefKind::Main {
            continue;
        }
        let at = if migrated.contains(r.source_id.as_str()) {
            refs_at.entry(r.source_id.as_str()).or_default().push(r.name.clone());
            format!("points at migrated source state {}", r.source_id)
        } else {
            format!("points at source state {}, which was not migrated", r.source_id)
        };
        let why = match r.kind {
            RefKind::Tag => format!(
                "tag '{}' {at}; DuckLake {} has no tags (they arrive with spec 2.0), so it lives only in the ledger",
                r.name, features.spec
            ),
            _ => format!(
                "branch '{}' {at}; DuckLake {} has no branches (spec 2.0), so it is not replayed",
                r.name, features.spec
            ),
        };
        report.dropped_refs.push((key, r.clone(), why));
    }

    let empty_source_id = || {
        t.refs
            .iter()
            .find(|r| r.kind == RefKind::Main)
            .map(|r| r.source_id.clone())
            .unwrap_or_else(|| "empty".to_string())
    };

    let mut file_count = 0u64;
    let mut max_live_files = 0u64;
    let mut changes: Vec<ChangeItem> = Vec::new();
    if route == Route::MetadataOnly {
        let mut live = 0u64;
        let mut prev_columns: Option<Vec<PlannedColumn>> = None;
        let n_entries = entries.len().max(1);
        let mut entries_it = entries.iter();
        let mut planned_it = planned.into_iter();
        for ei in 0..n_entries {
            let (entry, files) = match (entries_it.next(), planned_it.next()) {
                (Some(e), Some(f)) => (Some(e), f),
                _ => (None, Vec::new()),
            };
            let source_id = entry.map(|e| e.source_id().to_string()).unwrap_or_else(empty_source_id);
            let entry_columns = if history {
                let cols = entry
                    .and_then(|e| t.schemas.get(&e.schema))
                    .map(live_columns)
                    .unwrap_or_else(|| columns.clone());
                let changed = prev_columns.as_ref() != Some(&cols);
                prev_columns = Some(cols.clone());
                changed.then_some(cols)
            } else {
                None
            };
            live += files.len() as u64;
            live = live.saturating_sub(entry.map(|e| e.ended.len() as u64).unwrap_or(0));
            max_live_files = max_live_files.max(live);
            file_count += files.len() as u64;
            let committed_at = match entry {
                Some(e) if history => e.committed_at,
                _ => now,
            };
            let ranges = chunk_ranges(files.len(), opts.caps.import_chunk_files);
            let first = changes.len();
            let mut chunk_of: HashMap<ObjectUrl, usize> = HashMap::new();
            let mut it = files.into_iter();
            for (ci, r) in ranges.iter().enumerate() {
                let chunk_files: Vec<PlannedFile> = it.by_ref().take(r.len()).collect();
                for f in &chunk_files {
                    chunk_of.insert(f.file.key.clone(), ci);
                }
                changes.push(ChangeItem {
                    change: TableChange {
                        table: key,
                        create_table: ei == 0 && ci == 0,
                        source_id: source_id.clone(),
                        files_added: chunk_files,
                        files_ended: vec![],
                        deletes: vec![],
                        deletes_cleared: vec![],
                        columns: if ci == 0 { entry_columns.clone() } else { None },
                    },
                    committed_at,
                    chunk: ci,
                    chunks: ranges.len(),
                    source_ids: entry.map(|e| e.source_ids.clone()).unwrap_or_default(),
                    source_committed_at: entry.map(|e| e.committed_at),
                    base: ei == 0,
                    refs: refs_at.get(source_id.as_str()).cloned().unwrap_or_default(),
                    schema_only: false,
                });
            }
            let last = changes.len() - 1;
            if let Some(e) = entry {
                // Deletes go with their target's chunk (or the last chunk
                // for files already registered); ends and clears last.
                for d in &e.deletes {
                    let ci = chunk_of.get(&d.target).map(|c| first + c).unwrap_or(last);
                    changes[ci].change.deletes.push(d.clone());
                }
                changes[last].change.files_ended = e.ended.clone();
                changes[last].change.deletes_cleared = e.cleared.clone();
            }
        }
        // A schema change after the last kept commit (Iceberg ALTER without
        // a snapshot) becomes a schema-only change, so the table ends in
        // its current schema.
        if history && prev_columns.as_ref().is_some_and(|c| *c != columns) {
            let last = changes.last().expect("history has a change");
            let source_id = last.change.source_id.clone();
            changes.push(ChangeItem {
                change: TableChange {
                    table: key,
                    create_table: false,
                    source_id: source_id.clone(),
                    files_added: vec![],
                    files_ended: vec![],
                    deletes: vec![],
                    deletes_cleared: vec![],
                    columns: Some(columns.clone()),
                },
                committed_at: last.committed_at,
                chunk: 0,
                chunks: 1,
                source_ids: vec![source_id],
                source_committed_at: last.source_committed_at,
                base: false,
                refs: vec![],
                schema_only: true,
            });
            report.warnings.push(format!(
                "{label}: the current schema {} differs from the last kept commit's; a schema-only snapshot follows it",
                t.current_schema.0
            ));
        }
    }

    let plan = TablePlan {
        key,
        source: t.locator.clone(),
        source_format: t.locator.format,
        source_uuid: t.source_uuid.clone(),
        target_schema: input.target_schema.clone(),
        target_table: input.target_table.clone(),
        table_uuid: table_uuid(t),
        path: t.locator.location.as_dir(),
        columns,
        reserved_columns: reserved,
        partition_specs: if matches!(route, Route::MetadataOnly | Route::Rewrite(_)) {
            reduced.specs
        } else {
            vec![]
        },
        name_maps: name_maps.maps,
        route,
        options,
        refs: t.refs.clone(),
        source_watermark: entries.last().map(|e| e.source_id().to_string()),
    };
    Ok(TableOutcome {
        plan,
        changes,
        file_count,
        max_live_files,
        live_leaves: policy.live_leaves.len() as u64,
    })
}

/// The `latest` policy: the reader's one synthetic latest-state commit as a
/// single base entry.
fn latest_entry(t: &SourceTable, refuse: &mut Vec<String>, rewrite: &mut Vec<RewriteReason>) -> Result<Option<Entry>> {
    let commit = match t.commits.len() {
        0 => return Ok(None),
        1 => &t.commits[0],
        n => {
            refuse.push(format!(
                "the latest history policy expects one latest-state commit, the reader gave {n}"
            ));
            return Ok(None);
        }
    };
    if !commit.files_removed.is_empty() {
        refuse.push(format!(
            "the latest-state commit removes {} files; it should only add the live ones",
            commit.files_removed.len()
        ));
    }
    let record_counts: HashMap<&ObjectUrl, u64> = commit.files_added.iter().map(|f| (&f.key, f.record_count)).collect();
    let delete_plan = match plan_deletes(&commit.deletes, &record_counts) {
        Ok(p) => p,
        Err(DeleteIssue::Refuse(r)) => {
            refuse.push(r);
            DeletePlan::default()
        }
        Err(DeleteIssue::Rewrite(r)) => {
            rewrite.push(r);
            DeletePlan::default()
        }
        Err(DeleteIssue::Fatal(e)) => return Err(e),
    };
    Ok(Some(Entry {
        committed_at: commit.committed_at,
        source_ids: vec![commit.source_id.clone()],
        schema: commit.schema,
        added: commit.files_added.clone(),
        ended: vec![],
        deletes: delete_plan.deletes,
        cleared: delete_plan.cleared,
    }))
}

/// Tier 1 checks for one data file the plan registers. Obstacles a rewrite
/// solves go to `rewrite`; metadata-only checks (footers, sizes, partition
/// tuples), which don't apply to a rewrite, go to `file_refuse`.
fn check_file(
    t: &SourceTable,
    f: &DataFile,
    footers: &HashMap<ObjectUrl, FooterInfo>,
    rewrite: &mut Vec<RewriteReason>,
    file_refuse: &mut Vec<String>,
) {
    if f.format != FileFormat::Parquet {
        rewrite.push(RewriteReason::NonParquet(format!("{} is {:?}", f.key, f.format)));
        return;
    }
    if let dlm_model::table::ColumnBinding::NeedsRewrite(r) = &f.binding {
        rewrite.push(r.clone());
        return;
    }
    let Some(footer) = footers.get(&f.key) else {
        file_refuse.push(format!("no Parquet footer was read for {}", f.key));
        return;
    };
    if footer.num_rows != f.record_count {
        file_refuse.push(format!(
            "data file {}: footer has {} rows but the source metadata says {}",
            f.key, footer.num_rows, f.record_count
        ));
    }
    if footer.file_size != f.size {
        file_refuse.push(format!(
            "data file {}: footer read saw {} bytes but the source metadata says {}",
            f.key, footer.file_size, f.size
        ));
    }
    if let Some(spec) = t.specs.get(&f.spec)
        && f.partition.len() != spec.fields.len()
    {
        file_refuse.push(format!(
            "data file {}: partition tuple has {} values but spec {} has {} fields",
            f.key,
            f.partition.len(),
            f.spec.0,
            spec.fields.len()
        ));
    }
}
