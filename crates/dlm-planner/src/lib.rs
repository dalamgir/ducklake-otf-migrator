//! History policy, global timeline merge, id allocation, column binding and
//! rewrite routing. Produces a [`MigrationPlan`] and enforces the catalog
//! caps set by milestone 0.
//!
//! Milestone 1 implements the `latest` history policy: one synthetic
//! latest-state commit per table becomes `ceil(files / import_chunk_files)`
//! DuckLake snapshots. The pieces the other policies need are already
//! separate: per-table planning produces a list of [`TableChange`]s with
//! timestamps, and [`timeline::merge_timelines`] merges any number of
//! per-table timelines into the catalog-wide snapshot order. `since`,
//! `last`, `full` and `squash` (milestone 3) only change how a table's
//! commits become timeline entries.
//!
//! Nothing here does I/O: footers are read by the caller (`dlm-parquet`) and
//! position-delete files are resolved by `dlm-deletes` before planning.

mod binding;
mod caps;
mod columns;
mod deletes;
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
use crate::partition::{ReducedSpecs, reduce_specs};
use crate::route::{Disposition, classify, rewrite_or_refuse};
use crate::stats::{disagreements, file_stats, stats_policy};
use dlm_model::caps::CatalogCaps;
use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::{
    CatalogUsage, MigrationPlan, PlanReport, PlannedFile, PlannedSnapshot, Route, TableChange, TableKey, TablePlan,
    TargetFeatures,
};
use dlm_model::reader::HistoryPolicy;
use dlm_model::schema::{FieldIdSource, Schema, SchemaId};
use dlm_model::table::{FileFormat, RefKind, RewriteReason, SourceTable, SpecId};
use dlm_model::{DlmError, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use timeline::{TableTimeline, TimelineEntry, merge_timelines};

pub use timeline::{Merged, chunk_ranges};

/// Namespace for deterministic DuckLake table uuids (uuid v5).
const TABLE_UUID_NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0x3c1e_7a52_9d4b_4f0e_8b61_2f5a_d7c0_e914);

pub const AUTHOR: &str = "ducklake-migrate";

/// One source table to plan, with the footers of its live data files.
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
    /// Only `Latest` in milestone 1.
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
    if opts.history != HistoryPolicy::Latest {
        return Err(DlmError::Unsupported(format!(
            "history policy {:?} arrives in milestone 3; milestone 1 plans latest state only",
            opts.history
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
        let out = plan_table(key, input, features, &existing, &mut taken, opts, &mut report)?;
        if out.plan.route == Route::MetadataOnly {
            let label = format!("{}.{}", input.target_schema, input.target_table);
            totals.live_files_per_table.push((label, out.file_count));
            totals.data_files += out.file_count;
            totals.table_column_stats_rows += out.live_leaves;
            let n = out.changes.len();
            timelines.push(TableTimeline {
                table: key,
                entries: out
                    .changes
                    .into_iter()
                    .enumerate()
                    .map(|(chunk, change)| TimelineEntry {
                        committed_at: now,
                        item: ChunkItem {
                            change,
                            chunk,
                            chunks: n,
                            source_committed_at: out.source_committed_at,
                        },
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

struct ChunkItem {
    change: TableChange,
    chunk: usize,
    chunks: usize,
    source_committed_at: Option<TimestampMicros>,
}

fn snapshot_for(
    ordinal: u64,
    m: Merged<ChunkItem>,
    tables: &[TablePlan],
    opts: &PlannerOptions,
    plan_id: uuid::Uuid,
) -> PlannedSnapshot {
    let t = &tables[m.table.0 as usize];
    let ChunkItem {
        change,
        chunk,
        chunks,
        source_committed_at,
    } = m.item;
    let mut extra = serde_json::json!({
        "format": t.source_format.to_string(),
        "table": t.source.ident.to_string(),
        "target": format!("{}.{}", t.target_schema, t.target_table),
        "source_id": change.source_id,
        "ref": "main",
        "policy": "latest",
        "run_id": opts.run_id.to_string(),
        "plan_id": plan_id.to_string(),
        "chunk": chunk,
        "chunks": chunks,
    });
    if let Some(ts) = source_committed_at {
        extra["source_committed_at"] = serde_json::json!(ts.0);
    }
    PlannedSnapshot {
        ordinal,
        committed_at: m.committed_at,
        author: AUTHOR.to_string(),
        commit_message: Some(format!(
            "migrate {} table {} (latest state, chunk {}/{})",
            t.source_format,
            t.source.ident,
            chunk + 1,
            chunks
        )),
        extra_info: extra,
        changes: vec![change],
    }
}

struct TableOutcome {
    plan: TablePlan,
    changes: Vec<TableChange>,
    file_count: u64,
    live_leaves: u64,
    source_committed_at: Option<TimestampMicros>,
}

fn plan_table(
    key: TableKey,
    input: &PlannerInput,
    features: &TargetFeatures,
    existing: &HashSet<&str>,
    taken: &mut HashSet<String>,
    opts: &PlannerOptions,
    report: &mut PlanReport,
) -> Result<TableOutcome> {
    let t = &input.table;
    let label = format!("{}.{}", input.target_schema, input.target_table);
    let mut warnings: Vec<String> = Vec::new();
    let mut refuse: Vec<String> = Vec::new();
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

    // The latest-state commit.
    let commit = match t.commits.len() {
        0 => None,
        1 => Some(&t.commits[0]),
        n => {
            refuse.push(format!(
                "the latest history policy expects one latest-state commit, the reader gave {n}"
            ));
            None
        }
    };
    let files = commit.map(|c| c.files_added.as_slice()).unwrap_or(&[]);
    if let Some(c) = commit {
        if !c.files_removed.is_empty() {
            refuse.push(format!(
                "the latest-state commit removes {} files; it should only add the live ones",
                c.files_removed.len()
            ));
        }
    }

    // Per-file checks (tier 1 invariants the planner can see).
    let mut record_counts: HashMap<&ObjectUrl, u64> = HashMap::new();
    for f in files {
        if record_counts.insert(&f.key, f.record_count).is_some() {
            refuse.push(format!("data file {} is listed twice", f.key));
        }
        if f.format != FileFormat::Parquet {
            rewrite.push(RewriteReason::NonParquet(format!("{} is {:?}", f.key, f.format)));
            continue;
        }
        if let dlm_model::table::ColumnBinding::NeedsRewrite(r) = &f.binding {
            rewrite.push(r.clone());
            continue;
        }
        let Some(footer) = input.footers.get(&f.key) else {
            file_refuse.push(format!("no Parquet footer was read for {}", f.key));
            continue;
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
        if let Some(spec) = t.specs.get(&f.spec) {
            if f.partition.len() != spec.fields.len() {
                file_refuse.push(format!(
                    "data file {}: partition tuple has {} values but spec {} has {} fields",
                    f.key,
                    f.partition.len(),
                    f.spec.0,
                    spec.fields.len()
                ));
            }
        }
    }

    // Partition specs.
    let used: BTreeSet<SpecId> = files.iter().map(|f| f.spec).collect();
    let reduced = match reduce_specs(t, &used, &idx.live, features) {
        Ok(r) => r,
        Err(e) => {
            refuse.push(e);
            ReducedSpecs::default()
        }
    };

    // Deletes.
    let delete_plan = match commit {
        Some(c) => match plan_deletes(&c.deletes, &record_counts) {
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
        },
        None => DeletePlan::default(),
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
    let mut planned_files: Vec<PlannedFile> = Vec::new();
    if refuse.is_empty() && rewrite.is_empty() && file_refuse.is_empty() {
        for f in files {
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
            planned_files.push(PlannedFile {
                file: f.clone(),
                footer: Some(footer.clone()),
                partition_spec: reduced.index_of.get(&f.spec).copied().flatten(),
                name_map,
                column_stats: capped,
            });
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
        planned_files.clear();
        name_maps = NameMaps::default();
        Route::Rewrite(rewrite[0].clone())
    } else {
        refuse.extend(file_refuse);
        refuse.extend(rewrite.iter().map(rewrite_or_refuse));
        planned_files.clear();
        name_maps = NameMaps::default();
        Route::Refuse(refuse.join("; "))
    };
    for w in warnings {
        report.warnings.push(format!("{label}: {w}"));
    }

    let source_id = commit
        .map(|c| c.source_id.clone())
        .or_else(|| {
            t.refs
                .iter()
                .find(|r| r.kind == RefKind::Main)
                .map(|r| r.source_id.clone())
        })
        .unwrap_or_else(|| "empty".to_string());

    let file_count = planned_files.len() as u64;
    let mut changes = Vec::new();
    if route == Route::MetadataOnly {
        let ranges = chunk_ranges(planned_files.len(), opts.caps.import_chunk_files);
        let mut chunk_of: HashMap<ObjectUrl, usize> = HashMap::new();
        let mut it = planned_files.into_iter();
        for (ci, r) in ranges.iter().enumerate() {
            let chunk_files: Vec<PlannedFile> = it.by_ref().take(r.len()).collect();
            for f in &chunk_files {
                chunk_of.insert(f.file.key.clone(), ci);
            }
            changes.push(TableChange {
                table: key,
                create_table: ci == 0,
                source_id: source_id.clone(),
                files_added: chunk_files,
                files_ended: vec![],
                deletes: vec![],
                deletes_cleared: vec![],
            });
        }
        for d in delete_plan.deletes {
            let ci = chunk_of.get(&d.target).copied().unwrap_or(0);
            changes[ci].deletes.push(d);
        }
        for c in delete_plan.cleared {
            let ci = chunk_of.get(&c).copied().unwrap_or(0);
            changes[ci].deletes_cleared.push(c);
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
        source_watermark: commit.map(|c| c.source_id.clone()),
    };
    Ok(TableOutcome {
        plan,
        changes,
        file_count,
        live_leaves: policy.live_leaves.len() as u64,
        source_committed_at: commit.map(|c| c.committed_at),
    })
}
