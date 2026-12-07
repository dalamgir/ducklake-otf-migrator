//! Tier 1: plan invariants, checked before the plan is committed.
//!
//! Every planned data file exists with the planned size and ETag, column
//! ids are unique per table, no file is listed twice, partition tuples fit
//! their spec, footers agree with record counts, and every planned delete
//! targets a file that is registered by then. Design doc, "Validation".

use crate::report::{Check, Tier, TierReport};
use dlm_model::ids::ObjectUrl;
use dlm_model::plan::{MigrationPlan, PlannedColumn, PlannedDelete, TableKey};
use dlm_model::table::{PositionSource, SpecId};
use dlm_storage::Storage;
use futures_util::StreamExt;
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Debug, Clone)]
pub struct Tier1Options {
    /// HEAD requests in flight (on top of the storage-wide limit).
    pub head_concurrency: usize,
    /// Arity of each source partition spec, when the caller has the source
    /// tables at hand ([`spec_arities`]). Without it, only the planned
    /// fields' `source_position`s are bounds-checked.
    pub source_spec_arity: BTreeMap<(TableKey, SpecId), usize>,
    /// Data files registered in the catalog before this plan (incremental
    /// syncs), keyed by table; deletes may target them.
    pub preexisting_files: BTreeMap<TableKey, BTreeSet<ObjectUrl>>,
    /// Skip the HEADs (dry runs on a machine without storage access).
    pub skip_storage: bool,
}

impl Default for Tier1Options {
    fn default() -> Self {
        Tier1Options {
            head_concurrency: 64,
            source_spec_arity: BTreeMap::new(),
            preexisting_files: BTreeMap::new(),
            skip_storage: false,
        }
    }
}

/// Source spec arities for [`Tier1Options::source_spec_arity`].
pub fn spec_arities<'a>(
    tables: impl IntoIterator<Item = (TableKey, &'a dlm_model::table::SourceTable)>,
) -> BTreeMap<(TableKey, SpecId), usize> {
    let mut out = BTreeMap::new();
    for (key, t) in tables {
        for (id, spec) in &t.specs {
            out.insert((key, *id), spec.fields.len());
        }
    }
    out
}

/// Run every tier 1 check. Returns one report per table (keyed by
/// `schema.table`); plan-wide checks are repeated in each table's report.
pub async fn check_plan(storage: &Storage, plan: &MigrationPlan, opts: &Tier1Options) -> BTreeMap<String, TierReport> {
    let mut per_table: BTreeMap<TableKey, Vec<Check>> = plan.tables.iter().map(|t| (t.key, vec![])).collect();
    let mut global = vec![];

    // Column ids unique per table (live and reserved together: reserved ids
    // are ended column rows of the same table).
    for t in &plan.tables {
        let mut seen: HashMap<i64, Vec<String>> = HashMap::new();
        fn walk(c: &PlannedColumn, path: &str, seen: &mut HashMap<i64, Vec<String>>) {
            let p = if path.is_empty() {
                c.name.clone()
            } else {
                format!("{path}.{}", c.name)
            };
            seen.entry(c.column_id).or_default().push(p.clone());
            for ch in &c.children {
                walk(ch, &p, seen);
            }
        }
        for c in &t.columns {
            walk(c, "", &mut seen);
        }
        for c in &t.reserved_columns {
            walk(c, "(reserved)", &mut seen);
        }
        let mut v: Vec<String> = seen
            .into_iter()
            .filter(|(_, p)| p.len() > 1)
            .map(|(id, p)| format!("column_id {id} used by {}", p.join(", ")))
            .collect();
        v.sort();
        push(
            &mut per_table,
            t.key,
            Check::from_violations("field_ids_unique", "column ids unique", v),
        );
    }

    // No data file listed twice across the plan.
    let mut seen_files: HashMap<&ObjectUrl, (u64, TableKey)> = HashMap::new();
    let mut dup: BTreeMap<TableKey, Vec<String>> = BTreeMap::new();
    for s in &plan.snapshots {
        for c in &s.changes {
            for f in &c.files_added {
                if let Some((first, tk)) = seen_files.insert(&f.file.key, (s.ordinal, c.table)) {
                    dup.entry(c.table).or_default().push(format!(
                        "{} added in snapshot {} and again in snapshot {} (first by table {})",
                        f.file.key, first, s.ordinal, tk.0
                    ));
                }
            }
        }
    }
    for t in &plan.tables {
        let v = dup.remove(&t.key).unwrap_or_default();
        push(
            &mut per_table,
            t.key,
            Check::from_violations("no_duplicate_files", "no file listed twice", v),
        );
    }

    // Partition arity, footer agreement.
    let mut part_v: BTreeMap<TableKey, Vec<String>> = BTreeMap::new();
    let mut footer_v: BTreeMap<TableKey, Vec<String>> = BTreeMap::new();
    for s in &plan.snapshots {
        for c in &s.changes {
            let Some(t) = plan.tables.get(c.table.0 as usize) else {
                global.push(Check::fail(
                    "table_keys_valid",
                    format!("snapshot {} references unknown table key {}", s.ordinal, c.table.0),
                ));
                continue;
            };
            for f in &c.files_added {
                let file = &f.file;
                if let Some(n) = opts.source_spec_arity.get(&(c.table, file.spec))
                    && *n != file.partition.len()
                {
                    part_v.entry(c.table).or_default().push(format!(
                        "{}: partition tuple has {} value(s), source spec {} has {} field(s)",
                        file.key,
                        file.partition.len(),
                        file.spec.0,
                        n
                    ));
                }
                if let Some(idx) = f.partition_spec {
                    match t.partition_specs.get(idx as usize) {
                        None => part_v.entry(c.table).or_default().push(format!(
                            "{}: partition spec index {idx} out of range ({} spec(s))",
                            file.key,
                            t.partition_specs.len()
                        )),
                        Some(ps) => {
                            if ps.source_spec != file.spec {
                                part_v.entry(c.table).or_default().push(format!(
                                    "{}: file has source spec {} but planned spec {idx} derives from {}",
                                    file.key, file.spec.0, ps.source_spec.0
                                ));
                            }
                            for pf in &ps.fields {
                                if pf.source_position as usize >= file.partition.len() {
                                    part_v.entry(c.table).or_default().push(format!(
                                        "{}: partition field {} reads tuple position {} of a {}-value tuple",
                                        file.key,
                                        pf.key_index,
                                        pf.source_position,
                                        file.partition.len()
                                    ));
                                }
                            }
                        }
                    }
                }
                if let Some(ft) = &f.footer {
                    if ft.num_rows != file.record_count {
                        footer_v.entry(c.table).or_default().push(format!(
                            "{}: footer num_rows {} != record_count {}",
                            file.key, ft.num_rows, file.record_count
                        ));
                    }
                    if ft.file_size != file.size {
                        footer_v.entry(c.table).or_default().push(format!(
                            "{}: footer read at size {} but planned size {}",
                            file.key, ft.file_size, file.size
                        ));
                    }
                }
            }
        }
    }
    for t in &plan.tables {
        let v = part_v.remove(&t.key).unwrap_or_default();
        push(
            &mut per_table,
            t.key,
            Check::from_violations("partition_arity", "partition tuples fit their specs", v),
        );
        let v = footer_v.remove(&t.key).unwrap_or_default();
        push(
            &mut per_table,
            t.key,
            Check::from_violations("footer_record_count", "footers agree with record counts", v),
        );
    }

    // Delete targets and positions.
    for (key, v) in delete_violations(plan, opts) {
        push(
            &mut per_table,
            key,
            Check::from_violations("delete_targets", "deletes target registered files", v.0),
        );
        push(
            &mut per_table,
            key,
            Check::from_violations("delete_positions", "positions < record_count", v.1),
        );
    }

    // Storage: every planned file exists with the planned size and ETag.
    if opts.skip_storage {
        for t in &plan.tables {
            let mut c = Check::pass("files_exist", "skipped (no storage access requested)");
            c.warning = true;
            push(&mut per_table, t.key, c);
        }
    } else {
        for (key, v) in head_violations(storage, plan, opts.head_concurrency.max(1)).await {
            push(
                &mut per_table,
                key,
                Check::from_violations("files_exist", "every planned file exists unchanged", v),
            );
        }
    }

    plan.tables
        .iter()
        .map(|t| {
            let mut checks = global.clone();
            checks.extend(per_table.remove(&t.key).unwrap_or_default());
            (
                format!("{}.{}", t.target_schema, t.target_table),
                TierReport::from_checks(Tier::PlanInvariants, checks),
            )
        })
        .collect()
}

fn push(m: &mut BTreeMap<TableKey, Vec<Check>>, k: TableKey, c: Check) {
    m.entry(k).or_default().push(c);
}

type DeleteViolations = (Vec<String>, Vec<String>);

fn delete_violations(plan: &MigrationPlan, opts: &Tier1Options) -> BTreeMap<TableKey, DeleteViolations> {
    let mut out: BTreeMap<TableKey, DeleteViolations> =
        plan.tables.iter().map(|t| (t.key, Default::default())).collect();
    // Live files per table, with their record counts, as the plan unfolds.
    let mut live: BTreeMap<TableKey, HashMap<ObjectUrl, Option<u64>>> = BTreeMap::new();
    for (k, files) in &opts.preexisting_files {
        live.entry(*k)
            .or_default()
            .extend(files.iter().map(|f| (f.clone(), None)));
    }
    for s in &plan.snapshots {
        for c in &s.changes {
            let entry = live.entry(c.table).or_default();
            for f in &c.files_added {
                entry.insert(f.file.key.clone(), Some(f.file.record_count));
            }
            let ended: BTreeSet<&ObjectUrl> = c.files_ended.iter().collect();
            let v = out.entry(c.table).or_default();
            for d in &c.deletes {
                match entry.get(&d.target) {
                    None => v.0.push(format!(
                        "snapshot {}: delete targets {} which is not registered by then",
                        s.ordinal, d.target
                    )),
                    Some(rc) => {
                        if ended.contains(&d.target) {
                            v.0.push(format!(
                                "snapshot {}: delete targets {} which the same change ends",
                                s.ordinal, d.target
                            ));
                        }
                        if let Some(rc) = rc
                            && *rc != d.target_record_count
                        {
                            v.1.push(format!(
                                "{}: delete's target_record_count {} != file record_count {}",
                                d.target, d.target_record_count, rc
                            ));
                        }
                    }
                }
                check_positions(d, &mut v.1);
            }
            for e in &c.files_ended {
                entry.remove(e);
            }
        }
    }
    out
}

/// Positions are only known here for materialised sets; source delete files
/// and DVs are checked by `dlm-deletes` when it reads them.
fn check_positions(d: &PlannedDelete, v: &mut Vec<String>) {
    let mut all_materialised = true;
    let mut union = roaring::RoaringTreemap::new();
    for s in &d.sources {
        match s {
            PositionSource::Materialized(p) => {
                if let Some(max) = p.0.max()
                    && max >= d.target_record_count
                {
                    v.push(format!(
                        "{}: position {} >= record_count {}",
                        d.target, max, d.target_record_count
                    ));
                }
                union |= &p.0;
            }
            _ => all_materialised = false,
        }
    }
    if all_materialised
        && let Some(exp) = d.expected_cardinality
        && exp != union.len()
    {
        v.push(format!(
            "{}: {} materialised position(s) but expected cardinality {}",
            d.target,
            union.len(),
            exp
        ));
    }
}

async fn head_violations(
    storage: &Storage,
    plan: &MigrationPlan,
    concurrency: usize,
) -> BTreeMap<TableKey, Vec<String>> {
    let mut out: BTreeMap<TableKey, Vec<String>> = plan.tables.iter().map(|t| (t.key, vec![])).collect();
    let files: Vec<(TableKey, &dlm_model::table::DataFile)> = plan
        .snapshots
        .iter()
        .flat_map(|s| &s.changes)
        .flat_map(|c| c.files_added.iter().map(move |f| (c.table, &f.file)))
        .collect();
    let results: Vec<(TableKey, Option<String>)> = futures_util::stream::iter(files)
        .map(|(k, f)| async move {
            let v = match storage.head(&f.key).await {
                Err(e) => Some(format!("{}: {e}", f.key)),
                Ok(m) if m.size != f.size => Some(format!("{}: size {} but planned {}", f.key, m.size, f.size)),
                Ok(m) => match (&f.etag, &m.etag) {
                    (Some(want), Some(got)) if normalise_etag(want) != normalise_etag(got) => {
                        Some(format!("{}: etag {got} but planned {want}", f.key))
                    }
                    (Some(want), None) => Some(format!("{}: planned etag {want} but the store returned none", f.key)),
                    _ => None,
                },
            };
            (k, v)
        })
        .buffer_unordered(concurrency)
        .collect()
        .await;
    for (k, v) in results {
        if let Some(v) = v {
            out.entry(k).or_default().push(v);
        }
    }
    for v in out.values_mut() {
        v.sort();
    }
    out
}

/// S3 returns quoted ETags, some clients strip the quotes and weak markers.
fn normalise_etag(e: &str) -> &str {
    e.trim().trim_start_matches("W/").trim_matches('"')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etags_normalise() {
        assert_eq!(normalise_etag("\"abc\""), "abc");
        assert_eq!(normalise_etag("W/\"abc\""), "abc");
        assert_eq!(normalise_etag("abc"), "abc");
    }
}
