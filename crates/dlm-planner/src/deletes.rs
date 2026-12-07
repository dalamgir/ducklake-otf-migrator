//! Source delete changes -> per-data-file cumulative delete sets.

use dlm_model::DlmError;
use dlm_model::ids::ObjectUrl;
use dlm_model::plan::PlannedDelete;
use dlm_model::table::{DeleteChange, RewriteReason};
use std::collections::HashMap;

#[derive(Debug, Default)]
pub(crate) struct DeletePlan {
    /// In order of first appearance.
    pub deletes: Vec<PlannedDelete>,
    pub cleared: Vec<ObjectUrl>,
}

#[derive(Debug)]
pub(crate) enum DeleteIssue {
    /// The table can't be migrated metadata-only in this milestone.
    Refuse(String),
    /// The pipeline handed the planner something it must resolve first.
    Fatal(DlmError),
    /// Not expressible metadata-only, but a rewrite (which reads through a
    /// reader that applies these deletes) can migrate the table.
    Rewrite(RewriteReason),
}

/// Group `changes` (in commit order) per target data file. `record_counts`
/// holds the live data files of the table being planned.
///
/// * `Positions` on the same target are unioned; `expected_cardinality` is
///   known only for a single source (several may overlap).
/// * `Clear` drops what was accumulated for the target and records it in
///   `cleared`; a later `Positions` on it starts a fresh set.
/// * `PositionFile` must have been split by `dlm-deletes` before planning.
/// * `Equality` left unresolved by `dlm-deletes` and `KeyBased` route the
///   table to a rewrite (which refuses unless `PlannerOptions::rewrite`).
pub(crate) fn plan_deletes(
    changes: &[DeleteChange],
    record_counts: &HashMap<&ObjectUrl, u64>,
) -> Result<DeletePlan, DeleteIssue> {
    let mut out = DeletePlan::default();
    let mut pos_of: HashMap<ObjectUrl, usize> = HashMap::new();
    // Per planned delete: cardinalities of its sources.
    let mut cards: Vec<Vec<u64>> = Vec::new();
    for change in changes {
        match change {
            DeleteChange::Positions {
                target,
                source,
                cardinality,
            } => {
                let Some(&rc) = record_counts.get(target) else {
                    return Err(DeleteIssue::Refuse(format!(
                        "a position delete targets {target}, which is not a live data file of the table"
                    )));
                };
                if *cardinality > rc {
                    return Err(DeleteIssue::Refuse(format!(
                        "a position delete on {target} removes {cardinality} rows but the file has {rc}"
                    )));
                }
                out.cleared.retain(|c| c != target);
                let i = *pos_of.entry(target.clone()).or_insert_with(|| {
                    out.deletes.push(PlannedDelete {
                        target: target.clone(),
                        sources: vec![],
                        expected_cardinality: None,
                        target_record_count: rc,
                    });
                    cards.push(vec![]);
                    out.deletes.len() - 1
                });
                out.deletes[i].sources.push(source.clone());
                cards[i].push(*cardinality);
            }
            DeleteChange::Clear { target } => {
                if let Some(i) = pos_of.remove(target) {
                    out.deletes[i].sources.clear();
                    cards[i].clear();
                }
                if !out.cleared.contains(target) {
                    out.cleared.push(target.clone());
                }
            }
            DeleteChange::PositionFile { file, .. } => {
                return Err(DeleteIssue::Fatal(DlmError::Invariant(format!(
                    "position delete file {file} reached the planner unresolved; dlm-deletes must split it \
                     into per-data-file positions before planning"
                ))));
            }
            DeleteChange::Equality { file, .. } => {
                return Err(DeleteIssue::Rewrite(crate::route::equality_reason(&format!(
                    "equality delete file {file}"
                ))));
            }
            DeleteChange::KeyBased { reason } => {
                return Err(DeleteIssue::Rewrite(reason.clone()));
            }
        }
    }
    // Drop sets emptied by a Clear and never refilled.
    let mut kept = Vec::new();
    for (d, c) in out.deletes.into_iter().zip(cards) {
        if d.sources.is_empty() {
            continue;
        }
        let expected = if c.len() == 1 { Some(c[0]) } else { None };
        kept.push(PlannedDelete {
            expected_cardinality: expected,
            ..d
        });
    }
    out.deletes = kept;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dlm_model::table::{PositionSet, PositionSource};

    fn url(s: &str) -> ObjectUrl {
        ObjectUrl::parse(s).unwrap()
    }

    fn mat(ps: &[u64]) -> PositionSource {
        let mut t = roaring::RoaringTreemap::new();
        for p in ps {
            t.insert(*p);
        }
        PositionSource::Materialized(PositionSet(t))
    }

    fn pos(target: &str, ps: &[u64]) -> DeleteChange {
        DeleteChange::Positions {
            target: url(target),
            source: mat(ps),
            cardinality: ps.len() as u64,
        }
    }

    #[test]
    fn groups_per_target() {
        let a = url("s3://b/t/a.parquet");
        let b = url("s3://b/t/b.parquet");
        let rc: HashMap<&ObjectUrl, u64> = [(&a, 100), (&b, 50)].into_iter().collect();
        let p = plan_deletes(
            &[
                pos("s3://b/t/a.parquet", &[1, 2]),
                pos("s3://b/t/b.parquet", &[3]),
                pos("s3a://b/t/a.parquet", &[2, 5]),
            ],
            &rc,
        )
        .unwrap();
        assert_eq!(p.deletes.len(), 2);
        assert_eq!(p.deletes[0].target, a);
        assert_eq!(p.deletes[0].sources.len(), 2);
        assert_eq!(p.deletes[0].expected_cardinality, None, "overlapping sources: unknown");
        assert_eq!(p.deletes[0].target_record_count, 100);
        assert_eq!(p.deletes[1].expected_cardinality, Some(1));
    }

    #[test]
    fn clear_then_positions_replaces() {
        let a = url("s3://b/t/a.parquet");
        let rc: HashMap<&ObjectUrl, u64> = [(&a, 100)].into_iter().collect();
        let p = plan_deletes(
            &[
                pos("s3://b/t/a.parquet", &[1]),
                DeleteChange::Clear { target: a.clone() },
                pos("s3://b/t/a.parquet", &[7, 8]),
            ],
            &rc,
        )
        .unwrap();
        assert!(p.cleared.is_empty());
        assert_eq!(p.deletes.len(), 1);
        assert_eq!(p.deletes[0].expected_cardinality, Some(2));

        let p = plan_deletes(
            &[
                pos("s3://b/t/a.parquet", &[1]),
                DeleteChange::Clear { target: a.clone() },
            ],
            &rc,
        )
        .unwrap();
        assert_eq!(p.cleared, vec![a]);
        assert!(p.deletes.is_empty());
    }

    #[test]
    fn unresolved_position_file_is_fatal_and_equality_refuses() {
        let rc = HashMap::new();
        let pf = DeleteChange::PositionFile {
            file: url("s3://b/t/del.parquet"),
            file_size: 1,
            record_count: 1,
            sequence_number: 1,
            referenced_data_file: None,
        };
        assert!(matches!(plan_deletes(&[pf], &rc), Err(DeleteIssue::Fatal(_))));
        let eq = DeleteChange::Equality {
            file: url("s3://b/t/eq.parquet"),
            file_size: 1,
            record_count: 1,
            equality_ids: vec![],
            sequence_number: 1,
            scope: dlm_model::table::PartitionScope::Global,
        };
        assert!(matches!(plan_deletes(&[eq], &rc), Err(DeleteIssue::Rewrite(_))));
    }

    #[test]
    fn unknown_target_or_too_many_rows_refuses() {
        let a = url("s3://b/t/a.parquet");
        let rc: HashMap<&ObjectUrl, u64> = [(&a, 1)].into_iter().collect();
        assert!(matches!(
            plan_deletes(&[pos("s3://b/t/zzz.parquet", &[0])], &rc),
            Err(DeleteIssue::Refuse(_))
        ));
        assert!(matches!(
            plan_deletes(&[pos("s3://b/t/a.parquet", &[0, 1])], &rc),
            Err(DeleteIssue::Refuse(_))
        ));
    }
}
