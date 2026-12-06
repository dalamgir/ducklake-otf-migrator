//! Per-file column stats from the footer (design answer 11: footer stats are
//! canonical, source stats are a cross-check), with the stats-column cap.

use crate::binding::{Effective, column_id_of};
use crate::columns::{FieldIndex, keeps_bounds, leaves, stats_unskippable};
use dlm_model::footer::{ColumnStats, FileStats, FooterInfo};
use dlm_model::schema::Schema;
use std::collections::{BTreeMap, BTreeSet};

/// Which live leaf columns keep min/max. Decided per table, by top-level
/// column, so it can be written as DuckLake's own `skip_stats_columns` table
/// option (a list of top-level field ids: ducklake_table_entry.cpp
/// ResolveSkippedStatsColumns) and DuckLake's later inserts match.
#[derive(Debug, Default)]
pub(crate) struct StatsPolicy {
    /// Live leaf column ids (every one gets counts).
    pub live_leaves: BTreeSet<i64>,
    /// Live leaf column ids that keep min/max.
    pub bounds: BTreeSet<i64>,
    /// Top-level column ids whose bounds are skipped, in schema order.
    pub skipped_top_level: Vec<i64>,
    pub warnings: Vec<String>,
}

/// Build the policy. A top-level column keeps bounds unless it is named in
/// `skip_names` or its bounded leaves don't fit in the remaining
/// `max_bounded_leaves` budget (columns are taken in schema order; one that
/// doesn't fit is skipped and later, narrower ones may still fit). Partition
/// columns and columns containing GEOMETRY/VARIANT always keep bounds and
/// are counted first, because DuckLake refuses to skip them
/// (ducklake_table_entry.cpp ValidateStatsCanBeSkipped).
pub(crate) fn stats_policy(
    schema: &Schema,
    idx: &FieldIndex<'_>,
    partition_columns: &BTreeSet<i64>,
    max_bounded_leaves: u32,
    skip_names: &[String],
) -> StatsPolicy {
    let mut p = StatsPolicy::default();
    let forced_tops: BTreeSet<i64> = partition_columns
        .iter()
        .filter_map(|c| idx.top_level_of.get(c).copied())
        .collect();
    for name in skip_names {
        if schema.top_level(name).is_none() {
            p.warnings.push(format!(
                "skip_stats_columns names '{name}', which is not a top-level column"
            ));
        }
    }
    let bounded = |f: &dlm_model::schema::Field| leaves(f).into_iter().filter(|l| keeps_bounds(&l.ty)).count();
    let mut budget = max_bounded_leaves as usize;
    let mut keep: BTreeSet<i64> = BTreeSet::new();
    for top in &schema.fields {
        if forced_tops.contains(&top.id.0) || stats_unskippable(top) {
            if skip_names.contains(&top.name) {
                p.warnings.push(format!(
                    "skip_stats_columns names '{}', but DuckLake can't skip stats for a partition or \
                     GEOMETRY/VARIANT column; it keeps them",
                    top.name
                ));
            }
            budget = budget.saturating_sub(bounded(top));
            keep.insert(top.id.0);
        }
    }
    let mut capped = Vec::new();
    for top in &schema.fields {
        if keep.contains(&top.id.0) {
            continue;
        }
        let n = bounded(top);
        if n == 0 {
            // Nothing to skip: counts only anyway.
            keep.insert(top.id.0);
            continue;
        }
        if skip_names.contains(&top.name) {
            p.skipped_top_level.push(top.id.0);
        } else if n <= budget {
            budget -= n;
            keep.insert(top.id.0);
        } else {
            p.skipped_top_level.push(top.id.0);
            capped.push(top.name.clone());
        }
    }
    if !capped.is_empty() {
        p.warnings.push(format!(
            "{} column(s) past max_stats_columns_per_file={} get count-only stats: {}",
            capped.len(),
            max_bounded_leaves,
            capped.join(", ")
        ));
    }
    for top in &schema.fields {
        for leaf in leaves(top) {
            p.live_leaves.insert(leaf.id.0);
            if keep.contains(&top.id.0) && keeps_bounds(&leaf.ty) {
                p.bounds.insert(leaf.id.0);
            }
        }
    }
    p
}

/// Map every footer column to a live leaf column and keep min/max only
/// where the policy says so. Returns the stats as the footer gave them
/// (uncapped, for the cross-check) and the capped ones for the plan.
pub(crate) fn file_stats(
    footer: &FooterInfo,
    binding: Effective<'_>,
    idx: &FieldIndex<'_>,
    policy: &StatsPolicy,
) -> (BTreeMap<i64, ColumnStats>, BTreeMap<i64, ColumnStats>) {
    let mut raw = BTreeMap::new();
    let mut capped = BTreeMap::new();
    for col in &footer.columns {
        let Some(id) = column_id_of(col, binding, idx) else {
            continue;
        };
        if !policy.live_leaves.contains(&id) || raw.contains_key(&id) {
            continue;
        }
        raw.insert(id, col.stats.clone());
        let mut s = col.stats.clone();
        if !policy.bounds.contains(&id) {
            s.min = None;
            s.max = None;
            s.min_is_exact = None;
            s.max_is_exact = None;
        }
        capped.insert(id, s);
    }
    (raw, capped)
}

/// Compare footer stats with the source's own stats. Returns the columns
/// that disagree (counts differ, or exact bounds differ).
pub(crate) fn disagreements(footer: &BTreeMap<i64, ColumnStats>, source: &FileStats) -> Vec<String> {
    let mut out = Vec::new();
    for (fid, s) in &source.columns {
        let Some(f) = footer.get(&fid.0) else { continue };
        let mut what = Vec::new();
        if let (Some(a), Some(b)) = (s.null_count, f.null_count) {
            if a != b {
                what.push(format!("null_count source {a} footer {b}"));
            }
        }
        if let (Some(a), Some(b)) = (s.value_count, f.value_count) {
            if a != b {
                what.push(format!("value_count source {a} footer {b}"));
            }
        }
        let exact = |src: Option<bool>, foot: Option<bool>| src == Some(true) && foot != Some(false);
        if let (true, Some(a), Some(b)) = (exact(s.min_is_exact, f.min_is_exact), &s.min, &f.min) {
            if a != b {
                what.push(format!("min source {a:?} footer {b:?}"));
            }
        }
        if let (true, Some(a), Some(b)) = (exact(s.max_is_exact, f.max_is_exact), &s.max, &f.max) {
            if a != b {
                what.push(format!("max source {a:?} footer {b:?}"));
            }
        }
        if !what.is_empty() {
            out.push(format!("column {}: {}", fid.0, what.join(", ")));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::*;
    use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, SchemaId};
    use dlm_model::value::Value;

    fn wide_schema(n: i64) -> Schema {
        Schema {
            id: SchemaId(0),
            fields: (1..=n)
                .map(|i| Field::new(i, format!("c{i}"), DataType::Int64, true))
                .collect(),
            id_source: FieldIdSource::Native,
        }
    }

    #[test]
    fn caps_bounded_columns_and_honours_skip_list() {
        let mut t = simple_table("t");
        let s = wide_schema(6);
        t.schemas.insert(SchemaId(0), s.clone());
        let idx = FieldIndex::build(&t);
        let p = stats_policy(&s, &idx, &BTreeSet::new(), 3, &["c2".to_string(), "zz".to_string()]);
        assert_eq!(p.bounds, [1, 3, 4].into_iter().collect());
        assert_eq!(p.skipped_top_level, vec![2, 5, 6]);
        assert_eq!(p.live_leaves.len(), 6);
        assert!(p.warnings.iter().any(|w| w.contains("'zz'")));
        assert!(p.warnings.iter().any(|w| w.contains("c5, c6")));
    }

    #[test]
    fn partition_columns_always_keep_bounds() {
        let mut t = simple_table("t");
        let s = wide_schema(4);
        t.schemas.insert(SchemaId(0), s.clone());
        let idx = FieldIndex::build(&t);
        let p = stats_policy(&s, &idx, &[4].into_iter().collect(), 2, &["c4".to_string()]);
        assert_eq!(p.bounds, [1, 4].into_iter().collect());
        assert_eq!(p.skipped_top_level, vec![2, 3]);
        assert!(p.warnings.iter().any(|w| w.contains("can't skip")));
    }

    #[test]
    fn binary_columns_keep_counts_only_but_are_not_skipped() {
        let mut t = simple_table("t");
        let s = Schema {
            id: SchemaId(0),
            fields: vec![
                Field::new(1, "b", DataType::Binary, true),
                Field::new(2, "i", DataType::Int32, true),
            ],
            id_source: FieldIdSource::Native,
        };
        t.schemas.insert(SchemaId(0), s.clone());
        let idx = FieldIndex::build(&t);
        let p = stats_policy(&s, &idx, &BTreeSet::new(), 32, &[]);
        assert_eq!(p.bounds, [2].into_iter().collect());
        assert!(p.skipped_top_level.is_empty());

        let f = data_file("s3://b/t/data/a.parquet", 10);
        let mut footer = footer_for(&f, true);
        footer.columns = vec![
            footer_col_stats(
                vec!["b".into()],
                Some(1),
                0,
                Value::Binary(vec![0]),
                Value::Binary(vec![9]),
            ),
            footer_col_stats(vec!["i".into()], Some(2), 0, Value::Int(1), Value::Int(9)),
            footer_col_stats(vec!["gone".into()], Some(99), 0, Value::Int(1), Value::Int(9)),
        ];
        let (raw, capped) = file_stats(&footer, Effective::FieldIds, &idx, &p);
        assert_eq!(raw.len(), 2, "dropped field 99 has no live column");
        assert!(capped[&1].min.is_none());
        assert_eq!(capped[&1].null_count, Some(0));
        assert_eq!(capped[&2].max, Some(Value::Int(9)));
    }

    #[test]
    fn nested_leaves_get_stats_on_child_columns() {
        let t = nested_table();
        let idx = FieldIndex::build(&t);
        let p = stats_policy(t.schema(), &idx, &BTreeSet::new(), 32, &[]);
        let f = data_file("s3://b/t/data/a.parquet", 10);
        let mut footer = footer_for(&f, false);
        footer.columns = vec![
            footer_col_stats(
                path(&["tags", "list", "element"]),
                None,
                0,
                Value::Int(1),
                Value::Int(2),
            ),
            footer_col_stats(
                path(&["m", "key_value", "key"]),
                None,
                0,
                Value::String("a".into()),
                Value::String("z".into()),
            ),
            footer_col_stats(
                path(&["pts", "list", "element", "px"]),
                None,
                1,
                Value::Float64(0.0),
                Value::Float64(1.0),
            ),
        ];
        let map = nested_name_map();
        let (_, capped) = file_stats(&footer, Effective::ByName(&map), &idx, &p);
        assert_eq!(capped.keys().copied().collect::<Vec<_>>(), vec![5, 7, 11]);
    }

    #[test]
    fn disagreement_detection() {
        let mut footer = BTreeMap::new();
        footer.insert(
            1,
            ColumnStats {
                null_count: Some(3),
                value_count: Some(10),
                ..Default::default()
            },
        );
        let mut src = FileStats::default();
        src.columns.insert(
            FieldId(1),
            ColumnStats {
                null_count: Some(3),
                value_count: Some(10),
                ..Default::default()
            },
        );
        assert!(disagreements(&footer, &src).is_empty());
        src.columns.get_mut(&FieldId(1)).unwrap().null_count = Some(5);
        let d = disagreements(&footer, &src);
        assert_eq!(d.len(), 1);
        assert!(d[0].contains("null_count"));
    }

    fn path(p: &[&str]) -> Vec<String> {
        p.iter().map(|s| s.to_string()).collect()
    }
}
