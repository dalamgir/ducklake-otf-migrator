//! Partition spec reduction (design answer 9).
//!
//! DuckLake stores identity, year/month/day/hour and (when the target says
//! so) bucket transforms (ducklake_partition_data.hpp DuckLakeTransformType).
//! Truncate, void and unknown transforms are dropped from the spec and the
//! files rely on min/max stats for pruning instead. iceberg_to_ducklake.cpp
//! DuckLakePartitionColumn threw on any of them, and AddTable assumed spec
//! ids only grow (`manifest.partition_spec_id > current_partition_spec_id`);
//! here every spec is handled by id in any order.

use dlm_model::plan::{PlannedPartitionField, PlannedPartitionSpec, TargetFeatures};
use dlm_model::table::{SourceTable, SpecId, Transform};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
pub(crate) struct ReducedSpecs {
    pub specs: Vec<PlannedPartitionSpec>,
    /// Source spec -> index in `specs`, `None` when the reduced spec has no
    /// fields (files register unpartitioned).
    pub index_of: BTreeMap<SpecId, Option<u32>>,
    /// Column ids DuckLake partitions on (in any kept spec).
    pub partition_columns: BTreeSet<i64>,
    pub warnings: Vec<String>,
}

pub(crate) fn target_supports(t: &Transform, features: &TargetFeatures) -> bool {
    match t {
        Transform::Truncate(_) | Transform::Void | Transform::Unknown(_) => false,
        Transform::Bucket(_) => features
            .partition_transforms
            .iter()
            .any(|x| matches!(x, Transform::Bucket(_))),
        other => features.partition_transforms.contains(other),
    }
}

fn transform_name(t: &Transform) -> String {
    match t {
        Transform::Identity => "identity".into(),
        Transform::Year => "year".into(),
        Transform::Month => "month".into(),
        Transform::Day => "day".into(),
        Transform::Hour => "hour".into(),
        Transform::Bucket(n) => format!("bucket[{n}]"),
        Transform::Truncate(n) => format!("truncate[{n}]"),
        Transform::Void => "void".into(),
        Transform::Unknown(s) => format!("unknown transform '{s}'"),
    }
}

/// Reduce every spec in `used` plus the table's default spec. Planned specs
/// are ordered by source spec id with the default spec moved last: the
/// writer makes the last entry the table's current spec. If the default
/// spec reduces to no fields while older specs remain, an empty spec is
/// appended last so the writer ends the older ones (the table is currently
/// unpartitioned).
///
/// Fails (with a refuse reason) when a used spec id is unknown.
pub(crate) fn reduce_specs(
    table: &SourceTable,
    used: &BTreeSet<SpecId>,
    live_ids: &BTreeSet<i64>,
    features: &TargetFeatures,
) -> Result<ReducedSpecs, String> {
    let mut out = ReducedSpecs::default();
    for id in used {
        if !table.specs.contains_key(id) {
            return Err(format!(
                "data files reference partition spec {} which the table does not define",
                id.0
            ));
        }
    }
    let mut order: Vec<SpecId> = used.iter().copied().filter(|s| *s != table.default_spec).collect();
    let default_known = table.specs.contains_key(&table.default_spec);
    if default_known {
        order.push(table.default_spec);
    }
    for (pos, sid) in order.iter().enumerate() {
        let spec = &table.specs[sid];
        let is_default = default_known && pos == order.len() - 1;
        let mut fields = Vec::new();
        for (source_position, f) in spec.fields.iter().enumerate() {
            let col = f.source_field.0;
            let reason = if !target_supports(&f.transform, features) {
                Some(match f.transform {
                    Transform::Void => None,
                    _ => Some(format!("DuckLake can't store {}", transform_name(&f.transform))),
                })
            } else if !live_ids.contains(&col) {
                Some(Some(format!("its source column {col} is not live")))
            } else {
                None
            };
            match reason {
                None => {
                    fields.push(PlannedPartitionField {
                        key_index: fields.len() as u32,
                        column_id: col,
                        transform: f.transform.clone(),
                        source_position: source_position as u32,
                    });
                    out.partition_columns.insert(col);
                }
                // Void fields carry no information; dropping them is silent.
                Some(None) => {}
                Some(Some(why)) => out.warnings.push(format!(
                    "partition field '{}' ({}) of spec {} dropped: {why}; files keep min/max stats for pruning",
                    f.name,
                    transform_name(&f.transform),
                    sid.0
                )),
            }
        }
        if fields.is_empty() {
            out.index_of.insert(*sid, None);
            if is_default && !out.specs.is_empty() {
                out.specs.push(PlannedPartitionSpec {
                    index: out.specs.len() as u32,
                    source_spec: *sid,
                    fields,
                });
            }
            continue;
        }
        let index = out.specs.len() as u32;
        out.specs.push(PlannedPartitionSpec {
            index,
            source_spec: *sid,
            fields,
        });
        out.index_of.insert(*sid, Some(index));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::*;
    use dlm_model::table::{PartitionField, PartitionSpec};

    fn pf(src: i64, pid: i64, name: &str, t: Transform) -> PartitionField {
        PartitionField {
            source_field: dlm_model::schema::FieldId(src),
            partition_field_id: pid,
            name: name.into(),
            transform: t,
        }
    }

    #[test]
    fn drops_truncate_and_void_and_maps_source_positions() {
        let mut t = simple_table("t");
        t.specs.insert(
            SpecId(0),
            PartitionSpec {
                id: SpecId(0),
                fields: vec![
                    pf(2, 1000, "name_trunc", Transform::Truncate(4)),
                    pf(1, 1001, "id_void", Transform::Void),
                    pf(1, 1002, "id", Transform::Identity),
                ],
            },
        );
        t.default_spec = SpecId(0);
        let live = [1, 2].into_iter().collect();
        let r = reduce_specs(&t, &[SpecId(0)].into_iter().collect(), &live, &features()).unwrap();
        assert_eq!(r.specs.len(), 1);
        let f = &r.specs[0].fields;
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].key_index, 0);
        assert_eq!(f[0].source_position, 2);
        assert_eq!(f[0].column_id, 1);
        assert_eq!(r.warnings.len(), 1, "{:?}", r.warnings);
        assert!(r.warnings[0].contains("truncate[4]"));
    }

    #[test]
    fn bucket_depends_on_target_features() {
        let mut t = simple_table("t");
        t.specs.insert(
            SpecId(0),
            PartitionSpec {
                id: SpecId(0),
                fields: vec![pf(1, 1000, "b", Transform::Bucket(16))],
            },
        );
        let live = [1, 2].into_iter().collect();
        let used = [SpecId(0)].into_iter().collect();
        let mut feats = features();
        let r = reduce_specs(&t, &used, &live, &feats).unwrap();
        assert_eq!(r.index_of[&SpecId(0)], Some(0));
        feats
            .partition_transforms
            .retain(|t| !matches!(t, Transform::Bucket(_)));
        let r = reduce_specs(&t, &used, &live, &feats).unwrap();
        assert_eq!(r.index_of[&SpecId(0)], None);
        assert!(r.specs.is_empty());
        assert!(r.warnings[0].contains("bucket[16]"));
    }

    /// Regression: iceberg_to_ducklake assumed spec ids only grow.
    #[test]
    fn spec_ids_in_arbitrary_order() {
        let mut t = simple_table("t");
        t.specs.insert(
            SpecId(2),
            PartitionSpec {
                id: SpecId(2),
                fields: vec![pf(1, 1000, "id", Transform::Identity)],
            },
        );
        t.specs.insert(
            SpecId(0),
            PartitionSpec {
                id: SpecId(0),
                fields: vec![pf(2, 1001, "name", Transform::Identity)],
            },
        );
        // The current spec is 0, the older one 2.
        t.default_spec = SpecId(0);
        let live = [1, 2].into_iter().collect();
        let used = [SpecId(2), SpecId(0)].into_iter().collect();
        let r = reduce_specs(&t, &used, &live, &features()).unwrap();
        assert_eq!(r.specs.len(), 2);
        assert_eq!(r.specs[0].source_spec, SpecId(2));
        assert_eq!(r.specs[1].source_spec, SpecId(0), "default spec is last (current)");
        assert_eq!(r.index_of[&SpecId(2)], Some(0));
        assert_eq!(r.index_of[&SpecId(0)], Some(1));
        assert_eq!(r.specs[0].fields[0].column_id, 1);
        assert_eq!(r.specs[1].fields[0].column_id, 2);
    }

    #[test]
    fn unpartitioned_default_after_partitioned_spec() {
        let mut t = simple_table("t");
        t.specs.insert(
            SpecId(1),
            PartitionSpec {
                id: SpecId(1),
                fields: vec![pf(1, 1000, "id", Transform::Identity)],
            },
        );
        t.specs.insert(SpecId(3), PartitionSpec::unpartitioned(3));
        t.default_spec = SpecId(3);
        let live = [1, 2].into_iter().collect();
        let used = [SpecId(1), SpecId(3)].into_iter().collect();
        let r = reduce_specs(&t, &used, &live, &features()).unwrap();
        assert_eq!(r.specs.len(), 2);
        assert!(r.specs[1].fields.is_empty());
        assert_eq!(r.index_of[&SpecId(3)], None);
    }

    #[test]
    fn unknown_spec_is_refused() {
        let t = simple_table("t");
        let live = [1, 2].into_iter().collect();
        assert!(reduce_specs(&t, &[SpecId(9)].into_iter().collect(), &live, &features()).is_err());
    }

    #[test]
    fn partition_on_dropped_column_is_dropped() {
        let mut t = simple_table("t");
        t.specs.insert(
            SpecId(0),
            PartitionSpec {
                id: SpecId(0),
                fields: vec![pf(7, 1000, "gone", Transform::Day)],
            },
        );
        let live = [1, 2].into_iter().collect();
        let r = reduce_specs(&t, &[SpecId(0)].into_iter().collect(), &live, &features()).unwrap();
        assert_eq!(r.index_of[&SpecId(0)], None);
        assert!(r.warnings[0].contains("not live"));
    }
}
