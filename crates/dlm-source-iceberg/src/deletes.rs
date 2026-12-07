//! Which delete files are live in a snapshot, and how each becomes a
//! [`DeleteChange`]. The applicability rules follow iceberg-rust's
//! delete_file_index.rs (and the spec's "Scan Planning"):
//!
//! * A deletion vector (Puffin, v3) applies to exactly its
//!   `referenced_data_file`; its data sequence number must be >= the data
//!   file's, and a data file has at most one DV. When a data file has a DV,
//!   position-delete files are ignored for it (the DV already merges them).
//! * A position-delete file applies to data files with data seq <= its seq:
//!   to its referenced file when it has one (manifest field, or equal
//!   `file_path` bounds), else to every data file of the same spec and partition.
//! * An equality-delete file applies to data files with data seq < its seq:
//!   every file when its partition tuple is empty (global), else files of the
//!   same spec and partition.
//!
//! A live delete file that applies to no live data file is dropped (and
//! counted) rather than emitted.

use crate::entry::{Content, Entry, Status};
use dlm_model::ids::ObjectUrl;
use dlm_model::schema::FieldId;
use dlm_model::table::{DeleteChange, PartitionScope, PositionSource, SpecId};
use dlm_model::{DlmError, Result};
use iceberg::spec::{DataFileFormat, Struct};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Default)]
pub struct LiveState {
    /// Live data files (EXISTING or ADDED), in manifest order.
    pub data: Vec<Entry>,
    pub deletes: Vec<DeleteChange>,
    /// Live delete files that apply to no live data file.
    pub dangling_deletes: Vec<ObjectUrl>,
    pub equality_files: usize,
    pub position_files: usize,
    pub deletion_vectors: usize,
}

/// The DeleteChange for one delete entry, without applicability checks
/// (history replay emits what a snapshot added).
pub fn delete_change(e: &Entry) -> Result<DeleteChange> {
    match e.content {
        Content::Data => Err(DlmError::InvalidSource(format!(
            "{} is a data file, not a delete",
            e.key
        ))),
        Content::PositionDeletes if e.format == DataFileFormat::Puffin => {
            let (Some(target), Some(offset), Some(length)) = (&e.referenced, e.content_offset, e.content_size) else {
                return Err(DlmError::InvalidSource(format!(
                    "deletion vector {} lacks referenced_data_file, content_offset or content_size_in_bytes",
                    e.key
                )));
            };
            if offset < 0 || length < 0 {
                return Err(DlmError::InvalidSource(format!(
                    "deletion vector {} has a negative offset or length",
                    e.key
                )));
            }
            Ok(DeleteChange::Positions {
                target: target.clone(),
                source: PositionSource::IcebergDv {
                    puffin: e.key.clone(),
                    offset: offset as u64,
                    length: length as u64,
                },
                cardinality: e.record_count,
            })
        }
        Content::PositionDeletes => Ok(DeleteChange::PositionFile {
            file: e.key.clone(),
            file_size: e.file_size,
            record_count: e.record_count,
            sequence_number: e.seq,
            referenced_data_file: e.referenced.clone(),
        }),
        Content::EqualityDeletes => Ok(DeleteChange::Equality {
            file: e.key.clone(),
            file_size: e.file_size,
            record_count: e.record_count,
            equality_ids: e.equality_ids.iter().map(|i| FieldId(*i as i64)).collect(),
            sequence_number: e.seq,
            scope: if e.partition.fields().is_empty() {
                PartitionScope::Global
            } else {
                PartitionScope::Partition {
                    spec: SpecId(e.spec_id as i64),
                    values: e.partition_values.clone(),
                }
            },
        }),
    }
}

struct DataInfo {
    seq: i64,
    spec_id: i32,
    partition: Struct,
}

/// Split a snapshot's entries (data and delete manifests together) into the
/// live data files and the delete changes that apply to them.
pub fn live_state(entries: impl IntoIterator<Item = Entry>) -> Result<LiveState> {
    let mut st = LiveState::default();
    let mut delete_entries = Vec::new();
    for e in entries {
        if e.status == Status::Deleted {
            continue;
        }
        match e.content {
            Content::Data => st.data.push(e),
            _ => delete_entries.push(e),
        }
    }

    let mut by_key: HashMap<&ObjectUrl, DataInfo> = HashMap::with_capacity(st.data.len());
    for d in &st.data {
        let prev = by_key.insert(
            &d.key,
            DataInfo {
                seq: d.seq,
                spec_id: d.spec_id,
                partition: d.partition.clone(),
            },
        );
        if prev.is_some() {
            return Err(DlmError::InvalidSource(format!(
                "data file {} is live twice in one snapshot",
                d.key
            )));
        }
    }

    // Pass 1: deletion vectors.
    let mut dv_targets: HashSet<ObjectUrl> = HashSet::new();
    let mut out: Vec<(usize, DeleteChange)> = Vec::new();
    for (i, e) in delete_entries.iter().enumerate() {
        if !(e.content == Content::PositionDeletes && e.format == DataFileFormat::Puffin) {
            continue;
        }
        let change = delete_change(e)?;
        let target = e.referenced.as_ref().expect("checked by delete_change");
        let Some(d) = by_key.get(target) else {
            st.dangling_deletes.push(e.key.clone());
            continue;
        };
        if d.spec_id != e.spec_id || d.partition != e.partition {
            return Err(DlmError::InvalidSource(format!(
                "deletion vector {} references {target} but its partition (spec {}) differs from the data file's (spec {})",
                e.key, e.spec_id, d.spec_id
            )));
        }
        if e.seq < d.seq {
            return Err(DlmError::InvalidSource(format!(
                "deletion vector {} has data sequence number {} < data file {target}'s {}",
                e.key, e.seq, d.seq
            )));
        }
        if !dv_targets.insert(target.clone()) {
            return Err(DlmError::InvalidSource(format!(
                "found multiple deletion vectors for data file {target}"
            )));
        }
        st.deletion_vectors += 1;
        out.push((i, change));
    }

    // Data files grouped by (spec, partition) for partition-scoped deletes:
    // (data seq, has a DV).
    let mut by_partition: HashMap<(i32, &Struct), Vec<(i64, bool)>> = HashMap::new();
    let mut min_seq_all = i64::MAX;
    for d in &st.data {
        by_partition
            .entry((d.spec_id, &d.partition))
            .or_default()
            .push((d.seq, dv_targets.contains(&d.key)));
        min_seq_all = min_seq_all.min(d.seq);
    }

    // Pass 2: position files and equality deletes.
    for (i, e) in delete_entries.iter().enumerate() {
        let applies = match e.content {
            Content::PositionDeletes if e.format == DataFileFormat::Puffin => continue,
            Content::PositionDeletes => match &e.referenced {
                Some(t) => by_key.get(t).is_some_and(|d| d.seq <= e.seq) && !dv_targets.contains(t),
                None => by_partition
                    .get(&(e.spec_id, &e.partition))
                    .is_some_and(|v| v.iter().any(|(s, has_dv)| !has_dv && *s <= e.seq)),
            },
            Content::EqualityDeletes => {
                if e.partition.fields().is_empty() {
                    min_seq_all < e.seq
                } else {
                    by_partition
                        .get(&(e.spec_id, &e.partition))
                        .is_some_and(|v| v.iter().any(|(s, _)| *s < e.seq))
                }
            }
            Content::Data => unreachable!(),
        };
        if !applies {
            st.dangling_deletes.push(e.key.clone());
            continue;
        }
        match e.content {
            Content::EqualityDeletes => st.equality_files += 1,
            _ => st.position_files += 1,
        }
        out.push((i, delete_change(e)?));
    }
    out.sort_by_key(|(i, _)| *i);
    st.deletes = out.into_iter().map(|(_, c)| c).collect();
    Ok(st)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dlm_model::footer::FileStats;
    use dlm_model::value::Value;
    use iceberg::spec::Literal;

    fn url(s: &str) -> ObjectUrl {
        ObjectUrl::parse(&format!("s3://b/t/{s}")).unwrap()
    }

    fn part(v: Option<i32>) -> Struct {
        match v {
            None => Struct::empty(),
            Some(v) => Struct::from_iter([Some(Literal::int(v))]),
        }
    }

    fn entry(content: Content, key: &str, seq: i64, p: Option<i32>) -> Entry {
        Entry {
            status: Status::Added,
            snapshot_id: 1,
            content,
            key: url(key),
            format: DataFileFormat::Parquet,
            file_size: 10,
            record_count: 2,
            spec_id: 0,
            partition_values: p.map(|v| vec![Value::Int(v as i64)]).unwrap_or_default(),
            partition: part(p),
            seq,
            referenced: None,
            content_offset: None,
            content_size: None,
            equality_ids: vec![],
            stats: FileStats::default(),
            first_row_id: None,
        }
    }

    fn data(key: &str, seq: i64, p: Option<i32>) -> Entry {
        entry(Content::Data, key, seq, p)
    }

    fn pos(key: &str, seq: i64, p: Option<i32>, target: Option<&str>) -> Entry {
        let mut e = entry(Content::PositionDeletes, key, seq, p);
        e.referenced = target.map(url);
        e
    }

    fn dv(key: &str, seq: i64, p: Option<i32>, target: &str, off: i64, len: i64) -> Entry {
        let mut e = pos(key, seq, p, Some(target));
        e.format = DataFileFormat::Puffin;
        e.content_offset = Some(off);
        e.content_size = Some(len);
        e
    }

    fn eq(key: &str, seq: i64, p: Option<i32>) -> Entry {
        let mut e = entry(Content::EqualityDeletes, key, seq, p);
        e.equality_ids = vec![1];
        e
    }

    fn files(st: &LiveState) -> Vec<String> {
        st.deletes
            .iter()
            .map(|d| match d {
                DeleteChange::Positions {
                    source: PositionSource::IcebergDv { puffin, .. },
                    ..
                } => puffin.to_string(),
                DeleteChange::PositionFile { file, .. } | DeleteChange::Equality { file, .. } => file.to_string(),
                _ => unreachable!(),
            })
            .map(|s| s.trim_start_matches("s3://b/t/").to_string())
            .collect()
    }

    #[test]
    fn position_deletes_apply_by_sequence_and_partition() {
        let mut deleted = data("gone.parquet", 1, Some(1));
        deleted.status = Status::Deleted;
        let st = live_state(vec![
            data("a.parquet", 2, Some(1)),
            data("b.parquet", 5, Some(2)),
            deleted,
            // partition 1, seq 3 >= a's 2: applies
            pos("p1.parquet", 3, Some(1), None),
            // partition 2, seq 4 < b's 5: dangling
            pos("p2.parquet", 4, Some(2), None),
            // referenced file a, seq 2 == 2: applies
            pos("p3.parquet", 2, Some(1), Some("a.parquet")),
            // references a file that isn't live
            pos("p4.parquet", 9, Some(1), Some("gone.parquet")),
        ])
        .unwrap();
        assert_eq!(st.data.len(), 2);
        assert_eq!(files(&st), vec!["p1.parquet", "p3.parquet"]);
        assert_eq!(st.dangling_deletes.len(), 2);
        let DeleteChange::PositionFile {
            referenced_data_file,
            sequence_number,
            ..
        } = &st.deletes[1]
        else {
            panic!()
        };
        assert_eq!(referenced_data_file.as_ref(), Some(&url("a.parquet")));
        assert_eq!(*sequence_number, 2);
    }

    #[test]
    fn spec_id_must_match_for_partition_scoped_deletes() {
        let mut p = pos("p.parquet", 9, Some(1), None);
        p.spec_id = 1;
        let st = live_state(vec![data("a.parquet", 1, Some(1)), p]).unwrap();
        assert!(st.deletes.is_empty());
    }

    #[test]
    fn deletion_vectors_supersede_position_files() {
        let st = live_state(vec![
            data("a.parquet", 1, None),
            data("b.parquet", 1, None),
            pos("old-a.parquet", 2, None, Some("a.parquet")),
            dv("dv.puffin", 3, None, "a.parquet", 4, 40),
            dv("dv.puffin", 3, None, "b.parquet", 44, 30),
            // unpartitioned position file: still applies to nothing without a DV? both have DVs
            pos("old-all.parquet", 2, None, None),
        ])
        .unwrap();
        assert_eq!(files(&st), vec!["dv.puffin", "dv.puffin"]);
        let DeleteChange::Positions {
            target,
            source,
            cardinality,
        } = &st.deletes[1]
        else {
            panic!()
        };
        assert_eq!(target, &url("b.parquet"));
        assert_eq!(*cardinality, 2);
        assert_eq!(
            source,
            &PositionSource::IcebergDv {
                puffin: url("dv.puffin"),
                offset: 44,
                length: 30
            }
        );
        assert_eq!(st.deletion_vectors, 2);
        assert_eq!(st.dangling_deletes.len(), 2);
    }

    #[test]
    fn invalid_deletion_vectors_are_refused() {
        // two DVs for one data file
        assert!(
            live_state(vec![
                data("a.parquet", 1, None),
                dv("d1.puffin", 2, None, "a.parquet", 4, 4),
                dv("d2.puffin", 2, None, "a.parquet", 4, 4),
            ])
            .is_err()
        );
        // DV older than its data file
        assert!(
            live_state(vec![
                data("a.parquet", 5, None),
                dv("d.puffin", 2, None, "a.parquet", 4, 4)
            ])
            .is_err()
        );
        // DV without offset
        let mut bad = dv("d.puffin", 2, None, "a.parquet", 4, 4);
        bad.content_offset = None;
        assert!(live_state(vec![data("a.parquet", 1, None), bad]).is_err());
    }

    #[test]
    fn equality_deletes_apply_to_strictly_older_data() {
        let st = live_state(vec![
            data("a.parquet", 3, Some(1)),
            data("b.parquet", 1, Some(2)),
            eq("e-same-seq.parquet", 3, Some(1)),
            eq("e-newer.parquet", 4, Some(1)),
            eq("e-p2.parquet", 2, Some(2)),
        ])
        .unwrap();
        assert_eq!(files(&st), vec!["e-newer.parquet", "e-p2.parquet"]);
        assert_eq!(st.equality_files, 2);
        let DeleteChange::Equality {
            scope, equality_ids, ..
        } = &st.deletes[0]
        else {
            panic!()
        };
        assert_eq!(equality_ids, &vec![FieldId(1)]);
        assert_eq!(
            scope,
            &PartitionScope::Partition {
                spec: SpecId(0),
                values: vec![Value::Int(1)]
            }
        );

        let st = live_state(vec![data("a.parquet", 3, None), eq("g.parquet", 4, None)]).unwrap();
        assert!(matches!(
            &st.deletes[0],
            DeleteChange::Equality {
                scope: PartitionScope::Global,
                ..
            }
        ));
    }
}
