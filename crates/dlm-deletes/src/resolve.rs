//! Turn `DeleteChange::PositionFile` into per-target `DeleteChange::Positions`.

use crate::iceberg::{SplitPositionFile, read_position_file};
use dlm_model::ids::ObjectUrl;
use dlm_model::table::{DeleteChange, PositionSource, SourceTable};
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use futures_util::{StreamExt, TryStreamExt};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Position-delete files read concurrently.
const READ_CONCURRENCY: usize = 8;

/// What [`resolve_position_files`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolveReport {
    /// Position files read and split.
    pub files_read: u64,
    /// Position files with a live `referenced_data_file`, kept as a lazy
    /// `IcebergPositionFile` source without reading them.
    pub files_single_target: u64,
    /// Total positions dropped because their target wasn't live.
    pub dropped_positions: u64,
    /// One entry per (commit, delete file, target) that was dropped.
    pub dropped: Vec<DroppedPositions>,
}

/// Positions dropped because they delete nothing in that commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedPositions {
    pub commit: String,
    pub delete_file: ObjectUrl,
    pub target: ObjectUrl,
    pub positions: u64,
    pub reason: DropReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// The target data file isn't live. Iceberg allows deletes against
    /// files no longer live; they delete nothing.
    NotLive,
    /// The live file at that path has a newer data sequence number than the
    /// delete file (a path removed and re-added later): a position delete
    /// applies only to data files whose data sequence number is ≤ its own
    /// (iceberg-rust `delete_file_index.rs` `get_deletes_for_data_file`,
    /// `delete.sequence_number() >= data seq`).
    NewerDataFile { data_sequence: i64, delete_sequence: i64 },
}

/// Rewrite every `PositionFile` change in `table` into
/// `Positions { target, source, cardinality }`, one per live target:
///
/// * a file whose manifest names a single `referenced_data_file` that is
///   live keeps a lazy `IcebergPositionFile` source with `cardinality =
///   record_count` (the writer re-checks it when it materialises);
/// * any other file is read once, split by normalised `file_path` and checked
///   against its `record_count`; each live target gets a `Materialized` set.
///
/// "Live" is the commit's state after its own adds and removes, replayed
/// along parent links from an empty table. Positions for other targets are
/// dropped and counted in the report, and so are positions whose live
/// target has a data sequence number above the delete file's (the
/// sequence-number rule; files without a sequence number, e.g. those in
/// `base_live`, always match).
pub async fn resolve_position_files(storage: &Storage, table: &mut SourceTable) -> Result<ResolveReport> {
    resolve_position_files_from(storage, table, std::iter::empty()).await
}

/// Like [`resolve_position_files`], but commits whose parent is not in
/// `table.commits` (incremental runs) start from `base_live`, the data files
/// already live at the watermark.
pub async fn resolve_position_files_from(
    storage: &Storage,
    table: &mut SourceTable,
    base_live: impl IntoIterator<Item = ObjectUrl>,
) -> Result<ResolveReport> {
    // Live data files with their data sequence numbers.
    let base_live: HashMap<ObjectUrl, Option<i64>> = base_live.into_iter().map(|u| (u, None)).collect();
    let mut report = ResolveReport::default();

    // Pass 1: files that must be read.
    let mut to_read: Vec<(ObjectUrl, u64)> = Vec::new();
    let mut seen = HashSet::new();
    for c in &table.commits {
        for d in &c.deletes {
            if let DeleteChange::PositionFile {
                file,
                referenced_data_file: None,
                record_count,
                ..
            } = d
                && seen.insert(file.clone())
            {
                to_read.push((file.clone(), *record_count));
            }
        }
    }
    let split: HashMap<ObjectUrl, SplitPositionFile> = futures_util::stream::iter(to_read)
        .map(|(file, record_count)| async move {
            let s = read_position_file(storage, &file).await?;
            if s.rows != record_count {
                return Err(DlmError::Invariant(format!(
                    "position delete file {file}: manifest record_count {record_count} but the file holds {} rows",
                    s.rows
                )));
            }
            Ok::<_, DlmError>((file, s))
        })
        .buffer_unordered(READ_CONCURRENCY)
        .try_collect()
        .await?;
    report.files_read = split.len() as u64;

    // Pass 2: replay live state and rewrite.
    let index: HashMap<String, usize> = table
        .commits
        .iter()
        .enumerate()
        .map(|(i, c)| (c.source_id.clone(), i))
        .collect();
    let mut children: HashMap<String, usize> = HashMap::new();
    for c in &table.commits {
        if let Some(p) = &c.parent
            && index.contains_key(p)
        {
            *children.entry(p.clone()).or_default() += 1;
        }
    }
    let mut states: HashMap<String, HashMap<ObjectUrl, Option<i64>>> = HashMap::new();
    for commit in table.commits.iter_mut() {
        let mut live = match commit.parent.as_ref().filter(|p| index.contains_key(*p)) {
            Some(p) => {
                let left = children.get_mut(p).expect("counted above");
                *left -= 1;
                let state = if *left == 0 {
                    states.remove(p)
                } else {
                    states.get(p).cloned()
                };
                state.ok_or_else(|| {
                    DlmError::InvalidSource(format!(
                        "commit {} comes before its parent {p}; commits must be topologically ordered",
                        commit.source_id
                    ))
                })?
            }
            None => base_live.clone(),
        };
        for f in &commit.files_added {
            live.insert(f.key.clone(), f.sequence_number);
        }
        for f in &commit.files_removed {
            live.remove(f);
        }

        let mut out = Vec::with_capacity(commit.deletes.len());
        for d in std::mem::take(&mut commit.deletes) {
            let DeleteChange::PositionFile {
                file,
                file_size,
                record_count,
                referenced_data_file,
                sequence_number,
            } = d
            else {
                out.push(d);
                continue;
            };
            // Why positions for `target` delete nothing, if they don't.
            let blocked = |target: &ObjectUrl| match live.get(target) {
                None => Some(DropReason::NotLive),
                Some(Some(data_seq)) if *data_seq > sequence_number => Some(DropReason::NewerDataFile {
                    data_sequence: *data_seq,
                    delete_sequence: sequence_number,
                }),
                Some(_) => None,
            };
            match referenced_data_file {
                Some(target) => {
                    if let Some(reason) = blocked(&target) {
                        report.dropped_positions += record_count;
                        report.dropped.push(DroppedPositions {
                            commit: commit.source_id.clone(),
                            delete_file: file,
                            target,
                            positions: record_count,
                            reason,
                        });
                    } else {
                        report.files_single_target += 1;
                        out.push(DeleteChange::Positions {
                            target,
                            source: PositionSource::IcebergPositionFile {
                                path: file,
                                file_size,
                                record_count,
                            },
                            cardinality: record_count,
                        });
                    }
                }
                None => {
                    let s = &split[&file];
                    let targets: &BTreeMap<_, _> = &s.targets;
                    for (target, set) in targets {
                        let n = set.0.len();
                        if let Some(reason) = blocked(target) {
                            report.dropped_positions += n;
                            report.dropped.push(DroppedPositions {
                                commit: commit.source_id.clone(),
                                delete_file: file.clone(),
                                target: target.clone(),
                                positions: n,
                                reason,
                            });
                        } else {
                            out.push(DeleteChange::Positions {
                                target: target.clone(),
                                source: PositionSource::Materialized(set.clone()),
                                cardinality: n,
                            });
                        }
                    }
                }
            }
        }
        commit.deletes = out;
        if children.get(&commit.source_id).is_some_and(|n| *n > 0) {
            states.insert(commit.source_id.clone(), live);
        }
    }
    if report.dropped_positions > 0 {
        tracing::info!(
            dropped_positions = report.dropped_positions,
            targets = report.dropped.len(),
            "position deletes against data files that are not live (or newer than the delete) were dropped"
        );
    }
    Ok(report)
}
