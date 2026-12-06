//! History policies (`full`, `last:n`, `since:t`, `squash:<interval>`): a
//! table's kept source commits become timeline entries (design: "History
//! policy, tags and branches").
//!
//! The commits are replayed in source order against a running table state
//! (live data files and, per data file, the delete sources applied so far).
//! Commits are grouped into windows; each window closes into one entry that
//! carries the difference between the state at its start and at its end:
//!
//! * the first window is the base state: `create_table`, every file live at
//!   its end, every delete set;
//! * later windows: files added, files ended, and for every data file whose
//!   delete set changed a new *cumulative* [`PlannedDelete`] (the union of
//!   every delete source applied to that file so far, because a DuckLake
//!   delete file always holds the whole set for its data file and each change
//!   ends the previous one: design "Delete handling"), or a clear when the set
//!   became empty (Delta DV removed).
//!
//! Windows: `full`, `last:n` and `since:t` close a window after every commit
//! (the reader already chose the commits; if it gave more, the extra prefix
//! is folded into the base). `squash:<interval>` closes a window when the
//! next commit falls in another interval; a window holding only compaction
//! commits (Delta `dataChange=false`, Iceberg `replace`) folds into the
//! previous one, so compactions never cost a snapshot.
//!
//! A window that would end and re-add the same path (Delta RESTORE of a
//! removed file) is split before that commit: DuckLake can't end and begin
//! the same file row in one change.

use crate::deletes::DeleteIssue;
use dlm_model::DlmError;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::plan::PlannedDelete;
use dlm_model::reader::HistoryPolicy;
use dlm_model::schema::SchemaId;
use dlm_model::table::{Commit, DataFile, DeleteChange, OpKind, PositionSource};
use std::collections::{HashMap, HashSet};
use std::ops::Range;

/// One timeline entry of a table: the change from the previous entry's end
/// state to this one's.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub committed_at: TimestampMicros,
    /// Source commits folded into this entry, in order. The last one is the
    /// state this entry ends in (the time-travel mapping).
    pub source_ids: Vec<String>,
    /// Schema of the last folded commit.
    pub schema: SchemaId,
    pub added: Vec<DataFile>,
    pub ended: Vec<ObjectUrl>,
    pub deletes: Vec<PlannedDelete>,
    pub cleared: Vec<ObjectUrl>,
}

impl Entry {
    pub fn source_id(&self) -> &str {
        self.source_ids.last().map(String::as_str).unwrap_or("")
    }
}

#[derive(Debug, Default)]
pub(crate) struct HistoryOutcome {
    pub entries: Vec<Entry>,
    pub notes: Vec<String>,
}

type DeleteSources = Vec<(PositionSource, u64)>;

#[derive(Default)]
struct State {
    live: HashMap<ObjectUrl, DataFile>,
    dels: HashMap<ObjectUrl, DeleteSources>,
}

/// What one open window has done so far.
#[derive(Default)]
struct Window {
    added: Vec<ObjectUrl>,
    added_set: HashSet<ObjectUrl>,
    ended: Vec<ObjectUrl>,
    ended_set: HashSet<ObjectUrl>,
    /// Delete sources at window start of each pre-existing file touched.
    start_dels: HashMap<ObjectUrl, DeleteSources>,
    touched: Vec<ObjectUrl>,
    source_ids: Vec<String>,
    last_ts: Option<TimestampMicros>,
    last_data_ts: Option<TimestampMicros>,
    schema: Option<SchemaId>,
}

impl Window {
    fn is_empty(&self) -> bool {
        self.source_ids.is_empty()
    }

    fn touch(&mut self, key: &ObjectUrl, state: &State) {
        if self.added_set.contains(key) || self.start_dels.contains_key(key) {
            return;
        }
        self.start_dels
            .insert(key.clone(), state.dels.get(key).cloned().unwrap_or_default());
        self.touched.push(key.clone());
    }

    fn close(self, state: &State, squash: bool) -> Entry {
        let mut added = Vec::new();
        let mut deletes = Vec::new();
        let mut cleared = Vec::new();
        let mut emitted: HashSet<&ObjectUrl> = HashSet::new();
        for key in &self.added {
            if !self.added_set.contains(key) || !emitted.insert(key) {
                continue;
            }
            let Some(f) = state.live.get(key) else { continue };
            added.push(f.clone());
            if let Some(d) = state.dels.get(key).filter(|d| !d.is_empty()) {
                deletes.push(planned_delete(f, d));
            }
        }
        for key in &self.touched {
            let Some(f) = state.live.get(key) else { continue };
            let cur = state.dels.get(key).map(Vec::as_slice).unwrap_or(&[]);
            let start = self.start_dels.get(key).map(Vec::as_slice).unwrap_or(&[]);
            if cur == start {
                continue;
            }
            if cur.is_empty() {
                cleared.push(key.clone());
            } else {
                deletes.push(planned_delete(f, cur));
            }
        }
        let committed_at = if squash {
            self.last_data_ts.or(self.last_ts)
        } else {
            self.last_ts
        }
        .unwrap_or_default();
        Entry {
            committed_at,
            source_ids: self.source_ids,
            schema: self.schema.unwrap_or(SchemaId(-1)),
            added,
            ended: self.ended,
            deletes,
            cleared,
        }
    }
}

fn planned_delete(f: &DataFile, d: &[(PositionSource, u64)]) -> PlannedDelete {
    PlannedDelete {
        target: f.key.clone(),
        sources: d.iter().map(|(s, _)| s.clone()).collect(),
        // Several sources may overlap, so only a single one states the size.
        expected_cardinality: if d.len() == 1 { Some(d[0].1) } else { None },
        target_record_count: f.record_count,
    }
}

/// Index of the commit whose end state is the base, for `policy`.
fn base_cut(commits: &[Commit], policy: &HistoryPolicy) -> usize {
    let n = commits.len();
    match policy {
        HistoryPolicy::Last(k) => n.saturating_sub((*k as usize).max(1)),
        HistoryPolicy::Since(t) => commits
            .iter()
            .position(|c| c.committed_at >= *t)
            .unwrap_or(n.saturating_sub(1)),
        _ => 0,
    }
}

/// Group commits into windows (ranges of commit indexes).
fn windows(commits: &[Commit], policy: &HistoryPolicy) -> Vec<Range<usize>> {
    let n = commits.len();
    if n == 0 {
        return vec![];
    }
    let b = base_cut(commits, policy);
    let mut out: Vec<Range<usize>> = Vec::with_capacity(n - b);
    out.push(0..b + 1);
    match policy {
        HistoryPolicy::Squash(interval) if *interval > 0 => {
            let wid = |c: &Commit| c.committed_at.0.div_euclid(*interval);
            for i in b + 1..n {
                let last = out.last_mut().expect("base window");
                if wid(&commits[i]) == wid(&commits[last.end - 1]) {
                    last.end = i + 1;
                } else {
                    out.push(i..i + 1);
                }
            }
            // Compaction-only windows fold into the previous window.
            let mut merged: Vec<Range<usize>> = Vec::with_capacity(out.len());
            for w in out {
                let compaction_only = commits[w.clone()].iter().all(|c| c.operation == OpKind::Compaction);
                match merged.last_mut() {
                    Some(prev) if compaction_only => prev.end = w.end,
                    _ => merged.push(w),
                }
            }
            merged
        }
        _ => {
            out.extend((b + 1..n).map(|i| i..i + 1));
            out
        }
    }
}

/// Replay `commits` (topologically ordered, first one a base state) under
/// `policy` into timeline entries.
pub(crate) fn plan_history(commits: &[Commit], policy: &HistoryPolicy) -> Result<HistoryOutcome, DeleteIssue> {
    let squash = matches!(policy, HistoryPolicy::Squash(_));
    let mut out = HistoryOutcome::default();
    let mut state = State::default();
    let mut ignored_removes = 0usize;
    for range in windows(commits, policy) {
        let mut w = Window::default();
        for c in &commits[range] {
            // Re-adding a path ended in this window: close the window first.
            if !w.is_empty() && c.files_added.iter().any(|f| w.ended_set.contains(&f.key)) {
                out.entries.push(std::mem::take(&mut w).close(&state, squash));
                out.notes.push(format!(
                    "commit {} re-adds a file ended earlier in its squash window; the window was split there",
                    c.source_id
                ));
            }
            apply_commit(c, &mut state, &mut w, &mut ignored_removes)?;
        }
        out.entries.push(w.close(&state, squash));
    }
    if ignored_removes > 0 {
        out.notes.push(format!(
            "{ignored_removes} file removal(s) named files that were not live; ignored"
        ));
    }
    Ok(out)
}

fn apply_commit(c: &Commit, state: &mut State, w: &mut Window, ignored_removes: &mut usize) -> Result<(), DeleteIssue> {
    for key in &c.files_removed {
        if !state.live.contains_key(key) {
            *ignored_removes += 1;
            continue;
        }
        w.touch(key, state);
        state.live.remove(key);
        state.dels.remove(key);
        if !w.added_set.remove(key) && w.ended_set.insert(key.clone()) {
            w.ended.push(key.clone());
        }
    }
    for f in &c.files_added {
        if state.live.contains_key(&f.key) {
            return Err(DeleteIssue::Refuse(format!(
                "commit {} adds data file {}, which is already live",
                c.source_id, f.key
            )));
        }
        state.live.insert(f.key.clone(), f.clone());
        if w.added_set.insert(f.key.clone()) {
            w.added.push(f.key.clone());
        }
    }
    for d in &c.deletes {
        match d {
            DeleteChange::Positions {
                target,
                source,
                cardinality,
            } => {
                let Some(f) = state.live.get(target) else {
                    return Err(DeleteIssue::Refuse(format!(
                        "commit {}: a position delete targets {target}, which is not a live data file",
                        c.source_id
                    )));
                };
                if *cardinality > f.record_count {
                    return Err(DeleteIssue::Refuse(format!(
                        "commit {}: a position delete on {target} removes {cardinality} rows but the file has {}",
                        c.source_id, f.record_count
                    )));
                }
                w.touch(target, state);
                state
                    .dels
                    .entry(target.clone())
                    .or_default()
                    .push((source.clone(), *cardinality));
            }
            DeleteChange::Clear { target } => {
                if state.live.contains_key(target) {
                    w.touch(target, state);
                    state.dels.remove(target);
                }
            }
            DeleteChange::PositionFile { file, .. } => {
                return Err(DeleteIssue::Fatal(DlmError::Invariant(format!(
                    "position delete file {file} (commit {}) reached the planner unresolved; dlm-deletes must \
                     split it into per-data-file positions before planning",
                    c.source_id
                ))));
            }
            DeleteChange::Equality { file, .. } => {
                return Err(DeleteIssue::Refuse(format!(
                    "equality delete file {file} (commit {}): equality deletes arrive in milestone 4",
                    c.source_id
                )));
            }
            DeleteChange::KeyBased { reason } => {
                return Err(DeleteIssue::Refuse(format!(
                    "commit {}: key-based deletes ({reason}) need a rewrite",
                    c.source_id
                )));
            }
        }
    }
    w.source_ids.push(c.source_id.clone());
    w.last_ts = Some(c.committed_at);
    if c.operation != OpKind::Compaction {
        w.last_data_ts = Some(c.committed_at);
    }
    w.schema = Some(c.schema);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{data_file, url};
    use dlm_model::table::{PositionSet, TsSource};
    use std::collections::BTreeMap;

    fn commit(id: &str, ts: i64, op: OpKind) -> Commit {
        Commit {
            source_id: id.into(),
            parent: None,
            sequence_number: 0,
            committed_at: TimestampMicros(ts),
            timestamp_source: TsSource::Metadata,
            schema: SchemaId(0),
            operation: op,
            files_added: vec![],
            files_removed: vec![],
            deletes: vec![],
            summary: BTreeMap::new(),
        }
    }

    fn pos(target: &str, ps: &[u64]) -> DeleteChange {
        DeleteChange::Positions {
            target: url(target),
            source: PositionSource::Materialized(PositionSet(ps.iter().copied().collect())),
            cardinality: ps.len() as u64,
        }
    }

    const A: &str = "s3://b/t/a.parquet";
    const B: &str = "s3://b/t/b.parquet";
    const C: &str = "s3://b/t/c.parquet";

    /// base(a), +b, delete a{1}, delete a{2}, compact a+b -> c.
    fn commits() -> Vec<Commit> {
        let mut c0 = commit("0", 0, OpKind::Append);
        c0.files_added.push(data_file(A, 10));
        let mut c1 = commit("1", 1_000_000, OpKind::Append);
        c1.files_added.push(data_file(B, 5));
        let mut c2 = commit("2", 2_000_000, OpKind::Delete);
        c2.deletes.push(pos(A, &[1]));
        let mut c3 = commit("3", 3_000_000, OpKind::Delete);
        c3.deletes.push(pos(A, &[2]));
        let mut c4 = commit("4", 3_600_000_000 + 5, OpKind::Compaction);
        c4.files_removed = vec![url(A), url(B)];
        c4.files_added.push(data_file(C, 13));
        vec![c0, c1, c2, c3, c4]
    }

    #[test]
    fn full_history_is_one_entry_per_commit_with_cumulative_deletes() {
        let h = plan_history(&commits(), &HistoryPolicy::Full).unwrap();
        let e = &h.entries;
        assert_eq!(e.len(), 5);
        assert_eq!(e[0].added.len(), 1);
        assert_eq!(e[1].added[0].key, url(B));
        assert_eq!(e[2].deletes.len(), 1);
        assert_eq!(e[2].deletes[0].expected_cardinality, Some(1));
        // Cumulative: the second delete carries both sources.
        assert_eq!(e[3].deletes[0].sources.len(), 2);
        assert_eq!(e[3].deletes[0].expected_cardinality, None);
        assert_eq!(e[4].ended, vec![url(A), url(B)]);
        assert_eq!(e[4].added[0].key, url(C));
        assert!(e[4].deletes.is_empty());
        assert_eq!(e[4].source_id(), "4");
    }

    #[test]
    fn last_and_since_fold_the_prefix_into_the_base() {
        let h = plan_history(&commits(), &HistoryPolicy::Last(2)).unwrap();
        assert_eq!(h.entries.len(), 2);
        let base = &h.entries[0];
        assert_eq!(base.source_ids, vec!["0", "1", "2", "3"]);
        assert_eq!(base.added.len(), 2);
        assert_eq!(base.deletes[0].sources.len(), 2);
        let h = plan_history(&commits(), &HistoryPolicy::Since(TimestampMicros(2_000_000))).unwrap();
        assert_eq!(h.entries.len(), 3);
        assert_eq!(h.entries[0].source_id(), "2");
    }

    #[test]
    fn squash_windows_and_compactions_fold_away() {
        let h = plan_history(&commits(), &HistoryPolicy::Squash(3_600_000_000)).unwrap();
        // Hour 0: commits 0-3; hour 1: only the compaction, folded into hour 0.
        assert_eq!(h.entries.len(), 1);
        let e = &h.entries[0];
        assert_eq!(e.added.len(), 1);
        assert_eq!(e.added[0].key, url(C));
        assert!(e.ended.is_empty(), "files added and removed in one window never appear");
        assert!(e.deletes.is_empty());
        assert_eq!(
            e.committed_at,
            TimestampMicros(3_000_000),
            "time of the last data commit"
        );
        let h = plan_history(&commits(), &HistoryPolicy::Squash(1_500_000)).unwrap();
        assert_eq!(
            h.entries.iter().map(|e| e.source_ids.len()).collect::<Vec<_>>(),
            vec![2, 1, 2]
        );
    }

    #[test]
    fn dv_clear_then_positions_replaces_and_clear_alone_clears() {
        let mut c0 = commit("0", 0, OpKind::Append);
        c0.files_added.push(data_file(A, 10));
        c0.deletes.push(pos(A, &[1]));
        let mut c1 = commit("1", 1, OpKind::Delete);
        c1.deletes.push(DeleteChange::Clear { target: url(A) });
        c1.deletes.push(pos(A, &[1, 2]));
        let mut c2 = commit("2", 2, OpKind::Other);
        c2.deletes.push(DeleteChange::Clear { target: url(A) });
        let h = plan_history(&[c0, c1, c2], &HistoryPolicy::Full).unwrap();
        assert_eq!(h.entries[0].deletes.len(), 1);
        assert_eq!(h.entries[1].deletes[0].sources.len(), 1);
        assert_eq!(h.entries[1].deletes[0].expected_cardinality, Some(2));
        assert_eq!(h.entries[2].cleared, vec![url(A)]);
    }

    #[test]
    fn re_add_of_ended_file_splits_a_squash_window() {
        let mut c0 = commit("0", 0, OpKind::Append);
        c0.files_added.push(data_file(A, 10));
        let mut c1 = commit("1", 1, OpKind::Delete);
        c1.files_removed.push(url(A));
        let mut c2 = commit("2", 2, OpKind::Append);
        c2.files_added.push(data_file(A, 10));
        let mut c3 = commit("3", 3, OpKind::Append);
        c3.files_added.push(data_file(B, 1));
        let h = plan_history(&[c0, c1, c2, c3], &HistoryPolicy::Squash(1_000_000)).unwrap();
        // Window [0..=3] would end and add `a`: split before commit 2... but
        // commit 0 added `a` in the same window, so no end ever happened.
        assert_eq!(h.entries.len(), 1);
        let mut c0 = commit("0", 0, OpKind::Append);
        c0.files_added.push(data_file(A, 10));
        let mut c1 = commit("1", 5_000_000, OpKind::Delete);
        c1.files_removed.push(url(A));
        let mut c2 = commit("2", 5_000_001, OpKind::Append);
        c2.files_added.push(data_file(A, 10));
        let h = plan_history(&[c0, c1, c2], &HistoryPolicy::Squash(1_000_000)).unwrap();
        assert_eq!(h.entries.len(), 3, "{:?}", h.notes);
        assert_eq!(h.entries[1].ended, vec![url(A)]);
        assert_eq!(h.entries[2].added[0].key, url(A));
    }

    #[test]
    fn delete_on_dead_file_refuses() {
        let mut c0 = commit("0", 0, OpKind::Append);
        c0.files_added.push(data_file(A, 10));
        let mut c1 = commit("1", 1, OpKind::Delete);
        c1.deletes.push(pos(B, &[0]));
        assert!(matches!(
            plan_history(&[c0, c1], &HistoryPolicy::Full),
            Err(DeleteIssue::Refuse(_))
        ));
    }
}
