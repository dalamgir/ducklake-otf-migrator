//! The global timeline. DuckLake snapshots are catalog-wide, so every
//! table's kept commits are merged into one sequence (design: "History
//! policy": k-way merge by committed_at, ties by table, then source order).
//!
//! Commits of different tables never merge into one snapshot, even with
//! equal timestamps: iceberg_to_ducklake.cpp keyed snapshots by millisecond
//! timestamp (`snapshots.emplace(timestamp, ...)`), so two tables committed
//! in the same millisecond collapsed into one snapshot.

use dlm_model::ids::TimestampMicros;
use dlm_model::plan::TableKey;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;

/// One table's kept commits, in source (topological) order.
#[derive(Debug, Clone)]
pub struct TableTimeline<T> {
    pub table: TableKey,
    pub entries: Vec<TimelineEntry<T>>,
}

#[derive(Debug, Clone)]
pub struct TimelineEntry<T> {
    pub committed_at: TimestampMicros,
    pub item: T,
}

/// One entry of the merged timeline.
#[derive(Debug, Clone, PartialEq)]
pub struct Merged<T> {
    pub table: TableKey,
    pub committed_at: TimestampMicros,
    /// Index of the entry within its table's timeline.
    pub source_index: usize,
    pub item: T,
}

/// K-way merge of per-table timelines. Order: `committed_at`, then table
/// key, then source order. Each table's own order is always preserved, even
/// if its timestamps go backwards (clock skew): only a table's next entry
/// competes in the heap.
pub fn merge_timelines<T>(timelines: Vec<TableTimeline<T>>) -> Vec<Merged<T>> {
    let total: usize = timelines.iter().map(|t| t.entries.len()).sum();
    let mut streams: Vec<(TableKey, std::iter::Enumerate<std::vec::IntoIter<TimelineEntry<T>>>)> = timelines
        .into_iter()
        .map(|t| (t.table, t.entries.into_iter().enumerate()))
        .collect();
    let mut heads: Vec<Option<(usize, TimelineEntry<T>)>> = streams.iter_mut().map(|(_, it)| it.next()).collect();
    // (committed_at, table, source index, stream index)
    let mut heap = BinaryHeap::new();
    for (si, h) in heads.iter().enumerate() {
        if let Some((i, e)) = h {
            heap.push(Reverse((e.committed_at, streams[si].0, *i, si)));
        }
    }
    let mut out = Vec::with_capacity(total);
    while let Some(Reverse((committed_at, table, source_index, si))) = heap.pop() {
        let (_, entry) = heads[si].take().expect("head present for queued stream");
        out.push(Merged {
            table,
            committed_at,
            source_index,
            item: entry.item,
        });
        if let Some((i, e)) = streams[si].1.next() {
            heap.push(Reverse((e.committed_at, table, i, si)));
            heads[si] = Some((i, e));
        }
    }
    out
}

/// Split `n` items into chunks of at most `chunk` (0 means unlimited).
/// Always returns at least one (possibly empty) range, so an empty table
/// still gets the snapshot that creates it.
pub fn chunk_ranges(n: usize, chunk: u64) -> Vec<Range<usize>> {
    let size = if chunk == 0 {
        n.max(1)
    } else {
        usize::try_from(chunk).unwrap_or(usize::MAX)
    };
    if n == 0 {
        #[allow(clippy::single_range_in_vec_init)]
        return vec![0..0];
    }
    (0..n).step_by(size).map(|s| s..(s + size).min(n)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tl(table: u32, ts: &[i64]) -> TableTimeline<String> {
        TableTimeline {
            table: TableKey(table),
            entries: ts
                .iter()
                .enumerate()
                .map(|(i, t)| TimelineEntry {
                    committed_at: TimestampMicros(*t),
                    item: format!("t{table}c{i}"),
                })
                .collect(),
        }
    }

    fn items(m: Vec<Merged<String>>) -> Vec<String> {
        m.into_iter().map(|m| m.item).collect()
    }

    #[test]
    fn merges_by_time_then_table_then_source_order() {
        let m = merge_timelines(vec![tl(1, &[10, 20, 30]), tl(0, &[15, 20, 20]), tl(2, &[])]);
        assert_eq!(
            items(m),
            vec!["t1c0", "t0c0", "t0c1", "t0c2", "t1c1", "t1c2"]
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>()
        );
    }

    /// Regression: iceberg_to_ducklake keyed snapshots by millisecond
    /// timestamp, merging same-millisecond commits of different tables.
    #[test]
    fn same_millisecond_commits_of_two_tables_stay_separate() {
        let ms = TimestampMicros::from_millis(1_700_000_000_000).0;
        let m = merge_timelines(vec![tl(0, &[ms]), tl(1, &[ms])]);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0].table, TableKey(0));
        assert_eq!(m[1].table, TableKey(1));
    }

    #[test]
    fn per_table_order_survives_clock_skew() {
        let m = merge_timelines(vec![tl(0, &[50, 10]), tl(1, &[20])]);
        // t0c1 (ts 10) can't jump ahead of t0c0 (ts 50).
        assert_eq!(
            items(m),
            vec!["t1c0", "t0c0", "t0c1"]
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn chunking() {
        assert_eq!(chunk_ranges(0, 10), std::iter::once(0..0).collect::<Vec<_>>());
        assert_eq!(chunk_ranges(10, 10), vec![0..10]);
        assert_eq!(chunk_ranges(11, 5), vec![0..5, 5..10, 10..11]);
        assert_eq!(chunk_ranges(3, 0), vec![0..3]);
    }
}
