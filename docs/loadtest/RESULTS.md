# Milestone 0 results: DuckLake catalog scale envelope

Run on 2026-12-06. Postgres 16.15 on a 4-core, 16 GB VM with local SSD.
DuckDB and the DuckLake extension were built from source: duckdb/ducklake
branch `v2.0-cyanoptera` at 1f386d5 (DuckLake spec 1.1, DuckDB `v2.0.0-dev1`
at 8d78114), with postgres_scanner at 8b9d0bb linked against libpq 18. Every
catalog was created by the extension itself (`--bootstrap duckdb`). Method:
[README.md](README.md). Full tables per scale point: [RESULTS-raw.md](RESULTS-raw.md).
Raw JSON: [results/](results/).

All points share 10,000 live tables with 20 BIGINT columns each, 10 of them
with per-file min/max stats, Zipf-skewed so the largest table holds about 10%
of the files. Times are medians of 5 runs after a warm-up.

## Summary

1. **The catalog has no secondary indexes, so scan planning reads every file
   row in the catalog.** The extension creates only primary keys. Planning a
   pruned scan of a 204-file table takes 2.4 s in Postgres at 10M catalog
   files, and 3.3 s end to end through the extension. Adding six indexes
   (below) brings the Postgres side to under 1 ms and makes scan planning
   depend on the size of the table being scanned, not the catalog.
2. **The PostHog problem is still in the v2.0 extension, and it shows up
   sooner than commits.** On the first scan or insert in each connection, the
   extension reads `ducklake_table_stats LEFT JOIN ducklake_table_column_stats`
   for the whole catalog, with no table filter (seen in the Postgres log). It
   does the same inside every commit retry (`SnapshotAndStatsAndChangesQuery`).
   Cost is about 1 s per million `ducklake_table_column_stats` rows, and
   indexes don't help. Dropping a table never deletes its stats rows, so
   200,000 dropped tables make a pruned scan of a 21-file table take 6.5 s
   even with indexes.
3. **Snapshots are cheap.** Going from 10k to 1M snapshots changed nothing
   measurable. A single-writer one-file commit stays at 16 to 46 ms whatever
   the file or snapshot count.
4. **Kept history (ended files) costs scan planning, not commits.** 4M ended
   files on top of 1M live ones slow a pruned scan of the largest table from
   about 0.65 s to 1.3 s with indexes. Latest-only stays the right default.
5. **Spec 1.0 and 1.1 behave the same.** The 1.1 exactness columns cost nothing measurable.

## Numbers

"No idx" is the catalog as the extension creates it; "idx" adds the
mitigation indexes. Postgres times are the replayed extension SQL on its own;
extension times are DuckDB statement times after the catalog is loaded in the
same process.

| Scale point | stats rows (`table_column_stats`) | commit retry read | pruned scan plan, median table (no idx / idx) | through extension: pruned scan, median table (no idx / idx) | through extension: pruned scan, largest table (no idx / idx) | through extension: one-file insert (no idx / idx) |
|---|---|---|---|---|---|---|
| 1M files, 10k snapshots | 200k | 203 ms | 291 ms / 0.7 ms | 792 ms / 480 ms | 965 ms / 651 ms | 46 ms / 17 ms |
| 1M files, 1M snapshots | 200k | 198 ms | 296 ms / 0.6 ms | 821 ms / 426 ms | 873 ms / 813 ms | 42 ms / 16 ms |
| 1M live + 4M ended files, 1M snapshots | 200k | 264 ms | 1.22 s / 0.7 ms | 1.98 s / 466 ms | 2.21 s / 1.30 s | 41 ms / 20 ms |
| 10M files, 10k snapshots | 200k | 203 ms | 2.38 s / 0.8 ms | 3.34 s / 381 ms | 4.48 s / 366 ms | 37 ms / 19 ms |
| 1M files, 50k dropped tables | 1.2M | 1.46 s | 262 ms / 0.6 ms | 2.69 s / 1.96 s | 2.96 s / 2.17 s | 107 ms / 20 ms |
| 1M files, 200k dropped tables | 4.2M | 4.33 s | 351 ms / 0.5 ms | 7.34 s / 6.46 s | 7.44 s / 6.78 s | 324 ms / 31 ms |
| 1M files, spec 1.0 | 200k | 243 ms | 235 ms / 1.0 ms | 875 ms / 349 ms | 903 ms / 606 ms | 33 ms / 16 ms |

The median table has 21 live files (204 at 10M files); the largest has about
102k (1.02M at 10M files). Attach itself takes about 20 ms because the
catalog loads lazily; the first catalog access then takes 0.8 to 1.3 s at
10,000 tables, mostly reading `ducklake_column` in ctid ranges.

Catalog size at 10M files: `ducklake_file_column_stats` 100M rows and 10.1 GB,
`ducklake_data_file` 10M rows and 1.7 GB. File stats dominate storage at
roughly 100 bytes per column per file.

## Mitigation indexes

The indexes are created in the catalog database next to the extension's
tables. They don't change the spec, and the extension ignores them, so adding
or dropping them is reversible.

```sql
CREATE INDEX ON ducklake_data_file (table_id, begin_snapshot);
CREATE INDEX ON ducklake_file_column_stats (table_id, column_id, data_file_id);
CREATE INDEX ON ducklake_delete_file (table_id);
CREATE INDEX ON ducklake_table_column_stats (table_id, column_id);
CREATE INDEX ON ducklake_table_stats (table_id);
CREATE INDEX ON ducklake_column (table_id);
```

The last three also make single-writer commits 2 to 10 times faster when
there are many stats rows, because the commit's `UPDATE ... WHERE table_id = ?`
on the stats tables no longer scans them.

## Provisional planner caps

These are the defaults in `dlm_model::caps::CatalogCaps`. Each is the largest
value measured here that stayed within about a 1 s budget for a pruned scan
or a commit retry. None is extrapolated.

| Cap | Value | Why |
|---|---|---|
| `require_catalog_indexes` | true | Without them every scan reads the whole catalog's file rows. |
| `max_table_column_stats_rows` | 1,000,000 | About 1 s added to each connection's first scan or insert and to each commit retry. At 10,000 tables with 20 columns the catalog sits at 200k. Wide tables use this up fastest. |
| `max_live_files_per_table` | 1,000,000 | Planning a pruned scan of the 1M-file table took 0.4 to 1.1 s with indexes. |
| `max_data_file_rows` | 10,000,000 | Largest value tested. With indexes, other tables' files don't slow a scan, so this is likely to rise once the full matrix runs. |
| `max_snapshots` | 1,000,000 | Largest value tested; no effect seen. |
| `max_stats_columns_per_file` | 32 | Not yet varied. |
| `import_chunk_files` | 50,000 | Not yet measured. |

## What this changes in the design

* **dlm-ducklake creates the six indexes** when it prepares a catalog, and the
  planner refuses to apply a plan to a catalog without them unless overridden.
* **The migrator never creates and drops tables** (no staging tables, no
  drop-and-recreate on retry), since each drop leaves stats rows behind forever.
* **Commit serialisation matters more than expected.** A commit retry costs a
  full stats read, so concurrent migrator workers must take the advisory lock
  the design already calls for, rather than racing and retrying.
* **New upstream contribution (fix #4):** delete a table's
  `ducklake_table_stats` and `ducklake_table_column_stats` rows when it is
  dropped, and filter the first-use stats read to the tables being accessed.
  `GlobalTableStatsQuery` already accepts a table list.
* **Wide tables need `skip_stats_columns`** both for file stats (storage,
  scan planning) and because table column stats are part of the global read.

## Not yet covered

* The design doc's full matrix (50M files, and 10M files with 1M snapshots)
  needs about 70 GB of catalog storage; `scripts/loadtest-matrix.sh full`
  runs it on a bigger machine.
* Delete files, partitions, name maps and data inlining are not generated.
* Concurrent writers and readers. The retry path is measured only as the
  replayed `commit_one_file` (commit retry read plus writes: 209 ms to 4.5 s
  across the points above).
* `ducklake_rest_serve` as the catalog front end.
