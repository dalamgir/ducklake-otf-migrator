# Milestone 0: DuckLake catalog load test

The design doc names catalog scale as the strategic risk. PostHog ran DuckLake
at 15.3M snapshots and saw single-table commits take over three minutes,
because every commit re-read the statistics of the entire catalog and more
than 99% of those rows belonged to dropped tables. A migration that registers
millions of existing files, or replays history, pushes the catalog to the same
place. This load test measures where the limits are before any reader is built,
and its results set the caps in `dlm_model::caps::CatalogCaps`.

Results: [RESULTS.md](RESULTS.md). Raw JSON per scale point: [results/](results/).

## What it does

`dlm-loadtest run` builds one synthetic catalog per invocation and measures it.

1. **Bootstrap.** Creates an empty DuckLake catalog in a Postgres schema. With
   `--bootstrap duckdb --duckdb-bin <duckdb>`, the DuckLake extension creates it
   (the production path). With `--bootstrap ddl` (the default), it runs the DDL
   copied verbatim from the extension's source (`src/ddl.rs`, duckdb/ducklake
   branch `v2.0-cyanoptera` at 1f386d5). Both give the same tables. The
   extension creates no secondary indexes, only primary keys on
   `ducklake_snapshot`, `ducklake_snapshot_changes`, `ducklake_schema`,
   `ducklake_data_file` and `ducklake_delete_file`.
2. **Generate.** Writes catalog rows with binary `COPY` (`src/synth.rs`), shaped
   like a migrated lake: all tables created in one import snapshot, files
   spread over the snapshot history with a Zipf skew across tables, optional
   ended files (compaction or overwrite history kept for time travel), and
   optional dropped tables. Dropped tables keep their `ducklake_table_stats`
   and `ducklake_table_column_stats` rows, exactly as the extension leaves them
   (`DropTables` ends rows with `end_snapshot` and never deletes stats).
   Column `c0` of each table has disjoint per-file min/max ranges, so an
   equality filter on it prunes all files but one.
3. **Measure.** Replays the SQL the extension sends to Postgres (`src/replay.rs`),
   copied from `ducklake_metadata_manager.cpp` and `postgres_metadata_manager.cpp`
   with placeholders filled as the Postgres metadata manager fills them.
   Each query runs once to warm up, then `--runs` times; the median is reported.

   | Name | Extension function | When the extension runs it |
   |---|---|---|
   | `latest_snapshot` | `LatestSnapshotQuery` | start of every transaction |
   | `commit_read` | `SnapshotAndStatsAndChangesQuery` | inside every commit retry (`CheckForConflicts`); the first-use stats load reads the same join |
   | `catalog_load_*` | `BuildCatalogForSnapshot` | attach, and after schema changes |
   | `file_list_pruned[t]` | `GenerateFileListQuery` with `c0 = x` | planning a filtered scan of table t |
   | `file_list_all[t]` | `GenerateFileListQuery`, no filter | planning a full scan of table t |
   | `commit_one_file` | commit read plus the writes of a one-file insert | a commit retry (another writer committed first) |

   `catalog_load_tables_approx` is an approximation: the extension runs that
   query inside DuckDB over postgres_scanner using DuckDB's `LIST({...})`,
   which the replay translates to `json_agg`. `commit_one_file` writes the same
   rows a one-file insert writes (snapshot, snapshot changes, data file, file
   column stats, table stats update, table column stats update) but may differ
   in statement batching.
4. **Mitigation (`--with-indexes`).** Adds the secondary indexes in
   `ddl::MITIGATION_INDEXES` and measures again. These are what an operator
   could add to the catalog database; the extension does not create them.
5. **End to end (`--duckdb-bin`).** Times attach, first catalog access, and
   for the largest and median tables a one-row insert (as a one-file commit,
   inlining off) and a pruned scan through the real extension, before and
   after the mitigation indexes, using the DuckDB CLI's own `.timer`. Insert
   and scan are timed after the catalog is loaded in the same process. For the scan it writes one real Parquet
   file at the path of the single synthetic file the filter keeps; opening any
   other file would fail the query, which proves pruning happened.

## Running it

```sh
# a Postgres the test may write to (it drops and recreates --schema)
export DLM_PG_DSN="host=127.0.0.1 port=5433 user=postgres dbname=lake"

# one scale point
cargo run --release -p dlm-loadtest -- run --tables 10000 --files 1000000 --snapshots 10000 --with-indexes

# the matrix in RESULTS.md (needs ~40 GB free disk for the 10M-file point)
scripts/loadtest-matrix.sh small

# the design doc's full matrix (10k tables x {1M,10M,50M} files x {10k,1M} snapshots);
# the 50M-file point needs roughly 70 GB of catalog storage plus indexes
scripts/loadtest-matrix.sh full

# add end-to-end timings through the real extension; with a locally built
# postgres_scanner, load it in the preamble (the CLI runs with -unsigned)
scripts/loadtest-matrix.sh small --bootstrap duckdb --duckdb-bin /path/to/duckdb \
  --duckdb-preamble "LOAD '/path/to/postgres_scanner.duckdb_extension';"
```

To build that DuckDB from source (what produced RESULTS.md): clone
duckdb/ducklake at branch `v2.0-cyanoptera` with submodules, install CRoaring
and libpq 18 (postgres_scanner calls `PQclosePrepared` and the OAuth hooks),
then:

```sh
CMAKE_PREFIX_PATH="/opt/pq18;/opt/roaring" PostgreSQL_ROOT=/opt/pq18 \
  ENABLE_POSTGRES_SCANNER=1 GEN=ninja make release
```

Scale flags (`dlm-loadtest run --help`): `--tables`, `--dropped-tables`,
`--columns`, `--stats-columns`, `--files`, `--ended-files`,
`--files-per-dropped-table`, `--snapshots`, `--skew`, `--seed`, `--spec 1.0|1.1`.

## Known gaps

* No delete files, partitions, name maps, tags or inlined data are generated.
  Delete files would add a second per-table join to scan planning; they are a
  later addition once the delete writer exists (M1).
* The DDL fallback was checked against a catalog the extension created: same
  tables, column names, types and order (information_schema diff is empty).
* One catalog connection at a time. Concurrent committers (several migrator
  workers or query engines) are not measured.
