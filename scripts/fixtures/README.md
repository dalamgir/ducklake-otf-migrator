# Source-table fixtures

Spark-written Iceberg, Delta and Hive tables that reader and end-to-end tests use. They are too
big and too numerous to commit, so they live outside the repo.

## Getting them

Prebuilt (fast, no Spark needed):

```sh
tar xzf /mnt/project-files/fixtures/dlm-fixtures-2026-12-06.tar.gz -C /tmp   # -> /tmp/dlm-fixtures
export DLM_FIXTURES=/tmp/dlm-fixtures
export DLM_ICEBERG_FIXTURES=$DLM_FIXTURES/iceberg
```

Extract into `/tmp` so the root is exactly `/tmp/dlm-fixtures`: Iceberg metadata (and the
`add_files` entries of `iceberg/name_mapped`) stores absolute `file:/tmp/dlm-fixtures/...` paths.
Delta and Hive tables are relocatable. For any other root, regenerate:

```sh
python3 -m venv /opt/dlm-venv && /opt/dlm-venv/bin/pip install pyspark==3.5.* "pyiceberg[pyarrow]" deltalake hudi pyarrow
DLM_FIXTURES=/some/dir /opt/dlm-venv/bin/python scripts/fixtures/make_spark_fixtures.py --clean
/opt/dlm-venv/bin/python scripts/fixtures/check_reference_reader.py
```

Needs Java 17/21. Jars (iceberg-spark-runtime-3.5_2.12 1.10.2, delta-spark_2.12 3.3.3,
delta-storage 3.3.3) are taken from `$DLM_JARS` (default `/opt/dlm-toolchain/jars`) and
downloaded from Maven Central if missing. `--only iceberg,delta,hive` and `--tables a,b`
rebuild a subset (the index is merged). A full run takes about 5 minutes.

Hudi tables are opt-in: `--hudi` (or `--only hudi`) also builds `hudi/` with
hudi-spark3.5-bundle_2.12 1.1.1 (downloaded into `$DLM_JARS`) in a separate Spark session
(HoodieCatalog, Kryo): `cow_v8_partitioned`, `cow_v9_nested`, `mor_logs` (log files, must be
refused), `mor_compacted` (inline compaction, no logs) and `schema_rename` (`.hoodie/.schema`,
`name` renamed to `full_name`). Their `fixtures.json` adds `expect` (migrate/refuse),
`table_version`, `table_type`, `live_base_files` (Spark) and `hudi_python` (file slices and
rows as the `hudi` Python package sees them). About 2 minutes.

## How tests find them

- `DLM_FIXTURES`: root. Tests that need fixtures read it and skip (pass with a printed note)
  when it is unset or the table directory is missing.
- `DLM_ICEBERG_FIXTURES=$DLM_FIXTURES/iceberg` (likewise `$DLM_FIXTURES/delta`, `/hive`).
- `$DLM_FIXTURES/fixtures.json`: index of all tables; each table also has
  `<table>/fixtures.json` with `row_count` and `id_sum` (live rows after deletes, from Spark),
  `features`, and for Iceberg `metadata` (relative path of the current metadata JSON; tables use
  the Hadoop catalog layout, `metadata/vN.metadata.json` + `version-hint.text`),
  `format_version`, `current_snapshot_id`, `snapshot_count`, plus per-table extras
  (`delete_files`, `history`, `final_columns`, `spec_ids_with_files`, `partitions`).
- `$DLM_FIXTURES/reference_reader.json`: result of `check_reference_reader.py`.

## Tables

| table | rows | what it covers |
|---|---|---|
| iceberg/v1_simple | 150 | format v1, two appends |
| iceberg/v2_unpartitioned | 400 | every primitive type incl. decimal, date, timestamptz, timestamp_ntz, binary, nulls |
| iceberg/v2_partitioned | 400 | identity(category), day(ts), bucket[8](id), truncate[4](name) |
| iceberg/v2_pos_deletes | 839 | MoR, `write.delete.granularity=partition`: one delete file names 4 data files; second delete; MoR update |
| iceberg/v3_dv | 533 | format v3, deletion vectors in Puffin; second DELETE rewrites the DVs of files that already had one |
| iceberg/v2_partition_evolution | 533 | specs 0 (category), 1 (category, day), 2 (day; category removed); files under all 3; deletes |
| iceberg/v2_schema_evolution | 135 | add, rename, drop, int->bigint, float->double, reorder, re-added dropped name (new id); deletes |
| iceberg/v2_nested | 225 | struct, nested struct, list, map, list<struct>, map<string,list>; deletes |
| iceberg/v2_equality_deletes | 450 | equality deletes on (id) and on (category, name), written through Iceberg's Java `GenericAppenderFactory` (Spark cannot write them); rows re-inserted after the deletes stay live |
| iceberg/name_mapped | 288 | Parquet without field ids (in `iceberg/_name_mapped_src/`), `add_files`, `schema.name-mapping.default`; deletes |
| iceberg/v2_many_snapshots | 390 | 20 snapshots (appends, MoR deletes, MoR updates); `history` lists each step's snapshot id and counts |
| delta/simple | 150 | two appends |
| delta/partitioned | 375 | partitioned by string + date, copy-on-write delete |
| delta/dv | 533 | deletion vectors, second DELETE on the same files, update |
| delta/colmap_id | 200 | column mapping `id` mode |
| delta/colmap_name | 250 | column mapping `name` mode, rename + drop |
| delta/checkpoint | 342 | 25 commits, checkpoints at 10 and 20, `_last_checkpoint` |
| delta/checkpoint_v2 | 205 | v2 checkpoints (`checkpointPolicy=v2`, JSON top-level files + `_sidecars/` parquet) at 5 and 10, DVs |
| delta/schema_evolution | 201 | ADD COLUMNS, mergeSchema (top-level and nested field), type widening smallint->int (`typeWidening-preview`) |
| hive/partitioned | 400 | Parquet, `region=<string>/dt=<date>` directories; partition spec in `fixtures.json` `partitions` |

## Reference reader results (2026-12-06)

`scripts/reference_reader.py` (pyiceberg 0.12.0, deltalake 1.7.0, hudi 0.6.0, pyarrow 26.0.1)
matches Spark's row count and `sum(id)` on every table except:

- iceberg/v2_equality_deletes: pyiceberg does not support equality deletes (exit 2).
- delta/schema_evolution: delta-rs rejects the `typeWidening-preview` reader feature (exit 2).

Hudi has no fixtures yet (no Spark Hudi bundle here); the hudi-rs path is untested.

DuckDB `iceberg_scan` (toolchain `bin/duckdb`, duckdb-iceberg f979b5b) matches Spark's row count
and `sum(id)` on all 11 Iceberg fixtures, including `v2_equality_deletes` and `v3_dv`, so it is
the cross-check where pyiceberg can't read a table:

```sh
$DLM_DUCKDB_BIN -csv -c "SELECT count(*), sum(id) FROM iceberg_scan('$DLM_ICEBERG_FIXTURES/v3_dv')"
```

## Rewrite fixtures (dlm-rewrite)

`make_rewrite_fixtures.py --out <dir>` writes small ORC (pyarrow), CSV and non-`k=v` Parquet
tables plus the expected rows as Parquet. `crates/dlm-rewrite/tests/rewrite_duckdb.rs` runs it
into a temp dir on every test run with `$DLM_REFERENCE_PYTHON` (default `/opt/dlm-venv/bin/python`).
