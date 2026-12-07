# ducklake-otf-migrator

`ducklake-migrate` moves Hive, Hudi, Delta Lake and Iceberg tables into
[DuckLake](https://ducklake.select), leaving Parquet data in place wherever the
formats allow. It reads each source's own metadata with that format's Rust
library, maps it onto a format-neutral model, and writes DuckLake catalog rows
through versioned spec adapters (1.1 by default, 1.0 as an option).

The design lives in the project's design doc ("DuckLake migrator: design and
architecture"). This repository follows its milestone plan; see
[docs/milestones.md](docs/milestones.md).

## Status

Milestones 1 to 4 are built; milestone 5 (incremental sync, guard, cutover)
is next. See [docs/milestones.md](docs/milestones.md).

| Milestone | State | Evidence |
|---|---|---|
| M0, scale envelope | Done | [docs/loadtest/RESULTS.md](docs/loadtest/RESULTS.md) |
| M1, writer + Iceberg, latest state | Gate passes | [docs/gates/M1.md](docs/gates/M1.md): every Iceberg fixture into SQLite and Postgres catalogs, parity against `iceberg_scan` and pyiceberg |
| M2, Delta and Hive | Built | Delta and Hive readers, Glue/HMS/REST/Unity/prefix discovery, rewrite path; 7 of 8 Delta fixtures pass parity, the 8th can't be read by the reference reader |
| M3, history and refs | Built | full/last/since/squash replay with tier 4 time-travel parity on spec 1.1 and 1.0 (`dlm-validate/tests/history_gate.rs`) |
| M4, Hudi and equality deletes | Built | hudi-rs reader (COW and log-free MOR; MOR with logs refused), equality deletes resolved to positions |
| M5, sync and guard | Not started | |

The test toolchain (a DuckDB CLI with DuckLake, iceberg, postgres and sqlite
scanners built from source; Spark-made fixtures; reference readers) is
described in [scripts/fixtures/README.md](scripts/fixtures/README.md) and
`scripts/build-duckdb-toolchain.sh`. Integration tests read `DLM_DUCKDB_BIN`,
`DLM_TEST_PG`, `DLM_FIXTURES` and `DLM_REFERENCE_PYTHON`, and skip when unset.

## Layout

| Crate | Job |
|---|---|
| `dlm-model` | Neutral table model, plan types, catalog caps. No Arrow types. |
| `dlm-storage` | Object store access, path normalisation, ranged reads |
| `dlm-parquet` | Footer-only Parquet reads |
| `dlm-discovery` | Table discovery from Glue, HMS, Iceberg REST, Unity or a prefix scan |
| `dlm-source-iceberg` | Iceberg reader (iceberg-rust) |
| `dlm-source-delta` | Delta reader (delta-kernel-rs) |
| `dlm-source-hudi` | Hudi reader (hudi-rs) |
| `dlm-source-hive` | Hive reader |
| `dlm-deletes` | Re-emits every source delete in DuckLake's own layout |
| `dlm-planner` | History policy, id allocation, column binding, cap enforcement |
| `dlm-ducklake` | Catalog writer: spec adapters and backends |
| `dlm-rewrite` | Fallback rewrite through the official extension |
| `dlm-validate` | Invariants and independent-reader parity |
| `dlm-ledger` | Migration state, file ownership, watermarks |
| `dlm-cli` | The `ducklake-migrate` binary |
| `dlm-loadtest` | Milestone 0 catalog load test (not shipped in the binary) |

Source readers are cargo features of `dlm-cli` (`iceberg`, `delta`, `hudi`,
`hive`), so a Delta-only build does not compile hudi-rs.

## Development

```sh
cargo test --workspace
cargo run -p dlm-cli -- caps      # the catalog caps the planner will enforce
cargo run -p dlm-cli -- migrate --help
scripts/m1-gate.sh                # the milestone 1 gate, writes docs/gates/M1.md
```

The load test needs a Postgres it may write to; see
[docs/loadtest/README.md](docs/loadtest/README.md).
