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

Milestone 0 (scale envelope). The workspace skeleton exists and the catalog
load test has run; see [docs/loadtest/RESULTS.md](docs/loadtest/RESULTS.md)
for the envelope and the provisional planner caps. No source readers or
catalog writer yet.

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
```

The load test needs a Postgres it may write to; see
[docs/loadtest/README.md](docs/loadtest/README.md).
