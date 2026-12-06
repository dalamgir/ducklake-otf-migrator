# Milestones

From the design doc. The riskiest unknowns come first; each milestone ends with a gate.

| Milestone | Scope | Gate |
|---|---|---|
| **M0, scale envelope** | Workspace skeleton. Synthetic catalog load test on Postgres with the 1.1 catalog. | Planner caps agreed. |
| M1, writer + Iceberg, latest state | dlm-model, dlm-storage, dlm-parquet, dlm-ducklake (1.1 adapter, Postgres + DuckDB backends), dlm-source-iceberg, re-emitted position deletes and DVs, validation tiers 1 to 3, regression tests for each iceberg_to_ducklake bug. | Iceberg spec test tables plus 3 real tables pass parity. |
| M2, Delta and Hive | Kernel-based reader, Glue/HMS discovery, Hive reader with drift checks, rewrite path. | delta2ducklake's fixtures pass parity. |
| M3, history and refs | Timeline merge, since/squash/full history, ledger refs, tier 4 validation, the 1.0 adapter. | |
| M4, Hudi and equality deletes | hudi-rs reader, `.hoodie/.schema` bindings, MOR routing, equality-delete resolver. | |
| M5, incremental sync and guard | load_since, watermarks, guard watch, cutover workflow, 2.0 adapter once released. | |
