# Fixture provenance

Files under `delta/` and `iceberg/deletion-vector-puffin/` are copied unchanged from
delta-io/delta-kernel-rs (commit d7e2a54c21ab2bc1ce00f2f8bc9da50edce2685f), `kernel/tests/data/`:

- `delta/table-with-dv-small/` (deletion vector file and `_delta_log`; the data file is omitted)
- `delta/with-short-dv/` (deletion vector file and `_delta_log`; data files omitted)
- `iceberg/deletion-vector-puffin/` (an Iceberg Puffin file written by iceberg-rust's PuffinWriter)

delta-kernel-rs is licensed under the Apache License, Version 2.0
(https://www.apache.org/licenses/LICENSE-2.0). Copyright the Delta Lake project authors.
The expected positions asserted in our tests are the ones delta-kernel-rs's own tests assert
(`kernel/src/actions/deletion_vector.rs` `test_deletion_vector_read`,
`test_deletion_vector_read_puffin_framed`; `kernel/tests/integration/read/mod.rs` `short_dv`).
