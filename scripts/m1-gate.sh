#!/usr/bin/env bash
# Milestone 1 gate: migrate every Iceberg fixture (and the Delta fixtures as
# an M2 preview) into a SQLite and a Postgres DuckLake catalog with
# `ducklake-migrate migrate`, validate against DuckDB's iceberg_scan and the
# reference reader, check count/sum(id) through the DuckLake extension, and
# write docs/gates/M1.md.
#
# Environment (defaults match the development machine):
#   DLM_DUCKDB_BIN         DuckDB CLI with ducklake + iceberg (+ postgres/sqlite scanners)
#   DLM_TEST_PG            libpq DSN of a Postgres database for the Postgres catalogs
#   DLM_FIXTURES           fixture root (iceberg/, delta/), DLM_ICEBERG_FIXTURES=$DLM_FIXTURES/iceberg
#   DLM_REFERENCE_PYTHON   Python with pyiceberg/deltalake for scripts/reference_reader.py
#   DLM_GATE_REPORT        output Markdown (default docs/gates/M1.md)
#   CARGO_TARGET_DIR       cargo target dir
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo"

export DLM_DUCKDB_BIN="${DLM_DUCKDB_BIN:-/opt/dlm-toolchain/bin/duckdb}"
export DLM_TEST_PG="${DLM_TEST_PG:-host=127.0.0.1 port=5432 user=postgres password=postgres dbname=postgres}"
export DLM_FIXTURES="${DLM_FIXTURES:-/tmp/dlm-fixtures}"
export DLM_ICEBERG_FIXTURES="${DLM_ICEBERG_FIXTURES:-$DLM_FIXTURES/iceberg}"
export DLM_REFERENCE_PYTHON="${DLM_REFERENCE_PYTHON:-/opt/dlm-venv/bin/python}"
export DLM_REFERENCE_READER="${DLM_REFERENCE_READER:-$repo/scripts/reference_reader.py}"
export DLM_GATE_REPORT="${DLM_GATE_REPORT:-$repo/docs/gates/M1.md}"
unset AI_AGENT || true

for v in DLM_DUCKDB_BIN DLM_REFERENCE_PYTHON; do
  [ -x "${!v}" ] || { echo "m1-gate: $v=${!v} is not executable" >&2; exit 1; }
done
[ -d "$DLM_ICEBERG_FIXTURES" ] || { echo "m1-gate: no fixtures at $DLM_ICEBERG_FIXTURES" >&2; exit 1; }

# Build the binary, then run the gate against a private copy of it (a shared
# target dir may be rebuilt by other checkouts while the gate runs).
cargo build -p dlm-cli --bin ducklake-migrate
target_dir="${CARGO_TARGET_DIR:-$repo/target}"
bin_copy="$(mktemp -d)/ducklake-migrate"
cp "$target_dir/debug/ducklake-migrate" "$bin_copy"
export DLM_GATE_BIN="${DLM_GATE_BIN:-$bin_copy}"

status=0
cargo test -p dlm-cli --test m1_gate -- --ignored m1_gate --nocapture --test-threads 1 || status=$?
rm -rf "$(dirname "$bin_copy")"
echo "m1-gate: report at $DLM_GATE_REPORT (exit $status)"
exit $status
