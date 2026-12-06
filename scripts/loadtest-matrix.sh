#!/usr/bin/env bash
# Milestone 0 load-test matrix. Each line is one synthetic catalog.
# Usage: scripts/loadtest-matrix.sh [small|full] [extra dlm-loadtest args...]
#   small: what fits a 4-core, 16 GB, 60 GB-disk machine (the PR's results)
#   full:  the design doc's matrix, 10k tables x {1M,10M,50M} files x {10k,1M} snapshots
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -p dlm-loadtest
BIN=target/release/dlm-loadtest
MODE=${1:-small}; shift || true
OUT=${OUT:-docs/loadtest/results}
run() { "$BIN" run --out "$OUT" --with-indexes "$@" "${EXTRA[@]}"; }
EXTRA=("$@")
BASE=(--tables 10000 --columns 20 --stats-columns 10)
if [[ $MODE == small ]]; then
  # files axis
  run "${BASE[@]}" --files 1000000  --snapshots 10000
  run "${BASE[@]}" --files 10000000 --snapshots 10000
  # snapshots axis
  run "${BASE[@]}" --files 1000000  --snapshots 1000000
  # history axis: ended files kept for time travel
  run "${BASE[@]}" --files 1000000  --ended-files 4000000 --snapshots 1000000
  # PostHog axis: stats rows left behind by dropped tables
  run "${BASE[@]}" --files 1000000  --snapshots 10000 --dropped-tables 50000  --files-per-dropped-table 2
  run "${BASE[@]}" --files 1000000  --snapshots 10000 --dropped-tables 200000 --files-per-dropped-table 2
  # spec 1.0 at the base point
  run "${BASE[@]}" --files 1000000  --snapshots 10000 --spec 1.0
elif [[ $MODE == full ]]; then
  for f in 1000000 10000000 50000000; do
    for s in 10000 1000000; do
      run "${BASE[@]}" --files "$f" --snapshots "$s"
    done
  done
  run "${BASE[@]}" --files 10000000 --snapshots 1000000 --dropped-tables 200000 --files-per-dropped-table 2
else
  echo "unknown mode $MODE" >&2; exit 2
fi
"$BIN" report --dir "$OUT" > docs/loadtest/RESULTS-raw.md
