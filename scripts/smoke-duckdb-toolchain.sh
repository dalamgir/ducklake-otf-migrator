#!/usr/bin/env bash
# Smoke-test the toolchain DuckDB: DuckLake on SQLite and on Postgres (create, insert, delete,
# read back, ducklake_metadata version), statically linked extensions, optional iceberg_scan.
#   scripts/smoke-duckdb-toolchain.sh [duckdb-binary]
#   env: PGDSN (default "host=127.0.0.1 user=postgres password=postgres"), PGDB (dlm_toolchain),
#        DLM_FIXTURES (for the iceberg_scan check, default /tmp/dlm-fixtures)
set -euo pipefail
BIN=${1:-${DLM_DUCKDB_BIN:-/opt/dlm-toolchain/bin/duckdb}}
PGDSN=${PGDSN:-host=127.0.0.1 user=postgres password=postgres}
PGDB=${PGDB:-dlm_toolchain}
WORK=$(mktemp -d /tmp/dlm-smoke.XXXXXX)
trap 'rm -rf "$WORK"' EXIT

"$BIN" -c "SELECT version() AS version, (SELECT string_agg(extension_name, ',' ORDER BY extension_name)
  FROM duckdb_extensions() WHERE loaded) AS loaded_extensions"

body() { # $1 = catalog name
  cat <<EOF
CREATE TABLE $1.t (id INTEGER, name VARCHAR);
INSERT INTO $1.t VALUES (1, 'a'), (2, 'b'), (3, 'c');
DELETE FROM $1.t WHERE id = 2;
SELECT * FROM $1.t ORDER BY id;
SELECT count(*) AS live_rows FROM $1.t;
SELECT key, value FROM __ducklake_metadata_$1.ducklake_metadata WHERE key = 'version';
EOF
}

echo "== DuckLake on SQLite"
"$BIN" <<EOF
ATTACH 'ducklake:sqlite:$WORK/meta.sqlite' AS sl (DATA_PATH '$WORK/sl_data/');
$(body sl)
EOF

echo "== DuckLake on Postgres ($PGDB)"
PGPASSWORD=postgres psql -q -h 127.0.0.1 -U postgres -d "$PGDB" \
  -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" >/dev/null
"$BIN" <<EOF
ATTACH 'ducklake:postgres:dbname=$PGDB $PGDSN' AS pg (DATA_PATH '$WORK/pg_data/');
$(body pg)
EOF

if [[ $("$BIN" -noheader -csv -c "SELECT count(*) FROM duckdb_extensions() WHERE extension_name = 'iceberg' AND loaded") == 1 ]]; then
  T=${DLM_FIXTURES:-/tmp/dlm-fixtures}/iceberg/v2_pos_deletes
  if [[ -d $T ]]; then
    echo "== iceberg_scan $T (expect $(python3 -c "import json;print(json.load(open('$T/fixtures.json'))['row_count'])"))"
    "$BIN" -c "SELECT count(*) FROM iceberg_scan('$T', allow_moved_paths := true)"
  fi
fi
echo "smoke OK"
