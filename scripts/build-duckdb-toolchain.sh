#!/usr/bin/env bash
# Reproduce the DuckDB CLI used by ducklake-migrate's validation gates:
# DuckDB v2.0 dev (submodule 8d78114) + DuckLake (duckdb/ducklake v2.0-cyanoptera @ 1f386d5,
# spec 1.1) + postgres_scanner + sqlite_scanner + parquet/json/icu/core_functions, all
# statically linked (extensions.duckdb.org is unreachable, so nothing may be INSTALLed).
#
# Usage: scripts/build-duckdb-toolchain.sh [--iceberg]
#   env: SRC (default /tmp/src/s5), JOBS (default 3), PREFIX (default /opt/dlm-toolchain),
#        PUBLISH (default /mnt/project-files/toolchain/duckdb-ducklake-1f386d5)
#
# Steps: apt deps -> CRoaring 4.3.11 (/opt/roaring) -> libpq 18.7 (/opt/pq18; postgres_scanner
# calls PQclosePrepared and the libpq 18 OAuth hooks, Ubuntu noble ships 16) -> DuckDB release
# build through the ducklake repo's Makefile (extension-ci-tools) -> rpath fixup -> install.
set -euo pipefail

SRC=${SRC:-/tmp/src/s5}
JOBS=${JOBS:-3}
PREFIX=${PREFIX:-/opt/dlm-toolchain}
DUCKLAKE_REF=${DUCKLAKE_REF:-1f386d51}
WITH_ICEBERG=0
[[ "${1:-}" == "--iceberg" ]] && WITH_ICEBERG=1
export CMAKE_BUILD_PARALLEL_LEVEL=$JOBS

mkdir -p "$SRC/deps"

# 1. System packages (Ubuntu 24.04).
if command -v apt-get >/dev/null; then
  DEBIAN_FRONTEND=noninteractive apt-get install -y -q \
    build-essential cmake ninja-build git bison flex pkg-config \
    libssl-dev zlib1g-dev libsqlite3-dev patchelf ccache python3 >/dev/null
fi

# 2. CRoaring (DuckLake deletion vectors; the repo expects it from vcpkg as `roaring`).
if [[ ! -f /opt/roaring/lib/cmake/roaring/roaring-config.cmake ]]; then
  [[ -d "$SRC/deps/CRoaring" ]] || git clone --depth 1 -b v4.3.11 \
    https://github.com/RoaringBitmap/CRoaring.git "$SRC/deps/CRoaring"
  cmake -G Ninja -S "$SRC/deps/CRoaring" -B "$SRC/deps/CRoaring/build" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DENABLE_ROARING_TESTS=OFF -DBUILD_SHARED_LIBS=OFF -DCMAKE_INSTALL_PREFIX=/opt/roaring
  nice -n 10 ninja -C "$SRC/deps/CRoaring/build" -j"$JOBS" install
fi

# 3. libpq 18 (client library only).
if [[ ! -f /opt/pq18/lib/libpq.so.5 ]]; then
  [[ -d "$SRC/deps/pg18" ]] || git clone --depth 1 -b REL_18_7 \
    https://github.com/postgres/postgres.git "$SRC/deps/pg18"
  (cd "$SRC/deps/pg18" &&
    ./configure --prefix=/opt/pq18 --without-icu --without-readline --with-openssl CFLAGS="-O2 -fPIC" &&
    for d in src/include src/common src/port src/interfaces/libpq src/bin/pg_config; do
      nice -n 10 make -j"$JOBS" -C "$d" install
    done)
fi

# 4. DuckLake + DuckDB.
if [[ ! -d "$SRC/ducklake" ]]; then
  git clone -b v2.0-cyanoptera https://github.com/duckdb/ducklake.git "$SRC/ducklake"
fi
cd "$SRC/ducklake"
git checkout "$DUCKLAKE_REF"
git submodule update --init --recursive

HERE="$(dirname "$(readlink -f "$0")")"
EXTRA_CONFIGS="$HERE/duckdb-toolchain-static.cmake"
if [[ $WITH_ICEBERG == 1 ]]; then
  EXTRA_CONFIGS="$EXTRA_CONFIGS;$HERE/duckdb-toolchain-iceberg.cmake"
fi

CMAKE_PREFIX_PATH="/opt/pq18;/opt/roaring${EXTRA_PREFIX:+;$EXTRA_PREFIX}" PostgreSQL_ROOT=/opt/pq18 \
ENABLE_POSTGRES_SCANNER=1 ENABLE_SQLITE_SCANNER=1 GEN=ninja \
EXTRA_EXTENSION_CONFIGS="$EXTRA_CONFIGS" \
EXT_FLAGS="-DBUILD_UNITTESTS=0 -DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache ${EXT_FLAGS_EXTRA:-}" \
  nice -n 10 make release

BIN="$SRC/ducklake/build/release/duckdb"
# libpq 18 is a shared library; look for it next to the binary, in ../lib, then /opt/pq18/lib.
patchelf --set-rpath '$ORIGIN:$ORIGIN/../lib:/opt/pq18/lib' "$BIN"

# 5. Install.
mkdir -p "$PREFIX/bin" "$PREFIX/lib"
cp "$BIN" "$PREFIX/bin/duckdb"
cp -L /opt/pq18/lib/libpq.so.5 "$PREFIX/lib/libpq.so.5"
"$PREFIX/bin/duckdb" -c "select version(), extension_name, loaded from duckdb_extensions() where loaded order by 2"
