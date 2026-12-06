# Optional second build of scripts/build-duckdb-toolchain.sh (--iceberg): add avro + iceberg at the
# commits DuckDB 8d78114 pins in .github/config/extensions/{avro,iceberg}.cmake, statically linked
# so iceberg_scan works without extensions.duckdb.org. iceberg only needs CRoaring at build time;
# avro builds its vendored avro-c against system jansson/lzma/snappy/zlib/zstd/bzip2.
duckdb_extension_load(avro
        GIT_URL https://github.com/duckdb/duckdb-avro
        GIT_TAG 4176191c961fe5c0763976b8b869e30ba0e93054
        SUBMODULES "third_party/avro-c"
        APPLY_PATCHES
)
duckdb_extension_load(iceberg
        GIT_URL https://github.com/duckdb/duckdb-iceberg
        GIT_TAG f979b5b28a044c49c38a26636ac01bc1f7047fa5
)
duckdb_extension_statically_link(avro iceberg)
