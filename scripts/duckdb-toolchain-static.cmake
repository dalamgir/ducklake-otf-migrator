# Extra DuckDB extension config for scripts/build-duckdb-toolchain.sh.
# ducklake's .github/config/extensions/postgres_scanner.cmake loads postgres_scanner but does not
# statically link it; extensions.duckdb.org is unreachable here, so link it into the shell too.
duckdb_extension_statically_link(postgres_scanner)
# The static postgres_scanner library does not carry its libpq dependency (only the loadable
# target links PostgreSQL::PostgreSQL), so link libpq into every executable/shared target.
find_package(PostgreSQL REQUIRED)
find_package(OpenSSL REQUIRED)
link_libraries(${PostgreSQL_LIBRARIES} OpenSSL::SSL OpenSSL::Crypto)
