# For GitHub's build of the DuckDB extension alone (see the Makefile
# beside this file): the extension is in src/duckdb.
duckdb_extension_load(parquet_checkpoint
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}/src/duckdb
)
