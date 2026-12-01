# For GitHub's build of the DuckDB extension alone
# (.github/workflows/extension.yml): DuckDB's workflow runs make at the
# top of the repository, with DuckDB in ./duckdb and its build tools in
# ./extension-ci-tools, which it fetches itself. The extension is in
# src/duckdb; to build it on your machine, see src/duckdb/README.md.
PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXT_NAME=parquet_checkpoint
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

include extension-ci-tools/makefiles/duckdb_extension.Makefile
