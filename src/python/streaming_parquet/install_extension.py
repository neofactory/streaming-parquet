"""Put the parquet_checkpoint DuckDB extension on this machine: the one
GitHub built for this DuckDB version and platform.

    python3 -m streaming_parquet.install_extension

The views that read unfinished files (duckdb_archive, duckdb_all) need
it. See _extension.py.
"""
import sys

import duckdb

from . import _extension


def main():
    try:
        path = _extension.install()
    except RuntimeError as e:
        sys.exit(str(e))
    print(f"parquet_checkpoint for DuckDB {duckdb.__version__} on "
          f"{_extension.platform()}: {path}")


if __name__ == "__main__":
    main()
