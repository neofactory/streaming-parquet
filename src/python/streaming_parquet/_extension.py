"""The parquet_checkpoint extension: DuckDB's own parquet scan over an
unfinished file, through the pqc:// paths the ticket lists.

    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.sql("SELECT ... FROM read_parquet('pqc://<archive>/streams/<name>/<file>.parquet.ckpt')")

DuckDB loads an extension it did not sign only on a connection opened
with allow_unsigned_extensions (the command line: duckdb -unsigned); the
setting cannot be turned on for a connection already open. Until DuckDB
signs the extension (a community extension), every connection a view is
given opens that way. load() says so when it does not.

A build of the extension serves one exact DuckDB version on one
platform. load() takes the first of these that is there:

    1. the build in this checkout's src/duckdb/ (see its README);
    2. the file install() put on this machine: the one GitHub built for
       this DuckDB version and platform, from the repository's release

           python3 -m streaming_parquet.install_extension

Nothing is fetched unless that command (or install()) is run.
"""

import hashlib
import os
import tempfile
import urllib.request

import duckdb

#: where GitHub's builds are: one release for each DuckDB version
RELEASES = "https://github.com/neofactory/streaming-parquet/releases/download"
#: where install() puts a file, under a folder for the DuckDB version
#: and platform
INSTALLED = os.path.join(os.path.expanduser("~"), ".cache", "streaming-parquet",
                         "duckdb-extension")

SOURCE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "duckdb")
PATH = os.path.join(SOURCE, "build", "release", "extension",
                    "parquet_checkpoint", "parquet_checkpoint.duckdb_extension")


def _one(con, sql):
    """The single row of `sql`, read to the end: DuckDB 2.0 refuses
    con.sql() and register() while an execute() result is unread."""
    rows = con.execute(sql).fetchall()
    return rows[0] if rows else None


def load(con, who):
    """Load the parquet_checkpoint extension into `con`, once. `who`
    names the caller for the error: e.g. "duckdb_all('probe/voltages')"."""
    got = _one(con, "SELECT loaded FROM duckdb_extensions() "
                    "WHERE extension_name = 'parquet_checkpoint'")
    if got is not None and got[0]:
        return
    if not _one(con, "SELECT current_setting('allow_unsigned_extensions')")[0]:
        raise RuntimeError(
            f"{who}: the DuckDB connection was opened without "
            f"allow_unsigned_extensions, so DuckDB refuses the "
            f"parquet_checkpoint extension that reads unfinished files "
            f"(DuckDB has not signed it). Open the connection with "
            f"duckdb.connect(config={{\"allow_unsigned_extensions\": \"true\"}}) "
            f"(the command line: duckdb -unsigned); the setting cannot be "
            f"turned on for a connection already open.")
    path = find(con)
    if path is None:
        raise RuntimeError(
            f"{who}: the parquet_checkpoint extension that reads unfinished "
            f"files is not on this machine: no {PATH} and no "
            f"{installed_path(con)}. Get the one GitHub built for DuckDB "
            f"{duckdb.__version__} on {platform(con)} with: python3 -m "
            f"streaming_parquet.install_extension. Or build it as "
            f"{SOURCE}/README.md says.")
    try:
        con.execute(f"LOAD '{path}'")
    except duckdb.Error as e:
        raise RuntimeError(
            f"{who}: DuckDB {duckdb.__version__} could not load the "
            f"parquet_checkpoint extension {path}: {e}") from e


def platform(con=None):
    """DuckDB's name for this machine's platform: linux_amd64,
    osx_arm64, windows_amd64 ..."""
    return _one(con or duckdb.connect(), "PRAGMA platform")[0]


def installed_path(con=None):
    """Where install() puts the file for this DuckDB version and
    platform."""
    return os.path.join(INSTALLED, f"v{duckdb.__version__}", platform(con),
                        "parquet_checkpoint.duckdb_extension")


def find(con=None):
    """The extension file load() takes, or None: this checkout's build,
    then the installed file."""
    for path in (PATH, installed_path(con)):
        if os.path.exists(path):
            return path
    return None


def _fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": "streaming-parquet"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.read()
    except OSError as e:
        raise RuntimeError(f"install_extension: could not get {url}: {e}") from e


def install(releases=RELEASES):
    """Get the extension GitHub built for this DuckDB version and
    platform from the repository's release, check it against the
    release's SHA256SUMS, check that DuckDB loads it, and put it where
    load() finds it. Returns the path. Raises RuntimeError with the
    reason when any of that fails; then nothing is put in place."""
    version, plat = duckdb.__version__, platform()
    release = f"{releases}/parquet_checkpoint-duckdb-v{version}"
    name = f"parquet_checkpoint.{plat}.duckdb_extension"
    sums = _fetch(f"{release}/SHA256SUMS").decode("utf-8", "replace")
    want = {parts[-1].lstrip("*"): parts[0]
            for parts in (line.split() for line in sums.splitlines()) if len(parts) == 2}
    if name not in want:
        raise RuntimeError(
            f"install_extension: the release for DuckDB {version} has no "
            f"build for {plat}: {release}/SHA256SUMS lists {sorted(want)}")
    body = _fetch(f"{release}/{name}")
    got = hashlib.sha256(body).hexdigest()
    if got != want[name]:
        raise RuntimeError(
            f"install_extension: {release}/{name} has SHA-256 {got}, and "
            f"SHA256SUMS says {want[name]}: not installed")
    path = installed_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # DuckDB loads a file only under the extension's own file name: the
    # check is made on a file of that name in a folder of its own
    folder = tempfile.mkdtemp(dir=os.path.dirname(path), prefix="new-")
    tmp = os.path.join(folder, os.path.basename(path))
    try:
        with open(tmp, "wb") as f:
            f.write(body)
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        try:
            con.execute(f"LOAD '{tmp}'")
        except duckdb.Error as e:
            raise RuntimeError(
                f"install_extension: DuckDB {version} could not load "
                f"{release}/{name}: {e}: not installed") from e
        finally:
            con.close()
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
        os.rmdir(folder)
    return path
