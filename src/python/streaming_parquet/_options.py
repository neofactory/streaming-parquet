"""The option objects and the named results of the public API.

Options, given once at create_stream / connect:

    MemoryOptions(rows, segment_bytes)
    ParquetOptions(checkpoint_seconds, row_group_rows, row_group_seconds,
                   archive_seconds, compression, catalog_copy_seconds)

A name that ends in Options is given; a name that ends in State is read
back.

Results, read whenever a host wants them:

    LocalDirState  the local dir's standing
    ArchiveState   the archive's standing
    MemoryState    what the stream holds in memory
    ConnectionState  a connected stream's link to its writer
    View           a DuckDB view registered on a connection

Named objects with attributes, not dicts: a misspelled attribute is an
AttributeError at the call site, not a KeyError somewhere later.
"""

from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass(frozen=True)
class MemoryOptions:
    """How much a stream keeps in memory.

    rows: rows the ring holds. None = the library default, two
          parquet row groups (245,760 rows).
    segment_bytes: the variable-width pool's segment size (tests).
    """
    rows: Optional[int] = None
    segment_bytes: Optional[int] = None


@dataclass(frozen=True)
class ParquetOptions:
    """How a stream's rows are written to parquet. Where is the archive
    and the local dir, given to create_stream; this is the tuning.

    checkpoint_seconds: the interval of the checkpoints; a crash of the
            program loses at most this many seconds. None = a
            checkpoint with each row group only.
    row_group_rows: rows per parquet row group. None = DuckDB's
            122,880. Also sizes the ring at two row groups when MemoryOptions
            gives no rows.
    row_group_seconds: also end a row group after this long. None =
            by rows only.
    archive_seconds: the interval of the pass that copies the local dir
            to the archive: the archive is at most this far behind. A
            finished file is also copied at once (a cut does not wait
            for the interval). With no local dir every checkpoint goes
            straight to the archive, and this is only the interval at
            which a failed write of the catalog is tried again.
    compression: dict forwarded to the parquet writer (compression,
            compression_level, use_dictionary, column_encoding).
    catalog_copy_seconds: the interval of the catalog's dated copies,
            catalog.<YYYYMMDD-HHMMSS>.sqlite beside it, each made only
            if the catalog changed since the newest one. None = no copies.
    """
    checkpoint_seconds: Optional[float] = None
    row_group_rows: Optional[int] = None
    row_group_seconds: Optional[float] = None
    archive_seconds: float = 5.0
    compression: dict = field(default_factory=dict)
    catalog_copy_seconds: Optional[float] = 86400.0


@dataclass(frozen=True)
class LocalDirState:
    """The local dir's standing: the writes of a stream that has one.
    A failing local dir means rows are nowhere but the ring.
    location: the stream's folder in the local dir."""
    failing: bool
    error: Optional[str]
    location: Optional[str]


@dataclass(frozen=True)
class ArchiveState:
    """The archive's standing.

    failing, error: the last write to the archive failed, and why. For
        a stream with a local dir that is the copy from it, and loses
        nothing: the rows wait in the local dir. For a stream with no
        local dir it is the writes themselves: rows are nowhere but
        the ring.
    location: the stream's folder in the archive.
    not_archived: the names of the files finished in the local dir that
        the archive does not have whole yet (always empty with no
        local dir).
    catalog_error: the catalog's last failure, None when it lists every
        finished file (or the stream keeps none); a failing catalog
        loses no rows, readers just see the newest files late."""
    failing: bool
    error: Optional[str]
    location: Optional[str]
    not_archived: list = field(default_factory=list)
    catalog_error: Optional[str] = None


@dataclass(frozen=True)
class ConnectionState:
    """A connected stream's link to its writer.

    state: "streaming" when the stream is connected and memory has
        every row its writer had committed when the connection was
        made, of those the reader asked for (connect(backfill=True):
        the whole backfill; after a lost connection, the rows of the
        outage). Else why it is not:
        "archive-unreachable" (the archive cannot be read), "no-ticket"
        (the archive has no ticket of that name: no writer yet),
        "waiting" (the ticket is stale: the writer appears dead),
        "connecting", "reconnecting" (the connection was lost; both
        also while the rows from before the connection arrive), or
        "closed".
    reason: the same in words, for a display or a log; None while
        streaming."""
    state: str
    reason: Optional[str]


@dataclass(frozen=True)
class MemoryState:
    """What the stream holds in memory right now.

    rows:                committed rows readable from memory
    rows_only_in_memory: of those, rows in no file yet, in the local dir
                         or in the archive (0 for a reader with no
                         output archive)
    capacity:            rows the ring can hold
    lost_rows:           rows that left memory before they were written
                         to a file, since the stream began. It never
                         resets. 0 for a stream that writes no files.
    """
    rows: int
    rows_only_in_memory: int
    capacity: int
    lost_rows: int = 0


class View:
    """A DuckDB view registered on a connection by a duckdb_* call:
    `con.sql(f"select ... from {view.name}")`. close() drops it."""

    def __init__(self, con, name, unregister=None):
        self.name = name
        self._con = con
        self._unregister = unregister
        self._closed = False

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._con.execute(f'DROP VIEW IF EXISTS "{self.name}"')
        except Exception:
            pass
        if self._unregister is not None:
            try:
                self._unregister()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __repr__(self):
        return f"View({self.name!r})"
