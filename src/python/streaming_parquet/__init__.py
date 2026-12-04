"""streaming-parquet: live streaming of Arrow rows, written to Parquet
files in an archive, on the arrow_ring core. Schemas are Arrow schemas.

One class, Stream: create_stream() makes a stream this program writes,
connect() one it reads. Both read the same way; the write calls are an
error on a connected stream.

The writer is only for very fast, low-latency operations. It fills rows
with get_mutable_row, from_wire or append. commit() triggers worker
threads inside the library to forward the data, write the files, and
do everything slow; cut() triggers them too. A reader, in any thread,
calls one of the read calls, and it all just works.

    import streaming_parquet as sp

    ARCHIVE = "s3://my-bucket"   # a whole bucket, or a whole directory

    # ---- writing ------------------------------------------------------
    s = sp.create_stream(name, arrow_schema, archive=ARCHIVE,
            local_dir="/data/streams",                      # optional: written here first, then archived
            memory=sp.MemoryOptions(rows=rows),
            parquet=sp.ParquetOptions(checkpoint_seconds=15, archive_seconds=15, compression={...}),   # None = no files until start_parquet
            publish=True)                                   # False = internal: this process only
    row = s.get_mutable_row(); row.x = 1.0; s.commit()      # one row
    s.append(table_or_batch_or_dict)                        # many rows
    m = s.wire_map(entries); s.from_wire(m, frame); s.commit()
    s.cut(label=...)                     # end the file and archive it; next file carries label
    s.start_parquet(label, options), s.stop_parquet()   # parquet on and off, stream live
    s.publish(), s.unpublish()           # found and read by other processes, or internal
    s.local_dir_state(), s.archive_state(), s.memory_state()
    s.get_newest_row_number()            # the last row committed
    s.get_local_dir_row_number()         # the newest row in the local dir
    s.get_archive_row_number()           # the newest row in the archive
    s.get_in_progress_parquet_file()     # the file open now, or None
    s.close()

    # ---- reading: the same calls on every Stream ----------------------
    s = sp.connect(name, archive=ARCHIVE, memory=sp.MemoryOptions(rows=rows))
    s.newest_row()                       # one row: row.tv, row.x ...
    for row in s.cursor(): ...           # the rows this reader has not seen
    s.cursor().arrow_table()             #   the same rows as one table
    s.arrow_table(columns, rows, since)  # memory as one Arrow table
    s.duckdb_live(con)                   # memory as a DuckDB view, current
    s.duckdb_archive(con)                # the files as a DuckDB view
    s.duckdb_all(con)                    # memory plus the files, exact
    s.name, s.schema, s.memory_state(), s.close()
    s.connection_state()                 # .state, .reason: the link to the writer;
                                         #   None on a stream this program writes
    s.commit()                           # an error: this program does not write it

    # ---- a connected stream that writes files of its own --------------
    s = sp.connect(name, archive=ARCHIVE, own_archive="/data/copies",
            parquet=sp.ParquetOptions(...))      # None = no files until start_parquet
    s.start_parquet(label, options), s.stop_parquet(), s.cut(label)
    s.archive_state(), s.get_archive_row_number()

    # ---- module ---------------------------------------------------------
    sp.list_streams(archive=ARCHIVE)
    sp.create_playback_stream(name, parquet_path)
    sp.cut(label), sp.start_parquet(label), sp.stop_parquet()   # every local stream
    sp.close()

Not public: sequence numbers, the ring, record batches. Those are how
it works, not what it offers.
"""

import logging
import os
import threading

import pyarrow as pa

from ._diag import log_to_file  # noqa: F401 -- public API
from ._clock import set_clock  # noqa: F401 -- public API
from ._clock import run_start
from . import _catalog
from . import _owner
from . import _stall
from . import _tickets
from ._tickets import DEFAULT_PUBLIC_ARCHIVE, DEFAULT_LOCK_DIR  # noqa: F401 -- public API
from ._parquet_writer import ParquetWriter
from ._options import (MemoryOptions, ParquetOptions, LocalDirState,  # noqa: F401
                       ArchiveState, MemoryState, ConnectionState, View)
from ._stream import Stream, DEFAULT_ROW_GROUP_ROWS, KEEP_LABEL  # noqa: F401 -- public API
from ._connect import Cursor, _Feeder, _Copy  # noqa: F401
from ._files import _ring_sizes
from ._flight_server import start_flight_server

from arrow_ring import StaleReadError, PinStalledError  # noqa: F401 -- public

_diag = logging.getLogger("streaming_parquet")

# Module-level state
_lock = threading.Lock()
_flight_server = None
_flight_port = None
_streams = {}        # name -> Stream: the streams this process writes
_connections = {}    # id -> Stream: the connected streams
_feeders = {}        # id -> _Feeder: one for each fed stream


def list_streams(archive=None):
    """Names of the streams with a ticket under the archive (the argument,
    else $STREAMING_PARQUET_ARCHIVE, else the public demo bucket).
    Liveness is per-ticket; a listed name may be a dead publisher's
    stale ticket."""
    return _tickets.list_streams(archive if archive is not None
                                 else _tickets.resolve_archive())


def _ensure_flight_server():
    """Start the Flight server on first call. Returns (server, port)."""
    global _flight_server, _flight_port
    if _flight_server is None:
        _flight_server, _flight_port = start_flight_server()
    return _flight_server, _flight_port


def create_stream(name, schema, archive=None, local_dir=None,
                  memory=None, parquet=None, *, publish=True):
    """Create a stream this process writes.

    name:    the stream's whole path under the archive
             ("plant/line-1/press/fieldbus"): its files
             at <archive>/streams/<name>/, its ticket at
             <archive>/tickets/<name>.json, its Flight descriptor.
    schema:  pyarrow.Schema (nested structs, strings, lists -- the
             arrow_ring README has the type surface).
    archive: where readers find the stream and its files: a whole
             bucket ("s3://my-bucket") or a whole directory
             ("/mnt/shared/streams"); a prefix inside a bucket is
             refused. None (or $STREAMING_PARQUET_ARCHIVE unset) = no
             ticket and no archive: the stream is local + direct-ticket
             only, and its files, if any, stay in the local dir.
    local_dir: a directory on this machine's disk. Given: the files
             are written here first, at every checkpoint, and copied
             to the archive every ParquetOptions.archive_seconds, so
             the writer goes on through an outage of the archive and
             catches up after it. Not given (None): every checkpoint
             goes straight to the archive.
    memory:  MemoryOptions(rows, segment_bytes). None =
             the defaults: a ring of two parquet row groups.
    parquet: ParquetOptions(checkpoint_seconds, row_group_rows,
             row_group_seconds, archive_seconds, compression,
             catalog_copy_seconds): the tuning. None = no files until
             a start_parquet.
    publish: True = other processes can find the stream (its ticket in
             the archive) and read it (the Flight server). False = an
             internal stream: no ticket, not served; code in this
             process reads it with connect(name). Stream.publish() and
             Stream.unpublish() change it later.

    One writer per stream: a stream that is published, or that writes
    parquet, holds the stream's writer lock from then until it closes.
    An internal stream with no parquet holds none, so several processes
    can each have one of the same name.

    Returns a Stream. commit() on it triggers the library's worker
    threads; nothing slow runs on the caller's thread.
    """
    if not isinstance(schema, pa.Schema):
        raise TypeError(f"create_stream: schema must be a pyarrow.Schema, "
                        f"got {type(schema).__name__}")
    if memory is not None and not isinstance(memory, MemoryOptions):
        raise TypeError(f"create_stream: memory must be a MemoryOptions, "
                        f"got {type(memory).__name__}")
    if parquet is not None and not isinstance(parquet, ParquetOptions):
        raise TypeError(f"create_stream: parquet must be a ParquetOptions, "
                        f"got {type(parquet).__name__}")
    if archive is None:
        archive = _tickets.resolve_archive(for_write=True)
    if archive is not None:
        _tickets.parse_archive(archive)      # a whole bucket or directory, or refused now

    run = run_start()                    # the ticket's run, every file's sp_run
    _stall.start()                       # reports process stalls in the log
    with _lock:
        if name in _streams:
            raise ValueError(f"Stream '{name}' already exists")
        server, port = _ensure_flight_server()
    # Own the stream before the writer exists: the writer's recovery at start
    # finishes every leftover checkpoint, which is safe only for the owner.
    kind = None if archive is None else _tickets.parse_archive(archive)[0]
    # the writer's lock file is on this machine's disk
    if local_dir is not None:
        lock_dir = local_dir
    elif kind == "dir":
        lock_dir = _tickets.parse_archive(archive)[1]
    else:
        lock_dir = DEFAULT_LOCK_DIR
    from ._stream import _get_local_ip

    def claim():
        return _owner.claim(name, lock_dir, archive, _get_local_ip(), port, run)

    owner = claim() if publish or parquet is not None else None

    def make_writer(options):
        """The stream's ParquetWriter, started: built here at creation,
        or by the first start_parquet of a stream created with none."""
        writer = _writer_for(name, schema, archive, local_dir, options, run)
        if kind in ("s3", "dir"):
            # the catalog of the stream's finished files, in the archive
            folder = _tickets.stream_folder(archive, name)
            folder = folder if folder.endswith("/") else folder + "/"
            writer.catalog = _catalog.Catalog(
                name, folder,
                retry_s=options.archive_seconds,
                copy_s=options.catalog_copy_seconds)
            writer.catalog.on_listed = writer.cataloged
        writer.start()
        return writer

    # nowhere to write files: start_parquet says so at the call
    nowhere = (f"stream {name!r} has no archive and no local_dir: nowhere to "
               f"write parquet") if archive is None and local_dir is None else None
    try:
        writer = make_writer(parquet) if parquet is not None else None
        with _lock:
            if name in _streams:
                raise ValueError(f"Stream '{name}' already exists")
            stream = Stream(name, schema, server, port, run, memory=memory,
                            parquet=parquet, archive=archive,
                            local_dir=local_dir, writer=writer,
                            owner=owner, make_writer=make_writer,
                            nowhere=nowhere, publish=publish, claim=claim)
            if publish:
                server.register_stream(name, schema, stream)  # readers pull from it
            _streams[name] = stream
    except BaseException:
        if owner is not None:
            owner.release()
        raise
    return stream


def _writer_for(name, schema, archive, local_dir, parquet, run):
    """The ParquetWriter for a stream's archive and local dir.

    a local dir and an archive: written in the local dir, and copied to
        the archive name for name (the disk holds the rows through an
        outage of the archive)
    an archive, no local dir: written straight to the archive
    a local dir, no archive: the local dir is the only copy
    """
    import parquet_checkpoint
    opts = dict(parquet.compression or {})
    kind, where = (None, None) if archive is None else _tickets.parse_archive(archive)
    if kind == "s3":
        archive_sink = parquet_checkpoint.S3Sink(where)
    elif kind == "dir":
        archive_sink = None if local_dir is None else parquet_checkpoint.DirSink(where)
    elif kind == "sink":
        archive_sink = where
    else:
        archive_sink = None
    if local_dir is None:
        if kind == "dir":
            return ParquetWriter(name, schema, run, base_dir=where, **opts)
        if archive_sink is None:
            raise ValueError(f"create_stream({name!r}): no archive and no "
                             f"local_dir: nowhere to write parquet")
        return ParquetWriter(name, schema, run, sink=archive_sink, **opts)
    return ParquetWriter(name, schema, run, base_dir=local_dir,
                         archive_sink=archive_sink, **opts)


def create_playback_stream(name, parquet_path, *,
                           timestamp_column='tv',
                           latency_s=0.0,
                           memory=None,
                           clock=None,
                           archive=None):
    """Register a local Stream backed by a recorded parquet. Pre-loads
    EVERY row into the ring at startup (bulk append -- the C memcpy
    ingest), then sets a playback clock so readers only see rows whose
    `row[timestamp_column] <= clock() - latency_s`.

    Reader-side time gating handles all visibility -- the writer is
    dead-simple: one bulk load, then done. As the clock advances, more
    rows become visible automatically.

    memory defaults to a ring the size of the parquet so the full
    recording fits (the right default for replay). The schema is the
    parquet's schema -- any type the ring supports plays back.

    Use case: replay-mode daemons that need a recorded stream to appear
    live: a replay registers
    create_playback_stream("probe/voltages", "...parquet",
    timestamp_column="arrival", archive=<the run's directory>) and the
    daemon's connect() with the same archive just works.
    """
    import pyarrow.parquet as pq

    table = pq.read_table(parquet_path)
    if memory is None:
        memory = MemoryOptions(rows=max(1, table.num_rows))

    stream = create_stream(name, table.schema, archive=archive, memory=memory,
                           parquet=None)

    # Mark as playback BEFORE the load so no reader ever sees unclamped
    # rows. clock defaults to the wall clock; pass a replay-aware
    # clock for replay use.
    from ._clock import now as _lib_now
    base_clock = clock if clock is not None else _lib_now
    if latency_s:
        clock_fn = lambda: base_clock() - latency_s
    else:
        clock_fn = base_clock
    stream._data.set_playback_clock(timestamp_column, clock_fn)

    if table.num_rows > 0:
        stream.append(table)
    return stream


def connect(name=None, archive=None, memory=None, columns=None, ticket=None,
            parquet=None, own_archive=None):
    """Connect to a stream for reading (non-blocking). Returns a Stream:
    the same class create_stream() returns, with the same read calls.
    Its write calls are an error: this program does not write it.

    Where its rows come from:
      - If `name` is a stream this process writes (and `archive` names no
        other archive), the connected stream reads that stream's own
        ring in place. Zero copies, no Flight loopback, no threads.
        `memory` is accepted and has no effect: it is the writer's
        ring, as the writer sized it (so the same call works whether
        the stream is written here or elsewhere). Closing the connected
        stream does not close the writer's.
      - Otherwise a Flight feeder fills a ring of its own: `memory.rows`
        sizes it (default two DuckDB row groups, 245,760 rows), `columns`
        may request a top-level field subset. The feeder polls the
        ticket at <archive>/tickets/<name> (archive: the argument, else
        $STREAMING_PARQUET_ARCHIVE, else the public demo bucket) -- or
        takes `ticket` directly, no discovery involved.

    `name` may be a fully-qualified stream URI
    ("s3://bucket/streams/air/dfw"): the archive rides in the name.

    A connected stream that writes files: `own_archive` names an archive of
    its own, and the rows it receives are written to
    <own_archive>/streams/<name>/ as a stream's are, with the row
    numbers and the run the writer gave them. `parquet` (a
    ParquetOptions) writes them from the first row received; without it
    no file is written until `s.start_parquet(label, options)`. The
    files are plain parquet files: no ticket and no catalog names them,
    and they are written straight into the archive (no local_dir). It cannot
    be the archive the stream is in: that folder is the writer's. Such a
    stream has memory of its own, also for a stream of this process.

    Check `s.connection_state().state`: "streaming" means rows flow;
    "archive-unreachable", "no-ticket", "waiting", "connecting",
    "reconnecting" say why not, and `.reason` says it in words.
    """
    if name is None and ticket is None:
        raise ValueError("connect() requires name or ticket")
    if memory is not None and not isinstance(memory, MemoryOptions):
        raise TypeError(f"connect: memory must be a MemoryOptions, got "
                        f"{type(memory).__name__}")

    if name is not None and "://" in name and "/streams/" in name:
        archive, name = _tickets.parse_stream_uri(name)
    if archive is not None:
        _tickets.parse_archive(archive)      # refused now, not in the feeder thread
    if parquet is not None and not isinstance(parquet, ParquetOptions):
        raise TypeError(f"connect: parquet must be a ParquetOptions, got "
                        f"{type(parquet).__name__}")
    shown = name if name is not None else ticket.get("name")
    if parquet is not None and own_archive is None:
        raise ValueError(
            f"connect({shown!r}): a reader with parquet= needs "
            f"own_archive=: the archive its files go to")
    if own_archive is not None:
        _tickets.parse_archive(own_archive)
        reads = archive if archive is not None else (
            None if ticket is not None else _tickets.resolve_archive())
        if reads is not None and _same_archive(own_archive, reads):
            raise ValueError(
                f"connect({shown!r}): own_archive {own_archive!r} is "
                f"the archive the stream is in, and streams/{shown}/ there "
                f"holds its writer's files. Give this reader an archive of "
                f"its own for its files")

    # Local fast path: the stream is published here, and the caller
    # names no other archive.
    if ticket is None and name is not None and own_archive is None:
        with _lock:
            local = _streams.get(name)
        if local is not None and (archive is None or archive == local._archive):
            if columns is not None:
                raise ValueError(
                    f"connect({name!r}): column subsets are a remote "
                    f"feature; a local connect reads the publisher's ring")
            a = Stream._connect(name, shared=local,
                                on_close=_forget_connection)
            with _lock:
                _connections[id(a)] = a
            return a

    # Remote path: spin up a feeder.
    if ticket is not None:
        resolved_name = ticket["name"]
        feeder_archive = None              # direct ticket: no discovery
    else:
        resolved_name = name
        feeder_archive = archive if archive is not None else _tickets.resolve_archive()

    def local(name=resolved_name, archive=archive):
        """(the stream of this name in this process or None, True when
        this process has a stream in the name's folder): what a waiting
        reader looks at before the archive, at every poll."""
        folder = name.rpartition("/")[0] + "/"
        with _lock:
            s = _streams.get(name)
            in_folder = any(n.startswith(folder) for n in _streams)
        if s is not None and (s._closed or columns is not None
                              or own_archive is not None
                              or not (archive is None or archive == s._archive)):
            s = None
        return s, in_folder

    memory = memory or MemoryOptions()
    # the reader's ring: as a stream's, it holds two row groups of the
    # files it writes
    capacity = _ring_sizes(resolved_name, memory.rows,
                           parquet.row_group_rows if parquet else None)[0]
    copy = (None if own_archive is None else
            _Copy(resolved_name, own_archive, parquet, capacity))
    feeder = _Feeder(resolved_name, ticket=ticket, archive=feeder_archive,
                     capacity=capacity, copy=copy,
                     columns=columns, segment_bytes=memory.segment_bytes,
                     local=local if ticket is None else None,
                     who=(f"connect({name!r})" if ticket is None
                          else f"connect(ticket={resolved_name!r})"))
    a = Stream._connect(resolved_name, feeder=feeder,
                        on_close=_forget_connection)
    if feeder_archive is not None:
        from ._views import TicketSource

        def memory_chunks(lo, a=a):
            return a._require().iter_chunks(lo)
        a._source = TicketSource(resolved_name, feeder_archive, revisions=feeder,
                                 run=lambda: feeder._run, memory=memory_chunks,
                                 window=lambda a=a: a._require().window())
    with _lock:
        _feeders[id(feeder)] = feeder
        _connections[id(a)] = a
    return a


def _same_archive(a, b):
    """True when two archive names are one place."""
    def place(archive):
        kind, where = _tickets.parse_archive(archive)
        if kind == "dir":
            where = os.path.realpath(where)
        return kind, where
    try:
        return place(a) == place(b)
    except Exception:
        return False


def _forget_stream(stream):
    """Remove a closed Stream from the registry (its own close calls
    this) so the name can be created again."""
    with _lock:
        if _streams.get(stream.name) is stream:
            _streams.pop(stream.name)


def _forget_connection(a, feeder=None):
    """Remove a closed connected stream, and its feeder."""
    with _lock:
        _connections.pop(id(a), None)
        if feeder is not None:
            _feeders.pop(id(feeder), None)


def _get_streams():
    """Dict of the open streams this process writes (read-only view),
    keyed by name."""
    with _lock:
        return dict(_streams)


def __getattr__(name):
    if name == "streams":
        return _get_streams()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def cut(label=KEEP_LABEL):
    """Cut the archive on every local stream: the current file ends at
    the last committed row, the next committed row begins a new one
    named by the time of this call. `label` names the next file's suffix
    on every stream: omitted keeps each stream's current label, None
    clears it, a string sets it. See Stream.cut."""
    with _lock:
        stream_list = list(_streams.values())
    for stream in stream_list:
        stream.cut(label)


def start_parquet(label=None, options=None):
    """Start a new file on the local streams: each opens a fresh file
    with `label` in its name, holding the rows committed from this
    moment. Readers are unaffected.

    With `options` (a ParquetOptions): every local stream, and each gets
    those options. Without: the streams that have parquet options; a
    stream that has none wants no files and is left alone."""
    with _lock:
        stream_list = list(_streams.values())
    for stream in stream_list:
        if options is not None or stream.parquet_options is not None:
            stream.start_parquet(label=label, options=options)


def stop_parquet():
    """End archiving on every local stream. Rows still flow to readers
    and memory; only the files pause until the next start_parquet()."""
    with _lock:
        stream_list = list(_streams.values())
    for stream in stream_list:
        stream.stop_parquet()


def close():
    """Close all streams and connections, shut down Flight.

    Streams do a final cut on close, then subscribers get up to 2s to
    consume pending batches before the Flight server shuts down.
    """
    global _flight_server, _flight_port
    import threading
    import time as _time

    with _lock:
        connections = list(_connections.values())
        feeder_list = list(_feeders.values())
        stream_list = list(_streams.values())

    for a in connections:
        try:
            a.close()
        except Exception:
            pass

    # Close remote feeders (stops Flight receive threads). Parallel,
    # but JOINED: an unclosed Flight client leaves a gRPC finalizer
    # that blocks interpreter shutdown forever.
    closers = []
    for feeder in feeder_list:
        t = threading.Thread(target=feeder.close, daemon=True)
        t.start()
        closers.append(t)
    deadline = _time.monotonic() + 3.0
    for t in closers:
        t.join(timeout=max(0.1, deadline - _time.monotonic()))
        if t.is_alive():
            _diag.error("close: a feeder did not close within 3s "
                        "(its Flight client may pin shutdown)")

    # Close local streams concurrently (each: final cut, the closing
    # archive pass -- a second of S3 round trips per stream -- the ticket
    # delete). Joined: the files must be finished in both places before
    # the process ends.
    def _close_stream(stream):
        try:
            stream.close()
        except Exception:
            pass
    closers = [threading.Thread(target=_close_stream, args=(s,), daemon=True)
               for s in stream_list]
    for t in closers:
        t.start()
    deadline = _time.monotonic() + 15.0
    for t in closers:
        t.join(timeout=max(0.1, deadline - _time.monotonic()))
        if t.is_alive():
            _diag.error("close: a stream did not close within 15s")

    with _lock:
        _streams.clear()
        _connections.clear()
        _feeders.clear()

        server = _flight_server

    # Readers pull, so there is nothing to drain: shut down -- joined
    # for the same reason as the feeders above.
    if server is not None:
        t = threading.Thread(target=server.shutdown, daemon=True)
        t.start()
        t.join(timeout=3.0)
        if t.is_alive():
            _diag.error("close: Flight server did not shut down "
                        "within 3s")

    with _lock:
        _flight_server = None
        _flight_port = None

    # Shut down the shared worker pool last (after streams have queued
    # any final close tasks).
    from ._worker_pool import shutdown_pool
    try:
        shutdown_pool()
    except Exception:
        pass


# An unclean exit (sys.exit with streams open) must still tear down:
# pyarrow/gRPC register weakref finalizers that block interpreter
# shutdown forever while a Flight server/client lives. Plain atexit is
# TOO LATE -- daemon threads can no longer run by then, so the gRPC
# teardown they must service deadlocks anyway (measured: explicit
# close exits in 2s, atexit close still hangs). threading's earlier
# exit hook (what concurrent.futures uses) runs before thread
# shutdown, while everything can still make progress.
import threading as _threading
_threading._register_atexit(close)
