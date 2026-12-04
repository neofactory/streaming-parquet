"""Connection: the read face of a stream, local or remote.

connect() (in __init__) returns a Connection either way:

  LOCAL  -- the named stream is published in this process: the Connection
            wraps the publisher's own _StreamData. Zero copies, no
            Flight loopback, no threads. Memory is the publisher's
            business and must not be passed.
  REMOTE -- a _Feeder owns a Flight receive thread that fills a local
            _StreamData ring via append_batch (the C memcpy ingest).
            One feeder per connection; closing the Connection stops it.

A feeder's rules (where the writer is, when to wait, when to start
again on a fresh ring, what to log) are the stream core's: src/core/sp.h,
THE READER. A waiting feeder looks among this process's streams at
every poll, before the archive, and reads one it finds in place.

The read surface is identical in both cases because both cases ARE a
ring, and a Stream reads through the same face. Consumers poll;
nothing calls them back (house polling idiom).

    a.newest_row()                       one row, or None while empty
    for row in a.cursor(): ...           the rows this reader has not seen
    a.cursor().arrow_table()             the same rows as one table
    a.arrow_table(columns, rows, since)  memory as one Arrow table
    a.duckdb_live(con)                   memory as a DuckDB view, current
    a.duckdb_archive(con)                the files as a DuckDB view
    a.duckdb_all(con)                    memory plus the files, exact
    a.memory_state()                     rows held, rows not on disk
    a.name, a.schema, a.state, a.reason, a.close()
    a.start_parquet(label, options), a.stop_parquet(), a.cut(label)
    a.archive_state(), a.get_archive_row_number()
                                    # a reader with a own_archive

Feeder states (connection.state):
    "archive-unreachable" -- the archive can't be read (remote)
    "no-ticket"    -- archive readable, no ticket there (remote)
    "waiting"      -- have a stale ticket, publisher appears dead (remote)
    "connecting"   -- attempting Flight connection (remote)
    "streaming"    -- data flowing (always, for local)
    "reconnecting" -- lost connection, retrying with backoff (remote)
    "closed"       -- shut down (or local publisher closed)
"""

import os
import re
import threading
import time

import pyarrow as pa
import pyarrow.flight as flight

from arrow_ring import StaleReadError

from ._diag import _diag
from ._options import ArchiveState, MemoryState, ParquetOptions, View
from ._files import Files, KEEP_LABEL, WriteState, _ring_sizes
from ._stream_data import _StreamData
from . import _tickets

# How often the feeder re-reads the ticket while unconnected.
TICKET_POLL_INTERVAL = 1.0


def _safe(name):
    return re.sub(r'\W+', '_', name)


def _empty_table(schema, columns=None):
    if schema is None:
        return pa.table({})
    fields = [f for f in schema if columns is None or f.name in columns]
    return pa.table({f.name: pa.array([], type=f.type) for f in fields})


class Cursor:
    """A reader's position in a stream's memory: iterating it yields the
    rows committed since the last pass, as rows; arrow_table() gives
    them as one table. Starts at the newest row, or at the first row at
    or after `since=(column, value)`. Rows recycled before this reader
    saw them are counted in `lost`. On a publisher restart (a new run)
    the stream's row numbering starts over; the cursor follows today's
    rule and the reader's ring is replaced underneath it."""

    def __init__(self, connection, since=None, columns=None):
        self._a = connection
        self._columns = list(columns) if columns else None
        self.lost = 0
        d = connection._resolve()
        self._data = d
        self._next = 0
        if d is not None:
            newest = d.newest_visible_seq()
            if since is None:
                self._next = newest + 1
            else:
                column, value = since
                seq = d.seq_at_or_after(column, value)
                self._next = seq if seq >= 0 else newest + 1

    def _current(self):
        d = self._a._resolve()
        if d is not self._data:
            # a fresh ring (publisher restart): start from its oldest
            self._data = d
            self._next = d.oldest_seq if d is not None else 0
        return d

    def __iter__(self):
        d = self._current()
        if d is None:
            return
        newest = d.newest_visible_seq()
        seq = self._next
        while seq <= newest:
            try:
                row = d.read_row(seq)
            except StaleReadError:
                oldest = d.oldest_seq
                if oldest > seq:
                    self.lost += oldest - seq
                    seq = oldest
                    continue
                break                   # not yet visible (playback clock)
            self._next = seq + 1
            yield row
            seq += 1

    def arrow_table(self, columns=None):
        """The unread rows as one table, and the cursor moves past them.
        Zero copy: the table pins its own rows, and no others, until it
        is dropped."""
        d = self._current()
        cols = list(columns) if columns else self._columns
        if d is None:
            return _empty_table(None)
        hi = d.newest_visible_seq() + 1
        if hi <= self._next:
            return _empty_table(d.schema, cols)
        rs = d.pin(self._next, hi)
        if rs.lo > self._next:                  # recycled before this pass
            self.lost += rs.lo - self._next
        if rs.hi <= rs.lo:
            rs.release()
            return _empty_table(d.schema, cols)
        t = rs.detach()
        self._next = rs.hi
        return t.select(cols) if cols else t


class Connection:
    """Read face over a _StreamData. See module docstring."""

    def __init__(self, data=None, feeder=None, on_close=None,
                 archive_location=None, only_in_memory=None, lost_rows=None,
                 source=None, run=None):
        self._data = data          # _StreamData (local) or None until the
        self._feeder = feeder      #   remote feeder discovers the schema
        self._source = source      # _views.TicketSource, or None (no archive)
        # callable -> the run the memory's rows belong to
        self._run_fn = run or ((lambda: feeder._run) if feeder is not None
                               else (lambda: None))
        self._on_close = on_close
        self._closed = False
        self._archive_location_fn = archive_location   # callable -> the stream's folder in the archive
        self._only_in_memory_fn = only_in_memory       # callable -> rows in no Parquet file yet
        self._lost_rows_fn = lost_rows                 # callable -> rows lost before a write

    # ---- identity / state ----------------------------------------------

    @property
    def name(self):
        d = self._resolve()
        return d.name if d is not None else (
            self._feeder.name if self._feeder else None)

    @property
    def schema(self):
        d = self._resolve()
        return d.schema if d is not None else None

    @property
    def state(self):
        if self._closed:
            return "closed"
        if self._feeder is not None:
            return self._feeder.state
        if self._data is None or self._data.closed:
            return "closed"
        return "streaming"

    def is_connected(self):
        return self.state == "streaming"

    def _resolve(self):
        """Remote connections get their _StreamData from the feeder --
        re-checked every call, because a new run (publisher respawn)
        swaps in a fresh ring."""
        if self._feeder is not None:
            d = self._feeder.data
            if d is not None:
                self._data = d
        return self._data

    def _require(self):
        d = self._resolve()
        if d is None:
            raise StaleReadError(
                f"connect({self.name!r}): not yet connected (state="
                f"{self.state})")
        return d

    # ---- the read surface (identical local/remote) ------------------------

    def newest_row(self):
        """The newest visible row, or None while the stream is empty or
        not yet connected."""
        d = self._resolve()
        if d is None:
            return None
        seq = d.newest_visible_seq()
        if seq < 0:
            return None
        try:
            return d.read_row(seq)
        except StaleReadError:
            return None

    def cursor(self, since=None, columns=None):
        """The rows this reader has not seen: iterate for rows, or
        .arrow_table() for all of them as one table. since=(column,
        value) starts at the first row at or after that value."""
        return Cursor(self, since=since, columns=columns)

    def arrow_table(self, columns=None, rows=None, since=None):
        """Memory as one Arrow table, zero copy: the table pins the
        rows it holds, and no others, until it is dropped (drop it or
        copy it; a numpy view of a column keeps it).

        No selector: the rows not yet on disk. On a reader with no
        archive of its own, everything it holds.
        rows=N: the newest N rows, fewer if memory holds fewer.
        since=(column, value): from the first row at or after `value`.
        columns: a subset of the columns."""
        d = self._resolve()
        cols = list(columns) if columns else None
        if d is None:
            return _empty_table(None)
        # The selector names the seq range first; the pin covers that
        # range and nothing else.
        hi = d.newest_visible_seq() + 1
        lo = d.oldest_seq
        if since is not None:
            column, value = since
            seq = d.seq_at_or_after(column, value)
            lo = max(lo, seq) if seq >= 0 else hi
        elif rows is not None:
            lo = max(lo, hi - int(rows))
        elif self._only_in_memory_fn is not None:
            lo = max(lo, hi - int(self._only_in_memory_fn()))
        if hi <= lo:
            return _empty_table(d.schema, cols)
        rs = d.pin(lo, hi)
        if rs.hi <= rs.lo:
            rs.release()
            return _empty_table(d.schema, cols)
        t = rs.detach()
        return t.select(cols) if cols else t

    def memory_state(self):
        d = self._resolve()
        if d is None:
            return MemoryState(rows=0, rows_only_in_memory=0, capacity=0)
        newest = d.newest_visible_seq()
        held = 0 if newest < 0 else newest - d.oldest_seq + 1
        only = int(self._only_in_memory_fn()) if self._only_in_memory_fn else 0
        lost = int(self._lost_rows_fn()) if self._lost_rows_fn else 0
        return MemoryState(rows=held, rows_only_in_memory=min(only, held),
                           capacity=d.ring.capacity, lost_rows=lost)

    # ---- DuckDB views ------------------------------------------------------

    def duckdb_live(self, con, name=None, row_ids=False):
        """Memory as a DuckDB view that stays current: register once,
        every query sees the current rows. A scan reads memory a chunk
        at a time and pins only the chunk in hand, so a query holds
        nothing of the ring between chunks, however long it runs.
        row_ids: also the columns sp_run_start_time and
        sp_run_row_number (src/core/sp.h: ROW IDS)."""
        from arrow_ring import DynamicRelation
        d = self._require()
        vname = name or f"sp_live_{_safe(d.name)}"
        if row_ids:
            from . import _core
            from ._views import _MemoryProxy, refuse_row_id_columns
            refuse_row_id_columns(d.name, d.schema)
            mem = f"__sp_live_{_safe(vname)}"
            con.register(mem, _MemoryProxy(
                lambda lo: self._require().iter_chunks(lo), d.schema,
                run=self._run_fn))
            con.execute(_core.view_live_sql(vname, mem))
            return View(con, vname, unregister=lambda: con.unregister(mem))
        con.register(vname, DynamicRelation(d))
        return View(con, vname, unregister=lambda: con.unregister(vname))

    @property
    def reason(self):
        """Why this reader is not streaming, in words; None while it is
        (and always for a local stream). A dashboard shows it; a
        daemon's check folds it into its own."""
        if self._feeder is None or self.state == "streaming":
            return None
        return self._feeder.reason or f"not streaming: {self.state}"

    def _view_source(self, archive):
        """The TicketSource for this reader's archive views: its own
        (the archive it connected through, or the writer's), or one over
        `archive` (a direct-ticket connect names it)."""
        from ._views import TicketSource
        if archive is None:
            if self._source is None:
                raise ValueError(
                    f"{self.name!r}: the archive views read the archive, and "
                    f"this reader has none: connect(name, archive=...), or "
                    f"pass archive=")
            return self._source
        feeder = self._feeder

        def memory_chunks(lo):
            return self._require().iter_chunks(lo)
        return TicketSource(
            self.name, archive, revisions=feeder,
            run=(lambda: feeder._run) if feeder is not None else None,
            memory=memory_chunks, window=lambda: self._require().window())

    def duckdb_archive(self, con, name=None, archive=None, row_ids=False):
        """The stream's files as one DuckDB view: the finished files of
        the catalog the ticket names and the unfinished files it lists,
        kept current from the ticket (_views). The connection must be
        opened with allow_unsigned_extensions. Needs no live connection:
        the files know the columns. row_ids: as duckdb_live."""
        from ._views import ArchiveView
        src = self._view_source(archive)
        return ArchiveView(con, src, name or f"sp_archive_{_safe(self.name)}",
                         self._resolve().schema if self._resolve() else None,
                         with_memory=False, row_ids=row_ids)

    def duckdb_all(self, con, name=None, archive=None, row_ids=False):
        """Memory plus the files, one DuckDB view, exact at the seam:
        the files the ticket names up to the seam, memory after it. To
        the extent that rows are in memory the view uses them: the seam
        is the oldest row boundary the archive has above the ring's
        oldest quarter (_views). Without the live connection the memory
        piece is left out and `reason` says why; the files still
        answer. row_ids: as duckdb_live."""
        from ._views import ArchiveView
        src = self._view_source(archive)
        return ArchiveView(con, src, name or f"sp_{_safe(self.name)}",
                         self._resolve().schema if self._resolve() else None,
                         with_memory=True, row_ids=row_ids)

    @property
    def archive_location(self):
        """Where the stream's files live: <archive>/streams/<name> under
        the archive this reader connected through, or the local
        publisher's own archive directory. None when unknown (a direct
        ticket, or a local stream with no archive)."""
        if self._archive_location_fn is not None:
            return self._archive_location_fn()
        if self._feeder is not None:
            return self._feeder.archive_location
        return None

    # ---- private: the sequence axis (the library's row address) ----------

    @property
    def _oldest_seq(self):
        d = self._resolve()
        return d.oldest_seq if d is not None else 0

    @property
    def _newest_seq(self):
        d = self._resolve()
        return d.newest_visible_seq() if d is not None else -1

    def _read_row(self, seq):
        return self._require().read_row(seq)

    def _seq_at_or_after(self, column, value):
        d = self._resolve()
        return d.seq_at_or_after(column, value) if d is not None else -1

    @property
    def _ring(self):
        return self._require().ring

    # ---- a reader that writes files ---------------------------------------

    def _copy(self, call):
        """The reader's own files (_Copy), or the reason it has none."""
        copy = self._feeder.copy if self._feeder is not None else None
        if copy is None:
            if self._feeder is None:
                raise ValueError(
                    f"{call}: this reader reads a stream of this process "
                    f"in place, and that stream writes the files; a reader "
                    f"writes files of its own when it is connected with "
                    f"own_archive=")
            raise ValueError(
                f"{call}: this reader has no archive for files: "
                f"connect({self.name!r}, ..., own_archive=...) names it")
        return copy

    def start_parquet(self, label=None, options=None):
        """Start a new file of the rows this reader receives, as
        Stream.start_parquet does for the rows a stream writes: a mark
        in the rows, `label` in the file's name, `options` (a
        ParquetOptions) for the files from this one on. The files go to
        <own_archive>/streams/<name>/. Before the first connection it
        is noted, and the files begin with the first row received."""
        self._copy("start_parquet").start(label, options)

    def stop_parquet(self):
        """End the open file, with every row received up to now in it."""
        self._copy("stop_parquet").stop()

    def cut(self, label=KEEP_LABEL):
        """End the current file at the last row received; the next row
        begins a new file. `label`: omitted keeps the current label,
        None clears it, a string sets it."""
        self._copy("cut").cut(label)

    def archive_state(self):
        """The standing of this reader's own archive (ArchiveState): its
        writes go straight to it, so a failure means the rows it
        receives are in no file."""
        w = self._copy("archive_state").write_state()
        return ArchiveState(failing=w.failing, error=w.error,
                            location=w.location, not_archived=[],
                            catalog_error=w.catalog_error)

    def get_archive_row_number(self):
        """The number of the newest row that is in this reader's own
        archive, in a written piece of a file or in a checkpoint; -1
        for none."""
        return self._copy("get_archive_row_number").written_row_number()

    def get_in_progress_parquet_file(self):
        """The name of the Parquet file of this reader's own that is
        open right now, or None when none is."""
        return self._copy("get_in_progress_parquet_file").write_state().file

    # ---- lifecycle ---------------------------------------------------------

    def close(self):
        if self._closed:
            return
        self._closed = True
        feeder = self._feeder
        if feeder is not None:
            feeder.close()
        if self._on_close is not None:
            try:
                self._on_close(self, feeder)
            except Exception:
                pass


def _side_data(meta):
    """(first row's seq or None, ticket revision or None) from a Flight
    batch's app_metadata: 16 bytes LE (seq, revision), or 8 (seq only,
    from a publisher without revisions). Any other size is malformed:
    appending without the axis would silently misalign, so it refuses."""
    import struct as _s
    if meta is None or len(meta) == 0:
        return None, None
    raw = meta.to_pybytes()
    if len(raw) == 16:
        seq, revision = _s.unpack('<qq', raw)
    elif len(raw) == 8:
        seq, revision = _s.unpack('<q', raw)[0], None
    else:
        raise ValueError(
            f"batch app_metadata is {len(raw)} bytes (want 16: the LE "
            f"origin seq and ticket revision; or 8: the seq) -- malformed "
            f"publisher; dropping the connection")
    return (seq if seq >= 0 else None), revision


class _Copy:
    """A reader's own files: the rows it receives, written to an archive
    of its own at <archive>/streams/<name>/, with the row numbers and the
    run the writer gave them. The files are plain parquet files: no
    ticket and no catalog names them. Each ring the reader has (one for
    each run of the writer) has its Files; when the writer starts again
    the open file ends and the new run's rows begin a new one.

    The reader is the one writer of that folder: it holds the folder's
    writer lock from its first file until it closes."""

    def __init__(self, name, archive, options, capacity):
        self.name = name
        self.archive = archive                # where the files go
        self.options = options            # ParquetOptions, or None for the defaults
        self.on = options is not None     # files from the next row received
        self.label = None
        self.capacity = capacity
        self.files = None                 # the Files of the ring in hand
        self._owner = None
        self._lock = threading.Lock()     # the Files' lock
        self._guard = threading.RLock()   # on, label, options, files
        self._refused = None              # why a start was refused, or None
        self._written_row = -1

    def _own(self, run):
        if self._owner is None:
            from . import _owner, _tickets
            from ._stream import _get_local_ip
            kind, where = _tickets.parse_archive(self.archive)
            if kind == "dir":
                lock_dir = where
            else:
                # not the local dir's own lock directory: a writer of this
                # name on this machine has its lock there
                lock_dir = os.path.join(_tickets.DEFAULT_LOCK_DIR, "copies",
                                        str(where))
            self._owner = _owner.claim(
                self.name, lock_dir, self.archive, _get_local_ip(), 0, run,
                who=f"connect({self.name!r}, own_archive={self.archive!r})")

    def _make_writer(self, schema, run, options):
        from . import _writer_for
        writer = _writer_for(self.name, schema, self.archive, None, options, run)
        writer.start()
        return writer

    def ring_made(self, data, run):
        """The reader has a ring: its rows can become files."""
        from ._clock import run_start
        run = run or run_start()
        with self._guard:
            self.files = Files(
                self.name, data, self.capacity, self._lock,
                options=self.options,
                make_writer=lambda o: self._make_writer(data.schema, run, o),
                own=lambda: self._own(run))

    def before_rows(self, first_row):
        """Rows are about to be put in the ring, the first with this
        number: a reader whose files are on begins its file with it."""
        with self._guard:
            files = self.files
            if not self.on or files is None or files.recording:
                return
            try:
                files.start(self.label, self.options, mark=first_row)
                self._refused = None
            except Exception as e:
                # refused (another writer has the folder, no such
                # place): said once, and tried again at the next start
                self.on = False
                self._refused = str(e)
                _diag.error(f"[{self.name}] this reader's files: {e}")

    def after_rows(self):
        """Rows were put in the ring, or a quiet second passed: a write
        that is due is handed to the worker pool."""
        files = self.files
        if files is not None:
            files.step()

    def ring_dropped(self):
        """The ring goes (the writer started again, or the reader
        closes): the open file ends with every row received in it."""
        with self._guard:
            files, self.files = self.files, None
        if files is None:
            return
        self._written_row = max(self._written_row, files.written_row_number())
        try:
            files.stop()
            if not files.finish(timeout=5.0):
                _diag.warning(f"[{self.name}] this reader's files: the "
                              f"last writes did not finish in 5 s")
        except Exception as e:
            _diag.error(f"[{self.name}] this reader's files: ending the "
                        f"file failed: {e}")

    def close(self):
        self.ring_dropped()
        if self._owner is not None:
            self._owner.release()
            self._owner = None

    # ---- the reader's calls ------------------------------------------------

    def start(self, label, options):
        if options is not None and not isinstance(options, ParquetOptions):
            raise TypeError(f"start_parquet: options must be a "
                            f"ParquetOptions, got {type(options).__name__}")
        with self._guard:
            if options is not None:
                _ring_sizes(self.name, self.capacity, options.row_group_rows)
                self.options = options
            self.label = label
            self.on = True
            self._refused = None
            if self.files is not None:
                self.files.start(label, options)

    def stop(self):
        with self._guard:
            self.on = False
            if self.files is not None:
                self.files.stop()

    def cut(self, label):
        with self._guard:
            if label is not KEEP_LABEL:
                self.label = label
            if self.files is not None:
                self.files.cut(label)

    def write_state(self):
        files = self.files
        if files is not None and self._refused is None:
            return files.write_state()
        return WriteState(failing=self._refused is not None,
                          error=self._refused, lost_rows=0,
                          location=None, file=None, catalog_error=None)

    def written_row_number(self):
        files = self.files
        if files is not None:
            return files.written_row_number()
        return self._written_row

    def lost_rows(self):
        files = self.files
        return files.lost_rows if files is not None else 0

    def rows_only_in_memory(self):
        files = self.files
        return files.rows_only_in_memory() if files is not None else 0


class _Feeder:
    """Owns a _StreamData and the Flight receive thread that fills it.

    One per remote connection. Lifecycle: poll the discovery root for a
    live ticket (<root>/tickets/<name>.json), connect, discover the
    schema (get_flight_info), build the ring, do_get, append every
    received batch into the ring; reconnect with exponential backoff
    on loss. A publisher restart drops the connection, and the
    reconnect re-reads the ticket -- that is how endpoint changes are
    picked up. A direct `ticket` skips discovery entirely (no root).
    """

    def __init__(self, name, ticket=None, archive=None, capacity=5000,
                 columns=None, segment_bytes=None, local=None, who=None,
                 copy=None):
        from . import _core
        self.name = name
        self._capacity = capacity
        self._columns = columns          # top-level field subset or None
        self._segment_bytes = segment_bytes
        self._direct = ticket            # the caller's ticket, or None
        self._ticket = ticket
        self._archive = archive              # None for direct-ticket connects
        # () -> (a stream of this name in this process or None, True
        # when this process has a stream in the name's folder)
        self._local = local
        # the rules: where the writer is, when to wait, when to start
        # again (src/core/sp.h: THE READER). This thread makes its calls;
        # _state, _reason and _run are what it said last.
        self._core = _core.Reader(who or f"connect({name!r})", name, archive,
                                  ticket is not None)
        self._state = self._core.state
        self._reason = None              # why not streaming, in words
        self._run = None                 # the writer's run streamed from
        self._local_stream = None        # the local stream read in place
        self.data = None                 # _StreamData, built on first connect
        self.copy = copy                 # _Copy: this reader's own files, or None
        self._closed = False
        self._client = None
        self._reader = None
        self._lock = threading.Lock()
        # the publisher's ticket revision, from each batch's side data:
        # a change means the ticket changed, so a reader re-reads it
        self.ticket_revision = None
        self._revision_cond = threading.Condition()
        self._stop_event = threading.Event()
        # The first poll is made here, by connect()'s caller: a name
        # whose folder does not exist is refused now, not waited for.
        self._first = self._poll()
        if self._first.action == _core.DO_FAIL:
            self._closed = True
            raise ValueError(self._reason)
        self._lifecycle = threading.Thread(target=self._lifecycle_loop,
                                           daemon=True)
        self._lifecycle.start()

    def wait_ticket_revision(self, seen, timeout, stopped=None):
        """Until the ticket revision differs from `seen` (returns it) or
        `timeout` seconds pass (returns None). `stopped`: the waiter's
        own "stop now"; it ends the wait when the waiter notifies
        _revision_cond."""
        with self._revision_cond:
            if self._revision_cond.wait_for(
                    lambda: (self.ticket_revision != seen or self._closed
                             or (stopped is not None and stopped())),
                    timeout):
                return self.ticket_revision
        return None

    @property
    def state(self):
        return self._state

    @property
    def archive_location(self):
        """<archive>/streams/<name> under the archive connected through;
        None for a direct-ticket connect."""
        return _tickets.stream_folder(self._archive, self.name)

    @property
    def reason(self):
        """Why the feeder is not streaming, in words; None while it is."""
        return None if self._state == "streaming" else self._reason

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._state = "closed"
            self._stop_event.set()
            reader = self._reader
            client = self._client
        if reader is not None:
            try:
                reader.cancel()
            except Exception:
                pass
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        if threading.current_thread() is not self._lifecycle:
            self._lifecycle.join(timeout=1.0)
        if self.copy is not None:
            self.copy.close()            # the open file ends, before the ring goes
        if self.data is not None and self._local_stream is None:
            self.data.mark_closed()

    def _took(self, step):
        """Note what the core said, and log its lines."""
        from . import _core
        self._state = "closed" if self._closed else step.state
        self._reason = self._core.reason
        self._run = (self._local_stream._run if self._local_stream is not None
                     else self._core.run)
        for level, text in self._core.messages():
            (_diag.error if level == _core.LOG_ERROR else
             _diag.warning if level == _core.LOG_WARNING else _diag.info)(text)
        return step

    def _poll(self):
        """Look for the stream, in this process and then in the archive,
        and take the core's step for what was found."""
        from . import _core
        local, local_folder = (self._local() if self._local is not None
                               else (None, False))
        if local is not None:
            self._local_stream = local
            return self._took(self._core.poll(_core.FOUND_LOCAL, None, None,
                                              0.0))
        self._local_stream = None
        if self._direct is not None:
            found, ticket, why = _core.FOUND_TICKET, self._direct, None
        else:
            try:
                ticket = _tickets.get_ticket(self._archive, self.name)
                found = (_core.FOUND_TICKET if ticket is not None
                         else _core.FOUND_NONE)
                why = None
            except Exception as e:
                found, ticket, why = _core.FOUND_UNREADABLE, None, e
        self._ticket = ticket            # None = the writer closed, or none
        step = self._core.poll(
            found, ticket, why,
            _tickets.stale_after(ticket) if ticket is not None else 0.0)
        if step.action == _core.DO_LIST:
            try:
                exists = (local_folder or _tickets.has_folder(
                    self._archive, self._core.folder))
            except Exception as e:
                step = self._core.poll(_core.FOUND_UNREADABLE, None, e,
                                       0.0)
            else:
                step = self._core.folder_is(exists)
        return self._took(step)

    def _drop_ring(self):
        if self.copy is not None and self._local_stream is None:
            self.copy.ring_dropped()     # the file of the run that is over
        old, self.data = self.data, None
        if old is not None and self._local_stream is None:
            old.mark_closed()            # a holder fails loudly, it does
                                         # not read a run that is over

    def _lifecycle_loop(self):
        from . import _core
        step, self._first = self._first, None
        while not self._closed:
            if step is None:
                step = self._poll()
                if self._closed:
                    break
            if step.fresh_ring and step.action != _core.DO_LOCAL:
                self._drop_ring()
            if step.action == _core.DO_WAIT:
                self._stop_event.wait(timeout=step.wait_seconds)
                step = None
                continue
            if step.action == _core.DO_LOCAL:
                # read the writer's own ring in place, until it closes
                local = self._local_stream
                if self.data is not None and self.data is not local._data:
                    self.data.mark_closed()
                self.data = local._data
                while not self._closed and not local._data.closed:
                    self._stop_event.wait(timeout=TICKET_POLL_INTERVAL)
                if self._closed:
                    break
                self._local_stream = None
                self.data = None         # the ring was the writer's
                step = self._took(self._core.lost(None))
                continue

            # DO_CONNECT. A fresh ring (above) when the writer started
            # again: its row numbers start again at 0, and appending
            # them to the old ring is the livelock (the ring rightly
            # refuses a row number that goes back).
            ticket = self._ticket
            why = None
            try:
                self._client = flight.connect(
                    f"grpc://{ticket['host']}:{ticket['port']}")
                descriptor = flight.FlightDescriptor.for_path(self.name)
                info = self._client.get_flight_info(descriptor)
                schema = info.schema
                if self._columns is not None:
                    schema = pa.schema(
                        [schema.field(c) for c in self._columns])
                    ticket_str = f"{self.name}:{','.join(self._columns)}"
                else:
                    ticket_str = self.name

                if self.data is None:
                    self.data = _StreamData(
                        self.name, schema, capacity=self._capacity,
                        segment_bytes=self._segment_bytes)
                    if self.copy is not None:
                        self.copy.ring_made(
                            self.data, self._core.run or ticket.get("run"))

                self._core.connected()
                self._state, self._reason = "streaming", None
                # TotalRecords is the committed row count: the first
                # request starts at the newest row
                self._receive(self._client, ticket_str, info.total_records)
            except Exception as e:
                if self._closed:
                    break
                why = (f"connect to {ticket.get('host')}:"
                       f"{ticket.get('port')} failed: {e}")
            if self._closed:
                break
            step = self._took(self._core.lost(why))

        self._core.close()
        self._state = "closed"

    def _receive(self, client, ticket_str, from_seq):
        """The pull loop (the publisher's _flight_server says why a pull):
        ask for the rows from from_seq on, append the answer, ask again
        from the seq reached. One answer in flight; the next request is
        the acknowledgment. A quiet stream answers empty after a second,
        carrying the ticket revision. Returns on close or on the first
        error; the lifecycle loop reconnects."""
        t_connect = time.monotonic()
        _diag.info(f"[{self.name}] RECV START: pulling from seq {from_seq}")
        name, _, cols = ticket_str.partition(":")
        answers = 0
        rows = 0
        reader = None
        try:
            while not self._closed:
                ticket = f"{name}@{from_seq}" + (f":{cols}" if cols else "")
                reader = client.do_get(flight.Ticket(ticket.encode("utf-8")))
                with self._lock:
                    if self._closed:
                        try:
                            reader.cancel()
                        except Exception:
                            pass
                        return
                    self._reader = reader
                for chunk in reader:
                    at_seq, revision = _side_data(chunk.app_metadata)
                    if revision is not None and revision != self.ticket_revision:
                        with self._revision_cond:
                            self.ticket_revision = revision
                            self._revision_cond.notify_all()
                    batch = chunk.data
                    if batch.num_rows == 0:
                        if self.copy is not None:
                            self.copy.after_rows()   # a checkpoint due by time
                        continue    # a quiet stream: the revision only
                    answers += 1
                    rows += batch.num_rows
                    if answers == 1:
                        _diag.info(f"[{self.name}] RECV FIRST BATCH: "
                                   f"{batch.num_rows} rows from seq {at_seq}, "
                                   f"{time.monotonic() - t_connect:.3f}s "
                                   f"after connect")
                    # publisher's origin seq: keep the local ring on the
                    # publisher's seq axis (a jump past from_seq is a
                    # gap: rows recycled before this reader asked)
                    if self.copy is not None:
                        self.copy.before_rows(
                            at_seq if at_seq is not None else from_seq)
                    self.data.ring.append_batch(batch, at_seq=at_seq)
                    if self.copy is not None:
                        self.copy.after_rows()
                    from_seq = (at_seq if at_seq is not None else from_seq) + batch.num_rows
        except Exception as e:
            if not self._closed:
                _diag.error(f"[{self.name}] RECV ERROR: {e} "
                            f"(after {answers} answers, {rows} rows)")
        finally:
            with self._lock:
                if reader is not None and self._reader is reader:
                    self._reader = None
            _diag.info(f"[{self.name}] RECV DONE: {answers} answers, "
                       f"{rows} rows, {time.monotonic() - t_connect:.1f}s")
