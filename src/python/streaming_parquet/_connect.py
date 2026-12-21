"""What a connected stream is made of: the feed, the stream it writes
in an output archive, and the cursor. connect() (in __init__) makes the
Stream.

A Stream gets its rows from one source (_stream.Stream). For a
connected stream that source is one of two:

  the writer's own ring -- the named stream is written in this process:
            the connected stream reads that stream's _StreamData in
            place. Zero copies, no connection, no threads.
  a feed -- a _Feeder owns a thread that connects to the writer's
            live feed (_feed_server.py) and puts the rows it is sent
            into a _StreamData ring of the connected stream's own. One
            feeder for each connected stream; closing the stream stops
            it.

A feeder's rules (where the writer is, when to wait, when to start
again on a fresh ring, what to log) are the stream core's: src/core/sp.h,
THE READER. A waiting feeder looks among this process's streams at
every poll, before the archive, and reads one it finds in place.

The states of a feed (ConnectionState.state):
    "archive-unreachable" -- the archive can't be read
    "no-ticket"    -- archive readable, no ticket there
    "waiting"      -- have a stale ticket, the writer appears dead
    "connecting"   -- connecting to the writer's live feed
    "streaming"    -- rows flow (always, for a ring read in place)
    "reconnecting" -- lost the connection, retrying with backoff
    "closed"       -- closed (or the stream read in place closed)
"""

import os
import re
import socket
import threading
import time
import weakref

import pyarrow as pa

from arrow_ring import StaleReadError, PinStalledError, _feed

from ._feed_server import read_message, schema_from_bytes, end

from ._diag import _diag
from ._options import ArchiveState, MemoryOptions, ParquetOptions
from ._files import KEEP_LABEL, _ring_sizes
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


class ReadCursor:
    """A read cursor: the next row of a stream's memory that this
    program reads. Iterating it yields the rows committed since the last
    pass, as rows; arrow_table() gives them as one table. Each read
    cursor keeps its own place.

    Where it begins is evaluated once, when the stream is streaming: at
    once for a cursor made while it is, else at the moment it next is.
    A connected stream is streaming when it is connected and its memory
    has every row its writer had committed when the connection was
    made (connect(backfill=True): the whole backfill). Before that a
    read cursor gives no row.
      default            the current row. For a cursor that waited: the
                         writer's next row when the connection was
                         made, so it gives every row committed from the
                         connection on, and not the rows from before it.
      from_oldest=True   the oldest row in memory.
      since=(column, value)   the first row at or after that value; the
                         current row when memory has no such row yet.

    Rows recycled before this reader saw them are counted in `lost`. On
    a writer restart (a new run) the stream's row numbers start again
    and the reader's ring is replaced under the read cursor: it goes on
    from the new ring's oldest row."""

    def __init__(self, stream, since=None, columns=None, from_oldest=False):
        self._a = stream
        self._columns = list(columns) if columns else None
        self._from_oldest = bool(from_oldest)
        self._since = None if from_oldest else since
        self.lost = 0
        self._data = None
        self._next = 0
        self._started = False            # where it begins is evaluated
        self._error = None               # why that failed, for the next use
        feeder = stream._feeder
        if feeder is None:
            self._begin(False)           # a stream of this process: streaming
        else:
            feeder.cursor_made(self)     # now, or when the stream is streaming

    def _begin(self, waited):
        """Evaluate where the cursor begins: the stream is streaming.
        waited: it was not when the cursor was made. The core has the
        rule (arrow_ring.h: ar_read_cursor_start)."""
        d = self._a._resolve()
        if d is None:
            return
        newest = d.newest_visible_seq()
        seq = -1
        if self._since is not None:
            column, value = self._since
            seq = d.seq_at_or_after(column, value)
        # since= with no such row in memory yet: the current row, also
        # for a cursor that waited (the rows from the live row on are
        # before the value)
        self._next = seq if seq >= 0 else d.ring.read_cursor_start(
            self._from_oldest, waited and self._since is None, newest + 1)
        self._data = d
        self._started = True

    def _current(self):
        if self._error is not None:
            raise self._error
        if not self._started:
            return None                  # the stream was not streaming yet
        d = self._a._resolve()
        if d is not self._data:
            # a fresh ring (the writer started again): from its oldest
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


class _Output:
    """A connected stream's output archive (connect(output_archive=)).
    There this reader is the stream's writer, and `stream` is the stream
    it writes: a Stream as create_stream() makes one, with the rows, the
    row numbers and the run of the writer this reader is connected to.
    `stream` has the ticket, the live feed, the files and the catalog,
    and its ring is the reader's ring. It is made at the first
    connection, when the columns and the run are known. A writer that
    starts again ends it, and the new run gets a new one.

    The reader holds the stream's writer lock in the output archive
    from connect() until it closes."""

    def __init__(self, name, archive, options, capacity, segment_bytes):
        self.name = name
        self.archive = archive            # the output archive
        self.options = options            # ParquetOptions, or None for the defaults
        self.on = options is not None     # files from the first row of each run
        # The newest row of the run in hand that the output archive held
        # before this process, when the files were on at the run's first
        # connection; -1 for none. An earlier process of this reader
        # wrote those rows: the files go on from the row after.
        self._archived_row = -1
        self._found = False               # find_archived_row found it for the run in hand
        self.label = None
        self.capacity = capacity
        self.segment_bytes = segment_bytes
        self.internal = False             # unpublish() was called
        self.stream = None                # the stream of the run in hand
        self._owner = None
        self._port = 0
        self._begun = False               # the ring of the run in hand took its first feed
        self._run_asked = None            # the run the ticket named when the stream was made
        self._guard = threading.RLock()   # all of the above
        self._refused = None              # why a start of the files failed, or None
        self._written_row = -1            # of the earlier runs' streams

    def take(self, port):
        """Hold the stream's writer lock in the output archive; raises,
        naming the holder, when the stream has another writer there.
        `port`: this process's live feed's."""
        from . import _owner
        from ._stream import _get_local_ip
        kind, where = _tickets.parse_archive(self.archive)
        if kind == "dir":
            lock_dir = where
        else:
            # not the directory of a writer's lock: the stream's first
            # writer, when it is on this machine, has its lock there
            lock_dir = os.path.join(_tickets.DEFAULT_LOCK_DIR, "copies",
                                    str(where))
        self._port = port
        # the run is not known yet: ring_made notes it in the lock's record
        self._owner = _owner.claim(
            self.name, lock_dir, self.archive, _get_local_ip(), port, "",
            who=f"connect({self.name!r}, output_archive={self.archive!r})")

    def ring_made(self, schema, run, stopped):
        """The first connection of a run of the writer: make the stream
        of the output archive, and answer its memory (_StreamData), which
        is the reader's. The stream is not published yet: begun()
        publishes it, when the reader first streams the run. A reader
        whose files are on finds here what its output archive holds of
        this run already (find_archived_row). A second call answers the
        same memory when the reader did not stream the run yet and the
        ticket names the same run. With another run, or with a ticket
        that names none, the stream that was not published is closed
        and a new one is made: the writer may have started again, and a
        stream is of one run. `stopped`: () -> the reader is closing."""
        from . import _core, _make_stream
        from ._clock import run_start
        from ._stream import _get_local_ip
        with self._guard:
            stale = self.stream is not None and (
                not run or run != self._run_asked)
            if self.stream is not None and not stale:
                return self.stream._data
        if stale:
            self.ring_dropped()
        with self._guard:
            self._run_asked = run
            run = run or run_start()
            self._owner.note(_core.lock_record(
                os.getpid(), _get_local_ip(), self._port, run))
            self._archived_row = -1
            self._found = False
            self._begun = False
            self.stream = _make_stream(
                self.name, schema, self.archive, None,
                MemoryOptions(rows=self.capacity,
                              segment_bytes=self.segment_bytes),
                None, False, run, relay=True)
            data = self.stream._data
        self.find_archived_row(stopped)
        return data

    def begun(self):
        """The reader streams the run for the first time: the ring has
        the rows its feed began with, up to the live row. The stream is
        published in the output archive from now (its ticket, its live
        feed), unless unpublish() was called: a reader that connects to
        it gets those row numbers."""
        with self._guard:
            s = self.stream
            first = not self._begun
            self._begun = True
            on = not self.internal
        if s is not None and first and on:
            s.publish()

    def find_archived_row(self, stopped):
        """After ring_made, before the run's first row, for a reader
        whose files are on: find the newest row of this run that the
        output archive holds already. An earlier process of this reader
        that was connected to the same run of the writer wrote those
        rows; this one's files go on from the row after (needed_row,
        before_rows). The files' writer is built for it, so what that
        process left unfinished is finished, and the catalog's first
        pass is waited for. When that fails the files do not start, and
        it is said: with the rows the archive holds not known, a file
        could hold a row a second time. `stopped`: () -> the reader is
        closing."""
        with self._guard:
            s = self.stream
            if not self.on or s is None:
                return
            options = self.options
        try:
            row = s._files.make_ready(options, stopped)
        except Exception as e:
            if stopped():
                return
            with self._guard:
                self.on = False
                self._refused = str(e)
            _diag.error(f"[{self.name}] the files in the output archive "
                        f"{self.archive} did not start: {e}")
            return
        with self._guard:
            if self.stream is s:
                self._archived_row = row
                self._found = True
        if row >= 0:
            _diag.info(f"[{self.name}] the output archive {self.archive} "
                       f"holds this run's rows up to row {row}: the files "
                       f"go on from row {row + 1}")

    def needed_row(self):
        """The row this reader's files need from the writer first, for
        its request (arrow_ring.h: ar_feed_first_row): the row after the
        newest row of this run that the output archive holds already.
        -1: the files need no row from before the connection (they are
        off, or the archive holds nothing of this run)."""
        with self._guard:
            s = self.stream
            if (not self.on or s is None or s._recording
                    or not self._found or self._archived_row < 0):
                return -1
            return self._archived_row + 1

    def before_rows(self, first_row):
        """Rows are about to be put in the ring, the first with this
        number: a reader whose files are on begins its file with it, or
        after the rows of this run that its output archive holds
        already when that is later. Files that were turned on after the
        run's first connection was made (start_parquet, before its
        first row) begin at the current row, as a start_parquet later
        does: what the archive holds was not looked for."""
        with self._guard:
            s = self.stream
            if not self.on or s is None or s._recording:
                return
            try:
                if self._found:
                    s._files.start(self.label, self.options, mark=first_row,
                                   archived_row=self._archived_row)
                else:
                    s._files.start(self.label, self.options)
                self._refused = None
            except Exception as e:
                # refused (no such place): said once, and tried again at
                # the next start_parquet
                self.on = False
                self._refused = str(e)
                _diag.error(f"[{self.name}] the files in the output archive "
                            f"{self.archive} did not start: {e}")

    def after_rows(self):
        """Rows were put in the ring. As after a writer's commit: the
        readers of this stream's live feed are woken, and a write that
        is due is handed to the worker pool."""
        s = self.stream
        if s is not None:
            s._publish()

    def ring_dropped(self):
        """The ring goes (the writer started again, or the reader
        closes). The stream of the output archive closes as a writer's
        does: its open file ends with every row received in it, its
        ticket goes, and its readers see a writer that closed."""
        with self._guard:
            s, self.stream = self.stream, None
        if s is None:
            return
        try:
            s.close()
        except Exception as e:
            _diag.error(f"[{self.name}] the stream in the output archive "
                        f"{self.archive}: its close failed: {e}")
        self._written_row = s.get_archive_row_number()

    def close(self):
        from . import _forget_relay
        self.ring_dropped()
        if self._owner is not None:
            self._owner.release()        # another writer of the stream there may start now
            self._owner = None
        _forget_relay(self)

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
            if self.stream is not None and self._begun:
                self.stream._files.start(label, self.options)
            # else noted: the files begin with the run's first row

    def stop(self):
        with self._guard:
            self.on = False
            if self.stream is not None:
                self.stream.stop_parquet()

    def cut(self, label):
        with self._guard:
            if label is not KEEP_LABEL:
                self.label = label
            if self.stream is not None:
                self.stream.cut(label)

    @property
    def published(self):
        s = self.stream
        return s is not None and s.published

    def publish(self, on):
        """publish() and unpublish() of the connected stream: of the
        stream it writes here. Before the first connection it is
        noted."""
        with self._guard:
            self.internal = not on
            s = self.stream if self._begun else None   # begun() publishes it
        if s is not None:
            s.publish() if on else s.unpublish()

    def archive_state(self):
        s = self.stream
        if self._refused is not None or s is None:
            return ArchiveState(
                failing=self._refused is not None, error=self._refused,
                location=_tickets.stream_folder(self.archive, self.name),
                not_archived=[], catalog_error=None)
        return s.archive_state()

    def open_file(self):
        s = self.stream
        return s.get_in_progress_parquet_file() if s is not None else None

    def written_row_number(self):
        s = self.stream
        if s is not None:
            return s.get_archive_row_number()
        return self._written_row

    def lost_rows(self):
        s = self.stream
        return s._lost_rows() if s is not None else 0

    def rows_only_in_memory(self):
        s = self.stream
        return s._rows_only_in_memory() if s is not None else 0


class _Feeder:
    """Owns a _StreamData and the thread that fills it from the
    writer's live feed.

    One per remote connection. Lifecycle: poll the discovery root for a
    live ticket (<root>/tickets/<name>.json), connect, send the
    request, learn the schema from the HELLO message, build the ring,
    put the rows of every message into the ring; reconnect with
    exponential backoff on loss. A publisher restart drops the
    connection, and the reconnect re-reads the ticket -- that is how
    endpoint changes are picked up. A direct `ticket` skips discovery
    entirely (no root).
    """

    def __init__(self, name, ticket=None, archive=None, capacity=5000,
                 columns=None, segment_bytes=None, local=None, who=None,
                 output=None, backfill=False):
        from . import _core
        self.name = name
        self._backfill = bool(backfill)  # ask for the rows the writer still holds
        self._capacity = capacity
        self._columns = columns          # top-level field subset or None
        self._segment_bytes = segment_bytes
        self._direct = ticket            # the caller's ticket, or None
        self._ticket = ticket
        self._archive = archive              # the input archive; None for direct-ticket connects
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
        # The memory the program reads (_StreamData): the ring of the run
        # in hand, from the moment the reader first streamed it.
        self.data = None
        # A ring of the run in hand that is not the program's yet: it
        # took no feed, or it has not caught up (a backfill that still
        # arrives). _pending_run: the run the ticket named when it was
        # made. _taking: the memory this connection's rows go to.
        self._pending = None
        self._pending_run = None
        self._taking = None
        # Streaming: connected, and the memory has every row the writer
        # had committed when the connection was made (arrow_ring.h:
        # ar_feed_caught_up). Read cursors made while it is not wait in
        # _cursors, and begin at the moment it is.
        self._streaming = False
        self._cursors = weakref.WeakSet()
        self._cursor_lock = threading.Lock()
        self._where = None               # host:port of the connection in hand
        self.output = output             # _Output: the stream this reader writes in its output archive, or None
        self._closed = False
        self._sock = None                # the connection to the writer
        self._buf = bytearray(1 << 16)   # the message in hand; it grows
        self._lock = threading.Lock()
        # the publisher's ticket revision, from each message's header:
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
            sock = self._sock
        if sock is not None:
            end(sock)                    # ends a read that waits
        if threading.current_thread() is not self._lifecycle:
            self._lifecycle.join(timeout=1.0)
        if self.output is not None:
            self.output.close()          # its stream closes: the open file ends, the ticket goes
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

    def _first_row(self):
        """The row to ask the writer for: the earliest row that anything
        in this process needs (arrow_ring.h: ar_feed_first_row). With a
        ring that took a feed of this run, the row after its rows; else
        row 0 for a backfill, else the row this reader's files go on
        from, else the writer's next row."""
        data = self.data if self.data is not None else self._pending
        return _feed.first_row(
            data.ring if data is not None else None,
            self._backfill,
            self.output.needed_row() if self.output is not None else -1)

    def _caught_up(self):
        """After a HELLO, and after each message's rows: when the ring
        in hand has every row up to the feed's live row, the reader is
        streaming (arrow_ring.h: ar_feed_caught_up). The first time of a
        run the ring is the program's from then, and the stream of an
        output archive is published. The read cursors that waited
        begin. Until then the program sees what it saw before the
        connection, and the reason says what arrives."""
        if self._streaming:
            return
        data = self._taking
        ring = data.ring
        if not ring.caught_up:
            live = ring.live_row
            self._reason = (
                f"connected to {self._where}; the rows the writer committed "
                f"before this connection are arriving: "
                f"{live - ring.newest_seq - 1} to come, up to row {live - 1}")
            return
        if self.data is None:
            self.data = data
            self._pending = None
            if self.output is not None:
                self.output.begun()
        self._core.connected()
        self._streaming_is(True)
        self._state, self._reason = "streaming", None

    def _streaming_is(self, on):
        """The reader is streaming from now, or no longer. When it is,
        each read cursor that waited begins (ReadCursor._begin), in this
        step: a cursor made in the same moment waits or finds the
        stream streaming, and never neither."""
        with self._cursor_lock:
            self._streaming = on
            if not on:
                return
            waiting = list(self._cursors)
            self._cursors.clear()
            for cursor in waiting:
                try:
                    cursor._begin(True)
                except Exception as e:
                    cursor._error = e    # raised at the cursor's next use

    def cursor_made(self, cursor):
        """A read cursor of this reader's stream: it begins now when the
        reader is streaming, else at the moment it is."""
        with self._cursor_lock:
            if self._streaming:
                cursor._begin(False)
            else:
                self._cursors.add(cursor)

    def _drop_ring(self):
        if self.output is not None and self._local_stream is None:
            self.output.ring_dropped()   # the stream of the run that is over
        old, self.data = self.data, None
        self._pending = self._taking = None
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
                self._streaming_is(True)
                while not self._closed and not local._data.closed:
                    self._stop_event.wait(timeout=TICKET_POLL_INTERVAL)
                self._streaming_is(False)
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
            where = self._where = f"{ticket.get('host')}:{ticket.get('feed_port')}"
            why = None
            again = True                 # one more connection, for an earlier row
            while again and not self._closed:
                again = False
                sock = None
                try:
                    sock = socket.create_connection(
                        (ticket["host"], ticket["feed_port"]),
                        timeout=_feed.LOST_SECONDS)
                    with self._lock:
                        if self._closed:
                            break
                        self._sock = sock
                    # A ring that never streamed (it took no feed, or
                    # its backfill did not all arrive) is kept for this
                    # connection only when the ticket names the same
                    # run: a ring is of one run, and the writer may have
                    # started again. Else this connection gets a new
                    # one, and asks for the rows from the start.
                    run = self._core.run or ticket.get("run")
                    if self.data is None and self._pending is not None and (
                            not run or run != self._pending_run):
                        self._drop_ring()
                    # The request: the earliest row that anything here
                    # needs. A reader that connects again asks for the
                    # row after the rows it has, and gets the rows it
                    # missed when the writer still holds them.
                    asked = self._first_row()
                    sock.settimeout(_feed.SEND_SECONDS)
                    sock.sendall(_feed.request(self.name, asked,
                                               self._columns))
                    # the writer sends a message at least each
                    # QUIET_SECONDS: a connection with none for
                    # LOST_SECONDS is lost
                    sock.settimeout(_feed.LOST_SECONDS)
                    self._buf, n, h = read_message(sock, self._buf)
                    if h.kind == _feed.ERROR:
                        raise RuntimeError(
                            f"the writer refused the request: "
                            f"{_feed.error_text(self._buf, n)}")
                    schema = schema_from_bytes(
                        _feed.hello_schema(self._buf, n))
                    data = self.data
                    if data is None and self.output is not None:
                        # the ring of the stream this reader writes in
                        # its output archive, which is made here. Its
                        # files may go on from an earlier process's:
                        # what they need of the writer is known only
                        # now, and when it is an earlier row than the
                        # row asked for, this connection is dropped and
                        # the next one asks for that row.
                        data = self._pending = self.output.ring_made(
                            schema, run, lambda: self._closed)
                        self._pending_run = run
                        if self._closed:
                            break
                        if self._first_row() != asked:
                            again = True
                            continue
                    elif data is None:
                        if self._pending is None:
                            self._pending = _StreamData(
                                self.name, schema, capacity=self._capacity,
                                segment_bytes=self._segment_bytes)
                            self._pending_run = run
                        data = self._pending
                    # The ring in hand takes this feed's rows. It is
                    # the program's, and the reader is streaming, when
                    # it has every row up to the feed's live row: at
                    # once for a feed that begins there, else when the
                    # rows from before the connection have arrived.
                    data.ring.begin_feed(self._buf, n, self._backfill)
                    self._taking = data
                    self._caught_up()
                    why = self._receive(sock, h.row)
                except Exception as e:
                    why = f"connect to {where} failed: {e}"
                finally:
                    self._streaming_is(False)
                    self._taking = None
                    with self._lock:
                        self._sock = None
                    if sock is not None:
                        sock.close()
            if self._closed:
                break
            step = self._took(self._core.lost(why))

        self._core.close()
        self._state = "closed"

    def _receive(self, sock, from_row):
        """Put the rows of every message into the ring, until the feeder
        closes or the connection fails. Returns why it ended, in words
        (None: the feeder closed); the lifecycle loop connects again."""
        t_connect = time.monotonic()
        _diag.info(f"[{self.name}] RECV START: from row {from_row}")
        messages = 0
        rows = 0
        why = None
        try:
            while not self._closed:
                self._buf, n, h = read_message(sock, self._buf)
                if h.kind != _feed.ROWS:
                    raise RuntimeError(f"a message of kind {h.kind} where "
                                       f"rows belong")
                if h.rows == 0:
                    # a quiet stream: the revision only (the core checks
                    # the message all the same)
                    self._taking.ring.apply_feed(self._buf, n)
                else:
                    messages += 1
                    rows += h.rows
                    if messages == 1:
                        _diag.info(f"[{self.name}] RECV FIRST ROWS: "
                                   f"{h.rows} rows from row {h.row}, "
                                   f"{time.monotonic() - t_connect:.3f}s "
                                   f"after connect")
                    self._take(n, h)
                # the message was whole (its CRC): its revision counts
                if h.revision != self.ticket_revision:
                    with self._revision_cond:
                        self.ticket_revision = h.revision
                        self._revision_cond.notify_all()
        except Exception as e:
            if not self._closed:
                why = str(e) or type(e).__name__
                _diag.error(f"[{self.name}] RECV ERROR: {why} "
                            f"(after {messages} messages, {rows} rows)")
        finally:
            _diag.info(f"[{self.name}] RECV DONE: {messages} messages, "
                       f"{rows} rows, {time.monotonic() - t_connect:.1f}s")
        return why

    def _take(self, n, h):
        """Put a ROWS message's rows into the ring. A pin on the ring (a
        query that reads it, a reader of this stream's own live feed, a
        write of its files) can hold a slot the rows need: the rows
        wait for it, a millisecond at a time, for at most PIN_SECONDS.
        While they wait this reader takes nothing from the socket, so
        the writer's messages wait too. Until 2026-12 a refused append
        ended the connection at once, and the ring started again at the
        writer's newest row."""
        since = None
        said = False
        while True:
            if self.output is not None:
                self.output.before_rows(h.row)   # a file begins here
            try:
                self._taking.ring.apply_feed(self._buf, n)
            except PinStalledError as e:
                if self._closed:
                    return
                now = time.monotonic()
                since = now if since is None else since
                last = h.row + h.rows - 1
                if now - since >= _feed.PIN_SECONDS:
                    raise RuntimeError(
                        f"rows {h.row} to {last} waited {now - since:.0f} s "
                        f"for a pin on this reader's memory, and are given "
                        f"up: {e}") from None
                if now - since >= 1.0 and not said:
                    said = True
                    _diag.warning(f"[{self.name}] rows {h.row} to {last} wait "
                                  f"for a pin on this reader's memory: {e}")
                self._stop_event.wait(0.001)
                continue
            if self.output is not None:
                self.output.after_rows()
            self._caught_up()
            return
