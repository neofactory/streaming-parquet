"""Stream: the newest rows of a stream in memory (an arrow_ring Ring),
under a name. The one class of the API: create_stream() and connect()
both return it.

A stream gets its rows from one source:

  this program's writes   create_stream() made it. It has a ticket
                          heartbeat in the archive, serves its rows to
                          other programs (the live feed), and writes the
                          parquet files.
  the writer, elsewhere   connect() made it. A feed (_connect._Feeder)
                          pulls the writer's rows into a ring of its
                          own. The write calls are an error.
  a stream of this program  connect() made it, in the program that
                          writes the stream: it reads that stream's
                          ring in place, with no copy. The write calls
                          are an error, and closing it does not close
                          the writer's stream.

The read calls are the same for all three, and they are written once,
here.

The writer is only for very fast, low-latency operations. It fills rows
with get_mutable_row, from_wire or append. commit() triggers worker
threads inside the library to forward the data, write the files, and
do everything slow; cut() triggers them too. A reader, in any thread,
calls one of the read calls, and it all just works.

How commit triggers the work (_publish): wake the connections of the
stream's readers (the live feed: _feed_server.py), then compare the
committed count with the files' cursors and submit at most one task per
kind to the worker pool -- the parquet write or tail checkpoint, the
archive pass. A reader's connection sends everything from its next row
to the committed count at the moment it runs, so a slow reader gets
fewer, larger messages and a fast one gets a message per commit, with
nothing configured. The time-driven
work on a quiet stream (the tail checkpoint, the next archive pass, the
ticket beat) runs on the stream's heartbeat thread, which wakes on the
shortest of its intervals. Slow operations never run on a caller's
thread.
"""

import os
import threading
import time

import pyarrow as pa

import parquet_checkpoint
from arrow_ring import StaleReadError

from ._diag import _diag
from ._options import (MemoryOptions, ParquetOptions, LocalDirState,
                       ArchiveState, MemoryState, ConnectionState, View)
from ._connect import ReadCursor, _empty_table, _safe
from ._stream_data import _StreamData
from ._worker_pool import get_pool
from ._files import (Files, KEEP_LABEL, DEFAULT_ROW_GROUP_ROWS,  # noqa: F401
                     _ring_sizes)
from . import _tickets

import socket


def _get_local_ip():
    """Best-effort local IP for the ticket (no traffic sent)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
        finally:
            s.close()
    except Exception:
        return "127.0.0.1"


class Stream:
    """A stream: streaming_parquet.create_stream() makes one this
    program writes, streaming_parquet.connect() one it reads. See the
    module docstring."""

    #: the heartbeat thread never sleeps longer than this between its
    #: time-due checks, whatever the intervals say
    HEARTBEAT_MAX_WAIT_S = 60.0

    def __init__(self, name, schema, feed_server, port, run,
                 memory=None, parquet=None, archive=None, local_dir=None,
                 writer=None,
                 owner=None, make_writer=None, nowhere=None, publish=True,
                 claim=None):
        """`run`: this writer's start time (_clock.run_start()), the same
        value the writer records in its files. `writer`: the
        ParquetWriter the caller built for this stream's archive and
        local_dir, or None for a stream created with no parquet options.
        `make_writer(options)`: builds that writer later, for the first
        start_parquet of such a stream; `nowhere`: why it cannot (no
        archive and no local_dir), or None. `owner`: the held ownership
        (_owner.claim), released at close; None on an internal stream
        that writes no parquet, and `claim()` takes it when the stream
        is published or starts a file. `publish`: other processes can
        find and read the stream; create_stream has registered it with
        the live feed's server (`feed_server`, at `port`)."""
        memory = memory or MemoryOptions()
        self.name = name
        # the source of the rows: this program's writes
        self._connected = False
        self._feeder = None
        self._shared = None
        self._on_close = None
        self._memory = memory
        self._archive = archive
        self._local_dir = local_dir
        row_group_rows = parquet.row_group_rows if parquet else None
        ring_rows, row_group_rows = _ring_sizes(name, memory.rows,
                                                row_group_rows)
        self._ring_rows = ring_rows
        self._data = _StreamData(name, schema, capacity=ring_rows,
                                 segment_bytes=memory.segment_bytes)
        self._ring = self._data.ring
        # The writer of this ring is the program's own thread, which
        # must do no output: the ring keeps the lines its core makes
        # for the log, and the heartbeat thread logs them.
        self._ring.hold_lines = True
        self._feed_server = feed_server
        self._port = port                # the live feed's
        self._ticket_root = archive
        # The run: this writer's start time, one per publisher
        # incarnation. A subscriber that sees it change knows the seq
        # axis restarted (publisher respawn) and resyncs instead of
        # livelocking on the regression; the files record it as sp_run.
        self._run = run
        self._owner = owner
        self._claim = claim
        self._own_lock = threading.Lock()
        self._published = publish
        # One lock over the cursors and flags that commit's _publish,
        # the push task, start_parquet and stop_parquet all touch: the
        # writer's thread, the pool and a host thread may call them.
        self._lock = threading.Lock()

        a = parquet or ParquetOptions()
        # The archive pass of a stream with a local dir and an archive:
        # every archive_seconds while the archive does not have a file
        # whole, and at once when a file is ended, one pass goes to the
        # archive lane.
        self._archive_sink = writer._archive_sink if writer is not None else None
        self._archive_seconds = a.archive_seconds
        self._archive_pass_mono = None    # last archive pass submitted
        self._archive_pass_queued = False # one pass queued at a time
        self._archive_failing = False     # the last pass failed
        self._archive_error = None        # the last failure's text

        # The files: the write plan, the pins and the writes (_files).
        # What is the stream's own comes in as functions: its writer
        # lock, its ticket after a write, its archive pass and its beat.
        self._files = Files(
            name, self._data, ring_rows, self._lock, options=parquet,
            writer=writer, make_writer=make_writer, nowhere=nowhere,
            own=self._own, publish=self._publish,
            writer_made=self._writer_made, options_set=self._options_set,
            wrote=self._wrote, started=self._write_ticket,
            ended=self._file_ended)

        self._set_beat()

        self._pool = get_pool()
        self._closed = False
        self._first_write_logged = False

        # The heartbeat thread: the ticket beat, and the time-due work on
        # a stream committing nothing (the tail checkpoint, the next
        # archive pass). Always runs; the ticket part only with a root.
        if not publish:
            _diag.info(f"[{self.name}] internal stream -- no ticket, not "
                       f"served to other processes")
        elif self._ticket_root is not None:
            _diag.info(f"[{self.name}] ticket heartbeat starting: "
                       f"{self._ticket_root}/tickets/{self.name} "
                       f"(on each change of the archived data, at least "
                       f"every {self._beat_seconds:g}s; stale after "
                       f"{self._stale_after:g}s; host={_get_local_ip()}, "
                       f"port={self._port})")
        else:
            _diag.info(f"[{self.name}] no archive given "
                       f"(archive= / $STREAMING_PARQUET_ARCHIVE) -- no ticket; "
                       f"the stream is local + direct-ticket only")
        # The ticket: written by _write_ticket only, under its own lock,
        # right after each archive pass and catalog write and at least every
        # beat. `revision` counts this run's ticket writes; every message
        # of the live feed carries it, so a live reader knows at once to
        # re-read.
        self._ticket_lock = threading.Lock()
        self._revision_cond = threading.Condition()
        self._ticket_revision = 0
        self._ticket_last_state = None
        self._ticket_next_mono = 0.0
        self._ticket_failing = False
        self._ticket_deleted = False
        if self._parquet is not None:
            self._parquet.on_ticket = self._write_ticket
        # the archive views get their ticket from this writer, in memory
        self._source = self._own_view_source()
        self._heartbeat_stop = threading.Event()
        # set to end the heartbeat's wait early: by close(), and by a
        # commit that leaves a line of the ring's core to log
        self._heartbeat_wake = threading.Event()
        self._heartbeat = threading.Thread(target=self._heartbeat_loop,
                                           daemon=True)
        self._heartbeat.start()

    @classmethod
    def _connect(cls, name, feeder=None, shared=None, on_close=None):
        """A connected stream: connect() makes it. Its rows come from
        `feeder` (a _connect._Feeder: the writer is in another program,
        or not found yet), or from `shared`, the Stream of this name
        that this program writes, whose ring it reads in place.
        `on_close(stream, feeder)` is called when it closes."""
        s = cls.__new__(cls)
        s.name = name
        s._connected = True
        s._feeder = feeder
        s._shared = shared
        s._on_close = on_close
        s._closed = False
        # the memory: the writer's own ring, or none until the feed has
        # its first connection (_resolve)
        s._data = shared._data if shared is not None else None
        # the archive views' ticket: the writer's own, in memory; a fed
        # stream's is set by connect() (it reads the archive's)
        s._source = shared._own_view_source() if shared is not None else None
        return s

    # --- the memory, for every kind of stream --------------------------------

    @property
    def schema(self):
        """The stream's Arrow schema; None for a connected stream before
        its first connection."""
        d = self._resolve()
        return d.schema if d is not None else None

    def _resolve(self):
        """The memory to read: the stream's _StreamData. A fed stream
        gets its ring from the feed -- looked at again at every call,
        because a new run (the writer started again) puts a fresh ring
        in its place. None before the first connection."""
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
                f"{self.connection_state().state})")
        return d

    def _memory_run(self):
        """The run the rows in memory belong to."""
        if not self._connected:
            return self._run
        if self._shared is not None:
            return self._shared._run
        return self._feeder._run

    def _output(self):
        """The output archive of a connected stream (_connect._Output),
        where this program writes the stream; None when it has none."""
        return self._feeder.output if self._feeder is not None else None

    def _needs_output(self, call):
        """The same, for a call that needs it: the error says why this
        stream has none."""
        output = self._output()
        if output is None:
            if self._feeder is None:
                raise ValueError(
                    f"{call}: this connected stream reads a stream of this "
                    f"process in place, and that stream writes the parquet "
                    f"files; a connected stream writes files when it is "
                    f"connected with output_archive=, from another process")
            raise ValueError(
                f"{call}: this connected stream has no output archive for "
                f"files: connect({self.name!r}, ..., output_archive=...) "
                f"names it")
        return output

    def _refuse_write(self, call):
        raise ValueError(
            f"{call}: stream {self.name!r} is connected: this program reads "
            f"it and does not write it. Its writer made it with "
            f"create_stream()")

    def connection_state(self):
        """The link to the writer of a connected stream
        (ConnectionState: state, reason); None for a stream this
        program writes. state is "streaming" when the stream is
        connected and memory has every row its writer had committed
        when the connection was made, of those the reader asked for
        (connect(backfill=True): the whole backfill; after a lost
        connection, the rows of the outage). reason says in words why
        it is not. A dashboard shows it; a daemon's check folds it into
        its own."""
        if not self._connected:
            return None
        if self._closed:
            state = "closed"
        elif self._feeder is not None:
            state = self._feeder.state
        elif self._data.closed:
            state = "closed"
        else:
            state = "streaming"
        reason = None
        if state != "streaming":
            if self._feeder is not None:
                reason = self._feeder.reason or f"not streaming: {state}"
            elif self._closed:
                reason = "this connected stream is closed"
            else:
                reason = (f"the stream {self.name!r} of this process, read "
                          f"in place, is closed")
        return ConnectionState(state=state, reason=reason)

    def _set_beat(self):
        """The ticket's beat: the longest gap between ticket writes, the
        interval at which the archive's data changes -- archive_seconds
        for an archive behind a local dir, else the checkpoint interval
        (archive_seconds when there is none). The heartbeat writes the
        ticket when the archived state changes, and at least once a beat.
        With it, when a reader may call this writer dead: the one rule
        (three beats, at least 30 seconds), written into the ticket."""
        if self._archive_sink is None and self._checkpoint_seconds is not None:
            self._beat_seconds = self._checkpoint_seconds
        else:
            self._beat_seconds = self._archive_seconds
        self._stale_after = parquet_checkpoint.dead_after(self._beat_seconds)

    # --- the files' state, as the rest of the stream reads it -------------

    @property
    def _parquet(self):
        """The ParquetWriter; None while no file was ever started."""
        return self._files.writer

    @property
    def _recording(self):
        return self._files.recording

    @property
    def _checkpoint_seconds(self):
        return self._files.checkpoint_seconds

    @property
    def _row_group_seconds(self):
        return self._files.row_group_seconds

    def _writer_made(self, writer):
        """The first writer, built by a start_parquet of a stream
        created with none. Under the lock."""
        writer.on_ticket = self._write_ticket
        self._archive_sink = writer._archive_sink

    def _options_set(self, options):
        """New parquet options: the archive pass's interval and the
        ticket's beat follow. Under the lock."""
        self._archive_seconds = options.archive_seconds
        self._set_beat()

    def _wrote(self):
        """A write landed where the writer writes. With no copy to make
        that is where readers read: the ticket says so now."""
        if self._archive_sink is None:
            self._write_ticket()

    @property
    def parquet_options(self):
        """The ParquetOptions this stream writes its files with: given at
        creation or to a start_parquet. None when it was given none and
        no file was ever started. A connected stream: the options of
        the files of its output archive."""
        if self._connected:
            output = self._output()
            return output.options if output is not None else None
        return self._files.options

    @property
    def _ticket(self):
        """The ticket: who writes the stream, how often the archive's data
        changes and when a reader should call the writer dead, what the
        archive holds of this run, and the files there still unfinished:
        each as the path of its newest checkpoint version (an object
        written once and never changed; a superseded one stays
        keep_seconds, 10 minutes, so a reader holding a slightly old
        ticket can still open it). `files` says of each unfinished file
        where it sits on the stream's row numbers (first_row), how many
        of its rows are in finished row groups (final_rows) and how many
        it has (rows): what a view needs to change from the archive to
        its ring at a row the ring still holds, with no download.
        `unfinished` is the same paths alone."""
        from ._clock import now as _now
        t = self._ticket_state()
        t["revision"] = self._ticket_revision
        t["ts"] = _now()
        return t

    @property
    def ticket_revision(self):
        if self._connected:
            src = self._shared if self._shared is not None else self._feeder
            return src.ticket_revision
        return self._ticket_revision

    def wait_ticket_revision(self, seen, timeout, stopped=None):
        """Until this writer's ticket revision differs from `seen`
        (returns it) or `timeout` seconds pass (returns None) -- the
        writer's own views follow its ticket this way, in memory.
        `stopped`: the waiter's own "stop now"; it ends the wait when
        the waiter notifies _revision_cond."""
        if self._connected:
            src = self._shared if self._shared is not None else self._feeder
            return src.wait_ticket_revision(seen, timeout, stopped)
        with self._revision_cond:
            if self._revision_cond.wait_for(
                    lambda: (self._ticket_revision != seen or self._closed
                             or (stopped is not None and stopped())),
                    timeout):
                return self._ticket_revision
        return None

    def _own_view_source(self):
        """The TicketSource for views over a stream this process writes:
        the ticket as this writer holds it, its revisions, its run and
        its ring. None without a ticket (no archive)."""
        if self._ticket_root is None:
            return None
        from ._views import TicketSource
        return TicketSource(
            self.name, self._archive,
            ticket=lambda: self._ticket if self._ticket_revision else None,
            revisions=self, run=lambda: self._run,
            memory=self._data.iter_chunks, window=self._data.window)

    def _write_ticket(self):
        """Write the ticket if what it says changed or a beat passed.
        True when the archive's ticket says the current state (written
        now, or already). Every write raises the revision and tells
        connected readers (an empty batch carrying it)."""
        if self._ticket_root is None:
            return True
        from ._clock import now as _now
        with self._ticket_lock:
            if self._ticket_deleted:    # closed: a late task writes nothing
                return False
            state = self._ticket_state()
            if (state == self._ticket_last_state
                    and time.monotonic() < self._ticket_next_mono):
                return True
            ticket = dict(state, revision=self._ticket_revision + 1,
                          ts=_now())
            # An internal stream keeps its ticket in memory only: its
            # own views follow it there, and no other process is told.
            published = self._published
            try:
                if published:
                    _tickets.put_ticket(self._ticket_root, self.name, ticket)
            except Exception as e:
                if not self._ticket_failing:
                    self._ticket_failing = True
                    _diag.error(f"[{self.name}] ticket write failing: {e}")
                return False
            first = self._ticket_revision == 0
            with self._revision_cond:
                self._ticket_revision += 1
                self._revision_cond.notify_all()
            self._ticket_last_state = state
            self._ticket_next_mono = time.monotonic() + self._beat_seconds
            if self._ticket_failing:
                self._ticket_failing = False
                _diag.info(f"[{self.name}] ticket write recovered")
        if first and published:
            _diag.info(f"[{self.name}] first ticket published: "
                       f"{self._ticket_root}/tickets/{self.name} -> "
                       f"{ticket}")
        # The readers are told of the new revision at once.
        self._feed_server.notify(self.name)
        return True

    def _ticket_state(self):
        """The ticket without its write time: what a change is judged by."""
        p = self._parquet
        if p is not None:
            archived_row, archived_at, files, catalog_etag = p.archived_ticket()
            where = p.archive_location()
            files = [dict(f, checkpoint=f"{where}{f['checkpoint']}")
                     for f in files]
            keep_seconds = p.superseded_keep_s
        else:
            archived_row, archived_at, files = -1, None, []
            catalog_etag = None
            keep_seconds = None
        # `unfinished`, the checkpoint paths alone, is what a reader from
        # before `files` knows
        unfinished = [f["checkpoint"] for f in files]
        return {"name": self.name, "host": _get_local_ip(),
                "feed_port": self._port, "run": self._run,
                "beat_seconds": self._beat_seconds,
                "stale_after": self._stale_after,
                "checkpoint_seconds": self._checkpoint_seconds,
                "archive_seconds": (self._archive_seconds
                                 if self._archive_sink is not None else None),
                "archived_row": archived_row, "archived_at": archived_at,
                "unfinished": unfinished, "files": files,
                "keep_seconds": keep_seconds,
                "catalog_etag": catalog_etag}

    # --- published or internal ------------------------------------------------

    def _own(self):
        """Hold the stream's writer lock: taken the first time the
        stream is published or starts a file, held until close. Raises,
        naming the holder, when another writer has it."""
        with self._own_lock:
            if self._owner is None and self._claim is not None:
                self._owner = self._claim()

    @property
    def published(self):
        """True when this program writes the stream and other processes
        can find and read it. A connected stream: False, its writer
        publishes it; with an output archive, whether this program
        publishes it there now (it does from the first connection on)."""
        if self._connected:
            output = self._output()
            return output is not None and output.published
        return self._published

    def publish(self):
        """Let other processes find the stream (its ticket in the archive)
        and read it (the live feed). Takes the stream's writer lock;
        raises, naming the holder, when another writer has it."""
        if self._connected:
            if self._output() is None:
                self._refuse_write("publish")
            self._output().publish(True)
            return
        if self._closed:
            raise ValueError(f"stream {self.name!r} is closed")
        self._own()
        with self._ticket_lock:
            if self._published:
                return
            self._feed_server.register_stream(self.name, self)
            self._published = True
            self._ticket_last_state = None      # the next write goes to the archive
        _diag.info(f"[{self.name}] published")
        self._write_ticket()

    def unpublish(self):
        """Make the stream internal: its ticket is deleted and the live
        feed stops serving it. A connected reader sees what it sees
        when a writer closes. Code in this process still reads it. A
        connected stream: an error with no output archive; with one,
        the stream it writes there is made internal, and its files go
        on."""
        if self._connected:
            if self._output() is None:
                self._refuse_write("unpublish")
            self._output().publish(False)
            return
        with self._ticket_lock:
            if not self._published:
                return
            self._published = False
            if self._ticket_root is not None:
                try:
                    _tickets.delete_ticket(self._ticket_root, self.name)
                except Exception as e:
                    _diag.error(f"[{self.name}] ticket delete failed on "
                                f"unpublish: {e}")
        self._feed_server.unregister_stream(self.name)
        _diag.info(f"[{self.name}] unpublished")

    # --- writing: the fast path -----------------------------------------------

    def get_mutable_row(self, block_s=0.0):
        """Allocate the next slot; the ring vocabulary all the way up.
        On this origin ring, PinStalledError is fatal territory. An
        error on a connected stream, as every write call is: this
        program does not write it."""
        if self._connected:
            self._refuse_write("get_mutable_row")
        return self._ring.get_mutable_row(block_s=block_s)

    def commit(self):
        """Freeze allocated rows: visible to readers at once. Then the
        publish step (memory writes and queue puts): the readers'
        connections are woken, and the parquet write when due and the
        archive pass when due are submitted to the worker pool. Nothing
        slow runs here."""
        if self._connected:
            self._refuse_write("commit")
        count = self._ring.commit()
        if count > 0:
            if not self._first_write_logged:
                _diag.info(f"[{self.name}] FIRST WRITE: {count} rows "
                           f"(newest_seq={self._ring.newest_seq})")
                self._first_write_logged = True
            self._publish()
        return count

    def append(self, rows):
        """Many rows at once: a pyarrow RecordBatch or Table (one C
        memcpy set per batch), or a dict for one flat row. Committed as
        a unit, then published like commit()."""
        if self._connected:
            self._refuse_write("append")
        if isinstance(rows, pa.Table):
            n = 0
            for batch in rows.to_batches():
                self._ring.append_batch(batch)
                n += batch.num_rows
        elif isinstance(rows, pa.RecordBatch):
            self._ring.append_batch(rows)
            n = rows.num_rows
        elif isinstance(rows, dict):
            row = self._ring.get_mutable_row()
            for key, value in rows.items():
                setattr(row, key, value)
            n = self._ring.commit()
        else:
            raise TypeError(f"append: a RecordBatch, Table or dict, not "
                            f"{type(rows).__name__}")
        if n > 0:
            if not self._first_write_logged:
                _diag.info(f"[{self.name}] FIRST WRITE: {n} rows (append)")
                self._first_write_logged = True
            self._publish()
        return n

    def wire_map(self, entries):
        if self._connected:
            self._refuse_write("wire_map")
        return self._ring.wire_map(entries)

    def from_wire(self, wmap, frame):
        if self._connected:
            self._refuse_write("from_wire")
        return self._ring.from_wire(wmap, frame)

    # --- the publish step: what commit triggers ---------------------------------

    def _publish(self):
        """Compare counts; submit at most one task per kind. Pointer work
        and queue puts, microseconds. Called by commit, append, cut, and
        the heartbeat thread for the time-due part. A commit only wakes
        the readers' connections (see _feed_server)."""
        committed = self._ring.newest_seq + 1
        if self._ring.lines_held:
            self._heartbeat_wake.set()   # the heartbeat thread logs them
        if self._feed_server is not None:
            self._feed_server.notify(self.name)
        with self._lock:
            write = self._files.committed(committed)
            archive_pass = self._archive_pass_due()
            if archive_pass:
                self._archive_pass_queued = True
                self._archive_pass_mono = time.monotonic()
        if write:
            self._files.submit(committed)
        if archive_pass:
            self._pool.submit("archive", self.name, self._do_archive_pass)

    # --- the archive's standing ---------------------------------------------

    # --- where the rows are: the local dir and the archive -----------------

    def local_dir_state(self):
        """The local dir's standing (LocalDirState), for a program's
        display and status; None for a stream with no local dir (a
        connected stream has none). A failing local dir means rows are
        nowhere but the ring."""
        if self._connected or self._local_dir is None:
            return None
        w = self._files.write_state()
        return LocalDirState(
            failing=w.failing, error=w.error,
            location=os.path.join(self._local_dir, "streams", self.name))

    def archive_state(self):
        """The archive's standing (ArchiveState); None for a stream with
        no archive. With a local dir it is the copy from the local dir
        to the archive: a failure of it loses nothing, the rows wait in
        the local dir, and not_archived names the finished files that
        wait. With no local dir it is the writes themselves: a failure
        means rows are nowhere but the ring.

        A connected stream: the standing of its output archive
        (connect(output_archive=)), where the rows it receives are
        written straight; None when it has none."""
        if self._connected:
            output = self._output()
            return output.archive_state() if output is not None else None
        if self._archive is None:
            return None
        w = self._files.write_state()
        location = _tickets.stream_folder(self._archive, self.name)
        if self._local_dir is None:
            return ArchiveState(failing=w.failing, error=w.error,
                                location=location, not_archived=[],
                                catalog_error=w.catalog_error)
        p = self._parquet
        return ArchiveState(
            failing=self._archive_failing, error=self._archive_error,
            location=location,
            not_archived=p.get_not_archived() if p is not None else [],
            catalog_error=w.catalog_error)

    def get_local_dir_row_number(self):
        """The number of the newest row that is in the local dir, in a
        written piece of a file or in a checkpoint; -1 when no row is
        there yet, and for a stream with no local dir. A program that
        must acknowledge its input only when the row is safe on this
        machine (a queue consumer) notes get_newest_row_number() after
        its commit, and waits until this number reaches it. The number
        moves when the library's worker has written, a moment after the
        commit; a write fault shows in local_dir_state(). A row
        committed while parquet was off is in no file: the number
        passes it when a later row is written."""
        if self._connected or self._local_dir is None:
            return -1
        return self._files.written_row_number()

    def get_archive_row_number(self):
        """The number of the newest row that is in the archive, in a
        written piece of a file or in a checkpoint; -1 when no row is
        there yet, and for a stream with no archive. With a local dir
        it moves at each archive pass, and after a cut it reaches the
        cut's last row when the finished file is in the archive. With
        no local dir it moves at each checkpoint. A fault shows in
        archive_state(). A connected stream: the newest row in its
        output archive (connect(output_archive=)); -1 when it has none."""
        if self._connected:
            output = self._output()
            return output.written_row_number() if output is not None else -1
        if self._archive is None:
            return -1
        if self._local_dir is None:
            return self._files.written_row_number()
        p = self._parquet
        return p.archived_ticket()[0] if p is not None else -1

    def get_in_progress_parquet_file(self):
        """The name of the Parquet file open right now, or None when
        none is: the next committed row then opens a new one (a host
        stamps header state onto the rows it writes while that is so,
        so the state lands in the new file's first records). A
        connected stream: the open file of its output archive."""
        if self._connected:
            output = self._output()
            return output.open_file() if output is not None else None
        return self._files.write_state().file

    def get_newest_row_number(self):
        """The number of the newest committed row, and -1 when there is
        none: after a commit(), the number of the last row that commit
        held. The first row a writer commits is 0. A connected stream:
        the newest row it has received, with the number its writer gave
        it; -1 before the first."""
        if self._connected:
            d = self._resolve()
            return d.newest_visible_seq() if d is not None else -1
        return self._ring.newest_seq

    @property
    def archive_location(self):
        """Where the stream's files are: <archive>/streams/<name> in the
        archive the stream is in (the writer's archive, or the one this
        stream connected through). None when unknown: a stream with no
        archive, or one connected by a ticket given directly."""
        if not self._connected:
            return _tickets.stream_folder(self._archive, self.name)
        if self._shared is not None:
            return self._shared.archive_location
        return self._feeder.archive_location

    # --- the archive pass ---------------------------------------------------

    def _archive_pass_due(self):
        if (self._archive_sink is None or self._parquet is None
                or self._archive_pass_queued):
            return False
        if not self._parquet.get_archive_owed() and self._parquet._archive_recovered:
            return False
        return (self._archive_pass_mono is None
                or time.monotonic() - self._archive_pass_mono >= self._archive_seconds)

    def _submit_archive_pass(self, on_done=None):
        with self._lock:
            self._archive_pass_queued = True
            self._archive_pass_mono = time.monotonic()
        self._pool.submit("archive", self.name, self._do_archive_pass, on_done=on_done)

    def _file_ended(self):
        """A file was ended (a cut, a stop, a start's mark, the size
        limit), on the parquet lane. With a local dir and an archive,
        one archive pass goes now: the finished file is archived
        without waiting for the interval. A pass that fails is tried
        again at the interval, not at once."""
        if self._archive_sink is None or self._archive_pass_queued:
            return
        self._submit_archive_pass()

    def _do_archive_pass(self):
        with self._lock:
            self._archive_pass_queued = False
        try:
            self._parquet.archive_pass()
        except Exception as e:
            self._archive_error = str(e)
            if not self._archive_failing:
                _diag.warning(f"[{self.name}] the archive pass is failing: {e}")
                self._archive_failing = True
            return
        if self._archive_failing:
            _diag.info(f"[{self.name}] the archive pass recovered")
            self._archive_failing = False
            self._archive_error = None
        self._write_ticket()            # right after the pass

    # --- memory -----------------------------------------------------------

    def _rows_only_in_memory(self):
        """Committed rows in no file yet: everything past the last
        checkpoint. On a stream that writes no files, everything. None
        for a fed stream with no output archive: no file of this
        program's has any row of it."""
        if not self._connected:
            return self._files.rows_only_in_memory()
        if self._shared is not None:
            return self._shared._rows_only_in_memory()
        output = self._output()
        return output.rows_only_in_memory() if output is not None else None

    def _lost_rows(self):
        """Rows that left memory before they were written to a file."""
        if not self._connected:
            return self._files.lost_rows
        if self._shared is not None:
            return self._shared._lost_rows()
        output = self._output()
        return output.lost_rows() if output is not None else 0

    def memory_state(self):
        """What the stream holds in memory right now (MemoryState)."""
        d = self._resolve()
        if d is None:
            return MemoryState(rows=0, rows_only_in_memory=0, capacity=0)
        newest = d.newest_visible_seq()
        held = 0 if newest < 0 else newest - d.oldest_seq + 1
        only = int(self._rows_only_in_memory() or 0)
        return MemoryState(rows=held, rows_only_in_memory=min(only, held),
                           capacity=d.ring.capacity,
                           lost_rows=int(self._lost_rows()))

    # --- the boundaries of the files ----------------------------------------

    def cut(self, label=KEEP_LABEL):
        """End the current file at the last committed row; the next
        committed row begins a new file, named by the time that row is
        committed and carrying `label`: omitted keeps the current label, None
        clears it, a string sets it. No committed row is skipped. The
        boundary call for a continuously recording host (a program
        start: cut(label=program); its end: cut(label=None)). Triggers
        the pool like commit does; returns at once.

        A connected stream cuts the files of its output archive
        (connect(output_archive=)), at the last row received; with no
        output archive it has no files, and the call is an error."""
        if self._connected:
            self._needs_output("cut").cut(label)
            return
        self._files.cut(label)

    def start_parquet(self, label=None, options=None):
        """Start a new file now. It carries `label` in its name and
        holds the rows committed from THIS moment: the call is a mark in
        the stream. Rows committed before it are not put into the new
        file. If a file is open, it ends at the mark, with every row
        committed before the mark in it. If no file was open (the
        stream was created with parquet=None, or stopped), the rows
        committed while it was off are in no file.

        options: a ParquetOptions for the files from this one on. It
            replaces the stream's options whole. None = the options the
            stream has, or the defaults when it never had any. A row
            group the ring cannot hold is refused: the ring was sized at
            creation.

        The stream stays live throughout. Returns at once: the pool
        ends the old file and builds what the new one needs.

        A connected stream starts a file of the rows it receives, in
        its output archive: <output_archive>/streams/<name>/. Before
        the first connection the call is noted, and the files begin
        with the first row received. With no output archive the call
        is an error."""
        if self._connected:
            self._needs_output("start_parquet").start(label, options)
            return
        self._files.start(label, options)

    def stop_parquet(self):
        """End the open file, with every row committed up to now in it.
        Rows still flow to readers and to memory. The stream keeps its
        options for the next start_parquet. A connected stream ends
        the open file of its output archive."""
        if self._connected:
            self._needs_output("stop_parquet").stop()
            return
        self._files.stop()

    # --- reading: the same calls on every stream --------------------------------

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

    def read_cursor(self, since=None, columns=None, from_oldest=False):
        """A read cursor: the rows this reader has not read yet. Iterate
        it for rows, or .arrow_table() for all of them as one table.
        Each read cursor keeps its own place.

        Where it begins is evaluated once, when the stream is
        streaming: at once when it is now, else at the moment it next
        is (connection_state().state == "streaming": connected, and
        memory has the rows from before the connection that were asked
        for). Before that the cursor gives no row.
        The default begins at the current row: the rows committed from
        now on; for a cursor made before the stream was streaming, the
        rows committed from the connection on. from_oldest=True begins
        at the oldest row in memory. since=(column, value) begins at
        the first row at or after that value."""
        return ReadCursor(self, since=since, columns=columns,
                          from_oldest=from_oldest)

    def arrow_table(self, columns=None, rows=None, since=None):
        """Memory as one Arrow table, zero copy: the table pins the
        rows it holds, and no others, until it is dropped (drop it or
        copy it; a numpy view of a column keeps it).

        No selector: the rows not yet in a file. On a stream that
        writes no files, everything it holds.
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
        else:
            only = self._rows_only_in_memory()
            if only is not None:
                lo = max(lo, hi - int(only))
        if hi <= lo:
            return _empty_table(d.schema, cols)
        rs = d.pin(lo, hi)
        if rs.hi <= rs.lo:
            rs.release()
            return _empty_table(d.schema, cols)
        t = rs.detach()
        return t.select(cols) if cols else t

    # --- DuckDB views ------------------------------------------------------------

    def duckdb_live(self, con, name=None, row_ids=False):
        """Memory as a DuckDB view that stays current: register once,
        every query sees the current rows. A scan reads memory a chunk
        at a time and pins only the chunk in hand, so a query holds
        nothing of the ring between chunks, however long it runs.
        The view shows at most the newest three quarters of the ring's
        capacity: a scan does not begin in the oldest quarter of a full
        ring, the rows the writer reuses next (src/core/sp.h: THE SCAN).
        On a connected stream the view follows the writer: when the
        writer starts again, the next query reads the fresh ring, the
        new run's rows.
        row_ids: also the columns sp_run_start_time and
        sp_run_row_number (src/core/sp.h: ROW IDS)."""
        from ._views import _LiveMemory, _MemoryProxy, live_first_row
        d = self._require()
        vname = name or f"sp_live_{_safe(d.name)}"
        if row_ids:
            from . import _core
            from ._views import refuse_row_id_columns
            refuse_row_id_columns(d.name, d.schema)
            mem = f"__sp_live_{_safe(vname)}"
            con.register(mem, _MemoryProxy(
                lambda lo: self._require().iter_chunks(lo), d.schema,
                run=self._memory_run,
                first_row=lambda: live_first_row(self._require())))
            con.execute(_core.view_live_sql(vname, mem))
            return View(con, vname, unregister=lambda: con.unregister(mem))
        con.register(vname, _LiveMemory(self._require))
        return View(con, vname, unregister=lambda: con.unregister(vname))

    def _view_source(self, archive):
        """The TicketSource for this stream's archive views: its own
        (the archive it is in), or one over `archive` (a stream
        connected by a ticket given directly names it)."""
        from ._views import TicketSource
        if archive is None:
            if self._source is None:
                raise ValueError(
                    f"{self.name!r}: the archive views read the archive, and "
                    f"this stream has none: give create_stream() or "
                    f"connect() an input_archive=, or pass archive= here")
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
        kept current from the ticket (_views). The DuckDB connection
        must be opened with allow_unsigned_extensions. Needs no link to
        the writer: the files know the columns. row_ids: as
        duckdb_live."""
        from ._views import ArchiveView
        src = self._view_source(archive)
        return ArchiveView(con, src, name or f"sp_archive_{_safe(self.name)}",
                           self.schema, with_memory=False, row_ids=row_ids)

    def duckdb_all(self, con, name=None, archive=None, row_ids=False):
        """Memory plus the files, one DuckDB view, exact at the seam:
        the files the ticket names up to the seam, memory after it. To
        the extent that rows are in memory the view uses them: the seam
        is the oldest row boundary the archive has above the ring's
        oldest quarter (_views). A connected stream with no link to its
        writer leaves the memory piece out, and connection_state() says
        why; the files still answer. row_ids: as duckdb_live."""
        from ._views import ArchiveView
        src = self._view_source(archive)
        return ArchiveView(con, src, name or f"sp_{_safe(self.name)}",
                           self.schema, with_memory=True, row_ids=row_ids)

    # --- private: the sequence axis (the library's row address) ------------------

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

    # --- Lifecycle -----------------------------------------------------------

    def close(self):
        """Final publish + cut, drain tasks, close parquet, stop the
        heartbeat, unregister, clear the retained ticket.

        A connected stream: its feed stops, and the stream it writes
        in its output archive closes (the open file ends, the ticket
        goes). The writer's stream is not closed, also when this stream
        read its ring in place."""
        if self._closed:
            return
        self._closed = True
        if self._connected:
            feeder = self._feeder
            if feeder is not None:
                feeder.close()
            if self._on_close is not None:
                try:
                    self._on_close(self, feeder)
                except Exception:
                    pass
            return
        # Every step of close is timed and reported in ONE line at the
        # end, so a slow shutdown names its step (2026-10-23: a 55 KB
        # file took 16 s to finish at close and nothing said where).
        t_close = time.monotonic()
        steps = []

        def step(label, t0):
            steps.append(f"{label} {time.monotonic() - t0:.2f}s")

        t0 = time.monotonic()
        self._publish()
        step("publish", t0)
        if self._recording:
            t0 = time.monotonic()
            self.cut()
            step("cut", t0)
        self._data.mark_closed()

        # Drain this stream's parquet queue, and close the file.
        t0 = time.monotonic()
        if not self._files.finish(timeout=5.0):
            _diag.warning(f"[{self.name}] close: parquet queue didn't "
                          f"drain in 5s")
            step("parquet-close TIMEOUT", t0)
        else:
            step("parquet-close", t0)

        # The closing archive pass: with the link up, the last file is
        # finished in the archive before we return. With it down, the
        # file stays in the local dir and the next start's recovery
        # finishes it.
        if self._archive_sink is not None:
            archived = threading.Event()
            t0 = time.monotonic()
            self._submit_archive_pass(on_done=archived.set)
            for _ in range(3):               # 3 s, a progress line a second
                if archived.wait(timeout=1.0):
                    break
                doing = self._parquet.archiving_now()
                if doing:
                    _diag.info(f"[{self.name}] close: {doing}, "
                               f"{time.monotonic() - t0:.0f} s so far")
            if not archived.is_set():
                doing = self._parquet.archiving_now() or "the archive pass"
                msg = (f"[{self.name}] close: still {doing} after "
                       f"{time.monotonic() - t0:.0f} s; the file is complete "
                       f"in the local dir ({self._parquet.get_dir()}) and "
                       f"the next start archives it")
                _diag.warning(msg)
                step("archive-wait TIMEOUT", t0)
            else:
                step("archive", t0)

        # The catalog lists the last file before the stream goes, when it
        # can in a few seconds; otherwise its pass stops between two files
        # and the
        # next start's reconcile does the rest.
        if self._parquet is not None and self._parquet.catalog is not None:
            t0 = time.monotonic()
            cat = self._parquet.catalog
            cat.poke()
            done = False
            for _ in range(5):               # 5 s, a progress line a second
                if cat.wait(1.0):
                    done = True
                    break
                n, total = cat.progress
                if total > 1:
                    _diag.info(f"[{self.name}] close: catalog pass "
                               f"running, {n} of {total} file(s) listed")
            if done:
                step("catalog", t0)
            else:
                n, total = cat.progress
                _diag.info(f"[{self.name}] close: stopping the catalog "
                           f"pass after its current file ({n} of {total} "
                           f"listed)")
                cat.stop()
                if cat.wait(10.0):
                    step("catalog STOPPED", t0)
                else:
                    _diag.error(f"[{self.name}] close: the catalog pass did "
                                f"not stop within 10 s (one registration "
                                f"hung?); the process exiting now may abort "
                                f"inside DuckDB")
                    step("catalog STOP TIMEOUT", t0)

        t0 = time.monotonic()
        self._heartbeat_stop.set()
        self._heartbeat_wake.set()
        if self._heartbeat is not None:
            self._heartbeat.join(timeout=2.0)
        step("heartbeat", t0)

        if self._feed_server is not None:
            t0 = time.monotonic()
            try:
                self._feed_server.unregister_stream(self.name)
            except Exception:
                pass
            step("unregister", t0)

        # Unregister from the module so the name is reusable (a closed
        # stream lingering in the registry made re-creation raise
        # "already exists" forever).
        from . import _forget_stream
        _forget_stream(self)

        if self._ticket_root is not None:
            t0 = time.monotonic()
            try:
                with self._ticket_lock:     # no write after this one
                    self._ticket_deleted = True
                    if self._published:
                        _tickets.delete_ticket(self._ticket_root, self.name)
            except Exception as e:
                _diag.error(f"[{self.name}] ticket delete failed on "
                            f"close: {e}")
            step("ticket", t0)
        if self._owner is not None:
            self._owner.release()        # the next writer may start now
        self._ring.log_lines()           # the heartbeat has stopped
        _diag.info(f"[{self.name}] closed in "
                   f"{time.monotonic() - t_close:.2f}s: " + ", ".join(steps))

    # --- Internal: heartbeat --------------------------------------------------

    def _heartbeat_wait(self):
        """The shortest interval among the stream's time-driven jobs."""
        waits = [self.HEARTBEAT_MAX_WAIT_S]
        if self._ticket_root is not None:
            waits.append(self._beat_seconds)
        waits.extend(self._files.intervals())
        if self._archive_sink is not None:
            waits.append(self._archive_seconds)
        return max(0.01, min(waits) / 2.0)

    def _heartbeat_loop(self):
        stop = self._heartbeat_stop
        while not stop.is_set():
            # the lines the ring's core made on the writer's thread
            self._ring.log_lines()
            # the beat: the ticket at least every beat (the archive passes
            # write it as they land; this covers a stream with nothing new)
            self._write_ticket()
            # The time-due part of the publish step: a quiet stream's
            # tail checkpoint, the next archive pass. Cheap when nothing is due.
            try:
                self._publish()
            except Exception as e:
                _diag.error(f"[{self.name}] heartbeat publish failed: {e}")
            # The catalog's owed pass: the reconcile at start, a retry
            # after a failure (a finished file pokes it at once).
            if self._parquet is not None and self._parquet.catalog is not None:
                self._parquet.catalog.poke()
            # Wait on the event, not a polled sleep: a close() wakes it
            # at once, and so does a commit with a line to log.
            self._heartbeat_wake.wait(self._heartbeat_wait())
            self._heartbeat_wake.clear()
