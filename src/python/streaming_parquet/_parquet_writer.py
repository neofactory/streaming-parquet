"""Parquet file writer with rotation support, on parquet_checkpoint.

Each file is written as chunks + a checkpoint (safe through a crash,
queryable while open via `name.parquet.ckpt`); rotation and close
finalize it into an ordinary .parquet file. At construction the writer
finalizes any checkpoint a crashed prior run left under ITS OWN
stream-name prefix (never other streams' live files in a shared dir).

With an `archive_sink` (the stream has a local dir and an archive),
the writer writes in the local dir and a parquet_checkpoint.Uploader
copies every file to the archive: the local dir stays the writer's
own copy at the checkpoint interval, and archive_pass() copies chunks
and the newest checkpoint to the archive at whatever interval the link
allows. A file is finished in one order: final checkpoint in the local
dir, copied to the archive, assembly in the local dir, assembly in the
archive. While the archive is unreachable a finished file stays in its
checkpoint form in the local dir (readable, safe through a crash), the writer
moves on to the next file, and every later archive_pass() tries again.
The recovery at a start goes through the same path.
"""

import os
import threading
from datetime import datetime

from ._clock import now as _wall_time

import pyarrow as pa

import parquet_checkpoint

import time

from . import _core
import logging

from ._diag import _diag


def default_encodings(schema):
    """{column path: encoding} for every integer and float leaf of the
    schema, the writer's defaults: DELTA_BINARY_PACKED on integers (a
    counter that steps by one packs to a fraction of a bit, a quiet
    column to almost nothing) and BYTE_STREAM_SPLIT on float32/float64
    (the slowly-varying high bytes group together and compress). With
    zstd 9 and dictionary off, measured on a June 2026 CNC fieldbus recording:
    12.8 bytes per row against 28.9 with pyarrow's defaults. Struct
    leaves are `parent.child`, list elements `name.list.element`."""
    out = {}

    def walk(path, t):
        if pa.types.is_struct(t):
            for f in t:
                walk(f"{path}.{f.name}", f.type)
        elif (pa.types.is_list(t) or pa.types.is_large_list(t)
              or pa.types.is_fixed_size_list(t)):
            walk(f"{path}.list.element", t.value_type)
        elif pa.types.is_integer(t):
            out[path] = "DELTA_BINARY_PACKED"
        elif pa.types.is_float32(t) or pa.types.is_float64(t):
            out[path] = "BYTE_STREAM_SPLIT"

    for f in schema:
        walk(f.name, f.type)
    return out


class ParquetWriter:
    """Writes RecordBatches to Parquet files with rotation support.

    Files land in: <base_dir>/streams/<name>/YYYYMMDD-HHMMSS[-<label>].parquet
    (one directory per stream, the same shape under a bucket root), the
    optional label set via set_label() before the next _open().
    While a file is open, its exact committed prefix is readable by any
    process via the `.ckpt` object (parquet_checkpoint.live_table).
    """

    #: An archive pass at or over this many seconds is logged with its
    #: per-file, per-phase breakdown at normal verbosity.
    ARCHIVE_SLOW_S = 1.0

    def __init__(self, stream_name, schema, run, base_dir=None,
                 compression="zstd", compression_level=None,
                 sink=None, archive_sink=None,
                 use_dictionary=None, column_encoding=None):
        """
        run: the writing stream's run (its start time, _clock.run_start());
            every file records it as sp_run beside sp_base_seq, so a
            reader can tell which run's row numbers a file's are.
        sink: where the writer writes -- a parquet_checkpoint sink
            (DirSink, S3Sink); None = a DirSink under <base_dir>. A
            failure of it is a failure to write the rows at all.
        archive_sink: the archive, when the writer writes in a local
            dir: a parquet_checkpoint sink the local dir is copied to,
            name for name, through an Uploader; None = no copy (the
            writer writes straight to the archive, or the stream has
            none). Its failure delays the archiving and loses nothing.
        compression / compression_level: passed straight to pyarrow.
            Default zstd; level 9 when the codec is zstd and no level is
            given (another codec gets its own default level).
        use_dictionary / column_encoding: pyarrow's own per-column
            controls (use_dictionary: True, False or the list of column
            names to dictionary-encode; column_encoding: {column path:
            "DELTA_BINARY_PACKED" | "BYTE_STREAM_SPLIT" | ...}). Laid
            over the defaults (default_encodings): a column named here
            takes the encoding given; a dictionary column drops its
            default encoding (pyarrow takes one or the other). Default:
            dictionary off.
        """
        self._stream_name = stream_name
        self._schema = schema
        self._run = run
        self._compression = compression
        self._compression_level = compression_level
        self._use_dictionary = use_dictionary
        self._column_encoding = column_encoding
        # The layout, the same under a directory and under a bucket:
        # <root>/streams/<name>/<files>, the ticket at <root>/tickets/<name>.json.
        stream_dir = os.path.join("streams", stream_name)
        if sink is None:
            if base_dir is None:
                base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            self._dir = os.path.join(base_dir, stream_dir)
            os.makedirs(self._dir, exist_ok=True)
            sink = parquet_checkpoint.DirSink(self._dir)
        else:
            self._dir = None            # the writer does not write in a local directory
            sink = sink.sub(stream_dir)
        self._sink = sink
        self._archive_sink = (archive_sink.sub(stream_dir) if archive_sink is not None
                              else None)
        # file name -> Uploader: the open file and each finished file the
        # archive does not have whole yet
        self._to_archive = {}
        # What the archive holds of this run, for the ticket, and when a
        # finished file's checkpoints are deleted: the stream core's
        # rule and state (src/core/sp.h, WHAT THE ARCHIVE HOLDS). Written on
        # the pool's lanes, read by the stream's heartbeat thread, under
        # _archive_lock. In short: a finished file stays in the ticket
        # until a published catalog lists it; then the ticket drops it,
        # and its checkpoints are deleted the keep time later, in an
        # archive pass (discard_due), so a reader told of them still
        # finds them.
        self._archive_lock = threading.Lock()
        self._archive = _core.Archive(parquet_checkpoint.SUPERSEDED_KEEP_S)
        # file -> the sink that holds its checkpoints, from the moment
        # it is finished until they are deleted
        self._ckpt_sink = {}
        self.catalog = None             # _catalog.Catalog, set by create_stream
        self._ticket_catalog = None     # the catalog version the ticket names
        # The newest row of this run that the archive held before this
        # process: None until the catalog's first pass, then -1 for
        # none. Only a reader with an output archive that started again
        # while its writer ran on finds rows of its run there; its files
        # go on from the row after (wait_resume_row).
        self.resume_row = None
        self._resume_known = threading.Event()
        self.on_ticket = None           # the stream's "write the ticket now"
        self._archive_recovered = False # the archive's half of the recovery
                                        # at a start runs on the first archive pass
        self._writer = None
        self._file_path = None
        self._file_first_row = None   # the stream row number of the open file's first row
        #: the newest stream row in a written piece or a checkpoint, where
        #: the writer writes (the local dir, or the archive when the stream
        #: has no local dir); -1 for none
        self.written_row = -1
        self._file_opened_at = None
        self._file_opened_tw = None     # TW epoch s of the current file's open
        self._next_label = None         # filename suffix for next _open()
        # The next file is named by the commit time of its first row
        # (the stream sets it as the pending region begins) -- not by
        # the time of the first write into it, which the checkpoint
        # interval can put up to one interval later, and not by the cut,
        # which for an archive that follows the data is the END of the
        # previous episode.
        self._next_open_tw = _wall_time()

    def set_compression(self, compression="zstd", compression_level=None,
                        use_dictionary=None, column_encoding=None):
        """The compression and encodings of the files opened from now
        on: the same four settings as the constructor's, each at its
        default when not given. The open file keeps its own."""
        self._compression = compression
        self._compression_level = compression_level
        self._use_dictionary = use_dictionary
        self._column_encoding = column_encoding

    def start(self):
        """The recovery at a start, once the catalog is attached
        (create_stream)."""
        self._recover_at_start()

    def _keeps_checkpoints(self):
        """Readers of the archive are told of unfinished files; a finished
        file's checkpoints stay until the catalog lists it."""
        return self.catalog is not None

    def _recover_at_start(self):
        """Finalize every checkpoint a prior run left behind, whatever
        its age: create_stream owns the stream before it builds this
        writer (_owner: the lock file and the ticket's host), so no other
        process writes here and every checkpoint is a leftover. A file
        whose final copy exists beside its checkpoints finished before
        the crash; its checkpoints were kept for readers."""
        from parquet_checkpoint import _core as pqc
        for final, versions in sorted(
                parquet_checkpoint.unfinished_files(self._sink).items()):
            # what to do with it is the core's rule (pqc.h: THE SWEEP AT START)
            todo = pqc.sweep_local(self._sink.exists(final),
                                   self._archive_sink is not None,
                                   self._keeps_checkpoints())
            if todo == pqc.SWEEP_AWAIT_CATALOG:
                self._await_catalog(final, self._sink, versions[-1][1])
            elif todo == pqc.SWEEP_DISCARD:  # in a local dir: no reader is told of it
                parquet_checkpoint.discard_checkpoints(final, self._sink)
            elif todo == pqc.SWEEP_UPLOAD:
                # finished once its checkpoint is in the archive
                self._to_archive[final] = parquet_checkpoint.Uploader(
                    final, self._sink, self._archive_sink)
                _diag.info(f"[{self._stream_name}] recovery at start: "
                           f"{self._where(final)} waits for "
                           f"its copy in the archive")
            else:
                status, where = parquet_checkpoint.finalize(final, self._sink)
                _diag.info(f"[{self._stream_name}] recovery at start: {status} "
                           f"{self._where(where)}")

    def get_opened_tw(self):
        """TW epoch s the current file was opened, or None when none is open."""
        return self._file_opened_tw

    def _where(self, name):
        return os.path.join(self._dir, name) if self._dir is not None \
            else f"{self._sink.uri}{name}"

    def get_dir(self):
        """Where the writer writes: the stream's folder in the local
        dir, or the sink's URI when it writes straight to the archive."""
        return self._dir if self._dir is not None else self._sink.uri

    def get_open_file(self):
        """The name of the file open right now, or None when none is
        (the next write opens a fresh one)."""
        return self._writer.name if self._writer is not None else None

    def get_is_opening(self):
        """True when no file is open yet -- the next write opens a fresh one
        (the post-rotate / pre-first-write state)."""
        return self._writer is None

    def set_label(self, label):
        """Set the suffix used in the next file's name. None = no suffix.

        Takes effect on the next _open() (i.e., next write_batch after the
        current writer is closed). Stays sticky until cleared by another
        set_label call.
        """
        self._next_label = label

    def set_next_open(self, when_tw):
        """The time (TW epoch seconds) the next file is named by: the
        commit of its first row."""
        self._next_open_tw = when_tw

    def _open(self, first_seq=None):
        """Open a new Parquet file (as a checkpoint-backed live file).
        first_seq = the stream seq of the file's first row; recorded as
        sp_base_seq in the file metadata so any row's stream seq is
        base + file_row_number (the complete-relation seam). sp_run
        records the run those seqs belong to: the seq axis restarts with
        every run."""
        now = datetime.fromtimestamp(self._next_open_tw)
        stamp = now.strftime("%Y%m%d-%H%M%S")
        suffix = f"-{self._next_label}" if self._next_label else ""
        base = f"{stamp}{suffix}"
        name = f"{base}.parquet"
        n = 1
        while (self._sink.exists(name)
               or parquet_checkpoint.ckpt_versions(self._sink, name)):
            n += 1                       # same-second reopen: bump, loudly
            name = f"{base}-{n}.parquet"
        self._file_path = self._where(name)
        self._file_first_row = None if first_seq is None else int(first_seq)
        md = dict(self._schema.metadata or {})
        md[b'sp_run'] = self._run.encode()
        if first_seq is not None:
            md[b'sp_base_seq'] = str(int(first_seq)).encode()
            with self._archive_lock:
                self._archive.begins(name, int(first_seq))
        schema = self._schema.with_metadata(md)
        self._writer = parquet_checkpoint.CheckpointWriter(
            name, schema, sink=self._sink,
            superseded_keep_s=self.superseded_keep_s, **self._writer_kwargs()
        )
        if self._archive_sink is not None:
            self._to_archive[name] = parquet_checkpoint.Uploader(
                name, self._sink, self._archive_sink,
                superseded_keep_s=self.superseded_keep_s)
        self._file_opened_at = now
        self._file_opened_tw = _wall_time()

    def _writer_kwargs(self):
        """pyarrow.ParquetWriter kwargs: the defaults with the stream's
        options laid over them."""
        kwargs = {"compression": self._compression}
        level = self._compression_level
        if level is None and str(self._compression).lower() == "zstd":
            level = 9
        if level is not None:
            kwargs["compression_level"] = level
        dictionary = (False if self._use_dictionary is None
                      else self._use_dictionary)
        encoding = {} if dictionary is True else default_encodings(self._schema)
        if isinstance(dictionary, (list, tuple)):
            encoding = {path: e for path, e in encoding.items()
                        if path.split(".")[0] not in dictionary}
        encoding.update(self._column_encoding or {})
        kwargs["use_dictionary"] = (list(dictionary)
                                    if isinstance(dictionary, (list, tuple))
                                    else dictionary)
        if encoding:
            kwargs["column_encoding"] = encoding
        return kwargs

    def write_table(self, table, first_seq=None):
        """Append a pyarrow Table as one row group (opens a file if
        none is open; first_seq stamps the new file's base seq). The
        publish path hands zero-copy record-set slices here. Implies a
        checkpoint: the rows are safe and readable when this
        returns."""
        if self._writer is None:
            self._open(first_seq)
        self._writer.write_table(table)
        self._note_checkpoint()
        self._checkpoint_written()

    def write_batch(self, batch):
        """Append a RecordBatch to the current file."""
        if self._writer is None:
            self._open()
        table = pa.Table.from_batches([batch], schema=self._schema)
        self._writer.write_table(table)
        self._note_checkpoint()

    def checkpoint(self, tail=None, first_seq=None):
        """A checkpoint between row-group flushes: `tail` (a Table
        of rows not yet flushed) rides the checkpoint as a provisional
        row group, superseded by the next write_table."""
        if self._writer is None:
            self._open(first_seq)
        self._writer.checkpoint(tail)
        self._note_checkpoint()
        self._checkpoint_written()

    @property
    def superseded_keep_s(self):
        """How long a superseded checkpoint stays, in seconds."""
        return self._archive.keep_seconds

    @superseded_keep_s.setter
    def superseded_keep_s(self, seconds):
        with self._archive_lock:
            self._archive.keep_seconds = seconds

    @staticmethod
    def _version(ckpt):
        """A checkpoint object's version number, by the checkpoint
        core's rule; 0 for a name that has none."""
        got = parquet_checkpoint.parse_ckpt_object(ckpt)
        return got[1] if got is not None else 0

    def _note_checkpoint(self):
        """Record what the writer's newest checkpoint version covers:
        the rows of its finished row groups, and its rows."""
        w = self._writer
        if self._file_first_row is not None and w.rows_checkpointed > 0:
            self.written_row = max(
                self.written_row,
                self._file_first_row + w.rows_checkpointed - 1)
        if w.ckpt_name is not None:
            with self._archive_lock:
                self._archive.covers(w.name, self._version(w.ckpt_name),
                                   w.ckpt_name, w.rows_written,
                                   w.rows_checkpointed)

    def _checkpoint_written(self):
        """With no copy to make, where the writer writes is where readers
        read: a checkpoint is the rows reaching it, and the step that
        deletes what is superseded."""
        if self._archive_sink is None:
            self.discard_due()
            self._archived(self._writer.name, self._writer.rows_checkpointed,
                         self._writer.ckpt_name)

    def _archived(self, name, rows, ckpt):
        """`rows` of file `name` are in the archive, unfinished there, in
        the checkpoint version `ckpt` (its object name)."""
        with self._archive_lock:
            self._archive.archived(name, self._version(ckpt), ckpt, rows)

    def _await_catalog(self, name, sink, ckpt, rows=0):
        """File `name` is finished in `sink`; its checkpoint version
        `ckpt` stays in the ticket until the catalog lists the file."""
        if ckpt is not None:
            self._archived(name, rows, ckpt)
        with self._archive_lock:
            self._ckpt_sink[name] = sink
            self._archive.awaits(name)
        if self.catalog is not None:
            self.catalog.file_finished()

    def cataloged(self, names):
        """The catalog just published (or confirmed) a catalog listing
        `names`: each awaiting file among them leaves the ticket, the
        ticket is written, and only then are its checkpoints deleted.
        Called on the catalog thread."""
        with self._archive_lock:
            # one step: the files leave the ticket and the ticket names
            # the catalog version that lists them. A ticket with that
            # version and one of the files would give a view the file's
            # rows twice.
            done = [n for n in self._ckpt_sink
                    if n in names and self._archive.listed(n)]
            etag = self.catalog.etag if self.catalog is not None else None
            newer = etag != self._ticket_catalog
            if self.resume_row is None:
                # the first pass: what this version lists of this run is
                # from before this process. The ticket says the archive
                # holds those rows in the step that names the version: a
                # view does not take them from a ring too.
                row = (self.catalog.archived_row(self._run)
                       if self.catalog is not None else -1)
                if row >= 0:
                    self._archive.holds(row)
                    if self._archive_sink is None:
                        # the writer writes straight into the archive
                        self.written_row = max(self.written_row, row)
                    newer = True
                self.resume_row = row
            self._archive.catalog(etag)
            self._ticket_catalog = etag
        self._resume_known.set()
        if not done and not newer:
            return
        if self.on_ticket is not None and not self.on_ticket():
            return                      # ticket not written: delete nothing yet
        if not done:
            return
        with self._archive_lock:
            self._archive.dropped()
        self.discard_due()

    def wait_resume_row(self, stopped):
        """The newest row of this run that the archive held before this
        process; -1 for none. It is known after the catalog's first
        pass, which this waits for. Raises when that pass fails, with
        the catalog's reason, and when `stopped()` turns true (the
        caller is closing). A writer with no catalog: -1."""
        cat = self.catalog
        if cat is None:
            return -1
        while not self._resume_known.wait(0.1):
            if stopped():
                raise RuntimeError("closed before the catalog was read")
            if cat.error is not None:
                raise RuntimeError(
                    f"the catalog of {cat.folder} could not be read, so "
                    f"the rows of this run that the archive holds are "
                    f"not known: {cat.error}")
            cat.poke()
        return self.resume_row

    def discard_due(self):
        """Delete the checkpoints of files the ticket dropped at least
        the keep time ago. Called in the steps that put rows in the
        archive (an archive pass; a checkpoint when the writer writes
        straight to the archive) and when the catalog drops files;
        nothing runs on a timer."""
        with self._archive_lock:
            due = [(n, self._ckpt_sink.get(n))
                   for n in self._archive.due()]
        for n, sink in due:
            try:
                if sink is not None:
                    parquet_checkpoint.discard_checkpoints(n, sink)
            except Exception as e:
                _diag.error(f"[{self._stream_name}] deleting the checkpoints "
                            f"of {n} after the ticket dropped it: {e}; the "
                            f"next pass tries again")
                continue
            with self._archive_lock:
                self._archive.discarded(n)
                self._ckpt_sink.pop(n, None)

    def _finished(self, name):
        """File `name` is finished in the archive: an ordinary parquet file,
        for the catalog to register."""
        with self._archive_lock:
            self._archive.finished(name)
        if self.catalog is not None:
            self.catalog.file_finished()

    def archived_state(self):
        """(archived_row, archived_at, unfinished): the newest row of this run
        in the archive and when it got there (-1, None before any), and the
        object names of the newest checkpoint version of each file in the
        archive unfinished."""
        archived_row, archived_at, files = self.archived_files()
        return archived_row, archived_at, sorted(f["checkpoint"] for f in files)

    def archived_files(self):
        """(archived_row, archived_at, files): archived_state() with, for each
        file unfinished in the archive, a dict of its newest checkpoint
        version there (`checkpoint`, the object name), the stream row
        number of the file's first row (`first_row`), the rows of its
        finished row groups (`final_rows`) and its rows (`rows`), as
        that version holds them. A number this run does not know (a
        file its recovery at start found) is None. One reading: the row
        and the files belong together."""
        with self._archive_lock:
            return self._archive.state()[:3]

    def archived_ticket(self):
        """(archived_row, archived_at, files, catalog_etag): archived_files()
        and the catalog version the ticket names, in one reading: the
        files and the version belong together."""
        with self._archive_lock:
            st = self._archive.state()
            return st[0], st[1], st[2], st[4]

    def archive_location(self):
        """The stream's folder where readers read, ending in '/': in the
        archive when the local dir is copied to one, else where the
        writer writes (the archive, or a local dir with no archive)."""
        if self._archive_sink is not None:
            loc = self._archive_sink.uri
        elif self._dir is not None:
            loc = self._dir
        else:
            loc = self._sink.uri
        return loc if loc.endswith("/") else loc + "/"

    def _finish_writer(self):
        """End the current file. With no copy to make: assemble it now.
        With a local dir and an archive: write its final checkpoint and
        leave it; archive_pass() assembles both copies once that
        checkpoint is in the archive."""
        if self._archive_sink is None:
            name = self._writer.name
            keep = self._keeps_checkpoints()
            self._writer.close(keep_checkpoints=keep)
            self._note_checkpoint()
            if keep:
                self._await_catalog(name, self._sink, self._writer.ckpt_name,
                                    self._writer.rows_checkpointed)
            else:
                self._finished(name)
        else:
            self._writer.checkpoint()
            self._note_checkpoint()
        self._writer = None
        self._file_path = None
        self._file_opened_at = None
        self._file_opened_tw = None

    def file_bytes(self):
        """The bytes of the open file's final row groups; 0 with no
        file open."""
        return self._writer.bytes_written if self._writer is not None else 0

    def rotate(self):
        """Force rotation: finalize the current file and open a new one
        on next write."""
        if self._writer is not None:
            self._finish_writer()

    def close(self):
        """Finalize the current file (with a local dir and an archive:
        leave it for the stream's closing archive pass)."""
        if self._writer is not None:
            self._finish_writer()

    def archive_pass(self):
        """One archive pass over every file the archive does not have
        whole: the open file's newest checkpoint is copied; a file ended
        in the local dir and not yet assembled finishes once its final
        checkpoint is in the archive: assembly in the local dir, then
        assembly in the archive. Raises on any failure of the archive;
        the host tries again on its next pass."""
        if self._archive_sink is None:
            return
        # Each pass is timed per file and per phase. A pass slower than
        # ARCHIVE_SLOW_S is reported with its breakdown at normal
        # verbosity; at verbosity 2 every pass is (the S3 sink then
        # also logs each call, see parquet_checkpoint._sinks.S3Sink).
        t_pass = time.monotonic()
        parts = []
        if not self._archive_recovered:
            t0 = time.monotonic()
            self._recover_archive()
            self._archive_recovered = True
            parts.append(f"recovery {time.monotonic() - t0:.2f}s")
        live = self._writer.name if self._writer is not None else None
        for name, copier in list(self._to_archive.items()):
            # One pass of the file's copy, as the core orders it
            # (pqc.h: THE UPLOAD): the newest version to the archive, and
            # for a file the writer ended, the assembly in the local dir
            # and then the one in the archive. The ticket's row moves at
            # the moment the archive holds a version, also in a pass that
            # fails after.
            t0 = time.monotonic()
            keep = self._keeps_checkpoints()
            status = copier.run(
                live=(name == live), keep_checkpoints=keep,
                stored=lambda obj, rows, name=name: self._archived(name, rows, obj))
            state = status['state']
            detail = f"{name} poll {time.monotonic() - t0:.2f}s({state}"
            if status.get('chunks'):
                detail += f", {status['chunks']} chunk(s)"
            detail += ")"
            if 'local_s' in status:
                detail += f" local-dir-finalize {status['local_s']:.2f}s"
            if 'remote_s' in status:
                detail += f" archive-finalize {status['remote_s']:.2f}s"
            parts.append(detail)
            if not status['done']:
                continue
            del self._to_archive[name]
            if keep:
                last = copier._last_object or (
                    parquet_checkpoint.ckpt_versions(self._archive_sink, name)
                    or [(0, None)])[-1][1]
                self._await_catalog(name, self._archive_sink, last)
            else:
                self._finished(name)
            _diag.info(f"[{self._stream_name}] archived {name}")
        self.discard_due()              # the archive pass deletes what is superseded
        elapsed = time.monotonic() - t_pass
        if parts and (elapsed >= self.ARCHIVE_SLOW_S or _diag.isEnabledFor(logging.DEBUG)):
            _diag.info(f"[{self._stream_name}] archive pass {elapsed:.2f}s"
                       f"{' SLOW' if elapsed >= self.ARCHIVE_SLOW_S else ''}: "
                       + "; ".join(parts))

    def _recover_archive(self):
        """The archive's half of the recovery at a start, on the archive
        lane so that an unreachable archive at start delays the archiving
        and never the stream: a checkpoint left in the archive whose file
        in the local dir is already finished (a crash between the two
        assemblies) gets an Uploader that finishes it from what the
        archive has."""
        from parquet_checkpoint import _core as pqc
        for final, versions in sorted(
                parquet_checkpoint.unfinished_files(self._archive_sink).items()):
            todo = pqc.sweep_remote(self._archive_sink.exists(final),
                                    self._keeps_checkpoints(),
                                    final in self._to_archive)
            if todo == pqc.SWEEP_AWAIT_CATALOG:
                # finished before the crash; checkpoints kept for readers
                self._await_catalog(final, self._archive_sink, versions[-1][1])
            elif todo == pqc.SWEEP_DISCARD:
                parquet_checkpoint.discard_checkpoints(final, self._archive_sink)
            elif todo == pqc.SWEEP_UPLOAD:
                self._to_archive[final] = parquet_checkpoint.Uploader(
                    final, self._sink, self._archive_sink)
                # its checkpoint is already in the archive
                self._archived(final, 0, versions[-1][1])
                _diag.info(f"[{self._stream_name}] recovery of the archive: "
                           f"{final} waits for its assembly there")

    def archiving_now(self):
        """What the archive pass is doing right now ("uploading
        checkpoint ... (3.4 MB)", the Uploader's own words), or None."""
        for copier in list(self._to_archive.values()):
            doing = copier.doing
            if doing:
                return doing
        return None

    def get_not_archived(self):
        """Names of the files finished in the local dir that the archive
        does not have whole yet (empty with no copy to make)."""
        live = self._writer.name if self._writer is not None else None
        return [n for n in self._to_archive if n != live]

    def get_archive_owed(self):
        """Names of the files the archive does not have whole yet: the
        open file and every finished one. Empty with no copy to make."""
        return list(self._to_archive)
