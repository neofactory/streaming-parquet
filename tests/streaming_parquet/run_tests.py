"""Standalone test runner for streaming_parquet (no pytest dependency).

Run:  python3 tests/streaming_parquet/run_tests.py

Streams on the arrow_ring core, the Arrow-schema API, connect()
local/remote, the reader verbs (newest_row, cursor, arrow_table, the
three DuckDB views), commit-driven publishing, the archive (cut,
start/stop, checkpoints, the S3 upload), playback clocks, and the real
live feed on loopback. Each test tears the module down (sp.close()) so
state is fresh.
"""

import os
import signal
import sys
import tempfile
import time
import traceback

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [os.path.join(REPO, "src", "python"),
                os.path.join(REPO, "tests")]

import streaming_parquet as sp
import parquet_checkpoint  # noqa: E402 (path set above)


def _newest_ckpt(names):
    """The newest checkpoint version among object names, or None."""
    import parquet_checkpoint
    got = [(parquet_checkpoint.parse_ckpt_object(n)[1], n) for n in names
           if parquet_checkpoint.parse_ckpt_object(n) is not None]
    return max(got)[1] if got else None
from streaming_parquet import StaleReadError, PinStalledError, MemoryOptions, ParquetOptions, ArchiveState, LocalDirState

# The suite reads the library's INFO lines; a program that sets nothing
# up gets warnings and errors alone.
import logging  # noqa: E402
logging.getLogger("streaming_parquet").setLevel(logging.INFO)


class _LogLines:
    """The log lines of the library while the block runs, as
    (level name, text)."""

    def __enter__(self):
        self.lines = []
        outer = self

        class H(logging.Handler):
            def emit(self, record):
                outer.lines.append((record.levelname, record.getMessage()))
        self._h = H()
        logging.getLogger("streaming_parquet").addHandler(self._h)
        return self.lines

    def __exit__(self, *exc):
        logging.getLogger("streaming_parquet").removeHandler(self._h)


signal.alarm(180)   # global hang guard


class _ClosingTempDir(tempfile.TemporaryDirectory):
    """A test's temp directory closes the streams still writing into it
    before it goes: a stream left open keeps writing its files, ticket
    and catalog into a directory being deleted."""

    def cleanup(self):
        for st in sp._get_streams().values():
            where = [st._archive if isinstance(st._archive, str) else None,
                     st._local_dir]
            if any(isinstance(w, str) and w.startswith(self.name) for w in where):
                st.close()
        super().cleanup()


tempfile.TemporaryDirectory = _ClosingTempDir



F = pa.field
SCHEMA = pa.schema([
    F('tv', pa.float64(), nullable=False),
    F('servo', pa.struct([F('pos', pa.int32(), nullable=False),
                          F('vel', pa.int32(), nullable=False)]),
      nullable=False),
    F('mark', pa.int32(), nullable=True),
    F('label', pa.utf8(), nullable=False),
])

passed = 0
failed = 0
errors = []


def test(name):
    def decorator(fn):
        global passed, failed
        try:
            fn()
            print(f"  PASS  {name}", flush=True)
            passed += 1
        except Exception as e:
            print(f"  FAIL  {name}: {e}", flush=True)
            traceback.print_exc()
            failed += 1
            errors.append(name)
        finally:
            try:
                sp.close()
            except Exception:
                pass
    return decorator


def all_rows(ring):
    """A record set over every row the ring holds."""
    return ring.pin(0, ring.newest_seq + 1)


def fill(stream, count, start=0):
    for i in range(start, start + count):
        row = stream.get_mutable_row(block_s=1.0)
        row.tv = float(i)
        row.servo.pos = i * 10
        row.servo.vel = -i
        row.mark = i if i % 2 == 0 else None
        row.label = f'r{i}'
    stream.commit()


def view_con():
    """A DuckDB connection the archive views can use: the
    parquet_checkpoint extension needs allow_unsigned_extensions."""
    return duckdb.connect(config={"allow_unsigned_extensions": "true"})


def wait_for(cond, timeout=8.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


print("\n--- local streams ---")

@test("create stream, write rows, local connect reads")
def _():
    s = sp.create_stream("v2test/basic", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 10)
    a = sp.connect("v2test/basic")
    assert a.connection_state().state == "streaming"
    assert a._newest_seq == 9
    r = a._read_row(3)
    assert r.tv == 3.0 and r.servo.pos == 30 and r.servo.vel == -3
    assert r.label == 'r3'
    assert a._read_row(1).mark is None and a._read_row(2).mark == 2


@test("one class: create_stream() and connect() both return a Stream, "
      "with the same read calls")
def _():
    s = sp.create_stream("v2test/one", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 10)
    local = sp.connect("v2test/one")                    # reads the ring in place
    fed = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    assert type(s) is sp.Stream and type(local) is sp.Stream and type(fed) is sp.Stream
    assert not hasattr(sp, "Connection")
    wait_for(lambda: fed.connection_state().state == "streaming", what="the feed")
    fill(s, 10, start=10)
    wait_for(lambda: fed.get_newest_row_number() == 19, what="rows by the live feed")
    for x in (s, local, fed):
        assert x.name == "v2test/one" and x.schema == SCHEMA, x.schema
        assert x.newest_row().tv == 19.0
        assert x.get_newest_row_number() == 19
        assert x.arrow_table(rows=5).column("tv").to_pylist() == [15.0, 16.0, 17.0, 18.0, 19.0]
        assert x.memory_state().rows >= 10
    c = [x.read_cursor() for x in (s, local, fed)]
    fill(s, 3, start=20)
    wait_for(lambda: fed.get_newest_row_number() == 22, what="three more rows")
    for cur in c:
        assert [r.tv for r in cur] == [20.0, 21.0, 22.0]


@test("a write call on a connected stream is an error: this program does not write it")
def _():
    s = sp.create_stream("v2test/nowrite", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 5)
    local = sp.connect("v2test/nowrite")
    fed = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: fed.connection_state().state == "streaming", what="the feed")
    for kind, a in (("in place", local), ("fed", fed)):
        for call, fn in (
                ("get_mutable_row", lambda a=a: a.get_mutable_row()),
                ("commit", lambda a=a: a.commit()),
                ("append", lambda a=a: a.append({"tv": 1.0})),
                ("wire_map", lambda a=a: a.wire_map([("tv", 0, 8)])),
                ("from_wire", lambda a=a: a.from_wire(None, b"")),
                ("publish", lambda a=a: a.publish()),
                ("unpublish", lambda a=a: a.unpublish())):
            try:
                fn()
            except ValueError as e:
                assert call in str(e) and "does not write it" in str(e), (kind, call, e)
            else:
                assert False, f"{call} on a connected stream ({kind}) was not refused"
        assert a.published is False
    # nothing was written, and the writer's stream goes on
    assert s.get_newest_row_number() == 4
    fill(s, 1, start=5)
    assert local.get_newest_row_number() == 5


@test("connect() in the program that writes the stream shares its ring: "
      "no copy, and closing it does not close the writer's stream")
def _():
    s = sp.create_stream("v2test/share", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 10)
    a = sp.connect("v2test/share")
    b = sp.connect("v2test/share")
    assert a is not s and b is not a
    assert a._require() is s._data and b._require().ring is s._ring, "one ring"
    assert a._feeder is None, "no feed and no thread for a ring read in place"
    fill(s, 1, start=10)
    assert a.newest_row().tv == 10.0                    # at once: the same memory
    assert a.memory_state() == s.memory_state()
    assert a.archive_location == s.archive_location
    a.close()
    assert a.connection_state().state == "closed"
    assert s.connection_state() is None                  # the writer's stream is not closed
    fill(s, 1, start=11)
    assert s.get_newest_row_number() == 11 and b.newest_row().tv == 11.0
    s.close()
    cs = b.connection_state()
    assert cs.state == "closed" and "is closed" in cs.reason, cs


@test("connection_state(): None on a stream this program writes; a state "
      "and a reason on a connected one; the places a connected stream "
      "does not have read None and -1")
def _():
    s = sp.create_stream("v2test/cs", SCHEMA, memory=MemoryOptions(rows=500))
    assert s.connection_state() is None
    local = sp.connect("v2test/cs")
    cs = local.connection_state()
    assert isinstance(cs, sp.ConnectionState) and cs.state == "streaming" and cs.reason is None, cs
    fed = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: fed.connection_state().state == "streaming", what="the feed")
    assert fed.connection_state().reason is None
    for a in (local, fed):
        assert not hasattr(a, "state") and not hasattr(a, "reason")
        assert not hasattr(a, "is_connected")
        assert a.local_dir_state() is None and a.get_local_dir_row_number() == -1
        assert a.archive_state() is None and a.get_archive_row_number() == -1
        assert a.get_in_progress_parquet_file() is None
        assert a.parquet_options is None
        for call, fn in (("cut", lambda a=a: a.cut()),
                         ("start_parquet", lambda a=a: a.start_parquet("x")),
                         ("stop_parquet", lambda a=a: a.stop_parquet())):
            try:
                fn()
            except ValueError as e:
                assert call in str(e), (call, e)
            else:
                assert False, f"{call} on a connected stream with no archive of its own was not refused"
    s.close()
    wait_for(lambda: fed.connection_state().state != "streaming", what="the feed losing the writer")
    assert fed.connection_state().reason


@test("append: a dict row and a record batch land identically")
def _():
    # a dict row is for flat schemas (struct fields are set through
    # row.servo.pos leaves; a dict write to a struct raises).
    flat = pa.schema([F('tv', pa.float64(), nullable=False),
                      F('label', pa.utf8(), nullable=False)])
    s = sp.create_stream("v2test/writes2", flat, memory=MemoryOptions(rows=500))
    s.append({'tv': 1.0, 'label': 'a'})
    s.append(pa.record_batch({'tv': [2.0, 3.0],
                                    'label': ['b', 'c']}, schema=flat))
    a = sp.connect("v2test/writes2")
    assert a._newest_seq == 2
    assert [a._read_row(i).label for i in range(3)] == ['a', 'b', 'c']


@test("local connect accepts memory (the publisher's ring as it is); "
      "rejects columns")
def _():
    s = sp.create_stream("v2test/local", SCHEMA, memory=MemoryOptions(rows=100))
    fill(s, 80)
    a = sp.connect("v2test/local", memory=MemoryOptions(rows=368_640))
    assert a.newest_row() is not None
    a.close()
    try:
        sp.connect("v2test/local", columns=['tv'])
        assert False, "columns should be rejected for local connect"
    except ValueError:
        pass


@test("a record set over the ring's rows via the stream's ring + DuckDB over the hot window")
def _():
    s = sp.create_stream("v2test/rel", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 100)
    a = sp.connect("v2test/rel")
    with all_rows(a._require().ring) as rs:
        assert (rs.lo, rs.hi) == (0, 100)
        con = duckdb.connect()
        con.register('hot', rs.table)
        n, mx = con.sql("SELECT count(*), max(tv) FROM hot").fetchall()[0]
        assert n == 100 and mx == 99.0
        marks = con.sql("SELECT count(mark) FROM hot").fetchall()[0][0]
        assert marks == 50          # odd rows are NULL


@test("hot relation: register once, stays current")
def _():
    s = sp.create_stream("v2test/dyn", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 20)
    a = sp.connect("v2test/dyn")
    con = duckdb.connect()
    live = a.duckdb_live(con)
    assert con.sql(f"SELECT max(tv) FROM {live.name}").fetchall()[0][0] == 19.0
    fill(s, 20, start=20)
    wait_for(lambda: a._newest_seq == 39, what="rows by the live feed")
    assert con.sql(f"SELECT max(tv) FROM {live.name}").fetchall()[0][0] == 39.0
    live.close()


@test("seq_at_or_after finds the window edge")
def _():
    s = sp.create_stream("v2test/seek", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 50)
    a = sp.connect("v2test/seek")
    assert a._seq_at_or_after('tv', 25.0) == 25
    assert a._seq_at_or_after('tv', 24.5) == 25
    assert a._seq_at_or_after('tv', 0.0) == 0
    assert a._seq_at_or_after('tv', 100.0) == -1


@test("wrap: old rows recycle, StaleReadError is loud")
def _():
    s = sp.create_stream("v2test/wrap", SCHEMA, memory=MemoryOptions(rows=32))
    fill(s, 50)
    a = sp.connect("v2test/wrap")
    assert a._oldest_seq == 18 and a._newest_seq == 49
    try:
        a._read_row(5)
        assert False, "recycled seq should raise"
    except StaleReadError:
        pass
    assert a._read_row(49).label == 'r49'


@test("a held pin on the oldest row stalls the writer, loudly, then releases")
def _():
    s = sp.create_stream("v2test/pin", SCHEMA, memory=MemoryOptions(rows=32))
    fill(s, 32)
    a = sp.connect("v2test/pin")
    rs = all_rows(a._require().ring)
    try:
        s.get_mutable_row(block_s=0.05)
        assert False, "pinned ring should stall the writer"
    except PinStalledError as e:
        assert "a pin on [0, 32)" in str(e), e
    rs.release()
    row = s.get_mutable_row()
    row.tv = 99.0
    row.servo.pos = 0
    row.servo.vel = 0
    row.label = 'after'
    s.commit()
    assert a._read_row(32).label == 'after'


print("\n--- wire maps ---")

@test("wire map scatter/gather through a stream")
def _():
    import struct as _s
    flat = pa.schema([F('cnt', pa.uint16(), nullable=False),
                      F('pos', pa.float64(), nullable=False)])
    s = sp.create_stream("v2test/wire", flat, memory=MemoryOptions(rows=100))
    wm = s.wire_map([('cnt', 0, 2), ('pos', 2, 8)])
    for i in range(5):
        frame = _s.pack('<Hd', i, i * 1.5)
        s.get_mutable_row()
        s.from_wire(wm, frame)
    s.commit()
    a = sp.connect("v2test/wire")
    assert a._read_row(3).pos == 4.5
    assert s._ring.to_wire(wm, 3, 10) == _s.pack('<Hd', 3, 4.5)


print("\n--- parquet sessions ---")

@test("session-gated parquet with label; rows land; file readable")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/pq", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions(row_group_seconds=0.05))
        s.start_parquet("O9999")
        fill(s, 40)
        time.sleep(0.1)          # exceed row_group_seconds
        s.stop_parquet()
        pq_dir = s.archive_state().location
        wait_for(lambda: any('O9999' in f for f in os.listdir(pq_dir))
                 if os.path.isdir(pq_dir) else False,
                 what="labeled parquet file")

        def total_rows():
            return sum(pq.read_table(os.path.join(pq_dir, f)).num_rows
                       for f in os.listdir(pq_dir) if f.endswith('.parquet'))
        wait_for(lambda: total_rows() == 40, what="all rows flushed")
        # the finished file (its checkpoints stay until the catalog lists it)
        f = [f for f in os.listdir(pq_dir)
             if 'O9999' in f and f.endswith('.parquet')][0]
        t = pq.read_table(os.path.join(pq_dir, f))
        assert t.column('label').to_pylist()[0] == 'r0'
        assert t.column('servo').to_pylist()[3] == {'pos': 30, 'vel': -3}


@test("checkpoint_seconds: pending rows safe + readable between flushes")
def _():
    import parquet_checkpoint
    with tempfile.TemporaryDirectory() as tmp:
        # the row group (ring/2 = 250 rows) is never reached: only the tail
        # checkpoint makes the rows safe
        s = sp.create_stream("v2test/ck", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05))
        s._parquet.superseded_keep_s = 0   # checkpoints go as soon as superseded
        s.start_parquet("CKPT")
        fill(s, 30)
        time.sleep(0.1)                  # exceed checkpoint_seconds
        fill(s, 12, start=30)
        pq_dir = s.archive_state().location

        def live_rows():
            if not os.path.isdir(pq_dir):
                return None
            newest = _newest_ckpt(os.listdir(pq_dir))
            if newest is None:
                return None
            final = os.path.join(
                pq_dir, parquet_checkpoint.parse_ckpt_object(newest)[0])
            return parquet_checkpoint.live_table(final)
        # every committed row is readable from the checkpoint alone --
        # no row group was ever flushed (threshold is 1M rows)
        wait_for(lambda: live_rows() is not None
                 and live_rows().num_rows == 42,
                 what="tail checkpoint covering all committed rows")
        t = live_rows()
        assert t.column('tv').to_pylist() == [float(i) for i in range(42)]
        # a crash HERE would lose zero rows; clean close finalizes
        s.stop_parquet()
        wait_for(lambda: any(f.endswith('.parquet') and 'CKPT' in f
                             for f in os.listdir(pq_dir))
                 and not any(f.endswith('.ckpt')
                             for f in os.listdir(pq_dir)),
                 what="finalized file, checkpoint swept")
        f = [f for f in os.listdir(pq_dir) if 'CKPT' in f][0]
        t = pq.read_table(os.path.join(pq_dir, f))
        assert t.num_rows == 42
        assert t.column('tv').to_pylist() == [float(i) for i in range(42)]


@test("an idle stream writes no checkpoint: the tail is claimed once")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/idle", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05))
        s.start_parquet("IDLE")
        fill(s, 10)
        time.sleep(0.1)
        pq_dir = s.archive_state().location

        def ckpt_mtime():
            # each checkpoint is a new version: the newest one's name
            return (_newest_ckpt(os.listdir(pq_dir))
                    if os.path.isdir(pq_dir) else None)
        wait_for(lambda: ckpt_mtime() is not None, what="first tail checkpoint")
        first = ckpt_mtime()
        for _ in range(8):               # idle: many intervals, no new row
            time.sleep(0.06)
        time.sleep(0.1)
        assert ckpt_mtime() == first, "idle stream rewrote its checkpoint"
        fill(s, 5, start=10)
        time.sleep(0.06)
        wait_for(lambda: ckpt_mtime() != first, what="checkpoint after new rows")


@test("start_parquet records from THIS moment (no pre-start rows)")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/pq2", SCHEMA, memory=MemoryOptions(rows=500))
        # no archive -> recording off; write some rows first
        sp.close()
        s = sp.create_stream("v2test/pq3", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions(row_group_seconds=0.05))
        s.stop_parquet()                 # gate off
        fill(s, 25)                      # pre-session rows
        s.start_parquet("SES")
        fill(s, 15, start=25)            # session rows
        time.sleep(0.1)
        s.stop_parquet()
        pq_dir = s.archive_state().location

        def session_rows():
            if not os.path.isdir(pq_dir):
                return None
            fs = [f for f in os.listdir(pq_dir)
                  if 'SES' in f and f.endswith('.parquet')]
            if not fs:
                return None
            return pq.read_table(os.path.join(pq_dir, fs[0]))
        wait_for(lambda: session_rows() is not None
                 and session_rows().num_rows == 15,
                 what="session file with exactly the session's rows")
        t = session_rows()
        assert t.column('tv').to_pylist()[0] == 25.0


@test("hostile schema end to end: live feed -> ring -> archive -> relation")
def _():
    from hostile import hostile_table, assert_hostile_equal, HOSTILE_SCHEMA
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/hostile", HOSTILE_SCHEMA, memory=MemoryOptions(rows=6000), archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.15, row_group_rows=500, row_group_seconds=0.4))
        a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=6000))
        wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
        N = 2000
        for k in range(4):
            s.append(hostile_table(k * 500, 500).to_batches()[0])
            time.sleep(0.25)
        time.sleep(0.5)
        wait_for(lambda: a._newest_seq == N - 1, what="hostile rows by the live feed")
        # the reader's ring carried nulls/NaN/unicode/lists intact
        with all_rows(a._require().ring) as rs:
            assert_hostile_equal(rs.table, 0, N)
        # and the whole timeline (catalog + unfinished file + memory) is exact
        con = view_con()
        rel = a.duckdb_all(con, archive=tmp)      # a direct ticket names no archive
        wait_for(lambda: con.sql(f"SELECT count(*) FROM {rel.name}").fetchall()[0][0] == N,
                 what="the whole timeline")
        t = con.sql(f"SELECT * FROM {rel.name} ORDER BY n").to_arrow_table()
        assert_hostile_equal(t, 0, N)
        # SQL can actually work with the hostile values
        nan_n, uni = con.sql(
            f"SELECT count(*) FILTER (isnan(f)), "
            f"count(*) FILTER (s LIKE '%🎯%') FROM {rel.name}").fetchall()[0]
        assert nan_n == len([i for i in range(N) if i % 7 == 1]), nan_n
        assert uni == len([i for i in range(N) if i % 5 == 3]), uni
        rel.close()
        a.close()


@test("archive view on a live reader: the catalog, the unfinished file and "
      "memory, one view, exact; current as the stream writes and cuts")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        flat = pa.schema([F('n', pa.int64(), nullable=False),
                          F('x', pa.float64(), nullable=False)])
        s = sp.create_stream("v2test/cr", flat, memory=MemoryOptions(rows=5000), archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.2, row_group_rows=250, row_group_seconds=0.5))

        def burst(a, k):
            s.append(pa.record_batch(
                [pa.array(range(a, a + k)),
                 pa.array([i * 0.5 for i in range(a, a + k)])],
                schema=flat))

        def counts(rel):
            return con.sql(f"SELECT count(*), count(DISTINCT n), min(n), max(n) "
                           f"FROM {rel.name}").fetchall()[0]
        for w in range(4):
            burst(w * 200, 200)
            time.sleep(0.3)
        time.sleep(0.5)
        a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=5000))
        wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
        con = view_con()
        rel = a.duckdb_all(con, archive=tmp)       # a direct ticket names no archive
        # mid-stream connect: the history before the connect comes from the
        # archive, though the connection never carried it
        assert counts(rel) == (800, 800, 0, 799), counts(rel)
        # keep writing: no refresh call; the view follows the ticket
        for w in range(4, 6):
            burst(w * 200, 200)
            time.sleep(0.3)
        wait_for(lambda: counts(rel) == (1200, 1200, 0, 1199), what="1200 rows")
        # a cut: the file finishes, the catalog lists it, the view follows
        s.cut()
        wait_for(lambda: any(f.endswith('.parquet') for f in
                             os.listdir(s.archive_state().location)),
                 what="finalized file")
        assert counts(rel) == (1200, 1200, 0, 1199), counts(rel)
        burst(1200, 100)
        wait_for(lambda: counts(rel) == (1300, 1300, 0, 1299), what="1300 rows")
        rel.close()
        a.close()


@test("flush_parquet(label): cut at a boundary, no row skipped, label set then cleared")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/cut", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions())
        fill(s, 30)
        s.cut(label="O1105")         # cut; next file labeled
        fill(s, 20, start=30)
        time.sleep(0.3)
        s.cut(label=None)            # cut; next file unlabeled
        fill(s, 10, start=50)
        time.sleep(0.3)
        s.cut()                      # cut; label stays cleared
        loc = s.archive_state().location
        wait_for(lambda: len([f for f in os.listdir(loc)
                              if f.endswith('.parquet')]) == 3,
                 what="three finalized files")
        files = sorted(os.listdir(loc))
        labeled = [f for f in files if '-O1105' in f and f.endswith('.parquet')]
        assert len(labeled) == 1, files
        total = sum(pq.read_table(os.path.join(loc, f)).num_rows
                    for f in files if f.endswith('.parquet'))
        assert total == 60, (total, files)
        assert pq.read_table(os.path.join(loc, labeled[0])).num_rows == 20, files
        assert s.memory_state().lost_rows == 0


@test("ParquetOptions(compression=...): per-column encodings (delta, BSS, dictionary list) reach the file")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/encoding", SCHEMA, memory=MemoryOptions(rows=500), archive=tmp, parquet=ParquetOptions(compression={"compression": "zstd", "compression_level": 9,
                          "use_dictionary": ["label"],
                          "column_encoding": {"servo.pos": "DELTA_BINARY_PACKED",
                                              "servo.vel": "DELTA_BINARY_PACKED",
                                              "mark": "DELTA_BINARY_PACKED",
                                              "tv": "BYTE_STREAM_SPLIT"}}))
        fill(s, 300)
        s.cut()
        loc = s.archive_state().location
        wait_for(lambda: any(f.endswith('.parquet') for f in os.listdir(loc)),
                 what="finalized file")
        f = [f for f in os.listdir(loc) if f.endswith('.parquet')][0]
        md = pq.ParquetFile(os.path.join(loc, f)).metadata.row_group(0)
        enc = {md.column(i).path_in_schema: set(md.column(i).encodings)
               for i in range(md.num_columns)}
        assert "DELTA_BINARY_PACKED" in enc["servo.pos"], enc
        assert "BYTE_STREAM_SPLIT" in enc["tv"], enc
        assert "RLE_DICTIONARY" in enc["label"] or "PLAIN_DICTIONARY" in enc["label"], enc
        assert md.column(0).compression == "ZSTD", md.column(0).compression
        t = pq.read_table(os.path.join(loc, f))
        assert t.num_rows == 300 and t.column("label")[299].as_py() == "r299"


@test("the writer's defaults: zstd, delta on integers, BSS on floats, dictionary off; an option overrides")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        def written(name, options):
            s = sp.create_stream(name, SCHEMA, memory=MemoryOptions(rows=500),
                                        archive=tmp, parquet=options)
            fill(s, 300)
            s.cut()
            loc = s.archive_state().location
            wait_for(lambda: any(f.endswith('.parquet') for f in os.listdir(loc)),
                     what="finalized file")
            f = [f for f in os.listdir(loc) if f.endswith('.parquet')][0]
            md = pq.ParquetFile(os.path.join(loc, f)).metadata.row_group(0)
            return {md.column(i).path_in_schema:
                    (md.column(i).physical_type, set(md.column(i).encodings),
                     md.column(i).compression) for i in range(md.num_columns)}
        enc = written("v2test/defaults", ParquetOptions())
        for path, (phys, e, comp) in enc.items():
            assert comp == "ZSTD", (path, comp)
            if phys in ("INT32", "INT64"):
                assert "DELTA_BINARY_PACKED" in e, (path, e)
            elif phys in ("FLOAT", "DOUBLE"):
                assert "BYTE_STREAM_SPLIT" in e, (path, e)
            assert "RLE_DICTIONARY" not in e and "PLAIN_DICTIONARY" not in e, (path, e)
        enc = written("v2test/override", ParquetOptions(compression={
            "compression": "snappy", "use_dictionary": ["label", "mark"],
            "column_encoding": {"tv": "PLAIN"}}))
        assert all(c == "SNAPPY" for _, _, c in enc.values()), enc
        assert "RLE_DICTIONARY" in enc["label"][1] or "PLAIN_DICTIONARY" in enc["label"][1], enc
        assert "DELTA_BINARY_PACKED" not in enc["mark"][1], enc        # dictionary instead
        assert "BYTE_STREAM_SPLIT" not in enc["tv"][1], enc            # the option's PLAIN
        assert "DELTA_BINARY_PACKED" in enc["servo.pos"][1], enc       # untouched default


@test("an overheld pin jams the writer, loudly, then release resumes")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        flat = pa.schema([F('n', pa.int64(), nullable=False)])
        s = sp.create_stream("v2test/jam", flat, memory=MemoryOptions(rows=64), archive=tmp, parquet=ParquetOptions(row_group_rows=32, row_group_seconds=0.2, checkpoint_seconds=0.1))
        a = sp.connect("v2test/jam")

        def alloc(i, block_s=0.05):
            row = s.get_mutable_row(block_s=block_s)
            row.n = i

        # fill 60 rows in one commit
        for i in range(60):
            alloc(i)
        s.commit()
        time.sleep(0.3)                 # archived before any recycle

        # a reader's table IS a pin on its rows: held while the writer
        # laps the ring, the writer stalls, loudly, and the stall names
        # the range and the holder
        t = a.arrow_table(rows=60)      # the whole window, held
        assert t.num_rows == 60, t.num_rows
        stalled = False
        for i in range(60, 70):         # seq 64 must recycle pinned seq 0
            try:
                alloc(i)
            except PinStalledError as e:
                assert "a pin on [0, 60)" in str(e) and "arrow_table" in str(e), e
                stalled = True
                break
        assert stalled, "a held table must stall the writer"
        del t                           # dropping the table drops the pin
        import gc
        gc.collect()
        alloc(i, block_s=4.0)           # released -> resumes
        s.commit()
        alloc(999)
        s.commit()
        assert a.newest_row().n == 999
        a.close()


@test("dynamic relation on the Stream face (publisher's own view)")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        flat = pa.schema([F('n', pa.int64(), nullable=False)])
        s = sp.create_stream("v2test/crs", flat, memory=MemoryOptions(rows=4000), archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.15, row_group_rows=200, row_group_seconds=0.4))
        for w in range(3):
            s.append(pa.record_batch([pa.array(range(w * 150,
                                                           w * 150 + 150))],
                                           schema=flat))
            time.sleep(0.25)
        time.sleep(0.4)
        con = view_con()
        rel = s.duckdb_all(con)
        cnt, dst, mx = con.sql(
            f"SELECT count(*), count(DISTINCT n), max(n) "
            f"FROM {rel.name}").fetchall()[0]
        assert cnt == dst == 450 and mx == 449, (cnt, dst, mx)
        rel.close()


print("\n--- playback ---")

@test("playback stream: clock-gated visibility")
def _():
    now = time.time()
    flat = pa.schema([F('tv', pa.float64(), nullable=False),
                      F('label', pa.utf8(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'rec.parquet')
        pq.write_table(pa.table({
            'tv': [now - 10, now - 5, now + 60],
            'label': ['a', 'b', 'future']}, schema=flat), path)
        s = sp.create_playback_stream("v2test/play", path,
                                             timestamp_column='tv')
        a = sp.connect("v2test/play")
        assert a._newest_seq == 1            # the future row is invisible
        assert a._read_row(1).label == 'b'
        try:
            a._read_row(2)
            assert False, "future row should be clamped"
        except StaleReadError:
            pass
        assert a.arrow_table().num_rows == 2
        assert a._seq_at_or_after('tv', now + 30) == -1



print("\n--- the reader verbs ---")

@test("newest_row: None while empty, then the newest row")
def _():
    s = sp.create_stream("v2test/newest", SCHEMA, memory=MemoryOptions(rows=100))
    a = sp.connect("v2test/newest")
    assert a.newest_row() is None and s.newest_row() is None
    fill(s, 7)
    assert a.newest_row().tv == 6.0 and s.newest_row().label == 'r6'


@test("cursor: the rows since the last pass, lost counted, since= starts in the past")
def _():
    s = sp.create_stream("v2test/cursor", SCHEMA, memory=MemoryOptions(rows=32))
    fill(s, 10)
    a = sp.connect("v2test/cursor")
    c = a.read_cursor()                       # starts at the newest row
    assert [r.tv for r in c] == []
    fill(s, 5, start=10)
    assert [r.tv for r in c] == [10.0, 11.0, 12.0, 13.0, 14.0]
    assert [r.tv for r in c] == []       # consumed
    fill(s, 3, start=15)
    t = c.arrow_table(columns=['tv'])    # the same rows as one table
    assert t.column('tv').to_pylist() == [15.0, 16.0, 17.0]
    assert [r.tv for r in c] == []
    del t                                # the table is a pin; drop it before the ring wraps
    # a reader that falls behind the ring: the recycled rows are counted
    fill(s, 60, start=18)                # 60 rows into a 32-row ring
    got = [r.tv for r in c]
    assert c.lost > 0 and got[-1] == 77.0 and got[0] == 78.0 - len(got), (c.lost, got[:3])
    # since: start at the first row at or after a value, as far back as memory holds
    c2 = s.read_cursor(since=('tv', 70.0))
    assert [r.tv for r in c2][:3] == [70.0, 71.0, 72.0]
    # since a value not yet reached: the cursor begins with the next row
    c3 = s.read_cursor(since=('tv', 1000.0))
    fill(s, 2, start=1000)
    assert [r.tv for r in c3] == [1000.0, 1001.0]


@test("arrow_table: the rows only in memory by default, rows=N, since=, columns=; the table is the pin")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/table", SCHEMA, memory=MemoryOptions(rows=500),
                                    archive=tmp, parquet=ParquetOptions(checkpoint_seconds=1.0))
        fill(s, 40)
        a = sp.connect("v2test/table")
        assert a.arrow_table(rows=5).column('tv').to_pylist() == [35.0, 36.0, 37.0, 38.0, 39.0]
        assert a.arrow_table(since=('tv', 37.5), columns=['tv', 'label']).column_names == ['tv', 'label']
        assert a.arrow_table(since=('tv', 37.5)).column('tv').to_pylist() == [38.0, 39.0]
        assert a.arrow_table(since=('tv', 99.0)).num_rows == 0
        # no selector: the rows not yet on disk; a checkpoint shrinks it
        assert a.arrow_table().num_rows == 40
        wait_for(lambda: s.memory_state().rows_only_in_memory == 0, what="tail checkpoint")
        assert a.arrow_table().num_rows == 0
        fill(s, 3, start=40)
        assert a.arrow_table().column('tv').to_pylist() == [40.0, 41.0, 42.0]
        assert a.memory_state().rows == 43 and a.memory_state().capacity == 500
        # a reader with no archive of its own: everything it holds
        s2 = sp.create_stream("v2test/table2", SCHEMA, memory=MemoryOptions(rows=50))
        fill(s2, 12)
        assert sp.connect("v2test/table2").arrow_table().num_rows == 12
        # the table pins ITS rows and no others: held across a near-full
        # ring of writes, the writer runs until it reaches the table's
        # first row (seq 38 of a 500-row ring: at seq 538), not before
        from arrow_ring import PinStalledError
        t = a.arrow_table(rows=5)            # seq 38..42
        fill(s, 495, start=43)               # seq 43..537 recycle 0..37: free
        try:
            s.get_mutable_row(block_s=0.05)  # seq 538 would recycle 38
            assert False, "the held table's rows were recycled"
        except PinStalledError:
            pass
        del t
        fill(s, 1, start=538)
        assert s.newest_row().tv == 538.0


@test("duckdb views: live is memory, archive is the files, all is both, each registered on the connection")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        flat = pa.schema([F('n', pa.int64(), nullable=False)])
        s = sp.create_stream("v2test/views", flat, memory=MemoryOptions(rows=4000),
                                    archive=tmp, parquet=ParquetOptions(row_group_rows=200, row_group_seconds=0.4, checkpoint_seconds=0.15))
        for w in range(3):
            s.append(pa.record_batch([pa.array(range(w * 150, w * 150 + 150))], schema=flat))
            time.sleep(0.25)
        s.cut()
        loc = s.archive_state().location
        wait_for(lambda: any(f.endswith('.parquet') for f in os.listdir(loc)), what="finalized file")
        s.append(pa.record_batch([pa.array(range(450, 480))], schema=flat))
        con = view_con()
        live = s.duckdb_live(con)
        arch = s.duckdb_archive(con)
        both = s.duckdb_all(con)
        assert {live.name, arch.name, both.name} == {'sp_live_v2test_views', 'sp_archive_v2test_views', 'sp_v2test_views'}
        assert con.sql(f"SELECT count(*) FROM {live.name}").fetchall()[0][0] == 480
        n_arch = con.sql(f"SELECT count(*), max(n) FROM {arch.name}").fetchall()[0]
        assert n_arch[0] >= 450 and n_arch[1] >= 449, n_arch       # the files, finalized plus live checkpoint
        wait_for(lambda: con.sql(f"SELECT count(*), count(DISTINCT n), max(n) FROM {both.name}").fetchall()[0]
                 == (480, 480, 479), what="480 rows, each once")
        for v in (live, arch, both):
            v.close()


@test("get_in_progress_parquet_file(): the open file's name, None between files")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/openfile", SCHEMA, memory=MemoryOptions(rows=500),
                                    archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05))
        assert s.get_in_progress_parquet_file() is None          # nothing written yet
        fill(s, 5)
        wait_for(lambda: s.get_in_progress_parquet_file() is not None, what="first file opened")
        name = s.get_in_progress_parquet_file()
        assert name.endswith('.parquet'), name
        s.cut(label="NEXT")
        wait_for(lambda: s.get_in_progress_parquet_file() is None, what="file closed by the cut")
        fill(s, 5, start=5)
        wait_for(lambda: (s.get_in_progress_parquet_file() or '').endswith('-NEXT.parquet'),
                 what="the labeled file opened")


@test("a file is named by the commit time of its first row, not by the cut or its first write")
def _():
    from streaming_parquet import _clock
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/stamp", SCHEMA, memory=MemoryOptions(rows=500),
                                    archive=tmp, parquet=ParquetOptions(checkpoint_seconds=0.2))
        fill(s, 5)
        s.cut(label="STAMP")            # ends the first file; the next is unnamed until a row
        time.sleep(0.5)                 # an idle gap: the cut time is NOT the next file's time
        frozen = 1_800_000_000.0        # 2027-01-15 08:00:00 UTC
        sp.set_clock(lambda: frozen)
        try:
            fill(s, 1, start=5)         # the first row of the next file, committed at `frozen`
        finally:
            sp.set_clock(time.time)
        time.sleep(0.5)                 # the first write into it comes later still
        fill(s, 4, start=6)
        loc = s.archive_state().location
        wait_for(lambda: any('STAMP' in f for f in os.listdir(loc)), what="labeled file opened")
        f = [f for f in os.listdir(loc) if 'STAMP' in f][0]
        from datetime import datetime
        assert f.startswith(datetime.fromtimestamp(frozen).strftime("%Y%m%d-%H%M%S")), f
        s.close()                        # before the directory goes


@test("a reader that connects later gets rows from then on: its first request starts at the newest row")
def _():
    s = sp.create_stream("v2test/nosub", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 50)                          # nobody connected; nothing is sent to anyone
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    fill(s, 10, start=50)
    wait_for(lambda: a._newest_seq == 59, what="rows after connect")
    assert a._oldest_seq == 50, a._oldest_seq
    a.close()


def feed_client(port, name, first_row=-1, columns=None):
    """A reader's connection to a live feed, with the request sent:
    (the socket, read() -> (the message's bytes, its header))."""
    import socket
    from arrow_ring import _feed
    from streaming_parquet._feed_server import read_message
    sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
    sock.sendall(_feed.request(name, first_row, columns))
    state = {"buf": bytearray(4096)}

    def read():
        state["buf"], n, h = read_message(sock, state["buf"])
        return bytes(state["buf"][:n]), h
    return sock, read


@test("the live feed's messages: a HELLO with the schema and the row the feed begins at; the rows since the row asked; a message for a commit at once; a quiet stream sends the revision alone each second; a stream not written here is refused in words")
def _():
    import arrow_ring
    from arrow_ring import _feed
    from streaming_parquet._feed_server import schema_from_bytes
    s = sp.create_stream("v2test/pull", SCHEMA, memory=MemoryOptions(rows=500))
    for i in range(100):                 # one hundred commits
        fill(s, 1, start=i)
    port = s._ticket["feed_port"]
    assert "port" not in s._ticket or s._ticket["port"] is None, s._ticket
    # a new reader (-1) begins at the writer's next row
    sock, read = feed_client(port, "v2test/pull")
    message, h = read()
    assert h.kind == _feed.HELLO and h.row == 100 and h.revision == s._ticket_revision, h
    assert schema_from_bytes(_feed.hello_schema(message, len(message))).equals(SCHEMA)
    # its live row: the writer's next row when it opened the feed
    assert h.live_row == 100 and message[6] == 1 and \
        int.from_bytes(message[32:40], "little") == 100, (h, message[:40])
    sock.close()
    # a request from row 0: one message with all 100 rows
    sock, read = feed_client(port, "v2test/pull", first_row=0)
    hello, h = read()
    assert h.kind == _feed.HELLO and h.row == 0 and h.live_row == 100, h
    message, h = read()
    assert (h.kind, h.row, h.rows, h.revision) == (_feed.ROWS, 0, 100, s._ticket_revision), h
    assert h.live_row == -1 and message[6] == 0, h       # a HELLO's alone
    mine = arrow_ring.Ring(SCHEMA, 128)
    mine.check_feed(hello, len(hello))
    mine.apply_feed(message, len(message))
    with all_rows(mine) as rs:
        assert rs.table.equals(all_rows(s._ring).table)
    # nothing new: after a second, a message with no rows and the revision
    t0 = time.monotonic()
    message, h = read()
    assert 0.8 < time.monotonic() - t0 < 2.0
    assert (h.kind, h.row, h.rows, h.revision, h.body_bytes) == (_feed.ROWS, -1, 0, s._ticket_revision, 0), h
    # a row committed while the connection is quiet is sent at once
    def later():
        time.sleep(0.2)
        fill(s, 1, start=100)
    import threading as _th
    _th.Thread(target=later).start()
    t0 = time.monotonic()
    message, h = read()
    assert time.monotonic() - t0 < 0.8 and (h.row, h.rows) == (100, 1), h
    sock.close()
    # a column subset, in the order asked
    sock, read = feed_client(port, "v2test/pull", first_row=91, columns=["label", "tv"])
    hello, h = read()
    sub = schema_from_bytes(_feed.hello_schema(hello, len(hello)))
    assert sub.names == ["label", "tv"], sub
    message, h = read()
    assert (h.row, h.rows) == (91, 10), h
    mine = arrow_ring.Ring(sub, 64)
    mine.check_feed(hello, len(hello))
    mine.apply_feed(message, len(message))
    assert mine.read_row(100).label == "r100" and mine.read_row(91).tv == 91.0
    sock.close()
    # a stream this process does not write, and a column the stream has not
    for name, columns, want in (("v2test/none", None, "writes no published stream named v2test/none"),
                                ("v2test/pull", ["nope"], "nope")):
        sock, read = feed_client(port, name, columns=columns)
        message, h = read()
        assert h.kind == _feed.ERROR and want in _feed.error_text(message, len(message)), \
            _feed.error_text(message, len(message))
        sock.close()
    # the feeder on the same messages: at rest, one row commits and arrives at once
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    t0 = time.monotonic()
    fill(s, 1, start=101)
    wait_for(lambda: a._newest_seq == 101, what="the row after one commit")
    assert time.monotonic() - t0 < 0.5
    a.close()


print("\n--- the live feed on loopback (remote connect) ---")

@test("archive discovery: create -> ticket in the archive, list, connect by name, close deletes")
def _():
    import tempfile
    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream("v2test/disc", SCHEMA, memory=MemoryOptions(rows=500), archive=root)
        wait_for(lambda: sp.list_streams(archive=root) == ["v2test/disc"],
                 what="ticket lands in the archive")
        # by-name connect from "another process": defeat the local fast
        # path by connecting through the fully-qualified URI (the archive
        # rides in the name; the feeder discovers the ticket)
        a = sp.connect(f"file://{root}/streams/v2test/disc",
                              memory=MemoryOptions(rows=500))
        wait_for(lambda: a.connection_state().state == "streaming",
                 what="feeder connect via archive discovery")
        assert a.connection_state().reason is None, a.connection_state().reason
        fill(s, 25)
        wait_for(lambda: a._newest_seq == 24, what="rows by the live feed")
        assert a._read_row(24).tv == 24.0
        a.close()
        s.close()
        wait_for(lambda: sp.list_streams(archive=root) == [],
                 what="close deletes the ticket")


@test("an archive is a whole bucket: a prefix inside one is refused")
def _():
    try:
        sp.create_stream("v2test/prefix", SCHEMA, archive="s3://bucket/some/prefix")
        assert False, "a prefix must be refused"
    except ValueError as e:
        assert "whole bucket" in str(e), e
    try:
        sp.connect("v2test/prefix", input_archive="s3://bucket/some/prefix")
        assert False, "a prefix must be refused"
    except ValueError as e:
        assert "whole bucket" in str(e), e


@test("the archive views need no connection: a dead publisher's files still answer, and reason says why")
def _():
    import json as _json
    import tempfile
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as root:
        # a publisher wrote two files and died, leaving a stale ticket
        s = sp.create_stream("v2test/dead", flat, memory=MemoryOptions(rows=500), archive=root,
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        s.append(pa.record_batch([pa.array(range(100))], schema=flat))
        s.cut()
        s.append(pa.record_batch([pa.array(range(100, 150))], schema=flat))
        s.close()
        tpath = os.path.join(root, "tickets", "v2test", "dead.json")
        os.makedirs(os.path.dirname(tpath), exist_ok=True)
        with open(tpath, "w") as f:
            _json.dump({"name": "v2test/dead", "host": "127.0.0.1", "feed_port": 1,
                        "ts": time.time() - 3600, "run": "x"}, f)
        a = sp.connect("v2test/dead", input_archive=root, memory=MemoryOptions(rows=500))
        wait_for(lambda: a.connection_state().state == "waiting", what="stale ticket seen")
        assert a.connection_state().reason and "stale" in a.connection_state().reason, a.connection_state().reason
        con = view_con()
        arch = a.duckdb_archive(con)
        assert con.sql(f"SELECT count(*), max(n) FROM {arch.name}").fetchall()[0] == (150, 149)
        both = a.duckdb_all(con)                       # the memory piece is empty; the files answer
        assert con.sql(f"SELECT count(*), max(n) FROM {both.name}").fetchall()[0] == (150, 149)
        arch.close(); both.close(); a.close()


@test("root discovery: dead publisher's stale ticket -> feeder waits, "
      "never connects to a corpse")
def _():
    import json as _json
    import os as _os
    import tempfile
    with tempfile.TemporaryDirectory() as root:
        path = _os.path.join(root, "tickets", "v2test", "stale.json")
        _os.makedirs(_os.path.dirname(path))
        with open(path, "w") as f:
            _json.dump({"name": "v2test/stale", "host": "127.0.0.1",
                        "feed_port": 1, "ts": time.time() - 3600}, f)
        a = sp.connect("v2test/stale", memory=MemoryOptions(rows=500), input_archive=root)
        wait_for(lambda: a.connection_state().state == "waiting", what="stale ticket seen")
        a.close()


@test("publisher respawn: a new run -> feeder resyncs on a fresh ring")
def _():
    import tempfile
    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream("v2test/epoch", SCHEMA, memory=MemoryOptions(rows=500), archive=root)
        # through the URI so the feeder path is exercised, not the local face
        a = sp.connect(f"file://{root}/streams/v2test/epoch", memory=MemoryOptions(rows=500))
        wait_for(lambda: a.connection_state().state == "streaming", what="first epoch connect")
        fill(s, 20)
        wait_for(lambda: a._newest_seq == 19, what="epoch-1 rows")
        s.close()   # deletes the ticket AND unregisters the name
        # respawn: same name, new epoch, seq axis restarts at 0 — the
        # feeder must resync (fresh ring), not livelock on regression
        s2 = sp.create_stream("v2test/epoch", SCHEMA, memory=MemoryOptions(rows=500), archive=root)
        # a real publisher keeps publishing through the reconnect; feed
        # a row at a time until an epoch-2 row (tv >= 100, offset makes
        # them distinguishable from epoch-1's) lands in the fresh ring
        def epoch2_visible():
            try:
                seq = a._newest_seq
                return seq >= 0 and a._read_row(seq).tv >= 100.0
            except StaleReadError:
                return False
        n = 0
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline and not epoch2_visible():
            fill(s2, 1, start=100 + n)   # epoch-2 row n carries tv=100+n
            n += 1
            time.sleep(0.2)
        assert epoch2_visible(), "no epoch-2 row ever reached the feeder"
        seq = a._newest_seq
        assert a._read_row(seq).tv == 100.0 + seq  # NEW axis, from seq 0
        a.close()
        s2.close()


@test("duckdb_live follows a writer that starts again: a view made on the "
      "first run shows the next run's rows, and its columns")
def _():
    import tempfile
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    wider = pa.schema([F('n', pa.int64(), nullable=False),
                       F('extra', pa.int64(), nullable=False)])
    name = "v2test/liverestart"

    def put(s, schema, n):
        s.append(pa.record_batch([pa.array([n])] * len(schema), schema=schema))
        s.commit()

    def write_until(s, schema, first, seen, what):
        """A writer keeps writing through the reader's reconnection: a
        row at a time, numbered from `first`, until seen() is true."""
        n = first
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline and not seen():
            put(s, schema, n)
            n += 1
            time.sleep(0.2)
        assert seen(), f"timed out waiting for {what}"

    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream(name, flat, memory=MemoryOptions(rows=500), archive=root)
        # through the URI so the feeder path is exercised, not the local face
        a = sp.connect(f"file://{root}/streams/{name}", memory=MemoryOptions(rows=500))
        wait_for(lambda: a.connection_state().state == "streaming", what="the first run's connection")
        for n in range(20):
            put(s, flat, n)
        wait_for(lambda: a.arrow_table().num_rows == 20, what="the first run's rows")
        con = view_con()
        plain = a.duckdb_live(con, name="restart_plain")
        ids = a.duckdb_live(con, name="restart_ids", row_ids=True)

        def span(view):
            return con.sql(f"SELECT count(*), min(n), max(n) FROM {view.name}").fetchall()[0]
        for v in (plain, ids):
            assert span(v) == (20, 0, 19), (v.name, span(v))

        # the writer starts again with the same columns: rows from 100
        s.close()
        s = sp.create_stream(name, flat, memory=MemoryOptions(rows=500), archive=root)

        def second_run_in_memory():
            t = a.arrow_table()
            return t.num_rows > 0 and t.column('n')[0].as_py() >= 100
        write_until(s, flat, 100, second_run_in_memory, "a row of the second run")
        for v in (plain, ids):
            count, lo, hi = span(v)
            # no row of the first run, and what the stream's memory has now
            assert count >= 1 and 100 <= lo <= hi < 200, (v.name, count, lo, hi)
            assert count == hi - lo + 1, (v.name, count, lo, hi)

        # the writer starts again with one more column: rows from 200. The
        # view with no row ids reads the ring's columns at every query.
        s.close()
        s = sp.create_stream(name, wider, memory=MemoryOptions(rows=500), archive=root)

        def third_run_in_memory():
            t = a.arrow_table()
            return t.num_rows > 0 and t.column('n')[0].as_py() >= 200
        write_until(s, wider, 200, third_run_in_memory, "a row of the third run")
        got = con.sql(f"SELECT * FROM {plain.name} ORDER BY n")
        assert got.columns == ['n', 'extra'], got.columns
        rows = got.fetchall()
        assert rows and all(n >= 200 and extra == n for n, extra in rows), rows
        plain.close()
        ids.close()
        a.close()
        s.close()


@test("every file records the run that wrote it (sp_run, beside "
      "sp_base_seq); a respawned writer's run is later")
def _():
    import re
    import tempfile
    import pyarrow.parquet as pq
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        def write_run(start):
            s = sp.create_stream("v2test/run", flat,
                                        memory=MemoryOptions(rows=500), archive=root,
                                        parquet=ParquetOptions(checkpoint_seconds=0.05))
            run = s._ticket["run"]
            s.append(pa.record_batch([pa.array(range(start, start + 10))],
                                     schema=flat))
            s.cut()
            s.append(pa.record_batch([pa.array(range(start + 10, start + 15))],
                                     schema=flat))
            s.close()
            return run
        run1 = write_run(0)
        run2 = write_run(100)
        shape = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z"
        assert re.fullmatch(shape, run1) and re.fullmatch(shape, run2), (run1, run2)
        assert run2 > run1, (run1, run2)
        d = os.path.join(root, "streams", "v2test", "run")
        seen = {}
        # all finalized: a checkpoint left is a finished file's, kept for readers
        assert all(parquet_checkpoint.parse_ckpt_object(f)[0] in os.listdir(d)
                   for f in os.listdir(d) if f.endswith(".ckpt")), os.listdir(d)
        for f in sorted(f for f in os.listdir(d) if f.endswith(".parquet")):
            kv = pq.read_metadata(os.path.join(d, f)).metadata
            first = pq.read_table(os.path.join(d, f)).column("n")[0].as_py()
            seen[first] = (kv[b"sp_run"].decode(), int(kv[b"sp_base_seq"]))
        # run 1 wrote rows 0.. then 10.. ; run 2 rows 100.. then 110..;
        # each run's row numbers start over at 0
        assert seen == {0: (run1, 0), 10: (run1, 10),
                        100: (run2, 0), 110: (run2, 10)}, seen


@test("remote connect by ticket: publish -> live feed -> local ring")
def _():
    s = sp.create_stream("v2test/feed", SCHEMA, memory=MemoryOptions(rows=500))
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    fill(s, 30)
    wait_for(lambda: a._newest_seq == 29, what="rows by the live feed")
    r = a._read_row(29)
    assert r.tv == 29.0 and r.label == 'r29' and r.servo.pos == 290
    assert a._read_row(3).mark is None or a._read_row(2).mark == 2
    # second wave
    fill(s, 30, start=30)
    wait_for(lambda: a._newest_seq == 59, what="second wave")
    with all_rows(a._require().ring) as rs:
        assert rs.table.num_rows == 60


@test("a reader that stops reading holds nothing: the writer laps the ring twice and never waits; the reader's later messages jump to the oldest row left (2026-11-07)")
def _():
    # A feed holds a pin for the copy into its buffer alone, never
    # during a write to the socket. A reader that stops, or whose
    # network path died, holds no row at the writer. (The push protocol
    # of 2026-11 held a pin per batch in transit; one stuck 2.6 s
    # stopped the writer and ended brother-connector.)
    from arrow_ring import _feed
    big = pa.schema([("n", pa.int64()), ("blob", pa.binary())])
    s = sp.create_stream("v2test/stuck", big, memory=MemoryOptions(rows=2_000))
    blob = bytes(20_000)                    # 2,000 rows are 40 MB: more than a socket holds

    def write(count, start):
        for i in range(start, start + count):
            row = s.get_mutable_row()       # no wait: a pin in the way would raise
            row.n = i
            row.blob = blob
            s.commit()
    write(100, 0)
    sock, read = feed_client(s._ticket["feed_port"], "v2test/stuck", first_row=0)
    _, h = read()
    assert h.kind == _feed.HELLO and h.row == 0, h
    _, h = read()
    assert h.row == 0 and h.rows > 0, h
    got = h.rows                            # the reader is now "stuck": it reads nothing more
    t0 = time.monotonic()
    write(4_000, 100)                       # two whole rings; the writer never waits
    assert time.monotonic() - t0 < 20.0
    assert s.memory_state().rows == 2_000 and s.newest_row().n == 4_099
    # when it reads again: the messages already made, then a jump to the oldest row left
    sock.settimeout(10.0)
    expect, jumps = got, []
    while expect < 4_100:
        _, h = read()
        if h.rows == 0:
            continue
        assert h.row >= expect, (h, expect)
        if h.row > expect:
            jumps.append((expect, h.row))
        expect = h.row + h.rows
    assert expect == 4_100 and len(jumps) >= 1, jumps
    assert jumps[-1][1] >= 4_100 - 2_000 - 1, jumps   # no older than the ring held
    sock.close()


@test("a reader more than three quarters of the ring behind is sent the rows above the oldest quarter, where a view's scan begins: its copy is not on the rows the writer reuses next")
def _():
    from streaming_parquet import _core
    s = sp.create_stream("v2test/margin", SCHEMA, memory=MemoryOptions(rows=400))
    fill(s, 1000)
    window = tuple(s._data.window())
    assert window == (600, 999, 400), window
    sock, read = feed_client(s._ticket["feed_port"], "v2test/margin", first_row=0)
    read()                                  # the HELLO
    _, h = read()
    # the ring core's share (AR_RING_MARGIN_SHARE) and the stream core's
    # (SP_VIEW_RING_MARGIN_SHARE) are one rule: the two rows are equal
    assert h.row == _core.view_scan_start(window) == 700, (h, _core.view_scan_start(window))
    assert h.row + h.rows == 1000, h
    sock.close()


@test("rows that a pin on the reader's memory refuses wait for the pin and then arrive, every one: the connection is not started again")
def _():
    s = sp.create_stream("v2test/rpin", SCHEMA, memory=MemoryOptions(rows=4_000))
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=64))
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    ring = a._require().ring
    assert ring.capacity == 64, ring.capacity
    fill(s, 64)
    wait_for(lambda: a._newest_seq == 63, what="the first rows")
    with _LogLines() as lines:
        pin = ring.pin(0, 64)                # a query holds every row the reader has
        for k in range(6):                   # rows 64..99, in six commits
            fill(s, 6, start=64 + 6 * k)
            time.sleep(0.01)
        time.sleep(1.3)
        assert a._newest_seq == 63, a._newest_seq          # no row went into a pinned slot
        assert a.connection_state().state == "streaming", a.connection_state()
        assert any(level == "WARNING" and "wait for a pin on this reader's memory" in text
                   for level, text in lines), lines
        pin.release()
        wait_for(lambda: a._newest_seq == 99, what="the rows that waited")
    for i in range(64, 100):
        assert a._require().ring.read_row(i).tv == float(i)
    assert not any("RECV DONE" in text or "RECV ERROR" in text for _, text in lines), lines
    a.close()


@test("wire seq alignment: mid-stream connect lands on publisher's axis")
def _():
    s = sp.create_stream("v2test/seqax", SCHEMA, memory=MemoryOptions(rows=500))
    fill(s, 40)                      # published BEFORE anyone connects
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    fill(s, 20, start=40)
    wait_for(lambda: a._newest_seq == 59, what="post-connect rows")
    # the local ring is on the PUBLISHER's seq axis: the first received
    # row sits at seq 40, not 0, and every row's payload matches its seq
    assert a._oldest_seq == 40, a._oldest_seq
    for seq in (40, 50, 59):
        assert a._read_row(seq).tv == float(seq)
    with all_rows(a._require().ring) as rs:
        assert rs.lo == 40 and rs.hi == 60


@test("remote connect with a column subset")
def _():
    flat = pa.schema([F('tv', pa.float64(), nullable=False),
                      F('big', pa.utf8(), nullable=False)])
    s = sp.create_stream("v2test/cols", flat, memory=MemoryOptions(rows=500))
    a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500), columns=['tv'])
    wait_for(lambda: a.connection_state().state == "streaming", what="feeder connect")
    for i in range(10):
        s.append({'tv': float(i), 'big': 'x' * 100})
    wait_for(lambda: a._newest_seq == 9, what="subset rows")
    assert a.schema.names == ['tv']
    assert a._read_row(9).tv == 9.0


print("\n--- the S3 upload (FakeS3 remote) ---")


def pump(stream, cond, timeout=8.0, what="condition"):
    """Wait for the upload: its passes ride the stream's own heartbeat
    thread now, nothing to call."""
    wait_for(cond, timeout=timeout, what=what)


def _local_names(pq_dir, label):
    if not os.path.isdir(pq_dir):
        return []
    return [f for f in os.listdir(pq_dir) if label in f]


def _remote_ckpt_rows(remote, label):
    import parquet_checkpoint
    newest = _newest_ckpt([n for n in remote.list('') if label in n])
    if newest is None:
        return None
    return parquet_checkpoint.CheckpointReader(newest, remote).num_rows


@test("no local dir: written straight to the archive (FakeS3), nothing on the local disk")
def _():
    import parquet_checkpoint
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        only = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/only", SCHEMA, memory=MemoryOptions(rows=500), archive=only, local_dir=None, parquet=ParquetOptions(checkpoint_seconds=0.05))
        assert s.archive_state() == ArchiveState(failing=False, error=None,
                                                 location='fake-s3://streams/v2test/only/',
                                                 not_archived=[], catalog_error=None)
        assert s.local_dir_state() is None, "no local dir was given"
        assert s.get_in_progress_parquet_file() is None
        s.start_parquet("ONLY")
        fill(s, 25)
        time.sleep(0.1)
        wait_for(lambda: _remote_ckpt_rows(only, 'ONLY') == 25,
                 what="checkpoint on the sink")
        assert not os.path.exists(os.path.join(tmp, "streams")), "no local copy"
        s.stop_parquet()
        wait_for(lambda: any(n.endswith('.parquet') and 'ONLY' in n for n in only.list(''))
                 and not [n for n in only.list('') if '.ckpt' in n],
                 what="finalized on the sink")
        final = [n for n in only.list('') if 'ONLY' in n][0]
        assert pq.read_table(pa.BufferReader(only.get(final))).num_rows == 25


@test("archive state: a failing write is said once, read by the host, and recovers")
def _():
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        only = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/arch", SCHEMA, memory=MemoryOptions(rows=500), archive=only, local_dir=None, parquet=ParquetOptions(checkpoint_seconds=0.05))
        s.start_parquet("ARCH")
        only.fail_next('put:streams/', n=3)   # the files' writes, not the ticket's
        fill(s, 10)
        time.sleep(0.1)
        wait_for(lambda: s.archive_state().failing, what="archive failing")
        assert 'injected' in s.archive_state().error
        only.clear_faults()
        fill(s, 10, start=10)
        time.sleep(0.1)
        wait_for(lambda: not s.archive_state().failing, what="archive recovered")
        assert s.archive_state().error is None


@test("archive state: rows recycled before their flush count as lost, forever")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/lost", SCHEMA, memory=MemoryOptions(rows=64), archive=tmp, parquet=ParquetOptions(row_group_rows=32))
        s.start_parquet("LOST")
        # 200 rows in ONE commit into a 64-row ring: the flush pins the
        # pending region at the commit, and by then rows 0..135 are
        # recycled.
        fill(s, 200)
        st = s.memory_state()
        assert st.lost_rows == 136, st
        lost = st.lost_rows
        fill(s, 5, start=200)
        assert s.memory_state().lost_rows == lost, "never resets"
        s.close()                        # before the directory goes


@test("remote upload: live uploads; outage rides; file ended during it assembles after, byte-identical")
def _():
    import parquet_checkpoint
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        remote = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/rem", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=0.02))
        pq_dir = s.local_dir_state().location
        s.start_parquet("REM")
        fill(s, 30)
        time.sleep(0.1)
        fill(s, 12, start=30)
        # live: the remote checkpoint catches up to the local one
        pump(s, lambda: _remote_ckpt_rows(remote, 'REM') == 42,
             what="remote checkpoint at 42 rows")
        # WAN outage: every remote PUT fails; local keeps checkpointing;
        # the session ENDS during the outage
        remote.fail_next('put:', n=10 ** 6)
        fill(s, 8, start=42)
        time.sleep(0.1)
        s.stop_parquet()                 # final checkpoint locally; pending
        pump(s, lambda: any(f.endswith('.ckpt') for f in _local_names(pq_dir, 'REM'))
             and parquet_checkpoint.live_table(os.path.join(
                 pq_dir, parquet_checkpoint.parse_ckpt_object(
                     _newest_ckpt(_local_names(pq_dir, 'REM')))[0])).num_rows == 50,
             what="local final checkpoint at 50 rows")
        for _ in range(10):              # the outage holds: nothing assembles
            time.sleep(0.02)
        assert not any(f.endswith('.parquet') for f in _local_names(pq_dir, 'REM')), \
            "local must not assemble before its checkpoint is on the remote"
        assert _remote_ckpt_rows(remote, 'REM') == 42
        assert s._parquet.get_archive_owed()
        # link back; the remote assembly fails ONCE more (retry path)
        remote.clear_faults()
        remote.fail_next('assemble:', n=1)
        pump(s, lambda: any(f.endswith('.parquet') for f in _local_names(pq_dir, 'REM'))
             and not any(f.endswith('.ckpt') for f in _local_names(pq_dir, 'REM'))
             and any(n.endswith('.parquet') and 'REM' in n for n in remote.list('')),
             what="both copies assembled")
        pump(s, lambda: not s._parquet.get_archive_owed(), what="nothing in flight")
        final = [f for f in _local_names(pq_dir, 'REM') if f.endswith('.parquet')][0]
        local_bytes = open(os.path.join(pq_dir, final), 'rb').read()
        key = "streams/v2test/rem/" + final
        assert remote.get(key) == local_bytes
        assert pq.read_table(pa.BufferReader(remote.get(key))).num_rows == 50
        assert not [n for n in remote.list('') if '.ckpt' in n or '.chunks/' in n]


@test("remote upload: S3 unreachable at start delays the upload, never the stream")
def _():
    from parquet_checkpoint import FakeS3

    class Dark(FakeS3):                 # no credentials / no link: every call raises
        down = True

        def list(self, prefix):
            if self.down:
                raise RuntimeError("Unable to locate credentials")
            return super().list(prefix)

        def put(self, name, data):
            if self.down:
                raise RuntimeError("Unable to locate credentials")
            return super().put(name, data)

    with tempfile.TemporaryDirectory() as tmp:
        remote = Dark(part_min=4096)
        s = sp.create_stream("v2test/dark", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=0.02))
        s.start_parquet("DARK")
        fill(s, 30)
        time.sleep(0.1)
        pq_dir = s.local_dir_state().location
        wait_for(lambda: any(f.endswith('.ckpt') for f in _local_names(pq_dir, 'DARK')),
                 what="local checkpoint with the remote dark")
        for _ in range(10):              # the upload keeps failing, quietly after the first
            time.sleep(0.02)
        assert not [n for n in FakeS3.list(remote, '') if 'DARK' in n], \
            "nothing may reach a dark remote"
        m = s.archive_state()
        assert m.failing and 'credentials' in m.error, m
        assert not s.local_dir_state().failing, "the local dir is fine"
        remote.down = False              # link up: the recovery, then the catch-up
        pump(s, lambda: _remote_ckpt_rows(remote, 'DARK') == 30,
             what="remote checkpoint after the link returned")
        pump(s, lambda: not s.archive_state().failing, what="the archive pass recovered")
        assert s.archive_state() == ArchiveState(
            failing=False, error=None, location='fake-s3://streams/v2test/dark/',
            not_archived=[], catalog_error=None)


@test("remote upload: a checkpoint left on the remote by a crash between the assemblies is finished by the next start")
def _():
    import parquet_checkpoint
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        remote = FakeS3(part_min=4096)
        pq_dir = os.path.join(tmp, "streams", "v2test/half")
        s = sp.create_stream("v2test/half", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=0.02))
        s.start_parquet("HALF")
        fill(s, 20)
        time.sleep(0.1)
        pump(s, lambda: _remote_ckpt_rows(remote, 'HALF') == 20,
             what="remote checkpoint")
        remote.fail_next('assemble:', n=10 ** 6)   # every remote assembly fails
        s.stop_parquet()
        pump(s, lambda: any(f.endswith('.parquet') for f in _local_names(pq_dir, 'HALF')),
             what="local assembled, remote not")
        sp.close()                # the closing pass fails the same way
        assert [n for n in remote.list('') if n.endswith('.ckpt') and 'HALF' in n]
        remote.clear_faults()
        s2 = sp.create_stream("v2test/half", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(archive_seconds=0.02))
        s2.stop_parquet()                # nothing left in the local dir: the recovery alone
        pump(s2, lambda: not s2._parquet.get_archive_owed()
             and any(n.endswith('.parquet') and 'HALF' in n for n in remote.list(''))
             and not [n for n in remote.list('') if '.ckpt' in n or '.chunks/' in n],
             what="remote finished by the next start")
        final = [f for f in _local_names(pq_dir, 'HALF') if f.endswith('.parquet')][0]
        assert remote.get("streams/v2test/half/" + final) == \
            open(os.path.join(pq_dir, final), 'rb').read()


@test("remote upload: a stop during an outage leaves the file pending; the next start finishes it")
def _():
    import parquet_checkpoint
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        remote = FakeS3(part_min=4096)
        pq_dir = os.path.join(tmp, "streams", "v2test/boot")
        s = sp.create_stream("v2test/boot", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=0.02))
        s.start_parquet("BOOT")
        fill(s, 20)
        time.sleep(0.1)
        fill(s, 5, start=20)
        pump(s, lambda: _remote_ckpt_rows(remote, 'BOOT') == 25,
             what="remote checkpoint at 25 rows")
        remote.fail_next('put:', n=10 ** 6)
        fill(s, 15, start=25)
        time.sleep(0.1)
        sp.close()                # clean stop, link down
        names = _local_names(pq_dir, 'BOOT')
        assert any(f.endswith('.ckpt') for f in names) and \
            not any(f.endswith('.parquet') for f in names), names
        assert _remote_ckpt_rows(remote, 'BOOT') == 25
        # next start, link up: the recovery at start finds the file that
        # waits and the first archive passes finish it
        remote.clear_faults()
        # (the checkpoint is seconds old: the owner finishes it anyway)
        s2 = sp.create_stream("v2test/boot", SCHEMA, memory=MemoryOptions(rows=500), archive=remote, local_dir=tmp, parquet=ParquetOptions(archive_seconds=0.02))
        assert s2._parquet.get_archive_owed(), "the recovery at start must find the file that waits"
        s2.stop_parquet()                # recording off: the heartbeat alone drives the upload
        pump(s2, lambda: not s2._parquet.get_archive_owed(), what="pending file finished")
        final = [f for f in _local_names(pq_dir, 'BOOT') if f.endswith('.parquet')][0]
        local_bytes = open(os.path.join(pq_dir, final), 'rb').read()
        assert remote.get("streams/v2test/boot/" + final) == local_bytes
        assert pq.read_table(pa.BufferReader(local_bytes)).num_rows == 40
        assert not [n for n in remote.list('') if '.ckpt' in n or '.chunks/' in n]


_OWNER_CHILD = r"""
import os, sys, time
import pyarrow as pa
import streaming_parquet as sp
root, mode = sys.argv[1], sys.argv[2]
flat = pa.schema([("n", pa.int64())])
s = sp.create_stream("v2test/own", flat, archive=root,
                     memory=sp.MemoryOptions(rows=500),
                     parquet=sp.ParquetOptions(checkpoint_seconds=0.05))
s.append(pa.record_batch([pa.array(range(40))], schema=flat))
d = os.path.join(root, "streams", "v2test", "own")
while not any(f.endswith(".ckpt") for f in os.listdir(d)):
    time.sleep(0.02)
time.sleep(0.3)                          # the checkpoint covers all 40 rows
print("READY", os.getpid(), flush=True)
if mode == "crash":
    os.kill(os.getpid(), 9)              # no close: the checkpoint is left behind
sys.stdin.read()                         # hold the stream until the test lets go
s.close()
"""


def _owner_child(root, mode):
    import subprocess
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(REPO, "src", "python")
    p = subprocess.Popen([sys.executable, "-c", _OWNER_CHILD, root, mode],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, env=env, text=True)
    line = p.stdout.readline().split()
    assert line and line[0] == "READY", f"child did not start: {line}"
    return p, int(line[1])


@test("ownership: a second process on this server is refused, naming the "
      "holder's pid; the stream is free once the holder closes")
def _():
    import tempfile
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        child, pid = _owner_child(root, "hold")
        try:
            try:
                sp.create_stream("v2test/own", flat, archive=root,
                                        memory=MemoryOptions(rows=500))
                raise AssertionError("second writer was not refused")
            except RuntimeError as e:
                assert "another process on this server" in str(e), e
                assert f"pid {pid}" in str(e), e
        finally:
            child.stdin.close()
            child.wait(timeout=30)
        s = sp.create_stream("v2test/own", flat, archive=root,
                                    memory=MemoryOptions(rows=500))
        s.close()


@test("ownership: a writer killed mid-file leaves a checkpoint; the next "
      "writer owns the stream at once and finishes it, however recent")
def _():
    import tempfile
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        child, _pid = _owner_child(root, "crash")
        child.wait(timeout=30)
        assert child.returncode == -9, child.returncode
        d = os.path.join(root, "streams", "v2test", "own")
        left = [f for f in os.listdir(d) if f.endswith(".ckpt")]
        assert len(left) == 1, os.listdir(d)
        s = sp.create_stream("v2test/own", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            assert not [f for f in os.listdir(d) if f.endswith(".ckpt")], os.listdir(d)
            final = os.path.join(
                d, parquet_checkpoint.parse_ckpt_object(left[0])[0])
            t = pq.read_table(final)
            assert t.column("n").to_pylist() == list(range(40)), t.num_rows
        finally:
            s.close()


@test("ownership: a fresh ticket from another server refuses, naming it; "
      "a stale one is taken over")
def _():
    import json as _json
    import tempfile
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "other.json")
        os.makedirs(os.path.dirname(tpath))
        def ticket(age_s):
            with open(tpath, "w") as f:
                _json.dump({"name": "v2test/other", "host": "10.9.9.9",
                            "feed_port": 4242, "ts": time.time() - age_s,
                            "run": "2026-10-26T00:00:00.000000Z"}, f)
        ticket(5)
        try:
            sp.create_stream("v2test/other", flat, archive=root,
                                    memory=MemoryOptions(rows=500))
            raise AssertionError("a fresh ticket from another server was not refused")
        except RuntimeError as e:
            assert "the server at 10.9.9.9:4242 writes this stream" in str(e), e
        ticket(3600)
        s = sp.create_stream("v2test/other", flat, archive=root,
                                    memory=MemoryOptions(rows=500))
        s.close()


@test("ticket: written as the archive's data changes -- archived row, the "
      "unfinished file as its newest checkpoint version's path, the beat "
      "and stale_after "
      "(directory archive)")
def _():
    import json as _json
    import tempfile
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "tk.json")
        def ticket():
            try:
                with open(tpath) as f:
                    return _json.load(f)
            except (FileNotFoundError, ValueError):
                return None
        s = sp.create_stream("v2test/tk", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            s.append(pa.record_batch([pa.array(range(30))], schema=flat))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 29,
                     what="ticket archived_row 29")
            t = ticket()
            assert t["run"] == s._run and t["beat_seconds"] == 0.05, t
            assert t["stale_after"] == 30.0, t
            assert t["checkpoint_seconds"] == 0.05 and t["archive_seconds"] is None, t
            assert isinstance(t["archived_at"], float), t
            d = os.path.join(root, "streams", "v2test", "tk")
            assert len(t["unfinished"]) == 1, t
            u = t["unfinished"][0]
            assert u.startswith(d + "/") and u.endswith(".ckpt"), u
            assert parquet_checkpoint.parse_ckpt_object(os.path.basename(u)), u
            assert os.path.exists(u), u
            s.cut()
            wait_for(lambda: (ticket() or {}).get("unfinished") == [],
                     what="the cut file finished: nothing unfinished")
            s.append(pa.record_batch([pa.array(range(30, 35))], schema=flat))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 34 and
                     len(ticket()["unfinished"]) == 1, what="next file in the ticket")
            assert ticket()["unfinished"] != [u], "a new file, a new name"
        finally:
            s.close()
        assert ticket() is None, "close deletes the ticket"


@test("a cut archives at once: the finished file is in the archive long before the archive interval, and the two row numbers say where the rows are")
def _():
    from parquet_checkpoint import FakeS3
    with tempfile.TemporaryDirectory() as tmp:
        archive = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/cutnow", SCHEMA, memory=MemoryOptions(rows=500),
                             archive=archive, local_dir=tmp,
                             parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=3600))
        assert s.get_local_dir_row_number() == -1 and s.get_archive_row_number() == -1
        fill(s, 30)                      # the first pass goes with the first commit
        wait_for(lambda: s.get_local_dir_row_number() == 29, what="row 29 in the local dir")
        time.sleep(0.3)                  # the next pass is an hour away
        fill(s, 12, start=30)
        wait_for(lambda: s.get_local_dir_row_number() == 41, what="row 41 in the local dir")
        assert s.get_archive_row_number() < 41, "the archive is behind by the interval"
        s.cut()
        wait_for(lambda: s.get_archive_row_number() == 41, timeout=5.0,
                 what="row 41 in the archive, at once after the cut")
        wait_for(lambda: s.archive_state().not_archived == [], timeout=5.0,
                 what="no finished file is left to archive")
        finished = [n for n in archive.list('') if n.endswith('.parquet')]
        assert len(finished) == 1, finished
        assert s.get_in_progress_parquet_file() is None
        s.close()


@test("an archive in a directory behind a local dir: written in the local dir, archived to the directory, one rule for every kind of archive")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive, local = os.path.join(tmp, "archive"), os.path.join(tmp, "local")
        s = sp.create_stream("v2test/dirdir", SCHEMA, memory=MemoryOptions(rows=500),
                             archive=archive, local_dir=local,
                             parquet=ParquetOptions(checkpoint_seconds=0.05, archive_seconds=0.05))
        assert s.local_dir_state() == LocalDirState(
            failing=False, error=None, location=os.path.join(local, "streams", "v2test/dirdir"))
        assert s.archive_state().location == os.path.join(archive, "streams", "v2test/dirdir")
        fill(s, 20)
        wait_for(lambda: s.get_archive_row_number() == 19, what="row 19 in the archive")
        assert any(f.endswith('.ckpt') for f in os.listdir(s.local_dir_state().location))
        s.cut()
        folder = os.path.join(archive, "streams", "v2test/dirdir")
        def archived_rows():
            names = [f for f in os.listdir(folder) if f.endswith(".parquet")] \
                if os.path.isdir(folder) else []
            return [[int(v) for v in pq.read_table(os.path.join(folder, f))
                     .column("tv").to_pylist()] for f in sorted(names)]
        wait_for(lambda: archived_rows() == [list(range(20))],
                 what="the finished file in the archive directory")
        assert os.path.exists(os.path.join(archive, "tickets", "v2test", "dirdir.json"))
        s.close()


@test("no local dir is given: nothing is written on this machine but the lock file, and with no archive either parquet is refused")
def _():
    from parquet_checkpoint import FakeS3
    archive = FakeS3(part_min=4096)
    s = sp.create_stream("v2test/nolocal", SCHEMA, memory=MemoryOptions(rows=500),
                         archive=archive, parquet=ParquetOptions(checkpoint_seconds=0.05))
    assert s.local_dir_state() is None and s.get_local_dir_row_number() == -1
    fill(s, 10)
    wait_for(lambda: s.get_archive_row_number() == 9, what="row 9 in the archive")
    assert s.archive_state().not_archived == []
    s.close()
    try:
        sp.create_stream("v2test/nowhere", SCHEMA, parquet=ParquetOptions())
    except ValueError as e:
        assert "no archive and no local_dir" in str(e), e
    else:
        raise AssertionError("parquet with nowhere to write was accepted")


@test("ticket: a bucket behind a local dir lists what the bucket holds -- "
      "rows uploaded, the remote checkpoint's path, the upload interval as the beat")
def _():
    import tempfile
    from parquet_checkpoint import FakeS3
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as local_dir:
        remote = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/tkr", flat, archive=remote, local_dir=local_dir,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                    archive_seconds=0.05))
        try:
            s.append(pa.record_batch([pa.array(range(20))], schema=flat))
            def t():
                return sp._tickets.get_ticket(remote, "v2test/tkr") or {}
            wait_for(lambda: t().get("archived_row") == 19, what="uploaded rows in the ticket")
            tk = t()
            assert tk["beat_seconds"] == 0.05 and tk["archive_seconds"] == 0.05, tk
            assert len(tk["unfinished"]) == 1, tk
            u = tk["unfinished"][0]
            want = remote.uri + "streams/v2test/tkr/"
            assert u.startswith(want) and u.endswith(".ckpt"), (u, want)
            key = u[len(remote.uri):]
            assert remote.exists(key), key
        finally:
            s.close()


@test("ticket: a reader calls a writer dead after the ticket's own "
      "stale_after; a ticket without one after the rule for a writer "
      "with no beat, 30 s")
def _():
    import json as _json
    import tempfile
    with tempfile.TemporaryDirectory() as root:
        path = os.path.join(root, "tickets", "v2test", "st.json")
        os.makedirs(os.path.dirname(path))
        with open(path, "w") as f:
            _json.dump({"name": "v2test/st", "host": "127.0.0.1", "feed_port": 1,
                        "ts": time.time() - 3, "stale_after": 1.0}, f)
        a = sp.connect("v2test/st", memory=MemoryOptions(rows=500), input_archive=root)
        wait_for(lambda: a.connection_state().state == "waiting", what="stale by its own stale_after")
        assert "stale after 1 s" in a.connection_state().reason, a.connection_state().reason
        a.close()
        with open(path, "w") as f:
            _json.dump({"name": "v2test/st", "host": "127.0.0.1", "feed_port": 1,
                        "ts": time.time() - 20}, f)
        a = sp.connect("v2test/st", memory=MemoryOptions(rows=500), input_archive=root)
        wait_for(lambda: a.connection_state().state in ("connecting", "reconnecting"),
                 what="a 20 s old ticket without stale_after is live")
        a.close()
        with open(path, "w") as f:
            _json.dump({"name": "v2test/st", "host": "127.0.0.1", "feed_port": 1,
                        "ts": time.time() - 40}, f)
        a = sp.connect("v2test/st", memory=MemoryOptions(rows=500), input_archive=root)
        wait_for(lambda: a.connection_state().state == "waiting",
                 what="a 40 s old ticket without stale_after is stale")
        assert "stale after 30 s" in a.connection_state().reason, a.connection_state().reason
        a.close()
        # the one rule: three beats, at least 30 seconds
        assert sp._tickets.stale_after({}) == parquet_checkpoint.dead_after() == 30.0
        assert parquet_checkpoint.dead_after(5) == 30.0
        assert parquet_checkpoint.dead_after(60) == 180.0


def _catalog_rows(folder, sql="SELECT count(*), min(n), max(n) FROM b.data"):
    c = duckdb.connect()
    c.execute(f"ATTACH 'ducklake:sqlite:{os.path.join(folder, 'catalog.sqlite')}' "
              f"AS b (READ_ONLY)")
    try:
        return c.execute(sql).fetchall()
    finally:
        c.close()


def _catalog_writer_run(root, schema, batches, name="v2test/cat"):
    s = sp.create_stream(name, schema, archive=root,
                                memory=MemoryOptions(rows=500),
                                parquet=ParquetOptions(checkpoint_seconds=0.05))
    for b in batches:
        s.append(pa.record_batch(b, schema=schema))
        s.cut()
    s.close()
    return s


@test("catalog: every finished file is registered and published beside the "
      "files; the ticket carries its ETag; no stray folders")
def _():
    import json as _json
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream("v2test/cat", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        d = os.path.join(root, "streams", "v2test", "cat")
        tpath = os.path.join(root, "tickets", "v2test", "cat.json")
        try:
            for k in range(3):
                s.append(pa.record_batch([pa.array(range(k * 10, k * 10 + 10))],
                                         schema=flat))
                s.cut()
            wait_for(lambda: s._parquet.catalog.files == 3, what="3 files catalogued")
            assert s.archive_state().catalog_error is None
            etag = s._parquet.catalog.etag
            wait_for(lambda: _json.load(open(tpath)).get("catalog_etag") == etag,
                     what="the ticket names the catalog's ETag")
        finally:
            s.close()
        assert _catalog_rows(d) == [(30, 0, 29)]
        # the catalog makes no folder of its own. A finished file's
        # objects stay beside its checkpoint versions, for readers told
        # of them, until the keep time has passed.
        assert [n for n in os.listdir(d) if os.path.isdir(os.path.join(d, n))
                and not n.endswith('.parquet.chunks')] == []


@test("catalog: the reconcile at start registers every finished file the "
      "catalog lacks (a lost catalog is rebuilt from the files)")
def _():
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        _catalog_writer_run(root, flat, [[pa.array(range(0, 10))],
                                         [pa.array(range(10, 25))]])
        d = os.path.join(root, "streams", "v2test", "cat")
        os.remove(os.path.join(d, "catalog.sqlite"))
        s = sp.create_stream("v2test/cat", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            wait_for(lambda: s._parquet.catalog.files == 2, what="rebuilt from the files")
        finally:
            s.close()
        assert _catalog_rows(d) == [(25, 0, 24)]


@test("catalog: a new column is added to the table before its file "
      "registers (older rows read null); a changed type is refused, loudly")
def _():
    with tempfile.TemporaryDirectory() as root:
        one = pa.schema([("n", pa.int64())])
        two = pa.schema([("n", pa.int64()), ("extra", pa.string())])
        _catalog_writer_run(root, one, [[pa.array([1, 2])]])
        _catalog_writer_run(root, two, [[pa.array([3]), pa.array(["x"])]])
        d = os.path.join(root, "streams", "v2test", "cat")
        assert _catalog_rows(d, "SELECT n, extra FROM b.data ORDER BY n") == \
            [(1, None), (2, None), (3, "x")]
        bad = pa.schema([("n", pa.string())])
        s = sp.create_stream("v2test/cat", bad, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                    archive_seconds=60))
        try:
            s.append(pa.record_batch([pa.array(["four"])], schema=bad))
            s.cut()
            wait_for(lambda: s.archive_state().catalog_error is not None,
                     what="the changed type refused")
            assert not s.archive_state().failing, "the files are fine"
        finally:
            s.close()
        assert _catalog_rows(d, "SELECT count(*) FROM b.data") == [(3,)]


@test("catalog: a catalog changed by someone else since this writer's "
      "upload is fetched again and reconciled, never overwritten blind")
def _():
    import shutil
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream("v2test/cat", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        d = os.path.join(root, "streams", "v2test", "cat")
        try:
            s.append(pa.record_batch([pa.array(range(10))], schema=flat))
            s.cut()
            wait_for(lambda: s._parquet.catalog.files == 1, what="first file")
            pub = os.path.join(d, "catalog.sqlite")
            shutil.copyfile(pub, pub + ".x")
            time.sleep(0.01)
            os.replace(pub + ".x", pub)         # someone else's upload: a new ETag
            s.append(pa.record_batch([pa.array(range(10, 20))], schema=flat))
            s.cut()
            wait_for(lambda: s._parquet.catalog.files == 2, what="second file")
            assert s.archive_state().catalog_error is None
        finally:
            s.close()
        assert _catalog_rows(d) == [(20, 0, 19)]


@test("catalog: a dated copy once the interval has passed, only if the "
      "catalog changed since the newest copy; None makes none")
def _():
    import re
    flat = pa.schema([("n", pa.int64())])
    copy_name = re.compile(r"^catalog\.\d{8}-\d{6}\.sqlite$")
    with tempfile.TemporaryDirectory() as root:
        d = os.path.join(root, "streams", "v2test", "copy")
        def copies():
            return sorted(n for n in os.listdir(d) if copy_name.match(n))
        s = sp.create_stream("v2test/copy", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                    archive_seconds=0.1,
                                                    catalog_copy_seconds=1.5))
        try:
            s.append(pa.record_batch([pa.array(range(10))], schema=flat))
            s.cut()
            wait_for(lambda: len(copies()) == 1, what="the first copy")
            s.append(pa.record_batch([pa.array(range(10, 20))], schema=flat))
            s.cut()                             # changed, but within the interval
            wait_for(lambda: s._parquet.catalog.files == 2, what="second file")
            time.sleep(0.3)
            assert len(copies()) == 1, copies()
            wait_for(lambda: len(copies()) == 2, timeout=10.0,
                     what="the changed catalog copied once the interval passed")
            time.sleep(2.0)                     # unchanged since: no third copy
            assert len(copies()) == 2, copies()
        finally:
            s.close()
        c = duckdb.connect()
        c.execute(f"ATTACH 'ducklake:sqlite:{os.path.join(d, copies()[-1])}' AS b (READ_ONLY)")
        assert c.sql("SELECT count(*) FROM b.data").fetchall()[0] == (20,)
    with tempfile.TemporaryDirectory() as root:
        _catalog_writer_run(root, flat, [[pa.array([1])]], name="v2test/nocopy")
        s = sp.create_stream("v2test/nocopy", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                    catalog_copy_seconds=None))
        s.append(pa.record_batch([pa.array([2])], schema=flat))
        s.cut()
        s.close()
        d = os.path.join(root, "streams", "v2test", "nocopy")
        # the first run used the default (a day): one copy; this run none
        assert len([n for n in os.listdir(d) if copy_name.match(n)]) == 1, os.listdir(d)



def _slow_catalog(seconds_per_file):
    """Make every catalog registration take `seconds_per_file` longer
    (a first pass over a full bucket); returns the undo."""
    from streaming_parquet import _catalog
    orig = _catalog.Catalog._register

    def slow(self, cat, path):
        time.sleep(seconds_per_file)
        return orig(self, cat, path)
    _catalog.Catalog._register = slow

    def undo():
        _catalog.Catalog._register = orig
    return undo


@test("catalog: stop() ends a long pass between two files, publishes "
      "nothing, and the next start's reconcile registers every file")
def _():
    import duckdb as _duckdb
    from streaming_parquet import _catalog
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        undo = _slow_catalog(0.0)
        try:
            _catalog_writer_run(root, flat, [[pa.array([k])] for k in range(20)],
                                name="v2test/cstop")
        finally:
            undo()
        d = os.path.join(root, "streams", "v2test", "cstop")
        os.remove(os.path.join(d, _catalog.CATALOG))    # as if never published
        cat = _catalog.Catalog("v2test/cstop", d + "/", 1.0, None)
        undo = _slow_catalog(0.1)                       # 20 files: about 2 s
        try:
            cat.poke()
            wait_for(lambda: cat.progress[0] >= 3, what="the pass under way")
            t0 = time.monotonic()
            cat.stop()
            assert cat.wait(5.0), "a stopped pass did not end"
            assert time.monotonic() - t0 < 1.0, time.monotonic() - t0
        finally:
            undo()
        n, total = cat.progress
        assert total == 20 and 3 <= n < 20, cat.progress
        assert cat.error is None, cat.error
        assert not os.path.exists(os.path.join(d, _catalog.CATALOG)), \
            "a stopped pass published"
        # the next start: a fresh catalog reconciles all 20
        cat2 = _catalog.Catalog("v2test/cstop", d + "/", 1.0, None)
        cat2.poke()
        assert cat2.wait(30.0) and cat2.error is None, cat2.error
        c = _duckdb.connect()
        c.execute(f"ATTACH 'ducklake:sqlite:{os.path.join(d, _catalog.CATALOG)}' "
                  f"AS b (READ_ONLY)")
        assert c.sql("SELECT count(*) FROM b.data").fetchall()[0] == (20,)


@test("catalog: a SQLite file DuckDB attaches as DuckLake 1.0; the writer "
      "leaves no other file; a folder with a catalog of the earlier kind "
      "gets a new one from its files, and the earlier one stays as it is")
def _():
    import sqlite3
    from streaming_parquet import _catalog
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        _catalog_writer_run(root, flat, [[pa.array(range(0, 10))],
                                         [pa.array(range(10, 25))]],
                            name="v2test/lite", )
        d = os.path.join(root, "streams", "v2test", "lite")
        pub = os.path.join(d, _catalog.CATALOG)
        db = sqlite3.connect(pub)
        assert db.execute("select value from ducklake_metadata where key = "
                          "'version'").fetchall() == [("1.0",)]
        runs = db.execute("select run, first_row from sp_file order by "
                          "first_row").fetchall()
        db.close()
        assert [r[1] for r in runs] == [0, 10], runs
        assert runs[0][0] and runs[0][0] == runs[1][0], runs
        assert sorted(n for n in os.listdir(d) if n.startswith("catalog")
                      and "." + n.split(".")[1] != ".sqlite"
                      and not n.endswith(".sqlite")) == [], os.listdir(d)
        # as a writer of the earlier library left the folder
        os.remove(pub)
        old = os.path.join(d, "catalog.ducklake")
        with open(old, "wb") as f:
            f.write(b"an earlier catalog")
        cat = _catalog.Catalog("v2test/lite", d + "/", 1.0, None)
        cat.poke()
        assert cat.wait(10.0) and cat.error is None, cat.error
        assert cat.files == 2, cat.files
        assert _catalog_rows(d) == [(25, 0, 24)]
        assert open(old, "rb").read() == b"an earlier catalog"
        # a second writer's pass with nothing new publishes nothing
        etag = cat.etag
        cat2 = _catalog.Catalog("v2test/lite", d + "/", 1.0, None)
        cat2.poke()
        assert cat2.wait(10.0) and cat2.error is None, cat2.error
        assert cat2.etag == etag, (cat2.etag, etag)


@test("catalog: two streams' passes run at the same time")
def _():
    from streaming_parquet import _catalog
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        cats = []
        for name in ("v2test/par1", "v2test/par2"):
            _catalog_writer_run(root, flat, [[pa.array([k])] for k in range(5)],
                                name=name)
            d = os.path.join(root, "streams", *name.split("/"))
            os.remove(os.path.join(d, _catalog.CATALOG))
            cats.append(_catalog.Catalog(name, d + "/", 1.0, None))
        undo = _slow_catalog(0.3)                       # 5 files: 1.5 s a pass
        try:
            t0 = time.monotonic()
            for cat in cats:
                cat.poke()
            for cat in cats:
                assert cat.wait(10.0) and cat.error is None, cat.error
            took = time.monotonic() - t0
        finally:
            undo()
        assert all(cat.files == 5 for cat in cats), [c.files for c in cats]
        assert took < 2.5, f"{took:.1f} s: the passes waited on each other"


@test("catalog: a stream's close shows the pass's progress, stops it "
      "between two files, and returns within seconds")
def _():
    import contextlib
    import io as _io
    from streaming_parquet import _catalog
    _d = sys.modules["streaming_parquet._diag"]     # the module, not the logger
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        undo = _slow_catalog(0.0)
        try:
            _catalog_writer_run(root, flat, [[pa.array([k])] for k in range(40)],
                                name="v2test/cclose")
        finally:
            undo()
        d = os.path.join(root, "streams", "v2test", "cclose")
        os.remove(os.path.join(d, _catalog.CATALOG))    # a backlog of 40
        undo = _slow_catalog(0.25)                      # 40 files: about 10 s
        try:
            with _LogLines() as lines:
                s = sp.create_stream("v2test/cclose", flat, archive=root,
                                            memory=MemoryOptions(rows=500),
                                            parquet=ParquetOptions(checkpoint_seconds=0.05))
                wait_for(lambda: s._parquet.catalog.progress[0] >= 2,
                         what="the start's reconcile under way")
                t0 = time.monotonic()
                s.close()
                took = time.monotonic() - t0
        finally:
            undo()
        out = "\n".join(text for _level, text in lines)
        assert took < 8.0, took
        assert "catalog pass running," in out, out
        assert "stopping the catalog pass after its current file" in out, out
        assert "catalog pass stopped by close after" in out, out


@test("close: a slow last upload is named on the console, with its size, "
      "and a timeout says the file is safe in the local dir")
def _():
    import contextlib
    import io as _io
    from parquet_checkpoint import FakeS3
    _d = sys.modules["streaming_parquet._diag"]
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as local_dir:
        remote = FakeS3(part_min=4096)
        s = sp.create_stream("v2test/slowup", flat, archive=remote, local_dir=local_dir,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                    archive_seconds=0.05))
        s.append(pa.record_batch([pa.array(range(100))], schema=flat))
        wait_for(lambda: s.archive_state() is not None and
                 sp._tickets.get_ticket(remote, "v2test/slowup") is not None,
                 what="first upload")
        put = remote.put

        def slow_put(name, data):
            if name.endswith(".ckpt"):
                time.sleep(5.0)              # the last checkpoint, slowly
            return put(name, data)
        s.append(pa.record_batch([pa.array(range(100, 200))], schema=flat))
        try:
            with _LogLines() as lines:
                remote.put = slow_put
                s.close()
        finally:
            remote.put = put
        out = "\n".join(text for _level, text in lines)
        assert "close: uploading checkpoint" in out and " MB), " in out, out
        assert "the file is complete in the local dir" in out, out
        assert "the next start archives it" in out, out


@test("parquet_checkpoint extension: a connection opened without "
      "allow_unsigned_extensions is refused, naming the line that opens one")
def _():
    from streaming_parquet import _extension
    try:
        _extension.load(duckdb.connect(), "duckdb_all('v2test/ext')")
        raise AssertionError("a plain connection loaded the unsigned extension")
    except RuntimeError as e:
        assert "duckdb_all('v2test/ext')" in str(e), e
        assert 'duckdb.connect(config={"allow_unsigned_extensions": "true"})' in str(e), e


@test("parquet_checkpoint extension: with no build in the checkout, load "
      "names the install command; install takes the release's file for "
      "this DuckDB and platform, checks its SHA-256 and that DuckDB loads "
      "it, and load then finds it; a wrong sum or a missing platform "
      "installs nothing")
def _():
    import hashlib
    import shutil
    import tempfile
    from streaming_parquet import _extension
    built = _extension.find()
    assert built, "this test needs the extension on this machine"
    saved = (_extension.PATH, _extension.INSTALLED)
    with tempfile.TemporaryDirectory() as root:
        try:
            _extension.PATH = os.path.join(root, "no-build")
            _extension.INSTALLED = os.path.join(root, "installed")
            name = f"parquet_checkpoint.{_extension.platform()}.duckdb_extension"
            release = os.path.join(root, "releases",
                                   f"parquet_checkpoint-duckdb-v{duckdb.__version__}")
            os.makedirs(release)
            shutil.copyfile(built, os.path.join(release, name))
            with open(built, "rb") as f:
                right = hashlib.sha256(f.read()).hexdigest()

            def sums(text):
                with open(os.path.join(release, "SHA256SUMS"), "w") as f:
                    f.write(text)

            def unsigned():
                return duckdb.connect(config={"allow_unsigned_extensions": "true"})

            releases = "file://" + os.path.join(root, "releases")
            assert _extension.find() is None
            try:
                _extension.load(unsigned(), "test")
                raise AssertionError("loaded an extension that is not there")
            except RuntimeError as e:
                assert "python3 -m streaming_parquet.install_extension" in str(e), e
            for text, said in ((f"{'0' * 64}  {name}\n", "SHA256SUMS says"),
                               (f"{right}  parquet_checkpoint.other_arch.duckdb_extension\n",
                                "has no build for")):
                sums(text)
                try:
                    _extension.install(releases)
                    raise AssertionError(f"installed with {text!r}")
                except RuntimeError as e:
                    assert said in str(e), e
                assert _extension.find() is None, "a refused install left a file"
                assert not os.path.isdir(_extension.INSTALLED) or not [
                    f for _d, _s, fs in os.walk(_extension.INSTALLED) for f in fs]
            sums(f"{right}  {name}\n")
            path = _extension.install(releases)
            assert path == _extension.installed_path() == _extension.find(), path
            con = unsigned()
            _extension.load(con, "test")
            assert con.execute("SELECT loaded FROM duckdb_extensions() WHERE "
                               "extension_name = 'parquet_checkpoint'").fetchall() == [(True,)]
            con.close()
        finally:
            _extension.PATH, _extension.INSTALLED = saved


@test("parquet_checkpoint extension: DuckDB reads the ticket's unfinished "
      "file, by its newest version's path, every archived row; an older kept "
      "version still reads its own rows (directory archive)")
def _():
    import json as _json
    import tempfile
    from streaming_parquet import _extension
    flat = pa.schema([("n", pa.int64()), ("s", pa.string())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "ext.json")
        def ticket():
            try:
                with open(tpath) as f:
                    return _json.load(f)
            except (FileNotFoundError, ValueError):
                return None
        s = sp.create_stream("v2test/ext", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
            _extension.load(con, "test")
            _extension.load(con, "test")        # a second load is a no-op
            con.sql("SELECT 1").fetchall()      # load leaves no unread result
            def rows(n):
                return pa.record_batch([pa.array(range(n, n + 40)),
                                        pa.array([f"r{i}" for i in range(n, n + 40)])],
                                       schema=flat)
            s.append(rows(0))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 39,
                     what="ticket archived_row 39")
            u = ticket()["unfinished"][0]
            got = con.sql(f"SELECT count(*), sum(n), max(s) FROM "
                          f"read_parquet('pqc://{u}') WHERE n >= 10").fetchall()[0]
            assert got == (30, sum(range(10, 40)), "r39"), got
            s.append(rows(40))                  # the same file grows
            wait_for(lambda: (ticket() or {}).get("archived_row") == 79,
                     what="ticket archived_row 79")
            u2 = ticket()["unfinished"][0]
            same = parquet_checkpoint.parse_ckpt_object
            assert u2 != u and same(os.path.basename(u2))[0] == \
                same(os.path.basename(u))[0], (u, u2)   # a newer version
            got = con.sql(f"SELECT count(*), max(n) FROM "
                          f"read_parquet('pqc://{u2}')").fetchall()[0]
            assert got == (80, 79), got
            if os.path.exists(u):               # kept: superseded under 10 minutes
                got = con.sql(f"SELECT count(*), max(n) FROM "
                              f"read_parquet('pqc://{u}')").fetchall()[0]
                assert got == (40, 39), got
        finally:
            s.close()


@test("a message of the live feed: a damaged one, a shortened one and one "
      "of another version are refused, in words")
def _():
    from arrow_ring import _feed
    message = bytearray(_feed.request("v2test/x", 5, ["a", "b"]))
    h = _feed.header(message)
    assert (h.kind, h.row, h.body_bytes) == (_feed.REQUEST, 5, len(message) - _feed.HEADER_BYTES), h
    q = _feed.Request(message, len(message))
    assert (q.name, q.first_row, q.columns) == ("v2test/x", 5, ["a", "b"])
    q.close()
    for change, want in ((lambda m: m.__setitem__(len(m) - 1, m[-1] ^ 1), "CRC"),
                         (lambda m: m.__setitem__(0, 0x58), "live feed"),
                         (lambda m: m.__setitem__(4, 9), "version")):
        bad = bytearray(message)
        change(bad)
        try:
            _feed.Request(bad, len(bad))
            raise AssertionError(f"a message that should say {want!r} was read")
        except RuntimeError as e:
            assert want in str(e), e
    try:
        _feed.header(bytes(message[:10]))
        raise AssertionError("ten bytes were read as a header")
    except RuntimeError as e:
        assert "fewer bytes than a header" in str(e), e
    # a message with no rows is checked as one with rows is
    import arrow_ring
    w = arrow_ring.Ring(pa.schema([("n", pa.int64())]), 8)
    q = _feed.Request(_feed.request("v2test/x"), len(_feed.request("v2test/x")))
    f = _feed.Feed(w, q)
    quiet, rows = f.next(7)
    assert rows == 0 and _feed.header(quiet).revision == 7
    quiet = bytearray(quiet)
    r = arrow_ring.Ring(pa.schema([("n", pa.int64())]), 8)
    r.apply_feed(quiet, len(quiet))
    quiet[24] ^= 1                              # its revision
    try:
        r.apply_feed(quiet, len(quiet))
        raise AssertionError("a damaged message with no rows was taken")
    except RuntimeError as e:
        assert "CRC" in str(e), e
    f.close()
    q.close()


@test("ticket revision: each ticket write raises it; a live reader learns of "
      "a new ticket at once, even with no new rows (a message with none)")
def _():
    import json as _json
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "rev.json")

        def ticket():
            try:
                with open(tpath) as f:
                    return _json.load(f)
            except (FileNotFoundError, ValueError):
                return None
        s = sp.create_stream("v2test/rev", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            wait_for(lambda: (ticket() or {}).get("revision", 0) >= 1,
                     what="the first ticket")
            a = sp.connect(ticket=s._ticket, memory=MemoryOptions(rows=500))
            s.append(pa.record_batch([pa.array(range(10))], schema=flat))
            wait_for(lambda: a._feeder.ticket_revision is not None,
                     what="a revision on the connection")
            wait_for(lambda: (ticket() or {}).get("archived_row") == 9,
                     what="the rows archived")
            r1 = ticket()["revision"]
            wait_for(lambda: a._feeder.ticket_revision == r1,
                     what="the reader at the ticket's revision")
            s.cut()                      # no new rows: the file finishes
            got = a._feeder.wait_ticket_revision(r1, 8.0)
            assert got is not None and got > r1, (got, r1)
            assert ticket()["revision"] >= got, (ticket(), got)
        finally:
            s.close()


@test("a finished file stays in the ticket until the catalog lists it; its "
      "checkpoints are deleted only after the ticket drops it")
def _():
    import json as _json
    from streaming_parquet import _catalog
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "seqb.json")
        d = os.path.join(root, "streams", "v2test", "seqb")

        def ticket():
            try:
                with open(tpath) as f:
                    return _json.load(f)
            except (FileNotFoundError, ValueError):
                return None
        undo = _slow_catalog(1.5)        # the catalog pass takes 1.5 s a file
        s = sp.create_stream("v2test/seqb", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        s._parquet.superseded_keep_s = 0.5  # 10 minutes in service
        try:
            s.append(pa.record_batch([pa.array(range(20))], schema=flat))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 19,
                     what="rows archived")
            u = ticket()["unfinished"][0]
            final = parquet_checkpoint.parse_ckpt_object(os.path.basename(u))[0]
            s.cut()
            wait_for(lambda: os.path.exists(os.path.join(d, final)),
                     what="the final file assembled")
            # assembled, not yet in the catalog: still listed, still readable
            t = ticket()
            listed = [x for x in t["unfinished"]
                      if os.path.basename(x).startswith(final + ".")]
            assert listed, t
            assert os.path.exists(listed[0]), listed
            # once the catalog lists it: dropped from the ticket, then deleted
            wait_for(lambda: not [x for x in (ticket() or {}).get("unfinished", [])
                                  if os.path.basename(x).startswith(final + ".")],
                     timeout=20.0, what="the ticket dropping the file")
            # dropped: superseded; a later upload step deletes them once
            # they have been superseded long enough
            assert parquet_checkpoint.ckpt_versions(
                parquet_checkpoint.DirSink(d), final), "deleted too early"
            time.sleep(0.6)
            s.append(pa.record_batch([pa.array([20])], schema=flat))
            wait_for(lambda: not parquet_checkpoint.ckpt_versions(
                parquet_checkpoint.DirSink(d), final),
                what="its checkpoints deleted")
            assert ticket()["catalog_etag"] is not None
            c = duckdb.connect()
            c.execute(f"ATTACH 'ducklake:sqlite:{os.path.join(d, _catalog.CATALOG)}' "
                      f"AS b (READ_ONLY)")
            assert c.sql("SELECT count(*) FROM b.data").fetchall()[0] == (20,)
        finally:
            s.close()
            undo()


@test("a restart that finds a finished file beside its kept checkpoints "
      "clears them once the catalog lists the file")
def _():
    from streaming_parquet import _catalog
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        d = os.path.join(root, "streams", "v2test", "kept")
        os.makedirs(d)
        sink = parquet_checkpoint.DirSink(d)
        w = parquet_checkpoint.CheckpointWriter("20260101-000000.parquet", flat,
                                                sink=sink)
        w.write_table(pa.table({"n": list(range(7))}, schema=flat))
        w.close(keep_checkpoints=True)   # finished; checkpoints kept, then a crash
        assert sink.exists("20260101-000000.parquet")
        assert parquet_checkpoint.ckpt_versions(sink, "20260101-000000.parquet")
        s = sp.create_stream("v2test/kept", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=0.05))
        s._parquet.superseded_keep_s = 0.5  # 10 minutes in service
        try:
            time.sleep(0.6)
            s.append(pa.record_batch([pa.array([7])], schema=flat))  # an upload step
            wait_for(lambda: not parquet_checkpoint.ckpt_versions(
                sink, "20260101-000000.parquet"), what="the kept checkpoints cleared")
            c = duckdb.connect()
            c.execute(f"ATTACH 'ducklake:sqlite:{os.path.join(d, _catalog.CATALOG)}' "
                      f"AS b (READ_ONLY)")
            assert c.sql("SELECT count(*) FROM b.data").fetchall()[0] == (7,)
        finally:
            s.close()


@test("archive view without a live connection: follows the ticket on the "
      "schedule its write time and beat give; exact across a cut")
def _():
    from streaming_parquet._views import ArchiveView, TicketSource
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        # a 1 s beat: the reader polls about every 2 s
        s = sp.create_stream("v2test/poll", flat, archive=root,
                                    memory=MemoryOptions(rows=500),
                                    parquet=ParquetOptions(checkpoint_seconds=1.0))
        try:
            s.append(pa.record_batch([pa.array(range(30))], schema=flat))
            wait_for(lambda: (sp._tickets.get_ticket(root, "v2test/poll")
                              or {}).get("archived_row") == 29, timeout=15.0,
                     what="rows archived")
            con = view_con()
            v = ArchiveView(con, TicketSource("v2test/poll", root), "sp_poll",
                          flat, with_memory=False)       # no revisions: polls
            q = f"SELECT count(*), count(DISTINCT n), max(n) FROM {v.name}"
            assert con.sql(q).fetchall()[0] == (30, 30, 29)
            s.cut()
            s.append(pa.record_batch([pa.array(range(30, 45))], schema=flat))
            wait_for(lambda: con.sql(q).fetchall()[0] == (45, 45, 44),
                     timeout=15.0, what="the polled view at 45 rows")
            v.close()
        finally:
            s.close()


@test("a process that exits with archive views open exits cleanly (views "
      "close before the interpreter stops their threads)")
def _():
    import subprocess as _sp
    code = """
import os, sys, tempfile, time
sys.path.insert(0, %r)
import duckdb, pyarrow as pa
import streaming_parquet as sp
from streaming_parquet import MemoryOptions, ParquetOptions
flat = pa.schema([("n", pa.int64())])
root = tempfile.mkdtemp()
s = sp.create_stream("x/exit", flat, archive=root, memory=MemoryOptions(rows=500),
                     parquet=ParquetOptions(checkpoint_seconds=0.05))
s.append(pa.record_batch([pa.array(range(10))], schema=flat))
time.sleep(0.5)
con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
v = s.duckdb_all(con)
print(con.sql(f"SELECT count(*) FROM {v.name}").fetchall()[0][0], flush=True)
s.close()
""" % os.path.join(REPO, "src", "python")
    r = _sp.run([sys.executable, '-c', code], capture_output=True, text=True,
                timeout=60)
    assert r.returncode == 0 and r.stdout.strip() == "10", (r.returncode,
                                                           r.stdout, r.stderr[-800:])

print("\n--- views and the ring ---")

@test("the seam: the oldest row boundary the archive has that is above the "
      "ring's oldest quarter")
def _():
    from streaming_parquet import _core

    def choose_seam(archived_row, files, window):
        return _core.view_seam(
            {"archived_row": archived_row,
             "files": [dict(f, checkpoint=f"d/{k}.parquet.000001.ckpt")
                       for k, f in enumerate(files)]}, window)
    one = [{"first_row": 500, "final_rows": 250, "rows": 480}]
    full = (600, 999, 400)               # a full ring: rows 600 to 999
    # above the oldest quarter: row 700 and up
    assert choose_seam(990, one, None) == (990, False, None), "no ring"
    assert choose_seam(990, one, (0, -1, 400)) == (990, True, None), "empty ring"
    # the end of the file's finished row groups, row 749
    assert choose_seam(990, one, full) == (749, True, None)
    # that boundary inside the oldest quarter: the next one is archived_row
    low = [{"first_row": 500, "final_rows": 150, "rows": 480}]
    assert choose_seam(990, low, full) == (990, True, None)
    # two files: the older file's finished rows end at 749, the newer
    # file begins at 800; the oldest boundary above the quarter wins
    two = one + [{"first_row": 800, "final_rows": 0, "rows": 190}]
    assert choose_seam(990, two, full) == (749, True, None)
    assert choose_seam(990, low + [two[1]], full) == (799, True, None)
    # the archive far behind: only archived_row is left, inside the quarter
    assert choose_seam(650, [], full) == (650, True, 'tight')
    # the ring begins after the archive ends: full = too short, else late
    assert choose_seam(500, [], full) == (500, False, 'short')
    assert choose_seam(500, [], (600, 700, 400)) == (500, False, 'late')
    # a ring that is not full has its free rows as time too: the whole
    # unfinished file comes from the ring, nothing of it from the archive
    young = [{"first_row": 0, "final_rows": 0, "rows": 90}]
    assert choose_seam(90, young, (0, 100, 400)) == (-1, True, None)
    # a file whose place on the row numbers is not known: archived_row only
    old = [{"first_row": None, "final_rows": None, "rows": None}]
    assert choose_seam(990, old, full) == (990, True, None)
    assert _core.view_seam(None, full) == (-1, False, 'short'), "no ticket"
    # a scan for a view of the ring alone: above the oldest quarter of a
    # full ring, at the oldest row of a ring that holds less
    assert _core.view_scan_start(full) == 700
    assert _core.view_scan_start((600, 949, 400)) == 650
    assert _core.view_scan_start((600, 700, 400)) == 600
    assert _core.view_scan_start((0, -1, 400)) == 0
    assert _core.view_scan_start(None) == 0


@test("the ticket says where each unfinished file is: its first row, the "
      "rows of its finished row groups, its rows")
def _():
    import json as _json
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        tpath = os.path.join(root, "tickets", "v2test", "tfiles.json")

        def ticket():
            try:
                with open(tpath) as f:
                    return _json.load(f)
            except (FileNotFoundError, ValueError):
                return None
        s = sp.create_stream("v2test/tfiles", flat, archive=root,
                             memory=MemoryOptions(rows=400),
                             parquet=ParquetOptions(checkpoint_seconds=0.05,
                                             row_group_rows=200))
        try:
            # ten rows at a time: a row group ends at exactly 200 rows (one
            # append of 250 would be written as one row group of 250)
            for k in range(0, 250, 10):
                s.append(pa.record_batch([pa.array(range(k, k + 10))],
                                         schema=flat))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 249,
                     what="250 rows archived")
            t = ticket()
            assert t["keep_seconds"] == parquet_checkpoint.SUPERSEDED_KEEP_S, t
            assert t["files"] == [{"checkpoint": t["unfinished"][0],
                                   "first_row": 0, "final_rows": 200,
                                   "rows": 250}], t
            s.cut()
            s.append(pa.record_batch([pa.array(range(250, 260))], schema=flat))
            wait_for(lambda: (ticket() or {}).get("archived_row") == 259
                     and [f["first_row"] for f in ticket()["files"]][-1:] == [250],
                     what="the next file in the ticket, from row 250")
            last = ticket()["files"][-1]
            assert (last["final_rows"], last["rows"]) == (0, 10), last
        finally:
            s.close()


@test("the all view takes from the ring what the ring holds: its seam moves "
      "with the row group, not with the ticket, and every row is there once "
      "while it moves")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/ringseam", flat, archive=tmp,
                             memory=MemoryOptions(rows=400),
                             parquet=ParquetOptions(checkpoint_seconds=0.05,
                                             row_group_rows=200))
        try:
            con = view_con()
            v = s.duckdb_all(con)
            first_revision = s.ticket_revision
            seams = set()
            written = 0
            for _ in range(150):         # 1,500 rows: 7 row groups and a half
                s.append(pa.record_batch(
                    [pa.array(range(written, written + 10))], schema=flat))
                written += 10
                time.sleep(0.02)
                cnt, dst, lo, hi = con.sql(
                    f"SELECT count(*), count(DISTINCT n), min(n), max(n) "
                    f"FROM {v.name}").fetchall()[0]
                assert (cnt, dst, lo, hi) == (written, written, 0, written - 1), \
                    (cnt, dst, lo, hi, written, v.seam)
                seams.add(v.seam)
            tickets = s.ticket_revision - first_revision
            assert tickets >= 30, f"only {tickets} tickets: the test is too quick"
            # a seam is the row before a file or the end of a row group,
            # never a row a checkpoint added in the middle of one
            assert all((x + 1) % 200 == 0 for x in seams), sorted(seams)
            assert v.rebuilds <= tickets // 3, (
                f"{v.rebuilds} view texts for {tickets} tickets")
            assert v.ring_note is None, v.ring_note
            v.close()
        finally:
            s.close()


@test("a query that reaches the ring after its rows are gone fails and "
      "says so; it does not answer with rows missing")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/ringgone", flat, archive=tmp,
                             memory=MemoryOptions(rows=400),
                             parquet=ParquetOptions(checkpoint_seconds=0.05,
                                             row_group_rows=200))
        try:
            con = view_con()
            # 650 rows, ten at a time: three row groups of 200 and 50 rows
            for k in range(0, 650, 10):
                s.append(pa.record_batch([pa.array(range(k, k + 10))],
                                         schema=flat))
                time.sleep(0.01)         # a writer the archive keeps up with
            v = s.duckdb_all(con)
            wait_for(lambda: v.seam == 599,
                     what="the seam at the end of the third row group")
            assert con.sql(f"SELECT count(*) FROM {v.name}").fetchall()[0][0] == 650
            # a query's scan of the ring begins at the row after the seam,
            # not at the ring's oldest row (250): it does not hold the
            # rows the writer reuses next
            assert s.memory_state().rows == 400
            assert con.sql(f'SELECT min(_seq), min(_first), count(*) '
                           f'FROM "{v._mem_name}"').fetchall()[0] == (600, 600, 50)
            # the view's text stays as it is (as for a query that began
            # now) while the stream writes more than the ring holds
            with v._lock:
                for k in range(650, 1150, 10):
                    s.append(pa.record_batch([pa.array(range(k, k + 10))],
                                             schema=flat))
                    time.sleep(0.01)
                assert s.memory_state().rows == 400
                try:
                    got = con.sql(f"SELECT count(*) FROM {v.name}").fetchall()
                    raise AssertionError(f"the query answered {got}")
                except duckdb.Error as e:
                    assert ("this query needs row 600 from the ring, and its "
                            "scan of the ring begins at row 750") in str(e), e
                    assert "MemoryOptions(rows" in str(e), e
            # the view follows again, and every row is there

            def counts():
                try:
                    return con.sql(f"SELECT count(*), count(DISTINCT n) "
                                   f"FROM {v.name}").fetchall()[0]
                except duckdb.Error:
                    return None          # the text of before, for a moment
            wait_for(lambda: counts() == (1150, 1150),
                     what="the view current again")
            v.close()
        finally:
            s.close()


@test("duckdb_live on a full ring: a scan begins above the oldest quarter, "
      "and the writer writes while a scan holds its chunk")
def _():
    from streaming_parquet._views import _LiveMemory, _MemoryProxy, live_first_row
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    s = sp.create_stream("v2test/livemargin", flat, memory=MemoryOptions(rows=400))
    try:
        con = view_con()
        nxt = [0]

        def write(rows):
            for _ in range(rows):
                row = s.get_mutable_row()
                row.n = nxt[0]
                s.commit()
                nxt[0] += 1
        write(250)
        plain = s.duckdb_live(con, name="margin_plain")
        ids = s.duckdb_live(con, name="margin_ids", row_ids=True)
        # a ring that holds less than three quarters: every row
        for v in (plain, ids):
            got = con.sql(f"SELECT count(*), min(n), max(n) FROM {v.name}").fetchall()[0]
            assert got == (250, 0, 249), (v.name, got)
        write(750)                       # full: rows 600 to 999
        assert s.memory_state().rows == 400
        for v in (plain, ids):
            got = con.sql(f"SELECT count(*), min(n), max(n) FROM {v.name}").fetchall()[0]
            assert got == (300, 700, 999), (v.name, got)
        d = s._data
        sources = (_LiveMemory(lambda: d),
                   _MemoryProxy(d.iter_chunks, d.schema,
                                first_row=lambda: live_first_row(d)))
        for source in sources:
            # a scan with its first chunk in hand, as a query holds it
            reader = pa.RecordBatchReader.from_stream(source)
            batch = reader.read_next_batch()
            held = nxt[0] - 300          # the first row the chunk holds
            assert batch.column("n")[0].as_py() == held, (
                batch.column("n")[0].as_py(), held)
            write(100)                   # the oldest quarter: the writer has it
            try:
                s.get_mutable_row()
                raise AssertionError("the writer took a row the scan holds")
            except PinStalledError as e:
                assert f"a pin on [{held}, {held + 300})" in str(e), e
            del batch, reader            # the scan ends: its pin goes
            write(1)
        for v in (plain, ids):
            v.close()
    finally:
        s.close()


@test("a ring too short for the archive's lag: the view says so, and names "
      "the setting")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/ringshort", flat, archive=tmp,
                             memory=MemoryOptions(rows=400),
                             parquet=ParquetOptions(checkpoint_seconds=0.05,
                                             row_group_rows=200))
        try:
            con = view_con()
            for k in range(0, 650, 10):
                s.append(pa.record_batch([pa.array(range(k, k + 10))],
                                         schema=flat))
                time.sleep(0.01)         # a writer the archive keeps up with
            v = s.duckdb_all(con)
            wait_for(lambda: v.seam == 599,
                     what="the seam at the end of the third row group")
            assert v.ring_note is None, v.ring_note
            v.close()
        finally:
            s.close()
    # the rule, with a ring that begins 190 rows after the archive ends
    from streaming_parquet import _core
    rules = _core.View("sp_x", "v2test/ringshort", "__mem", "__empty")
    t = {"name": "v2test/ringshort", "run": "r1", "revision": 3,
         "ts": 1000.0, "stale_after": 45.0, "archived_row": 10, "files": []}

    def look(window):
        rules.plan(t, [], "r1", window, 30.0, 600.0)
        return rules.messages()
    _core.test_set_clock(1001.0, 5.0)
    said = look((200, 599, 400))
    assert "too short for the archive's lag of 589 rows" in rules.ring_note, rules.ring_note
    assert "MemoryOptions(rows=786)" in rules.ring_note, rules.ring_note
    assert [lv for lv, _ in said] == [_core.LOG_WARNING] and \
        said[0][1] == f"[v2test/ringshort] view sp_x: {rules.ring_note}", said
    assert look((200, 599, 400)) == [], "said once"
    said = look((0, 20, 400))
    assert rules.ring_note is None and [lv for lv, _ in said] == [_core.LOG_INFO] \
        and "the ring is in use again" in said[0][1], said
    _core.test_system_clock()


@test("row_ids=True: sp_run_start_time and sp_run_row_number name every "
      "row once, across two runs, finished files, the unfinished file and "
      "memory; the same from the writer and a reader, in all three views; "
      "off by default")
def _():
    from datetime import datetime, timezone
    flat = pa.schema([("n", pa.int64())])

    def started(run):
        return datetime.strptime(run, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
            tzinfo=timezone.utc)
    with tempfile.TemporaryDirectory() as root:
        # run 1: three finished files; n = the row number
        s = _catalog_writer_run(root, flat, [[pa.array(range(k * 10, k * 10 + 10))]
                                             for k in range(3)], name="v2test/rid")
        run1 = s._run
        # run 2: two finished files, then rows in the unfinished file
        # and in memory; n = 1000 + the row number
        s = sp.create_stream("v2test/rid", flat, archive=root,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=0.05))
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        views = []
        try:
            run2 = s._run
            assert run1 != run2
            for k in range(2):
                s.append(pa.record_batch(
                    [pa.array(range(1000 + k * 10, 1010 + k * 10))], schema=flat))
                s.cut()
            wait_for(lambda: s._parquet.catalog.files == 5, what="5 files listed")
            for k in range(3):
                s.append(pa.record_batch(
                    [pa.array(range(1020 + k * 5, 1025 + k * 5))], schema=flat))
                time.sleep(0.2)
            a = sp.connect("v2test/rid", input_archive=root,
                           memory=MemoryOptions(rows=500))
            wait_for(lambda: a.connection_state().state == "streaming" and a.newest_row() is not None
                     and a.newest_row().n == 1034, what="the reader has every row")

            def check(view, rows, runs):
                got = con.sql(
                    f"SELECT sp_run_start_time, count(*), "
                    f"count(DISTINCT sp_run_row_number), min(sp_run_row_number), "
                    f"max(sp_run_row_number), min(n - sp_run_row_number), "
                    f"max(n - sp_run_row_number) FROM {view.name} "
                    f"GROUP BY 1 ORDER BY 1").fetchall()
                assert got == [(started(r), c, c, lo, lo + c - 1, off, off)
                               for r, c, lo, off in runs], (view.name, got)
                types = dict((r[0], r[1]) for r in con.sql(
                    f"DESCRIBE SELECT * FROM {view.name}").fetchall())
                assert types["sp_run_start_time"] == "TIMESTAMP WITH TIME ZONE", types
                assert types["sp_run_row_number"] == "BIGINT", types
                assert list(types)[0] == "n" and len(types) == 3, types
                assert con.sql(f"SELECT count(*) FROM {view.name}").fetchall() \
                    == [(rows,)]

            for who, tag in ((s, "w"), (a, "r")):
                both = [(run1, 30, 0, 0), (run2, 35, 0, 1000)]
                v = who.duckdb_all(con, name=f"all_{tag}", row_ids=True)
                views.append(v)
                wait_for(lambda: con.sql(f"SELECT count(*) FROM all_{tag}"
                                         ).fetchall() == [(65,)],
                         what="every row in the view")
                check(v, 65, both)
                v = who.duckdb_archive(con, name=f"arch_{tag}", row_ids=True)
                views.append(v)
                wait_for(lambda: con.sql(f"SELECT count(*) FROM arch_{tag}"
                                         ).fetchall() == [(65,)],
                         what="every row in the archive")
                check(v, 65, both)
                v = who.duckdb_live(con, name=f"live_{tag}", row_ids=True)
                views.append(v)
                check(v, 35, [(run2, 35, 0, 1000)])
            # one row, by its id
            assert con.sql(
                "SELECT n FROM all_r WHERE sp_run_row_number = 7 ORDER BY "
                "sp_run_start_time").fetchall() == [(7,), (1007,)]
            # a stream with a column of one of the two names is refused
            clash = pa.schema([("n", pa.int64()), ("sp_run_row_number", pa.int64())])
            c = sp.create_stream("v2test/ridclash", clash, archive=root,
                                 memory=MemoryOptions(rows=100))
            try:
                for make in (c.duckdb_live, c.duckdb_all):
                    try:
                        make(con, name="clash", row_ids=True)
                        raise AssertionError("row ids on a clashing column")
                    except ValueError as e:
                        assert "has a column named sp_run_row_number already" \
                            in str(e), e
                c.duckdb_live(con, name="clash").close()     # fine without
            finally:
                c.close()
            # off by default: the stream's columns alone
            for make in (a.duckdb_all, a.duckdb_archive, a.duckdb_live):
                v = make(con, name="plain")
                try:
                    assert [r[0] for r in con.sql(
                        "DESCRIBE SELECT * FROM plain").fetchall()] == ["n"]
                finally:
                    v.close()
        finally:
            for v in views:
                v.close()
            try:
                a.close()
            except NameError:
                pass
            con.close()
            s.close()


@test("a view never reads a finished file's rows twice: the ticket "
      "names a catalog version only together with dropping the files "
      "that version lists")
def _():
    import json as _json
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        s = sp.create_stream("v2test/twice", flat, archive=root,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=0.05))
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        a = w = r = None
        try:
            s.append(pa.record_batch([pa.array(range(10))], schema=flat))
            s.cut()
            cat = s._parquet.catalog
            wait_for(lambda: cat.files == 1, what="the first file listed")
            a = sp.connect("v2test/twice", input_archive=root,
                           memory=MemoryOptions(rows=500))
            w = s.duckdb_all(con, name="tw_w")
            r = a.duckdb_archive(con, name="tw_r")
            # hold the moment after the catalog is published and before
            # the writer hears of it
            real, held = cat.on_listed, []

            def slow(names):
                held.append(cat.etag)
                time.sleep(1.0)
                return real(names)
            cat.on_listed = slow
            s.append(pa.record_batch([pa.array(range(10, 30))], schema=flat))
            s.cut()
            tpath = os.path.join(root, "tickets", "v2test", "twice.json")
            wait_for(lambda: held, what="the second catalog published")
            t = _json.load(open(tpath))
            assert t["files"] and t["catalog_etag"] != held[0], \
                "the ticket names the new catalog and still lists its file"
            t0 = time.monotonic()
            while time.monotonic() - t0 < 1.5:
                for name in ("tw_w", "tw_r"):
                    n, distinct = con.sql(f"SELECT count(*), count(DISTINCT n) "
                                          f"FROM {name}").fetchall()[0]
                    assert n == distinct, f"{name}: {n} rows, {distinct} distinct"
                time.sleep(0.02)
            wait_for(lambda: not _json.load(open(tpath))["files"]
                     and _json.load(open(tpath))["catalog_etag"] == cat.etag,
                     what="the ticket names the new catalog without the file")
            for name in ("tw_w", "tw_r"):
                wait_for(lambda: con.sql(f"SELECT count(*), count(DISTINCT n) FROM "
                                         f"{name}").fetchall() == [(30, 30)],
                         what=f"{name} has every row once")
        finally:
            for v in (w, r):
                if v is not None:
                    v.close()
            if a is not None:
                a.close()
            con.close()
            s.close()


@test("view.close() returns at once and ends the view's thread, also "
      "when the stream has no live writer and the view's next look is "
      "15 seconds away")
def _():
    flat = pa.schema([("n", pa.int64())])
    with tempfile.TemporaryDirectory() as root:
        _catalog_writer_run(root, flat, [[pa.array(range(10))]],
                            name="v2test/vclose")
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        a = sp.connect("v2test/vclose", input_archive=root)
        view = a.duckdb_archive(con)
        try:
            assert con.sql(f"SELECT count(*) FROM {view.name}").fetchall() == [(10,)]
            time.sleep(0.3)             # the thread is in its wait
            t0 = time.monotonic()
        finally:
            view.close()
        took = time.monotonic() - t0
        a.close()
        con.close()
        assert took < 1.0, f"view.close() took {took:.1f} s"
        assert not view._thread.is_alive(), "the view's thread is still alive"


@test("a view lives until view.close(): after its stream closes it still "
      "answers every row, and its thread waits")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/outlive", flat, archive=tmp,
                             memory=MemoryOptions(rows=400),
                             parquet=ParquetOptions(checkpoint_seconds=0.05,
                                             row_group_rows=200))
        con = view_con()
        views = []
        try:
            for k in range(0, 450, 10):
                s.append(pa.record_batch([pa.array(range(k, k + 10))],
                                         schema=flat))
                time.sleep(0.01)
            views = [s.duckdb_all(con), s.duckdb_archive(con), s.duckdb_live(con)]
        finally:
            s.close()
        try:
            cpu = time.process_time()
            time.sleep(1.5)
            cpu = time.process_time() - cpu
            for v in views:
                n = con.sql(f"SELECT count(*), count(DISTINCT n) FROM {v.name}").fetchall()[0]
                # memory alone: the newest three quarters of the full
                # ring of 400 rows
                want = 300 if v is views[2] else 450
                assert n == (want, want), (v.name, n)
            assert cpu < 0.5, f"{cpu:.2f} s of CPU in 1.5 s after the close"
            assert views[0].error is None and views[1].error is None
        finally:
            for v in views:
                v.close()
        names = {r[0] for r in con.sql("SELECT view_name FROM duckdb_views() "
                                       "WHERE NOT internal").fetchall()}
        assert not names & {v.name for v in views[:2]}, names


@test("a file is cut when its row groups reach FILE_CUT_BYTES: the next "
      "row group begins a new file with the same label, and every row "
      "is there once")
def _():
    import random as _random
    from streaming_parquet import _files
    flat = pa.schema([F('n', pa.int64(), nullable=False),
                      F('s', pa.utf8(), nullable=False)])
    rng = _random.Random(3)
    was = _files.FILE_CUT_BYTES
    _files.FILE_CUT_BYTES = 10_000      # about two row groups of these rows
    try:
        with tempfile.TemporaryDirectory() as tmp:
            s = sp.create_stream("v2test/bytecut", flat, archive=tmp,
                                 memory=MemoryOptions(rows=400),
                                 parquet=ParquetOptions(checkpoint_seconds=0.05,
                                                 row_group_rows=200))
            try:
                s.start_parquet("RUN")
                for k in range(0, 2400, 10):
                    s.append(pa.record_batch(
                        [pa.array(range(k, k + 10)),
                         pa.array([f"{rng.getrandbits(160):040x}"
                                   for _ in range(10)])], schema=flat))
                    time.sleep(0.01)
                d = s.archive_state().location

                def finished():
                    return sorted(f for f in os.listdir(d)
                                  if f.endswith('.parquet'))
                wait_for(lambda: len(finished()) >= 4,
                         what="four files cut by their bytes")
                con = view_con()
                v = s.duckdb_all(con)
                wait_for(lambda: con.sql(
                    f"SELECT count(*), count(DISTINCT n), min(n), max(n) "
                    f"FROM {v.name}").fetchall()[0] == (2400, 2400, 0, 2399),
                    what="every row once, across the files and memory")
                files = finished()
                assert all('-RUN' in f for f in files), files
                for f in files:           # a file is cut after it is large
                    size = pq.ParquetFile(os.path.join(d, f)).metadata
                    assert os.path.getsize(os.path.join(d, f)) >= 10_000, (f, size)
                    assert size.num_row_groups <= 4, (f, size.num_row_groups)
                v.close()
            finally:
                s.close()
    finally:
        _files.FILE_CUT_BYTES = was


print("\n--- diagnostics ---")

@test("a line the ring's core makes on the writer's thread is logged by "
      "another thread, with the time the core made it")
def _():
    import logging
    import threading
    schema = pa.schema([pa.field("s", pa.utf8(), nullable=False)])
    got = []

    class H(logging.Handler):
        def emit(self, record):
            got.append((record, threading.current_thread()))
    log = logging.getLogger("arrow_ring")
    h = H()
    log.addHandler(h)
    propagate, log.propagate = log.propagate, False
    s = sp.create_stream("v2test/ringline", schema,
                         memory=MemoryOptions(rows=64, segment_bytes=256))
    try:
        t0 = time.time()
        row = s.get_mutable_row()
        row.s = "B" * 2000              # larger than a segment: the core says so
        s.commit()
        t1 = time.time()
        assert got == [] or got[0][1] is not threading.current_thread(), \
            "the writer's thread did the output"
        wait_for(lambda: got, what="the ring's line in the log")
        record, thread = got[0]
        assert thread is not threading.current_thread(), thread
        assert record.levelno == logging.WARNING
        assert "oversized value: 2000 elements" in record.getMessage()
        assert t0 <= record.created <= t1, (t0, record.created, t1)
    finally:
        s.close()
        log.removeHandler(h)
        log.propagate = propagate
    assert len(got) == 1, [r.getMessage() for r, _ in got]


@test("logging the standard way: with nothing set up no file is made and "
      "warnings go to standard error; log_to_file() and "
      "$STREAMING_PARQUET_DIAG_LOG write the library's lines to a file; a "
      "handler of the program's own gets them")
def _():
    import subprocess
    repo = os.path.join(REPO, "src", "python")
    probe = ("import logging, sys, streaming_parquet as sp\n"
             "if len(sys.argv) > 1 and sys.argv[1] == 'file':\n"
             "    sp.log_to_file('mine.log'); sp.log_to_file('mine.log')\n"
             "if len(sys.argv) > 1 and sys.argv[1] == 'own':\n"
             "    logging.basicConfig(level=logging.INFO, stream=sys.stdout,\n"
             "                        format='OWN %(name)s %(levelname)s %(message)s')\n"
             "log = logging.getLogger('streaming_parquet')\n"
             "log.info('probe-info'); log.warning('probe-warning')\n"
             "logging.getLogger('parquet_checkpoint').info('probe-checkpoint')\n")
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, PYTHONPATH=repo)
        env.pop('STREAMING_PARQUET_DIAG_LOG', None)

        def run(*args):
            return subprocess.run([sys.executable, '-c', probe, *args], cwd=tmp,
                                  env=env, check=True, capture_output=True,
                                  text=True)
        r = run()
        assert os.listdir(tmp) == [], os.listdir(tmp)       # no file
        assert 'probe-warning' in r.stderr and 'probe-info' not in r.stderr, r.stderr
        r = run('file')
        text = open(os.path.join(tmp, 'mine.log')).read()
        assert text.count('probe-info') == 1 and text.count('probe-warning') == 1 \
            and text.count('probe-checkpoint') == 1, text
        os.remove(os.path.join(tmp, 'mine.log'))
        r = run('own')
        assert 'OWN streaming_parquet INFO probe-info' in r.stdout, r.stdout
        assert 'OWN parquet_checkpoint INFO probe-checkpoint' in r.stdout, r.stdout
        assert os.listdir(tmp) == [], os.listdir(tmp)
        moved = os.path.join(tmp, 'state', 'sp-diag.log')
        os.mkdir(os.path.dirname(moved))
        env['STREAMING_PARQUET_DIAG_LOG'] = moved
        run()
        assert 'probe-info' in open(moved).read()


print("\n--- parquet on and off at any time ---")


def files_rows(folder):
    """{file name: its 'mark' column... the tv values} of the finished
    parquet files in a stream's folder."""
    out = {}
    if os.path.isdir(folder):
        for f in sorted(os.listdir(folder)):
            if f.endswith(".parquet"):
                out[f] = [int(v) for v in
                          pq.read_table(os.path.join(folder, f)).column("tv").to_pylist()]
    return out


@test("start_parquet on a recording stream is a mark: the open file ends there, no row is lost")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/mark", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions())
        fill(s, 25)
        s.start_parquet("B")
        fill(s, 15, start=25)
        s.close()
        got = files_rows(os.path.join(tmp, "streams", "v2test/mark"))
        assert len(got) == 2, got
        second = [f for f in got if f.endswith("-B.parquet")][0]
        first = [f for f in got if f != second][0]
        assert got[first] == list(range(25)), got
        assert got[second] == list(range(25, 40)), got


@test("a stream created with parquet=None writes no file until start_parquet, then only the later rows")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/late", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500))
        assert s.parquet_options is None
        assert s.get_in_progress_parquet_file() is None
        fill(s, 25)
        folder = os.path.join(tmp, "streams", "v2test/late")
        assert files_rows(folder) == {}
        s.start_parquet("DBG")
        fill(s, 15, start=25)
        s.stop_parquet()
        wait_for(lambda: list(files_rows(folder).values()) == [list(range(25, 40))],
                 what="the file with the rows after the mark")
        assert s.parquet_options == ParquetOptions()
        assert s.archive_state().location == folder
        fill(s, 5, start=40)             # off again: these rows are in no file
        s.close()
        assert list(files_rows(folder).values()) == [list(range(25, 40))]


@test("start_parquet(options=...) replaces the stream's options whole, from that file on")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/opts", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=7.0))
        fill(s, 10)
        snappy = ParquetOptions(compression={"compression": "snappy"})
        s.start_parquet("S", options=snappy)
        fill(s, 10, start=10)
        s.start_parquet("Z", options=ParquetOptions())
        fill(s, 10, start=20)
        s.close()
        folder = os.path.join(tmp, "streams", "v2test/opts")

        def codec(tag):
            f = [f for f in os.listdir(folder)
                 if f.endswith(".parquet") and (f"-{tag}" in f if tag else "-" not in f[16:])][0]
            return pq.ParquetFile(os.path.join(folder, f)).metadata.row_group(0).column(0).compression
        assert codec("S") == "SNAPPY", codec("S")
        assert codec("Z") == "ZSTD", codec("Z")
        # whole replacement: checkpoint_seconds went back to its default
        assert s.parquet_options == ParquetOptions()
        assert s._checkpoint_seconds is None


@test("start_parquet refuses a row group the ring cannot hold")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/toobig", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500))
        try:
            s.start_parquet(options=ParquetOptions(row_group_rows=400))
        except ValueError as e:
            assert "less than two" in str(e), e
        else:
            raise AssertionError("a row group of 400 in a ring of 500 was accepted")
        assert s.parquet_options is None


@test("start_parquet then stop_parquet at once: the rows between are in the file, the stream is off")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/quick", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500))
        fill(s, 5)
        s.start_parquet("Q")
        fill(s, 5, start=5)
        s.stop_parquet()
        fill(s, 5, start=10)
        folder = os.path.join(tmp, "streams", "v2test/quick")
        wait_for(lambda: list(files_rows(folder).values()) == [list(range(5, 10))],
                 what="the file with the five rows between start and stop")
        s.close()
        assert list(files_rows(folder).values()) == [list(range(5, 10))]


@test("start_parquet with no archive and no local_dir is refused at the call")
def _():
    s = sp.create_stream("v2test/nowhere", SCHEMA, local_dir=None,
                         memory=MemoryOptions(rows=500))
    try:
        s.start_parquet()
    except ValueError as e:
        assert "nowhere to write parquet" in str(e), e
    else:
        raise AssertionError("accepted")


@test("module start_parquet leaves a stream with no parquet options alone")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        on = sp.create_stream("v2test/mod-on", SCHEMA, archive=tmp,
                              memory=MemoryOptions(rows=500),
                              parquet=ParquetOptions())
        off = sp.create_stream("v2test/mod-off", SCHEMA, archive=tmp,
                               memory=MemoryOptions(rows=500))
        sp.start_parquet("M")
        fill(on, 5)
        fill(off, 5)
        sp.close()
        assert list(files_rows(os.path.join(tmp, "streams", "v2test/mod-on")).values()) == [list(range(5))]
        assert files_rows(os.path.join(tmp, "streams", "v2test/mod-off")) == {}
        assert off.parquet_options is None


@test("module start_parquet with options starts every stream, with those options")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        on = sp.create_stream("v2test/all-on", SCHEMA, archive=tmp,
                              memory=MemoryOptions(rows=500),
                              parquet=ParquetOptions())
        off = sp.create_stream("v2test/all-off", SCHEMA, archive=tmp,
                               memory=MemoryOptions(rows=500))
        given = ParquetOptions(checkpoint_seconds=3.0)
        sp.start_parquet("M", options=given)
        fill(on, 5)
        fill(off, 5)
        wait_for(lambda: on.parquet_options == given and off.parquet_options == given,
                 what="both streams holding the given options")
        sp.close()
        for name in ("v2test/all-on", "v2test/all-off"):
            got = files_rows(os.path.join(tmp, "streams", name))
            assert list(got.values()) == [list(range(5))], (name, got)


@test("new options change the ticket's beat")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/beat", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500))
        wait_for(lambda: sp._tickets.get_ticket(tmp, "v2test/beat") is not None,
                 what="the first ticket")
        assert sp._tickets.get_ticket(tmp, "v2test/beat")["beat_seconds"] == 5.0
        s.start_parquet(options=ParquetOptions(checkpoint_seconds=1.0))
        wait_for(lambda: sp._tickets.get_ticket(tmp, "v2test/beat")["beat_seconds"] == 1.0,
                 what="the ticket with the new beat")
        assert sp._tickets.get_ticket(tmp, "v2test/beat")["checkpoint_seconds"] == 1.0


print("\n--- published or internal ---")


@test("an internal stream has no ticket and is not served; this process reads it by name")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/int", SCHEMA, archive=tmp, publish=False,
                             memory=MemoryOptions(rows=500))
        assert not s.published
        fill(s, 10)
        time.sleep(0.3)                  # a heartbeat or two
        assert sp._tickets.get_ticket(tmp, "v2test/int") is None
        assert "v2test/int" not in sp.list_streams(tmp)
        # this process reads it
        a = sp.connect("v2test/int")
        assert a.connection_state().state == "streaming" and a._newest_seq == 9
        # another process, even one that knows the host and port, does not
        direct = {"name": "v2test/int", "host": "127.0.0.1", "feed_port": s._port,
                  "run": s._run}
        b = sp.connect(ticket=direct, memory=MemoryOptions(rows=500))
        time.sleep(1.0)
        assert b.connection_state().state != "streaming", b.connection_state().state
        b.close()


@test("publish() and unpublish() change a running stream")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/pub", SCHEMA, archive=tmp, publish=False,
                             memory=MemoryOptions(rows=500))
        fill(s, 10)
        s.publish()
        assert s.published
        wait_for(lambda: sp._tickets.get_ticket(tmp, "v2test/pub") is not None,
                 what="the ticket after publish()")
        b = sp.connect(ticket=sp._tickets.get_ticket(tmp, "v2test/pub"),
                       memory=MemoryOptions(rows=500))
        wait_for(lambda: b.connection_state().state == "streaming",
                 what="a reader on the live feed after publish()")
        fill(s, 5, start=10)
        wait_for(lambda: b._newest_seq == 14, what="rows by the live feed")
        s.unpublish()
        assert not s.published
        assert sp._tickets.get_ticket(tmp, "v2test/pub") is None
        time.sleep(0.5)                  # heartbeats: none writes it back
        assert sp._tickets.get_ticket(tmp, "v2test/pub") is None
        wait_for(lambda: b.connection_state().state != "streaming", what="the reader losing the stream")
        b.close()
        # still readable here, and still writable
        fill(s, 5, start=15)
        assert sp.connect("v2test/pub")._newest_seq == 19


@test("an internal stream writes parquet and its own views read the files, with no ticket in the archive")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/intpq", SCHEMA, archive=tmp, publish=False,
                             memory=MemoryOptions(rows=500))
        s.start_parquet("DBG", options=ParquetOptions(row_group_rows=50))
        fill(s, 120)
        con = view_con()
        rel = s.duckdb_all(con)
        wait_for(lambda: con.sql(f"SELECT count(*) FROM {rel.name}").fetchall()[0][0] == 120,
                 what="all rows through the stream's own view")
        rel.close()
        assert sp._tickets.get_ticket(tmp, "v2test/intpq") is None
        s.close()
        folder = os.path.join(tmp, "streams", "v2test/intpq")
        assert sum(len(v) for v in files_rows(folder).values()) == 120


@test("two processes can have an internal stream of one name; the second to write parquet is refused")
def _():
    import subprocess
    repo = os.path.join(REPO, "src", "python")
    child = (
        "import sys, pyarrow as pa, streaming_parquet as sp\n"
        "s = sp.create_stream('v2test/shared', pa.schema([('tv', pa.float64())]),\n"
        "                     archive=sys.argv[1], publish=False)\n"
        "print('CREATED', flush=True); sys.stdin.readline()\n"
        "s.start_parquet('C')\n"
        "print('STARTED', flush=True); sys.stdin.readline()\n")
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, PYTHONPATH=repo,
                   STREAMING_PARQUET_DIAG_LOG=os.path.join(tmp, "child.log"))
        proc = subprocess.Popen([sys.executable, "-c", child, tmp], env=env,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                text=True)
        try:
            assert proc.stdout.readline().strip() == "CREATED"
            # the same internal name here: no lock, so no refusal
            s = sp.create_stream("v2test/shared", SCHEMA, archive=tmp, publish=False,
                                 memory=MemoryOptions(rows=500))
            proc.stdin.write("\n"); proc.stdin.flush()
            assert proc.stdout.readline().strip() == "STARTED"
            for call in (s.start_parquet, s.publish):
                try:
                    call()
                except RuntimeError as e:
                    assert "another process on this server" in str(e), e
                else:
                    raise AssertionError(f"{call.__name__} took a stream "
                                         f"another process writes")
            assert not s.published and s.parquet_options is None
        finally:
            proc.kill()
            proc.wait()


print("\n--- the row numbers of the local dir and the archive ---")

@test("get_archive_row_number: -1 before a row is written, then the newest "
      "row in a checkpoint; get_newest_row_number is the last committed row")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/rownumber", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            assert s.get_newest_row_number() == -1
            assert s.get_archive_row_number() == -1
            fill(s, 10)
            assert s.get_newest_row_number() == 9
            deadline = time.time() + 5
            while s.get_archive_row_number() < 9 and time.time() < deadline:
                time.sleep(0.01)
            assert s.get_archive_row_number() == 9, s.get_archive_row_number()
            fill(s, 5)
            wrote = s.get_newest_row_number()
            assert wrote == 14
            while s.get_archive_row_number() < wrote and time.time() < deadline:
                time.sleep(0.01)
            assert s.get_archive_row_number() == 14
        finally:
            s.close()
        # a stream that writes no files: no row is ever in a file
        s = sp.create_stream("v2test/rownumber-none", SCHEMA,
                             memory=MemoryOptions(rows=500))
        try:
            fill(s, 5)
            assert s.get_newest_row_number() == 4
            assert s.get_archive_row_number() == -1
        finally:
            s.close()


print("\n--- a connected stream with an output archive ---")

def _copy_rows(archive, name):
    """(the rows of every finished file of the stream in an archive as
    one table sorted by tv, the files' names, the files' metadata)."""
    import pyarrow.parquet as pq
    folder = os.path.join(archive, "streams", *name.split("/"))
    names = sorted(f for f in os.listdir(folder) if f.endswith(".parquet"))
    tables = [pq.read_table(os.path.join(folder, f)) for f in names]
    meta = [pq.read_schema(os.path.join(folder, f)).metadata for f in names]
    return pa.concat_tables(tables).sort_by("tv"), names, meta


# Another process, for a stream's first writer or for a reader: a process
# serves one stream of a name on its live feed. It does one command for
# each line of its input and answers one line.
_OTHER_PROCESS = r"""
import sys, time
import pyarrow as pa
import streaming_parquet as sp
from streaming_parquet import MemoryOptions

F = pa.field
SCHEMA = pa.schema([
    F('tv', pa.float64(), nullable=False),
    F('servo', pa.struct([F('pos', pa.int32(), nullable=False),
                          F('vel', pa.int32(), nullable=False)]),
      nullable=False),
    F('mark', pa.int32(), nullable=True),
    F('label', pa.utf8(), nullable=False),
])
kind, name, archive = sys.argv[1:4]

def make():
    if kind == 'writer':
        return sp.create_stream(name, SCHEMA, archive=archive,
                                memory=MemoryOptions(rows=500))
    if kind == 'copier':                      # a reader with an output archive, files on
        return sp.connect(name, input_archive=archive, output_archive=sys.argv[4],
                          memory=MemoryOptions(rows=500),
                          parquet=sp.ParquetOptions(checkpoint_seconds=0.05))
    return sp.connect(name, input_archive=archive, memory=MemoryOptions(rows=500))

s = make()
print('READY', s._run if kind == 'writer' else '-', flush=True)
for line in sys.stdin:
    c = line.split()
    try:
        if c[0] == 'fill':
            for i in range(int(c[2]), int(c[2]) + int(c[1])):
                row = s.get_mutable_row(block_s=1.0)
                row.tv = float(i)
                row.servo.pos = i * 10
                row.servo.vel = -i
                row.mark = i if i % 2 == 0 else None
                row.label = f'r{i}'
            s.commit()
            out = 'OK'
        elif c[0] == 'again':                 # the writer starts again: a new run
            s.close()
            time.sleep(0.01)
            s = make()
            out = s._run
        elif c[0] == 'unpublish':
            s.unpublish(); out = 'OK'
        elif c[0] == 'publish':
            s.publish(); out = 'OK'
        elif c[0] == 'look':                  # state, rows in memory, newest row number, its tv
            row = s.newest_row()
            out = (f"{s.connection_state().state} {s.memory_state().rows} "
                   f"{s.get_newest_row_number()} "
                   f"{row.tv if row is not None else -1.0}")
        elif c[0] == 'output':                # connect with an output archive: refused, or not
            try:
                sp.connect(name, input_archive=archive, output_archive=c[1]).close()
                out = 'TAKEN'
            except Exception as e:
                out = 'REFUSED ' + str(e).replace('\n', ' ')
        elif c[0] == 'archived':              # the newest row in the archive
            out = str(s.get_archive_row_number())
        elif c[0] == 'close':
            s.close(); out = 'OK'
        else:
            out = 'UNKNOWN'
    except Exception as e:
        out = 'ERROR ' + repr(e).replace('\n', ' ')
    print(out, flush=True)
"""


class OtherProcess:
    """A stream's first writer ('writer') or a reader ('reader') in a
    process of its own."""

    def __init__(self, kind, name, archive, log_dir, out=None):
        import subprocess
        env = dict(os.environ, PYTHONPATH=os.path.join(REPO, "src", "python"),
                   STREAMING_PARQUET_DIAG_LOG=os.path.join(
                       log_dir, f"{kind}-{os.path.basename(name)}.log"))
        env.pop("STREAMING_PARQUET_ARCHIVE", None)
        self.proc = subprocess.Popen(
            [sys.executable, "-c", _OTHER_PROCESS, kind, name, archive]
            + ([out] if out is not None else []),
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        ready = self.proc.stdout.readline().split()
        assert ready and ready[0] == "READY", ready
        self.run = ready[1]

    def do(self, command):
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        out = self.proc.stdout.readline().strip()
        assert not out.startswith(("ERROR", "UNKNOWN")) and out, (command, out)
        return out

    def fill(self, count, start=0):
        self.do(f"fill {count} {start}")

    def look(self):
        """(state, rows in memory, newest row number, its tv)"""
        state, rows, newest, tv = self.do("look").split()
        return state, int(rows), int(newest), float(tv)

    def close(self):
        try:
            self.do("close")
        except Exception:
            pass
        self.proc.kill()
        self.proc.wait()

    def kill(self):
        """The process ends at once: it closes nothing."""
        self.proc.kill()
        self.proc.wait()


@test("a connected stream with an output archive is the stream's writer "
      "there: its ticket names this process and the first writer's run, a "
      "third process reads its live feed, and its files and catalog are a "
      "writer's")
def _():
    from streaming_parquet import _tickets
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "v2test/copy"
        w = OtherProcess("writer", name, archive, tmp)
        a = sp.connect(name, input_archive=archive, output_archive=out,
                       memory=MemoryOptions(rows=500),
                       parquet=ParquetOptions(checkpoint_seconds=0.05))
        r = None
        try:
            assert not a.published      # no columns and no run are known yet
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams")
            wait_for(lambda: _tickets.get_ticket(out, name) is not None,
                     what="the ticket in the output archive")
            t = _tickets.get_ticket(out, name)
            assert a.published and t["feed_port"] == sp._feed_port and \
                t["run"] == w.run, (t, sp._feed_port, w.run)
            assert sp.list_streams(out) == [name]
            assert a.get_archive_row_number() == -1
            w.fill(7)
            wait_for(lambda: a.get_archive_row_number() == 6,
                     what="row 6 in a checkpoint of the output archive")
            # a third process reads the stream from this process's live feed
            r = OtherProcess("reader", name, out, tmp)
            wait_for(lambda: r.look()[0] == "streaming",
                     what="the third process streams")
            w.fill(30, start=7)
            wait_for(lambda: a.get_archive_row_number() == 36,
                     what="row 36 in a checkpoint of the output archive")
            wait_for(lambda: r.look()[2:] == (36, 36.0),
                     what="row 36 at the third process")
            st = a.archive_state()
            assert not st.failing and st.location.startswith(out), st
            assert a.get_in_progress_parquet_file()
            a.cut("second")
            w.fill(13, start=37)
            wait_for(lambda: a.get_archive_row_number() == 49,
                     what="row 49 in the second file")
            wait_for(lambda: r.look()[2:] == (49, 49.0),
                     what="row 49 at the third process")
            assert r.look()[1] == 43, r.look()      # rows 7 to 49, no gap
            assert a.memory_state().rows_only_in_memory == 0
            # unpublished, the files go on; published again, the third
            # process connects again and asks for the row after its rows
            a.unpublish()
            assert not a.published and _tickets.get_ticket(out, name) is None
            w.fill(5, start=50)
            wait_for(lambda: a.get_archive_row_number() == 54,
                     what="row 54 in the output archive")
            a.publish()
            assert a.published
            wait_for(lambda: r.look()[1:] == (48, 54, 54.0), timeout=20.0,
                     what="rows 50 to 54 at the third process, no gap")
        finally:
            if r is not None:
                r.close()
            a.close()
            w.close()
        rows, names, meta = _copy_rows(out, name)
        assert len(names) == 2 and "second" in names[1], names
        assert rows.column("tv").to_pylist() == \
            [float(i) for i in range(0, 55)], rows.column("tv")
        assert meta[0][b"sp_run"].decode() == w.run, meta[0]
        assert int(meta[0][b"sp_base_seq"]) == 0, meta[0]
        assert int(meta[1][b"sp_base_seq"]) == 37, meta[1]
        # as for a writer: a catalog of the finished files, and no ticket
        # of a stream that closed
        assert os.path.exists(os.path.join(
            out, "streams", "v2test", "copy", "catalog.sqlite"))
        assert _tickets.get_ticket(out, name) is None


@test("a connected stream's start_parquet is a mark: no file before it, "
      "the rows after it in a file with its label, and stop_parquet ends "
      "the file")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        w = OtherProcess("writer", "v2test/copy2", archive, tmp)
        a = sp.connect("v2test/copy2", input_archive=archive, output_archive=out,
                       memory=MemoryOptions(rows=500))
        try:
            wait_for(lambda: a.connection_state().state == "streaming", what="the reader streams")
            w.fill(10)
            wait_for(lambda: a.memory_state().rows == 10, what="10 rows received")
            assert a.get_in_progress_parquet_file() is None
            a.start_parquet("job", ParquetOptions(checkpoint_seconds=0.05))
            w.fill(10, start=10)
            wait_for(lambda: a.get_archive_row_number() == 19, what="row 19 archived")
            a.stop_parquet()
            w.fill(5, start=20)
            wait_for(lambda: a.memory_state().rows == 25, what="25 rows received")
            wait_for(lambda: a.get_in_progress_parquet_file() is None, what="the file ended")
        finally:
            a.close()
            w.close()
        rows, names, _meta = _copy_rows(out, "v2test/copy2")
        assert len(names) == 1 and "job" in names[0], names
        assert rows.column("tv").to_pylist() == [float(i) for i in range(10, 20)]


@test("an output archive: refused with parquet and none, when it is the "
      "input archive, in the process that writes the stream, for a second "
      "one of the name in a process, and for a second writer of the stream "
      "in it")
def _():
    def refused(what, fn, part, kind=ValueError):
        try:
            fn()
        except kind as e:
            assert part in str(e), (what, e)
        else:
            raise AssertionError(f"{what}: not refused")

    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        other = os.path.join(tmp, "other")
        s = sp.create_stream("v2test/copy3", SCHEMA, archive=archive,
                             memory=MemoryOptions(rows=500))
        w = OtherProcess("writer", "v2test/copy4", archive, tmp)
        third = OtherProcess("reader", "v2test/copy4", archive, tmp)
        try:
            refused("parquet with no output_archive",
                    lambda: sp.connect("v2test/copy3", input_archive=archive,
                                       parquet=ParquetOptions()),
                    "needs output_archive=")
            refused("the input archive",
                    lambda: sp.connect("v2test/copy4", input_archive=archive,
                                       output_archive="file://" + archive + "/"),
                    "One writer for a stream in each archive")
            refused("a row group the reader's memory cannot hold",
                    lambda: sp.connect("v2test/copy4", input_archive=archive,
                                       output_archive=out,
                                       memory=MemoryOptions(rows=500),
                                       parquet=ParquetOptions(row_group_rows=300)),
                    "less than two row groups")
            plain = sp.connect("v2test/copy3", input_archive=archive)
            refused("a reader of this process's stream",
                    lambda: plain.start_parquet("x"), "in place")
            refused("publish of a stream this program reads",
                    lambda: plain.publish(), "does not write it")
            plain.close()
            refused("the process that writes the stream",
                    lambda: sp.connect("v2test/copy3", input_archive=archive,
                                       output_archive=out),
                    "a name is one stream")

            a = sp.connect("v2test/copy4", input_archive=archive, output_archive=out,
                           memory=MemoryOptions(rows=500),
                           parquet=ParquetOptions(checkpoint_seconds=0.05))
            try:
                refused("a second output archive for the name in this process",
                        lambda: sp.connect("v2test/copy4", input_archive=archive,
                                           output_archive=other),
                        "a name is one stream")
                refused("a stream of the name in this process",
                        lambda: sp.create_stream("v2test/copy4", SCHEMA),
                        "a name is one stream")
                # another process: the stream's writer lock in the output archive
                said = third.do(f"output {out}")
                assert said.startswith("REFUSED") and "writer.lock" in said, said
                said = w.do(f"output {other}")
                assert said.startswith("REFUSED") and "a name is one stream" in said, said
                wait_for(lambda: a.connection_state().state == "streaming",
                         what="the reader streams")
                w.fill(10)
                wait_for(lambda: a.get_archive_row_number() == 9,
                         what="the rows in the output archive")
            finally:
                a.close()
            # the lock and the name are free again
            assert third.do(f"output {out}") == "TAKEN"
            sp.connect("v2test/copy4", input_archive=archive,
                       output_archive=other).close()
        finally:
            third.close()
            w.close()
            s.close()


@test("the first writer starts again: its new run is a new stream in the "
      "output archive, with the new run in its ticket, and each run has "
      "its file")
def _():
    from streaming_parquet import _tickets
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "v2test/again"
        w = OtherProcess("writer", name, archive, tmp)
        a = sp.connect(name, input_archive=archive, output_archive=out,
                       memory=MemoryOptions(rows=500),
                       parquet=ParquetOptions(checkpoint_seconds=0.05))
        r = None
        try:
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams")
            r = OtherProcess("reader", name, out, tmp)
            wait_for(lambda: r.look()[0] == "streaming", what="the third process streams")
            w.fill(10)
            wait_for(lambda: a.get_archive_row_number() == 9, what="row 9 archived")
            wait_for(lambda: r.look()[2] == 9, what="row 9 at the third process")
            run1 = w.run
            run2 = w.do("again")
            assert run2 != run1
            wait_for(lambda: (_tickets.get_ticket(out, name) or {}).get("run") == run2,
                     timeout=20.0, what="the new run's ticket in the output archive")
            # the third process drops the earlier run's rows and connects
            # to the new run's stream
            wait_for(lambda: r.look()[:2] == ("streaming", 0), timeout=20.0,
                     what="the third process on the new run")
            w.fill(5, start=100)                 # the new run's rows 0 to 4
            wait_for(lambda: a.get_archive_row_number() == 4,
                     what="the new run in the output archive")
            wait_for(lambda: r.look()[1:] == (5, 4, 104.0),
                     what="the new run at the third process")
        finally:
            if r is not None:
                r.close()
            a.close()
            w.close()
        rows, names, meta = _copy_rows(out, name)
        assert len(names) == 2, names
        assert [m[b"sp_run"].decode() for m in meta] == [run1, run2], meta
        assert rows.column("tv").to_pylist() == \
            [float(i) for i in range(10)] + [float(i) for i in range(100, 105)]


@test("a reader that connects again asks for the row after the rows it "
      "has: the rows its writer committed meanwhile arrive, with no gap")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive = os.path.join(tmp, "in")
        w = OtherProcess("writer", "v2test/nogap", archive, tmp)
        a = sp.connect("v2test/nogap", input_archive=archive,
                       memory=MemoryOptions(rows=500))
        try:
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams")
            w.fill(10)
            wait_for(lambda: a.get_newest_row_number() == 9, what="10 rows received")
            w.do("unpublish")                    # the connection goes
            w.fill(10, start=10)
            w.do("publish")
            wait_for(lambda: a.get_newest_row_number() == 19, timeout=20.0,
                     what="the reader has the rows again")
            assert a.memory_state().rows == 20, a.memory_state()
            assert a.arrow_table().column("tv").to_pylist() == \
                [float(i) for i in range(20)]
        finally:
            a.close()
            w.close()


@test("a view gives DuckDB boto3's keys again when boto3 has renewed them, "
      "at a look that does not rebuild the view")
def _():
    import collections
    import duckdb
    from parquet_checkpoint import _s3
    from streaming_parquet import _views
    Keys = collections.namedtuple("Keys", "access_key secret_key token")

    class Session:                      # boto3's session, with keys this test renews
        region_name = "us-west-2"
        keys = Keys("AKIDFIRST", "first-secret", "first-token")

        def get_credentials(self):
            return self

        def get_frozen_credentials(self):
            return self.keys

    def secret(con):
        rows = con.execute("select secret_string from duckdb_secrets() "
                           "where name = '__sp_s3_some_bucket'").fetchall()
        return rows[0][0] if rows else None

    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/keys", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=0.1))
        fill(s, 10)
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        view = s.duckdb_all(con)
        session, real = Session(), _s3.session
        made = []
        _s3.session = lambda: session
        try:
            # an archive in a directory: DuckDB is given no keys
            assert view._s3_bucket is None and secret(con) is None
            # as a view of an archive in S3 does it: the same code, a bucket named
            with view._lock:
                view._s3_bucket = "some-bucket"
                give = view._give_duckdb_s3
                view._give_duckdb_s3 = lambda: (made.append(view._s3_given), give())[1]
            view.refresh()
            first = secret(con)
            assert "key_id=AKIDFIRST" in first and "region=us-west-2" in first, first
            assert "scope=s3://some-bucket" in first and "first-secret" not in first, first
            assert view._s3_given not in (None, "") and "first-secret" not in view._s3_given
            given, rebuilds, looks = view._s3_given, view.rebuilds, len(made)
            # more looks, the same keys: asked at every look, the secret not made again
            wait_for(lambda: len(made) >= looks + 2, what="two more looks by the view's loop")
            assert view._s3_given == given and secret(con) == first
            # boto3 renews its keys: the next look gives DuckDB the new ones
            session.keys = Keys("AKIDSECOND", "second-secret", "second-token")
            wait_for(lambda: "key_id=AKIDSECOND" in (secret(con) or ""),
                     what="the renewed keys in DuckDB's secret")
            assert view._s3_given != given
            assert view.rebuilds == rebuilds, "the view was rebuilt: this test is of a look that is not a rebuild"
            # and the user's own cursor of that connection reads with them
            assert "key_id=AKIDSECOND" in con.cursor().execute(
                "select secret_string from which_secret('s3://some-bucket/x.parquet', 's3') w "
                "join duckdb_secrets() d on d.name = w.name").fetchone()[0]
            # keys with no session token (a user's long-lived keys)
            session.keys = Keys("AKIDTHIRD", "third-secret", None)
            wait_for(lambda: "key_id=AKIDTHIRD" in (secret(con) or ""),
                     what="keys with no session token in DuckDB's secret")
            # no keys at all: the look fails and says so; the view goes on
            session.get_credentials = lambda: None
            wait_for(lambda: "boto3 found no AWS credentials" in (view.error or ""),
                     what="the view's error when boto3 has no keys")
            del session.get_credentials
            wait_for(lambda: view.error is None, what="the view following again")
            assert con.execute(f"select count(*) from {view.name}").fetchone()[0] == 10
        finally:
            _s3.session = real
            view.close()
            s.close()


print("\n--- the cursors: a backfill, the read cursor, a reader's files that go on ---")


def _tvs(rows):
    return [r.tv for r in rows]


@test("connect(backfill=True): the reader's memory has the rows the writer "
      "still held; a read cursor begins at the row of the connection, and "
      "read_cursor(from_oldest=True) at the oldest row; without backfill "
      "memory begins at the writer's next row")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        name = "v2test/back"
        w = OtherProcess("writer", name, tmp, tmp)
        b = p = None
        try:
            w.fill(40)                           # rows 0 to 39, before any reader
            b = sp.connect(name, input_archive=tmp, backfill=True,
                           memory=MemoryOptions(rows=500))
            early = b.read_cursor()              # made before the connection
            early_all = b.read_cursor(from_oldest=True)
            wait_for(lambda: b.connection_state().state == "streaming",
                     what="the backfill reader streams")
            wait_for(lambda: b.memory_state().rows == 40,
                     what="the 40 rows from before the connection")
            assert b.arrow_table(rows=40).column("tv").to_pylist() == \
                [float(i) for i in range(40)]
            # the read cursors: the current row is the row of the connection
            late, late_all = b.read_cursor(), b.read_cursor(from_oldest=True)
            assert _tvs(early) == [] and _tvs(late) == []
            assert _tvs(early_all) == [float(i) for i in range(40)]
            assert _tvs(late_all) == [float(i) for i in range(40)]
            assert late_all.arrow_table().num_rows == 0
            w.fill(5, start=40)
            wait_for(lambda: b.get_newest_row_number() == 44, what="row 44")
            for c in (early, late, early_all, late_all):
                assert _tvs(c) == [40.0, 41.0, 42.0, 43.0, 44.0] and c.lost == 0, \
                    (_tvs(c), c.lost)
            # no backfill: memory begins at the writer's next row
            p = sp.connect(name, input_archive=tmp, memory=MemoryOptions(rows=500))
            c = p.read_cursor()
            c_all = p.read_cursor(from_oldest=True)
            wait_for(lambda: p.connection_state().state == "streaming",
                     what="the plain reader streams")
            assert p.memory_state().rows == 0 and _tvs(c) == [] and _tvs(c_all) == []
            w.fill(3, start=45)
            wait_for(lambda: p.get_newest_row_number() == 47, what="row 47")
            assert _tvs(c) == [45.0, 46.0, 47.0] and _tvs(c_all) == [45.0, 46.0, 47.0]
            assert p.memory_state().rows == 3 and b.memory_state().rows == 48
        finally:
            for x in (b, p):
                if x is not None:
                    x.close()
            w.close()


@test("a backfill from a writer whose HELLO does not say its live row (a "
      "library from before it) is refused in words; without backfill the "
      "same writer is read")
def _():
    import socket
    import threading as _th
    import zlib
    from arrow_ring import _feed
    from streaming_parquet._feed_server import read_message
    s = sp.create_stream("v2test/oldhello", SCHEMA, publish=True,
                         memory=MemoryOptions(rows=64))
    fill(s, 3)
    sock, read = feed_client(s._ticket["feed_port"], "v2test/oldhello")
    hello, h = read()
    sock.close()
    # the same HELLO as a writer from before the live row sent it
    old = bytearray(hello)
    old[6] = 0
    old[32:40] = bytes(8)
    old[12:16] = bytes(4)
    old[12:16] = zlib.crc32(bytes(old)).to_bytes(4, "little")
    assert _feed.header(old).live_row == -1 and _feed.header(old).row == 3
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    stop = _th.Event()

    def serve():
        srv.settimeout(0.2)
        while not stop.is_set():
            try:
                c, _ = srv.accept()
            except OSError:
                continue
            try:
                c.settimeout(2.0)
                read_message(c, bytearray(4096))     # the request
                c.sendall(old)
                stop.wait(1.0)
            except Exception:
                pass
            finally:
                c.close()
    t = _th.Thread(target=serve, daemon=True)
    t.start()
    ticket = {"name": "v2test/oldhello-copy", "host": "127.0.0.1",
              "feed_port": srv.getsockname()[1]}
    a = b = None
    try:
        b = sp.connect(ticket=ticket, backfill=True, memory=MemoryOptions(rows=64))
        wait_for(lambda: "backfill" in (b.connection_state().reason or ""),
                 what="the refusal of the backfill")
        why = b.connection_state().reason
        assert "does not say its live row" in why and "from before" in why, why
        assert b.connection_state().state != "streaming"
        b.close()
        b = None
        a = sp.connect(ticket=ticket, memory=MemoryOptions(rows=64))
        c = a.read_cursor()
        wait_for(lambda: a.connection_state().state == "streaming",
                 what="the same writer with no backfill")
        assert _tvs(c) == [] and a.memory_state().rows == 0
    finally:
        stop.set()
        for x in (a, b):
            if x is not None:
                x.close()
        t.join(timeout=3.0)
        srv.close()
        s.close()


class HeldFeed:
    """A live feed between a reader and the writer `name` of this
    process, for a test that looks at the reader while rows are still on
    their way. A reader connects to .port with any name. Messages with
    rows wait until release(); `live`, when given, is the live row the
    HELLO says in place of the writer's; drop() ends the connection in
    hand, as a lost connection; between pause() and resume() a request
    waits here and does not reach the writer. `asked`: the row each
    request asked for."""

    def __init__(self, feed_port, name, live=None, released=False):
        import socket
        import threading as _th
        self.feed_port, self.name, self.live = feed_port, name, live
        self.asked = []
        self._released = _th.Event()
        if released:
            self._released.set()
        self._paused = _th.Event()
        self._stop = _th.Event()
        self._pair = []
        self._srv = socket.socket()
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self.port = self._srv.getsockname()[1]
        self._thread = _th.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        import socket
        import zlib
        from arrow_ring import _feed
        from streaming_parquet._feed_server import read_message
        self._srv.settimeout(0.2)
        while not self._stop.is_set():
            try:
                down, _ = self._srv.accept()
            except OSError:
                continue
            up = None
            try:
                down.settimeout(5.0)
                buf, n, h = read_message(down, bytearray(4096))     # the request
                while self._paused.is_set() and not self._stop.is_set():
                    self._stop.wait(0.02)
                up = socket.create_connection(("127.0.0.1", self.feed_port), timeout=5.0)
                self._pair = [down, up]
                up.sendall(_feed.request(self.name, h.row, None))
                self.asked.append(h.row)
                up.settimeout(15.0)
                buf = bytearray(4096)
                first = True
                while not self._stop.is_set():
                    buf, n, h = read_message(up, buf)
                    message = bytearray(buf[:n])
                    if first and self.live is not None:
                        message[6] |= 1
                        message[32:40] = int(self.live).to_bytes(8, "little")
                        message[12:16] = bytes(4)
                        message[12:16] = zlib.crc32(bytes(message)).to_bytes(4, "little")
                    if not first and h.rows > 0:
                        while not self._released.wait(0.05):
                            if self._stop.is_set():
                                return
                    first = False
                    down.sendall(message)
            except Exception:
                pass
            finally:
                for sock in (down, up):
                    if sock is not None:
                        try:
                            sock.close()
                        except OSError:
                            pass

    def release(self):
        self._released.set()

    def hold(self):
        self._released.clear()

    def pause(self):
        self._paused.set()

    def resume(self):
        self._paused.clear()

    def drop(self):
        import socket
        for sock in self._pair:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self):
        self._stop.set()
        self.drop()
        self._thread.join(timeout=3.0)
        self._srv.close()


EARLIER_RUN = "2026-01-01T00-00-00.000000Z"


@test("a stream is streaming only when the rows from before the connection "
      "are in memory: while a backfill arrives the program sees no row, and "
      "the reason says what is to come; a connection lost in that time goes "
      "on from the rows received; a read cursor made before the stream is "
      "streaming begins when it is (the default at the writer's row at the "
      "connection, from_oldest at the oldest row, since= at its value); the "
      "same after a lost connection, for the rows of the outage")
def _():
    w = sp.create_stream("v2test/held", SCHEMA, publish=True,
                         memory=MemoryOptions(rows=400))
    fill(w, 20)
    feed = HeldFeed(w._ticket["feed_port"], "v2test/held", live=40)
    ticket = {"name": "v2test/held-copy", "host": "127.0.0.1",
              "feed_port": feed.port, "run": EARLIER_RUN}
    a = None
    try:
        a = sp.connect(ticket=ticket, backfill=True, memory=MemoryOptions(rows=400))
        # made before the stream is connected
        early = a.read_cursor()
        early_all = a.read_cursor(from_oldest=True)
        early_since = a.read_cursor(since=("tv", 30.0))
        wait_for(lambda: "are arriving" in (a.connection_state().reason or ""),
                 what="the reader says that the backfill is arriving")

        def nothing_yet(*cursors):
            st = a.connection_state()
            assert st.state != "streaming" and "to come" in st.reason, st
            assert a.memory_state().rows == 0 and a.newest_row() is None
            for c in cursors:
                assert _tvs(c) == [] and c.arrow_table().num_rows == 0
        nothing_yet(early, early_all, early_since)
        assert "40 to come, up to row 39" in a.connection_state().reason, \
            a.connection_state().reason
        # made while the backfill arrives
        mid = a.read_cursor()
        mid_since = a.read_cursor(since=("tv", 5.0))
        feed.release()                       # rows 0 to 19 arrive: not all of it
        wait_for(lambda: "20 to come, up to row 39" in (a.connection_state().reason or ""),
                 what="half of the backfill")
        nothing_yet(early, early_all, early_since, mid, mid_since)
        # the connection is lost: the next one asks for the rows after
        # the rows received, and the program still sees no row
        feed.drop()
        wait_for(lambda: len(feed.asked) == 2, what="the second connection",
                 timeout=30.0)
        assert feed.asked == [0, 20], feed.asked
        wait_for(lambda: "20 to come, up to row 39" in (a.connection_state().reason or ""),
                 what="half of the backfill, after the second connection")
        nothing_yet(early, early_all, early_since, mid, mid_since)
        fill(w, 20, start=20)                # rows 20 to 39: the backfill is in
        wait_for(lambda: a.connection_state().state == "streaming",
                 what="streaming, with the backfill in memory")
        assert a.connection_state().reason is None
        assert a.memory_state().rows == 40
        assert _tvs(early_all) == [float(i) for i in range(40)]
        assert _tvs(early_since) == [float(i) for i in range(30, 40)]
        assert _tvs(mid_since) == [float(i) for i in range(5, 40)]
        assert _tvs(early) == [] and _tvs(mid) == []
        late = a.read_cursor()               # made while it is streaming
        late_since = a.read_cursor(since=("tv", 38.0))
        assert _tvs(late) == [] and _tvs(late_since) == [38.0, 39.0]
        fill(w, 5, start=40)
        wait_for(lambda: a.get_newest_row_number() == 44, what="row 44")
        cursors = (early, early_all, early_since, mid, mid_since, late, late_since)
        for c in cursors:
            assert _tvs(c) == [40.0, 41.0, 42.0, 43.0, 44.0] and c.lost == 0

        # a lost connection: the rows of the outage arrive after the
        # next connection, and the stream is streaming when they are in
        feed.live = None
        feed.hold()
        feed.pause()
        feed.drop()
        wait_for(lambda: a.connection_state().state != "streaming",
                 what="the reader sees the lost connection")
        fill(w, 10, start=45)                # rows 45 to 54, in the outage
        feed.resume()
        wait_for(lambda: "are arriving" in (a.connection_state().reason or ""),
                 what="the rows of the outage are arriving", timeout=30.0)
        st = a.connection_state()
        assert st.state != "streaming" and "10 to come, up to row 54" in st.reason, st
        assert feed.asked == [0, 20, 45], feed.asked
        assert a.memory_state().rows == 45   # the memory it had stays readable
        out_since = a.read_cursor(since=("tv", 50.0))
        out_default = a.read_cursor()
        out_all = a.read_cursor(from_oldest=True)
        assert _tvs(out_since) == [] and _tvs(out_default) == [] and _tvs(out_all) == []
        feed.release()
        wait_for(lambda: a.connection_state().state == "streaming",
                 what="streaming again")
        assert _tvs(out_since) == [float(i) for i in range(50, 55)]
        assert _tvs(out_all) == [float(i) for i in range(55)]
        assert _tvs(out_default) == []       # from the connection on
        for c in cursors:
            assert _tvs(c) == [float(i) for i in range(45, 55)] and c.lost == 0
        fill(w, 3, start=55)
        wait_for(lambda: a.get_newest_row_number() == 57, what="row 57")
        for c in cursors + (out_since, out_default, out_all):
            assert _tvs(c) == [55.0, 56.0, 57.0] and c.lost == 0
    finally:
        if a is not None:
            a.close()
        feed.close()
        w.close()


@test("a read cursor with a column the stream does not have, made before "
      "the stream is streaming: the error comes at the cursor's first use")
def _():
    w = sp.create_stream("v2test/held-err", SCHEMA, publish=True,
                         memory=MemoryOptions(rows=64))
    fill(w, 4)
    feed = HeldFeed(w._ticket["feed_port"], "v2test/held-err")
    ticket = {"name": "v2test/held-err-copy", "host": "127.0.0.1", "feed_port": feed.port}
    a = None
    try:
        a = sp.connect(ticket=ticket, backfill=True, memory=MemoryOptions(rows=64))
        bad = a.read_cursor(since=("no_such_column", 1.0))
        good = a.read_cursor(from_oldest=True)
        assert _tvs(bad) == []               # not evaluated yet
        feed.release()
        wait_for(lambda: a.connection_state().state == "streaming",
                 what="streaming")
        assert _tvs(good) == [0.0, 1.0, 2.0, 3.0]
        try:
            _tvs(bad)
        except Exception as e:
            assert "no_such_column" in str(e), e
        else:
            raise AssertionError("a cursor on a column that does not exist gave no error")
    finally:
        if a is not None:
            a.close()
        feed.close()
        w.close()


@test("a writer that starts again while a reader's backfill arrives: the "
      "rows received of the earlier run are not kept, and the reader has "
      "the new run from its first row")
def _():
    import json as _json
    model = sp.create_stream("v2test/half-model", SCHEMA, publish=True,
                             memory=MemoryOptions(rows=400))
    fill(model, 20)
    feed = HeldFeed(model._ticket["feed_port"], "v2test/half-model", live=40,
                    released=True)
    name = "v2test/half"
    a = w = None
    with tempfile.TemporaryDirectory() as tmp:
        arch = os.path.join(tmp, "in")
        tpath = os.path.join(arch, "tickets", "v2test", "half.json")
        os.makedirs(os.path.dirname(tpath))
        with open(tpath, "w") as f:          # the earlier writer's ticket
            _json.dump({"name": name, "host": "127.0.0.1",
                        "feed_port": feed.port, "ts": time.time(),
                        "run": EARLIER_RUN}, f)
        try:
            a = sp.connect(name, input_archive=arch, backfill=True,
                           memory=MemoryOptions(rows=400))
            early_all = a.read_cursor(from_oldest=True)
            early = a.read_cursor()
            wait_for(lambda: "20 to come, up to row 39" in (a.connection_state().reason or ""),
                     what="half of the earlier run's backfill")
            assert a.memory_state().rows == 0 and _tvs(early_all) == []
            # the earlier writer goes, and the writer starts again
            feed.close()
            os.remove(tpath)
            w = OtherProcess("writer", name, arch, tmp)
            w.fill(5)
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams the new run", timeout=40.0)
            assert a.memory_state().rows == 5, a.memory_state()
            assert a.get_newest_row_number() == 4
            assert _tvs(early_all) == [0.0, 1.0, 2.0, 3.0, 4.0] and early_all.lost == 0
            assert _tvs(early) == []
            w.fill(2, start=5)
            wait_for(lambda: a.get_newest_row_number() == 6, what="row 6")
            assert _tvs(early) == [5.0, 6.0] and _tvs(early_all) == [5.0, 6.0]
        finally:
            if a is not None:
                a.close()
            if w is not None:
                w.close()
            feed.close()
            model.close()


@test("a reader with an output archive and a backfill: the stream in the "
      "output archive is published when the backfill is in memory, not "
      "before; a connection lost while the backfill arrives goes on from the "
      "rows received, and the files hold each row once")
def _():
    from streaming_parquet import _tickets
    w = sp.create_stream("v2test/heldout-model", SCHEMA, publish=True,
                         memory=MemoryOptions(rows=400))
    fill(w, 20)
    feed = HeldFeed(w._ticket["feed_port"], "v2test/heldout-model", live=40,
                    released=True)
    name = "v2test/heldout"
    ticket = {"name": name, "host": "127.0.0.1", "feed_port": feed.port,
              "run": EARLIER_RUN}
    a = None
    with tempfile.TemporaryDirectory() as out:
        try:
            a = sp.connect(ticket=ticket, output_archive=out, backfill=True,
                           memory=MemoryOptions(rows=400),
                           parquet=ParquetOptions(checkpoint_seconds=0.05))
            c_all = a.read_cursor(from_oldest=True)
            wait_for(lambda: "20 to come, up to row 39" in (a.connection_state().reason or ""),
                     what="half of the backfill")
            assert a.connection_state().state != "streaming"
            assert a.memory_state().rows == 0 and _tvs(c_all) == []
            assert _tickets.get_ticket(out, name) is None, \
                "the stream is published before its backfill is in memory"
            feed.drop()                      # lost while the backfill arrives
            wait_for(lambda: len(feed.asked) == 2, what="the second connection",
                     timeout=30.0)
            assert feed.asked == [0, 20], feed.asked
            assert _tickets.get_ticket(out, name) is None
            fill(w, 20, start=20)
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="streaming, with the backfill in memory")
            t = _tickets.get_ticket(out, name)
            assert t is not None and t["run"] == EARLIER_RUN, t
            assert a.memory_state().rows == 40 and a.memory_state().lost_rows == 0
            assert _tvs(c_all) == [float(i) for i in range(40)]
            wait_for(lambda: a.get_archive_row_number() == 39, what="row 39 archived")
            a.close()
            a = None
            rows, names, meta = _copy_rows(out, name)
            assert rows.column("tv").to_pylist() == [float(i) for i in range(40)], \
                rows.column("tv")
            assert {m[b"sp_run"].decode() for m in meta} == {EARLIER_RUN}, meta
        finally:
            if a is not None:
                a.close()
            feed.close()
            w.close()


@test("a reader with an output archive whose stream took no row (an "
      "earlier writer refused its backfill), and whose writer then starts "
      "again: the stream in the output archive is of the new run")
def _():
    import json as _json
    import socket
    import threading as _th
    import zlib
    from streaming_parquet import _tickets
    from streaming_parquet._feed_server import read_message
    model = sp.create_stream("v2test/norow-model", SCHEMA, publish=True,
                             memory=MemoryOptions(rows=64))
    sock, read = feed_client(model._ticket["feed_port"], "v2test/norow-model")
    hello, _h = read()
    sock.close()
    model.close()
    old = bytearray(hello)               # as a writer from before the live row sent it
    old[6] = 0
    old[32:40] = bytes(8)
    old[12:16] = bytes(4)
    old[12:16] = zlib.crc32(bytes(old)).to_bytes(4, "little")
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    stop = _th.Event()

    def serve():
        srv.settimeout(0.2)
        while not stop.is_set():
            try:
                c, _ = srv.accept()
            except OSError:
                continue
            try:
                c.settimeout(2.0)
                read_message(c, bytearray(4096))     # the request
                c.sendall(old)
                stop.wait(1.0)
            except Exception:
                pass
            finally:
                c.close()
    t = _th.Thread(target=serve, daemon=True)
    t.start()
    name = "v2test/norow"
    a = w = None
    with tempfile.TemporaryDirectory() as tmp:
        arch, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        os.makedirs(out)
        tpath = os.path.join(arch, "tickets", "v2test", "norow.json")
        os.makedirs(os.path.dirname(tpath))
        with open(tpath, "w") as f:          # the earlier writer's ticket
            _json.dump({"name": name, "host": "127.0.0.1",
                        "feed_port": srv.getsockname()[1], "ts": time.time(),
                        "run": "2026-01-01T00-00-00.000000Z"}, f)
        try:
            a = sp.connect(name, input_archive=arch, output_archive=out,
                           backfill=True, memory=MemoryOptions(rows=64),
                           parquet=sp.ParquetOptions(checkpoint_seconds=0.05))
            wait_for(lambda: "backfill" in (a.connection_state().reason or ""),
                     what="the refusal of the backfill")
            assert _tickets.get_ticket(out, name) is None, \
                "a stream that took no row is published"
            # the earlier writer goes, and the writer starts again
            stop.set()
            t.join(timeout=3.0)
            srv.close()
            os.remove(tpath)
            w = OtherProcess("writer", name, arch, tmp)
            w.fill(5)
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams the new run", timeout=40.0)
            wait_for(lambda: a.get_archive_row_number() == 4,
                     what="row 4 in the output archive")
            ticket = _tickets.get_ticket(out, name)
            assert ticket is not None and ticket["run"] == w.run, (ticket, w.run)
            assert a.memory_state().rows == 5 and a.memory_state().lost_rows == 0
            a.close()
            a = None
            folder = os.path.join(out, "streams", "v2test", "norow")
            files = sorted(f for f in os.listdir(folder) if f.endswith(".parquet"))
            assert len(files) == 1, files
            path = os.path.join(folder, files[0])
            assert pq.read_schema(path).metadata[b"sp_run"].decode() == w.run
            assert pq.read_table(path).column("tv").to_pylist() == \
                [0.0, 1.0, 2.0, 3.0, 4.0]
        finally:
            stop.set()
            if a is not None:
                a.close()
            if w is not None:
                w.close()
            t.join(timeout=3.0)
            srv.close()


@test("a reader with an output archive that starts again while its writer "
      "runs on: its files go on from the row after the rows the archive "
      "holds; no row is in the files twice and none is missed; its ticket "
      "says what the archive holds of the run")
def _():
    from streaming_parquet import _tickets
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "v2test/goon"
        w = OtherProcess("writer", name, archive, tmp)
        a = None

        def copier():
            return sp.connect(name, input_archive=archive, output_archive=out,
                              memory=MemoryOptions(rows=500),
                              parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            a = copier()
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams")
            w.fill(20)
            wait_for(lambda: a.get_archive_row_number() == 19, what="row 19 archived")
            a.close()                            # its file ends with rows 0 to 19
            w.fill(15, start=20)                 # rows 20 to 34: no reader has them
            a = copier()
            c = a.read_cursor()                  # the current row: the row of the connection
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the second reader streams")
            # the rows it missed: asked of the writer, and written
            wait_for(lambda: a.get_archive_row_number() == 34, what="row 34 archived")
            t = _tickets.get_ticket(out, name)
            assert t["run"] == w.run and t["archived_row"] >= 19, t
            assert a.memory_state().rows == 15 and a.memory_state().lost_rows == 0, \
                a.memory_state()
            assert _tvs(c) == []                 # a read cursor does not read them
            w.fill(5, start=35)
            wait_for(lambda: a.get_archive_row_number() == 39, what="row 39 archived")
            assert _tvs(c) == [35.0, 36.0, 37.0, 38.0, 39.0]
            a.close()
            a = None
            rows, names, meta = _copy_rows(out, name)
            assert rows.column("tv").to_pylist() == [float(i) for i in range(40)], \
                rows.column("tv")
            assert [int(m[b"sp_base_seq"]) for m in meta] == [0, 20], meta
            assert {m[b"sp_run"].decode() for m in meta} == {w.run}, meta
            # a third start with a backfill: the rows from before the
            # archive cursor are in memory, and not in a file again
            w.fill(4, start=40)
            a = sp.connect(name, input_archive=archive, output_archive=out,
                           memory=MemoryOptions(rows=500), backfill=True,
                           parquet=ParquetOptions(checkpoint_seconds=0.05))
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the third reader streams")
            wait_for(lambda: a.get_archive_row_number() == 43, what="row 43 archived")
            assert a.memory_state().rows == 44 and a.memory_state().lost_rows == 0, \
                a.memory_state()
            assert a.memory_state().rows_only_in_memory == 0, a.memory_state()
            a.close()
            a = None
            rows, names, meta = _copy_rows(out, name)
            assert rows.column("tv").to_pylist() == [float(i) for i in range(44)], \
                rows.column("tv")
            assert [int(m[b"sp_base_seq"]) for m in meta] == [0, 20, 40], meta
        finally:
            if a is not None:
                a.close()
            w.close()


@test("a reader with an output archive that was killed: the next one "
      "finishes its file and goes on from the row after it")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "v2test/killed"
        w = OtherProcess("writer", name, archive, tmp)
        k = OtherProcess("copier", name, archive, tmp, out=out)
        a = None
        try:
            wait_for(lambda: k.look()[0] == "streaming", what="the first reader streams")
            w.fill(20)
            wait_for(lambda: k.do("archived") == "19", what="row 19 in a checkpoint")
            k.kill()                             # no close: a checkpoint and a ticket stay
            w.fill(15, start=20)
            a = sp.connect(name, input_archive=archive, output_archive=out,
                           memory=MemoryOptions(rows=500),
                           parquet=ParquetOptions(checkpoint_seconds=0.05))
            wait_for(lambda: a.connection_state().state == "streaming", timeout=30.0,
                     what="the second reader streams")
            wait_for(lambda: a.get_archive_row_number() == 34, what="row 34 archived")
            assert a.memory_state().lost_rows == 0, a.memory_state()
            a.close()
            a = None
            rows, names, meta = _copy_rows(out, name)
            assert rows.column("tv").to_pylist() == [float(i) for i in range(35)], \
                rows.column("tv")
            assert [int(m[b"sp_base_seq"]) for m in meta] == [0, 20], meta
        finally:
            if a is not None:
                a.close()
            w.close()


@test("a reader with an output archive that starts again after the writer "
      "reused the rows it missed: the hole is counted and said, and the "
      "file goes on from the first row received")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "v2test/hole"
        w = OtherProcess("writer", name, archive, tmp)
        a = None

        def copier():
            return sp.connect(name, input_archive=archive, output_archive=out,
                              memory=MemoryOptions(rows=1000),
                              parquet=ParquetOptions(checkpoint_seconds=0.05))
        try:
            a = copier()
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the reader streams")
            w.fill(20)
            wait_for(lambda: a.get_archive_row_number() == 19, what="row 19 archived")
            a.close()
            for start in range(20, 920, 100):    # the writer's ring holds 500 rows
                w.fill(100, start=start)
            a = copier()
            wait_for(lambda: a.connection_state().state == "streaming",
                     what="the second reader streams")
            wait_for(lambda: a.get_archive_row_number() == 919, what="row 919 archived")
            first = 920 - a.memory_state().rows  # the first row received
            assert 420 <= first < 919, first     # the writer held rows 420 to 919
            assert a.memory_state().lost_rows == first - 20, (a.memory_state(), first)
            a.close()
            a = None
            rows, names, meta = _copy_rows(out, name)
            assert rows.column("tv").to_pylist() == \
                [float(i) for i in range(20)] + [float(i) for i in range(first, 920)], \
                (first, rows.num_rows)
            assert [int(m[b"sp_base_seq"]) for m in meta] == [0, first], meta
        finally:
            if a is not None:
                a.close()
            w.close()


print("\n--- the stream core, side by side ---")

@test("the ticket in the archive is the core's text, with every member")
def _():
    from streaming_parquet import _core
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("v2test/coretk", SCHEMA, archive=tmp,
                             memory=MemoryOptions(rows=500),
                             parquet=ParquetOptions(checkpoint_seconds=0.1))
        fill(s, 10)
        path = os.path.join(tmp, "tickets", "v2test", "coretk.json")
        wait_for(lambda: os.path.exists(path) and
                 sp._tickets.get_ticket(tmp, "v2test/coretk")["files"],
                 what="a ticket that names the unfinished file")
        text = open(path).read()
        t = _core.ticket_from_text(text)
        assert _core.ticket_text(t) == text
        assert set(t) == set(_core.TICKET_FIELDS) | {"files", "unfinished"}, sorted(t)
        assert t["unfinished"] == [f["checkpoint"] for f in t["files"]]


@test("the core refuses a ticket with a member of the wrong kind, naming it")
def _():
    from streaming_parquet import _core
    for text, reason in (('{"port": "8815"}', "port is not a number"),
                         ('{"feed_port": "8815"}', "feed_port is not a number"),
                         ('{"name": 5}', "name is not text"),
                         ('[1]', "not a JSON object"),
                         ('{"files": [{"rows": 1}]}', "no checkpoint")):
        try:
            _core.ticket_from_text(text)
        except _core.TicketError as e:
            assert reason in str(e), (text, e)
        else:
            raise AssertionError(f"{text} was read")
    old = _core.ticket_from_text('{"name": "a", "host": "h", "port": 1, '
                                 '"ts": 5.0, "new": [1]}')
    assert old["host"] == "h" and old["run"] is None and "new" not in old
    try:
        _core.test_set_clock(35.0, 0.0)
        assert _core.ticket_is_stale(old, 30.0)
        _core.test_set_clock(34.9, 0.0)
        assert not _core.ticket_is_stale(old, 30.0)
    finally:
        _core.test_system_clock()


@test("a ticket from a writer before 2026-12 is read: stored_row, stored_at "
      "and upload_seconds are archived_row, archived_at and archive_seconds")
def _():
    from streaming_parquet import _core
    old = _core.ticket_from_text('{"name": "a", "host": "h", "port": 1, "ts": 5.0, '
                                 '"upload_seconds": 15, "stored_row": 995, "stored_at": 4.5}')
    assert (old["archived_row"], old["archived_at"], old["archive_seconds"]) == (995, 4.5, 15), old
    assert not {"stored_row", "stored_at", "upload_seconds"} & set(old)
    # this library writes the new names alone
    text = _core.ticket_text(old)
    assert '"archived_row": 995' in text and "stored_" not in text and "upload_seconds" not in text
    # the new name stands when a ticket has both
    both = _core.ticket_from_text('{"stored_row": 1, "archived_row": 7}')
    assert both["archived_row"] == 7
    # in the archive, where a reader finds it
    with tempfile.TemporaryDirectory() as root:
        path = os.path.join(root, "tickets", "v2test", "before.json")
        os.makedirs(os.path.dirname(path))
        with open(path, "w") as f:
            f.write('{"name": "v2test/before", "host": "h", "port": 1, "ts": 5.0, "stored_row": 41}')
        assert sp._tickets.get_ticket(root, "v2test/before")["archived_row"] == 41


print("\n--- the reader's rules (src/core/sp.h: THE READER) ---")


@test("a ticket of a writer from before the live feed (a Flight port, no feed_port): the reader waits and says to update the writer")
def _():
    import json as _json
    with tempfile.TemporaryDirectory() as root:
        path = os.path.join(root, "tickets", "v2test", "oldwriter.json")
        os.makedirs(os.path.dirname(path))
        with open(path, "w") as f:
            _json.dump({"name": "v2test/oldwriter", "host": "127.0.0.1", "port": 8815,
                        "ts": time.time(), "run": "2026-11-30T00:00:00.000000Z"}, f)
        a = sp.connect("v2test/oldwriter", memory=MemoryOptions(rows=500), input_archive=root)
        st = a.connection_state()
        assert st.state == "waiting", st
        assert "serves no live feed" in st.reason and "Arrow Flight (port 8815)" in st.reason \
            and "update streaming-parquet where the writer runs" in st.reason, st.reason
        a.close()


class _Lines:
    """The log lines of the library while the block runs."""

    def __enter__(self):
        import logging
        self.lines = []
        outer = self

        class H(logging.Handler):
            def emit(self, record):
                outer.lines.append((record.levelname, record.getMessage()))
        self._h = H()
        logging.getLogger("streaming_parquet").addHandler(self._h)
        return self.lines

    def __exit__(self, *exc):
        import logging
        logging.getLogger("streaming_parquet").removeHandler(self._h)


@test("connect: a name whose folder does not exist is an error at once")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        t0 = time.monotonic()
        try:
            sp.connect("no/such/place", input_archive=tmp)
        except ValueError as e:
            assert "connect('no/such/place'): the folder no/such does not exist in the archive " in str(e), e
            assert "made the first time a writer of a stream under no/such runs" in str(e), e
            assert "the folder no/such" in str(e) and "check the path" in str(e), e
        else:
            raise AssertionError("connect waited for a name in no folder")
        assert time.monotonic() - t0 < 1.0
        # a name with no folder is in the archive itself: it waits
        a = sp.connect("alone", input_archive=tmp)
        assert a.connection_state().state == "no-ticket", a.connection_state().state
        a.close()


@test("connect: a name in a folder that exists waits, and says so once")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        s = sp.create_stream("rd/shop/one", flat, archive=tmp)
        try:
            with _Lines() as lines:
                # the folder rd/shop has a ticket: a wrong last part waits
                a = sp.connect("rd/shop/two", input_archive=tmp + "/")      # another archive text: not the local path
                assert a.connection_state().state == "no-ticket", a.connection_state().state
                assert "no ticket for rd/shop/two" in a.connection_state().reason, a.connection_state().reason
                time.sleep(2.3)                                     # two more polls
                said = [m for _lvl, m in lines if "rd/shop/two" in m]
                assert len(said) == 1 and said[0].endswith("no writer is up: waiting for a writer"), said
                a.close()
        finally:
            s.close()
        # the folder has files and no ticket now: still waits
        os.makedirs(os.path.join(tmp, "streams", "rd", "old", "x"))
        a = sp.connect("rd/old/y", input_archive=tmp)
        assert a.connection_state().state == "no-ticket"
        a.close()


@test("connect: a waiting reader finds a stream this process creates later, and waits again when it closes")
def _():
    flat = pa.schema([F('n', pa.int64(), nullable=False)])
    with tempfile.TemporaryDirectory() as tmp:
        other = sp.create_stream("rd/late/other", flat, publish=False)    # the folder exists in this process alone
        a = sp.connect("rd/late/s", input_archive=tmp)
        assert a.connection_state().state == "no-ticket", a.connection_state().state
        s = sp.create_stream("rd/late/s", flat, archive=tmp, publish=False) # internal: no ticket, no live feed
        s.append(pa.record_batch([pa.array(range(10))], schema=flat))
        s.commit()
        wait_for(lambda: a.connection_state().state == "streaming", what="the reader finds the local stream")
        assert a.connection_state().reason is None
        assert a.arrow_table().num_rows == 10
        cur = a.read_cursor()
        s.append(pa.record_batch([pa.array(range(10, 15))], schema=flat))
        s.commit()
        assert [r.n for r in cur] == [10, 11, 12, 13, 14]
        s.close()
        wait_for(lambda: a.connection_state().state == "no-ticket", what="the reader waits again")
        # a new stream of the name: found again, a fresh ring
        s = sp.create_stream("rd/late/s", flat, archive=tmp, publish=False)
        s.append(pa.record_batch([pa.array(range(3))], schema=flat))
        s.commit()
        wait_for(lambda: a.connection_state().state == "streaming" and a.arrow_table().num_rows == 3,
                 what="the reader finds the new local stream")
        a.close()
        assert s.arrow_table().num_rows == 3            # the reader's close leaves the writer's ring
        s.close()
        other.close()


# ---------------------------------------------------------------------------
print(f"\n{'=' * 50}")
print(f"Results: {passed} passed, {failed} failed")
if errors:
    print(f"Failed: {', '.join(errors)}")
    sys.exit(1)
print("All tests passed!")
