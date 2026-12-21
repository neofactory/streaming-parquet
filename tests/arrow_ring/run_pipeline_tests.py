"""Pipeline tests for arrow_ring: parquet files, the DuckDB
archive+memory union view (the watermark seam, under a live writer), and
the live feed's messages over a real socket.

Run:  python3 packages/arrow_ring/run_pipeline_tests.py

These prove the platform end-to-end before streaming_parquet builds on it:
ring -> record set -> parquet row groups -> DuckDB, ring -> live feed ->
ring, and the single-view invariant (every seq exactly once across the
flush seam, no duplicates, no gaps).
"""

import os
import sys
import tempfile
import threading
import time
import traceback

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [os.path.join(REPO, "src", "python"),
                os.path.join(REPO, "tests")]

from arrow_ring import Ring

F = pa.field
SCHEMA = pa.schema([F('seq', pa.int64(), nullable=False),
                    F('tv', pa.float64(), nullable=False),
                    F('label', pa.utf8(), nullable=False)])


def all_rows(ring):
    """A record set over every row the ring holds."""
    return ring.pin(0, ring.newest_seq + 1)


def fill(ring, count, start=0):
    for i in range(start, start + count):
        row = ring.get_mutable_row()
        row.seq = i
        row.tv = i * 0.5
        row.label = f'v{i}'
    ring.commit()


# ---- parquet ---------------------------------------------------------------

def test_parquet_write_and_duckdb_readback():
    ring = Ring(SCHEMA, capacity=256)
    fill(ring, 100)
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'archive-0.parquet')
        with all_rows(ring) as rs:
            pq.write_table(rs.table, path)
        got = duckdb.sql(
            f"SELECT count(*) c, min(seq) mn, max(seq) mx, sum(tv) s "
            f"FROM read_parquet('{path}')").fetchall()[0]
        assert got == (100, 0, 99, sum(i * 0.5 for i in range(100))), got
        labels = duckdb.sql(
            f"SELECT label FROM read_parquet('{path}') "
            f"WHERE seq = 42").fetchall()[0]
        assert labels == ('v42',)


def test_parquet_rotation_row_groups():
    # One file per flushed region -- the per-cycle capture pattern.
    ring = Ring(SCHEMA, capacity=256)
    with tempfile.TemporaryDirectory() as tmp:
        files = []
        wm = -1                     # last flushed seq (the watermark)
        for cycle in range(4):
            fill(ring, 50, start=(wm + 1))
            with all_rows(ring) as rs:
                t = rs.table.filter(pc.greater(rs.table['seq'], wm))
                path = os.path.join(tmp, f'archive-{cycle}.parquet')
                pq.write_table(t, path)
                files.append(path)
                wm = rs.hi - 1
        total = duckdb.sql(
            f"SELECT count(*), count(DISTINCT seq), max(seq) "
            f"FROM read_parquet({files!r})").fetchall()[0]
        assert total == (200, 200, 199), total


# ---- the union view: archive + hot, one seam, zero dupes/gaps ---------------

def test_union_view_invariant_under_live_writer():
    """THE invariant of the whole design: at any instant,
    parquet(seq <= watermark) UNION ALL memory(seq > watermark) contains
    every committed seq exactly once. Checked repeatedly while a writer
    thread runs.

    The two readers are the ones the library has. The archive pins the
    rows after its watermark and no others, and keeps the pin of one
    pass until it has the pin of the next: the writer waits only when
    it is a whole ring ahead of the archive, so no row is recycled
    before it is in a file. The memory side is the standing relation,
    which pins one chunk at a time."""
    N = 3000
    ring = Ring(SCHEMA, capacity=512)
    write_errors = []

    def writer():
        try:
            i = 0
            while i < N:
                burst = min(7, N - i)
                for _ in range(burst):
                    row = ring.get_mutable_row(block_s=2.0)
                    row.seq = i
                    row.tv = i * 0.5
                    row.label = f'v{i}'
                    i += 1
                ring.commit()
                time.sleep(0.0005)
        except Exception as e:
            write_errors.append(e)

    with tempfile.TemporaryDirectory() as tmp:
        con = duckdb.connect()
        con.register('live', ring.get_dynamic_relation())
        files = []
        wm = -1
        checks = 0
        held = None
        t = threading.Thread(target=writer)
        t.start()
        while wm < N - 1 and not write_errors:
            rel = ring.pin(wm + 1, N)
            if len(rel) == 0:
                rel.release()
                time.sleep(0.0005)
                continue
            assert rel.lo == wm + 1, \
                f"rows recycled before the archive had them: " \
                f"lo={rel.lo} wm={wm}"
            if held is not None:
                held.release()
            held = rel
            path = os.path.join(tmp, f'archive-{len(files)}.parquet')
            pq.write_table(rel.table, path)
            files.append(path)
            # The seam moves with the flush: the query below uses the
            # watermark of the archive it reads.
            wm = rel.hi - 1
            q = (f"SELECT count(*), count(DISTINCT seq), min(seq), max(seq) "
                 f"FROM (SELECT seq FROM read_parquet({files!r}) "
                 f"      UNION ALL "
                 f"      SELECT seq FROM live WHERE seq > {wm})")
            cnt, dst, mn, mx = con.sql(q).fetchall()[0]
            assert cnt == dst == mx + 1 and mn == 0 and mx >= wm, \
                f"view broke: count={cnt} distinct={dst} min={mn} max={mx}"
            checks += 1
        if held is not None:
            held.release()
        t.join()
        assert not write_errors, write_errors[0]
        # Final: the archive alone holds everything exactly once.
        cnt, dst, mx = duckdb.sql(
            f"SELECT count(*), count(DISTINCT seq), max(seq) "
            f"FROM read_parquet({files!r})").fetchall()[0]
        assert (cnt, dst, mx) == (N, N, N - 1), (cnt, dst, mx)
        assert checks > 10, f"only {checks} live checks ran"


def test_duckdb_query_over_hot_relation():
    ring = Ring(SCHEMA, capacity=256)
    fill(ring, 200)
    with all_rows(ring) as rs:
        con = duckdb.connect()
        con.register('hot', rs.table)
        got = con.sql("SELECT sum(tv) FROM hot "
                      "WHERE seq BETWEEN 50 AND 59").fetchall()[0][0]
        assert got == sum(i * 0.5 for i in range(50, 60))
        top = con.sql("SELECT label FROM hot ORDER BY tv DESC "
                      "LIMIT 1").fetchall()[0]
        assert top == ('v199',)


def test_dynamic_relation_standing_view():
    # Register ONCE; every query sees current data, as of its own scan.
    ring = Ring(SCHEMA, capacity=256)
    fill(ring, 50)
    con = duckdb.connect()
    con.register('live', ring.get_dynamic_relation())
    assert con.sql("SELECT max(seq) FROM live").fetchall()[0][0] == 49
    fill(ring, 50, start=50)
    assert con.sql("SELECT max(seq) FROM live").fetchall()[0][0] == 99
    assert con.sql("SELECT count(*) FROM live").fetchall()[0][0] == 100
    # a scan in flight pins nothing between chunks: the writer wraps the
    # ring while a query that reads memory LAST waits on a slow source
    fill(ring, 156, start=100)            # full: 256 rows, seq 0..255
    slow_rows = pa.table({'k': pa.array(range(5), type=pa.int64())})

    class Slow:
        def __arrow_c_stream__(self, requested_schema=None):
            def gen():
                for i in range(5):
                    time.sleep(0.2)       # 1 s in all, while the writer wraps
                    fill(ring, 60, start=256 + i * 60)
                    yield slow_rows.slice(i, 1).to_batches()[0]
            return pa.RecordBatchReader.from_batches(
                slow_rows.schema, gen()).__arrow_c_stream__(requested_schema)
    con.register('slow', Slow())
    n_slow, n_live = con.sql(
        "SELECT (SELECT count(*) FROM slow), (SELECT count(*) FROM live)"
    ).fetchall()[0]
    assert n_slow == 5 and n_live == 256  # memory read as of its own scan
    assert ring.newest_seq == 555         # the writer never waited
    # writer keeps running; view keeps answering (pins self-release)
    for i in range(556, 856):
        row = ring.get_mutable_row(block_s=1.0)
        row.seq = i; row.tv = i * 0.5; row.label = f'v{i}'
        ring.commit()
        if i % 50 == 0:
            assert con.sql("SELECT max(seq) FROM live").fetchall()[0][0] == i


# ---- the live feed on loopback: the real wire -------------------------------

def test_hello_schema_is_the_cores_and_arrow_reads_it():
    """The schema of a HELLO is written by the ring's core. pyarrow reads
    it as the schema the ring was made with: every type the ring takes,
    each field's metadata, and the schema's metadata; for chosen
    columns, their fields in the order asked, with no schema metadata."""
    from arrow_ring import _feed
    F = pa.field
    fields = [
        F('i8', pa.int8(), nullable=False), F('i16', pa.int16()),
        F('i32', pa.int32(), nullable=False), F('i64', pa.int64()),
        F('u8', pa.uint8()), F('u16', pa.uint16(), nullable=False),
        F('u32', pa.uint32()), F('u64', pa.uint64()),
        F('f16', pa.float16()), F('f32', pa.float32()),
        F('f64', pa.float64(), nullable=False,
          metadata={'unit': 'mm', 'note': 'déjà vu', 'empty': ''}),
        F('flag', pa.bool_()),
        F('d32', pa.date32()), F('d64', pa.date64()),
        F('t_s', pa.time32('s')), F('t_ms', pa.time32('ms')),
        F('t_us', pa.time64('us')), F('t_ns', pa.time64('ns')),
        F('ts_s', pa.timestamp('s')), F('ts_ms', pa.timestamp('ms', tz='UTC')),
        F('ts_us', pa.timestamp('us', tz='America/Chicago'), nullable=False),
        F('ts_ns', pa.timestamp('ns')),
        F('dur_s', pa.duration('s')), F('dur_ms', pa.duration('ms')),
        F('dur_us', pa.duration('us')), F('dur_ns', pa.duration('ns')),
        F('dec', pa.decimal128(10, 2)), F('dec256', pa.decimal256(40, 5)),
        F('fixed', pa.binary(16)), F('nothing', pa.binary(0)),
        F('s', pa.string(), nullable=False), F('ls', pa.large_string()),
        F('b', pa.binary()), F('lb', pa.large_binary()),
        F('list', pa.list_(pa.float64())),
        F('llist', pa.large_list(pa.int32())),
        F('list_named', pa.list_(F('element', pa.int16(), nullable=False)),
          metadata={'k': 'v'}),
        F('pair', pa.list_(pa.uint16(), 2)),
        F('times', pa.list_(pa.timestamp('us', tz='UTC'))),
        F('servo', pa.struct([
            F('pos', pa.int32(), nullable=False),
            F('inner', pa.struct([F('name', pa.string()),
                                  F('samples', pa.list_(pa.float32()))]),
              nullable=False),
            F('vel', pa.float64(), metadata={'unit': 'mm/s'})]),
          nullable=False),
        F('', pa.int32()),                       # a field with no name
    ]
    schema = pa.schema(fields, metadata={'made_by': 'the test', 'bytes': b'\x00\x01\xff'})

    def hello_schema(ring, columns):
        message = _feed.request('t/schema', -1, columns)
        request = _feed.Request(message, len(message))
        feed = _feed.Feed(ring, request)
        try:
            hello = bytes(feed.hello(1))
            data = bytes(_feed.hello_schema(hello, len(hello)))
            assert data[:4] == b'\xff\xff\xff\xff' and len(data) % 8 == 0, data[:8]
            return pa.ipc.read_schema(pa.py_buffer(data))
        finally:
            feed.close()
            request.close()

    ring = Ring(schema, 16)
    got = hello_schema(ring, None)
    assert got.equals(schema, check_metadata=True), \
        [(a, b) for a, b in zip(got, schema) if not a.equals(b, check_metadata=True)] \
        or (got.metadata, schema.metadata)
    assert got.metadata == schema.metadata, got.metadata
    assert got.field('f64').metadata == {b'unit': b'mm', b'note': 'déjà vu'.encode(),
                                         b'empty': b''}
    # a reader's ring made from it gives the same schema again: a
    # connected stream with an output archive sends what it was sent
    assert hello_schema(Ring(got, 16), None).equals(schema, check_metadata=True)

    part = hello_schema(ring, ['servo', 's', 'list_named', 'f64'])
    want = pa.schema([schema.field('servo'), schema.field('s'),
                      schema.field('list_named'), schema.field('f64')])
    assert part.equals(want, check_metadata=True), part
    assert part.metadata is None, part.metadata

    # a schema with no metadata at all
    plain = pa.schema([F('n', pa.int64(), nullable=False), F('x', pa.float64())])
    got = hello_schema(Ring(plain, 16), None)
    assert got.equals(plain, check_metadata=True) and got.metadata is None, got


def test_live_feed_loopback_ring_to_ring():
    """Ring A's rows go to ring B as the live feed's messages, over a
    real TCP socket, while A's writer commits. This is the remote
    reader's path of streaming_parquet minus ticket discovery."""
    import socket
    from arrow_ring import _feed
    a = Ring(SCHEMA, capacity=1024)       # the reader stays in its newest quarter
    fill(a, 150)
    listener = socket.create_server(("127.0.0.1", 0))
    port = listener.getsockname()[1]

    def read(sock, n):
        got = bytearray()
        while len(got) < n:
            part = sock.recv(n - len(got))
            assert part, "the connection closed"
            got += part
        return got

    def read_message(sock):
        head = read(sock, _feed.HEADER_BYTES)
        h = _feed.header(head)
        return head + read(sock, h.body_bytes), h

    done = threading.Event()

    def serve():
        sock, _ = listener.accept()
        with sock:
            message, _ = read_message(sock)
            request = _feed.Request(message, len(message))
            feed = _feed.Feed(a, request, 4096)   # a small buffer: several messages
            sock.sendall(feed.hello(1))
            while not done.is_set() or feed.next_row <= a.newest_seq:
                message, rows = feed.next(1)
                if rows:
                    sock.sendall(message)
                else:
                    time.sleep(0.001)
            feed.close()
            request.close()

    server = threading.Thread(target=serve, daemon=True)
    server.start()
    try:
        with socket.create_connection(("127.0.0.1", port)) as sock:
            sock.sendall(_feed.request("hot", 0))
            hello, h = read_message(sock)
            assert h.kind == _feed.HELLO and h.row == 0
            schema = pa.ipc.read_schema(pa.py_buffer(_feed.hello_schema(hello, len(hello))))
            assert schema.equals(SCHEMA)
            b = Ring(schema, capacity=256)
            b.check_feed(hello, len(hello))
            fill(a, 50, start=150)                # the writer goes on
            done.set()
            messages = 0
            while b.newest_seq < 199:
                message, h = read_message(sock)
                assert h.kind == _feed.ROWS and h.row == b.newest_seq + 1
                b.apply_feed(message, len(message))
                messages += 1
            assert messages > 1
        with all_rows(b) as rs_b:
            with all_rows(a) as rs_a:
                assert rs_b.table.to_pylist() == rs_a.table.to_pylist()
        assert b.read_row(149).label == 'v149'
    finally:
        done.set()
        server.join(timeout=5.0)
        listener.close()


def main():
    tests = [(name, fn) for name, fn in sorted(globals().items())
             if name.startswith('test_') and callable(fn)]
    failed = []
    for name, fn in tests:
        t0 = time.monotonic()
        try:
            fn()
            print(f"  PASS {name} ({time.monotonic() - t0:.1f}s)")
        except Exception:
            failed.append(name)
            print(f"  FAIL {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
