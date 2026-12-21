#!/usr/bin/env python3
"""The C sender (src/c/sp_sender.h): a C program writes a stream and
sends its rows, and the Python and Go packages read it.

    python3 tests/c_sender/run_tests.py

The tests build the example program (src/c/sender_example.c) plainly,
under AddressSanitizer + UBSan and under ThreadSanitizer, and the Go
program stream-compat. Each test runs the C program as the stream's
writer.
"""
import os
import platform
import subprocess
import sys
import tempfile
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "src", "python"))
os.environ.pop("STREAMING_PARQUET_ARCHIVE", None)

import streaming_parquet as sp                      # noqa: E402
from streaming_parquet import _core, _tickets       # noqa: E402

C = os.path.join(REPO, "src", "c")
GO = os.path.join(REPO, "src", "go")
BUILD = tempfile.mkdtemp(prefix="sp-c-sender-")
for target in ("all", "san", "tsan"):
    r = subprocess.run(["make", "-C", C, f"OUT={BUILD}", target],
                       capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout + r.stderr)
        sys.exit(1)
PLAIN = [os.path.join(BUILD, "sender_example_bin")]
ASAN = [os.path.join(BUILD, "sender_example_san_bin")]
TSAN = [os.path.join(BUILD, "sender_example_tsan_bin")]
if platform.system() == "Linux":
    # ThreadSanitizer needs the address layout it was built for
    TSAN = ["setarch", platform.machine(), "-R"] + TSAN
GO_BIN = os.path.join(BUILD, "stream-compat-bin")
r = subprocess.run(["go", "build", "-o", GO_BIN, "./cmd/stream-compat"],
                   cwd=GO, capture_output=True, text=True)
if r.returncode != 0:
    print(r.stdout + r.stderr)
    sys.exit(1)

passed = failed = 0
errors = []


def test(name):
    def deco(fn):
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
        return fn
    return deco


def wait_for(cond, what, seconds=20.0):
    deadline = time.monotonic() + seconds
    while not cond():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)


class Sender:
    """The C program as a stream's writer."""

    def __init__(self, archive, name, rows, hold, readers=0, program=PLAIN):
        self.proc = subprocess.Popen(
            program + [archive, name, str(rows), str(hold), str(readers)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        said = self.proc.stdout.readline().split()
        if not said or said[0] != "READY":
            raise AssertionError(f"the C sender did not start: {said} "
                                 f"{self.proc.stderr.read()}")
        self.run, self.port = said[2], int(said[5])

    def end(self, seconds=60):
        """(its output, its stderr) when it has ended; it must end well."""
        out, err = self.proc.communicate(timeout=seconds)
        assert self.proc.returncode == 0, (self.proc.returncode, err[-2000:])
        return out, err

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()


def rows_of(stream):
    t = stream.arrow_table()
    return t.column("n").to_pylist(), t


print("\n--- the C sender ---")


@test("a C sender's stream: its ticket is the core's, a Python reader gets "
      "every row with no gap (the sender closes at once after its last "
      "commit), and the ticket goes when the sender closes")
def _():
    with tempfile.TemporaryDirectory() as archive:
        name = "c/first"
        w = Sender(archive, name, 3000, 0, readers=1)
        try:
            path = os.path.join(archive, "tickets", "c", "first.json")
            text = open(path).read()
            t = _core.ticket_from_text(text)
            assert t["name"] == name and t["feed_port"] == w.port and \
                t["run"] == w.run and t["port"] is None, t
            assert t["beat_seconds"] == 60 and t["stale_after"] == 180 and \
                t["revision"] == 1, t
            assert t["files"] == [] and t["unfinished"] == [], t
            assert _core.ticket_text(t) == text, (_core.ticket_text(t), text)
            assert sp.list_streams(archive) == [name]
            a = sp.connect(name, input_archive=archive)
            wait_for(lambda: a.get_newest_row_number() == 2999, "row 2999")
            n, table = rows_of(a)
            assert n == list(range(3000)), (n[:3], len(n))
            assert table.column("s").to_pylist()[-1] == "row-2999"
            assert table.column("x").to_pylist()[10] == 5.0
            assert table.schema.names == ["n", "x", "s"] and \
                not table.schema.field("n").nullable, table.schema
            out, _err = w.end()
            assert "WROTE 2999" in out, out
            assert not os.path.exists(path), "the ticket stays after the close"
            wait_for(lambda: a.connection_state().state != "streaming",
                     "the reader sees that the writer closed")
            a.close()
        finally:
            w.kill()


@test("a C sender sends chosen columns, and a reader that connects late "
      "begins at the sender's next row")
def _():
    with tempfile.TemporaryDirectory() as archive:
        name = "c/columns"
        w = Sender(archive, name, 20000, 1.0)       # 4 seconds of rows
        try:
            wait_for(lambda: os.path.exists(os.path.join(
                archive, "tickets", "c", "columns.json")), "the ticket")
            time.sleep(0.5)                         # rows are written already
            a = sp.connect(name, input_archive=archive, columns=["s", "n"])
            wait_for(lambda: a.get_newest_row_number() == 19999, "row 19999")
            n, table = rows_of(a)
            assert table.schema.names == ["s", "n"], table.schema
            assert n[0] > 0 and n == list(range(n[0], 20000)), (n[0], len(n))
            assert table.column("s").to_pylist()[0] == f"row-{n[0]}"
            a.close()
            w.end()
        finally:
            w.kill()


@test("one writer for a stream: a second C sender is refused while the "
      "first runs, and so is a Python writer; each refusal is the core's "
      "and names the holder")
def _():
    with tempfile.TemporaryDirectory() as archive:
        name = "c/one"
        w = Sender(archive, name, 100, 3.0)
        try:
            second = subprocess.run(PLAIN + [archive, name, "10", "0"],
                                    capture_output=True, text=True, timeout=30)
            assert second.returncode == 1, second
            assert ('sp_sender_open("c/one"): another process on this server '
                    'writes this stream') in second.stderr and \
                f"pid {w.proc.pid}" in second.stderr, second.stderr
            try:
                sp.create_stream(name, pa.schema([("n", pa.int64())]), archive=archive)
            except RuntimeError as e:
                assert "another process on this server writes this stream" in str(e) \
                    and f"pid {w.proc.pid}" in str(e), e
            else:
                raise AssertionError("a Python writer took the C sender's stream")
            w.end()
            # the lock is free again
            again = subprocess.run(PLAIN + [archive, name, "10", "0"],
                                   capture_output=True, text=True, timeout=30)
            assert again.returncode == 0, again.stderr
        finally:
            w.kill()


@test("a Go reader reads a C sender's stream: every row, no gap")
def _():
    with tempfile.TemporaryDirectory() as archive:
        name = "c/go"
        w = Sender(archive, name, 3000, 2.0, readers=1)
        try:
            r = subprocess.run([GO_BIN, "connect", archive, name, "3000"],
                               capture_output=True, text=True, timeout=60)
            assert r.returncode == 0, r.stderr
            first, last = (int(v) for v in r.stdout.split()[:2])
            assert (first, last) == (0, 2999), r.stdout
            w.end()
        finally:
            w.kill()


@test("a backfill from a C sender: a Python reader and a Go reader that "
      "connect after its rows were written get the rows it still holds; a "
      "read cursor begins at the row of the connection; a reader with no "
      "backfill gets none of them")
def _():
    with tempfile.TemporaryDirectory() as archive:
        name = "c/backfill"
        w = Sender(archive, name, 3000, 6.0)
        a = p = None
        try:
            wrote = w.proc.stdout.readline()        # every row is committed
            assert wrote.split() == ["WROTE", "2999"], wrote
            a = sp.connect(name, input_archive=archive, backfill=True,
                           memory=sp.MemoryOptions(rows=20000))
            early = a.read_cursor()
            everything = a.read_cursor(from_oldest=True)
            wait_for(lambda: a.get_newest_row_number() == 2999, "row 2999")
            n, table = rows_of(a)
            assert n == list(range(3000)), (n[:3], len(n))
            assert [r.n for r in early] == [] and early.lost == 0
            assert [r.n for r in everything] == n and everything.lost == 0
            assert [r.n for r in a.read_cursor()] == []
            r = subprocess.run([GO_BIN, "connect-backfill", archive, name, "2999"],
                               capture_output=True, text=True, timeout=60)
            assert r.returncode == 0, r.stderr
            assert r.stdout.split() == ["0", "2999", "0", "3000"], r.stdout
            p = sp.connect(name, input_archive=archive)
            wait_for(lambda: p.connection_state().state == "streaming",
                     "the reader with no backfill streams")
            time.sleep(0.3)
            assert p.memory_state().rows == 0, p.memory_state()
            assert [r.n for r in p.read_cursor(from_oldest=True)] == []
        finally:
            for x in (a, p):
                if x is not None:
                    x.close()
            w.kill()


@test("the daisy chain: a C sender writes no file; this process connects "
      "with an output archive and is the stream's writer there (ticket, "
      "live feed, files with the sender's run, catalog); a Go reader reads "
      "the output archive")
def _():
    with tempfile.TemporaryDirectory() as tmp:
        archive, out = os.path.join(tmp, "in"), os.path.join(tmp, "out")
        name = "c/chain"
        w = Sender(archive, name, 10000, 2.0, readers=1)
        a = third = None
        try:
            a = sp.connect(name, input_archive=archive, output_archive=out,
                           memory=sp.MemoryOptions(rows=20000),
                           parquet=sp.ParquetOptions(row_group_rows=500,
                                                     checkpoint_seconds=0.1))
            wait_for(lambda: _tickets.get_ticket(out, name) is not None,
                     "this process's ticket in the output archive")
            t = _tickets.get_ticket(out, name)
            assert t["run"] == w.run and t["feed_port"] == sp._feed_port, t
            third = subprocess.Popen([GO_BIN, "connect", out, name, "10000"],
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                     text=True)
            o, err = third.communicate(timeout=60)
            assert third.returncode == 0, err
            first, last = (int(v) for v in o.split()[:2])
            assert last == 9999, (first, last)     # the Go process checked: no gap
            wait_for(lambda: a.get_archive_row_number() == 9999,
                     "row 9999 in the output archive")
            w.end()
        finally:
            if a is not None:
                a.close()
            if third is not None and third.poll() is None:
                third.kill()
            w.kill()
        # the sender wrote its ticket and its lock, and no file
        made = sorted(os.path.relpath(os.path.join(d, f), archive)
                      for d, _dirs, files in os.walk(archive) for f in files)
        assert made == [os.path.join("streams", "c", "chain", "writer.lock")], made
        folder = os.path.join(out, "streams", "c", "chain")
        names = sorted(f for f in os.listdir(folder) if f.endswith(".parquet"))
        n, runs = [], set()
        for f in names:
            n += pq.read_table(os.path.join(folder, f)).column("n").to_pylist()
            runs.add(pq.read_schema(os.path.join(folder, f)).metadata[b"sp_run"].decode())
        assert n == list(range(10000)), (len(n), n[:3])
        assert runs == {w.run}, (runs, w.run)
        assert os.path.exists(os.path.join(folder, "catalog.sqlite"))


def under(program, what):
    """The C program under a sanitizer, with two readers that come and
    go while it writes: it ends well and the sanitizer has no finding."""
    with tempfile.TemporaryDirectory() as archive:
        name = "c/sanitizer"
        w = Sender(archive, name, 20000, 1.0, readers=1, program=program)
        try:
            a = sp.connect(name, input_archive=archive)
            wait_for(lambda: a.get_newest_row_number() >= 2000, "rows at the reader",
                     seconds=60)
            go = subprocess.run([GO_BIN, "connect", archive, name, "8000"],
                                capture_output=True, text=True, timeout=120)
            assert go.returncode == 0, go.stderr
            a.close()                                # a reader goes while rows are sent
            b = sp.connect(name, input_archive=archive, columns=["n"])
            wait_for(lambda: b.get_newest_row_number() == 19999, "row 19999",
                     seconds=120)
            n, _table = rows_of(b)
            assert n == list(range(n[0], 20000)), (n[0], len(n))
            _out, err = w.end(seconds=120)
            b.close()
            assert what not in err and "runtime error" not in err, err[-3000:]
        finally:
            w.kill()


@test("the C sender under AddressSanitizer and UBSan: readers come and go, "
      "no finding")
def _():
    under(ASAN, "AddressSanitizer")


@test("the C sender under ThreadSanitizer: readers come and go, no finding")
def _():
    under(TSAN, "ThreadSanitizer")


sp.close()
print(f"\n{'=' * 50}")
print(f"Results: {passed} passed, {failed} failed")
if errors:
    print(f"Failed: {', '.join(errors)}")
    sys.exit(1)
print("All tests passed!")
