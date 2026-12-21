"""The live feed (arrow_ring.h: THE LIVE FEED): a ring's rows as
messages for a reader's ring.

The core makes and reads every message; this module passes them. The
streaming_parquet package moves them on a socket (_feed_server.py for
a writer, _connect.py for a reader). The reader's two calls on its own
ring are Ring.begin_feed (Ring.check_feed is its check) and Ring.apply_feed.
"""

from ._binding import ffi, lib, _check, _report

REQUEST, HELLO, ROWS, ERROR = 1, 2, 3, 4     # ArFeedKind

_numbers = ffi.new("ArFeedNumbers *")
lib.ar_feed_numbers(_numbers)
#: the length of a message's header
HEADER_BYTES = _numbers.header_bytes
#: the times of the two hosts, in seconds (arrow_ring.h says what each is)
QUIET_SECONDS = _numbers.quiet_seconds
LOST_SECONDS = _numbers.lost_seconds
SEND_SECONDS = _numbers.send_seconds
PIN_SECONDS = _numbers.pin_seconds


class Header:
    """What a message's header says."""
    __slots__ = ("kind", "body_bytes", "row", "revision", "rows", "live_row")

    def __repr__(self):
        return (f"Header(kind={self.kind}, body_bytes={self.body_bytes}, "
                f"row={self.row}, revision={self.revision}, rows={self.rows}, "
                f"live_row={self.live_row})")


def header(buffer):
    """Read a header: the first HEADER_BYTES of the buffer."""
    if len(buffer) < HEADER_BYTES:
        raise RuntimeError("live feed: fewer bytes than a header")
    out = ffi.new("ArFeedHeader *")
    r = _report()
    _check(lib.ar_feed_header(ffi.from_buffer(buffer), out, r), r)
    h = Header()
    h.kind, h.body_bytes, h.row = out.kind, out.body_bytes, out.row
    h.revision, h.rows = out.revision, out.rows
    h.live_row = out.live_row       # a HELLO's; -1 when its writer does not say
    return h


def _take(out, n):
    """The bytes of a message the core allocated, which is freed."""
    try:
        return bytes(ffi.buffer(out[0], n[0]))
    finally:
        lib.ar_feed_free(out[0])


# ---- the reader's side ----

def first_row(ring, backfill=False, needed_row=-1):
    """The row a reader asks for in its REQUEST: the earliest row that
    anything in its process needs. With a ring that took a feed of this
    run of the writer, that ring's next row. With no ring yet (None), or
    one that took no feed: row 0 for a backfill; else `needed_row` when
    it is 0 or more (the row the reader's files go on from); else -1,
    the writer's next row. The rule is the core's (arrow_ring.h, THE
    LIVE FEED)."""
    if ring is None:
        return lib.ar_feed_first_row(ffi.NULL, 1 if backfill else 0, needed_row)
    return ring.feed_first_row(backfill, needed_row)


def request(name, first_row=-1, columns=None):
    """The REQUEST message: the stream's name, the first row wanted
    (first_row() says which) and the columns wanted, in the order wanted
    (None: all)."""
    keep = [ffi.new("char[]", c.encode("utf-8")) for c in columns or ()]
    out, n = ffi.new("void **"), ffi.new("int64_t *")
    r = _report()
    _check(lib.ar_feed_request(name.encode("utf-8"), first_row,
                               ffi.new("const char *[]", keep) if keep else ffi.NULL,
                               len(keep), out, n, r), r)
    return _take(out, n)


def hello_schema(message, length):
    """The schema bytes of a HELLO message (the first `length` bytes of
    the buffer `message`). The header has the row the feed begins at."""
    schema, n = ffi.new("const void **"), ffi.new("int64_t *")
    r = _report()
    _check(lib.ar_feed_hello_read(ffi.from_buffer(message), length, schema, n, r), r)
    return bytes(ffi.buffer(schema[0], n[0]))


def error_text(message, length):
    """The text of an ERROR message."""
    text, n = ffi.new("const char **"), ffi.new("int64_t *")
    r = _report()
    _check(lib.ar_feed_error_read(ffi.from_buffer(message), length, text, n, r), r)
    return bytes(ffi.buffer(text[0], n[0])).decode("utf-8", "replace")


# ---- the writer's side ----

def error(text):
    """The ERROR message: a writer sends it in place of HELLO and
    closes the connection."""
    out, n = ffi.new("void **"), ffi.new("int64_t *")
    r = _report()
    _check(lib.ar_feed_error(text.encode("utf-8"), out, n, r), r)
    return _take(out, n)


class Request:
    """A REQUEST message, read. close() it."""

    _c = None                            # until __init__ has read it

    def __init__(self, message, length):
        out = ffi.new("ArFeedRequest **")
        r = _report()
        _check(lib.ar_feed_request_read(ffi.from_buffer(message), length, out, r), r)
        self._c = c = out[0]
        self.name = ffi.string(lib.ar_feed_request_name(c)).decode("utf-8")
        self.first_row = lib.ar_feed_request_first_row(c)
        self.columns = [
            ffi.string(lib.ar_feed_request_column(c, i)).decode("utf-8")
            for i in range(lib.ar_feed_request_column_count(c))] or None

    def close(self):
        c, self._c = self._c, None
        if c is not None:
            lib.ar_feed_request_free(c)

    __del__ = close


class Feed:
    """What one reader is sent: the leaves of the columns it asked for,
    the next row to send, and the buffer its messages are made in. One
    for each connection, used by that connection's thread alone.
    close() it."""

    _c = None                            # until __init__ has opened it

    def __init__(self, ring, request, buffer_bytes=0):
        out = ffi.new("ArFeed **")
        r = _report()
        _check(lib.ar_feed_open(ring._c, request._c, buffer_bytes, out, r), r)
        self._c = out[0]
        self._ring = ring                # the feed is in the ring's memory
        self._report = ffi.new("Report *")
        self._message = ffi.new("const void **")
        self._len = ffi.new("int64_t *")
        self._rows = ffi.new("int64_t *")

    def close(self):
        c, self._c = self._c, None
        if c is not None:
            lib.ar_feed_close(c)

    __del__ = close

    @property
    def next_row(self):
        """The row of the feed's next message."""
        return lib.ar_feed_next_row(self._c)

    def hello(self, revision):
        """The HELLO message, in the feed's buffer: valid until the
        feed's next call. The core writes the schema of the feed's
        columns in it (an Arrow IPC schema message), from the schema
        the ring was made with."""
        r = self._report
        _check(lib.ar_feed_hello(self._c, revision, self._message, self._len, r), r)
        return ffi.buffer(self._message[0], self._len[0])

    def next(self, revision):
        """(the next ROWS message, its rows). The message is in the
        feed's buffer: the rows from the feed's next row to the newest
        committed row, or as many as the buffer holds; valid until the
        feed's next call. With no row to send, rows is 0 and the message
        carries the revision alone."""
        r = self._report
        _check(lib.ar_feed_next(self._c, revision, self._message, self._len,
                                self._rows, r), r)
        return ffi.buffer(self._message[0], self._len[0]), self._rows[0]
