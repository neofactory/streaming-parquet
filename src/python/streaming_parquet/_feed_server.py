"""The live feed's server: readers get the newest rows.

One listening socket for the process. A reader connects, names a stream
in a REQUEST message, gets a HELLO message with the schema and then a
ROWS message for each commit. The ring's core makes and reads every
message (src/core/arrow_ring.h: THE LIVE FEED; arrow_ring/_feed.py);
this module moves the bytes.

One thread and one feed for each connection. The feed has the
connection's one buffer and its next row. A commit sets the
connection's event; its thread has the core fill the buffer with the
rows since its last message and writes the buffer to the socket. While
a write is in progress, later commits collect, and go in the next
message. So a reader that keeps up gets a message for each commit, and
a reader on a slow path gets fewer and larger ones. A feed holds a pin
on the ring for the copy alone, never during a write, and it copies no
row of the oldest quarter of a full ring, which the writer reuses next
(arrow_ring.h: THE MARGIN): a reader does not hold the writer. A reader
more than three quarters of the ring behind is sent the rows from there
on. A reader that takes nothing for SEND_SECONDS is closed; it connects
again through the ticket.

Until 2026-12 this was an Arrow Flight server (gRPC), where a reader
asked for each answer. The Go host (src/go/streaming/feedserver.go)
serves the same messages.
"""

import socket
import threading
import time

import pyarrow as pa

from arrow_ring import _feed

from ._diag import _diag

#: the most bytes of a REQUEST's body: a name and column names
REQUEST_MOST = 1 << 20


def read_message(sock, buf, most=0):
    """Read one message from the socket into `buf`, a bytearray.
    Returns (the buffer, the message's length, its header): the buffer
    is a larger one when `buf` could not hold the message. most: the
    most bytes of a body this caller takes, 0 for the core's limit.
    Raises ConnectionError when the other side closed, and the socket's
    timeout when no byte came in time."""
    _read(sock, buf, 0, _feed.HEADER_BYTES)
    h = _feed.header(buf)
    if most and h.body_bytes > most:
        raise RuntimeError(f"live feed: a message with a body of "
                           f"{h.body_bytes} bytes where at most {most} belong")
    n = _feed.HEADER_BYTES + h.body_bytes
    if len(buf) < n:
        grown = bytearray(max(n, 2 * len(buf)))
        grown[:_feed.HEADER_BYTES] = buf[:_feed.HEADER_BYTES]
        buf = grown
    _read(sock, buf, _feed.HEADER_BYTES, n)
    return buf, n, h


def _read(sock, buf, lo, hi):
    with memoryview(buf) as view:
        while lo < hi:
            got = sock.recv_into(view[lo:hi])
            if got == 0:
                raise ConnectionError("the other side closed the connection")
            lo += got


def schema_bytes(schema):
    """A schema as a HELLO carries it: an Arrow IPC schema message."""
    return schema.serialize().to_pybytes()


def schema_from_bytes(data):
    return pa.ipc.read_schema(pa.py_buffer(data))


def end(sock):
    """End a connection that another thread reads or writes: that
    thread's call returns, and that thread closes the socket. (A socket
    closed under a thread that waits in it does not wake the thread,
    and its number can go to a new socket, which the thread would then
    read.)"""
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class _Connection:
    """One reader's connection."""
    __slots__ = ("sock", "wake", "stop")

    def __init__(self, sock):
        self.sock = sock
        self.wake = threading.Event()    # rows were committed
        self.stop = False                # the stream is no longer published


def one_name_one_stream(name):
    """Why a process cannot serve two streams of one name: a stream it
    writes and a connected stream with an output archive, or two such
    connected streams."""
    return (f"stream {name!r}: this process serves a stream of this name on "
            f"its live feed already (a stream it writes, or a connected "
            f"stream with an output archive), and a name is one stream "
            f"there. Connect to {name!r} with an output archive from "
            f"another process")


class _StreamInfo:
    """A published stream: its schema, the Stream its rows are read
    from, and its readers' connections."""

    def __init__(self, name, schema, stream_ref):
        self.name = name
        self.schema = schema
        self.schema_bytes = schema_bytes(schema)
        self.stream_ref = stream_ref
        self.lock = threading.Lock()
        self.conns = ()                  # replaced, never changed: notify reads it with no lock
        self.closed = False

    def notify(self):
        for conn in self.conns:
            conn.wake.set()

    def close(self):
        with self.lock:
            self.closed = True
            conns, self.conns = self.conns, ()
        for conn in conns:
            conn.stop = True
            conn.wake.set()
            end(conn.sock)               # ends a write in progress


class FeedServer:
    """The live feed of this process's published streams. One for each
    process, started on the first create_stream() call."""

    def __init__(self, host="0.0.0.0", port=0):
        self._streams = {}               # name -> _StreamInfo
        self._lock = threading.Lock()
        self._socks = set()              # every open connection
        self._shutting_down = False
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen(128)
        self.port = self._listener.getsockname()[1]
        self._accepting = threading.Thread(target=self._accept, daemon=True,
                                           name="sp-feed-accept")
        self._accepting.start()

    def register_stream(self, name, schema, stream_ref):
        with self._lock:
            other = self._streams.get(name)
            if other is not None and other.stream_ref is not stream_ref:
                raise ValueError(one_name_one_stream(name))
            self._streams[name] = _StreamInfo(name, schema, stream_ref)

    def unregister_stream(self, name):
        """Remove the stream and close its readers' connections. The
        readers connect again through the ticket: a closed writer must
        look closed."""
        with self._lock:
            info = self._streams.pop(name, None)
        if info is not None:
            info.close()

    def notify(self, name):
        """Rows committed, or the ticket changed: wake the stream's
        connections. Called from commit; cheap."""
        info = self._streams.get(name)
        if info is not None and info.conns:
            info.notify()

    def _accept(self):
        while True:
            try:
                sock, addr = self._listener.accept()
            except OSError as e:
                if self._shutting_down:
                    return
                _diag.error(f"live feed: port {self.port} cannot take a "
                            f"connection: {e}")
                time.sleep(0.1)
                continue
            with self._lock:
                if self._shutting_down:
                    sock.close()
                    return
                self._socks.add(sock)
            threading.Thread(target=self._serve, args=(sock, f"{addr[0]}:{addr[1]}"),
                             daemon=True, name="sp-feed-reader").start()

    def _refuse(self, sock, peer, text):
        _diag.warning(f"live feed: the reader at {peer} is refused: {text}")
        try:
            sock.settimeout(_feed.SEND_SECONDS)
            sock.sendall(_feed.error(text))
        except OSError:
            pass

    def _serve(self, sock, peer):
        """One connection's thread: the request, the HELLO, and then
        the rows until the reader goes or the stream closes."""
        info = conn = feed = request = None
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(_feed.LOST_SECONDS)
            try:
                buf, n, _ = read_message(sock, bytearray(4096), REQUEST_MOST)
            except Exception as e:
                # not a reader of the live feed, or one that went at once
                if not self._shutting_down:
                    _diag.warning(f"live feed: no request from {peer}: {e}")
                return
            try:
                request = _feed.Request(buf, n)
            except Exception as e:
                self._refuse(sock, peer, str(e))
                return
            name = request.name
            with self._lock:
                info = self._streams.get(name)
            if info is None:
                self._refuse(sock, peer, f"the process at port {self.port} writes "
                                         f"no published stream named {name}")
                return
            stream = info.stream_ref
            schema = info.schema_bytes
            if request.columns is not None:
                # a column the stream has not is refused by the feed, below
                schema = schema_bytes(pa.schema(
                    [info.schema.field(c) for c in request.columns
                     if info.schema.get_field_index(c) >= 0]))
            # The feed is opened and the connection listed in one hold of
            # the stream's lock: close(), which holds it too, has either
            # closed this connection or finds none of this thread's.
            with info.lock:
                if info.closed:
                    self._refuse(sock, peer, f"stream {name} closed")
                    return
                try:
                    feed = _feed.Feed(stream._ring, request)
                except Exception as e:
                    self._refuse(sock, peer, f"stream {name}: {e}")
                    return
                conn = _Connection(sock)
                info.conns = info.conns + (conn,)
            _diag.info(f"[{name}] READER {peer}: connected, from row "
                       f"{feed.next_row}")
            self._rows(stream, conn, feed, schema)
        except Exception as e:
            if conn is None or not conn.stop:
                _diag.info(f"[{info.name if info else '?'}] live feed: the "
                           f"reader at {peer} is gone: {e}")
        finally:
            if conn is not None:
                with info.lock:
                    info.conns = tuple(c for c in info.conns if c is not conn)
            if feed is not None:
                feed.close()
            if request is not None:
                request.close()
            with self._lock:
                self._socks.discard(sock)
            sock.close()

    def _rows(self, stream, conn, feed, schema):
        """Send the reader the HELLO and then its rows, until the
        connection fails or the stream closes. told: the ticket
        revision the reader has."""
        sock = conn.sock
        sock.settimeout(_feed.SEND_SECONDS)
        told = stream._ticket_revision
        sock.sendall(feed.hello(told, schema))
        sent = time.monotonic()
        while not conn.stop:
            revision = stream._ticket_revision
            message, rows = feed.next(revision)
            now = time.monotonic()
            if rows or revision != told or now - sent >= _feed.QUIET_SECONDS:
                # With no row the message has the revision alone: the
                # ticket changed, or nothing was sent for QUIET_SECONDS
                # and the reader is told that the writer is there.
                sock.sendall(message)
                sent, told = now, revision
                if rows:
                    continue             # rows committed during the write go now
            conn.wake.wait(_feed.QUIET_SECONDS - (now - sent))
            conn.wake.clear()

    def shutdown(self):
        """Close the socket and every connection (called from the
        module's close)."""
        self._shutting_down = True
        with self._lock:
            names = list(self._streams)
        for name in names:
            self.unregister_stream(name)
        # a thread waiting in accept() does not return when another
        # thread closes the socket: a connection wakes it
        try:
            socket.create_connection(("127.0.0.1", self.port), timeout=1.0).close()
        except OSError:
            pass
        self._listener.close()
        with self._lock:
            socks = list(self._socks)
        for sock in socks:
            end(sock)
        self._accepting.join(timeout=2.0)


def start_feed_server():
    """Start a FeedServer on a port the system gives. Returns (server,
    port)."""
    server = FeedServer()
    return server, server.port
