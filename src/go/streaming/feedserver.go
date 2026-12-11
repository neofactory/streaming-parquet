package streaming

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// The live feed's face: readers get the newest rows.
//
// One listening socket for the process. A reader connects, names a
// stream in a REQUEST message, gets a HELLO message with the schema and
// then a ROWS message for each commit (the ring's core makes and reads
// every message: arrow_ring.h, THE LIVE FEED). This file moves the
// bytes.
//
// One goroutine and one feed (ring.Feed) for each connection. The feed
// has the connection's one buffer and its next row. A commit wakes the
// goroutine with a send that does not block and allocates nothing; the
// goroutine has the core fill the buffer with the rows since its last
// message and writes the buffer to the socket. While a write is in
// progress, later commits collect, and go in the next message. So a
// reader that keeps up gets a message for each commit, and a reader on
// a slow path gets fewer and larger ones. A feed holds a pin on the
// ring for the copy alone, never during a write, and it copies no row
// of the oldest quarter of a full ring, which the writer reuses next
// (arrow_ring.h: THE MARGIN): a reader does not hold the writer. A
// reader more than three quarters of the ring behind is sent the rows
// from there on. A reader that takes nothing for ring.FeedSend is
// closed; it connects again through the ticket.
//
// Until 2026-12 this was an Arrow Flight server (gRPC): one call for
// each answer, which made the schema three times and about 2,500
// objects for each row sent of a 177-column stream. The same messages
// are in the Python package (_feed_server.py).

// the most bytes of a REQUEST's body: a name and column names
const feedRequestMost = 1 << 20

// feedFace is the process's live feed: the socket, and the published
// streams by name.
type feedFace struct {
	ln   net.Listener
	port int
	log  *slog.Logger

	mu      sync.Mutex
	streams map[string]*liveFeed
	conns   map[net.Conn]struct{} // every open connection
	closed  bool
	done    sync.WaitGroup
}

// liveFeed is one published stream in the face: its connections.
type liveFeed struct {
	stream *Stream
	schema []byte // the stream's schema, as a HELLO carries it

	mu     sync.Mutex
	conns  []*feedConn
	closed bool
	// what a commit reads, with no lock: the connections to wake
	list atomic.Pointer[[]*feedConn]
}

// feedConn is one reader's connection.
type feedConn struct {
	conn net.Conn
	wake chan struct{} // holds one: rows were committed
	stop chan struct{} // closed when the stream is no longer published
}

// newFeedFace listens at addr; "" means any free port on every
// interface, the ticket announces it. A fixed address serves a process
// found by a name (DNS) and a port its readers know.
func newFeedFace(addr string, log *slog.Logger) (*feedFace, error) {
	if addr == "" {
		addr = "0.0.0.0:0"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	f := &feedFace{ln: ln, port: ln.Addr().(*net.TCPAddr).Port, log: log,
		streams: map[string]*liveFeed{}, conns: map[net.Conn]struct{}{}}
	f.done.Add(1)
	go f.accept()
	return f, nil
}

// schemaBytes is a schema as a HELLO carries it: an Arrow IPC schema
// message, which the Python package reads too.
func schemaBytes(schema *arrow.Schema) ([]byte, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func schemaFromBytes(b []byte) (*arrow.Schema, error) {
	r, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer r.Release()
	return r.Schema(), nil
}

// register publishes a stream in the face.
func (f *feedFace) register(s *Stream) (*liveFeed, error) {
	schema, err := schemaBytes(s.ring.Schema())
	if err != nil {
		return nil, fmt.Errorf("stream %s: its schema as bytes: %w", s.Name, err)
	}
	lf := &liveFeed{stream: s, schema: schema}
	f.mu.Lock()
	defer f.mu.Unlock()
	if other := f.streams[s.Name]; other != nil && other.stream != s {
		return nil, fmt.Errorf("%s", oneNameOneStream(s.Name))
	}
	f.streams[s.Name] = lf
	return lf, nil
}

// oneNameOneStream says why a process cannot serve two streams of one
// name: a stream it writes and a connected stream with an output
// archive, or two such connected streams.
func oneNameOneStream(name string) string {
	return fmt.Sprintf("stream %s: this process serves a stream of this "+
		"name on its live feed already (a stream it writes, or a connected "+
		"stream with an output archive), and a name is one stream there. "+
		"Connect to %s with an output archive from another process", name, name)
}

// unregister removes the stream and closes its readers' connections.
// The readers connect again through the ticket: a closed writer must
// look closed. After it no goroutine of the face opens a feed on the
// stream's ring.
func (f *feedFace) unregister(lf *liveFeed) {
	f.mu.Lock()
	if f.streams[lf.stream.Name] == lf {
		delete(f.streams, lf.stream.Name)
	}
	f.mu.Unlock()
	lf.mu.Lock()
	lf.closed = true
	for _, c := range lf.conns {
		close(c.stop)
		c.conn.Close() // ends a write in progress
	}
	lf.conns = nil
	lf.list.Store(nil)
	lf.mu.Unlock()
}

// notify wakes the stream's connections: rows were committed. It takes
// no lock, never blocks and allocates nothing.
func (lf *liveFeed) notify() {
	list := lf.list.Load()
	if list == nil {
		return
	}
	for _, c := range *list {
		select {
		case c.wake <- struct{}{}:
		default: // a wake is already waiting
		}
	}
}

// publish gives a commit the connections as they are now. The caller
// holds mu.
func (lf *liveFeed) publish() {
	if len(lf.conns) == 0 {
		lf.list.Store(nil)
		return
	}
	list := append([]*feedConn(nil), lf.conns...)
	lf.list.Store(&list)
}

func (lf *liveFeed) remove(c *feedConn) {
	lf.mu.Lock()
	for i, x := range lf.conns {
		if x == c {
			lf.conns = append(lf.conns[:i], lf.conns[i+1:]...)
			break
		}
	}
	lf.publish()
	lf.mu.Unlock()
}

func (f *feedFace) accept() {
	defer f.done.Done()
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			f.log.Error(fmt.Sprintf("live feed: port %d cannot take a "+
				"connection: %v", f.port, err))
			time.Sleep(100 * time.Millisecond)
			continue
		}
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			conn.Close()
			return
		}
		f.conns[conn] = struct{}{}
		f.done.Add(1)
		f.mu.Unlock()
		go f.serve(conn)
	}
}

// readBytes fills p from the connection. The read is given up when no
// byte comes for ring.FeedLost: the time is from byte to byte, so a
// large message on a slow path is not a lost connection.
func readBytes(conn net.Conn, p []byte) error {
	for got := 0; got < len(p); {
		conn.SetReadDeadline(time.Now().Add(ring.FeedLost))
		n, err := conn.Read(p[got:])
		got += n
		if err != nil && got < len(p) {
			if err == io.EOF && got > 0 {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
	}
	return nil
}

// readFeedMessage reads one message from the connection into *buf,
// which grows to hold it: its bytes and its header. most: the most
// bytes of a body this caller takes, 0 for the core's limit. A
// connection that gives no byte for ring.FeedLost is an error.
func readFeedMessage(conn net.Conn, buf *[]byte, most int64) ([]byte, ring.FeedHeader, error) {
	if cap(*buf) < ring.FeedHeaderBytes {
		*buf = make([]byte, 4096)
	}
	head := (*buf)[:ring.FeedHeaderBytes]
	if err := readBytes(conn, head); err != nil {
		return nil, ring.FeedHeader{}, err
	}
	h, err := ring.ReadFeedHeader(head)
	if err != nil {
		return nil, h, err
	}
	if most > 0 && h.BodyBytes > most {
		return nil, h, fmt.Errorf("live feed: a message with a body of %d "+
			"bytes where at most %d belong", h.BodyBytes, most)
	}
	n := ring.FeedHeaderBytes + int(h.BodyBytes)
	if cap(*buf) < n {
		grown := make([]byte, n)
		copy(grown, head)
		*buf = grown
	}
	msg := (*buf)[:n]
	if err := readBytes(conn, msg[ring.FeedHeaderBytes:]); err != nil {
		return nil, h, err
	}
	return msg, h, nil
}

// serve is one connection's goroutine: the request, the HELLO, and then
// the rows until the reader goes or the stream closes.
func (f *feedFace) serve(conn net.Conn) {
	defer f.done.Done()
	defer func() {
		f.mu.Lock()
		delete(f.conns, conn)
		f.mu.Unlock()
		conn.Close()
	}()
	who := conn.RemoteAddr().String()
	refuse := func(text string) {
		f.log.Warn(fmt.Sprintf("live feed: the reader at %s is refused: %s", who, text))
		if msg, err := ring.NewFeedError(text); err == nil {
			conn.SetWriteDeadline(time.Now().Add(ring.FeedSend))
			conn.Write(msg)
		}
	}

	var buf []byte
	msg, _, err := readFeedMessage(conn, &buf, feedRequestMost)
	if err != nil {
		// not a reader of the live feed, or one that went at once
		f.log.Warn(fmt.Sprintf("live feed: no request from %s: %v", who, err))
		return
	}
	conn.SetReadDeadline(time.Time{})
	q, err := ring.ReadFeedRequest(msg)
	if err != nil {
		refuse(err.Error())
		return
	}
	defer q.Close()
	f.mu.Lock()
	lf := f.streams[q.Name]
	f.mu.Unlock()
	if lf == nil {
		refuse(fmt.Sprintf("the process at port %d writes no published "+
			"stream named %s", f.port, q.Name))
		return
	}
	s := lf.stream
	schema := lf.schema
	if len(q.Columns) > 0 {
		all := s.ring.Schema()
		fields := make([]arrow.Field, 0, len(q.Columns))
		for _, name := range q.Columns {
			if idx := all.FieldIndices(name); len(idx) > 0 {
				fields = append(fields, all.Field(idx[0]))
			}
		}
		// a column the stream has not is refused by OpenFeed, below
		if schema, err = schemaBytes(arrow.NewSchema(fields, nil)); err != nil {
			refuse(fmt.Sprintf("stream %s: the schema of the columns as bytes: %v", q.Name, err))
			return
		}
	}

	// The feed is opened and the connection listed in one hold of the
	// stream's lock: unregister, which holds it too, has either closed
	// this connection or finds the stream's ring not yet in use here.
	c := &feedConn{conn: conn, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	lf.mu.Lock()
	if lf.closed {
		lf.mu.Unlock()
		refuse(fmt.Sprintf("stream %s closed", q.Name))
		return
	}
	feed, err := s.ring.OpenFeed(q, 0)
	if err != nil {
		lf.mu.Unlock()
		refuse(fmt.Sprintf("stream %s: %v", q.Name, err))
		return
	}
	lf.conns = append(lf.conns, c)
	lf.publish()
	lf.mu.Unlock()
	defer feed.Close()
	defer lf.remove(c)

	revision := s.ticketRevision.Load()
	hello, err := feed.Hello(revision, schema)
	if err == nil {
		conn.SetWriteDeadline(time.Now().Add(ring.FeedSend))
		_, err = conn.Write(hello)
	}
	if err == nil {
		err = lf.rows(c, feed, revision)
	}
	select {
	case <-c.stop: // the stream closed: nothing to say
	default:
		if err != nil {
			f.log.Info(fmt.Sprintf("[%s] live feed: the reader at %s is gone: %v",
				s.Name, who, err))
		}
	}
}

// rows sends the reader its rows until the connection fails or the
// stream closes. told: the ticket revision the reader has. In the loop:
// no lock, no allocation.
func (lf *liveFeed) rows(c *feedConn, feed *ring.Feed, told int64) error {
	s := lf.stream
	timer := time.NewTimer(ring.FeedQuiet)
	defer timer.Stop()
	sent := time.Now()
	for {
		revision := s.ticketRevision.Load()
		msg, rows, err := feed.Next(revision)
		if err != nil {
			return err
		}
		now := time.Now()
		if rows > 0 || revision != told || now.Sub(sent) >= ring.FeedQuiet {
			// With no row the message has the revision alone: the ticket
			// changed, or nothing was sent for FeedQuiet and the reader
			// is told that the writer is there.
			c.conn.SetWriteDeadline(now.Add(ring.FeedSend))
			if _, err := c.conn.Write(msg); err != nil {
				return err
			}
			sent, told = now, revision
			if rows > 0 {
				continue // rows committed during the write go now
			}
		}
		timer.Reset(ring.FeedQuiet - now.Sub(sent))
		select {
		case <-c.wake:
		case <-timer.C:
		case <-c.stop:
			return nil
		}
	}
}

// shutdown closes the socket and every connection, and waits for their
// goroutines.
func (f *feedFace) shutdown() {
	f.mu.Lock()
	f.closed = true
	streams := make([]*liveFeed, 0, len(f.streams))
	for _, lf := range f.streams {
		streams = append(streams, lf)
	}
	f.mu.Unlock()
	for _, lf := range streams {
		f.unregister(lf)
	}
	f.ln.Close()
	f.mu.Lock()
	for conn := range f.conns {
		conn.Close()
	}
	f.mu.Unlock()
	f.done.Wait()
}
