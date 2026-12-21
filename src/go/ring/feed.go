package ring

// The live feed (arrow_ring.h: THE LIVE FEED): a ring's rows as
// messages for a reader's ring. The core makes and reads every message;
// this file passes them. The stream package moves them on a socket.

/*
#include <stdlib.h>
#include "arrow_ring.h"

// The schema of a HELLO message, and the text of an ERROR message, as
// an offset into the message: C code puts no pointer to Go memory into
// Go memory.
static int feed_hello_schema(const void *msg, int64_t len, int64_t *off,
                             int64_t *schema_len, Report *report) {
  const void *schema = NULL;
  int st = ar_feed_hello_read(msg, len, &schema, schema_len, report);
  if (st == REPORT_OK) *off = (const char *)schema - (const char *)msg;
  return st;
}

// What a feed's call answers, in C memory: a call that passed the
// address of a Go variable would move that variable to the heap, an
// allocation for each message.
typedef struct {
  const void *msg;
  int64_t len, rows;
} FeedOut;

static int feed_error_text(const void *msg, int64_t len, int64_t *off,
                           int64_t *text_len, Report *report) {
  const char *text = NULL;
  int st = ar_feed_error_read(msg, len, &text, text_len, report);
  if (st == REPORT_OK) *off = text - (const char *)msg;
  return st;
}
*/
import "C"

import (
	"time"
	"unsafe"
)

// The length of a message's header, and the kinds of message.
const (
	FeedHeaderBytes = int(C.AR_FEED_HEADER_BYTES)
	FeedRequestKind = int(C.AR_FEED_REQUEST)
	FeedHelloKind   = int(C.AR_FEED_HELLO)
	FeedRowsKind    = int(C.AR_FEED_ROWS)
	FeedErrorKind   = int(C.AR_FEED_ERROR)
)

// The times of the two hosts (arrow_ring.h).
var (
	FeedQuiet = seconds(C.AR_FEED_QUIET_SECONDS)
	FeedLost  = seconds(C.AR_FEED_LOST_SECONDS)
	FeedSend  = seconds(C.AR_FEED_SEND_SECONDS)
	FeedPin   = seconds(C.AR_FEED_PIN_SECONDS)
)

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// FeedHeader is what a message's header says.
type FeedHeader struct {
	Kind      int
	BodyBytes int64 // the bytes that follow the header
	Row       int64 // by kind: the first row wanted, the row the feed begins at, a message's first row
	Revision  int64 // the writer's ticket revision
	Rows      int64
	LiveRow   int64 // a HELLO's: the writer's next row when it opened the feed; -1 when it does not say
}

// bytesPtr is the address of b's first byte for a call into the core,
// nil for no bytes.
func bytesPtr(b []byte) unsafe.Pointer {
	if len(b) == 0 {
		return nil
	}
	return unsafe.Pointer(&b[0])
}

// ReadFeedHeader reads a header: the first FeedHeaderBytes of a message.
func ReadFeedHeader(header []byte) (FeedHeader, error) {
	if len(header) < FeedHeaderBytes {
		return FeedHeader{}, &Error{Status: "refused", Detail: "live feed: " +
			"fewer bytes than a header"}
	}
	var h C.ArFeedHeader
	rep := getReport()
	if err := readErr(rep, C.ar_feed_header(bytesPtr(header), &h, rep)); err != nil {
		return FeedHeader{}, err
	}
	return FeedHeader{Kind: int(h.kind), BodyBytes: int64(h.body_bytes),
		Row: int64(h.row), Revision: int64(h.revision), Rows: int64(h.rows),
		LiveRow: int64(h.live_row)}, nil
}

// ---- the reader's side ----

// FeedFirstRow is the row a reader asks for in its REQUEST: the
// earliest row that anything in its process needs. With a ring that
// took a feed of this run of the writer, that ring's next row. With no
// ring yet (nil), or one that took no feed: row 0 for a backfill; else
// neededRow when it is 0 or more (the row the reader's files go on
// from); else -1, the writer's next row. The rule is the core's
// (arrow_ring.h, THE LIVE FEED).
func FeedFirstRow(r *Ring, backfill bool, neededRow int64) int64 {
	b := C.int(0)
	if backfill {
		b = 1
	}
	if r == nil {
		return int64(C.ar_feed_first_row(nil, b, C.int64_t(neededRow)))
	}
	return int64(C.ar_feed_first_row(r.c, b, C.int64_t(neededRow)))
}

// LiveRow is the live row of the feed this ring took last: its writer's
// next row when the connection was made. -1 when the writer did not
// say, and for a ring that took no feed.
func (r *Ring) LiveRow() int64 { return int64(C.ar_feed_live_row(r.c)) }

// CaughtUp reports whether this ring has every row up to the live row
// of the feed it took last (arrow_ring.h: ar_feed_caught_up): its
// reader is streaming from then.
func (r *Ring) CaughtUp() bool { return C.ar_feed_caught_up(r.c) != 0 }

// ReadCursorStart is the row a read cursor of this ring begins at
// (arrow_ring.h: ar_read_cursor_start). waited: the cursor was made
// while the stream was not streaming.
func (r *Ring) ReadCursorStart(fromOldest, waited bool, nextRow int64) int64 {
	o, b := C.int(0), C.int(0)
	if fromOldest {
		o = 1
	}
	if waited {
		b = 1
	}
	return int64(C.ar_read_cursor_start(r.c, o, b, C.int64_t(nextRow)))
}

// NewFeedRequest is the REQUEST message: the stream's name, the first
// row wanted (FeedFirstRow) and the columns wanted, in the order wanted
// (none: all).
func NewFeedRequest(name string, firstRow int64, columns []string) ([]byte, error) {
	cname := C.CString(name)
	defer C.free(unsafe.Pointer(cname))
	var ccols **C.char
	if len(columns) > 0 {
		ccols = (**C.char)(C.malloc(C.size_t(len(columns)) * C.size_t(unsafe.Sizeof(cname))))
		defer C.free(unsafe.Pointer(ccols))
		list := unsafe.Slice(ccols, len(columns))
		for i, c := range columns {
			list[i] = C.CString(c)
			defer C.free(unsafe.Pointer(list[i]))
		}
	}
	var out unsafe.Pointer
	var n C.int64_t
	rep := getReport()
	if err := readErr(rep, C.ar_feed_request(cname, C.int64_t(firstRow), ccols,
		C.int32_t(len(columns)), &out, &n, rep)); err != nil {
		return nil, err
	}
	defer C.ar_feed_free(out)
	return C.GoBytes(out, C.int(n)), nil
}

// ReadFeedHello answers the schema bytes of a HELLO message: a part of
// msg. The header has the row the feed begins at.
func ReadFeedHello(msg []byte) ([]byte, error) {
	var off, n C.int64_t
	rep := getReport()
	if err := readErr(rep, C.feed_hello_schema(bytesPtr(msg), C.int64_t(len(msg)),
		&off, &n, rep)); err != nil {
		return nil, err
	}
	return msg[int(off) : int(off)+int(n)], nil
}

// ReadFeedError answers the text of an ERROR message.
func ReadFeedError(msg []byte) (string, error) {
	var off, n C.int64_t
	rep := getReport()
	if err := readErr(rep, C.feed_error_text(bytesPtr(msg), C.int64_t(len(msg)),
		&off, &n, rep)); err != nil {
		return "", err
	}
	return string(msg[int(off) : int(off)+int(n)]), nil
}

// CheckFeed is nil when the ring, which the reader made from the
// HELLO's schema, has the leaves the HELLO lists.
func (r *Ring) CheckFeed(hello []byte) error {
	rep := getReport()
	return readErr(rep, C.ar_feed_check(r.c, bytesPtr(hello), C.int64_t(len(hello)), rep))
}

// BeginFeed is CheckFeed, and then the ring's next row is the row the
// HELLO's feed begins at, when that is above it: a new ring begins
// where its feed does. The ring keeps the HELLO's live row. backfill:
// the reader asked for one; an error when the HELLO does not say its
// live row (a writer from before it). The ring's writer goroutine
// calls it.
func (r *Ring) BeginFeed(hello []byte, backfill bool) error {
	b := C.int(0)
	if backfill {
		b = 1
	}
	st := C.ar_feed_begin(r.c, bytesPtr(hello), C.int64_t(len(hello)), b, r.wr)
	r.said() // a jump in the row numbers of a ring with rows makes a line
	if st != C.REPORT_OK {
		return r.werr()
	}
	return nil
}

// ApplyFeed puts the rows of a ROWS message into the ring, at the row
// numbers the message gives, and commits them. The ring's writer
// goroutine calls it. IsPinStalled when a pin holds a slot the rows
// need: the ring is as it was, and the caller waits and calls again
// with the same message.
func (r *Ring) ApplyFeed(msg []byte) error {
	st := C.ar_feed_apply(r.c, bytesPtr(msg), C.int64_t(len(msg)), r.wr)
	r.said() // a jump in the row numbers makes a line
	if st != C.REPORT_OK {
		return r.werr()
	}
	return nil
}

// ---- the writer's side ----

// FeedRequest is a REQUEST message, read. Close it.
type FeedRequest struct {
	c        *C.ArFeedRequest
	Name     string
	FirstRow int64
	Columns  []string
}

func ReadFeedRequest(msg []byte) (*FeedRequest, error) {
	var c *C.ArFeedRequest
	rep := getReport()
	if err := readErr(rep, C.ar_feed_request_read(bytesPtr(msg), C.int64_t(len(msg)),
		&c, rep)); err != nil {
		return nil, err
	}
	q := &FeedRequest{c: c, Name: C.GoString(C.ar_feed_request_name(c)),
		FirstRow: int64(C.ar_feed_request_first_row(c))}
	for i := C.int32_t(0); i < C.ar_feed_request_column_count(c); i++ {
		q.Columns = append(q.Columns, C.GoString(C.ar_feed_request_column(c, i)))
	}
	return q, nil
}

func (q *FeedRequest) Close() {
	if q.c != nil {
		C.ar_feed_request_free(q.c)
		q.c = nil
	}
}

// NewFeedError is the ERROR message: a writer sends it in place of
// HELLO and closes the connection.
func NewFeedError(text string) ([]byte, error) {
	ctext := C.CString(text)
	defer C.free(unsafe.Pointer(ctext))
	var out unsafe.Pointer
	var n C.int64_t
	rep := getReport()
	if err := readErr(rep, C.ar_feed_error(ctext, &out, &n, rep)); err != nil {
		return nil, err
	}
	defer C.ar_feed_free(out)
	return C.GoBytes(out, C.int(n)), nil
}

// Feed is what one reader is sent: the leaves of the columns it asked
// for, the next row to send, and the buffer its messages are made in.
// One for each connection, used by that connection's goroutine alone.
// Close it.
type Feed struct {
	c   *C.ArFeed
	rep *C.Report  // this goroutine's Report: C memory
	out *C.FeedOut // what a call answers: C memory
}

// OpenFeed makes the feed of a request on this ring. bufferBytes: the
// size of its buffer, 0 for the core's (1 MiB).
func (r *Ring) OpenFeed(q *FeedRequest, bufferBytes int64) (*Feed, error) {
	var c *C.ArFeed
	rep := getReport()
	if err := readErr(rep, C.ar_feed_open(r.c, q.c, C.int64_t(bufferBytes), &c, rep)); err != nil {
		return nil, err
	}
	return &Feed{c: c, rep: (*C.Report)(C.malloc(C.sizeof_Report)),
		out: (*C.FeedOut)(C.malloc(C.sizeof_FeedOut))}, nil
}

func (f *Feed) Close() {
	if f.c != nil {
		C.ar_feed_close(f.c)
		C.free(unsafe.Pointer(f.rep))
		C.free(unsafe.Pointer(f.out))
		f.c, f.rep, f.out = nil, nil, nil
	}
}

// NextRow is the row of the feed's next message.
func (f *Feed) NextRow() int64 { return int64(C.ar_feed_next_row(f.c)) }

// Hello is the HELLO message, in the feed's buffer: valid until the
// feed's next call. The core writes the schema of the feed's columns in
// it (an Arrow IPC schema message), from the schema the ring was made
// with.
func (f *Feed) Hello(revision int64) ([]byte, error) {
	if C.ar_feed_hello(f.c, C.int64_t(revision), &f.out.msg, &f.out.len,
		f.rep) != C.REPORT_OK {
		return nil, coreErr(f.rep)
	}
	return unsafe.Slice((*byte)(f.out.msg), int(f.out.len)), nil
}

// Next is the next ROWS message, in the feed's buffer: the rows from
// the feed's next row to the newest committed row, or as many as the
// buffer holds. It is valid until the feed's next call. With no row to
// send, rows is 0 and the message carries the revision alone. It makes
// no allocation.
func (f *Feed) Next(revision int64) (msg []byte, rows int64, err error) {
	if C.ar_feed_next(f.c, C.int64_t(revision), &f.out.msg, &f.out.len,
		&f.out.rows, f.rep) != C.REPORT_OK {
		return nil, 0, coreErr(f.rep)
	}
	return unsafe.Slice((*byte)(f.out.msg), int(f.out.len)), int64(f.out.rows), nil
}
