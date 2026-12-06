package ring

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

// feedOf opens a feed on w as a reader's REQUEST asks.
func feedOf(t *testing.T, w *Ring, firstRow int64, columns []string, bufferBytes int64) *Feed {
	t.Helper()
	req, err := NewFeedRequest("t/feed", firstRow, columns)
	if err != nil {
		t.Fatal(err)
	}
	h, err := ReadFeedHeader(req)
	if err != nil || h.Kind != FeedRequestKind || h.Row != firstRow ||
		int(h.BodyBytes) != len(req)-FeedHeaderBytes {
		t.Fatalf("the request's header: %+v, %v", h, err)
	}
	q, err := ReadFeedRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if q.Name != "t/feed" || q.FirstRow != firstRow || fmt.Sprint(q.Columns) != fmt.Sprint(columns) {
		t.Fatalf("the request read back: %+v", q)
	}
	f, err := w.OpenFeed(q, bufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// A writer's rows reach a reader's ring through the feed's messages,
// at the writer's row numbers; a pin on the reader's ring refuses a
// message and leaves the ring as it was, and the same message is taken
// after it.
func TestFeedRoundTrip(t *testing.T) {
	w, err := NewRing(testSchema(), 512, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	rd, err := NewRing(testSchema(), 64, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	fill(t, w, 0, 40)
	f := feedOf(t, w, 0, nil, 0)
	defer f.Close()

	hello, err := f.Hello(7, []byte("the schema's bytes"))
	if err != nil {
		t.Fatal(err)
	}
	hello = append([]byte(nil), hello...) // the feed's buffer is used again
	h, err := ReadFeedHeader(hello)
	if err != nil || h.Kind != FeedHelloKind || h.Row != 0 || h.Revision != 7 {
		t.Fatalf("the HELLO's header: %+v, %v", h, err)
	}
	if schema, err := ReadFeedHello(hello); err != nil || string(schema) != "the schema's bytes" {
		t.Fatalf("the HELLO's schema: %q, %v", schema, err)
	}
	if err := rd.CheckFeed(hello); err != nil {
		t.Fatalf("a ring of the feed's schema: %v", err)
	}
	other, _ := NewRing(arrow.NewSchema([]arrow.Field{
		{Name: "n", Type: arrow.PrimitiveTypes.Int32}}, nil), 8, nil)
	defer other.Close()
	if err := other.CheckFeed(hello); err == nil {
		t.Fatal("a ring of another schema takes the feed")
	}

	msg, rows, err := f.Next(7)
	if err != nil || rows != 40 || f.NextRow() != 40 {
		t.Fatalf("the first message: %d rows, next %d, %v", rows, f.NextRow(), err)
	}
	if err := rd.ApplyFeed(msg); err != nil {
		t.Fatal(err)
	}
	if msg, rows, err = f.Next(8); err != nil || rows != 0 {
		t.Fatalf("with no new row: %d rows, %v", rows, err)
	}
	if h, err := ReadFeedHeader(msg); err != nil || h.Kind != FeedRowsKind ||
		h.Rows != 0 || h.Row != -1 || h.Revision != 8 || h.BodyBytes != 0 {
		t.Fatalf("the message with no row: %+v, %v", h, err)
	}

	// a pin on the reader's rows 0..39, and 40 more rows: they need the
	// slots of rows 0..15
	pin, err := rd.Pin(0, 40)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, w, 40, 40)
	msg, rows, err = f.Next(8)
	if err != nil || rows != 40 {
		t.Fatalf("the second message: %d rows, %v", rows, err)
	}
	if err := rd.ApplyFeed(msg); !IsPinStalled(err) {
		t.Fatalf("rows that need a pinned slot: %v", err)
	}
	if rd.NewestSeq() != 39 {
		t.Fatalf("a refused message changed the ring: newest %d", rd.NewestSeq())
	}
	pin.Release()
	if err := rd.ApplyFeed(msg); err != nil {
		t.Fatalf("the same message after the pin: %v", err)
	}
	n, _ := rd.Leaf("n")
	s, _ := rd.Leaf("s")
	for row := int64(16); row < 80; row++ {
		v, _, err := rd.GetI64(row, n)
		b, _, _ := rd.GetBytes(row, s)
		if err != nil || v != row || string(b) != fmt.Sprintf("row-%d", row) {
			t.Fatalf("row %d: n %d, s %q, %v", row, v, b, err)
		}
	}

	// a damaged message is refused, and says so
	bad := append([]byte(nil), msg...)
	bad[len(bad)-1] ^= 1
	if err := rd.ApplyFeed(bad); err == nil || err.(*Error).Status != "refused" {
		t.Fatalf("a damaged message: %v", err)
	}
	// a message with no rows is checked as one with rows is
	msg, rows, err = f.Next(9)
	if err != nil || rows != 0 {
		t.Fatalf("a message with no rows: %d rows, %v", rows, err)
	}
	if err := rd.ApplyFeed(msg); err != nil {
		t.Fatalf("a message with no rows: %v", err)
	}
	bad = append(bad[:0], msg...)
	bad[24] ^= 1 // its revision
	if err := rd.ApplyFeed(bad); err == nil || err.(*Error).Status != "refused" {
		t.Fatalf("a damaged message with no rows: %v", err)
	}
}

// A request's columns are the feed's, in the request's order; a column
// the ring has not is refused.
func TestFeedColumns(t *testing.T) {
	w, err := NewRing(testSchema(), 512, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	fill(t, w, 0, 100)
	f := feedOf(t, w, 90, []string{"s", "n"}, 0)
	defer f.Close()
	rd, err := NewRing(arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64},
	}, nil), 64, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	hello, err := f.Hello(1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := rd.CheckFeed(hello); err != nil {
		t.Fatal(err)
	}
	msg, rows, err := f.Next(1)
	if err != nil || rows != 10 {
		t.Fatalf("%d rows, %v", rows, err)
	}
	if err := rd.ApplyFeed(msg); err != nil {
		t.Fatal(err)
	}
	n, _ := rd.Leaf("n")
	s, _ := rd.Leaf("s")
	for row := int64(90); row < 100; row++ {
		v, _, err := rd.GetI64(row, n)
		b, _, _ := rd.GetBytes(row, s)
		if err != nil || v != row || string(b) != fmt.Sprintf("row-%d", row) {
			t.Fatalf("row %d: n %d, s %q, %v", row, v, b, err)
		}
	}

	req, _ := NewFeedRequest("t/feed", -1, []string{"n", "nope"})
	q, err := ReadFeedRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if _, err := w.OpenFeed(q, 0); err == nil || err.(*Error).Status != "refused" {
		t.Fatalf("a column the ring has not: %v", err)
	}
}

// An ERROR message carries its text.
func TestFeedError(t *testing.T) {
	msg, err := NewFeedError("no stream named t/none")
	if err != nil {
		t.Fatal(err)
	}
	if h, err := ReadFeedHeader(msg); err != nil || h.Kind != FeedErrorKind {
		t.Fatalf("the header: %+v, %v", h, err)
	}
	if text, err := ReadFeedError(msg); err != nil || text != "no stream named t/none" {
		t.Fatalf("the text: %q, %v", text, err)
	}
	if _, err := ReadFeedHeader(msg[:10]); err == nil {
		t.Fatal("ten bytes are read as a header")
	}
}

// The live path makes no Go allocation: a message with rows, and one
// with none.
func TestFeedNextAllocatesNothing(t *testing.T) {
	w, err := NewRing(testSchema(), 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	fill(t, w, 0, 4000)
	f := feedOf(t, w, 0, nil, 256) // a small buffer: a few rows a message
	defer f.Close()
	withRows := testing.AllocsPerRun(200, func() {
		if _, rows, err := f.Next(1); err != nil || rows == 0 {
			t.Fatalf("%d rows, %v", rows, err)
		}
	})
	for {
		if _, rows, err := f.Next(1); err != nil {
			t.Fatal(err)
		} else if rows == 0 {
			break
		}
	}
	quiet := testing.AllocsPerRun(200, func() { f.Next(1) })
	if withRows != 0 || quiet != 0 {
		t.Fatalf("allocations for each message: %v with rows, %v with none", withRows, quiet)
	}
}
