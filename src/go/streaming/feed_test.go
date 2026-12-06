package streaming

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// A reader that names columns gets them alone, in the order it named.
func TestFeedSendsTheColumnsAsked(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("feed/cols", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := tel.Connect("feed/cols", ConnectOptions{
		Columns: []string{"s", "n"},
		Ticket:  &Ticket{Name: "feed/cols", Host: "127.0.0.1", FeedPort: tel.FeedPort()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err := a.feed.waitRing(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(r.Schema().Fields()); !strings.Contains(got, "s") ||
		r.Schema().NumFields() != 2 || r.Schema().Field(0).Name != "s" ||
		r.Schema().Field(1).Name != "n" {
		t.Fatalf("the reader's schema: %s", r.Schema())
	}
	waitUntil(t, "the connection", func() bool { return a.ConnectionState().State == "streaming" })
	writeRows(t, s, 0, 50)
	waitUntil(t, "the rows", func() bool { return a.NewestRowNumber() == 49 })
	n, _ := r.Leaf("n")
	sl, _ := r.Leaf("s")
	for row := int64(0); row < 50; row++ {
		v, _, err := r.GetI64(row, n)
		b, _, _ := r.GetBytes(row, sl)
		if err != nil || v != row || string(b) != fmt.Sprintf("row-%d", row) {
			t.Fatalf("row %d: n %d, s %q, %v", row, v, b, err)
		}
	}
}

// Rows that a pin on the reader's memory refuses wait for the pin and
// then arrive, every one: the connection is not started again.
func TestFeedRowsWaitForAPin(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("feed/pin", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := tel.Connect("feed/pin", ConnectOptions{
		Memory: &MemoryOptions{Rows: 64},
		Ticket: &Ticket{Name: "feed/pin", Host: "127.0.0.1", FeedPort: tel.FeedPort()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err := a.feed.waitRing(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the connection", func() bool { return a.ConnectionState().State == "streaming" })
	writeRows(t, s, 0, 64)
	waitUntil(t, "the first rows", func() bool { return r.NewestSeq() == 63 })
	pin, err := r.Pin(0, 64)
	if err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 6; k++ { // rows 64..99, in six commits
		writeRows(t, s, 64+k*6, 6)
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	if r.NewestSeq() != 63 {
		t.Fatalf("rows went into pinned slots: newest %d", r.NewestSeq())
	}
	if st := a.ConnectionState(); st.State != "streaming" {
		t.Fatalf("while its rows wait for a pin the reader is %+v", st)
	}
	pin.Release()
	waitUntil(t, "the rows that waited", func() bool { return r.NewestSeq() == 99 })
	n, _ := r.Leaf("n")
	for row := int64(64); row < 100; row++ {
		if v, _, err := r.GetI64(row, n); err != nil || v != row {
			t.Fatalf("row %d after the pin: %d, %v", row, v, err)
		}
	}
}

// A writer with nothing new sends a message with no rows each
// ring.FeedQuiet, with the ticket's revision; a request for a stream
// the process does not write gets an ERROR message that says so.
func TestFeedQuietMessageAndRefusal(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("feed/quiet", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 5)
	ask := func(name string) (net.Conn, []byte, ring.FeedHeader) {
		conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", tel.FeedPort()))
		if err != nil {
			t.Fatal(err)
		}
		req, _ := ring.NewFeedRequest(name, -1, nil)
		conn.Write(req)
		var buf []byte
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		msg, h, err := readFeedMessage(conn, &buf, 0)
		if err != nil {
			t.Fatal(err)
		}
		return conn, msg, h
	}
	conn, msg, h := ask("feed/quiet")
	defer conn.Close()
	if h.Kind != ring.FeedHelloKind || h.Row != 5 {
		t.Fatalf("the HELLO: %+v", h)
	}
	schema, err := ring.ReadFeedHello(msg)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := schemaFromBytes(schema); err != nil || !got.Equal(testSchema()) {
		t.Fatalf("the HELLO's schema: %v, %v", got, err)
	}
	var buf []byte
	began := time.Now()
	_, h, err = readFeedMessage(conn, &buf, 0)
	took := time.Since(began)
	if err != nil || h.Kind != ring.FeedRowsKind || h.Rows != 0 ||
		h.Revision != s.ticketRevision.Load() {
		t.Fatalf("the message of a quiet stream: %+v, %v (revision %d)", h, err,
			s.ticketRevision.Load())
	}
	if took < ring.FeedQuiet/2 || took > 2*ring.FeedQuiet {
		t.Fatalf("the message of a quiet stream came after %v", took)
	}
	writeRows(t, s, 5, 3)
	if _, h, err = readFeedMessage(conn, &buf, 0); err != nil || h.Rows != 3 || h.Row != 5 {
		t.Fatalf("the rows of a commit: %+v, %v", h, err)
	}
	// a ticket revision is told at once, with no row
	s.ticketRevision.Add(1)
	s.notifyReaders()
	began = time.Now()
	_, h, err = readFeedMessage(conn, &buf, 0)
	if err != nil || h.Rows != 0 || h.Revision != s.ticketRevision.Load() ||
		time.Since(began) > ring.FeedQuiet/2 {
		t.Fatalf("the message of a new ticket revision: %+v, %v, after %v", h, err,
			time.Since(began))
	}

	conn2, msg, h := ask("feed/none")
	defer conn2.Close()
	text, err := ring.ReadFeedError(msg)
	if h.Kind != ring.FeedErrorKind || err != nil ||
		!strings.Contains(text, "writes no published stream named feed/none") {
		t.Fatalf("a request for a stream not written here: %+v, %q, %v", h, text, err)
	}

	// and a reader says what the writer said
	a, err := tel.Connect("feed/none", ConnectOptions{
		Ticket: &Ticket{Name: "feed/none", Host: "127.0.0.1", FeedPort: tel.FeedPort()}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	waitUntil(t, "the refusal in the reader's reason", func() bool {
		return strings.Contains(a.ConnectionState().Reason, "writes no published stream named feed/none")
	})
}

// A ticket of a writer from before the live feed (a Flight port, no
// feed port): the reader waits and says which side to update.
func TestReaderOfAnOldWritersTicketWaits(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	a, err := tel.Connect("feed/old", ConnectOptions{
		Ticket: &Ticket{Name: "feed/old", Host: "127.0.0.1", Port: 8815}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	st := a.ConnectionState()
	if st.State != "waiting" || !strings.Contains(st.Reason, "serves no live feed") ||
		!strings.Contains(st.Reason, "update streaming-parquet where the writer runs") {
		t.Fatalf("the reader of an old writer's ticket: %+v", st)
	}
}

// A commit wakes the readers' connections with no allocation; and a
// stream that closes ends its readers' connections.
func TestCommitWakesReadersWithNoAllocation(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("feed/wake", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := tel.Connect("feed/wake", ConnectOptions{
		Ticket: &Ticket{Name: "feed/wake", Host: "127.0.0.1", FeedPort: tel.FeedPort()}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	waitUntil(t, "the connection", func() bool { return a.ConnectionState().State == "streaming" })
	waitUntil(t, "the connection in the writer's list", func() bool { return s.live.Load().list.Load() != nil })
	if n := testing.AllocsPerRun(1000, s.notifyReaders); n != 0 {
		t.Fatalf("a commit's wake of one reader allocates %v times", n)
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "the rows", func() bool { return a.NewestRowNumber() == 9 })
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the reader to see the writer go", func() bool {
		return a.ConnectionState().State != "streaming"
	})
}

// The lost time is from byte to byte: a message that comes slowly, a
// part at a time, is read whole; a connection that gives no byte for
// ring.FeedLost is an error.
func TestFeedLostTimeIsFromByteToByte(t *testing.T) {
	was := ring.FeedLost
	ring.FeedLost = 300 * time.Millisecond
	defer func() { ring.FeedLost = was }()
	msg, err := ring.NewFeedRequest("feed/slow", -1, []string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for i := 0; i < len(msg); i += 10 { // 0.2 s between parts: 1 s and more in all
			conn.Write(msg[i:min(i+10, len(msg))])
			time.Sleep(200 * time.Millisecond)
		}
		time.Sleep(2 * time.Second) // and then no byte
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var buf []byte
	began := time.Now()
	got, _, err := readFeedMessage(conn, &buf, 0)
	if err != nil || string(got) != string(msg) {
		t.Fatalf("a message that came in %v, a part each 0.2 s: %v",
			time.Since(began).Round(time.Millisecond), err)
	}
	if took := time.Since(began); took < 3*ring.FeedLost {
		t.Fatalf("the message came in %v: the test wants one slower than "+
			"three times the lost time", took)
	}
	began = time.Now()
	_, _, err = readFeedMessage(conn, &buf, 0)
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("no byte for %v: %v", time.Since(began).Round(time.Millisecond), err)
	}
}
