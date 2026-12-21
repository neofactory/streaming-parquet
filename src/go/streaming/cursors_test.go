package streaming

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// oldHelloServer answers the port of a listener that gives every
// reader the HELLO of the stream `name` at feedPort as a writer from
// before the live row sent it (flags 0, bytes 32..39 0), and no rows.
func oldHelloServer(t *testing.T, feedPort int, name string) int {
	t.Helper()
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", feedPort))
	if err != nil {
		t.Fatal(err)
	}
	req, err := ring.NewFeedRequest(name, -1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(req); err != nil {
		t.Fatal(err)
	}
	var buf []byte
	msg, h, err := readFeedMessage(conn, &buf, 0)
	conn.Close()
	if err != nil || h.Kind != ring.FeedHelloKind || h.LiveRow != h.Row || msg[6] != 1 {
		t.Fatalf("the writer's HELLO: %+v, %v", h, err)
	}
	old := append([]byte(nil), msg...)
	old[6] = 0
	for i := 32; i < 40; i++ {
		old[i] = 0
	}
	binary.LittleEndian.PutUint32(old[12:], 0)
	binary.LittleEndian.PutUint32(old[12:], crc32.ChecksumIEEE(old))
	if oh, err := ring.ReadFeedHeader(old); err != nil || oh.LiveRow != -1 || oh.Row != h.Row {
		t.Fatalf("the HELLO of an earlier writer: %+v, %v", oh, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				var b []byte
				if _, _, err := readFeedMessage(c, &b, 0); err != nil {
					return
				}
				c.Write(old)
				time.Sleep(500 * time.Millisecond)
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// ns gives the n of every row a read cursor has not given yet.
func ns(t *testing.T, s *Stream, c *ReadCursor) []int64 {
	t.Helper()
	col, err := s.Column("n")
	if err != nil {
		t.Fatal(err)
	}
	var out []int64
	for {
		row, ok := c.Next()
		if !ok {
			return out
		}
		n, _, err := row.I64(col)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
}

func span(lo, hi int64) []int64 {
	var out []int64
	for i := lo; i < hi; i++ {
		out = append(out, i)
	}
	return out
}

func same(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// allFileRows is the n of every row in the finished files of dir, in
// order, and the count of files.
func allFileRows(t *testing.T, dir string) ([]int64, int) {
	t.Helper()
	files := fileRows(t, dir)
	var all []int64
	for _, rows := range files {
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return all, len(files)
}

// ConnectOptions.Backfill: the reader's memory has the rows the writer
// still held. A read cursor begins at the row of the connection, and
// one from the oldest row reads the backfill too. Without Backfill the
// reader's memory begins at the writer's next row.
func TestBackfillAndWhereAReadCursorBegins(t *testing.T) {
	first, second, third := threeProcesses(t)
	in := t.TempDir()
	s, err := first.CreateStream("t/back", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeRows(t, s, 0, 40) // before any reader

	b, err := second.Connect("t/back", ConnectOptions{InputArchive: in, Backfill: true,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	early := b.ReadCursor() // made before the connection
	earlyAll := b.ReadCursor(ReadCursorOptions{FromOldest: true})
	if err := b.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the 40 rows from before the connection", func() bool {
		return b.MemoryState().Rows == 40
	})
	late, lateAll := b.ReadCursor(), b.ReadCursor(ReadCursorOptions{FromOldest: true})
	if got := ns(t, b, early); len(got) != 0 {
		t.Fatalf("a read cursor made before the connection reads the backfill: %v", got)
	}
	if got := ns(t, b, late); len(got) != 0 {
		t.Fatalf("a read cursor made after the backfill reads it: %v", got)
	}
	if got := ns(t, b, earlyAll); !same(got, span(0, 40)) {
		t.Fatalf("from the oldest row, made before the connection: %v", got)
	}
	if got := ns(t, b, lateAll); !same(got, span(0, 40)) {
		t.Fatalf("from the oldest row: %v", got)
	}
	writeRows(t, s, 40, 5)
	waitUntil(t, "row 44", func() bool { row, _ := newestN(b); return row == 44 })
	for name, c := range map[string]*ReadCursor{"early": early, "late": late,
		"early, from the oldest": earlyAll, "late, from the oldest": lateAll} {
		if got := ns(t, b, c); !same(got, span(40, 45)) || c.Lost() != 0 {
			t.Fatalf("read cursor %s: %v, lost %d; want rows 40 to 44", name, got, c.Lost())
		}
	}

	// no backfill: memory begins at the writer's next row
	p, err := third.Connect("t/back", ConnectOptions{InputArchive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	c, cAll := p.ReadCursor(), p.ReadCursor(ReadCursorOptions{FromOldest: true})
	if err := p.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if st := p.MemoryState(); st.Rows != 0 {
		t.Fatalf("a reader with no backfill has rows from before its connection: %+v", st)
	}
	writeRows(t, s, 45, 3)
	waitUntil(t, "row 47", func() bool { row, _ := newestN(p); return row == 47 })
	if got := ns(t, p, c); !same(got, span(45, 48)) {
		t.Fatalf("the plain reader's read cursor: %v", got)
	}
	if got := ns(t, p, cAll); !same(got, span(45, 48)) {
		t.Fatalf("the plain reader's read cursor from the oldest row: %v", got)
	}
	if st := b.MemoryState(); st.Rows != 48 {
		t.Fatalf("the backfill reader's memory: %+v", st)
	}
}

// A reader with an output archive that starts again while its writer
// runs on: its files go on from the row after the rows the archive
// holds. No row is in the files twice and none is missed, and its
// ticket says what the archive holds of the run.
func TestAReaderThatStartsAgainGoesOnFromItsArchiveCursor(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	s, err := first.CreateStream("t/goon", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	copier := func(p *process, backfill bool) *Stream {
		t.Helper()
		a, err := p.Connect("t/goon", ConnectOptions{InputArchive: in, OutputArchive: out,
			Memory: &MemoryOptions{Rows: 400}, Backfill: backfill,
			Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.WaitConnected(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		return a
	}
	folder := filepath.Join(out, "streams", "t", "goon")

	a := copier(second, false)
	writeRows(t, s, 0, 20)
	waitUntil(t, "row 19 in the output archive", func() bool { return a.ArchiveRowNumber() == 19 })
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 20, 15) // rows 20 to 34: no reader has them

	a = copier(third, false)
	c := a.ReadCursor()
	// the rows it missed: asked of the writer, and written
	waitUntil(t, "row 34 in the output archive", func() bool { return a.ArchiveRowNumber() == 34 })
	_, outTickets, err := third.resolve(out)
	if err != nil {
		t.Fatal(err)
	}
	if tk, _ := outTickets.get("t/goon"); tk == nil || tk.Run != s.run ||
		tk.ArchivedRow == nil || *tk.ArchivedRow < 19 {
		t.Fatalf("the ticket in the output archive: %+v", tk)
	}
	if st := a.MemoryState(); st.Rows != 15 || st.LostRows != 0 {
		t.Fatalf("the second reader's memory: %+v, want rows 20 to 34 and none lost", st)
	}
	if got := ns(t, a, c); len(got) != 0 {
		t.Fatalf("a read cursor reads the rows from before the connection: %v", got)
	}
	writeRows(t, s, 35, 5)
	waitUntil(t, "row 39 in the output archive", func() bool { return a.ArchiveRowNumber() == 39 })
	if got := ns(t, a, c); !same(got, span(35, 40)) {
		t.Fatalf("the read cursor: %v, want rows 35 to 39", got)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if rows, files := allFileRows(t, folder); !same(rows, span(0, 40)) || files != 2 {
		t.Fatalf("the files of the output archive: %d files, rows %v", files, rows)
	}

	// a third start with a backfill: the rows from before the archive
	// cursor are in memory, and not in a file again
	writeRows(t, s, 40, 4)
	a = copier(second, true)
	waitUntil(t, "row 43 in the output archive", func() bool { return a.ArchiveRowNumber() == 43 })
	if st := a.MemoryState(); st.Rows != 44 || st.LostRows != 0 || st.RowsOnlyInMemory != 0 {
		t.Fatalf("the third reader's memory: %+v", st)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if rows, files := allFileRows(t, folder); !same(rows, span(0, 44)) || files != 3 {
		t.Fatalf("the files after the backfill: %d files, rows %v", files, rows)
	}
}

// A reader with an output archive that starts again after the writer
// reused the rows it missed: the hole is counted and said, and the file
// goes on from the first row received.
func TestAReaderThatStartsAgainAfterItsRowsWereReused(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	s, err := first.CreateStream("t/hole", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	copier := func(p *process) *Stream {
		t.Helper()
		a, err := p.Connect("t/hole", ConnectOptions{InputArchive: in, OutputArchive: out,
			Memory:  &MemoryOptions{Rows: 1000},
			Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.WaitConnected(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := copier(second)
	writeRows(t, s, 0, 20)
	waitUntil(t, "row 19 in the output archive", func() bool { return a.ArchiveRowNumber() == 19 })
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for start := 20; start < 920; start += 100 { // the writer's ring holds 400 rows
		writeRows(t, s, start, 100)
	}
	a = copier(third)
	waitUntil(t, "row 919 in the output archive", func() bool { return a.ArchiveRowNumber() == 919 })
	st := a.MemoryState()
	firstRow := 920 - st.Rows // the first row received
	if firstRow < 520 || firstRow >= 919 {
		t.Fatalf("the first row received: %d; the writer held rows 520 to 919", firstRow)
	}
	if st.LostRows != firstRow-20 {
		t.Fatalf("the hole: %d rows lost, want rows 20 to %d (%d)", st.LostRows, firstRow-1, firstRow-20)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	rows, files := allFileRows(t, filepath.Join(out, "streams", "t", "hole"))
	if want := append(span(0, 20), span(firstRow, 920)...); !same(rows, want) || files != 2 {
		t.Fatalf("the files of the output archive: %d files, %d rows; want rows 0 to 19 "+
			"and %d to 919", files, len(rows), firstRow)
	}
}

// A HELLO from a writer of before the live row: a backfill from it is
// refused in words, and the reader says so.
func TestABackfillFromAWriterWithNoLiveRowIsRefused(t *testing.T) {
	first, second, _ := threeProcesses(t)
	in := t.TempDir()
	s, err := first.CreateStream("t/oldhello", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 64}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeRows(t, s, 0, 3)
	old := oldHelloServer(t, first.FeedPort(), "t/oldhello")
	b, err := second.Connect("t/oldhello", ConnectOptions{Backfill: true, Memory: &MemoryOptions{Rows: 64},
		Ticket: &Ticket{Name: "t/oldhello", Host: "127.0.0.1", FeedPort: old}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	waitLong(t, "the refusal of the backfill", func() bool {
		return strings.Contains(b.ConnectionState().Reason, "does not say its live row")
	})
	if st := b.ConnectionState(); st.State == "streaming" || !strings.Contains(st.Reason, "backfill") {
		t.Fatalf("the reader of an earlier writer with a backfill: %+v", st)
	}
}

// A reader with an output archive whose stream took no row (an earlier
// writer refused its backfill), and whose writer then starts again: the
// stream in the output archive is of the new run.
func TestAStreamThatTookNoRowIsNotKeptForANewRun(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	model, err := first.CreateStream("t/norow-model", testSchema(), StreamOptions{
		Archive: t.TempDir(), Memory: &MemoryOptions{Rows: 64}})
	if err != nil {
		t.Fatal(err)
	}
	old := oldHelloServer(t, first.FeedPort(), "t/norow-model")
	model.Close()
	// the earlier writer's ticket
	path := filepath.Join(in, "tickets", "t", "norow.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	text := fmt.Sprintf(`{"name": "t/norow", "host": "127.0.0.1", "feed_port": %d, `+
		`"ts": %f, "run": "2026-01-01T00-00-00.000000Z"}`, old,
		float64(time.Now().UnixNano())/1e9)
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := second.Connect("t/norow", ConnectOptions{InputArchive: in, OutputArchive: out,
		Backfill: true, Memory: &MemoryOptions{Rows: 64},
		Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	waitLong(t, "the refusal of the backfill", func() bool {
		return strings.Contains(a.ConnectionState().Reason, "does not say its live row")
	})
	_, outTickets, err := third.resolve(out)
	if err != nil {
		t.Fatal(err)
	}
	if tk, _ := outTickets.get("t/norow"); tk != nil {
		t.Fatalf("a stream that took no row is published: %+v", tk)
	}
	// the earlier writer goes, and the writer starts again
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	s, err := first.CreateStream("t/norow", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 64}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeRows(t, s, 0, 5)
	deadline := time.Now().Add(40 * time.Second)
	for a.ArchiveRowNumber() != 4 {
		if time.Now().After(deadline) {
			t.Fatalf("row 4 in the output archive: %+v, archived row %d",
				a.ConnectionState(), a.ArchiveRowNumber())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if tk, _ := outTickets.get("t/norow"); tk == nil || tk.Run != s.run {
		t.Fatalf("the ticket in the output archive: %+v; the writer's run is %s", tk, s.run)
	}
	if st := a.MemoryState(); st.Rows != 5 || st.LostRows != 0 {
		t.Fatalf("the reader's memory: %+v", st)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if rows, files := allFileRows(t, filepath.Join(out, "streams", "t", "norow")); !same(rows, span(0, 5)) || files != 1 {
		t.Fatalf("the files of the output archive: %d files, rows %v", files, rows)
	}
}
