package streaming

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/neofactory/streaming-parquet/src/go/pqc"
)

func testSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "n", Type: arrow.PrimitiveTypes.Int64},
		{Name: "x", Type: arrow.PrimitiveTypes.Float64},
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)
}

func writeRows(t *testing.T, s *Stream, start, count int) {
	t.Helper()
	r := s.ring
	n, _ := r.Leaf("n")
	x, _ := r.Leaf("x")
	sl, _ := r.Leaf("s")
	for i := start; i < start+count; i++ {
		if _, err := r.RowBegin(time.Second); err != nil {
			t.Fatal(err)
		}
		r.SetI64(n, int64(i))
		r.SetF64(x, float64(i)*0.5)
		r.SetString(sl, fmt.Sprintf("row-%d", i))
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
}

// waitUntil polls cond for up to three seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// One process, no discovery: create a stream, connect by direct ticket, the
// reader's ring fills by the real live feed on loopback.
func TestLoopbackConnect(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("t/loop", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := tel.Connect("t/loop", ConnectOptions{
		Ticket: &Ticket{Name: "t/loop", Host: "127.0.0.1", FeedPort: tel.FeedPort()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// the ring appears at connect (schema learned from the HELLO message)
	if _, err := a.feed.waitRing(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 5; k++ {
		writeRows(t, s, k*100, 100)
		time.Sleep(20 * time.Millisecond)
	}
	r, err := a.feed.waitRing(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for r.NewestSeq() < 499-100 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// at least the later rows arrived (early ones may predate connect)
	n, _ := r.Leaf("n")
	sl, _ := r.Leaf("s")
	last := r.NewestSeq()
	if last < 0 {
		t.Fatal("no rows arrived")
	}
	v, _, err := r.GetI64(last, n)
	if err != nil {
		t.Fatal(err)
	}
	if v != 499 {
		t.Fatalf("last row n=%d (want 499)", v)
	}
	b, _, _ := r.GetBytes(last, sl)
	if string(b) != "row-499" {
		t.Fatalf("last row s=%q", b)
	}
}

// The symmetry Paul asked for: a process that CONNECTED archives to
// parquet, exactly as a creating process would.
func TestReaderArchivesParquet(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	subDir := t.TempDir()
	s, err := tel.CreateStream("t/pw", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 2000}})
	if err != nil {
		t.Fatal(err)
	}
	// a process serves one stream of a name: the reader that writes the
	// stream in an output archive is a second process
	second, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	a, err := second.Connect("t/pw", ConnectOptions{
		Ticket:        &Ticket{Name: "t/pw", Host: "127.0.0.1", FeedPort: tel.FeedPort()},
		OutputArchive: subDir,
		Parquet: &ParquetOptions{RowGroupRows: 200,
			CheckpointSeconds: 0.05},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.StartParquet("SYM", nil); err != nil { // pre-connect: arms
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // let the subscriber connect
	for k := 0; k < 6; k++ {
		writeRows(t, s, k*150, 150)
		time.Sleep(30 * time.Millisecond)
	}
	r, err := a.feed.waitRing(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for r.NewestSeq() < 899-150 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := r.NewestSeq() + 1
	if got < 600 {
		t.Fatalf("the reader's ring only has %d rows", got)
	}
	if err := a.StopParquet(); err != nil {
		t.Fatal(err)
	}
	// the reader's side produced an ordinary finalized parquet file. Its
	// checkpoints stay beside it for the keep time, as every writer's
	// do (catalog.go).
	pqDir := filepath.Join(subDir, "streams", "t", "pw")
	entries, err := os.ReadDir(pqDir)
	if err != nil {
		t.Fatal(err)
	}
	var file string
	for _, e := range entries {
		if strings.Contains(e.Name(), "SYM") &&
			strings.HasSuffix(e.Name(), ".parquet") {
			file = filepath.Join(pqDir, e.Name())
		}
	}
	if file == "" {
		t.Fatalf("no labeled parquet file in %s: %v", pqDir, entries)
	}
	type Row struct {
		N int64   `parquet:"n"`
		X float64 `parquet:"x"`
		S string  `parquet:"s"`
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := pqc.ReadRows[Row](b)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(rows)) < got-150 || len(rows) == 0 {
		t.Fatalf("archived %d rows, ring had %d", len(rows), got)
	}
	// contiguous ascending n, ending at the last ring row
	for i := 1; i < len(rows); i++ {
		if rows[i].N != rows[i-1].N+1 {
			t.Fatalf("gap at %d: %d -> %d", i, rows[i-1].N, rows[i].N)
		}
	}
	if rows[len(rows)-1].S != fmt.Sprintf("row-%d", rows[len(rows)-1].N) {
		t.Fatalf("content mismatch at tail")
	}
}

// A row and its commit allocate nothing on Go's heap, with parquet off
// and with parquet on between two writes. With parquet on, each commit
// asks the core's write plan whether a write is due: the flag the plan
// hands back stays on the stack ("#cgo noescape" in core.go). Until
// 2026-12 a row cost two heap objects, and three with parquet on.
func TestRowAndCommitAllocateNothing(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("alloc/row", testSchema(), StreamOptions{Archive: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	n, _ := s.Column("n")
	x, _ := s.Column("x")
	number := int64(0)
	one := func() {
		row, err := s.MutableRow(0)
		if err != nil || row.RowNumber() != number {
			t.Fatalf("row %d: MutableRow answers %d, %v", number, row.RowNumber(), err)
		}
		row.SetI64(n, number)
		row.SetF64(x, 0.5)
		if _, err := s.Commit(); err != nil {
			t.Fatal(err)
		}
		number++
	}
	if got := testing.AllocsPerRun(5000, one); got != 0 {
		t.Fatalf("parquet off: a row and its commit allocate %v times", got)
	}
	// no write comes due in the test: a row group is 122,880 rows
	if err := s.StartParquet("a", &ParquetOptions{CheckpointSeconds: 3600, RowGroupSeconds: 3600}); err != nil {
		t.Fatal(err)
	}
	one() // the file begins here
	waitUntil(t, "the stream's goroutine to have nothing owed", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.pw.queue) == 0
	})
	if got := testing.AllocsPerRun(5000, one); got != 0 {
		t.Fatalf("parquet on: a row and its commit allocate %v times", got)
	}
}
