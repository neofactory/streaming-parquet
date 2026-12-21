package streaming

import (
	"strings"
	"testing"
	"time"
)

// connectedPair is a stream this process writes, with ten rows, and two
// connected streams of it: one that reads its ring in place, and one fed
// by the live feed (a Ticket given directly).
func connectedPair(t *testing.T, tel *process, name string) (s, local, fed *Stream) {
	t.Helper()
	s, err := tel.CreateStream(name, testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	local, err = tel.Connect(name, ConnectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fed, err = tel.Connect(name, ConnectOptions{
		Ticket: &Ticket{Name: name, Host: "127.0.0.1", FeedPort: tel.FeedPort()}})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []*Stream{local, fed} {
		if err := a.WaitConnected(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	waitState(t, local, "streaming")
	waitState(t, fed, "streaming")
	return s, local, fed
}

// CreateStream and Connect answer the one type, and the read calls are
// the same on a stream this process writes, on a connected stream that
// reads its ring in place, and on one fed by the live feed.
func TestOneType(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, local, fed := connectedPair(t, tel, "one/type")
	cursors := []*ReadCursor{s.ReadCursor(), local.ReadCursor(), fed.ReadCursor()}
	writeRows(t, s, 10, 3)
	waitUntil(t, "the rows by the live feed", func() bool { return fed.NewestRowNumber() == 12 })
	for i, x := range []*Stream{s, local, fed} {
		if x.Name != "one/type" || !x.Schema().Equal(testSchema()) {
			t.Fatalf("stream %d: name %q, schema %v", i, x.Name, x.Schema())
		}
		n, err := x.Column("n")
		if err != nil {
			t.Fatal(err)
		}
		row, ok := x.NewestRow()
		if v, _, _ := row.I64(n); !ok || v != 12 || x.NewestRowNumber() != 12 {
			t.Fatalf("stream %d: newest row n=%d (ok %v), number %d, want 12",
				i, v, ok, x.NewestRowNumber())
		}
		// a fed stream starts at the writer's newest row: it has these three
		tab, err := x.ArrowTableNewest(3)
		if err != nil || tab.NumRows() != 3 {
			t.Fatalf("stream %d: the newest 3 rows: %v, %v", i, tab, err)
		}
		tab.Release()
		if st := x.MemoryState(); st.Rows < 3 {
			t.Fatalf("stream %d: memory state %+v", i, st)
		}
		var got []int64
		for {
			row, ok := cursors[i].Next()
			if !ok {
				break
			}
			v, _, _ := row.I64(n)
			got = append(got, v)
		}
		if len(got) != 3 || got[0] != 10 || got[2] != 12 {
			t.Fatalf("stream %d: the cursor gave %v, want 10 11 12", i, got)
		}
		if err := x.WaitConnected(time.Second); err != nil {
			t.Fatalf("stream %d: WaitConnected: %v", i, err)
		}
	}
}

// A write call on a connected stream is an error: this program does not
// write it. Nothing is written, and the writer's stream goes on.
func TestConnectedStreamRefusesWrites(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, local, fed := connectedPair(t, tel, "one/nowrite")
	for kind, a := range map[string]*Stream{"in place": local, "fed": fed} {
		calls := map[string]func() error{
			"MutableRow": func() error { _, err := a.MutableRow(0); return err },
			"Commit":     func() error { _, err := a.Commit(); return err },
			"Append":     func() error { return a.Append(nil) },
			"WireMap":    func() error { _, err := a.WireMap(nil); return err },
			"Publish":    a.Publish,
			"Unpublish":  a.Unpublish,
		}
		for call, fn := range calls {
			err := fn()
			if err == nil || !strings.Contains(err.Error(), call) ||
				!strings.Contains(err.Error(), "does not write it") {
				t.Fatalf("%s on a connected stream (%s): %v", call, kind, err)
			}
		}
		if a.Published() {
			t.Fatalf("a connected stream (%s) says it is published", kind)
		}
	}
	if s.NewestRowNumber() != 9 {
		t.Fatalf("the writer's newest row is %d after the refused calls, want 9", s.NewestRowNumber())
	}
	writeRows(t, s, 10, 1)
	if local.NewestRowNumber() != 10 {
		t.Fatalf("the stream read in place has row %d, want 10", local.NewestRowNumber())
	}
}

// Connect in the process that writes the stream shares its ring: no
// copy, and closing the connected stream does not close the writer's.
func TestConnectSharesTheRing(t *testing.T) {
	tel, err := newProcess(processConfig{Archive: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("one/share", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	a, err := tel.Connect("one/share", ConnectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := tel.Connect("one/share", ConnectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, a, "streaming")
	waitState(t, b, "streaming")
	if a == s || a.current() != s.ring || b.current() != s.ring {
		t.Fatal("a connected stream of this process's stream does not read its ring")
	}
	writeRows(t, s, 10, 1)
	if a.NewestRowNumber() != 10 { // at once: the same memory
		t.Fatalf("the connected stream has row %d, want 10", a.NewestRowNumber())
	}
	if a.ArchiveLocation() != s.ArchiveLocation() || a.ArchiveLocation() == "" {
		t.Fatalf("archive locations %q and %q", a.ArchiveLocation(), s.ArchiveLocation())
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if st := a.ConnectionState(); st.State != "closed" {
		t.Fatalf("after Close the connected stream's state is %q", st.State)
	}
	// the writer's stream is not closed
	writeRows(t, s, 11, 1)
	if s.NewestRowNumber() != 11 || b.NewestRowNumber() != 11 {
		t.Fatalf("after the other's Close: the writer has row %d, the second "+
			"connected stream row %d, want 11", s.NewestRowNumber(), b.NewestRowNumber())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the connected stream losing the stream", func() bool {
		return b.ConnectionState().State != "streaming"
	})
	if b.ConnectionState().Reason == "" {
		t.Fatal("a connected stream that lost its stream gives no reason")
	}
}

// ConnectionState is nil on a stream this process writes, and a state
// and a reason on a connected one. The places a connected stream does
// not have read nil and -1, and the parquet calls say it has no archive
// of its own.
func TestConnectionState(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, local, fed := connectedPair(t, tel, "one/state")
	if s.ConnectionState() != nil {
		t.Fatalf("a stream this process writes has a connection state: %+v", s.ConnectionState())
	}
	for kind, a := range map[string]*Stream{"in place": local, "fed": fed} {
		st := a.ConnectionState()
		if st == nil || st.State != "streaming" || st.Reason != "" {
			t.Fatalf("%s: connection state %+v", kind, st)
		}
		if a.LocalDirState() != nil || a.LocalDirRowNumber() != -1 {
			t.Fatalf("%s: a connected stream has a local dir", kind)
		}
		if a.ArchiveState() != nil || a.ArchiveRowNumber() != -1 ||
			a.InProgressParquetFile() != "" || a.ParquetOptions() != nil {
			t.Fatalf("%s: a connected stream with no archive of its own has one: %+v, row %d, file %q",
				kind, a.ArchiveState(), a.ArchiveRowNumber(), a.InProgressParquetFile())
		}
		for call, fn := range map[string]func() error{
			"Cut":          a.Cut,
			"StartParquet": func() error { return a.StartParquet("x", nil) },
			"StopParquet":  a.StopParquet,
		} {
			if err := fn(); err == nil || !strings.Contains(err.Error(), "no output archive") {
				t.Fatalf("%s: %s on a connected stream with no output archive: %v", kind, call, err)
			}
		}
	}
	if err := s.Cut(); err != nil {
		t.Fatalf("Cut on a stream this process writes: %v", err)
	}
	if err := s.Unpublish(); err != nil {
		t.Fatalf("Unpublish on a stream this process writes: %v", err)
	}
}
