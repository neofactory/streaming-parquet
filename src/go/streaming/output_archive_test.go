package streaming

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// waitLong is waitUntil for what takes a reader's polls of a ticket.
func waitLong(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func threeProcesses(t *testing.T) (first, second, third *process) {
	t.Helper()
	var made []*process
	for i := 0; i < 3; i++ {
		p, err := newProcess(processConfig{})
		if err != nil {
			t.Fatal(err)
		}
		made = append(made, p)
	}
	t.Cleanup(func() {
		for i := len(made) - 1; i >= 0; i-- {
			made[i].Close()
		}
	})
	return made[0], made[1], made[2]
}

// newestN is the row number and the n of a stream's newest row; -1, -1
// with no row.
func newestN(s *Stream) (int64, int64) {
	row, ok := s.NewestRow()
	if !ok {
		return -1, -1
	}
	col, err := s.Column("n")
	if err != nil {
		return -1, -1
	}
	n, _, err := row.I64(col)
	if err != nil {
		return -1, -1
	}
	return row.RowNumber(), n
}

// A reader with an output archive is the stream's writer there: a
// ticket that names its own process, its own live feed, the files and
// their catalog, as a stream that CreateStream made has them. The first
// process writes no parquet; a third process reads the stream from the
// second.
func TestAReaderWithAnOutputArchiveIsTheStreamsWriterThere(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	s, err := first.CreateStream("t/copy", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := second.Connect("t/copy", ConnectOptions{InputArchive: in, OutputArchive: out,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	if a.Published() {
		t.Fatal("published before the first connection: no columns and no run are known yet")
	}
	if err := a.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	// published in the output archive: this process, the first writer's run
	_, outTickets, err := second.resolve(out)
	if err != nil {
		t.Fatal(err)
	}
	var tk *Ticket
	waitUntil(t, "the ticket in the output archive", func() bool {
		tk, _ = outTickets.get("t/copy")
		return tk != nil
	})
	if tk.FeedPort != second.FeedPort() || tk.Run != s.run || !a.Published() {
		t.Fatalf("the ticket in the output archive: feed port %d (this process: %d), run %q "+
			"(the first writer's: %q), published %v", tk.FeedPort, second.FeedPort(),
			tk.Run, s.run, a.Published())
	}
	if names, err := second.ListStreams(out); err != nil || len(names) != 1 || names[0] != "t/copy" {
		t.Fatalf("the streams of the output archive: %v, %v", names, err)
	}

	writeRows(t, s, 0, 10)
	waitUntil(t, "10 rows received", func() bool { row, _ := newestN(a); return row == 9 })
	if st := a.ArchiveState(); st == nil || st.Failing || a.InProgressParquetFile() != "" ||
		a.ArchiveRowNumber() != -1 {
		t.Fatalf("before StartParquet: %+v, archive row %d", st, a.ArchiveRowNumber())
	}

	// a third process reads the stream from the second's live feed
	b, err := third.Connect("t/copy", ConnectOptions{InputArchive: out, Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	// the mark: rows 10 and later, with the label
	if err := a.StartParquet("job", &ParquetOptions{CheckpointSeconds: 0.05}); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 10, 10)
	waitUntil(t, "row 19 in the output archive", func() bool { return a.ArchiveRowNumber() == 19 })
	if st := a.ArchiveState(); st.Failing || a.InProgressParquetFile() == "" || !strings.Contains(st.Location, out) {
		t.Fatalf("while it writes: %+v", st)
	}
	waitUntil(t, "row 19 at the third process", func() bool {
		row, n := newestN(b)
		return row == 19 && n == 19
	})
	if err := a.CutLabel("next"); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 20, 5)
	waitUntil(t, "row 24 in the output archive", func() bool { return a.ArchiveRowNumber() == 24 })
	waitUntil(t, "row 24 at the third process", func() bool { row, n := newestN(b); return row == 24 && n == 24 })
	if st := a.MemoryState(); st.Rows != 25 || st.LostRows != 0 {
		t.Fatalf("the memory of the reader: %+v", st)
	}

	// one writer for the stream in the output archive, and one stream
	// of a name in a process
	refused := func(what string, err error, part string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), part) {
			t.Fatalf("%s: %v, want it refused with %q", what, err, part)
		}
	}
	_, err = third.Connect("t/copy", ConnectOptions{InputArchive: in, OutputArchive: out})
	refused("a second writer of the stream in the output archive", err, "writer.lock")
	_, err = second.Connect("t/copy", ConnectOptions{InputArchive: in, OutputArchive: t.TempDir()})
	refused("a second output archive for the name in one process", err, "a name is one stream")
	_, err = first.Connect("t/copy", ConnectOptions{InputArchive: in, OutputArchive: t.TempDir()})
	refused("an output archive in the process that writes the stream", err, "a name is one stream")
	_, err = second.CreateStream("t/copy", testSchema(), StreamOptions{})
	refused("a stream of the name in the process that has the output archive", err, "a name is one stream")
	_, err = third.CreateStream("t/copy", testSchema(), StreamOptions{Archive: out})
	refused("a second writer by CreateStream", err, "writer.lock")

	// unpublished, the files go on; published again, the third process finds it
	if err := a.Unpublish(); err != nil || a.Published() {
		t.Fatalf("Unpublish: %v, published %v", err, a.Published())
	}
	if tk, _ := outTickets.get("t/copy"); tk != nil {
		t.Fatalf("the ticket of an unpublished stream: %+v", tk)
	}
	writeRows(t, s, 25, 5)
	waitUntil(t, "row 29 in the output archive", func() bool { return a.ArchiveRowNumber() == 29 })
	if err := a.Publish(); err != nil || !a.Published() {
		t.Fatalf("Publish: %v, published %v", err, a.Published())
	}
	// the third process connects again and asks for its next row: the
	// rows 25 to 29 it missed are in the second's memory
	waitLong(t, "rows 25 to 29 at the third process", func() bool { row, n := newestN(b); return row == 29 && n == 29 })
	// (it connected at row 10: rows 10 to 29 are 20 rows)
	if st := b.MemoryState(); st.Rows != 20 {
		t.Fatalf("the third process has a gap: %+v", st)
	}

	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(out, "streams", "t", "copy")
	files, _ := filepath.Glob(filepath.Join(folder, "*.parquet"))
	if len(files) != 2 || !strings.Contains(filepath.Base(files[0]), "job") ||
		!strings.Contains(filepath.Base(files[1]), "next") {
		t.Fatalf("the files in the output archive: %v", files)
	}
	if _, err := os.Stat(filepath.Join(folder, catalogObject)); err != nil {
		t.Fatalf("the catalog in the output archive: %v", err)
	}
	if tk, _ := outTickets.get("t/copy"); tk != nil {
		t.Fatalf("the ticket of a closed reader stays: %+v", tk)
	}
	// the lock is free again
	c, err := third.Connect("t/copy", ConnectOptions{InputArchive: in, OutputArchive: out})
	if err != nil {
		t.Fatalf("the output archive after its writer closed: %v", err)
	}
	c.Close()

	plain, err := second.Connect("t/copy", ConnectOptions{InputArchive: in})
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	refused("StartParquet with no output archive", plain.StartParquet("x", nil), "no output archive")
	refused("Publish with no output archive", plain.Publish(), "does not write it")
}

// The first writer starts again: its new run is a new stream in the
// output archive too, with the new run in its ticket, and the earlier
// run's file is finished.
func TestAWriterThatStartsAgainIsANewRunInTheOutputArchive(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	s, err := first.CreateStream("t/again", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := second.Connect("t/again", ConnectOptions{InputArchive: in, OutputArchive: out,
		Memory: &MemoryOptions{Rows: 400}, Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	b, err := third.Connect("t/again", ConnectOptions{InputArchive: out, Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "row 9 in the output archive", func() bool { return a.ArchiveRowNumber() == 9 })
	waitLong(t, "row 9 at the third process", func() bool { row, _ := newestN(b); return row == 9 })
	run1 := s.run
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // a run is a start time
	s, err = first.CreateStream("t/again", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.run == run1 {
		t.Fatal("the test's two runs have one name")
	}
	_, outTickets, _ := second.resolve(out)
	waitLong(t, "the new run's ticket in the output archive", func() bool {
		tk, _ := outTickets.get("t/again")
		return tk != nil && tk.Run == s.run
	})
	// the third process drops the earlier run's rows and connects to
	// the new run's stream; a reader gets the rows from its connection on
	waitLong(t, "the third process on the new run", func() bool {
		return b.MemoryState().Rows == 0 && b.ConnectionState().State == "streaming"
	})
	writeRows(t, s, 100, 5) // the new run's rows 0 to 4
	waitLong(t, "the new run in the output archive", func() bool { return a.ArchiveRowNumber() == 4 })
	waitLong(t, "the new run at the third process", func() bool {
		row, n := newestN(b)
		return row == 4 && n == 104
	})
	if st := b.MemoryState(); st.Rows != 5 {
		t.Fatalf("the third process holds rows of two runs: %+v", st)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(out, "streams", "t", "again", "*.parquet"))
	if len(files) != 2 {
		t.Fatalf("one file for each run in the output archive: %v", files)
	}
}

// A reader that connects again asks for the row after the rows it has:
// the rows the writer committed while the reader was away arrive, when
// the writer still holds them.
func TestAReaderThatConnectsAgainHasNoGap(t *testing.T) {
	first, second, _ := threeProcesses(t)
	in := t.TempDir()
	s, err := first.CreateStream("t/gap", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a, err := second.Connect("t/gap", ConnectOptions{InputArchive: in, Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "10 rows received", func() bool { row, _ := newestN(a); return row == 9 })
	// the connection goes, and the writer commits 10 rows meanwhile
	if err := s.Unpublish(); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 10, 10)
	if err := s.Publish(); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the reader has the rows again", func() bool { row, n := newestN(a); return row == 19 && n == 19 })
	if st := a.MemoryState(); st.Rows != 20 {
		t.Fatalf("the reader's memory has a gap: %+v", st)
	}
}

// The process with the output archive starts again while the first
// writer runs and is quiet. Its new stream begins at the first writer's
// next row, before a row arrives: the reader of its live feed, which
// asks for the row after the rows it has, is served and not refused.
func TestAnOutputArchiveThatStartsAgainKeepsItsReaders(t *testing.T) {
	first, second, third := threeProcesses(t)
	in, out := t.TempDir(), t.TempDir()
	s, err := first.CreateStream("t/relay", testSchema(), StreamOptions{Archive: in,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeRows(t, s, 0, 10)
	a, err := second.Connect("t/relay", ConnectOptions{InputArchive: in, OutputArchive: out,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	b, err := third.Connect("t/relay", ConnectOptions{InputArchive: out, Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.WaitConnected(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 10, 10)
	waitUntil(t, "row 19 at the third process", func() bool { row, _ := newestN(b); return row == 19 })
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the third process sees its writer go", func() bool {
		return b.ConnectionState().State != "streaming"
	})
	a, err = second.Connect("t/relay", ConnectOptions{InputArchive: in, OutputArchive: out,
		Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	// no row is written meanwhile: the new stream has none, and begins at row 20
	waitLong(t, "the third process is served again", func() bool {
		return b.ConnectionState().State == "streaming"
	})
	if st := a.MemoryState(); st.Rows != 0 {
		t.Fatalf("the new stream's memory before a row: %+v", st)
	}
	writeRows(t, s, 20, 5)
	waitUntil(t, "row 24 at the third process", func() bool { row, n := newestN(b); return row == 24 && n == 24 })
	if st := b.MemoryState(); st.Rows != 15 {
		t.Fatalf("the third process, rows 10 to 24: %+v", st)
	}
}
