package streaming

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/neofactory/streaming-parquet/src/go/pqc"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// The archive row number: the newest row the archive has. A consumer
// that must acknowledge its input only once the row is there compares a
// row's number against it; the checkpoint interval moves it, with no
// call from the producer.
func TestRowNumberFollowsTheCheckpoint(t *testing.T) {
	tel, err := newProcess(processConfig{FlightAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	if tel.FlightPort() == 0 {
		t.Fatal("a configured Flight address did not bind")
	}
	s, err := tel.CreateStream("t/rownumber", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 2000},
			Archive: t.TempDir(), Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.ArchiveRowNumber(); got != -1 {
		t.Fatalf("before any row: archive row %d, want 0", got)
	}
	writeRows(t, s, 0, 10)
	// Not yet: the checkpoint interval has not elapsed.
	if got := s.ArchiveRowNumber(); got != -1 {
		t.Fatalf("right after commit: archive row %d, want 0", got)
	}
	// no call from here: the stream's goroutine writes the checkpoint
	waitUntil(t, "the checkpoint", func() bool { return s.ArchiveRowNumber() >= 9 })
	if got := s.ArchiveRowNumber(); got != 9 {
		t.Fatalf("after the checkpoint: archive row %d, want 10", got)
	}
	writeRows(t, s, 10, 5)
	if err := s.StopParquet(); err != nil {
		t.Fatal(err)
	}
	if got := s.ArchiveRowNumber(); got != 14 {
		t.Fatalf("after stop: archive row %d, want 15", got)
	}
}

// The ring holds two row groups: either size follows from the other,
// DuckDB's row group when neither is given, and a ring under two row
// groups is refused by CreateStream and Connect.
func TestRingHoldsTwoRowGroups(t *testing.T) {
	for _, c := range []struct{ ring, group, wantRing, wantGroup int64 }{
		{0, 0, 245_760, 122_880},
		{0, 500, 1000, 500},
		{1000, 0, 1000, 500},
		{3000, 1000, 3000, 1000},
	} {
		ring, group, err := ringSizes("t", c.ring, c.group)
		if err != nil || ring != c.wantRing || group != c.wantGroup {
			t.Fatalf("ringSizes(%d, %d) = %d, %d, %v; want %d, %d",
				c.ring, c.group, ring, group, err, c.wantRing, c.wantGroup)
		}
	}
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	_, err = tel.CreateStream("t/small", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 1999},
		Archive: t.TempDir(), Parquet: &ParquetOptions{RowGroupRows: 1000}})
	if err == nil || !strings.Contains(err.Error(), "less than two row groups") {
		t.Fatalf("CreateStream: %v, want the ring refused", err)
	}
	if _, err := tel.Connect("t/small", ConnectOptions{Memory: &MemoryOptions{Rows: 1999},
		Parquet: &ParquetOptions{RowGroupRows: 1000}}); err == nil {
		t.Fatal("Connect accepted a ring under two row groups")
	}
}

// A checkpoint publishes new rows only: with nothing committed since the
// last one, the next interval writes no checkpoint.
func TestCheckpointSkipsWhenNothingNew(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/idle", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 2000},
		Archive: dir, Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	// no call from here: the stream's goroutine writes the checkpoint
	waitUntil(t, "the checkpoint", func() bool { return s.ArchiveRowNumber() >= 9 })
	ckpt := func() time.Time {
		m, err := filepath.Glob(filepath.Join(dir, "streams", "t", "idle", "*.ckpt"))
		if err != nil || len(m) != 1 {
			t.Fatalf("checkpoint files %v, %v", m, err)
		}
		fi, err := os.Stat(m[0])
		if err != nil {
			t.Fatal(err)
		}
		return fi.ModTime()
	}
	before := ckpt()
	for i := 0; i < 10; i++ { // ten intervals with nothing new
		time.Sleep(60 * time.Millisecond)
	}
	if after := ckpt(); !after.Equal(before) {
		t.Fatalf("an idle stream rewrote its checkpoint (%v -> %v)", before, after)
	}
}

// A file is cut when its row groups reach FileCutBytes: the next row
// group begins a new file, and no row is lost at the cut.
func TestFileIsCutByBytes(t *testing.T) {
	was := FileCutBytes
	FileCutBytes = 4000
	defer func() { FileCutBytes = was }()
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/bytecut", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 400},
			Archive: dir, Parquet: &ParquetOptions{RowGroupRows: 200, Compression: "none"}})
	if err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 12; k++ { // 12 row groups of 200 rows
		writeRows(t, s, k*200, 200)
		// a ring of two row groups: let each group be written
		want := int64(k+1) * 200
		waitUntil(t, "the row group", func() bool { return s.ArchiveRowNumber() >= want-1 })
	}
	if err := s.StopParquet(); err != nil {
		t.Fatal(err)
	}
	var files []string
	rows := 0
	err = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if os.IsNotExist(err) {
			return nil // the catalog pass's temporary file, gone again
		}
		if err == nil && strings.HasSuffix(p, ".parquet") && !info.IsDir() {
			files = append(files, p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 3 {
		t.Fatalf("12 row groups with a cut at 4,000 bytes made %d file(s): %v", len(files), files)
	}
	for _, f := range files {
		n, err := parquetRows(f)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		rows += n
	}
	if rows != 2400 {
		t.Fatalf("the files hold %d rows, want 2400", rows)
	}
}

// parquetRows is the row count of the parquet file at path.
func parquetRows(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	defer r.Close()
	return int(r.NumRows()), nil
}

// A writer's ticket says when a reader may call it dead: three beats,
// at least 30 seconds, by the one rule in the core. A ticket that does
// not say gets the rule for a writer with no beat.
func TestTicketSaysWhenItIsStale(t *testing.T) {
	root := t.TempDir()
	tel, err := newProcess(processConfig{Archive: root})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("t/stale", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 2000}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var tk *Ticket
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if tk, err = ticketsOf(tel).get("t/stale"); err != nil {
			t.Fatal(err)
		}
		if tk != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if tk == nil {
		t.Fatal("no ticket after 5 s")
	}
	if want := 3 * heartbeatInterval.Seconds(); tk.StaleAfter != want || tk.staleAfter() != want {
		t.Fatalf("stale_after: the ticket says %v, want three beats = %v", tk.StaleAfter, want)
	}
	if got := (&Ticket{Name: "t/old"}).staleAfter(); got != 30 {
		t.Fatalf("a ticket that names no stale_after: %v s, want 30", got)
	}
	if got := pqc.DeadAfter(5 * time.Second); got != 30*time.Second {
		t.Fatalf("a 5 s beat: dead after %v, want 30 s", got)
	}
}

// fileRows reads the n column of every finished parquet file in dir,
// keyed by file name.
func fileRows(t *testing.T, dir string) map[string][]int64 {
	t.Helper()
	out := map[string][]int64{}
	names, _ := filepath.Glob(filepath.Join(dir, "*.parquet"))
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		r, err := file.NewParquetReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		var rows []int64
		for g := 0; g < r.NumRowGroups(); g++ {
			col, err := r.RowGroup(g).Column(0)
			if err != nil {
				t.Fatal(err)
			}
			cr := col.(*file.Int64ColumnChunkReader)
			buf := make([]int64, r.RowGroup(g).NumRows())
			got, _, err := cr.ReadBatch(int64(len(buf)), buf, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, buf[:got]...)
		}
		r.Close()
		out[filepath.Base(name)] = rows
	}
	return out
}

// StartParquet on a recording stream is a mark: the open file ends
// there with every earlier row in it, and the new file holds the rows
// committed after.
func TestStartParquetIsAMark(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/mark", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 400},
		Archive: dir, Parquet: &ParquetOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 25)
	if err := s.StartParquet("B", nil); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 25, 15)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got := fileRows(t, filepath.Join(dir, "streams", "t", "mark"))
	if len(got) != 2 {
		t.Fatalf("files: %v, want two", got)
	}
	for name, rows := range got {
		lo, hi := int64(0), int64(25)
		if strings.HasSuffix(name, "-B.parquet") {
			lo, hi = 25, 40
		}
		if int64(len(rows)) != hi-lo || rows[0] != lo || rows[len(rows)-1] != hi-1 {
			t.Fatalf("%s holds %v, want [%d, %d)", name, rows, lo, hi)
		}
	}
}

// A stream created with no parquet options writes no file until a
// StartParquet gives them, and then only the rows committed after.
func TestStartParquetOnAStreamCreatedWithNone(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/late", testSchema(), StreamOptions{Archive: dir, Memory: &MemoryOptions{Rows: 400}})
	if err != nil {
		t.Fatal(err)
	}
	if s.ParquetOptions() != nil {
		t.Fatal("a stream created with none has parquet options")
	}
	writeRows(t, s, 0, 25)
	if err := s.StartParquet("X", &ParquetOptions{RowGroupRows: 300}); err == nil ||
		!strings.Contains(err.Error(), "less than two row groups") {
		t.Fatalf("a row group of 300 in a ring of 400: %v, want it refused", err)
	}
	if err := s.StartParquet("DBG", &ParquetOptions{}); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 25, 15)
	if err := s.StopParquet(); err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 40, 5) // off again: in no file
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got := fileRows(t, filepath.Join(dir, "streams", "t", "late"))
	if len(got) != 1 {
		t.Fatalf("files: %v, want one", got)
	}
	for name, rows := range got {
		if len(rows) != 15 || rows[0] != 25 || rows[14] != 39 {
			t.Fatalf("%s holds %v, want [25, 40)", name, rows)
		}
	}
}

// A write fault shows in ArchiveState, not as the result of a call, and
// clears when a write works again.
func TestArchiveStateShowsAWriteFault(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/fault", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 2000},
		Archive: dir, Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	if st := s.ArchiveState(); st.Failing || st.Location == "" {
		t.Fatalf("a new stream: %+v", st)
	}
	folder := filepath.Join(dir, "streams", "t", "fault")
	if err := os.Chmod(folder, 0o500); err != nil { // no new file can be made
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "the fault", func() bool { return s.ArchiveState().Failing })
	if st := s.ArchiveState(); st.Error == "" || s.ArchiveRowNumber() != -1 {
		t.Fatalf("failing: %+v, archive row %d", st, s.ArchiveRowNumber())
	}
	if err := os.Chmod(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the recovery", func() bool {
		return !s.ArchiveState().Failing && s.ArchiveRowNumber() == 9
	})
}

// An internal stream has no ticket and is not served; Publish and
// Unpublish change a running stream.
func TestPublishedOrInternal(t *testing.T) {
	root := t.TempDir()
	tel, err := newProcess(processConfig{Archive: root})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("t/int", testSchema(),
		StreamOptions{Memory: &MemoryOptions{Rows: 400}, Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	listed := func() bool {
		names, _ := tel.ListStreams("")
		for _, n := range names {
			if n == "t/int" {
				return true
			}
		}
		return false
	}
	served := func() bool {
		tel.flight.mu.Lock()
		defer tel.flight.mu.Unlock()
		return tel.flight.streams["t/int"] != nil
	}
	writeRows(t, s, 0, 10)
	if s.Published() || listed() || served() {
		t.Fatalf("an internal stream: published %v, ticket %v, served %v",
			s.Published(), listed(), served())
	}
	s.Publish()
	waitUntil(t, "the ticket", listed)
	if !s.Published() || !served() {
		t.Fatal("after Publish the stream is not served")
	}
	a, err := tel.Connect("t/int", ConnectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	waitUntil(t, "a reader", func() bool { return a.ConnectionState().State == "streaming" })
	s.Unpublish()
	if s.Published() || listed() || served() {
		t.Fatalf("after Unpublish: published %v, ticket %v, served %v",
			s.Published(), listed(), served())
	}
	writeRows(t, s, 10, 5) // the stream itself goes on
	if got := s.ring.NewestSeq(); got != 14 {
		t.Fatalf("newest seq %d, want 14", got)
	}
}

// Commit pins the rows of a write that is due. A writer that comes a
// whole ring around to rows not yet written waits at that pin, and no
// row is lost; when the archive works again every row is written.
func TestWriterWaitsForRowsNotYetWritten(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	dir := t.TempDir()
	s, err := tel.CreateStream("t/wait", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 400},
		Archive: dir, Parquet: &ParquetOptions{RowGroupRows: 200}})
	if err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(dir, "streams", "t", "wait")
	if err := os.Chmod(folder, 0o500); err != nil { // the archive fails
		t.Fatal(err)
	}
	defer os.Chmod(folder, 0o700)
	writeRows(t, s, 0, 200)   // one row group due: pinned, its write fails
	writeRows(t, s, 200, 200) // a second: the ring is full of unwritten rows
	waitUntil(t, "the fault", func() bool { return s.ArchiveState().Failing })
	_, err = s.ring.RowBegin(50 * time.Millisecond)
	if !ring.IsPinStalled(err) {
		t.Fatalf("a row into a ring of unwritten rows: %v, want the writer to wait at the pin", err)
	}
	if st := s.MemoryState(); st.LostRows != 0 || s.ArchiveRowNumber() != -1 {
		t.Fatalf("while the archive fails: %+v, archive row %d", st, s.ArchiveRowNumber())
	}
	if err := os.Chmod(folder, 0o700); err != nil { // the archive works again
		t.Fatal(err)
	}
	waitUntil(t, "every row written", func() bool { return s.ArchiveRowNumber() == 399 })
	writeRows(t, s, 400, 10) // and the writer goes on
	if st := s.ArchiveState(); st.Failing || s.MemoryState().LostRows != 0 {
		t.Fatalf("after the archive recovered: %+v", st)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	rows := 0
	for _, got := range fileRows(t, folder) {
		rows += len(got)
	}
	if rows != 410 {
		t.Fatalf("the files hold %d rows, want 410", rows)
	}
}

// The ticket's text, its members and the stale rule are the stream
// core's: Go writes the ticket through the core and reads it back the
// same, reads a ticket from a writer before 2026-11, and is told by
// name when a member is of the wrong kind.
func TestTicketIsTheCores(t *testing.T) {
	row, first, final := int64(41), int64(0), int64(30)
	want := Ticket{Name: "plant/press", Host: "10.0.0.5", Port: 8815,
		Ts: 1762979473.5, Run: "2026-11-12T20:31:12.123456Z",
		BeatSeconds: 15, StaleAfter: 45, CheckpointSeconds: 0.5,
		ArchivedRow: &row, ArchivedAt: 1762979472.25, KeepSeconds: 600,
		CatalogEtag: "\"abc-1\"", Revision: 7,
		Files: []TicketFile{
			{Checkpoint: "s3://b/streams/x/a.parquet.000003.ckpt", FirstRow: &first, FinalRows: &final},
			{Checkpoint: "s3://b/streams/x/b.parquet.000001.ckpt"}}}
	text, err := ticketText(&want)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{`"archive_seconds": null`, `"archived_row": 41`,
		`"unfinished": ["s3://b/streams/x/a.parquet.000003.ckpt", "s3://b/streams/x/b.parquet.000001.ckpt"]`,
		`"first_row": 0, "final_rows": 30, "rows": null`} {
		if !strings.Contains(string(text), member) {
			t.Fatalf("the ticket text has no %s:\n%s", member, text)
		}
	}
	got, err := ticketFromText(text)
	if err != nil || !reflect.DeepEqual(*got, want) {
		t.Fatalf("round trip: %+v, %v\nwant %+v", got, err, want)
	}
	staleAt := func(t *Ticket, wall float64) bool {
		setCoreClock(wall, 0)
		defer systemCoreClock()
		return t.isStale()
	}
	if staleAt(got, want.Ts+44.9) || !staleAt(got, want.Ts+45) {
		t.Fatal("stale at the wrong time: want exactly stale_after past ts")
	}
	old, err := ticketFromText([]byte(`{"name":"air/dfw","host":"h","port":1,"ts":100,"later":[1]}`))
	if err != nil || old.Host != "h" || old.ArchivedRow != nil || old.Revision != 0 {
		t.Fatalf("a ticket from an older writer: %+v, %v", old, err)
	}
	// a writer before 2026-12 gave three members other names
	before, err := ticketFromText([]byte(`{"name":"air/dfw","host":"h","port":1,"ts":100,` +
		`"upload_seconds":15,"stored_row":995,"stored_at":99.5}`))
	if err != nil || before.ArchivedRow == nil || *before.ArchivedRow != 995 ||
		before.ArchivedAt != 99.5 || before.ArchiveSeconds != 15 {
		t.Fatalf("a ticket with stored_row, stored_at and upload_seconds: %+v, %v", before, err)
	}
	if text, err := ticketText(before); err != nil || !strings.Contains(string(text), `"archived_row": 995`) ||
		strings.Contains(string(text), "stored_") || strings.Contains(string(text), "upload_seconds") {
		t.Fatalf("the ticket is written with the new names alone: %s, %v", text, err)
	}
	if old.staleAfter() != 30 || staleAt(old, 129.9) || !staleAt(old, 130) {
		t.Fatalf("an older ticket's stale rule: %v", old.staleAfter())
	}
	if _, err := ticketFromText([]byte(`{"port": "8815"}`)); err == nil ||
		!strings.Contains(err.Error(), "port is not a number") {
		t.Fatalf("a port that is text: %v, want it refused by name", err)
	}
}
