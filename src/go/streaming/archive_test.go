package streaming

import (
	"path/filepath"
	"strings"
	"testing"
)

// A Go writer's ticket says what the archive holds: the newest archived
// row, and each unfinished file with its newest checkpoint version, its
// first row and its row counts. A finished file leaves the ticket; the
// archived row stays.
func TestTicketSaysWhatTheArchiveHolds(t *testing.T) {
	root := t.TempDir()
	tel, err := newProcess(processConfig{Archive: root})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("t/archive", testSchema(), StreamOptions{Memory: &MemoryOptions{Rows: 400},
		Archive: root, Parquet: &ParquetOptions{RowGroupRows: 100, CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	ticket := func() *Ticket {
		tk, err := ticketsOf(tel).get("t/archive")
		if err != nil {
			t.Fatal(err)
		}
		return tk
	}
	archived := func(row int64) func() bool {
		return func() bool {
			tk := ticket()
			return tk != nil && tk.ArchivedRow != nil && *tk.ArchivedRow == row
		}
	}
	// before any row: the archive holds nothing of this run
	waitUntil(t, "the first ticket", func() bool { return ticket() != nil })
	if tk := ticket(); tk.ArchivedRow == nil || *tk.ArchivedRow != -1 || len(tk.Files) != 0 ||
		tk.KeepSeconds != 600 || tk.ArchivedAt != 0 {
		t.Fatalf("the ticket before any row: %+v", tk)
	}
	// 130 rows: one row group of 100 final, 30 in the tail checkpoint
	writeRows(t, s, 0, 100)
	writeRows(t, s, 100, 30)
	waitUntil(t, "row 129 archived", func() bool {
		s.Commit() // the checkpoint is due by time
		return archived(129)()
	})
	tk := ticket()
	if len(tk.Files) != 1 || tk.ArchivedAt == 0 {
		t.Fatalf("the ticket with one open file: %+v", tk)
	}
	f := tk.Files[0]
	dir := filepath.Join(root, "streams", "t", "archive") + "/"
	if !strings.HasPrefix(f.Checkpoint, dir) || !strings.HasSuffix(f.Checkpoint, ".ckpt") ||
		f.FirstRow == nil || *f.FirstRow != 0 || f.FinalRows == nil || *f.FinalRows != 100 ||
		f.Rows == nil || *f.Rows != 130 {
		t.Fatalf("the open file in the ticket: %+v (first %v final %v rows %v)", f,
			f.FirstRow, f.FinalRows, f.Rows)
	}
	// a cut finishes the file: it leaves the ticket, the archived row stays
	s.Cut()
	waitUntil(t, "the finished file leaves the ticket", func() bool {
		return len(ticket().Files) == 0
	})
	if !archived(129)() {
		t.Fatalf("the archived row after the cut: %+v", ticket().ArchivedRow)
	}
	// the next file begins at row 130
	writeRows(t, s, 130, 20)
	waitUntil(t, "row 149 archived", func() bool {
		s.Commit()
		return archived(149)()
	})
	tk = ticket()
	if len(tk.Files) != 1 || *tk.Files[0].FirstRow != 130 || *tk.Files[0].Rows != 20 ||
		*tk.Files[0].FinalRows != 0 {
		t.Fatalf("the second file in the ticket: %+v", tk.Files)
	}
}

// ticketsOf is where the tickets of a test process's archive are.
func ticketsOf(t *process) ticketArchive {
	_, tickets, _ := t.resolve("")
	return tickets
}

// Where the files go is the archive, and nowhere else: a stream with no
// archive is refused parquet, an archive that is a prefix inside a bucket is
// refused, and a reader that writes files needs an archive of its own.
func TestFilesGoToTheArchive(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	refused := func(what string, err error, part string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), part) {
			t.Fatalf("%s: %v, want it refused with %q", what, err, part)
		}
	}
	_, err = tel.CreateStream("t/noarchive", testSchema(), StreamOptions{
		Parquet: &ParquetOptions{}})
	refused("parquet with no archive and no local dir", err, "no archive and no local dir")
	_, err = tel.CreateStream("t/prefix", testSchema(), StreamOptions{Archive: "s3://bucket/some/prefix"})
	refused("a prefix inside a bucket", err, "an archive is a whole bucket")

	archive := t.TempDir()
	s, err := tel.CreateStream("t/where", testSchema(), StreamOptions{Archive: archive,
		Memory: &MemoryOptions{Rows: 400}, Parquet: &ParquetOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	writeRows(t, s, 0, 10)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(archive, "streams", "t", "where", "*.parquet"))
	if len(files) != 1 {
		t.Fatalf("the files under the archive's streams/t/where/: %v", files)
	}

	_, err = tel.Connect("t/where", ConnectOptions{InputArchive: archive, Parquet: &ParquetOptions{}})
	refused("a reader with parquet and no archive for it", err, "needs ConnectOptions.OutputArchive")
	_, err = tel.Connect("t/where", ConnectOptions{InputArchive: archive, Parquet: &ParquetOptions{},
		OutputArchive: "file://" + archive + "/"})
	refused("a reader whose output archive is its input archive", err, "One writer for a stream in each archive")
}
