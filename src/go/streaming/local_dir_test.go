package streaming

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/neofactory/streaming-parquet/src/go/pqc"
)

// fakeBucket is a directory that plays a bucket: every call on it fails
// while down is set, as a bucket that cannot be reached does.
type fakeBucket struct {
	dir  *pqc.DirSink
	down *atomic.Bool
}

var errAway = errors.New("the bucket cannot be reached")

func (b *fakeBucket) Put(name string, data []byte) error {
	if b.down.Load() {
		return errAway
	}
	return b.dir.Put(name, data)
}
func (b *fakeBucket) Get(name string, offset, length int64) ([]byte, error) {
	if b.down.Load() {
		return nil, errAway
	}
	return b.dir.Get(name, offset, length)
}
func (b *fakeBucket) Size(name string) (int64, error) {
	if b.down.Load() {
		return 0, errAway
	}
	return b.dir.Size(name)
}
func (b *fakeBucket) Exists(name string) bool { return !b.down.Load() && b.dir.Exists(name) }
func (b *fakeBucket) Delete(name string) error {
	if b.down.Load() {
		return errAway
	}
	return b.dir.Delete(name)
}
func (b *fakeBucket) List(prefix string) ([]string, error) {
	if b.down.Load() {
		return nil, errAway
	}
	return b.dir.List(prefix)
}
func (b *fakeBucket) Assemble(dest string, sources []pqc.Source) error {
	if b.down.Load() {
		return errAway
	}
	return b.dir.Assemble(dest, sources)
}
func (b *fakeBucket) PartMin() uint64 { return 0 }
func (b *fakeBucket) Sub(prefix string) pqc.Sink {
	return &fakeBucket{dir: b.dir.Sub(prefix).(*pqc.DirSink), down: b.down}
}
func (b *fakeBucket) URI() string {
	return "s3://fake-bucket/" + strings.TrimPrefix(b.dir.URI(), "file://")
}
func (b *fakeBucket) GetVersion(name string) ([]byte, string, error) {
	if b.down.Load() {
		return nil, "", errAway
	}
	return b.dir.GetVersion(name)
}
func (b *fakeBucket) PutIfVersion(name string, data []byte, version string) (string, error) {
	if b.down.Load() {
		return "", errAway
	}
	return b.dir.PutIfVersion(name, data, version)
}

const fakeArchive = "s3://fake-bucket"

// withFakeBucket makes a process whose archive "s3://fake-bucket" is a
// directory: its files through the fake bucket, its tickets as files.
func withFakeBucket(t *testing.T) (*process, *fakeBucket, string) {
	t.Helper()
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ds, _ := pqc.NewDirSink(dir)
	bucket := &fakeBucket{dir: ds, down: &atomic.Bool{}}
	tel.sinks[fakeArchive] = bucket
	tel.archives[fakeArchive] = &fileArchive{base: filepath.Join(dir, "tickets")}
	return tel, bucket, dir
}

func parquetFiles(t *testing.T, folder string) []string {
	t.Helper()
	found, _ := filepath.Glob(filepath.Join(folder, "*.parquet"))
	sort.Strings(found)
	return found
}

// A bucket archive is written through the local dir. The upload copies it;
// while the bucket is away the writer goes on, a file ends locally and
// waits, the ticket says only what the bucket holds; when the bucket is
// back the upload catches up, and both copies end with the same files.
func TestLocalDirAndArchive(t *testing.T) {
	tel, bucket, bucketDir := withFakeBucket(t)
	defer tel.Close()
	localDir := t.TempDir()
	s, err := tel.CreateStream("t/localdir", testSchema(), StreamOptions{Archive: fakeArchive, LocalDir: localDir,
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{CheckpointSeconds: 0.05, ArchiveSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	archived := func() int64 {
		tk, err := ticketsOf2(tel).get("t/localdir")
		if err != nil || tk == nil || tk.ArchivedRow == nil {
			return -2
		}
		return *tk.ArchivedRow
	}
	if st := s.ArchiveState(); st == nil || st.Failing {
		t.Fatalf("upload state at start: %+v", st)
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "row 9 in the local dir", func() bool { return s.LocalDirRowNumber() == 9 })
	waitUntil(t, "row 9 in the bucket, by the ticket", func() bool { return archived() == 9 })
	if tk, _ := ticketsOf2(tel).get("t/localdir"); tk.ArchiveSeconds != 0.05 ||
		len(tk.Files) != 1 || !strings.HasPrefix(tk.Files[0].Checkpoint, "s3://fake-bucket/") {
		t.Fatalf("the ticket of an uploaded stream: %+v", tk)
	}
	if st := s.LocalDirState(); !strings.HasPrefix(st.Location, "file://"+localDir) &&
		!strings.HasPrefix(st.Location, localDir) {
		t.Fatalf("the local dir's location: state says %q", st.Location)
	}

	// the bucket goes away
	bucket.down.Store(true)
	writeRows(t, s, 10, 10)
	waitUntil(t, "row 19 in the local dir", func() bool { return s.LocalDirRowNumber() == 19 })
	waitUntil(t, "the archive says it fails", func() bool { return s.ArchiveState().Failing })
	if st := s.LocalDirState(); st.Failing {
		t.Fatalf("the files fail while only the bucket is away: %+v", st)
	}
	bucket.down.Store(false) // to read the ticket: its archive is the same directory
	if got := archived(); got != 9 {
		bucket.down.Store(true)
		t.Fatalf("the ticket's archived row while the bucket was away: %d, want 9", got)
	}
	bucket.down.Store(true)
	s.Cut() // the file ends locally, and waits for the bucket
	writeRows(t, s, 20, 5)
	waitUntil(t, "row 24 in the local dir", func() bool { return s.LocalDirRowNumber() == 24 })
	waitUntil(t, "one file pending", func() bool { return len(s.ArchiveState().NotArchived) == 1 })
	if st := s.ArchiveState(); !st.Failing || st.Error == "" {
		t.Fatalf("upload state during the outage: %+v", st)
	}

	// the bucket is back
	bucket.down.Store(false)
	waitUntil(t, "the upload recovered and nothing is pending", func() bool {
		st := s.ArchiveState()
		return !st.Failing && len(st.NotArchived) == 0
	})
	waitUntil(t, "row 24 in the bucket, by the ticket", func() bool { return archived() == 24 })
	waitCatalog(t, s, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	local := parquetFiles(t, filepath.Join(localDir, "streams", "t", "localdir"))
	far := parquetFiles(t, filepath.Join(bucketDir, "streams", "t", "localdir"))
	if len(local) != 2 || len(far) != 2 {
		t.Fatalf("finished files: %v in the localDir, %v in the bucket", local, far)
	}
	for i := range local {
		a, _ := os.ReadFile(local[i])
		b, _ := os.ReadFile(far[i])
		if filepath.Base(local[i]) != filepath.Base(far[i]) || len(a) == 0 || !bytes.Equal(a, b) {
			t.Fatalf("%s and %s differ", local[i], far[i])
		}
	}
	if _, err := os.Stat(filepath.Join(bucketDir, "streams", "t", "localdir", catalogObject)); err != nil {
		t.Fatalf("the catalog is not in the bucket: %v", err)
	}
	if _, err := os.Stat(filepath.Join(localDir, "streams", "t", "localdir", catalogObject)); err == nil {
		t.Fatal("a catalog was written in the local dir")
	}
}

// ticketsOf2 is the ticket archive of the fake bucket.
func ticketsOf2(t *process) ticketArchive { return t.archives[fakeArchive] }

type localDirRow struct {
	N int64   `parquet:"n"`
	X float64 `parquet:"x"`
}

// leftover writes a file of 500 rows into sink as an earlier run left
// it: versions and objects, not assembled.
func leftover(t *testing.T, sink pqc.Sink, name string) {
	t.Helper()
	w, err := pqc.NewWriter(name, sink, 4096, true)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]localDirRow, 500)
	for i := range rows {
		rows[i] = localDirRow{int64(i), float64(i) * 0.5}
	}
	if _, err := pqc.WriteRows(w, rows); err != nil {
		t.Fatal(err)
	}
	w.Free()
}

// THE SWEEP AT START, with a local dir. A file an earlier run left in the
// local dir is sent and ended by the first passes. A file whose local copy
// was assembled, and whose bucket copy was not, is ended from the
// bucket's own objects.
func TestLocalDirRecoveryAtStart(t *testing.T) {
	tel, _, bucketDir := withFakeBucket(t)
	defer tel.Close()
	localDir := t.TempDir()
	local, _ := pqc.NewDirSink(filepath.Join(localDir, "streams", "t", "left"))
	far, _ := pqc.NewDirSink(filepath.Join(bucketDir, "streams", "t", "left"))
	// one: in the local dir only, not assembled
	leftover(t, local, "20260101-000000.parquet")
	// two: sent to the bucket, assembled in the local dir, the crash before
	// the bucket's assembly
	leftover(t, local, "20260101-000001.parquet")
	names, _ := local.List("20260101-000001.parquet.")
	for _, n := range names {
		data, _ := local.Get(n, 0, -1)
		if err := far.Put(n, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pqc.Finalize("20260101-000001.parquet", local); err != nil {
		t.Fatal(err)
	}

	s, err := tel.CreateStream("t/left", testSchema(), StreamOptions{Archive: fakeArchive, LocalDir: localDir,
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{ArchiveSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "both leftovers finished in the bucket", func() bool {
		return far.Exists("20260101-000000.parquet") && far.Exists("20260101-000001.parquet") &&
			len(s.ArchiveState().NotArchived) == 0
	})
	for _, name := range []string{"20260101-000000.parquet", "20260101-000001.parquet"} {
		a, _ := local.Get(name, 0, -1)
		b, _ := far.Get(name, 0, -1)
		if len(a) == 0 || !bytes.Equal(a, b) {
			t.Fatalf("%s: %d bytes in the localDir, %d in the bucket", name, len(a), len(b))
		}
	}
	left, _ := local.List("")
	for _, n := range left {
		if strings.Contains(n, ".ckpt") {
			t.Fatalf("the local dir still has %s", n)
		}
	}
	waitCatalog(t, s, 2)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// The first archive pass of a writer that starts does not wait for
// ArchiveSeconds: a file an earlier run left in the local dir is in the
// archive, finished, at once. Readers of the archive get its rows only
// then, and the writer's new rows reach them from the start.
func TestTheRecoveryAtStartDoesNotWaitForTheArchiveInterval(t *testing.T) {
	tel, _, bucketDir := withFakeBucket(t)
	defer tel.Close()
	localDir := t.TempDir()
	local, _ := pqc.NewDirSink(filepath.Join(localDir, "streams", "t", "atonce"))
	far, _ := pqc.NewDirSink(filepath.Join(bucketDir, "streams", "t", "atonce"))
	leftover(t, local, "20260101-000000.parquet")

	s, err := tel.CreateStream("t/atonce", testSchema(), StreamOptions{Archive: fakeArchive, LocalDir: localDir,
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{ArchiveSeconds: 3600}})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the leftover finished in the bucket, with an hour between the passes", func() bool {
		return far.Exists("20260101-000000.parquet") && len(s.ArchiveState().NotArchived) == 0
	})
	a, _ := local.Get("20260101-000000.parquet", 0, -1)
	b, _ := far.Get("20260101-000000.parquet", 0, -1)
	if len(a) == 0 || !bytes.Equal(a, b) {
		t.Fatalf("%d bytes in the local dir, %d in the bucket", len(a), len(b))
	}
	waitCatalog(t, s, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A stream with no archive writes its files to the local dir alone: no
// upload, no ticket, no catalog.
func TestNoArchiveWritesToTheLocalDir(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	localDir := t.TempDir()
	s, err := tel.CreateStream("t/alone", testSchema(), StreamOptions{LocalDir: localDir,
		Memory: &MemoryOptions{Rows: 400}, Parquet: &ParquetOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	if s.ArchiveState() != nil {
		t.Fatal("a stream with no archive has an archive state")
	}
	writeRows(t, s, 0, 10)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(localDir, "streams", "t", "alone")
	if got := parquetFiles(t, folder); len(got) != 1 {
		t.Fatalf("the local dir's files: %v", got)
	}
	if _, err := os.Stat(filepath.Join(folder, catalogObject)); err == nil {
		t.Fatal("a stream with no archive wrote a catalog")
	}
	if _, err := os.Stat(filepath.Join(localDir, "tickets")); err == nil {
		t.Fatal("a stream with no archive wrote a ticket")
	}
}

// A cut archives at once: the finished file is in the archive long
// before the archive interval, and the two row numbers say where the
// rows are.
func TestCutArchivesAtOnce(t *testing.T) {
	tel, _, bucketDir := withFakeBucket(t)
	defer tel.Close()
	s, err := tel.CreateStream("t/cutnow", testSchema(), StreamOptions{Archive: fakeArchive, LocalDir: t.TempDir(),
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{CheckpointSeconds: 0.05, ArchiveSeconds: 3600}})
	if err != nil {
		t.Fatal(err)
	}
	if s.LocalDirRowNumber() != -1 || s.ArchiveRowNumber() != -1 {
		t.Fatalf("before a row: local dir %d, archive %d", s.LocalDirRowNumber(), s.ArchiveRowNumber())
	}
	writeRows(t, s, 0, 30)
	waitUntil(t, "row 29 in the local dir", func() bool { return s.LocalDirRowNumber() == 29 })
	if got := s.ArchiveRowNumber(); got >= 29 {
		t.Fatalf("the archive has row %d: the next pass is an hour away", got)
	}
	s.Cut()
	waitUntil(t, "row 29 in the archive, at once after the cut", func() bool { return s.ArchiveRowNumber() == 29 })
	waitUntil(t, "no finished file is left to archive", func() bool { return len(s.ArchiveState().NotArchived) == 0 })
	if far := parquetFiles(t, filepath.Join(bucketDir, "streams", "t", "cutnow")); len(far) != 1 {
		t.Fatalf("the archive's finished files: %v", far)
	}
	if s.InProgressParquetFile() != "" {
		t.Fatalf("a file is open after the cut: %s", s.InProgressParquetFile())
	}
}

// An archive in a directory behind a local dir: written in the local
// dir, archived to the directory. One rule for every kind of archive.
func TestDirectoryArchiveBehindALocalDir(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	archive, localDir := t.TempDir(), t.TempDir()
	s, err := tel.CreateStream("t/dirdir", testSchema(), StreamOptions{Archive: archive, LocalDir: localDir,
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{CheckpointSeconds: 0.05, ArchiveSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	if st := s.LocalDirState(); st == nil || st.Failing || st.Location != filepath.Join(localDir, "streams", "t", "dirdir") {
		t.Fatalf("the local dir's state: %+v", st)
	}
	writeRows(t, s, 0, 20)
	waitUntil(t, "row 19 in the archive", func() bool { return s.ArchiveRowNumber() == 19 })
	s.Cut()
	waitUntil(t, "the finished file in the archive directory", func() bool {
		return len(parquetFiles(t, filepath.Join(archive, "streams", "t", "dirdir"))) == 1
	})
	if st := s.ArchiveState(); st.Failing || st.Location != archive+"/streams/t/dirdir" {
		t.Fatalf("the archive's state: %+v", st)
	}
}

// With no local dir a stream has no local dir state, and its rows go
// straight to the archive.
func TestNoLocalDir(t *testing.T) {
	tel, err := newProcess(processConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Close()
	s, err := tel.CreateStream("t/nolocal", testSchema(), StreamOptions{Archive: t.TempDir(),
		Memory:  &MemoryOptions{Rows: 400},
		Parquet: &ParquetOptions{CheckpointSeconds: 0.05}})
	if err != nil {
		t.Fatal(err)
	}
	if s.LocalDirState() != nil || s.LocalDirRowNumber() != -1 {
		t.Fatalf("a stream with no local dir: state %+v, row %d", s.LocalDirState(), s.LocalDirRowNumber())
	}
	writeRows(t, s, 0, 10)
	waitUntil(t, "row 9 in the archive", func() bool { return s.ArchiveRowNumber() == 9 })
}
