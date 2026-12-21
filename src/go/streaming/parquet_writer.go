package streaming

import (
	"bytes"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/neofactory/streaming-parquet/src/go/pqc"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// parquetWriter is the parquet path of a stream this process writes: a
// stream that CreateStream made, and the stream that a connected stream
// writes in its output archive (connect.go). It consumes committed rows
// [cursor, committed) from the ring and writes them through a
// pqc.Writer (chunks + THE checkpoint; safe through a crash, readable
// while written, finished on rotate).
//
// Its work is in two parts. plan decides that a write is due and pins
// its rows; that is cheap, and a Stream does it in Commit. write does the
// write; a Stream's goroutine does that. The owner's locks cover every
// call.
//
// Which rows are due, and when, is the stream core's rule (sp.h, THE
// WRITE PLAN): wp holds it and its state.
type parquetWriter struct {
	ring     *ring.Ring
	schema   *arrow.Schema
	name     string
	run      string // the writer's run: every file records it as sp_run
	location string // where the writer writes: the stream's folder in the local dir, or the sink's URI
	sink     pqc.Sink
	// With a local dir and an archive: sink is the local dir's folder, and
	// archiveSink the archive's. A pqc.Upload for each file the archive
	// does not have whole copies it to the archive and ends it there (the
	// core's rules). Nil: the writer writes straight to the archive, or
	// the stream has none.
	archiveSink      pqc.Sink
	archiveLocation  string // the stream's folder in the archive: what the ticket says
	passMu           sync.Mutex
	toArchive        []*pqc.Upload // the open file's, and each ended file's until it is done
	live             string        // the name of the open file, "" for none
	archiveRecovered bool          // the archive's half of the recovery at a start runs in the first pass
	archiveSeconds   float64       // the interval of the archive passes
	label            string
	wp               *writePlan
	archive          *archiveRecord // what the archive holds, for the ticket; the owner's
	cat              *catalog       // the catalog of the finished files; nil = none is kept
	log              *slog.Logger
	lostBefore       int64 // rows lost under this stream's earlier options
	// ended is called when a file is ended in a local dir that is copied
	// to an archive: the stream asks for an archive pass at once. It must
	// not block: the caller holds the stream's locks. Nil: nothing to do.
	ended func()

	// The writes owed, oldest first: each a row range, pinned when it
	// became due. plan adds to it; write does its head.
	queue []*work

	rowGroupRows    int64
	rowGroupSeconds float64
	ckptSeconds     float64
	compression     compress.Compression
	dictionary      []string // columns written with a dictionary; every other column has none

	w          *pqc.Writer
	fileSchema *arrow.Schema
	fileName   string
	writtenRow int64 // the newest row in a written piece or a checkpoint; -1 for none
}

// recording reports whether rows are being planned into files.
func (a *parquetWriter) recording() bool { return a.wp.on() }

// lost is the count of rows the ring reused before they were written.
func (a *parquetWriter) lost() int64 { return a.lostBefore + a.wp.lost() }

// ParquetOptions says how a stream's rows are written to parquet. Where
// is the stream's archive: the files are at <archive>/streams/<name>/.
type ParquetOptions struct {
	RowGroupRows   int64   // rows per row group; see ringSizes for the default
	ArchiveSeconds float64 // with a local dir: the interval of the pass that copies it to the bucket; 0 = 5 s
	// CatalogCopySeconds: the interval of the catalog's dated copies,
	// catalog.<YYYYMMDD-HHMMSS>.sqlite beside it, each made only if the
	// catalog changed since the newest one. 0 = a day; negative = none.
	CatalogCopySeconds float64
	RowGroupSeconds    float64  // also flush a partial group after this
	CheckpointSeconds  float64  // tail-checkpoint interval between flushes
	Compression        string   // "zstd" (default, level 9) | "snappy" | "none"
	Dictionary         []string // top-level columns to dictionary-encode; default none
}

// defaultArchiveSeconds is the interval of the archive passes when the
// options give none (the Python ParquetOptions.archive_seconds default).
const defaultArchiveSeconds = 5.0

// defaultRowGroupRows is DuckDB's row group, 60 of its 2,048-row
// vectors: DuckDB, the archive's main reader, reads row groups in
// parallel.
const defaultRowGroupRows = 122_880

// ringSizes settles a stream's ring rows and row group rows. The ring
// holds two row groups. The newest half holds the unfinished row group:
// its rows stay in the ring until the group is written. The older half
// is for readers: a view reads from the ring the rows the archive does
// not have yet, and keeps out of the oldest quarter, which is the time
// a running query has. Given neither size, DuckDB's row group; given
// one, the other follows; given both, a ring under two row groups is
// refused.
func ringSizes(name string, ringRows, rowGroupRows int64) (int64, int64, error) {
	switch {
	case ringRows == 0 && rowGroupRows == 0:
		return 2 * defaultRowGroupRows, defaultRowGroupRows, nil
	case ringRows == 0:
		return 2 * rowGroupRows, rowGroupRows, nil
	case rowGroupRows == 0:
		return ringRows, ringRows / 2, nil
	case ringRows < 2*rowGroupRows:
		return 0, 0, fmt.Errorf("stream %s: a ring of %d rows holds less than "+
			"two row groups of %d: rows would be reused before their row group "+
			"is written", name, ringRows, rowGroupRows)
	}
	return ringRows, rowGroupRows, nil
}

// newParquetWriter takes o.RowGroupRows as settled by ringSizes.
// archive is the owner's record of what the archive holds, which outlives
// one parquetWriter; nil makes one for this parquetWriter alone.
//
// catFor answers the catalog of the files in a folder; nil (a stream
// with no archive) keeps none: a finished file's checkpoints are
// deleted at once, and no ticket names the file after it.
// files is where the writer writes: the stream's folder in it is
// streams/<name>/. archiveSink, when not nil, is the archive that is
// copied to (files is then the local dir).
func newParquetWriter(r *ring.Ring, name, run string, o ParquetOptions, files, archiveSink pqc.Sink, archive *archiveRecord,
	catFor func(sink pqc.Sink, folder string) *catalog, log *slog.Logger) (*parquetWriter, error) {
	if archive == nil {
		archive = newArchiveRecord(pqc.SupersededKeep)
	}
	// The layout, the same under a directory and under a bucket:
	// <root>/streams/<name>/<files>, the ticket at <root>/tickets/<name>.json.
	sink := files.Sub("streams/" + name)
	location := sink.URI()
	comp := compress.Codecs.Zstd
	switch o.Compression {
	case "", "zstd":
	case "snappy":
		comp = compress.Codecs.Snappy
	case "none", "uncompressed":
		comp = compress.Codecs.Uncompressed
	default:
		return nil, fmt.Errorf("parquetWriter: unknown compression %q", o.Compression)
	}
	wp, err := newWritePlan(o.RowGroupRows, o.RowGroupSeconds, o.CheckpointSeconds)
	if err != nil {
		return nil, err
	}
	if o.ArchiveSeconds <= 0 {
		o.ArchiveSeconds = defaultArchiveSeconds
	}
	a := &parquetWriter{
		writtenRow:      -1,
		wp:              wp,
		log:             log,
		archive:         archive,
		ring:            r,
		schema:          r.Schema(),
		name:            name,
		run:             run,
		location:        location,
		sink:            sink,
		archiveLocation: location,
		archiveSeconds:  o.ArchiveSeconds,
		rowGroupRows:    o.RowGroupRows,
		rowGroupSeconds: o.RowGroupSeconds,
		ckptSeconds:     o.CheckpointSeconds,
		compression:     comp,
		dictionary:      o.Dictionary,
	}
	readSink := sink // where readers read: the archive's folder when there is a copy to make
	if archiveSink != nil {
		a.archiveSink = archiveSink.Sub("streams/" + name)
		a.archiveLocation = a.archiveSink.URI()
		readSink = a.archiveSink
	}
	if catFor != nil {
		// the catalog is the archive's: readers of the archive read it
		a.cat = catFor(readSink, strings.TrimSuffix(a.archiveLocation, "/")+"/")
		if a.cat != nil {
			a.cat.setCopySeconds(o.CatalogCopySeconds)
		}
	}
	if err := a.recoverAtStart(); err != nil {
		return nil, err
	}
	if a.cat != nil {
		a.cat.poke() // the start's pass: every finished file the catalog lacks
	}
	return a, nil
}

// recoverAtStart finalizes checkpoints a crashed prior run left behind in
// this stream's directory.
// hasCheckpoint reports whether file name has any checkpoint version.
// FileCutBytes: a file is cut when its row groups reach this many
// bytes, whenever the host cut it last (the Python FILE_CUT_BYTES).
// Every decision of the writer is taken by time or by bytes, whichever
// comes first; the host cuts by time, and a fast stream reaches this
// first. The reason is the footer: it has an entry for each row group
// and each column, and it is written at every checkpoint.
var FileCutBytes uint64 = 256_000_000

func (a *parquetWriter) hasCheckpoint(name string) bool {
	vs, err := pqc.CkptVersions(a.sink, name)
	return err != nil || len(vs) > 0 // an unlistable sink: assume taken
}

// keeps reports whether readers are told of the archive's unfinished
// files: a finished file's versions then stay until the catalog lists it.
func (a *parquetWriter) keeps() bool { return a.cat != nil }

// addToArchive gives file name its copier to the archive. Caller does not hold passMu.
func (a *parquetWriter) addToArchive(name string) error {
	m, err := pqc.NewUpload(name, a.sink, a.archiveSink, pqc.SupersededKeep)
	if err != nil {
		return err
	}
	a.passMu.Lock()
	a.toArchive = append(a.toArchive, m)
	a.passMu.Unlock()
	return nil
}

func (a *parquetWriter) archiveOwed(name string) bool {
	a.passMu.Lock()
	defer a.passMu.Unlock()
	for _, m := range a.toArchive {
		if m.Name() == name {
			return true
		}
	}
	return false
}

// notArchived names the files finished in the local dir that the archive
// does not have whole yet.
func (a *parquetWriter) notArchived() []string {
	a.passMu.Lock()
	defer a.passMu.Unlock()
	var out []string
	for _, m := range a.toArchive {
		if m.Name() != a.live {
			out = append(out, m.Name())
		}
	}
	return out
}

// unfinished groups a folder's checkpoint versions by file: for each
// file that has versions, its newest version's object and number.
func unfinished(sink pqc.Sink) (files []string, newest map[string]pqc.Version, err error) {
	names, err := sink.List("")
	if err != nil {
		return nil, nil, err
	}
	newest = map[string]pqc.Version{}
	for _, n := range names {
		final, seq, ok := pqc.ParseCkptObject(n)
		if !ok {
			continue
		}
		if have, seen := newest[final]; !seen || seq > have.Seq {
			if !seen {
				files = append(files, final)
			}
			newest[final] = pqc.Version{Seq: seq, Object: n}
		}
	}
	sort.Strings(files)
	return files, newest, nil
}

// recoverAtStart deals with the checkpoint versions an earlier run left in
// this stream's folder where the writer writes. The stream owns its name, so
// every one is a leftover. What to do with each file is the core's rule
// (pqc.h: THE SWEEP AT START).
func (a *parquetWriter) recoverAtStart() error {
	files, newest, err := unfinished(a.sink)
	if err != nil {
		return err
	}
	for _, final := range files {
		v := newest[final]
		switch pqc.SweepLocal(a.sink.Exists(final), a.archiveSink != nil, a.keeps()) {
		case pqc.SweepAwaitCatalog:
			// finished before the crash; its versions stay until the
			// catalog lists the file
			a.archive.kept(final, v.Seq, v.Object)
			a.cat.await(final)
			a.log.Info(fmt.Sprintf("[%s] recovery at start: kept %s",
				a.name, a.location+"/"+final))
		case pqc.SweepDiscard: // in a local dir: no reader is told of it
			if err := pqc.DiscardCheckpoints(final, a.sink); err != nil {
				return fmt.Errorf("recovery at start %s: %w", final, err)
			}
		case pqc.SweepUpload:
			// its archive passes copy it and end it
			if err := a.addToArchive(final); err != nil {
				return fmt.Errorf("recovery at start %s: %w", final, err)
			}
			a.log.Info(fmt.Sprintf("[%s] recovery at start: %s waits for its copy in the archive",
				a.name, a.location+"/"+final))
		default:
			status, err := pqc.Finalize(final, a.sink)
			if err != nil {
				return fmt.Errorf("recovery at start %s: %w", final, err)
			}
			a.log.Info(fmt.Sprintf("[%s] recovery at start: %s %s",
				a.name, status, a.location+"/"+final))
		}
	}
	return nil
}

// recoverArchive is the archive's half of the recovery at a start, in the
// first archive pass, so that an archive that cannot be reached at start
// delays the archiving and never the stream.
func (a *parquetWriter) recoverArchive() error {
	files, newest, err := unfinished(a.archiveSink)
	if err != nil {
		return err
	}
	for _, final := range files {
		v := newest[final]
		switch pqc.SweepRemote(a.archiveSink.Exists(final), a.keeps(), a.archiveOwed(final)) {
		case pqc.SweepAwaitCatalog:
			a.archive.kept(final, v.Seq, v.Object)
			a.cat.await(final)
		case pqc.SweepDiscard:
			if err := pqc.DiscardCheckpoints(final, a.archiveSink); err != nil {
				return err
			}
		case pqc.SweepUpload:
			// its local file was assembled and the crash came before the
			// archive's: a copier finishes it from the archive's own objects
			if err := a.addToArchive(final); err != nil {
				return err
			}
			a.archive.kept(final, v.Seq, v.Object) // its version is in the archive
			a.log.Info(fmt.Sprintf("[%s] recovery of the archive: %s waits for its assembly there",
				a.name, final))
		}
	}
	return nil
}

// archivePass is one pass over every file the archive does not have
// whole: the open file's newest version goes to the archive; a file the
// writer ended is copied, assembled in the local dir and then in the
// archive. An error ends the pass; the next one goes on from what was
// done. The stream's archive goroutine
// calls it, with none of the stream's locks held: the archive may be slow
// or away, and the writer is not held up.
func (a *parquetWriter) archivePass() error {
	if !a.archiveRecovered {
		if err := a.recoverArchive(); err != nil {
			return err
		}
		a.archiveRecovered = true
	}
	a.passMu.Lock()
	toArchive := append([]*pqc.Upload(nil), a.toArchive...)
	live := a.live
	a.passMu.Unlock()
	for _, m := range toArchive {
		name := m.Name()
		st, err := m.Run(name == live, a.keeps(), func(object string, rows uint64) {
			// the ticket's row moves at the moment the archive has a version
			_, version, _ := pqc.ParseCkptObject(object)
			a.archive.inArchive(name, version, object, int64(rows))
		})
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if !st.Done {
			continue
		}
		a.passMu.Lock()
		for i, x := range a.toArchive {
			if x == m {
				a.toArchive = append(a.toArchive[:i], a.toArchive[i+1:]...)
				break
			}
		}
		a.passMu.Unlock()
		last := m.LastObject()
		m.Free()
		if a.keeps() {
			if last == "" {
				if vs, err := pqc.CkptVersions(a.archiveSink, name); err == nil && len(vs) > 0 {
					last = vs[len(vs)-1].Object
				}
			}
			if last != "" {
				_, version, _ := pqc.ParseCkptObject(last)
				a.archive.kept(name, version, last)
			}
			a.cat.await(name)
		} else {
			a.archive.finished(name)
		}
		a.log.Info(fmt.Sprintf("[%s] finished in the archive: %s", a.name, name))
	}
	if a.cat != nil {
		// a step that writes to the archive: a failed catalog pass tries
		// again, and versions kept long enough are deleted
		a.cat.poke()
		a.cat.discardDue()
	}
	return nil
}

// archiving says what an archive pass is doing right now, "" for
// nothing.
func (a *parquetWriter) archiving() string {
	a.passMu.Lock()
	defer a.passMu.Unlock()
	for _, m := range a.toArchive {
		if d := m.Doing(); d != "" {
			return d
		}
	}
	return ""
}

// encodeMini encodes records as one complete mini parquet file.
func (a *parquetWriter) encodeMini(recs []arrow.RecordBatch) ([]byte, error) {
	var buf bytes.Buffer
	schema := a.fileSchema
	if schema == nil {
		schema = a.schema
	}
	props := parquet.NewWriterProperties(writerProps(schema, a.compression, a.dictionary)...)
	fw, err := pqarrow.NewFileWriter(schema, &buf, props,
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	for _, rec := range recs {
		if err := fw.WriteBuffered(rec); err != nil {
			fw.Close()
			return nil, err
		}
	}
	if err := fw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (a *parquetWriter) open(baseSeq int64) error {
	stamp := time.Now().Format("20060102-150405")
	suffix := ""
	if a.label != "" {
		suffix = "-" + a.label
	}
	base := stamp + suffix
	name := base + ".parquet"
	for n := 2; a.sink.Exists(name) || a.hasCheckpoint(name); n++ {
		name = fmt.Sprintf("%s-%d.parquet", base, n)
	}
	w, err := pqc.NewWriter(name, a.sink, 5<<20, true)
	if err != nil {
		return err
	}
	// the file records the stream seq of its first row: any file row's
	// seq = base + file_row_number (the complete-relation seam); and the
	// run those seqs belong to, since the seq axis restarts every run
	md := arrow.NewMetadata([]string{"sp_base_seq", "sp_run"},
		[]string{fmt.Sprintf("%d", baseSeq), a.run})
	a.fileSchema = arrow.NewSchema(a.schema.Fields(), &md)
	if a.archiveSink != nil {
		if err := a.addToArchive(name); err != nil {
			w.Free()
			return err
		}
	}
	a.w = w
	a.fileName = name
	a.passMu.Lock()
	a.live = name
	a.passMu.Unlock()
	a.archive.begins(name, baseSeq)
	return nil
}

// noteCheckpoint tells the archive's record that the writer's newest
// checkpoint version is written. The sink is the archive: a version that
// is written is there.
func (a *parquetWriter) noteCheckpoint() {
	ck := a.w.CkptName()
	if ck == "" {
		return
	}
	_, version, _ := pqc.ParseCkptObject(ck)
	if a.archiveSink != nil {
		// written in the local dir: the archive has it when an archive pass copies it
		a.archive.covers(a.fileName, version, ck, int64(a.w.RowsFinal()),
			int64(a.w.RowsCheckpointed()))
		return
	}
	a.archive.archived(a.fileName, version, ck, int64(a.w.RowsFinal()),
		int64(a.w.RowsCheckpointed()))
	if a.cat != nil {
		// a step that writes to the archive: a failed pass tries again,
		// and checkpoints kept long enough are deleted
		a.cat.poke()
		a.cat.discardDue()
	}
}

// work is one write the parquetWriter owes: the rows [lo, hi), held by a
// pin from the moment the write became due. Or a cut: the file ends.
type work struct {
	flush    bool  // a final row group; false = a checkpoint of the tail
	lo, hi   int64 // the rows; lo is the next row of the file
	added    bool  // the core has the row group; its objects are not all archived yet
	written  bool  // the row group is in the file (a failed cut is all that is left)
	cut      bool  // no rows: the open file ends, the next row begins a new one
	setLabel bool  // a cut that changes the label, to label
	label    string
	rs       *ring.RecordSet
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// plan asks the write plan whether a write is due for the rows
// committed so far. If one is, it pins those rows and adds the write to
// the queue. No I/O: the owner calls it at each commit, and when a time
// is due.
func (a *parquetWriter) plan() error {
	committed := a.ring.NewestSeq() + 1
	if a.wp.commit(committed) == writeNothing {
		return nil
	}
	return a.enqueue(false, committed)
}

// enqueue pins the rows [group start, committed) and queues the write
// the plan names for them: a final row group, or a checkpoint of the
// tail, which leaves the group start where it is so the next row group
// writes the same rows. force: a row group whatever is due.
func (a *parquetWriter) enqueue(force bool, committed int64) error {
	cursor := a.wp.groupStart()
	if committed <= cursor {
		return nil
	}
	rs, err := a.ring.Pin(cursor, committed) // these rows and no others
	if err != nil {
		return err
	}
	kind, lo, hi, lost := a.wp.plan(force, rs.Lo, min64(committed, rs.Hi))
	if lost > 0 {
		// rows reused before their write: loud, counted, then on from
		// what the ring still has
		a.log.Error(fmt.Sprintf("[%s] ARCHIVE LOSS: rows [%d,%d) recycled "+
			"before parquet flush", a.name, cursor, cursor+lost))
	}
	if kind == writeNothing {
		rs.Release()
		return nil
	}
	a.queue = append(a.queue, &work{flush: kind == writeRowGroup, lo: lo, hi: hi, rs: rs})
	return nil
}

// cut queues the end of the open file: every row committed so far goes
// into it as a final row group, and the next committed row begins a new
// file. No I/O.
func (a *parquetWriter) cut(setLabel bool, label string) error {
	if !a.wp.on() {
		return nil
	}
	if err := a.enqueue(true, a.ring.NewestSeq()+1); err != nil {
		return err
	}
	a.queue = append(a.queue, &work{cut: true, setLabel: setLabel, label: label})
	return nil
}

// write does one queued write. On an error the write stays owed: the
// owner runs it again, and its pin holds the rows until it works.
func (a *parquetWriter) write(w *work) error {
	if w.cut {
		if err := a.rotate(); err != nil {
			return err
		}
		if w.setLabel {
			a.label = w.label
		}
		return nil
	}
	if w.written {
		return a.rotate() // the cut that failed after the row group went in
	}
	recs, err := w.rs.Records()
	if err != nil {
		return err
	}
	var rows []arrow.RecordBatch // the batches cut down to [lo, hi)
	pos := w.rs.Lo
	for _, rec := range recs {
		n := rec.NumRows()
		lo0, hi0 := max64(w.lo-pos, 0), min64(w.hi-pos, n)
		if lo0 < hi0 {
			rows = append(rows, rec.NewSlice(lo0, hi0))
		}
		rec.Release()
		pos += n
	}
	defer func() {
		for _, r := range rows {
			r.Release()
		}
	}()
	if a.w == nil {
		if err := a.open(w.lo); err != nil {
			return err
		}
	}
	if w.flush {
		if w.added {
			// the core has the row group; an archive that failed left its
			// objects owed. Archive them, and the checkpoint over them.
			if _, err := a.w.Checkpoint(); err != nil {
				return err
			}
		} else {
			mini, err := a.encodeMini(rows)
			if err != nil {
				return err
			}
			final := a.w.RowsFinal()
			if _, err := a.w.AddGroupMini(mini); err != nil {
				// the core takes the group before the archive is tried:
				// a second add would put the rows in the file twice
				w.added = a.w.RowsFinal() > final
				return err
			}
		}
		w.written = true
		a.writtenRow = w.hi - 1
		a.noteCheckpoint()
		if a.w.FileBytes() >= FileCutBytes {
			// the file is large enough: the next row group begins a
			// new one, with the same label
			return a.rotate()
		}
		return nil
	}
	// The writer asks for the rows no object holds yet, or for a merge:
	// rows [offset, offset+rows) of the tail.
	_, err = a.w.CheckpointTail(uint64(w.hi-w.lo), func(offset, n uint64) ([]byte, error) {
		span := sliceRecords(rows, int64(offset), int64(n))
		defer func() {
			for _, r := range span {
				r.Release()
			}
		}()
		return a.encodeMini(span)
	})
	if err != nil {
		return err
	}
	a.writtenRow = w.hi - 1
	a.noteCheckpoint()
	return nil
}

// pop drops the queue's head, a write that is done, and its pin.
func (a *parquetWriter) pop() {
	if rs := a.queue[0].rs; rs != nil {
		rs.Release()
	}
	a.queue = a.queue[1:]
}

// drain runs the queue to its end, or to the first write that fails.
func (a *parquetWriter) drain() error {
	for len(a.queue) > 0 {
		if err := a.write(a.queue[0]); err != nil {
			return err
		}
		a.pop()
	}
	return nil
}

// abandon releases the pins of the writes still owed: a stream that
// closes while its archive is failing.
func (a *parquetWriter) abandon() {
	for len(a.queue) > 0 {
		a.pop()
	}
}

// flushAll writes every committed row as final row groups, now.
func (a *parquetWriter) flushAll() error {
	if err := a.drain(); err != nil {
		return err
	}
	if err := a.enqueue(true, a.ring.NewestSeq()+1); err != nil {
		return err
	}
	return a.drain()
}

// sliceRecords returns rows [offset, offset+rows) of a list of record
// batches, as slices the caller releases.
func sliceRecords(recs []arrow.RecordBatch, offset, rows int64) []arrow.RecordBatch {
	var out []arrow.RecordBatch
	end := offset + rows
	var pos int64
	for _, rec := range recs {
		n := rec.NumRows()
		lo, hi := max64(offset-pos, 0), min64(end-pos, n)
		if lo < hi {
			out = append(out, rec.NewSlice(lo, hi))
		}
		pos += n
	}
	return out
}

// start is the mark of a new file: rows committed from THIS moment land
// in a fresh file labeled `label`. A file that is open ends here, with
// every row committed before the mark in it.
func (a *parquetWriter) start(label string) error { return a.startAt(label, -1, -1) }

// startAt is start with the mark at row number mark: for a ring whose
// first row is still to come (a reader's). A negative mark is the
// current row: after the newest committed row, or, on a reader's ring
// that still takes rows from before its connection, the live row.
// archivedRow: the files go on from an earlier process's, and this is
// the newest row of this run that the archive holds already (-1: none):
// the file begins after it, and rows the writer's live feed no longer
// gave between it and the mark are a hole, counted as lost and said.
func (a *parquetWriter) startAt(label string, mark, archivedRow int64) error {
	var err error
	if a.wp.on() {
		err = a.flushAll()
	} else {
		err = a.drain()
	}
	if err != nil {
		return err
	}
	if err := a.rotate(); err != nil {
		return err
	}
	a.label = label
	if !a.wp.on() {
		// off until now: the rows before the mark are not planned
		if mark < 0 {
			mark = a.ring.ReadCursorStart(false, false, a.ring.NewestSeq()+1)
		}
		if hole := a.wp.resume(mark, archivedRow); hole > 0 {
			a.log.Error(fmt.Sprintf("[%s] ROWS NOT IN THE FILES: the archive "+
				"holds this run's rows up to row %d, and the first row "+
				"received is row %d: the writer's live feed no longer gave "+
				"the %d rows [%d, %d), and they are in no file. The file "+
				"goes on from row %d", a.name, archivedRow, mark, hole,
				archivedRow+1, mark, mark))
		}
	}
	return nil
}

// stop writes the pending rows and finishes the file.
func (a *parquetWriter) stop() error {
	if a.wp.on() {
		if err := a.flushAll(); err != nil {
			return err
		}
	} else if err := a.drain(); err != nil {
		return err
	}
	a.wp.stop()
	return a.rotate()
}

func (a *parquetWriter) rotate() error {
	if a.w == nil {
		return nil
	}
	empty, err := a.encodeMini(nil)
	if err != nil {
		return err
	}
	if a.archiveSink != nil {
		// With a copy to make the file is ended, not assembled: its last
		// checkpoint here, and the archive passes do the rest in the
		// core's order. While the archive cannot be reached the file
		// waits, readable and safe through a crash in the local dir.
		ck, final := "", int64(a.w.RowsFinal())
		if err = a.w.CheckpointFinal(empty); err == nil {
			if vs, verr := pqc.CkptVersions(a.sink, a.fileName); verr == nil && len(vs) > 0 {
				ck = vs[len(vs)-1].Object
				a.archive.covers(a.fileName, vs[len(vs)-1].Seq, ck, final, final)
			}
			if a.ended != nil {
				a.ended()
			}
		}
	} else if a.cat != nil {
		// finished with its checkpoints kept: the file stays in the
		// ticket until the catalog lists it
		rows := int64(a.w.RowsFinal())
		if err = a.w.CloseKeep(empty); err == nil {
			// the ticket names the last version, the one the file was made from
			if vs, verr := pqc.CkptVersions(a.sink, a.fileName); verr == nil && len(vs) > 0 {
				obj := vs[len(vs)-1].Object
				_, version, _ := pqc.ParseCkptObject(obj)
				a.archive.archived(a.fileName, version, obj, rows, rows)
			}
			a.cat.await(a.fileName)
		} else {
			a.archive.finished(a.fileName) // left for the next start's recovery
		}
	} else {
		err = a.w.Close(empty)
		// finished in the archive, or (on an error) left for the next start's
		// recovery: no ticket of this run names it again
		a.archive.finished(a.fileName)
	}
	a.w = nil
	a.fileName = ""
	a.passMu.Lock()
	a.live = ""
	a.passMu.Unlock()
	return err
}

// writerProps: the parquet writer's defaults, the same as the Python
// writer's (_parquet_writer.default_encodings): zstd level 9;
// DELTA_BINARY_PACKED on every integer leaf, BYTE_STREAM_SPLIT on every
// float32/float64 leaf; dictionary off except the named top-level
// columns, which drop their default encoding.
func writerProps(schema *arrow.Schema, comp compress.Compression, dictionary []string) []parquet.WriterProperty {
	props := []parquet.WriterProperty{
		parquet.WithCompression(comp),
		parquet.WithDictionaryDefault(false),
	}
	if comp == compress.Codecs.Zstd {
		props = append(props, parquet.WithCompressionLevel(9))
	}
	dict := map[string]bool{}
	for _, name := range dictionary {
		dict[name] = true
	}
	enc := map[string]parquet.Encoding{}
	for _, f := range schema.Fields() {
		if dict[f.Name] {
			continue
		}
		defaultEncodings(f.Name, f.Type, enc)
	}
	for path, e := range enc {
		props = append(props, parquet.WithEncodingFor(path, e))
	}
	for name := range dict {
		props = append(props, parquet.WithDictionaryFor(name, true))
	}
	return props
}

// defaultEncodings adds the default encoding of every integer and float
// leaf under path: struct leaves are parent.child, list elements
// name.list.element.
func defaultEncodings(path string, t arrow.DataType, out map[string]parquet.Encoding) {
	switch dt := t.(type) {
	case *arrow.StructType:
		for _, f := range dt.Fields() {
			defaultEncodings(path+"."+f.Name, f.Type, out)
		}
	case *arrow.ListType:
		defaultEncodings(path+".list.element", dt.Elem(), out)
	case *arrow.LargeListType:
		defaultEncodings(path+".list.element", dt.Elem(), out)
	case *arrow.FixedSizeListType:
		defaultEncodings(path+".list.element", dt.Elem(), out)
	default:
		switch {
		case arrow.IsInteger(t.ID()):
			out[path] = parquet.Encodings.DeltaBinaryPacked
		case t.ID() == arrow.FLOAT32 || t.ID() == arrow.FLOAT64:
			out[path] = parquet.Encodings.ByteStreamSplit
		}
	}
}
