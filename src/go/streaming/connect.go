package streaming

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// feed is the source of a connected stream's rows: what a Stream that
// Connect made has in place of a writer. A stream of this process is
// read in place, in its own ring. A stream of another process is found
// by its ticket in the input archive (or by a Ticket the caller gives)
// and its rows come by the writer's live feed into a ring of the feed's
// own. A feed with an output archive is the stream's writer there: it
// publishes the rows it receives and writes them to files, as a stream
// that CreateStream made does.
type feed struct {
	Name string
	log  *slog.Logger

	// last ticket seen (host/port); nil before discovery
	lastTicket atomic.Pointer[Ticket]

	mu      sync.Mutex
	ring    *ring.Ring
	ownRing bool // this reader made the ring and closes it: it is not a local stream's, and not out's
	// pending: the ring made for the run in hand, until the reader
	// first streams the run: the ring took a feed, and has every row up
	// to that feed's live row (caughtUp). Then it is the reader's ring
	// (ring), which the program reads.
	pending  *ring.Ring
	backfill bool // ConnectOptions.Backfill
	// streaming: connected, and the ring has every row the writer had
	// committed when the connection was made (ring.CaughtUp). The read
	// cursors made while it is not are in waiting, and begin at the
	// moment it is. where: host:port of the connection in hand.
	streaming bool
	waiting   []weak.Pointer[ReadCursor]
	where     string

	// The output archive (ConnectOptions.OutputArchive). There this
	// reader is the stream's writer, and out is the stream it writes: a
	// Stream as CreateStream makes one, with the rows, the row numbers
	// and the run of the writer this reader is connected to. out has
	// the ticket, the live feed, the files and the catalog, and its
	// ring is this reader's ring. It is made at the first connection,
	// when the columns and the run are known. A writer that starts
	// again ends it, and the new run gets a new one. Under mu.
	outputArchive string        // "" = none: this reader writes no stream
	outTickets    ticketArchive // that archive's tickets: the lock looks for a live writer there
	out           *Stream
	owner         *ownership // the stream's writer lock in the output archive, from Connect to Close
	run           string     // the run of the ring in hand
	// What the caller asked for, kept for the stream of the next run.
	parquetOpt *ParquetOptions // the files' options; nil: the defaults
	armed      bool            // files are on: a run's first row begins one
	label      string
	internal   bool   // Unpublish was called: the stream is not published
	refused    bool   // a start of the files failed: tried again at the next StartParquet
	startError string // why it failed, for ArchiveState
	written    int64  // the newest row in the output archive when an earlier run's stream ended; -1 for none
	// The newest row of the run in hand that the output archive held
	// before this process, when the files were on at the run's first
	// connection (findArchivedRow); -1 for none. An earlier process of
	// this reader wrote those rows: the files go on from the row after.
	archivedRow int64
	found       bool // findArchivedRow found it for the run in hand

	capacity int64
	columns  []string
	state    atomic.Value // string
	// the rules: where the writer is, when to wait, when to start again
	// (core.go: readerRules). The feeder goroutine makes its calls;
	// reason is what it said last of why the reader is not streaming.
	rules  *readerRules
	reason atomic.Value // string
	direct *Ticket      // the caller's ticket, or nil
	local  *Stream      // the stream of this process read in place
	first  readerStep   // the step of the poll Connect made
	closed chan struct{}
	done   sync.WaitGroup

	proc    *process
	root    string        // the input archive: where this reader looks for the stream, "" for none
	tickets ticketArchive // nil with no input archive
}

type ConnectOptions struct {
	// InputArchive is the archive the stream is in: the reader finds
	// the stream's writer by the ticket there. "" =
	// $STREAMING_PARQUET_ARCHIVE.
	InputArchive string
	Memory       *MemoryOptions // rows this reader keeps in memory; nil = the default
	Columns      []string       // subset subscription; nil = all
	Ticket       *Ticket        // dial directly, with no look in an input archive
	// OutputArchive makes this reader the stream's writer in a second
	// archive. From the first connection on the stream is published
	// there as a stream that CreateStream made is: a ticket that names
	// this process, this process's live feed, and, with parquet on, the
	// files at <OutputArchive>/streams/<name>/ and their catalog. The
	// rows have the row numbers and the run their first writer gave
	// them. One writer for a stream in each archive: the input archive
	// is refused here, and so is an archive where the stream has a
	// live writer.
	OutputArchive string
	// Parquet writes the files from the first row received. When the
	// output archive holds rows of the writer's run already (an earlier
	// process of this reader wrote them, and the writer ran on), the
	// files go on from the row after them: the reader asks the writer
	// for that row, no row is written twice, and rows the writer no
	// longer gives are a hole in the files, counted in
	// MemoryState().LostRows and said in the log. Nil: no file until a
	// StartParquet, and the file then begins at the current row. It
	// needs OutputArchive.
	Parquet *ParquetOptions
	// Backfill asks the writer for the rows it still holds in memory
	// from before the connection, as far back as it has them; they are
	// in this reader's memory for ArrowTable and the DuckDB views.
	// False: the reader's memory begins with the writer's next row. The
	// stream is streaming (ConnectionState().State) only when the whole
	// backfill is in memory: until then the program sees no row of it,
	// as before the connection, and the reason says how many rows are
	// to come. A read cursor begins at the current row in both cases
	// (ReadCursorOptions.FromOldest reads the backfill too). The writer
	// must run a library that sends its live row; an earlier one is
	// refused, and ConnectionState().Reason says so. With a stream of
	// this process (read in place) it has no effect: its memory is the
	// writer's.
	Backfill bool
}

// Connect answers a stream to read: a Stream whose rows come from a
// feed. The feed's goroutine reads a stream of this process in place;
// else it waits for a live ticket, connects, and appends every batch it
// receives into a ring of its own (connecting again, with longer waits,
// when the connection is lost). ConnectionState says where it is.
func (t *process) Connect(name string, o ConnectOptions) (*Stream, error) {
	root, tickets, err := t.resolve(o.InputArchive)
	if err != nil {
		return nil, err
	}
	var parquetOpt *ParquetOptions
	var givenGroupRows int64
	if o.Parquet != nil {
		givenGroupRows = o.Parquet.RowGroupRows
	}
	ringRows, groupRows, err := ringSizes(name, o.Memory.rows(), givenGroupRows)
	if err != nil {
		return nil, err
	}
	if o.Parquet != nil {
		opts := *o.Parquet
		opts.RowGroupRows = groupRows
		parquetOpt = &opts
	}
	who := fmt.Sprintf("Connect(%q)", name)
	if o.Parquet != nil && o.OutputArchive == "" {
		return nil, fmt.Errorf("%s: a reader with ConnectOptions.Parquet "+
			"needs ConnectOptions.OutputArchive: the archive its files go to", who)
	}
	a := &feed{Name: name, capacity: ringRows, columns: o.Columns,
		backfill: o.Backfill, archivedRow: -1,
		parquetOpt: parquetOpt, armed: o.Parquet != nil, written: -1,
		closed: make(chan struct{}), log: t.log,
		proc: t, root: root, tickets: tickets}
	rules, err := newReaderRules(who, name, root, o.Ticket != nil)
	if err != nil {
		return nil, err
	}
	a.rules, a.direct = rules, o.Ticket
	a.state.Store("no-ticket")
	a.reason.Store("")
	if o.OutputArchive != "" {
		if err := a.takeOutput(o.OutputArchive); err != nil {
			return nil, err
		}
	}
	// The first poll is made here: a name whose folder does not exist
	// is refused now, not waited for.
	a.first = a.poll(t)
	if a.first.action == doFail {
		a.leaveOutput()
		return nil, fmt.Errorf("%s", rules.reason())
	}
	t.mu.Lock()
	t.readers[a] = struct{}{}
	t.mu.Unlock()
	a.done.Add(1)
	go a.lifecycle(t)
	return &Stream{Name: name, proc: t, feed: a}, nil
}

// takeOutput makes this reader the stream's writer in the output
// archive: the name is this reader's in the process, and it holds the
// stream's writer lock there until Close. Refused when the stream has
// another writer there.
func (a *feed) takeOutput(archive string) error {
	t := a.proc
	who := fmt.Sprintf("Connect(%q, OutputArchive: %q)", a.Name, archive)
	if sameArchive(archive, a.root) {
		return fmt.Errorf("%s: the output archive is the stream's input "+
			"archive. One writer for a stream in each archive: this reader "+
			"would write the ticket and the files of %s over its writer's. "+
			"Give it another archive", who, a.Name)
	}
	root, outTickets, err := t.resolve(archive)
	if err != nil {
		return err
	}
	t.mu.Lock()
	taken := t.streams[a.Name] != nil || t.relays[a.Name] != nil
	if !taken {
		t.relays[a.Name] = a
	}
	t.mu.Unlock()
	if taken {
		return errors.New(oneNameOneStream(a.Name))
	}
	// the run is not known yet: newRing notes it in the lock's record
	own, err := t.claim(who, copyLockDir(root), a.Name, "", root, outTickets)
	if err != nil {
		t.mu.Lock()
		delete(t.relays, a.Name)
		t.mu.Unlock()
		return err
	}
	a.outputArchive, a.outTickets, a.owner = root, outTickets, own
	return nil
}

// leaveOutput gives back the stream's name in the process and its
// writer lock in the output archive.
func (a *feed) leaveOutput() {
	if a.outputArchive == "" {
		return
	}
	a.proc.mu.Lock()
	if a.proc.relays[a.Name] == a {
		delete(a.proc.relays, a.Name)
	}
	a.proc.mu.Unlock()
	a.owner.release() // another writer of the stream there may start now
	a.owner = nil
}

// sameArchive reports whether two archive names are one place.
func sameArchive(a, b string) bool {
	clean := func(s string) string {
		s = strings.TrimPrefix(s, "file://")
		if strings.Contains(s, "://") {
			return strings.TrimRight(s, "/")
		}
		if abs, err := filepath.Abs(s); err == nil {
			return abs
		}
		return s
	}
	return a != "" && b != "" && clean(a) == clean(b)
}

func (a *feed) stateText() string { return a.state.Load().(string) }

// reasonText says why the feed is not streaming, in words; "" while it is.
func (a *feed) reasonText() string {
	if a.stateText() == "streaming" {
		return ""
	}
	return a.reason.Load().(string)
}

// took notes what the core said, and logs its lines.
func (a *feed) took(st readerStep) readerStep {
	if st.action != doLocal {
		// a local stream's state shows once its ring is in place
		// (run): "streaming" with no ring would be a state to trip on
		a.state.Store(st.state)
	}
	a.reason.Store(a.rules.reason())
	for _, line := range a.rules.messages() {
		a.log.Log(context.Background(), line.level, line.text)
	}
	return st
}

// lookLocal: the stream of this name in this process (nil for none, and
// for a reader that needs its own ring: one with a column subset), and
// whether this process has a stream in the name's folder. A reader with
// an output archive has no stream of its name in this process: Connect
// and CreateStream refuse the second of the two.
func (a *feed) lookLocal(t *process) (*Stream, bool) {
	if a.direct != nil {
		return nil, false
	}
	folder := a.rules.folder() + "/"
	t.mu.Lock()
	defer t.mu.Unlock()
	inFolder := false
	for n := range t.streams {
		if strings.HasPrefix(n, folder) {
			inFolder = true
			break
		}
	}
	s := t.streams[a.Name]
	if s != nil && (a.columns != nil || a.outputArchive != "" || s.isClosed()) {
		s = nil
	}
	return s, inFolder
}

// poll looks for the stream, in this process and then in the archive,
// and takes the core's step for what was found.
func (a *feed) poll(t *process) readerStep {
	local, localFolder := a.lookLocal(t)
	if local != nil {
		a.local = local
		return a.took(a.rules.poll(foundLocal, nil, nil))
	}
	a.local = nil
	var st readerStep
	switch {
	case a.direct != nil:
		a.lastTicket.Store(a.direct)
		st = a.rules.poll(foundTicket, a.direct, nil)
	case a.tickets == nil:
		a.lastTicket.Store(nil)
		st = a.rules.poll(foundNone, nil, nil) // no archive: this process alone
	default:
		tk, err := a.tickets.get(a.Name)
		switch {
		case err != nil:
			st = a.rules.poll(foundUnreadable, nil, err)
		case tk == nil:
			a.lastTicket.Store(nil)
			st = a.rules.poll(foundNone, nil, nil)
		default:
			a.lastTicket.Store(tk)
			st = a.rules.poll(foundTicket, tk, nil)
		}
	}
	if st.action == doList {
		exists := localFolder
		var err error
		if !exists && a.tickets != nil {
			exists, err = a.tickets.hasFolder(a.rules.folder())
		}
		if err != nil {
			st = a.rules.poll(foundUnreadable, nil, err)
		} else {
			st = a.rules.folderIs(exists)
		}
	}
	return a.took(st)
}

// waitRing waits until the reader has its memory (the stream first
// streams: the schema is known, and the rows from before the connection
// that were asked for are in) or timeout.
func (a *feed) waitRing(timeout time.Duration) (*ring.Ring, error) {
	deadline := time.Now().Add(timeout)
	for {
		if r := a.current(); r != nil {
			return r, nil
		}
		if time.Now().After(deadline) {
			reason := a.reasonText()
			if reason != "" {
				reason = ": " + reason
			}
			return nil, fmt.Errorf("connected stream %s: no connection within %s "+
				"(state %s)%s", a.Name, timeout, a.stateText(), reason)
		}
		select {
		case <-a.closed:
			return nil, fmt.Errorf("connected stream %s: it is closed", a.Name)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// newRing makes the reader's memory for a run of the writer, from the
// schema the writer sent: the pending ring, which is the reader's ring
// when it has taken its first feed (begun). With an output archive it
// is the ring of the stream this reader writes there, which is made
// here, not published yet: begun publishes it. Caller holds mu.
func (a *feed) newRing(schema *arrow.Schema, run string) error {
	if a.outputArchive == "" {
		// this goroutine is the ring's writer and may do output: the
		// lines the ring's core makes are logged at once
		r, err := ring.NewRing(schema, a.capacity, &ring.Options{Logger: a.log})
		if err != nil {
			return err
		}
		a.pending, a.ownRing, a.run = r, true, run
		return nil
	}
	a.owner.note(lockRecord(os.Getpid(), localIP(), a.proc.feeds.port, run))
	out, err := a.proc.makeStream(a.Name, schema, StreamOptions{
		Archive: a.outputArchive, Memory: &MemoryOptions{Rows: a.capacity},
		Internal: true}, run, true)
	if err != nil {
		return fmt.Errorf("the stream in the output archive %s: %w", a.outputArchive, err)
	}
	if a.parquetOpt != nil {
		// the options of its files, for the start at the first row
		o := *a.parquetOpt
		out.mu.Lock()
		out.parquet = &o
		out.mu.Unlock()
	}
	a.out, a.pending, a.ownRing, a.run = out, out.ring, false, run
	a.found, a.archivedRow = false, -1
	return nil
}

// findArchivedRow: after newRing, before the run's first row, for a
// reader whose files are on. It finds the newest row of this run that
// the output archive holds already. An earlier process of this reader
// that was connected to the same run of the writer wrote those rows;
// this one's files go on from the row after (firstRow, take). The
// files' writer is built for it, so what that process left unfinished
// is finished, and the catalog's first pass is waited for. When that
// fails the files do not start, and it is said: with the rows the
// archive holds not known, a file could hold a row a second time.
func (a *feed) findArchivedRow() {
	a.mu.Lock()
	out, want := a.out, a.out != nil && a.armed && !a.refused && !a.found
	a.mu.Unlock()
	if !want {
		return
	}
	row := int64(-1)
	cat, err := out.readyParquet()
	if err == nil && cat != nil {
		row, err = cat.waitResumeRow(a.closed)
	}
	select {
	case <-a.closed:
		return
	default:
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.out != out {
		return
	}
	if err != nil {
		a.started(err)
		return
	}
	a.archivedRow, a.found = row, true
	if row >= 0 {
		a.log.Info(fmt.Sprintf("[%s] the output archive %s holds this run's "+
			"rows up to row %d: the files go on from row %d", a.Name,
			a.outputArchive, row, row+1))
	}
}

// firstRow is the row to ask the writer for: the earliest row that
// anything in this process needs (ring.FeedFirstRow). With a ring that
// took a feed of this run, the row after its rows; else row 0 for a
// backfill, else the row this reader's files go on from, else the
// writer's next row.
func (a *feed) firstRow() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	needed := int64(-1)
	if a.out != nil && a.armed && !a.refused && a.found && a.archivedRow >= 0 &&
		!a.out.recording() {
		needed = a.archivedRow + 1
	}
	return ring.FeedFirstRow(a.inHand(), a.backfill, needed)
}

// inHand is the ring of the run in hand: the reader's ring, or the
// pending one before the reader first streamed the run. Caller holds mu.
func (a *feed) inHand() *ring.Ring {
	if a.ring != nil {
		return a.ring
	}
	return a.pending
}

// caughtUp: after a HELLO, and after each message's rows. When the ring
// in hand has every row up to the feed's live row, the reader is
// streaming (ring.CaughtUp). The first time of a run the ring is the
// program's from then (begun). The read cursors that waited begin.
// Until then the program sees what it saw before the connection, and
// the reason says what arrives. Caller holds mu.
func (a *feed) caughtUp() error {
	if a.streaming {
		return nil
	}
	r := a.inHand()
	if !r.CaughtUp() {
		live := r.LiveRow()
		a.reason.Store(fmt.Sprintf("connected to %s; the rows the writer "+
			"committed before this connection are arriving: %d to come, up "+
			"to row %d", a.where, live-r.NewestSeq()-1, live-1))
		return nil
	}
	if a.ring == nil {
		if err := a.begun(); err != nil {
			return err
		}
	}
	a.rules.connected()
	a.streamingIs(true)
	a.state.Store("streaming")
	return nil
}

// streamingIs: the reader is streaming from now, or no longer. When it
// is, each read cursor that waited begins, in this step: a cursor made
// in the same moment waits or finds the stream streaming, and never
// neither. Caller holds mu.
func (a *feed) streamingIs(on bool) {
	a.streaming = on
	if !on {
		return
	}
	for _, w := range a.waiting {
		if c := w.Value(); c != nil {
			c.begin(a.ring, true)
		}
	}
	a.waiting = nil
}

// cursorMade: a read cursor of this reader's stream. It begins now when
// the reader is streaming, else at the moment it is.
func (a *feed) cursorMade(c *ReadCursor) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.streaming {
		c.begin(a.ring, false)
		return
	}
	kept := a.waiting[:0] // without the cursors the program dropped
	for _, w := range a.waiting {
		if w.Value() != nil {
			kept = append(kept, w)
		}
	}
	a.waiting = append(kept, weak.Make(c))
}

// begun: the reader streams the run in hand for the first time. The
// pending ring has the rows its feed began with, up to the live row,
// and it is the reader's ring from now. The stream of the output
// archive is published (its ticket, its live feed), unless Unpublish
// was called: a reader that connects to it gets those row numbers.
// Caller holds mu.
func (a *feed) begun() error {
	a.ring, a.pending = a.pending, nil
	if a.out != nil && !a.internal {
		return a.out.Publish()
	}
	return nil
}

// errAskAgain: the connection was dropped before a row was taken,
// because this reader's files need an earlier row than the row it
// asked for; the next connection asks for that row.
var errAskAgain = errors.New("the reader asks again, for an earlier row")

// started notes the outcome of a start of the files. Caller holds mu.
func (a *feed) started(err error) error {
	if err != nil {
		a.log.Error(fmt.Sprintf("[%s] the files in the output archive %s "+
			"did not start: %v", a.Name, a.outputArchive, err))
		a.refused, a.startError = true, err.Error() // said once; a StartParquet tries again
		return err
	}
	a.refused, a.startError = false, ""
	return nil
}

func (a *feed) needsOutput(call string) error {
	if a.outputArchive == "" {
		return fmt.Errorf("connected stream %s: %s: this stream has no output "+
			"archive for files: ConnectOptions.OutputArchive names it", a.Name, call)
	}
	return nil
}

// published: this reader writes the stream in an output archive, and
// the stream is published there now.
func (a *feed) published() bool {
	a.mu.Lock()
	out := a.out
	a.mu.Unlock()
	return out != nil && out.Published()
}

// publish is Stream.Publish and Stream.Unpublish for a connected
// stream: of the stream it writes in its output archive. Before the
// first connection it is noted.
func (a *feed) publish(call string, on bool) error {
	if a.outputArchive == "" {
		return (&Stream{Name: a.Name}).notWriter(call)
	}
	a.mu.Lock()
	a.internal = !on
	out := a.out
	if a.ring == nil {
		out = nil // not begun: begun publishes it
	}
	a.mu.Unlock()
	switch {
	case out == nil:
		return nil
	case on:
		return out.Publish()
	}
	return out.Unpublish()
}

// startParquet is Stream.StartParquet for a connected stream: a new
// file of the rows the feed receives, a mark in the rows, label in the
// file's name, o for the files from this one on (nil: the options the
// feed has, or the defaults). The files go to
// <OutputArchive>/streams/<name>/. Before the first connection it is
// noted, and the files begin with the first row received.
func (a *feed) startParquet(label string, o *ParquetOptions) error {
	if err := a.needsOutput("StartParquet"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var given *ParquetOptions
	if o != nil {
		_, groupRows, err := ringSizes(a.Name, a.capacity, o.RowGroupRows)
		if err != nil {
			return err
		}
		opts := *o
		opts.RowGroupRows = groupRows
		a.parquetOpt, given = &opts, &opts
	}
	a.label, a.armed, a.refused = label, true, false
	if a.out == nil || a.ring == nil {
		return nil // noted: the files begin with the first row received
	}
	return a.started(a.out.startParquet(label, given, -1, -1))
}

// stopParquet ends the open file, with every row received up to now in
// it. The feed keeps its options for the next StartParquet.
func (a *feed) stopParquet() error {
	if err := a.needsOutput("StopParquet"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.armed = false
	if a.out == nil {
		return nil
	}
	return a.out.StopParquet()
}

// cut ends the current file at the last row received; the next row
// begins a new file, with label in its name when setLabel.
func (a *feed) cut(setLabel bool, label string) error {
	if err := a.needsOutput("Cut"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if setLabel {
		a.label = label
	}
	if a.out == nil {
		return nil
	}
	return a.out.cut(setLabel, label)
}

// archiveState answers the standing of the output archive, as the
// stream this reader writes there has it. Nil for a feed with no
// output archive.
func (a *feed) archiveState() *ArchiveState {
	if a.outputArchive == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	st := &ArchiveState{Location: strings.TrimSuffix(a.outputArchive, "/") + "/streams/" + a.Name}
	if a.out != nil {
		st = a.out.ArchiveState()
	}
	if a.startError != "" {
		st.Failing, st.Error = true, a.startError
	}
	return st
}

// inProgressParquetFile answers the name of the Parquet file of the
// output archive that is open right now, "" when none is.
func (a *feed) inProgressParquetFile() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.out == nil {
		return ""
	}
	return a.out.InProgressParquetFile()
}

// parquetOptions answers the options of the files of the output
// archive, nil when it has none.
func (a *feed) parquetOptions() *ParquetOptions {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.parquetOpt == nil {
		return nil
	}
	o := *a.parquetOpt
	return &o
}

// writtenRow answers the number of the newest row that is in the
// output archive, in a written piece of a file or in a checkpoint, and
// -1 when no row is there yet, or it has no output archive.
func (a *feed) writtenRow() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.out != nil {
		return a.out.ArchiveRowNumber()
	}
	return a.written
}

// dropRing: the ring in hand goes (the writer started again, the local
// stream it belonged to closed, or the feed closes). A ring this reader
// made closes, so a holder fails loudly and does not read a run that is
// over. The stream of the output archive closes as a writer's does: its
// open file is finished, its ticket goes, and its readers see a writer
// that closed. A local stream's ring is its writer's, and stays.
func (a *feed) dropRing() error {
	a.mu.Lock()
	out, r, own := a.out, a.ring, a.ownRing
	if r == nil {
		r = a.pending // a ring that took no feed
	}
	a.ring, a.pending, a.out, a.ownRing = nil, nil, nil, false
	a.found, a.archivedRow = false, -1
	a.streaming = false
	a.mu.Unlock()
	switch {
	case out != nil:
		err := out.Close()
		a.mu.Lock()
		a.written = out.ArchiveRowNumber()
		a.mu.Unlock()
		return err
	case own && r != nil:
		r.Close()
	}
	return nil
}

func (a *feed) lifecycle(t *process) {
	defer a.done.Done()
	defer a.rules.close()
	wait := func(d time.Duration) bool { // false = closed
		select {
		case <-time.After(d):
			return true
		case <-a.closed:
			a.state.Store("closed")
			return false
		}
	}
	st, have := a.first, true
	for {
		select {
		case <-a.closed:
			a.state.Store("closed")
			return
		default:
		}
		if !have {
			st = a.poll(t)
		}
		have = false
		if st.freshRing && st.action != doLocal {
			if err := a.dropRing(); err != nil {
				a.log.Error(fmt.Sprintf("[%s] a new run: the earlier run's "+
					"file in the output archive did not finish: %v", a.Name, err))
			}
		}
		switch st.action {
		case doWait:
			if !wait(st.wait) {
				return
			}
		case doLocal:
			// read the writer's own ring in place, until it closes
			a.dropRing()
			local := a.local
			a.mu.Lock()
			a.ring = local.ring
			a.streamingIs(true)
			a.mu.Unlock()
			a.state.Store(st.state)
			for !local.isClosed() {
				if !wait(ticketPollInterval) {
					return
				}
			}
			a.dropRing() // the ring was the writer's, and stays
			a.local = nil
			st, have = a.took(a.rules.lost(nil)), true
		case doConnect:
			// A fresh ring (above) when the writer started again: its
			// row numbers start again at 0, and the ring rightly refuses
			// a row number that goes back.
			err := a.receive(a.lastTicket.Load())
			if errors.Is(err, errAskAgain) {
				err = a.receive(a.lastTicket.Load())
			}
			select {
			case <-a.closed:
				a.state.Store("closed")
				return
			default:
			}
			st, have = a.took(a.rules.lost(err)), true
		}
	}
}

// archiveLocation is the stream's folder in the input archive,
// <archive>/streams/<name>: where its writer's files are. "" for a feed
// with no input archive (a direct ticket).
func (a *feed) archiveLocation() string {
	if a.root == "" {
		return ""
	}
	return strings.TrimSuffix(a.root, "/") + "/streams/" + a.Name
}

// receive connects to the ticket's writer and puts the rows it sends
// into the feed's ring, until the connection is lost or the feed
// closes (feedserver.go: the live feed). The error says why it ended.
func (a *feed) receive(tk *Ticket) error {
	addr := net.JoinHostPort(tk.Host, strconv.Itoa(tk.FeedPort))
	dialer := net.Dialer{Timeout: ring.FeedLost}
	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	ended := make(chan struct{})
	defer close(ended)
	go func() { // Close ends a read that waits
		select {
		case <-a.closed:
			conn.Close()
		case <-ended:
		}
	}()

	a.mu.Lock()
	a.where = addr
	stale := a.ring == nil && a.pending != nil && (tk.Run == "" || tk.Run != a.run)
	a.mu.Unlock()
	if stale {
		// A ring that never streamed (it took no feed, or its backfill
		// did not all arrive), and the ticket names another run than
		// the ring's, or none: the writer may have started again, and
		// a ring is of one run. This connection gets a new one, and
		// asks for the rows from the start.
		if err := a.dropRing(); err != nil {
			a.log.Error(fmt.Sprintf("[%s] the stream in the output archive "+
				"%s, which was not published: its close failed: %v", a.Name, a.outputArchive, err))
		}
	}
	defer func() { // the connection is over: not streaming
		a.mu.Lock()
		a.streaming = false
		a.mu.Unlock()
	}()

	// The request: the earliest row that anything here needs. A reader
	// that connects again asks for the row after the rows it has, and
	// gets the rows it missed when the writer still holds them.
	asked := a.firstRow()
	req, err := ring.NewFeedRequest(a.Name, asked, a.columns)
	if err != nil {
		return err
	}
	conn.SetWriteDeadline(time.Now().Add(ring.FeedSend))
	if _, err := conn.Write(req); err != nil {
		return err
	}
	var buf []byte
	msg, h, err := readFeedMessage(conn, &buf, 0)
	if err != nil {
		return fmt.Errorf("no answer to the request from the writer at %s: %w", addr, err)
	}
	if h.Kind == ring.FeedErrorKind {
		text, err := ring.ReadFeedError(msg)
		if err != nil {
			return err
		}
		return fmt.Errorf("the writer at %s refused the request: %s", addr, text)
	}
	schemaBytes, err := ring.ReadFeedHello(msg)
	if err != nil {
		return err
	}
	schema, err := schemaFromBytes(schemaBytes)
	if err != nil {
		return fmt.Errorf("stream %s: the schema the writer at %s sent "+
			"cannot be read: %w", a.Name, addr, err)
	}
	a.mu.Lock()
	if a.ring == nil && a.pending == nil {
		if err := a.newRing(schema, tk.Run); err != nil {
			a.mu.Unlock()
			return err
		}
	}
	a.mu.Unlock()
	if a.outputArchive != "" {
		// The files of the stream this reader writes may go on from an
		// earlier process's: what they need of the writer is known
		// only now, and when it is an earlier row than the row asked
		// for, this connection is dropped and the next one asks for
		// that row.
		a.findArchivedRow()
		if a.firstRow() != asked {
			return errAskAgain
		}
	}
	a.mu.Lock()
	r := a.inHand()
	if r == nil { // the feed closed, or its ring was dropped
		a.mu.Unlock()
		return fmt.Errorf("stream %s: the reader's memory is gone", a.Name)
	}
	// The ring in hand takes this feed's rows. It is the program's, and
	// the reader is streaming, when it has every row up to the feed's
	// live row: at once for a feed that begins there, else when the
	// rows from before the connection have arrived.
	err = r.BeginFeed(msg, a.backfill)
	if err == nil {
		err = a.caughtUp()
	}
	a.mu.Unlock()
	if err != nil {
		return err
	}

	for {
		// The writer sends a message at least each ring.FeedQuiet: a
		// connection with no byte for ring.FeedLost is lost.
		msg, h, err = readFeedMessage(conn, &buf, 0)
		if err != nil {
			return err
		}
		if h.Kind != ring.FeedRowsKind {
			return fmt.Errorf("stream %s: a message of kind %d from the "+
				"writer at %s where rows belong", a.Name, h.Kind, addr)
		}
		if h.Rows == 0 {
			// a quiet stream: nothing new yet (the core checks the
			// message all the same)
			a.mu.Lock()
			err := a.inHand().ApplyFeed(msg)
			a.mu.Unlock()
			if err != nil {
				return err
			}
			continue
		}
		if err := a.take(msg, h); err != nil {
			return err
		}
	}
}

// take puts a ROWS message's rows into the ring. A pin on the ring (a
// query that reads it, a reader of this stream's own live feed, a write
// of its files) can hold a slot the rows need: the rows wait for it, a
// millisecond at a time and with a.mu free between, for at most
// ring.FeedPin. While they wait this reader takes nothing from the
// socket, so the writer's messages wait too. Until 2026-12 a refused
// append ended the connection at once, and the ring started again at
// the writer's newest row.
func (a *feed) take(msg []byte, h ring.FeedHeader) error {
	var since time.Time
	said := false
	for {
		a.mu.Lock()
		if a.out != nil && a.armed && !a.refused && !a.out.recording() {
			// the files are on: this message's first row begins one, or
			// the row after the rows of this run that the output
			// archive holds already, when that is later. Files turned
			// on after the run's first connection was made
			// (StartParquet, before its first row) begin at the
			// current row: what the archive holds was not looked for.
			if a.found {
				a.started(a.out.startParquet(a.label, nil, h.Row, a.archivedRow))
			} else {
				a.started(a.out.startParquet(a.label, nil, -1, -1))
			}
		}
		err := a.inHand().ApplyFeed(msg)
		if err == nil && a.out != nil {
			// as after a writer's commit: the readers of this
			// stream's live feed are woken, and a write that is due
			// goes to the stream's goroutine
			a.out.committed()
		}
		if err == nil {
			err = a.caughtUp()
		}
		a.mu.Unlock()
		if err == nil || !ring.IsPinStalled(err) {
			return err
		}
		now := time.Now()
		if since.IsZero() {
			since = now
		}
		if waited := now.Sub(since); waited >= ring.FeedPin {
			return fmt.Errorf("rows %d to %d waited %.0f s for a pin on "+
				"this reader's memory, and are given up: %w", h.Row,
				h.Row+h.Rows-1, waited.Seconds(), err)
		} else if waited >= time.Second && !said {
			said = true
			a.log.Warn(fmt.Sprintf("[%s] rows %d to %d wait for a pin on "+
				"this reader's memory: %v", a.Name, h.Row, h.Row+h.Rows-1, err))
		}
		select {
		case <-a.closed:
			return err
		case <-time.After(time.Millisecond):
		}
	}
}

// close stops the feed and frees a ring of its own. The stream of the
// output archive closes: its open file is finished and its ticket
// goes. A ring read in place is the writer's, and stays.
func (a *feed) close() error {
	select {
	case <-a.closed:
		return nil
	default:
		close(a.closed)
	}
	a.done.Wait()
	a.proc.mu.Lock()
	delete(a.proc.readers, a)
	a.proc.mu.Unlock()
	err := a.dropRing()
	a.leaveOutput()
	return err
}
