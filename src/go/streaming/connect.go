package streaming

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/neofactory/streaming-parquet/src/go/pqc"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// feed is the source of a connected stream's rows: what a Stream that
// Connect made has in place of a writer. A stream of this process is
// read in place, in its own ring. A stream of another process is found
// by its ticket in the archive (or by a Ticket the caller gives) and its
// rows come by the writer's live feed into a ring of the feed's own. A feed
// with parquet options also writes the rows it receives to files, in an
// archive of its own.
type feed struct {
	Name string
	log  *slog.Logger

	// last ticket seen (host/port); nil before discovery
	lastTicket atomic.Pointer[Ticket]

	mu      sync.Mutex
	ring    *ring.Ring
	ownRing bool // this reader made the ring (it is not a local stream's)
	pw      *parquetWriter
	// This reader's own files (ConnectOptions.OwnArchive): the rows it
	// receives, written as a stream's are. Under mu.
	files        pqc.Sink        // the archive they go to; nil: this reader writes none
	ownArchive   string          // that archive's name, and where its tickets are:
	copyTickets  ticketArchive   //   the lock looks for a live writer of the folder
	parquetOpt   *ParquetOptions // the options; nil: the defaults
	armed        atomic.Bool     // files are on: from the next row received
	label        string
	run          string     // the run of the ring in hand: every file's sp_run
	owner        *ownership // the folder's writer lock, held until Close
	writeFailing bool       // the last write failed, or a start was refused
	writeError   string
	refused      bool  // a start was refused: tried again at the next StartParquet
	written      int64 // the newest row in a file or a checkpoint of its own archive; -1 for none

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
	root    string        // the archive this reader looks in, "" for none
	tickets ticketArchive // nil with no archive
}

type ConnectOptions struct {
	Archive string         // the archive the stream is in; "" = $STREAMING_PARQUET_ARCHIVE
	Memory  *MemoryOptions // rows this reader keeps in memory; nil = the default
	Columns []string       // subset subscription; nil = all
	Ticket  *Ticket        // dial directly, with no look in the archive
	// OwnArchive is an archive of this reader's own: the rows it receives
	// are written to <OwnArchive>/streams/<name>/ as a stream's are,
	// with the row numbers and the run the writer gave them. The files
	// are plain parquet files: no ticket and no catalog names them. It
	// is not the archive the stream is in: that folder is the writer's.
	OwnArchive string
	// Parquet writes the files from the first row received. Nil: no
	// file until a StartParquet. It needs OwnArchive.
	Parquet *ParquetOptions
}

// Connect answers a stream to read: a Stream whose rows come from a
// feed. The feed's goroutine reads a stream of this process in place;
// else it waits for a live ticket, connects, and appends every batch it
// receives into a ring of its own (connecting again, with longer waits,
// when the connection is lost). ConnectionState says where it is.
func (t *process) Connect(name string, o ConnectOptions) (*Stream, error) {
	root, tickets, err := t.resolve(o.Archive)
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
	var files pqc.Sink
	var copyTickets ticketArchive
	who := fmt.Sprintf("Connect(%q)", name)
	if o.Parquet != nil && o.OwnArchive == "" {
		return nil, fmt.Errorf("%s: a reader with ConnectOptions.Parquet "+
			"needs ConnectOptions.OwnArchive: the archive its files go to", who)
	}
	if o.OwnArchive != "" {
		if sameArchive(o.OwnArchive, root) {
			return nil, fmt.Errorf("%s: OwnArchive %s is the archive the "+
				"stream is in, and streams/%s/ there holds its writer's "+
				"files. Give this reader an archive of its own for its files",
				who, o.OwnArchive, name)
		}
		if _, copyTickets, err = t.resolve(o.OwnArchive); err != nil {
			return nil, err
		}
		if files, err = t.files(o.OwnArchive); err != nil {
			return nil, err
		}
	}
	a := &feed{Name: name, capacity: ringRows, columns: o.Columns,
		parquetOpt: parquetOpt, files: files, ownArchive: o.OwnArchive,
		copyTickets: copyTickets, written: -1,
		closed: make(chan struct{}), log: t.log,
		proc: t, root: root, tickets: tickets}
	a.armed.Store(o.Parquet != nil)
	rules, err := newReaderRules(fmt.Sprintf("Connect(%q)", name), name, root,
		o.Ticket != nil)
	if err != nil {
		return nil, err
	}
	a.rules, a.direct = rules, o.Ticket
	a.state.Store("no-ticket")
	a.reason.Store("")
	// The first poll is made here: a name whose folder does not exist
	// is refused now, not waited for.
	a.first = a.poll(t)
	if a.first.action == doFail {
		return nil, fmt.Errorf("%s", rules.reason())
	}
	t.mu.Lock()
	t.readers[a] = struct{}{}
	t.mu.Unlock()
	a.done.Add(1)
	go a.lifecycle(t)
	return &Stream{Name: name, proc: t, feed: a}, nil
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
// for a reader that needs its own ring: one with a column subset or
// one that writes files), and whether this process has a stream in the
// name's folder.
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
	if s != nil && (a.columns != nil || a.files != nil || s.isClosed()) {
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

// waitRing waits until the reader has its memory (the schema is known,
// at the first connection) or timeout.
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

// beginFile starts a file of this reader's rows, the mark at row number
// mark (negative: after the newest row received). The first file makes
// what writes them and takes the folder's writer lock. Caller holds mu.
func (a *feed) beginFile(mark int64) error {
	if a.pw == nil {
		var opts ParquetOptions
		if a.parquetOpt != nil {
			opts = *a.parquetOpt
		}
		_, groupRows, err := ringSizes(a.Name, a.capacity, opts.RowGroupRows)
		if err != nil {
			return err
		}
		opts.RowGroupRows = groupRows
		if a.owner == nil {
			own, err := a.proc.claim(
				fmt.Sprintf("Connect(%q, OwnArchive: %q)", a.Name, a.ownArchive),
				copyLockDir(a.ownArchive), a.Name, a.run, a.ownArchive, a.copyTickets)
			if err != nil {
				return err
			}
			a.owner = own
		}
		pw, err := newParquetWriter(a.ring, a.Name, a.run, opts, a.files, nil, nil, nil, a.log)
		if err != nil {
			return err
		}
		a.pw = pw
	}
	return a.pw.startAt(a.label, mark)
}

// wroteFiles notes the outcome of a write of this reader's files.
// Caller holds mu.
func (a *feed) wroteFiles(err error) {
	if a.pw != nil && a.pw.writtenRow > a.written {
		a.written = a.pw.writtenRow
	}
	if err != nil {
		if !a.writeFailing {
			a.log.Error(fmt.Sprintf("[%s] this reader's files failing: %v", a.Name, err))
		}
		a.writeFailing, a.writeError = true, err.Error()
		return
	}
	if a.writeFailing {
		a.log.Info(fmt.Sprintf("[%s] this reader's files recovered", a.Name))
		a.writeFailing, a.writeError = false, ""
	}
}

func (a *feed) needsArchive(call string) error {
	if a.files == nil {
		return fmt.Errorf("connected stream %s: %s: this stream has no archive "+
			"for files: ConnectOptions.OwnArchive names it", a.Name, call)
	}
	return nil
}

// startParquet is Stream.StartParquet for a connected stream: a new
// file of the rows the feed receives, a mark in the rows, label in the
// file's name, o for the files from this one on (nil: the options the
// feed has, or the defaults). The files go to
// <OwnArchive>/streams/<name>/. Before the first connection it is
// noted, and the files begin with the first row received.
func (a *feed) startParquet(label string, o *ParquetOptions) error {
	if err := a.needsArchive("StartParquet"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if o != nil {
		_, groupRows, err := ringSizes(a.Name, a.capacity, o.RowGroupRows)
		if err != nil {
			return err
		}
		opts := *o
		opts.RowGroupRows = groupRows
		if a.pw != nil {
			// new options: the open file ends at the mark with the old ones
			err := a.pw.stop()
			a.wroteFiles(err)
			if err != nil {
				return err
			}
			a.pw = nil
		}
		a.parquetOpt = &opts
	}
	a.label = label
	a.armed.Store(true)
	a.refused = false
	if a.ring == nil || !a.ownRing {
		return nil // noted: the files begin with the first row received
	}
	err := a.beginFile(-1)
	a.wroteFiles(err)
	return err
}

// stopParquet ends the open file, with every row received up to now in
// it. The feed keeps its options for the next StartParquet.
func (a *feed) stopParquet() error {
	if err := a.needsArchive("StopParquet"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.armed.Store(false)
	if a.pw == nil {
		return nil
	}
	err := a.pw.stop()
	a.wroteFiles(err)
	return err
}

// cut ends the current file at the last row received; the next row
// begins a new file, with label in its name when setLabel.
func (a *feed) cut(setLabel bool, label string) error {
	if err := a.needsArchive("Cut"); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if setLabel {
		a.label = label
	}
	if a.pw == nil {
		return nil
	}
	err := a.pw.cut(setLabel, label)
	if err == nil {
		err = a.pw.drain()
	}
	a.wroteFiles(err)
	return err
}

// archiveState answers the standing of the feed's own archive: its
// writes go straight to it, so a failure means the rows it receives are
// in no file. Nil for a feed with no archive of its own.
func (a *feed) archiveState() *ArchiveState {
	if a.ownArchive == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	st := &ArchiveState{Failing: a.writeFailing, Error: a.writeError}
	if a.pw != nil {
		st.Location = a.pw.location
	}
	return st
}

// inProgressParquetFile answers the name of the Parquet file of the
// feed's own that is open right now, "" when none is.
func (a *feed) inProgressParquetFile() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pw == nil {
		return ""
	}
	return a.pw.fileName
}

// parquetOptions answers the options of the feed's own files, nil when
// it has none.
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
// feed's own archive, in a written piece of a file or in a checkpoint,
// and -1 when no row is there yet, or it has no archive.
func (a *feed) writtenRow() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.written
}

// dropRing: the ring in hand goes (the writer started again, or the
// local stream it belonged to closed). A ring this reader made closes,
// so a holder fails loudly and does not read a run that is over; a
// recording of that run is finished first.
func (a *feed) dropRing(own bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pw != nil && a.pw.writtenRow > a.written {
		a.written = a.pw.writtenRow
	}
	if own {
		if a.pw != nil && a.pw.recording() {
			if err := a.pw.stop(); err != nil {
				a.log.Error(fmt.Sprintf("[%s] a new run: finishing the "+
					"earlier run's file failed: %v", a.Name, err))
			}
		}
		if a.ring != nil {
			a.ring.Close()
		}
	}
	a.ring, a.pw, a.ownRing = nil, nil, false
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
			a.dropRing(a.ownRing)
		}
		switch st.action {
		case doWait:
			if !wait(st.wait) {
				return
			}
		case doLocal:
			// read the writer's own ring in place, until it closes
			a.dropRing(a.ownRing)
			local := a.local
			a.mu.Lock()
			a.ring = local.ring
			a.mu.Unlock()
			a.state.Store(st.state)
			for !local.isClosed() {
				if !wait(ticketPollInterval) {
					return
				}
			}
			a.dropRing(false) // the ring was the writer's
			a.local = nil
			st, have = a.took(a.rules.lost(nil)), true
		case doConnect:
			// A fresh ring (above) when the writer started again: its
			// row numbers start again at 0, and the ring rightly refuses
			// a row number that goes back.
			err := a.receive(a.lastTicket.Load())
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

// archiveLocation is the stream's folder in the archive the feed looks
// in, <archive>/streams/<name>: where the stream's files are. "" for a
// feed with no archive (a direct ticket).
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

	// The request: the writer's next row on (-1). A reader that connects
	// again has a gap between the rows it has and the rows it gets.
	req, err := ring.NewFeedRequest(a.Name, -1, a.columns)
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
	if a.ring == nil {
		// this goroutine is the ring's writer and may do output: the
		// lines the ring's core makes are logged at once
		r, err := ring.NewRing(schema, a.capacity, &ring.Options{Logger: a.log})
		if err != nil {
			a.mu.Unlock()
			return err
		}
		a.ring, a.ownRing = r, true
		a.run = tk.Run
	}
	err = a.ring.CheckFeed(msg) // the ring in hand takes this feed's rows
	a.mu.Unlock()
	if err != nil {
		return err
	}

	a.rules.connected()
	a.state.Store("streaming")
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
			// message all the same); a checkpoint of this reader's
			// files may be due by time
			a.mu.Lock()
			err := a.ring.ApplyFeed(msg)
			if err == nil && a.pw != nil {
				a.wroteFiles(a.pw.step())
			}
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
// query that reads it) can hold a slot the rows need: the rows wait for
// it, a millisecond at a time and with a.mu free between, for at most
// ring.FeedPin. While they wait this reader takes nothing from the
// socket, so the writer's messages wait too. The pin can be one of this
// reader's own files, of a write that failed: each second of the wait
// tries that write again. Until 2026-12 a refused append ended the
// connection at once, and the ring started again at the writer's
// newest row.
func (a *feed) take(msg []byte, h ring.FeedHeader) error {
	var since, stepped time.Time
	said := false
	for {
		a.mu.Lock()
		if a.armed.Load() && a.files != nil && !a.refused &&
			(a.pw == nil || !a.pw.recording()) {
			// the files are on: this message's first row begins one
			if err := a.beginFile(h.Row); err != nil {
				a.refused = true // said once; a StartParquet tries again
				a.wroteFiles(err)
			}
		}
		err := a.ring.ApplyFeed(msg)
		now := time.Now()
		if a.pw != nil && (err == nil ||
			(ring.IsPinStalled(err) && now.Sub(stepped) >= time.Second)) {
			stepped = now
			a.wroteFiles(a.pw.step())
		}
		a.mu.Unlock()
		if err == nil || !ring.IsPinStalled(err) {
			return err
		}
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

// close stops the feed, finishes its open file, and frees a ring of
// its own. A ring read in place is the writer's, and stays.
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
	a.mu.Lock()
	defer a.mu.Unlock()
	var err error
	if a.pw != nil && a.pw.recording() {
		err = a.pw.stop()
	} else if a.pw != nil {
		err = a.pw.rotate()
	}
	if a.pw != nil && a.pw.writtenRow > a.written {
		a.written = a.pw.writtenRow
	}
	if a.ring != nil && a.ownRing {
		a.ring.Close()
	}
	a.ring = nil
	a.owner.release() // another reader may write the folder now
	a.owner = nil
	return err
}
