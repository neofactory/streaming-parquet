package streaming

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/neofactory/streaming-parquet/src/go/pqc"
	"github.com/neofactory/streaming-parquet/src/go/ring"
)

// Stream is a stream: the newest rows in memory, under a name. The one
// type of the API: CreateStream and Connect both answer it, and the
// read calls are the same on both.
//
// A stream gets its rows from one source:
//
//	this program's writes   CreateStream made it: the rows in memory, and
//	                        behind them a goroutine that writes the
//	                        parquet files. Begin a row with MutableRow,
//	                        set its columns, and call Commit(): readers
//	                        see the rows at once, and the goroutine does
//	                        everything slow. ONE goroutine writes a stream.
//	its writer              Connect made it: a feed brings the writer's
//	                        rows (connect.go). The write calls are an
//	                        error, and Close does not close the writer's
//	                        stream.
//
// A published stream (the default of CreateStream) has a ticket in the
// archive, so other processes find it, and the live feed serves it,
// so they read it. An internal one has neither.
type Stream struct {
	Name string

	// feed is the source of a connected stream's rows; nil for a stream
	// this process writes. With a feed, nothing below proc is used.
	feed *feed

	proc     *process
	root     string        // the stream's archive, "" for none
	tickets  ticketArchive // where its ticket goes; nil with no archive
	ring     *ring.Ring
	ringRows int64
	run      string // the writer's start time; the ticket's run, every file's sp_run

	// The parquet path, under two locks. mu is cheap: it covers the plan
	// (which rows are due, their pins, the queue of writes owed) and is
	// never held across I/O, so Commit takes it. io is held across a
	// write. A call that needs both (StartParquet, StopParquet, Close)
	// takes io first, then mu.
	mu       sync.Mutex
	io       sync.Mutex
	pw       *parquetWriter  // nil until a StartParquet
	parquet  *ParquetOptions // the options the files are written with; nil = none yet
	failing  bool            // the last write failed
	errText  string
	file     string       // the file open right now, "" when none is
	location atomic.Value // string: where the files land, "" before any
	written  atomic.Int64 // the newest row in a file or a checkpoint, where the writer writes; -1 for none

	wake     chan struct{} // a commit: the work goroutine has rows to look at
	stopWork chan struct{}
	workDone sync.WaitGroup

	// The local dir and its archive passes. A stream with a local dir and an
	// archive writes in the local dir, and the archive goroutine copies the
	// local dir to the archive: the one caller of the parquetWriter's
	// archivePass, so no two passes overlap.
	// archiveFailing and archiveError are under mu.
	localDir       string             // "" = none
	passKick       chan chan struct{} // a pass now; the channel given is closed after it
	passNow        chan struct{}      // a file was ended: a pass now, with no reply
	passStop       chan struct{}
	archiveFailing bool
	archiveError   string

	// Published or internal. pubMu orders Publish, Unpublish and Close.
	pubMu     sync.Mutex
	published bool
	stopHB    chan struct{}
	hbDone    sync.WaitGroup

	// What the archive holds of this run, for the ticket; ticketNow asks
	// the ticket's goroutine to write it at once: the archive changed.
	archive   *archiveRecord
	ticketNow chan struct{}
	// counts this run's writes of the ticket; every message of the live
	// feed carries it
	ticketRevision atomic.Int64
	// the stream in the live feed's face while it is published; nil
	// when it is not
	live           atomic.Pointer[liveFeed]
	ticketBegun    atomic.Int64 // the revision of the newest write begun
	ticketArchived atomic.Int64 // the revision of the newest write that worked

	// The catalogs of the stream's finished files, one for each folder
	// it wrote files to (catalog.go). Under mu.
	catalogs map[string]*catalog

	// The writer lock (owner.go): taken the first time the stream is
	// published or starts a file, held until Close.
	ownMu sync.Mutex
	owner *ownership

	// relay: this is the stream a connected stream writes in its output
	// archive (connect.go). Its rows come from that reader's feed, with
	// the row numbers and the run its sender gave them. The reader holds
	// its writer lock and closes it; it is not in the process's list of
	// streams.
	relay bool

	closed bool
}

// own holds the stream's writer lock, or returns an error that names
// the writer that has it.
func (s *Stream) own() error {
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	if s.owner != nil || s.relay {
		return nil // a relay: its reader holds the lock (Connect took it)
	}
	// the lock file is on this machine's disk: in the stream's local dir,
	// else in a directory archive, else in the default place
	dir := lockDir(s.root)
	if s.localDir != "" {
		dir = s.localDir
	}
	o, err := s.proc.claim(fmt.Sprintf("CreateStream(%q)", s.Name), dir,
		s.Name, s.run, s.root, s.tickets)
	if err != nil {
		return err
	}
	s.owner = o
	return nil
}

// MemoryOptions says how much a stream, or a reader, keeps in memory.
type MemoryOptions struct {
	Rows int64 // rows kept in memory; 0 = the default, two row groups
}

func (m *MemoryOptions) rows() int64 {
	if m == nil {
		return 0
	}
	return m.Rows
}

// StreamOptions are given once, at CreateStream.
//
// Archive is the stream's archive: a directory, or a file:// or s3:// URI.
// Its ticket is at <archive>/tickets/<name>.json. With no archive the
// stream writes no ticket: this process reads it, and a reader that
// has its Ticket.
//
// LocalDir is a directory on this machine's disk. Given: the files are
// written there first, at every checkpoint, and copied to the archive
// every ParquetOptions.ArchiveSeconds, so the writer goes on while the
// archive cannot be reached and catches up after. Not given: every
// checkpoint goes straight to the archive. A stream with a local dir and
// no archive writes its files to the local dir alone.
//
// Memory says how many rows the stream keeps in memory.
//
// Parquet says how the stream's rows are written to parquet; the files
// go to the archive, at <archive>/streams/<name>/. With it, the stream
// writes files from its first row. Nil means no files until a
// StartParquet that gives options. A stream with no archive has no place
// for files: parquet is refused.
//
// Internal makes a stream that other processes cannot find or read: no
// ticket, not served. Publish and Unpublish change it later.
type StreamOptions struct {
	Archive  string         // the archive; "" = $STREAMING_PARQUET_ARCHIVE, and with that not set none
	LocalDir string         // written here first, then copied to the archive; "" = none: straight to the archive
	Memory   *MemoryOptions // nil = the default: two row groups
	Parquet  *ParquetOptions
	Internal bool
}

func (t *process) CreateStream(name string, schema *arrow.Schema,
	o StreamOptions) (*Stream, error) {
	return t.makeStream(name, schema, o, runStart(), false)
}

// makeStream makes a stream this process writes. run is the run of its
// ticket and its files: a writer's start time. relay: the stream of a
// connected stream's output archive (Stream.relay); its run is the
// sender's.
func (t *process) makeStream(name string, schema *arrow.Schema,
	o StreamOptions, run string, relay bool) (*Stream, error) {
	root, tickets, err := t.resolve(o.Archive)
	if err != nil {
		return nil, err
	}
	var givenGroupRows int64
	if o.Parquet != nil {
		givenGroupRows = o.Parquet.RowGroupRows
	}
	ringRows, _, err := ringSizes(name, o.Memory.rows(), givenGroupRows)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	_, dup := t.streams[name]
	_, relayed := t.relays[name]
	t.mu.Unlock()
	if dup && !relay {
		return nil, &DupStreamError{name}
	}
	if dup || (relayed && !relay) {
		return nil, fmt.Errorf("%s", oneNameOneStream(name))
	}
	// The ring's writer is the program's goroutine, which must do no
	// output: the ring keeps the lines its core makes for the log, and
	// the stream's goroutine logs them (work).
	r, err := ring.NewRing(schema, ringRows, &ring.Options{Logger: t.log, HoldLines: true})
	if err != nil {
		return nil, err
	}
	s := &Stream{Name: name, proc: t, root: root, tickets: tickets, ring: r, ringRows: ringRows,
		localDir: o.LocalDir, relay: relay,
		passKick: make(chan chan struct{}), passStop: make(chan struct{}),
		passNow: make(chan struct{}, 1),
		run:     run, wake: make(chan struct{}, 1),
		archive: newArchiveRecord(pqc.SupersededKeep), ticketNow: make(chan struct{}, 1),
		stopWork: make(chan struct{})}
	s.location.Store("")
	s.written.Store(-1)
	// Own the stream before anything of it is written: one writer per
	// stream. An internal stream with no files takes no lock.
	if !o.Internal || o.Parquet != nil {
		if err := s.own(); err != nil {
			r.Close()
			return nil, err
		}
	}
	if o.Parquet != nil {
		if err := s.StartParquet("", o.Parquet); err != nil {
			s.owner.release()
			r.Close()
			return nil, err
		}
	}
	if !relay {
		t.mu.Lock()
		_, dup := t.streams[name]
		_, relayed := t.relays[name]
		if dup || relayed {
			t.mu.Unlock()
			s.owner.release()
			r.Close()
			if relayed {
				return nil, fmt.Errorf("%s", oneNameOneStream(name))
			}
			return nil, &DupStreamError{name}
		}
		t.streams[name] = s
		t.mu.Unlock()
	}
	s.workDone.Add(1)
	go s.work()
	go s.archiveLoop()
	if !o.Internal {
		if err := s.Publish(); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

type DupStreamError struct{ Name string }

func (e *DupStreamError) Error() string {
	return "stream '" + e.Name + "' already exists"
}

// Commit freezes the rows written since the last Commit and returns how
// many. Readers see them at once. If a row group or a checkpoint is due,
// Commit pins its rows and hands them to the stream's goroutine, which
// writes them: nothing slow runs here.
func (s *Stream) Commit() (int64, error) {
	if s.feed != nil {
		return 0, s.notWriter("Commit")
	}
	n, err := s.ring.Commit()
	s.committed()
	return n, err
}

// notifyReaders wakes the connections of the stream's readers: no lock,
// no allocation, and nothing at all for a stream with no reader.
func (s *Stream) notifyReaders() {
	if lf := s.live.Load(); lf != nil {
		lf.notify()
	}
}

// committed is what follows every commit: the readers' connections are
// woken, and a write that is due is handed to the stream's goroutine.
func (s *Stream) committed() {
	s.notifyReaders()
	s.plan()
	if s.ring.LinesHeld() { // the stream's goroutine logs them
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// recording reports whether rows are being planned into files.
func (s *Stream) recording() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pw != nil && s.pw.recording()
}

// plan hands the goroutine the rows of a write that is due, pinned.
func (s *Stream) plan() {
	s.mu.Lock()
	owed := false
	if s.pw != nil {
		if err := s.pw.plan(); err != nil {
			s.fault(err)
		}
		owed = len(s.pw.queue) > 0
	}
	s.mu.Unlock()
	if owed {
		select {
		case s.wake <- struct{}{}:
		default: // a wake is already waiting
		}
	}
}

// work is the stream's goroutine: it writes what Commit hands it. With
// no commit it wakes when a checkpoint or a row group is due by time,
// and to try again a write that failed.
func (s *Stream) work() {
	defer s.workDone.Done()
	timer := time.NewTimer(s.workWait())
	defer timer.Stop()
	for {
		select {
		case <-s.stopWork:
			return
		case <-s.wake:
		case <-timer.C:
			s.plan()
		}
		s.ring.LogLines() // what the ring's core said on the writer's goroutine
		s.write()
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(s.workWait())
	}
}

// workWait is how long the goroutine sleeps with no commit: half the
// shortest time-driven interval of the files, and at most a second.
func (s *Stream) workWait() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	wait := time.Second
	if s.pw != nil && s.pw.recording() {
		for _, seconds := range []float64{s.pw.ckptSeconds, s.pw.rowGroupSeconds} {
			if seconds > 0 {
				if d := time.Duration(seconds * float64(time.Second) / 2); d < wait {
					wait = d
				}
			}
		}
	}
	if wait < 10*time.Millisecond {
		wait = 10 * time.Millisecond
	}
	return wait
}

// write does the writes owed, oldest first, until none is left or one
// fails. A write that fails stays at the head, its rows pinned, and is
// tried again at the next wake.
func (s *Stream) write() {
	s.io.Lock()
	defer s.io.Unlock()
	for {
		s.mu.Lock()
		pw := s.pw
		var w *work
		if pw != nil && len(pw.queue) > 0 {
			w = pw.queue[0]
		}
		s.mu.Unlock()
		if w == nil {
			return
		}
		err := pw.write(w)
		s.mu.Lock()
		if err == nil {
			pw.pop()
		}
		s.wrote(err)
		s.mu.Unlock()
		select { // the ticket says what the archive holds: write it now
		case s.ticketNow <- struct{}{}:
		default:
		}
		if err != nil {
			return
		}
	}
}

// wrote records the outcome of a write. Caller holds io and mu.
func (s *Stream) wrote(err error) {
	if s.pw != nil {
		if s.pw.writtenRow > s.written.Load() {
			s.written.Store(s.pw.writtenRow)
		}
		s.file = s.pw.fileName
	}
	if err != nil {
		s.fault(err)
		return
	}
	if s.failing {
		s.proc.log.Info(fmt.Sprintf("[%s] writing parquet recovered", s.Name))
		s.failing, s.errText = false, ""
	}
}

// fault records a failure on the parquet path. Caller holds mu.
func (s *Stream) fault(err error) {
	if !s.failing {
		s.proc.log.Error(fmt.Sprintf("[%s] writing parquet is failing: %v", s.Name, err))
	}
	s.failing, s.errText = true, err.Error()
}

// LocalDirState is the standing of a stream's local dir: the writes of a
// stream that has one. A failing local dir means rows are nowhere but
// the ring. Location is the stream's folder in the local dir.
type LocalDirState struct {
	Failing  bool
	Error    string
	Location string
}

// ArchiveState is the standing of a stream's archive.
//
// Failing, Error: the last write to the archive failed, and why. For a
// stream with a local dir that is the copy from it, and loses nothing:
// the rows wait in the local dir. For a stream with no local dir it is
// the writes themselves: rows are nowhere but the ring.
//
// Location is the stream's folder in the archive. NotArchived names the
// files finished in the local dir that the archive does not have whole
// yet (always empty with no local dir).
type ArchiveState struct {
	Failing     bool
	Error       string
	Location    string
	NotArchived []string
	// The catalog of the finished files: how many the published one
	// lists, and its last pass's failure ("" when fine).
	CatalogFiles int
	CatalogError string
}

// LocalDirState answers the local dir's standing: a write fault shows
// here, not as the result of a call. Nil for a stream with no local dir
// (a connected stream has none).
func (s *Stream) LocalDirState() *LocalDirState {
	if s.feed != nil || s.localDir == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return &LocalDirState{Failing: s.failing, Error: s.errText,
		Location: filepath.Join(s.localDir, "streams", s.Name)}
}

// ArchiveState answers the archive's standing; nil for a stream with no
// archive. With a local dir it is the copy from the local dir to the
// archive; with none it is the writes themselves. A connected stream:
// the standing of its output archive (ConnectOptions.OutputArchive),
// where the rows it receives are written straight; nil when it has
// none.
func (s *Stream) ArchiveState() *ArchiveState {
	if s.feed != nil {
		return s.feed.archiveState()
	}
	if s.root == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st := &ArchiveState{Location: strings.TrimSuffix(s.root, "/") + "/streams/" + s.Name}
	if s.localDir == "" {
		st.Failing, st.Error = s.failing, s.errText
	} else {
		st.Failing, st.Error = s.archiveFailing, s.archiveError
		if s.pw != nil {
			st.NotArchived = s.pw.notArchived()
		}
	}
	if s.pw != nil && s.pw.cat != nil {
		st.CatalogFiles, st.CatalogError = s.pw.cat.state()
	}
	return st
}

// InProgressParquetFile answers the name of the Parquet file open right
// now, "" when none is: the next committed row then opens a new one. A
// connected stream: the open file of its output archive.
func (s *Stream) InProgressParquetFile() string {
	if s.feed != nil {
		return s.feed.inProgressParquetFile()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file
}

// archiveLoop is the stream's archive goroutine: an archive pass every
// ArchiveSeconds, one at once when the writer starts (the files an
// earlier run left do not wait for the interval), one at once when a file
// is ended (a cut does not wait for it either), and one when Close asks.
// It holds none of the stream's locks during a pass: an archive that is
// slow or away never holds up a commit or a write. A pass that fails is
// tried again at the interval, not at once.
func (s *Stream) archiveLoop() {
	for {
		var reply chan struct{}
		s.mu.Lock()
		every := defaultArchiveSeconds
		if s.pw != nil {
			every = s.pw.archiveSeconds
		}
		s.mu.Unlock()
		select {
		case <-s.passStop:
			return
		case reply = <-s.passKick:
		case <-s.passNow:
		case <-time.After(time.Duration(every * float64(time.Second))):
		}
		s.passOnce()
		if reply != nil {
			close(reply)
		}
	}
}

func (s *Stream) passOnce() {
	s.mu.Lock()
	pw := s.pw
	s.mu.Unlock()
	if pw == nil || pw.archiveSink == nil {
		return
	}
	err := pw.archivePass()
	s.mu.Lock()
	switch {
	case err != nil:
		if !s.archiveFailing {
			s.proc.log.Warn(fmt.Sprintf("[%s] the archive pass is failing: %v", s.Name, err))
		}
		s.archiveFailing, s.archiveError = true, err.Error()
	case s.archiveFailing:
		s.proc.log.Info(fmt.Sprintf("[%s] the archive pass recovered", s.Name))
		s.archiveFailing, s.archiveError = false, ""
	}
	s.mu.Unlock()
	select { // the ticket says what the archive holds: write it now
	case s.ticketNow <- struct{}{}:
	default:
	}
}

// closingPass is the archive pass of a stream that closes: with the
// archive in reach, the last file is finished there before Close
// returns. Without, the file stays in the local dir, and the next start's
// recovery finishes it.
func (s *Stream) closingPass() {
	s.mu.Lock()
	pw := s.pw
	s.mu.Unlock()
	if pw == nil || pw.archiveSink == nil {
		return
	}
	t0 := time.Now()
	reply := make(chan struct{})
	deadline := time.After(3 * time.Second)
	select {
	case s.passKick <- reply:
	case <-deadline:
		reply = nil // a pass is running, and did not end
	}
	for tick := 0; reply != nil && tick < 3; tick++ {
		select {
		case <-reply:
			return
		case <-time.After(time.Second):
			if doing := pw.archiving(); doing != "" {
				s.proc.log.Info(fmt.Sprintf("[%s] close: %s, %.0f s so far",
					s.Name, doing, time.Since(t0).Seconds()))
			}
		}
	}
	doing := pw.archiving()
	if doing == "" {
		doing = "the archive pass"
	}
	s.proc.log.Warn(fmt.Sprintf("[%s] close: still %s after %.0f s; the file is "+
		"complete in the local dir (%s) and the next start archives it",
		s.Name, doing, time.Since(t0).Seconds(), pw.location))
}

// ---- published or internal ------------------------------------------------

// Published reports whether this program writes the stream and other
// processes can find and read it. A connected stream: false, its
// writer publishes it; with an output archive, whether this program
// publishes it there now (it does from the first connection on).
func (s *Stream) Published() bool {
	if s.feed != nil {
		return s.feed.published()
	}
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	return s.published
}

// Publish lets other processes find the stream (its ticket under the
// root) and read it (the live feed). It takes the stream's writer
// lock: the error names the holder when another writer has it.
func (s *Stream) Publish() error {
	if s.feed != nil {
		return s.feed.publish("Publish", true)
	}
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	if s.published || s.closed {
		return nil
	}
	if err := s.own(); err != nil {
		return err
	}
	lf, err := s.proc.feeds.register(s)
	if err != nil {
		return err
	}
	s.live.Store(lf)
	s.published = true
	if s.tickets != nil {
		s.stopHB = make(chan struct{})
		s.hbDone.Add(1)
		go s.heartbeat(s.stopHB)
	} else {
		s.proc.log.Info(fmt.Sprintf("[%s] no archive configured "+
			"(StreamOptions.Archive / $STREAMING_PARQUET_ARCHIVE) — no ticket; "+
			"the stream is local + direct-ticket only", s.Name))
	}
	return nil
}

// Unpublish makes the stream internal: its ticket is deleted and the
// live feed stops serving it. A connected stream of another process
// sees what it sees when a writer closes. Nil on a stream this program
// writes. A connected stream: an error with no output archive; with
// one, the stream it writes there is made internal, and its files go
// on.
func (s *Stream) Unpublish() error {
	if s.feed != nil {
		return s.feed.publish("Unpublish", false)
	}
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	s.unpublish()
	return nil
}

// unpublish: caller holds pubMu.
func (s *Stream) unpublish() {
	if !s.published {
		return
	}
	s.published = false
	if s.tickets != nil {
		close(s.stopHB)
		s.hbDone.Wait()
		if err := s.tickets.delete(s.Name); err != nil {
			s.proc.log.Warn(fmt.Sprintf("[%s] ticket delete failed: %v",
				s.Name, err))
		}
	}
	if lf := s.live.Swap(nil); lf != nil {
		s.proc.feeds.unregister(lf)
	}
}

// catalogFor answers the catalog of the files in folder, made the first
// time the stream writes there. The caller holds mu.
func (s *Stream) catalogFor(sink pqc.Sink, folder string) *catalog {
	if c := s.catalogs[folder]; c != nil {
		return c
	}
	c := newCatalog(s.Name, s.run, folder, sink, s.archive, s.ticketWritten, s.proc.log)
	if c != nil {
		if s.localDir == "" {
			// the writer writes straight into the archive: the rows it
			// held of this run before this process are written rows
			c.onResume = func(row int64) {
				for {
					was := s.written.Load()
					if row <= was || s.written.CompareAndSwap(was, row) {
						return
					}
				}
			}
		}
		if s.catalogs == nil {
			s.catalogs = map[string]*catalog{}
		}
		s.catalogs[folder] = c
	}
	return c
}

// ticketWritten has the ticket written now, and answers true once a
// write that began after this call is in the archive. A stream that is
// not published, or that has no archive for tickets, has no ticket: true
// at once. False after 5 seconds.
func (s *Stream) ticketWritten() bool {
	s.pubMu.Lock()
	published := s.published
	s.pubMu.Unlock()
	if !published || s.tickets == nil {
		return true
	}
	begun := s.ticketBegun.Load()
	deadline := time.Now().Add(5 * time.Second)
	for s.ticketArchived.Load() <= begun {
		select {
		case s.ticketNow <- struct{}{}:
		default:
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

func (s *Stream) heartbeat(stop chan struct{}) {
	defer s.hbDone.Done()
	tick := time.NewTicker(heartbeatInterval)
	defer tick.Stop()
	pub := func() {
		revision := s.ticketRevision.Load() + 1
		s.ticketBegun.Store(revision)
		t := Ticket{
			Name: s.Name, Host: localIP(), FeedPort: s.proc.feeds.port,
			Ts:          float64(time.Now().UnixNano()) / 1e9,
			Run:         s.run,
			BeatSeconds: heartbeatInterval.Seconds(),
			StaleAfter:  pqc.DeadAfter(heartbeatInterval).Seconds(),
			Revision:    revision}
		s.mu.Lock()
		where := ""
		if s.pw != nil {
			where = strings.TrimSuffix(s.pw.archiveLocation, "/") + "/"
			if s.pw.recording() {
				t.CheckpointSeconds = s.pw.ckptSeconds
			}
			if s.pw.archiveSink != nil {
				t.ArchiveSeconds = s.pw.archiveSeconds
			}
		}
		s.mu.Unlock()
		if where != "" {
			// what a reader can take from the archive: the core's record
			if err := s.archive.fill(&t, where); err != nil {
				s.proc.log.Error(fmt.Sprintf("[%s] ticket: %v", s.Name, err))
			}
		}
		if err := s.tickets.put(s.Name, t); err != nil {
			s.proc.log.Error(fmt.Sprintf("[%s] ticket publish error: %v",
				s.Name, err))
		} else {
			s.ticketArchived.Store(revision)
		}
		// after the write: a reader told of a revision finds it in the archive
		s.ticketRevision.Store(revision)
		s.notifyReaders() // the readers are told of it now
	}
	pub()
	for {
		select {
		case <-tick.C:
			pub()
		case <-s.ticketNow:
			pub()
		case <-stop:
			return
		}
	}
}

// ---- parquet on and off -----------------------------------------------------

// StartParquet starts a new file now. It carries label in its name and
// holds the rows committed from this moment: the call is a mark in the
// stream. Rows committed before it are not put into the new file. If a
// file is open, it ends at the mark, with every row committed before
// the mark in it. If none was open, the rows committed while the stream
// was off are in no file.
//
// o replaces the stream's parquet options whole, from this file on. Nil
// means the options the stream has, or the defaults when it never had
// any. A row group the ring
// cannot hold is refused: the ring was sized at CreateStream.
//
// A connected stream starts a file of the rows it receives, in its
// output archive: <OutputArchive>/streams/<name>/. Before the first
// connection the call is noted, and the files begin with the first row
// received. With no output archive the call is an error.
func (s *Stream) StartParquet(label string, o *ParquetOptions) error {
	if s.feed != nil {
		return s.feed.startParquet(label, o)
	}
	return s.startParquet(label, o, -1, -1)
}

// startParquet is StartParquet with the mark at row number mark; a
// negative mark is the current row (parquetWriter.startAt). A relay
// starts its file at the first row of a message, which is not in its
// ring yet; archivedRow is the newest row of its run that its archive
// holds already (-1: none), and the file begins after it.
func (s *Stream) startParquet(label string, o *ParquetOptions, mark, archivedRow int64) error {
	s.io.Lock()
	defer s.io.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.writerFor(o); err != nil {
		return err
	}
	err := s.pw.startAt(label, mark, archivedRow)
	s.wrote(err)
	return err
}

// readyParquet builds the writer of the stream's files now, with no
// file started, and answers the catalog of its archive (nil: none).
// The writer's recovery at start has then finished what an earlier
// process left. For a relay whose files go on from an earlier
// process's, before its first row.
func (s *Stream) readyParquet() (*catalog, error) {
	s.io.Lock()
	defer s.io.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.writerFor(nil); err != nil {
		return nil, err
	}
	return s.pw.cat, nil
}

// writerFor has the stream's writer be the one for a start with the
// options o (nil: the options the stream has, or the defaults): the
// writer in hand when the options do not change, else a new one, after
// the open file ended with the old ones. No file is started. Caller
// holds io and mu.
func (s *Stream) writerFor(o *ParquetOptions) error {
	if o == nil {
		switch {
		case s.parquet == nil:
			o = &ParquetOptions{} // the defaults
		case s.pw != nil:
			return nil
		default:
			o = s.parquet
		}
	}
	opts := *o
	_, groupRows, err := ringSizes(s.Name, s.ringRows, opts.RowGroupRows)
	if err != nil {
		return err
	}
	if err := s.own(); err != nil {
		return err
	}
	opts.RowGroupRows = groupRows
	var lost int64
	if s.pw != nil {
		// new options: the open file ends at the mark with the old ones
		if err := s.pw.stop(); err != nil {
			return err
		}
		lost = s.pw.lost()
	}
	first, archiveSink, err := s.proc.places(s.root, s.localDir, s.Name)
	if err != nil {
		return err
	}
	catFor := s.catalogFor
	if s.root == "" {
		catFor = nil // no archive: no reader of one, and no catalog
	}
	pw, err := newParquetWriter(s.ring, s.Name, s.run, opts, first, archiveSink, s.archive, catFor, s.proc.log)
	if err != nil {
		return err
	}
	pw.lostBefore = lost
	passNow := func() { // an archive pass now
		select {
		case s.passNow <- struct{}{}:
		default: // one is asked for already
		}
	}
	pw.ended = passNow // a file was ended
	s.pw, s.parquet = pw, &opts
	s.location.Store(pw.location)
	if pw.archiveSink != nil {
		// a writer that starts. The files an earlier run left are copied
		// to the archive and ended there by a pass, and readers of the
		// archive get their rows only then.
		passNow()
	}
	return nil
}

// ParquetOptions answers the options the stream writes its files with:
// given at CreateStream or to a StartParquet. Nil when it has none. A
// connected stream: the options of the files of its output archive.
func (s *Stream) ParquetOptions() *ParquetOptions {
	if s.feed != nil {
		return s.feed.parquetOptions()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parquet == nil {
		return nil
	}
	o := *s.parquet
	return &o
}

// Cut ends the open file at the last committed row; the next committed
// row begins a new file with the same label. No committed row is
// skipped or written twice. The boundary call for a stream that records
// all the time. It returns at once: the stream's goroutine writes the
// rows and ends the file, and a fault of that write shows in the
// stream's states; the answer is nil. A stream that is not recording
// does nothing.
//
// A connected stream cuts the files of its output archive, at the last
// row received, as a stream this program writes does. With no output
// archive it has no files, and the call is an error.
func (s *Stream) Cut() error { return s.cut(false, "") }

// CutLabel is Cut, and the next file carries label in its name ("" for
// no label).
func (s *Stream) CutLabel(label string) error { return s.cut(true, label) }

func (s *Stream) cut(setLabel bool, label string) error {
	if s.feed != nil {
		return s.feed.cut(setLabel, label)
	}
	s.mu.Lock()
	owed := false
	if s.pw != nil {
		if err := s.pw.cut(setLabel, label); err != nil {
			s.fault(err)
		}
		owed = len(s.pw.queue) > 0
	}
	s.mu.Unlock()
	if owed {
		select {
		case s.wake <- struct{}{}:
		default: // a wake is already waiting
		}
	}
	return nil
}

// StopParquet ends the open file, with every row committed up to now in
// it. The stream keeps its options for the next StartParquet. A
// connected stream ends the open file of its output archive.
func (s *Stream) StopParquet() error {
	if s.feed != nil {
		return s.feed.stopParquet()
	}
	s.io.Lock()
	defer s.io.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pw == nil {
		return nil
	}
	err := s.pw.stop()
	s.wrote(err)
	return err
}

// LocalDirRowNumber answers the number of the newest row that is in the
// local dir, in a written piece of a file or in a checkpoint; -1 when
// no row is there yet, and for a stream with no local dir. A program
// that must acknowledge its input only when the row is safe on this
// machine (a queue consumer) notes NewestRowNumber after its commit,
// and waits until this number reaches it. The number moves when the
// stream's goroutine has written, a moment after the commit; a write
// fault shows in LocalDirState. A row committed while parquet was off
// is in no file: the number passes it when a later row is written.
func (s *Stream) LocalDirRowNumber() int64 {
	if s.feed != nil || s.localDir == "" {
		return -1
	}
	return s.written.Load()
}

// ArchiveRowNumber answers the number of the newest row that is in the
// archive, in a written piece of a file or in a checkpoint; -1 when no
// row is there yet, and for a stream with no archive. With a local dir
// it moves at each archive pass, and after a cut it reaches the cut's
// last row when the finished file is in the archive. With no local dir
// it moves at each checkpoint. A fault shows in ArchiveState. A
// connected stream: the newest row in its output archive
// (ConnectOptions.OutputArchive); -1 when it has none.
func (s *Stream) ArchiveRowNumber() int64 {
	if s.feed != nil {
		return s.feed.writtenRow()
	}
	if s.root == "" {
		return -1
	}
	if s.localDir == "" {
		return s.written.Load()
	}
	return s.archive.archivedRow()
}

// NewestRowNumber answers the number of the newest committed row, and
// -1 when there is none: after a Commit, the number of the last row
// that commit held. A connected stream: the newest row it has received,
// with the number its writer gave it; -1 before the first.
func (s *Stream) NewestRowNumber() int64 {
	r := s.current()
	if r == nil {
		return -1
	}
	return r.NewestSeq()
}

// ConnectionState is a connected stream's link to its writer.
//
// State is "streaming" when the stream is connected and its memory has
// every row its writer had committed when the connection was made, of
// those the reader asked for (ConnectOptions.Backfill: the whole
// backfill; after a lost connection, the rows of the outage). Else why
// it is not: "archive-unreachable" (the archive cannot be read),
// "no-ticket" (the archive has no ticket of that name: no writer yet),
// "waiting" (the ticket is stale: the writer appears dead),
// "connecting", "reconnecting" (the connection was lost; both also
// while the rows from before the connection arrive), or "closed".
// Reason is the same in words, for a display or a log; "" while
// streaming.
type ConnectionState struct {
	State  string
	Reason string
}

// ConnectionState answers the link to the writer of a connected stream;
// nil for a stream this program writes.
func (s *Stream) ConnectionState() *ConnectionState {
	if s.feed == nil {
		return nil
	}
	return &ConnectionState{State: s.feed.stateText(), Reason: s.feed.reasonText()}
}

// ArchiveLocation is where the stream's files are: <archive>/streams/<name>
// in the archive the stream is in (the writer's archive, or the one a
// connected stream looks in). "" when unknown: a stream with no
// archive, or one connected by a Ticket given directly.
func (s *Stream) ArchiveLocation() string {
	if s.feed != nil {
		return s.feed.archiveLocation()
	}
	if s.root == "" {
		return ""
	}
	return strings.TrimSuffix(s.root, "/") + "/streams/" + s.Name
}

func (s *Stream) isClosed() bool {
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	return s.closed
}

// Close ends the stream: the goroutine stops, the open parquet file is
// finished with every committed row in it, the ticket is cleared, and
// the ring is freed.
//
// A connected stream: its feed stops, and the stream it writes in its
// output archive closes (the open file ends, the ticket goes). The
// writer's stream is not closed, also when this stream read its memory
// in place.
func (s *Stream) Close() error {
	if s.feed != nil {
		return s.feed.close()
	}
	s.pubMu.Lock()
	if s.closed {
		s.pubMu.Unlock()
		return nil
	}
	s.closed = true
	s.pubMu.Unlock()

	close(s.stopWork)
	s.workDone.Wait()
	s.ring.LogLines() // the goroutine that logs them has stopped

	s.io.Lock()
	s.mu.Lock()
	var err error
	if s.pw != nil {
		err = s.pw.stop() // the rows still owed, then the file is finished
		s.wrote(err)
		s.pw.abandon() // an archive that is failing: the pins go with the ring
	}
	var cats []*catalog
	for _, c := range s.catalogs {
		cats = append(cats, c)
	}
	s.mu.Unlock()
	s.io.Unlock()

	s.closingPass()
	close(s.passStop)

	// The catalog lists the last file before the stream goes, when it
	// can in a few seconds; the ticket must still be there for it.
	for _, c := range cats {
		c.finish(catalogCloseWait)
	}

	s.pubMu.Lock()
	s.unpublish()
	s.pubMu.Unlock()

	if !s.relay {
		s.proc.mu.Lock()
		delete(s.proc.streams, s.Name)
		s.proc.mu.Unlock()
	}
	s.ring.Close()
	s.ownMu.Lock()
	s.owner.release() // the next writer may start now
	s.owner = nil
	s.ownMu.Unlock()
	return err
}
