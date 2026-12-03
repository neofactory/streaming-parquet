// Package streaming is the Go host of streaming-parquet: live streams
// and their parquet files in one system, over the ring (the rows in
// memory) and the checkpoint format (the files). It works with the
// Python package: the same tickets at <archive>/tickets/<name>.json, the
// same Arrow Flight requests, the same files.
//
// Two calls, and no server role:
//
//	s, _ := streaming.CreateStream("press/fieldbus", schema,
//	        streaming.StreamOptions{Archive: "/data/streams"})
//	x, _ := s.Column("x")
//	row, _ := s.MutableRow(0)
//	row.SetF64(x, 1.0)
//	s.Commit()
//
//	a, _ := streaming.Connect("probe/voltages",
//	        streaming.ConnectOptions{Archive: "/data/streams"})
//	newest, ok := a.NewestRow()
//
// A process that creates a stream serves it over Flight on a port the
// system gives it, and the stream's ticket in the archive names that
// port. A reader finds the ticket and pulls the rows into memory of its
// own. Which side a process is on is decided for each stream, not for
// the process.
package streaming

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/neofactory/streaming-parquet/src/go/pqc"
)

// process holds what the streams of one process share: the Flight
// face, the logger, and the streams and readers it has. A program has
// one, made at its first call (theProcess). A test makes more than
// one, to be two writers in one test process.
type process struct {
	log    *slog.Logger
	flight *flightFace
	archive  string // the archive of a call that names none; "" = the environment's

	mu      sync.Mutex
	streams map[string]*Stream
	readers map[*Attached]struct{}
	archives  map[string]ticketArchive // the ticket archive of each archive used
	sinks   map[string]pqc.Sink    // where the files of each archive used go
}

// processConfig is what newProcess takes.
type processConfig struct {
	Archive      string
	FlightAddr string
	Logger     *slog.Logger
}

func newProcess(cfg processConfig) (*process, error) {
	f, err := newFlightFace(cfg.FlightAddr)
	if err != nil {
		return nil, err
	}
	t := &process{flight: f, log: cfg.Logger, archive: cfg.Archive,
		streams: map[string]*Stream{}, readers: map[*Attached]struct{}{},
		archives: map[string]ticketArchive{}, sinks: map[string]pqc.Sink{}}
	if t.log == nil {
		t.log = slog.New(slog.NewTextHandler(os.Stderr,
			&slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	log := t.log
	pqc.SetWarn(func(text string) { log.Warn(text) })
	return t, nil
}

// resolve answers the archive of a call: the one it names, else the
// process's, else $STREAMING_PARQUET_ARCHIVE; and where that archive's
// tickets are. "" and nil when there is none.
func (t *process) resolve(archive string) (string, ticketArchive, error) {
	if archive == "" {
		archive = t.archive
	}
	if archive == "" {
		archive = os.Getenv("STREAMING_PARQUET_ARCHIVE")
	}
	if archive == "" {
		return "", nil, nil
	}
	if _, prefix, ok := parseS3Root(archive); ok && prefix != "" {
		return "", nil, fmt.Errorf("archive %q: an archive is a whole bucket; %q is "+
			"a prefix inside it. Give the bucket alone; the layout "+
			"streams/<name>/ and tickets/<name>.json is its contents",
			archive, strings.TrimSuffix(prefix, "/"))
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if tickets, ok := t.archives[archive]; ok {
		return archive, tickets, nil
	}
	tickets, err := newTicketArchive(archive)
	if err != nil {
		return "", nil, err
	}
	t.archives[archive] = tickets
	return archive, tickets, nil
}

// localDir is the default local dir: the local directory a bucket archive is
// written through (the Python DEFAULT_LOCK_DIR).
func localDir() string { return lockDir("") }

// places answers where a stream's files go: the first copy, and the
// archive it is uploaded to (nil when the first copy is the archive).
//
//	a directory archive            written straight into; the local dir is not used
//	a bucket archive, a local dir      the first copy in the local dir, uploaded to the bucket
//	a bucket archive, no local dir     the bucket is the first copy
//	no archive                     the local dir is the only copy
func (t *process) places(archive, localDir string, noLocalDir bool, name string) (first, remote pqc.Sink, err error) {
	local := func() (pqc.Sink, error) {
		if localDir == "" {
			localDir = localDir()
		}
		ds, err := pqc.NewDirSink(localDir)
		if err != nil {
			return nil, fmt.Errorf("stream %s: the local dir %s: %w", name, localDir, err)
		}
		return ds, nil
	}
	if archive == "" {
		if noLocalDir {
			return nil, nil, fmt.Errorf("stream %s has no archive and no localDir: "+
				"nowhere to write parquet", name)
		}
		first, err = local()
		return first, nil, err
	}
	root, err := t.files(archive)
	if err != nil {
		return nil, nil, err
	}
	if _, _, bucket := parseS3Root(archive); !bucket || noLocalDir {
		return root, nil, nil
	}
	first, err = local()
	return first, root, err
}

// files answers where the files of an archive go: the archive itself, a
// directory or a bucket. The archive is one resolve answered.
func (t *process) files(archive string) (pqc.Sink, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if sink, ok := t.sinks[archive]; ok {
		return sink, nil
	}
	var sink pqc.Sink
	if bucket, _, ok := parseS3Root(archive); ok {
		cfg, err := config.LoadDefaultConfig(context.Background())
		if err != nil {
			return nil, fmt.Errorf("archive %s: %w", archive, err)
		}
		sink = pqc.NewS3Sink(s3.NewFromConfig(cfg), bucket, "")
	} else if dir := strings.TrimPrefix(archive, "file://"); !strings.Contains(dir, "://") {
		ds, err := pqc.NewDirSink(dir)
		if err != nil {
			return nil, fmt.Errorf("archive %s: %w", archive, err)
		}
		sink = ds
	} else {
		return nil, fmt.Errorf("archive %q: files go to a directory, a "+
			"file:// path or s3://bucket", archive)
	}
	t.sinks[archive] = sink
	return sink, nil
}

// ListStreams names every stream with a ticket in the archive (a listed
// name may be the ticket of a writer that died).
func (t *process) ListStreams(archive string) ([]string, error) {
	root, tickets, err := t.resolve(archive)
	if err != nil {
		return nil, err
	}
	if tickets == nil {
		return nil, fmt.Errorf("ListStreams: no archive: name one, or set " +
			"$STREAMING_PARQUET_ARCHIVE")
	}
	names, err := tickets.list()
	if err != nil {
		return nil, fmt.Errorf("ListStreams: the archive %s: %w", root, err)
	}
	return names, nil
}

// FlightPort is the process's Flight port (tests dial it directly).
func (t *process) FlightPort() int { return t.flight.port }

// Close closes every reader and every stream, and the Flight face.
func (t *process) Close() error {
	t.mu.Lock()
	streams := make([]*Stream, 0, len(t.streams))
	for _, s := range t.streams {
		streams = append(streams, s)
	}
	readers := make([]*Attached, 0, len(t.readers))
	for a := range t.readers {
		readers = append(readers, a)
	}
	t.mu.Unlock()
	var first error
	for _, a := range readers {
		if err := a.Close(); err != nil && first == nil {
			first = err
		}
	}
	for _, s := range streams {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	t.flight.shutdown()
	return first
}

// ---- the program's one process ---------------------------------------------

var (
	theMu      sync.Mutex
	theProcess *process // made at the first call that needs it
	theLogger  *slog.Logger
	theFlight  string
)

// SetLogger says where the library's log lines go. With none set,
// warnings and errors go to standard error, as text. An ERROR is a
// fault that loses or delays data, a WARN a condition someone should
// look at, INFO a milestone (a file is finished, the catalog is
// published). Call it before the first stream or reader: it is refused
// after.
func SetLogger(l *slog.Logger) error {
	theMu.Lock()
	defer theMu.Unlock()
	if theProcess != nil {
		return fmt.Errorf("SetLogger: this process already has a stream or " +
			"a reader, and they log to the logger set before them; call " +
			"SetLogger first")
	}
	theLogger = l
	return nil
}

// SetFlightAddress sets the address the process serves its streams on,
// for a process that readers find by a fixed port (":8815"). With none
// set the system gives a free port, and each ticket names it. Call it
// before the first stream or reader: it is refused after.
func SetFlightAddress(addr string) error {
	theMu.Lock()
	defer theMu.Unlock()
	if theProcess != nil {
		return fmt.Errorf("SetFlightAddress(%q): this process already "+
			"serves Flight on port %d; call SetFlightAddress first", addr,
			theProcess.flight.port)
	}
	theFlight = addr
	return nil
}

func ours() (*process, error) {
	theMu.Lock()
	defer theMu.Unlock()
	if theProcess == nil {
		t, err := newProcess(processConfig{FlightAddr: theFlight, Logger: theLogger})
		if err != nil {
			return nil, err
		}
		theProcess = t
	}
	return theProcess, nil
}

// CreateStream creates a stream this process writes. One writer for
// each stream name in an archive: the error names the writer that has it.
func CreateStream(name string, schema *arrow.Schema, o StreamOptions) (*Stream, error) {
	t, err := ours()
	if err != nil {
		return nil, err
	}
	return t.CreateStream(name, schema, o)
}

// Connect opens a reader of a stream: one this process writes, read in
// place, or one another process writes, found by its ticket in the
// archive and pulled over Flight. A reader that starts before its writer
// waits for it; a name whose folder does not exist in the archive is an
// error at once.
func Connect(name string, o ConnectOptions) (*Attached, error) {
	t, err := ours()
	if err != nil {
		return nil, err
	}
	return t.Connect(name, o)
}

// ListStreams names every stream with a ticket in the archive ("" =
// $STREAMING_PARQUET_ARCHIVE). A listed name may be the ticket of a
// writer that died.
func ListStreams(archive string) ([]string, error) {
	t, err := ours()
	if err != nil {
		return nil, err
	}
	return t.ListStreams(archive)
}

// Close closes every stream and every reader of this process, and
// stops serving Flight. A call after it starts again.
func Close() error {
	theMu.Lock()
	t := theProcess
	theProcess = nil
	theMu.Unlock()
	if t == nil {
		return nil
	}
	return t.Close()
}
