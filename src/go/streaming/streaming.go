// Package streaming is the Go host of streaming-parquet: live streams
// and their parquet files in one system, over the ring (the rows in
// memory) and the checkpoint format (the files). It works with the
// Python package: the same tickets at <archive>/tickets/<name>.json, the
// same live feed, the same files.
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
//	r, _ := streaming.Connect("probe/voltages",
//	        streaming.ConnectOptions{InputArchive: "/data/streams"})
//	newest, ok := r.NewestRow()
//
// Both calls answer a Stream, with the same read calls. A stream gets
// its rows from one source: this program's writes (CreateStream), or
// its writer (Connect); the write calls are an error on a connected
// stream.
//
// A process that creates a stream serves its newest rows on a port the
// system gives it (the live feed), and the stream's ticket in the
// archive names that port. A connected stream finds the ticket,
// connects, and is sent the rows into memory of its own; in the
// process that writes the stream it reads
// the writer's memory in place. Which side a process is on is decided
// for each stream, not for the process.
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

// process holds what the streams of one process share: the live
// feed's face, the logger, and the streams it writes and the feeds of its
// connected streams. A program has
// one, made at its first call (theProcess). A test makes more than
// one, to be two writers in one test process.
type process struct {
	log     *slog.Logger
	feeds   *feedFace
	archive string // the archive of a call that names none; "" = the environment's

	mu      sync.Mutex
	streams map[string]*Stream
	readers map[*feed]struct{}
	// the readers with an output archive, by name: each writes its
	// stream there, and the live feed serves one stream of a name
	relays   map[string]*feed
	archives map[string]ticketArchive // the ticket archive of each archive used
	sinks    map[string]pqc.Sink      // where the files of each archive used go
}

// processConfig is what newProcess takes.
type processConfig struct {
	Archive  string
	FeedAddr string
	Logger   *slog.Logger
}

func newProcess(cfg processConfig) (*process, error) {
	t := &process{log: cfg.Logger, archive: cfg.Archive,
		streams: map[string]*Stream{}, readers: map[*feed]struct{}{},
		relays:   map[string]*feed{},
		archives: map[string]ticketArchive{}, sinks: map[string]pqc.Sink{}}
	if t.log == nil {
		t.log = slog.New(slog.NewTextHandler(os.Stderr,
			&slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	f, err := newFeedFace(cfg.FeedAddr, t.log)
	if err != nil {
		return nil, err
	}
	t.feeds = f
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

// places answers where a stream's files go: where the writer writes,
// and the archive that is copied to (nil when the writer writes straight
// to the archive, or the stream has none).
//
//	a local dir and an archive   written in the local dir, copied to the archive
//	an archive, no local dir     written straight to the archive
//	a local dir, no archive      the local dir is the only copy
func (t *process) places(archive, localDir string, name string) (first, archiveSink pqc.Sink, err error) {
	if archive == "" && localDir == "" {
		return nil, nil, fmt.Errorf("stream %s has no archive and no local dir: "+
			"nowhere to write parquet", name)
	}
	if archive != "" {
		if archiveSink, err = t.files(archive); err != nil {
			return nil, nil, err
		}
	}
	if localDir == "" {
		return archiveSink, nil, nil
	}
	ds, err := pqc.NewDirSink(localDir)
	if err != nil {
		return nil, nil, fmt.Errorf("stream %s: the local dir %s: %w", name, localDir, err)
	}
	return ds, archiveSink, nil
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

// FeedPort is the port of the process's live feed (tests dial it
// directly).
func (t *process) FeedPort() int { return t.feeds.port }

// Close closes every reader and every stream, and the live feed's face.
func (t *process) Close() error {
	t.mu.Lock()
	streams := make([]*Stream, 0, len(t.streams))
	for _, s := range t.streams {
		streams = append(streams, s)
	}
	readers := make([]*feed, 0, len(t.readers))
	for a := range t.readers {
		readers = append(readers, a)
	}
	t.mu.Unlock()
	var first error
	for _, a := range readers {
		if err := a.close(); err != nil && first == nil {
			first = err
		}
	}
	for _, s := range streams {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	t.feeds.shutdown()
	return first
}

// ---- the program's one process ---------------------------------------------

var (
	theMu      sync.Mutex
	theProcess *process // made at the first call that needs it
	theLogger  *slog.Logger
	theFeed    string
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

// SetFeedAddress sets the address the process serves its streams'
// live feed on, for a process that readers find by a fixed port
// (":8815"). With none set the system gives a free port, and each
// ticket names it. Call it before the first stream or reader: it is
// refused after.
func SetFeedAddress(addr string) error {
	theMu.Lock()
	defer theMu.Unlock()
	if theProcess != nil {
		return fmt.Errorf("SetFeedAddress(%q): this process already "+
			"serves the live feed on port %d; call SetFeedAddress first", addr,
			theProcess.feeds.port)
	}
	theFeed = addr
	return nil
}

func ours() (*process, error) {
	theMu.Lock()
	defer theMu.Unlock()
	if theProcess == nil {
		t, err := newProcess(processConfig{FeedAddr: theFeed, Logger: theLogger})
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

// Connect answers a stream to read: a Stream, as CreateStream answers,
// with the same read calls; its write calls are an error. A stream this
// process writes is read in place, in the writer's memory. A stream
// another process writes is found by its ticket in the archive and
// sent by the writer's live feed. A stream connected before its writer starts waits
// for it (ConnectionState says so); a name whose folder does not exist
// in the archive is an error at once.
func Connect(name string, o ConnectOptions) (*Stream, error) {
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
// stops serving the live feed. A call after it starts again.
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
