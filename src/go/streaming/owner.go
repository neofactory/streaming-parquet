package streaming

// One writer per stream: the ownership check a stream makes before it
// is published or writes a file.
//
// The decisions and their messages are the stream core's (sp.h, THE
// OWNERSHIP DECISION), the same for every host language. This file
// makes the lock file call and reads the ticket.
//
// The lock lives on local disk: under a directory root, else under the
// default local dir, the same place a Python writer on this server uses, so
// a Python writer and a Go writer of one stream refuse each other.

import (
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"syscall"
)

// ownership is the held lock. The operating system releases it when
// the process ends.
type ownership struct {
	path string
	f    *os.File
}

// note writes a new lock record: a reader with an output archive takes
// the lock before it knows the run of the stream.
func (o *ownership) note(record []byte) {
	if o != nil && o.f != nil {
		o.f.Truncate(0)
		o.f.WriteAt(record, 0)
	}
}

func (o *ownership) release() {
	if o != nil && o.f != nil {
		o.f.Close() // closing the descriptor drops the lock
		o.f = nil
	}
}

// copyLockDir is the local directory the lock of a reader's output
// archive is under. A directory archive holds its own lock. For a
// bucket it is not the directory of lockDir: the stream's first writer,
// when it is on this machine, has its lock there.
func copyLockDir(archive string) string {
	root := strings.TrimPrefix(archive, "file://")
	if !strings.Contains(root, "://") {
		return root
	}
	bucket, _, _ := parseS3Root(archive)
	return filepath.Join(lockDir(""), "copies", bucket)
}

// lockDir is the local directory lock files live under.
func lockDir(archive string) string {
	root := strings.TrimPrefix(archive, "file://")
	if archive != "" && !strings.Contains(root, "://") {
		return root
	}
	name := "unknown"
	if u, err := user.Current(); err == nil {
		name = u.Username
	}
	return filepath.Join("/var/tmp", "streaming-parquet", name)
}

// claim owns the stream name, or returns an error that names who does.
// archive and tickets are the stream's: "" and nil for a stream with no
// archive.
// who names the caller in a refusal; dir is the local directory the
// lock file is under.
func (t *process) claim(who, dir, name, run, archive string, tickets ticketArchive) (*ownership, error) {
	path := filepath.Join(dir, "streams", filepath.FromSlash(name), "writer.lock")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("%s: the lock file's directory: %w", who, err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("%s: the lock file: %w", who, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		holder := make([]byte, 4096)
		n, _ := f.ReadAt(holder, 0)
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.New(lockRefusal(who, path, holder[:n]))
		}
		return nil, fmt.Errorf("%s: the lock on %s: %w", who, path, err)
	}
	host := localIP()
	f.Truncate(0)
	f.WriteAt(lockRecord(os.Getpid(), host, t.feeds.port, run), 0)
	owned := &ownership{path: path, f: f}
	if tickets == nil {
		return owned, nil
	}
	ticket, err := tickets.get(name)
	if err != nil {
		// an unreachable archive at start never delays the stream: this
		// server's lock still holds
		t.log.Warn(ownershipUnread(name, archive, err))
		return owned, nil
	}
	decision, message := ownershipDecision(who, name, archive, ticket, host)
	switch decision {
	case ownRefused:
		owned.release()
		return nil, errors.New(message)
	case ownTakeOver:
		t.log.Warn(message)
	}
	return owned, nil
}
