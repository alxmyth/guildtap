package main

import (
	"errors"
	"io/fs"
	"os"
	"sync"
)

// logMaxBytes caps each log file run writes, so a log and its one rotated
// copy take at most about twice this on disk.
const logMaxBytes = 64 << 20

// rotatingLog is an owner-only log file that, before a write would take it
// past maxBytes, moves itself to path+".1", replacing the previous copy, and
// starts afresh; see Write for a rotation that fails. launchd never rotates the files
// it sends output to, and the events log grows with every message, so run
// bounds its own logs.
type rotatingLog struct {
	path     string
	maxBytes int64

	mu   sync.Mutex
	f    *os.File
	size int64
	// retryAt, after a failed rotation, is the size a write must pass before
	// rotation is tried again.
	retryAt int64
	closed  bool
}

// openLog opens path for appending, creating it if missing.
func openLog(path string, maxBytes int64) (*rotatingLog, error) {
	l := &rotatingLog{path: path, maxBytes: maxBytes}
	if err := l.open(); err != nil {
		return nil, err
	}
	return l, nil
}

// open opens l.path and records its size, which counts toward the cap.
// O_CREATE keeps an existing file's mode, so Chmod tightens one left by an
// earlier version. On failure l is unchanged.
func (l *rotatingLog) open() error {
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err == nil {
		err = f.Chmod(0o600)
	}
	if err != nil {
		f.Close()
		return err
	}
	l.f, l.size = f, info.Size()
	return nil
}

// Write appends p, first rotating when the file is not empty and p would take
// it past maxBytes. A p larger than maxBytes thus lands alone in a fresh file
// instead of rotating without end.
//
// A failed rotation never drops p: losing audit records is worse than passing
// the cap. p goes to the current file, and rotation is tried again, silently,
// once another sixteenth of the cap has been written.
func (l *rotatingLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, os.ErrClosed
	}
	if l.size > 0 && l.size+int64(len(p)) > max(l.maxBytes, l.retryAt) {
		if l.rotate() == nil {
			l.retryAt = 0
		} else {
			l.retryAt = l.size + l.maxBytes/16
		}
	}
	n, err := l.f.Write(p)
	l.size += int64(n)
	return n, err
}

// rotate renames the open file to path+".1" and opens a fresh path; on failure
// the current file stays open.
func (l *rotatingLog) rotate() error {
	cur, err := l.f.Stat()
	if err != nil {
		return err
	}
	// Rename path only while it is the file being written. After a rotation
	// whose reopen failed, that file is already path+".1", and path is
	// missing or a stray the failed open created; renaming a stray would
	// replace the copy still being written. A path removed or replaced by
	// hand likewise needs only the reopen.
	if onDisk, err := os.Stat(l.path); err == nil && os.SameFile(onDisk, cur) {
		if err := os.Rename(l.path, l.path+".1"); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	old := l.f
	if err := l.open(); err != nil {
		return err
	}
	// Every record is already written, so a Close error loses nothing.
	_ = old.Close()
	return nil
}

// Close closes the file; later Writes fail.
func (l *rotatingLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.f.Close()
}
