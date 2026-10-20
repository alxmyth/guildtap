package main

import (
	"os"
	"sync"
)

// logMaxBytes caps each log file run writes, so a log and its one rotated
// copy take at most about twice this on disk.
const logMaxBytes = 64 << 20

// rotatingLog is an owner-only log file that, before a write would take it
// past maxBytes, moves itself to path+".1", replacing the previous copy, and
// starts afresh. launchd never rotates the files it sends output to, and the
// events log grows with every message, so run bounds its own logs.
type rotatingLog struct {
	path     string
	maxBytes int64

	mu     sync.Mutex
	f      *os.File // nil after a failed rotation, until a Write reopens path
	size   int64
	closed bool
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
// earlier version.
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
func (l *rotatingLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, os.ErrClosed
	}
	if l.f == nil {
		if err := l.open(); err != nil {
			return 0, err
		}
	}
	if l.size > 0 && l.size+int64(len(p)) > l.maxBytes {
		if err := l.rotate(); err != nil {
			return 0, err
		}
	}
	n, err := l.f.Write(p)
	l.size += int64(n)
	return n, err
}

// rotate replaces path+".1" with the current file and opens a fresh one. On
// failure it leaves l.f nil, so the next Write reopens path and tries again
// rather than the log staying broken until a restart.
func (l *rotatingLog) rotate() error {
	err := l.f.Close()
	l.f = nil
	if err != nil {
		return err
	}
	if err := os.Rename(l.path, l.path+".1"); err != nil {
		return err
	}
	return l.open()
}

// Close closes the file; later Writes fail.
func (l *rotatingLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}
