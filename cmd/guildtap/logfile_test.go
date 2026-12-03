package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

// openTestLog opens a log in a fresh directory and closes it when the test
// ends.
func openTestLog(t *testing.T, maxBytes int64) (*rotatingLog, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.log")
	l, err := openLog(path, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l, path
}

func writeLog(t *testing.T, l *rotatingLog, s string) {
	t.Helper()
	if n, err := l.Write([]byte(s)); err != nil || n != len(s) {
		t.Fatalf("Write(%q) = %d, %v", s, n, err)
	}
}

func assertContent(t *testing.T, path, want string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != want {
		t.Errorf("%s = %q, want %q", filepath.Base(path), b, want)
	}
}

func assertNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s exists (stat err = %v)", filepath.Base(path), err)
	}
}

func TestRotatingLogAppendsUnderCap(t *testing.T) {
	l, path := openTestLog(t, 10)
	assertMode(t, path, 0o600)
	writeLog(t, l, "12345")
	writeLog(t, l, "67890") // reaching the cap is not passing it
	assertContent(t, path, "1234567890")
	assertNotExist(t, path+".1")
}

func TestRotatingLogRotates(t *testing.T) {
	l, path := openTestLog(t, 4)
	writeLog(t, l, "aaaa")
	writeLog(t, l, "bb")
	assertContent(t, path+".1", "aaaa")
	assertContent(t, path, "bb")
	assertMode(t, path+".1", 0o600)
	assertMode(t, path, 0o600)

	// Only one rotated copy is kept.
	writeLog(t, l, "ccc")
	assertContent(t, path+".1", "bb")
	assertContent(t, path, "ccc")
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 2 {
		t.Errorf("log directory holds %v (err %v), want the log and one rotated copy", entries, err)
	}
}

func TestRotatingLogCountsExistingContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.log")
	if err := os.WriteFile(path, []byte("earlier\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// WriteFile's mode is narrowed by the umask; make sure others can read it.
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := openLog(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	assertMode(t, path, 0o600)
	writeLog(t, l, "now\n")
	assertContent(t, path+".1", "earlier\n")
	assertContent(t, path, "now\n")
	assertMode(t, path+".1", 0o600)
}

func TestRotatingLogOversizedWrite(t *testing.T) {
	l, path := openTestLog(t, 4)
	writeLog(t, l, "0123456789") // into an empty file: no rotation
	assertNotExist(t, path+".1")
	assertContent(t, path, "0123456789")

	writeLog(t, l, "ab")
	writeLog(t, l, "abcdefghij")
	assertContent(t, path+".1", "ab")
	assertContent(t, path, "abcdefghij")
}

// A failed rotation keeps every record and tries again a sixteenth of the cap
// later.
func TestRotatingLogFailedRotationKeepsRecords(t *testing.T) {
	l, path := openTestLog(t, 32)
	writeLog(t, l, strings.Repeat("a", 32))
	// rename cannot replace a directory with a file.
	if err := os.Mkdir(path+".1", 0o700); err != nil {
		t.Fatal(err)
	}
	writeLog(t, l, "b") // past the cap; next try once 34 bytes would be passed
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}
	writeLog(t, l, "c") // reaches 34
	assertNotExist(t, path+".1")
	writeLog(t, l, "dd")
	assertContent(t, path+".1", strings.Repeat("a", 32)+"bc")
	assertContent(t, path, "dd")
}

// A log removed while open is recreated at the next rotation.
func TestRotatingLogRecreatesRemovedLog(t *testing.T) {
	l, path := openTestLog(t, 4)
	writeLog(t, l, "aaaa")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeLog(t, l, "bb")
	assertNotExist(t, path+".1")
	assertContent(t, path, "bb")
	assertMode(t, path, 0o600)
}

// After a rotation's rename, a failed reopen leaves the file being written at
// path+".1" and path missing or a stray empty file. The retry must reopen
// path without renaming it over that copy.
func TestRotatingLogKeepsCopyAfterFailedReopen(t *testing.T) {
	for _, stray := range []bool{false, true} {
		t.Run(fmt.Sprintf("stray=%v", stray), func(t *testing.T) {
			l, path := openTestLog(t, 4)
			writeLog(t, l, "aaaa")
			if err := os.Rename(path, path+".1"); err != nil {
				t.Fatal(err)
			}
			if stray {
				if err := os.WriteFile(path, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			writeLog(t, l, "bb")
			assertContent(t, path+".1", "aaaa")
			assertContent(t, path, "bb")
		})
	}
}

func TestRotatingLogWriteAfterClose(t *testing.T) {
	l, path := openTestLog(t, 4)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Write after Close: err = %v, want %v", err, os.ErrClosed)
	}
	assertContent(t, path, "")
}

// Each record must land whole in one file, whichever writer rotates.
func TestRotatingLogConcurrentWrites(t *testing.T) {
	const maxBytes = 100
	l, path := openTestLog(t, maxBytes)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 25 { // about 18 rotations in all
				if _, err := fmt.Fprintf(l, "w%d-%05d\n", w, i); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	records := regexp.MustCompile(`^(w\d-\d{5}\n)+$`)
	for _, p := range []string{path, path + ".1"} {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) > maxBytes || !records.Match(b) {
			t.Errorf("%s holds %d bytes %q, want whole records within %d bytes", filepath.Base(p), len(b), b, maxBytes)
		}
	}
}
