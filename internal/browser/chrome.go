// Package browser launches and controls the Chrome instance that runs the
// Discord web client. It enables only the Network and Page CDP domains.
package browser

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"discord-watch/internal/cdp"
)

// Options configures Launch.
type Options struct {
	ChromePath string // empty = DefaultChromePath()
	ProfileDir string
	DebugPort  int
}

// DefaultChromePath is the usual Chrome location for this OS.
func DefaultChromePath() string {
	switch runtime.GOOS {
	case "darwin":
		return "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
	case "windows":
		return `C:\Program Files\Google\Chrome\Application\chrome.exe`
	default:
		return "google-chrome"
	}
}

// launchArgs is the3 flag set. Never add --enable-automation or
// --headless: both self-identify the browser as automated. No startup URL:
// every window is created explicitly, so no stray blank window appears.
func launchArgs(o Options) []string {
	return []string{
		fmt.Sprintf("--remote-debugging-port=%d", o.DebugPort),
		"--user-data-dir=" + o.ProfileDir,
		"--disable-background-timer-throttling",
		"--disable-renderer-backgrounding",
		"--disable-backgrounding-occluded-windows",
		"--disable-features=IntensiveWakeUpThrottling,CalculateNativeWinOcclusion",
		"--disable-session-crashed-bubble",
		"--hide-crash-restore-bubble",
		"--no-first-run",
		"--no-default-browser-check",
		"--no-startup-window",
	}
}

var (
	// ErrStart means the Chrome binary could not be executed (bad path,
	// permissions). Callers should treat it as fatal, not retry.
	ErrStart = errors.New("browser: chrome failed to start")
	// ErrProfileInUse means another Chrome already owns the profile. A
	// second Chrome launched on the same profile hands its arguments to the
	// first and exits 0, which would otherwise look like an instant crash.
	ErrProfileInUse = errors.New("browser: profile is in use by another Chrome")
	// ErrPortInUse means something already listens on the debug port, so
	// connecting to it could attach to a browser this process did not start.
	ErrPortInUse = errors.New("browser: debug port is already in use")
)

// killTimeout is how long Close waits after SIGTERM before killing Chrome.
// A variable so tests can shorten it.
var killTimeout = 10 * time.Second

// Chrome is a launched browser and its CDP connection.
type Chrome struct {
	cmd     *exec.Cmd
	client  *cdp.Client
	exited  chan struct{} // closed when the process ends
	exitErr error         // valid after exited is closed

	mu      sync.Mutex
	windows map[string]*Window // by session ID
}

const portFileName = "DevToolsActivePort"

// checkProfileFree reports ErrProfileInUse when the profile's
// DevToolsActivePort names a port that still answers /json/version.
func checkProfileFree(ctx context.Context, profileDir string) error {
	b, err := os.ReadFile(filepath.Join(profileDir, portFileName))
	if err != nil {
		return nil // no file: no running Chrome on this profile
	}
	port, _, _ := strings.Cut(strings.TrimSpace(string(b)), "\n")
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := cdp.BrowserWebSocketURL(probe, "http://127.0.0.1:"+strings.TrimSpace(port)); err == nil {
		return fmt.Errorf("%w (debug port %s)", ErrProfileInUse, strings.TrimSpace(port))
	}
	return nil // stale file from an earlier run
}

// checkPortFree reports ErrPortInUse when anything accepts connections on
// the debug port.
func checkPortFree(port int) error {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		return nil
	}
	conn.Close()
	return fmt.Errorf("%w (port %d)", ErrPortInUse, port)
}

// Launch starts Chrome and connects to its debug port. It refuses to start
// when the profile or the port is already taken, and checks after start that
// the browser answering on the port is the one it launched.
func Launch(ctx context.Context, o Options) (*Chrome, error) {
	if o.ChromePath == "" {
		o.ChromePath = DefaultChromePath()
	}
	if err := os.MkdirAll(o.ProfileDir, 0o700); err != nil {
		return nil, fmt.Errorf("browser: profile dir: %w", err)
	}
	if err := checkProfileFree(ctx, o.ProfileDir); err != nil {
		return nil, err
	}
	if err := checkPortFree(o.DebugPort); err != nil {
		return nil, err
	}
	// Any DevToolsActivePort still here is stale (checkProfileFree found
	// nothing answering on it). Removing it means the file read after start
	// can only have been written by the Chrome launched below. If the probe
	// merely timed out on a slow live Chrome, removal fails safe: our Chrome
	// hands off to it and exits 0, which Launch reports as ErrProfileInUse.
	if err := os.Remove(filepath.Join(o.ProfileDir, portFileName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("browser: remove stale %s: %w", portFileName, err)
	}
	cmd := exec.Command(o.ChromePath, launchArgs(o)...)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrStart, o.ChromePath, err)
	}
	c := &Chrome{cmd: cmd, exited: make(chan struct{}), windows: map[string]*Window{}}
	go func() {
		c.exitErr = cmd.Wait()
		close(c.exited)
	}()
	fail := func(err error) (*Chrome, error) {
		_ = cmd.Process.Kill()
		<-c.exited
		return nil, err
	}
	wsURL, err := c.waitForDebugger(ctx, fmt.Sprintf("http://127.0.0.1:%d", o.DebugPort))
	if err != nil {
		return fail(err)
	}
	if err := c.verifyPortFile(ctx, o.ProfileDir, o.DebugPort); err != nil {
		return fail(err)
	}
	client, err := cdp.Dial(ctx, wsURL)
	if err != nil {
		return fail(err)
	}
	c.client = client
	// Needed for Target.targetCrashed; detachedFromTarget arrives regardless.
	if err := client.Call(ctx, "", "Target.setDiscoverTargets", map[string]any{"discover": true}, nil); err != nil {
		c.Close()
		return nil, fmt.Errorf("browser: setDiscoverTargets: %w", err)
	}
	return c, nil
}

func (c *Chrome) waitForDebugger(ctx context.Context, base string) (string, error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		wsURL, err := cdp.BrowserWebSocketURL(probe, base)
		cancel()
		if err == nil {
			return wsURL, nil
		}
		select {
		case <-c.exited:
			if c.exitErr == nil {
				// Exit status 0 is how a second Chrome hands its arguments
				// to one already running on the profile.
				return "", fmt.Errorf("%w: chrome exited with status 0 before its debug port came up", ErrProfileInUse)
			}
			return "", fmt.Errorf("browser: chrome exited before its debug port came up: %v", c.exitErr)
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return "", errors.New("browser: debug port did not come up within 30s")
		}
	}
}

// verifyPortFile waits for the profile's DevToolsActivePort and checks that
// it names port, proving the debugger on port belongs to the Chrome running
// this profile rather than to some other process.
func (c *Chrome) verifyPortFile(ctx context.Context, profileDir string, port int) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(profileDir, portFileName))
		if err == nil {
			first, _, _ := strings.Cut(strings.TrimSpace(string(b)), "\n")
			first = strings.TrimSpace(first)
			if first == strconv.Itoa(port) {
				return nil
			}
			// An empty file is one Chrome has created but not yet written.
			if first != "" {
				return fmt.Errorf("browser: %s names port %q, want %d: the debugger on that port is not this Chrome", portFileName, first, port)
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("browser: chrome did not write %s within 5s", portFileName)
		}
		select {
		case <-c.exited:
			return fmt.Errorf("browser: chrome exited before writing %s: %v", portFileName, c.exitErr)
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Exited is closed when the Chrome process ends; ExitErr then says how.
func (c *Chrome) Exited() <-chan struct{} { return c.exited }

func (c *Chrome) ExitErr() error {
	select {
	case <-c.exited:
		return c.exitErr
	default:
		return nil
	}
}

// Close disconnects and asks Chrome to quit, killing it after killTimeout.
// It returns once the process has exited, immediately when it already has.
func (c *Chrome) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	select {
	case <-c.exited:
		return nil
	default:
	}
	if runtime.GOOS != "windows" {
		_ = c.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-c.exited:
			return nil
		case <-time.After(killTimeout):
		}
	}
	if err := c.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	<-c.exited
	return nil
}
