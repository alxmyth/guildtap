// Package browser launches and controls the Chrome instance that runs the
// Discord web client. It enables only the Network and Page CDP domains.
package browser

import (
	"context"
	"errors"
	"fmt"
	"io"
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

	"github.com/alxmyth/guildtap/internal/cdp"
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

// launchArgs is the capture Chrome's flag set. Never add --enable-automation or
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

// checkProfileFree is a best-effort guard for profiles whose existing
// DevToolsActivePort names a live debugger. Chrome only writes this file with
// an automatically assigned debug port; fixed-port profile reuse is detected
// by Chrome handing off to its owner and exiting with status 0.
func checkProfileFree(ctx context.Context, profileDir string) error {
	b, err := os.ReadFile(filepath.Join(profileDir, portFileName))
	if err != nil {
		// Missing or unreadable: Chrome may still own the profile, which
		// its handoff then shows.
		return nil
	}
	line, _, _ := strings.Cut(strings.TrimSpace(string(b)), "\n")
	// Only a port number may go into the probe's URL: any other text could
	// make it contact another host.
	port, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || port < 1 || port > 65535 {
		return nil // not written by Chrome, so it says nothing
	}
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := cdp.BrowserWebSocketURL(probe, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(port))); err == nil {
		return fmt.Errorf("%w (debug port %d)", ErrProfileInUse, port)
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	announcement := newDebuggerAnnouncement(o.DebugPort)
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("browser: stderr pipe: %w", err)
	}
	cmd := exec.Command(o.ChromePath, launchArgs(o)...)
	cmd.Stderr = stderrW
	if err := cmd.Start(); err != nil {
		stderrR.Close()
		stderrW.Close()
		return nil, fmt.Errorf("%w: %s: %w", ErrStart, o.ChromePath, err)
	}
	stderrW.Close()
	stderrDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(announcement, stderrR)
		close(stderrDone)
	}()
	c := &Chrome{cmd: cmd, exited: make(chan struct{}), windows: map[string]*Window{}}
	go func() {
		c.exitErr = cmd.Wait()
		// Descendants may inherit stderr. Close our reader when the launched
		// child exits rather than waiting for those descendants to close it.
		stderrR.Close()
		<-stderrDone
		close(c.exited)
	}()
	fail := func(err error) (*Chrome, error) {
		_ = cmd.Process.Kill()
		<-c.exited
		return nil, err
	}
	wsURL, err := c.waitForDebugger(ctx, announcement)
	if err != nil {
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

func (c *Chrome) startupExit() error {
	select {
	case <-c.exited:
		if c.exitErr == nil {
			return fmt.Errorf("%w: chrome exited with status 0 before debugger startup completed", ErrProfileInUse)
		}
		return fmt.Errorf("browser: chrome exited before debugger startup completed: %w", c.exitErr)
	default:
		return nil
	}
}

func (c *Chrome) waitForDebugger(ctx context.Context, announcement *debuggerAnnouncement) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var endpoint debuggerEndpoint
	select {
	case endpoint = <-announcement.ready:
		if endpoint.err != nil {
			return "", endpoint.err
		}
	case <-c.exited:
		return "", c.startupExit()
	case <-ctx.Done():
		return "", fmt.Errorf("browser: waiting for debugger announcement: %w", ctx.Err())
	}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := c.startupExit(); err != nil {
			return "", err
		}
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		wsURL, err := cdp.BrowserWebSocketURL(probe, endpoint.base)
		cancel()
		if err == nil {
			if wsURL != endpoint.wsURL {
				return "", errors.New("browser: debugger endpoint does not match launched Chrome announcement")
			}
			if err := c.startupExit(); err != nil {
				return "", err
			}
			return wsURL, nil
		}
		select {
		case <-c.exited:
			return "", c.startupExit()
		case <-ctx.Done():
			return "", fmt.Errorf("browser: waiting for debugger endpoint: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Exited is closed when the Chrome process ends.
func (c *Chrome) Exited() <-chan struct{} { return c.exited }

// ExitErr returns how the Chrome process ended, as exec.Cmd.Wait reports it:
// nil for exit status 0, and also while Chrome still runs.
func (c *Chrome) ExitErr() error {
	select {
	case <-c.exited:
		return c.exitErr
	default:
		return nil
	}
}

// ExitStatus describes how Chrome exited, for messages: ExitErr is nil for
// exit status 0, which would otherwise print as "<nil>".
func (c *Chrome) ExitStatus() string {
	if err := c.ExitErr(); err != nil {
		return err.Error()
	}
	return "exit status 0"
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
