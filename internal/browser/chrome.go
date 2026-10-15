// Package browser launches and controls the Chrome instance that runs the
// Discord web client. It enables only the Network and Page CDP domains.
package browser

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
)

// Chrome is a launched browser and its CDP connection.
type Chrome struct {
	cmd     *exec.Cmd
	client  *cdp.Client
	exited  chan struct{} // closed when the process ends
	exitErr error         // valid after exited is closed

	mu      sync.Mutex
	windows map[string]*Window // by session ID
}

// checkProfileFree reports ErrProfileInUse when the profile's
// DevToolsActivePort names a port that still answers /json/version.
func checkProfileFree(ctx context.Context, profileDir string) error {
	b, err := os.ReadFile(filepath.Join(profileDir, "DevToolsActivePort"))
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

// Launch starts Chrome and connects to its debug port.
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
	base := fmt.Sprintf("http://127.0.0.1:%d", o.DebugPort)
	wsURL, err := waitForDebugger(ctx, base, c.exited)
	if err != nil {
		cmd.Process.Kill()
		return nil, err
	}
	client, err := cdp.Dial(ctx, wsURL)
	if err != nil {
		cmd.Process.Kill()
		return nil, err
	}
	c.client = client
	// Needed for Target.targetCrashed; detachedFromTarget arrives regardless.
	if err := client.Call(ctx, "", "Target.setDiscoverTargets", map[string]any{"discover": true}, nil); err != nil {
		c.Close()
		return nil, fmt.Errorf("browser: setDiscoverTargets: %w", err)
	}
	return c, nil
}

func waitForDebugger(ctx context.Context, base string, exited <-chan struct{}) (string, error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		if wsURL, err := cdp.BrowserWebSocketURL(ctx, base); err == nil {
			return wsURL, nil
		}
		select {
		case <-exited:
			return "", errors.New("browser: chrome exited before its debug port came up (is the profile already open in another Chrome?)")
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return "", errors.New("browser: debug port did not come up within 30s")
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

// Close disconnects and asks Chrome to quit, killing it after 10s. It
// returns immediately when Chrome has already exited.
func (c *Chrome) Close() error {
	if c.client != nil {
		c.client.Close()
	}
	select {
	case <-c.exited:
		return nil
	default:
	}
	if runtime.GOOS == "windows" {
		return c.cmd.Process.Kill()
	}
	_ = c.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-c.exited:
		return nil
	case <-time.After(10 * time.Second):
		return c.cmd.Process.Kill()
	}
}
