// Package opener keeps one separate Chrome window ready for a notification.
package opener

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/alxmyth/guildtap/internal/browser"
)

const (
	windowLabel    = "notification-test"
	commandTimeout = 5 * time.Second
)

// Options identifies the separate browser profile owned by this opener.
type Options struct {
	ChromePath string
	ProfileDir string
	DebugPort  int
}

// Event is best-effort diagnostic evidence. URL is always the exact accepted
// URL, without credentials, query parameters, or a fragment.
type Event struct {
	Type string
	URL  string
	At   time.Time
}

type chrome interface {
	Run(context.Context, browser.Sink) error
	OpenWindow(context.Context, string, string) (*browser.Window, error)
	Navigate(context.Context, *browser.Window, string) error
	BringToFront(context.Context, *browser.Window) error
	Close() error
	Exited() <-chan struct{}
	ExitErr() error
}

// Opener owns one warm browser window. A successful first Open fixes its URL
// for this process; later calls focus that same window without reloading it.
// A command failure makes the opener unhealthy because navigation may already
// have happened. Callers must not automatically retry that ambiguous action.
type Opener struct {
	browser chrome
	cancel  context.CancelFunc
	done    chan struct{}
	closed  chan struct{}
	runDone chan struct{}
	events  chan Event
	command chan struct{}
	once    sync.Once

	mu       sync.Mutex
	err      error
	closeErr error
	stopped  bool
	window   *browser.Window
	url      string
}

// New launches a separate Chrome and starts draining its events before it
// creates one idle about:blank window. The context owns the browser lifetime.
func New(ctx context.Context, options Options) (*Opener, error) {
	if options.ProfileDir == "" {
		return nil, errors.New("opener: a separate profile directory is required")
	}
	if options.DebugPort == 0 {
		options.DebugPort = 9224
	}
	if options.DebugPort < 1 || options.DebugPort > 65535 {
		return nil, errors.New("opener: debug port must be between 1 and 65535")
	}
	startup, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	b, err := browser.Launch(startup, browser.Options{
		ChromePath: options.ChromePath,
		ProfileDir: options.ProfileDir,
		DebugPort:  options.DebugPort,
	})
	if err != nil {
		return nil, fmt.Errorf("opener: launch: %w", err)
	}
	return newWithChrome(ctx, b)
}

func newWithChrome(ctx context.Context, b chrome) (*Opener, error) {
	lifetime, cancel := context.WithCancel(ctx)
	o := &Opener{
		browser: b, cancel: cancel, done: make(chan struct{}),
		closed: make(chan struct{}), runDone: make(chan struct{}),
		events: make(chan Event, 32), command: make(chan struct{}, 1),
	}
	go func() {
		err := b.Run(lifetime, o)
		close(o.runDone)
		if lifetime.Err() != nil {
			o.stop(nil)
		} else if err != nil {
			o.stop(fmt.Errorf("opener: browser event loop: %w", err))
		} else {
			o.stop(errors.New("opener: browser event loop ended"))
		}
	}()
	go func() {
		select {
		case <-b.Exited():
			o.stop(fmt.Errorf("opener: Chrome exited unexpectedly: %v", b.ExitErr()))
		case <-lifetime.Done():
			o.stop(nil)
		}
	}()
	err := o.invoke(ctx, "prepare window", func(call context.Context) error {
		w, err := b.OpenWindow(call, windowLabel, "about:blank")
		if err == nil {
			o.mu.Lock()
			o.window = w
			o.mu.Unlock()
		}
		return err
	})
	if err != nil {
		_ = o.Close()
		return nil, err
	}
	select {
	case <-o.done:
		_ = o.Close()
		return nil, o.unavailable()
	default:
		return o, nil
	}
}

// Open navigates the warmed window once, then raises it. Repeated calls for
// the same URL raise the window without sending another navigation command.
// Different URLs are rejected to preserve the page already open.
func (o *Opener) Open(ctx context.Context, raw string) error {
	if err := validateURL(raw); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case o.command <- struct{}{}:
		defer func() { <-o.command }()
	case <-o.done:
		return o.unavailable()
	case <-ctx.Done():
		return ctx.Err()
	}
	o.mu.Lock()
	if o.stopped {
		o.mu.Unlock()
		return o.unavailable()
	}
	if o.url != "" && o.url != raw {
		o.mu.Unlock()
		return errors.New("opener: a different URL is already assigned; keep the existing window and start a separate opener")
	}
	first := o.url == ""
	o.url = raw
	w := o.window
	o.mu.Unlock()
	if first {
		if err := o.invoke(ctx, "navigate", func(call context.Context) error {
			return o.browser.Navigate(call, w, raw)
		}); err != nil {
			return err
		}
	}
	return o.invoke(ctx, "focus", func(call context.Context) error {
		return o.browser.BringToFront(call, w)
	})
}

// Done closes when this opener stops or becomes unhealthy. Err distinguishes
// a fatal failure from an intentional Close or lifetime cancellation.
func (o *Opener) Done() <-chan struct{} { return o.done }

func (o *Opener) Err() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
}

// Events delivers bounded, best-effort request and main-frame navigation
// evidence. It never delays event draining when the consumer falls behind.
func (o *Opener) Events() <-chan Event { return o.events }

// Close shuts down only the Chrome instance this opener launched. Concurrent
// callers wait for the same cleanup and receive its result.
func (o *Opener) Close() error {
	o.stop(nil)
	<-o.closed
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closeErr
}

func (o *Opener) stop(err error) {
	o.once.Do(func() {
		o.mu.Lock()
		o.stopped, o.err = true, err
		o.mu.Unlock()
		close(o.done)
		o.cancel()
		go func() {
			err := o.browser.Close()
			<-o.runDone
			o.mu.Lock()
			o.closeErr = err
			o.mu.Unlock()
			close(o.events)
			close(o.closed)
		}()
	})
}

func (o *Opener) unavailable() error {
	if err := o.Err(); err != nil {
		return err
	}
	return errors.New("opener: closed")
}

func (o *Opener) invoke(ctx context.Context, operation string, call func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-o.done:
		return o.unavailable()
	default:
	}
	callCtx, cancel := context.WithTimeout(ctx, commandTimeout)
	finished := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-callCtx.Done():
			// The CDP writer may be blocked before it observes context
			// cancellation. Closing this browser also closes that socket.
			o.stop(fmt.Errorf("opener: %s outcome is uncertain: %w", operation, callCtx.Err()))
		case <-finished:
		}
	}()
	err := call(callCtx)
	close(finished)
	<-watcherDone
	cancel()
	if err != nil {
		err = fmt.Errorf("opener: %s failed; outcome may be uncertain: %w", operation, err)
		o.stop(err)
		return err
	}
	select {
	case <-o.done:
		return o.unavailable()
	default:
		return nil
	}
}

func validateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		strings.ContainsAny(raw, " \t\r\n\\") || strings.Contains(raw, "#") {
		return errors.New("opener: URL must be HTTPS without credentials, query parameters, a fragment, or whitespace")
	}
	return nil
}

func (o *Opener) emit(kind string, w *browser.Window, raw string) {
	o.mu.Lock()
	accepted := o.url
	stopped := o.stopped
	o.mu.Unlock()
	if stopped || w.Label != windowLabel || accepted == "" || raw != accepted {
		return
	}
	select {
	case o.events <- Event{Type: kind, URL: accepted, At: time.Now()}:
	default:
	}
}

func (o *Opener) WebSocketCreated(*browser.Window, string, string)               {}
func (o *Opener) WebSocketFrame(*browser.Window, string, int, []byte, time.Time) {}
func (o *Opener) WebSocketFrameSent(*browser.Window, string, int, []byte)        {}
func (o *Opener) WebSocketClosed(*browser.Window, string)                        {}
func (o *Opener) Navigated(w *browser.Window, raw string)                        { o.emit("navigated", w, raw) }
func (o *Opener) RequestSent(w *browser.Window, raw string)                      { o.emit("request-sent", w, raw) }
func (o *Opener) WindowLost(w *browser.Window) {
	if w.Label == windowLabel {
		o.stop(errors.New("opener: Chrome window was closed, discarded, or crashed; action state is uncertain"))
	}
}
