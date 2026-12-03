package opener

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/internal/browser"
)

type fakeChrome struct {
	mu        sync.Mutex
	started   chan struct{}
	exited    chan struct{}
	closed    chan struct{}
	event     chan func(browser.Sink)
	closeOnce sync.Once
	openURL   string
	navigated []string
	focuses   int
	openErr   error
	closeErr  error
	navigate  func(context.Context) error
}

func newFakeChrome() *fakeChrome {
	return &fakeChrome{
		started: make(chan struct{}), exited: make(chan struct{}),
		closed: make(chan struct{}), event: make(chan func(browser.Sink)),
	}
}

func (f *fakeChrome) Run(ctx context.Context, sink browser.Sink) error {
	close(f.started)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.closed:
			return errors.New("browser disconnected")
		case event := <-f.event:
			event(sink)
		}
	}
}

func (f *fakeChrome) OpenWindow(ctx context.Context, label, raw string) (*browser.Window, error) {
	select {
	case <-f.started:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	f.mu.Lock()
	f.openURL = raw
	f.mu.Unlock()
	if f.openErr != nil {
		return nil, f.openErr
	}
	return &browser.Window{Label: label, TargetID: "test-target"}, nil
}

func (f *fakeChrome) Navigate(ctx context.Context, _ *browser.Window, raw string) error {
	f.mu.Lock()
	f.navigated = append(f.navigated, raw)
	f.mu.Unlock()
	if f.navigate != nil {
		return f.navigate(ctx)
	}
	return nil
}

func (f *fakeChrome) BringToFront(context.Context, *browser.Window) error {
	f.mu.Lock()
	f.focuses++
	f.mu.Unlock()
	return nil
}

func (f *fakeChrome) Close() error {
	f.closeOnce.Do(func() {
		close(f.closed)
		close(f.exited)
	})
	return f.closeErr
}

func (f *fakeChrome) Exited() <-chan struct{} { return f.exited }

// ExitStatus is a clean exit's, as when the user quits Chrome.
func (f *fakeChrome) ExitStatus() string { return "exit status 0" }

func makeOpener(t *testing.T, f *fakeChrome) *Opener {
	t.Helper()
	o, err := newWithChrome(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

func wait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for browser lifecycle")
	}
}

func TestWarmWindowAndDuplicateFocus(t *testing.T) {
	f := newFakeChrome()
	o := makeOpener(t, f)
	if f.openURL != "about:blank" {
		t.Fatalf("startup loaded %q instead of an idle page", f.openURL)
	}
	for range 2 {
		if err := o.Open(context.Background(), "https://example.com/"); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.navigated) != 1 || f.focuses != 2 {
		t.Fatalf("navigation commands = %v, focus commands = %d", f.navigated, f.focuses)
	}
	if err := o.Open(context.Background(), "https://other.example/"); err == nil {
		t.Fatal("different URL replaced the existing window")
	}
	if len(f.navigated) != 1 || f.focuses != 2 || o.Err() != nil {
		t.Fatal("rejected different URL changed browser state")
	}
}

func TestRejectUnsafeURLsBeforeBrowserCommands(t *testing.T) {
	f := newFakeChrome()
	o := makeOpener(t, f)
	for _, raw := range []string{
		"", "http://example.com/", "https://user:secret@example.com/",
		"https://example.com/?token=secret", "https://example.com/?",
		"https://example.com/#secret", "https://example.com/#",
		"https://example.com/with space", "https://example.com/\\bad",
		"https:///no-host", "javascript:alert(1)", " https://example.com/",
	} {
		if err := o.Open(context.Background(), raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	if len(f.navigated) != 0 || f.focuses != 0 || o.Err() != nil {
		t.Fatal("invalid input changed browser state")
	}
}

func TestCanceledBlockedCommandClosesOwnBrowser(t *testing.T) {
	f := newFakeChrome()
	entered := make(chan struct{})
	f.navigate = func(context.Context) error {
		close(entered)
		// Reproduce a CDP write that cannot observe context cancellation.
		<-f.closed
		return errors.New("socket closed")
	}
	o := makeOpener(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- o.Open(ctx, "https://example.com/") }()
	wait(t, entered)
	cancel()
	wait(t, o.Done())
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("canceled navigation returned success")
		}
	case <-time.After(time.Second):
		t.Fatal("closing browser did not unblock navigation")
	}
	if o.Err() == nil || !strings.Contains(o.Err().Error(), "uncertain") {
		t.Fatalf("fatal uncertainty not recorded: %v", o.Err())
	}
	if err := o.Open(context.Background(), "https://example.com/"); err == nil {
		t.Fatal("unhealthy opener allowed automatic retry")
	}
}

func TestCanceledWaitingCallerDoesNotStopActiveCommand(t *testing.T) {
	f := newFakeChrome()
	entered, release := make(chan struct{}), make(chan struct{})
	f.navigate = func(context.Context) error {
		close(entered)
		<-release
		return nil
	}
	o := makeOpener(t, f)
	first := make(chan error, 1)
	go func() { first <- o.Open(context.Background(), "https://example.com/") }()
	wait(t, entered)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := o.Open(ctx, "https://example.com/"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting caller got %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if o.Err() != nil || len(f.navigated) != 1 {
		t.Fatal("waiting caller damaged active navigation")
	}
}

func TestWindowLossIsFatal(t *testing.T) {
	f := newFakeChrome()
	o := makeOpener(t, f)
	f.event <- func(sink browser.Sink) {
		sink.WindowLost(&browser.Window{Label: windowLabel})
	}
	wait(t, o.Done())
	if o.Err() == nil {
		t.Fatal("lost window did not mark opener unhealthy")
	}
	if err := o.Open(context.Background(), "https://example.com/"); err == nil {
		t.Fatal("lost window was reused")
	}
}

// Chrome quitting on its own, even cleanly, stops the opener with an error
// that says how it exited.
func TestChromeExitIsFatal(t *testing.T) {
	f := newFakeChrome()
	o := makeOpener(t, f)
	f.closeOnce.Do(func() { close(f.exited) })
	wait(t, o.Done())
	if o.Err() == nil || !strings.Contains(o.Err().Error(), "Chrome exited unexpectedly: exit status 0") {
		t.Fatalf("Chrome exit: err = %v, want its exit status", o.Err())
	}
}

func TestLifetimeCancellationCleansUp(t *testing.T) {
	f := newFakeChrome()
	ctx, cancel := context.WithCancel(context.Background())
	o, err := newWithChrome(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	wait(t, o.Done())
	if err := o.Close(); err != nil || o.Err() != nil {
		t.Fatalf("intentional cancellation reported fatal: %v / %v", err, o.Err())
	}
	wait(t, f.closed)
}

func TestWindowSetupFailureCleansUp(t *testing.T) {
	f := newFakeChrome()
	f.openErr = errors.New("could not attach window")
	if _, err := newWithChrome(context.Background(), f); err == nil {
		t.Fatal("setup failure returned a usable opener")
	}
	wait(t, f.closed)
}

func TestDiagnosticsOnlyAcceptedURLAndNeverBlock(t *testing.T) {
	f := newFakeChrome()
	o := makeOpener(t, f)
	const accepted = "https://example.com/"
	if err := o.Open(context.Background(), accepted); err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	f.event <- func(sink browser.Sink) {
		w := &browser.Window{Label: windowLabel}
		sink.RequestSent(w, "https://unknown.example/?token=secret")
		sink.Navigated(w, accepted+"?token=secret")
		sink.RequestSent(w, accepted)
		sink.Navigated(w, accepted)
		close(finished)
	}
	wait(t, finished)
	for _, want := range []string{"request-sent", "navigated"} {
		select {
		case event := <-o.Events():
			if event.Type != want || event.URL != accepted || event.At.IsZero() {
				t.Fatalf("unexpected diagnostic: %+v", event)
			}
		default:
			t.Fatal("missing navigation diagnostic")
		}
	}
	finished = make(chan struct{})
	f.event <- func(sink browser.Sink) {
		for range 1000 {
			sink.RequestSent(&browser.Window{Label: windowLabel}, accepted)
		}
		close(finished)
	}
	wait(t, finished)
	if len(o.events) != cap(o.events) {
		t.Fatalf("diagnostics should have reached their bound: %d", len(o.events))
	}
}

func TestCloseReturnsCleanupError(t *testing.T) {
	f := newFakeChrome()
	f.closeErr = errors.New("shutdown failure")
	o := makeOpener(t, f)
	if err := o.Close(); !errors.Is(err, f.closeErr) {
		t.Fatalf("Close returned %v", err)
	}
	if err := o.Close(); !errors.Is(err, f.closeErr) {
		t.Fatalf("repeated Close returned %v", err)
	}
}
