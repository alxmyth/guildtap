package action

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/event"
)

type testClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *testClock) advance(duration time.Duration) {
	c.mu.Lock()
	c.at = c.at.Add(duration)
	c.mu.Unlock()
}

func fixture() (Options, *testClock) {
	clock := &testClock{at: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)}
	return Options{
		GuildID: "owned-guild", ChannelID: "owned-channel", AuthorIDs: []string{"trusted-author"},
		URL: "https://example.com/", MaxAge: time.Minute, Cooldown: time.Second,
		Timeout: time.Second, QueueSize: 2, Now: clock.now,
	}, clock
}

func message(clock *testClock, id string) event.Message {
	return event.Message{
		MessageID: id, CreatedAt: clock.now(),
		Guild: event.Ref{ID: "owned-guild"}, Channel: event.Ref{ID: "owned-channel"},
		Author: event.Author{ID: "trusted-author"}, Links: []string{"https://example.com/"},
	}
}

func mustNew(t *testing.T, options Options, handler Handler) *Runner {
	t.Helper()
	runner, err := New(options, handler)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func start(t *testing.T, runner *Runner) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(cancel)
	return cancel, done
}

func nextResult(t *testing.T, runner *Runner) Result {
	t.Helper()
	select {
	case result, ok := <-runner.Results():
		if !ok {
			t.Fatal("results closed before expected outcome")
		}
		return result
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for action result")
		return Result{}
	}
}

func stopped(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Second):
		t.Fatal("Run failed to stop promptly")
		return nil
	}
}

func TestAdmissionBoundaries(t *testing.T) {
	tests := []struct {
		name   string
		change func(*event.Message, *time.Time)
		status Status
	}{
		{"guild", func(m *event.Message, _ *time.Time) { m.Guild.ID = "other-guild" }, "rejected"},
		{"channel", func(m *event.Message, _ *time.Time) { m.Channel.ID = "other-channel" }, "rejected"},
		{"author", func(m *event.Message, _ *time.Time) { m.Author.ID = "another-member" }, "rejected"},
		{"replay", func(m *event.Message, _ *time.Time) { m.Replayed = true }, "rejected"},
		{"missing ID", func(m *event.Message, _ *time.Time) { m.MessageID = "" }, "rejected"},
		{"missing creation", func(m *event.Message, _ *time.Time) { m.CreatedAt = time.Time{} }, "rejected"},
		{"missing receipt", func(_ *event.Message, at *time.Time) { *at = time.Time{} }, "rejected"},
		{"old", func(m *event.Message, _ *time.Time) { m.CreatedAt = m.CreatedAt.Add(-time.Minute - time.Nanosecond) }, "stale"},
		{"future creation", func(m *event.Message, _ *time.Time) {
			m.CreatedAt = m.CreatedAt.Add(futureTolerance + time.Nanosecond)
		}, "rejected"},
		{"future receipt", func(_ *event.Message, at *time.Time) { *at = at.Add(futureTolerance + time.Nanosecond) }, "rejected"},
		{"missing URL", func(m *event.Message, _ *time.Time) { m.Links = nil }, "rejected"},
		{"first URL untrusted", func(m *event.Message, _ *time.Time) {
			m.Links = []string{"https://evil.example/", "https://example.com/"}
		}, "accepted"},
		{"normalization", func(m *event.Message, _ *time.Time) { m.Links = []string{"HTTPS://EXAMPLE.COM"} }, "accepted"},
		{"clock tolerance", func(m *event.Message, _ *time.Time) { m.CreatedAt = m.CreatedAt.Add(futureTolerance) }, "accepted"},
		{"freshness boundary", func(m *event.Message, _ *time.Time) { m.CreatedAt = m.CreatedAt.Add(-time.Minute) }, "accepted"},
	}
	for _, candidate := range []string{
		"http://example.com/", "https://example.com.evil.example/", "https://example.com@evil.example/",
		"https://name@example.com/", "https://example.com:443/", "https://example.com:/",
		"https://example.com/?next=evil", "https://example.com/?", "https://example.com/#fragment",
		"https://example.com/#", " https://example.com/", "https://example.com/other",
	} {
		link := candidate
		tests = append(tests, struct {
			name   string
			change func(*event.Message, *time.Time)
			status Status
		}{link, func(m *event.Message, _ *time.Time) { m.Links = []string{link} }, "rejected"})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options, clock := fixture()
			runner := mustNew(t, options, func(context.Context, string) error { return nil })
			input, receivedAt := message(clock, "message"), clock.now()
			test.change(&input, &receivedAt)
			if got := runner.Submit(input, receivedAt); got.Status != test.status {
				t.Fatalf("Submit = %+v, want status %s", got, test.status)
			}
		})
	}
}

func TestInvalidConfiguration(t *testing.T) {
	for _, change := range []func(*Options){
		func(o *Options) { o.GuildID = "" },
		func(o *Options) { o.ChannelID = "" },
		func(o *Options) { o.AuthorIDs = nil },
		func(o *Options) { o.AuthorIDs = []string{""} },
		func(o *Options) { o.URL = "http://example.com/" },
		func(o *Options) { o.URL = "https://example.com/?token=secret" },
		func(o *Options) { o.MaxAge = 0 },
		func(o *Options) { o.Cooldown = -time.Second },
		func(o *Options) { o.Timeout = 0 },
		func(o *Options) { o.QueueSize = 0 },
	} {
		options, _ := fixture()
		change(&options)
		if _, err := New(options, func(context.Context, string) error { return nil }); err == nil {
			t.Fatalf("accepted invalid options %+v", options)
		}
	}
	options, _ := fixture()
	if _, err := New(options, nil); err == nil {
		t.Fatal("accepted missing handler")
	}
	options.DryRun = true
	if _, err := New(options, nil); err != nil {
		t.Fatalf("dry run needs no handler: %v", err)
	}
}

func TestQueueRejectionDoesNotReserveMessage(t *testing.T) {
	options, clock := fixture()
	options.QueueSize, options.Cooldown, options.DryRun = 1, 0, true
	runner := mustNew(t, options, nil)
	if got := runner.Submit(message(clock, "first"), clock.now()); got.Status != "accepted" {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "retry"), clock.now()); got.Status != "overflow" {
		t.Fatal(got)
	}
	cancel, done := start(t, runner)
	if got := nextResult(t, runner); got.Status != "dry_run" {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "retry"), clock.now()); got.Status != "accepted" {
		t.Fatalf("queue rejection retained reservation: %+v", got)
	}
	if got := nextResult(t, runner); got.Status != "dry_run" {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "first"), clock.now()); got.Status != "duplicate" {
		t.Fatal(got)
	}
	cancel()
	if err := stopped(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestQueuedMessagesRecheckFreshnessAndCooldown(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		options, clock := fixture()
		var calls atomic.Int32
		runner := mustNew(t, options, func(context.Context, string) error { calls.Add(1); return nil })
		runner.Submit(message(clock, "queued"), clock.now())
		clock.advance(options.MaxAge + time.Nanosecond)
		cancel, done := start(t, runner)
		if got := nextResult(t, runner); got.Status != "stale" || calls.Load() != 0 {
			t.Fatalf("outcome %+v, calls %d", got, calls.Load())
		}
		cancel()
		stopped(t, done)
	})
	t.Run("cooldown", func(t *testing.T) {
		options, clock := fixture()
		var calls atomic.Int32
		runner := mustNew(t, options, func(_ context.Context, target string) error {
			if target != "https://example.com/" {
				t.Errorf("unexpected target %q", target)
			}
			calls.Add(1)
			return nil
		})
		for _, id := range []string{"first", "queued"} {
			if got := runner.Submit(message(clock, id), clock.now()); got.Status != "accepted" {
				t.Fatal(got)
			}
		}
		cancel, done := start(t, runner)
		if got := nextResult(t, runner); got.Status != "completed" {
			t.Fatal(got)
		}
		if got := nextResult(t, runner); got.Status != "duplicate" || calls.Load() != 1 {
			t.Fatalf("outcome %+v, calls %d", got, calls.Load())
		}
		if got := runner.Submit(message(clock, "later"), clock.now()); got.Status != "duplicate" {
			t.Fatal(got)
		}
		clock.advance(options.Cooldown)
		if got := runner.Submit(message(clock, "later"), clock.now()); got.Status != "accepted" {
			t.Fatal(got)
		}
		if got := nextResult(t, runner); got.Status != "completed" || calls.Load() != 2 {
			t.Fatal(got)
		}
		cancel()
		stopped(t, done)
	})
}

func TestErrorIsUncertainAndSuppressed(t *testing.T) {
	options, clock := fixture()
	runner := mustNew(t, options, func(context.Context, string) error { return errors.New("private URL or session details") })
	runner.Submit(message(clock, "first"), clock.now())
	cancel, done := start(t, runner)
	if got := nextResult(t, runner); got.Status != "uncertain" || got.Reason == "private URL or session details" {
		t.Fatal(got)
	}
	for _, id := range []string{"first", "same-url-new-id"} {
		if got := runner.Submit(message(clock, id), clock.now()); got.Status != "duplicate" {
			t.Fatal(got)
		}
	}
	cancel()
	stopped(t, done)
}

func TestNotReadyIsRejectedWithoutCooldown(t *testing.T) {
	options, clock := fixture()
	var calls atomic.Int32
	runner := mustNew(t, options, func(context.Context, string) error {
		if calls.Add(1) == 1 {
			return ErrNotReady
		}
		return nil
	})
	runner.Submit(message(clock, "first"), clock.now())
	cancel, done := start(t, runner)
	if got := nextResult(t, runner); got.Status != StatusRejected {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "first"), clock.now()); got.Status != StatusDuplicate {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "second"), clock.now()); got.Status != StatusAccepted {
		t.Fatalf("refusal started the cooldown: %+v", got)
	}
	if got := nextResult(t, runner); got.Status != StatusCompleted {
		t.Fatal(got)
	}
	cancel()
	stopped(t, done)
}

func TestHandlerPanicIsUncertainAndSuppressed(t *testing.T) {
	options, clock := fixture()
	var calls atomic.Int32
	runner := mustNew(t, options, func(context.Context, string) error {
		calls.Add(1)
		panic("private URL or session details")
	})
	runner.Submit(message(clock, "first"), clock.now())
	cancel, done := start(t, runner)
	if got := nextResult(t, runner); got.Status != "uncertain" || got.Reason == "private URL or session details" {
		t.Fatal(got)
	}
	if got := runner.Submit(message(clock, "first"), clock.now()); got.Status != "duplicate" || calls.Load() != 1 {
		t.Fatalf("panic retried: %+v, calls %d", got, calls.Load())
	}
	cancel()
	stopped(t, done)
}

func TestHungHandlerDoesNotReleaseSlotAndCancellationStopsRun(t *testing.T) {
	options, clock := fixture()
	options.Timeout, options.MaxAge = time.Millisecond, 2*time.Hour
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	runner := mustNew(t, options, func(context.Context, string) error {
		calls.Add(1)
		close(entered)
		<-release
		return nil
	})
	runner.Submit(message(clock, "first"), clock.now())
	cancel, done := start(t, runner)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	if got := nextResult(t, runner); got.Status != "uncertain" {
		t.Fatal(got)
	}
	clock.advance(time.Hour)
	if got := runner.Submit(message(clock, "second"), clock.now()); got.Status != "duplicate" || calls.Load() != 1 {
		t.Fatalf("active reservation expired: %+v, calls %d", got, calls.Load())
	}
	cancel()
	if err := stopped(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if got := runner.Submit(message(clock, "after-stop"), clock.now()); got.Status != "rejected" {
		t.Fatal(got)
	}
	if _, ok := <-runner.Results(); ok {
		t.Fatal("unexpected second outcome")
	}
	if err := runner.Run(context.Background()); err == nil {
		t.Fatal("runner allowed a replacement worker")
	}
}

func TestResultBackpressureFailsExplicitly(t *testing.T) {
	options, clock := fixture()
	options.QueueSize, options.DryRun = 1, true
	runner := mustNew(t, options, nil)
	// Model outcomes that the consumer has stopped reading.
	for range cap(runner.results) {
		if err := runner.publish(Result{Status: "completed"}); err != nil {
			t.Fatal(err)
		}
	}
	runner.Submit(message(clock, "overflows-result-buffer"), clock.now())
	_, done := start(t, runner)
	if err := stopped(t, done); !errors.Is(err, ErrResultsOverflow) {
		t.Fatalf("Run error = %v", err)
	}
	if got := runner.Submit(message(clock, "after-error"), clock.now()); got.Status != "rejected" {
		t.Fatal(got)
	}
}

func TestDeduplicationCapacityAndExpiry(t *testing.T) {
	options, clock := fixture()
	options.QueueSize, options.Cooldown, options.DryRun = 1, 0, true
	runner := mustNew(t, options, nil)
	cancel, done := start(t, runner)
	for index := range 1024 {
		if got := runner.Submit(message(clock, fmt.Sprint(index)), clock.now()); got.Status != "accepted" {
			t.Fatalf("admission %d: %+v", index, got)
		}
		nextResult(t, runner)
	}
	if got := runner.Submit(message(clock, "new"), clock.now()); got.Status != "overflow" {
		t.Fatalf("deduplication memory was not bounded: %+v", got)
	}
	if got := runner.Submit(message(clock, "0"), clock.now()); got.Status != "duplicate" {
		t.Fatalf("unexpired message was evicted: %+v", got)
	}
	clock.advance(options.MaxAge + futureTolerance)
	if got := runner.Submit(message(clock, "new"), clock.now()); got.Status != "accepted" {
		t.Fatalf("expired reservations retained: %+v", got)
	}
	nextResult(t, runner)
	cancel()
	stopped(t, done)
}

func TestTimingsUseLocalReceipt(t *testing.T) {
	options, clock := fixture()
	runner := mustNew(t, options, func(_ context.Context, target string) error {
		if target != "https://example.com/" {
			t.Errorf("message mutation changed target to %q", target)
		}
		clock.advance(7 * time.Millisecond)
		return nil
	})
	input, receivedAt := message(clock, "message"), clock.now()
	input.CreatedAt = input.CreatedAt.Add(time.Second)
	runner.Submit(input, receivedAt)
	input.Links[0] = "https://evil.example/"
	clock.advance(3 * time.Millisecond)
	cancel, done := start(t, runner)
	got := nextResult(t, runner)
	if got.QueueDelay != 3*time.Millisecond || got.CommandLatency != 7*time.Millisecond || got.TotalLatency != 10*time.Millisecond {
		t.Fatalf("timings = %+v", got)
	}
	cancel()
	stopped(t, done)
}
