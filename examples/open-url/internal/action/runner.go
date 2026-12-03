// Package action runs a single, explicitly configured browser action from live
// messages. It never follows a URL selected by a message sender.
package action

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/alxmyth/guildtap/event"
)

// Options fixes the trusted message source, the destination and the limits.
type Options struct {
	GuildID   string
	ChannelID string
	AuthorIDs []string
	URL       string
	MaxAge    time.Duration
	Cooldown  time.Duration
	Timeout   time.Duration
	QueueSize int
	DryRun    bool
	Now       func() time.Time
}

// Handler performs the action on the approved URL. It must honor its context.
// It returns ErrNotReady only when it has had no side effect; any other error
// is treated as one that may have followed navigation.
type Handler func(context.Context, string) error

// Status is the outcome of a submitted message.
type Status string

const (
	StatusAccepted  Status = "accepted"
	StatusRejected  Status = "rejected"
	StatusDuplicate Status = "duplicate"
	StatusOverflow  Status = "overflow"
	StatusStale     Status = "stale"
	StatusDryRun    Status = "dry_run"
	StatusCompleted Status = "completed"
	StatusUncertain Status = "uncertain"
)

// Result reports an admission decision or the outcome of accepted work.
type Result struct {
	MessageID      string
	Status         Status
	Reason         string
	QueueDelay     time.Duration
	CommandLatency time.Duration
	TotalLatency   time.Duration
}

// ErrResultsOverflow stops the runner when its consumer stops draining results.
// Submit never blocks capture to deliver an outcome.
var ErrResultsOverflow = errors.New("action result buffer is full")

// ErrNotReady is returned by a Handler that refused before any side effect.
var ErrNotReady = errors.New("action is not ready")

const futureTolerance = 2 * time.Second

type job struct {
	messageID  string
	createdAt  time.Time
	receivedAt time.Time
}

// Runner admits matching messages and runs at most one action at a time.
type Runner struct {
	options Options
	handler Handler
	authors map[string]struct{}
	queue   chan job
	results chan Result

	mu          sync.Mutex
	started     bool
	stopped     bool
	pending     map[string]struct{}
	recent      map[string]time.Time
	recentOrder []string
	active      bool
	nextAllowed time.Time
}

// New validates options. A nil handler is allowed only for a dry run.
func New(options Options, handler Handler) (*Runner, error) {
	if options.GuildID == "" || options.ChannelID == "" {
		return nil, errors.New("action requires a guild and channel")
	}
	if len(options.AuthorIDs) == 0 {
		return nil, errors.New("action requires at least one trusted author")
	}
	canonical, err := cleanURL(options.URL)
	if err != nil {
		return nil, fmt.Errorf("action URL: %w", err)
	}
	options.URL = canonical
	if options.MaxAge <= 0 || options.Timeout <= 0 || options.Cooldown < 0 || options.QueueSize < 1 {
		return nil, errors.New("action requires positive max age, timeout and queue size, and a nonnegative cooldown")
	}
	if handler == nil && !options.DryRun {
		return nil, errors.New("action requires a handler")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	authors := make(map[string]struct{}, len(options.AuthorIDs))
	for _, id := range options.AuthorIDs {
		if id == "" {
			return nil, errors.New("action author IDs must not be empty")
		}
		authors[id] = struct{}{}
	}
	options.AuthorIDs = nil
	return &Runner{
		options: options, handler: handler, authors: authors,
		queue: make(chan job, options.QueueSize), results: make(chan Result, options.QueueSize+1),
		pending: make(map[string]struct{}), recent: make(map[string]time.Time),
	}, nil
}

// Submit validates and snapshots only the values needed by the worker. An
// accepted result means queued, not navigated. Rejections are returned directly;
// accepted work receives one asynchronous result from Results.
func (r *Runner) Submit(message event.Message, receivedAt time.Time) Result {
	result := Result{MessageID: message.MessageID, Status: StatusRejected}
	now := r.options.Now()
	switch {
	case message.MessageID == "":
		result.Reason = "missing message ID"
	case message.Guild.ID != r.options.GuildID || message.Channel.ID != r.options.ChannelID:
		result.Reason = "untrusted source"
	case message.Replayed:
		result.Reason = "replayed message"
	case message.CreatedAt.IsZero() || receivedAt.IsZero():
		result.Reason = "missing timestamp"
	case receivedAt.After(now.Add(futureTolerance)):
		result.Reason = "receipt timestamp is in the future"
	default:
		if _, ok := r.authors[message.Author.ID]; !ok {
			result.Reason = "untrusted author"
		} else if status, reason := r.freshness(message.CreatedAt, now); status != "" {
			result.Status, result.Reason = status, reason
		} else {
			for _, link := range message.Links {
				canonical, err := cleanURL(link)
				if err == nil && canonical == r.options.URL {
					return r.admit(job{message.MessageID, message.CreatedAt, receivedAt}, now)
				}
			}
			result.Reason = "approved URL is absent"
		}
	}
	return result
}

func (r *Runner) admit(item job, now time.Time) Result {
	result := Result{MessageID: item.messageID}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		result.Status, result.Reason = StatusRejected, "runner stopped"
		return result
	}
	r.expireRecent(now)
	_, pending := r.pending[item.messageID]
	_, recent := r.recent[item.messageID]
	if pending || recent || r.active || now.Before(r.nextAllowed) {
		result.Status, result.Reason = StatusDuplicate, "message or URL is already reserved"
		return result
	}
	if len(r.pending)+len(r.recent) >= max(1024, r.options.QueueSize+1) {
		result.Status, result.Reason = StatusOverflow, "deduplication capacity is full"
		return result
	}
	r.pending[item.messageID] = struct{}{}
	select {
	case r.queue <- item:
		result.Status = StatusAccepted
	default:
		delete(r.pending, item.messageID)
		result.Status, result.Reason = StatusOverflow, "action queue is full"
	}
	return result
}

// Results delivers the outcome of each accepted message and closes after Run.
func (r *Runner) Results() <-chan Result { return r.results }

// Run is single-use. Handlers must honor their context to release the execution
// slot. A timeout reports an uncertain outcome and does not start a replacement.
// Cancellation returns promptly even if that one handler ignores its context;
// its goroutine can then remain alive until it returns or the process exits.
func (r *Runner) Run(ctx context.Context) error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return errors.New("action runner can only run once")
	}
	r.started = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.stopped = true
		r.mu.Unlock()
		close(r.results)
	}()
	for {
		select {
		case <-ctx.Done():
			return r.shutdown(ctx.Err())
		case item := <-r.queue:
			if ctx.Err() != nil {
				if err := r.publish(r.result(item, StatusRejected, "runner stopped before execution", r.options.Now(), time.Time{})); err != nil {
					return err
				}
				return r.shutdown(ctx.Err())
			}
			if err := r.execute(ctx, item); err != nil {
				return r.shutdown(err)
			}
		}
	}
}

func (r *Runner) execute(ctx context.Context, item job) error {
	startedAt := r.options.Now()
	if status, reason := r.freshness(item.createdAt, startedAt); status != "" {
		r.finish(item, startedAt, false)
		return r.publish(r.result(item, status, reason, startedAt, time.Time{}))
	}
	r.mu.Lock()
	if startedAt.Before(r.nextAllowed) {
		r.mu.Unlock()
		r.finish(item, startedAt, false)
		return r.publish(r.result(item, StatusDuplicate, "URL is already reserved", startedAt, time.Time{}))
	}
	r.active = true
	r.mu.Unlock()
	if r.options.DryRun {
		finishedAt := r.options.Now()
		r.finish(item, finishedAt, true)
		return r.publish(r.result(item, StatusDryRun, "", finishedAt, startedAt))
	}
	commandCtx, cancel := context.WithTimeout(ctx, r.options.Timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var commandErr error
		defer func() {
			if recover() != nil {
				// The panic value is dropped: it can hold private text.
				commandErr = errors.New("action handler panicked")
			}
			done <- commandErr
		}()
		commandErr = r.handler(commandCtx, r.options.URL)
	}()
	select {
	case err := <-done:
		finishedAt := r.options.Now()
		if errors.Is(err, ErrNotReady) {
			r.finish(item, finishedAt, false)
			return r.publish(r.result(item, StatusRejected, "source is not ready", finishedAt, startedAt))
		}
		r.finish(item, finishedAt, true)
		status, reason := StatusCompleted, ""
		if err != nil || commandCtx.Err() != nil {
			status, reason = StatusUncertain, "handler failed or was canceled; navigation may have occurred"
		}
		return r.publish(r.result(item, status, reason, finishedAt, startedAt))
	case <-commandCtx.Done():
		if err := r.publish(r.result(item, StatusUncertain, "handler deadline or cancellation; navigation may have occurred", r.options.Now(), startedAt)); err != nil {
			return err
		}
		select {
		case <-done:
			r.finish(item, r.options.Now(), true)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *Runner) freshness(createdAt, now time.Time) (Status, string) {
	if createdAt.After(now.Add(futureTolerance)) {
		return StatusRejected, "message timestamp is in the future"
	}
	if now.Sub(createdAt) > r.options.MaxAge {
		return StatusStale, "message exceeded maximum age"
	}
	return "", ""
}

func (r *Runner) finish(item job, now time.Time, startCooldown bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.pending, item.messageID)
	r.expireRecent(now)
	// Admission reserves capacity, so unexpired IDs never need eviction.
	r.recent[item.messageID] = now.Add(r.options.MaxAge + futureTolerance)
	r.recentOrder = append(r.recentOrder, item.messageID)
	r.active = false
	if startCooldown {
		r.nextAllowed = now.Add(r.options.Cooldown)
	}
}

func (r *Runner) expireRecent(now time.Time) {
	for len(r.recentOrder) > 0 {
		id := r.recentOrder[0]
		if now.Before(r.recent[id]) {
			break
		}
		delete(r.recent, id)
		r.recentOrder = r.recentOrder[1:]
	}
}

func (r *Runner) result(item job, status Status, reason string, at, startedAt time.Time) Result {
	result := Result{MessageID: item.messageID, Status: status, Reason: reason, TotalLatency: nonnegative(at.Sub(item.receivedAt))}
	if !startedAt.IsZero() {
		result.QueueDelay = nonnegative(startedAt.Sub(item.receivedAt))
		result.CommandLatency = nonnegative(at.Sub(startedAt))
	} else {
		result.QueueDelay = result.TotalLatency
	}
	return result
}

func (r *Runner) publish(result Result) error {
	select {
	case r.results <- result:
		return nil
	default:
		return fmt.Errorf("%w: message %s", ErrResultsOverflow, result.MessageID)
	}
}

func (r *Runner) shutdown(cause error) error {
	// Stop admission before draining so concurrent Submit cannot add new work.
	r.mu.Lock()
	r.stopped = true
	r.mu.Unlock()
	for {
		select {
		case item := <-r.queue:
			if err := r.publish(r.result(item, StatusRejected, "runner stopped before execution", r.options.Now(), time.Time{})); err != nil {
				return err
			}
		default:
			return cause
		}
	}
}

func nonnegative(duration time.Duration) time.Duration {
	if duration < 0 {
		return 0
	}
	return duration
}

func cleanURL(raw string) (string, error) {
	for _, char := range raw {
		if unicode.IsSpace(char) || unicode.IsControl(char) || char == '\\' {
			return "", errors.New("requires a clean HTTPS URL")
		}
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.Hostname() == "" || parsed.Opaque != "" || parsed.User != nil || parsed.Port() != "" || strings.HasSuffix(parsed.Host, ":") || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(raw, "#") {
		return "", errors.New("requires HTTPS with no credentials, port, query or fragment")
	}
	parsed.Scheme = "https"
	parsed.Host = strings.ToLower(parsed.Host)
	if parsed.Path == "" {
		parsed.Path = "/"
	}
	return parsed.String(), nil
}
