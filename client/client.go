// Package client consumes the Guildtap event stream. A delivered event is
// a receipt, not an acknowledgement that an application action has completed.
package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/alxmyth/guildtap/event"
)

// Schema is the only wire schema version this client accepts; any other is
// an ErrProtocol.
const Schema = event.Schema

// The wire types are aliases of package event's, so a consumer needs to
// import only this package.
type (
	Message    = event.Message
	Ref        = event.Ref
	Author     = event.Author
	Field      = event.Field
	Embed      = event.Embed
	Link       = event.Link
	Attachment = event.Attachment
	Mentions   = event.Mentions
	Referenced = event.Referenced
	Reason     = event.Reason
	Status     = event.Status
	Connection = event.Connection
	Overflow   = event.Overflow
)

// Event types delivered in Event.Type, and the overall states found in
// Status.State and Connection.State; see package event. TypeDisconnected is
// the SDK's own notice that a connection attempt ended.
const (
	TypeMessage      = event.TypeMessage
	TypeStatus       = event.TypeStatus
	TypeOverflow     = event.TypeOverflow
	TypeDisconnected = "disconnected"

	StateStarting  = event.StateStarting
	StateOK        = event.StateOK
	StateDegraded  = event.StateDegraded
	StateNeedsUser = event.StateNeedsUser
	StateDown      = event.StateDown
)

// ErrSlowConsumer means the caller's channel had no room. Run stops rather
// than silently losing an event or blocking capture behind application work.
var ErrSlowConsumer = errors.New("client: output channel is full")

// ErrProtocol identifies an incompatible or malformed event stream.
var ErrProtocol = errors.New("client: invalid event stream")

// Event wraps a decoded wire payload or a synthetic TypeDisconnected notice.
// ReceivedAt is local to this SDK process, sampled after a complete SSE frame
// is read and before JSON decoding and enqueueing. It is not the application's
// dequeue time or Message.ReceivedAt from the service. In-process duration
// measurements can retain its monotonic clock; JSON timestamps cannot.
type Event struct {
	ID         string
	Type       string
	Message    *Message
	Status     *Status
	Connection *Connection
	Overflow   *Overflow
	ReceivedAt time.Time
	// Err is why the attempt ended, set only for TypeDisconnected. It is
	// io.EOF when the service ended the stream. Its text can contain the
	// request URL.
	Err error `json:"-"`
}

// Options configures New. Zero values select the defaults.
type Options struct {
	// URL is the service's events endpoint, by default
	// http://127.0.0.1:7777/events.
	URL string
	// Rules, when set, asks the service for only the messages that matched
	// at least one of these configured rule names. The service rejects an
	// unknown name, which stops Run with ErrProtocol.
	Rules []string
	// HTTPClient sends the requests, by default a zero http.Client. Leave
	// its Timeout zero: it would end every long-lived stream.
	HTTPClient *http.Client
	// MaxEventBytes bounds one SSE frame, by default 1 MiB. A larger frame
	// stops Run with ErrProtocol.
	MaxEventBytes int
	// RetryMin and RetryMax bound the reconnect delay, by default 250 ms and
	// 5 s; a default gives way to the other limit when only that one is set.
	// Failed attempts double the delay up to RetryMax, and the service's
	// retry hint is clamped to the same range.
	RetryMin time.Duration
	RetryMax time.Duration
	// IdleTimeout drops a connection that has received no bytes, heartbeats
	// included, for this long, by default 45 s, and reconnects.
	IdleTimeout time.Duration
}

// Client subscribes to the service's event stream. Each Run is an
// independent subscription with its own resume cursor.
type Client struct {
	url           string
	http          *http.Client
	maxEventBytes int
	retryMin      time.Duration
	retryMax      time.Duration
	idleTimeout   time.Duration
}

// New validates opts and fills in the defaults. It does not connect.
func New(opts Options) (*Client, error) {
	if opts.URL == "" {
		opts.URL = "http://127.0.0.1:7777/events"
	}
	u, err := url.Parse(opts.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Fragment != "" {
		return nil, errors.New("client: URL must be an absolute HTTP(S) URL without a fragment")
	}
	if len(opts.Rules) > 0 {
		for _, rule := range opts.Rules {
			if rule == "" || strings.Contains(rule, ",") {
				return nil, errors.New("client: rule names must be nonempty and contain no comma")
			}
		}
		q := u.Query()
		q.Set("rules", strings.Join(opts.Rules, ","))
		u.RawQuery = q.Encode()
	}
	if opts.MaxEventBytes < 0 || opts.RetryMin < 0 || opts.RetryMax < 0 || opts.IdleTimeout < 0 {
		return nil, errors.New("client: size and duration limits must be nonnegative")
	}
	if opts.MaxEventBytes == 0 {
		opts.MaxEventBytes = 1 << 20
	}
	if opts.RetryMin == 0 {
		opts.RetryMin = 250 * time.Millisecond
		if opts.RetryMax > 0 {
			opts.RetryMin = min(opts.RetryMin, opts.RetryMax)
		}
	}
	if opts.RetryMax == 0 {
		opts.RetryMax = max(5*time.Second, opts.RetryMin)
	}
	if opts.RetryMax < opts.RetryMin {
		return nil, errors.New("client: RetryMax must be at least RetryMin")
	}
	if opts.IdleTimeout == 0 {
		opts.IdleTimeout = 45 * time.Second
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{}
	}
	return &Client{url: u.String(), http: opts.HTTPClient, maxEventBytes: opts.MaxEventBytes,
		retryMin: opts.RetryMin, retryMax: opts.RetryMax, idleTimeout: opts.IdleTimeout}, nil
}

// Run reconnects until ctx is canceled or delivery/protocol validation fails.
// out must be buffered, because Run never waits for room in it: receive from it
// promptly. Run never closes out. Reconnection resumes after the last event
// successfully enqueued in this Run, or from the point the last connection
// started when it delivered none; applications must independently decide whether replayed messages are actionable.
func (c *Client) Run(ctx context.Context, out chan<- Event) error {
	if cap(out) == 0 {
		return errors.New("client: output channel must be buffered")
	}
	cursor := ""
	retry := c.retryMin
	backoff := retry
	for {
		connected, err := c.consume(ctx, out, &cursor, &retry)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrSlowConsumer) {
			return err
		}
		if emitErr := emit(ctx, out, Event{Type: TypeDisconnected, ReceivedAt: time.Now(), Err: err}); emitErr != nil {
			return emitErr
		}
		if errors.Is(err, ErrProtocol) {
			return err
		}
		if connected {
			backoff = retry
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff > c.retryMax/2 {
			backoff = c.retryMax
		} else {
			backoff *= 2
		}
	}
}

func emit(ctx context.Context, out chan<- Event, ev Event) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case out <- ev:
		return nil
	default:
		return ErrSlowConsumer
	}
}

var errIdle = errors.New("client: no data received within IdleTimeout")

// activityReader counts received bytes, including heartbeat comments, as stream
// activity.
type activityReader struct {
	io.Reader
	watchdog *time.Timer
	idle     time.Duration
}

func (r activityReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.watchdog.Reset(r.idle)
	}
	return n, err
}

func (c *Client) consume(parent context.Context, out chan<- Event, cursor *string, retry *time.Duration) (connected bool, err error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	// The watchdog also covers connections that never return HTTP headers.
	watchdog := time.AfterFunc(c.idleTimeout, func() { cancel(errIdle) })
	defer watchdog.Stop()
	defer func() {
		// Report the timeout, not the read error it caused.
		if context.Cause(ctx) == errIdle && !errors.Is(err, ErrProtocol) && !errors.Is(err, ErrSlowConsumer) {
			err = errIdle
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return false, fmt.Errorf("%w: request: %v", ErrProtocol, err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	if *cursor != "" {
		req.Header.Set("Last-Event-ID", *cursor)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return false, err
	}
	// A custom RoundTripper may not end a body read when ctx is canceled.
	stopClose := context.AfterFunc(ctx, func() { _ = resp.Body.Close() })
	defer stopClose()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode < 500 {
			return false, fmt.Errorf("%w: HTTP status %d", ErrProtocol, resp.StatusCode)
		}
		return false, fmt.Errorf("client: HTTP status %d", resp.StatusCode)
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "text/event-stream" {
		return false, fmt.Errorf("%w: expected text/event-stream", ErrProtocol)
	}
	reader := bufio.NewReader(activityReader{Reader: resp.Body, watchdog: watchdog, idle: c.idleTimeout})
	for {
		f, err := readFrame(reader, c.maxEventBytes, func(ms uint64) {
			*retry = c.retryDelay(ms)
		})
		if err != nil {
			return connected, err
		}
		ev, err := decode(f, connected)
		if err != nil {
			return connected, err
		}
		if ev == nil {
			continue
		}
		if err := emit(parent, out, *ev); err != nil {
			return connected, err
		}
		if ev.Connection != nil {
			connected = true
			// Start from the newest event, so that a connection that then
			// receives nothing still resumes where it began. Pending
			// replayed events are older and move the cursor themselves.
			if ev.Connection.Replayed == 0 && ev.Connection.Cursor != "" {
				*cursor = ev.Connection.Cursor
			}
		}
		if f.id != "" {
			*cursor = f.id
		}
		if ev.Overflow != nil {
			return connected, io.EOF
		}
	}
}

func (c *Client) retryDelay(ms uint64) time.Duration {
	if ms > uint64(c.retryMax/time.Millisecond) {
		return c.retryMax
	}
	return max(c.retryMin, time.Duration(ms)*time.Millisecond)
}

type frame struct {
	id, kind string
	data     []byte
}

func readFrame(r *bufio.Reader, limit int, onRetry func(uint64)) (frame, error) {
	var f frame
	total := 0
	var partial []byte
	for {
		line, err := r.ReadSlice('\n')
		total += len(line)
		if total > limit {
			return f, fmt.Errorf("%w: frame exceeds %d bytes", ErrProtocol, limit)
		}
		if err == bufio.ErrBufferFull {
			partial = append(partial, line...)
			continue
		}
		if err != nil {
			return f, err // An unterminated frame is never delivered.
		}
		if len(partial) > 0 {
			line = append(partial, line...)
			partial = nil
		}
		line = line[:len(line)-1]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			if len(f.data) > 0 {
				f.data = f.data[:len(f.data)-1]
				return f, nil
			}
			f = frame{}
			total = 0
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := strings.Cut(string(line), ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "id":
			if !strings.ContainsRune(value, '\x00') {
				f.id = value
			}
		case "event":
			f.kind = value
		case "data":
			f.data = append(f.data, value...)
			f.data = append(f.data, '\n')
		case "retry":
			if ms, err := strconv.ParseUint(value, 10, 64); err == nil {
				onRetry(ms)
			}
		}
	}
}

func decode(f frame, connected bool) (*Event, error) {
	ev := &Event{ID: f.id, Type: f.kind, ReceivedAt: time.Now()}
	// check tells a service of another schema version from a malformed
	// payload. A type mismatch still leaves the schema field decoded, so it
	// does not hide a version difference.
	check := func(err error, schema int, valid bool) error {
		var syntax *json.SyntaxError
		switch {
		case errors.As(err, &syntax):
			return fmt.Errorf("%w: %s payload is not valid JSON", ErrProtocol, f.kind)
		case schema != Schema:
			return fmt.Errorf("%w: %s schema is %d, this client supports %d", ErrProtocol, f.kind, schema, Schema)
		case err != nil || !valid:
			return fmt.Errorf("%w: invalid %s", ErrProtocol, f.kind)
		}
		return nil
	}
	switch f.kind {
	case TypeStatus:
		if f.id == "" {
			var wire Connection
			err := json.Unmarshal(f.data, &wire)
			valid := !connected && wire.Type == TypeStatus && wire.State != "" && wire.BootID != "" && wire.Replayed >= 0
			if err := check(err, wire.Schema, valid); err != nil {
				return nil, err
			}
			ev.Connection = &wire
		} else {
			var st Status
			err := json.Unmarshal(f.data, &st)
			valid := connected && st.Type == TypeStatus && st.ID == f.id && st.State != ""
			if err := check(err, st.Schema, valid); err != nil {
				return nil, err
			}
			ev.Status = &st
		}
	case TypeMessage:
		var msg Message
		err := json.Unmarshal(f.data, &msg)
		valid := connected && msg.Type == TypeMessage && msg.ID == f.id && f.id != "" && msg.MessageID != ""
		if err := check(err, msg.Schema, valid); err != nil {
			return nil, err
		}
		ev.Message = &msg
	case TypeOverflow:
		var over Overflow
		if err := json.Unmarshal(f.data, &over); err != nil || !connected {
			return nil, fmt.Errorf("%w: invalid overflow", ErrProtocol)
		}
		ev.Overflow = &over
	default:
		return nil, nil // Unknown additive event types do not affect the cursor.
	}
	return ev, nil
}
