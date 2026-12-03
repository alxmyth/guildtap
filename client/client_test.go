package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const hello = "event: status\ndata: {\"schema\":1,\"type\":\"status\",\"state\":\"ok\",\"bootId\":\"boot\",\"gap\":false,\"replayed\":0}\n\n"

func message(id, messageID string) string {
	return fmt.Sprintf("id: %s\nevent: message\ndata: {\"schema\":1,\"type\":\"message\",\"id\":%q,\"messageId\":%q}\n\n", id, id, messageID)
}

func server(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func stream(w http.ResponseWriter, data string) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	fmt.Fprint(w, data)
	w.(http.Flusher).Flush()
}

func start(t *testing.T, opts Options, capacity int) (chan Event, context.CancelFunc, <-chan error) {
	t.Helper()
	c, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	out := make(chan Event, capacity)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, out) }()
	return out, cancel, done
}

func next(t *testing.T, out <-chan Event) Event {
	t.Helper()
	select {
	case ev := <-out:
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}

func result(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
		return nil
	}
}

func TestHandshakeLiveAndStatus(t *testing.T) {
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Error("missing SSE Accept header")
		}
		stream(w, "retry: 500\n\n"+hello+message("boot-1", "m1")+"id: boot-2\nevent: status\ndata: {\"schema\":1,\"type\":\"status\",\"id\":\"boot-2\",\"state\":\"degraded\"}\n\n")
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL}, 8)
	handshake := next(t, out)
	if handshake.Type != "status" || handshake.ID != "" || handshake.Connection == nil || handshake.Connection.BootID != "boot" {
		t.Fatalf("handshake = %+v", handshake)
	}
	live := next(t, out)
	if live.Type != "message" || live.Message == nil || live.Message.MessageID != "m1" || live.ID != "boot-1" || live.ReceivedAt.IsZero() {
		t.Fatalf("message = %+v", live)
	}
	status := next(t, out)
	if status.Status == nil || status.Status.State != "degraded" || status.ID != "boot-2" {
		t.Fatalf("status = %+v", status)
	}
	cancel()
	if err := result(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v", err)
	}
	select {
	case _, ok := <-out:
		if !ok {
			t.Fatal("Run closed caller-owned output")
		}
	default:
	}
}

func TestRulesQuery(t *testing.T) {
	query := make(chan string, 1)
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		query <- r.URL.RawQuery
		stream(w, hello)
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL + "/events?existing=yes", Rules: []string{"first", "a b"}}, 4)
	next(t, out)
	got := <-query
	if got != "existing=yes&rules=first%2Ca+b" {
		t.Fatalf("query = %q", got)
	}
	cancel()
	result(t, done)
}

func TestReconnectCursorReplayAndGap(t *testing.T) {
	var requests atomic.Int32
	resume := make(chan string, 1)
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			stream(w, hello+message("boot-1", "m1"))
			return
		}
		resume <- r.Header.Get("Last-Event-ID")
		stream(w, strings.Replace(hello, "\"gap\":false,\"replayed\":0", "\"gap\":true,\"replayed\":1", 1)+strings.Replace(message("boot-2", "m2"), "\"messageId\":\"m2\"", "\"messageId\":\"m2\",\"replayed\":true", 1))
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL, RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond}, 16)
	next(t, out)
	next(t, out)
	if ev := next(t, out); ev.Type != "disconnected" || ev.Message != nil {
		t.Fatalf("disconnect = %+v", ev)
	}
	if ev := next(t, out); ev.Connection == nil || !ev.Connection.Gap || ev.Connection.Replayed != 1 {
		t.Fatalf("reconnect = %+v", ev)
	}
	if ev := next(t, out); ev.Message == nil || !ev.Message.Replayed {
		t.Fatalf("replay = %+v", ev)
	}
	if id := <-resume; id != "boot-1" {
		t.Fatalf("Last-Event-ID = %q", id)
	}
	cancel()
	result(t, done)
}

func TestSlowConsumer(t *testing.T) {
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		stream(w, hello+message("boot-1", "m1"))
		<-r.Context().Done()
	})
	_, _, done := start(t, Options{URL: srv.URL}, 1)
	if err := result(t, done); !errors.Is(err, ErrSlowConsumer) {
		t.Fatalf("Run = %v", err)
	}
}

func TestCommentsMultilineAndAdditiveFields(t *testing.T) {
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		stream(w, ": comment\r\n\r\nretry: 1\r\n\r\nunknown: ignored\r\nevent: status\r\ndata: {\"schema\":1,\"type\":\"status\",\r\ndata: \"state\":\"ok\",\"bootId\":\"boot\",\"future\":true}\r\n\r\n"+message("boot-1", "m1"))
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL}, 4)
	if ev := next(t, out); ev.Connection == nil {
		t.Fatalf("connection = %+v", ev)
	}
	if ev := next(t, out); ev.Message == nil {
		t.Fatalf("message = %+v", ev)
	}
	cancel()
	result(t, done)
}

func TestProtocolFailuresStop(t *testing.T) {
	cases := []struct {
		name string
		data string
		max  int
	}{
		{"handshake schema", strings.Replace(hello, "\"schema\":1", "\"schema\":2", 1), 0},
		{"message schema", hello + strings.Replace(message("boot-1", "m1"), "\"schema\":1", "\"schema\":2", 1), 0},
		{"missing handshake", message("boot-1", "m1"), 0},
		{"missing message id", hello + message("boot-1", ""), 0},
		{"mismatched cursor", hello + strings.Replace(message("boot-1", "m1"), "id: boot-1", "id: boot-2", 1), 0},
		{"bad json", "event: status\ndata: broken\n\n", 0},
		{"duplicate handshake", hello + hello, 0},
		{"large line", "data: " + strings.Repeat("x", 9000) + "\n\n", 8192},
		{"large frame", strings.Repeat(": small\n", 20) + "\n", 100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			srv := server(t, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				stream(w, tc.data)
			})
			out, _, done := start(t, Options{URL: srv.URL, MaxEventBytes: tc.max}, 16)
			if err := result(t, done); !errors.Is(err, ErrProtocol) {
				t.Fatalf("Run = %v", err)
			}
			if requests.Load() != 1 {
				t.Fatalf("fatal error reconnected %d times", requests.Load())
			}
			for len(out) > 0 {
				if ev := <-out; ev.Message != nil {
					t.Fatalf("malformed input emitted action message: %+v", ev)
				}
			}
		})
	}
}

func TestHTTPFailures(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusTooManyRequests, http.StatusNoContent} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			srv := server(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) })
			_, _, done := start(t, Options{URL: srv.URL}, 4)
			if err := result(t, done); !errors.Is(err, ErrProtocol) {
				t.Fatalf("Run = %v", err)
			}
		})
	}
	t.Run("content type", func(t *testing.T) {
		srv := server(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, hello) })
		_, _, done := start(t, Options{URL: srv.URL}, 4)
		if err := result(t, done); !errors.Is(err, ErrProtocol) {
			t.Fatalf("Run = %v", err)
		}
	})
}

func TestCancellationWhileStalled(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(fmt.Sprintf("headers=%v", headers), func(t *testing.T) {
			entered := make(chan struct{})
			srv := server(t, func(w http.ResponseWriter, r *http.Request) {
				if headers {
					stream(w, "")
				}
				close(entered)
				<-r.Context().Done()
			})
			_, cancel, done := start(t, Options{URL: srv.URL}, 4)
			<-entered
			cancel()
			if err := result(t, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v", err)
			}
		})
	}
}

func TestIdleStreamReconnects(t *testing.T) {
	var requests atomic.Int32
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		stream(w, hello)
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL, IdleTimeout: 30 * time.Millisecond, RetryMin: time.Millisecond, RetryMax: time.Millisecond}, 8)
	next(t, out)
	if ev := next(t, out); ev.Type != "disconnected" {
		t.Fatalf("after idle = %+v", ev)
	}
	if ev := next(t, out); ev.Connection == nil || requests.Load() < 2 {
		t.Fatalf("reconnect = %+v, requests=%d", ev, requests.Load())
	}
	cancel()
	result(t, done)
}

func TestHeartbeatPreventsIdleReconnect(t *testing.T) {
	finished := make(chan struct{})
	var requests atomic.Int32
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		stream(w, hello)
		for range 6 {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
				stream(w, ": ping\n\n")
			}
		}
		close(finished)
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL, IdleTimeout: 50 * time.Millisecond}, 8)
	next(t, out)
	<-finished
	if requests.Load() != 1 || len(out) != 0 {
		t.Fatal("heartbeat stream was treated as idle")
	}
	cancel()
	result(t, done)
}

func TestOverflowReconnectsFromDeliveredCursor(t *testing.T) {
	var requests atomic.Int32
	resume := make(chan string, 1)
	srv := server(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			stream(w, hello+message("boot-1", "m1")+"event: overflow\ndata: {\"lastId\":\"boot-99\"}\n\n")
			<-r.Context().Done()
			return
		}
		resume <- r.Header.Get("Last-Event-ID")
		stream(w, hello)
		<-r.Context().Done()
	})
	out, cancel, done := start(t, Options{URL: srv.URL, RetryMin: time.Millisecond, RetryMax: time.Millisecond}, 8)
	next(t, out)
	next(t, out)
	if ev := next(t, out); ev.Overflow == nil || ev.Overflow.LastID != "boot-99" {
		t.Fatalf("overflow = %+v", ev)
	}
	next(t, out)
	next(t, out)
	if id := <-resume; id != "boot-1" {
		t.Fatalf("overflow skipped undelivered messages: %q", id)
	}
	cancel()
	result(t, done)
}

func TestRetryHintsAreBounded(t *testing.T) {
	c, err := New(Options{RetryMin: 25 * time.Millisecond, RetryMax: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		hint string
		want time.Duration
	}{
		{"0", 25 * time.Millisecond}, {"1", 25 * time.Millisecond},
		{"40", 40 * time.Millisecond}, {"999999999999", 50 * time.Millisecond},
		{"invalid", 0},
	} {
		var got time.Duration
		_, err := readFrame(bufio.NewReader(strings.NewReader("retry: "+tc.hint+"\n\n"+hello)), 1024, func(v uint64) { got = c.retryDelay(v) })
		if err != nil {
			t.Fatal(err)
		}
		if got != tc.want {
			t.Fatalf("hint %q: delay=%v, want=%v", tc.hint, got, tc.want)
		}
	}
}

func TestOptions(t *testing.T) {
	for _, opts := range []Options{
		{URL: "ftp://localhost/events"}, {URL: "/events"}, {URL: "http://localhost/#fragment"},
		{Rules: []string{""}}, {Rules: []string{"a,b"}}, {RetryMin: time.Second, RetryMax: time.Millisecond},
		{MaxEventBytes: -1}, {IdleTimeout: -1},
	} {
		if _, err := New(opts); err == nil {
			t.Errorf("New(%+v) succeeded", opts)
		}
	}
	c, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	if c.url != "http://127.0.0.1:7777/events" {
		t.Fatalf("default URL = %q", c.url)
	}
	c, err = New(Options{RetryMin: 10 * time.Second})
	if err != nil {
		t.Fatalf("RetryMin alone above the default RetryMax: %v", err)
	}
	if c.retryMax != 10*time.Second {
		t.Fatalf("default RetryMax = %v, want RetryMin", c.retryMax)
	}
	if err := c.Run(context.Background(), nil); err == nil {
		t.Fatal("nil output accepted")
	}
}
