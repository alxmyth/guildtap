package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/hub"
)

type env struct {
	h     *hub.Hub
	srv   *httptest.Server
	state string
}

// newEnv starts the server unstarted first so the handler can learn the
// listen address for its Host check.
func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{state: "ok"}
	e.h = hub.New(hub.Options{BufferSize: 8, MaxAge: time.Minute, QueueSize: 32})
	known := func(name string) bool { return name == "r1" || name == "r2" }
	s := New(e.h, known, func() Health {
		return Health{Schema: 1, BootID: e.h.BootID(), State: e.state, Subscribers: e.h.SubscriberCount()}
	})
	s.PingInterval = 50 * time.Millisecond
	e.srv = httptest.NewUnstartedServer(nil)
	handler, err := s.Handler(e.srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	e.srv.Config.Handler = handler
	e.srv.Start()
	t.Cleanup(e.srv.Close)
	return e
}

type frame struct {
	id, event, data string
}

// readFrames parses n SSE frames (comment lines are skipped).
func readFrames(t *testing.T, r *bufio.Reader, n int) []frame {
	t.Helper()
	var out []frame
	var cur frame
	deadline := time.Now().Add(3 * time.Second)
	for len(out) < n && time.Now().Before(deadline) {
		line, err := r.ReadString('\n')
		if err != nil {
			// A dropped connection ends a chunked body with ErrUnexpectedEOF.
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			t.Fatal(err)
		}
		line = strings.TrimRight(line, "\n")
		switch {
		case line == "":
			if cur != (frame{}) {
				out = append(out, cur)
				cur = frame{}
			}
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "id: "):
			cur.id = line[4:]
		case strings.HasPrefix(line, "event: "):
			cur.event = line[7:]
		case strings.HasPrefix(line, "data: "):
			cur.data = line[6:]
		case strings.HasPrefix(line, "retry: "):
			cur.event, cur.data = "retry", line[7:]
		}
	}
	return out
}

func get(t *testing.T, e *env, path string, hdr map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, e.srv.URL+path, nil)
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v // net/http ignores Header["Host"]; the field is authoritative
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func msg(id string, rules ...string) event.Message {
	if rules == nil {
		rules = []string{}
	}
	return event.Message{Schema: 1, Type: "message", MessageID: id, MatchedRules: rules}
}

func TestEventsHandshakeAndLive(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/events", nil)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("CORS header must not be sent")
	}
	r := bufio.NewReader(resp.Body)
	frames := readFrames(t, r, 2)
	if frames[0].event != "retry" || frames[0].data != "500" {
		t.Fatalf("first frame = %+v", frames[0])
	}
	var st struct {
		State    string `json:"state"`
		BootID   string `json:"bootId"`
		Replayed int    `json:"replayed"`
		Gap      bool   `json:"gap"`
	}
	if frames[1].event != "status" || frames[1].id != "" || json.Unmarshal([]byte(frames[1].data), &st) != nil || st.State != "ok" || st.BootID != e.h.BootID() {
		t.Fatalf("status frame = %+v", frames[1])
	}
	e.h.PublishMessage(msg("m1", "r1"))
	live := readFrames(t, r, 1)
	if live[0].event != "message" || live[0].id != e.h.BootID()+"-1" || !strings.Contains(live[0].data, `"messageId":"m1"`) || strings.Contains(live[0].data, `"replayed":true`) {
		t.Fatalf("live frame = %+v", live[0])
	}
}

func TestEventsFilterAndUnknownRule(t *testing.T) {
	e := newEnv(t)
	if resp := get(t, e, "/events?rules=nope", nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown rule status = %d", resp.StatusCode)
	}
	resp := get(t, e, "/events?rules=r2", nil)
	r := bufio.NewReader(resp.Body)
	readFrames(t, r, 2)
	e.h.PublishMessage(msg("a", "r1"))
	e.h.PublishMessage(msg("b", "r2"))
	got := readFrames(t, r, 1)
	if !strings.Contains(got[0].data, `"messageId":"b"`) {
		t.Fatalf("filter failed: %+v", got[0])
	}
}

func TestEventsReplay(t *testing.T) {
	e := newEnv(t)
	e.h.PublishMessage(msg("a"))
	e.h.PublishMessage(msg("b"))
	resp := get(t, e, "/events", map[string]string{"Last-Event-ID": e.h.BootID() + "-1"})
	frames := readFrames(t, bufio.NewReader(resp.Body), 3)
	if !strings.Contains(frames[1].data, `"replayed":1`) || !strings.Contains(frames[1].data, `"gap":false`) {
		t.Fatalf("status = %+v", frames[1])
	}
	if frames[2].id != e.h.BootID()+"-2" || !strings.Contains(frames[2].data, `"replayed":true`) {
		t.Fatalf("replayed frame = %+v", frames[2])
	}
	resp2 := get(t, e, "/events", map[string]string{"Last-Event-ID": "old-9"})
	f2 := readFrames(t, bufio.NewReader(resp2.Body), 2)
	if !strings.Contains(f2[1].data, `"gap":true`) {
		t.Fatalf("boot mismatch status = %+v", f2[1])
	}
}

func TestHostGuard(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/health", map[string]string{"Host": "evil.example:7777"})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestHealth(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/health", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var h Health
	if json.NewDecoder(resp.Body).Decode(&h) != nil || h.BootID != e.h.BootID() || h.Schema != 1 {
		t.Fatalf("health = %+v", h)
	}
	e.state = "degraded"
	if resp := get(t, e, "/health", nil); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("degraded status = %d", resp.StatusCode)
	}
}

func TestPing(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/events", nil)
	r := bufio.NewReader(resp.Body)
	readFrames(t, r, 2)
	line, _ := r.ReadString('\n')
	for line == "\n" {
		line, _ = r.ReadString('\n')
	}
	if !strings.HasPrefix(line, ": ping") {
		t.Fatalf("expected ping, got %q", line)
	}
}

func TestOverflowEndsStream(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/events", nil)
	r := bufio.NewReader(resp.Body)
	readFrames(t, r, 2)

	// The client stops reading. 400 × 64 KiB far exceeds any loopback
	// socket buffer, so the handler blocks on Write, its 32-slot queue
	// fills and the hub evicts it — deterministically, no scheduling luck.
	big := strings.Repeat("x", 64<<10)
	for i := 0; i < 400; i++ {
		ev := msg(fmt.Sprintf("big-%d", i))
		ev.Content = big
		e.h.PublishMessage(ev)
	}
	if n := e.h.SubscriberCount(); n != 0 {
		t.Fatalf("subscriber not evicted (count=%d)", n)
	}
	var last frame
	var lastMessageID string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		fs := readFrames(t, r, 1)
		if len(fs) == 0 {
			break
		}
		last = fs[0]
		if last.event == "overflow" {
			break
		}
		lastMessageID = last.id
	}
	if last.event != "overflow" || !strings.Contains(last.data, `"lastId":"`+e.h.BootID()+"-") {
		t.Fatalf("last frame = %.80s", last.event+" "+last.data)
	}
	if last.id != "" {
		t.Fatalf("overflow must not advance the SSE cursor: %+v", last)
	}
	assertSchemaJSON(t, last.data, `{"lastId":"`+lastMessageID+`"}`)
	if _, err := r.ReadString('\n'); err != io.EOF {
		t.Fatalf("stream must end after overflow, got err=%v", err)
	}
}

func TestNormalUnsubscribeIsNotOverflow(t *testing.T) {
	e := newEnv(t)
	resp := get(t, e, "/events", nil)
	r := bufio.NewReader(resp.Body)
	readFrames(t, r, 2)
	e.srv.CloseClientConnections()
	if fs := readFrames(t, r, 1); len(fs) != 0 && fs[0].event == "overflow" {
		t.Fatal("a dropped connection must not be reported as overflow")
	}
	waitNoSubscribers(t, e, 2*time.Second)
}

func waitNoSubscribers(t *testing.T, e *env, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for e.h.SubscriberCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("subscriber still registered after %v (count=%d)", within, e.h.SubscriberCount())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStalledClientHitsWriteDeadline(t *testing.T) {
	old := writeTimeout
	writeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { writeTimeout = old })

	e := newEnv(t)
	resp := get(t, e, "/events", nil)
	readFrames(t, bufio.NewReader(resp.Body), 2)

	// The client stops reading. 31 × 1 MiB stays under the 32-slot queue,
	// so the hub never evicts; only the write deadline can free the handler.
	big := strings.Repeat("x", 1<<20)
	for i := 0; i < 31; i++ {
		ev := msg(fmt.Sprintf("stall-%d", i))
		ev.Content = big
		e.h.PublishMessage(ev)
	}
	waitNoSubscribers(t, e, 5*time.Second)
}

func TestHostGuardForms(t *testing.T) {
	e := newEnv(t)
	_, port, _ := net.SplitHostPort(e.srv.Listener.Addr().String())
	cases := []struct {
		host string
		want int
	}{
		{"localhost", http.StatusOK},
		{"localhost:" + port, http.StatusOK},
		{"127.0.0.1", http.StatusOK},
		{"127.0.0.1:" + port, http.StatusOK},
		{"[::1]", http.StatusOK},
		{"[::1]:" + port, http.StatusOK},
		{"localhost.evil.com:" + port, http.StatusForbidden},
		{"localhost:1", http.StatusForbidden},
	}
	for _, c := range cases {
		if got := get(t, e, "/health", map[string]string{"Host": c.host}).StatusCode; got != c.want {
			t.Errorf("Host %q: status = %d, want %d", c.host, got, c.want)
		}
	}
}

func TestHostGuardAcceptsListenHost(t *testing.T) {
	s := New(hub.New(hub.Options{}), func(string) bool { return true }, func() Health { return Health{State: "ok"} })
	cases := []struct {
		listen string
		hosts  []string
	}{
		{"127.0.0.2:7777", []string{
			"127.0.0.2:7777", "127.0.0.2",
			"[::ffff:127.0.0.2]:7777", "[::ffff:7f00:2]:7777",
		}},
		{"[::1]:7777", []string{"[::1]:7777", "[::1]"}},
		{"[0:0:0:0:0:0:0:1]:7777", []string{"[0:0:0:0:0:0:0:1]:7777", "[::1]:7777"}},
		// An IPv4-mapped address is IPv6 in a Host header, so bracketed.
		// The socket is the plain IPv4 one, and browsers rewrite the
		// mapped address to hex, so all three forms must pass.
		{"[::ffff:127.0.0.2]:7777", []string{
			"[::ffff:127.0.0.2]:7777", "[::ffff:127.0.0.2]",
			"127.0.0.2:7777", "127.0.0.2",
			"[::ffff:7f00:2]:7777", "[::ffff:7f00:2]",
		}},
	}
	for _, c := range cases {
		h, err := s.Handler(c.listen)
		if err != nil {
			t.Fatal(err)
		}
		for _, host := range c.hosts {
			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			req.Host = host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("listen %q, Host %q: status = %d, want 200", c.listen, host, rec.Code)
			}
		}
	}
}

func TestHostGuardIgnoresNonLoopbackListenHost(t *testing.T) {
	s := New(hub.New(hub.Options{}), func(string) bool { return true }, func() Health { return Health{State: "ok"} })
	cases := []struct {
		listen string
		hosts  []string
	}{
		{"192.168.1.5:7777", []string{"192.168.1.5:7777", "[::ffff:192.168.1.5]:7777", "[::ffff:c0a8:105]:7777"}},
		{"[::ffff:10.0.0.1]:7777", []string{"[::ffff:10.0.0.1]:7777", "10.0.0.1:7777", "[::ffff:a00:1]:7777"}},
	}
	for _, c := range cases {
		h, err := s.Handler(c.listen)
		if err != nil {
			t.Fatal(err)
		}
		for _, host := range c.hosts {
			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			req.Host = host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Errorf("listen %q, Host %q: status = %d, want 403", c.listen, host, rec.Code)
			}
		}
	}
}

func TestHandlerRejectsBadListen(t *testing.T) {
	s := New(hub.New(hub.Options{}), func(string) bool { return true }, func() Health { return Health{} })
	for _, listen := range []string{"127.0.0.1", "127.0.0.1:0", "127.0.0.1:"} {
		if _, err := s.Handler(listen); err == nil {
			t.Errorf("Handler(%q) err = nil", listen)
		}
	}
}

func TestNonPositivePingIntervalUsesDefault(t *testing.T) {
	e := newEnv(t)
	s := New(e.h, func(string) bool { return true }, func() Health { return Health{State: "ok"} })
	s.PingInterval = 0
	h, err := s.Handler(e.srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/events", nil)
	req.Host = e.srv.Listener.Addr().String()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if fs := readFrames(t, bufio.NewReader(resp.Body), 2); len(fs) != 2 || fs[1].event != "status" {
		t.Fatalf("handshake = %+v", fs)
	}
}
