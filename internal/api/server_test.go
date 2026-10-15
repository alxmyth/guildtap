package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"discord-watch/internal/event"
	"discord-watch/internal/hub"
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
	e.srv.Config.Handler = s.Handler(e.srv.Listener.Addr().String())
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

func msg(id string, rules ...string) event.Event {
	if rules == nil {
		rules = []string{}
	}
	return event.Event{Schema: 1, Type: "message", MessageID: id, MatchedRules: rules}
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
	time.Sleep(20 * time.Millisecond) // let the subscriber register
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
	time.Sleep(20 * time.Millisecond)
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
	time.Sleep(20 * time.Millisecond) // subscriber registered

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
	}
	if last.event != "overflow" || !strings.Contains(last.data, `"lastId":"`+e.h.BootID()+"-") {
		t.Fatalf("last frame = %.80s", last.event+" "+last.data)
	}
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
}
