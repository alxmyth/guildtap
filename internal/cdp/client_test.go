package cdp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// fakeChrome answers Target.getVersion with a result, Bad.method with an
// error, and emits one event after any command that carries a sessionId.
func fakeChrome(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/json/version" {
			ws := "ws://" + r.Host + "/devtools/browser/abc"
			json.NewEncoder(w).Encode(map[string]string{"webSocketDebuggerUrl": ws})
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		for {
			var req struct {
				ID        int64           `json:"id"`
				SessionID string          `json:"sessionId"`
				Method    string          `json:"method"`
				Params    json.RawMessage `json:"params"`
			}
			if err := c.ReadJSON(&req); err != nil {
				return
			}
			switch req.Method {
			case "Target.getVersion":
				c.WriteJSON(map[string]any{"id": req.ID, "result": map[string]string{"product": "Chrome/1"}})
			case "Bad.method":
				c.WriteJSON(map[string]any{"id": req.ID, "error": map[string]any{"code": -32601, "message": "'Bad.method' wasn't found"}})
			case "Network.enable":
				c.WriteJSON(map[string]any{"id": req.ID, "sessionId": req.SessionID, "result": map[string]any{}})
				c.WriteJSON(map[string]any{"sessionId": req.SessionID, "method": "Network.webSocketCreated",
					"params": map[string]string{"requestId": "r1", "url": "wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream"}})
			case "Slow.method":
				// never answers
			}
		}
	}))
}

func dial(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wsURL, err := BrowserWebSocketURL(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(wsURL, "ws://") {
		t.Fatalf("ws url = %q", wsURL)
	}
	c, err := Dial(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestBrowserWebSocketURLRejectsNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"webSocketDebuggerUrl":"ws://x/y"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()
	if _, err := BrowserWebSocketURL(context.Background(), srv.URL); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("err = %v, want status 500 error", err)
	}
}

func TestCallReturnsResult(t *testing.T) {
	srv := fakeChrome(t)
	defer srv.Close()
	c := dial(t, srv)
	var res struct {
		Product string `json:"product"`
	}
	if err := c.Call(context.Background(), "", "Target.getVersion", nil, &res); err != nil {
		t.Fatal(err)
	}
	if res.Product != "Chrome/1" {
		t.Fatalf("product = %q", res.Product)
	}
}

func TestCallReturnsProtocolError(t *testing.T) {
	srv := fakeChrome(t)
	defer srv.Close()
	c := dial(t, srv)
	err := c.Call(context.Background(), "", "Bad.method", nil, nil)
	var perr *Error
	if !asError(err, &perr) || perr.Code != -32601 {
		t.Fatalf("err = %v, want *cdp.Error code -32601", err)
	}
}

func TestCallHonoursContext(t *testing.T) {
	srv := fakeChrome(t)
	defer srv.Close()
	c := dial(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := c.Call(ctx, "", "Slow.method", nil, nil); err != context.DeadlineExceeded {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestEventsCarrySessionID(t *testing.T) {
	srv := fakeChrome(t)
	defer srv.Close()
	c := dial(t, srv)
	if err := c.Call(context.Background(), "sess-1", "Network.enable", map[string]any{"maxTotalBufferSize": 1}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-c.Events():
		if ev.SessionID != "sess-1" || ev.Method != "Network.webSocketCreated" {
			t.Fatalf("event = %+v", ev)
		}
		var p struct {
			RequestID string `json:"requestId"`
		}
		if err := json.Unmarshal(ev.Params, &p); err != nil || p.RequestID != "r1" {
			t.Fatalf("params = %s (%v)", ev.Params, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event")
	}
}

func TestCloseWithUndrainedEvents(t *testing.T) {
	const flood = 5000 // more than the 4096-event buffer
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		for i := 0; i < flood; i++ {
			if err := c.WriteJSON(map[string]any{"method": "Network.dataReceived", "params": map[string]int{"n": i}}); err != nil {
				return
			}
		}
		// Hold the connection open until the client closes it.
		c.ReadMessage()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}

	// Wait until the buffer is full so readLoop is blocked delivering an event.
	deadline := time.Now().Add(2 * time.Second)
	for len(c.events) < cap(c.events) {
		if time.Now().After(deadline) {
			t.Fatalf("events buffer reached %d of %d", len(c.events), cap(c.events))
		}
		time.Sleep(5 * time.Millisecond)
	}

	closed := make(chan struct{})
	go func() {
		c.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked with undrained events")
	}
	if c.Err() == nil {
		t.Fatal("Err() = nil after Close")
	}
}

func asError(err error, target **Error) bool {
	e, ok := err.(*Error)
	if ok {
		*target = e
	}
	return ok
}
