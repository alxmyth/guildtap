package browser

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"discord-watch/internal/cdp"
)

func TestLaunchArgs(t *testing.T) {
	args := launchArgs(Options{ProfileDir: "/p", DebugPort: 9223})
	for _, want := range []string{
		"--remote-debugging-port=9223",
		"--user-data-dir=/p",
		"--disable-background-timer-throttling",
		"--disable-renderer-backgrounding",
		"--disable-backgrounding-occluded-windows",
		"--disable-features=IntensiveWakeUpThrottling,CalculateNativeWinOcclusion",
		"--disable-session-crashed-bubble",
		"--hide-crash-restore-bubble",
		"--no-first-run",
		"--no-default-browser-check",
		"--no-startup-window",
	} {
		if !slices.Contains(args, want) {
			t.Errorf("missing %s", want)
		}
	}
	for _, a := range args {
		if strings.Contains(a, "enable-automation") || strings.Contains(a, "headless") || !strings.HasPrefix(a, "--") {
			t.Errorf("forbidden arg %s", a)
		}
	}
}

type recSink struct {
	created, closed, navigated, requests, lost []string
	frames, sent                               []frame
}

type frame struct {
	opcode  int
	payload string
}

func (r *recSink) WebSocketCreated(_ *Window, requestID, url string) {
	r.created = append(r.created, requestID+" "+url)
}
func (r *recSink) WebSocketFrame(_ *Window, _ string, opcode int, payload []byte, _ time.Time) {
	r.frames = append(r.frames, frame{opcode, string(payload)})
}
func (r *recSink) WebSocketFrameSent(_ *Window, _ string, opcode int, payload []byte) {
	r.sent = append(r.sent, frame{opcode, string(payload)})
}
func (r *recSink) WebSocketClosed(_ *Window, requestID string) {
	r.closed = append(r.closed, requestID)
}
func (r *recSink) Navigated(_ *Window, url string)   { r.navigated = append(r.navigated, url) }
func (r *recSink) RequestSent(_ *Window, url string) { r.requests = append(r.requests, url) }
func (r *recSink) WindowLost(w *Window)              { r.lost = append(r.lost, w.Label) }

func ev(session, method string, params any) cdp.Event {
	b, _ := json.Marshal(params)
	return cdp.Event{SessionID: session, Method: method, Params: b}
}

func TestRoute(t *testing.T) {
	w1 := &Window{SessionID: "s1", TargetID: "t1", Label: "g1"}
	c := &Chrome{windows: map[string]*Window{"s1": w1}}
	sink := &recSink{}
	bin := base64.StdEncoding.EncodeToString([]byte{0x78, 0x9c, 0x01})

	c.route(ev("s1", "Network.webSocketCreated", map[string]any{"requestId": "r1", "url": "wss://gateway.discord.gg/?x"}), sink)
	c.route(ev("s1", "Network.webSocketFrameReceived", map[string]any{"requestId": "r1", "timestamp": 1.5,
		"response": map[string]any{"opcode": 2, "mask": false, "payloadData": bin}}), sink)
	c.route(ev("s1", "Network.webSocketFrameReceived", map[string]any{"requestId": "r1", "timestamp": 1.6,
		"response": map[string]any{"opcode": 1, "mask": false, "payloadData": `{"op":11}`}}), sink)
	c.route(ev("s1", "Network.webSocketFrameSent", map[string]any{"requestId": "r1", "timestamp": 1.7,
		"response": map[string]any{"opcode": 1, "mask": true, "payloadData": `{"op":1,"d":5}`}}), sink)
	c.route(ev("s1", "Network.webSocketClosed", map[string]any{"requestId": "r1"}), sink)
	c.route(ev("s1", "Page.frameNavigated", map[string]any{"frame": map[string]any{"id": "f1", "url": "https://discord.com/channels/1/2"}}), sink)
	c.route(ev("s1", "Page.frameNavigated", map[string]any{"frame": map[string]any{"id": "f2", "parentId": "f1", "url": "https://hcaptcha.com/frame"}}), sink)
	c.route(ev("s1", "Page.navigatedWithinDocument", map[string]any{"frameId": "f1", "url": "https://discord.com/login"}), sink)
	c.route(ev("s1", "Page.navigatedWithinDocument", map[string]any{"frameId": "f2", "url": "https://hcaptcha.com/other"}), sink)
	c.route(ev("s1", "Network.requestWillBeSent", map[string]any{"requestId": "q1", "request": map[string]any{"url": "https://api.hcaptcha.com/x", "headers": map[string]string{"Authorization": "secret"}}}), sink)
	c.route(ev("unknown", "Network.webSocketClosed", map[string]any{"requestId": "r9"}), sink)
	c.route(ev("", "Target.detachedFromTarget", map[string]any{"sessionId": "s1", "targetId": "t1"}), sink)
	c.route(ev("", "Target.targetCrashed", map[string]any{"targetId": "t1", "status": "crashed", "errorCode": 1}), sink)

	if len(sink.created) != 1 || sink.created[0] != "r1 wss://gateway.discord.gg/?x" {
		t.Errorf("created = %v", sink.created)
	}
	if len(sink.frames) != 2 || sink.frames[0] != (frame{2, "\x78\x9c\x01"}) || sink.frames[1] != (frame{1, `{"op":11}`}) {
		t.Errorf("frames = %+v", sink.frames)
	}
	if len(sink.sent) != 1 || sink.sent[0] != (frame{1, `{"op":1,"d":5}`}) {
		t.Errorf("sent = %+v", sink.sent)
	}
	if !slices.Equal(sink.closed, []string{"r1"}) {
		t.Errorf("closed = %v", sink.closed)
	}
	if !slices.Equal(sink.navigated, []string{"https://discord.com/channels/1/2", "https://discord.com/login"}) {
		t.Errorf("navigated = %v (child frames must be ignored; SPA navigations must be included)", sink.navigated)
	}
	if !slices.Equal(sink.requests, []string{"https://api.hcaptcha.com/x"}) {
		t.Errorf("requests = %v", sink.requests)
	}
	// detachedFromTarget removes the window, so the later targetCrashed for
	// the same target must not report it twice.
	if !slices.Equal(sink.lost, []string{"g1"}) {
		t.Errorf("lost = %v", sink.lost)
	}
	if len(c.windows) != 0 {
		t.Errorf("lost window still registered: %v", c.windows)
	}
}

// TestOpenWindowCommandSequence checks exactly which CDP commands a window
// costs, against a fake that records them.
func TestOpenWindowCommandSequence(t *testing.T) {
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/json/version" {
			json.NewEncoder(w).Encode(map[string]string{"webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/browser/x"})
			return
		}
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			var req struct {
				ID        int64          `json:"id"`
				SessionID string         `json:"sessionId"`
				Method    string         `json:"method"`
				Params    map[string]any `json:"params"`
			}
			if c.ReadJSON(&req) != nil {
				return
			}
			methods = append(methods, req.Method)
			res := map[string]any{}
			switch req.Method {
			case "Target.createTarget":
				if req.Params["newWindow"] != true {
					t.Errorf("createTarget newWindow = %v", req.Params["newWindow"])
				}
				res["targetId"] = "t1"
			case "Target.attachToTarget":
				if req.Params["flatten"] != true {
					t.Errorf("attachToTarget flatten = %v", req.Params["flatten"])
				}
				res["sessionId"] = "s1"
			case "Network.enable":
				if req.Params["maxPostDataSize"] != float64(0) || req.SessionID != "s1" {
					t.Errorf("Network.enable params = %v session = %q", req.Params, req.SessionID)
				}
			case "Page.navigate":
				res["frameId"] = "f1"
			}
			c.WriteJSON(map[string]any{"id": req.ID, "sessionId": req.SessionID, "result": res})
		}
	}))
	defer srv.Close()
	ctx := context.Background()
	wsURL, err := cdp.BrowserWebSocketURL(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	client, err := cdp.Dial(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	c := &Chrome{client: client, windows: map[string]*Window{}}
	w, err := c.OpenWindow(ctx, "g1", "about:blank")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Navigate(ctx, w, "https://discord.com/channels/1/2"); err != nil {
		t.Fatal(err)
	}
	want := []string{"Target.createTarget", "Target.attachToTarget", "Network.enable", "Page.enable", "Page.navigate"}
	if !slices.Equal(methods, want) {
		t.Fatalf("methods = %v, want %v", methods, want)
	}
}

func TestProfileInUseGuard(t *testing.T) {
	// A DevToolsActivePort naming a live HTTP server marks the profile busy.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"webSocketDebuggerUrl": "ws://x"})
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "DevToolsActivePort"), []byte(port+"\n/devtools/browser/abc\n"), 0o600)
	if err := checkProfileFree(context.Background(), dir); !errors.Is(err, ErrProfileInUse) {
		t.Fatalf("err = %v, want ErrProfileInUse", err)
	}
	srv.Close()
	if err := checkProfileFree(context.Background(), dir); err != nil {
		t.Fatalf("stale DevToolsActivePort must not block: %v", err)
	}
	if err := checkProfileFree(context.Background(), t.TempDir()); err != nil {
		t.Fatalf("fresh profile: %v", err)
	}
}

func TestLaunchReal(t *testing.T) {
	if os.Getenv("DISCORD_WATCH_CHROME_TEST") == "" {
		t.Skip("set DISCORD_WATCH_CHROME_TEST=1 to launch real Chrome")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := Launch(ctx, Options{ProfileDir: filepath.Join(t.TempDir(), "profile"), DebugPort: 9333})
	if err != nil {
		t.Fatal(err)
	}
	w, err := c.OpenWindow(ctx, "test", "about:blank")
	if err != nil {
		t.Fatal(err)
	}
	if w.SessionID == "" || w.TargetID == "" {
		t.Fatalf("window = %+v", w)
	}
	if err := c.Reload(ctx, w); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	c.Close()
	if time.Since(start) > 5*time.Second {
		t.Fatalf("Close took %s; Chrome should exit promptly on SIGTERM", time.Since(start))
	}
	if _, err := Launch(ctx, Options{ChromePath: "/nonexistent/chrome", ProfileDir: t.TempDir(), DebugPort: 9334}); !errors.Is(err, ErrStart) {
		t.Fatalf("bad path err = %v, want ErrStart", err)
	}
}
