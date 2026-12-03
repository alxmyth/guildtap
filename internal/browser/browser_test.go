package browser

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/alxmyth/guildtap/internal/cdp"
)

// fakeChromeEnv, when set, makes the test binary act as a fake Chrome (see
// runFakeChrome) so Launch and Close can be tested without a real browser.
const fakeChromeEnv = "GUILDTAP_FAKE_CHROME"

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeChromeEnv); mode != "" {
		runFakeChrome(mode, os.Args[1:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// runFakeChrome imitates fixed-port Chrome: it announces its debugger on
// stderr and does not write DevToolsActivePort. Failure modes exercise startup
// ownership checks and cleanup without depending on a real browser.
func runFakeChrome(mode string, args []string) {
	// Lifetime cap: a fake orphaned by a crashed test run exits on its own.
	go func() {
		time.Sleep(time.Minute)
		os.Exit(4)
	}()
	var port string
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, "--remote-debugging-port="); ok {
			port = v
		}
	}
	switch mode {
	case "exit0":
		return
	case "exit1":
		os.Exit(1)
	case "inherited-stderr":
		child := exec.Command(os.Args[0])
		child.Env = append(os.Environ(), fakeChromeEnv+"=hold-stderr")
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(3)
		}
		return
	case "hold-stderr":
		time.Sleep(4 * time.Second)
		return
	case "ignore-term":
		signal.Ignore(syscall.SIGTERM)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:"+port)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake chrome:", err)
		os.Exit(3)
	}
	endpoint := "ws://127.0.0.1:" + port + "/devtools/browser/x"
	switch mode {
	case "serve", "ignore-term":
		fmt.Fprintln(os.Stderr, debuggerPrefix+endpoint)
	case "fragmented":
		fmt.Fprint(os.Stderr, strings.Repeat("noise", 2000)+"\n")
		fmt.Fprint(os.Stderr, "discard this diagnostic\nDevTools listen")
		fmt.Fprintln(os.Stderr, "ing on "+endpoint)
	case "wrong-guid":
		fmt.Fprintln(os.Stderr, debuggerPrefix+strings.TrimSuffix(endpoint, "x")+"other")
	case "wrong-port":
		fmt.Fprintln(os.Stderr, debuggerPrefix+"ws://127.0.0.1:1/devtools/browser/x")
	case "no-announcement":
		fmt.Fprintln(os.Stderr, "unrelated Chrome diagnostics")
	default:
		fmt.Fprintf(os.Stderr, "fake chrome: unknown mode %q\n", mode)
		os.Exit(2)
	}
	http.Serve(ln, cdpHandler(&recorder{}, ""))
}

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

// TestRouteSPANavigationBeforeFrameNavigated checks that a history-API
// navigation is reported even when no Page.frameNavigated has arrived yet,
// as for a window opened (mainFrame = target ID) after its page loaded.
func TestRouteSPANavigationBeforeFrameNavigated(t *testing.T) {
	w := &Window{SessionID: "s2", TargetID: "t2", Label: "g2", mainFrame: "t2"}
	c := &Chrome{windows: map[string]*Window{"s2": w}}
	sink := &recSink{}
	c.route(ev("s2", "Page.navigatedWithinDocument", map[string]any{"frameId": "t2", "url": "https://discord.com/login"}), sink)
	c.route(ev("s2", "Page.navigatedWithinDocument", map[string]any{"frameId": "child", "url": "https://hcaptcha.com/x"}), sink)
	if !slices.Equal(sink.navigated, []string{"https://discord.com/login"}) {
		t.Errorf("navigated = %v", sink.navigated)
	}
}

// TestRouteCrashClosesTarget checks that a crashed window is reported once
// and its dead page closed.
func TestRouteCrashClosesTarget(t *testing.T) {
	client, rec := fakeChrome(t, "")
	w := &Window{SessionID: "s1", TargetID: "t1", Label: "g1", mainFrame: "t1"}
	c := &Chrome{client: client, windows: map[string]*Window{"s1": w}}
	sink := &recSink{}
	c.route(ev("", "Target.targetCrashed", map[string]any{"targetId": "t1", "status": "crashed", "errorCode": 1}), sink)
	if !slices.Equal(sink.lost, []string{"g1"}) {
		t.Errorf("lost = %v", sink.lost)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		calls := rec.snapshot()
		if len(calls) > 0 {
			if calls[0].method != "Target.closeTarget" || calls[0].params["targetId"] != "t1" {
				t.Fatalf("call = %+v, want Target.closeTarget for t1", calls[0])
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no Target.closeTarget sent for the crashed window")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// call is one CDP command the fake Chrome received.
type call struct {
	method    string
	sessionID string
	params    map[string]any
}

// recorder collects the fake's calls; the server goroutine writes and the
// test goroutine reads, so access is locked.
type recorder struct {
	mu    sync.Mutex
	calls []call
}

func (r *recorder) add(c call) {
	r.mu.Lock()
	r.calls = append(r.calls, c)
	r.mu.Unlock()
}

func (r *recorder) snapshot() []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func methods(calls []call) []string {
	var m []string
	for _, c := range calls {
		m = append(m, c.method)
	}
	return m
}

// noWindow, as cdpHandler's failMethod, refuses tabs as Chrome does while
// it has no window open.
const noWindow = "no window"

// cdpHandler serves /json/version and a CDP WebSocket that records every
// command and answers failMethod with a protocol error. It never touches
// testing.T: tests assert on the recorder from their own goroutine.
func cdpHandler(rec *recorder, failMethod string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			rec.add(call{req.Method, req.SessionID, req.Params})
			if req.Method == failMethod || failMethod == noWindow && req.Method == "Target.createTarget" && req.Params["newWindow"] == false {
				c.WriteJSON(map[string]any{"id": req.ID, "sessionId": req.SessionID,
					"error": map[string]any{"code": -32000, "message": "injected failure"}})
				continue
			}
			res := map[string]any{}
			switch req.Method {
			case "Target.createTarget":
				res["targetId"] = "t1"
			case "Target.attachToTarget":
				res["sessionId"] = "s1"
			case "Page.navigate":
				res["frameId"] = "f1"
			}
			c.WriteJSON(map[string]any{"id": req.ID, "sessionId": req.SessionID, "result": res})
		}
	})
}

// fakeChrome serves cdpHandler and returns a client connected to it.
func fakeChrome(t *testing.T, failMethod string) (*cdp.Client, *recorder) {
	t.Helper()
	rec := &recorder{}
	srv := httptest.NewServer(cdpHandler(rec, failMethod))
	t.Cleanup(srv.Close)
	ctx := context.Background()
	wsURL, err := cdp.BrowserWebSocketURL(ctx, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	client, err := cdp.Dial(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client, rec
}

// TestOpenWindowCommandSequence checks exactly which CDP commands a window
// costs, against a fake that records them.
func TestOpenWindowCommandSequence(t *testing.T) {
	client, rec := fakeChrome(t, "")
	ctx := context.Background()
	c := &Chrome{client: client, windows: map[string]*Window{}}
	w, err := c.OpenWindow(ctx, "g1", "about:blank")
	if err != nil {
		t.Fatal(err)
	}
	if w.mainFrame != "t1" {
		t.Errorf("mainFrame = %q, want the target ID t1", w.mainFrame)
	}
	if err := c.Navigate(ctx, w, "https://discord.com/channels/1/2"); err != nil {
		t.Fatal(err)
	}
	calls := rec.snapshot()
	want := []string{"Target.createTarget", "Target.attachToTarget", "Network.enable", "Page.enable", "Page.navigate"}
	if got := methods(calls); !slices.Equal(got, want) {
		t.Fatalf("methods = %v, want %v", got, want)
	}
	if calls[0].params["newWindow"] != true {
		t.Errorf("createTarget params = %v, want newWindow true", calls[0].params)
	}
	if calls[1].params["flatten"] != true || calls[1].params["targetId"] != "t1" {
		t.Errorf("attachToTarget params = %v, want flatten true, targetId t1", calls[1].params)
	}
	if calls[2].params["maxPostDataSize"] != float64(0) || calls[2].sessionID != "s1" {
		t.Errorf("Network.enable params = %v session = %q", calls[2].params, calls[2].sessionID)
	}
	if calls[3].sessionID != "s1" {
		t.Errorf("Page.enable session = %q", calls[3].sessionID)
	}
}

// TestOpenTabFallsBackToWindow checks that a tab opens in the current
// window, and as a new window when Chrome has none.
func TestOpenTabFallsBackToWindow(t *testing.T) {
	for _, tc := range []struct {
		name, fail string
		want       []any
	}{
		{"window open", "", []any{false}},
		{"no window", noWindow, []any{false, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, rec := fakeChrome(t, tc.fail)
			c := &Chrome{client: client, windows: map[string]*Window{}}
			if _, err := c.OpenTab(context.Background(), "g1", "about:blank"); err != nil {
				t.Fatal(err)
			}
			var got []any
			for _, call := range rec.snapshot() {
				if call.method == "Target.createTarget" {
					got = append(got, call.params["newWindow"])
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("createTarget newWindow = %v, want %v", got, tc.want)
			}
			if len(c.windows) != 1 {
				t.Errorf("registered windows = %v, want one", c.windows)
			}
		})
	}
}

// TestOpenWindowClosesTargetOnFailure checks that a window whose setup fails
// after createTarget is closed, not left open and untracked.
func TestOpenWindowClosesTargetOnFailure(t *testing.T) {
	for _, tc := range []struct {
		fail string
		want []string
	}{
		{"Target.attachToTarget", []string{"Target.createTarget", "Target.attachToTarget", "Target.closeTarget"}},
		{"Network.enable", []string{"Target.createTarget", "Target.attachToTarget", "Network.enable", "Target.closeTarget"}},
		{"Page.enable", []string{"Target.createTarget", "Target.attachToTarget", "Network.enable", "Page.enable", "Target.closeTarget"}},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			client, rec := fakeChrome(t, tc.fail)
			c := &Chrome{client: client, windows: map[string]*Window{}}
			if _, err := c.OpenWindow(context.Background(), "g1", "about:blank"); err == nil {
				t.Fatal("OpenWindow succeeded despite injected failure")
			}
			calls := rec.snapshot()
			if got := methods(calls); !slices.Equal(got, tc.want) {
				t.Fatalf("methods = %v, want %v", got, tc.want)
			}
			if last := calls[len(calls)-1]; last.params["targetId"] != "t1" {
				t.Errorf("closeTarget params = %v, want targetId t1", last.params)
			}
			if len(c.windows) != 0 {
				t.Errorf("failed window still registered: %v", c.windows)
			}
		})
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
	// Text that is not a port number must not choose the host probed.
	for _, bad := range []string{"80@127.0.0.1:" + port, "x", "0", "65536"} {
		os.WriteFile(filepath.Join(dir, "DevToolsActivePort"), []byte(bad+"\n/devtools/browser/abc\n"), 0o600)
		if err := checkProfileFree(context.Background(), dir); err != nil {
			t.Errorf("DevToolsActivePort naming %q: %v, want it ignored", bad, err)
		}
	}
	os.WriteFile(filepath.Join(dir, "DevToolsActivePort"), []byte(port+"\n/devtools/browser/abc\n"), 0o600)
	srv.Close()
	if err := checkProfileFree(context.Background(), dir); err != nil {
		t.Fatalf("stale DevToolsActivePort must not block: %v", err)
	}
	if err := checkProfileFree(context.Background(), t.TempDir()); err != nil {
		t.Fatalf("fresh profile: %v", err)
	}
}

// freePort returns a port nothing is listening on (at the time of the call).
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// launchFake launches the test binary as a fake Chrome in mode.
func launchFake(t *testing.T, mode string) (*Chrome, error) {
	t.Helper()
	t.Setenv(fakeChromeEnv, mode)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Launch(ctx, Options{ChromePath: os.Args[0], ProfileDir: t.TempDir(), DebugPort: freePort(t)})
	if c != nil {
		t.Cleanup(func() { c.Close() })
	}
	return c, err
}

func TestLaunchFake(t *testing.T) {
	c, err := launchFake(t, "serve")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Close took %s on a Chrome that honours SIGTERM", d)
	}
	select {
	case <-c.Exited():
	default:
		t.Fatal("Close returned before the process exited")
	}
}

func TestExitStatus(t *testing.T) {
	exited := make(chan struct{})
	close(exited)
	if got := (&Chrome{exited: exited}).ExitStatus(); got != "exit status 0" {
		t.Errorf("clean exit: ExitStatus = %q, want %q", got, "exit status 0")
	}
	if got := (&Chrome{exited: exited, exitErr: errors.New("signal: killed")}).ExitStatus(); got != "signal: killed" {
		t.Errorf("killed: ExitStatus = %q, want %q", got, "signal: killed")
	}
}

func TestLaunchExitBeforeDebugPort(t *testing.T) {
	if _, err := launchFake(t, "exit0"); !errors.Is(err, ErrProfileInUse) {
		t.Fatalf("err = %v, want ErrProfileInUse", err)
	}
}

func TestLaunchRejectsWrongEndpoint(t *testing.T) {
	for _, mode := range []string{"wrong-guid", "wrong-port"} {
		t.Run(mode, func(t *testing.T) {
			_, err := launchFake(t, mode)
			if err == nil || !strings.Contains(err.Error(), "debugger") {
				t.Fatalf("err = %v, want debugger attestation failure", err)
			}
		})
	}
}

func TestLaunchFragmentedAnnouncement(t *testing.T) {
	c, err := launchFake(t, "fragmented")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLaunchEarlyFailure(t *testing.T) {
	_, err := launchFake(t, "exit1")
	if err == nil || errors.Is(err, ErrProfileInUse) {
		t.Fatalf("err = %v, want early process failure", err)
	}
}

func TestLaunchInheritedStderr(t *testing.T) {
	start := time.Now()
	_, err := launchFake(t, "inherited-stderr")
	if !errors.Is(err, ErrProfileInUse) {
		t.Fatalf("err = %v, want profile handoff", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("startup waited for descendant to release stderr")
	}
}

func TestLaunchCancellation(t *testing.T) {
	t.Setenv(fakeChromeEnv, "no-announcement")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()
	port := freePort(t)
	finished := make(chan error, 1)
	go func() {
		_, err := Launch(ctx, Options{ChromePath: os.Args[0], ProfileDir: dir, DebugPort: port})
		finished <- err
	}()
	// Cancel only once the child is running and serving, so this tests cleanup
	// after startup rather than just rejecting an already canceled context.
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 50*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fake did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context cancellation", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Launch did not stop on cancellation")
	}
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatal("fake still serves after canceled Launch")
	}
}

func TestLaunchPortInUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv(fakeChromeEnv, "serve")
	_, err = Launch(context.Background(), Options{ChromePath: os.Args[0], ProfileDir: t.TempDir(), DebugPort: ln.Addr().(*net.TCPAddr).Port})
	if !errors.Is(err, ErrPortInUse) {
		t.Fatalf("err = %v, want ErrPortInUse", err)
	}
}

func TestLaunchBadPath(t *testing.T) {
	_, err := Launch(context.Background(), Options{ChromePath: "/nonexistent/chrome", ProfileDir: t.TempDir(), DebugPort: freePort(t)})
	if !errors.Is(err, ErrStart) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want ErrStart wrapping the missing file", err)
	}
}

func TestCloseAfterExit(t *testing.T) {
	c, err := launchFake(t, "serve")
	if err != nil {
		t.Fatal(err)
	}
	c.cmd.Process.Kill()
	<-c.Exited()
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close took %s on an exited Chrome", d)
	}
}

func TestCloseKillsAfterTimeout(t *testing.T) {
	old := killTimeout
	killTimeout = 300 * time.Millisecond
	t.Cleanup(func() { killTimeout = old })
	c, err := launchFake(t, "ignore-term")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d := time.Since(start)
	// On Windows Close kills at once, with no SIGTERM grace period.
	if (runtime.GOOS != "windows" && d < killTimeout) || d > 5*time.Second {
		t.Fatalf("Close took %s, want just over killTimeout %s", d, killTimeout)
	}
	select {
	case <-c.Exited():
	default:
		t.Fatal("Close returned before the process exited")
	}
}

func TestLaunchReal(t *testing.T) {
	if os.Getenv("GUILDTAP_CHROME_TEST") == "" {
		t.Skip("set GUILDTAP_CHROME_TEST=1 to launch real Chrome")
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
