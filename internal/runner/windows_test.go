package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/alxmyth/guildtap/internal/browser"
)

// fakeChromeRelay, when set to an address, makes the test binary act as a
// fake Chrome: it announces its debugger like Chrome does, then relays every
// connection to that address, where the test serves CDP in process.
const fakeChromeRelay = "GUILDTAP_RUNNER_FAKE_CHROME"

func TestMain(m *testing.M) {
	if addr := os.Getenv(fakeChromeRelay); addr != "" {
		runFakeChrome(addr, os.Args[1:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runFakeChrome(target string, args []string) {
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
	ln, err := net.Listen("tcp", "127.0.0.1:"+port)
	if err != nil {
		os.Exit(3)
	}
	fmt.Fprintln(os.Stderr, "DevTools listening on ws://127.0.0.1:"+port+"/devtools/browser/x")
	for {
		in, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer in.Close()
			out, err := net.Dial("tcp", target)
			if err != nil {
				return
			}
			defer out.Close()
			go io.Copy(out, in)
			io.Copy(in, out)
		}()
	}
}

// cdpFake answers the commands the runner sends, records their methods, and
// fails the first Page.navigate the way Chrome reports a page that cannot
// load. Closing a target reports it detached, as Chrome does.
type cdpFake struct {
	mu        sync.Mutex
	methods   []string
	navigates int
	targets   int
	conn      *websocket.Conn
}

func (f *cdpFake) seen(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, m := range f.methods {
		if m == method {
			n++
		}
	}
	return n
}

func (f *cdpFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/json/version" {
		// Launch checks that the debugger answering is the one announced.
		json.NewEncoder(w).Encode(map[string]string{"webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/browser/x"})
		return
	}
	c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close()
	f.mu.Lock()
	f.conn = c
	f.mu.Unlock()
	for {
		var req struct {
			ID     int64          `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if c.ReadJSON(&req) != nil {
			return
		}
		f.mu.Lock()
		f.methods = append(f.methods, req.Method)
		res := map[string]any{}
		var event map[string]any
		switch req.Method {
		case "Target.createTarget":
			f.targets++
			res["targetId"] = fmt.Sprintf("t%d", f.targets)
		case "Target.attachToTarget":
			res["sessionId"] = "s" + strings.TrimPrefix(req.Params["targetId"].(string), "t")
		case "Page.navigate":
			f.navigates++
			if f.navigates == 1 {
				res["errorText"] = "net::ERR_INTERNET_DISCONNECTED"
			}
		case "Target.closeTarget":
			id := req.Params["targetId"].(string)
			event = map[string]any{"method": "Target.detachedFromTarget",
				"params": map[string]any{"sessionId": "s" + strings.TrimPrefix(id, "t"), "targetId": id}}
		}
		f.mu.Unlock()
		if c.WriteJSON(map[string]any{"id": req.ID, "result": res}) != nil {
			return
		}
		if event != nil && c.WriteJSON(event) != nil {
			return
		}
	}
}

// drop ends the CDP connection, as a Chrome whose debugger goes away.
func (f *cdpFake) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conn != nil {
		f.conn.Close()
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestRunWindowsSupervision runs runWindows against a fake Chrome: a tab
// whose page fails to load is closed and reopened without a relaunch, a
// reload reaches Chrome, and a dropped CDP connection ends runWindows with
// every session closed.
func TestRunWindowsSupervision(t *testing.T) {
	fake := &cdpFake{}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	t.Setenv(fakeChromeRelay, srv.Listener.Addr().String())

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lctx, lcancel := context.WithTimeout(ctx, 20*time.Second)
	chrome, err := browser.Launch(lctx, browser.Options{ChromePath: os.Args[0], ProfileDir: t.TempDir(), DebugPort: port})
	lcancel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { chrome.Close() })

	r, _ := newTestRunner(t, testConfig())
	done := make(chan error, 1)
	go func() { done <- r.runWindows(ctx, chrome) }()

	// The first navigation fails; the tab is closed, reported lost and
	// reopened after windowSpacing, with no relaunch in between.
	waitFor(t, "the failed tab to be reopened and loaded", func() bool { return fake.seen("Page.navigate") >= 2 })
	if n := fake.seen("Target.closeTarget"); n != 1 {
		t.Errorf("closeTarget calls = %d, want 1", n)
	}
	if n := fake.seen("Target.createTarget"); n != 2 {
		t.Errorf("createTarget calls = %d, want 2", n)
	}
	select {
	case err := <-done:
		t.Fatalf("runWindows ended after a page failed to load: %v", err)
	default:
	}
	waitFor(t, "the reopened tab to register", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.guilds["111"].window != nil
	})

	before := fake.seen("Page.reload")
	r.reload(ctx, chrome, []string{"111"})
	if fake.seen("Page.reload") <= before {
		t.Error("reload did not reach Chrome")
	}

	fake.drop()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "cdp connection ended") {
			t.Errorf("runWindows = %v, want the CDP connection's end", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runWindows did not return after the CDP connection dropped")
	}
	r.mu.Lock()
	open := len(r.bySession)
	win, session := r.guilds["111"].window, r.guilds["111"].session
	r.mu.Unlock()
	if open != 0 || win != nil || session != nil {
		t.Errorf("after runWindows: %d sessions, window %v, session %v; want none", open, win, session)
	}
	if n := fake.seen("Page.enable"); n != 2 {
		t.Errorf("Page.enable calls = %d, want one per tab", n)
	}
}
