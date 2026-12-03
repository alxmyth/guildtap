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

// navReply is how the fake answers one Page.navigate.
type navReply struct {
	errorText string // the page failed to load, as Chrome reports it
	gone      bool   // the tab was closed meanwhile: a protocol error
	hang      bool   // no answer at all
}

// cdpFake answers the commands the runner sends and records their methods.
// navigate, when set, chooses the answer to the n-th Page.navigate (from 1);
// otherwise every navigation succeeds. Closing a target reports it
// detached, as Chrome does; closing one that is gone is a protocol error.
// closeRefused makes every close a protocol error other than "no target",
// with the tab left open.
type cdpFake struct {
	mu           sync.Mutex
	methods      []string
	targets      int
	gone         map[string]bool // target IDs
	navigate     func(n int) navReply
	closeRefused bool
	conn         *websocket.Conn
}

func (f *cdpFake) seen(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seenLocked(method)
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
			ID        int64          `json:"id"`
			SessionID string         `json:"sessionId"`
			Method    string         `json:"method"`
			Params    map[string]any `json:"params"`
		}
		if c.ReadJSON(&req) != nil {
			return
		}
		f.mu.Lock()
		f.methods = append(f.methods, req.Method)
		reply := map[string]any{"id": req.ID}
		res := map[string]any{}
		var event map[string]any
		switch req.Method {
		case "Target.createTarget":
			f.targets++
			res["targetId"] = fmt.Sprintf("t%d", f.targets)
		case "Target.attachToTarget":
			res["sessionId"] = "s" + strings.TrimPrefix(req.Params["targetId"].(string), "t")
		case "Page.navigate":
			var nav navReply
			if f.navigate != nil {
				nav = f.navigate(f.seenLocked("Page.navigate"))
			}
			switch {
			case nav.hang:
				reply = nil
			case nav.gone:
				if f.gone == nil {
					f.gone = map[string]bool{}
				}
				f.gone["t"+strings.TrimPrefix(req.SessionID, "s")] = true
				reply["error"] = map[string]any{"code": -32001, "message": "Session with given id not found."}
			case nav.errorText != "":
				res["errorText"] = nav.errorText
			}
		case "Target.closeTarget":
			id := req.Params["targetId"].(string)
			if f.closeRefused {
				reply["error"] = map[string]any{"code": -32000, "message": "Internal error"}
			} else if f.gone[id] {
				reply["error"] = map[string]any{"code": -32602, "message": "No target with given id found"}
			} else {
				event = map[string]any{"method": "Target.detachedFromTarget",
					"params": map[string]any{"sessionId": "s" + strings.TrimPrefix(id, "t"), "targetId": id}}
			}
		}
		if reply != nil && reply["error"] == nil {
			reply["result"] = res
		}
		f.mu.Unlock()
		if reply != nil && c.WriteJSON(reply) != nil {
			return
		}
		if event != nil && c.WriteJSON(event) != nil {
			return
		}
	}
}

// seenLocked is seen with f.mu held.
func (f *cdpFake) seenLocked(method string) int {
	n := 0
	for _, m := range f.methods {
		if m == method {
			n++
		}
	}
	return n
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

// testSpacing is the windowSpacing of runFake's Runner. The real one would
// have every reopen take seconds.
const testSpacing = 100 * time.Millisecond

// runFake launches a fake Chrome served by fake and runs a test Runner's
// windows in it, with short waits, until cancel or the end of the test, which
// waits for runWindows to return. done receives what runWindows returns.
func runFake(t *testing.T, fake *cdpFake, loadBackoff time.Duration) (r *Runner, chrome *browser.Chrome, done chan error, cancel context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	t.Setenv(fakeChromeRelay, srv.Listener.Addr().String())

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()

	lctx, lcancel := context.WithTimeout(ctx, 20*time.Second)
	chrome, err = browser.Launch(lctx, browser.Options{ChromePath: os.Args[0], ProfileDir: t.TempDir(), DebugPort: port})
	lcancel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { chrome.Close() })

	r, _ = newTestRunner(t, testConfig())
	r.windowSpacing, r.loadBackoff = testSpacing, []time.Duration{loadBackoff}
	done = make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- r.runWindows(ctx, chrome)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	return r, chrome, done, cancel
}

// TestRunWindowsSupervision runs runWindows against a fake Chrome: a tab
// whose page fails to load is closed and reopened without a relaunch, a
// reload reaches Chrome, and a dropped CDP connection ends runWindows with
// every session closed.
func TestRunWindowsSupervision(t *testing.T) {
	fake := &cdpFake{navigate: func(n int) navReply {
		if n == 1 {
			return navReply{errorText: "net::ERR_INTERNET_DISCONNECTED"}
		}
		return navReply{}
	}}
	r, chrome, done, _ := runFake(t, fake, 0)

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
	r.reload(t.Context(), chrome, []string{"111"})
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

// A shutdown during a navigation ends runWindows cleanly: the tab is not
// treated as one that failed to load, so it is not closed, and no error is
// returned.
func TestRunWindowsShutdownMidNavigate(t *testing.T) {
	fake := &cdpFake{navigate: func(int) navReply { return navReply{hang: true} }}
	_, _, done, cancel := runFake(t, fake, 0)

	waitFor(t, "the navigation to start", func() bool { return fake.seen("Page.navigate") == 1 })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("runWindows = %v after a shutdown, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runWindows did not return after the shutdown")
	}
	if n := fake.seen("Target.closeTarget"); n != 0 {
		t.Errorf("closeTarget calls = %d during a shutdown, want 0", n)
	}
}

// A tab closed while it navigates, whose loss Chrome has not yet reported
// when the navigation fails, is reopened alone: Chrome answered, so it is
// not relaunched.
func TestRunWindowsTabGoneMidNavigate(t *testing.T) {
	fake := &cdpFake{navigate: func(n int) navReply { return navReply{gone: n == 1} }}
	r, _, done, _ := runFake(t, fake, 0)

	waitFor(t, "the gone tab to be reopened and loaded", func() bool { return fake.seen("Page.navigate") >= 2 })
	select {
	case err := <-done:
		t.Fatalf("runWindows ended after a tab was closed mid-navigation: %v", err)
	default:
	}
	if n := fake.seen("Target.createTarget"); n != 2 {
		t.Errorf("createTarget calls = %d, want 2", n)
	}
	waitFor(t, "the reopened tab to register", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.guilds["111"].window != nil && len(r.bySession) == 1
	})
}

// A close that Chrome refuses for a reason other than a missing target may
// leave the tab open, so the session ends, relaunching Chrome, rather than
// opening a second tab for the guild beside an untracked one.
func TestRunWindowsRefusedCloseEndsSession(t *testing.T) {
	fake := &cdpFake{closeRefused: true,
		navigate: func(int) navReply { return navReply{errorText: "net::ERR_INTERNET_DISCONNECTED"} }}
	r, _, done, _ := runFake(t, fake, 0)

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "closing the tab") {
			t.Errorf("runWindows = %v, want the refused close", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runWindows did not return after Chrome refused to close a tab")
	}
	if n := fake.seen("Target.createTarget"); n != 1 {
		t.Errorf("createTarget calls = %d, want 1 (no second tab)", n)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.lostEarly) != 0 {
		t.Errorf("lostEarly = %v after a refused close, want empty", r.lostEarly)
	}
}

// A page that keeps failing to load, as for as long as the network is
// down, is not reopened every windowSpacing: each failure in a row waits a
// loadBackoff step longer.
func TestRunWindowsBacksOffAPageThatKeepsFailing(t *testing.T) {
	const step = 2 * time.Second // well over runWindows' 1 s ticker
	fake := &cdpFake{navigate: func(int) navReply { return navReply{errorText: "net::ERR_INTERNET_DISCONNECTED"} }}
	_, _, done, _ := runFake(t, fake, step)

	waitFor(t, "the failed tab to be closed", func() bool { return fake.seen("Target.closeTarget") == 1 })
	closed := time.Now()
	waitFor(t, "the failed tab to be reopened", func() bool { return fake.seen("Target.createTarget") >= 2 })
	// The wait runs from when the open returned, just after the close, so
	// allow a little slack below windowSpacing + step.
	if waited, want := time.Since(closed), testSpacing+step-200*time.Millisecond; waited < want {
		t.Errorf("reopened %v after the failed load, want at least %v (windowSpacing + backoff step)", waited, want)
	}
	select {
	case err := <-done:
		t.Fatalf("runWindows ended after a page failed to load: %v", err)
	default:
	}
}
