package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// fakeChromeRelay, when set to an address, makes the test binary act as a
// fake Chrome: it announces its debugger like Chrome does, then relays every
// connection to that address, where the test serves CDP in process.
const fakeChromeRelay = "GUILDTAP_CMD_FAKE_CHROME"

func TestMain(m *testing.M) {
	if addr := os.Getenv(fakeChromeRelay); addr != "" {
		relayFakeChrome(addr, os.Args[1:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func relayFakeChrome(target string, args []string) {
	// Lifetime cap: a fake orphaned by a crashed test run exits on its own.
	time.AfterFunc(time.Minute, func() { os.Exit(4) })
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

// fakeChrome answers every CDP command with success and reports a navigation
// after answering it.
type fakeChrome struct {
	mu     sync.Mutex
	conn   *websocket.Conn
	opened bool // a window is open and navigated
}

// newFakeChrome starts a fake and returns the flags that make login or spike
// launch it.
func newFakeChrome(t *testing.T) (*fakeChrome, []string) {
	t.Helper()
	fake := &fakeChrome{}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	t.Setenv(fakeChromeRelay, srv.Listener.Addr().String())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	return fake, []string{"--chrome", os.Args[0], "--profile", t.TempDir(), "--port", strconv.Itoa(port)}
}

func (f *fakeChrome) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/json/version" {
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
	login := false
	for {
		var req struct {
			ID     int64          `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if c.ReadJSON(&req) != nil {
			return
		}
		res := map[string]any{"targetId": "t1", "sessionId": "s1", "product": "Chrome/1"}
		if c.WriteJSON(map[string]any{"id": req.ID, "result": res}) != nil {
			return
		}
		if req.Method == "Page.navigate" {
			frame := map[string]any{"id": "f1", "url": req.Params["url"]}
			if c.WriteJSON(map[string]any{"sessionId": "s1", "method": "Page.frameNavigated", "params": map[string]any{"frame": frame}}) != nil {
				return
			}
		}
		// login opens its page directly; spike opens about:blank and then
		// navigates.
		login = login || req.Method == "Target.createTarget" && req.Params["url"] != "about:blank"
		if req.Method == "Page.navigate" || login && req.Method == "Page.enable" {
			f.mu.Lock()
			f.opened = true
			f.mu.Unlock()
		}
	}
}

func (f *fakeChrome) waitOpened(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		f.mu.Lock()
		opened := f.opened
		f.mu.Unlock()
		if opened {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no window was opened")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// drop ends the CDP connection while Chrome stays up.
func (f *fakeChrome) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conn.Close()
}
