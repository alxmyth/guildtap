package browser

import (
	"fmt"
	"strings"
	"testing"
)

func TestDebuggerAnnouncement(t *testing.T) {
	const endpoint = "ws://127.0.0.1:9223/devtools/browser/abc-123"
	a := newDebuggerAnnouncement(9223)
	// Oversized lines must be discarded through their newline, even if their
	// suffix looks like an announcement. Split the valid line across writes.
	parts := []string{
		strings.Repeat("x", 5000), debuggerPrefix + endpoint + "\n",
		"unrelated diagnostic\nDevTools listen", "ing on ws://127.0.0.1:",
		"9223/devtools/browser/abc-123\r\n",
	}
	for _, part := range parts {
		if n, err := a.Write([]byte(part)); n != len(part) || err != nil {
			t.Fatalf("Write = %d, %v", n, err)
		}
		if len(a.line) > 4096 {
			t.Fatal("unbounded stderr line")
		}
	}
	select {
	case got := <-a.ready:
		if got.err != nil || got.wsURL != endpoint || got.base != "http://127.0.0.1:9223" {
			t.Fatalf("endpoint = %+v", got)
		}
	default:
		t.Fatal("no announcement")
	}
	// Repeated announcements cannot block the stderr drain or replace the
	// first endpoint used for attestation.
	for range 10 {
		fmt.Fprintln(a, debuggerPrefix+endpoint)
	}
	if len(a.ready) != 0 {
		t.Fatal("accepted a second announcement")
	}
}

func TestDebuggerAnnouncementIgnoresBogusLines(t *testing.T) {
	a := newDebuggerAnnouncement(9223)
	fmt.Fprintln(a, "diagnostic contains "+debuggerPrefix+"ws://127.0.0.1:9223/devtools/browser/x")
	if len(a.ready) != 0 {
		t.Fatal("accepted announcement embedded in diagnostics")
	}
}

func TestParseDebuggerEndpoint(t *testing.T) {
	for _, raw := range []string{
		"ws://127.0.0.1:9223/devtools/browser/abc-123",
		"ws://[::1]:9223/devtools/browser/abc-123",
	} {
		if got := parseDebuggerEndpoint(raw, 9223); got.err != nil {
			t.Errorf("%q rejected: %v", raw, got.err)
		}
	}
	for _, raw := range []string{
		"ws://127.0.0.1:1/devtools/browser/x",
		"ws://127.0.0.1/devtools/browser/x",
		"ws://example.com:9223/devtools/browser/x",
		"ws://localhost:9223/devtools/browser/x",
		"ws://192.0.2.1:9223/devtools/browser/x",
		"wss://127.0.0.1:9223/devtools/browser/x",
		"ws://user@127.0.0.1:9223/devtools/browser/x",
		"ws://127.0.0.1:9223/devtools/page/x",
		"ws://127.0.0.1:9223/devtools/browser/",
		"ws://127.0.0.1:9223/devtools/browser/x/y",
		"ws://127.0.0.1:9223/devtools/browser/x?foo=bar",
		"ws://127.0.0.1:9223/devtools/browser/x#bar",
		"ws://127.0.0.1:9223/devtools/browser/%78",
		"ws://127.0.0.1:9223/devtools/browser/x trailing",
		"not a URL",
	} {
		t.Run(raw, func(t *testing.T) {
			if got := parseDebuggerEndpoint(raw, 9223); got.err == nil {
				t.Fatalf("accepted %q", raw)
			}
		})
	}
}
