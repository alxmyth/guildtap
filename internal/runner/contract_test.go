package runner

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/internal/api"
	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/hub"
	"github.com/alxmyth/guildtap/internal/rules"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata/contract/expected-events.json")

const (
	contractGuild    = "111111111111111111"
	contractChannel  = "222222222222222222"
	contractMessages = 6 // frames.json's MESSAGE_CREATEs in the watched channel
)

// TestGatewayFramesToSSEContract feeds synthetic gateway payloads, compressed
// as one zlib-stream connection, through the window's gateway session, names
// cache, normalization, rules, hub and HTTP handler, and compares the message
// events an unfiltered SSE subscriber reads with a golden file. Run with
// -update to rewrite the golden file after an intended change.
func TestGatewayFramesToSSEContract(t *testing.T) {
	srv := httptest.NewUnstartedServer(nil)
	cfg := &config.Config{
		Watch: []config.Watch{{GuildID: contractGuild, ChannelIDs: []string{contractChannel}}},
		API:   config.API{Listen: srv.Listener.Addr().String()},
		Rules: []config.Rule{
			{Name: "release-notes", Pattern: "(?i)release"},
			{Name: "maintainers", RoleIDs: []string{"444444444444444444"}},
			{Name: "build-bot", ChannelIDs: []string{contractChannel}, AuthorIDs: []string{"888888888888888888"}},
			{Name: "docs-buttons", Pattern: "(?i)open docs"},
		},
	}
	rs, err := rules.Compile(cfg.Rules)
	if err != nil {
		t.Fatal(err)
	}
	h := hub.New(hub.Options{BufferSize: 16, MaxAge: time.Minute, QueueSize: 32, Logger: quiet})
	r := New(cfg, rs, h, quiet)
	t.Cleanup(r.resetWindows)
	handler, err := api.New(h, rs.Known, r.health).Handler(cfg.API.Listen)
	if err != nil {
		t.Fatal(err)
	}
	srv.Config.Handler = handler
	srv.Start()
	t.Cleanup(srv.Close)

	resp, err := srv.Client().Get(srv.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /events: %s", resp.Status)
	}
	events := make(chan sseFrame, 32)
	go readSSE(resp.Body, events)
	// The handshake status frame shows the subscription exists before any
	// message is published, so none can be missed.
	if f := nextFrame(t, events); f.event != "status" || f.id != "" {
		t.Fatalf("first frame = %+v, want the connection status", f)
	}

	payloads := readFramesFixture(t)
	win := &browser.Window{SessionID: "contract-session", Label: contractGuild}
	if !r.register(r.guilds[contractGuild], win) {
		t.Fatal("register refused the window")
	}
	r.WebSocketCreated(win, "ws1", gatewayURL)
	for _, f := range zlibFrames(t, payloads...) {
		r.WebSocketFrame(win, "ws1", 2, f, time.Now())
	}

	var got []any
	lastSeq := uint64(0)
	for len(got) < contractMessages {
		f := nextFrame(t, events)
		if f.event != "message" {
			continue // status transitions depend on timing, not on the frames
		}
		got = append(got, normalizeVolatile(t, f, h.BootID(), &lastSeq))
	}

	golden := filepath.Join("testdata", "contract", "expected-events.json")
	if *updateGolden {
		if err := os.WriteFile(golden, indentJSON(t, got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	var want []any
	if err := json.Unmarshal(b, &want); err != nil {
		t.Fatalf("%s: %v", golden, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SSE message events differ from %s (rerun with -update if intended); got:\n%s", golden, indentJSON(t, got))
	}
}

// indentJSON keeps <, > and & literal so the golden file reads like the
// Discord markup it holds.
func indentJSON(t *testing.T, v any) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// readFramesFixture returns each gateway payload of frames.json compacted to
// one line, as the gateway sends it.
func readFramesFixture(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "contract", "frames.json"))
	if err != nil {
		t.Fatal(err)
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(raw))
	for i, p := range raw {
		var buf bytes.Buffer
		if err := json.Compact(&buf, p); err != nil {
			t.Fatal(err)
		}
		out[i] = buf.String()
	}
	return out
}

// normalizeVolatile checks the per-run fields of a message event and replaces
// them with placeholders: the cursor must carry this hub's boot ID and grow,
// receivedAt must parse, and latencyMs must be positive (the fixture IDs date
// from 2024).
func normalizeVolatile(t *testing.T, f sseFrame, bootID string, lastSeq *uint64) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(f.data), &m); err != nil {
		t.Fatalf("message data %q: %v", f.data, err)
	}
	seq, err := strconv.ParseUint(strings.TrimPrefix(f.id, bootID+"-"), 10, 64)
	if err != nil || !strings.HasPrefix(f.id, bootID+"-") || seq <= *lastSeq || m["id"] != f.id {
		t.Fatalf("cursor %q (data id %v) after sequence %d, boot %s", f.id, m["id"], *lastSeq, bootID)
	}
	*lastSeq = seq
	if s, _ := m["receivedAt"].(string); s == "" {
		t.Fatalf("receivedAt = %v", m["receivedAt"])
	} else if _, err := time.Parse(time.RFC3339Nano, s); err != nil {
		t.Fatalf("receivedAt: %v", err)
	}
	if l, _ := m["latencyMs"].(float64); l <= 0 {
		t.Fatalf("latencyMs = %v", m["latencyMs"])
	}
	m["id"], m["receivedAt"], m["latencyMs"] = "CURSOR", "RECEIVED_AT", "LATENCY_MS"
	return m
}

type sseFrame struct{ id, event, data string }

// readSSE sends each event frame of an SSE body until the body ends.
func readSSE(body io.Reader, out chan<- sseFrame) {
	defer close(out)
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var cur sseFrame
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if cur != (sseFrame{}) {
				out <- cur
				cur = sseFrame{}
			}
		case strings.HasPrefix(line, "id: "):
			cur.id = line[len("id: "):]
		case strings.HasPrefix(line, "event: "):
			cur.event = line[len("event: "):]
		case strings.HasPrefix(line, "data: "):
			cur.data = line[len("data: "):]
		}
	}
}

func nextFrame(t *testing.T, events <-chan sseFrame) sseFrame {
	t.Helper()
	select {
	case f, ok := <-events:
		if !ok {
			t.Fatal("SSE stream ended early")
		}
		return f
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for an SSE frame")
	}
	return sseFrame{}
}
