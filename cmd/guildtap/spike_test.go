package main

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/snowflake"
)

// secret marks fixture values that must never reach a JSONL record or a
// printed line.
const secret = "SECRET"

func recordKeys(rec map[string]any) []string { return slices.Sorted(maps.Keys(rec)) }

// encode returns the record as the JSONL writer would write it.
func encode(t *testing.T, rec map[string]any) string {
	t.Helper()
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}
	return string(b)
}

func assertRedacted(t *testing.T, rec map[string]any, line string) {
	t.Helper()
	if b := encode(t, rec); strings.Contains(b, secret) || strings.Contains(line, secret) {
		t.Errorf("payload leaked\nrecord: %s\nline:   %s", b, line)
	}
}

func TestSentFrameEvidenceKeepsOnlyTheOp(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		op      int
		printed bool
	}{
		{"identify", `{"op":2,"d":{"token":"SECRET-TOKEN","capabilities":16381,"properties":{"os":"Mac OS X","browser":"Chrome"},"presence":{"status":"online"},"client_state":{"guild_versions":{}}}}`, 2, true},
		{"resume", `{"op":6,"d":{"token":"SECRET-TOKEN","session_id":"SECRET-SESSION","seq":1337}}`, 6, true},
		{"heartbeat", `{"op":1,"d":1337}`, 1, false},
		{"other op", `{"op":3,"d":{"status":"SECRET-STATUS"}}`, 3, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, line, ok := sentFrameEvidence("1000", 1, []byte(tt.payload))
			if !ok {
				t.Fatal("frame not recorded")
			}
			if got, want := recordKeys(rec), []string{"event", "op", "window"}; !slices.Equal(got, want) {
				t.Errorf("record keys = %v, want %v", got, want)
			}
			if rec["op"] != tt.op {
				t.Errorf("op = %v, want %d", rec["op"], tt.op)
			}
			if printed := line != ""; printed != tt.printed {
				t.Errorf("line = %q, want printed %v", line, tt.printed)
			}
			assertRedacted(t, rec, line)
		})
	}
}

func TestSentFrameEvidenceKeepsOnlyGuildIDsOfSubscriptions(t *testing.T) {
	payload := `{"op":37,"d":{"subscriptions":{"222":{"typing":true,"channels":{"333":[[0,99]]}},"111":{"activities":true}}}}`
	rec, line, ok := sentFrameEvidence("1000", 1, []byte(payload))
	if !ok {
		t.Fatal("op 37 not recorded")
	}
	if got, want := recordKeys(rec), []string{"event", "guilds", "op", "window"}; !slices.Equal(got, want) {
		t.Errorf("record keys = %v, want %v", got, want)
	}
	if got, _ := rec["guilds"].([]string); !slices.Equal(got, []string{"111", "222"}) {
		t.Errorf("guilds = %v, want [111 222]", rec["guilds"])
	}
	b := encode(t, rec)
	for _, detail := range []string{"333", "typing", "activities"} {
		if strings.Contains(b, detail) || strings.Contains(line, detail) {
			t.Errorf("subscription detail %q leaked\nrecord: %s\nline:   %s", detail, b, line)
		}
	}
}

func TestSentFrameEvidenceSkipsNonGatewayFrames(t *testing.T) {
	tests := []struct {
		name    string
		opcode  int
		payload string
	}{
		{"binary frame", 2, `{"op":2,"d":{"token":"SECRET-TOKEN"}}`},
		{"not json", 1, `SECRET-TOKEN`},
		{"non-numeric op", 1, `{"op":"init","encoded_public_key":"SECRET-KEY"}`},
		{"no op", 1, `{}`},
		{"null op", 1, `{"op":null,"d":{"token":"SECRET-TOKEN"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if rec, line, ok := sentFrameEvidence("1000", tt.opcode, []byte(tt.payload)); ok || rec != nil || line != "" {
				t.Errorf("got (%v, %q, %v), want nothing recorded", rec, line, ok)
			}
		})
	}
}

func TestDispatchEvidenceKeepsOnlyTheSizeOfReady(t *testing.T) {
	data := []byte(`{"v":9,"user":{"email":"SECRET@example.com","phone":"SECRET-PHONE"},"session_id":"SECRET-SESSION","auth_token":"SECRET-TOKEN"}`)
	for _, typ := range []string{"READY", "READY_SUPPLEMENTAL"} {
		t.Run(typ, func(t *testing.T) {
			rec, line := dispatchEvidence("1000", gateway.Dispatch{Type: typ, Seq: 1, Data: data, ReceivedAt: time.Now()})
			if got, want := recordKeys(rec), []string{"bytes", "event", "seq", "type", "window"}; !slices.Equal(got, want) {
				t.Errorf("record keys = %v, want %v", got, want)
			}
			if rec["bytes"] != len(data) {
				t.Errorf("bytes = %v, want %d", rec["bytes"], len(data))
			}
			assertRedacted(t, rec, line)
		})
	}
}

func TestDispatchEvidenceKeepsFullMessages(t *testing.T) {
	const id = "175928847299117063"
	created, err := snowflake.Time(id)
	if err != nil {
		t.Fatal(err)
	}
	data := `{"id":"` + id + `","channel_id":"2000","guild_id":"1000","content":"hello","author":{"username":"bot"},"embeds":[{"url":"https://example.com/item"}],"components":[],"attachments":[]}`
	for _, typ := range []string{"MESSAGE_CREATE", "MESSAGE_UPDATE"} {
		t.Run(typ, func(t *testing.T) {
			rec, line := dispatchEvidence("1000", gateway.Dispatch{Type: typ, Seq: 7, Data: []byte(data), ReceivedAt: created.Add(1500 * time.Millisecond)})
			if got, _ := rec["data"].(json.RawMessage); string(got) != data {
				t.Errorf("data = %s, want the full message", got)
			}
			if rec["latencyMs"] != int64(1500) {
				t.Errorf("latencyMs = %v, want 1500", rec["latencyMs"])
			}
			if !strings.Contains(line, "latency=1500ms") {
				t.Errorf("line %q lacks the latency", line)
			}
		})
	}
}

func TestDispatchEvidenceFlagsPassiveUpdates(t *testing.T) {
	data := []byte(`{"guild_id":"3000","channels":[{"id":"SECRET-CHANNEL","last_message_id":"1"}]}`)
	rec, line := dispatchEvidence("1000", gateway.Dispatch{Type: "PASSIVE_UPDATE_V2", Seq: 3, Data: data})
	if got, want := recordKeys(rec), []string{"event", "guildId", "seq", "type", "window"}; !slices.Equal(got, want) {
		t.Errorf("record keys = %v, want %v", got, want)
	}
	if rec["guildId"] != "3000" {
		t.Errorf("guildId = %v, want 3000", rec["guildId"])
	}
	if !strings.Contains(line, "NOT subscribed") {
		t.Errorf("line %q does not flag the missing subscription", line)
	}
	assertRedacted(t, rec, line)
}

func TestDispatchEvidenceKeepsOnlyTheTypeOfOtherDispatches(t *testing.T) {
	data := []byte(`{"guild_id":"1000","user_id":"SECRET-USER"}`)
	rec, line := dispatchEvidence("1000", gateway.Dispatch{Type: "TYPING_START", Seq: 4, Data: data})
	if got, want := recordKeys(rec), []string{"event", "seq", "type", "window"}; !slices.Equal(got, want) {
		t.Errorf("record keys = %v, want %v", got, want)
	}
	assertRedacted(t, rec, line)
}

func TestHCaptchaEvidenceKeepsOnlyHostAndPath(t *testing.T) {
	rec, line, ok := hcaptchaEvidence("1000", "https://api.hcaptcha.com/getcaptcha/site-key?s=SECRET-QUERY#SECRET-FRAGMENT")
	if !ok {
		t.Fatal("hCaptcha request not recorded")
	}
	if got, want := recordKeys(rec), []string{"event", "host", "path", "window"}; !slices.Equal(got, want) {
		t.Errorf("record keys = %v, want %v", got, want)
	}
	if rec["host"] != "api.hcaptcha.com" || rec["path"] != "/getcaptcha/site-key" {
		t.Errorf("host, path = %v, %v; want api.hcaptcha.com, /getcaptcha/site-key", rec["host"], rec["path"])
	}
	assertRedacted(t, rec, line)
}

func TestHCaptchaEvidenceMatchesOnHost(t *testing.T) {
	tests := []struct {
		url  string
		want bool
	}{
		{"https://hcaptcha.com/1/api.js?render=explicit", true},
		{"https://newassets.hcaptcha.com/captcha/v1/hcaptcha.js", true},
		{"https://discord.com/api/v9/science?ref=hcaptcha.com", false},
		{"https://hcaptcha.com.example.net/1/api.js", false},
		{"https://nothcaptcha.com/1/api.js", false},
	}
	for _, tt := range tests {
		if _, _, ok := hcaptchaEvidence("1000", tt.url); ok != tt.want {
			t.Errorf("hcaptchaEvidence(%q) recorded = %v, want %v", tt.url, ok, tt.want)
		}
	}
}

func TestNavigationEvidenceDropsQueryAndFragment(t *testing.T) {
	tests := []struct{ url, want string }{
		{"https://discord.com/reset?token=SECRET-QUERY#token=SECRET-FRAGMENT", "https://discord.com/reset"},
		{"https://discord.com/verify#token=SECRET-FRAGMENT?x=SECRET", "https://discord.com/verify"},
		{"https://discord.com/channels/1000/2000", "https://discord.com/channels/1000/2000"},
		{"about:blank", "about:blank"},
		{"https://SECRET-USER:SECRET-PASS@discord.com/login", "https://discord.com/login"},
	}
	for _, tt := range tests {
		rec, line := navigationEvidence("1000", tt.url)
		if got, want := recordKeys(rec), []string{"event", "url", "window"}; !slices.Equal(got, want) {
			t.Errorf("record keys = %v, want %v", got, want)
		}
		if rec["url"] != tt.want || line != "[1000] navigated: "+tt.want {
			t.Errorf("navigationEvidence(%q) = %v, %q; want url %q", tt.url, rec["url"], line, tt.want)
		}
		assertRedacted(t, rec, line)
	}
}

func TestSummaryEvidenceAges(t *testing.T) {
	now := time.Now()
	rec, line := summaryEvidence("1000", 0, map[string]int{}, time.Time{}, time.Time{}, now)
	if b := encode(t, rec); !strings.Contains(b, `"lastFrameAgeS":null`) || !strings.Contains(b, `"lastAckAgeS":null`) {
		t.Errorf("before any frame or ACK the ages must be null, got %s", b)
	}
	if !strings.Contains(line, "lastFrame=never lastACK=never") {
		t.Errorf("line %q does not say never", line)
	}
	rec, line = summaryEvidence("1000", 3, map[string]int{"MESSAGE_CREATE": 1}, now.Add(-2*time.Second), now.Add(-30*time.Second), now)
	if rec["lastFrameAgeS"] != 2.0 || rec["lastAckAgeS"] != 30.0 {
		t.Errorf("ages = %v, %v; want 2, 30", rec["lastFrameAgeS"], rec["lastAckAgeS"])
	}
	if !strings.Contains(line, "frames=3 lastFrame=2s ago lastACK=30s ago") {
		t.Errorf("line %q lacks the ages", line)
	}
}

// readRecords returns the JSONL records written to path.
func readRecords(t *testing.T, path string) []map[string]any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var recs []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(l), &rec); err != nil {
			t.Fatalf("record %q: %v", l, err)
		}
		recs = append(recs, rec)
	}
	return recs
}

func TestLostWindowGetsOneLastSummary(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "spike-*.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := &jsonlWriter{f: f}
	sw := &spikeWindow{label: "1000", out: out, types: map[string]int{}}
	sw.session = gateway.NewSession(sw)
	sink := &spikeSink{windows: map[string]*spikeWindow{"s1": sw}, out: out}

	sw.OnFrame(time.Now())
	if !sw.summarize(time.Now()) {
		t.Fatal("live window dropped from the summaries")
	}
	sw.OnFrame(time.Now())
	sink.WindowLost(&browser.Window{Label: "1000", SessionID: "s1"})
	if sw.summarize(time.Now()) {
		t.Error("lost window kept in the summaries")
	}
	var frames []any
	for _, rec := range readRecords(t, f.Name()) {
		if rec["event"] == "summary" {
			frames = append(frames, rec["frames"])
		}
	}
	// The last summary still counts the frame that arrived before the loss.
	if !slices.Equal(frames, []any{1.0, 1.0}) {
		t.Errorf("summary frames = %v, want [1 1]", frames)
	}
}

func TestUnsupportedSocketKeepsTheURLOut(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "spike-*.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sw := &spikeWindow{label: "1000", out: &jsonlWriter{f: f}, types: map[string]int{}}
	_, parseErr := gateway.ParseSocketURL("wss://gateway.discord.gg/%zz?token=SECRET-TOKEN")
	_, encErr := gateway.ParseSocketURL("wss://gateway.discord.gg/?encoding=etf&v=9&compress=zlib-stream")
	if parseErr == nil || encErr == nil {
		t.Fatalf("fixture URLs parsed: %v, %v", parseErr, encErr)
	}
	sw.OnUnsupportedSocket("r1", parseErr)
	sw.OnUnsupportedSocket("r2", encErr)
	recs := readRecords(t, f.Name())
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	if b := encode(t, recs[0]); strings.Contains(b, secret) || recs[0]["error"] != gateway.ErrSocketURL.Error() {
		t.Errorf("parse error record = %s, want error %q and no URL", b, gateway.ErrSocketURL)
	}
	// Errors that name the unsupported encoding are kept: they say what to fix.
	if recs[1]["error"] != encErr.Error() {
		t.Errorf("encoding error = %v, want %q", recs[1]["error"], encErr)
	}
}

func TestWindowFlagsRequireGuildAndChannel(t *testing.T) {
	var w windowFlags
	for _, bad := range []string{"", "1000", "/2000", "1000/", "1000/2000/3000", "a b/c", "1000/../2000", "-1/2000", "1000/2000?x"} {
		if err := w.Set(bad); err == nil {
			t.Errorf("Set(%q) accepted a malformed window", bad)
		}
	}
	if err := w.Set("1000/2000"); err != nil {
		t.Fatalf("Set(1000/2000): %v", err)
	}
	if !slices.Equal(w, windowFlags{{"1000", "2000"}}) {
		t.Errorf("windows = %v, want [1000/2000]", w)
	}
}

// Anyone in the guild writes the author name and the content.
func TestDispatchEvidencePrintsMessagesQuoted(t *testing.T) {
	data := []byte(`{"id":"175928847299117063","content":"\\u001b]52;c;x\\u0007\\n[1000] forged","author":{"username":"\\u001b[2J\\nforged"}}`)
	_, line := dispatchEvidence("1000", gateway.Dispatch{Type: "MESSAGE_CREATE", Data: data})
	if strings.ContainsAny(line, "\x1b\x07") || strings.Count(line, "\n") != 1 {
		t.Errorf("line %q carries control characters from the message", line)
	}
}

func TestHCaptchaEvidencePrintsThePathEscaped(t *testing.T) {
	_, line, ok := hcaptchaEvidence("1000", "https://hcaptcha.com/%1b[2J%0aforged")
	if !ok || strings.ContainsAny(line, "\x1b\n") {
		t.Errorf("line %q (recorded %v) carries control characters from the URL", line, ok)
	}
}

func TestOpenEvidenceTightensAnExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spike.jsonl")
	if err := os.WriteFile(path, []byte("earlier run\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil { // whatever the umask
		t.Fatal(err)
	}
	f, err := openEvidence(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	assertMode(t, path, 0o600)
	if b, err := os.ReadFile(path); err != nil || string(b) != "earlier run\n" {
		t.Errorf("evidence = %q (err %v), want the earlier run kept", b, err)
	}
}

// --out /dev/null discards the evidence; its mode is not the spike's to change.
func TestOpenEvidenceLeavesADeviceAlone(t *testing.T) {
	before, err := os.Stat(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	f, err := openEvidence(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if after, err := os.Stat(os.DevNull); err != nil || after.Mode() != before.Mode() {
		t.Errorf("mode = %v (err %v), want %v kept", after.Mode(), err, before.Mode())
	}
}

// The evidence is meant to be attached to bug reports.
func TestRunMarkerOmitsTheProfilePath(t *testing.T) {
	recs := runFakeSpike(t, func(*fakeChrome, string) { terminateSelf(t) }, nil)
	if got, want := recordKeys(recs[0]), []string{"chrome", "event", "tabs", "ts", "windows"}; recs[0]["event"] != "run_started" || !slices.Equal(got, want) {
		t.Errorf("run marker = %v, want keys %v", recs[0], want)
	}
}

// A Chrome that stays up but whose event loop ends brings no more events:
// spike must stop with the error rather than report zero frames for good.
func TestSpikeEndsWithTheEventLoop(t *testing.T) {
	drop := func(f *fakeChrome, out string) {
		// Let spike receive the navigation's answer, or it would fail there.
		// The fake reports the navigation after answering it, and the client
		// reads both in order.
		waitRecorded(t, out, "navigated")
		f.drop()
	}
	runFakeSpike(t, drop, func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "browser event loop ended")
	})
}

func TestLoginEndsOnSIGTERM(t *testing.T) {
	fake, args := newFakeChrome(t)
	done := make(chan error, 1)
	go func() { done <- runLogin(args) }()
	fake.waitOpened(t)
	terminateSelf(t)
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("login = %v after SIGTERM, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("login did not return after SIGTERM")
	}
}

// runFakeSpike runs spike against a fake Chrome, calls act with the evidence
// path once its window is open, and returns the evidence. check judges
// spike's error; nil wants none.
func runFakeSpike(t *testing.T, act func(f *fakeChrome, out string), check func(error) bool) []map[string]any {
	t.Helper()
	fake, args := newFakeChrome(t)
	out := filepath.Join(t.TempDir(), "spike.jsonl")
	done := make(chan error, 1)
	go func() { done <- runSpike(append(args, "--out", out, "--window", "1000/2000")) }()
	fake.waitOpened(t)
	act(fake, out)
	select {
	case err := <-done:
		if check == nil && err != nil || check != nil && !check(err) {
			t.Errorf("spike = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("spike did not return")
	}
	return readRecords(t, out)
}

// waitRecorded waits until the evidence at path holds the event.
func waitRecorded(t *testing.T, path, event string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(b), `"event":"`+event+`"`) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s event was recorded (err %v)", event, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func terminateSelf(t *testing.T) {
	t.Helper()
	p, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
}
