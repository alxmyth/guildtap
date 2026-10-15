package main

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"discord-watch/internal/gateway"
	"discord-watch/internal/snowflake"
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
	data := `{"id":"` + id + `","channel_id":"2000","guild_id":"1000","content":"rebuild","author":{"username":"bot"},"embeds":[{"url":"https://example.com/item"}],"components":[],"attachments":[]}`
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

func TestWindowFlagsRequireGuildAndChannel(t *testing.T) {
	var w windowFlags
	for _, bad := range []string{"", "1000", "/2000", "1000/"} {
		if err := w.Set(bad); err == nil {
			t.Errorf("Set(%q) accepted a malformed window", bad)
		}
	}
	if err := w.Set("1000/2000"); err != nil {
		t.Fatalf("Set(1000/2000): %v", err)
	}
	if !slices.Equal(w, windowFlags{"1000/2000"}) {
		t.Errorf("windows = %v, want [1000/2000]", w)
	}
}
