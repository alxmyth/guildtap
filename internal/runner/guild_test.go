package runner

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/hub"
	"github.com/alxmyth/guildtap/internal/rules"
	"github.com/alxmyth/guildtap/internal/status"
)

const gatewayURL = "wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream"

var quiet = slog.New(slog.DiscardHandler)

func testConfig() *config.Config {
	return &config.Config{
		Watch: []config.Watch{{GuildID: "111", ChannelIDs: []string{"222"}}},
		Rules: []config.Rule{{Name: "releases", Pattern: "(?i)release"}},
	}
}

func newTestRunner(t *testing.T, cfg *config.Config) (*Runner, *hub.Subscriber) {
	t.Helper()
	return newLoggedRunner(t, cfg, quiet)
}

// newLoggedRunner is newTestRunner with the Runner logging to log.
func newLoggedRunner(t *testing.T, cfg *config.Config, log *slog.Logger) (*Runner, *hub.Subscriber) {
	t.Helper()
	rs, err := rules.Compile(cfg.Rules)
	if err != nil {
		t.Fatal(err)
	}
	h := hub.New(hub.Options{BufferSize: 8, MaxAge: time.Minute, QueueSize: 32, Logger: quiet})
	r := New(cfg, rs, h, log)
	t.Cleanup(r.resetWindows) // stops the decode goroutines of any open session
	sub, _ := h.Subscribe("", hub.Filter{})
	return r, sub
}

// capturedRunner is a test Runner whose log is captured at every level, as
// JSON, so a test sees any record that could reach the run log.
func capturedRunner(t *testing.T) (*Runner, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	r, _ := newLoggedRunner(t, testConfig(), slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return r, &logs
}

func testRunner(t *testing.T) (*Runner, *guildRun, *hub.Subscriber) {
	t.Helper()
	r, sub := newTestRunner(t, testConfig())
	return r, r.guilds["111"], sub
}

func dispatch(typ, data string) gateway.Dispatch {
	return gateway.Dispatch{Type: typ, Data: json.RawMessage(data), ReceivedAt: time.Now()}
}

// zlibFrames compresses payloads as one zlib-stream connection, one flushed
// WebSocket message per payload, the way the Discord gateway sends them.
func zlibFrames(t *testing.T, payloads ...string) [][]byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	var frames [][]byte
	for _, p := range payloads {
		if _, err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		frames = append(frames, bytes.Clone(buf.Bytes()))
		buf.Reset()
	}
	return frames
}

// makeReady delivers a READY on the window's gateway socket and waits for its
// guild to be ok, which also shows that the socket's creation was routed to
// the window's session: frames on an unseen socket degrade the guild.
func makeReady(t *testing.T, r *Runner, win *browser.Window, socket string) {
	t.Helper()
	for _, f := range zlibFrames(t, `{"op":0,"s":1,"t":"READY","d":{"guilds":[]}}`) {
		r.WebSocketFrame(win, socket, 2, f, time.Now())
	}
	waitFor(t, "the guild to be ok", func() bool {
		r.machine.Tick()
		return r.machine.Snapshot().Guilds[win.Label].State == status.OKGuild
	})
}

// Every session sees every guild's messages: the log names the message's
// guild, and separately the window that delivered it.
func TestMessageLogNamesTheMessagesGuild(t *testing.T) {
	r, logs := capturedRunner(t)
	r.guilds["111"].OnDispatch(dispatch("MESSAGE_CREATE", `{"id":"1290000000000000004","channel_id":"222","guild_id":"333","author":{"id":"1","username":"x"},"content":"hello"}`))
	if got := logs.String(); !strings.Contains(got, `"guild":"333","window":"111"`) {
		t.Errorf("log = %s, want guild 333 delivered by window 111", got)
	}
}

func TestMessageCreatePublishesWatchedOnly(t *testing.T) {
	r, g, sub := testRunner(t)
	g.OnDispatch(dispatch("MESSAGE_CREATE", `{"id":"1290000000000000000","channel_id":"999","guild_id":"111","author":{"id":"1","username":"x"},"content":"Release"}`))
	g.OnDispatch(dispatch("MESSAGE_CREATE", `{"id":"1290000000000000001","channel_id":"222","guild_id":"111","author":{"id":"1","username":"x"},"content":"Release notes"}`))
	select {
	case it := <-sub.C:
		if it.Event == nil || it.Event.Channel.ID != "222" || len(it.Event.MatchedRules) != 1 || it.Event.MatchedRules[0] != "releases" {
			t.Fatalf("item = %+v", it.Event)
		}
	case <-time.After(time.Second):
		t.Fatal("watched message not published")
	}
	select {
	case it := <-sub.C:
		t.Fatalf("unexpected second item %+v", it)
	default:
	}
	h := r.health()
	if h.Channels["222"].LastMessageID != "1290000000000000001" || len(h.Latencies) != 1 {
		t.Fatalf("health = %+v", h)
	}
}

func TestUnmatchedMessageHasEmptyRuleList(t *testing.T) {
	_, g, sub := testRunner(t)
	g.OnDispatch(dispatch("MESSAGE_CREATE", `{"id":"1290000000000000002","channel_id":"222","guild_id":"111","author":{"id":"1","username":"x"},"content":"hello"}`))
	select {
	case it := <-sub.C:
		b, err := json.Marshal(it.Event)
		if err != nil || !strings.Contains(string(b), `"matchedRules":[]`) {
			t.Fatalf("event = %s, %v; want matchedRules []", b, err)
		}
	case <-time.After(time.Second):
		t.Fatal("watched message not published")
	}
}

func TestGatewaySignalsDriveMachine(t *testing.T) {
	r, g, sub := testRunner(t)
	g.OnSocketOpened("r1", gateway.CompressionZlib)
	g.OnDispatch(dispatch("READY", `{"guilds":[{"id":"111","properties":{"name":"Example"},"channels":[{"id":"222","name":"releases"}]}]}`))
	g.OnFrame(time.Now())
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Overall != status.OK || r.names.Channel("222") != "releases" {
		t.Fatalf("after READY: %s names=%q", s.Overall, r.names.Channel("222"))
	}
	select {
	case it := <-sub.C:
		b, err := json.Marshal(it.Status)
		if it.Status == nil || it.Status.State != "ok" || err != nil || !strings.Contains(string(b), `"reasons":[]`) {
			t.Fatalf("status item = %s, %v; want state ok with reasons []", b, err)
		}
	case <-time.After(time.Second):
		t.Fatal("no status event for the transition to ok")
	}
	g.OnDispatch(dispatch("PASSIVE_UPDATE_V2", `{"guild_id":"111","channels":[]}`))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State != status.Degraded {
		t.Fatalf("after passive update: %s", s.Guilds["111"].State)
	}
	g.OnDispatch(dispatch("RESUMED", `{}`))
	g.OnDispatch(dispatch("CHANNEL_DELETE", `{"id":"222","guild_id":"111"}`))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State != status.NeedsUser {
		t.Fatalf("after channel delete: %s", s.Guilds["111"].State)
	}
}

func TestPassiveUpdateForAnotherGuildIgnored(t *testing.T) {
	r, g, _ := testRunner(t)
	g.OnDispatch(dispatch("READY", `{"guilds":[]}`))
	g.OnDispatch(dispatch("PASSIVE_UPDATE_V1", `{"guild_id":"555","channels":[]}`))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State != status.OKGuild {
		t.Fatalf("after another guild's passive update: %+v", s.Guilds["111"])
	}
}

// Every window's session sees every guild's dispatches, so a channel
// deletion must mark only the guild that owns the channel.
func TestChannelDeleteMarksOnlyItsGuild(t *testing.T) {
	cfg := testConfig()
	cfg.Watch = append(cfg.Watch, config.Watch{GuildID: "333", ChannelIDs: []string{"444"}})
	r, _ := newTestRunner(t, cfg)
	for _, g := range r.guilds {
		g.OnDispatch(dispatch("CHANNEL_DELETE", `{"id":"444","guild_id":"333"}`))
	}
	r.machine.Tick()
	s := r.machine.Snapshot()
	if s.Guilds["111"].State == status.NeedsUser {
		t.Fatalf("guild 111 marked for another guild's channel: %+v", s.Guilds["111"])
	}
	if s.Guilds["333"].State != status.NeedsUser || s.Guilds["333"].Reason != "channel_lost:444" {
		t.Fatalf("guild 333 after its channel was deleted: %+v", s.Guilds["333"])
	}
}

func TestGuildDeleteAndUnsupportedSocketNeedUser(t *testing.T) {
	r, g, _ := testRunner(t)
	g.OnSocketOpened("r1", gateway.CompressionZlib)
	g.OnDispatch(dispatch("READY", `{"guilds":[]}`))
	g.OnDispatch(dispatch("GUILD_DELETE", `{"id":"111","unavailable":true}`))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State == status.NeedsUser {
		t.Fatalf("an outage (unavailable:true) is not a removal: %+v", s.Guilds["111"])
	}
	g.OnDispatch(dispatch("GUILD_DELETE", `{"id":"111","unavailable":false}`))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].Reason != "guild_lost" {
		t.Fatalf("after guild delete: %+v", s.Guilds["111"])
	}
	r2, g2, _ := testRunner(t)
	g2.OnUnsupportedSocket("r9", errors.New("gateway: unsupported encoding \"etf\""))
	r2.machine.Tick()
	if s := r2.machine.Snapshot(); s.Guilds["111"].State != status.NeedsUser || s.Guilds["111"].Reason != "unsupported_gateway" {
		t.Fatalf("after unsupported socket: %+v", s.Guilds["111"])
	}
}

// Nothing from a socket URL that does not parse may reach the log, while an
// unsupported encoding is still named there.
func TestUnsupportedSocketLogOmitsURL(t *testing.T) {
	r, logs := capturedRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	r.register(r.guilds["111"], win)
	r.WebSocketCreated(win, "ws1", "wss://gateway.discord.gg/x%zz?encoding=json&v=9&compress=zlib-stream&token=LEAK-SOCK")
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State != status.NeedsUser || s.Guilds["111"].Reason != "unsupported_gateway" {
		t.Fatalf("after an unparsable gateway socket URL: %+v", s.Guilds["111"])
	}
	out := logs.String()
	for _, part := range []string{"LEAK-SOCK", "%zz", "gateway.discord.gg/x"} {
		if strings.Contains(out, part) {
			t.Fatalf("log contains %q from the socket URL:\n%s", part, out)
		}
	}
	if !strings.Contains(out, gateway.ErrSocketURL.Error()) {
		t.Fatalf("log does not report the unparsable socket URL:\n%s", out)
	}

	r.WebSocketCreated(win, "ws2", "wss://gateway.discord.gg/?encoding=etf&v=9&compress=zlib-stream")
	if out := logs.String(); !strings.Contains(out, `unsupported encoding \"etf\"`) {
		t.Fatalf("log does not name the unsupported encoding:\n%s", out)
	}
}

// Sent frames carry the account token (IDENTIFY, RESUME), and page and
// request URLs can carry tokens in their userinfo, query or fragment: none
// of it may reach the log. Navigations are still logged, by scheme, host
// and path.
func TestSinkLogsNoSecrets(t *testing.T) {
	r, logs := capturedRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	r.register(r.guilds["111"], win)
	r.WebSocketFrameSent(win, "ws1", 1, []byte(`{"op":2,"d":{"token":"LEAK-IDENTIFY","properties":{"os":"Mac OS X"}}}`))
	r.WebSocketFrameSent(win, "ws1", 1, []byte(`{"op":6,"d":{"token":"LEAK-RESUME","session_id":"LEAK-SESSION","seq":1}}`))
	r.Navigated(win, "https://LEAK-USER:LEAK-PASS@discord.com/login?redirect_to=%2Fchannels&token=LEAK-QUERY#LEAK-FRAGMENT")
	r.Navigated(win, "https://discord.com/reset#token=LEAK-RESET")
	r.Navigated(win, "https://discord.com/%zz?token=LEAK-UNPARSABLE-PAGE")
	r.RequestSent(win, "https://discord.com/api/v9/users/@me?token=LEAK-REQUEST")
	r.RequestSent(win, "https://api.hcaptcha.com/getcaptcha/site-key?s=LEAK-CAPTCHA#LEAK-CAPTCHA-FRAGMENT")
	r.RequestSent(win, "https://discord.com/%zz?token=LEAK-UNPARSABLE-REQUEST")
	out := logs.String()
	if strings.Contains(out, "LEAK") {
		t.Fatalf("log carries a secret:\n%s", out)
	}
	for _, want := range []string{`"url":"https://discord.com/login"`, `"url":"https://discord.com/reset"`, "hcaptcha request observed"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log lacks %s:\n%s", want, out)
		}
	}
}

// The captcha warning goes by the request's host, never by hcaptcha.com
// appearing elsewhere in the URL.
func TestHCaptchaWarningMatchesHost(t *testing.T) {
	r, logs := capturedRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	for _, tt := range []struct {
		url  string
		warn bool
	}{
		{"https://hcaptcha.com/1/api.js?render=explicit", true},
		{"https://newassets.hcaptcha.com/captcha/v1/hcaptcha.js", true},
		{"https://evil.example/?next=hcaptcha.com", false},
		{"https://discord.com/api/v9/science?ref=hcaptcha.com", false},
		{"https://hcaptcha.com.example.net/1/api.js", false},
		{"https://nothcaptcha.com/1/api.js", false},
		{"https://hcaptcha.com@evil.example/", false},
	} {
		logs.Reset()
		r.RequestSent(win, tt.url)
		if warned := strings.Contains(logs.String(), "hcaptcha request observed"); warned != tt.warn {
			t.Errorf("RequestSent(%q) warned = %v, want %v", tt.url, warned, tt.warn)
		}
	}
}

func TestDecodeErrorDegradesGuild(t *testing.T) {
	r, g, _ := testRunner(t)
	g.OnDispatch(dispatch("READY", `{"guilds":[]}`))
	g.OnDecodeError("r1", errors.New("gateway: corrupt stream"))
	r.machine.Tick()
	if s := r.machine.Snapshot(); s.Guilds["111"].State != status.Degraded {
		t.Fatalf("after decode error: %+v", s.Guilds["111"])
	}
}

func TestWindowLostClosesSessionAndQueuesReopen(t *testing.T) {
	r, g, _ := testRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	r.register(g, win)
	r.WebSocketCreated(win, "ws1", gatewayURL)
	makeReady(t, r, win, "ws1")
	r.WindowLost(win)
	select {
	case id := <-r.lost:
		if id != "111" {
			t.Fatalf("lost = %q", id)
		}
	default:
		t.Fatal("WindowLost did not queue a reopen")
	}
	if r.sessionFor(win) != nil {
		t.Fatal("lost window still routable")
	}
	r.machine.Tick()
	if s := r.machine.Snapshot().Guilds["111"]; s.State != status.Reconnecting {
		t.Fatalf("state after the window was lost = %s, want %s", s.State, status.Reconnecting)
	}
}

// Session.Close is terminal, so a reopened window must get a new session or
// its gateway traffic would be dropped for good.
func TestReopenedWindowDecodesWithFreshSession(t *testing.T) {
	r, g, sub := testRunner(t)
	first := &browser.Window{SessionID: "s1", Label: "111"}
	r.register(g, first)
	r.WindowLost(first)
	<-r.lost
	second := &browser.Window{SessionID: "s2", Label: "111"}
	r.register(g, second)

	msg := `{"op":0,"s":1,"t":"MESSAGE_CREATE","d":{"id":"1290000000000000003","channel_id":"222","guild_id":"111","author":{"id":"1","username":"x"},"content":"Release"}}`
	frames := zlibFrames(t, msg)
	r.WebSocketCreated(first, "ws0", gatewayURL) // the lost window's traffic is dropped
	r.WebSocketCreated(second, "ws1", gatewayURL)
	for _, f := range frames {
		r.WebSocketFrame(second, "ws1", 2, f, time.Now())
	}
	select {
	case it := <-sub.C:
		if it.Event == nil || it.Event.MessageID != "1290000000000000003" || len(it.Event.MatchedRules) != 1 {
			t.Fatalf("item = %+v", it.Event)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("message on the reopened window was not published")
	}
}

// A window can be lost while OpenTab is still returning it, before
// register: WindowLost then has no session to close and no guild to reopen.
// register must refuse the window and queue the reopen, or the guild would
// stay without a window until Chrome next relaunched.
func TestWindowLostBeforeRegisterIsReopened(t *testing.T) {
	r, g, _ := testRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	r.WindowLost(win)
	if r.register(g, win) {
		t.Fatal("registered a window that was already lost")
	}
	if r.sessionFor(win) != nil {
		t.Fatal("window lost before register is routable")
	}
	select {
	case id := <-r.lost:
		if id != "111" {
			t.Fatalf("lost = %q", id)
		}
	default:
		t.Fatal("no reopen queued for a window lost before register")
	}
	reopened := &browser.Window{SessionID: "s2", Label: "111"}
	if !r.register(g, reopened) || r.sessionFor(reopened) == nil {
		t.Fatal("the reopened window was not registered")
	}
}

// A window the runner forgets itself, because Chrome said its tab is gone,
// is reopened once, and Chrome's loss report for it, routed before or after,
// leaves no lostEarly or forgotten entry behind.
func TestForgottenWindowLeavesNoStaleLoss(t *testing.T) {
	for _, reportFirst := range []bool{false, true} {
		r, g, _ := testRunner(t)
		win := &browser.Window{SessionID: "s1", Label: "111"}
		if !r.register(g, win) {
			t.Fatal("register refused a new window")
		}
		if reportFirst {
			r.WindowLost(win)
			r.forget(win)
		} else {
			r.forget(win)
			r.WindowLost(win)
		}
		r.mu.Lock()
		lostEarly, forgotten, open := len(r.lostEarly), len(r.forgotten), len(r.bySession)
		r.mu.Unlock()
		if lostEarly != 0 || forgotten != 0 || open != 0 {
			t.Errorf("report first %v: lostEarly %d, forgotten %d, open %d; want none", reportFirst, lostEarly, forgotten, open)
		}
		if n := len(r.lost); n != 1 {
			t.Errorf("report first %v: %d reopens queued, want 1", reportFirst, n)
		}
	}
}

func TestResetWindowsForgetsWindowsAndStaleReopens(t *testing.T) {
	r, g, _ := testRunner(t)
	win := &browser.Window{SessionID: "s1", Label: "111"}
	r.register(g, win)
	r.WebSocketCreated(win, "ws1", gatewayURL)
	makeReady(t, r, win, "ws1")
	r.lost <- "111" // a reopen queued just before Chrome quit
	// Lost before register, by an open that then failed and so never
	// registered it.
	r.WindowLost(&browser.Window{SessionID: "s0", Label: "111"})
	r.resetWindows()
	if r.sessionFor(win) != nil {
		t.Fatal("window still routable after reset")
	}
	if len(r.lostEarly) != 0 {
		t.Fatalf("windows lost before register survived the reset: %v", r.lostEarly)
	}
	r.machine.Tick()
	if s := r.machine.Snapshot().Guilds["111"]; s.State != status.Reconnecting {
		t.Fatalf("state after reset = %s, want %s", s.State, status.Reconnecting)
	}
	select {
	case id := <-r.lost:
		t.Fatalf("stale reopen of %q survived the reset", id)
	default:
	}
}

// windowSpacing runs from when an open returned, its navigation included:
// measured from its start, a slow open (a cold Chrome) would bring the next
// navigation, and so its gateway IDENTIFY, closer than windowSpacing.
func TestWindowSpacingRunsFromEndOfOpen(t *testing.T) {
	cfg := testConfig()
	cfg.Watch = append(cfg.Watch, config.Watch{GuildID: "333", ChannelIDs: []string{"444"}})
	r, _ := newTestRunner(t, cfg)
	var opened []string
	var returned time.Time
	slowOpen := func(err error) func(*guildRun) error {
		return func(g *guildRun) error {
			opened = append(opened, g.guildID)
			time.Sleep(20 * time.Millisecond)
			returned = time.Now()
			return err
		}
	}

	pending, err := r.openNext([]string{"111", "333"}, slowOpen(nil))
	if err != nil || !slices.Equal(opened, []string{"111"}) || !slices.Equal(pending, []string{"333"}) {
		t.Fatalf("first open: opened %v, pending %v, err %v", opened, pending, err)
	}
	if r.lastOpen.Before(returned) {
		t.Fatalf("spacing runs from %v, before the open returned at %v", r.lastOpen, returned)
	}
	// A user account gets one IDENTIFY per 5 s.
	r.lastOpen = time.Now().Add(-5 * time.Second)
	if pending, err = r.openNext(pending, slowOpen(nil)); err != nil || len(opened) != 1 || !slices.Equal(pending, []string{"333"}) {
		t.Fatalf("opened again 5 s after an open returned: opened %v, pending %v, err %v", opened, pending, err)
	}

	// A failed open restarts the spacing too, which carries it across the
	// relaunch the failure causes.
	r.lastOpen = time.Now().Add(-r.windowSpacing)
	_, err = r.openNext(pending, slowOpen(errors.New("browser: navigate: net::ERR_INTERNET_DISCONNECTED")))
	if err == nil || !strings.Contains(err.Error(), "guild 333") || !slices.Equal(opened, []string{"111", "333"}) {
		t.Fatalf("failed open: opened %v, err %v", opened, err)
	}
	if r.lastOpen.Before(returned) {
		t.Fatalf("after a failed open, spacing runs from %v, before the open returned at %v", r.lastOpen, returned)
	}
}

// A guild whose page keeps failing to load waits longer before each reopen,
// climbing loadBackoff's steps on top of windowSpacing, while other
// pending guilds open in its place; a page that loads starts it over.
func TestOpenNextBacksOffAPageThatFailsToLoad(t *testing.T) {
	cfg := testConfig()
	cfg.Watch = append(cfg.Watch, config.Watch{GuildID: "333", ChannelIDs: []string{"444"}})
	r, _ := newTestRunner(t, cfg)
	g := r.guilds["111"]
	failed := fmt.Errorf("%w: %w", errTabFailed, browser.ErrPageLoad)
	open := func(err error) func(*guildRun) error {
		return func(*guildRun) error { return err }
	}

	for i, step := range r.loadBackoff {
		r.lastOpen = time.Time{}
		g.retryAt = time.Time{}
		pending, err := r.openNext([]string{"111"}, open(failed))
		if err != nil || len(pending) != 0 {
			t.Fatalf("failure %d: pending %v, err %v; want the reopen left to WindowLost", i+1, pending, err)
		}
		if got, want := g.retryAt.Sub(r.lastOpen), r.windowSpacing+step; got != want {
			t.Fatalf("failure %d: reopen waits %v, want %v", i+1, got, want)
		}
	}
	r.lastOpen, g.retryAt = time.Time{}, time.Time{}
	if _, err := r.openNext([]string{"111"}, open(failed)); err != nil {
		t.Fatal(err)
	}
	if got, want := g.retryAt.Sub(r.lastOpen), r.windowSpacing+r.loadBackoff[len(r.loadBackoff)-1]; got != want {
		t.Fatalf("past the last step: reopen waits %v, want %v", got, want)
	}

	// Until it is due, the failing guild is passed over for the next one.
	r.lastOpen = time.Time{}
	var opened []string
	record := func(g *guildRun) error {
		opened = append(opened, g.guildID)
		return nil
	}
	pending, err := r.openNext([]string{"111", "333"}, record)
	if err != nil || !slices.Equal(opened, []string{"333"}) || !slices.Equal(pending, []string{"111"}) {
		t.Fatalf("opened %v, pending %v, err %v; want 333 opened and 111 still waiting", opened, pending, err)
	}
	r.lastOpen = time.Time{}
	if pending, err = r.openNext(pending, record); err != nil || len(opened) != 1 || !slices.Equal(pending, []string{"111"}) {
		t.Fatalf("opened %v, pending %v, err %v; want 111 to wait", opened, pending, err)
	}

	r.lastOpen, g.retryAt = time.Time{}, time.Time{}
	if _, err := r.openNext(pending, record); err != nil || !slices.Equal(opened, []string{"333", "111"}) {
		t.Fatalf("opened %v, err %v; want 111 opened once due", opened, err)
	}
	r.lastOpen = time.Time{}
	if _, err := r.openNext([]string{"111"}, open(failed)); err != nil {
		t.Fatal(err)
	}
	if got, want := g.retryAt.Sub(r.lastOpen), r.windowSpacing+r.loadBackoff[0]; got != want {
		t.Fatalf("after a page that loaded: reopen waits %v, want %v", got, want)
	}
}

// The relaunch backoff climbs only through a crash loop: a Chrome session
// that stayed up for stableRun starts it over, and a busy profile or debug
// port, where Chrome never ran, leaves it where it was.
func TestRelaunchWait(t *testing.T) {
	crashed := errors.New("chrome exited: signal: killed")
	portBusy := fmt.Errorf("%w (port 9222)", browser.ErrPortInUse)
	profileBusy := fmt.Errorf("%w (debug port 9222)", browser.ErrProfileInUse)
	step := 0
	for i, tt := range []struct {
		up   time.Duration
		err  error
		want time.Duration
	}{
		{0, crashed, time.Second},
		{time.Second, crashed, 2 * time.Second},
		{0, portBusy, profileBusyRetry},
		{30 * time.Second, crashed, 5 * time.Second}, // the busy wait took no step
		{0, crashed, 10 * time.Second},
		{0, crashed, 10 * time.Second}, // the last step repeats
		{stableRun, crashed, time.Second},
		{0, profileBusy, profileBusyRetry},
		{stableRun - time.Second, crashed, 2 * time.Second},
	} {
		var wait time.Duration
		wait, step = relaunchWait(step, tt.up, tt.err)
		if wait != tt.want {
			t.Fatalf("relaunch %d, after %s up ending with %q: wait %s, want %s", i, tt.up, tt.err, wait, tt.want)
		}
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// runConfig points Chrome at a path that does not exist, so no test can
// ever start a real browser.
func runConfig(t *testing.T) *config.Config {
	cfg := testConfig()
	cfg.API.Listen = fmt.Sprintf("127.0.0.1:%d", freePort(t))
	cfg.Browser = config.Browser{
		ChromePath: filepath.Join(t.TempDir(), "no-such-chrome"),
		ProfileDir: t.TempDir(),
		DebugPort:  freePort(t),
	}
	return cfg
}

func TestRunFatalWhenChromeCannotStart(t *testing.T) {
	cfg := runConfig(t)
	r, _ := newTestRunner(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := r.Run(ctx)
	if !errors.Is(err, browser.ErrStart) || !strings.Contains(err.Error(), cfg.Browser.ChromePath) {
		t.Fatalf("Run = %v; want ErrStart naming %s", err, cfg.Browser.ChromePath)
	}
}

func healthState(addr string) (string, error) {
	resp, err := http.Get("http://" + addr + "/health")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var h struct {
		State string `json:"state"`
	}
	err = json.NewDecoder(resp.Body).Decode(&h)
	return h.State, err
}

// While another Chrome holds the profile or another process holds the debug
// port, the API keeps serving, the state is down, and Launch is not retried
// on the 1 s backoff.
func TestRunWaitsWhileChromeBusy(t *testing.T) {
	t.Run("profile in use", func(t *testing.T) {
		var probes atomic.Int32
		other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			probes.Add(1)
			fmt.Fprint(w, `{"webSocketDebuggerUrl":"ws://127.0.0.1/devtools/browser/x"}`)
		}))
		defer other.Close()
		cfg := runConfig(t)
		port := other.Listener.Addr().(*net.TCPAddr).Port
		if err := os.WriteFile(filepath.Join(cfg.Browser.ProfileDir, "DevToolsActivePort"), fmt.Appendf(nil, "%d\n/devtools/browser/x\n", port), 0o600); err != nil {
			t.Fatal(err)
		}
		assertWaitsWhileBusy(t, cfg, probes.Load)
	})
	t.Run("debug port in use", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		var dials atomic.Int32
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				dials.Add(1)
				c.Close()
			}
		}()
		cfg := runConfig(t)
		cfg.Browser.DebugPort = ln.Addr().(*net.TCPAddr).Port
		assertWaitsWhileBusy(t, cfg, dials.Load)
	})
}

func assertWaitsWhileBusy(t *testing.T, cfg *config.Config, attempts func() int32) {
	t.Helper()
	r, _ := newTestRunner(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		state, err := healthState(cfg.API.Listen)
		if err == nil && state == "down" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/health state = %q (err %v); want down", state, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond) // past the first 1 s backoff step
	if n := attempts(); n != 1 {
		t.Fatalf("launch attempted %d times; a busy Chrome must be retried only after %s", n, profileBusyRetry)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run after cancel = %v; want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after ctx was cancelled")
	}
}

// An API server that stops serving ends Run, and Chrome with it, rather
// than leave the service running without its API.
func TestRunEndsWhenAPIStopsServing(t *testing.T) {
	cfg := runConfig(t)
	// Something holds the debug port, so Run waits profileBusyRetry between
	// launches rather than failing at once on the missing Chrome.
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	cfg.Browser.DebugPort = busy.Addr().(*net.TCPAddr).Port
	r, _ := newTestRunner(t, cfg)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close() // its socket is gone, so Serve fails rather than shutting down
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.serve(ctx, ln, http.NotFoundHandler()) }()
	select {
	case err := <-done:
		if !errors.Is(err, errAPIStopped) || !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Run = %v; want the API server's failure", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going after the API server stopped serving")
	}
}
