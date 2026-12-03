package status

import (
	"testing"
	"time"

	"github.com/alxmyth/guildtap/event"
)

type harness struct {
	t     *testing.T
	m     *Machine
	now   time.Time
	trans []event.Status
}

func newHarness(t *testing.T, guilds ...string) *harness {
	h := &harness{t: t, now: time.Unix(1_700_000_000, 0)}
	h.m = New(guilds, func() time.Time { return h.now }, func(s event.Status) { h.trans = append(h.trans, s) })
	return h
}

// advance moves time forward in 1s ticks so holds and timeouts fire.
func (h *harness) advance(d time.Duration) (reloads []string) {
	for end := h.now.Add(d); h.now.Before(end); {
		h.now = h.now.Add(time.Second)
		reloads = append(reloads, h.m.Tick()...)
	}
	return reloads
}

func (h *harness) up(g string) {
	h.m.SocketOpened(g)
	h.m.Ready(g)
	h.m.Frame(g, h.now)
	h.m.Tick()
}

func (h *harness) overall() Overall { return h.m.Snapshot().Overall }

func (h *harness) guild(g string) GuildState { return h.m.Snapshot().Guilds[g].State }

func TestStartingToOK(t *testing.T) {
	h := newHarness(t, "g1", "g2")
	h.m.Tick()
	if h.overall() != Starting {
		t.Fatalf("overall = %s", h.overall())
	}
	h.up("g1")
	if h.overall() != Degraded || h.guild("g2") != Connecting {
		t.Fatalf("after one guild: overall=%s g2=%s", h.overall(), h.guild("g2"))
	}
	h.up("g2")
	if h.overall() != OK {
		t.Fatalf("overall = %s", h.overall())
	}
	if len(h.trans) != 2 || h.trans[0].State != string(Degraded) || h.trans[0].Previous != string(Starting) || h.trans[1].State != string(OK) {
		t.Fatalf("transitions = %+v", h.trans)
	}
	// Consumers get "reasons":[] for a healthy state, never null.
	if h.trans[1].Reasons == nil {
		t.Fatal("ok transition has nil reasons")
	}
}

func TestLivenessExpiryRequestsReload(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.advance(60 * time.Second)
	h.m.Frame("g1", h.now)
	if r := h.advance(60 * time.Second); len(r) != 0 || h.overall() != OK {
		t.Fatalf("frames within 90s must keep ok; reloads=%v overall=%s", r, h.overall())
	}
	reloads := h.advance(100 * time.Second)
	if h.guild("g1") != Reconnecting || h.overall() != Degraded {
		t.Fatalf("guild=%s overall=%s", h.guild("g1"), h.overall())
	}
	// The transition names the expiry; later ticks report the reload.
	if last := h.trans[len(h.trans)-1]; last.State != string(Degraded) || len(last.Reasons) != 1 || last.Reasons[0].Reason != "no gateway frames for 90s" {
		t.Fatalf("degraded transition = %+v", last)
	}
	if len(reloads) != 1 || reloads[0] != "g1" {
		t.Fatalf("reloads = %v (want exactly one within the 30s cooldown)", reloads)
	}
	if r := h.advance(20 * time.Second); len(r) != 0 {
		t.Fatalf("reload inside cooldown: %v", r)
	}
	if r := h.advance(15 * time.Second); len(r) != 1 {
		t.Fatalf("reload after cooldown: %v", r)
	}
	h.m.Ready("g1")
	h.m.Frame("g1", h.now)
	h.m.Tick()
	if h.overall() != OK {
		t.Fatalf("reconnecting→ok needs no hold; overall=%s", h.overall())
	}
}

func TestSubscriptionLostDegradedWithHold(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.SubscriptionLost("g1")
	h.m.Tick()
	if h.guild("g1") != Degraded || h.overall() != Degraded {
		t.Fatalf("guild=%s overall=%s", h.guild("g1"), h.overall())
	}
	if r := h.advance(time.Second); len(r) != 0 {
		t.Fatalf("reload before 2s: %v", r)
	}
	if r := h.advance(2 * time.Second); len(r) != 1 {
		t.Fatalf("reload due after 2s: %v", r)
	}
	h.m.SocketOpened("g1")
	h.m.Ready("g1")
	for i := 0; i < 25; i++ {
		h.m.Frame("g1", h.now)
		h.advance(time.Second)
	}
	if h.overall() != Degraded {
		t.Fatalf("hold not respected: %s", h.overall())
	}
	for i := 0; i < 10; i++ {
		h.m.Frame("g1", h.now)
		h.advance(time.Second)
	}
	if h.overall() != OK {
		t.Fatalf("after 30s stable: %s", h.overall())
	}
}

func TestDegradedReloadWithoutReadyKeepsRecovering(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.SubscriptionLost("g1")
	if r := h.advance(3 * time.Second); len(r) != 1 {
		t.Fatalf("degraded reload: %v", r)
	}
	// The reloaded page never connects.
	h.m.SocketClosed("g1")
	if r := h.advance(60 * time.Second); len(r) != 0 {
		t.Fatalf("reload before liveness expired: %v", r)
	}
	if r := h.advance(40 * time.Second); len(r) != 1 {
		t.Fatalf("a failed degraded reload must be retried: %v", r)
	}
	if h.guild("g1") != Reconnecting {
		t.Fatalf("guild = %s, want reconnecting", h.guild("g1"))
	}
	if r := h.advance(2 * time.Minute); len(r) == 0 || h.overall() != Down {
		t.Fatalf("reloads=%v overall=%s, want more reloads and down", r, h.overall())
	}
}

func TestSocketLossDuringDegradedHoldCountsTowardDown(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.SubscriptionLost("g1")
	if r := h.advance(3 * time.Second); len(r) != 1 {
		t.Fatalf("degraded reload: %v", r)
	}
	h.up("g1") // the reload recovered it; the hold is still running
	h.m.SocketClosed("g1")
	if h.advance(10 * time.Second); h.guild("g1") != Degraded {
		t.Fatalf("guild = %s, want the hold to cover a short reconnect", h.guild("g1"))
	}
	if r := h.advance(90 * time.Second); len(r) != 1 || h.guild("g1") != Reconnecting {
		t.Fatalf("reloads=%v guild=%s, want one reload and reconnecting", r, h.guild("g1"))
	}
	if reasons := h.m.Snapshot().Reasons; len(reasons) != 1 || reasons[0].Reason == "subscription lost" {
		t.Fatalf("stale reason: %+v", reasons)
	}
	if h.advance(2 * time.Minute); h.overall() != Down {
		t.Fatalf("overall = %s, want down", h.overall())
	}
}

func TestReloadDoesNotMoveLastFrame(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	want := h.now
	if r := h.advance(10 * time.Minute); len(r) < 2 {
		t.Fatalf("reloads = %v", r)
	}
	h.m.Ready("g1")
	if got := h.m.Snapshot().Guilds["g1"].LastFrame; !got.Equal(want) {
		t.Fatalf("LastFrame = %s, want the last real frame at %s", got, want)
	}
}

func TestTimesAreUTC(t *testing.T) {
	h := newHarness(t, "g1")
	h.now = h.now.In(time.FixedZone("test", -8*60*60))
	h.up("g1")
	h.m.HeartbeatACK("g1", h.now)
	s := h.m.Snapshot()
	for name, at := range map[string]time.Time{
		"since": s.Since, "lastFrame": s.Guilds["g1"].LastFrame, "lastHeartbeatAck": s.Guilds["g1"].LastHeartbeatACK,
		"transition at": h.trans[0].At, "transition since": h.trans[0].Since,
	} {
		if at.Location() != time.UTC {
			t.Errorf("%s = %s, want UTC", name, at)
		}
	}
}

// Without the monotonic reading, a wall clock change would move every timeout.
func TestStoredTimesKeepMonotonicReading(t *testing.T) {
	m := New([]string{"g1"}, time.Now, nil)
	m.SocketOpened("g1")
	m.Ready("g1")
	m.HeartbeatACK("g1", time.Now())
	m.Tick()
	g := m.guilds["g1"]
	m.SubscriptionLost("g1")
	reloadDue := g.reloadDue
	for name, at := range map[string]time.Time{
		"since": m.since, "lastFrame": g.lastFrame, "lastACK": g.lastACK,
		"livenessSince": g.livenessSince, "rawOKSince": g.rawOKSince, "reloadDue": reloadDue,
	} {
		if at == at.Round(0) { // Round(0) only strips the monotonic reading
			t.Errorf("%s = %s has no monotonic reading", name, at)
		}
	}
}

func TestNeedsUserBeforeFirstReady(t *testing.T) {
	h := newHarness(t, "g1", "g2")
	h.m.Tick()
	h.m.NeedsUser("g1", "unsupported_gateway")
	h.m.NeedsUser("g2", "unsupported_gateway")
	h.m.Tick()
	if h.overall() != NeedsUser {
		t.Fatalf("overall = %s, want needs_user", h.overall())
	}
	if len(h.trans) != 1 || h.trans[0].State != NeedsUser || h.trans[0].Previous != string(Starting) {
		t.Fatalf("transitions = %+v", h.trans)
	}
}

func TestNeedsUserPersistsUntilRestart(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.NeedsUser("g1", "channel_lost:c1")
	h.m.SubscriptionLost("g1")
	h.m.Tick()
	if h.overall() != NeedsUser || h.guild("g1") != NeedsUser || h.m.Snapshot().Reasons[0].Reason != "channel_lost:c1" {
		t.Fatalf("overall=%s guild=%s reasons=%+v", h.overall(), h.guild("g1"), h.m.Snapshot().Reasons)
	}
	h.m.Ready("g1")
	for i := 0; i < 120; i++ {
		h.m.Frame("g1", h.now)
		h.advance(time.Second)
	}
	if h.overall() != NeedsUser || h.guild("g1") != NeedsUser {
		t.Fatalf("needs_user cleared without a restart: overall=%s guild=%s", h.overall(), h.guild("g1"))
	}
}

func TestDegradedClearedBeforeTickStillHolds(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.SubscriptionLost("g1")
	h.m.Ready("g1")
	h.m.Tick()
	if h.overall() != Degraded || h.guild("g1") != Degraded {
		t.Fatalf("trigger cleared before Tick was skipped: overall=%s guild=%s", h.overall(), h.guild("g1"))
	}
	for i := 0; i < 29; i++ {
		h.m.Frame("g1", h.now)
		h.advance(time.Second)
	}
	if h.overall() != Degraded {
		t.Fatalf("30s hold not applied: %s", h.overall())
	}
	h.m.Frame("g1", h.now)
	h.advance(2 * time.Second)
	if h.overall() != OK {
		t.Fatalf("after 30s stable: %s", h.overall())
	}
}

func TestStaleFrameDoesNotRewindLiveness(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.advance(60 * time.Second)
	h.m.Frame("g1", h.now)
	h.m.Frame("g1", h.now.Add(-time.Minute))
	h.m.HeartbeatACK("g1", h.now.Add(-time.Minute))
	if r := h.advance(60 * time.Second); len(r) != 0 || h.overall() != OK {
		t.Fatalf("stale frame rewound liveness; reloads=%v overall=%s", r, h.overall())
	}
}

func TestSnapshotReasonsMatchLastTick(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	h.m.ChromeDown()
	if s := h.m.Snapshot(); s.Overall != OK || len(s.Reasons) != 0 {
		t.Fatalf("snapshot ran ahead of Tick: %+v", s)
	}
	h.m.Tick()
	if s := h.m.Snapshot(); s.Overall != Down || len(s.Reasons) != 1 || s.Reasons[0].Reason != "chrome unreachable" {
		t.Fatalf("snapshot after Tick: %+v", s)
	}
}

func TestTransitionCallbackMayReenter(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var m *Machine
	var seen []Overall
	m = New([]string{"g1"}, func() time.Time { return now }, func(s event.Status) {
		seen = append(seen, m.Snapshot().Overall)
		m.Frame("g1", now)
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.SocketOpened("g1")
		m.Ready("g1")
		m.Tick()
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("transition callback deadlocked")
	}
	if len(seen) != 1 || seen[0] != OK {
		t.Fatalf("callback saw %v", seen)
	}
}

func TestDownConditions(t *testing.T) {
	h := newHarness(t, "g1", "g2")
	h.up("g1")
	h.up("g2")
	h.m.ChromeDown()
	h.m.Tick()
	if h.overall() != Down {
		t.Fatalf("chrome down: %s", h.overall())
	}
	h.m.ChromeUp()
	h.m.SocketClosed("g1")
	h.m.SocketClosed("g2")
	h.advance(time.Second)
	if h.overall() != Degraded {
		t.Fatalf("both reconnecting briefly: %s", h.overall())
	}
	h.advance(2 * time.Minute)
	if h.overall() != Down {
		t.Fatalf("all reconnecting 2min: %s", h.overall())
	}
	h.up("g1")
	if h.overall() != Degraded {
		t.Fatalf("one back: %s", h.overall())
	}
}

func TestOneTransitionPerChange(t *testing.T) {
	h := newHarness(t, "g1")
	h.up("g1")
	n := len(h.trans)
	for i := 0; i < 10; i++ {
		h.m.Frame("g1", h.now)
		h.advance(time.Second)
	}
	if len(h.trans) != n {
		t.Fatalf("spurious transitions: %d → %d", n, len(h.trans))
	}
}
