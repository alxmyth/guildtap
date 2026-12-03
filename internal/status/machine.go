// Package status derives Guildtap's health from gateway and browser signals.
// It does no I/O: callers feed in signals and call Tick on a timer.
package status

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/alxmyth/guildtap/event"
)

// GuildState is the reported state of one watched guild.
type GuildState string

const (
	Connecting   GuildState = "connecting"
	OKGuild      GuildState = "ok"
	Reconnecting GuildState = "reconnecting"
)

// Degraded and NeedsUser are both guild and overall states. They are
// untyped so they compare against either type without conversion.
const (
	Degraded  = event.StateDegraded
	NeedsUser = event.StateNeedsUser
)

// Overall is the state of the whole service.
type Overall string

const (
	Starting Overall = event.StateStarting
	OK       Overall = event.StateOK
	Down     Overall = event.StateDown
)

const (
	livenessTimeout = 90 * time.Second
	reloadCooldown  = 30 * time.Second
	degradedReload  = 2 * time.Second
	degradedHold    = 30 * time.Second
	downAfter       = 2 * time.Minute
)

var livenessReason = fmt.Sprintf("no gateway frames for %ds", int(livenessTimeout/time.Second))

type guild struct {
	socketOpen bool
	ready      bool
	everReady  bool
	lastFrame  time.Time // newest received frame, for display only
	lastACK    time.Time
	// livenessSince is when the guild last showed life or was given a fresh
	// chance to: a frame, a READY or a reload. Silence is measured from it.
	livenessSince time.Time
	degraded      string // reason, "" when not degraded
	needsUser     string // reason, "" when not set; never cleared
	// pendingDegraded remembers a trigger until a Tick reports it, so a
	// trigger cleared before the next Tick still starts the hold.
	pendingDegraded string

	reported   GuildState
	reason     string
	rawOKSince time.Time
	reloadDue  time.Time
	lastReload time.Time
}

// GuildSnapshot is one guild's part of a Snapshot. LastFrame and
// LastHeartbeatACK are zero before the first one.
type GuildSnapshot struct {
	State            GuildState
	Reason           string
	LastFrame        time.Time
	LastHeartbeatACK time.Time
}

// Snapshot is the state as of the last Tick.
type Snapshot struct {
	Overall Overall
	Since   time.Time
	Reasons []event.Reason
	Guilds  map[string]GuildSnapshot
}

// Machine is safe for concurrent use.
type Machine struct {
	// tickMu serializes Tick, including its callback, so transitions are
	// delivered in order. Inputs and Snapshot take only mu.
	tickMu               sync.Mutex
	mu                   sync.Mutex
	now                  func() time.Time
	onTransition         func(event.Status)
	guilds               map[string]*guild
	ids                  []string
	chromeDown           bool
	overall              Overall
	since                time.Time
	reasons              []event.Reason
	allReconnectingSince time.Time
}

// New returns a Machine for the given guilds, in the Starting state. Reported
// times are in UTC, so they do not disclose the host's time zone. Times are
// converted only when reported: UTC drops the monotonic reading, without which
// a wall clock change would expire or stretch timeouts. onTransition
// may be nil; see Tick for what it may call.
func New(guildIDs []string, clock func() time.Time, onTransition func(event.Status)) *Machine {
	m := &Machine{now: clock, onTransition: onTransition, guilds: map[string]*guild{}, overall: Starting, since: clock(), reasons: []event.Reason{}}
	for _, id := range guildIDs {
		m.guilds[id] = &guild{reported: Connecting}
		m.ids = append(m.ids, id)
	}
	sort.Strings(m.ids)
	return m
}

func (m *Machine) with(id string, f func(g *guild)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g := m.guilds[id]; g != nil {
		f(g)
	}
}

// SocketOpened marks the guild's gateway socket as open.
func (m *Machine) SocketOpened(id string) { m.with(id, func(g *guild) { g.socketOpen = true }) }

// SocketClosed marks the socket as closed; the guild then needs a new Ready.
func (m *Machine) SocketClosed(id string) {
	m.with(id, func(g *guild) { g.socketOpen, g.ready = false, false })
}

// Ready marks a READY or RESUMED dispatch. A pending reload stays scheduled,
// because RESUMED does not prove that a lost subscription is back; the cost is
// one redundant reload when a READY did restore it.
func (m *Machine) Ready(id string) {
	m.with(id, func(g *guild) {
		g.ready, g.everReady, g.socketOpen = true, true, true
		g.degraded = ""
		g.livenessSince = m.now()
	})
}

// Frame records a gateway frame received at the given time.
func (m *Machine) Frame(id string, at time.Time) {
	m.with(id, func(g *guild) { g.frame(at) })
}

// HeartbeatACK records a heartbeat acknowledgement, which is also a frame.
func (m *Machine) HeartbeatACK(id string, at time.Time) {
	m.with(id, func(g *guild) {
		g.lastACK = at
		g.frame(at)
	})
}

// frame never moves either clock backwards on an out-of-order older timestamp.
func (g *guild) frame(at time.Time) {
	if at.After(g.lastFrame) {
		g.lastFrame = at
	}
	if at.After(g.livenessSince) {
		g.livenessSince = at
	}
}

// SubscriptionLost: a passive update arrived for a watched guild.
func (m *Machine) SubscriptionLost(id string) { m.degrade(id, "subscription lost") }

// DecodeError: the gateway stream could not be decoded.
func (m *Machine) DecodeError(id string) { m.degrade(id, "decode error") }

// degrade keeps g.ready as is: the socket is healthy, only our view of the
// guild is wrong, and the scheduled reload brings a fresh READY that clears
// the flag.
func (m *Machine) degrade(id, reason string) {
	m.with(id, func(g *guild) {
		g.degraded, g.pendingDegraded = reason, reason
		if g.reloadDue.IsZero() {
			g.reloadDue = m.now().Add(degradedReload)
		}
	})
}

// NeedsUser marks a condition only the user can fix, such as a watched
// channel that was deleted. Nothing clears it: the guild stays
// NeedsUser until the process restarts.
func (m *Machine) NeedsUser(id, reason string) {
	m.with(id, func(g *guild) { g.needsUser = reason })
}

// ChromeDown marks Chrome as unreachable, which makes the service Down.
func (m *Machine) ChromeDown() { m.mu.Lock(); m.chromeDown = true; m.mu.Unlock() }

// ChromeUp clears ChromeDown.
func (m *Machine) ChromeUp() { m.mu.Lock(); m.chromeDown = false; m.mu.Unlock() }

// Tick re-evaluates states, emits a transition if the overall state changed,
// and returns the guilds whose window should be reloaded now.
//
// Reported Degraded is sticky: once a guild is Degraded it stays so through
// the Connecting/Reconnecting phases of its recovery, and only becomes OK
// after raw OK has held for degradedHold. NeedsUser outranks every other
// state and is never cleared.
//
// Calls to Tick are serialized, so transitions are delivered in order. The
// transition callback runs after the state lock is released, so it may call
// Snapshot or any input method, but not Tick.
func (m *Machine) Tick() []string {
	m.tickMu.Lock()
	defer m.tickMu.Unlock()
	m.mu.Lock()
	reload, transition := m.tick()
	m.mu.Unlock()
	if transition != nil && m.onTransition != nil {
		m.onTransition(*transition)
	}
	return reload
}

func (m *Machine) tick() (reload []string, transition *event.Status) {
	now := m.now()
	allReconnecting := len(m.ids) > 0
	for _, id := range m.ids {
		g := m.guilds[id]
		if g.degraded != "" && g.reloadDue.IsZero() && !g.lastReload.IsZero() && now.Sub(g.lastReload) > livenessTimeout {
			// The degraded reload has fired (reloadDue is clear) and
			// brought no READY within livenessTimeout, so recovery failed.
			// Drop the degraded hold and treat the guild as reconnecting:
			// it is reloaded again and counts toward Down.
			g.degraded, g.ready = "", false
			g.reported = Reconnecting
			g.reloadDue = now
		}
		raw, reason := g.raw(now)
		if raw == Reconnecting && now.Sub(g.livenessSince) > livenessTimeout && g.reloadDue.IsZero() {
			// Liveness expired: require a fresh READY/RESUMED and reload.
			// Each reload resets the liveness clock, so a dead window is
			// reloaded again every livenessTimeout, never faster than
			// reloadCooldown. A degraded hold ends here: the guild is no
			// longer recovering, and must count toward Down.
			g.ready = false
			g.reported = Reconnecting
			g.reloadDue = now
		}
		if g.pendingDegraded != "" {
			// A raw NeedsUser below overrides this.
			g.reported, g.reason = Degraded, g.pendingDegraded
			g.rawOKSince = time.Time{}
			g.pendingDegraded = ""
		}
		held := g.reported == Degraded
		if raw != OKGuild {
			if !(held && (raw == Reconnecting || raw == Connecting)) {
				g.reported, g.reason = raw, reason
			}
			g.rawOKSince = time.Time{}
		} else {
			if g.rawOKSince.IsZero() {
				g.rawOKSince = now
			}
			if !held || now.Sub(g.rawOKSince) >= degradedHold {
				g.reported, g.reason = OKGuild, ""
			}
		}
		if g.reported != Reconnecting {
			allReconnecting = false
		}
		if !g.reloadDue.IsZero() && !now.Before(g.reloadDue) && now.Sub(g.lastReload) >= reloadCooldown {
			reload = append(reload, id)
			g.lastReload, g.reloadDue, g.livenessSince = now, time.Time{}, now
		}
	}
	if allReconnecting {
		if m.allReconnectingSince.IsZero() {
			m.allReconnectingSince = now
		}
	} else {
		m.allReconnectingSince = time.Time{}
	}
	return reload, m.evaluateOverall(now)
}

func (g *guild) raw(now time.Time) (GuildState, string) {
	if g.needsUser != "" {
		return NeedsUser, g.needsUser
	}
	if g.degraded != "" {
		return Degraded, g.degraded
	}
	if !g.socketOpen || !g.ready {
		if g.everReady {
			return Reconnecting, "socket closed or awaiting READY"
		}
		return Connecting, "awaiting first READY"
	}
	if now.Sub(g.livenessSince) > livenessTimeout {
		return Reconnecting, livenessReason
	}
	return OKGuild, ""
}

// evaluateOverall stores the overall state and its reasons, and returns the
// transition to emit, or nil when the overall state is unchanged.
func (m *Machine) evaluateOverall(now time.Time) *event.Status {
	next, reasons := m.computeOverall(now)
	m.reasons = reasons
	if next == m.overall {
		return nil
	}
	prev := m.overall
	m.overall, m.since = next, now
	return &event.Status{
		Schema: event.Schema, Type: event.TypeStatus, At: now.UTC(),
		State: string(next), Previous: string(prev), Reasons: append([]event.Reason{}, reasons...), Since: now.UTC(),
	}
}

// computeOverall changes nothing; tick maintains m.allReconnectingSince.
func (m *Machine) computeOverall(now time.Time) (Overall, []event.Reason) {
	reasons := []event.Reason{}
	if m.chromeDown {
		return Down, []event.Reason{{Reason: "chrome unreachable"}}
	}
	anyReady, anyNeedsUser, anyNotOK := false, false, false
	for _, id := range m.ids {
		g := m.guilds[id]
		anyReady = anyReady || g.everReady
		if g.reported == OKGuild {
			continue
		}
		if g.reported == NeedsUser {
			anyNeedsUser = true
		}
		anyNotOK = true
		reasons = append(reasons, event.Reason{GuildID: id, Reason: g.reason})
	}
	// NeedsUser comes before Starting: a condition such as
	// unsupported_gateway is raised before any READY and never clears.
	if anyNeedsUser {
		return NeedsUser, reasons
	}
	if !anyReady {
		return Starting, reasons
	}
	if !m.allReconnectingSince.IsZero() && now.Sub(m.allReconnectingSince) >= downAfter {
		return Down, reasons
	}
	if anyNotOK {
		return Degraded, reasons
	}
	return OK, reasons
}

// Snapshot is a consistent copy for /health: Overall, Since and Reasons all
// come from the last Tick.
func (m *Machine) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	reasons := append([]event.Reason{}, m.reasons...)
	s := Snapshot{Overall: m.overall, Since: m.since.UTC(), Reasons: reasons, Guilds: map[string]GuildSnapshot{}}
	for id, g := range m.guilds {
		s.Guilds[id] = GuildSnapshot{State: g.reported, Reason: g.reason, LastFrame: g.lastFrame.UTC(), LastHeartbeatACK: g.lastACK.UTC()}
	}
	return s
}
