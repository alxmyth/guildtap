// Package status derives the watcher's health from gateway and browser
// signals. It is pure: inputs and Tick, no I/O.
package status

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/alxmyth/guildtap/event"
)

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
	lastFrame  time.Time
	lastACK    time.Time
	degraded   string // reason, "" when not degraded
	needsUser  string // reason, "" when not set; never cleared
	// pendingDegraded remembers a trigger until a Tick reports it, so a
	// trigger cleared before the next Tick still starts the hold.
	pendingDegraded string

	reported   GuildState
	reason     string
	rawOKSince time.Time
	reloadDue  time.Time
	lastReload time.Time
}

type GuildSnapshot struct {
	State            GuildState
	Reason           string
	SocketOpen       bool
	LastFrame        time.Time
	LastHeartbeatACK time.Time
}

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
	tickMu       sync.Mutex
	mu           sync.Mutex
	now          func() time.Time
	onTransition func(event.Status)
	guilds       map[string]*guild
	ids          []string
	chromeDown   bool
	overall      Overall
	since        time.Time
	reasons      []event.Reason
	allReconnect time.Time
}

func New(guildIDs []string, now func() time.Time, onTransition func(event.Status)) *Machine {
	m := &Machine{now: now, onTransition: onTransition, guilds: map[string]*guild{}, overall: Starting, since: now(), reasons: []event.Reason{}}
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

func (m *Machine) SocketOpened(id string) { m.with(id, func(g *guild) { g.socketOpen = true }) }

func (m *Machine) SocketClosed(id string) {
	m.with(id, func(g *guild) { g.socketOpen, g.ready = false, false })
}

// Ready marks a READY or RESUMED dispatch.
func (m *Machine) Ready(id string) {
	m.with(id, func(g *guild) {
		g.ready, g.everReady, g.socketOpen = true, true, true
		g.degraded = ""
		g.lastFrame = m.now()
	})
}

// Frame records a gateway frame; an out-of-order older timestamp never moves
// the liveness clock backwards.
func (m *Machine) Frame(id string, at time.Time) {
	m.with(id, func(g *guild) {
		if at.After(g.lastFrame) {
			g.lastFrame = at
		}
	})
}

func (m *Machine) HeartbeatACK(id string, at time.Time) {
	m.with(id, func(g *guild) {
		g.lastACK = at
		if at.After(g.lastFrame) {
			g.lastFrame = at
		}
	})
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

func (m *Machine) ChromeDown() { m.mu.Lock(); m.chromeDown = true; m.mu.Unlock() }
func (m *Machine) ChromeUp()   { m.mu.Lock(); m.chromeDown = false; m.mu.Unlock() }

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
		if raw == Reconnecting && now.Sub(g.lastFrame) > livenessTimeout && g.reloadDue.IsZero() {
			// Liveness expired: require a fresh READY/RESUMED and reload.
			// Each reload resets the frame clock, so a dead window is
			// reloaded again every livenessTimeout, never faster than
			// reloadCooldown.
			g.ready = false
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
			g.lastReload, g.reloadDue, g.lastFrame = now, time.Time{}, now
		}
	}
	if allReconnecting {
		if m.allReconnect.IsZero() {
			m.allReconnect = now
		}
	} else {
		m.allReconnect = time.Time{}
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
	if now.Sub(g.lastFrame) > livenessTimeout {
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
		Schema: event.Schema, Type: event.TypeStatus, At: now,
		State: string(next), Previous: string(prev), Reasons: append([]event.Reason{}, reasons...), Since: now,
	}
}

// computeOverall is pure; Tick maintains m.allReconnect.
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
	if !m.allReconnect.IsZero() && now.Sub(m.allReconnect) >= downAfter {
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
	s := Snapshot{Overall: m.overall, Since: m.since, Reasons: reasons, Guilds: map[string]GuildSnapshot{}}
	for id, g := range m.guilds {
		s.Guilds[id] = GuildSnapshot{State: g.reported, Reason: g.reason, SocketOpen: g.socketOpen, LastFrame: g.lastFrame, LastHeartbeatACK: g.lastACK}
	}
	return s
}
