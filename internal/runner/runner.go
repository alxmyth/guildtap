// Package runner wires every component into the running service: Chrome
// windows feed gateway sessions, whose messages are normalised, tagged and
// published to the hub, while the status machine drives reloads and
// relaunches.
package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/api"
	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/cdp"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/hub"
	"github.com/alxmyth/guildtap/internal/rules"
	"github.com/alxmyth/guildtap/internal/status"
)

// relaunchBackoff is the wait before each Chrome relaunch in a crash loop;
// the last step repeats until Chrome stays up for stableRun.
var relaunchBackoff = []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second}

const (
	// profileBusyRetry is the wait while another Chrome owns the profile or
	// another process owns the debug port.
	profileBusyRetry = 30 * time.Second
	// stableRun is how long Chrome must stay up for the relaunch backoff to
	// start over, so a crash after a healthy session waits 1 s, not 10 s.
	stableRun = time.Minute
	// callTimeout bounds every CDP call: gateway backpressure can stall
	// responses.
	callTimeout = 10 * time.Second
	// launchTimeout bounds Launch. Its own waits add up to about 33 s (2 s
	// probing a leftover DevToolsActivePort, 1 s dialing the debug port,
	// 30 s for Chrome to announce its debugger), but it sets no deadline
	// on its CDP dial and first call.
	launchTimeout = 60 * time.Second
)

// Runner owns the watched guilds' windows and the pipeline behind them.
type Runner struct {
	cfg     *config.Config
	log     *slog.Logger
	rules   *rules.Set
	hub     *hub.Hub
	names   *gateway.Names
	machine *status.Machine
	guilds  map[string]*guildRun // by guild ID; fixed after New
	// lost carries the guild IDs of lost windows to runWindows, which
	// reopens them, since Sink methods must not call Chrome.
	lost chan string
	// lastOpen is when the last window open returned, its navigation
	// included, kept across relaunches so windowSpacing holds after a crash
	// too. Only the runChrome goroutine uses it.
	lastOpen time.Time
	// windowSpacing keeps window opens, and so gateway IDENTIFYs, apart;
	// loadBackoff is the extra wait after each failed page load in a row.
	// Fields so tests can shorten them; fixed while runWindows runs.
	windowSpacing time.Duration
	loadBackoff   []time.Duration

	mu        sync.Mutex
	bySession map[string]*guildRun // by window session ID, while the window is open
	// lostEarly holds the session IDs of windows lost before register saw
	// them, for register to refuse.
	lostEarly map[string]bool
	// forgotten holds the session IDs of windows forget dropped before
	// Chrome's loss report was routed, for WindowLost to ignore.
	forgotten map[string]bool
	channels  map[string]api.ChannelHealth
	latencies []int64
}

// New returns a Runner for the guilds in cfg that tags messages by rs and
// publishes them and status changes to h. Run starts it.
func New(cfg *config.Config, rs *rules.Set, h *hub.Hub, log *slog.Logger) *Runner {
	r := &Runner{cfg: cfg, log: log, rules: rs, hub: h, names: gateway.NewNames(),
		guilds: map[string]*guildRun{}, lost: make(chan string, config.MaxGuilds),
		windowSpacing: gateway.IdentifySpacing, loadBackoff: relaunchBackoff,
		bySession: map[string]*guildRun{}, lostEarly: map[string]bool{}, forgotten: map[string]bool{}, channels: map[string]api.ChannelHealth{}}
	var ids []string
	for _, w := range cfg.Watch {
		ids = append(ids, w.GuildID)
		r.guilds[w.GuildID] = &guildRun{r: r, guildID: w.GuildID, channelID: w.ChannelIDs[0]}
	}
	r.machine = status.New(ids, time.Now, func(s event.Status) {
		log.Info("status", "state", s.State, "previous", s.Previous, "reasons", s.Reasons)
		h.PublishStatus(s)
	})
	return r
}

func (r *Runner) health() api.Health {
	snap := r.machine.Snapshot()
	h := api.Health{Schema: event.Schema, BootID: r.hub.BootID(), State: string(snap.Overall), Since: snap.Since,
		Reasons: snap.Reasons, Guilds: map[string]api.GuildHealth{}, Channels: map[string]api.ChannelHealth{},
		Subscribers: r.hub.SubscriberCount()}
	for id, g := range snap.Guilds {
		h.Guilds[id] = api.GuildHealth{State: string(g.State), Reason: g.Reason, LastFrame: g.LastFrame, LastHeartbeatACK: g.LastHeartbeatACK}
	}
	r.mu.Lock()
	for id, c := range r.channels {
		h.Channels[id] = c
	}
	h.Latencies = append([]int64{}, r.latencies...)
	r.mu.Unlock()
	return h
}

// Run serves the API, then keeps Chrome and its windows running until ctx
// ends, which returns nil. It returns an error when the API cannot start or
// stops serving, or Chrome cannot be executed at all.
func (r *Runner) Run(ctx context.Context) error {
	// The handler is built first so a bad listen address leaks no listener.
	handler, err := api.New(r.hub, r.rules.Known, r.health).Handler(r.cfg.API.Listen)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", r.cfg.API.Listen)
	if err != nil {
		return err
	}
	return r.serve(ctx, ln, handler)
}

// serve is Run once the API listener is open.
func (r *Runner) serve(ctx context.Context, ln net.Listener, handler http.Handler) error {
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	// A server that stops serving ends Run, Chrome included, rather than
	// leave the service running without its API: launchd restarts it.
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			fail(fmt.Errorf("%w: %w", errAPIStopped, err))
		}
	}()
	defer srv.Close()
	r.log.Info("api listening", "addr", r.cfg.API.Listen)

	step := 0 // into relaunchBackoff
	for {
		up, err := r.runChrome(ctx)
		if ctx.Err() != nil {
			return apiFailure(ctx)
		}
		if errors.Is(err, browser.ErrStart) {
			return err // bad chromePath or permissions: fatal
		}
		r.machine.ChromeDown()
		// Publish "down" now. A reload this Tick returns is moot: every
		// window is reopened, freshly loaded, after the relaunch.
		r.machine.Tick()
		var wait time.Duration
		wait, step = relaunchWait(step, up, err)
		if inUse(err) {
			// Another Chrome owns the profile (e.g. `guildtap login`
			// is still open) or another process owns the debug port. Never
			// attach to either; wait for it to go away.
			r.log.Error("chrome profile or debug port in use; waiting", "err", err, "in", wait)
		} else {
			r.log.Error("chrome session ended; relaunching", "err", err, "in", wait)
		}
		if !sleepCtx(ctx, wait) {
			return apiFailure(ctx)
		}
	}
}

// runChrome launches Chrome and runs its windows until ctx ends, Chrome or
// its CDP connection goes away, or a tab cannot be created, navigated or
// closed. It reports how long Chrome was up: zero when it did not launch.
func (r *Runner) runChrome(ctx context.Context) (time.Duration, error) {
	lctx, cancel := context.WithTimeout(ctx, launchTimeout)
	chrome, err := browser.Launch(lctx, browser.Options{
		ChromePath: r.cfg.Browser.ChromePath, ProfileDir: r.cfg.Browser.ProfileDir, DebugPort: r.cfg.Browser.DebugPort})
	cancel()
	if err != nil {
		return 0, err
	}
	r.machine.ChromeUp()
	start := time.Now()
	err = r.runWindows(ctx, chrome)
	return time.Since(start), err
}

// runWindows opens the windows in chrome and keeps them open, reopening and
// reloading them as needed, until ctx ends, Chrome or its CDP connection
// goes away, or a tab cannot be created, navigated or closed.
func (r *Runner) runWindows(ctx context.Context, chrome *browser.Chrome) error {
	// Run must be draining events before any window opens. The windows are
	// forgotten only after Run has returned, so no Sink call can reach a
	// session after it is closed.
	runDone := make(chan struct{})
	var runErr error
	go func() {
		runErr = chrome.Run(ctx, r)
		close(runDone)
	}()
	defer func() {
		chrome.Close() // ends the CDP connection too, which ends Run
		<-runDone
		r.resetWindows()
	}()

	// pending holds guilds waiting for a window; each opens windowSpacing
	// after the open before it returned, and a guild whose page failed to
	// load no sooner than its retryAt.
	var pending []string
	for _, w := range r.cfg.Watch {
		pending = append(pending, w.GuildID)
	}
	open := func(g *guildRun) error { return r.openGuildWindow(ctx, chrome, g) }
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		// An open runs here, between selects, and can take 3 × callTimeout
		// (open, navigate, and close a tab that failed to load):
		// reopens and reload ticks wait for it. A shutdown or a Chrome exit
		// waits little, since either ends the open's CDP calls.
		next, err := r.openNext(pending, open)
		if err != nil {
			// The tab could not be created, or Chrome no longer answers or
			// refused to close it: relaunching resets every window.
			return err
		}
		pending = next
		select {
		case <-ctx.Done():
			return nil
		case <-chrome.Exited():
			return fmt.Errorf("chrome exited: %s", chrome.ExitStatus())
		case <-runDone:
			if ctx.Err() != nil {
				return nil // a shutdown ends Run too
			}
			return fmt.Errorf("cdp connection ended: %w", runErr)
		case id := <-r.lost:
			r.log.Warn("tab lost (discarded, crashed or closed); reopening", "guild", id)
			pending = append(pending, id)
		case <-ticker.C:
			// Tick consumes every reload it returns, so it runs here, where
			// Chrome is up to carry them out, and not while waiting.
			r.reload(ctx, chrome, r.machine.Tick())
		}
	}
}

// openNext opens the first pending guild's window that is due with open,
// once windowSpacing has passed since the previous open returned, and
// returns the guilds still pending.
func (r *Runner) openNext(pending []string, open func(*guildRun) error) ([]string, error) {
	now := time.Now()
	if now.Sub(r.lastOpen) < r.windowSpacing {
		return pending, nil
	}
	i := slices.IndexFunc(pending, func(id string) bool { return !now.Before(r.guilds[id].retryAt) })
	if i < 0 {
		return pending, nil
	}
	g := r.guilds[pending[i]]
	err := open(g)
	// Spacing runs from the end of the open, navigation included: from its
	// start, a slow open (a cold Chrome) would bring the next navigation,
	// and so its IDENTIFY, closer than windowSpacing. A failed open counts
	// too, so the spacing holds across the relaunch it causes.
	r.lastOpen = time.Now()
	rest := append(pending[:i:i], pending[i+1:]...)
	switch {
	case errors.Is(err, errTabFailed):
		// A page that keeps failing to load, e.g. for as long as the
		// network is down, would otherwise bring a new tab, or a new window
		// for a lone guild, every windowSpacing. Each failure in a row adds
		// a longer loadBackoff step to the guild's wait.
		wait := r.windowSpacing + r.loadBackoff[min(g.loadFailures, len(r.loadBackoff)-1)]
		g.loadFailures++
		g.retryAt = r.lastOpen.Add(wait)
		r.log.Warn("tab failed to load; reopening it", "guild", g.guildID, "err", err, "in", wait)
		return rest, nil
	case err != nil:
		return nil, fmt.Errorf("open window for guild %s: %w", g.guildID, err)
	}
	g.loadFailures = 0
	return rest, nil
}

// errTabFailed reports an open whose page did not load: the tab is closed,
// or already gone, and WindowLost or forget queues the reopen.
var errTabFailed = errors.New("tab failed to load")

// openGuildWindow opens a tab at about:blank and registers it, so the
// first gateway socket's creation is observed, then navigates to the
// guild's parked channel. The guilds share one window, as tabs, unless the
// user drags them apart.
func (r *Runner) openGuildWindow(ctx context.Context, chrome *browser.Chrome, g *guildRun) error {
	cctx, cancel := context.WithTimeout(ctx, callTimeout)
	win, err := chrome.OpenTab(cctx, g.guildID, "about:blank")
	cancel()
	if err != nil {
		return err
	}
	if !r.register(g, win) {
		return nil // already lost; register queued its reopen
	}
	cctx, cancel = context.WithTimeout(ctx, callTimeout)
	err = chrome.Navigate(cctx, win, g.channelURL())
	cancel()
	if err == nil {
		r.log.Info("tab opened", "guild", g.guildID, "url", g.channelURL())
		return nil
	}
	if ctx.Err() != nil {
		return nil // shutting down: runWindows returns at its next select
	}
	if !r.isWindow(g, win) {
		return nil // lost while navigating; WindowLost queued its reopen
	}
	if !chromeAnswered(err) {
		// The navigation timed out or the connection is gone: Chrome no
		// longer answers, and relaunching it resets every window.
		return err
	}
	// The page failed to load (errorText, e.g. while the network is down),
	// or Chrome refused to navigate a tab closed or crashed meanwhile. The
	// tab is retried in a fresh one, leaving Chrome and the other guilds
	// running: closing it makes Chrome report it lost, and WindowLost
	// queues the reopen, or forget does when it is already gone.
	cctx, cancel = context.WithTimeout(ctx, callTimeout)
	defer cancel()
	cerr := chrome.CloseWindow(cctx, win)
	switch {
	case ctx.Err() != nil:
		return nil
	case cerr == nil:
		return fmt.Errorf("%w: %w", errTabFailed, err)
	case targetGone(cerr):
		// Chrome no longer has the tab, and the event that reports its
		// loss may not have been routed yet.
		r.forget(win)
		return fmt.Errorf("%w: %w", errTabFailed, err)
	}
	// A tab that cannot be closed ends the session: Chrome no longer
	// answers, or refused for another reason and the tab may still be
	// open, where opening another would leave it running untracked.
	return fmt.Errorf("%w (closing the tab: %v)", err, cerr)
}

// targetGone reports whether err is Chrome's answer that the target does
// not exist, the only answer that proves a tab is already closed.
func targetGone(err error) bool {
	e, ok := errors.AsType[*cdp.Error](err)
	return ok && strings.Contains(strings.ToLower(e.Message), "no target with given id")
}

// chromeAnswered reports whether err is Chrome's answer to a call, a page
// that failed to load or a protocol error, rather than a call that timed
// out or a connection that is gone.
func chromeAnswered(err error) bool {
	if errors.Is(err, browser.ErrPageLoad) {
		return true
	}
	_, ok := errors.AsType[*cdp.Error](err)
	return ok
}

// isWindow reports whether win is still g's registered window.
func (r *Runner) isWindow(g *guildRun, win *browser.Window) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return g.window == win
}

// register makes win the guild's window, with a new gateway session, and
// reports whether it did. A window lost while it was still opening is
// refused: WindowLost had no guild to reopen it for, so register queues the
// reopen instead.
func (r *Runner) register(g *guildRun, win *browser.Window) bool {
	r.mu.Lock()
	if r.lostEarly[win.SessionID] {
		delete(r.lostEarly, win.SessionID)
		r.mu.Unlock()
		r.queueReopen(g.guildID)
		return false
	}
	g.window, g.session = win, gateway.NewSession(g)
	r.bySession[win.SessionID] = g
	r.mu.Unlock()
	return true
}

// reload reloads the windows the machine asks for. A guild without a window
// is skipped: its reopen is queued or pending, and loads the page afresh
// anyway.
func (r *Runner) reload(ctx context.Context, chrome *browser.Chrome, ids []string) {
	for _, id := range ids {
		r.mu.Lock()
		win := r.guilds[id].window
		r.mu.Unlock()
		if win == nil {
			continue
		}
		r.log.Warn("reloading window", "guild", id)
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		err := chrome.Reload(cctx, win)
		cancel()
		if err != nil {
			r.log.Error("reload failed", "guild", id, "err", err)
		}
	}
}

// resetWindows forgets every window once Chrome is gone and Run has
// returned. Sessions are closed outside r.mu: Close waits for the decode
// goroutine, which may itself be waiting for r.mu in guildRun.message.
func (r *Runner) resetWindows() {
	r.mu.Lock()
	var sessions []*gateway.Session
	for _, g := range r.bySession {
		sessions = append(sessions, g.session)
		g.window, g.session = nil, nil
	}
	r.bySession, r.lostEarly, r.forgotten = map[string]*guildRun{}, map[string]bool{}, map[string]bool{}
	r.mu.Unlock()
	for _, s := range sessions {
		s.Close()
	}
	// A closed session reports no OnSocketClosed, and no Handler call can
	// follow Close, so this is the last word until a new READY.
	for id := range r.guilds {
		r.machine.SocketClosed(id)
	}
	// Reopens queued for the old Chrome are moot: the next runChrome opens
	// every window.
	for {
		select {
		case <-r.lost:
		default:
			return
		}
	}
}

// sessionFor returns the gateway session of an open window, or nil.
func (r *Runner) sessionFor(w *browser.Window) *gateway.Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.bySession[w.SessionID]; g != nil {
		return g.session
	}
	return nil
}

// Runner implements browser.Sink by routing events to the window's gateway
// session.
var _ browser.Sink = (*Runner)(nil)

func (r *Runner) WebSocketCreated(w *browser.Window, id, socketURL string) {
	if s := r.sessionFor(w); s != nil {
		s.SocketCreated(id, socketURL)
	}
}

func (r *Runner) WebSocketFrame(w *browser.Window, id string, opcode int, payload []byte, at time.Time) {
	if s := r.sessionFor(w); s != nil {
		s.Frame(id, opcode, payload, at)
	}
}

// WebSocketFrameSent ignores sent frames: IDENTIFY and RESUME carry the
// account token, and the runner needs nothing from them.
func (r *Runner) WebSocketFrameSent(*browser.Window, string, int, []byte) {}

func (r *Runner) WebSocketClosed(w *browser.Window, id string) {
	if s := r.sessionFor(w); s != nil {
		s.SocketClosed(id)
	}
}

func (r *Runner) Navigated(w *browser.Window, pageURL string) {
	r.log.Info("navigated", "guild", w.Label, "url", browser.RedactURL(pageURL))
	// Login and verification pages are only logged; health is unchanged.
}

// RequestSent never logs the URL: its query string may carry a token.
func (r *Runner) RequestSent(w *browser.Window, reqURL string) {
	u, err := url.Parse(reqURL)
	if err != nil {
		return
	}
	if browser.IsHCaptchaHost(u.Hostname()) {
		// Only logged; health is unchanged.
		r.log.Warn("hcaptcha request observed", "guild", w.Label)
	}
}

// WindowLost closes the lost window's session and queues a reopen for
// runWindows; Sink methods must not call Chrome themselves. A window lost
// while it was still opening, before register saw it, has no session or
// guild yet: it is marked for register to refuse, and register queues the
// reopen.
func (r *Runner) WindowLost(w *browser.Window) {
	r.mu.Lock()
	g, s := r.dropLocked(w.SessionID)
	if g == nil {
		if r.forgotten[w.SessionID] {
			delete(r.forgotten, w.SessionID)
		} else {
			r.lostEarly[w.SessionID] = true
		}
	}
	r.mu.Unlock()
	if g != nil {
		r.closeLost(g, s)
	}
}

// forget drops a registered window whose tab Chrome says is gone and queues
// its reopen, as WindowLost does. Chrome's own loss report for it, once
// routed, is then ignored rather than taken for a window lost before
// register. If that report has already been handled, there is nothing left
// to do.
func (r *Runner) forget(w *browser.Window) {
	r.mu.Lock()
	g, s := r.dropLocked(w.SessionID)
	if g != nil {
		r.forgotten[w.SessionID] = true
	}
	r.mu.Unlock()
	if g != nil {
		r.closeLost(g, s)
	}
}

// dropLocked unregisters the window with the session ID, if any, and
// returns its guild and gateway session. r.mu must be held.
func (r *Runner) dropLocked(sessionID string) (*guildRun, *gateway.Session) {
	g := r.bySession[sessionID]
	if g == nil {
		return nil, nil
	}
	delete(r.bySession, sessionID)
	s := g.session
	g.window, g.session = nil, nil
	return g, s
}

// closeLost closes a dropped window's session and queues its reopen. It
// runs without r.mu, since Close waits for the decode goroutine.
func (r *Runner) closeLost(g *guildRun, s *gateway.Session) {
	s.Close()
	// A closed session reports no OnSocketClosed; report it here.
	r.machine.SocketClosed(g.guildID)
	r.queueReopen(g.guildID)
}

// queueReopen queues a guild's window for runWindows to reopen. It never
// blocks: WindowLost runs on the Run goroutine, and register on the one
// that drains the queue. A guild has at most one window, so the queue fills
// only if that invariant breaks.
func (r *Runner) queueReopen(id string) {
	select {
	case r.lost <- id:
	default:
		r.log.Error("lost-window queue full; window will not be reopened until relaunch", "guild", id)
	}
}

// relaunchWait returns the wait before relaunching Chrome after a session
// that was up for up and ended with err, and the backoff step for the next
// relaunch. Each relaunch climbs a step until Chrome stays up for stableRun,
// which starts the backoff over. A busy profile or debug port takes no step,
// since Chrome never ran.
func relaunchWait(step int, up time.Duration, err error) (time.Duration, int) {
	if inUse(err) {
		return profileBusyRetry, step
	}
	if up >= stableRun {
		step = 0
	}
	return relaunchBackoff[min(step, len(relaunchBackoff)-1)], step + 1
}

// inUse reports whether Launch found the profile owned by another Chrome or
// the debug port owned by another process.
func inUse(err error) bool {
	return errors.Is(err, browser.ErrProfileInUse) || errors.Is(err, browser.ErrPortInUse)
}

// errAPIStopped wraps the error of an API server that stopped serving.
var errAPIStopped = errors.New("api server stopped")

// apiFailure is what serve returns once ctx is done: the API server's
// failure when that is what ended ctx, or nil for a shutdown.
func apiFailure(ctx context.Context) error {
	if err := context.Cause(ctx); errors.Is(err, errAPIStopped) {
		return err
	}
	return nil
}

// sleepCtx waits for d and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
