package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/snowflake"
)

// windowFlags collects the repeatable --window GUILD_ID/CHANNEL_ID flag.
type windowFlags []string

func (w *windowFlags) String() string { return strings.Join(*w, ",") }

// Set rejects a malformed value while flags are parsed, before Chrome starts.
func (w *windowFlags) Set(v string) error {
	guild, channel, ok := strings.Cut(v, "/")
	if !ok || guild == "" || channel == "" {
		return errors.New("want GUILD_ID/CHANNEL_ID")
	}
	*w = append(*w, v)
	return nil
}

// spikeWindow observes one guild window and writes evidence.
type spikeWindow struct {
	label   string
	session *gateway.Session
	out     *jsonlWriter

	mu        sync.Mutex
	frames    int
	lastACK   time.Time
	lastFrame time.Time
	types     map[string]int
	lost      bool // set by WindowLost once no handler can still count: the next summary is the window's last
}

type jsonlWriter struct {
	mu sync.Mutex
	f  *os.File
}

func (j *jsonlWriter) write(rec map[string]any) {
	rec["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, err := json.Marshal(rec)
	if err != nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := j.f.Write(append(b, '\n')); err != nil {
		// Otherwise a full disk would go unnoticed until the analysis. The
		// error names the file, never the record.
		fmt.Fprintln(os.Stderr, "spike: write evidence:", err)
	}
}

func (w *spikeWindow) OnDispatch(d gateway.Dispatch) {
	w.mu.Lock()
	w.types[d.Type]++
	w.mu.Unlock()
	rec, line := dispatchEvidence(w.label, d)
	fmt.Println(line)
	w.out.write(rec)
}

// dispatchEvidence builds the record and the printed line for one dispatch.
// Only MESSAGE_CREATE and MESSAGE_UPDATE data is kept, in full, because the
// evidence must show the message shape.
func dispatchEvidence(label string, d gateway.Dispatch) (rec map[string]any, line string) {
	rec = map[string]any{"window": label, "event": "dispatch", "type": d.Type, "seq": d.Seq}
	switch d.Type {
	case "READY", "READY_SUPPLEMENTAL":
		// Never written: they carry the account token and personal details.
		rec["bytes"] = len(d.Data)
		return rec, fmt.Sprintf("[%s] %s (%d bytes)", label, d.Type, len(d.Data))
	case "MESSAGE_CREATE", "MESSAGE_UPDATE":
		var m struct {
			ID        string `json:"id"`
			ChannelID string `json:"channel_id"`
			GuildID   string `json:"guild_id"`
			Content   string `json:"content"`
			Author    struct {
				Username string `json:"username"`
			} `json:"author"`
			Embeds      []json.RawMessage `json:"embeds"`
			Components  []json.RawMessage `json:"components"`
			Attachments []json.RawMessage `json:"attachments"`
		}
		_ = json.Unmarshal(d.Data, &m)
		var latency int64 = -1
		if created, err := snowflake.Time(m.ID); err == nil {
			latency = d.ReceivedAt.Sub(created).Milliseconds()
		}
		rec["data"] = json.RawMessage(d.Data)
		rec["latencyMs"] = latency
		return rec, fmt.Sprintf("[%s] %s guild=%s channel=%s author=%s latency=%dms embeds=%d components=%d attachments=%d\n    %s",
			label, d.Type, m.GuildID, m.ChannelID, m.Author.Username, latency,
			len(m.Embeds), len(m.Components), len(m.Attachments), truncate(m.Content, 120))
	case "PASSIVE_UPDATE_V1", "PASSIVE_UPDATE_V2":
		var p struct {
			GuildID string `json:"guild_id"`
		}
		_ = json.Unmarshal(d.Data, &p)
		rec["guildId"] = p.GuildID
		return rec, fmt.Sprintf("[%s] !! %s for guild %s — this session is NOT subscribed to that guild", label, d.Type, p.GuildID)
	default:
		return rec, fmt.Sprintf("[%s] %s", label, d.Type)
	}
}

// summarize prints and writes the window's summary of the last minute, then
// resets its counters. It reports false once the window is lost: that
// summary is the window's last. The frames before the loss are in it, or in
// the one before it when a tick landed between the loss and the mark.
func (w *spikeWindow) summarize(now time.Time) (keep bool) {
	w.mu.Lock()
	rec, line := summaryEvidence(w.label, w.frames, w.types, w.lastFrame, w.lastACK, now)
	w.frames, w.types = 0, map[string]int{}
	lost := w.lost
	w.mu.Unlock()
	fmt.Println(line)
	w.out.write(rec)
	return !lost
}

// summaryEvidence builds the record and the printed line for one window's
// per-minute summary.
func summaryEvidence(label string, frames int, types map[string]int, lastFrame, lastACK, now time.Time) (rec map[string]any, line string) {
	frameAge, frameAgo := age(lastFrame, now)
	ackAge, ackAgo := age(lastACK, now)
	rec = map[string]any{"window": label, "event": "summary", "frames": frames,
		"lastFrameAgeS": frameAge, "lastAckAgeS": ackAge, "types": types}
	return rec, fmt.Sprintf("[%s] summary: frames=%d lastFrame=%s lastACK=%s types=%v",
		label, frames, frameAgo, ackAgo, types)
}

// age returns how long before now t was, in seconds for the record and as
// text for the printed line. A zero t means nothing has arrived yet: its age
// is null and printed as "never", not the 292 years (the largest Duration)
// that time.Since reports for a zero time.
func age(t, now time.Time) (seconds any, text string) {
	if t.IsZero() {
		return nil, "never"
	}
	d := now.Sub(t)
	return d.Seconds(), d.Round(time.Second).String() + " ago"
}

func (w *spikeWindow) OnHeartbeatACK(at time.Time) { w.mu.Lock(); w.lastACK = at; w.mu.Unlock() }
func (w *spikeWindow) OnFrame(at time.Time)        { w.mu.Lock(); w.frames++; w.lastFrame = at; w.mu.Unlock() }
func (w *spikeWindow) OnSocketOpened(id string, comp gateway.Compression) {
	fmt.Printf("[%s] gateway socket %s opened (%s)\n", w.label, id, comp)
	w.out.write(map[string]any{"window": w.label, "event": "socket_opened", "requestId": id, "compression": string(comp)})
}
func (w *spikeWindow) OnSocketClosed(id string) {
	fmt.Printf("[%s] gateway socket %s closed\n", w.label, id)
	w.out.write(map[string]any{"window": w.label, "event": "socket_closed", "requestId": id})
}
func (w *spikeWindow) OnUnseenSocket(id string) {
	fmt.Printf("[%s] !! frames for unseen socket %s\n", w.label, id)
	w.out.write(map[string]any{"window": w.label, "event": "unseen_socket", "requestId": id})
}
func (w *spikeWindow) OnDecodeError(id string, err error) {
	fmt.Printf("[%s] !! decode error on %s: %v\n", w.label, id, err)
	w.out.write(map[string]any{"window": w.label, "event": "decode_error", "requestId": id, "error": err.Error()})
}

// OnUnsupportedSocket records why a socket cannot be decoded. A socket URL
// that does not parse arrives as a *url.Error, which quotes the whole URL,
// query string included, so only the fact that it did not parse is kept. The
// other errors name only the unsupported encoding or compression.
func (w *spikeWindow) OnUnsupportedSocket(id string, err error) {
	if _, ok := errors.AsType[*url.Error](err); ok {
		err = errSocketURL
	}
	fmt.Printf("[%s] !! unsupported gateway socket %s: %v\n", w.label, id, err)
	w.out.write(map[string]any{"window": w.label, "event": "unsupported_socket", "requestId": id, "error": err.Error()})
}

var errSocketURL = errors.New("socket URL does not parse")

// spikeSink fans browser events out to the right window's session.
type spikeSink struct {
	mu      sync.Mutex
	windows map[string]*spikeWindow // by session ID
	out     *jsonlWriter
}

func (s *spikeSink) get(w *browser.Window) *spikeWindow {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.windows[w.SessionID]
}

func (s *spikeSink) WebSocketCreated(w *browser.Window, id, socketURL string) {
	if sw := s.get(w); sw != nil {
		sw.session.SocketCreated(id, socketURL)
	}
}

func (s *spikeSink) WebSocketFrame(w *browser.Window, id string, opcode int, payload []byte, at time.Time) {
	if sw := s.get(w); sw != nil {
		sw.session.Frame(id, opcode, payload, at)
	}
}

func (s *spikeSink) WebSocketFrameSent(w *browser.Window, id string, opcode int, payload []byte) {
	rec, line, ok := sentFrameEvidence(w.Label, opcode, payload)
	if !ok {
		return
	}
	if line != "" {
		fmt.Println(line)
	}
	s.out.write(rec)
}

// sentFrameEvidence builds the record and the printed line for one
// client→server message. IDENTIFY (op 2) and RESUME (op 6) carry the account
// token, so only the gateway op is decoded, then the guild IDs of an op 37
// (guild subscription); nothing else in a sent payload is read or kept.
// Heartbeats get an empty line: recorded, not printed. ok is false for
// binary frames and for text without a numeric op: an op that is missing,
// null or not a number.
func sentFrameEvidence(label string, opcode int, payload []byte) (rec map[string]any, line string, ok bool) {
	if opcode != 1 {
		return nil, "", false
	}
	var head struct {
		Op *int `json:"op"` // a pointer, so a missing op is not read as op 0
	}
	if json.Unmarshal(payload, &head) != nil || head.Op == nil {
		return nil, "", false
	}
	op := *head.Op
	rec = map[string]any{"window": label, "event": "frame_sent", "op": op}
	switch op {
	case 1: // heartbeat: recorded as throttling evidence, not printed
	case 2:
		line = fmt.Sprintf("[%s] sent IDENTIFY (op 2)", label)
	case 6:
		line = fmt.Sprintf("[%s] sent RESUME (op 6)", label)
	case 37:
		var sub struct {
			D struct {
				Subscriptions map[string]json.RawMessage `json:"subscriptions"`
			} `json:"d"`
		}
		_ = json.Unmarshal(payload, &sub)
		guilds := slices.Sorted(maps.Keys(sub.D.Subscriptions))
		rec["guilds"] = guilds
		line = fmt.Sprintf("[%s] sent guild subscription (op 37) for %v", label, guilds)
	default:
		line = fmt.Sprintf("[%s] sent op %d", label, op)
	}
	return rec, line, true
}

func (s *spikeSink) WebSocketClosed(w *browser.Window, id string) {
	if sw := s.get(w); sw != nil {
		sw.session.SocketClosed(id)
	}
}

func (s *spikeSink) WindowLost(w *browser.Window) {
	fmt.Printf("[%s] !! window lost (discarded, crashed or closed) — not reopened by the spike\n", w.Label)
	s.out.write(map[string]any{"window": w.Label, "event": "window_lost"})
	s.mu.Lock()
	sw := s.windows[w.SessionID]
	delete(s.windows, w.SessionID)
	s.mu.Unlock()
	// Closed after unlocking: Close waits for the session's decode
	// goroutine, which would deadlock on any handler that takes s.mu.
	if sw != nil {
		sw.session.Close()
		// Marked only once Close has returned and no handler can still
		// count, so every frame before the loss reaches a summary before
		// the window drops out.
		sw.mu.Lock()
		sw.lost = true
		sw.mu.Unlock()
	}
}

// closeSessions ends every remaining session. Close waits for each decode
// goroutine, so no handler writes evidence once it returns.
func (s *spikeSink) closeSessions() {
	s.mu.Lock()
	windows := s.windows
	s.windows = map[string]*spikeWindow{}
	s.mu.Unlock()
	for _, sw := range windows {
		sw.session.Close()
	}
}

func (s *spikeSink) Navigated(w *browser.Window, pageURL string) {
	rec, line := navigationEvidence(w.Label, pageURL)
	fmt.Println(line)
	s.out.write(rec)
}

// navigationEvidence builds the record and the printed line for a main-frame
// navigation. The query string and fragment are dropped, as hcaptchaEvidence
// drops them: Discord's verify, password-reset and OAuth flows put tokens
// there. The scheme is kept, so about:blank and Chrome's error pages stay
// recognisable.
func navigationEvidence(label, pageURL string) (rec map[string]any, line string) {
	if i := strings.IndexAny(pageURL, "?#"); i >= 0 {
		pageURL = pageURL[:i]
	}
	rec = map[string]any{"window": label, "event": "navigated", "url": pageURL}
	return rec, fmt.Sprintf("[%s] navigated: %s", label, pageURL)
}

func (s *spikeSink) RequestSent(w *browser.Window, rawURL string) {
	if rec, line, ok := hcaptchaEvidence(w.Label, rawURL); ok {
		fmt.Println(line)
		s.out.write(rec)
	}
}

// hcaptchaEvidence builds the record and the printed line for a request to
// hCaptcha; ok is false for any other request. Only the host and path are
// kept: request URLs may carry tokens in their query string or fragment.
func hcaptchaEvidence(label, rawURL string) (rec map[string]any, line string, ok bool) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, "", false
	}
	if h := u.Hostname(); h != "hcaptcha.com" && !strings.HasSuffix(h, ".hcaptcha.com") {
		return nil, "", false
	}
	rec = map[string]any{"window": label, "event": "hcaptcha_request", "host": u.Host, "path": u.Path}
	return rec, fmt.Sprintf("[%s] !! hCaptcha request: %s%s", label, u.Host, u.Path), true
}

// truncate shortens s to at most n bytes without splitting a UTF-8 sequence.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}

func runSpike(args []string) error {
	fs := flag.NewFlagSet("spike", flag.ContinueOnError)
	profile := fs.String("profile", defaultProfileDir(), "Chrome profile directory")
	port := fs.Int("port", 9223, "Chrome remote debugging port")
	chromePath := fs.String("chrome", "", "Chrome binary (default: platform default)")
	outPath := fs.String("out", "spike.jsonl", "JSONL evidence file (appended)")
	separate := fs.Bool("separate-windows", false, "open each guild in a window of its own instead of as tabs of one window, to compare the layouts")
	var windows windowFlags
	fs.Var(&windows, "window", "GUILD_ID/CHANNEL_ID to open and observe (repeatable)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *profile == "" {
		return errNoProfile
	}
	if len(windows) == 0 {
		return errors.New("at least one --window GUILD_ID/CHANNEL_ID is required")
	}
	f, err := os.OpenFile(*outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	out := &jsonlWriter{f: f}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	c, err := browser.Launch(ctx, browser.Options{ChromePath: *chromePath, ProfileDir: *profile, DebugPort: *port})
	if err != nil {
		return err
	}
	sink := &spikeSink{windows: map[string]*spikeWindow{}, out: out}
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		if err := c.Run(ctx, sink); err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "browser event loop ended:", err)
		}
	}()
	// Runs before the file is closed: stop routing events, end every session
	// so no handler outlives the file, then quit Chrome. Quitting Chrome
	// while Run still routes would end it with a spurious error.
	defer func() {
		stop()
		<-runDone
		sink.closeSessions()
		c.Close()
	}()

	// A run marker lets a reader tell runs apart: which windows, which
	// layout, which Chrome. The CDP domains need no field: browser always
	// enables only Network and Page.
	version, _ := c.Version(ctx)
	out.write(map[string]any{"event": "run_started", "windows": []string(windows), "tabs": !*separate,
		"chrome": version, "profile": *profile, "domainsEnabled": []string{"Network", "Page"}})
	fmt.Printf("spike started: chrome=%s tabs=%v windows=%v\n", version, !*separate, windows)

	var all []*spikeWindow
	for i, spec := range windows {
		if i > 0 {
			fmt.Println("waiting 6s before the next window (one IDENTIFY per 5s)")
			select {
			case <-time.After(6 * time.Second):
			case <-ctx.Done():
				return nil
			}
		}
		guild, _, _ := strings.Cut(spec, "/")
		sw := &spikeWindow{label: guild, out: out, types: map[string]int{}}
		sw.session = gateway.NewSession(sw)
		// Open at about:blank and register before navigating, so the first
		// gateway socket's creation is observed.
		open := c.OpenTab
		if *separate {
			open = c.OpenWindow
		}
		w, err := open(ctx, guild, "about:blank")
		if err != nil {
			return err
		}
		sink.mu.Lock()
		sink.windows[w.SessionID] = sw
		sink.mu.Unlock()
		if err := c.Navigate(ctx, w, "https://discord.com/channels/"+spec); err != nil {
			return err
		}
		all = append(all, sw)
	}

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.Exited():
			return fmt.Errorf("chrome exited: %v", c.ExitErr())
		case <-ticker.C:
			// A lost window drops out at the first summary after it is
			// marked, rather than reporting zero frames until the spike
			// ends.
			now := time.Now()
			kept := all[:0]
			for _, sw := range all {
				if sw.summarize(now) {
					kept = append(kept, sw)
				}
			}
			all = kept
		}
	}
}
