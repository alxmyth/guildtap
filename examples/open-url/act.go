package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alxmyth/guildtap/client"
	"github.com/alxmyth/guildtap/examples/open-url/internal/action"
	"github.com/alxmyth/guildtap/examples/open-url/internal/opener"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/statepaths"
)

type actOptions struct {
	events, rules, guild, channel, author, destination string
	profile, chrome                                    string
	port, queue                                        int
	maxAge, cooldown, timeout                          time.Duration
	execute                                            bool
}

func parseActOptions(args []string) (actOptions, error) {
	var o actOptions
	home, err := os.UserHomeDir()
	if err != nil {
		return o, err
	}
	fs := flag.NewFlagSet("open-url", flag.ContinueOnError)
	fs.StringVar(&o.events, "events", "http://127.0.0.1:7777/events", "loopback SSE endpoint")
	fs.StringVar(&o.rules, "rules", "", "comma-separated rule filter (optional)")
	fs.StringVar(&o.guild, "guild", "", "trusted Discord guild ID (required)")
	fs.StringVar(&o.channel, "channel", "", "trusted Discord channel ID (required)")
	fs.StringVar(&o.author, "author", "", "trusted Discord author ID (required)")
	fs.StringVar(&o.destination, "url", "", "exact approved HTTPS destination (required)")
	fs.BoolVar(&o.execute, "execute", false, "enable navigation; default is dry run")
	fs.StringVar(&o.profile, "profile", filepath.Join(statepaths.DataDir(home), "action-profile"), "separate action Chrome profile")
	fs.StringVar(&o.chrome, "chrome", "", "Chrome executable (default: platform default)")
	fs.IntVar(&o.port, "port", 9224, "separate Chrome debug port")
	fs.IntVar(&o.queue, "queue", 16, "maximum pending actions")
	fs.DurationVar(&o.maxAge, "max-age", 10*time.Second, "maximum message age when acting")
	fs.DurationVar(&o.cooldown, "cooldown", time.Minute, "duplicate destination cooldown")
	fs.DurationVar(&o.timeout, "timeout", 3*time.Second, "maximum action time")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 {
		return o, errors.New("open-url: unexpected positional arguments")
	}
	for _, field := range []struct{ name, value string }{
		{"guild", o.guild}, {"channel", o.channel}, {"author", o.author}, {"url", o.destination},
	} {
		if strings.TrimSpace(field.value) == "" {
			return o, fmt.Errorf("open-url: --%s is required", field.name)
		}
	}
	if err := validateActorEndpoint(o.events); err != nil {
		return o, err
	}
	if o.rules != "" && len(splitRules(o.rules)) == 0 {
		// Selecting nothing must not widen to every event.
		return o, errors.New("open-url: --rules names no rule")
	}
	if o.queue < 1 || o.queue > 256 {
		return o, errors.New("open-url: --queue must be in 1-256")
	}
	if o.maxAge <= 0 || o.cooldown <= 0 || o.timeout <= 0 {
		return o, errors.New("open-url: --max-age, --cooldown and --timeout must be positive")
	}
	if o.port < 1 || o.port > 65535 || o.port == config.DefaultDebugPort {
		return o, fmt.Errorf("open-url: --port must be in 1-65535 and differ from the default capture port %d", config.DefaultDebugPort)
	}
	o.profile = statepaths.ExpandHome(o.profile, home)
	if strings.TrimSpace(o.profile) == "" {
		return o, errors.New("open-url: --profile cannot be empty")
	}
	o.profile, err = filepath.Abs(o.profile)
	if err != nil {
		return o, err
	}
	for _, capture := range statepaths.CaptureProfiles(home) {
		if sameDirectory(o.profile, capture) {
			return o, errors.New("open-url: action and Discord capture profiles must be separate")
		}
	}
	return o, nil
}

func validateActorEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" {
		return errors.New("open-url: --events must be an HTTP(S) loopback URL without credentials or fragment")
	}
	host := u.Hostname()
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return errors.New("open-url: --events must use a loopback host")
	}
	return nil
}

func sameDirectory(a, b string) bool {
	if filepath.Clean(a) == filepath.Clean(b) {
		return true
	}
	ai, ae := os.Stat(a)
	bi, be := os.Stat(b)
	return ae == nil && be == nil && os.SameFile(ai, bi)
}

func runAct(args []string) error {
	o, err := parseActOptions(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	log := newActorLog(slog.NewJSONHandler(os.Stdout, nil), 128)
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		_ = log.Close(flushCtx)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stream, err := client.New(client.Options{URL: o.events, Rules: splitRules(o.rules)})
	if err != nil {
		return err
	}
	var ready atomic.Bool
	var chrome *opener.Opener
	handler := func(callCtx context.Context, destination string) error {
		if !ready.Load() {
			return action.ErrNotReady
		}
		return chrome.Open(callCtx, destination)
	}
	acts, err := action.New(action.Options{
		GuildID: o.guild, ChannelID: o.channel, AuthorIDs: []string{o.author}, URL: o.destination,
		MaxAge: o.maxAge, Cooldown: o.cooldown, Timeout: o.timeout, QueueSize: o.queue, DryRun: !o.execute,
	}, handler)
	if err != nil {
		return err
	}
	if o.execute {
		chrome, err = opener.New(ctx, opener.Options{ChromePath: o.chrome, ProfileDir: o.profile, DebugPort: o.port})
		if err != nil {
			return err
		}
		defer chrome.Close()
	}
	log.Info("actor_ready", "execute", o.execute, "guild", o.guild, "channel", o.channel,
		"url", o.destination, "maxAge", o.maxAge, "cooldown", o.cooldown)
	return runActor(ctx, stream, acts, chrome, &ready, log)
}

func runActor(ctx context.Context, stream *client.Client, acts *action.Runner, chrome *opener.Opener, ready *atomic.Bool, log *actorLog) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ready.Store(false)
	defer ready.Store(false)
	var browserEvents <-chan opener.Event
	var browserDone <-chan struct{}
	if chrome != nil {
		browserEvents, browserDone = chrome.Events(), chrome.Done()
	}
	frames := make(chan client.Event, 64)
	streamDone, actionsDone := make(chan error, 1), make(chan error, 1)
	go func() { streamDone <- stream.Run(ctx, frames) }()
	go func() { actionsDone <- acts.Run(ctx) }()
	results := acts.Results()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-streamDone:
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("open-url: event stream stopped: %w", err)
		case err := <-actionsDone:
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("open-url: action worker stopped: %w", err)
		case <-browserDone:
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("open-url: action Chrome stopped: %w", chrome.Err())
		case e, ok := <-browserEvents:
			if !ok {
				browserEvents = nil
				continue
			}
			log.Info("browser_event", "type", e.Type, "url", e.URL, "at", e.At)
		case r, ok := <-results:
			if !ok {
				results = nil
				continue
			}
			logActionResult(log, r)
		case frame := <-frames:
			switch {
			case frame.Type == client.TypeDisconnected:
				ready.Store(false)
				log.Warn("source_disconnected")
			case frame.Connection != nil:
				ready.Store(frame.Connection.State == client.StateOK)
				log.Info("source_status", "state", frame.Connection.State, "bootId", frame.Connection.BootID,
					"gap", frame.Connection.Gap, "replayed", frame.Connection.Replayed)
			case frame.Status != nil:
				ready.Store(frame.Status.State == client.StateOK)
				log.Info("source_status", "state", frame.Status.State)
			case frame.Overflow != nil:
				ready.Store(false)
				log.Warn("source_overflow", "lastId", frame.Overflow.LastID)
			case frame.Message != nil:
				log.Info("message_received", "messageId", frame.Message.MessageID, "receivedAt", frame.ReceivedAt)
				if !ready.Load() {
					log.Info("action_result", "messageId", frame.Message.MessageID,
						"status", action.StatusRejected, "reason", "source_not_ready")
					continue
				}
				logActionResult(log, acts.Submit(*frame.Message, frame.ReceivedAt))
			}
		}
	}
}

func splitRules(raw string) []string {
	var out []string
	for _, name := range strings.Split(raw, ",") {
		if name = strings.TrimSpace(name); name != "" {
			out = append(out, name)
		}
	}
	return out
}

func logActionResult(log *actorLog, r action.Result) {
	log.Info("action_result", "messageId", r.MessageID, "status", r.Status, "reason", r.Reason,
		"queueMs", float64(r.QueueDelay)/float64(time.Millisecond),
		"commandMs", float64(r.CommandLatency)/float64(time.Millisecond),
		"localTotalMs", float64(r.TotalLatency)/float64(time.Millisecond))
}
