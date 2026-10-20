package runner

import (
	"encoding/json"
	"errors"
	"net/url"
	"time"

	"github.com/alxmyth/guildtap/internal/api"
	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/gateway"
	"github.com/alxmyth/guildtap/internal/normalize"
)

// recentLatencies is how many latencyMs values /health reports.
const recentLatencies = 20

// guildRun is one watched guild and the gateway.Handler that feeds its
// window's traffic into the pipeline. Its methods may run on a session's
// decode goroutine and on the browser Run goroutine at once, so they only
// touch state that locks itself.
type guildRun struct {
	r         *Runner
	guildID   string
	channelID string // the channel the window is parked on

	// window and session are guarded by r.mu and set while the guild has a
	// window open. Every window gets a new session: Session.Close is
	// terminal, so a session never outlives its window.
	window  *browser.Window
	session *gateway.Session
}

func (g *guildRun) channelURL() string {
	return "https://discord.com/channels/" + g.guildID + "/" + g.channelID
}

func (g *guildRun) OnDispatch(d gateway.Dispatch) {
	g.r.names.Apply(d)
	switch d.Type {
	case "READY", "RESUMED":
		g.r.machine.Ready(g.guildID)
	case "MESSAGE_CREATE":
		g.message(d)
	case "PASSIVE_UPDATE_V1", "PASSIVE_UPDATE_V2":
		var p struct {
			GuildID string `json:"guild_id"`
		}
		if json.Unmarshal(d.Data, &p) == nil && p.GuildID == g.guildID {
			g.r.log.Warn("guild subscription lost", "guild", g.guildID, "type", d.Type)
			g.r.machine.SubscriptionLost(g.guildID)
		}
	case "CHANNEL_DELETE":
		var c struct {
			ID string `json:"id"`
		}
		// Every session sees every guild's channel events, so only the
		// guild that owns the channel is marked.
		if json.Unmarshal(d.Data, &c) == nil && g.r.cfg.GuildOf(c.ID) == g.guildID {
			g.r.log.Error("watched channel deleted", "guild", g.guildID, "channel", c.ID)
			g.r.machine.NeedsUser(g.guildID, "channel_lost:"+c.ID)
		}
	case "GUILD_DELETE":
		// unavailable:true is an outage, not removal; Discord sends
		// GUILD_CREATE again when it recovers.
		var gd struct {
			ID          string `json:"id"`
			Unavailable bool   `json:"unavailable"`
		}
		if json.Unmarshal(d.Data, &gd) == nil && gd.ID == g.guildID && !gd.Unavailable {
			g.r.log.Error("left or removed from watched guild", "guild", g.guildID)
			g.r.machine.NeedsUser(g.guildID, "guild_lost")
		}
	}
}

// OnUnsupportedSocket reports a fixed reason: /health and the status stream
// carry it, and the error text can name the socket URL.
func (g *guildRun) OnUnsupportedSocket(id string, err error) {
	// A URL that does not parse arrives as a *url.Error, which quotes the
	// whole URL, query string and any token in it included, and its inner
	// error can quote part of the host. The other errors name only the
	// unsupported encoding or compression, which is what needs fixing.
	if _, ok := errors.AsType[*url.Error](err); ok {
		err = errSocketURL
	}
	g.r.log.Error("gateway socket cannot be decoded; reloading will not help", "guild", g.guildID, "requestId", id, "err", err)
	g.r.machine.NeedsUser(g.guildID, "unsupported_gateway")
}

// errSocketURL stands in for a socket URL parse error, which would put the
// URL in the log.
var errSocketURL = errors.New("socket URL does not parse")

func (g *guildRun) message(d gateway.Dispatch) {
	var hdr struct {
		ChannelID string `json:"channel_id"`
	}
	if json.Unmarshal(d.Data, &hdr) != nil || !g.r.cfg.Watched(hdr.ChannelID) {
		return
	}
	e, err := normalize.Message(d.Data, d.ReceivedAt, g.r.names)
	if err != nil {
		g.r.log.Warn("malformed MESSAGE_CREATE skipped", "guild", g.guildID, "err", err)
		return
	}
	e.MatchedRules = g.r.rules.Match(&e)
	if e.MatchedRules == nil {
		e.MatchedRules = []string{} // consumers get [], never null
	}
	if !g.r.hub.PublishMessage(e) {
		return // already published from another window
	}
	g.r.mu.Lock()
	g.r.channels[e.Channel.ID] = api.ChannelHealth{LastMessageID: e.MessageID, LastMessageAt: e.ReceivedAt}
	g.r.latencies = append(g.r.latencies, e.LatencyMs)
	if len(g.r.latencies) > recentLatencies {
		g.r.latencies = g.r.latencies[1:]
	}
	g.r.mu.Unlock()
	g.r.log.Info("message", "guild", g.guildID, "channel", e.Channel.ID, "latencyMs", e.LatencyMs, "rules", e.MatchedRules)
}

func (g *guildRun) OnHeartbeatACK(at time.Time) { g.r.machine.HeartbeatACK(g.guildID, at) }
func (g *guildRun) OnFrame(at time.Time)        { g.r.machine.Frame(g.guildID, at) }

func (g *guildRun) OnSocketOpened(id string, comp gateway.Compression) {
	g.r.log.Info("gateway socket opened", "guild", g.guildID, "compression", string(comp))
	g.r.machine.SocketOpened(g.guildID)
}

func (g *guildRun) OnSocketClosed(id string) {
	g.r.log.Warn("gateway socket closed", "guild", g.guildID)
	g.r.machine.SocketClosed(g.guildID)
}

func (g *guildRun) OnUnseenSocket(id string) {
	g.r.log.Warn("frames for unseen socket; reloading", "guild", g.guildID, "requestId", id)
	g.r.machine.DecodeError(g.guildID)
}

func (g *guildRun) OnDecodeError(id string, err error) {
	g.r.log.Error("gateway decode error; reloading", "guild", g.guildID, "requestId", id, "err", err)
	g.r.machine.DecodeError(g.guildID)
}
