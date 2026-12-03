// Package api serves the SSE event stream and health endpoint.
package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/hub"
)

// GuildHealth is one guild's entry in Health. The times are zero before the
// first frame or heartbeat ACK.
type GuildHealth struct {
	State            string    `json:"state"`
	Reason           string    `json:"reason,omitempty"`
	LastFrame        time.Time `json:"lastFrame"`
	LastHeartbeatACK time.Time `json:"lastHeartbeatAck"`
}

// ChannelHealth is the last message captured from one channel.
type ChannelHealth struct {
	LastMessageID string    `json:"lastMessageId"`
	LastMessageAt time.Time `json:"lastMessageAt"`
}

// Health is the /health response body.
type Health struct {
	Schema      int                      `json:"schema"`
	BootID      string                   `json:"bootId"`
	State       string                   `json:"state"`
	Since       time.Time                `json:"since"`
	Reasons     []event.Reason           `json:"reasons"`
	Guilds      map[string]GuildHealth   `json:"guilds"`
	Channels    map[string]ChannelHealth `json:"channels"`
	Latencies   []int64                  `json:"latencyMsRecent"`
	Subscribers int                      `json:"subscribers"`
}

// Server serves one hub's events. Build it with New.
type Server struct {
	hub          *hub.Hub
	known        func(rule string) bool
	health       func() Health
	pingInterval time.Duration
	// writeTimeout bounds each SSE frame write so a client that stops reading
	// cannot pin its handler and hub queue forever.
	writeTimeout time.Duration
}

// New returns a server for h. known reports whether a rule name is configured,
// and health supplies the /health body; both must be safe for concurrent use.
func New(h *hub.Hub, known func(string) bool, health func() Health) *Server {
	return &Server{hub: h, known: known, health: health, pingInterval: 15 * time.Second, writeTimeout: 10 * time.Second}
}

// Handler guards against DNS rebinding by accepting only Host values that
// name the listen address. A port-less loopback name is also accepted: a
// rebinding page can never make the browser send a loopback Host.
func (s *Server) Handler(listen string) (http.Handler, error) {
	listenHost, port, err := net.SplitHostPort(listen)
	if err != nil {
		return nil, fmt.Errorf("api: listen address %q: %w", listen, err)
	}
	if port == "" || port == "0" {
		return nil, fmt.Errorf("api: listen address %q needs a concrete port for the Host check", listen)
	}
	hosts := []string{"127.0.0.1", "localhost", "::1"}
	// Config accepts any loopback IP, such as 127.0.0.2, so clients that
	// address the service by that IP must pass too, in every form a client
	// may write it: as configured, canonical, and for an IPv4 address both
	// plain and IPv4-mapped (dotted and the hex form browsers normalize to).
	// Only a loopback IP is added, which a rebinding page cannot make the
	// browser send.
	if ip := net.ParseIP(listenHost); ip != nil && ip.IsLoopback() {
		hosts = append(hosts, listenHost, ip.String())
		if v4 := ip.To4(); v4 != nil {
			hosts = append(hosts,
				"::ffff:"+v4.String(),
				fmt.Sprintf("::ffff:%x:%x", uint16(v4[0])<<8|uint16(v4[1]), uint16(v4[2])<<8|uint16(v4[3])))
		}
	}
	allowed := map[string]bool{}
	for _, host := range hosts {
		// An IPv6 address, IPv4-mapped ones included, is bracketed in a
		// Host header, with or without the port.
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
		allowed[host] = true
		allowed[host+":"+port] = true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /events", s.events)
	mux.HandleFunc("GET /health", s.healthHandler)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowed[r.Host] {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}

func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	h := s.health()
	w.Header().Set("Content-Type", "application/json")
	if h.State != event.StateOK {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(h)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	var filter hub.Filter
	if q := r.URL.Query().Get("rules"); q != "" {
		for _, name := range strings.Split(q, ",") {
			if !s.known(name) {
				http.Error(w, fmt.Sprintf("unknown rule %q", name), http.StatusBadRequest)
				return
			}
			filter.Rules = append(filter.Rules, name)
		}
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	// send writes one frame under a fresh deadline and flushes it; false
	// means the client is gone or stalled and the stream must end.
	send := func(frame string) bool {
		if err := rc.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err != nil {
			return false
		}
		if _, err := io.WriteString(w, frame); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	// sendEvent writes one event frame, without an id line when id is empty.
	sendEvent := func(id, kind string, v any) bool {
		data, err := json.Marshal(v)
		if err != nil {
			return false
		}
		if id != "" {
			id = "id: " + id + "\n"
		}
		return send(fmt.Sprintf("%sevent: %s\ndata: %s\n\n", id, kind, data))
	}

	sub, info := s.hub.Subscribe(r.Header.Get("Last-Event-ID"), filter)
	defer s.hub.Unsubscribe(sub)

	if !send("retry: 500\n\n") {
		return
	}
	if !sendEvent("", event.TypeStatus, event.Connection{
		Schema: event.Schema, Type: event.TypeStatus, State: s.health().State,
		BootID: s.hub.BootID(), Replayed: info.Replayed, Gap: info.Gap, Cursor: info.Cursor,
	}) {
		return
	}

	ping := time.NewTicker(s.pingInterval)
	defer ping.Stop()
	var lastID string
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			if !send(": ping\n\n") {
				return
			}
		case it, ok := <-sub.C:
			if !ok {
				// Only eviction or Unsubscribe closes C, and our Unsubscribe
				// is deferred, so this is an eviction: tell the consumer
				// where to resume. lastID is set by now, because an evicted
				// queue was full and its events have been written.
				sendEvent("", event.TypeOverflow, event.Overflow{LastID: lastID})
				return
			}
			kind, payload := event.TypeStatus, any(it.Status)
			if it.Event != nil {
				kind, payload = event.TypeMessage, it.Event
			}
			if !sendEvent(it.ID, kind, payload) {
				return
			}
			lastID = it.ID
		}
	}
}
