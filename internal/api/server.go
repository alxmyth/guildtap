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

const defaultPingInterval = 15 * time.Second

// writeTimeout bounds each SSE frame write so a client that stops reading
// cannot pin its handler and hub queue forever. A var so tests can shorten it.
var writeTimeout = 10 * time.Second

type GuildHealth struct {
	State            string    `json:"state"`
	Reason           string    `json:"reason,omitempty"`
	LastFrame        time.Time `json:"lastFrame"`
	LastHeartbeatACK time.Time `json:"lastHeartbeatAck"`
}

type ChannelHealth struct {
	LastMessageID string    `json:"lastMessageId"`
	LastMessageAt time.Time `json:"lastMessageAt"`
}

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

type Server struct {
	hub          *hub.Hub
	known        func(rule string) bool
	health       func() Health
	PingInterval time.Duration // <= 0 means the 15 s default
}

func New(h *hub.Hub, known func(string) bool, health func() Health) *Server {
	return &Server{hub: h, known: known, health: health, PingInterval: defaultPingInterval}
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
	if h.State != "ok" {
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
		if err := rc.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
			return false
		}
		if _, err := io.WriteString(w, frame); err != nil {
			return false
		}
		return rc.Flush() == nil
	}

	sub, info := s.hub.Subscribe(r.Header.Get("Last-Event-ID"), filter)
	defer s.hub.Unsubscribe(sub)

	hello, _ := json.Marshal(event.Connection{
		Schema: event.Schema, Type: event.TypeStatus, State: s.health().State,
		BootID: s.hub.BootID(), Replayed: info.Replayed, Gap: info.Gap,
	})
	if !send(fmt.Sprintf("retry: 500\n\nevent: status\ndata: %s\n\n", hello)) {
		return
	}

	interval := s.PingInterval
	if interval <= 0 {
		interval = defaultPingInterval
	}
	ping := time.NewTicker(interval)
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
				// where to resume.
				if sub.Overflowed() {
					overflow, _ := json.Marshal(event.Overflow{LastID: lastID})
					send(fmt.Sprintf("event: overflow\ndata: %s\n\n", overflow))
				}
				return
			}
			var (
				kind string
				data []byte
			)
			if it.Event != nil {
				kind, data = event.TypeMessage, mustJSON(it.Event)
			} else {
				kind, data = event.TypeStatus, mustJSON(it.Status)
			}
			if !send(fmt.Sprintf("id: %s\nevent: %s\ndata: %s\n\n", it.ID, kind, data)) {
				return
			}
			lastID = it.ID
		}
	}
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{}`)
	}
	return b
}
