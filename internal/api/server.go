// Package api serves the SSE event stream and health endpoint.
package api

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"discord-watch/internal/event"
	"discord-watch/internal/hub"
)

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
	PingInterval time.Duration
}

func New(h *hub.Hub, known func(string) bool, health func() Health) *Server {
	return &Server{hub: h, known: known, health: health, PingInterval: 15 * time.Second}
}

// Handler guards against DNS rebinding by accepting only Host values that
// name the listen address. A port-less loopback name is also accepted: a
// rebinding page can never make the browser send a loopback Host.
func (s *Server) Handler(listen string) http.Handler {
	_, port, _ := net.SplitHostPort(listen)
	allowed := map[string]bool{}
	for _, host := range []string{"127.0.0.1", "localhost", "[::1]"} {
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
	})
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
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	sub, info := s.hub.Subscribe(r.Header.Get("Last-Event-ID"), filter)
	defer s.hub.Unsubscribe(sub)

	fmt.Fprint(w, "retry: 500\n\n")
	hello, _ := json.Marshal(map[string]any{
		"schema": event.Schema, "type": "status", "state": s.health().State,
		"bootId": s.hub.BootID(), "replayed": info.Replayed, "gap": info.Gap,
	})
	fmt.Fprintf(w, "event: status\ndata: %s\n\n", hello)
	flusher.Flush()

	ping := time.NewTicker(s.PingInterval)
	defer ping.Stop()
	var lastID string
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case it, ok := <-sub.C:
			if !ok {
				// Closed by the hub: either we were evicted (tell the
				// consumer where to resume) or the hub is shutting down.
				if sub.Overflowed() {
					overflow, _ := json.Marshal(map[string]string{"lastId": lastID})
					fmt.Fprintf(w, "event: overflow\ndata: %s\n\n", overflow)
					flusher.Flush()
				}
				return
			}
			var (
				kind string
				data []byte
			)
			if it.Event != nil {
				kind, data = "message", mustJSON(it.Event)
			} else {
				kind, data = "status", mustJSON(it.Status)
			}
			fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", it.ID, kind, data)
			flusher.Flush()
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
