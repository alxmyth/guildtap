package gateway

import (
	"encoding/json"
	"sync"
)

// Names caches guild, channel and role display names learned from READY,
// GUILD_CREATE and CHANNEL_UPDATE. Only the names are kept; READY's other
// contents (user email, session ID, …) are never retained.
type Names struct {
	mu       sync.RWMutex
	guilds   map[string]string
	channels map[string]string
	roles    map[string]string
}

func NewNames() *Names {
	return &Names{guilds: map[string]string{}, channels: map[string]string{}, roles: map[string]string{}}
}

type namedGuild struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Properties struct {
		Name string `json:"name"`
	} `json:"properties"`
	Channels []named `json:"channels"`
	Roles    []named `json:"roles"`
}

type named struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Apply learns names from a dispatch; other dispatch types are ignored.
func (n *Names) Apply(d Dispatch) {
	switch d.Type {
	case "READY":
		var r struct {
			Guilds []namedGuild `json:"guilds"`
		}
		if json.Unmarshal(d.Data, &r) != nil {
			return
		}
		for i := range r.Guilds {
			n.learnGuild(&r.Guilds[i])
		}
	case "GUILD_CREATE":
		var g namedGuild
		if json.Unmarshal(d.Data, &g) == nil {
			n.learnGuild(&g)
		}
	case "CHANNEL_UPDATE", "CHANNEL_CREATE":
		var c named
		if json.Unmarshal(d.Data, &c) == nil {
			n.mu.Lock()
			learn(n.channels, c)
			n.mu.Unlock()
		}
	}
}

func (n *Names) learnGuild(g *namedGuild) {
	n.mu.Lock()
	defer n.mu.Unlock()
	name := g.Properties.Name
	if name == "" {
		name = g.Name
	}
	learn(n.guilds, named{ID: g.ID, Name: name})
	for _, c := range g.Channels {
		learn(n.channels, c)
	}
	for _, r := range g.Roles {
		learn(n.roles, r)
	}
}

// learn records a name, skipping entries without one (unavailable guilds,
// DM channels) so a known name is never overwritten with "".
func learn(m map[string]string, e named) {
	if e.ID != "" && e.Name != "" {
		m[e.ID] = e.Name
	}
}

func (n *Names) Guild(id string) string   { return n.get(n.guilds, id) }
func (n *Names) Channel(id string) string { return n.get(n.channels, id) }
func (n *Names) Role(id string) string    { return n.get(n.roles, id) }

func (n *Names) get(m map[string]string, id string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return m[id]
}
