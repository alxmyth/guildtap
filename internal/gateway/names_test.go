package gateway

import (
	"encoding/json"
	"testing"
)

func TestNamesApplyReady(t *testing.T) {
	n := NewNames()
	ready := `{"v":9,"user":{"email":"secret@example.com"},"guilds":[
	  {"id":"g1","properties":{"name":"Example"},"channels":[{"id":"c1","name":"news","type":0}],"roles":[{"id":"r1","name":"Reader"}]},
	  {"id":"g2","name":"Legacy Shape","channels":[{"id":"c2","name":"general"}],"roles":[]}
	]}`
	n.Apply(Dispatch{Type: "READY", Data: json.RawMessage(ready)})
	if n.Guild("g1") != "Example" || n.Guild("g2") != "Legacy Shape" {
		t.Errorf("guild names: %q %q", n.Guild("g1"), n.Guild("g2"))
	}
	if n.Channel("c1") != "news" || n.Channel("c2") != "general" {
		t.Errorf("channel names: %q %q", n.Channel("c1"), n.Channel("c2"))
	}
	if n.Role("r1") != "Reader" {
		t.Errorf("role name: %q", n.Role("r1"))
	}
	if n.Guild("missing") != "" {
		t.Error("unknown id must yield empty string")
	}
}

func TestNamesApplyGuildCreateAndUpdates(t *testing.T) {
	n := NewNames()
	n.Apply(Dispatch{Type: "GUILD_CREATE", Data: json.RawMessage(`{"id":"g3","name":"Third","channels":[{"id":"c3","name":"events"}],"roles":[{"id":"r3","name":"Events"}]}`)})
	n.Apply(Dispatch{Type: "CHANNEL_UPDATE", Data: json.RawMessage(`{"id":"c3","name":"events-renamed"}`)})
	n.Apply(Dispatch{Type: "MESSAGE_CREATE", Data: json.RawMessage(`{"id":"m1"}`)})
	if n.Guild("g3") != "Third" || n.Channel("c3") != "events-renamed" || n.Role("r3") != "Events" {
		t.Errorf("got %q %q %q", n.Guild("g3"), n.Channel("c3"), n.Role("r3"))
	}
}

func TestNamesKeepKnownNamesOverNamelessEntries(t *testing.T) {
	n := NewNames()
	n.Apply(Dispatch{Type: "GUILD_CREATE", Data: json.RawMessage(`{"id":"g4","name":"Fourth","channels":[{"id":"c4","name":"news"}],"roles":[{"id":"r4","name":"Reader"}]}`)})
	n.Apply(Dispatch{Type: "READY", Data: json.RawMessage(`{"guilds":[{"id":"g4","unavailable":true}]}`)})
	n.Apply(Dispatch{Type: "CHANNEL_UPDATE", Data: json.RawMessage(`{"id":"c4","type":1}`)})
	n.Apply(Dispatch{Type: "GUILD_CREATE", Data: json.RawMessage(`{"id":"g4","name":"Fourth","channels":[{"id":"c4"}],"roles":[{"id":"r4","name":""}]}`)})
	if n.Guild("g4") != "Fourth" || n.Channel("c4") != "news" || n.Role("r4") != "Reader" {
		t.Errorf("got %q %q %q", n.Guild("g4"), n.Channel("c4"), n.Role("r4"))
	}
	n.Apply(Dispatch{Type: "CHANNEL_CREATE", Data: json.RawMessage(`{"id":"","name":"orphan"}`)})
	if n.Channel("") != "" {
		t.Error("entry with empty id must be skipped")
	}
}
