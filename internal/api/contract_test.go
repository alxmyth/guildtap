package api

import (
	"bufio"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/alxmyth/guildtap/event"
)

// These schema-1 fixtures are independent of Go type definitions. Keep their
// keys and zero/null/empty values fixed when refactoring the implementation.
const schema1Message = `{
  "schema":1,"type":"message","id":"CURSOR","messageId":"m1",
  "createdAt":"2026-01-02T12:00:00Z","receivedAt":"2026-01-02T12:00:00.001Z",
  "latencyMs":0,"replayed":false,
  "guild":{"id":"g1","name":"Guild"},"channel":{"id":"c1","name":"Channel"},
  "author":{"id":"a1","name":"Author","bot":false},"content":"hello","contentText":"hello",
  "embeds":[{"title":"Release","url":"https://example.com/build?ref=a%2Bb&step=s1","description":"details","fields":[{"name":"status","value":"done"}],"footer":"source"},
    {"title":"","url":"","description":"","fields":[],"footer":""}],
  "components":[{"label":"Open","url":"https://example.com/build?ref=a%2Bb&step=s1"}],
  "attachments":[{"filename":"notes.txt","url":"https://example.com/file?key=x%2Fy","contentType":"text/plain"}],
  "links":["https://example.com/build?ref=a%2Bb&step=s1","https://example.com/file?key=x%2Fy"],
  "mentions":{"roles":[{"id":"r1","name":"Role"}],"everyone":false},
  "referencedMessage":{"messageId":"parent","content":"previous"},"matchedRules":["r1"]
}`

const schema1ZeroMessage = `{
  "schema":0,"type":"","id":"","messageId":"",
  "createdAt":"0001-01-01T00:00:00Z","receivedAt":"0001-01-01T00:00:00Z",
  "latencyMs":0,"replayed":false,
  "guild":{"id":"","name":""},"channel":{"id":"","name":""},
  "author":{"id":"","name":"","bot":false},"content":"","contentText":"",
  "embeds":null,"components":null,"attachments":null,"links":null,
  "mentions":{"roles":null,"everyone":false},"referencedMessage":null,"matchedRules":null
}`

const schema1Status = `{
  "schema":1,"type":"status","id":"CURSOR","at":"2026-01-02T12:00:00Z",
  "state":"degraded","previous":"ok","reasons":[{"guildId":"g1","reason":"stale"}],
  "since":"2026-01-02T12:00:00Z"
}`

const schema1ZeroStatus = `{
  "schema":0,"type":"","id":"","at":"0001-01-01T00:00:00Z",
  "state":"","previous":"","reasons":null,"since":"0001-01-01T00:00:00Z"
}`

func assertSchemaJSON(t *testing.T, got, want string) {
	t.Helper()
	var actual, expected any
	if err := json.Unmarshal([]byte(got), &actual); err != nil {
		t.Fatalf("invalid actual JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatalf("invalid schema fixture: %v", err)
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("schema-1 JSON changed\ngot:  %s\nwant: %s", got, want)
	}
}

func TestSchema1WireContract(t *testing.T) {
	// Zero values must retain their keys and null slices. Normalized empty
	// collections are instead emitted as [], as covered by the literal below.
	b, err := json.Marshal(event.Message{})
	if err != nil {
		t.Fatal(err)
	}
	assertSchemaJSON(t, string(b), schema1ZeroMessage)
	b, err = json.Marshal(event.Status{})
	if err != nil {
		t.Fatal(err)
	}
	assertSchemaJSON(t, string(b), schema1ZeroStatus)

	e := newEnv(t)
	resp := get(t, e, "/events?rules=r1", nil)
	r := bufio.NewReader(resp.Body)
	initial := readFrames(t, r, 2)
	if len(initial) != 2 || initial[0] != (frame{event: "retry", data: "500"}) || initial[1].event != "status" || initial[1].id != "" {
		t.Fatalf("schema-1 handshake frames = %+v", initial)
	}
	assertSchemaJSON(t, initial[1].data, `{"schema":1,"type":"status","state":"ok","bootId":"`+e.h.BootID()+`","gap":false,"replayed":0,"cursor":"`+e.h.BootID()+`-0"}`)

	var message event.Message
	if err := json.Unmarshal([]byte(schema1Message), &message); err != nil {
		t.Fatal(err)
	}
	e.h.PublishMessage(message)
	frames := readFrames(t, r, 1)
	cursor := e.h.BootID() + "-1"
	if len(frames) != 1 || frames[0].event != "message" || frames[0].id != cursor {
		t.Fatalf("schema-1 message cursor = %+v", frames)
	}
	assertSchemaJSON(t, frames[0].data, strings.ReplaceAll(schema1Message, "CURSOR", cursor))

	var status event.Status
	if err := json.Unmarshal([]byte(schema1Status), &status); err != nil {
		t.Fatal(err)
	}
	e.h.PublishStatus(status)
	frames = readFrames(t, r, 1)
	cursor = e.h.BootID() + "-2"
	if len(frames) != 1 || frames[0].event != "status" || frames[0].id != cursor {
		t.Fatalf("schema-1 status cursor = %+v", frames)
	}
	assertSchemaJSON(t, frames[0].data, strings.ReplaceAll(schema1Status, "CURSOR", cursor))
}
