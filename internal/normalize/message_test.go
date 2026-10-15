package normalize

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"discord-watch/internal/event"
)

type fakeNames struct{}

func (fakeNames) Guild(id string) string {
	return map[string]string{"111": "Example Alerts"}[id]
}
func (fakeNames) Channel(id string) string {
	return map[string]string{"222": "site-watch", "333": "general"}[id]
}
func (fakeNames) Role(id string) string {
	return map[string]string{"555": "Site Watch"}[id]
}

func refOf(id, name string) event.Ref { return event.Ref{ID: id, Name: name} }

const fixture = `{
  "id": "1290000000000000000",
  "channel_id": "222",
  "guild_id": "111",
  "author": {"id": "999", "username": "alertbot", "global_name": "Alert Bot", "bot": true},
  "content": "<@&555> Build Change Detected <#333> <@42> https://site.example.com/ <@&777>",
  "mentions": [{"id": "42", "username": "sam", "global_name": "Sam"}],
  "mention_roles": ["555", "777"],
  "mention_everyone": false,
  "embeds": [{
    "title": "Example Title",
    "url": "https://site.example.com/",
    "description": "Deploy may start. See https://example.com/details",
    "fields": [{"name": "Price", "value": "$12.34", "inline": true}],
    "footer": {"text": "Alert Bot"}
  }],
  "components": [{
    "type": 1,
    "components": [
      {"type": 2, "style": 5, "label": "Open site", "url": "https://site.example.com/?ref=x"},
      {"type": 2, "style": 1, "label": "Not a link", "custom_id": "btn"}
    ]
  }, {
    "type": 17,
    "components": [{"type": 1, "components": [{"type": 2, "style": 5, "label": "Nested", "url": "https://example.com/nested"}]}]
  }],
  "attachments": [{"id": "a1", "filename": "shot.png", "url": "https://cdn.discordapp.com/shot.png", "content_type": "image/png"}],
  "referenced_message": {"id": "1280000000000000000", "content": "earlier"}
}`

func TestMessage(t *testing.T) {
	received := time.Date(2024, 9, 29, 17, 19, 27, 300_000_000, time.UTC)
	e, err := Message(json.RawMessage(fixture), received, fakeNames{})
	if err != nil {
		t.Fatal(err)
	}
	if e.Schema != 1 || e.Type != "message" || e.MessageID != "1290000000000000000" {
		t.Errorf("header: %+v", e)
	}
	if e.Guild != (refOf("111", "Example Alerts")) || e.Channel != refOf("222", "site-watch") {
		t.Errorf("guild/channel: %+v %+v", e.Guild, e.Channel)
	}
	if e.Author.ID != "999" || e.Author.Name != "Alert Bot" || !e.Author.Bot {
		t.Errorf("author: %+v", e.Author)
	}
	// (1290000000000000000 >> 22) + 1420070400000 ms = 2024-09-29T17:19:27.041Z
	wantCreated := time.Date(2024, 9, 29, 17, 19, 27, 41_000_000, time.UTC)
	if !e.CreatedAt.Equal(wantCreated) {
		t.Errorf("createdAt = %s, want %s", e.CreatedAt, wantCreated)
	}
	if e.LatencyMs != received.Sub(e.CreatedAt).Milliseconds() {
		t.Errorf("latencyMs = %d", e.LatencyMs)
	}
	if e.ContentText != "@Site Watch Build Change Detected #general @Sam https://site.example.com/ <@&777>" {
		t.Errorf("contentText = %q", e.ContentText)
	}
	if len(e.Embeds) != 1 || e.Embeds[0].Footer != "Alert Bot" || len(e.Embeds[0].Fields) != 1 || e.Embeds[0].Fields[0].Value != "$12.34" {
		t.Errorf("embeds = %+v", e.Embeds)
	}
	wantComponents := []string{"Open site https://site.example.com/?ref=x", "Nested https://example.com/nested"}
	var gotComponents []string
	for _, c := range e.Components {
		gotComponents = append(gotComponents, c.Label+" "+c.URL)
	}
	if !slices.Equal(gotComponents, wantComponents) {
		t.Errorf("components = %v", gotComponents)
	}
	if len(e.Attachments) != 1 || e.Attachments[0].ContentType != "image/png" {
		t.Errorf("attachments = %+v", e.Attachments)
	}
	wantLinks := []string{
		"https://site.example.com/",
		"https://example.com/details",
		"https://site.example.com/?ref=x",
		"https://example.com/nested",
		"https://cdn.discordapp.com/shot.png",
	}
	if !slices.Equal(e.Links, wantLinks) {
		t.Errorf("links = %v", e.Links)
	}
	if len(e.Mentions.Roles) != 2 || e.Mentions.Roles[0] != refOf("555", "Site Watch") || e.Mentions.Roles[1] != refOf("777", "") {
		t.Errorf("mentions = %+v", e.Mentions)
	}
	if e.ReferencedMessage == nil || e.ReferencedMessage.MessageID != "1280000000000000000" {
		t.Errorf("referenced = %+v", e.ReferencedMessage)
	}
}

func TestMessageRejectsMissingIDs(t *testing.T) {
	if _, err := Message(json.RawMessage(`{"channel_id":"1"}`), time.Now(), fakeNames{}); err == nil {
		t.Error("missing id accepted")
	}
	if _, err := Message(json.RawMessage(`{"id":"1290000000000000000"}`), time.Now(), fakeNames{}); err == nil {
		t.Error("missing channel_id accepted")
	}
}

func TestMessageMinimal(t *testing.T) {
	e, err := Message(json.RawMessage(`{"id":"1290000000000000000","channel_id":"222","author":{"id":"1","username":"u"}}`), time.Now(), fakeNames{})
	if err != nil {
		t.Fatal(err)
	}
	if e.ReferencedMessage != nil || e.Embeds == nil || e.Links == nil || e.Components == nil || e.Attachments == nil || e.Mentions.Roles == nil {
		t.Errorf("slices must be empty, not null, for JSON consumers: %+v", e)
	}
	if e.Author.Name != "u" {
		t.Errorf("author fallback = %q", e.Author.Name)
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var head struct {
		Schema int    `json:"schema"`
		Type   string `json:"type"`
	}
	if err := json.Unmarshal(b, &head); err != nil || head.Schema != 1 || head.Type != "message" {
		t.Errorf("marshalled header = %+v (%v)", head, err)
	}
}
