package normalize

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/event"
)

type fakeNames struct{}

func (fakeNames) Guild(id string) string {
	return map[string]string{"111": "Example Alerts"}[id]
}
func (fakeNames) Channel(id string) string {
	return map[string]string{"222": "release-alerts", "333": "general"}[id]
}
func (fakeNames) Role(id string) string {
	return map[string]string{"555": "Release Alerts"}[id]
}

func refOf(id, name string) event.Ref { return event.Ref{ID: id, Name: name} }

const fixture = `{
  "id": "1290000000000000000",
  "channel_id": "222",
  "guild_id": "111",
  "author": {"id": "999", "username": "alertbot", "global_name": "Alert Bot", "bot": true},
  "content": "<@&555> Deploy Finished <#333> <@42> https://release.example.com/ <@&777>",
  "mentions": [{"id": "42", "username": "sam", "global_name": "Sam"}],
  "mention_roles": ["555", "777"],
  "mention_everyone": false,
  "embeds": [{
    "title": "Example Title",
    "url": "https://release.example.com/",
    "description": "Rollout may start. See https://example.com/details",
    "fields": [{"name": "Version", "value": "v12.34", "inline": true}],
    "footer": {"text": "Alert Bot"}
  }],
  "components": [{
    "type": 1,
    "components": [
      {"type": 2, "style": 5, "label": "Open release", "url": "https://release.example.com/?ref=x"},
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
	if e.Guild != (refOf("111", "Example Alerts")) || e.Channel != refOf("222", "release-alerts") {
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
	if e.ContentText != "@Release Alerts Deploy Finished #general @Sam https://release.example.com/ <@&777>" {
		t.Errorf("contentText = %q", e.ContentText)
	}
	if len(e.Embeds) != 1 || e.Embeds[0].Footer != "Alert Bot" || len(e.Embeds[0].Fields) != 1 || e.Embeds[0].Fields[0].Value != "v12.34" {
		t.Errorf("embeds = %+v", e.Embeds)
	}
	wantComponents := []string{"Open release https://release.example.com/?ref=x", "Nested https://example.com/nested"}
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
		"https://release.example.com/",
		"https://example.com/details",
		"https://release.example.com/?ref=x",
		"https://example.com/nested",
		"https://cdn.discordapp.com/shot.png",
	}
	if !slices.Equal(e.Links, wantLinks) {
		t.Errorf("links = %v", e.Links)
	}
	if len(e.Mentions.Roles) != 2 || e.Mentions.Roles[0] != refOf("555", "Release Alerts") || e.Mentions.Roles[1] != refOf("777", "") {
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
	for _, want := range []string{`"embeds":[]`, `"links":[]`, `"matchedRules":[]`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("marshalled minimal event lacks %s: %s", want, b)
		}
	}
}

func TestMessageRejectsNonHTTPLinks(t *testing.T) {
	raw := `{
	  "id": "1290000000000000000", "channel_id": "222",
	  "embeds": [{"url": "javascript:alert(1)"}, {"url": "ftp://evil"}, {"url": "https://ok.example/"}],
	  "components": [{"type": 1, "components": [
	    {"type": 2, "style": 5, "label": "js", "url": "javascript:alert(1)"},
	    {"type": 2, "style": 5, "label": "ftp", "url": "ftp://evil"}
	  ]}],
	  "attachments": [
	    {"filename": "a", "url": "javascript:alert(1)"},
	    {"filename": "b", "url": "ftp://evil"}
	  ]
	}`
	e, err := Message(json.RawMessage(raw), time.Now(), fakeNames{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.Links, []string{"https://ok.example/"}) {
		t.Errorf("links = %v", e.Links)
	}
	if len(e.Components) != 0 {
		t.Errorf("components = %+v", e.Components)
	}
	var embedURLs, attachmentURLs []string
	for _, em := range e.Embeds {
		embedURLs = append(embedURLs, em.URL)
	}
	for _, a := range e.Attachments {
		attachmentURLs = append(attachmentURLs, a.URL)
	}
	if !slices.Equal(embedURLs, []string{"", "", "https://ok.example/"}) {
		t.Errorf("embed urls = %q", embedURLs)
	}
	if !slices.Equal(attachmentURLs, []string{"", ""}) || e.Attachments[1].Filename != "b" {
		t.Errorf("attachments = %+v", e.Attachments)
	}
}

func TestLinksFromText(t *testing.T) {
	cases := []struct {
		text string
		want []string
	}{
		{"see https://x.com/a. or https://y.com/b! or https://z.com/q? ok", []string{"https://x.com/a", "https://y.com/b", "https://z.com/q"}},
		{"https://en.wikipedia.org/wiki/Foo_(bar)", []string{"https://en.wikipedia.org/wiki/Foo_(bar)"}},
		{"(https://en.wikipedia.org/wiki/Foo_(bar)).", []string{"https://en.wikipedia.org/wiki/Foo_(bar)"}},
		{"[t](https://en.wikipedia.org/wiki/Foo_(bar))", []string{"https://en.wikipedia.org/wiki/Foo_(bar)"}},
		{"[t](https://x.com/y)more text", []string{"https://x.com/y"}},
		{`[t](https://x.com/y "title")`, []string{"https://x.com/y"}},
		{"[https://a.example](https://b.example/c)", []string{"https://a.example", "https://b.example/c"}},
		{"(https://a.example/x),(https://b.example/y)", []string{"https://a.example/x", "https://b.example/y"}},
		{"[https://a.example/x]", []string{"https://a.example/x"}},
		{"https://a.example/?q[]=1", []string{"https://a.example/?q[]=1"}},
		{"||https://a.example/x||", []string{"https://a.example/x"}},
		{"**https://b.example/y**, then", []string{"https://b.example/y"}},
		{"**see https://b.example/y**", []string{"https://b.example/y"}},
		{"~~https://b.example/y~~", []string{"https://b.example/y"}},
		{"_https://b.example/y_", []string{"https://b.example/y"}},
		{"**__https://b.example/y__**", []string{"https://b.example/y"}},
		{"https://b.example/y_", []string{"https://b.example/y_"}},
		{"https://b.example/a*b~c_d", []string{"https://b.example/a*b~c_d"}},
		{"`https://b.example/y`", []string{"https://b.example/y"}},
		{"<https://b.example/y>", []string{"https://b.example/y"}},
		{"'https://b.example/y'", []string{"https://b.example/y"}},
		{"'https://a.example/x','https://b.example/y'", []string{"https://a.example/x", "https://b.example/y"}},
		{"'https://a.example/x'https://b.example/y'", []string{"https://a.example/x", "https://b.example/y"}},
		{"'https://'https://b.example/y'", []string{"https://b.example/y"}},
		{"see https://a.example's sale", []string{"https://a.example"}},
		{"https://a.example?q=it's", []string{"https://a.example?q=it's"}},
		{"https://a.example/save/https://", []string{"https://a.example/save/https://"}},
		{"https://b.example/it's", []string{"https://b.example/it's"}},
		{"HTTPS://B.example/Y", []string{"HTTPS://B.example/Y"}},
		{"https://** and https://) and ftp://x", []string{}},
		{"https://a.example/x https://a.example/x.", []string{"https://a.example/x"}},
	}
	for _, c := range cases {
		links := linkSet{list: []string{}}
		links.addAll(c.text)
		if !slices.Equal(links.list, c.want) {
			t.Errorf("links in %q = %q, want %q", c.text, links.list, c.want)
		}
	}
}

func TestMessageSectionAccessoryLink(t *testing.T) {
	raw := `{"id":"1290000000000000000","channel_id":"222","components":[{"type":17,"components":[
	  {"type":9,"components":[{"type":10,"content":"text"}],"accessory":{"type":2,"style":5,"label":"Open","url":"https://example.com/a"}},
	  {"type":9,"components":[{"type":10,"content":"text"}],"accessory":{"type":11,"media":{"url":"https://example.com/image"}}}
	]}]}`
	e, err := Message(json.RawMessage(raw), time.Now(), fakeNames{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.Components, []event.Link{{Label: "Open", URL: "https://example.com/a"}}) || !slices.Equal(e.Links, []string{"https://example.com/a"}) {
		t.Errorf("components = %+v, links = %v", e.Components, e.Links)
	}
}

func TestRenderMentions(t *testing.T) {
	users := map[string]string{"42": "Sam"}
	cases := []struct{ in, want string }{
		{"<@!42> hi", "@Sam hi"},
		{"<@42>", "@Sam"},
		{"<@!43> unknown", "<@!43> unknown"},
		{"<@43>", "<@43>"},
		{"<#999>", "<#999>"},
		{"<#333>", "#general"},
		{"<@&<@&555>>", "<@&@Release Alerts>"},
	}
	for _, c := range cases {
		if got := renderMentions(c.in, fakeNames{}, users); got != c.want {
			t.Errorf("renderMentions(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
