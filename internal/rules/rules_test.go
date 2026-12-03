package rules

import (
	"slices"
	"testing"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/config"
)

func sample() *event.Message {
	return &event.Message{
		Channel:     event.Ref{ID: "222"},
		Author:      event.Author{ID: "999"},
		Content:     "<@&555> Deploy Finished",
		ContentText: "@Release Alerts Deploy Finished",
		Embeds:      []event.Embed{{Title: "Example Title", Fields: []event.Field{{Name: "Version", Value: "v12.34"}}, Footer: "Alert Bot"}},
		Components:  []event.Link{{Label: "Open release", URL: "https://x"}},
		Mentions:    event.Mentions{Roles: []event.Ref{{ID: "555", Name: "Release Alerts"}}},
	}
}

func compile(t *testing.T, rs ...config.Rule) *Set {
	t.Helper()
	s, err := Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMatchText(t *testing.T) {
	cases := map[string]bool{
		`(?i)deploy finished`: true,  // contentText
		`<@&555>`:             true,  // raw content
		`Example Title`:       true,  // embed title
		`v12\.34`:             true,  // embed field value
		`Alert Bot`:           true,  // footer
		`Open release`:        true,  // component label
		`https://x`:           false, // component/embed/attachment URLs are not match text; consumers use links[]
		`nothing here`:        false,
	}
	for pattern, want := range cases {
		s := compile(t, config.Rule{Name: "r", Pattern: pattern})
		got := len(s.Match(sample())) == 1
		if got != want {
			t.Errorf("pattern %q: matched=%v want %v", pattern, got, want)
		}
	}
}

func TestCriteriaCombine(t *testing.T) {
	s := compile(t,
		config.Rule{Name: "chan-ok", ChannelIDs: []string{"222"}, Pattern: "Deploy"},
		config.Rule{Name: "chan-wrong", ChannelIDs: []string{"333"}, Pattern: "Deploy"},
		config.Rule{Name: "author-ok", AuthorIDs: []string{"999"}},
		config.Rule{Name: "author-wrong", AuthorIDs: []string{"1"}},
		config.Rule{Name: "role-ok", RoleIDs: []string{"555"}},
		config.Rule{Name: "role-wrong", RoleIDs: []string{"556"}},
		config.Rule{Name: "all", ChannelIDs: []string{"222"}, AuthorIDs: []string{"999"}, RoleIDs: []string{"555"}, Pattern: "(?i)finished"},
		config.Rule{Name: "all-but-pattern", ChannelIDs: []string{"222"}, AuthorIDs: []string{"999"}, RoleIDs: []string{"555"}, Pattern: "redeploy"},
		config.Rule{Name: "pattern-only", Pattern: "Example Title"},
		config.Rule{Name: "empty-lists", ChannelIDs: []string{}, AuthorIDs: []string{}, RoleIDs: []string{}, Pattern: "Deploy"},
	)
	got := s.Match(sample())
	want := []string{"chan-ok", "author-ok", "role-ok", "all", "pattern-only", "empty-lists"}
	if !slices.Equal(got, want) {
		t.Errorf("got %v want %v", got, want)
	}
	if !s.Known("all") || s.Known("nope") {
		t.Error("Known() wrong")
	}
}

func TestCompileRejectsBadRegex(t *testing.T) {
	if _, err := Compile([]config.Rule{{Name: "bad", Pattern: "("}}); err == nil {
		t.Fatal("expected error")
	}
}

func TestMatchWithoutMatchIsNotNil(t *testing.T) {
	s := compile(t, config.Rule{Name: "r", Pattern: "nothing here"})
	if got := s.Match(sample()); got == nil || len(got) != 0 {
		t.Errorf("Match = %#v, want an empty slice", got)
	}
}
