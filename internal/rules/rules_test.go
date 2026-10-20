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
		Content:     "<@&555> Build Change Detected",
		ContentText: "@Site Watch Build Change Detected",
		Embeds:      []event.Embed{{Title: "Example Title", Fields: []event.Field{{Name: "Price", Value: "$12.34"}}, Footer: "Alert Bot"}},
		Components:  []event.Link{{Label: "Open site", URL: "https://x"}},
		Mentions:    event.Mentions{Roles: []event.Ref{{ID: "555", Name: "Site Watch"}}},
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
		`(?i)build change`: true,  // contentText
		`<@&555>`:             true,  // raw content
		`Example Title`:   true,  // embed title
		`\$12\.34`:            true,  // embed field value
		`Alert Bot`:          true,  // footer
		`Open site`:             true,  // component label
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
		config.Rule{Name: "chan-ok", ChannelIDs: []string{"222"}, Pattern: "Build"},
		config.Rule{Name: "chan-wrong", ChannelIDs: []string{"333"}, Pattern: "Build"},
		config.Rule{Name: "author-ok", AuthorIDs: []string{"999"}},
		config.Rule{Name: "author-wrong", AuthorIDs: []string{"1"}},
		config.Rule{Name: "role-ok", RoleIDs: []string{"555"}},
		config.Rule{Name: "role-wrong", RoleIDs: []string{"556"}},
		config.Rule{Name: "all", ChannelIDs: []string{"222"}, AuthorIDs: []string{"999"}, RoleIDs: []string{"555"}, Pattern: "(?i)change"},
		config.Rule{Name: "all-but-pattern", ChannelIDs: []string{"222"}, AuthorIDs: []string{"999"}, RoleIDs: []string{"555"}, Pattern: "rebuild"},
		config.Rule{Name: "pattern-only", Pattern: "Example Title"},
		config.Rule{Name: "empty-lists", ChannelIDs: []string{}, AuthorIDs: []string{}, RoleIDs: []string{}, Pattern: "Build"},
	)
	got := s.Match(sample())
	want := []string{"chan-ok", "author-ok", "role-ok", "all", "pattern-only", "empty-lists"}
	if !slices.Equal(got, want) {
		t.Errorf("got %v want %v", got, want)
	}
	if !slices.Equal(s.Names(), []string{"chan-ok", "chan-wrong", "author-ok", "author-wrong", "role-ok", "role-wrong", "all", "all-but-pattern", "pattern-only", "empty-lists"}) {
		t.Errorf("names = %v", s.Names())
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
