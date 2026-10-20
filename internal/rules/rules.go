// Package rules tags events with the names of matching config rules.
package rules

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/config"
)

type rule struct {
	name     string
	channels map[string]bool
	authors  map[string]bool
	roles    map[string]bool
	re       *regexp.Regexp
}

// Set is a compiled rule list.
type Set struct {
	rules []rule
	names []string
	known map[string]bool
}

// Compile compiles rules in order. It assumes input already validated by
// config.Load, which rejects empty or duplicate names and rules with no
// criteria; Compile only reports a pattern that fails to compile.
func Compile(cfg []config.Rule) (*Set, error) {
	s := &Set{known: map[string]bool{}}
	for i, c := range cfg {
		r := rule{name: c.Name, channels: toSet(c.ChannelIDs), authors: toSet(c.AuthorIDs), roles: toSet(c.RoleIDs)}
		if c.Pattern != "" {
			re, err := regexp.Compile(c.Pattern)
			if err != nil {
				return nil, fmt.Errorf("rules[%d] %q: %w", i, c.Name, err)
			}
			r.re = re
		}
		s.rules = append(s.rules, r)
		s.names = append(s.names, c.Name)
		s.known[c.Name] = true
	}
	return s, nil
}

func toSet(ids []string) map[string]bool {
	if len(ids) == 0 {
		return nil
	}
	m := make(map[string]bool, len(ids))
	for _, id := range ids {
		m[id] = true
	}
	return m
}

// Names lists rule names in config order.
func (s *Set) Names() []string { return append([]string(nil), s.names...) }

// Known reports whether a rule name exists.
func (s *Set) Known(name string) bool { return s.known[name] }

// Match returns the names of all rules the event satisfies.
func (s *Set) Match(e *event.Message) []string {
	var (
		out    []string
		text   string
		joined bool
	)
	for _, r := range s.rules {
		if r.channels != nil && !r.channels[e.Channel.ID] {
			continue
		}
		if r.authors != nil && !r.authors[e.Author.ID] {
			continue
		}
		if r.roles != nil && !mentionsAny(e, r.roles) {
			continue
		}
		if r.re != nil {
			if !joined {
				text, joined = MatchText(e), true
			}
			if !r.re.MatchString(text) {
				continue
			}
		}
		out = append(out, r.name)
	}
	return out
}

func mentionsAny(e *event.Message, roles map[string]bool) bool {
	for _, m := range e.Mentions.Roles {
		if roles[m.ID] {
			return true
		}
	}
	return false
}

// MatchText joins every human-readable field a pattern can match against.
// Component, embed and attachment URLs are deliberately excluded (a URL in
// the raw content is still there); consumers read links[] instead.
func MatchText(e *event.Message) string {
	var b strings.Builder
	b.WriteString(e.ContentText)
	b.WriteByte('\n')
	b.WriteString(e.Content)
	for _, em := range e.Embeds {
		for _, s := range []string{em.Title, em.Description, em.Footer} {
			b.WriteByte('\n')
			b.WriteString(s)
		}
		for _, f := range em.Fields {
			b.WriteByte('\n')
			b.WriteString(f.Name)
			b.WriteByte('\n')
			b.WriteString(f.Value)
		}
	}
	for _, c := range e.Components {
		b.WriteByte('\n')
		b.WriteString(c.Label)
	}
	return b.String()
}
