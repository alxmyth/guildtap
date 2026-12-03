// Package normalize converts raw gateway payloads into event.Message values.
package normalize

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/alxmyth/guildtap/event"
	"github.com/alxmyth/guildtap/internal/snowflake"
)

// Names resolves IDs to display names; unknown IDs yield "".
// Implementations must be safe for concurrent use.
type Names interface {
	Guild(id string) string
	Channel(id string) string
	Role(id string) string
}

type rawUser struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	Bot        bool   `json:"bot"`
}

// componentButton is Discord's component type for a button.
const componentButton = 2

type rawComponent struct {
	Type       int            `json:"type"`
	Label      string         `json:"label"`
	URL        string         `json:"url"`
	Components []rawComponent `json:"components"`
	Accessory  *rawComponent  `json:"accessory"` // the button or thumbnail beside a section
}

type rawMessage struct {
	ID              string    `json:"id"`
	ChannelID       string    `json:"channel_id"`
	GuildID         string    `json:"guild_id"`
	Author          rawUser   `json:"author"`
	Content         string    `json:"content"`
	Mentions        []rawUser `json:"mentions"`
	MentionRoles    []string  `json:"mention_roles"`
	MentionEveryone bool      `json:"mention_everyone"`
	Embeds          []struct {
		Title       string `json:"title"`
		URL         string `json:"url"`
		Description string `json:"description"`
		Fields      []struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		} `json:"fields"`
		Footer struct {
			Text string `json:"text"`
		} `json:"footer"`
	} `json:"embeds"`
	Components  []rawComponent `json:"components"`
	Attachments []struct {
		Filename    string `json:"filename"`
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
	} `json:"attachments"`
	ReferencedMessage *struct {
		ID      string `json:"id"`
		Content string `json:"content"`
	} `json:"referenced_message"`
}

var (
	mentionRe = regexp.MustCompile(`<(@&|@!|@|#)(\d+)>`)
	urlRe     = regexp.MustCompile("(?i)https?://[^\\s<>\"`]+")
)

// Message converts a MESSAGE_CREATE payload.
func Message(data json.RawMessage, receivedAt time.Time, names Names) (event.Message, error) {
	var m rawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return event.Message{}, fmt.Errorf("normalize: %w", err)
	}
	if m.ID == "" || m.ChannelID == "" {
		return event.Message{}, errors.New("normalize: message without id or channel_id")
	}
	created, err := snowflake.Time(m.ID)
	if err != nil {
		return event.Message{}, fmt.Errorf("normalize: %w", err)
	}

	users := map[string]string{}
	for _, u := range m.Mentions {
		users[u.ID] = displayName(u)
	}

	e := event.Message{
		Schema:       event.Schema,
		Type:         event.TypeMessage,
		MessageID:    m.ID,
		CreatedAt:    created,
		ReceivedAt:   receivedAt.UTC(),
		LatencyMs:    receivedAt.Sub(created).Milliseconds(),
		Guild:        event.Ref{ID: m.GuildID, Name: names.Guild(m.GuildID)},
		Channel:      event.Ref{ID: m.ChannelID, Name: names.Channel(m.ChannelID)},
		Author:       event.Author{ID: m.Author.ID, Name: displayName(m.Author), Bot: m.Author.Bot},
		Content:      m.Content,
		ContentText:  renderMentions(m.Content, names, users),
		Embeds:       []event.Embed{},
		Components:   []event.Link{},
		Attachments:  []event.Attachment{},
		Links:        []string{},
		Mentions:     event.Mentions{Roles: []event.Ref{}, Everyone: m.MentionEveryone},
		MatchedRules: []string{},
	}

	links := linkSet{list: []string{}}
	links.addAll(m.Content)
	for _, raw := range m.Embeds {
		em := event.Embed{Title: raw.Title, URL: httpOnly(raw.URL), Description: raw.Description, Fields: []event.Field{}, Footer: raw.Footer.Text}
		links.add(raw.URL)
		links.addAll(raw.Description)
		for _, f := range raw.Fields {
			em.Fields = append(em.Fields, event.Field{Name: f.Name, Value: f.Value})
			links.addAll(f.Value)
		}
		e.Embeds = append(e.Embeds, em)
	}
	for _, c := range m.Components {
		collectLinks(c, &e.Components)
	}
	for _, c := range e.Components {
		links.add(c.URL)
	}
	for _, a := range m.Attachments {
		e.Attachments = append(e.Attachments, event.Attachment{Filename: a.Filename, URL: httpOnly(a.URL), ContentType: a.ContentType})
		links.add(a.URL)
	}
	e.Links = links.list
	for _, id := range m.MentionRoles {
		e.Mentions.Roles = append(e.Mentions.Roles, event.Ref{ID: id, Name: names.Role(id)})
	}
	if m.ReferencedMessage != nil {
		e.ReferencedMessage = &event.Referenced{MessageID: m.ReferencedMessage.ID, Content: m.ReferencedMessage.Content}
	}
	return e, nil
}

func displayName(u rawUser) string {
	if u.GlobalName != "" {
		return u.GlobalName
	}
	return u.Username
}

func renderMentions(content string, names Names, users map[string]string) string {
	return mentionRe.ReplaceAllStringFunc(content, func(tok string) string {
		sub := mentionRe.FindStringSubmatch(tok)
		kind, id := sub[1], sub[2]
		var name string
		switch kind {
		case "@&":
			name = names.Role(id)
		case "#":
			name = names.Channel(id)
		default:
			name = users[id]
		}
		if name == "" {
			return tok
		}
		if kind == "#" {
			return "#" + name
		}
		return "@" + name
	})
}

// collectLinks appends link-style buttons (those with an http(s) URL) at any
// depth.
func collectLinks(c rawComponent, out *[]event.Link) {
	if c.Type == componentButton && isHTTP(c.URL) {
		*out = append(*out, event.Link{Label: c.Label, URL: c.URL})
	}
	for _, child := range c.Components {
		collectLinks(child, out)
	}
	if c.Accessory != nil {
		collectLinks(*c.Accessory, out)
	}
}

// isHTTP reports whether u uses the http or https scheme; other schemes
// (javascript:, ftp:, …) are never passed on to consumers.
func isHTTP(u string) bool {
	lower := strings.ToLower(u)
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

// httpOnly returns u if it is an http(s) URL and "" otherwise, so a URL field
// that keeps its surrounding embed or attachment still never carries another
// scheme.
func httpOnly(u string) string {
	if isHTTP(u) {
		return u
	}
	return ""
}

type linkSet struct {
	seen map[string]bool
	list []string
}

func (l *linkSet) add(u string) {
	if !isHTTP(u) {
		return
	}
	if l.seen == nil {
		l.seen = map[string]bool{}
	}
	if !l.seen[u] {
		l.seen[u] = true
		l.list = append(l.list, u)
	}
}

func (l *linkSet) addAll(text string) {
	for pos := 0; ; {
		loc := urlRe.FindStringIndex(text[pos:])
		if loc == nil {
			return
		}
		start, end := pos+loc[0], pos+loc[1]
		u := trimURL(text[:start], text[start:end])
		if strings.Index(u, "://")+len("://") < len(u) { // not a bare scheme
			l.add(u)
		}
		// The cut-off part is searched again: in "[https://a](https://b)"
		// it holds the second URL.
		pos = start + len(u)
	}
}

// trimURL cuts a urlRe match to the URL itself. It drops everything from a
// closing bracket the URL did not open, which belongs to a Markdown link or to
// the sentence, and then trailing punctuation and Markdown markers. before is
// the text leading up to the match. An underscore is common in URLs, so a
// trailing one is dropped only when an underscore also directly precedes the
// URL.
func trimURL(before, match string) string {
	scheme := strings.Index(match, "://") + len("://")
	rest := match[scheme:]
	if strings.HasSuffix(before, "'") {
		// The URL is quoted, so the next quote is not part of it.
		rest, _, _ = strings.Cut(rest, "'")
	}
	// A host has no apostrophe, so one there belongs to the sentence.
	if i := strings.IndexAny(rest, "'/?#"); i >= 0 && rest[i] == '\'' {
		rest = rest[:i]
	}
	round, square := 0, 0
scan:
	for i, c := range rest {
		switch c {
		case '(':
			round++
		case ')':
			round--
		case '[':
			square++
		case ']':
			square--
		}
		if round < 0 || square < 0 {
			rest = rest[:i]
			break scan
		}
	}
	const markers = "*|~"
	opening := before[len(strings.TrimRight(before, markers+"_")):]
	cutset := ".,!?;:'" + markers
	if strings.Contains(opening, "_") {
		cutset += "_"
	}
	return match[:scheme] + strings.TrimRight(rest, cutset)
}
