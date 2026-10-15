// Package event defines the schema published over the API. Changes must be
// additive; a breaking change bumps Schema.
package event

import "time"

const Schema = 1

type Ref struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Author struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Bot  bool   `json:"bot"`
}

type Field struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type Embed struct {
	Title       string  `json:"title"`
	URL         string  `json:"url"`
	Description string  `json:"description"`
	Fields      []Field `json:"fields"`
	Footer      string  `json:"footer"`
}

type Link struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type Attachment struct {
	Filename    string `json:"filename"`
	URL         string `json:"url"`
	ContentType string `json:"contentType"`
}

type Mentions struct {
	Roles    []Ref `json:"roles"`
	Everyone bool  `json:"everyone"`
}

type Referenced struct {
	MessageID string `json:"messageId"`
	Content   string `json:"content"`
}

// Event is one message from a watched channel.
type Event struct {
	Schema            int          `json:"schema"`
	Type              string       `json:"type"` // "message"
	ID                string       `json:"id"`   // "<bootID>-<seq>", set by the hub
	MessageID         string       `json:"messageId"`
	CreatedAt         time.Time    `json:"createdAt"`
	ReceivedAt        time.Time    `json:"receivedAt"`
	LatencyMs         int64        `json:"latencyMs"`
	Replayed          bool         `json:"replayed"`
	Guild             Ref          `json:"guild"`
	Channel           Ref          `json:"channel"`
	Author            Author       `json:"author"`
	Content           string       `json:"content"`
	ContentText       string       `json:"contentText"`
	Embeds            []Embed      `json:"embeds"`
	Components        []Link       `json:"components"`
	Attachments       []Attachment `json:"attachments"`
	Links             []string     `json:"links"`
	Mentions          Mentions     `json:"mentions"`
	ReferencedMessage *Referenced  `json:"referencedMessage"`
	MatchedRules      []string     `json:"matchedRules"`
}

type Reason struct {
	GuildID string `json:"guildId"`
	Reason  string `json:"reason"`
}

// Status is emitted on every overall state transition.
type Status struct {
	Schema   int       `json:"schema"`
	Type     string    `json:"type"` // "status"
	ID       string    `json:"id"`
	At       time.Time `json:"at"`
	State    string    `json:"state"`
	Previous string    `json:"previous"`
	Reasons  []Reason  `json:"reasons"`
	Since    time.Time `json:"since"`
}
