// Package event owns the schema published by Discord Watch. Changes must be
// additive; a breaking change bumps Schema. Message content, names, links, and
// attachments originate in Discord and are untrusted application input.
package event

import "time"

// Schema is the current wire schema version.
const Schema = 1

// Ref identifies a guild, channel, or role. Name can be empty when unresolved.
type Ref struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Author identifies the Discord account that authored a message.
type Author struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Bot  bool   `json:"bot"`
}

// Field is a name/value field from a Discord embed.
type Field struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Embed contains the text and destination supplied by a Discord embed.
type Embed struct {
	Title       string  `json:"title"`
	URL         string  `json:"url"`
	Description string  `json:"description"`
	Fields      []Field `json:"fields"`
	Footer      string  `json:"footer"`
}

// Link is a labeled URL from a message component.
type Link struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

// Attachment describes a message attachment; the service does not fetch it.
type Attachment struct {
	Filename    string `json:"filename"`
	URL         string `json:"url"`
	ContentType string `json:"contentType"`
}

// Mentions records role and everyone mentions in a message.
type Mentions struct {
	Roles    []Ref `json:"roles"`
	Everyone bool  `json:"everyone"`
}

// Referenced is the available portion of a message being replied to.
type Referenced struct {
	MessageID string `json:"messageId"`
	Content   string `json:"content"`
}

// Message is one message from a watched channel. ReceivedAt is the service's
// wall-clock receipt time after source decompression and decoded-frame queueing.
// LatencyMs is message age across the Discord and service clocks; it is not a
// measurement of processing or subscription delivery latency.
type Message struct {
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

// Reason describes a guild condition contributing to overall source health.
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

// Connection is the initial status frame on each SSE connection. It has no SSE
// cursor. Gap reports that the previous cursor could not be fully honored;
// Replayed counts the buffered events queued before live delivery.
type Connection struct {
	Schema   int    `json:"schema"`
	Type     string `json:"type"` // "status"
	State    string `json:"state"`
	BootID   string `json:"bootId"`
	Gap      bool   `json:"gap"`
	Replayed int    `json:"replayed"`
}

// Overflow precedes stream closure when a service subscriber queue fills.
// LastID is the last fully written event cursor. The overflow frame itself
// never advances the SSE cursor.
type Overflow struct {
	LastID string `json:"lastId"`
}
