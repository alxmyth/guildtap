package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"MODULE_PATH/client"
	"MODULE_PATH/event"
)

func TestPublicSubscription(t *testing.T) {
	const link = "https://example.com/build?ref=a%2Bb&step=s1"
	// Alias and primary types must compose in consumer-owned values, including
	// every published nested type, without an internal-package import.
	message := event.Message{
		Schema: client.Schema, Type: "message", ID: "boot-1", MessageID: "m1",
		Guild: client.Ref{ID: "g1"}, Channel: event.Ref{ID: "c1"},
		Author:      client.Author{ID: "a1", Bot: true},
		Embeds:      []client.Embed{{URL: link, Fields: []client.Field{{Name: "status", Value: "done"}}}},
		Components:  []event.Link{{Label: "Open", URL: link}},
		Attachments: []client.Attachment{{Filename: "notes.txt", URL: link}},
		Links:       []string{link}, Mentions: client.Mentions{Roles: []event.Ref{{ID: "r1"}}},
		ReferencedMessage: &client.Referenced{MessageID: "parent"}, MatchedRules: []string{"release"},
	}
	var alias client.Message = message
	var status event.Status = client.Status{Reasons: []client.Reason{{GuildID: "g1", Reason: "stale"}}}
	var overflow event.Overflow = client.Overflow{LastID: "boot-1"}
	if alias.MessageID != "m1" || len(status.Reasons) != 1 || overflow.LastID != alias.ID {
		t.Fatal("public aliases did not preserve values")
	}
	var connection event.Connection = client.Connection{Schema: event.Schema, Type: "status", State: "ok", BootID: "boot"}
	helloJSON, err := json.Marshal(connection)
	if err != nil {
		t.Fatal(err)
	}
	messageJSON, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" || r.URL.Query().Get("existing") != "yes" || r.URL.Query().Get("rules") != "release" {
			t.Error("subscription URL or rule selection changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: status\ndata: %s\n\nid: boot-1\nevent: message\ndata: %s\n\n", helloJSON, messageJSON)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, err := client.New(client.Options{URL: srv.URL + "/events?existing=yes", Rules: []string{"release"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan client.Event, 4)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, out) }()
	receive := func() client.Event {
		t.Helper()
		select {
		case ev := <-out:
			return ev
		case <-time.After(2 * time.Second):
			t.Fatal("subscription did not deliver")
			return client.Event{}
		}
	}
	if ev := receive(); ev.Connection == nil || ev.Connection.Type != "status" || ev.ID != "" {
		t.Fatal("missing public connection payload")
	}
	ev := receive()
	if ev.Message == nil || ev.ID != "boot-1" || ev.Message.Embeds[0].URL != link || ev.Message.Links[0] != link || ev.ReceivedAt.IsZero() {
		t.Fatal("message cursor, URL query, or local receipt was lost")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not stop after cancellation")
	}
}
