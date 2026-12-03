package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/client"
	"github.com/alxmyth/guildtap/examples/open-url/internal/action"
)

func awaitActorCondition(t *testing.T, description string, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func TestActorHealthContinuesWhileDiagnosticWriterIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	connections := make(chan chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		feed := make(chan string)
		select {
		case connections <- feed:
		case <-request.Context().Done():
			return
		}
		for {
			select {
			case wire := <-feed:
				if wire == "" {
					return
				}
				if _, err := fmt.Fprint(w, wire); err != nil {
					return
				}
				w.(http.Flusher).Flush()
			case <-request.Context().Done():
				return
			}
		}
	}))
	defer func() { cancel(); server.Close() }()
	stream, err := client.New(client.Options{URL: server.URL, RetryMin: time.Millisecond, RetryMax: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	writer := newBlockedActorWriter(t)
	log := newActorLog(slog.NewJSONHandler(writer, nil), 1)
	log.Info("block_diagnostics")
	actorWait(t, writer.entered, "blocked diagnostic writer")
	var ready atomic.Bool
	var calls, navigations atomic.Int32
	navigated, waiting, refused := make(chan struct{}, 2), make(chan struct{}), make(chan struct{})
	gate := make(chan struct{})
	acts, err := action.New(action.Options{
		GuildID: "owned", ChannelID: "test", AuthorIDs: []string{"owner"}, URL: "https://example.com/",
		MaxAge: time.Minute, Timeout: time.Second, QueueSize: 4,
	}, func(callCtx context.Context, destination string) error {
		if calls.Add(1) == 2 {
			// Hold an accepted action at the side-effect boundary while its
			// source becomes unhealthy, then apply runAct's readiness gate.
			close(waiting)
			select {
			case <-gate:
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
		if !ready.Load() {
			close(refused)
			return errors.New("source is not ready")
		}
		if destination != "https://example.com/" {
			return errors.New("unexpected destination")
		}
		navigations.Add(1)
		navigated <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- runActor(ctx, stream, acts, nil, &ready, log) }()
	nextConnection := func() chan string {
		t.Helper()
		select {
		case feed := <-connections:
			return feed
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	send := func(feed chan string, wire string) {
		t.Helper()
		select {
		case feed <- wire:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	handshake := func(state string) string {
		return fmt.Sprintf("event: status\ndata: {\"schema\":1,\"type\":\"status\",\"state\":%q,\"bootId\":\"test\"}\n\n", state)
	}
	status := func(id, state string) string {
		return fmt.Sprintf("id: %s\nevent: status\ndata: {\"schema\":1,\"type\":\"status\",\"id\":%q,\"state\":%q}\n\n", id, id, state)
	}
	message := func(id string) string {
		data, err := json.Marshal(client.Message{
			Schema: 1, Type: "message", ID: id, MessageID: id, CreatedAt: time.Now(),
			Guild: client.Ref{ID: "owned"}, Channel: client.Ref{ID: "test"}, Author: client.Author{ID: "owner"},
			Links: []string{"https://example.com/"},
		})
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("id: %s\nevent: message\ndata: %s\n\n", id, data)
	}
	feed := nextConnection()
	send(feed, handshake("ok"))
	awaitActorCondition(t, "healthy handshake", ready.Load)
	send(feed, message("first"))
	actorWait(t, navigated, "first approved navigation")
	// With the status record queued behind the blocked writer, receipt,
	// acceptance and completion each increment the diagnostic drop counter.
	awaitActorCondition(t, "first completed action", func() bool { return log.drops.Load() >= 3 })
	send(feed, message("accepted-before-down"))
	actorWait(t, waiting, "accepted action at readiness boundary")
	send(feed, status("down", "degraded"))
	awaitActorCondition(t, "unhealthy status", func() bool { return !ready.Load() })
	send(feed, message("while-down"))
	close(gate)
	actorWait(t, refused, "accepted action refused after source downgrade")
	awaitActorCondition(t, "downgraded action completed", func() bool { return log.drops.Load() >= 9 })
	send(feed, status("up", "ok"))
	awaitActorCondition(t, "healthy status", ready.Load)
	send(feed, "")
	awaitActorCondition(t, "disconnect invalidated readiness", func() bool { return !ready.Load() })
	feed = nextConnection()
	send(feed, handshake("degraded"))
	send(feed, message("unhealthy-reconnect"))
	send(feed, status("recovered", "ok"))
	awaitActorCondition(t, "healthy reconnect", ready.Load)
	send(feed, message("fresh-after-reconnect"))
	actorWait(t, navigated, "navigation after healthy reconnect")
	if navigations.Load() != 2 || calls.Load() != 3 || writer.writes.Load() != 1 {
		t.Fatalf("navigations=%d handler calls=%d diagnostic writes=%d", navigations.Load(), calls.Load(), writer.writes.Load())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("coordinator did not stop while diagnostics were blocked")
	}
	if ready.Load() {
		t.Fatal("source remained ready after coordinator shutdown")
	}
	writer.unblock()
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := log.Close(flushCtx); err != nil {
		t.Fatal(err)
	}
	foundDropReport := false
	for _, record := range actorLogRecords(t, &writer.buffer) {
		if record["msg"] == "diagnostics_dropped" && record["droppedLogs"].(float64) > 0 {
			foundDropReport = true
		}
	}
	if !foundDropReport {
		t.Fatal("diagnostic loss was not reported after writer recovery")
	}
}
