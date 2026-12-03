package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockedActorWriter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	writes  atomic.Int32
	buffer  bytes.Buffer
}

func newBlockedActorWriter(t *testing.T) *blockedActorWriter {
	t.Helper()
	writer := &blockedActorWriter{entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(func() { writer.unblock() })
	return writer
}

func (writer *blockedActorWriter) unblock() { writer.once.Do(func() { close(writer.release) }) }

func (writer *blockedActorWriter) Write(data []byte) (int, error) {
	if writer.writes.Add(1) == 1 {
		close(writer.entered)
	}
	<-writer.release
	return writer.buffer.Write(data)
}

func actorWait(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func actorLogRecords(t *testing.T, buffer *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("invalid JSON log: %v: %q", err, line)
		}
		records = append(records, record)
	}
	return records
}

func TestActorLogBlockedWriterDoesNotBlockProducersOrClose(t *testing.T) {
	writer := newBlockedActorWriter(t)
	log := newActorLog(slog.NewJSONHandler(writer, nil), 2)
	log.Info("blocked")
	actorWait(t, writer.entered, "blocked diagnostic writer")
	enqueuedAt := time.Now()
	produced := make(chan struct{})
	go func() {
		log.Info("queued", "sequence", 1)
		log.Info("queued", "sequence", 2)
		log.Info("dropped", "sequence", 3)
		log.Warn("dropped", "sequence", 4)
		close(produced)
	}()
	actorWait(t, produced, "nonblocking diagnostic enqueue")
	if log.drops.Load() != 2 || writer.writes.Load() != 1 {
		t.Fatalf("drops=%d writes=%d", log.drops.Load(), writer.writes.Load())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	closed := make(chan struct{})
	var closeErr error
	go func() { closeErr = log.Close(ctx); close(closed) }()
	actorWait(t, closed, "bounded logger Close")
	if !errors.Is(closeErr, context.Canceled) {
		t.Fatalf("Close = %v", closeErr)
	}
	releasedAt := time.Now()
	writer.unblock()
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	if err := log.Close(flushCtx); err != nil {
		t.Fatal(err)
	}
	records := actorLogRecords(t, &writer.buffer)
	if len(records) != 4 {
		t.Fatalf("unexpected flushed records: %+v", records)
	}
	summary, queued := 0, 0
	for _, record := range records {
		if record["msg"] == "diagnostics_dropped" {
			summary++
			if record["droppedLogs"] != float64(2) || record["totalDroppedLogs"] != float64(2) {
				t.Fatalf("incorrect diagnostic loss: %+v", record)
			}
		}
		if record["msg"] == "queued" {
			queued++
			at, err := time.Parse(time.RFC3339Nano, record["time"].(string))
			if err != nil || at.Before(enqueuedAt) || at.After(releasedAt) {
				t.Fatalf("record time is not enqueue time: %v, %v", at, err)
			}
		}
	}
	if summary != 1 || queued != 2 {
		t.Fatalf("summary=%d queued=%d", summary, queued)
	}
}

type failingActorWriter struct {
	failed chan struct{}
	calls  int
	buffer bytes.Buffer
}

func (writer *failingActorWriter) Write(data []byte) (int, error) {
	writer.calls++
	if writer.calls == 1 {
		close(writer.failed)
		return 0, errors.New("diagnostic sink unavailable")
	}
	return writer.buffer.Write(data)
}

func TestActorLogReportsFailedWritesOnRecovery(t *testing.T) {
	writer := &failingActorWriter{failed: make(chan struct{})}
	log := newActorLog(slog.NewJSONHandler(writer, nil), 2)
	log.Info("failed")
	actorWait(t, writer.failed, "failed diagnostic write")
	log.Info("recovered")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := log.Close(ctx); err != nil {
		t.Fatal(err)
	}
	records := actorLogRecords(t, &writer.buffer)
	if log.drops.Load() != 1 || len(records) != 2 || records[0]["msg"] != "diagnostics_dropped" || records[0]["droppedLogs"] != float64(1) || records[1]["msg"] != "recovered" {
		t.Fatalf("drops=%d records=%+v", log.drops.Load(), records)
	}
}
