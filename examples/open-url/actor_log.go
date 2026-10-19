package main

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// actorLog keeps diagnostics off the event coordinator. Its single worker owns
// all handler calls; even a writer that ignores cancellation cannot stall health
// updates. Such a writer can leave this one worker alive until process exit.
type actorLog struct {
	handler slog.Handler
	entries chan slog.Record
	done    chan struct{}
	mu      sync.Mutex
	closed  bool
	drops   atomic.Uint64
	pending atomic.Uint64
}

func newActorLog(handler slog.Handler, capacity int) *actorLog {
	if capacity < 1 {
		capacity = 1
	}
	log := &actorLog{handler: handler, entries: make(chan slog.Record, capacity), done: make(chan struct{})}
	go log.run()
	return log
}

func (log *actorLog) Info(message string, args ...any) { log.enqueue(slog.LevelInfo, message, args...) }
func (log *actorLog) Warn(message string, args ...any) { log.enqueue(slog.LevelWarn, message, args...) }
func (log *actorLog) Drops() uint64                    { return log.drops.Load() }

func (log *actorLog) enqueue(level slog.Level, message string, args ...any) {
	record := slog.NewRecord(time.Now(), level, message, 0)
	record.Add(args...)
	log.mu.Lock()
	defer log.mu.Unlock()
	if !log.closed {
		select {
		case log.entries <- record:
			return
		default:
		}
	}
	log.drop()
}

func (log *actorLog) drop() {
	log.drops.Add(1)
	log.pending.Add(1)
}

func (log *actorLog) write(record slog.Record) error {
	ctx := context.Background()
	if !log.handler.Enabled(ctx, record.Level) {
		return nil
	}
	return log.handler.Handle(ctx, record)
}

func (log *actorLog) reportDrops() {
	if count := log.pending.Swap(0); count != 0 {
		record := slog.NewRecord(time.Now(), slog.LevelWarn, "diagnostics_dropped", 0)
		record.Add("droppedLogs", count, "totalDroppedLogs", log.drops.Load())
		if log.write(record) != nil {
			log.pending.Add(count)
		}
	}
}

func (log *actorLog) run() {
	defer close(log.done)
	for record := range log.entries {
		log.reportDrops()
		if log.write(record) != nil {
			log.drop()
		}
	}
	log.reportDrops()
}

// Close stops admission and waits only as long as ctx permits for queued logs.
// The underlying handler is never called by Close or an event producer.
func (log *actorLog) Close(ctx context.Context) error {
	log.mu.Lock()
	if !log.closed {
		log.closed = true
		close(log.entries)
	}
	log.mu.Unlock()
	select {
	case <-log.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
