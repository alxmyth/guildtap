// Package hub is the in-process event bus between the gateway pipeline and
// API subscribers.
package hub

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alxmyth/guildtap/event"
)

// Item is one delivered event: exactly one of Event or Status is set.
type Item struct {
	Seq      uint64
	ID       string
	At       time.Time
	Replayed bool
	Rules    []string
	Event    *event.Message
	Status   *event.Status
}

// Options configures New. Zero values take the defaults noted.
type Options struct {
	BufferSize int           // replay buffer length (default 200)
	MaxAge     time.Duration // never replay events older than this (default 60s)
	QueueSize  int           // per-subscriber queue (default 256)
	EventsLog  io.Writer     // optional JSONL sink
	Logger     *slog.Logger
	Now        func() time.Time
}

// Filter limits message delivery to events matching any listed rule.
// Empty means all messages. Status events always pass.
type Filter struct {
	Rules []string
}

// ReplayInfo describes what a Subscribe call replayed.
type ReplayInfo struct {
	Replayed int
	Gap      bool // Last-Event-ID could not be fully honoured
}

// Subscriber receives Items on C until Unsubscribe or overflow closes it.
type Subscriber struct {
	C          <-chan Item
	ch         chan Item // the hub's send and close end of C
	filter     map[string]bool
	overflowed atomic.Bool
}

// Overflowed reports whether the hub evicted this subscriber.
func (s *Subscriber) Overflowed() bool { return s.overflowed.Load() }

type Hub struct {
	bootID    string
	opts      Options
	replayCap int

	mu    sync.Mutex
	seq   uint64
	buf   []Item // ring, oldest first after wrap handled by seq ordering
	seen  map[string]struct{}
	order []string // dedup LRU order
	subs  map[*Subscriber]struct{}

	logMu sync.Mutex
}

const dedupSize = 1000

func New(o Options) *Hub {
	if o.BufferSize == 0 {
		o.BufferSize = 200
	}
	if o.MaxAge == 0 {
		o.MaxAge = 60 * time.Second
	}
	if o.QueueSize == 0 {
		o.QueueSize = 256
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Hub{
		bootID:    newBootID(o.Now),
		opts:      o,
		replayCap: max(o.QueueSize-16, 1),
		seen:      map[string]struct{}{},
		subs:      map[*Subscriber]struct{}{},
	}
}

// newBootID returns 6 random hex digits, or the low 24 bits of the start
// time in hex if the random source fails, so IDs still differ across boots.
func newBootID(now func() time.Time) string {
	b := make([]byte, 3)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%06x", now().UnixNano()&0xffffff)
	}
	return hex.EncodeToString(b)
}

// BootID identifies this process start; it prefixes every event ID.
func (h *Hub) BootID() string { return h.bootID }

// ParseID splits "<bootID>-<seq>".
func ParseID(id string) (bootID string, seq uint64, ok bool) {
	i := strings.LastIndexByte(id, '-')
	if i <= 0 {
		return "", 0, false
	}
	n, err := strconv.ParseUint(id[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return id[:i], n, true
}

// PublishMessage delivers a message event; it returns false for duplicates.
// The caller must not modify e's slices or pointed-to values afterwards:
// they are shared with subscribers, the replay buffer and the JSONL writer.
func (h *Hub) PublishMessage(e event.Message) bool {
	h.mu.Lock()
	if _, dup := h.seen[e.MessageID]; dup {
		h.mu.Unlock()
		return false
	}
	h.remember(e.MessageID)
	it := h.next()
	e.ID = it.ID
	it.Event = &e
	it.Rules = e.MatchedRules
	h.store(it)
	h.fanOut(it)
	h.mu.Unlock()
	h.appendLog(&e)
	return true
}

// PublishStatus delivers a status event to every subscriber.
// The caller must not modify s's slices afterwards: they are shared with
// subscribers, the replay buffer and the JSONL writer.
func (h *Hub) PublishStatus(s event.Status) {
	h.mu.Lock()
	it := h.next()
	s.ID = it.ID
	it.Status = &s
	h.store(it)
	h.fanOut(it)
	h.mu.Unlock()
	h.appendLog(&s)
}

// Subscribe registers a subscriber, replaying after lastEventID when it
// belongs to this boot. Replayed items are queued before any live item.
func (h *Hub) Subscribe(lastEventID string, f Filter) (*Subscriber, ReplayInfo) {
	ch := make(chan Item, h.opts.QueueSize)
	s := &Subscriber{C: ch, ch: ch}
	if len(f.Rules) > 0 {
		s.filter = map[string]bool{}
		for _, r := range f.Rules {
			s.filter[r] = true
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var info ReplayInfo
	if lastEventID != "" {
		info = h.replay(s, lastEventID)
	}
	h.subs[s] = struct{}{}
	return s, info
}

// Unsubscribe removes a subscriber and closes its channel.
func (h *Hub) Unsubscribe(s *Subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		close(s.ch)
	}
}

// SubscriberCount is for /health.
func (h *Hub) SubscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// --- internals (h.mu held) ---

func (h *Hub) next() Item {
	h.seq++
	return Item{Seq: h.seq, ID: fmt.Sprintf("%s-%d", h.bootID, h.seq), At: h.opts.Now()}
}

func (h *Hub) remember(id string) {
	h.seen[id] = struct{}{}
	h.order = append(h.order, id)
	if len(h.order) > dedupSize {
		delete(h.seen, h.order[0])
		h.order = h.order[1:]
	}
}

func (h *Hub) store(it Item) {
	h.buf = append(h.buf, it)
	if len(h.buf) > h.opts.BufferSize {
		h.buf = h.buf[1:]
	}
}

func (s *Subscriber) wants(it Item) bool {
	if it.Status != nil || s.filter == nil {
		return true
	}
	for _, r := range it.Rules {
		if s.filter[r] {
			return true
		}
	}
	return false
}

func (h *Hub) fanOut(it Item) {
	for s := range h.subs {
		if !s.wants(it) {
			continue
		}
		select {
		case s.ch <- it:
		default:
			s.overflowed.Store(true)
			delete(h.subs, s)
			close(s.ch)
			h.opts.Logger.Warn("hub: subscriber evicted (queue full)")
		}
	}
}

func (h *Hub) replay(s *Subscriber, lastEventID string) ReplayInfo {
	boot, after, ok := ParseID(lastEventID)
	if !ok || boot != h.bootID {
		return ReplayInfo{Gap: true}
	}
	info := ReplayInfo{}
	cutoff := h.opts.Now().Add(-h.opts.MaxAge)
	if len(h.buf) > 0 && h.buf[0].Seq > after+1 {
		info.Gap = true // events fell off the buffer
	}
	var pending []Item
	for _, it := range h.buf {
		if it.Seq <= after || !s.wants(it) {
			continue
		}
		if it.At.Before(cutoff) {
			info.Gap = true
			continue
		}
		pending = append(pending, it)
	}
	if len(pending) > h.replayCap {
		info.Gap = true
		pending = pending[len(pending)-h.replayCap:]
	}
	for _, it := range pending {
		it.Replayed = true
		if it.Event != nil {
			e := *it.Event
			e.Replayed = true
			it.Event = &e
		}
		s.ch <- it
		info.Replayed++
	}
	return info
}

func (h *Hub) appendLog(v any) {
	if h.opts.EventsLog == nil {
		return
	}
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	h.logMu.Lock()
	_, err = h.opts.EventsLog.Write(append(b, '\n'))
	h.logMu.Unlock()
	if err != nil {
		h.opts.Logger.Warn("hub: events log write failed", "err", err)
	}
}
