package hub

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/event"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func newHub(t *testing.T, clock *fakeClock, log *bytes.Buffer) *Hub {
	t.Helper()
	opts := Options{BufferSize: 8, MaxAge: 60 * time.Second, QueueSize: 32, Now: clock.now}
	if log != nil {
		opts.EventsLog = log
	}
	return New(opts)
}

func msg(id string, rules ...string) event.Message {
	if rules == nil {
		rules = []string{}
	}
	return event.Message{Schema: 1, Type: "message", MessageID: id, MatchedRules: rules}
}

func drain(s *Subscriber) []Item {
	var out []Item
	for {
		select {
		case it, ok := <-s.C:
			if !ok {
				return out
			}
			out = append(out, it)
		default:
			return out
		}
	}
}

func TestDedupAndIDs(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := newHub(t, clock, nil)
	sub, info := h.Subscribe("", Filter{})
	if info.Replayed != 0 || info.Gap {
		t.Fatalf("fresh subscribe info = %+v", info)
	}
	if !h.PublishMessage(msg("m1")) || h.PublishMessage(msg("m1")) || !h.PublishMessage(msg("m2")) {
		t.Fatal("dedup wrong")
	}
	h.PublishStatus(event.Status{Type: "status", State: "ok"})
	items := drain(sub)
	if len(items) != 3 {
		t.Fatalf("got %d items", len(items))
	}
	for i, it := range items {
		want := h.BootID() + "-" + string(rune('1'+i))
		if it.ID != want || it.Seq != uint64(i+1) {
			t.Errorf("item %d id=%s seq=%d want %s", i, it.ID, it.Seq, want)
		}
	}
	if items[0].Event == nil || items[0].Event.ID != items[0].ID || items[2].Status == nil || items[2].Status.ID != items[2].ID {
		t.Error("payload IDs not set")
	}
}

func TestReplayMatchingBoot(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := newHub(t, clock, nil)
	for _, id := range []string{"a", "b", "c", "d"} {
		h.PublishMessage(msg(id, "r1"))
	}
	sub, info := h.Subscribe(h.BootID()+"-2", Filter{})
	if info.Replayed != 2 || info.Gap {
		t.Fatalf("info = %+v", info)
	}
	items := drain(sub)
	if len(items) != 2 || items[0].Event.MessageID != "c" || !items[0].Event.Replayed || items[1].Event.MessageID != "d" {
		t.Fatalf("items = %+v", items)
	}
	// The buffered copy must stay unmarked.
	sub2, _ := h.Subscribe(h.BootID()+"-3", Filter{})
	if it := drain(sub2); len(it) != 1 || it[0].Event.MessageID != "d" {
		t.Fatalf("second replay = %+v", it)
	}
}

func TestReplayGapCases(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := newHub(t, clock, nil)
	h.PublishMessage(msg("old"))
	clock.t = clock.t.Add(2 * time.Minute) // "old" is now past MaxAge
	h.PublishMessage(msg("new"))

	_, info := h.Subscribe("otherboot-1", Filter{})
	if info.Replayed != 0 || !info.Gap {
		t.Errorf("boot mismatch: %+v", info)
	}
	sub, info := h.Subscribe(h.BootID()+"-0", Filter{})
	if info.Replayed != 1 || !info.Gap {
		t.Errorf("age-out: %+v", info)
	}
	if it := drain(sub); len(it) != 1 || it[0].Event.MessageID != "new" {
		t.Errorf("replayed = %+v", it)
	}
	for i := 0; i < 10; i++ { // push "new" out of the 8-slot buffer
		h.PublishMessage(msg(strings.Repeat("x", i+1)))
	}
	_, info = h.Subscribe(h.BootID()+"-1", Filter{})
	if !info.Gap {
		t.Errorf("buffer overrun must set gap: %+v", info)
	}
	_, info = h.Subscribe("garbage", Filter{})
	if !info.Gap {
		t.Errorf("unparseable id must set gap: %+v", info)
	}
	_, info = h.Subscribe(h.BootID()+"-999", Filter{})
	if info.Replayed != 0 || !info.Gap {
		t.Errorf("id that was never issued must set gap: %+v", info)
	}
}

func TestSubscribeCursor(t *testing.T) {
	h := newHub(t, &fakeClock{t: time.Unix(1_700_000_000, 0)}, nil)
	_, info := h.Subscribe("", Filter{})
	if want := h.BootID() + "-0"; info.Cursor != want {
		t.Fatalf("cursor before any event = %q, want %q", info.Cursor, want)
	}
	// A message published while the subscriber is away is replayed from it.
	h.PublishMessage(msg("missed"))
	sub, info := h.Subscribe(info.Cursor, Filter{})
	if info.Replayed != 1 || info.Gap || info.Cursor != h.BootID()+"-1" {
		t.Fatalf("resumed info = %+v", info)
	}
	if it := drain(sub); len(it) != 1 || it[0].Event.MessageID != "missed" {
		t.Fatalf("replayed = %+v", it)
	}
}

func TestFilterAppliesToLiveAndReplay(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := newHub(t, clock, nil)
	h.PublishMessage(msg("a", "r1"))
	h.PublishMessage(msg("b", "r2"))
	sub, info := h.Subscribe(h.BootID()+"-0", Filter{Rules: []string{"r1"}})
	if info.Replayed != 1 {
		t.Fatalf("info = %+v", info)
	}
	h.PublishMessage(msg("c", "r2"))
	h.PublishMessage(msg("d", "r1", "r2"))
	h.PublishStatus(event.Status{Type: "status", State: "degraded"})
	var ids []string
	for _, it := range drain(sub) {
		if it.Event != nil {
			ids = append(ids, it.Event.MessageID)
		} else {
			ids = append(ids, "status")
		}
	}
	if strings.Join(ids, ",") != "a,d,status" {
		t.Fatalf("ids = %v", ids)
	}
}

func TestSlowSubscriberIsEvicted(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := newHub(t, clock, nil)
	slow, _ := h.Subscribe("", Filter{})
	fast, _ := h.Subscribe("", Filter{})
	for i := 0; i < 40; i++ {
		h.PublishMessage(msg(strings.Repeat("m", i+1)))
		drain(fast) // a healthy consumer keeps up
	}
	// The slow channel holds its 32 queued items and is then closed.
	n := 0
	for {
		it, ok := <-slow.C
		if !ok {
			break
		}
		n++
		if n > 32 {
			t.Fatalf("got more than 32 items (%+v)", it)
		}
	}
	if n != 32 {
		t.Fatalf("queued items before eviction = %d, want 32", n)
	}
	if h.SubscriberCount() != 1 {
		t.Fatalf("subscribers = %d, want 1 (fast)", h.SubscriberCount())
	}
	h.Unsubscribe(fast)
	if h.SubscriberCount() != 0 {
		t.Fatal("unsubscribe failed")
	}
	if _, ok := <-fast.C; ok {
		t.Fatal("unsubscribed channel must be closed")
	}
}

func TestReplayCapBelowQueueSize(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	h := New(Options{BufferSize: 100, MaxAge: time.Hour, QueueSize: 32, Now: clock.now})
	for i := 0; i < 60; i++ {
		h.PublishMessage(msg(strings.Repeat("z", i+1)))
	}
	sub, info := h.Subscribe(h.BootID()+"-0", Filter{})
	if info.Replayed != 16 || !info.Gap || h.SubscriberCount() != 1 {
		t.Fatalf("info = %+v subscribers=%d", info, h.SubscriberCount())
	}
	items := drain(sub)
	if len(items) != 16 || items[15].Seq != 60 {
		t.Fatalf("replayed %d items, last seq %d", len(items), items[len(items)-1].Seq)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestJSONLLog(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	var buf bytes.Buffer
	h := newHub(t, clock, &buf)
	h.PublishMessage(msg("m1"))
	h.PublishStatus(event.Status{Type: "status", State: "ok"})
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"messageId":"m1"`) || !strings.Contains(lines[1], `"state":"ok"`) {
		t.Fatalf("log = %q", buf.String())
	}
	h2 := New(Options{BufferSize: 8, MaxAge: time.Minute, QueueSize: 32, Now: clock.now, EventsLog: failingWriter{}})
	if !h2.PublishMessage(msg("m2")) {
		t.Fatal("log failure must not block publishing")
	}
}

func TestParseID(t *testing.T) {
	boot, seq, ok := ParseID("8f3c1a-42")
	if !ok || boot != "8f3c1a" || seq != 42 {
		t.Fatalf("got %q %d %v", boot, seq, ok)
	}
	if _, _, ok := ParseID("nodash"); ok {
		t.Fatal("accepted bad id")
	}
}
