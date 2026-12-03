package gateway

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

type recHandler struct {
	mu          sync.Mutex
	dispatches  []Dispatch
	acks        int
	frames      int
	opened      []string
	closed      []string
	unseen      []string
	unsupported []string
	errors      []error
}

func (h *recHandler) OnDispatch(d Dispatch) {
	h.mu.Lock()
	h.dispatches = append(h.dispatches, d)
	h.mu.Unlock()
}
func (h *recHandler) OnHeartbeatACK(time.Time) { h.mu.Lock(); h.acks++; h.mu.Unlock() }
func (h *recHandler) OnFrame(time.Time)        { h.mu.Lock(); h.frames++; h.mu.Unlock() }
func (h *recHandler) OnSocketOpened(id string, _ Compression) {
	h.mu.Lock()
	h.opened = append(h.opened, id)
	h.mu.Unlock()
}
func (h *recHandler) OnSocketClosed(id string) {
	h.mu.Lock()
	h.closed = append(h.closed, id)
	h.mu.Unlock()
}
func (h *recHandler) OnUnseenSocket(id string) {
	h.mu.Lock()
	h.unseen = append(h.unseen, id)
	h.mu.Unlock()
}
func (h *recHandler) OnUnsupportedSocket(id string, _ error) {
	h.mu.Lock()
	h.unsupported = append(h.unsupported, id)
	h.mu.Unlock()
}
func (h *recHandler) OnDecodeError(_ string, err error) {
	h.mu.Lock()
	h.errors = append(h.errors, err)
	h.mu.Unlock()
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

const gatewayURL = "wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream"

func TestSessionDecodesGatewayFrames(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	for _, m := range zlibMessages(t, samplePayloads) {
		s.Frame("r1", 2, m, time.Now())
	}
	waitFor(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.dispatches) == 2 && h.acks == 1 })
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.dispatches[1].Type != "MESSAGE_CREATE" || h.dispatches[1].Seq != 2 || h.dispatches[1].ReceivedAt.IsZero() {
		t.Fatalf("dispatch = %+v", h.dispatches[1])
	}
	if h.frames != 4 || len(h.opened) != 1 {
		t.Fatalf("frames=%d opened=%v", h.frames, h.opened)
	}
}

func TestSessionIgnoresNonGatewaySockets(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("voice", "wss://us-east1.discord.media/?v=8")
	s.Frame("voice", 2, []byte{1, 2, 3}, time.Now())
	s.SocketClosed("voice")
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.opened)+len(h.unseen)+len(h.errors)+h.frames != 0 {
		t.Fatalf("non-gateway socket leaked into handler: %+v", h)
	}
}

func TestSessionReportsUnseenSocketOnce(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.Frame("r-old", 2, []byte{0x78, 0x9c}, time.Now())
	s.Frame("r-old", 2, []byte{0x78, 0x9c}, time.Now())
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.unseen) != 1 || h.unseen[0] != "r-old" {
		t.Fatalf("unseen = %v", h.unseen)
	}
}

func TestSessionReportsDecodeError(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	s.Frame("r1", 2, []byte("garbage garbage garbage garbage garbage"), time.Now())
	waitFor(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.errors) >= 1 })
	// Trailing frames from the failed socket are dropped quietly: no second
	// decode error and no unseen-socket report.
	s.Frame("r1", 2, []byte("more garbage"), time.Now())
	s.SocketClosed("r1")
	s.Frame("r1", 2, []byte("late garbage"), time.Now())
	s.Close()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.errors) != 1 || len(h.unseen) != 0 || len(h.closed) != 0 {
		t.Fatalf("errors=%v unseen=%v closed=%v", h.errors, h.unseen, h.closed)
	}
}

// slowHandler makes each OnDispatch take a while so payloads pile up in the
// stream's buffer.
type slowHandler struct{ recHandler }

func (h *slowHandler) OnDispatch(d Dispatch) {
	time.Sleep(20 * time.Millisecond)
	h.recHandler.OnDispatch(d)
}

func dispatchPayloads(typ string, n int) []string {
	var ps []string
	for i := 1; i <= n; i++ {
		ps = append(ps, fmt.Sprintf(`{"op":0,"s":%d,"t":%q,"d":{}}`, i, typ))
	}
	return ps
}

func (h *recHandler) dispatchCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.dispatches)
}

func TestSessionNoDispatchAfterClose(t *testing.T) {
	h := &slowHandler{}
	s := NewSession(h)
	s.SocketCreated("r1", gatewayURL)
	const n = 20
	for _, m := range zlibMessages(t, dispatchPayloads("R1", n)) {
		s.Frame("r1", 2, m, time.Now())
	}
	waitFor(t, func() bool { return h.dispatchCount() >= 1 })
	s.Close()
	atClose := h.dispatchCount()
	time.Sleep(100 * time.Millisecond)
	if got := h.dispatchCount(); got != atClose || got == n {
		t.Fatalf("dispatches at Close=%d, later=%d (of %d)", atClose, got, n)
	}
	// Input after Close never reaches the Handler.
	s.SocketCreated("r2", gatewayURL)
	s.Frame("r3", 2, []byte{0x78, 0x9c}, time.Now())
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.opened) != 1 || len(h.unseen) != 0 {
		t.Fatalf("opened=%v unseen=%v", h.opened, h.unseen)
	}
}

func TestSessionReplacedStreamNotForwarded(t *testing.T) {
	h := &slowHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	const n = 20
	for _, m := range zlibMessages(t, dispatchPayloads("R1", n)) {
		s.Frame("r1", 2, m, time.Now())
	}
	waitFor(t, func() bool { return h.dispatchCount() >= 1 })
	s.SocketCreated("r2", gatewayURL)
	for _, m := range zlibMessages(t, dispatchPayloads("R2", 2)) {
		s.Frame("r2", 2, m, time.Now())
	}
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.dispatches) > 0 && h.dispatches[len(h.dispatches)-1].Type == "R2" && h.dispatches[len(h.dispatches)-1].Seq == 2
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	r1, sawR2 := 0, false
	for _, d := range h.dispatches {
		switch d.Type {
		case "R1":
			if sawR2 {
				t.Fatalf("r1 dispatch after r2's: %+v", h.dispatches)
			}
			r1++
		case "R2":
			sawR2 = true
		}
	}
	if r1 == n {
		t.Fatalf("all %d buffered r1 payloads were forwarded after replacement", n)
	}
}

func TestSessionNewSocketReplacesOld(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	s.SocketClosed("r1")
	s.SocketCreated("r2", gatewayURL)
	for _, m := range zlibMessages(t, samplePayloads[:2]) {
		s.Frame("r2", 2, m, time.Now())
	}
	waitFor(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.dispatches) == 1 })
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.closed) != 1 || len(h.opened) != 2 {
		t.Fatalf("closed=%v opened=%v", h.closed, h.opened)
	}
}

// Discord reconnects (op 7) open the new socket before the old one closes;
// the old socket's trailing frames must not look like an unseen socket.
func TestSessionLateFramesFromReplacedSocketIgnored(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	s.SocketCreated("r2", gatewayURL)
	s.Frame("r1", 2, []byte{0x78, 0x9c}, time.Now())
	s.SocketClosed("r1")
	s.Frame("r1", 2, []byte{0x78, 0x9c}, time.Now())
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.unseen) != 0 || len(h.errors) != 0 || len(h.closed) != 0 {
		t.Fatalf("replaced socket leaked: unseen=%v errors=%v closed=%v", h.unseen, h.errors, h.closed)
	}
}

func TestSessionUnsupportedGatewaySocket(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", "wss://gateway.discord.gg/?encoding=etf&v=9&compress=zlib-stream")
	s.Frame("r1", 2, []byte{0x78, 0x9c}, time.Now())
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.unsupported) != 1 || len(h.errors) != 0 || len(h.unseen) != 0 || h.frames != 0 {
		t.Fatalf("unsupported=%v errors=%v unseen=%v frames=%d", h.unsupported, h.errors, h.unseen, h.frames)
	}
}

// A third-party socket whose URL does not parse is ignored like any other
// non-gateway socket; a gateway socket whose URL does not parse is still
// reported, so its guild never goes unwatched without a word.
func TestSessionUnparsableSocketURL(t *testing.T) {
	h := &recHandler{}
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", "wss://example.com/%zz")
	s.Frame("r1", 2, []byte{0x78, 0x9c}, time.Now())
	s.SocketCreated("r2", "wss://gateway.discord.gg/%zz?encoding=json&v=9&compress=zlib-stream")
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Equal(h.unsupported, []string{"r2"}) || len(h.errors) != 0 || len(h.unseen) != 0 || h.frames != 0 {
		t.Fatalf("unsupported=%v errors=%v unseen=%v frames=%d; want only the gateway socket reported", h.unsupported, h.errors, h.unseen, h.frames)
	}
}

// gatedHandler blocks OnFrame and OnDecodeError until release is closed.
type gatedHandler struct {
	recHandler
	entered chan struct{} // receives once per blocked call
	release chan struct{}
}

func newGatedHandler() *gatedHandler {
	return &gatedHandler{entered: make(chan struct{}, 8), release: make(chan struct{})}
}

func (h *gatedHandler) OnFrame(at time.Time) {
	h.entered <- struct{}{}
	<-h.release
	h.recHandler.OnFrame(at)
}

func (h *gatedHandler) OnDecodeError(id string, err error) {
	h.entered <- struct{}{}
	<-h.release
	h.recHandler.OnDecodeError(id, err)
}

// blocksUntilReleased runs f and fails if it returns before h is released.
func blocksUntilReleased(t *testing.T, h *gatedHandler, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		f()
		close(done)
	}()
	select {
	case <-done:
		t.Errorf("%s returned while a Handler call was in flight", what)
	case <-time.After(100 * time.Millisecond):
	}
	close(h.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// Close may run on another goroutine than the socket events: it must wait
// for an event already being handled, whose callback would otherwise come
// after Close returned.
func TestSessionCloseWaitsForInputInFlight(t *testing.T) {
	h := newGatedHandler()
	s := NewSession(h)
	s.SocketCreated("r1", gatewayURL)
	input := make(chan struct{})
	go func() {
		defer close(input)
		s.Frame("r1", 1, []byte("text"), time.Now())
	}()
	<-h.entered
	blocksUntilReleased(t, h, "Close", s.Close)
	<-input
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.frames != 1 || len(h.errors) != 0 {
		t.Errorf("frames=%d errors=%v; want the one frame and no error after Close", h.frames, h.errors)
	}
}

// A socket that replaces one whose stream failed must not start decoding
// while the failure is still being reported.
func TestSessionNewSocketWaitsForDecodeError(t *testing.T) {
	h := newGatedHandler()
	s := NewSession(h)
	defer s.Close()
	s.SocketCreated("r1", gatewayURL)
	s.mu.Lock()
	st := s.stream
	s.mu.Unlock()
	// Pushed straight to the stream, so only the decode goroutine can
	// report the failure.
	_ = st.Push([]byte("not a zlib stream"))
	<-h.entered
	blocksUntilReleased(t, h, "SocketCreated", func() { s.SocketCreated("r2", gatewayURL) })
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.errors) != 1 || !slices.Equal(h.opened, []string{"r1", "r2"}) {
		t.Errorf("errors=%v opened=%v", h.errors, h.opened)
	}
}
