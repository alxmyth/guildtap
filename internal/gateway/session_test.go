package gateway

import (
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
