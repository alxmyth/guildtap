package gateway

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// Dispatch is one op-0 gateway event.
type Dispatch struct {
	Type       string
	Seq        int64
	Data       []byte
	ReceivedAt time.Time
}

// Handler receives a Session's output. Calls come from the session's decode
// goroutine (OnDispatch, OnHeartbeatACK, stream decode errors) or from the
// caller's event goroutine (the rest); implementations must be safe for that.
type Handler interface {
	OnDispatch(d Dispatch)
	OnHeartbeatACK(at time.Time)
	OnFrame(at time.Time)
	OnSocketOpened(requestID string, comp Compression)
	OnSocketClosed(requestID string)
	// OnUnseenSocket fires once per request ID when frames arrive for a
	// socket whose creation was not observed; the caller should reload.
	OnUnseenSocket(requestID string)
	// OnUnsupportedSocket fires when a gateway socket uses an encoding or
	// compression this package cannot decode. Reloading would not help;
	// the caller should escalate to the user.
	OnUnsupportedSocket(requestID string, err error)
	OnDecodeError(requestID string, err error)
}

// Session tracks the gateway socket of one Discord window.
type Session struct {
	h Handler

	mu       sync.Mutex
	current  string
	stream   *Stream
	ignored  map[string]bool // non-gateway, unsupported, or superseded sockets
	reported map[string]bool // unseen sockets already reported
	// closed holds ignored sockets that closed since the last gateway socket
	// opened, so frames trailing their close stay ignored rather than unseen.
	// Reset on each gateway socket creation, which bounds it.
	closed map[string]bool
}

func NewSession(h Handler) *Session {
	return &Session{h: h, ignored: map[string]bool{}, reported: map[string]bool{}, closed: map[string]bool{}}
}

// SocketCreated handles Network.webSocketCreated.
func (s *Session) SocketCreated(requestID, url string) {
	comp, err := ParseSocketURL(url)
	if errors.Is(err, ErrNotGateway) {
		s.mu.Lock()
		s.ignored[requestID] = true
		s.mu.Unlock()
		return
	}
	if err != nil {
		s.mu.Lock()
		s.ignored[requestID] = true
		s.mu.Unlock()
		s.h.OnUnsupportedSocket(requestID, err)
		return
	}
	st, err := NewStream(comp)
	if err != nil {
		s.h.OnDecodeError(requestID, err)
		return
	}
	s.mu.Lock()
	old := s.stream
	if s.current != "" {
		// Discord opens the replacement socket before closing the old one
		// (op 7 reconnect); its trailing frames are expected, not unseen.
		s.ignored[s.current] = true
	}
	s.closed = map[string]bool{}
	s.current, s.stream = requestID, st
	s.mu.Unlock()
	if old != nil {
		old.Close()
	}
	go s.consume(requestID, st)
	s.h.OnSocketOpened(requestID, comp)
}

// Frame handles Network.webSocketFrameReceived.
func (s *Session) Frame(requestID string, opcode int, payload []byte, at time.Time) {
	s.mu.Lock()
	if s.ignored[requestID] || s.closed[requestID] {
		s.mu.Unlock()
		return
	}
	if requestID != s.current || s.stream == nil {
		first := !s.reported[requestID]
		s.reported[requestID] = true
		s.mu.Unlock()
		if first {
			s.h.OnUnseenSocket(requestID)
		}
		return
	}
	st := s.stream
	s.mu.Unlock()

	s.h.OnFrame(at)
	if opcode != 2 {
		s.dropStream(requestID, fmt.Errorf("gateway: unexpected text frame on compressed socket"))
		return
	}
	if err := st.Push(payload); err != nil {
		s.dropStream(requestID, err)
	}
}

// SocketClosed handles Network.webSocketClosed.
func (s *Session) SocketClosed(requestID string) {
	s.mu.Lock()
	delete(s.reported, requestID)
	if s.ignored[requestID] {
		delete(s.ignored, requestID)
		s.closed[requestID] = true
		s.mu.Unlock()
		return
	}
	if requestID != s.current {
		s.mu.Unlock()
		return
	}
	st := s.stream
	s.current, s.stream = "", nil
	s.mu.Unlock()
	if st != nil {
		st.Close()
	}
	s.h.OnSocketClosed(requestID)
}

// Close releases the current stream and forgets every socket.
func (s *Session) Close() {
	s.mu.Lock()
	st := s.stream
	s.current, s.stream = "", nil
	s.ignored = map[string]bool{}
	s.reported = map[string]bool{}
	s.closed = map[string]bool{}
	s.mu.Unlock()
	if st != nil {
		st.Close()
	}
}

func (s *Session) dropStream(requestID string, err error) {
	s.mu.Lock()
	var st *Stream
	// A replacement socket may have become current since the caller read
	// the stream; its stream must not be closed here.
	if s.current == requestID {
		st = s.stream
		s.current, s.stream = "", nil
	}
	s.mu.Unlock()
	if st != nil {
		st.Close()
	}
	s.h.OnDecodeError(requestID, err)
}

func (s *Session) consume(requestID string, st *Stream) {
	for p := range st.Payloads() {
		switch p.Op {
		case OpDispatch:
			var seq int64
			if p.Seq != nil {
				seq = *p.Seq
			}
			s.h.OnDispatch(Dispatch{Type: p.Type, Seq: seq, Data: p.Data, ReceivedAt: time.Now()})
		case OpHeartbeatACK:
			s.h.OnHeartbeatACK(time.Now())
		}
	}
	if err := st.Err(); err != nil {
		s.mu.Lock()
		stillCurrent := s.current == requestID
		if stillCurrent {
			s.current, s.stream = "", nil
		}
		s.mu.Unlock()
		if stillCurrent {
			s.h.OnDecodeError(requestID, err)
		}
	}
}
