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
// At most one decode goroutine calls the Handler at a time.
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

	mu      sync.Mutex
	current string
	stream  *Stream
	// consumeDone is closed when the consume goroutine of stream returns.
	consumeDone chan struct{}
	// consumers counts every consume goroutine, including ones whose stream
	// was already cleared by a decode error, so Close can wait for all.
	consumers sync.WaitGroup
	closed    bool // set by Close; the session ignores all later input

	ignored  map[string]bool // non-gateway, unsupported, superseded or failed sockets
	reported map[string]bool // unseen sockets already reported
	// closedIDs holds ignored sockets that closed since the last gateway
	// socket opened, so frames trailing their close stay ignored rather than
	// unseen. It is cleared on each gateway socket creation, which bounds its
	// growth to the sockets closed during one gateway session.
	closedIDs map[string]bool
}

func NewSession(h Handler) *Session {
	return &Session{h: h, ignored: map[string]bool{}, reported: map[string]bool{}, closedIDs: map[string]bool{}}
}

// SocketCreated handles Network.webSocketCreated.
func (s *Session) SocketCreated(requestID, url string) {
	comp, err := ParseSocketURL(url)
	if err != nil {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		s.ignored[requestID] = true
		s.mu.Unlock()
		if !errors.Is(err, ErrNotGateway) {
			s.h.OnUnsupportedSocket(requestID, err)
		}
		return
	}
	st, err := NewStream(comp)
	if err != nil {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		s.ignored[requestID] = true
		s.mu.Unlock()
		s.h.OnDecodeError(requestID, err)
		return
	}
	done := make(chan struct{})
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		st.Close()
		return
	}
	old, oldDone := s.stream, s.consumeDone
	if s.current != "" {
		// Discord opens the replacement socket before closing the old one
		// (op 7 reconnect); its trailing frames are expected, not unseen.
		s.ignored[s.current] = true
	}
	s.closedIDs = map[string]bool{}
	s.current, s.stream, s.consumeDone = requestID, st, done
	s.consumers.Add(1)
	s.mu.Unlock()
	// Stop the old consumer before the new one starts so the two never call
	// the Handler concurrently.
	stopStream(old, oldDone)
	go s.consume(requestID, st, done)
	s.h.OnSocketOpened(requestID, comp)
}

// Frame handles Network.webSocketFrameReceived.
func (s *Session) Frame(requestID string, opcode int, payload []byte, at time.Time) {
	s.mu.Lock()
	if s.closed || s.ignored[requestID] || s.closedIDs[requestID] {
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
		if s.dropStream(requestID) {
			s.h.OnDecodeError(requestID, fmt.Errorf("gateway: unexpected text frame on compressed socket"))
		}
		return
	}
	if err := st.Push(payload); err != nil {
		if s.dropStream(requestID) {
			s.h.OnDecodeError(requestID, err)
		}
	}
}

// SocketClosed handles Network.webSocketClosed.
func (s *Session) SocketClosed(requestID string) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	delete(s.reported, requestID)
	if s.ignored[requestID] {
		delete(s.ignored, requestID)
		s.closedIDs[requestID] = true
		s.mu.Unlock()
		return
	}
	if requestID != s.current {
		s.mu.Unlock()
		return
	}
	st, done := s.stream, s.consumeDone
	s.current, s.stream, s.consumeDone = "", nil, nil
	s.mu.Unlock()
	stopStream(st, done)
	s.h.OnSocketClosed(requestID)
}

// Close releases the current stream, waits for every decode goroutine to
// finish and forgets every socket. It is terminal: once Close returns the
// Handler is never called again and later input is ignored. Close must not
// be called from inside a Handler callback, since it waits for the
// goroutine making that call.
func (s *Session) Close() {
	s.mu.Lock()
	s.closed = true
	st, done := s.stream, s.consumeDone
	s.current, s.stream, s.consumeDone = "", nil, nil
	s.ignored = map[string]bool{}
	s.reported = map[string]bool{}
	s.closedIDs = map[string]bool{}
	s.mu.Unlock()
	stopStream(st, done)
	s.consumers.Wait()
}

// dropStream stops requestID's stream after a decode failure and marks the
// socket ignored so its trailing frames are dropped quietly. It reports
// whether it cleared the current stream; when it did not (another path
// already dropped it, or a replacement became current), the caller must not
// report the failure again.
func (s *Session) dropStream(requestID string) bool {
	s.mu.Lock()
	if s.current != requestID {
		s.mu.Unlock()
		return false
	}
	st, done := s.stream, s.consumeDone
	s.current, s.stream, s.consumeDone = "", nil, nil
	s.ignored[requestID] = true
	s.mu.Unlock()
	stopStream(st, done)
	return true
}

func stopStream(st *Stream, consumeDone chan struct{}) {
	if st == nil {
		return
	}
	st.Close()
	<-consumeDone
}

func (s *Session) isCurrent(requestID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current == requestID
}

func (s *Session) consume(requestID string, st *Stream, done chan struct{}) {
	defer s.consumers.Done()
	defer close(done)
	for p := range st.Payloads() {
		// Once the stream is replaced, dropped or closed, drain without
		// forwarding so the waiting caller is released promptly.
		if !s.isCurrent(requestID) {
			continue
		}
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
			// Nobody waits on done for a stream cleared here; consume is
			// returning anyway.
			s.current, s.stream, s.consumeDone = "", nil, nil
			s.ignored[requestID] = true
		}
		s.mu.Unlock()
		if stillCurrent {
			s.h.OnDecodeError(requestID, err)
		}
	}
}
