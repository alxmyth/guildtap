package gateway

import (
	"errors"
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

// IdentifySpacing is the least time to leave between opening two windows: a
// user account gets one IDENTIFY per 5 s, and a burst causes reconnect storms.
const IdentifySpacing = 6 * time.Second

// Handler receives a Session's output. OnDispatch and OnHeartbeatACK come
// from the session's decode goroutine, OnDecodeError from it or from the
// goroutine delivering socket events, and the rest from the latter. The two
// may call at once, so implementations must be safe for that; decode
// goroutines never overlap each other.
type Handler interface {
	// OnDispatch delivers one gateway event, in order.
	OnDispatch(d Dispatch)
	// OnHeartbeatACK reports that Discord acknowledged a heartbeat.
	OnHeartbeatACK(at time.Time)
	// OnFrame reports that a frame arrived on the gateway socket, before it
	// is decoded.
	OnFrame(at time.Time)
	// OnSocketOpened reports a new gateway socket, which replaces any
	// earlier one.
	OnSocketOpened(requestID string, comp Compression)
	// OnSocketClosed reports that the current gateway socket closed.
	OnSocketClosed(requestID string)
	// OnUnseenSocket fires once per request ID when frames arrive for a
	// socket whose creation was not observed; the caller should reload.
	OnUnseenSocket(requestID string)
	// OnUnsupportedSocket fires when a gateway socket uses an encoding or
	// compression this package cannot decode. Reloading would not help;
	// the caller should escalate to the user.
	OnUnsupportedSocket(requestID string, err error)
	// OnDecodeError reports that a gateway socket's stream cannot be decoded
	// any further; the caller should reload.
	OnDecodeError(requestID string, err error)
}

// Session tracks the gateway socket of one Discord window.
type Session struct {
	h Handler

	mu      sync.Mutex
	current string
	stream  *Stream
	// consumeDone is closed when the newest consume goroutine returns. A
	// decode error clears stream but not this, so the next socket still
	// waits for the goroutine reporting the error.
	consumeDone chan struct{}
	// consumers counts every consume goroutine, including ones whose stream
	// was already cleared, so Close can wait for all.
	consumers sync.WaitGroup
	// inputs counts the SocketCreated, Frame and SocketClosed calls that got
	// past the closed check and may still call h. Add is called with mu
	// held, so none can start once Close has set closed.
	inputs sync.WaitGroup
	closed bool // set by Close; the session ignores all later input

	ignored  map[string]bool // non-gateway, unsupported, superseded or failed sockets
	reported map[string]bool // unseen sockets already reported
	// closedIDs holds ignored sockets that closed since the last gateway
	// socket opened, so frames trailing their close stay ignored rather than
	// unseen. It is cleared on each gateway socket creation, which bounds its
	// growth to the sockets closed during one gateway session.
	closedIDs map[string]bool
}

// NewSession returns a Session that reports to h.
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
		s.inputs.Add(1)
		defer s.inputs.Done()
		s.ignored[requestID] = true
		s.mu.Unlock()
		if !errors.Is(err, ErrNotGateway) {
			s.h.OnUnsupportedSocket(requestID, err)
		}
		return
	}
	st := NewStream(comp)
	done := make(chan struct{})
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		st.Close()
		return
	}
	s.inputs.Add(1)
	defer s.inputs.Done()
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
	s.inputs.Add(1)
	defer s.inputs.Done()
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
			s.h.OnDecodeError(requestID, errors.New("gateway: unexpected text frame on compressed socket"))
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
	s.inputs.Add(1)
	defer s.inputs.Done()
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

// Close releases the current stream, waits for every decode goroutine and
// every input call in flight to finish, and forgets every socket. It is
// terminal: once Close returns the Handler is never called again and later
// input is ignored. Close must not be called from inside a Handler callback,
// since it waits for the goroutine making that call.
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
	s.inputs.Wait()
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

// stopStream closes st, if any, and waits for the consume goroutine that
// closes consumeDone, if any.
func stopStream(st *Stream, consumeDone chan struct{}) {
	if st != nil {
		st.Close()
	}
	if consumeDone != nil {
		<-consumeDone
	}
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
			s.current, s.stream = "", nil
			s.ignored[requestID] = true
		}
		s.mu.Unlock()
		if stillCurrent {
			s.h.OnDecodeError(requestID, err)
		}
	}
}
