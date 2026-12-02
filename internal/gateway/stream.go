package gateway

import (
	"compress/zlib"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Gateway opcodes this package cares about.
const (
	OpDispatch     = 0
	OpHeartbeatACK = 11
)

// Payload is one decoded gateway message.
type Payload struct {
	Op   int             `json:"op"`
	Seq  *int64          `json:"s"`
	Type string          `json:"t"`
	Data json.RawMessage `json:"d"`
}

// Stream decodes one gateway connection's compressed messages. Discord uses
// a single compression context for the whole connection and flushes after
// every message, so a Stream is an io.Pipe feeding a streaming decompressor
// whose output is read by a json.Decoder, one payload per Decode.
//
// Push blocks until the decoder has consumed the message; if Payloads() is
// not drained, Push eventually blocks (backpressure by design).
type Stream struct {
	pw   *io.PipeWriter
	pr   *io.PipeReader
	out  chan Payload
	done chan struct{}
	// quit is closed by Close so a decoder blocked on a full out channel
	// (consumer stopped draining Payloads) can exit.
	quit      chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	err     error
	closing bool
}

// NewStream starts a decoder goroutine for the given compression.
func NewStream(comp Compression) (*Stream, error) {
	switch comp {
	case CompressionZlib, CompressionZstd:
	default:
		return nil, fmt.Errorf("gateway: unsupported compression %q", string(comp))
	}
	pr, pw := io.Pipe()
	s := &Stream{
		pr:   pr,
		pw:   pw,
		out:  make(chan Payload, 256),
		done: make(chan struct{}),
		quit: make(chan struct{}),
	}
	go s.run(comp)
	return s, nil
}

// Payloads yields decoded payloads in order. It is closed when the stream
// ends, after which Err reports why.
func (s *Stream) Payloads() <-chan Payload { return s.out }

// Push feeds one complete WebSocket message (binary frame payload).
func (s *Stream) Push(msg []byte) error {
	if err := s.Err(); err != nil {
		return err
	}
	_, err := s.pw.Write(msg)
	if err != nil {
		if e := s.Err(); e != nil {
			return e
		}
		return err
	}
	return nil
}

// Err returns the decode error that ended the stream, or nil.
func (s *Stream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close stops the decoder, even if Payloads is not being drained. Safe to
// call more than once. A Close is a normal end: it always returns nil and
// does not itself set Err, even though the decompressor sees a truncated
// stream. A decode error that happened before Close remains visible via Err.
func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		close(s.quit)
		s.pw.Close()
	})
	<-s.done
	return nil
}

func (s *Stream) run(comp Compression) {
	defer close(s.done)
	defer close(s.out)

	var (
		r   io.Reader
		err error
	)
	switch comp {
	case CompressionZlib:
		// zlib.NewReader blocks until the 2-byte header arrives with the
		// first message, which is why it is constructed here, not in NewStream.
		r, err = zlib.NewReader(s.pr)
	case CompressionZstd:
		var d *zstd.Decoder
		// Concurrency 1 makes the decoder synchronous: each block is decoded
		// and returned as soon as its bytes arrive, with no read-ahead.
		d, err = zstd.NewReader(s.pr, zstd.WithDecoderConcurrency(1))
		if err == nil {
			defer d.Close()
			r = d
		}
	}
	if err != nil {
		s.fail(fmt.Errorf("gateway: init %s decoder: %w", comp, err))
		return
	}

	dec := json.NewDecoder(r)
	for {
		var p Payload
		if err := dec.Decode(&p); err != nil {
			if errors.Is(err, io.EOF) {
				// The compressed stream finished on its own. Only Close may end
				// a stream quietly: otherwise the pipe reader would stay open
				// with nobody reading it, and the next Push would block forever.
				err = io.ErrUnexpectedEOF
			}
			s.fail(fmt.Errorf("gateway: decode %s stream: %w", comp, err))
			return
		}
		select {
		case s.out <- p:
		case <-s.quit:
			return
		}
	}
}

func (s *Stream) fail(err error) {
	s.mu.Lock()
	if s.closing {
		// Truncation caused by our own Close is not a decode error.
		s.mu.Unlock()
		return
	}
	s.err = err
	s.mu.Unlock()
	// Unblock any pending Push with the real error.
	s.pr.CloseWithError(err)
}
