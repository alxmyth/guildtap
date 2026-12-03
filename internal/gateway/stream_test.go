package gateway

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

var samplePayloads = []string{
	`{"op":10,"d":{"heartbeat_interval":41250}}`,
	`{"op":0,"s":1,"t":"READY","d":{"v":9,"guilds":[]}}`,
	`{"op":0,"s":2,"t":"MESSAGE_CREATE","d":{"id":"1","channel_id":"2","content":"hi"}}`,
	`{"op":11}`,
}

// bigPayload crosses the 4 KiB bufio boundary inside compress/zlib so the
// no-read-ahead test also covers multi-read messages.
var bigPayload = `{"op":0,"s":3,"t":"GUILD_CREATE","d":{"blob":"` + strings.Repeat("y", 9000) + `"}}`

// flusher is the common surface of zlib.Writer and zstd.Encoder we use to
// produce one WebSocket message per payload.
type flusher interface {
	io.Writer
	Flush() error
}

func compressMessages(t *testing.T, buf *bytes.Buffer, w flusher, payloads []string) [][]byte {
	t.Helper()
	var msgs [][]byte
	for _, p := range payloads {
		if _, err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		msgs = append(msgs, append([]byte(nil), buf.Bytes()...))
		buf.Reset()
	}
	return msgs
}

func zlibMessages(t *testing.T, payloads []string) [][]byte {
	var buf bytes.Buffer
	return compressMessages(t, &buf, zlib.NewWriter(&buf), payloads)
}

func zstdMessages(t *testing.T, payloads []string) [][]byte {
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	return compressMessages(t, &buf, enc, payloads)
}

// assertEachMessageDecodesBeforeNext is the no-read-ahead guarantee: the
// payload of message i must be readable before message i+1 is pushed.
func assertEachMessageDecodesBeforeNext(t *testing.T, comp Compression, payloads []string, msgs [][]byte) {
	t.Helper()
	s := NewStream(comp)
	defer s.Close()
	for i, m := range msgs {
		if err := s.Push(m); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
		select {
		case p, ok := <-s.Payloads():
			if !ok {
				t.Fatalf("stream closed after message %d: %v", i, s.Err())
			}
			want := wantOp(payloads[i])
			if p.Op != want {
				t.Fatalf("message %d: op = %d, want %d", i, p.Op, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("message %d was not decoded before the next message was pushed", i)
		}
	}
}

// wantOp reads the op from a sample payload; all samples start with {"op":N.
func wantOp(payload string) int {
	var p struct {
		Op int `json:"op"`
	}
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		panic(err)
	}
	return p.Op
}

func TestStreamZlibDeliversEachMessageBeforeNext(t *testing.T) {
	payloads := append(append([]string{}, samplePayloads...), bigPayload)
	assertEachMessageDecodesBeforeNext(t, CompressionZlib, payloads, zlibMessages(t, payloads))
}

func TestStreamZstdDeliversEachMessageBeforeNext(t *testing.T) {
	payloads := append(append([]string{}, samplePayloads...), bigPayload)
	assertEachMessageDecodesBeforeNext(t, CompressionZstd, payloads, zstdMessages(t, payloads))
}

func TestStreamCloseIsNotAnError(t *testing.T) {
	s := NewStream(CompressionZlib)
	if err := s.Push(zlibMessages(t, samplePayloads[:1])[0]); err != nil {
		t.Fatal(err)
	}
	<-s.Payloads()
	s.Close()
	if err := s.Err(); err != nil {
		t.Fatalf("Err after Close = %v, want nil", err)
	}
	if _, ok := <-s.Payloads(); ok {
		t.Fatal("Payloads must be closed after Close")
	}
}

func TestStreamCloseWithUndrainedPayloads(t *testing.T) {
	s := NewStream(CompressionZlib)
	payloads := make([]string, 300)
	for i := range payloads {
		payloads[i] = samplePayloads[3]
	}
	msgs := zlibMessages(t, payloads)
	// Push blocks once the decoder is stuck on a full Payloads buffer, so it
	// runs in its own goroutine; Close must unblock both it and the decoder.
	pushDone := make(chan struct{})
	go func() {
		defer close(pushDone)
		for _, m := range msgs {
			if s.Push(m) != nil {
				return
			}
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(s.Payloads()) < cap(s.out) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(s.Payloads()) < cap(s.out) {
		t.Fatalf("buffer did not fill: %d of %d", len(s.Payloads()), cap(s.out))
	}

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung with an undrained Payloads buffer")
	}
	select {
	case <-pushDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Push stayed blocked after Close")
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err after Close = %v, want nil", err)
	}
}

func TestStreamDecodesDispatchFields(t *testing.T) {
	s := NewStream(CompressionZlib)
	defer s.Close()
	msgs := zlibMessages(t, samplePayloads[:3])
	for _, m := range msgs {
		if err := s.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	<-s.Payloads() // HELLO
	<-s.Payloads() // READY
	p := <-s.Payloads()
	if p.Op != OpDispatch || p.Type != "MESSAGE_CREATE" || p.Seq == nil || *p.Seq != 2 {
		t.Fatalf("unexpected payload %+v", p)
	}
	if string(p.Data) != `{"id":"1","channel_id":"2","content":"hi"}` {
		t.Fatalf("data = %s", p.Data)
	}
}

func TestStreamReportsDecodeError(t *testing.T) {
	s := NewStream(CompressionZlib)
	defer s.Close()
	garbage := []byte("this is not zlib data at all, definitely not")
	// The first push may or may not fail depending on how far the reader
	// gets; the stream must be in an error state afterwards either way.
	_ = s.Push(garbage)
	deadline := time.Now().Add(2 * time.Second)
	for s.Err() == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s.Err() == nil {
		t.Fatal("expected a decode error")
	}
	if err := s.Push(garbage); err == nil {
		t.Fatal("push after error should fail")
	}
}

func TestStreamFinishedByPeerFailsLaterPush(t *testing.T) {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	if _, err := w.Write([]byte(samplePayloads[3])); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	s := NewStream(CompressionZlib)
	defer s.Close()
	if err := s.Push(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if p := <-s.Payloads(); p.Op != OpHeartbeatACK {
		t.Fatalf("op = %d, want 11", p.Op)
	}
	if _, ok := <-s.Payloads(); ok {
		t.Fatal("Payloads must close when the compressed stream ends")
	}
	if !errors.Is(s.Err(), io.ErrUnexpectedEOF) {
		t.Fatalf("Err = %v, want io.ErrUnexpectedEOF", s.Err())
	}
	next := zlibMessages(t, samplePayloads[3:])[0]
	pushed := make(chan error, 1)
	go func() { pushed <- s.Push(next) }()
	select {
	case err := <-pushed:
		if err == nil {
			t.Fatal("Push after the stream ended must fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Push blocked after the stream ended")
	}
}

// ParseSocketURL is the only compression check, so a value it never returns
// must still end the stream with an error rather than leave Push blocked on
// a pipe that nobody reads.
func TestStreamUnknownCompressionFailsAtOnce(t *testing.T) {
	s := NewStream(Compression("deflate"))
	defer s.Close()
	select {
	case _, ok := <-s.Payloads():
		if ok {
			t.Fatal("unknown compression produced a payload")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Payloads did not close for an unknown compression")
	}
	if err := s.Err(); err == nil || !strings.Contains(err.Error(), "unsupported compression") {
		t.Fatalf("Err = %v, want an unsupported compression error", err)
	}
	msg := zlibMessages(t, samplePayloads[:1])[0]
	pushed := make(chan error, 1)
	go func() { pushed <- s.Push(msg) }()
	select {
	case err := <-pushed:
		if err == nil {
			t.Fatal("Push to a failed stream must fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Push blocked on a stream with an unknown compression")
	}
}

func TestStreamLargePayloadSpanningReads(t *testing.T) {
	big := `{"op":0,"s":3,"t":"READY","d":{"blob":"` + string(bytes.Repeat([]byte("x"), 300_000)) + `"}}`
	msgs := zlibMessages(t, []string{big, samplePayloads[3]})
	s := NewStream(CompressionZlib)
	defer s.Close()
	for _, m := range msgs {
		if err := s.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	p := <-s.Payloads()
	if p.Type != "READY" || len(p.Data) < 300_000 {
		t.Fatalf("large payload not decoded intact: type=%q len=%d", p.Type, len(p.Data))
	}
	if p := <-s.Payloads(); p.Op != OpHeartbeatACK {
		t.Fatalf("op = %d, want 11", p.Op)
	}
}
