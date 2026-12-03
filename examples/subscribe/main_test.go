package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const handshake = "event: status\ndata: {\"schema\":1,\"type\":\"status\",\"state\":\"ok\",\"bootId\":\"boot\",\"gap\":true,\"replayed\":1}\n\n"

type recordingWriter struct {
	mu      sync.Mutex
	data    bytes.Buffer
	written chan struct{}
}

func newRecordingWriter() *recordingWriter {
	return &recordingWriter{written: make(chan struct{}, 32)}
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.data.Write(p)
	w.mu.Unlock()
	select {
	case w.written <- struct{}{}:
	default:
	}
	return n, err
}

func (w *recordingWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.data.String()
}

func waitRecords(t *testing.T, w *recordingWriter, count int) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for strings.Count(w.String(), "\n") < count {
		select {
		case <-w.written:
		case <-timer.C:
			t.Fatalf("received fewer than %d metadata records", count)
		}
	}
}

func result(t *testing.T, done <-chan int) int {
	t.Helper()
	select {
	case code := <-done:
		return code
	case <-time.After(2 * time.Second):
		t.Fatal("example waited after cancellation or terminal stream failure")
		return -1
	}
}

func send(w http.ResponseWriter, data string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, data)
	w.(http.Flusher).Flush()
}

func TestSubscriptionMetadataAndRecoverySignals(t *testing.T) {
	const private = "PRIVATE-MESSAGE-NAME"
	const target = "https://example.invalid/page?first=PRIVATE-FIRST&second=PRIVATE-SECOND"
	payload, err := json.Marshal(map[string]any{
		"schema": 1, "type": "message", "id": "boot-1", "messageId": "111", "replayed": true,
		"guild":   map[string]string{"id": "222", "name": private},
		"channel": map[string]string{"id": "333", "name": private},
		"author":  map[string]string{"id": "444", "name": private},
		"content": private + " " + target, "contentText": private,
		"embeds":      []map[string]any{{"title": private, "url": target, "description": private}},
		"attachments": []map[string]string{{"filename": private, "url": target}},
		"links":       []string{target}, "matchedRules": []string{private},
	})
	if err != nil {
		t.Fatal(err)
	}
	message := "id: boot-1\nevent: message\ndata: " + string(payload) + "\n\n"
	status := "id: boot-2\nevent: status\ndata: {\"schema\":1,\"type\":\"status\",\"id\":\"boot-2\",\"state\":\"degraded\",\"previous\":\"ok\",\"reasons\":[{\"guildId\":\"222\",\"reason\":\"" + private + "\"}]}\n\n"
	query := make(chan string, 2)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query <- r.URL.Query().Get("rules")
		if requests.Add(1) == 1 {
			send(w, handshake+message+status+"event: overflow\ndata: {\"lastId\":\"boot-9\"}\n\n")
		} else {
			send(w, handshake)
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := newRecordingWriter()
	var stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{"-endpoint", srv.URL, "-rules", " ,first, ,second", "-buffer", "16"}, out, &stderr)
	}()
	waitRecords(t, out, 6)
	cancel()
	if code := result(t, done); code != 0 {
		t.Fatalf("exit code = %d; stderr = %s", code, &stderr)
	}
	if got := <-query; got != "first,second" {
		t.Fatalf("rule selection = %q", got)
	}
	output := out.String()
	for _, secret := range []string{private, target, "PRIVATE-FIRST", "PRIVATE-SECOND", "example.invalid", "https://"} {
		if strings.Contains(output+stderr.String(), secret) {
			t.Fatalf("output exposed private payload %q", secret)
		}
	}
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	for i, kind := range []string{"connection", "message", "status", "overflow", "disconnected", "connection"} {
		if records[i]["type"] != kind || records[i]["receivedAt"] == "" {
			t.Fatalf("record %d = %#v", i, records[i])
		}
	}
	if records[0]["gap"] != true || records[0]["replayed"] != float64(1) || records[0]["bootId"] != "boot" {
		t.Fatalf("connection metadata = %#v", records[0])
	}
	if records[1]["messageId"] != "111" || records[1]["replayed"] != true || records[1]["matchedRuleCount"] != float64(1) {
		t.Fatalf("message metadata = %#v", records[1])
	}
	if records[2]["state"] != "degraded" || records[2]["reasonCount"] != float64(1) || records[3]["lastId"] != "boot-9" {
		t.Fatalf("recovery metadata = %#v", records[2:4])
	}
}

func TestCancellationStopsWithoutClosingOutput(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(fmt.Sprintf("headers=%v", headers), func(t *testing.T) {
			entered := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if headers {
					send(w, handshake)
				}
				close(entered)
				<-r.Context().Done()
			}))
			defer srv.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan int, 1)
			var stdout, stderr bytes.Buffer
			go func() { done <- run(ctx, []string{"-endpoint", srv.URL}, &stdout, &stderr) }()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("subscription never connected")
			}
			cancel()
			if code := result(t, done); code != 0 || stderr.Len() != 0 {
				t.Fatalf("exit code = %d; stderr = %s", code, &stderr)
			}
		})
	}
}

func TestTerminalProtocolErrorStopsWithoutLeakingPayload(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		send(w, "event: status\ndata: PRIVATE-MALFORMED-PAYLOAD https://private.invalid/?secret=PRIVATE-QUERY\n\n")
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{"-endpoint", srv.URL + "/events?secret=PRIVATE-ENDPOINT"}, &stdout, &stderr)
	}()
	if code := result(t, done); code != 1 || requests.Load() != 1 {
		t.Fatalf("exit code = %d; requests = %d", code, requests.Load())
	}
	if got := stderr.String(); got != "{\"code\":\"protocol_error\",\"type\":\"error\"}\n" {
		t.Fatalf("diagnostic = %q", got)
	}
	if strings.Contains(stdout.String()+stderr.String(), "PRIVATE") || strings.Contains(stdout.String()+stderr.String(), "http") {
		t.Fatal("error path exposed payload or endpoint")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("private sink https://private.invalid/?token=PRIVATE")
}

func TestOutputFailureCancelsStreamAndClassifiesError(t *testing.T) {
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		send(w, handshake)
		<-r.Context().Done()
		close(canceled)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stderr bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-endpoint", srv.URL}, failingWriter{}, &stderr) }()
	if code := result(t, done); code != 1 || !strings.Contains(stderr.String(), "output_error") || strings.Contains(stderr.String(), "private") {
		t.Fatalf("exit code = %d; stderr = %s", code, &stderr)
	}
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("output failure left SDK request running")
	}
}

func TestInvalidArgumentsDoNotEchoValues(t *testing.T) {
	for _, args := range [][]string{
		{"-buffer", "https://private.invalid/?secret=PRIVATE"},
		{"-endpoint", "ftp://private.invalid/?secret=PRIVATE"},
		{"PRIVATE-POSITIONAL"},
		{"-rules", " , "},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(context.Background(), args, &stdout, &stderr); code != 1 {
			t.Fatalf("exit code = %d", code)
		}
		if stdout.Len() != 0 || strings.Contains(stderr.String(), "PRIVATE") || strings.Contains(stderr.String(), "private.invalid") {
			t.Fatalf("argument values exposed: stdout=%q stderr=%q", &stdout, &stderr)
		}
	}
}

func TestHelpDescribesFlags(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-endpoint", "https://private.invalid/", "-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit code = %d", code)
	}
	if !strings.Contains(stderr.String(), "comma-separated rule names") || strings.Contains(stderr.String(), "private.invalid") {
		t.Fatalf("help = %q", &stderr)
	}
}
