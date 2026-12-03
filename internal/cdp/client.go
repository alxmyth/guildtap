// Package cdp is a minimal Chrome DevTools Protocol client. It sends
// commands and delivers events; it enables no domains by itself, so callers
// control exactly what Chrome is asked to do.
package cdp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
)

// Event is a CDP notification. SessionID is empty for browser-level events.
type Event struct {
	SessionID string
	Method    string
	Params    json.RawMessage
}

// Error is a protocol error returned by Chrome for a command.
type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return fmt.Sprintf("cdp: %s (code %d)", e.Message, e.Code) }

type request struct {
	ID        int64  `json:"id"`
	SessionID string `json:"sessionId,omitempty"`
	Method    string `json:"method"`
	Params    any    `json:"params,omitempty"`
}

type incoming struct {
	ID        int64           `json:"id"`
	SessionID string          `json:"sessionId"`
	Method    string          `json:"method"`
	Params    json.RawMessage `json:"params"`
	Result    json.RawMessage `json:"result"`
	Error     *Error          `json:"error"`
}

// Client is one connection to Chrome's browser-level debugging endpoint.
// Events must be drained continuously by a goroutine that never blocks on
// Call, or responses stall behind undelivered events. Close is safe even
// when events are not drained.
type Client struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
	nextID  atomic.Int64

	mu      sync.Mutex
	pending map[int64]chan incoming
	err     error

	events    chan Event
	done      chan struct{}
	closeOnce sync.Once
	closed    chan struct{}
}

// BrowserWebSocketURL asks a debugging endpoint (http://127.0.0.1:port) for
// its browser WebSocket URL.
func BrowserWebSocketURL(ctx context.Context, debugBase string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, debugBase+"/json/version", nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("cdp: /json/version returned %s", resp.Status)
	}
	var v struct {
		URL string `json:"webSocketDebuggerUrl"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return "", fmt.Errorf("cdp: decode /json/version: %w", err)
	}
	if v.URL == "" {
		return "", errors.New("cdp: /json/version has no webSocketDebuggerUrl")
	}
	return v.URL, nil
}

// Dial connects to a browser WebSocket URL.
func Dial(ctx context.Context, wsURL string) (*Client, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("cdp: dial %s: %w", wsURL, err)
	}
	c := &Client{
		conn:    conn,
		pending: map[int64]chan incoming{},
		events:  make(chan Event, 4096),
		done:    make(chan struct{}),
		closed:  make(chan struct{}),
	}
	go c.readLoop()
	return c, nil
}

// Events delivers notifications in arrival order. It is closed when the
// connection ends; Err then reports why.
func (c *Client) Events() <-chan Event { return c.events }

// Err returns the error that ended the connection, or nil.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Call sends method with params (browser-scoped when sessionID is empty)
// and decodes the result into result when non-nil.
func (c *Client) Call(ctx context.Context, sessionID, method string, params, result any) error {
	id := c.nextID.Add(1)
	ch := make(chan incoming, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return c.err
	}
	c.pending[id] = ch
	c.mu.Unlock()

	c.writeMu.Lock()
	err := c.conn.WriteJSON(request{ID: id, SessionID: sessionID, Method: method, Params: params})
	c.writeMu.Unlock()
	if err != nil {
		c.forget(id)
		return fmt.Errorf("cdp: send %s: %w", method, err)
	}

	var (
		m  incoming
		ok bool
	)
	select {
	case m, ok = <-ch:
	case <-ctx.Done():
		c.forget(id)
		return ctx.Err()
	case <-c.closed:
		// A reply that arrived before the connection ended must win.
		select {
		case m, ok = <-ch:
		default:
		}
	}
	if !ok {
		// Either readLoop closed every pending channel or the connection
		// ended with no reply: the connection is gone.
		return c.Err()
	}
	if m.Error != nil {
		return m.Error
	}
	if result != nil && len(m.Result) > 0 {
		return json.Unmarshal(m.Result, result)
	}
	return nil
}

// Close ends the connection. It does not wait for Events to be drained.
func (c *Client) Close() error {
	c.closeOnce.Do(func() { close(c.done) })
	err := c.conn.Close()
	<-c.closed
	return err
}

func (c *Client) forget(id int64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

func (c *Client) readLoop() {
	defer close(c.closed)
	defer close(c.events)
	for {
		var m incoming
		if err := c.conn.ReadJSON(&m); err != nil {
			c.fail(err)
			return
		}
		if m.ID != 0 {
			c.mu.Lock()
			ch := c.pending[m.ID]
			delete(c.pending, m.ID)
			c.mu.Unlock()
			if ch != nil {
				ch <- m
			}
			continue
		}
		select {
		case c.events <- Event{SessionID: m.SessionID, Method: m.Method, Params: m.Params}:
		case <-c.done:
			// Close was called while the events buffer was full.
			c.fail(net.ErrClosed)
			return
		}
	}
}

// fail records why the connection ended and releases every pending Call.
func (c *Client) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = fmt.Errorf("cdp: connection closed: %w", err)
	for id, ch := range c.pending {
		close(ch)
		delete(c.pending, id)
	}
}
