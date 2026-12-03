package browser

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	"github.com/alxmyth/guildtap/internal/cdp"
)

// Sink receives the page events the watcher needs. Methods are called from
// the Run goroutine in arrival order and must not call back into Chrome.
type Sink interface {
	WebSocketCreated(w *Window, requestID, url string)
	// WebSocketFrame delivers one complete received message. Binary frames
	// (opcode 2) are base64-decoded; text frames are passed as-is.
	WebSocketFrame(w *Window, requestID string, opcode int, payload []byte, at time.Time)
	// WebSocketFrameSent delivers one complete client→server message. The
	// IDENTIFY payload carries the account token: implementations may read
	// the opcode and type, never log or retain the body.
	WebSocketFrameSent(w *Window, requestID string, opcode int, payload []byte)
	WebSocketClosed(w *Window, requestID string)
	// Navigated reports main-frame navigations, including history-API
	// navigations the Discord SPA uses for /login and /verify.
	Navigated(w *Window, url string)
	// RequestSent reports the URL of every request; headers are never read.
	// URLs may carry tokens in their query string: never log them.
	RequestSent(w *Window, url string)
	// WindowLost reports that the page was discarded (Memory Saver), crashed
	// or closed. The window is already unregistered; reopen it. A crashed
	// window is also closed (best effort) so no dead "Aw, Snap" page lingers.
	WindowLost(w *Window)
}

// NopSink discards every event. Embed it to handle only some events; pass it
// as is when nothing is observed, since Run must still drain events or
// Chrome's command responses stall behind them.
type NopSink struct{}

func (NopSink) WebSocketCreated(*Window, string, string)               {}
func (NopSink) WebSocketFrame(*Window, string, int, []byte, time.Time) {}
func (NopSink) WebSocketFrameSent(*Window, string, int, []byte)        {}
func (NopSink) WebSocketClosed(*Window, string)                        {}
func (NopSink) Navigated(*Window, string)                              {}
func (NopSink) RequestSent(*Window, string)                            {}
func (NopSink) WindowLost(*Window)                                     {}

// Run routes CDP events to sink until ctx ends or the connection drops. It
// must be running before any window is opened: the CDP client stops
// delivering command responses once its event buffer fills.
func (c *Chrome) Run(ctx context.Context, sink Sink) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-c.client.Events():
			if !ok {
				return c.client.Err()
			}
			c.route(ev, sink)
		}
	}
}

// wsFrame is the shape of webSocketFrameReceived and webSocketFrameSent.
type wsFrame struct {
	RequestID string `json:"requestId"`
	Response  struct {
		Opcode      int    `json:"opcode"`
		PayloadData string `json:"payloadData"`
	} `json:"response"`
}

func (f *wsFrame) payload() ([]byte, bool) {
	if f.Response.Opcode != 2 {
		return []byte(f.Response.PayloadData), true
	}
	b, err := base64.StdEncoding.DecodeString(f.Response.PayloadData)
	return b, err == nil
}

func (c *Chrome) route(ev cdp.Event, sink Sink) {
	if ev.SessionID == "" {
		c.routeBrowser(ev, sink)
		return
	}
	c.mu.Lock()
	w := c.windows[ev.SessionID]
	c.mu.Unlock()
	if w == nil {
		return
	}
	switch ev.Method {
	case "Network.webSocketCreated":
		var p struct {
			RequestID string `json:"requestId"`
			URL       string `json:"url"`
		}
		if json.Unmarshal(ev.Params, &p) == nil {
			sink.WebSocketCreated(w, p.RequestID, p.URL)
		}
	case "Network.webSocketFrameReceived":
		var f wsFrame
		if json.Unmarshal(ev.Params, &f) != nil {
			return
		}
		if payload, ok := f.payload(); ok {
			sink.WebSocketFrame(w, f.RequestID, f.Response.Opcode, payload, time.Now())
		}
	case "Network.webSocketFrameSent":
		var f wsFrame
		if json.Unmarshal(ev.Params, &f) != nil {
			return
		}
		if payload, ok := f.payload(); ok {
			sink.WebSocketFrameSent(w, f.RequestID, f.Response.Opcode, payload)
		}
	case "Network.webSocketClosed":
		var p struct {
			RequestID string `json:"requestId"`
		}
		if json.Unmarshal(ev.Params, &p) == nil {
			sink.WebSocketClosed(w, p.RequestID)
		}
	case "Page.frameNavigated":
		var p struct {
			Frame struct {
				ID       string `json:"id"`
				ParentID string `json:"parentId"`
				URL      string `json:"url"`
			} `json:"frame"`
		}
		if json.Unmarshal(ev.Params, &p) == nil && p.Frame.ParentID == "" {
			c.mu.Lock()
			w.mainFrame = p.Frame.ID
			c.mu.Unlock()
			sink.Navigated(w, p.Frame.URL)
		}
	case "Page.navigatedWithinDocument":
		var p struct {
			FrameID string `json:"frameId"`
			URL     string `json:"url"`
		}
		c.mu.Lock()
		main := w.mainFrame
		c.mu.Unlock()
		if json.Unmarshal(ev.Params, &p) == nil && p.FrameID == main {
			sink.Navigated(w, p.URL)
		}
	case "Network.requestWillBeSent":
		var p struct {
			Request struct {
				URL string `json:"url"`
			} `json:"request"`
		}
		if json.Unmarshal(ev.Params, &p) == nil {
			sink.RequestSent(w, p.Request.URL)
		}
	}
}

// routeBrowser handles browser-level events: a window being discarded,
// crashed or closed. The window is unregistered before the sink hears of it,
// so a crash followed by a detach reports once.
func (c *Chrome) routeBrowser(ev cdp.Event, sink Sink) {
	var p struct {
		SessionID string `json:"sessionId"`
		TargetID  string `json:"targetId"`
	}
	if json.Unmarshal(ev.Params, &p) != nil {
		return
	}
	switch ev.Method {
	case "Target.detachedFromTarget", "Target.targetCrashed", "Target.targetDestroyed":
	default:
		return
	}
	c.mu.Lock()
	var lost *Window
	for sid, w := range c.windows {
		if sid == p.SessionID || w.TargetID == p.TargetID {
			lost = w
			delete(c.windows, sid)
			break
		}
	}
	c.mu.Unlock()
	if lost == nil {
		return
	}
	sink.WindowLost(lost)
	if ev.Method == "Target.targetCrashed" {
		// In a goroutine: route runs on the Run goroutine, which must keep
		// draining events for the response to arrive.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = c.client.Call(ctx, "", "Target.closeTarget", map[string]any{"targetId": lost.TargetID}, nil)
		}()
	}
}
