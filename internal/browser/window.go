package browser

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Window is one Chrome page, a tab or a window of its own, attached as a
// flat CDP session.
type Window struct {
	TargetID  string
	SessionID string
	Label     string // caller's identifier, e.g. the guild ID
	mainFrame string // the target ID at open, then each main-frame Page.frameNavigated
}

// OpenWindow creates a new top-level window at url. Only Network (with
// small buffers, since enabling it otherwise retains every response body,
// and maxPostDataSize 0 so login form bodies are never delivered) and Page
// are enabled.
//
// Run must already be consuming events: the CDP client stops delivering
// command responses once its event buffer fills, so opening windows without
// a running Run can stall.
func (c *Chrome) OpenWindow(ctx context.Context, label, url string) (*Window, error) {
	return c.open(ctx, label, url, true)
}

// OpenTab is OpenWindow as a tab of Chrome's last active window, the
// newest tab becoming the visible one. Chrome refuses a tab while it has no
// window (at launch, under --no-startup-window, and once the user has
// closed them all), so a refused tab is opened as a new window instead.
func (c *Chrome) OpenTab(ctx context.Context, label, url string) (*Window, error) {
	return c.open(ctx, label, url, false)
}

func (c *Chrome) open(ctx context.Context, label, url string, newWindow bool) (*Window, error) {
	var created struct {
		TargetID string `json:"targetId"`
	}
	err := c.client.Call(ctx, "", "Target.createTarget", map[string]any{"url": url, "newWindow": newWindow}, &created)
	if err != nil && !newWindow && ctx.Err() == nil {
		if retryErr := c.client.Call(ctx, "", "Target.createTarget", map[string]any{"url": url, "newWindow": true}, &created); retryErr != nil {
			err = fmt.Errorf("%w (as a tab: %v)", retryErr, err)
		} else {
			err = nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("browser: create target: %w", err)
	}
	// closeTarget is best effort: a window that could not be set up would
	// otherwise stay open in Chrome with nothing tracking it. It runs even
	// when ctx is already cancelled, since that is a common failure cause.
	closeTarget := func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = c.client.Call(cctx, "", "Target.closeTarget", map[string]any{"targetId": created.TargetID}, nil)
	}
	var attached struct {
		SessionID string `json:"sessionId"`
	}
	if err := c.client.Call(ctx, "", "Target.attachToTarget", map[string]any{"targetId": created.TargetID, "flatten": true}, &attached); err != nil {
		closeTarget()
		return nil, fmt.Errorf("browser: attach: %w", err)
	}
	// A page target's main frame ID equals its target ID, so history-API
	// navigations are recognised even before the first Page.frameNavigated.
	w := &Window{TargetID: created.TargetID, SessionID: attached.SessionID, Label: label, mainFrame: created.TargetID}
	c.mu.Lock()
	c.windows[w.SessionID] = w
	c.mu.Unlock()

	enable := func(method string, params map[string]any) error {
		if err := c.client.Call(ctx, w.SessionID, method, params, nil); err != nil {
			c.mu.Lock()
			delete(c.windows, w.SessionID)
			c.mu.Unlock()
			closeTarget()
			return fmt.Errorf("browser: %s: %w", method, err)
		}
		return nil
	}
	if err := enable("Network.enable", map[string]any{"maxTotalBufferSize": 1_000_000, "maxResourceBufferSize": 200_000, "maxPostDataSize": 0}); err != nil {
		return nil, err
	}
	if err := enable("Page.enable", nil); err != nil {
		return nil, err
	}
	return w, nil
}

// ErrPageLoad means Chrome answered a navigation but the page did not load
// (errorText, e.g. net::ERR_INTERNET_DISCONNECTED): Chrome itself is
// responsive.
var ErrPageLoad = errors.New("browser: page failed to load")

// Navigate loads url in the window. Chrome reports a blocked or failed
// navigation through errorText rather than a protocol error; Navigate
// returns that as ErrPageLoad.
func (c *Chrome) Navigate(ctx context.Context, w *Window, url string) error {
	var res struct {
		ErrorText string `json:"errorText"`
	}
	if err := c.client.Call(ctx, w.SessionID, "Page.navigate", map[string]any{"url": url}, &res); err != nil {
		return err
	}
	if res.ErrorText != "" {
		return fmt.Errorf("%w: %s: %s", ErrPageLoad, url, res.ErrorText)
	}
	return nil
}

// CloseWindow closes the window's page. Chrome then reports the window
// gone, and Run passes that to Sink.WindowLost as for a tab the user closed.
func (c *Chrome) CloseWindow(ctx context.Context, w *Window) error {
	return c.client.Call(ctx, "", "Target.closeTarget", map[string]any{"targetId": w.TargetID}, nil)
}

// Reload reloads the window's page, which opens a fresh gateway socket.
func (c *Chrome) Reload(ctx context.Context, w *Window) error {
	return c.client.Call(ctx, w.SessionID, "Page.reload", map[string]any{"ignoreCache": false}, nil)
}

// BringToFront raises the window so the user can act in it.
func (c *Chrome) BringToFront(ctx context.Context, w *Window) error {
	return c.client.Call(ctx, w.SessionID, "Page.bringToFront", nil, nil)
}

// Version returns Chrome's product string (e.g. "Chrome/131.0.6778.86")
// for evidence records.
func (c *Chrome) Version(ctx context.Context) (string, error) {
	var v struct {
		Product string `json:"product"`
	}
	err := c.client.Call(ctx, "", "Browser.getVersion", nil, &v)
	return v.Product, err
}
