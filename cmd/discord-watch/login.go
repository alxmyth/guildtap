package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"discord-watch/internal/browser"
)

func defaultProfileDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "discord-watch", "chrome-profile")
}

// loginSink discards every event. login observes nothing, but Run must still
// drain events or Chrome's command responses stall behind them.
type loginSink struct{}

func (loginSink) WebSocketCreated(*browser.Window, string, string)               {}
func (loginSink) WebSocketFrame(*browser.Window, string, int, []byte, time.Time) {}
func (loginSink) WebSocketFrameSent(*browser.Window, string, int, []byte)        {}
func (loginSink) WebSocketClosed(*browser.Window, string)                        {}
func (loginSink) Navigated(*browser.Window, string)                              {}
func (loginSink) RequestSent(*browser.Window, string)                            {}
func (loginSink) WindowLost(*browser.Window)                                     {}

// runLogin opens the dedicated profile so the user can log the Discord
// account in by hand. Nothing is automated here.
func runLogin(args []string) error {
	fs := flag.NewFlagSet("login", flag.ContinueOnError)
	profile := fs.String("profile", defaultProfileDir(), "Chrome profile directory")
	port := fs.Int("port", 9223, "Chrome remote debugging port")
	chromePath := fs.String("chrome", "", "Chrome binary (default: platform default)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	c, err := browser.Launch(ctx, browser.Options{ChromePath: *chromePath, ProfileDir: *profile, DebugPort: *port})
	if err != nil {
		return err
	}
	defer c.Close()
	go c.Run(ctx, loginSink{})
	if _, err := c.OpenWindow(ctx, "login", "https://discord.com/login"); err != nil {
		return err
	}
	fmt.Println("Log in to Discord in the Chrome window, then close Chrome or press Ctrl-C.")
	fmt.Println("Close this Chrome before running `spike` or `run`: they refuse a profile that is still open.")
	select {
	case <-c.Exited():
	case <-ctx.Done():
	}
	return nil
}
