package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/statepaths"
)

// defaultProfileDir is the --profile default of login and spike. It is empty
// when the home directory is unknown, and both commands then refuse to start
// with errNoProfile: falling back to a path relative to the working
// directory would silently create a second profile.
func defaultProfileDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return statepaths.CaptureProfile(home)
}

var errNoProfile = errors.New("no Chrome profile directory: pass --profile (the default needs a home directory)")

// browserFlags registers the capture Chrome flags that login and spike share,
// with the defaults run reads from the config. The returned function gives
// the parsed options, or errNoProfile when no profile is known.
func browserFlags(fs *flag.FlagSet) func() (browser.Options, error) {
	profile := fs.String("profile", defaultProfileDir(), "Chrome profile directory")
	port := fs.Int("port", config.DefaultDebugPort, "Chrome remote debugging port")
	chromePath := fs.String("chrome", "", "Chrome binary (default: platform default)")
	return func() (browser.Options, error) {
		if *profile == "" {
			return browser.Options{}, errNoProfile
		}
		return browser.Options{ChromePath: *chromePath, ProfileDir: *profile, DebugPort: *port}, nil
	}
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
	browserOptions := browserFlags(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	opts, err := browserOptions()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	c, err := browser.Launch(ctx, opts)
	if err != nil {
		return err
	}
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		err := c.Run(ctx, loginSink{})
		if err == nil || ctx.Err() != nil {
			return
		}
		// Run also ends with an error when Chrome exits, which is how a
		// login normally ends, and its socket can drop a moment before the
		// process is reaped. Only a loop that dies under a Chrome that
		// stays up is worth a message: the user would otherwise wait on a
		// dead window until Ctrl-C.
		select {
		case <-c.Exited():
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			fmt.Fprintln(os.Stderr, "browser event loop ended:", err)
		}
	}()
	// As in spike: stop routing events before quitting Chrome.
	defer func() {
		stop()
		<-runDone
		c.Close()
	}()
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
