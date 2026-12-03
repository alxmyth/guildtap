package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alxmyth/guildtap/client"
	"github.com/alxmyth/guildtap/examples/open-url/internal/action"
)

func validActArgs() []string {
	return []string{"--guild", "111111111111111111", "--channel", "222222222222222222",
		"--author", "123", "--url", "https://example.com/"}
}

func TestActDefaultsToDryRun(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	o, err := parseActOptions(validActArgs())
	if err != nil {
		t.Fatal(err)
	}
	if o.execute || o.port != 9224 || o.queue != 16 {
		t.Fatalf("unexpected defaults: %+v", o)
	}
	if o.profile != filepath.Join(home, ".local", "share", "guildtap", "action-profile") {
		t.Fatalf("unexpected action profile: %s", o.profile)
	}
	o, err = parseActOptions(append(validActArgs(), "--execute"))
	if err != nil || !o.execute {
		t.Fatalf("explicit execution: %+v, %v", o, err)
	}
}

func TestActRejectsMissingBindingAndUnsafeOptions(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, name := range []string{"guild", "channel", "author", "url"} {
		t.Run(name, func(t *testing.T) {
			args := validActArgs()
			i := slices.Index(args, "--"+name)
			args = slices.Delete(args, i, i+2)
			if _, err := parseActOptions(args); err == nil {
				t.Fatal("missing binding accepted")
			}
		})
	}
	for _, flags := range [][]string{
		{"--events", "https://example.com/events"},
		{"--events", "http://user:password@127.0.0.1:7777/events"},
		{"--events", "http://127.0.0.1:7777/events#fragment"},
		{"--events", "file:///events"},
		{"--port", "9223"}, {"--port", "0"},
		{"--queue", "0"}, {"--queue", "257"},
		{"--max-age", "0s"}, {"--timeout", "-1s"}, {"--cooldown", "0s"},
		{"--profile", ""}, {"unexpected"},
		{"--rules", " , "}, {"--rules", " "}, {"--rules", ","},
	} {
		t.Run(strings.Join(flags, " "), func(t *testing.T) {
			if _, err := parseActOptions(append(validActArgs(), flags...)); err == nil {
				t.Fatal("unsafe or invalid option accepted")
			}
		})
	}
}

// A --profile written with a leading ~ expands against HOME before the
// separation check, so the capture profile spelled that way is refused too.
func TestActExpandsTildeProfile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for in, want := range map[string]string{"~": home, "~/action": filepath.Join(home, "action")} {
		o, err := parseActOptions(append(validActArgs(), "--profile", in))
		if err != nil || o.profile != want {
			t.Errorf("--profile %s: profile=%q, err=%v; want %q", in, o.profile, err, want)
		}
	}
	for _, root := range []string{"guildtap", "discord-watch"} {
		capture := "~/.local/share/" + root + "/chrome-profile"
		if _, err := parseActOptions(append(validActArgs(), "--profile", capture)); err == nil {
			t.Errorf("capture profile %q accepted as the action profile", capture)
		}
	}
}

func TestActKeepsLegacyProfileDefault(t *testing.T) {
	for _, roots := range [][]string{{"discord-watch"}, {"discord-watch", "guildtap"}} {
		t.Run(strings.Join(roots, "+"), func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			for _, root := range roots {
				if err := os.MkdirAll(filepath.Join(home, ".local", "share", root), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			o, err := parseActOptions(validActArgs())
			if err != nil {
				t.Fatal(err)
			}
			if want := filepath.Join(home, ".local", "share", "discord-watch", "action-profile"); o.profile != want {
				t.Fatalf("action profile=%q, want legacy path %q", o.profile, want)
			}
		})
	}
}

func TestActRejectsCaptureProfileAndAlias(t *testing.T) {
	// Check each root alone, and both together: selection of a default never
	// permits the action browser to use the other capture profile.
	for _, roots := range [][]string{{"guildtap"}, {"discord-watch"}, {"guildtap", "discord-watch"}} {
		t.Run(strings.Join(roots, "+"), func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			for _, root := range roots {
				capture := filepath.Join(home, ".local", "share", root, "chrome-profile")
				if err := os.MkdirAll(capture, 0o700); err != nil {
					t.Fatal(err)
				}
				alias := filepath.Join(home, root+"-alias")
				if err := os.Symlink(capture, alias); err != nil {
					t.Fatal(err)
				}
				for _, profile := range []string{capture, alias} {
					if _, err := parseActOptions(append(validActArgs(), "--profile", profile)); err == nil {
						t.Fatalf("capture profile %q accepted as the action profile", profile)
					}
				}
			}
			for _, root := range []string{"guildtap", "discord-watch"} {
				capture := filepath.Join(home, ".local", "share", root, "chrome-profile")
				if _, err := parseActOptions(append(validActArgs(), "--profile", capture)); err == nil {
					t.Fatalf("capture profile %q accepted as the action profile", capture)
				}
			}
		})
	}
}

func TestActorEndpointAndRules(t *testing.T) {
	for _, endpoint := range []string{"http://127.0.0.1:7777/events", "http://[::1]:7777/events", "http://localhost:7777/events"} {
		if err := validateActorEndpoint(endpoint); err != nil {
			t.Fatal(err)
		}
	}
	if got := splitRules("test-announcement, ,another"); !slices.Equal(got, []string{"test-announcement", "another"}) {
		t.Fatalf("rules: %v", got)
	}
}

func TestSSEMessageReachesOnlyApprovedLiveAction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: status\ndata: {\"schema\":1,\"type\":\"status\",\"state\":\"ok\",\"bootId\":\"test\",\"gap\":false,\"replayed\":1}\n\n")
		for n := range 4 {
			message := client.Message{Schema: 1, Type: "message", ID: fmt.Sprintf("test-%d", n+1),
				MessageID: fmt.Sprint(n + 1), CreatedAt: time.Now(),
				Guild: client.Ref{ID: "guild"}, Channel: client.Ref{ID: "channel"}, Author: client.Author{ID: "author"},
				Links: []string{"https://example.com/"}}
			if n == 0 {
				message.Replayed = true
			}
			if n == 1 {
				message.Links = []string{"https://other.example/"}
			}
			data, _ := json.Marshal(message)
			fmt.Fprintf(w, "id: %s\nevent: message\ndata: %s\n\n", message.ID, data)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer func() { cancel(); server.Close() }()
	stream, err := client.New(client.Options{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	acts, err := action.New(action.Options{GuildID: "guild", ChannelID: "channel", AuthorIDs: []string{"author"},
		URL: "https://example.com/", MaxAge: time.Minute, Cooldown: time.Minute, Timeout: time.Second, QueueSize: 8},
		func(_ context.Context, destination string) error {
			if destination != "https://example.com/" {
				return fmt.Errorf("wrong destination")
			}
			calls.Add(1)
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	frames := make(chan client.Event, 8)
	failed := make(chan error, 2)
	go func() { failed <- stream.Run(ctx, frames) }()
	go func() { failed <- acts.Run(ctx) }()
	accepted, rejected := 0, 0
	for messages := 0; messages < 4; {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case err := <-failed:
			t.Fatal(err)
		case event := <-frames:
			if event.Message == nil {
				continue
			}
			messages++
			r := acts.Submit(*event.Message, event.ReceivedAt)
			if r.Status == "accepted" {
				accepted++
			} else if r.Status == "rejected" {
				rejected++
			}
		}
	}
	completed := 0
	for range accepted {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case err := <-failed:
			t.Fatal(err)
		case result := <-acts.Results():
			if result.Status == "completed" {
				completed++
			} else if result.Status != "duplicate" {
				t.Fatalf("unexpected result: %+v", result)
			}
		}
	}
	if calls.Load() != 1 || completed != 1 || rejected != 2 {
		t.Fatalf("calls=%d completed=%d rejected=%d", calls.Load(), completed, rejected)
	}
}
