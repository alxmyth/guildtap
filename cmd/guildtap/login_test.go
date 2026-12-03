package main

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/alxmyth/guildtap/internal/browser"
	"github.com/alxmyth/guildtap/internal/config"
)

func TestDefaultProfileAgreesWithConfig(t *testing.T) {
	for _, roots := range [][]string{nil, {"discord-watch"}, {"guildtap", "discord-watch"}} {
		name := "fresh"
		if len(roots) != 0 {
			name = roots[0]
		}
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			for _, root := range roots {
				if err := os.MkdirAll(filepath.Join(home, ".local", "share", root), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(t.TempDir(), "guildtap.yaml")
			if err := os.WriteFile(path, []byte(validConfig), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			wantRoot := "guildtap"
			if len(roots) != 0 {
				wantRoot = "discord-watch"
			}
			want := filepath.Join(home, ".local", "share", wantRoot, "chrome-profile")
			if got := defaultProfileDir(); got != want || got != cfg.Browser.ProfileDir {
				t.Fatalf("login default=%q, config default=%q, want %q", got, cfg.Browser.ProfileDir, want)
			}
		})
	}
}

// login must open the Chrome that run later opens: with no flags, the shared
// browser flags give the profile and port that run reads from the config.
func TestBrowserFlagsDefaultToRunsBrowser(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path := filepath.Join(t.TempDir(), "guildtap.yaml")
	if err := os.WriteFile(path, []byte(validConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	options := browserFlags(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	got, err := options()
	want := browser.Options{ChromePath: cfg.Browser.ChromePath, ProfileDir: cfg.Browser.ProfileDir, DebugPort: cfg.Browser.DebugPort}
	if err != nil || got != want {
		t.Fatalf("defaults = %+v, %v; want run's %+v", got, err, want)
	}

	fs = flag.NewFlagSet("test", flag.ContinueOnError)
	options = browserFlags(fs)
	if err := fs.Parse([]string{"--profile", "/p", "--port", "9333", "--chrome", "/c"}); err != nil {
		t.Fatal(err)
	}
	got, err = options()
	want = browser.Options{ChromePath: "/c", ProfileDir: "/p", DebugPort: 9333}
	if err != nil || got != want {
		t.Fatalf("flags = %+v, %v; want %+v", got, err, want)
	}
}

func TestCommandsRefuseToStartWithoutAProfile(t *testing.T) {
	t.Setenv("HOME", "")
	// spike must fail before it creates its evidence file in the cwd.
	dir := t.TempDir()
	t.Chdir(dir)
	if got := defaultProfileDir(); got != "" {
		t.Fatalf("defaultProfileDir() = %q, want empty without a home directory", got)
	}
	if err := runLogin(nil); !errors.Is(err, errNoProfile) {
		t.Errorf("login: err = %v, want errNoProfile", err)
	}
	if err := runSpike([]string{"--window", "1000/2000"}); !errors.Is(err, errNoProfile) {
		t.Errorf("spike: err = %v, want errNoProfile", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("created %v in the working directory", entries)
	}
}
