package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const minimal = `
watch:
  - guildId: "111"
    channelIds: ["222"]
rules:
  - name: release-alerts
    pattern: '(?i)deploy finished'
`

func write(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "cfg.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadDefaults(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfg, err := Load(write(t, minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.API.Listen != "127.0.0.1:7777" || cfg.API.ReplayBufferSize != 200 || cfg.API.ReplayMaxAge != 60*time.Second {
		t.Errorf("api defaults: %+v", cfg.API)
	}
	if cfg.Browser.DebugPort != 9223 || cfg.Browser.ProfileDir != filepath.Join(home, ".local", "share", "guildtap", "chrome-profile") {
		t.Errorf("browser defaults: %+v", cfg.Browser)
	}
	if cfg.Log.EventsFile != filepath.Join(home, ".local", "share", "guildtap", "events.jsonl") {
		t.Errorf("log default: %+v", cfg.Log)
	}
	if !cfg.Watched("222") || cfg.Watched("999") {
		t.Error("Watched() wrong")
	}
	if cfg.GuildOf("222") != "111" {
		t.Error("GuildOf() wrong")
	}
}

func TestLoadKeepsLegacyStateDefaults(t *testing.T) {
	for _, tc := range []struct {
		name string
		both bool
	}{{"legacy", false}, {"both roots", true}} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			legacy := filepath.Join(home, ".local", "share", "discord-watch")
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			if tc.both {
				if err := os.MkdirAll(filepath.Join(home, ".local", "share", "guildtap"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := Load(write(t, minimal))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Browser.ProfileDir != filepath.Join(legacy, "chrome-profile") || cfg.Log.EventsFile != filepath.Join(legacy, "events.jsonl") {
				t.Fatalf("legacy defaults changed: browser=%+v log=%+v", cfg.Browser, cfg.Log)
			}
		})
	}
}

func TestLoadPreservesExplicitLegacyPaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	// The legacy root is absent, so defaults would use guildtap. Explicit
	// settings still keep their original locations and normal ~/ expansion.
	legacy := filepath.Join(home, ".local", "share", "discord-watch")
	cfg, err := Load(write(t, minimal+"browser: {profileDir: ~/.local/share/discord-watch/chrome-profile}\nlog: {eventsFile: ~/.local/share/discord-watch/events.jsonl}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Browser.ProfileDir != filepath.Join(legacy, "chrome-profile") || cfg.Log.EventsFile != filepath.Join(legacy, "events.jsonl") {
		t.Fatalf("explicit paths changed: browser=%+v log=%+v", cfg.Browser, cfg.Log)
	}
}

func TestLoadExpandsBareTilde(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	cfg, err := Load(write(t, minimal+"browser: {profileDir: \"~\"}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Browser.ProfileDir != home {
		t.Errorf("profileDir = %q, want %q", cfg.Browser.ProfileDir, home)
	}
}

func TestLoadAcceptsLoopbackListens(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, listen := range []string{"localhost:7777", "[::1]:7777"} {
		t.Run(listen, func(t *testing.T) {
			cfg, err := Load(write(t, minimal+"api: {listen: \""+listen+"\"}\n"))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.API.Listen != listen {
				t.Errorf("listen = %q", cfg.API.Listen)
			}
		})
	}
}

func TestLoadRejects(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cases := []struct{ name, body, want string }{
		{"empty file", ``, "config: empty file"},
		{"empty watch", `watch: []`, "at least one guild"},
		{"too many guilds", `watch:
  - {guildId: "1", channelIds: ["16"]}
  - {guildId: "2", channelIds: ["17"]}
  - {guildId: "3", channelIds: ["18"]}
  - {guildId: "4", channelIds: ["19"]}
  - {guildId: "5", channelIds: ["10"]}`, "at most 4"},
		{"guild without channels", `watch: [{guildId: "1", channelIds: []}]`, "watch[0].channelIds"},
		{"duplicate channel", `watch:
  - {guildId: "1", channelIds: ["16"]}
  - {guildId: "2", channelIds: ["16"]}`, "watch[1].channelIds"},
		{"duplicate rule name", minimal + `  - name: release-alerts
    pattern: x`, "rules[1].name"},
		{"bad rule name", minimal + `  - name: "Bad Name"
    pattern: x`, "rules[1].name"},
		{"rule without criteria", minimal + `  - name: empty
`, "rules[1]"},
		{"rule channel not watched", minimal + `  - name: other
    channelIds: ["999"]
    pattern: x`, "rules[1].channelIds"},
		{"guild name", `watch: [{guildId: "My Server", channelIds: ["2"]}]`, "watch[0].guildId"},
		{"direct messages", `watch: [{guildId: "@me", channelIds: ["2"]}]`, "watch[0].guildId"},
		{"channel URL", `watch: [{guildId: "1", channelIds: ["https://discord.com/channels/1/2"]}]`, "watch[0].channelIds"},
		{"empty channel", `watch: [{guildId: "1", channelIds: [""]}]`, "watch[0].channelIds"},
		{"author name", minimal + `  - name: other
    authorIds: ["bot"]`, "rules[1].authorIds"},
		{"role name", minimal + `  - name: other
    roleIds: ["@everyone"]`, "rules[1].roleIds"},
		{"bad regex", minimal + `  - name: bad-re
    pattern: "("`, "rules[1].pattern"},
		{"port clash", minimal + `api: {listen: "127.0.0.1:9223"}
browser: {debugPort: 9223}`, "debugPort"},
		{"non-loopback", minimal + `api: {listen: "0.0.0.0:7777"}`, "api.listen"},
		{"buffer too big", minimal + `api: {replayBufferSize: 256}`, "api.replayBufferSize"},
		{"negative buffer", minimal + `api: {replayBufferSize: -1}`, "api.replayBufferSize"},
		{"non-numeric port", minimal + `api: {listen: "127.0.0.1:http"}`, "api.listen"},
		{"port out of range", minimal + `api: {listen: "127.0.0.1:70000"}`, "api.listen"},
		{"negative replay age", minimal + `api: {replayMaxAge: -5s}`, "api.replayMaxAge"},
		{"obsolete alerts", minimal + `alerts: {ntfyUrl: "https://example.com", repeatInterval: 15m}`, "field alerts not found"},
		{"second YAML document", minimal + "\n---\nalerts: {}\n", "single YAML document"},
		{"debug port out of range", minimal + `browser: {debugPort: 70000}`, "browser.debugPort"},
		{"unknown key", minimal + `bogus: 1`, "bogus"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(write(t, c.body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}
