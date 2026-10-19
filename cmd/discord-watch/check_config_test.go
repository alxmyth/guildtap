package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckConfigValidatesWithoutCreatingServiceState(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := t.TempDir()
	t.Chdir(dir)
	// Neither a browser executable nor writable service directories are needed.
	// The default config path is resolved without starting any service work.
	body := validConfig + `browser:
  chromePath: /does/not/exist/google-chrome
  profileDir: ~/unused-profile
log:
  eventsFile: ~/unused-logs/events.jsonl
rules:
  - name: notification
    channelIds: ["2"]
    pattern: '(?i)available'
`
	path := filepath.Join(dir, "discord-watch.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := checkConfig(nil, &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != "configuration valid\n" {
		t.Fatalf("output = %q", output.String())
	}
	entries, err := os.ReadDir(home)
	if err != nil || len(entries) != 0 {
		t.Fatalf("check-config created home state: %v, %v", entries, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != body {
		t.Fatalf("config changed: %q, %v", got, err)
	}
}

func TestCheckConfigRejectsInvalidAndObsoleteConfiguration(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"missing watch", "watch: []\n", "at least one guild"},
		{"invalid regex", validConfig + "rules: [{name: alert, pattern: '('}]\n", "pattern"},
		{"unknown key", validConfig + "unknown: true\n", "field unknown not found"},
		{"obsolete alerts", validConfig + "alerts:\n  ntfyUrl: ''\n  repeatInterval: 15m\n", "field alerts not found"},
		{"extra YAML document", validConfig + "---\nwatch: []\n", "single YAML document"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			err := checkConfig([]string{"--config", path}, &output)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			if output.Len() != 0 {
				t.Fatalf("invalid config reported success: %q", output.String())
			}
		})
	}
}

func TestCheckConfigCLI(t *testing.T) {
	if _, ok := commands["check-config"]; !ok {
		t.Fatal("check-config is not registered")
	}
	if _, ok := commands["act"]; ok {
		t.Fatal("service still registers browser action example")
	}
	for _, args := range [][]string{{"--unknown"}, {"unexpected"}, {"--config", filepath.Join(t.TempDir(), "missing.yaml")}} {
		if err := checkConfig(args, &bytes.Buffer{}); err == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	if err := checkConfig([]string{"--help"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
}
