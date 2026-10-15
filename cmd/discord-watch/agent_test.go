package main

import (
	"encoding/xml"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestRenderPlist(t *testing.T) {
	out := filepath.Join(t.TempDir(), "x.plist")
	if err := writePlist(out, "/opt/discord-watch", "/etc/dw.yaml", "/var/log/dw"); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, want := range []string{
		"<string>/opt/discord-watch</string>",
		"<string>/etc/dw.yaml</string>",
		"<key>RunAtLoad</key><true/>",
		"<key>KeepAlive</key><true/>",
		"<key>ThrottleInterval</key><integer>10</integer>",
		"<string>/var/log/dw/stdout.log</string>",
		"<string>/var/log/dw/stderr.log</string>",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("plist missing %s", want)
		}
	}
}

func TestEmbeddedTemplateMatchesPackaging(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "packaging", "launchd.plist.tmpl"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != plistTemplate {
		t.Error("cmd/discord-watch/launchd.plist.tmpl differs from packaging/launchd.plist.tmpl; copy the packaging file over it")
	}
}

func TestPlistEscapesPaths(t *testing.T) {
	out := filepath.Join(t.TempDir(), "x.plist")
	binary, cfg, logDir := "/Users/r&d/bin/discord-watch", "/Users/r&d/<dw>.yaml", "/Users/r&d/logs"
	if err := writePlist(out, binary, cfg, logDir); err != nil {
		t.Fatal(err)
	}
	got := plistStrings(t, out)
	for _, want := range []string{binary, cfg, logDir + "/stderr.log"} {
		if !slices.Contains(got, want) {
			t.Errorf("plist strings %q lack %q", got, want)
		}
	}
}

// plistStrings returns the text of every <string> element in a plist file,
// failing the test if the file is not well-formed XML.
func plistStrings(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []string
	dec := xml.NewDecoder(f)
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("%s is not well-formed XML: %v", path, err)
		}
		if se, ok := tok.(xml.StartElement); ok && se.Name.Local == "string" {
			var s string
			if err := dec.DecodeElement(&s, &se); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
			out = append(out, s)
		}
	}
}

const validConfig = "watch:\n  - guildId: \"1\"\n    channelIds: [\"2\"]\n"

// installEnv points HOME at one temporary directory and moves into another
// holding dw.yaml, so install-agent touches neither the real home nor the
// repository.
func installEnv(t *testing.T, configYAML string) (home, dir string) {
	t.Helper()
	if runtime.GOOS != "darwin" {
		t.Skip("launchd agents exist only on macOS")
	}
	home, dir = t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Chdir(dir)
	if err := os.WriteFile("dw.yaml", []byte(configYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return home, dir
}

func TestInstallAgent(t *testing.T) {
	home, dir := installEnv(t, validConfig)
	if err := runInstallAgent([]string{"--config", "dw.yaml"}); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(home, ".local", "share", "discord-watch", "logs")
	got := plistStrings(t, filepath.Join(home, "Library", "LaunchAgents", "com.discord-watch.plist"))
	for _, want := range []string{binary, filepath.Join(dir, "dw.yaml"), logDir + "/stdout.log", logDir + "/stderr.log"} {
		if !slices.Contains(got, want) {
			t.Errorf("plist strings %q lack %q", got, want)
		}
	}
	info, err := os.Stat(logDir)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Errorf("log dir mode = %o, want 700", perm)
	}
}

func TestInstallAgentRefusesInvalidConfig(t *testing.T) {
	home, _ := installEnv(t, "watch: []\n")
	err := runInstallAgent([]string{"--config", "dw.yaml"})
	if err == nil || !strings.Contains(err.Error(), "watch") {
		t.Fatalf("err = %v, want the config's watch validation error", err)
	}
	if _, err := os.Stat(filepath.Join(home, "Library")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Library exists after a refused install (stat err = %v)", err)
	}
}

func TestInstallAgentNeedsHome(t *testing.T) {
	_, dir := installEnv(t, validConfig)
	t.Setenv("HOME", "")
	if err := runInstallAgent([]string{"--config", "dw.yaml"}); err == nil {
		t.Fatal("err = nil with HOME unset")
	}
	for _, name := range []string{"Library", ".local"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("install-agent created %s under the working directory (stat err = %v)", name, err)
		}
	}
}
