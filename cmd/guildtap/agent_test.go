package main

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// agentPlist is the plist install-agent must write, as readPlist decodes it.
// The Label is spelled out because every launchctl command in the README
// names it.
func agentPlist(binary, configPath, logDir string) map[string]any {
	return map[string]any{
		"Label":                "com.guildtap",
		"ProgramArguments":     []any{binary, "run", "--config", configPath},
		"RunAtLoad":            true,
		"KeepAlive":            true,
		"ThrottleInterval":     int64(10),
		"StandardOutPath":      logDir + "/stdout.log",
		"StandardErrorPath":    logDir + "/stderr.log",
		"EnvironmentVariables": map[string]any{"PATH": "/usr/local/bin:/usr/bin:/bin"},
	}
}

func TestRenderPlist(t *testing.T) {
	for _, tc := range []struct{ name, binary, cfg, logDir string }{
		{"plain paths", "/opt/guildtap", "/etc/guildtap.yaml", "/var/log/guildtap"},
		// text/template does no escaping, so writePlist must.
		{"XML special characters", "/Users/r&d/bin/guildtap", "/Users/r&d/<guildtap>.yaml", "/Users/r&d/logs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "x.plist")
			if err := writePlist(out, tc.binary, tc.cfg, tc.logDir); err != nil {
				t.Fatal(err)
			}
			assertPlist(t, out, agentPlist(tc.binary, tc.cfg, tc.logDir))
		})
	}
}

func TestEmbeddedTemplateMatchesPackaging(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "packaging", "launchd.plist.tmpl"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != plistTemplate {
		t.Error("cmd/guildtap/launchd.plist.tmpl differs from packaging/launchd.plist.tmpl; copy the packaging file over it")
	}
}

// assertPlist checks that the plist at path decodes to exactly want.
func assertPlist(t *testing.T, path string, want map[string]any) {
	t.Helper()
	got := readPlist(t, path)
	for k, w := range want {
		if !reflect.DeepEqual(got[k], w) {
			t.Errorf("%s: %s = %#v, want %#v", filepath.Base(path), k, got[k], w)
		}
	}
	for k, g := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%s: unexpected key %s = %#v", filepath.Base(path), k, g)
		}
	}
}

// xmlNode is any XML element with its text and child elements.
type xmlNode struct {
	XMLName  xml.Name
	Text     string    `xml:",chardata"`
	Children []xmlNode `xml:",any"`
}

// readPlist decodes the XML property list at path, whose top-level value must
// be a dict, failing the test if the file is not a well-formed plist.
func readPlist(t *testing.T, path string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var root xmlNode
	if err := xml.Unmarshal(b, &root); err != nil {
		t.Fatalf("%s is not well-formed XML: %v", path, err)
	}
	if root.XMLName.Local != "plist" || len(root.Children) != 1 {
		t.Fatalf("%s: root is <%s> with %d children, want <plist> with one", path, root.XMLName.Local, len(root.Children))
	}
	v, err := plistValue(root.Children[0])
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	dict, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s: top-level value is %T, want a dict", path, v)
	}
	return dict
}

// plistValue converts a plist element: dict to map[string]any, array to []any,
// string to string, integer to int64, and true or false to bool.
func plistValue(n xmlNode) (any, error) {
	switch n.XMLName.Local {
	case "string":
		return n.Text, nil
	case "integer":
		return strconv.ParseInt(n.Text, 10, 64)
	case "true", "false":
		return n.XMLName.Local == "true", nil
	case "array":
		list := []any{}
		for _, c := range n.Children {
			v, err := plistValue(c)
			if err != nil {
				return nil, err
			}
			list = append(list, v)
		}
		return list, nil
	case "dict":
		dict := map[string]any{}
		for i := 0; i < len(n.Children); i += 2 {
			key := n.Children[i]
			if key.XMLName.Local != "key" || i+1 == len(n.Children) {
				return nil, fmt.Errorf("<dict> entry %d is not a <key> followed by a value", i/2)
			}
			if _, dup := dict[key.Text]; dup {
				return nil, fmt.Errorf("<dict> repeats key %q", key.Text)
			}
			v, err := plistValue(n.Children[i+1])
			if err != nil {
				return nil, err
			}
			dict[key.Text] = v
		}
		return dict, nil
	}
	return nil, fmt.Errorf("unexpected element <%s>", n.XMLName.Local)
}

func assertMode(t *testing.T, path string, want fs.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s mode = %o, want %o", path, got, want)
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
	logDir := filepath.Join(home, ".local", "share", "guildtap", "logs")
	assertPlist(t, filepath.Join(home, "Library", "LaunchAgents", "com.guildtap.plist"),
		agentPlist(binary, filepath.Join(dir, "dw.yaml"), logDir))
	// The files the plist names must already exist owner-only, so
	// launchd never creates them with its own mode.
	assertMode(t, logDir, 0o700)
	assertMode(t, filepath.Join(logDir, "stdout.log"), 0o600)
	assertMode(t, filepath.Join(logDir, "stderr.log"), 0o600)
}

func TestInstallAgentTightensExistingLogs(t *testing.T) {
	home, dir := installEnv(t, validConfig)
	logDir := filepath.Join(home, ".local", "share", "discord-watch", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stderrLog := filepath.Join(logDir, "stderr.log")
	if err := os.WriteFile(stderrLog, []byte("earlier run\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// WriteFile's mode is narrowed by the umask; make sure others can read it.
	if err := os.Chmod(stderrLog, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runInstallAgent([]string{"--config", "dw.yaml"}); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	assertPlist(t, filepath.Join(home, "Library", "LaunchAgents", "com.guildtap.plist"),
		agentPlist(binary, filepath.Join(dir, "dw.yaml"), logDir))
	assertMode(t, stderrLog, 0o600)
	if b, err := os.ReadFile(stderrLog); err != nil || string(b) != "earlier run\n" {
		t.Errorf("stderr.log = %q (err %v), want its earlier contents kept", b, err)
	}
	if _, err := os.Lstat(filepath.Join(home, ".local", "share", "guildtap")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("legacy install created a new state root: %v", err)
	}
}

// assertInstallAgentError checks that err says install-agent failed, so main's
// "error:" line names the subcommand, and that it mentions want.
func assertInstallAgentError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.HasPrefix(err.Error(), "install-agent: ") || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v, want an install-agent: error mentioning %s", err, want)
	}
}

// TestInstallAgentRefusesConfig covers configs the agent would exit on at
// startup, which launchd would then restart every 10 s.
func TestInstallAgentRefusesConfig(t *testing.T) {
	const bundleExe = `"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"`
	for _, tc := range []struct{ name, yaml, want string }{
		{"no guilds", "watch: []\n", "watch"},
		// Relative paths work in a terminal but not under launchd.
		{"relative profileDir", validConfig + "browser:\n  profileDir: chrome-profile\n", "browser.profileDir"},
		{"relative eventsFile", validConfig + "log:\n  eventsFile: events.jsonl\n", "log.eventsFile"},
		{"chromePath under ~", validConfig + "browser:\n  chromePath: \"~/Applications/Google Chrome.app/Contents/MacOS/Google Chrome\"\n", "browser.chromePath"},
		{"chromePath on PATH", validConfig + "browser:\n  chromePath: google-chrome\n", "browser.chromePath"},
		{"chromePath app bundle", validConfig + "browser:\n  chromePath: \"/Applications/Google Chrome.app\"\n", bundleExe},
		{"chromePath app bundle with slash", validConfig + "browser:\n  chromePath: \"/Applications/Google Chrome.app/\"\n", bundleExe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home, _ := installEnv(t, tc.yaml)
			assertInstallAgentError(t, runInstallAgent([]string{"--config", "dw.yaml"}), tc.want)
			for _, name := range []string{"Library", ".local"} {
				if _, err := os.Stat(filepath.Join(home, name)); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s exists after a refused install (stat err = %v)", name, err)
				}
			}
		})
	}
}

// Load expands ~/, and an executable inside a bundle is not the bundle.
func TestInstallAgentAcceptsHomeAndBundlePaths(t *testing.T) {
	home, _ := installEnv(t, validConfig+
		"browser:\n  chromePath: \"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome\"\n  profileDir: ~/chrome-profile\n"+
		"log:\n  eventsFile: ~/events.jsonl\n")
	if err := runInstallAgent([]string{"--config", "dw.yaml"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(home, "Library", "LaunchAgents", "com.guildtap.plist")); err != nil {
		t.Error(err)
	}
}

// TestInstallAgentWriteErrors puts a file where install-agent needs a
// directory, or the reverse, to fail each step that writes.
func TestInstallAgentWriteErrors(t *testing.T) {
	for _, tc := range []struct {
		name, blocked string // blocked is under HOME
		dir           bool   // make blocked a directory rather than a file
	}{
		{"log directory", ".local", false},
		{"log file", filepath.Join(".local", "share", "guildtap", "logs", "stdout.log"), true},
		{"plist directory", "Library", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home, _ := installEnv(t, validConfig)
			blocked := filepath.Join(home, tc.blocked)
			var err error
			if tc.dir {
				err = os.MkdirAll(blocked, 0o700)
			} else {
				err = os.WriteFile(blocked, nil, 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			assertInstallAgentError(t, runInstallAgent([]string{"--config", "dw.yaml"}), blocked)
		})
	}
}

func TestInstallAgentNeedsHome(t *testing.T) {
	_, dir := installEnv(t, validConfig)
	t.Setenv("HOME", "")
	assertInstallAgentError(t, runInstallAgent([]string{"--config", "dw.yaml"}), "HOME")
	for _, name := range []string{"Library", ".local"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("install-agent created %s under the working directory (stat err = %v)", name, err)
		}
	}
}
