package main

import (
	"bytes"
	_ "embed"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"text/template"

	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/statepaths"
)

// agentLabel names the launchd agent.
const agentLabel = "com.guildtap"

// plistText is the launchd agent definition, embedded so install-agent
// works wherever the binary is.
//
//go:embed launchd.plist.tmpl
var plistText string

var plistTemplate = template.Must(template.New("plist").Parse(plistText))

// writePlist renders the launchd agent definition to out.
func writePlist(out, binary, configPath, logDir string) error {
	// text/template does no escaping: a path containing & or < would
	// otherwise produce a plist that launchd cannot parse.
	data := struct{ Label, Binary, Config, LogDir string }{agentLabel, xmlText(binary), xmlText(configPath), xmlText(logDir)}
	var buf bytes.Buffer
	if err := plistTemplate.Execute(&buf, data); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	return os.WriteFile(out, buf.Bytes(), 0o644)
}

// xmlText escapes s for use as XML character data.
func xmlText(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s)) // fails only when the writer does, and a Builder never does
	return b.String()
}

func runInstallAgent(args []string) error {
	fs := flag.NewFlagSet("install-agent", flag.ContinueOnError)
	cfgPath := fs.String("config", "guildtap.yaml", "config file the agent will run with")
	if ok, err := parseFlags(fs, args); !ok {
		return err
	}
	if err := installAgent(*cfgPath); err != nil {
		return fmt.Errorf("install-agent: %w", err)
	}
	return nil
}

// installAgent checks the config at cfgPath, creates the agent's log files and
// writes its plist.
func installAgent(cfgPath string) error {
	if runtime.GOOS != "darwin" {
		return errors.New("launchd agents exist only on macOS")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	// launchd starts the agent in a working directory of its own choosing,
	// so the config path must be absolute.
	cfgAbs, err := filepath.Abs(cfgPath)
	if err != nil {
		return err
	}
	// With KeepAlive, a config the agent exits on at startup would have
	// launchd restart it every ThrottleInterval forever, so refuse to install
	// one.
	cfg, err := config.Load(cfgAbs)
	if err != nil {
		return err
	}
	if err := checkAgentPaths(cfg); err != nil {
		return err
	}
	binary, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locating this binary: %w", err)
	}
	// Owner-only. The agent writes guildtap.log here and rotates it itself.
	// launchd appends the agent's stdout and stderr to stdout.log and
	// stderr.log here and never rotates them, but they get only what bypasses
	// that log: errors from before it opens, the error run exits with, and
	// panics.
	logDir := filepath.Join(statepaths.DataDir(home), "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return err
	}
	// launchd creates a missing stdout or stderr file with a mode from its
	// default umask, so create both now as 0600. Chmod also tightens files an
	// earlier install left, since O_CREATE keeps an existing file's mode and
	// its contents.
	for _, name := range []string{"stdout.log", "stderr.log"} {
		f, err := os.OpenFile(filepath.Join(logDir, name), os.O_WRONLY|os.O_CREATE, 0o600)
		if err != nil {
			return err
		}
		if err := errors.Join(f.Chmod(0o600), f.Close()); err != nil {
			return err
		}
	}
	out := filepath.Join(home, "Library", "LaunchAgents", agentLabel+".plist")
	if err := writePlist(out, binary, cfgAbs, logDir); err != nil {
		return err
	}
	fmt.Printf("wrote %s\n  runs: %s run --config %s --log-file %s\n  logs: %s\n\n", out, binary, cfgAbs, filepath.Join(logDir, "guildtap.log"), logDir)
	fmt.Printf("Load it with:\n  launchctl bootstrap gui/$(id -u) %s\n", out)
	fmt.Println("Stop it, or unload it before loading a changed plist, with:\n  launchctl bootout gui/$(id -u)/" + agentLabel)
	return nil
}

// checkAgentPaths rejects path settings that config.Load accepts but the agent
// cannot start with: a relative path, which under launchd resolves against a
// working directory other than this one, and an app bundle as Chrome.
func checkAgentPaths(cfg *config.Config) error {
	// Load has already expanded a leading ~/ in these two.
	for _, p := range []struct{ key, path string }{
		{"browser.profileDir", cfg.Browser.ProfileDir},
		{"log.eventsFile", cfg.Log.EventsFile},
	} {
		if !filepath.IsAbs(p.path) {
			return fmt.Errorf("%s: %q must be absolute or start with ~/, because launchd does not run the agent from this directory", p.key, p.path)
		}
	}
	chrome := cfg.Browser.ChromePath
	if chrome == "" {
		return nil // the platform default
	}
	if !filepath.IsAbs(chrome) {
		return fmt.Errorf("browser.chromePath: %q must be an absolute path; ~ is not expanded in it", chrome)
	}
	// Clean drops the trailing slash that shell completion adds to a bundle.
	if bundle := filepath.Clean(chrome); filepath.Ext(bundle) == ".app" {
		exe := filepath.Join(bundle, "Contents", "MacOS", strings.TrimSuffix(filepath.Base(bundle), ".app"))
		return fmt.Errorf("browser.chromePath: %q is an app bundle, which run cannot start; name the executable inside it, usually %q", chrome, exe)
	}
	return nil
}
