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

	"discord-watch/internal/config"
)

// go:embed cannot reach outside the package directory, so this is a copy of
// packaging/launchd.plist.tmpl; TestEmbeddedTemplateMatchesPackaging keeps
// the two equal.
//
//go:embed launchd.plist.tmpl
var plistTemplate string

var plistTmpl = template.Must(template.New("plist").Parse(plistTemplate))

// writePlist renders the launchd agent definition to out.
func writePlist(out, binary, configPath, logDir string) error {
	// text/template does no escaping: a path containing & or < would
	// otherwise produce a plist that launchd cannot parse.
	data := struct{ Binary, Config, LogDir string }{xmlText(binary), xmlText(configPath), xmlText(logDir)}
	var buf bytes.Buffer
	if err := plistTmpl.Execute(&buf, data); err != nil {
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
	cfgPath := fs.String("config", "discord-watch.yaml", "config file the agent will run with")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if runtime.GOOS != "darwin" {
		return errors.New("install-agent: launchd agents exist only on macOS")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("install-agent: %w", err)
	}
	// launchd starts the agent in a working directory of its own choosing,
	// so the config path must be absolute.
	cfgAbs, err := filepath.Abs(*cfgPath)
	if err != nil {
		return err
	}
	// With KeepAlive, a config that fails to load would have launchd restart
	// the agent every ThrottleInterval forever, so refuse to install it.
	if _, err := config.Load(cfgAbs); err != nil {
		return err
	}
	binary, err := os.Executable()
	if err != nil {
		return fmt.Errorf("install-agent: locating this binary: %w", err)
	}
	// Owner-only: launchd appends the agent's stdout and stderr here and
	// never rotates them.
	logDir := filepath.Join(home, ".local", "share", "discord-watch", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return err
	}
	// launchd creates a missing log file with a mode from its default umask,
	// so create both now as 0600. Chmod also tightens files an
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
	out := filepath.Join(home, "Library", "LaunchAgents", "com.discord-watch.plist")
	if err := writePlist(out, binary, cfgAbs, logDir); err != nil {
		return err
	}
	fmt.Printf("wrote %s\n  runs: %s run --config %s\n  logs: %s\n\n", out, binary, cfgAbs, logDir)
	fmt.Printf("Load it with:\n  launchctl bootstrap gui/$(id -u) %s\n", out)
	fmt.Println("Stop it, or unload it before loading a changed plist, with:\n  launchctl bootout gui/$(id -u)/com.discord-watch")
	return nil
}
