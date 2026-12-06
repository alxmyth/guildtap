// Command guildtap observes Discord channels through the Discord web client in
// a Chrome of its own, and serves their messages to local consumers.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime/debug"
	"slices"
	"strings"
)

// command is one subcommand: what usage says of it, and its entry point.
type command struct {
	summary string
	run     func(args []string) error
}

var commands = map[string]command{
	"check-config":  {"check the config file without starting anything", runCheckConfig},
	"install-agent": {"write the launchd agent that keeps run running (macOS)", runInstallAgent},
	"login":         {"open Chrome to log in to Discord by hand", runLogin},
	"run":           {"watch the configured channels and serve the API", runRun},
	"spike":         {"record what the gateway sends to spike.jsonl or --out", runSpike},
	"version":       {"print the version", runVersion},
}

// diagnostics names the developer commands, which usage lists apart from the
// everyday ones because they save message contents to disk.
var diagnostics = map[string]bool{"spike": true}

// errUsage marks a bad command line that parseFlags has already reported.
var errUsage = errors.New("usage error")

// parseFlags parses a subcommand's flags the same way for every command. It
// reports false with a nil error after -h or --help, which flag has already
// answered with the usage text, so the command must just return. None of the
// commands takes positional arguments, and a stray one (such as a config path
// given without --config) is an error rather than silently ignored. Every
// error wraps errUsage and has been printed.
func parseFlags(fs *flag.FlagSet, args []string) (bool, error) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return false, nil
		}
		return false, fmt.Errorf("%w: %w", errUsage, err)
	}
	if fs.NArg() != 0 {
		err := fmt.Errorf("%w: %s: unexpected arguments: %s", errUsage, fs.Name(), strings.Join(fs.Args(), " "))
		fmt.Fprintln(fs.Output(), err)
		fs.Usage()
		return false, err
	}
	return true, nil
}

func runVersion(args []string) error {
	if ok, err := parseFlags(flag.NewFlagSet("version", flag.ContinueOnError), args); !ok {
		return err
	}
	fmt.Println("guildtap " + version())
	return nil
}

// version is the module version the Go toolchain stamped into the binary: a
// release for go install, a pseudo-version naming the commit for a build in a
// checkout, or "dev" when neither is known.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: guildtap <command> [flags]")
	names := slices.Sorted(maps.Keys(commands))
	fmt.Fprintln(w, "commands:")
	for _, name := range names {
		if !diagnostics[name] {
			fmt.Fprintf(w, "  %-13s  %s\n", name, commands[name].summary)
		}
	}
	fmt.Fprintln(w, "diagnostics, for developers (they save full message contents to disk):")
	for _, name := range names {
		if diagnostics[name] {
			fmt.Fprintf(w, "  %-13s  %s\n", name, commands[name].summary)
		}
	}
	fmt.Fprintln(w, "guildtap <command> -h lists a command's flags.")
}

func main() { os.Exit(runMain(os.Args[1:], os.Stdout, os.Stderr)) }

// runMain runs the command line args and returns the exit status: 2 when it
// is malformed, 1 when the command fails.
func runMain(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "help", "-h", "-help", "--help":
		usage(stdout)
		return 0
	}
	cmd, ok := commands[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		usage(stderr)
		return 2
	}
	err := cmd.run(args[1:])
	if errors.Is(err, errUsage) {
		return 2
	}
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}
	return 0
}
