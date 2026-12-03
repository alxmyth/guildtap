package main

import (
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
)

const version = "dev"

// commands maps a subcommand name to its entry point.
var commands = map[string]func(args []string) error{
	"version": func([]string) error {
		fmt.Println("guildtap " + version)
		return nil
	},
	"login":         runLogin,
	"spike":         runSpike,
	"run":           runRun,
	"check-config":  runCheckConfig,
	"install-agent": runInstallAgent,
}

// parseFlags parses a subcommand's flags the same way for every command. It
// reports false with a nil error after -h or --help, which flag has already
// answered with the usage text, so the command must just return. None of the
// commands takes positional arguments, and a stray one (such as a config path
// given without --config) is an error rather than silently ignored.
func parseFlags(fs *flag.FlagSet, args []string) (bool, error) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return false, nil
		}
		return false, err
	}
	if fs.NArg() != 0 {
		return false, fmt.Errorf("%s: unexpected arguments: %s", fs.Name(), strings.Join(fs.Args(), " "))
	}
	return true, nil
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: guildtap <command> [flags]")
	fmt.Fprintln(os.Stderr, "commands:")
	for _, name := range slices.Sorted(maps.Keys(commands)) {
		fmt.Fprintln(os.Stderr, "  "+name)
	}
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err := cmd(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
