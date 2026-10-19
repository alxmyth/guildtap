package main

import (
	"fmt"
	"maps"
	"os"
	"slices"
)

const version = "dev"

// commands maps a subcommand name to its entry point.
var commands = map[string]func(args []string) error{
	"version": func([]string) error {
		fmt.Println("discord-watch " + version)
		return nil
	},
	"login":         runLogin,
	"spike":         runSpike,
	"run":           runRun,
	"check-config":  runCheckConfig,
	"install-agent": runInstallAgent,
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: discord-watch <command> [flags]")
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
