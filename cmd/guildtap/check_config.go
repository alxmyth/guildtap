package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/alxmyth/guildtap/internal/config"
)

// runCheckConfig performs the same configuration and rule checks as run without
// starting Chrome, opening a listener, or creating service files. config.Load
// owns every check, including that each rule pattern compiles.
func runCheckConfig(args []string) error {
	return checkConfig(args, os.Stdout)
}

func checkConfig(args []string, output io.Writer) error {
	fs := flag.NewFlagSet("check-config", flag.ContinueOnError)
	cfgPath := fs.String("config", "guildtap.yaml", "config file")
	if ok, err := parseFlags(fs, args); !ok {
		return err
	}
	if _, err := config.Load(*cfgPath); err != nil {
		return fmt.Errorf("check-config: %w", err)
	}
	_, err := fmt.Fprintln(output, "configuration valid")
	return err
}
