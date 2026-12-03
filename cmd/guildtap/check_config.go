package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/rules"
)

// runCheckConfig performs the same configuration and rule checks as run without
// starting Chrome, opening a listener, or creating service files.
func runCheckConfig(args []string) error {
	return checkConfig(args, os.Stdout)
}

func checkConfig(args []string, output io.Writer) error {
	fs := flag.NewFlagSet("check-config", flag.ContinueOnError)
	cfgPath := fs.String("config", "guildtap.yaml", "config file")
	if ok, err := parseFlags(fs, args); !ok {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return fmt.Errorf("check-config: %w", err)
	}
	if _, err := rules.Compile(cfg.Rules); err != nil {
		return fmt.Errorf("check-config: %w", err)
	}
	_, err = fmt.Fprintln(output, "configuration valid")
	return err
}
