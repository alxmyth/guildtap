package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/alxmyth/guildtap/internal/config"
	"github.com/alxmyth/guildtap/internal/hub"
	"github.com/alxmyth/guildtap/internal/rules"
	"github.com/alxmyth/guildtap/internal/runner"
)

func runRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	cfgPath := fs.String("config", "guildtap.yaml", "config file")
	logPath := fs.String("log-file", "", fmt.Sprintf("write the log to this file instead of stderr, moving it to <file>.1 at %d MiB", logMaxBytes>>20))
	// --debug once set a log level that nothing logs at. It is still
	// accepted, so launch agents and scripts that pass it keep starting.
	fs.Bool("debug", false, "deprecated; has no effect")
	if ok, err := parseFlags(fs, args); !ok {
		return err
	}
	// launchd never rotates the agent's stderr file, and this log gains a
	// line per message, so the agent is given a --log-file that run rotates.
	var logOut io.Writer = os.Stderr
	if *logPath != "" {
		if err := os.MkdirAll(filepath.Dir(*logPath), 0o700); err != nil {
			return err
		}
		logFile, err := openLog(*logPath, logMaxBytes)
		if err != nil {
			return err
		}
		defer logFile.Close()
		logOut = logFile
	}
	log := slog.New(slog.NewJSONHandler(logOut, nil))
	slog.SetDefault(log)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	rs, err := rules.Compile(cfg.Rules)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Log.EventsFile), 0o700); err != nil {
		return err
	}
	// The log holds full message content, so it is owner-only. It gains a
	// line per message, so it is capped too.
	eventsLog, err := openLog(cfg.Log.EventsFile, logMaxBytes)
	if err != nil {
		return err
	}
	// Closed only after Run returns, when nothing publishes any more.
	defer eventsLog.Close()

	h := hub.New(hub.Options{
		BufferSize: cfg.API.ReplayBufferSize, MaxAge: cfg.API.ReplayMaxAge,
		QueueSize: config.SubscriberQueueSize, EventsLog: eventsLog, Logger: log,
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runner.New(cfg, rs, h, log).Run(ctx)
}
