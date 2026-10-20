package main

import (
	"context"
	"flag"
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
	debug := fs.Bool("debug", false, "debug logging")
	if err := fs.Parse(args); err != nil {
		return err
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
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
	// The log holds full message content, so it is owner-only.
	logFile, err := os.OpenFile(cfg.Log.EventsFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	// Closed only after Run returns, when nothing publishes any more.
	defer logFile.Close()

	h := hub.New(hub.Options{
		BufferSize: cfg.API.ReplayBufferSize, MaxAge: cfg.API.ReplayMaxAge,
		QueueSize: config.SubscriberQueueSize, EventsLog: logFile, Logger: log,
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runner.New(cfg, rs, h, log).Run(ctx)
}
