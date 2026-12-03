// Command subscribe demonstrates an application-owned Guildtap subscription.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/alxmyth/guildtap/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("subscribe", flag.ContinueOnError)
	// Flag parsing errors can include supplied values, including endpoint secrets.
	flags.SetOutput(io.Discard)
	endpoint := flags.String("endpoint", "", "SSE endpoint (defaults to the local service)")
	rules := flags.String("rules", "", "comma-separated rule names (empty means all events)")
	buffer := flags.Int("buffer", 64, "bounded event buffer (1-4096)")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(stderr, "Usage: subscribe [flags]")
		flags.SetOutput(stderr)
		flags.PrintDefaults()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		return fail(stderr, "invalid_flags")
	}
	if *buffer < 1 || *buffer > 4096 {
		return fail(stderr, "invalid_buffer")
	}
	var selected []string
	for _, name := range strings.Split(*rules, ",") {
		if name = strings.TrimSpace(name); name != "" {
			selected = append(selected, name)
		}
	}
	if *rules != "" && len(selected) == 0 {
		// Selecting nothing must not widen to every event.
		return fail(stderr, "invalid_rules")
	}
	stream, err := client.New(client.Options{URL: *endpoint, Rules: selected})
	if err != nil {
		return fail(stderr, "invalid_options")
	}
	if err := subscribe(ctx, stream, json.NewEncoder(stdout), *buffer); err != nil {
		switch {
		case errors.Is(err, client.ErrSlowConsumer):
			return fail(stderr, "slow_consumer")
		case errors.Is(err, client.ErrProtocol):
			return fail(stderr, "protocol_error")
		case errors.Is(err, errOutput):
			return fail(stderr, "output_error")
		default:
			return fail(stderr, "stream_error")
		}
	}
	return 0
}

func fail(w io.Writer, code string) int {
	// Do not print raw errors: HTTP errors can contain the endpoint and its query.
	_ = json.NewEncoder(w).Encode(map[string]string{"type": "error", "code": code})
	return 1
}

var errOutput = errors.New("subscription output failed")

func subscribe(parent context.Context, stream *client.Client, output *json.Encoder, capacity int) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	events := make(chan client.Event, capacity)
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx, events) }()
	for {
		select {
		case <-ctx.Done():
			<-done
			return nil
		case err := <-done:
			if parent.Err() != nil {
				return nil
			}
			// Run owns no channel closure. Only drain events already enqueued
			// before it returned; ranging over events would wait forever.
			for len(events) > 0 {
				if writeEvent(output, <-events) != nil {
					return errOutput
				}
			}
			return err
		case ev := <-events:
			if writeEvent(output, ev) != nil {
				cancel()
				<-done
				return errOutput
			}
		}
	}
}

func writeEvent(output *json.Encoder, ev client.Event) error {
	// Project selected metadata instead of serializing the message or status.
	// Names, bodies, links, attachment names and free-form reasons stay private.
	metadata := map[string]any{"receivedAt": ev.ReceivedAt}
	switch {
	case ev.Connection != nil:
		metadata["type"] = "connection"
		metadata["schema"] = ev.Connection.Schema
		metadata["bootId"] = ev.Connection.BootID
		metadata["state"] = ev.Connection.State
		metadata["gap"] = ev.Connection.Gap
		metadata["replayed"] = ev.Connection.Replayed
	case ev.Message != nil:
		metadata["type"] = client.TypeMessage
		metadata["id"] = ev.ID
		metadata["messageId"] = ev.Message.MessageID
		metadata["guildId"] = ev.Message.Guild.ID
		metadata["channelId"] = ev.Message.Channel.ID
		metadata["authorId"] = ev.Message.Author.ID
		metadata["replayed"] = ev.Message.Replayed
		metadata["matchedRuleCount"] = len(ev.Message.MatchedRules)
	case ev.Status != nil:
		metadata["type"] = client.TypeStatus
		metadata["id"] = ev.ID
		metadata["state"] = ev.Status.State
		metadata["previous"] = ev.Status.Previous
		metadata["reasonCount"] = len(ev.Status.Reasons)
	case ev.Overflow != nil:
		metadata["type"] = client.TypeOverflow
		metadata["lastId"] = ev.Overflow.LastID
	case ev.Type == client.TypeDisconnected:
		metadata["type"] = client.TypeDisconnected
	default:
		return nil
	}
	return output.Encode(metadata)
}
