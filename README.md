<p align="center">
  <img src="docs/logo.svg" alt="" width="128" height="128">
</p>

<h1 align="center">Guildtap</h1>

<p align="center">
  Stream messages from selected Discord channels to your own programs over a
  local Server-Sent Events API.
</p>

Guildtap is a local service that watches the Discord channels you choose and
publishes each new message to other programs on the same machine. Subscribe
with `curl`, from any language over HTTP, or through the Go client. Your
applications decide what to do with each message.

```text
Discord → capture in Chrome → normalize and tag → SSE on 127.0.0.1 → your applications
```

Each message arrives as JSON with its content, embeds, link buttons,
attachments, extracted links, mentions, and source IDs and names. Status events
report the health of the capture. Guildtap does not choose which links to act
on and runs none of your code; the [open-url example](examples/open-url/) shows
one way to act on a message.

> [!WARNING]
> Guildtap reads Discord through a user account logged in to a dedicated Chrome
> profile, not through a bot account. Use Guildtap at your own risk. Discord may
> restrict or revoke access to its services at its discretion, including as a
> result of using this software.

## How it works

Guildtap starts Chrome with a profile of its own, opens a Discord tab for each
watched server (guild) in one window, and reads each tab's gateway traffic over
the Chrome DevTools Protocol. It decodes new messages from the watched channels,
normalizes them into a versioned JSON schema, tags them with the rules they
match, and publishes them on a loopback-only HTTP listener. A short in-memory
replay buffer lets a client that reconnects catch up.

The capture browser is separate from any browser a consumer opens. The public
Go packages have no Chrome, Discord-client, YAML or third-party dependencies.
See [service and consumer boundaries](docs/architecture.md) for the design.

## Requirements

- macOS. The background agent uses launchd.
- Go 1.27.1 or later.
- Google Chrome.
- A Discord account with access to the channels you want to watch. Complete any
  membership screening by hand first.

The API is a local, single-user interface, not a hosted or multi-tenant service.

## Quick start

Build Guildtap and copy the example configuration:

```sh
git clone https://github.com/alxmyth/guildtap.git
cd guildtap
go build -o bin/guildtap ./cmd/guildtap
cp guildtap.example.yaml guildtap.yaml
```

Put the IDs of your servers and channels in `guildtap.yaml`. In Discord, turn on
Developer Mode under Settings → Advanced, then right-click a server or channel
and choose Copy Server ID or Copy Channel ID.

Log in to Discord in Guildtap's capture profile:

```sh
./bin/guildtap login
```

When you are logged in, quit that Chrome (⌘Q) or press Ctrl-C in the terminal.
Closing only the window can leave the profile and its debug port in use, and
`run` will not attach to that Chrome: it logs that the profile is in use and
waits for it to close.

Check the configuration without starting Chrome or the listener, then start
capture:

```sh
./bin/guildtap check-config
./bin/guildtap run
```

Both read `guildtap.yaml` unless you pass `--config`. In another terminal, watch
the stream and check health:

```sh
curl -N http://127.0.0.1:7777/events
curl -s http://127.0.0.1:7777/health
```

`/health` answers 200 when the overall state is `ok` and 503 otherwise, including
while the guild sessions are still connecting after a start. In a script, use
`curl -sf` so that a 503 fails. A healthy connection is not proof that every
channel delivers messages; check channel coverage, reconnects and sleep/wake in
your own setup.

## Commands

| Command | Purpose |
|---|---|
| `run` | Capture and serve the API. `--log-file PATH` writes a rotating log instead of stderr; `--debug` is deprecated and has no effect |
| `login` | Open the capture profile at Discord's login page |
| `check-config` | Validate the configuration and exit |
| `install-agent` | Write the macOS launch agent (see [below](#run-in-the-background-on-macos)) |
| `spike` | Diagnose capture: open `--window GUILD_ID/CHANNEL_ID` (repeatable) and append what reaches the gateway to `spike.jsonl` |
| `version` | Print the version |

`login` and `spike` take `--profile`, `--chrome` and `--port` (default 9223). If
you change the capture profile, Chrome executable or debug port in the
configuration, pass the same values to them.

Unlike `run`, `spike` does not filter messages by the watched-channel config.
It retains full observed message-create/update payloads and prints author names
and message excerpts. Its output can include other channels delivered by that
gateway session. The evidence file does not rotate; keep it and captured
terminal output private.

## Configuration

[`guildtap.example.yaml`](guildtap.example.yaml) shows the layout. Unknown keys
are rejected.

| Key | Default | Meaning |
|---|---|---|
| `watch[].guildId` | required | A server to watch; at most 4 |
| `watch[].channelIds` | required | Channels in that server to publish; each channel in one entry only |
| `rules[].name` | required | Tag added to matching messages: lowercase letters, digits and `-` |
| `rules[].channelIds` | | Match messages in any of these watched channels |
| `rules[].authorIds` | | Match messages from any of these users |
| `rules[].roleIds` | | Match messages that mention any of these roles |
| `rules[].pattern` | | Match a [Go regular expression](https://pkg.go.dev/regexp/syntax) against the message text, embed titles, descriptions, fields and footers, and button labels |
| `api.listen` | `127.0.0.1:7777` | Listen address; must be loopback |
| `api.replayBufferSize` | `200` | Events kept for replay, 1–255 |
| `api.replayMaxAge` | `60s` | Oldest event a reconnecting client is sent |
| `browser.chromePath` | Chrome's standard location | Chrome executable |
| `browser.profileDir` | `~/.local/share/guildtap/chrome-profile` | Capture profile |
| `browser.debugPort` | `9223` | Chrome's debug port; must differ from the API port |
| `log.eventsFile` | `~/.local/share/guildtap/events.jsonl` | Audit log of every published event |

A rule needs at least one criterion and matches when all of its criteria match.
Rules do not decide what is published: every message from a watched channel is,
and rules only add their names to its `matchedRules`. A subscriber can then ask
for `GET /events?rules=a,b` to receive only messages tagged with those rules,
plus status events. `~/` is expanded in `profileDir` and `eventsFile`.

## Subscribe from your programs

Any language can read the [HTTP/SSE contract](docs/api.md): connect to
`GET /events`, read `message` and `status` events, and send `Last-Event-ID` when
reconnecting to replay what you missed.

Go programs can use the client, which handles reconnects and resume, retry
hints, heartbeat and idle detection, replay, and gap notices:

```sh
go get github.com/alxmyth/guildtap@latest
```

```go
stream, err := client.New(client.Options{Rules: []string{"release-alerts"}})
if err != nil {
	log.Fatal(err)
}
events := make(chan client.Event, 64)
go func() { log.Fatal(stream.Run(context.Background(), events)) }()
for ev := range events {
	if m := ev.Message; m != nil && !m.Replayed {
		fmt.Println(m.Channel.Name, m.ContentText, m.Links)
	}
}
```

Import `github.com/alxmyth/guildtap/client`. The payload types are aliases of
those in `github.com/alxmyth/guildtap/event`, which you can import alone for the
schema. The client delivers into your bounded channel and never runs your code
on its stream reader. If the channel fills, `Run` returns
`client.ErrSlowConsumer`; it never closes your channel. The
[subscription example](examples/subscribe/) shows cancellation and error
handling:

```sh
go run ./examples/subscribe --endpoint http://127.0.0.1:7777/events
```

### What your application owns

Applications own business filters, action authorization, processing
concurrency, freshness policy, duplicate handling and side effects. A received
event or a reconnect cursor means delivery to a buffer, not that your
application finished its work. Treat message content, names, embeds, links and
filenames as untrusted input: escape output and never interpolate Discord
content into commands.

Delivery is bounded, not durable:

- The service keeps a limited in-memory replay window. A restart, expiry or
  overflow can lose events, and the protocol reports the gap.
- Replayed messages are marked. Decide whether your application should act on
  them.
- Deduplicate on `messageId`, since replays and reconnects can repeat events.
- A slow subscriber is disconnected on its own rather than blocking the others.
  There is no exactly-once guarantee.

## Run in the background on macOS

Stop any foreground `run`, then install and load the launch agent:

```sh
./bin/guildtap install-agent --config guildtap.yaml
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.guildtap.plist
```

`install-agent` validates the configuration and records the absolute paths of
the binary and the configuration, so run it from the built binary rather than
`go run`. launchd starts the agent in another working directory, so
`install-agent` refuses relative paths: use absolute paths or `~/` for
`browser.profileDir` and `log.eventsFile`. `browser.chromePath` must be the
absolute path of the executable inside the Chrome app bundle, and does not
expand `~`.

launchd restarts the agent when it exits, at most once every ten seconds. The
agent's definition is [launchd.plist.tmpl](cmd/guildtap/launchd.plist.tmpl).
Only `install-agent` writes the plist, so after updating Guildtap run it again,
then `bootout` and `bootstrap` the agent to pick up changed arguments.

| Operation | Command |
|---|---|
| Restart after replacing the binary or configuration | `launchctl kickstart -k gui/$(id -u)/com.guildtap` |
| Stop and unload | `launchctl bootout gui/$(id -u)/com.guildtap` |
| Inspect | `launchctl print gui/$(id -u)/com.guildtap` |

For reliable capture, keep the Mac awake and turn off Memory Saver in the
capture profile: it unloads background tabs, and every watched server but the
visible one is a background tab. Guildtap reopens a tab that is closed or
unloaded, but misses messages until the new tab connects. Setup choices do not
replace channel and recovery testing.

## Local state and privacy

| Path | Contents |
|---|---|
| `~/.local/share/guildtap/chrome-profile/` | The logged-in Discord capture profile |
| `~/.local/share/guildtap/events.jsonl` | Every published event, mode `0600` |
| `~/.local/share/guildtap/logs/` | The agent's log, `guildtap.log`. launchd's `stdout.log` and `stderr.log` get only startup errors, the error the agent exits with, and panics |

The profile contains authenticated session data. Event streams and full audit
logs contain message content, account/server/channel identifiers and URLs,
including query parameters. Health responses and diagnostic logs also identify
sources. The API has no authentication: local programs can read it. The debug
port is also accessible to local processes. See the [API access boundary](docs/api.md).

`events.jsonl` and the agent's `guildtap.log` each rotate before a write would
cross 64 MiB, replacing their previous `.1` copy. Normal rotation keeps each
pair near 128 MiB; an oversized record or rotation failure can exceed that
target. Failed rotation preserves records by continuing to append. launchd
does not rotate `stdout.log` or `stderr.log`. `guildtap run --log-file PATH`
gives a foreground run the same rotating log; without it, run logs to stderr.

The repository ignores local configuration, JSONL files, build output and the
private `samples/` directory. These rules do not cover every custom runtime
path, rotated file or exported archive, and do not remove files from Git
history. Keep profiles, private configs, captured messages and their rotated
copies out of public uploads. Use synthetic IDs, names, timestamps and
`example.com` URLs in shared fixtures and reports; replacing only message text
can leave identifying metadata or private URL parameters behind.

## Delivery performance

A loopback benchmark measures delivery from a decoded gateway dispatch through
the runner, normalization, rules, hub, HTTP SSE and client to the consumer's
dequeue:

```sh
go test ./internal/runner -run '^$' -bench '^BenchmarkDispatchToConsumer$' -benchmem
```

It excludes Discord and network delay, Chrome's receipt and decompression, real
disk I/O and your application's own work. A message's `latencyMs` is its age
across two clocks, not the service's processing time. Read [delivery
measurement](docs/performance.md) before interpreting results.

There is no established production latency guarantee yet. Synchronous capture
audit/diagnostic writes, source continuity, multi-channel delivery and sustained
load remain reliability work. The benchmark provides a local baseline rather
than proof of production p99 behavior.

## Examples

- [subscribe](examples/subscribe/) prints one JSON metadata record per event,
  with no side effects.
- [open-url](examples/open-url/) opens an approved URL from a matching message
  in a separate Chrome profile. It is built and run apart from the service,
  defaults to a dry run, and navigates only with `--execute`. Its URL
  restrictions, freshness limit and duplicate policy are its own choices, not
  limits on what Guildtap publishes.

## Documentation

- [Subscription API](docs/api.md): endpoints, event schema, replay and states.
- [Service and consumer boundaries](docs/architecture.md): design and ownership.
- [Delivery measurement](docs/performance.md): benchmark scope and results.

## Upgrading from discord-watch

Guildtap was previously named discord-watch.

- When `~/.local/share/discord-watch` exists, the default paths above stay
  there, even if `~/.local/share/guildtap` also exists, and so does the open-url
  example's action profile. Explicit paths in your configuration are kept, and
  an authenticated profile is never moved automatically.
- The default configuration file is now `guildtap.yaml`; rename
  `discord-watch.yaml` or pass `--config`.
- Delete any `alerts` block (`ntfyUrl`, `repeatInterval`) from the
  configuration: it never sent notifications and is now rejected. Send
  notifications from a consumer of message or health events instead.
- The `act` command is gone; use the [open-url example](examples/open-url/).
- The launch agent is now `com.guildtap`. Unload the old one with
  `launchctl bootout gui/$(id -u)/com.discord-watch`, delete
  `~/Library/LaunchAgents/com.discord-watch.plist`, then run `install-agent`.

## License

[MIT](LICENSE)
