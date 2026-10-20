# Guildtap

A local service that publishes messages from selected Discord channels to other
programs. Subscribe over Server-Sent Events (SSE), or use the public Go client.
Consumer applications decide what to do with each message.

```text
Discord → capture → normalization and optional tags → SSE → your application
```

The service publishes message content, structured embeds/buttons/attachments,
extracted links, source identity, timestamps, and connection/health information.
It does not pick which links to act on or execute consumer callbacks. Browser
opening is a separately built [example consumer](examples/open-url/).

The current capture implementation observes Discord in a dedicated Chrome
profile. That ingestion browser is separate from any browser a consumer opens.
The SDK itself has no Chrome, Discord-client, YAML, or third-party dependencies.

Guildtap reads Discord through a user account logged in to that browser, not
through a bot account. Use Guildtap at your own risk. Discord may restrict or
revoke access to its services at its discretion, including as a result of using
this software.

## Start the service

Requirements: Go 1.27.1 or later, Google Chrome, and access to the Discord channels
you configure. The optional background agent uses macOS launchd. The API is a
local, single-user interface; it is not a hosted or multi-tenant service.

```sh
go build -o bin/guildtap ./cmd/guildtap
cp guildtap.example.yaml guildtap.yaml
```

Fill in the guild/channel IDs in `guildtap.yaml`. In Discord, enable
Developer Mode under Settings → Advanced, then use Copy Server ID / Copy Channel
ID. Complete membership screening manually before watching a channel.

Log in using the dedicated capture profile:

```sh
./bin/guildtap login
```

Quit that dedicated Chrome instance or stop the login helper with Ctrl-C before
starting capture; closing only a window may leave its profile/debug port held.
If you customize the capture profile, executable or debug port in YAML, pass
matching `--profile`, `--chrome` and `--port` (default 9223) arguments to `login`.

To check capture on its own, `./bin/guildtap spike --window GUILD_ID/CHANNEL_ID`
opens that channel in the capture profile and appends what it sees on the
gateway to `spike.jsonl`. Repeat `--window` for more channels; it takes the same
`--profile`, `--chrome` and `--port` flags as `login`.

Unlike `run`, `spike` does not filter messages by the watched-channel config.
It retains full observed message-create/update payloads and prints author names
and message excerpts. Its output can include other channels delivered by that
gateway session. The evidence file does not rotate; keep it and captured
terminal output private.

Validate configuration without launching Chrome or opening a listener, then run:

```sh
./bin/guildtap check-config --config guildtap.yaml
./bin/guildtap run --config guildtap.yaml
```

The default endpoint is `http://127.0.0.1:7777`. In another terminal:

```sh
curl -N http://127.0.0.1:7777/events
curl -sf http://127.0.0.1:7777/health
```

Health returns 503 until the configured guild sessions are ready. A healthy
socket is not proof that every selected channel has delivered announcements;
channel coverage, reconnect behavior and sleep/wake still need validation in the
actual source environment.

## Subscribe from your program

The public packages have two responsibilities:

- `event` owns schema-1 message, status, connection and overflow payloads.
- `client` manages a persistent SSE subscription and delivers typed events into
  a caller-owned, bounded channel. It handles reconnect cursors, retry hints,
  heartbeat/idle detection, replay and gap notifications. It never runs your
  application handlers on the stream reader.

Add them to a Go module with:

```sh
go get github.com/alxmyth/guildtap@latest
```

Import `github.com/alxmyth/guildtap/client` and, if you need the schema on its
own, `github.com/alxmyth/guildtap/event`; `client.Message` and the other payload
types are aliases of the `event` types. Run the complete metadata-only consumer
example:

```sh
go run ./examples/subscribe --endpoint http://127.0.0.1:7777/events
```

It demonstrates the subscription lifecycle without browser actions or other
side effects. For any other language, use the same [HTTP/SSE contract](docs/api.md).
The service publishes every captured message in its watched channels; rules add
optional tags. `GET /events?rules=a,b` filters messages by those tags while
continuing to deliver status events.

Applications own business filters, action authorization, processing concurrency,
freshness policy, duplicate handling and side effects. A received event or
reconnect cursor means delivery to a buffer, not successful application work.
Treat message content, names, embeds, links and filenames as untrusted input;
escape output appropriately and never interpolate Discord content into commands.

Delivery is bounded rather than durable:

- The server retains a limited in-memory replay window. Restart, expiry and
  overflow can create gaps, which the protocol reports.
- Replayed messages are marked. Decide whether they belong in your application's
  processing policy; the service does not impose a browser-action policy.
- A full SDK output channel returns `client.ErrSlowConsumer`. Consume promptly
  and handle the returned error; the SDK does not close your channel.
- A slow service subscriber is evicted independently rather than blocking other
  subscribers. No exactly-once processing guarantee is made.

See [architecture and ownership](docs/architecture.md), the
[API contract](docs/api.md), and the [subscription example](examples/subscribe/).

## Delivery performance

The product's measurement boundary is message ingestion to consumer delivery,
independent of the time an application spends opening a page or doing other work.
The repository includes a reproducible loopback benchmark through the actual
runner, normalization, rules, hub, HTTP SSE, SDK and consumer dequeue:

```sh
go test ./internal/runner -run '^$' -bench '^BenchmarkDispatchToConsumer$' -benchmem
```

Its starting point is a decoded gateway dispatch. Discord/network delay,
Chrome/CDP receipt, source decompression/backlog, real disk I/O and application
actions are outside that benchmark. `latencyMs` is cross-clock message age, not a
service processing metric. Read the [measurement definitions and
limitations](docs/performance.md) before interpreting results.

There is no established production latency guarantee yet. Synchronous capture
audit/diagnostic writes, source continuity, multi-channel delivery and sustained
load remain reliability work. The benchmark provides a local baseline rather
than proof of production p99 behavior.

## Optional browser demonstration

The [open-url example](examples/open-url/) is a standalone program, built and
run separately from the service. It subscribes through the same public client as
any consumer, defaults to dry run, and requires `--execute` for navigation. Its
URL restrictions, freshness limit and duplicate policy are example application
decisions, not restrictions on Discord messages or links published by this
service.

## Run in the background on macOS

Keep foreground capture stopped before loading the agent:

```sh
./bin/guildtap install-agent --config guildtap.yaml
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.guildtap.plist
```

`install-agent` records the executable's current absolute path and the absolute
configuration path. Run it from the built binary rather than `go run`. Under
launchd, relative YAML paths resolve against the agent's working directory, so
use absolute paths or `~/` for `browser.profileDir` and `log.eventsFile`.
`browser.chromePath` must name an absolute executable inside the Chrome app
bundle and does not expand `~`.

The agent restarts failed capture at most once every ten seconds. Its template
is [launchd.plist.tmpl](cmd/guildtap/launchd.plist.tmpl). The plist is written
only by `install-agent`, so after updating Guildtap run `install-agent` again,
then `bootout` and `bootstrap` the agent, to pick up changed arguments such as
the rotating `--log-file`.

| Operation | Command |
|---|---|
| Restart after replacing binary/config | `launchctl kickstart -k gui/$(id -u)/com.guildtap` |
| Stop and unload | `launchctl bootout gui/$(id -u)/com.guildtap` |
| Inspect | `launchctl print gui/$(id -u)/com.guildtap` |

Keep the Mac awake and disable Memory Saver in the dedicated profile for reliable
background observation. Setup choices do not replace channel/recovery testing.

## Local state and compatibility

| Path | Purpose |
|---|---|
| `~/.local/share/guildtap/chrome-profile/` | Authenticated Discord capture profile |
| `~/.local/share/guildtap/events.jsonl` | Full published-event audit log, mode `0600` |
| `~/.local/share/guildtap/logs/` | Background agent log `guildtap.log`; launchd's `stdout.log` and `stderr.log` get only startup errors, the error the agent exits with, and panics |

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
