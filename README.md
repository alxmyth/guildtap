# Guildtap

A local service that publishes messages from selected Discord channels to other
programs. Subscribe over Server-Sent Events (SSE), or use the public Go client.
Consumer applications decide what to do with each message.

```text
Discord → capture → normalization and optional tags → SSE → your application
```

The service publishes message content, structured embeds/buttons/attachments,
extracted links, source identity, timestamps, and connection/health information.
It does not select website destinations or execute consumer callbacks. Browser
opening is a separately built [example consumer](examples/open-url/).

The current capture implementation observes Discord in a dedicated Chrome
profile. That ingestion browser is separate from any browser a consumer opens.
The SDK itself has no Chrome, Discord-client, YAML, or third-party dependencies.

Use this software at your own risk. Discord may restrict or revoke access
to its services at its discretion, including as a result of using it.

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
If you customize the capture profile or executable in YAML, pass matching
`--profile` and `--chrome` arguments to `login`.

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

Run the complete metadata-only consumer example:

```sh
go run ./examples/subscribe --endpoint http://127.0.0.1:7777/events
```

It demonstrates the subscription lifecycle without browser actions or website
logic. For any other language, use the same [HTTP/SSE contract](docs/api.md).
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

The watcher binary contains no `act` command. Build or run the standalone
[open-url example](examples/open-url/) separately. It subscribes through the same
public client as any consumer, defaults to dry run, and requires `--execute` for
navigation. Its URL restrictions, freshness limit and duplicate policy are
example application decisions, not restrictions on Discord messages or links
published by this service.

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
is [launchd.plist.tmpl](cmd/guildtap/launchd.plist.tmpl).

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
| `~/.local/share/guildtap/logs/` | Background agent stdout/stderr |

Fresh installs use the `guildtap` state directory. When the legacy
`~/.local/share/discord-watch` directory exists, defaults consistently reuse it,
even if a new `guildtap` directory also exists. Existing explicit configuration
paths are preserved; authenticated profiles are never moved automatically.

The profile contains authenticated session data. Event streams and full audit
logs contain message content, account/server/channel identifiers and URLs,
including query parameters. Health responses and diagnostic logs also identify
sources. The API has no authentication: local programs can read it. The debug
port is also accessible to local processes. See the [API access boundary](docs/api.md).

Current audit and agent
logs are not automatically rotated.

Keep profiles, private configs, captured messages and their rotated
copies out of public uploads. Use synthetic IDs, names, timestamps and
`example.com` URLs in shared fixtures and reports; replacing only message text
can leave identifying metadata or private URL parameters behind.

Consumers using the Go SDK can keep the existing `client.Message` and nested
aliases; the authoritative schema now lives in public `event`. The wire remains
schema 1. The canonical Go module path is `github.com/alxmyth/guildtap`.
Repository creation and release publication are separate steps; until it is
published, an external application can use this checkout with a local replacement:

```sh
go mod edit -require=github.com/alxmyth/guildtap@v0.0.0
go mod edit -replace=github.com/alxmyth/guildtap=/absolute/path/to/guildtap
```

Import `github.com/alxmyth/guildtap/client` and
`github.com/alxmyth/guildtap/event`.

Older configurations may contain an ineffective notification block:

```yaml
alerts:
  ntfyUrl: ""
  repeatInterval: 15m
```

Remove the entire `alerts` block before using `check-config` with this version.
Those settings never sent notifications and are no longer accepted. Notifications
belong in consumers subscribing to message or health events. Existing scripts
using `discord-watch act` should use the separate open-url example instead.

Browser timings describe example actions rather than service-delivery guarantees.
