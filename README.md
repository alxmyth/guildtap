<p align="center">
  <img src="docs/logo.svg" alt="" width="128" height="128">
</p>

<h1 align="center">Guildtap</h1>

<p align="center">
  Turn new Discord messages into events your own tools can use.
</p>

<p align="center">
  <a href="https://github.com/alxmyth/guildtap/actions/workflows/ci.yml"><img src="https://github.com/alxmyth/guildtap/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://pkg.go.dev/github.com/alxmyth/guildtap"><img src="https://pkg.go.dev/badge/github.com/alxmyth/guildtap.svg" alt="Go Reference"></a>
</p>

Guildtap turns Discord channels you already have access to into a feed for your
own tools, even when you’re a regular server member. It uses a Discord user
account signed in to Chrome, not a bot (see the [warning](#check-the-fit)), and
streams new messages as JSON. Run one local service and subscribe from several
tools using Server-Sent Events (SSE) over HTTP or the Go client.

## What you can build

- **Announcement alerts.** Have a script notify you when a release channel
  posts or a message mentions a role you follow.
- **A local feed or dashboard.** Have your app’s backend combine updates from
  several servers and display the channel, author, message text, and links.
- **A workflow trigger.** Have a script react to a new post announcing a
  release. Optional rules can tag messages by channel, author, role mention, or
  text so each subscriber can select what it needs.

Each message event includes the text, embeds, attachments, link buttons, and
extracted URLs, along with source names and IDs. Your application decides how to
display that data or what action to take.

## Check the fit

Run Guildtap on **macOS with Google Chrome**. It is developed and tested on
macOS, and CI runs only there. `install-agent` writes a launchd agent, so it
works only on macOS. Elsewhere, `login`, `run` and `spike` fall back to
`google-chrome` on `PATH`, or Chrome's usual folder on Windows, but they are
untested and unsupported there. The service keeps a
dedicated Chrome window open with one tab per server, up to four servers. Keep
the Mac awake to reduce capture interruptions. Building from source requires
**Go 1.27.1 or later**.

Guildtap captures live message creation. Message edits and historical backfill
are outside the feed. Channel coverage depends on what Discord delivers to its
web client, so verify each channel you rely on. Reconnecting subscribers can
recover buffered events and detect gaps in replay. By default, Guildtap keeps
the last 200 events in memory and replays events up to 60 seconds old. The
buffer resets on restart.

> [!WARNING]
> Guildtap reads Discord through a user account signed in to a dedicated Chrome
> profile. It is not a Discord bot. **Discord's rules prohibit self-bots and
> scraping without its written consent, and accounts can be terminated for
> breaking them.** Use Guildtap at your own risk, with an account you can afford
> to lose.
>
> Guildtap is not affiliated with or endorsed by Discord.
>
> Local programs can read the unauthenticated feed and access
> Chrome’s debug port for the signed-in profile. The local event log contains
> full message payloads. See [local state and privacy](docs/operations.md#local-state-and-privacy).

## Quick start

1. Clone the repository, build Guildtap, and copy the example configuration.

   ```sh
   git clone https://github.com/alxmyth/guildtap.git
   cd guildtap
   go build -o bin/guildtap ./cmd/guildtap
   cp guildtap.example.yaml guildtap.yaml
   ```

2. In Discord, enable Developer Mode under **Settings → Advanced**. Right-click
   the server and channel to copy their IDs. In `guildtap.yaml`, put those IDs
   under `watch` and update the example rule’s channel ID or remove the `rules`
   block. Complete any server membership screening in Discord.

3. Validate the configuration before opening Chrome. Look for
   `configuration valid`.

   ```sh
   ./bin/guildtap check-config
   ```

4. Sign in to Discord in Guildtap’s Chrome profile.

   ```sh
   ./bin/guildtap login
   ```

   After signing in, quit that Chrome with **⌘Q** or press **Ctrl-C** in the
   terminal. Closing the window alone can leave the profile in use and delay
   startup.

5. Start capture.

   ```sh
   ./bin/guildtap run
   ```

6. In another terminal, open the event stream. Send a test message in each
   watched channel where you can post, or wait for a new one. Look for an
   `event: message` frame and its JSON `data:` line.

   ```sh
   curl -N http://127.0.0.1:7777/events
   ```

   Press **Ctrl-C** to close the stream, or open another terminal to check
   connection status with `curl -si http://127.0.0.1:7777/health`. HTTP 200
   indicates gateway readiness. For HTTP 503, check `state` and `reasons` in
   the response for details. Check the event stream to verify coverage for
   each channel.

## Connect your project

- **HTTP/SSE.** Subscribe to `GET /events` over loopback from the same Mac.
  Add `?rules=your-rule` to receive matching messages plus status events. Send
  `Last-Event-ID` on reconnect to request recent buffered events. See the
  [subscription API](docs/api.md) for the JSON schema and replay behavior.

  With `jq` installed, you can make a simple local feed that prints one JSON
  record per message with the channel, author, and readable text.

  ```sh
  curl -NsS http://127.0.0.1:7777/events |
    jq -Rc --unbuffered '
      select(startswith("data: ")) | ltrimstr("data: ") | fromjson
      | select(.type == "message")
      | {channel: .channel.name, author: .author.name, text: .contentText}
    '
  ```

- **Go.** In a project using Go 1.27.1 or later, run
  `go get github.com/alxmyth/guildtap@latest` and import
  `github.com/alxmyth/guildtap/client`. The client uses only the Go standard
  library and handles reconnects, resume, and replay gap reports. If its
  output channel fills, the subscription ends with `client.ErrSlowConsumer`.

  To try the client, run `go run ./examples/subscribe` from the Guildtap
  repository with the service running. It prints event metadata such as
  message IDs and connection state. See the code and usage in the
  [subscription example](examples/subscribe/).
- **Actions.** The [open-url example](examples/open-url/) shows how a separate
  consumer can act on a matching message. It starts in dry-run mode and opens
  an approved URL in a separate Chrome profile when execution is enabled.

For actions that should happen once, deduplicate by `messageId` and decide
whether replayed or stale messages should trigger them. Treat Discord content
and links as untrusted input.

## Further reading

- [Operator guide](docs/operations.md) for configuration, commands, diagnostics,
  and local files.
- [Run in the background on macOS](docs/operations.md#run-in-the-background-on-macos)
  using launchd.
- [Architecture](docs/architecture.md) for how capture and subscribers fit
  together.
- [Delivery measurements](docs/performance.md) for the local benchmark and its
  scope.
- [Changelog](CHANGELOG.md) and [how releases are published](docs/releasing.md).
- [Contributing](CONTRIBUTING.md) and [security reporting](SECURITY.md).

## License

[MIT](LICENSE)
