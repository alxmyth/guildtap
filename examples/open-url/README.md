# Open an approved URL from a Discord subscription

This optional application demonstrates a consumer-owned browser action. It
subscribes through the public `client` package; the Discord service does not
import, register, or execute it. Its action policy lives in this directory.
Other consumers can implement unrelated actions without these packages.

The example imports Guildtap's `internal` packages to control Chrome, so it
builds only inside this repository. To write a consumer in your own module,
start from the [subscription example](../subscribe/).

Start Guildtap separately, then run this example from the repository root.
Replace the three IDs with a test guild, channel, and message author you trust:

```sh
go run ./examples/open-url \
  --guild YOUR_GUILD_ID \
  --channel YOUR_CHANNEL_ID \
  --author YOUR_AUTHOR_ID \
  --url https://example.com/
```

This defaults to dry run and does not start Chrome. A fresh message from the
configured author and channel containing `https://example.com/` produces a
`dry_run` result. Add `--rules test-announcement` if that rule exists in your
Guildtap configuration and you want to filter the subscription. Run
`go run ./examples/open-url --help` for all flags.

To enable navigation, restart the same command with `--execute`. For a separate
binary, build with `go build -o ./bin/open-url ./examples/open-url` and invoke
`./bin/open-url` with the same flags.

Execution starts a separate Chrome profile at
`~/.local/share/guildtap/action-profile`, debug port `9224`, and prepares an
idle window before connecting to the event stream. `--port` cannot be 9223, the
capture profile's default debug port; if your capture configuration uses
another port, keep the two apart yourself. The first approved alert
navigates that warm window; later actions for the same URL focus it without
reloading. A different destination requires a separate process. The capture
profile and its Discord windows are kept separate. This example profile does
not inherit website logins from ordinary Chrome. A `--profile` that resolves to
a default capture profile location is refused. Closing the example closes only
the Chrome instance it launched.

Only live messages from the configured guild, channel, and author whose `links`
contain the approved URL are eligible. The destination is chosen by the operator,
not by a message sender. It must be HTTPS without credentials, an explicit port,
query parameters, or fragment. Ordinary browser redirects after navigation still
apply. Query-bearing links are preserved by the Discord service and SDK; this
example's URL restriction is application policy. Adapting it to another site
requires reviewing that site's URL semantics and destination authorization.

Defaults are a 10-second maximum message age, one-minute destination cooldown,
three-second action timeout, and 16 pending actions. `--max-age`, `--cooldown`,
`--timeout`, and `--queue` change those limits. Messages up to two seconds ahead
of the local clock are tolerated. Replayed, stale, and duplicate messages are
skipped. A handler failure or timeout is reported as `uncertain` and is not
automatically retried.

The example pauses admission when the stream reports an unhealthy source or
disconnects, and checks readiness again before opening the browser. An action
refused by that second check is reported as `rejected` without starting the
destination cooldown, because no browser command was sent. Queue and
result buffers are bounded; overflow is visible. Duplicate suppression is
process-local, so restarting can miss pending actions or permit a repeated
announcement. No exactly-once browser guarantee is made. A timed-out handler
that ignores cancellation retains its execution slot until it returns; process
shutdown can leave that one goroutine alive until exit.

Diagnostics use a bounded asynchronous queue so stalled stdout cannot delay
health changes or action admission. Overflow drops diagnostics, with cumulative
counts exposed in a `diagnostics_dropped` record when output recovers. Shutdown
waits at most 250 ms for diagnostic flushing. A writer that ignores cancellation
can leave one logging goroutine blocked until process exit.

JSON output includes admission/outcome reasons, queue time, browser-command
duration, and total time from the SDK's local frame receipt. `browser_event`
records provide request/main-frame navigation evidence for the approved URL.
These measure application work separately from service-to-consumer delivery.
Command completion does not mean the page loaded or accepted a request.
Guildtap's `latencyMs` is a separate cross-clock message-age diagnostic.

Discord content, embeds, links, attachment filenames, and names are untrusted.
An application's source/destination authorization, idempotency, output escaping,
and side effects are its own responsibility. Never interpolate message content
into executable commands. This example uses structured diagnostics and never
logs a received message body or its arbitrary URLs; the approved operator URL
does appear in its diagnostics. Keep Chrome's debugging ports and SSE endpoint
restricted to your local machine.
