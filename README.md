# discord-watch

Publishes new messages from watched Discord channels as a local Server-Sent Events (SSE) stream, so other programs can act on release alerts within a second.
It watches the Discord web client running in a dedicated Chrome profile and is read-only: it never posts, reacts or otherwise acts in Discord.

Use this software at your own risk. Discord may restrict or revoke access
to its services at its discretion, including as a result of using it.

Requirements: macOS (for the launchd agent), Go 1.27 or later, and Google Chrome (default location `/Applications/Google Chrome.app`; otherwise set `browser.chromePath` to the executable inside the app bundle, as in step 4).

## Setup (macOS)

1. **Discord account.** Choose the Discord account the watcher will use.
   Join the servers you want to watch and complete their membership screening by hand.
2. **Build.**

   ```sh
   go build -o ~/.local/bin/discord-watch ./cmd/discord-watch
   ```

3. **Log in once.**

   ```sh
   ~/.local/bin/discord-watch login
   ```

   Log in to Discord in the Chrome window that opens, then quit that Chrome (or press Ctrl-C).
   `run` refuses a profile that another Chrome still has open, and then waits 30 s before trying again.
   `login` uses the profile `~/.local/share/discord-watch/chrome-profile`, the same default as the config's `browser.profileDir`.
   If you set a different `browser.profileDir` or `browser.chromePath`, pass the same values to `login` with `--profile` and `--chrome`.
4. **Configure.** Copy `discord-watch.example.yaml` to `discord-watch.yaml` and fill in the guild and channel IDs.
   To copy an ID, turn on Developer Mode (Discord settings → Advanced), then right-click the server or channel → Copy Server ID or Copy Channel ID.
   - Keep `browser.profileDir` and `log.eventsFile` absolute or starting with `~/`, and `browser.chromePath` absolute (it gets no `~` expansion).
     Relative paths resolve against the directory the process starts in, which under launchd is not this repository.
   - `browser.chromePath` names the executable inside the app bundle, such as the default `/Applications/Google Chrome.app/Contents/MacOS/Google Chrome`, never the `.app` itself, which `run` cannot start.
   - `install-agent` (step 6) refuses a config that breaks these rules, so a mistake shows up there rather than as an agent that exits at startup and restarts every 10 s.
   - Keep `api.listen` on `127.0.0.1`, `localhost` or `[::1]`: requests to any other loopback address are refused with 403.
     The examples here assume the default, `127.0.0.1:7777`.
5. **Try it in the foreground**, with `curl` in a second terminal:

   ```sh
   ~/.local/bin/discord-watch run --config discord-watch.yaml
   curl -N http://127.0.0.1:7777/events
   ```

   Stop it with Ctrl-C before the next step: the agent cannot start while this copy holds the API port and the Chrome profile.
6. **Keep it running** with a launchd user agent (see [below](#launchd-agent)), from the directory that holds `discord-watch.yaml`:

   ```sh
   ~/.local/bin/discord-watch install-agent --config discord-watch.yaml
   launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.discord-watch.plist
   ```

7. **Keep the Mac and Chrome awake.** In System Settings → Battery → Options (Energy on a desktop Mac), turn on "Prevent automatic sleeping on power adapter when the display is off".
   In the dedicated Chrome profile, turn Memory Saver off (Settings → Performance).

## launchd agent

`install-agent` checks that the config loads and follows the path rules in step 4, then writes `~/Library/LaunchAgents/com.discord-watch.plist` from [`packaging/launchd.plist.tmpl`](packaging/launchd.plist.tmpl).
The agent runs `discord-watch run --config <absolute path>` with `RunAtLoad`, `KeepAlive` and `ThrottleInterval 10`: launchd starts it at login and restarts it after any exit, at most once every 10 s.

- The plist records the absolute path of the binary you ran `install-agent` from, so run it from the installed binary, never through `go run` (that binary is deleted when it exits).
- A relative `--config` path is resolved against the current directory.
  Leave a `~` path unquoted so the shell expands it.
- Logs go to `~/.local/share/discord-watch/logs/`: `stderr.log` holds the JSON log at info level and above (the agent runs without `--debug`), `stdout.log` anything printed.
  `install-agent` creates the directory owner-only and both files with mode `0600`.
  The files are never rotated: to empty one, truncate it (`: > stderr.log`) rather than delete it, because launchd recreates a missing file with its default mode (running `install-agent` again restores `0600`).

| To | Run |
|---|---|
| Restart, for example after editing the config or rebuilding the binary in place | `launchctl kickstart -k gui/$(id -u)/com.discord-watch` |
| Stop and unload until the next login | `launchctl bootout gui/$(id -u)/com.discord-watch` |
| Uninstall | `bootout` as above, then delete `~/Library/LaunchAgents/com.discord-watch.plist` |
| Point it at another binary or config | `install-agent` again, then `bootout` and `bootstrap` |
| See its state and last exit | `launchctl print gui/$(id -u)/com.discord-watch` |

If the config stops loading after an edit, `run` exits at startup and launchd retries every 10 s until the file is fixed; the reason is in `stderr.log`.
`install-agent` loads the config the same way and also checks its paths, so running it again from the installed binary is a quick check before restarting.

## API

The API listens on `api.listen` (default `127.0.0.1:7777`, loopback only).
Every request must carry a `Host` header of `127.0.0.1`, `localhost` or `[::1]`, bare or with the listen port; anything else gets `403 forbidden host` (a DNS-rebinding guard).
No CORS headers are sent.

There is no API authentication. Local programs that can connect to the listener
can read full message payloads from `/events` and source metadata from `/health`.
Host validation and absent CORS headers are browser-facing guards,
not access control for local clients. Keep the listener local and treat stream
exports and health snapshots as potentially private data.

### `GET /events`

An SSE stream of captured message-creation events from the configured channels,
plus status changes. It does not provide message edits or historical fetching.
Discord's web-client subscriptions determine which channel dispatches reach
capture; a configured channel is eligible for publication, not proof of coverage.

- `?rules=a,b` delivers only `message` events that matched at least one of the listed rules; `status` events are always delivered.
  A name that is not a rule in the config gets `400 unknown rule "x"`.
- `Last-Event-ID: <id>` asks for a replay (below).

On connect the server sends `retry: 500`, then an `event: status` frame without an `id:` line:

All identifiers and timestamps in the examples below are synthetic.

```text
retry: 500

event: status
data: {"bootId":"abc123","gap":false,"replayed":0,"schema":1,"state":"ok","type":"status"}
```

After that, each frame has an `id: <bootId>-<seq>` line and is `event: message` (a message, below) or `event: status` (a change of the overall state), and is flushed as soon as it is published. This message example shows selected payload fields; the full schema follows below:

```text
id: abc123-42
event: message
data: {"schema":1,"type":"message","id":"abc123-42","messageId":"1323802873036800000","createdAt":"2025-01-01T00:00:00Z"}
```

A `: ping` comment arrives every 15 s.
A frame that cannot be written within 10 s (a client that has stopped reading) ends the stream.

**Replay.** With a `Last-Event-ID` from the current boot, the events after it that are still buffered (the last `api.replayBufferSize`, default 200) and younger than `api.replayMaxAge` (default 60 s) are sent first, oldest first, filtered by `rules` like live events.
Replayed message events carry `"replayed": true`, and `replayed` in the first status frame counts the events replayed.
`gap: true` means some events may have been lost: the ID is not from this boot, events fell out of the buffer or aged past `replayMaxAge`, or more than 240 were due, of which only the newest 240 are replayed.
Replay never survives a restart: each start has a new `bootId` and an empty buffer, so a `bootId` different from the last one you saw means the service restarted.
Without `Last-Event-ID` nothing is replayed and `gap` is false.

**Overflow.** If 256 events queue up unread for one client, the server sends `event: overflow` with `{"lastId":"<last delivered id>"}` and ends the stream.
Reconnect with that value as `Last-Event-ID` to replay what was dropped, if it is still buffered and younger than `replayMaxAge`.

**Message events** (`type: "message"`):

| Field | Meaning |
|---|---|
| `id` | `<bootId>-<seq>`, the same as the frame's `id:` line; `seq` is arrival order, not creation order |
| `messageId` | Discord message ID |
| `createdAt` | When Discord created the message (from its ID) |
| `receivedAt`, `latencyMs` | When the watcher saw it, and `receivedAt − createdAt`; the latency mixes two clocks, so it is diagnostic only and may be negative |
| `replayed` | `true` on replayed copies |
| `guild`, `channel` | `{id, name}` |
| `author` | `{id, name, bot}` |
| `content`, `contentText` | Raw Discord markup, and the same with role, user and channel mentions replaced by names |
| `embeds` | `[{title, url, description, fields: [{name, value}], footer}]` |
| `components` | Link buttons with an http(s) URL, flattened: `[{label, url}]` |
| `attachments` | `[{filename, url, contentType}]` |
| `links` | Every http(s) URL from the content, embeds, buttons and attachments, deduplicated in first-seen order; other schemes are dropped |
| `mentions` | `{roles: [{id, name}], everyone}` |
| `referencedMessage` | `{messageId, content}` of the message replied to, or `null` |
| `matchedRules` | Names of the config rules that matched |
| `schema` | `1`; fields are only ever added, and a breaking change bumps it |

**Status events** (`type: "status"`): `{schema, id, at, state, previous, reasons: [{guildId, reason}], since}`, sent on every change of the overall state.

### `GET /health`

JSON, `200` when `state` is `ok` and `503` otherwise, with the same body either way:

| Field | Meaning |
|---|---|
| `schema`, `bootId` | As in events |
| `state`, `since`, `reasons` | Overall state, when it was entered, and why it is not `ok`, as `[{guildId, reason}]` |
| `guilds` | Per guild ID: `{state, reason, lastFrame, lastHeartbeatAck}`, without `reason` when there is none |
| `channels` | Channels observed since this process started: `{lastMessageId, lastMessageAt}`; `lastMessageAt` is capture receipt time, not Discord creation time |
| `latencyMsRecent` | The last 20 `latencyMs` values |
| `subscribers` | Connected `/events` clients |

A channel absent from `channels` has not produced a captured message in this
process. The map does not enumerate configured channels or establish continuous
delivery. Overall health describes gateway readiness/liveness, not verified
coverage of each channel.

Every start, including a launchd restart, answers 503 until every guild has connected: `starting` until the first one does, `degraded` while only some have.
`curl -s` exits 0 on a 503, so a script that needs the difference should use `curl -sf` or `curl -s -o /dev/null -w '%{http_code}\n'`.

### States

Overall `state`:

| State | Meaning |
|---|---|
| `down` | Chrome is unreachable, or every guild has been reconnecting for over 2 minutes |
| `starting` | No guild has connected since the process started |
| `needs_user` | A guild needs a person, for example a watched channel or guild disappeared |
| `degraded` | Some guild is `connecting`, `reconnecting` or `degraded`; recovery is automatic |
| `ok` | Every configured guild's gateway session satisfies the readiness/liveness checks |

Per guild, `state` is one of `connecting`, `ok`, `reconnecting`, `degraded` or `needs_user`.

### Consumer contract

- Dedup on `messageId`: replays and reconnects can repeat events.
- Check `createdAt` against your own staleness threshold before acting.
- Treat the watcher as `down` when `/health` cannot be reached.

## Test a browser action

The `act` command is a separate persistent consumer of `/events`. It binds one
trusted guild, channel and author to one exact approved HTTPS URL. Start the
watcher first. For the owned test channel, replace `YOUR_TEST_AUTHOR_ID` with
the `author.id` of your test message:

```sh
./bin/discord-watch act \
  --guild 1300000000000000001 \
  --channel 1300000000000000002 \
  --author YOUR_TEST_AUTHOR_ID \
  --rules test-announcement \
  --url https://approved.example/
```

This defaults to dry run and does not start Chrome. A fresh test message such as
`Test announcement https://approved.example/` produces a `dry_run` result.
To enable navigation, restart the same command with `--execute`.

Execution starts a separate Chrome profile at
`~/.local/share/discord-watch/action-profile`, debug port `9224`, and prepares an
idle window before connecting to the event stream. The first approved alert
navigates that warm window; later actions for the same URL focus it without
reloading. A different destination requires a separate actor. The capture
profile and its Discord windows are kept separate. This test profile does not
inherit website logins from ordinary Chrome.

Only live messages from the configured guild/channel/author whose `links`
contain the approved URL are eligible. The initial URL must be HTTPS without
credentials, an explicit port, query parameters or fragment; ordinary browser
redirects after navigation still apply. Defaults are a 10-second maximum message
age, one-minute destination cooldown, three-second action timeout and 16 pending
actions. `--max-age`, `--cooldown`, `--timeout` and `--queue` change those limits.
Messages up to two seconds ahead of the local clock are tolerated. Replayed,
stale and duplicate messages are skipped. A handler failure or timeout is
reported as `uncertain` and is not automatically retried.

The actor pauses admission when the stream reports an unhealthy source or
disconnects. Its queue and result buffers are bounded; overflow is visible.
Duplicate suppression is process-local, so restarting can miss pending actions
or permit a repeated announcement. No exactly-once browser guarantee is made.
Closing the actor closes only its dedicated action Chrome.

Diagnostics use a bounded asynchronous queue so a stalled stdout cannot delay
health changes or action admission. Overflow drops diagnostics, with cumulative
counts exposed in a `diagnostics_dropped` record when output recovers. Shutdown
waits at most 250 ms for diagnostic flushing; a writer that ignores cancellation
can leave one logging goroutine blocked until process exit.

JSON output includes admission/outcome reasons, queue time, browser-command
duration and total time from the SDK's local frame receipt. `browser_event`
records provide request/main-frame navigation evidence for the approved URL.
Command completion does not mean a website accepted the user. The
watcher's `latencyMs` remains a separate cross-clock message-age diagnostic.

## Go event client

The public `discord-watch/client` package exposes typed message, status,
connection and overflow events. `client.New(client.Options{URL: endpoint,
Rules: names})` builds a client; `Run(ctx, events)` maintains the SSE connection
and delivers to a caller-owned buffered `chan client.Event`. Run it alongside
the consumer and select on its returned error and your cancellation context.

The client handles retry hints, reconnect cursors, replay/gap handshakes,
heartbeat comments, bounded frames and idle connections. It emits a
`disconnected` event when a connection is lost. A full output channel returns
`client.ErrSlowConsumer`; it never silently drops a message or executes user
callbacks on the stream reader. It does not close the caller's channel.
`Event.ReceivedAt` records local receipt for measuring consumer/action delay.

Applications still own freshness, authorization, idempotency and side effects.
A receipt cursor records delivery to the buffer, not successful processing.
The module currently uses the local import path `discord-watch`; external
experiments can use a Go module `replace` pointing to this checkout until a
canonical repository import path is published.

## Files

| Path | Contents |
|---|---|
| `~/.local/share/discord-watch/chrome-profile/` | The logged-in Chrome session: anyone with this directory has the account |
| `~/.local/share/discord-watch/events.jsonl` | Every published event (mode `0600`, never rotated) |
| `~/.local/share/discord-watch/logs/` | The launchd agent's stdout and stderr |

Chrome's debug port (`browser.debugPort`) listens on loopback only, but any local process can reach it, and through it the logged-in session.
Keep the authenticated profile, captured messages and terminal output private.
Use synthetic identifiers and example.com URLs in shared fixtures and reports.
