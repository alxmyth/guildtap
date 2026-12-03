# Subscription API

The API listens on `api.listen` (default `127.0.0.1:7777`, loopback only).
Every request must carry a `Host` header of `127.0.0.1`, `localhost`, `[::1]` or the configured loopback listen IP, bare or with the listen port; anything else gets `403 forbidden host` (a DNS-rebinding guard).
No CORS headers are sent.

There is no API authentication. Local programs that can connect to the listener
can read full message payloads from `/events` and source metadata from `/health`.
Host validation and absent CORS headers are browser-facing guards,
not access control for local clients. Keep the listener local and treat stream
exports and health snapshots as potentially private data.

## `GET /events`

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
data: {"schema":1,"type":"status","state":"ok","bootId":"abc123","gap":false,"replayed":0,"cursor":"abc123-41"}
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
`gap: true` means some events may have been lost: the ID was not issued by this boot, events fell out of the buffer or aged past `replayMaxAge`, or more than 240 were due, of which only the newest 240 are replayed. The buffer holds events for every rule, so a subscriber that filters by rule can see `gap: true` when the lost events were ones it would not have received.
Replay never survives a restart: each start has a new `bootId` and an empty buffer, so a `bootId` different from the last one you saw means the service restarted.
Without `Last-Event-ID` nothing is replayed and `gap` is false.

`cursor` in the first status frame is the newest event ID when the connection was made.
A client that receives no event should reconnect with it as `Last-Event-ID`; otherwise a message published in between is missed without a `gap`.
When `replayed` is above zero, use the ID of the last event actually received instead: the replayed events end at or before `cursor`.

**Overflow.** If 256 events queue up unread for one client, the server sends `event: overflow` with `{"lastId":"<last delivered id>"}` and ends the stream.
Reconnect with that value as `Last-Event-ID` to replay what was dropped, if it is still buffered and younger than `replayMaxAge`.

**Message events** (`type: "message"`):

| Field | Meaning |
|---|---|
| `id` | `<bootId>-<seq>`, the same as the frame's `id:` line; `seq` is arrival order, not creation order |
| `messageId` | Discord message ID |
| `createdAt` | When Discord created the message (from its ID) |
| `receivedAt` | When the decoded gateway dispatch reached Guildtap; after source decompression and its decoded queue |
| `latencyMs` | `receivedAt − createdAt`; cross-clock diagnostic message age, potentially negative, rather than service delivery latency |
| `replayed` | `true` on replayed copies |
| `guild`, `channel` | `{id, name}` |
| `author` | `{id, name, bot}` |
| `content`, `contentText` | Raw Discord markup, and the same with role, user and channel mentions replaced by names. Text in Components V2 text displays and in forwarded messages is not decoded: such messages arrive with these fields empty, and rule patterns cannot match that text |
| `embeds` | `[{title, url, description, fields: [{name, value}], footer}]`; `url` is empty unless it is http(s) |
| `components` | Link buttons with an http(s) URL, including those beside a section, flattened: `[{label, url}]` |
| `attachments` | `[{filename, url, contentType}]`; `url` is empty unless it is http(s) |
| `links` | http(s) URLs from the content, embed URLs, descriptions and field values, link buttons and attachments, deduplicated in first-seen order; other schemes are dropped. Embed titles, field names, footers and the replied-to message are not scanned (see below) |
| `mentions` | `{roles: [{id, name}], everyone}` |
| `referencedMessage` | `{messageId, content}` of the message replied to, or `null` |
| `matchedRules` | Names of the config rules that matched |
| `schema` | `1`; fields are only ever added, and a breaking change bumps it |

URLs in free text are found by pattern.
Trailing punctuation, Markdown emphasis and spoiler markers (`*`, `~`, `|`, and `_` when one also directly precedes the URL) and unbalanced closing brackets are cut off, so a URL that really ends in one of these loses it.
Treat every URL as untrusted input, and parse it before use.

**Status events** (`type: "status"`): `{schema, type, id, at, state, previous, reasons: [{guildId, reason}], since}`, sent on every change of the overall state; `since` equals `at`.

All timestamps are in UTC.

## `GET /health`

JSON, `200` when `state` is `ok` and `503` otherwise, with the same body either way:

| Field | Meaning |
|---|---|
| `schema`, `bootId` | As in events |
| `state`, `since`, `reasons` | Overall state, when it was entered, and why it is not `ok`, as `[{guildId, reason}]`; when Chrome is unreachable, the only entry has an empty `guildId` |
| `guilds` | Per guild ID: `{state, reason, lastFrame, lastHeartbeatAck}`, without `reason` when there is none; `lastFrame` and `lastHeartbeatAck` are `0001-01-01T00:00:00Z` before the first one |
| `channels` | Channels observed since this process started: `{lastMessageId, lastMessageAt}`; `lastMessageAt` is capture receipt time, not Discord creation time |
| `latencyMsRecent` | The last 20 `latencyMs` values |
| `subscribers` | Connected `/events` clients |

A channel absent from `channels` has not produced a captured message in this
process. The map does not enumerate configured channels or establish continuous
delivery. Overall health describes gateway readiness/liveness, not verified
coverage of each channel.

Every start, including a launchd restart, answers 503 until every guild has connected: `starting` until the first one does, `degraded` while only some have.
`curl -s` exits 0 on a 503, so a script that needs the difference should use `curl -sf` or `curl -s -o /dev/null -w '%{http_code}\n'`.

## States

Overall `state`:

| State | Meaning |
|---|---|
| `down` | Chrome is unreachable, or every guild has been reconnecting for over 2 minutes |
| `needs_user` | A guild needs a person, for example a watched channel or guild disappeared; reported even before any guild has connected |
| `starting` | No guild has connected since the process started |
| `degraded` | Some guild is `connecting`, `reconnecting` or `degraded`; recovery is automatic |
| `ok` | Every configured guild's gateway session satisfies the readiness/liveness checks |

Per guild, `state` is one of `connecting`, `ok`, `reconnecting`, `degraded` or `needs_user`.

`needs_user` does not clear on its own: it lasts until Guildtap restarts.
Fix the cause, then restart the service (`launchctl kickstart -k gui/$(id -u)/com.guildtap` under the launch agent).
Its guild reasons, below, are fixed values. The reasons of other states are diagnostic text that may change:

| Reason | Meaning |
|---|---|
| `channel_lost:<channelId>` | A watched channel was deleted |
| `guild_lost` | The account left or was removed from a watched guild |
| `unsupported_gateway` | Discord's gateway uses an encoding or compression Guildtap cannot decode; reloading will not help |

## Consumer contract

- Dedup on `messageId`: replays and reconnects can repeat events.
- Check `createdAt` against your own staleness threshold before acting.
- Treat Guildtap as `down` when `/health` cannot be reached.

## Go packages

The public Go packages are `github.com/alxmyth/guildtap/event` (schema) and
`github.com/alxmyth/guildtap/client` (subscription transport). See the
[subscription example](../examples/subscribe/) for cancellation and stream-error
handling, and [delivery measurements](performance.md) for timestamp boundaries.
