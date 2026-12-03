# Guildtap operator guide

The [quick start](../README.md#quick-start) covers installation, Discord login,
and checking that your first message reaches the stream.

## Configuration

`run` and `check-config` read `guildtap.yaml` from the current directory by
default. Pass `--config PATH` to use a different file. Guildtap rejects unknown
keys. See the [example configuration](../guildtap.example.yaml).

| Key | Default | Meaning |
|---|---|---|
| `watch[].guildId` | required | A server to watch; at most 4. Direct messages (`@me`) are not supported. |
| `watch[].channelIds` | required | Channels to watch. List each channel once. Guildtap opens the server tab on the first channel in the list. |
| `rules[].name` | required | Tag added to matching messages: lowercase letters, digits and `-` |
| `rules[].channelIds` | | Match messages in any of these watched channels |
| `rules[].authorIds` | | Match messages from any of these users |
| `rules[].roleIds` | | Match messages that mention any of these roles |
| `rules[].pattern` | | Match a [Go regular expression](https://pkg.go.dev/regexp/syntax) against the message text, embed titles, descriptions, fields and footers, and button labels |
| `api.listen` | `127.0.0.1:7777` | Listen address; must be loopback |
| `api.replayBufferSize` | `200` | Events kept in memory, 1–255. Each reconnect replays at most 240. |
| `api.replayMaxAge` | `60s` | Oldest event a reconnecting client is sent |
| `browser.chromePath` | Chrome's standard location | Chrome executable |
| `browser.profileDir` | `~/.local/share/guildtap/chrome-profile` | Capture profile |
| `browser.debugPort` | `9223` | Chrome's debug port; must differ from the API port |
| `log.eventsFile` | `~/.local/share/guildtap/events.jsonl` | Audit log of every published event |

For `replayBufferSize`, `replayMaxAge` and `debugPort`, 0 or omitted means the
default.

A rule needs at least one criterion and matches when all of its criteria match.
Guildtap publishes captured messages from all watched channels and adds the
names of matching rules to `matchedRules`. A subscriber can request
`GET /events?rules=a,b` to receive messages that match either rule. Status events
are always included. Guildtap expands `~/` in `profileDir` and `eventsFile`.

## Commands

| Command | Purpose |
|---|---|
| `run` | Capture and serve the API. `--log-file PATH` writes a rotating log instead of stderr |
| `login` | Open the capture profile at Discord's login page |
| `check-config` | Validate the configuration and exit |
| `install-agent` | Write the macOS launch agent (see [background setup](#run-in-the-background-on-macos)) |
| `spike` | Diagnose capture. Pass `--window GUILD_ID/CHANNEL_ID` for each target. Appends to `spike.jsonl` in the current directory, or to `--out PATH`. `--separate-windows` opens each server in its own window instead of a tab, to compare the layouts. |
| `version` | Print the version |

`login` and `spike` take `--profile`, `--chrome` and `--port` (default 9223). If
you change the capture profile, Chrome executable or debug port in the
configuration, pass the same values to them.

`login` and `spike` use the same profile and debug port as `run`, so stop the
service first, for example to sign in again when the Discord session expires.
Press Ctrl-C in a foreground `run`. For the launch agent, use the `bootout`
command [below](#run-in-the-background-on-macos), because launchd restarts an
agent that is only killed. Then load it again with `bootstrap`.

`spike` records full message-create and message-update payloads from any
channel the gateway session delivers. It prints author names and message
excerpts. Keep the captured terminal output and the unrotated `spike.jsonl`
file private.

For a channel where you can only read, wait for a new post and check the event
stream or the `channels` map in `/health`. An entry confirms Guildtap has
captured a message from that channel since startup. For connection failures
and required user actions, see the [health states](api.md#states).

## Run in the background on macOS

Stop any foreground `run`, then install and load the launch agent.

```sh
./bin/guildtap install-agent --config guildtap.yaml
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.guildtap.plist
```

Run `install-agent` from the built binary so the plist records a persistent
binary path. The command validates the configuration and records its absolute
path. launchd starts the agent in a different working directory. Use absolute
paths or `~/` for `browser.profileDir` and `log.eventsFile`. Use the full
absolute path to the executable inside the Chrome app bundle for
`browser.chromePath`.

launchd restarts the agent when it exits, at most once every ten seconds. The
agent's definition is [launchd.plist.tmpl](../cmd/guildtap/launchd.plist.tmpl).
If the binary path, configuration path, or plist template changes, run
`install-agent` again and use `bootout` followed by `bootstrap` to load the
updated definition.

| Operation | Command |
|---|---|
| Restart after updating the binary or configuration at its existing path | `launchctl kickstart -k gui/$(id -u)/com.guildtap` |
| Stop and unload | `launchctl bootout gui/$(id -u)/com.guildtap` |
| Inspect | `launchctl print gui/$(id -u)/com.guildtap` |

Keep the Mac awake and turn off Memory Saver in the capture profile to reduce
interruptions. Memory Saver can unload background tabs. Guildtap reopens a
closed or unloaded tab, and messages can be missed while it reconnects. Test
channel coverage and recovery after reconnects or sleep.

## Local state and privacy

| Path | Contents |
|---|---|
| `~/.local/share/guildtap/chrome-profile/` | The logged-in Discord capture profile |
| `~/.local/share/guildtap/events.jsonl` | Every published event, mode `0600` |
| `~/.local/share/guildtap/logs/` | The agent's log, `guildtap.log`. launchd's `stdout.log` and `stderr.log` get only startup errors, the error the agent exits with, and panics |

The profile contains authenticated session data. Event streams and full audit
logs contain message content, account/server/channel identifiers and URLs,
including query parameters. Health responses and diagnostic logs also identify
sources. Local processes can access the debug port and read the unauthenticated
API. See the [API access boundary](api.md).

`events.jsonl` and the agent's `guildtap.log` each rotate before a write would
cross 64 MiB, replacing their previous `.1` copy. Normal rotation keeps each
pair near 128 MiB. An oversized record or rotation failure can exceed that
target. Failed rotation preserves records by continuing to append. launchd
does not rotate `stdout.log` or `stderr.log`. `guildtap run --log-file PATH`
gives a foreground run the same rotating log. Foreground runs default to stderr.

The repository ignores `guildtap.yaml`, JSONL and log files with their rotated
copies, and build output. These rules do not cover every custom runtime path or
exported archive, and do not remove files from Git history. Keep profiles, private configs, captured messages and their rotated
copies out of public uploads. Use synthetic IDs, names, timestamps and
`example.com` URLs in shared fixtures and reports; replacing only message text
can leave identifying metadata or private URL parameters behind.

## Upgrading from discord-watch

Guildtap was previously named discord-watch. Skip this section unless you used
a build under that name.

- When `~/.local/share/discord-watch` exists, the default paths above stay
  there, even if `~/.local/share/guildtap` also exists, and so does the open-url
  example's action profile. Explicit paths in your configuration are kept, and
  an authenticated profile is never moved automatically.
- The default configuration file is now `guildtap.yaml`. Rename
  `discord-watch.yaml` or pass `--config`.
- Remove any `alerts` block (`ntfyUrl`, `repeatInterval`) so the configuration
  passes validation. To send notifications, subscribe to message or status
  events from your own program.
- The `act` command is gone; use the [open-url example](../examples/open-url/).
- The launch agent is now `com.guildtap`. Unload the old one with
  `launchctl bootout gui/$(id -u)/com.discord-watch`, delete
  `~/Library/LaunchAgents/com.discord-watch.plist`, then run `install-agent`.
