# Service and consumer boundaries

`guildtap` offers Discord message subscriptions. Its stable integration
surface is the SSE protocol and the public `event` and `client` Go packages.

```text
Dedicated Discord capture Chrome
  → gateway decoding
  → watched-channel selection
  → generic message normalization and optional rule tags
  → internal hub and bounded replay
  → local HTTP SSE
  → consumer subscription client
  → consumer-owned processing and side effects
```

## Ownership

| Component | Owns |
|---|---|
| `cmd/guildtap` and `internal/` | Source capture/recovery, configuration, normalization, generic filtering, publication and health |
| `event/` | Public schema-1 wire payloads and nested values |
| `client/` | SSE transport, decoding, reconnect/resume, continuity notifications and bounded delivery |
| `examples/subscribe/` | Minimal metadata-only subscription lifecycle |
| `examples/open-url/` | Demonstration source/URL authorization, freshness, cooldown and browser navigation |
| Consumer applications | Business decisions, external integrations, application acknowledgements, retries and durability |

The service never calls an application callback or an example action. The
browser demonstration is a separate executable with its action/opener packages
inside the example's `internal` tree. Go's internal-package visibility prevents
the service and SDK from importing those implementations. The example reuses
repository Chrome/CDP helpers for browser mechanics, while its Discord access
goes exclusively through the public SDK. Those internal helpers mean it cannot
be copied out of this module; `examples/subscribe/` can.

The SDK and event package depend only on the Go standard library. No in-process
capture library, native plugin loader, hosted tenancy or action execution API is
part of this interface. Applications in any language can use HTTP/SSE directly.

## Data versus application policy

Normalization retains the original message content and structured embeds,
components and attachments, and extracts HTTP(S) links without deciding which
link an application should follow. A page link, an image and a sign-up link can
all occur in the same message. Consumers retain that context when making their
own decisions. Extracted free-text links trim trailing punctuation; original
content and structured URL fields remain available.

In particular, query-bearing embed URLs are retained by the subscription
contract. The open-url example's refusal to navigate query-bearing URLs is local
demo policy. URL canonicalization, site-specific constraints and automatic
navigation do not belong in capture or the SDK.

Rule tags are generic server-side subscription aids. The service publishes
watched messages even when no rule matches. Consumers may request a subset of
configured tags or apply their own filters after receiving events.

## Delivery and isolation

Each service subscriber has an independent bounded queue. A stalled subscriber
is evicted with overflow/replay information; arbitrary consumer work does not
run on capture goroutines. Across SSE, each client decodes its own values, so
consumer mutation cannot change another consumer's events or the server replay
buffer. The internal hub remains private.

The SDK delivers to a caller-owned bounded channel and stops with
`ErrSlowConsumer` if that channel is full. Applications must handle subscription
termination and cancellation, and must not wait for the SDK to close the channel.
Cursor advancement means buffered delivery, never acknowledgement of a completed
application operation.

Replay is limited, in memory and process-scoped. Gaps, restarts and replay flags
are exposed; consumers choose their own replay/freshness policy. Source capture
currently handles message creation, not edits or a historical message API.
Source continuity and comprehensive channel coverage remain validation work.

Capture opens one Discord tab per configured guild, all in one window, and
parks each on the first channel in that watch entry. Other configured channels
are published when their dispatches arrive, but coverage depends on Discord's
web-client subscriptions. Adding a channel to the configuration does not itself
prove delivery. Gateway health and observed-message history are separate from
channel coverage.

## Performance scope

[Delivery measurements](performance.md) separate decoded-message delivery from
source/browser/decoder time and from application processing. Synchronous audit
and capture diagnostic writes can still delay subsequent messages. Isolation
from consumer actions does not eliminate these source-side latency risks.
