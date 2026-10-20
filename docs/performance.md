# Delivery measurement

The product delivers Discord messages to subscribing applications. Its latency
must be assessed independently of the work those applications perform.

## Boundaries and existing timestamps

| Observation | Meaning |
|---|---|
| Discord `createdAt` | Creation time derived from the Discord message snowflake |
| Wire message `receivedAt` | Watcher's decoded gateway dispatch receipt, after source decompression and the decoded queue |
| Wire `latencyMs` | `receivedAt - createdAt`; cross-clock diagnostic age, possibly negative |
| SDK `client.Event.ReceivedAt` | Local complete SSE frame receipt, immediately before JSON validation and channel enqueue |
| Application dequeue | When the consumer reads the delivered SDK event from its channel |
| Application outcome | Consumer-defined result after its own processing or external action |

Serialized timestamps do not carry Go's monotonic clock. Subtracting SDK frame
receipt and wire message receipt across processes yields a wall-clock estimate;
clock correction, replay age and queued delivery can distort it. It is not a
monotonic service latency measurement and ends before application dequeue.

For product evaluation, distinguish source receipt-to-delivery from the subset
we can currently measure reproducibly: **decoded dispatch to consumer dequeue**.
The latter excludes Chrome/CDP receipt and source decompression/backlog.

## Reproduce the local baseline

```sh
go test ./internal/runner -run '^$' -bench '^BenchmarkDispatchToConsumer$' -benchmem
```

The harness injects synthetic `MESSAGE_CREATE` dispatches into the real runner,
then exercises normalization, rule matching, hub fanout, real loopback HTTP SSE,
the public client and consumer dequeue. It waits for the connection handshake
before measurement and retains a local monotonic producer start. Each delivered
message ID, query-bearing URL and rule match must agree before a result counts.
Fixtures contain no private Discord data.

The benchmark is warmed, serial and uses one subscriber. It compares no audit
sink with JSON audit encoding/writes to `io.Discard`; neither case measures actual
disk latency or durability. Capture diagnostics are discarded in the harness.
It excludes upstream Discord/network delay, Chrome/CDP, source decompression,
browser startup and consumer business actions.

Go's `ns/op` includes dispatch return and benchmark coordination/validation.
Dequeue percentiles end at the consumer's local receipt observation, which can
precede completion of the producer's synchronous audit write. These metrics cover
different intervals. Percentile output reports delivered and retained sample
counts; the bounded sample retains the latest 10,000 observations and uses
nearest-rank percentiles. It is a local comparison tool, not a production latency
distribution or loss guarantee under load.

## Remaining performance work

- Audit JSONL writes are synchronous after fanout; a blocked disk can delay the
  next message and eventually back up source decoding.
- Capture message/overflow diagnostics also write synchronously, including an
  overflow warning under the hub lock.
- Serial measurements do not establish burst fairness, slow-subscriber recovery,
  reconnect/sleep-wake continuity or sustained multi-channel coverage.
- A healthy source connection is not evidence of zero missed channel messages.

Ordered bounded audit/diagnostic workers, loss accounting, source-stage timing
and sustained source tests remain separate work. No production p95/p99 guarantee
is declared until those paths are measured with the deployed logging behavior.

Browser opening, page rendering and remote site responses are consumer
application concerns and are not measured here.

## Recorded run

A run on a developer machine that was busy with other work. These are
observations, not an isolated performance acceptance test.

This recorded run predates the Guildtap rename, so its raw output retains the
former `discord-watch/internal/runner` package path. The reproduction command
above uses the current checkout and module name.

```sh
go test ./internal/runner -run '^$' -bench '^BenchmarkDispatchToConsumer$' -benchmem -benchtime=1s -count=1
```

| Variant | Delivered / retained | Mean ns/op as ms | Dequeue p50 | Dequeue p95 | Dequeue p99 | Bytes / allocations per op |
|---|---|---|---|---|---|---|
| No audit sink | 813 / 813 | 2.032 ms | 0.357 ms | 8.783 ms | 14.398 ms | 8,374 / 54 |
| JSON audit to discard | 1,233 / 1,233 | 2.665 ms | 0.857 ms | 12.290 ms | 19.123 ms | 9,991 / 56 |

All retained observations fit inside the latest-10,000 sample ring; every
submitted event was verified. Both variants passed. The overall 5.544-second
test duration includes setup and benchmark calibration. Adaptive iteration counts
differ; these cases are not a matched-load comparison, and their differences
must not be attributed solely to audit encoding.

A controlled quieter run and sustained/burst tests with actual disk logging are
needed before selecting or asserting a delivery SLO.
