# Subscription example

This application consumes the public Go client and prints one JSON metadata
record per event. It does not open browsers or perform business actions.

Start the Guildtap service first, then run from the repository root:

```sh
go run ./examples/subscribe
go run ./examples/subscribe -rules example-rule -buffer 64
go run ./examples/subscribe -endpoint http://127.0.0.1:7777/events
```

`-rules` selects comma-separated configured rule names. With no selection, the
subscription receives all events. Empty names in the list are ignored. `-buffer` bounds the application-owned SDK
channel between 1 and 4096 events; the default is 64. Ctrl-C or SIGTERM cancels
the stream. A terminal protocol error, a full SDK channel, or an output failure
ends the program with exit code 1 and a classified JSON error on stderr. Raw
errors and supplied endpoint values are omitted because they can contain secrets.

The output includes message/source IDs and replay flags, connection state and
replay/gap metadata, status transitions, overflow cursors, and disconnections.
Message bodies, Discord names, rule names, links, attachments and free-form
status reasons are omitted. `receivedAt` is the SDK's local receipt timestamp;
it is not the source capture timestamp or an end-to-end latency measurement.

The SDK reconnects automatically after transient transport failures. A gap or
overflow is a recovery signal, not proof that every event was delivered. Replay
is not an instruction to repeat an action. The cursor tracks SDK enqueueing,
not completion of application work; this example does not persist a cursor or
provide a durable processing acknowledgement.

Use the public message payload in your own application to implement policy and
side effects. Keep subscription reading separate from slower business work,
with an explicit bounded queue and a chosen overload policy. Consumers own
source authorization, deduplication, replay/freshness decisions, retry policy,
and destination authorization. Discord content, names, embeds, links and
filenames are untrusted input: escape output for its destination and never
interpolate them into executable commands.

This small example writes stdout synchronously. A slow writer can fill the SDK
channel and terminate the subscription; an indefinitely blocked writer can also
delay shutdown. It cannot block the service's capture pipeline. Applications
that need stronger output/shutdown guarantees should isolate their sink with a
bounded worker and a cancellation-aware writer. The caller owns the event
channel; the example waits for `Run` to stop rather than waiting for that
channel to close.
