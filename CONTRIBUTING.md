# Contributing

Building needs the Go version in `go.mod`. CI runs on macOS, the only supported
platform. Run the same checks before opening a pull request:

```sh
go build ./...
go vet ./...
gofmt -l .                      # must print nothing
go mod tidy -diff               # must print nothing
go test -race ./...
```

Use synthetic fixtures only: made-up IDs, names, message text and timestamps,
and `example.com` URLs. Never commit captured Discord data, even edited, or put
it in an issue or pull request.

Changes to the event schema and to the public `event` and `client` packages must
be additive.

Describe a change users will notice under **Unreleased** in
[`CHANGELOG.md`](CHANGELOG.md). [Releasing](docs/releasing.md) explains how
versions are published.
