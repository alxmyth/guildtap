# Changelog

Notable changes to Guildtap, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). See [releasing](docs/releasing.md)
for how a version is published.

## [Unreleased]

## [0.1.1] - 2026-12-13

### Fixed

- `guildtap spike` without `--window` now exits with status 2, like other
  usage errors, and prints its usage.

### Security

- Require golang.org/x/net v0.65.0, past GO-2026-7051 and GO-2026-7052.
  Guildtap does not call the affected code, but programs that import its
  packages no longer pull in the vulnerable version.

## [0.1.0] - 2026-12-06

The first public release. Guildtap runs on macOS with Google Chrome.

### Added

- `guildtap run` captures new messages in the configured channels from a
  Discord user account signed in to a dedicated Chrome profile, and serves them
  as JSON over Server-Sent Events on loopback.
- Reconnecting subscribers can resume with `Last-Event-ID`, replay recent
  buffered events, and see when a gap means events were missed.
- Optional rules tag messages by channel, author, role mention or text, and
  subscribers can ask for only the rules they need.
- The `event` Go package defines the event schema, and the `client` package
  subscribes to the feed and handles reconnects.
- `guildtap login`, `check-config`, `install-agent` (a launchd agent that keeps
  `run` running) and `version`, plus the `spike` diagnostic for developers.
- The `subscribe` and `open-url` examples.

[Unreleased]: https://github.com/alxmyth/guildtap/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/alxmyth/guildtap/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/alxmyth/guildtap/releases/tag/v0.1.0
