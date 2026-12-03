# Security

Report vulnerabilities through GitHub's private vulnerability reporting: open
the repository's **Security** tab and choose **Report a vulnerability**. Please
do not open a public issue.

Never attach captured events, `spike` output, logs, configuration files or Chrome
profile data. They can contain private messages, identifiers and session data.
Reproduce the problem with synthetic values instead.

The local API and Chrome's debug port are unauthenticated and listen on loopback.
Any local process can use them. See
[local state and privacy](docs/operations.md#local-state-and-privacy) for what
that exposes.
