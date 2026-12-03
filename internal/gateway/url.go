// Package gateway decodes Discord gateway traffic observed as WebSocket
// frames. It never sends anything.
package gateway

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// gatewayHost matches gateway.discord.gg and regional resume hosts such as
// gateway-us-east1-b.discord.gg. It deliberately excludes
// remote-auth-gateway.discord.gg (the login page's QR socket) and voice
// hosts, which must be ignored rather than decoded.
var gatewayHost = regexp.MustCompile(`^gateway(-[a-z0-9-]+)?\.discord\.gg$`)

// Compression is the value of the gateway URL's compress= parameter.
type Compression string

const (
	CompressionZlib Compression = "zlib-stream"
	CompressionZstd Compression = "zstd-stream"
)

// ErrNotGateway marks a WebSocket that is not a Discord gateway socket
// (voice sockets, third-party sockets). Frames for such sockets are ignored.
var ErrNotGateway = errors.New("gateway: not a gateway socket")

// ErrSocketURL marks a gateway socket URL that does not parse. It stands in
// for the parser's error, which quotes the whole URL, query string and any token in
// it included, so that no Handler can log the URL by mistake.
var ErrSocketURL = errors.New("gateway: socket URL does not parse")

// ParseSocketURL reports the compression of a gateway socket URL. It returns
// ErrNotGateway for non-gateway hosts and a descriptive error for gateway
// URLs this package cannot decode.
func ParseSocketURL(raw string) (Compression, error) {
	u, err := url.Parse(raw)
	if err != nil {
		// A page's other sockets are ignored whether or not their URL
		// parses; only a gateway socket's must be reported, since its
		// guild would otherwise go unwatched without a word.
		if mayBeGateway(raw) {
			return "", ErrSocketURL
		}
		return "", ErrNotGateway
	}
	if !gatewayHost.MatchString(u.Hostname()) {
		return "", ErrNotGateway
	}
	q := u.Query()
	if enc := q.Get("encoding"); enc != "json" {
		return "", fmt.Errorf("gateway: unsupported encoding %q (only json is supported)", enc)
	}
	comp := Compression(q.Get("compress"))
	switch comp {
	case CompressionZlib, CompressionZstd:
		return comp, nil
	default:
		return "", fmt.Errorf("gateway: unsupported compression %q", string(comp))
	}
}

// mayBeGateway reports whether a URL that url.Parse rejects may be a
// gateway socket's. It reads the host from the authority as written: after
// "://", up to any path, query, fragment, backslash, space or control
// character, without userinfo or port, percent-decoded. When that host is
// not a plain hostname, it errs towards reporting: any authority naming
// discord.gg counts, since a gateway socket ignored by mistake leaves its
// guild unwatched without a word.
func mayBeGateway(raw string) bool {
	_, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return false
	}
	if i := strings.IndexFunc(rest, func(c rune) bool {
		return strings.ContainsRune("/?#\\", c) || c <= ' ' || c == 0x7f
	}); i >= 0 {
		rest = rest[:i]
	}
	if i := strings.LastIndex(rest, "@"); i >= 0 {
		rest = rest[i+1:]
	}
	host, _, _ := strings.Cut(strings.ToLower(rest), ":")
	if dec, err := url.PathUnescape(host); err == nil {
		host = dec
	}
	if gatewayHost.MatchString(host) {
		return true
	}
	plain := !strings.ContainsFunc(host, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '-')
	})
	return !plain && strings.Contains(strings.ToLower(rest), "discord.gg")
}
