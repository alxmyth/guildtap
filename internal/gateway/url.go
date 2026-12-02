// Package gateway decodes Discord gateway traffic observed as WebSocket
// frames. It never sends anything.
package gateway

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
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

// ErrSocketURL marks a socket URL that does not parse. It stands in for the
// parser's error, which quotes the whole URL, query string and any token in
// it included, so that no Handler can log the URL by mistake.
var ErrSocketURL = errors.New("gateway: socket URL does not parse")

// ParseSocketURL reports the compression of a gateway socket URL. It returns
// ErrNotGateway for non-gateway hosts and a descriptive error for gateway
// URLs this package cannot decode.
func ParseSocketURL(raw string) (Compression, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", ErrSocketURL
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
