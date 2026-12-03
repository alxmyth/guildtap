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

// rawGatewayURL matches the raw text of a URL with a gatewayHost, for one that
// url.Parse rejects. Chrome reports URLs canonicalised, so the host is always
// plain lowercase text; it ends at the first character no host can hold. The
// userinfo runs to the authority's last @, so no @ may follow the host within
// the authority. A backslash ends the authority, as it does in Chrome.
var rawGatewayURL = regexp.MustCompile(`^wss?://([^/?#\\]*@)?gateway(-[a-z0-9-]+)?\.discord\.gg([^a-z0-9.@%/?#\\-][^@/?#\\]*)?([/?#\\]|$)`)

// Compression is the value of the gateway URL's compress= parameter.
type Compression string

// The compressions a Stream decodes.
const (
	CompressionZlib Compression = "zlib-stream"
	CompressionZstd Compression = "zstd-stream"
)

// ErrNotGateway marks a WebSocket that is not a Discord gateway socket
// (voice sockets, third-party sockets). Frames for such sockets are ignored.
var ErrNotGateway = errors.New("gateway: not a gateway socket")

// ErrSocketURL marks a gateway socket URL that does not parse. It replaces
// the parser's error, which quotes the whole URL and any token in it, so no
// Handler can log the URL by mistake.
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
		if rawGatewayURL.MatchString(raw) {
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
