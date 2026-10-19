package browser

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
)

const debuggerPrefix = "DevTools listening on "

type debuggerEndpoint struct {
	wsURL string
	base  string
	err   error
}

// debuggerAnnouncement consumes stderr without retaining browser diagnostics or
// blocking Chrome. Only a bounded, complete announcement line is retained.
// The stderr-copy goroutine calls Write serially; ready is the only
// cross-goroutine access.
type debuggerAnnouncement struct {
	port     int
	line     []byte
	oversize bool
	done     bool
	ready    chan debuggerEndpoint
}

func newDebuggerAnnouncement(port int) *debuggerAnnouncement {
	return &debuggerAnnouncement{port: port, ready: make(chan debuggerEndpoint, 1)}
}

func (a *debuggerAnnouncement) Write(p []byte) (int, error) {
	for _, b := range p {
		if a.done {
			break
		}
		if b == '\n' {
			if !a.oversize {
				line := strings.TrimSuffix(string(a.line), "\r")
				if raw, ok := strings.CutPrefix(line, debuggerPrefix); ok {
					a.ready <- parseDebuggerEndpoint(raw, a.port)
					a.done = true
				}
			}
			a.line = a.line[:0]
			a.oversize = false
		} else if !a.oversize {
			if len(a.line) == 4096 {
				a.oversize = true
				a.line = a.line[:0]
			} else {
				a.line = append(a.line, b)
			}
		}
	}
	return len(p), nil
}

func parseDebuggerEndpoint(raw string, port int) debuggerEndpoint {
	u, err := url.Parse(raw)
	if err == nil && u.Scheme == "ws" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && u.RawPath == "" && u.Port() == strconv.Itoa(port) {
		ip := net.ParseIP(u.Hostname())
		guid, ok := strings.CutPrefix(u.Path, "/devtools/browser/")
		if ip != nil && ip.IsLoopback() && ok && guid != "" && strings.Trim(guid, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-") == "" {
			return debuggerEndpoint{wsURL: raw, base: "http://" + u.Host}
		}
	}
	return debuggerEndpoint{err: errors.New("browser: invalid debugger announcement from launched Chrome")}
}
