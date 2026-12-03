package gateway

import (
	"errors"
	"strings"
	"testing"
)

// The parse error must not carry any part of the URL, which can hold a token.
func TestParseSocketURLErrorOmitsURL(t *testing.T) {
	_, err := ParseSocketURL("wss://gateway.discord.gg/%zz?encoding=json&token=SECRET-TOKEN")
	if err == nil {
		t.Fatal("malformed URL parsed")
	}
	for _, part := range []string{"SECRET-TOKEN", "%zz", "gateway.discord.gg"} {
		if strings.Contains(err.Error(), part) {
			t.Fatalf("err = %q, contains %q from the URL", err, part)
		}
	}
}

func TestParseSocketURL(t *testing.T) {
	cases := []struct {
		name    string
		url     string
		comp    Compression
		wantErr error
		errText string
	}{
		{"zlib", "wss://gateway.discord.gg/?encoding=json&v=9&compress=zlib-stream", CompressionZlib, nil, ""},
		{"zstd regional", "wss://gateway-us-east1-b.discord.gg/?encoding=json&v=10&compress=zstd-stream", CompressionZstd, nil, ""},
		{"voice", "wss://us-east1234.discord.media/?v=8", "", ErrNotGateway, ""},
		{"remote auth (login page QR)", "wss://remote-auth-gateway.discord.gg/?v=2", "", ErrNotGateway, ""},
		{"other host", "wss://example.com/ws", "", ErrNotGateway, ""},
		{"etf", "wss://gateway.discord.gg/?encoding=etf&v=9&compress=zlib-stream", "", nil, `unsupported encoding "etf"`},
		{"no compress", "wss://gateway.discord.gg/?encoding=json&v=9", "", nil, `unsupported compression ""`},
		{"unparsable", "wss://gateway.discord.gg/%zz?token=SECRET", "", ErrSocketURL, ""},
		{"unparsable regional with port", "wss://gateway-us-east1-b.discord.gg:443/%zz?token=SECRET", "", ErrSocketURL, ""},
		{"unparsable with userinfo", "wss://user@gateway.discord.gg/%zz", "", ErrSocketURL, ""},
		{"backslash after host", "wss://gateway.discord.gg\\?encoding=json&compress=zlib-stream", "", ErrSocketURL, ""},
		// A third-party socket is ignored, as when its URL parses, rather
		// than reported as a gateway this package cannot decode.
		{"unparsable other host", "wss://example.com/%zz?token=SECRET", "", ErrNotGateway, ""},
		{"unparsable other host naming the gateway", "wss://example.com/gateway.discord.gg/%zz", "", ErrNotGateway, ""},
		{"unparsable remote auth", "wss://remote-auth-gateway.discord.gg/%zz", "", ErrNotGateway, ""},
		{"unparsable remote auth host", "wss://remote-auth-gateway.discord.gg%2f/%zz", "", ErrNotGateway, ""},
		{"unparsable with two @ in userinfo", "wss://user:p@ss@gateway.discord.gg/%zz", "", ErrSocketURL, ""},
		{"unparsable with @ in path", "wss://gateway.discord.gg/@x/%zz", "", ErrSocketURL, ""},
		{"unparsable port", "wss://gateway.discord.gg:port/?token=SECRET", "", ErrSocketURL, ""},
		{"gateway named in userinfo", "wss://gateway.discord.gg:x@example.com/%zz", "", ErrNotGateway, ""},
		{"gateway named in userinfo with port", "wss://gateway.discord.gg:443@example.com/%zz", "", ErrNotGateway, ""},
		{"unparsable longer host", "wss://gateway.discord.gg.example.com/%zz", "", ErrNotGateway, ""},
		{"unparsable without authority", "gateway.discord.gg/%zz", "", ErrNotGateway, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			comp, err := ParseSocketURL(c.url)
			if c.wantErr != nil {
				if !errors.Is(err, c.wantErr) {
					t.Fatalf("err = %v, want %v", err, c.wantErr)
				}
				return
			}
			if c.errText != "" {
				if err == nil || !strings.Contains(err.Error(), c.errText) {
					t.Fatalf("err = %v, want containing %q", err, c.errText)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if comp != c.comp {
				t.Fatalf("comp = %q, want %q", comp, c.comp)
			}
		})
	}
}
