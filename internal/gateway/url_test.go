package gateway

import (
	"errors"
	"testing"
)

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
				if err == nil || !contains(err.Error(), c.errText) {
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

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
