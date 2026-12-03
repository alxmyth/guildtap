package statepaths

import (
	"path/filepath"
	"testing"
)

func TestDefaultPaths(t *testing.T) {
	home := filepath.FromSlash("/home/u")
	data := filepath.Join(home, ".local", "share", "guildtap")
	if got := DataDir(home); got != data {
		t.Errorf("DataDir() = %q, want %q", got, data)
	}
	if got, want := CaptureProfile(home), filepath.Join(data, "chrome-profile"); got != want {
		t.Errorf("CaptureProfile() = %q, want %q", got, want)
	}
}

func TestExpandHome(t *testing.T) {
	home := filepath.FromSlash("/home/u")
	for in, want := range map[string]string{
		"~":      home,
		"~/a/b":  filepath.Join(home, "a", "b"),
		"/abs":   "/abs",
		"rel":    "rel",
		"~other": "~other",
		"a/~/b":  "a/~/b",
	} {
		if got := ExpandHome(in, home); got != want {
			t.Errorf("ExpandHome(%q) = %q, want %q", in, got, want)
		}
	}
}
