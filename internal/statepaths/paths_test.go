package statepaths

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDataDir(t *testing.T) {
	for _, tc := range []struct {
		name  string
		roots []string
		want  string
	}{
		{"fresh", nil, "guildtap"},
		{"new state", []string{"guildtap"}, "guildtap"},
		{"legacy state", []string{"discord-watch"}, "discord-watch"},
		{"both roots", []string{"guildtap", "discord-watch"}, "discord-watch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			share := filepath.Join(home, ".local", "share")
			for _, root := range tc.roots {
				if err := os.MkdirAll(filepath.Join(share, root), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if got, want := DataDir(home), filepath.Join(share, tc.want); got != want {
				t.Fatalf("DataDir() = %q, want %q", got, want)
			}
			if len(tc.roots) == 0 {
				if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 {
					t.Fatalf("selection created state: %v, %v", entries, err)
				}
			}
		})
	}
}

func TestDataDirKeepsBrokenLegacySymlink(t *testing.T) {
	home := t.TempDir()
	legacy := filepath.Join(home, ".local", "share", "discord-watch")
	if err := os.MkdirAll(filepath.Dir(legacy), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(home, "missing"), legacy); err != nil {
		t.Fatal(err)
	}
	if got := DataDir(home); got != legacy {
		t.Fatalf("DataDir() = %q, want broken legacy path %q", got, legacy)
	}
}

func TestDataDirKeepsLegacyOnInspectionError(t *testing.T) {
	home := t.TempDir()
	local := filepath.Join(home, ".local")
	if err := os.Mkdir(local, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(local, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(local, 0o700) })
	legacy := filepath.Join(local, "share", "discord-watch")
	if _, err := os.Lstat(legacy); err == nil || os.IsNotExist(err) {
		t.Skip("this environment can inspect an inaccessible directory")
	}
	if got := DataDir(home); got != legacy {
		t.Fatalf("DataDir() = %q, want inaccessible legacy path %q", got, legacy)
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
