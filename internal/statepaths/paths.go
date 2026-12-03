// Package statepaths selects persistent state locations without moving user data.
package statepaths

import (
	"os"
	"path/filepath"
	"strings"
)

// ExpandHome replaces a leading "~" or "~/" in p with home. Other forms,
// such as "~user", are returned unchanged.
func ExpandHome(p, home string) string {
	if p == "~" {
		return home
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(home, p[2:])
	}
	return p
}

// DataDir uses the original data directory whenever it cannot be confirmed
// absent. Keeping it first avoids silently changing Chrome profiles, including
// when both directories exist or the original path cannot be inspected.
func DataDir(home string) string {
	legacy := filepath.Join(home, ".local", "share", "discord-watch")
	if _, err := os.Lstat(legacy); !os.IsNotExist(err) {
		return legacy
	}
	return filepath.Join(home, ".local", "share", "guildtap")
}

// captureProfileDir names the capture Chrome profile inside a data directory.
const captureProfileDir = "chrome-profile"

// CaptureProfile is the default capture Chrome profile: the one login signs
// in and run later opens, so every default must come from here.
func CaptureProfile(home string) string {
	return filepath.Join(DataDir(home), captureProfileDir)
}

// CaptureProfiles returns both default capture locations, regardless of which
// data directory is currently selected. Action examples must isolate both.
func CaptureProfiles(home string) []string {
	share := filepath.Join(home, ".local", "share")
	return []string{
		filepath.Join(share, "guildtap", captureProfileDir),
		filepath.Join(share, "discord-watch", captureProfileDir),
	}
}
