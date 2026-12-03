// Package statepaths names the locations of persistent state.
package statepaths

import (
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

// DataDir is where Guildtap keeps its state.
func DataDir(home string) string {
	return filepath.Join(home, ".local", "share", "guildtap")
}

// CaptureProfile is the default capture Chrome profile: the one login signs
// in and run later opens, so every default must come from here. Action
// examples must use a different one.
func CaptureProfile(home string) string {
	return filepath.Join(DataDir(home), "chrome-profile")
}
