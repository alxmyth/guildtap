package main

import (
	"errors"
	"os"
	"testing"
)

func TestCommandsRefuseToStartWithoutAProfile(t *testing.T) {
	t.Setenv("HOME", "")
	// spike must fail before it creates its evidence file in the cwd.
	dir := t.TempDir()
	t.Chdir(dir)
	if got := defaultProfileDir(); got != "" {
		t.Fatalf("defaultProfileDir() = %q, want empty without a home directory", got)
	}
	if err := runLogin(nil); !errors.Is(err, errNoProfile) {
		t.Errorf("login: err = %v, want errNoProfile", err)
	}
	if err := runSpike([]string{"--window", "1000/2000"}); !errors.Is(err, errNoProfile) {
		t.Errorf("spike: err = %v, want errNoProfile", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("created %v in the working directory", entries)
	}
}
