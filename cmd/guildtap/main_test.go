package main

import (
	"os"
	"strings"
	"testing"
)

// Every command answers -h without an error and refuses stray arguments
// before doing any work, so a config path given without --config is never
// silently replaced by ./guildtap.yaml.
func TestCommandsParseFlagsAlike(t *testing.T) {
	// Keep the usage text -h prints out of the test output.
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	stderr := os.Stderr
	os.Stderr = devNull
	defer func() { os.Stderr = stderr }()
	for name, cmd := range commands {
		if name == "version" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			if err := cmd([]string{"-h"}); err != nil {
				t.Errorf("-h: err = %v, want nil", err)
			}
			err := cmd([]string{"other.yaml"})
			if err == nil || !strings.Contains(err.Error(), name+": unexpected arguments: other.yaml") {
				t.Errorf("stray argument: err = %v", err)
			}
		})
	}
}
