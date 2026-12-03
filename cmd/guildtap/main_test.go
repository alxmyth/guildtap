package main

import (
	"bytes"
	"errors"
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
		t.Run(name, func(t *testing.T) {
			if err := cmd.run([]string{"-h"}); err != nil {
				t.Errorf("-h: err = %v, want nil", err)
			}
			err := cmd.run([]string{"other.yaml"})
			if !errors.Is(err, errUsage) || !strings.Contains(err.Error(), name+": unexpected arguments: other.yaml") {
				t.Errorf("stray argument: err = %v", err)
			}
		})
	}
}

func TestHelpAndExitStatus(t *testing.T) {
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	stderr := os.Stderr
	os.Stderr = devNull // where the flag package reports
	defer func() { os.Stderr = stderr }()
	for _, tt := range []struct {
		args           []string
		status         int
		stdout, stderr string // substrings; empty means nothing is printed
	}{
		{[]string{"help"}, 0, "check-config ", ""},
		{[]string{"-h"}, 0, "check-config ", ""},
		{[]string{"--help"}, 0, "check-config ", ""},
		{nil, 2, "", "usage:"},
		{[]string{"nonsense"}, 2, "", `unknown command "nonsense"`},
		{[]string{"run", "--nonsense"}, 2, "", ""},
		{[]string{"version", "extra"}, 2, "", ""},
		{[]string{"check-config", "--config", "/does/not/exist.yaml"}, 1, "", "error: "},
	} {
		var out, errOut bytes.Buffer
		if got := runMain(tt.args, &out, &errOut); got != tt.status {
			t.Errorf("%q: exit status %d, want %d", tt.args, got, tt.status)
		}
		if !strings.Contains(out.String(), tt.stdout) || (tt.stdout == "" && out.Len() != 0) {
			t.Errorf("%q: stdout = %q, want %q", tt.args, out.String(), tt.stdout)
		}
		if !strings.Contains(errOut.String(), tt.stderr) || (tt.stderr == "" && errOut.Len() != 0) {
			t.Errorf("%q: stderr = %q, want %q", tt.args, errOut.String(), tt.stderr)
		}
	}
}
