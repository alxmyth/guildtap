package client_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Build and run outside this module so workspace resolution and internal
// package visibility cannot hide an unusable public import boundary.
func TestExternalModuleSubscription(t *testing.T) {
	clientDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(clientDir)
	moduleFile, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	var modulePath, goVersion string
	for line := range strings.Lines(string(moduleFile)) {
		if path, ok := strings.CutPrefix(line, "module "); ok {
			modulePath = strings.TrimSpace(path)
		}
		if version, ok := strings.CutPrefix(line, "go "); ok {
			goVersion = strings.TrimSpace(version)
		}
	}
	if modulePath == "" || goVersion == "" {
		t.Fatal("go.mod has no module or go directive")
	}
	fixture, err := os.ReadFile(filepath.Join(clientDir, "testdata", "external", "consumer_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	manifest := fmt.Sprintf("module subscription-consumer\n\ngo %s\n\nrequire %s v0.0.0\nreplace %s => %q\n", goVersion, modulePath, modulePath, root)
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	fixture = []byte(strings.ReplaceAll(string(fixture), "MODULE_PATH", modulePath))
	if err := os.WriteFile(filepath.Join(dir, "consumer_test.go"), fixture, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-count=1", "-timeout=15s", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOSUMDB=off")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("external module subscription: %v\n%s", err, output)
	}
}
