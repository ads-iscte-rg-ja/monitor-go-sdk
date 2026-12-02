package monitorsdk_test

import (
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	monitorsdk "github.com/ads-iscte-rg-ja/monitor-go-sdk"
)

// The SDK writes into the remote's buffer: its levels must be the ones the
// schema's CHECK accepts (ADR-0015).
func TestLevelsMatchTheBufferSchema(t *testing.T) {
	schema, err := os.ReadFile(remoteSchema)
	if err != nil {
		t.Fatalf("read remote schema (monitor-remote must be cloned next to this repo): %v", err)
	}
	m := regexp.MustCompile(`level TEXT NOT NULL CHECK\(level IN \(([^)]*)\)\)`).FindSubmatch(schema)
	if m == nil {
		t.Fatal("level CHECK not found in the remote schema")
	}
	var checked []string
	for _, value := range strings.Split(string(m[1]), ",") {
		checked = append(checked, strings.Trim(strings.TrimSpace(value), "'"))
	}
	got, want := slices.Sorted(slices.Values(monitorsdk.Levels)), slices.Sorted(slices.Values(checked))
	if !slices.Equal(got, want) {
		t.Fatalf("SDK levels %v, buffer schema %v", got, want)
	}
}

// The SDK refuses what remote would quarantine (ADR-0015): its limits are the
// constants of monitor-remote's validation package, read from the source.
func TestLimitsMatchTheRemote(t *testing.T) {
	source, err := os.ReadFile(filepath.Join("..", "monitor-remote", "internal", "validation", "limits.go"))
	if err != nil {
		t.Fatalf("read remote limits (monitor-remote must be cloned next to this repo): %v", err)
	}
	remote := map[string]int{}
	for _, m := range regexp.MustCompile(`(?m)^\s*(Max\w+)\s*=\s*(\d+)\s*$`).FindAllStringSubmatch(string(source), -1) {
		value, err := strconv.Atoi(m[2])
		if err != nil {
			t.Fatal(err)
		}
		remote[m[1]] = value
	}
	if !maps.Equal(remote, monitorsdk.Limits) {
		t.Fatalf("SDK limits %v, remote limits %v", monitorsdk.Limits, remote)
	}
}
