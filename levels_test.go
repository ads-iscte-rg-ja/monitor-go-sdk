package monitorsdk

import (
	"testing"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
)

// Every SDK level is one contract level and every contract level (except
// UNSPECIFIED) is an SDK level, in the same order of severity (ADR-0015).
func TestLevelsMatchTheContract(t *testing.T) {
	if len(contractLevels) != len(Levels) {
		t.Fatalf("%d levels, %d translations", len(Levels), len(contractLevels))
	}
	for i, level := range Levels {
		value, ok := contractLevels[level]
		if !ok || int32(value) != int32(i+1) {
			t.Fatalf("level %s maps to %v, want severity %d", level, value, i+1)
		}
	}
	for value := range agentv1.Level_name {
		if value != int32(agentv1.Level_LEVEL_UNSPECIFIED) && (value < 1 || int(value) > len(Levels)) {
			t.Fatalf("contract level %d has no SDK level", value)
		}
	}
}
