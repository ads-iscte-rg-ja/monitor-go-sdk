package monitorsdk

import agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"

// Log levels accepted by Client.Log, the only list in the SDK (ADR-0015). Each
// is one value of the agent contract's Level; TestLevelsMatchTheContract fails
// if the two diverge.
const (
	LevelInfo     = "INFO"
	LevelWarn     = "WARN"
	LevelError    = "ERROR"
	LevelCritical = "CRITICAL"
	LevelPanic    = "PANIC"
)

// Levels lists every level, from the least to the most severe.
var Levels = []string{LevelInfo, LevelWarn, LevelError, LevelCritical, LevelPanic}

var contractLevels = map[string]agentv1.Level{
	LevelInfo:     agentv1.Level_LEVEL_INFO,
	LevelWarn:     agentv1.Level_LEVEL_WARN,
	LevelError:    agentv1.Level_LEVEL_ERROR,
	LevelCritical: agentv1.Level_LEVEL_CRITICAL,
	LevelPanic:    agentv1.Level_LEVEL_PANIC,
}
