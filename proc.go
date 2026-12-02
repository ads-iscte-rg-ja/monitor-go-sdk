package monitorsdk

import (
	"os"
	"strconv"
	"strings"
)

// processStartTicks is this process's start time in clock ticks since boot
// (field 22 of /proc/self/stat). With the PID it identifies the process even
// after the PID is reused. Nil where /proc is unavailable.
func processStartTicks() *int64 {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return nil
	}
	ticks, ok := startTicks(string(stat))
	if !ok {
		return nil
	}
	return &ticks
}

// startTicks parses a /proc/<pid>/stat line. The command name (field 2) may
// contain spaces and parentheses, so fields are counted after its last ')'.
func startTicks(stat string) (int64, bool) {
	end := strings.LastIndexByte(stat, ')')
	if end < 0 {
		return 0, false
	}
	fields := strings.Fields(stat[end+1:])
	const startTimeField = 22 - 3 // fields[0] is field 3 (state)
	if len(fields) <= startTimeField {
		return 0, false
	}
	ticks, err := strconv.ParseInt(fields[startTimeField], 10, 64)
	return ticks, err == nil
}

// pidNamespace identifies this process's PID namespace, e.g. "pid:[4026531836]".
// Remote checks the PID only within the same namespace (not across containers).
func pidNamespace() *string {
	ns, err := os.Readlink("/proc/self/ns/pid")
	if err != nil || ns == "" {
		return nil
	}
	return &ns
}
