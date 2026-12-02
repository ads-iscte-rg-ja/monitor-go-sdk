package monitorsdk

// Limits exposes the record limits to TestLimitsMatchTheRemote, by the names of
// monitor-remote's constants.
var Limits = map[string]int{
	"MaxAppNameBytes":     maxAppNameBytes,
	"MaxEnvironmentBytes": maxEnvironmentBytes,
	"MaxMessageBytes":     maxMessageBytes,
	"MaxStackTraceBytes":  maxStackTraceBytes,
	"MaxMetadataBytes":    maxMetadataBytes,
}
