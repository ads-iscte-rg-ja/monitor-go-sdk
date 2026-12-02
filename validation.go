package monitorsdk

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Limits of a record, in bytes. They are monitor-remote's limits
// (internal/validation/limits.go, ADR-0015): a record the SDK accepts is never
// quarantined later for its size. TestLimitsMatchTheRemote fails if they diverge.
const (
	maxAppNameBytes     = 200
	maxEnvironmentBytes = 100
	maxMessageBytes     = 16384
	maxStackTraceBytes  = 65536
	maxMetadataBytes    = 32768
)

// ErrInvalidRecord is wrapped by every error caused by the record itself
// (missing or oversized fields, unknown level, invalid JSON or UTF-8). Such a
// record is refused at once, instead of being quarantined later by remote.
var ErrInvalidRecord = errors.New("monitorsdk: invalid record")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidRecord}, args...)...)
}

// ErrorDetails supplies optional diagnostics and the original event timestamp.
type ErrorDetails struct {
	StackTrace *string
	Metadata   json.RawMessage
	CreatedAt  time.Time
}

// record is a validated error log, ready to be written.
type record struct {
	app, environment, level, message string
	stackTrace                       *string
	metadata                         json.RawMessage
	createdAt                        time.Time
}

// identity normalizes and checks the application and environment names.
func identity(app, environment string) (string, string, error) {
	app, environment = strings.TrimSpace(app), strings.TrimSpace(environment)
	if app == "" || environment == "" {
		return "", "", invalid("application and environment are required")
	}
	if len(app) > maxAppNameBytes {
		return "", "", invalid("application exceeds %d bytes", maxAppNameBytes)
	}
	if len(environment) > maxEnvironmentBytes {
		return "", "", invalid("environment exceeds %d bytes", maxEnvironmentBytes)
	}
	if !utf8.ValidString(app) || !utf8.ValidString(environment) {
		return "", "", invalid("application and environment must be valid UTF-8")
	}
	return app, environment, nil
}

// newRecord applies the same checks as remote before it sends a record.
func newRecord(app, environment, level, message string, details []ErrorDetails, now time.Time) (record, error) {
	if len(details) > 1 {
		return record{}, fmt.Errorf("supply at most one ErrorDetails value")
	}
	app, environment, err := identity(app, environment)
	if err != nil {
		return record{}, err
	}
	r := record{app: app, environment: environment, level: strings.ToUpper(strings.TrimSpace(level)), message: message}
	if len(details) == 1 {
		r.stackTrace, r.metadata, r.createdAt = details[0].StackTrace, details[0].Metadata, details[0].CreatedAt
	}
	if err := r.check(now); err != nil {
		return record{}, err
	}
	return r, nil
}

func (r *record) check(now time.Time) error {
	if !validLevel(r.level) {
		return invalid("unknown log level")
	}
	if err := r.checkText(); err != nil {
		return err
	}
	if r.createdAt.IsZero() {
		r.createdAt = now
	}
	if r.createdAt.After(now) {
		return invalid("event time is in the future")
	}
	if r.createdAt.Year() < 1 {
		return invalid("event time is outside the supported range")
	}
	return nil
}

// checkText applies remote's size limits and the contract's UTF-8 rule.
func (r *record) checkText() error {
	if strings.TrimSpace(r.message) == "" {
		return invalid("message is required")
	}
	if len(r.message) > maxMessageBytes {
		return invalid("message exceeds %d bytes", maxMessageBytes)
	}
	if r.stackTrace != nil && len(*r.stackTrace) > maxStackTraceBytes {
		return invalid("stack trace exceeds %d bytes", maxStackTraceBytes)
	}
	if len(r.metadata) == 0 {
		r.metadata = json.RawMessage(`{}`)
	}
	if len(r.metadata) > maxMetadataBytes {
		return invalid("metadata exceeds %d bytes", maxMetadataBytes)
	}
	if !json.Valid(r.metadata) {
		return invalid("metadata must be valid JSON")
	}
	// The record travels as protobuf strings, which must be UTF-8.
	if !utf8.ValidString(r.message) || !utf8.Valid(r.metadata) || (r.stackTrace != nil && !utf8.ValidString(*r.stackTrace)) {
		return invalid("message, stack trace and metadata must be valid UTF-8")
	}
	return nil
}
