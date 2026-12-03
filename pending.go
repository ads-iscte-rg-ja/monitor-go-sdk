package monitorsdk

import (
	"encoding/binary"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// requestHeadroom is what send adds to a record's request: instance_id and
// sequence, each at most a one-byte tag and a ten-byte varint.
const requestHeadroom = 2 * (1 + binary.MaxVarintLen64)

// pending is a record not yet acknowledged by the agent. Its sequence is given
// on the first attempt and kept on every resend, so the agent stores it once.
type pending struct {
	sequence int64 // 0 until first sent to the current instance
	severity agentv1.Level
	request  *agentv1.LogRequest
}

// newPending checks only what the transport needs (a known level, UTF-8 text,
// a request within agentv1.MaxMessageBytes: gRPC cannot carry anything else).
// The agent applies every other rule and answers at once, so the SDK keeps no
// copy of them (ADR-0026).
func newPending(level, message string, details []ErrorDetails, now time.Time) (*pending, error) {
	if len(details) > 1 {
		return nil, fmt.Errorf("supply at most one ErrorDetails value")
	}
	severity, ok := contractLevels[strings.ToUpper(strings.TrimSpace(level))]
	if !ok {
		return nil, fmt.Errorf("%w: unknown log level %q", ErrInvalidRecord, level)
	}
	var d ErrorDetails
	if len(details) == 1 {
		d = details[0]
	}
	if !utf8.ValidString(message) || !utf8.Valid(d.Metadata) || (d.StackTrace != nil && !utf8.ValidString(*d.StackTrace)) {
		return nil, fmt.Errorf("%w: message, stack trace and metadata must be valid UTF-8", ErrInvalidRecord)
	}
	createdAt := d.CreatedAt
	if createdAt.IsZero() {
		createdAt = now // the event time, even if the record waits in the queue
	}
	request := &agentv1.LogRequest{
		Level: severity, Message: message, StackTrace: d.StackTrace, MetadataJson: string(d.Metadata),
		CreatedAt: timestamppb.New(createdAt),
	}
	// Queued, a record gRPC refuses to send would block every record behind it.
	if size := proto.Size(request) + requestHeadroom; size > agentv1.MaxMessageBytes {
		return nil, fmt.Errorf("%w: the record takes %d bytes, more than the %d the agent accepts",
			ErrInvalidRecord, size, agentv1.MaxMessageBytes)
	}
	return &pending{severity: severity, request: request}, nil
}

// enqueue keeps p while the agent is unavailable. With the queue full, the
// least severe record, the oldest first, is dropped: one already queued if it
// is not more severe than p, otherwise p itself (false).
func (c *Client) enqueue(p *pending) bool {
	if len(c.queue) < c.queueLimit {
		c.queue = append(c.queue, p)
		return true
	}
	victim := 0
	for i, q := range c.queue {
		if q.severity < c.queue[victim].severity {
			victim = i
		}
	}
	c.dropped++
	if c.queue[victim].severity > p.severity {
		c.report(fmt.Errorf("%w: a %s record (queue limit %d)", ErrQueueFull, levelName(p.severity), c.queueLimit))
		return false
	}
	c.report(fmt.Errorf("%w: a queued %s record, for a %s one (queue limit %d)", ErrQueueFull,
		levelName(c.queue[victim].severity), levelName(p.severity), c.queueLimit))
	c.queue = append(append(c.queue[:victim:victim], c.queue[victim+1:]...), p)
	return true
}

func levelName(level agentv1.Level) string { return strings.TrimPrefix(level.String(), "LEVEL_") }
