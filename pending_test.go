package monitorsdk

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The size check counts what send adds: the largest record it lets through
// still fits once its instance and sequence take their largest values, and
// only records close to the limit are refused.
func TestNewPendingRefusesWhatGRPCCannotCarry(t *testing.T) {
	now := time.Now()
	withStack := func(n int) (*pending, error) {
		stack := strings.Repeat("s", n)
		return newPending("PANIC", "boom", []ErrorDetails{{StackTrace: &stack, Metadata: []byte(`{"k":"v"}`)}}, now)
	}
	_, err := withStack(agentv1.MaxMessageBytes)
	if !errors.Is(err, ErrInvalidRecord) || strings.Contains(err.Error(), "sss") {
		t.Fatalf("want ErrInvalidRecord without the record's content, got %.200v", err)
	}
	accepted, refused := 0, agentv1.MaxMessageBytes
	for refused-accepted > 1 {
		if mid := (accepted + refused) / 2; func() bool { _, err := withStack(mid); return err == nil }() {
			accepted = mid
		} else {
			refused = mid
		}
	}
	largest, err := withStack(accepted)
	if err != nil {
		t.Fatal(err)
	}
	largest.request.InstanceId, largest.request.Sequence = math.MaxInt64, math.MaxInt64
	if size := proto.Size(largest.request); size > agentv1.MaxMessageBytes {
		t.Fatalf("an accepted record takes %d bytes once sent, over %d", size, agentv1.MaxMessageBytes)
	}
	if accepted < agentv1.MaxMessageBytes-1024 {
		t.Fatalf("records well under the limit are refused: the largest stack accepted is %d bytes", accepted)
	}
}

// RESOURCE_EXHAUSTED is a message over the limit, refused by gRPC: retrying
// it would block the queue forever (agent.proto).
func TestAMessageOverTheLimitIsNeverRetried(t *testing.T) {
	for _, code := range []codes.Code{codes.InvalidArgument, codes.ResourceExhausted} {
		if got := kind(status.Error(code, "refused")); got != invalidCall {
			t.Fatalf("%s: outcome %d, want invalidCall", code, got)
		}
	}
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal} {
		if got := kind(status.Error(code, "transient")); got != unavailable {
			t.Fatalf("%s: outcome %d, want unavailable", code, got)
		}
	}
}
