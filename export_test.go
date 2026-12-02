package monitorsdk

import "context"

// Clock and Timer let the tests drive the client's time (TE3).
type (
	Clock = clock
	Timer = timer
)

// OpenWithClock is Open with the time of clk.
func OpenWithClock(ctx context.Context, cfg Config, clk Clock) (*Client, error) {
	return open(ctx, cfg, clk)
}
