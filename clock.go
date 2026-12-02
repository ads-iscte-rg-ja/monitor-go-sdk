package monitorsdk

import "time"

// clock is the time that the client's background work follows: the lease, the
// retries and the event time of a record. Production uses the system clock;
// the tests inject a fake one, so the timing logic is tested without waiting
// (scenario TE3, as ADR-0014 does for central and remote).
type clock interface {
	Now() time.Time
	NewTimer(d time.Duration) timer
}

type timer interface {
	C() <-chan time.Time
	Stop() bool
}

type systemClock struct{}

func (systemClock) Now() time.Time                 { return time.Now() }
func (systemClock) NewTimer(d time.Duration) timer { return systemTimer{time.NewTimer(d)} }

type systemTimer struct{ *time.Timer }

func (t systemTimer) C() <-chan time.Time { return t.Timer.C }
