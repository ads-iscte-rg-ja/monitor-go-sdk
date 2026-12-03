package monitorsdk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Retry delays while the agent is unavailable: short at first, since a
// restart takes seconds, and at most half a lease, so that the lease is
// renewed soon after the agent returns, long before it counts as lost.
const (
	minRetry = 500 * time.Millisecond
	maxRetry = 10 * time.Second
)

func (c *Client) retryCap() time.Duration { return max(minRetry, min(maxRetry, c.lease/2)) }

// outcome classifies a call by what the client does next (agent.proto).
type outcome int

const (
	delivered       outcome = iota // done
	invalidCall                    // INVALID_ARGUMENT, RESOURCE_EXHAUSTED: never retry
	unknownInstance                // NOT_FOUND: register again
	unavailable                    // anything else: keep and retry
)

func kind(err error) outcome {
	if err == nil {
		return delivered
	}
	switch status.Code(err) {
	// RESOURCE_EXHAUSTED is a message over agentv1.MaxMessageBytes, refused by
	// gRPC on either side: no retry can send it (agent.proto).
	case codes.InvalidArgument, codes.ResourceExhausted:
		return invalidCall
	case codes.NotFound:
		return unknownInstance
	default:
		return unavailable
	}
}

// register creates the instance in the agent. Queued records get sequences of
// the new instance when they are sent.
func (c *Client) register(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	resp, err := c.api.Register(ctx, &agentv1.RegisterRequest{
		AppName: c.app, Environment: c.environment, LeaseSeconds: int32(c.lease / time.Second), //nolint:gosec // G115: at most 300
		Process:     &agentv1.Process{Pid: int32(os.Getpid()), StartTicks: processStartTicks(), PidNamespace: pidNamespace()}, //nolint:gosec // G115: PIDs fit int32
		Sdk:         &agentv1.Sdk{Name: Name, Version: Version},
		CrashOutput: c.crash != nil,
	}, c.callOptions()...)
	if err != nil {
		return err
	}
	c.instanceID, c.sequence, c.lastRenewal = resp.GetInstanceId(), 0, c.clock.Now()
	for _, p := range c.queue {
		p.sequence = 0
	}
	if c.crash != nil && resp.GetCrashOutputPath() != "" {
		if err := c.crash.use(resp.GetCrashOutputPath()); err != nil {
			c.report(fmt.Errorf("crash output disabled (deaths are reported as lost): %w", err))
		}
	}
	return nil
}

// send delivers one record to the current instance.
func (c *Client) send(ctx context.Context, p *pending) error {
	if p.sequence == 0 {
		c.sequence++
		p.sequence = c.sequence
	}
	p.request.InstanceId, p.request.Sequence = c.instanceID, p.sequence
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.api.Log(ctx, p.request, c.callOptions()...)
	return err
}

// flush registers if needed and delivers the queue in order. It stops at the
// first transient failure, leaving the rest queued.
func (c *Client) flush(ctx context.Context) error {
	for len(c.queue) > 0 {
		if c.instanceID == 0 {
			if err := c.register(ctx); err != nil {
				return err
			}
		}
		err := c.send(ctx, c.queue[0])
		switch kind(err) {
		case unavailable:
			return err
		case unknownInstance:
			c.instanceID = 0
			continue
		case invalidCall:
			c.report(fmt.Errorf("%w: a queued record was refused: %w", ErrInvalidRecord, err))
		}
		c.queue[0] = nil
		c.queue = c.queue[1:]
	}
	return nil
}

// renew extends the lease when it is due. An agent that no longer knows the
// instance (its buffer was replaced) gets a new one.
func (c *Client) renew(ctx context.Context) error {
	if c.instanceID == 0 || c.clock.Now().Sub(c.lastRenewal) < c.lease {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.api.Renew(ctx, &agentv1.RenewRequest{InstanceId: c.instanceID})
	switch kind(err) {
	case delivered:
		c.lastRenewal = c.clock.Now()
	case unknownInstance:
		c.instanceID = 0
		return c.register(ctx)
	}
	return err
}

// run is the background work: registration, lease renewal and delivery of the
// queue, until Close.
func (c *Client) run() {
	defer close(c.done)
	retry, retried := minRetry, false
	for {
		wait := c.step()
		switch {
		case wait != 0:
			retry = minRetry
		case retried:
			// Only a retry that the timer started backs off: a Log that wakes
			// the worker during an outage must not lengthen the wait.
			retry = min(2*retry, c.retryCap())
			wait = retry
		default:
			wait = retry
		}
		timer := c.clock.NewTimer(wait)
		select {
		case <-c.stop:
			timer.Stop()
			return
		case <-c.wake:
			timer.Stop()
			retried = false
		case <-timer.C():
			retried = true
		}
	}
}

// step does the due work and returns how long to wait, or 0 to retry soon
// after a failure.
func (c *Client) step() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx := context.Background()
	var err error
	if c.instanceID == 0 {
		err = c.register(ctx)
	}
	if err == nil {
		err = c.renew(ctx)
	}
	if err == nil {
		err = c.flush(ctx)
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			c.report(fmt.Errorf("agent unavailable, %d records queued: %w", len(c.queue), err))
		}
		return 0
	}
	return max(c.lastRenewal.Add(c.lease).Sub(c.clock.Now()), time.Millisecond)
}

func (c *Client) callOptions() []grpc.CallOption {
	if c.closing {
		return []grpc.CallOption{grpc.WaitForReady(true)}
	}
	return nil
}
