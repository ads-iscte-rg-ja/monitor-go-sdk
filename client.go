// Package monitorsdk lets an application report its errors, and its deaths, to
// the Monitor through the agent on its host (monitor-remote).
//
// Open returns a Client bound to one application and environment. Client.Log
// records an error; Client.Close is the clean exit. The SDK talks to the agent
// through its local API (monitor-api, monitor.agent.v1) over a Unix socket; the
// agent stores, delivers and retries. How the agent keeps the records is not
// part of the SDK (ADR-0025, ADR-0026).
package monitorsdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

// Name and Version identify this SDK to the agent, which records them with
// each instance so the operator knows which applications to update.
const (
	Name    = "go"
	Version = "0.3.0"
)

const (
	// DefaultLeasePeriod is how often a Client renews its instance's lease. The
	// agent considers the instance lost after three periods without a renewal.
	DefaultLeasePeriod = 10 * time.Second
	// DefaultQueueLimit is how many records a Client keeps while the agent is
	// unavailable.
	DefaultQueueLimit = 10000

	minLeasePeriod = agentv1.MinLeaseSeconds * time.Second
	maxLeasePeriod = agentv1.MaxLeaseSeconds * time.Second
	maxQueueLimit  = 1_000_000
	// callTimeout bounds each call to the agent: it is local, so a slow call
	// means an agent in trouble, and the record waits in the queue instead.
	callTimeout = 3 * time.Second
)

// Config identifies the application and its host's agent. AgentSocket, App and
// Environment are required.
type Config struct {
	// AgentSocket is the Unix socket of the agent on this host (monitor-remote's
	// AGENT_SOCKET).
	AgentSocket string
	// App and Environment name the instance and every record: at most 200 and
	// 100 bytes, surrounding spaces removed.
	App         string
	Environment string
	// LeasePeriod is how often the instance renews its lease, in whole seconds
	// from 1 s to 5 min. Zero means DefaultLeasePeriod.
	LeasePeriod time.Duration
	// QueueLimit is how many records are kept while the agent is unavailable,
	// from 1 to 1,000,000. Zero means DefaultQueueLimit. When full, the least
	// severe record, the oldest first, is dropped.
	QueueLimit int
	// DisableCrashOutput leaves runtime/debug.SetCrashOutput untouched, for an
	// application that already uses it. Its deaths are then reported as lost,
	// without the crash message and stack trace.
	DisableCrashOutput bool
	// OnError receives what the application is not told by a return value:
	// failures of the background work (registration, lease renewal, delivery
	// of queued records) and dropped records. Nil discards them; they never
	// make the application fail.
	OnError func(error)
}

var (
	// ErrInvalidRecord is wrapped by every error caused by the record itself;
	// retrying it will not help. The agent's reason follows.
	ErrInvalidRecord = errors.New("monitorsdk: invalid record")
	// ErrInvalidConfig is wrapped by Open's errors caused by the Config.
	ErrInvalidConfig = errors.New("monitorsdk: invalid configuration")
	// ErrQueueFull is returned by Log when the agent is unavailable and the
	// queue holds only records more severe than this one, which is dropped.
	ErrQueueFull = errors.New("monitorsdk: queue full, record dropped")
	// ErrClosed is returned by Log after Close.
	ErrClosed = errors.New("monitorsdk: client is closed")
)

// ErrorDetails supplies optional diagnostics and the original event time.
type ErrorDetails struct {
	StackTrace *string
	// Metadata is a JSON object; empty means {}.
	Metadata json.RawMessage
	// CreatedAt is when the error happened; zero means the time of Log.
	CreatedAt time.Time
}

// Stats describes the records that the agent has not acknowledged.
type Stats struct {
	// Queued records wait for the agent.
	Queued int
	// Dropped records were discarded because the queue was full.
	Dropped int64
}

// Client reports the errors of one application and environment and, from Open
// to Close, makes the agent report the application's death if it cannot: an
// unrecovered panic or a runtime fatal error (with the stack trace), or any
// other exit without Close, such as os.Exit, SIGKILL or the OOM killer
// (ADR-0024). It is safe for concurrent use.
type Client struct {
	conn        *grpc.ClientConn
	api         agentv1.AgentServiceClient
	app         string
	environment string
	lease       time.Duration
	queueLimit  int
	onError     func(error)
	clock       clock
	crash       *crashOutput // nil: disabled, or owned by another Client

	// mu serializes the calls to the agent, so records arrive in order, and
	// guards the state below.
	mu          sync.Mutex
	instanceID  int64 // 0 until registered
	sequence    int64 // last sequence given to a record of this instance
	lastRenewal time.Time
	// closing makes the calls wait for the connection (within callTimeout):
	// Close may run just as the agent comes back, while Log never blocks.
	closing  bool
	queue    []*pending
	dropped  int64
	closed   bool
	closeErr error

	wake chan struct{}
	stop chan struct{}
	done chan struct{}
}

// Open connects to the agent at cfg.AgentSocket and registers this process as
// a running instance of cfg.App. If the agent is unavailable, Open still
// succeeds: the Client registers in the background and queues the records
// meanwhile. Open one Client per process and Close it on a clean exit,
// including on SIGTERM.
func Open(ctx context.Context, cfg Config) (*Client, error) {
	return open(ctx, cfg, systemClock{})
}

func open(ctx context.Context, cfg Config, clk clock) (*Client, error) {
	c, err := newClient(cfg, clk)
	if err != nil {
		return nil, err
	}
	if !cfg.DisableCrashOutput {
		if c.crash, err = takeCrashOutput(); err != nil {
			_ = c.conn.Close()
			return nil, err
		}
	}
	c.mu.Lock()
	err = c.register(ctx)
	c.mu.Unlock()
	if kind(err) == invalidCall {
		_ = c.release() // the registration error is the one that matters
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if err != nil {
		c.report(fmt.Errorf("register with the agent (retrying in the background): %w", err))
	}
	go c.run()
	return c, nil
}

func newClient(cfg Config, clk clock) (*Client, error) {
	app, environment := strings.TrimSpace(cfg.App), strings.TrimSpace(cfg.Environment)
	if app == "" || environment == "" || !utf8.ValidString(app) || !utf8.ValidString(environment) {
		return nil, fmt.Errorf("%w: application and environment are required, in UTF-8", ErrInvalidConfig)
	}
	lease := cfg.LeasePeriod
	if lease == 0 {
		lease = DefaultLeasePeriod
	}
	if lease < minLeasePeriod || lease > maxLeasePeriod || lease%time.Second != 0 {
		return nil, fmt.Errorf("%w: lease period must be whole seconds between %s and %s", ErrInvalidConfig, minLeasePeriod, maxLeasePeriod)
	}
	limit := cfg.QueueLimit
	if limit == 0 {
		limit = DefaultQueueLimit
	}
	if limit < 1 || limit > maxQueueLimit {
		return nil, fmt.Errorf("%w: queue limit must be between 1 and %d", ErrInvalidConfig, maxQueueLimit)
	}
	if strings.TrimSpace(cfg.AgentSocket) == "" {
		return nil, fmt.Errorf("%w: the agent socket is required", ErrInvalidConfig)
	}
	socket, err := filepath.Abs(cfg.AgentSocket)
	if err != nil {
		return nil, fmt.Errorf("%w: agent socket: %w", ErrInvalidConfig, err)
	}
	conn, err := grpc.NewClient("unix://"+socket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(agentv1.MaxMessageBytes)),
		// The agent is local: reconnect within seconds after it restarts.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}))
	if err != nil {
		return nil, fmt.Errorf("%w: agent socket: %w", ErrInvalidConfig, err)
	}
	return &Client{
		conn: conn, api: agentv1.NewAgentServiceClient(conn), app: app, environment: environment, lease: lease,
		queueLimit: limit, onError: cfg.OnError, clock: clk,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}, nil
}

// Log records an error at level (one of Levels, case-insensitive). nil means
// the agent stored it, or, while the agent is unavailable, that it is queued
// and will be delivered in order when the agent returns. An error wrapping
// ErrInvalidRecord means it can never be delivered.
func (c *Client) Log(ctx context.Context, level, message string, details ...ErrorDetails) error {
	p, err := newPending(level, message, details, c.clock.Now())
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.instanceID != 0 && len(c.queue) == 0 {
		switch err := c.send(ctx, p); kind(err) {
		case delivered:
			return nil
		case invalidCall:
			return fmt.Errorf("%w: %w", ErrInvalidRecord, err)
		case unknownInstance:
			c.instanceID = 0
		}
	}
	if !c.enqueue(p) {
		return ErrQueueFull
	}
	c.signal()
	return nil
}

// Stats reports the records not yet acknowledged by the agent.
func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{Queued: len(c.queue), Dropped: c.dropped}
}

// Close is the clean exit. It delivers the queued records while ctx allows,
// ends the instance so the agent reports no death, and releases the crash
// output. Records it could not deliver are lost, and counted in the error.
// Later calls return the first result.
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		defer c.mu.Unlock()
		return c.closeErr
	}
	c.closed = true
	c.mu.Unlock()
	close(c.stop)
	<-c.done

	c.mu.Lock()
	defer c.mu.Unlock()
	c.closing = true
	var errs []error
	if err := c.flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("%d records not delivered: %w", len(c.queue), err))
	}
	if c.instanceID != 0 {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		_, err := c.api.Close(callCtx, &agentv1.CloseRequest{InstanceId: c.instanceID}, c.callOptions()...)
		cancel()
		if err != nil && kind(err) != unknownInstance {
			errs = append(errs, fmt.Errorf("close the instance (the agent will report it lost): %w", err))
		}
	}
	errs = append(errs, c.release())
	c.closeErr = errors.Join(errs...)
	return c.closeErr
}

// release gives back the crash output and the connection.
func (c *Client) release() error {
	var errs []error
	if c.crash != nil {
		errs = append(errs, c.crash.release())
	}
	return errors.Join(append(errs, c.conn.Close())...)
}

func (c *Client) report(err error) {
	if c.onError != nil {
		c.onError(err)
	}
}

func (c *Client) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
