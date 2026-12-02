package monitorsdk

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Config identifies the application and where its host's agent keeps the
// buffer. Only BufferPath, App and Environment are required.
type Config struct {
	// BufferPath is the SQLite buffer that monitor-remote prepared on this host
	// (its SQLITE_PATH).
	BufferPath string
	// App and Environment name every record and the instance: at most 200 and
	// 100 bytes of UTF-8, surrounding spaces removed.
	App         string
	Environment string
	// LeasePeriod is how often the instance renews its lease, in whole seconds
	// from 1 s to 5 min. Zero means DefaultLeasePeriod.
	LeasePeriod time.Duration
	// DisableCrashOutput leaves runtime/debug.SetCrashOutput untouched, for an
	// application that already uses it. Its deaths are then reported as lost,
	// without the crash message and stack trace.
	DisableCrashOutput bool
	// OnError receives failures of the background work (the lease renewal). Nil
	// discards them: they never make the application fail.
	OnError func(error)
}

// ErrClosed is returned by Log after Close.
var ErrClosed = errors.New("monitorsdk: client is closed")

// Client reports the errors of one application and environment and, from Open
// to Close, makes remote report the application's death if it cannot: an
// unrecovered panic or a runtime fatal error (with the stack trace), or any
// other exit without Close, such as os.Exit, SIGKILL or the OOM killer
// (ADR-0024). It is safe for concurrent use.
type Client struct {
	mu          sync.RWMutex
	db          *sql.DB
	app         string
	environment string
	instance    *instance
	closed      bool
	closeErr    error
}

// Open connects to the buffer at cfg.BufferPath and registers this process as
// a running instance of cfg.App. Open one Client per process and Close it on
// a clean exit, including on SIGTERM.
func Open(ctx context.Context, cfg Config) (*Client, error) {
	app, environment, err := identity(cfg.App, cfg.Environment)
	if err != nil {
		return nil, err
	}
	period := cfg.LeasePeriod
	if period == 0 {
		period = DefaultLeasePeriod
	}
	if period < minLeasePeriod || period > maxLeasePeriod || period%time.Second != 0 {
		return nil, fmt.Errorf("lease period must be whole seconds between %s and %s", minLeasePeriod, maxLeasePeriod)
	}
	db, err := openBuffer(cfg.BufferPath)
	if err != nil {
		return nil, err
	}
	i, err := startInstance(ctx, db, app, environment, leaseOptions{period: period, crashOutput: !cfg.DisableCrashOutput, onError: cfg.OnError})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Client{db: db, app: app, environment: environment, instance: i}, nil
}

// Log records an error at level (one of Levels, case-insensitive). The record
// is checked as remote will check it, so an error wrapping ErrInvalidRecord
// means it would never be delivered. A nil error means it was accepted on this
// host: remote delivers it to central later, even if central is down now.
func (c *Client) Log(ctx context.Context, level, message string, details ...ErrorDetails) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return ErrClosed
	}
	r, err := newRecord(c.app, c.environment, strings.TrimSpace(level), message, details, time.Now().UTC())
	if err != nil {
		return err
	}
	_, err = writeRecord(ctx, c.db, r)
	return err
}

// Close is the clean exit: the instance is marked stopped, so remote reports
// no death, and the buffer is closed. Later calls return the first result.
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.closeErr
	}
	c.closed = true
	c.closeErr = errors.Join(c.instance.close(ctx), c.db.Close())
	return c.closeErr
}
