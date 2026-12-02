package monitorsdk

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"sync"
	"time"
)

// DefaultLeasePeriod is how often a Client renews its instance's lease. Remote
// considers the instance lost after three periods without a renewal (ADR-0024).
const DefaultLeasePeriod = 10 * time.Second

const (
	minLeasePeriod = time.Second
	maxLeasePeriod = 5 * time.Minute
	beatTimeout    = 5 * time.Second
)

type leaseOptions struct {
	period      time.Duration
	crashOutput bool
	onError     func(error)
}

// instance is this process registered for failure detection (ADR-0024).
// Remote reports its death even when the application cannot: an unrecovered
// panic or a runtime fatal error (with the stack trace), or any other exit
// without close, such as os.Exit, SIGKILL or the OOM killer.
type instance struct {
	db          *sql.DB
	id          int64
	crashPath   string
	crashOutput bool
	stop        context.CancelFunc
	done        chan struct{}
}

// The runtime keeps a single crash output per process, so only one instance
// may own it at a time.
var crashOutputOwner struct {
	sync.Mutex
	taken bool
}

// startInstance registers this process as a running instance of app, renews
// its lease in the background and, unless disabled, sends the runtime's crash
// output to crashFile, where remote reads it.
func startInstance(ctx context.Context, db *sql.DB, app, environment string, opts leaseOptions) (*instance, error) {
	if err := requireIntegerColumn(ctx, db, "app_instances", "id"); err != nil {
		return nil, fmt.Errorf("%w; app_instances needs monitor-remote with ADR-0024", err)
	}
	if opts.crashOutput {
		if err := takeCrashOutput(); err != nil {
			return nil, err
		}
	}
	i, err := register(ctx, db, app, environment, opts)
	if err != nil {
		if opts.crashOutput {
			releaseCrashOutput()
		}
		return nil, err
	}
	i.startRenewal(opts)
	return i, nil
}

func takeCrashOutput() error {
	crashOutputOwner.Lock()
	defer crashOutputOwner.Unlock()
	if crashOutputOwner.taken {
		return fmt.Errorf("another Client in this process owns the crash output; close it or set DisableCrashOutput")
	}
	crashOutputOwner.taken = true
	return nil
}

func releaseCrashOutput() {
	crashOutputOwner.Lock()
	defer crashOutputOwner.Unlock()
	crashOutputOwner.taken = false
}

// register inserts the running instance and, when enabled, points the crash
// output at its file. A failure after the insert ends the row as stopped, so
// remote never reports an instance that did not start.
func register(ctx context.Context, db *sql.DB, app, environment string, opts leaseOptions) (*instance, error) {
	bufferPath, err := databaseFile(ctx, db)
	if err != nil {
		return nil, err
	}
	now := timestamp(time.Now())
	result, err := db.ExecContext(ctx, `INSERT INTO app_instances(app_name,environment,pid,process_start_ticks,pid_namespace,lease_seconds,started_at,last_beat_at)
 VALUES(?,?,?,?,?,?,?,?)`, app, environment, os.Getpid(), processStartTicks(), pidNamespace(), int(opts.period/time.Second), now, now)
	if err != nil {
		return nil, fmt.Errorf("register application instance: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return nil, err
	}
	i := &instance{db: db, id: id, crashOutput: opts.crashOutput}
	if i.crashOutput {
		i.crashPath = crashFile(bufferPath, id)
		if err := setCrashOutput(i.crashPath); err != nil {
			_ = i.markStopped(context.WithoutCancel(ctx))
			return nil, err
		}
	}
	return i, nil
}

// crashFile is where the runtime of instance id writes its crash output: a
// directory next to the buffer, named after it. Remote derives the same path
// (monitor-remote internal/appwatch.CrashDir); the convention is part of the
// buffer contract.
func crashFile(bufferPath string, id int64) string {
	return filepath.Join(bufferPath+".crash", strconv.FormatInt(id, 10)+".log")
}

func databaseFile(ctx context.Context, db *sql.DB) (string, error) {
	var path string
	if err := db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		return "", fmt.Errorf("locate monitor database file: %w", err)
	}
	if path == "" {
		return "", fmt.Errorf("monitor database must be a file")
	}
	return path, nil
}

func setCrashOutput(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create crash output directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // G304: crashFile of the opened buffer and a numeric ID, not caller input
	if err != nil {
		return fmt.Errorf("create crash output file: %w", err)
	}
	// The runtime duplicates the descriptor, so the file can be closed at once.
	defer file.Close()
	if err := debug.SetCrashOutput(file, debug.CrashOptions{}); err != nil {
		return fmt.Errorf("set crash output: %w", err)
	}
	return nil
}

func (i *instance) startRenewal(opts leaseOptions) {
	ctx, stop := context.WithCancel(context.Background())
	i.stop, i.done = stop, make(chan struct{})
	go func() {
		defer close(i.done)
		ticker := time.NewTicker(opts.period)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := i.renew(ctx); err != nil && ctx.Err() == nil && opts.onError != nil {
					opts.onError(err)
				}
			}
		}
	}()
}

// renew extends the lease. An instance that remote already declared lost (the
// process was suspended longer than three leases) is running again.
func (i *instance) renew(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, beatTimeout)
	defer cancel()
	result, err := i.db.ExecContext(ctx, `UPDATE app_instances SET last_beat_at=?, state='running', ended_at=NULL
 WHERE id=? AND state IN ('running','lost')`, timestamp(time.Now()), i.id)
	if err != nil {
		return fmt.Errorf("renew application instance lease: %w", err)
	}
	if rows, err := result.RowsAffected(); err == nil && rows == 0 {
		return fmt.Errorf("application instance %d is no longer registered as running", i.id)
	}
	return nil
}

// close is the clean exit: it stops the renewal, restores the crash output and
// marks the instance stopped, so remote reports nothing.
func (i *instance) close(ctx context.Context) error {
	i.stop()
	<-i.done
	var errs []error
	if i.crashOutput {
		if err := debug.SetCrashOutput(nil, debug.CrashOptions{}); err != nil {
			errs = append(errs, fmt.Errorf("restore crash output: %w", err))
		}
		releaseCrashOutput()
		if err := os.Remove(i.crashPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove crash output file: %w", err))
		}
	}
	if err := i.markStopped(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (i *instance) markStopped(ctx context.Context) error {
	if _, err := i.db.ExecContext(ctx, `UPDATE app_instances SET state='stopped', ended_at=? WHERE id=? AND state='running'`,
		timestamp(time.Now()), i.id); err != nil {
		return fmt.Errorf("mark application instance stopped: %w", err)
	}
	return nil
}

func timestamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
