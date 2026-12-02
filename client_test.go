package monitorsdk_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	monitorsdk "github.com/ads-iscte-rg-ja/monitor-go-sdk"
)

func config(path string) monitorsdk.Config {
	return monitorsdk.Config{BufferPath: path, App: "app", Environment: "prod"}
}

func open(t *testing.T, cfg monitorsdk.Config) *monitorsdk.Client {
	t.Helper()
	client, err := monitorsdk.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

// crashFile is the convention shared with remote (appwatch.CrashDir): the test
// spells it out, so changing it on one side fails here.
func crashFile(bufferPath string, id int) string {
	return filepath.Join(bufferPath+".crash", strconv.Itoa(id)+".log")
}

type instanceRow struct {
	app, env, state, lastBeat string
	pid, lease                int
	startTicks                sql.NullInt64
	namespace, endedAt        sql.NullString
}

func readInstance(t *testing.T, inspect *sql.DB, id int) instanceRow {
	t.Helper()
	var row instanceRow
	err := inspect.QueryRow(`SELECT app_name,environment,state,last_beat_at,pid,lease_seconds,process_start_ticks,pid_namespace,ended_at
		FROM app_instances WHERE id=?`, id).Scan(&row.app, &row.env, &row.state, &row.lastBeat, &row.pid, &row.lease,
		&row.startTicks, &row.namespace, &row.endedAt)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func count(t *testing.T, inspect *sql.DB, query string) int {
	t.Helper()
	var n int
	if err := inspect.QueryRow(query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestOpenRejectsInvalidConfig(t *testing.T) {
	path, inspect := preparedBuffer(t)
	unprepared := filepath.Join(t.TempDir(), "empty.db")
	db, err := sql.Open("sqlite3", unprepared)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE unrelated(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	for _, test := range []struct {
		name          string
		change        func(*monitorsdk.Config)
		invalidRecord bool
	}{
		{"blank path", func(c *monitorsdk.Config) { c.BufferPath = " " }, false},
		{"missing buffer", func(c *monitorsdk.Config) { c.BufferPath = filepath.Join(t.TempDir(), "missing.db") }, false},
		{"buffer not prepared by remote", func(c *monitorsdk.Config) { c.BufferPath = unprepared }, false},
		{"missing app", func(c *monitorsdk.Config) { c.App = "  " }, true},
		{"missing environment", func(c *monitorsdk.Config) { c.Environment = "" }, true},
		{"app too long", func(c *monitorsdk.Config) { c.App = strings.Repeat("a", 201) }, true},
		{"environment too long", func(c *monitorsdk.Config) { c.Environment = strings.Repeat("e", 101) }, true},
		{"app not UTF-8", func(c *monitorsdk.Config) { c.App = "app\xff" }, true},
		{"lease too short", func(c *monitorsdk.Config) { c.LeasePeriod = 500 * time.Millisecond }, false},
		{"lease too long", func(c *monitorsdk.Config) { c.LeasePeriod = 6 * time.Minute }, false},
		{"lease not whole seconds", func(c *monitorsdk.Config) { c.LeasePeriod = 1500 * time.Millisecond }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := config(path)
			test.change(&cfg)
			client, err := monitorsdk.Open(context.Background(), cfg)
			if err == nil {
				_ = client.Close(context.Background())
				t.Fatal("want error, got nil")
			}
			if errors.Is(err, monitorsdk.ErrInvalidRecord) != test.invalidRecord {
				t.Fatalf("errors.Is(err, ErrInvalidRecord) must be %v: %v", test.invalidRecord, err)
			}
		})
	}
	if n := count(t, inspect, "SELECT COUNT(*) FROM app_instances"); n != 0 {
		t.Fatalf("a refused Open must not register an instance, got %d", n)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(unprepared), "missing.db")); !os.IsNotExist(err) {
		t.Fatalf("Open must not create a buffer (stat err: %v)", err)
	}
}

func TestOpenNeedsTheRemoteSchemaWithInstances(t *testing.T) {
	path, inspect := preparedBuffer(t)
	if _, err := inspect.Exec("DROP TABLE app_instances"); err != nil {
		t.Fatal(err)
	}
	_, err := monitorsdk.Open(context.Background(), config(path))
	if err == nil || !strings.Contains(err.Error(), "app_instances") {
		t.Fatalf("want an error naming app_instances, got %v", err)
	}
}

func TestOpenRegistersAndCloseStops(t *testing.T) {
	path, inspect := preparedBuffer(t)
	client := open(t, monitorsdk.Config{BufferPath: path, App: " app ", Environment: " prod "})

	row := readInstance(t, inspect, 1)
	if row.app != "app" || row.env != "prod" || row.state != "running" || row.endedAt.Valid {
		t.Fatalf("instance not registered as running: %+v", row)
	}
	if row.pid != os.Getpid() || row.lease != int(monitorsdk.DefaultLeasePeriod/time.Second) {
		t.Fatalf("pid=%d lease=%d, want %d and the default lease", row.pid, row.lease, os.Getpid())
	}
	if runtime.GOOS == "linux" && (!row.startTicks.Valid || !strings.HasPrefix(row.namespace.String, "pid:[")) {
		t.Fatalf("process identity missing on Linux: ticks=%v namespace=%v", row.startTicks, row.namespace)
	}
	info, err := os.Stat(crashFile(path, 1))
	if err != nil {
		t.Fatalf("crash output file: %v", err)
	}
	if info.Size() != 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("crash output file must start empty and private: size=%d mode=%v", info.Size(), info.Mode().Perm())
	}

	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("second Close must repeat the first result, got %v", err)
	}
	if err := client.Log(context.Background(), monitorsdk.LevelError, "too late"); !errors.Is(err, monitorsdk.ErrClosed) {
		t.Fatalf("Log after Close: want ErrClosed, got %v", err)
	}
	if row := readInstance(t, inspect, 1); row.state != "stopped" || !row.endedAt.Valid {
		t.Fatalf("Close must mark the instance stopped: %+v", row)
	}
	if _, err := os.Stat(crashFile(path, 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Close must remove the crash output file (stat err: %v)", err)
	}
}

func TestLogQueuesARecordForDelivery(t *testing.T) {
	path, inspect := preparedBuffer(t)
	client := open(t, config(path))
	createdAt := time.Date(2026, 11, 19, 10, 30, 0, 0, time.FixedZone("WET", 0))
	stack := "main.go:12"

	if err := client.Log(context.Background(), " warn ", "disk almost full",
		monitorsdk.ErrorDetails{CreatedAt: createdAt, StackTrace: &stack}); err != nil {
		t.Fatalf("Log: %v", err)
	}
	if err := client.Log(context.Background(), monitorsdk.LevelInfo, "started"); err != nil {
		t.Fatalf("Log: %v", err)
	}

	var app, env, level, metadata, storedCreatedAt, storedStack string
	var pending int
	err := inspect.QueryRow(`SELECT e.app_name, e.environment, e.level, e.metadata, e.created_at, e.stack_trace,
		(SELECT COUNT(*) FROM delivery_status d WHERE d.record_type='error_log' AND d.record_id=e.id AND d.sent_at IS NULL)
		FROM error_logs e WHERE e.id=1`).Scan(&app, &env, &level, &metadata, &storedCreatedAt, &storedStack, &pending)
	if err != nil {
		t.Fatal(err)
	}
	if app != "app" || env != "prod" || level != "WARN" || storedStack != stack {
		t.Fatalf("record not written as given: app=%q env=%q level=%q stack=%q", app, env, level, storedStack)
	}
	if metadata != "{}" || storedCreatedAt != createdAt.UTC().Format(time.RFC3339Nano) || pending != 1 {
		t.Fatalf("metadata=%q created_at=%q pending=%d", metadata, storedCreatedAt, pending)
	}
	if n := count(t, inspect, "SELECT COUNT(*) FROM delivery_status WHERE sent_at IS NULL"); n != 2 {
		t.Fatalf("want 2 queued records, got %d", n)
	}
}

// Every record the SDK accepts must pass remote's validation; everything
// remote would quarantine is refused here, wrapped in ErrInvalidRecord.
func TestLogRefusesWhatRemoteWouldQuarantine(t *testing.T) {
	path, inspect := preparedBuffer(t)
	client := open(t, config(path))
	ctx := context.Background()
	text := func(n int) *string { s := strings.Repeat("s", n); return &s }
	metadata := func(n int) json.RawMessage { return json.RawMessage(`"` + strings.Repeat("m", n-2) + `"`) }
	badStack := "frame \xff"

	for _, test := range []struct {
		name, level, message string
		details              monitorsdk.ErrorDetails
	}{
		{"unknown level", "DEBUG", "boom", monitorsdk.ErrorDetails{}},
		{"blank message", "ERROR", "  ", monitorsdk.ErrorDetails{}},
		{"message too long", "ERROR", strings.Repeat("x", 16385), monitorsdk.ErrorDetails{}},
		{"stack trace too long", "ERROR", "boom", monitorsdk.ErrorDetails{StackTrace: text(65537)}},
		{"metadata too long", "ERROR", "boom", monitorsdk.ErrorDetails{Metadata: metadata(32769)}},
		{"metadata not JSON", "ERROR", "boom", monitorsdk.ErrorDetails{Metadata: json.RawMessage(`{`)}},
		{"message not UTF-8", "ERROR", "bad \xff bytes", monitorsdk.ErrorDetails{}},
		{"stack trace not UTF-8", "ERROR", "boom", monitorsdk.ErrorDetails{StackTrace: &badStack}},
		{"metadata not UTF-8", "ERROR", "boom", monitorsdk.ErrorDetails{Metadata: json.RawMessage("\"\xff\"")}},
		{"event in the future", "ERROR", "boom", monitorsdk.ErrorDetails{CreatedAt: time.Now().Add(time.Hour)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := client.Log(ctx, test.level, test.message, test.details); !errors.Is(err, monitorsdk.ErrInvalidRecord) {
				t.Fatalf("want ErrInvalidRecord, got %v", err)
			}
		})
	}
	if err := client.Log(ctx, "ERROR", "boom", monitorsdk.ErrorDetails{}, monitorsdk.ErrorDetails{}); err == nil {
		t.Fatal("two details accepted")
	}
	if n := count(t, inspect, "SELECT COUNT(*) FROM error_logs"); n != 0 {
		t.Fatalf("refused records must not be written, got %d", n)
	}

	// The limits themselves are accepted.
	if err := client.Log(ctx, "ERROR", strings.Repeat("x", 16384),
		monitorsdk.ErrorDetails{StackTrace: text(65536), Metadata: metadata(32768)}); err != nil {
		t.Fatalf("a record at the limits must be accepted: %v", err)
	}
}

func TestLogIsAtomic(t *testing.T) {
	path, inspect := preparedBuffer(t)
	client := open(t, config(path))
	if _, err := inspect.Exec(`CREATE TRIGGER fail_queue BEFORE INSERT ON delivery_status
		BEGIN SELECT RAISE(ABORT, 'injected queue failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := client.Log(context.Background(), "ERROR", "boom"); err == nil {
		t.Fatal("queue failure was ignored")
	}
	if n := count(t, inspect, "SELECT COUNT(*) FROM error_logs"); n != 0 {
		t.Fatalf("an error without a delivery entry would never be sent: rows=%d", n)
	}
}

func TestLogAndCloseAreSafeTogether(t *testing.T) {
	path, inspect := preparedBuffer(t)
	client, err := monitorsdk.Open(context.Background(), config(path))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 40)
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := client.Log(context.Background(), "INFO", "concurrent"); err != nil && !errors.Is(err, monitorsdk.ErrClosed) {
				failures <- err
			}
		}()
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("Log failed for another reason than Close: %v", err)
	}
	if logs, queued := count(t, inspect, "SELECT COUNT(*) FROM error_logs"),
		count(t, inspect, "SELECT COUNT(*) FROM delivery_status"); logs != queued {
		t.Fatalf("every accepted record must be queued: logs=%d queued=%d", logs, queued)
	}
}

func TestOnlyOneClientOwnsTheCrashOutput(t *testing.T) {
	path, inspect := preparedBuffer(t)
	first := open(t, config(path))

	if _, err := monitorsdk.Open(context.Background(), config(path)); err == nil || !strings.Contains(err.Error(), "crash output") {
		t.Fatalf("a second owner of the crash output must be refused, got %v", err)
	}
	cfg := config(path)
	cfg.DisableCrashOutput = true
	open(t, cfg)
	if _, err := os.Stat(crashFile(path, 2)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a client without crash output must not create the file (stat err: %v)", err)
	}
	if n := count(t, inspect, "SELECT COUNT(*) FROM app_instances WHERE state='running'"); n != 2 {
		t.Fatalf("the refused Open must not register an instance: running=%d", n)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	open(t, config(path)) // released by Close
}

func TestOpenFailureEndsTheRegisteredInstance(t *testing.T) {
	path, inspect := preparedBuffer(t)
	// A file where the crash directory should be makes the crash output fail.
	if err := os.WriteFile(path+".crash", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := monitorsdk.Open(context.Background(), config(path)); err == nil {
		t.Fatal("want error, got nil")
	}
	if row := readInstance(t, inspect, 1); row.state != "stopped" {
		t.Fatalf("an instance that did not start must not be reported by remote: %+v", row)
	}
	cfg := config(path)
	cfg.DisableCrashOutput = true
	open(t, cfg) // the failed Open released the crash output and the buffer
}

func TestLeaseRenewsAndRevivesALostInstance(t *testing.T) {
	path, inspect := preparedBuffer(t)
	open(t, monitorsdk.Config{BufferPath: path, App: "app", Environment: "prod", LeasePeriod: time.Second, DisableCrashOutput: true})
	// Remote declared it lost (for example, the host was suspended).
	if _, err := inspect.Exec(`UPDATE app_instances SET state='lost', ended_at='2026-01-01T00:00:00Z',
		last_beat_at='2026-01-01T00:00:00Z' WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		row := readInstance(t, inspect, 1)
		if row.state == "running" && !row.endedAt.Valid && row.lastBeat > "2026-01-01T00:00:00Z" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease not renewed: %+v", row)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestBackgroundFailuresGoToOnError(t *testing.T) {
	path, inspect := preparedBuffer(t)
	var once sync.Once
	failed := make(chan error)
	open(t, monitorsdk.Config{
		BufferPath: path, App: "app", Environment: "prod", LeasePeriod: time.Second, DisableCrashOutput: true,
		OnError: func(err error) { once.Do(func() { failed <- err }) },
	})
	if _, err := inspect.Exec("DELETE FROM app_instances WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failed:
		if !strings.Contains(err.Error(), "no longer registered") {
			t.Fatalf("unexpected renewal error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("renewal failure was not reported")
	}
}

// crashHelperEnv makes the test binary act as an application that dies
// without reporting: the parent test checks what it left behind.
const crashHelperEnv = "MONITOR_SDK_CRASH_HELPER"

func TestCrashHelperProcess(t *testing.T) {
	mode, path, ok := strings.Cut(os.Getenv(crashHelperEnv), ":")
	if !ok {
		t.Skip("helper process for TestDeathsLeaveTheCrashOutput")
	}
	if _, err := monitorsdk.Open(context.Background(), monitorsdk.Config{BufferPath: path, App: "crasher", Environment: "test"}); err != nil {
		t.Fatal(err)
	}
	switch mode {
	case "panic":
		go func() { panic("boom from a goroutine") }()
		select {}
	case "fatal":
		// A runtime fatal error, which recover() cannot catch.
		var mu sync.Mutex
		mu.Unlock() //nolint:staticcheck // SA2001: the fatal error is the point
	}
}

func TestDeathsLeaveTheCrashOutput(t *testing.T) {
	for _, test := range []struct{ mode, want string }{
		{"panic", "panic: boom from a goroutine"},
		// The runtime writes a fatal error's headline only to stderr; the crash
		// output gets the stack trace, which names the failing call.
		{"fatal", "internal/sync.fatal"},
	} {
		t.Run(test.mode, func(t *testing.T) {
			path, inspect := preparedBuffer(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
			cmd.Env = append(os.Environ(), crashHelperEnv+"="+test.mode+":"+path)
			if err := cmd.Run(); err == nil {
				t.Fatal("the helper process was expected to die")
			}
			output, err := os.ReadFile(crashFile(path, 1))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(output), test.want) || !strings.Contains(string(output), "goroutine ") {
				t.Fatalf("crash output lacks the cause or the stack:\n%s", output)
			}
			// The process never closed the client: remote must find it running.
			if row := readInstance(t, inspect, 1); row.state != "running" || row.app != "crasher" {
				t.Fatalf("dead instance must still be registered as running: %+v", row)
			}
		})
	}
}
