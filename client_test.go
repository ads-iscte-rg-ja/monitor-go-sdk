package monitorsdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"

	monitorsdk "github.com/ads-iscte-rg-ja/monitor-go-sdk"
)

type errorLog struct {
	mu   sync.Mutex
	errs []error
}

func (l *errorLog) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *errorLog) has(target error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.errs, func(err error) bool { return errors.Is(err, target) })
}

func config(a *fakeAgent) monitorsdk.Config {
	return monitorsdk.Config{AgentSocket: a.socket, App: "app", Environment: "prod"}
}

// open opens a client whose background work follows a fake clock, which only
// moves when the test fires a timer (TE3).
func open(t *testing.T, cfg monitorsdk.Config) (*monitorsdk.Client, *fakeClock) {
	t.Helper()
	clk := newFakeClock()
	client, err := monitorsdk.OpenWithClock(context.Background(), cfg, clk)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	return client, clk
}

func TestOpenRegistersTheProcess(t *testing.T) {
	a := newFakeAgent(t).start()
	_, _ = open(t, monitorsdk.Config{AgentSocket: a.socket, App: " app ", Environment: " prod ", LeasePeriod: 30 * time.Second})

	if len(a.registrations) != 1 {
		t.Fatalf("want 1 registration, got %d", len(a.registrations))
	}
	r := a.registrations[0]
	if r.GetAppName() != "app" || r.GetEnvironment() != "prod" || r.GetLeaseSeconds() != 30 || !r.GetCrashOutput() {
		t.Fatalf("registration: %+v", r)
	}
	if r.GetSdk().GetName() != monitorsdk.Name || r.GetSdk().GetVersion() != monitorsdk.Version {
		t.Fatalf("the SDK must identify itself: %+v", r.GetSdk())
	}
	if r.GetProcess().GetPid() != int32(os.Getpid()) {
		t.Fatalf("pid %d, want %d", r.GetProcess().GetPid(), os.Getpid())
	}
	if runtime.GOOS == "linux" && (r.GetProcess().StartTicks == nil || !strings.HasPrefix(r.GetProcess().GetPidNamespace(), "pid:[")) {
		t.Fatalf("process identity missing on Linux: %+v", r.GetProcess())
	}
	info, err := os.Stat(a.crashDir + "/1.log")
	if err != nil {
		t.Fatalf("crash output file at the path the agent gave: %v", err)
	}
	if info.Size() != 0 || info.Mode().Perm() != 0o640 {
		t.Fatalf("crash output file must start empty and readable by the agent group: size=%d mode=%v", info.Size(), info.Mode().Perm())
	}
}

func TestOpenRejectsInvalidConfig(t *testing.T) {
	a := newFakeAgent(t).start()
	for _, test := range []struct {
		name   string
		change func(*monitorsdk.Config)
	}{
		{"no socket", func(c *monitorsdk.Config) { c.AgentSocket = " " }},
		{"missing app", func(c *monitorsdk.Config) { c.App = "  " }},
		{"missing environment", func(c *monitorsdk.Config) { c.Environment = "" }},
		{"app not UTF-8", func(c *monitorsdk.Config) { c.App = "app\xff" }},
		{"lease too short", func(c *monitorsdk.Config) { c.LeasePeriod = 500 * time.Millisecond }},
		{"lease too long", func(c *monitorsdk.Config) { c.LeasePeriod = 6 * time.Minute }},
		{"lease not whole seconds", func(c *monitorsdk.Config) { c.LeasePeriod = 1500 * time.Millisecond }},
		{"negative queue limit", func(c *monitorsdk.Config) { c.QueueLimit = -1 }},
		{"queue limit too large", func(c *monitorsdk.Config) { c.QueueLimit = 1_000_001 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := config(a)
			test.change(&cfg)
			client, err := monitorsdk.Open(context.Background(), cfg)
			if err == nil {
				_ = client.Close(context.Background())
				t.Fatal("want error, got nil")
			}
			if !errors.Is(err, monitorsdk.ErrInvalidConfig) {
				t.Fatalf("want ErrInvalidConfig, got %v", err)
			}
		})
	}
	// The agent's own verdict on the registration is final too.
	a.set(func(a *fakeAgent) { a.rejectRegister = true })
	if _, err := monitorsdk.Open(context.Background(), config(a)); !errors.Is(err, monitorsdk.ErrInvalidConfig) ||
		!strings.Contains(err.Error(), "exceeds 200 bytes") {
		t.Fatalf("want ErrInvalidConfig with the agent's reason, got %v", err)
	}
	a.set(func(a *fakeAgent) { a.rejectRegister = false })
	_, _ = open(t, config(a)) // the refused Opens released the crash output
}

func TestLogDeliversInOrderWithGrowingSequences(t *testing.T) {
	a := newFakeAgent(t).start()
	client, clk := open(t, config(a))
	ctx := context.Background()
	stack, created := "main.go:12", time.Date(2026, 11, 19, 10, 30, 0, 0, time.UTC)

	if err := client.Log(ctx, " warn ", "disk almost full",
		monitorsdk.ErrorDetails{StackTrace: &stack, Metadata: json.RawMessage(`{"disk":"/"}`), CreatedAt: created}); err != nil {
		t.Fatal(err)
	}
	for _, message := range []string{"second", "third"} {
		if err := client.Log(ctx, monitorsdk.LevelError, message); err != nil {
			t.Fatal(err)
		}
	}
	_, logs, _, _ := a.snapshot()
	if len(logs) != 3 {
		t.Fatalf("want 3 records, got %d", len(logs))
	}
	first := logs[0].request
	if first.GetLevel() != agentv1.Level_LEVEL_WARN || first.GetMessage() != "disk almost full" || first.GetStackTrace() != stack ||
		first.GetMetadataJson() != `{"disk":"/"}` || !first.GetCreatedAt().AsTime().Equal(created) {
		t.Fatalf("record not sent as given: %+v", first)
	}
	for i, log := range logs {
		if log.instance != 1 || log.sequence != int64(i+1) {
			t.Fatalf("record %d: instance %d sequence %d", i, log.instance, log.sequence)
		}
	}
	if at := logs[1].request.GetCreatedAt().AsTime(); !at.Equal(clk.Now()) {
		t.Fatalf("a zero CreatedAt must be the time of Log, got %v", at)
	}
	if stats := client.Stats(); stats != (monitorsdk.Stats{}) {
		t.Fatalf("nothing should wait: %+v", stats)
	}
}

func TestLogRefusesRecordsThatCanNeverBeDelivered(t *testing.T) {
	a := newFakeAgent(t).start()
	client, _ := open(t, config(a))
	ctx := context.Background()
	badStack := "frame \xff"
	for _, test := range []struct {
		name, level, message string
		details              monitorsdk.ErrorDetails
	}{
		{"unknown level", "DEBUG", "boom", monitorsdk.ErrorDetails{}},
		{"message not UTF-8", "ERROR", "bad \xff", monitorsdk.ErrorDetails{}},
		{"stack trace not UTF-8", "ERROR", "boom", monitorsdk.ErrorDetails{StackTrace: &badStack}},
		{"metadata not UTF-8", "ERROR", "boom", monitorsdk.ErrorDetails{Metadata: json.RawMessage("\"\xff\"")}},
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
	// Every other rule is the agent's, and its reason reaches the caller.
	a.set(func(a *fakeAgent) { a.rejectMessage = "too long" })
	if err := client.Log(ctx, "ERROR", "too long"); !errors.Is(err, monitorsdk.ErrInvalidRecord) || !strings.Contains(err.Error(), "exceeds 16 KiB") {
		t.Fatalf("want ErrInvalidRecord with the agent's reason, got %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := client.Log(canceled, "ERROR", "boom"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a canceled context must be refused before anything is sent: %v", err)
	}
	if got := a.messages(); len(got) != 0 {
		t.Fatalf("refused records must not be stored: %v", got)
	}
}

// A record gRPC cannot carry used to be queued, blocking every record behind
// it, PANICs included, for the life of the process: Log refuses it at once.
// No agent is needed, since nothing is sent.
func TestLogRefusesARecordTheTransportCannotCarry(t *testing.T) {
	ctx := context.Background()
	client, err := monitorsdk.Open(ctx, monitorsdk.Config{AgentSocket: filepath.Join(t.TempDir(), "no-agent.sock"),
		App: "app", Environment: "prod", DisableCrashOutput: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_ = client.Close(closeCtx)
	})
	big := strings.Repeat("s", agentv1.MaxMessageBytes)
	if err := client.Log(ctx, "PANIC", "boom", monitorsdk.ErrorDetails{StackTrace: &big}); !errors.Is(err, monitorsdk.ErrInvalidRecord) {
		t.Fatalf("want ErrInvalidRecord, got %.200v", err)
	}
	// Under the limit the agent judges the record: while it is down, it waits.
	if err := client.Log(ctx, "PANIC", "boom"); err != nil {
		t.Fatal(err)
	}
	if stats := client.Stats(); stats != (monitorsdk.Stats{Queued: 1}) {
		t.Fatalf("only the record that can be sent waits: %+v", stats)
	}
}

func TestRecordsWaitInOrderWhileTheAgentIsDown(t *testing.T) {
	a := newFakeAgent(t) // not started: the agent is down when the application starts
	var reported errorLog
	cfg := config(a)
	cfg.OnError = reported.add
	client, clk := open(t, cfg)
	ctx := context.Background()
	created := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)

	for i := range 3 {
		details := monitorsdk.ErrorDetails{}
		if i == 0 {
			details.CreatedAt = created
		}
		if err := client.Log(ctx, monitorsdk.LevelError, "early "+strconv.Itoa(i), details); err != nil {
			t.Fatalf("Log must not fail while the agent is down: %v", err)
		}
	}
	if stats := client.Stats(); stats.Queued != 3 {
		t.Fatalf("want 3 queued, got %+v", stats)
	}
	a.start()
	until(t, clk, a, "the queue is delivered", func() bool { return len(a.messages()) == 3 })
	if got := a.messages(); !slices.Equal(got, []string{"early 0", "early 1", "early 2"}) {
		t.Fatalf("order lost: %v", got)
	}
	_, logs, _, _ := a.snapshot()
	if !logs[0].request.GetCreatedAt().AsTime().Equal(created) {
		t.Fatal("a queued record must keep its event time")
	}

	// The agent restarts while the application keeps logging.
	a.stop()
	for i := range 3 {
		if err := client.Log(ctx, monitorsdk.LevelWarn, "during "+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	a.start()
	if err := client.Log(ctx, monitorsdk.LevelInfo, "after"); err != nil {
		t.Fatal(err)
	}
	until(t, clk, a, "every record is delivered once", func() bool { return len(a.messages()) == 7 })
	want := []string{"early 0", "early 1", "early 2", "during 0", "during 1", "during 2", "after"}
	if got := a.messages(); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if !strings.Contains(errorsText(&reported), "agent unavailable") {
		t.Fatalf("the background failures must reach OnError: %v", errorsText(&reported))
	}
}

func errorsText(l *errorLog) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return errors.Join(l.errs...).Error()
}

func TestAResendAfterALostAnswerIsStoredOnce(t *testing.T) {
	a := newFakeAgent(t).start()
	client, clk := open(t, config(a))
	a.set(func(a *fakeAgent) { a.loseAnswers = 1 }) // stored, but the client never hears it
	if err := client.Log(context.Background(), monitorsdk.LevelError, "once"); err != nil {
		t.Fatal(err)
	}
	if err := client.Log(context.Background(), monitorsdk.LevelError, "next"); err != nil {
		t.Fatal(err)
	}
	until(t, clk, a, "the queue is delivered", func() bool { return client.Stats().Queued == 0 && len(a.messages()) == 2 })
	_, logs, _, _ := a.snapshot()
	if logs[0].sequence != 1 || logs[1].sequence != 2 || !slices.Equal(a.messages(), []string{"once", "next"}) {
		t.Fatalf("the resend must reuse its sequence and be stored once: %+v", logs)
	}
}

func TestAnAgentThatForgotTheInstanceGetsANewOne(t *testing.T) {
	a := newFakeAgent(t).start()
	client, clk := open(t, config(a))
	if err := client.Log(context.Background(), monitorsdk.LevelError, "first"); err != nil {
		t.Fatal(err)
	}
	// The agent's buffer was replaced: the instance is unknown.
	a.set(func(a *fakeAgent) { a.forgetCalls = 1 })
	if err := client.Log(context.Background(), monitorsdk.LevelError, "second"); err != nil {
		t.Fatal(err)
	}
	until(t, clk, a, "the record reaches a new instance", func() bool { return len(a.messages()) == 2 })
	registrations, logs, _, _ := a.snapshot()
	if registrations < 2 || logs[1].instance == 1 || logs[1].sequence != 1 {
		t.Fatalf("want a new instance whose sequences start at 1: registrations=%d %+v", registrations, logs[1])
	}
}

func TestAFullQueueDropsTheLeastSevereFirst(t *testing.T) {
	a := newFakeAgent(t)
	var reported errorLog
	cfg := config(a)
	cfg.QueueLimit, cfg.OnError = 3, reported.add
	client, clk := open(t, cfg)
	ctx := context.Background()
	for _, level := range []string{"INFO", "WARN", "ERROR"} {
		if err := client.Log(ctx, level, level); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Log(ctx, "PANIC", "PANIC"); err != nil {
		t.Fatalf("a more severe record replaces a less severe one: %v", err)
	}
	if err := client.Log(ctx, "INFO", "late INFO"); !errors.Is(err, monitorsdk.ErrQueueFull) {
		t.Fatalf("a record less severe than all queued is the one dropped: %v", err)
	}
	if err := client.Log(ctx, "WARN", "late WARN"); err != nil {
		t.Fatalf("an equally severe record replaces the oldest: %v", err)
	}
	if stats := client.Stats(); stats.Queued != 3 || stats.Dropped != 3 || !reported.has(monitorsdk.ErrQueueFull) {
		t.Fatalf("stats %+v; drops reported: %v", stats, reported.has(monitorsdk.ErrQueueFull))
	}
	a.start()
	until(t, clk, a, "the queue is delivered", func() bool { return len(a.messages()) == 3 })
	if got := a.messages(); !slices.Equal(got, []string{"ERROR", "PANIC", "late WARN"}) {
		t.Fatalf("got %v", got)
	}
}

func TestTheLeaseIsRenewed(t *testing.T) {
	a := newFakeAgent(t).start()
	cfg := config(a)
	cfg.LeasePeriod = time.Second
	_, clk := open(t, cfg)
	until(t, clk, a, "two renewals", func() bool { _, _, renewals, _ := a.snapshot(); return renewals >= 2 })
	if renewed := clk.Now().Sub(newFakeClock().Now()); renewed < 2*time.Second {
		t.Fatalf("a lease of 1 s is renewed once per second, not earlier: 2 renewals after %s", renewed)
	}

	// An agent that lost the instance makes the client register again.
	a.set(func(a *fakeAgent) { a.forgetCalls = 1 })
	until(t, clk, a, "a new registration", func() bool { registrations, _, _, _ := a.snapshot(); return registrations >= 2 })
}

func TestCloseDeliversTheQueueAndEndsTheInstance(t *testing.T) {
	a := newFakeAgent(t)
	client, err := monitorsdk.Open(context.Background(), config(a))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Log(context.Background(), monitorsdk.LevelError, "queued"); err != nil {
		t.Fatal(err)
	}
	a.start()
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, _, _, closed := a.snapshot()
	if !slices.Equal(a.messages(), []string{"queued"}) || !closed[1] {
		t.Fatalf("Close must deliver the queue and end the instance: %v %v", a.messages(), closed)
	}
	if _, err := os.Stat(a.crashDir + "/1.log"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a clean exit leaves no crash output file (stat err: %v)", err)
	}
	if err := client.Log(context.Background(), monitorsdk.LevelError, "late"); !errors.Is(err, monitorsdk.ErrClosed) {
		t.Fatalf("Log after Close: %v", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("a second Close repeats the first result: %v", err)
	}
	_, _ = open(t, config(a)) // the crash output was released
}

func TestCloseReportsWhatItCouldNotDeliver(t *testing.T) {
	a := newFakeAgent(t).start()
	client, err := monitorsdk.Open(context.Background(), config(a))
	if err != nil {
		t.Fatal(err)
	}
	a.stop()
	for range 2 {
		if err := client.Log(context.Background(), monitorsdk.LevelError, "stuck"); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err = client.Close(ctx)
	if err == nil || !strings.Contains(err.Error(), "2 records not delivered") || !strings.Contains(err.Error(), "will report it lost") {
		t.Fatalf("Close must say what was lost: %v", err)
	}
}

func TestConcurrentLogsAreAllDeliveredOnce(t *testing.T) {
	a := newFakeAgent(t).start()
	client, _ := open(t, config(a))
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := client.Log(context.Background(), monitorsdk.LevelInfo, strconv.Itoa(i)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	_, logs, _, _ := a.snapshot()
	if len(logs) != 50 {
		t.Fatalf("want 50 records, got %d", len(logs))
	}
	for i, log := range logs {
		if log.sequence != int64(i+1) {
			t.Fatalf("record %d has sequence %d: sends must be serialized", i, log.sequence)
		}
	}
}

func TestOnlyOneClientOwnsTheCrashOutput(t *testing.T) {
	a := newFakeAgent(t).start()
	first, _ := open(t, config(a))
	if _, err := monitorsdk.Open(context.Background(), config(a)); !errors.Is(err, monitorsdk.ErrInvalidConfig) || !strings.Contains(err.Error(), "crash output") {
		t.Fatalf("a second owner of the crash output must be refused, got %v", err)
	}
	cfg := config(a)
	cfg.DisableCrashOutput = true
	_, _ = open(t, cfg)
	if r := a.registrations[len(a.registrations)-1]; r.GetCrashOutput() {
		t.Fatal("a client without crash output must not ask for a file")
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, _ = open(t, config(a))
}

// crashHelperEnv makes the test binary act as an application that dies
// without reporting: the parent test checks the crash output it left.
const crashHelperEnv = "MONITOR_SDK_CRASH_HELPER"

func TestCrashHelperProcess(t *testing.T) {
	mode, socket, ok := strings.Cut(os.Getenv(crashHelperEnv), ":")
	if !ok {
		t.Skip("helper process for TestDeathsLeaveTheCrashOutput")
	}
	if _, err := monitorsdk.Open(context.Background(), monitorsdk.Config{AgentSocket: socket, App: "crasher", Environment: "test"}); err != nil {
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
			a := newFakeAgent(t).start()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
			cmd.Env = append(os.Environ(), crashHelperEnv+"="+test.mode+":"+a.socket)
			if err := cmd.Run(); err == nil {
				t.Fatal("the helper process was expected to die")
			}
			output, err := os.ReadFile(a.crashDir + "/1.log")
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(output), test.want) || !strings.Contains(string(output), "goroutine ") {
				t.Fatalf("crash output lacks the cause or the stack:\n%s", output)
			}
			if _, _, _, closed := a.snapshot(); closed[1] {
				t.Fatal("a dead process never closes its instance")
			}
		})
	}
}

// During an outage the client retries every 0.5 s, backing off to at most half
// a lease, however many records wake it meanwhile: once the agent returns, the
// lease is renewed long before three leases count it as lost.
func TestRetriesNeverWaitMoreThanHalfALease(t *testing.T) {
	a := newFakeAgent(t).start()
	cfg := config(a)
	cfg.LeasePeriod = 2 * time.Second
	client, clk := open(t, cfg)
	a.stop()
	since := clk.created()
	for i := range 10 {
		if err := client.Log(context.Background(), monitorsdk.LevelError, "queued "+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
		clk.fireNext() // the outage goes on: the retry fails and backs off
	}
	if longest := clk.longest(since); longest > time.Second {
		t.Fatalf("a retry waited %s; with a 2 s lease it must not exceed 1 s", longest)
	}
	_, _, before, _ := a.snapshot()
	a.start()
	until(t, clk, a, "a renewal after the outage", func() bool { _, _, renewals, _ := a.snapshot(); return renewals > before })
	if longest := clk.longest(since); longest > time.Second {
		t.Fatalf("a retry waited %s after the outage", longest)
	}
	until(t, clk, a, "the queue is delivered", func() bool { return len(a.messages()) == 10 })
}
