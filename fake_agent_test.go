package monitorsdk_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeAgent follows the rules of agent.proto that a client can observe: it
// numbers the instances, accepts a sequence only once, answers NOT_FOUND for
// an unknown or closed instance, and can be stopped and started again on the
// same socket, keeping its state, like a restarted monitor-remote.
type fakeAgent struct {
	agentv1.UnimplementedAgentServiceServer
	t        *testing.T
	socket   string
	crashDir string

	mu            sync.Mutex
	server        *grpc.Server
	registrations []*agentv1.RegisterRequest
	last          map[int64]int64 // instance → last accepted sequence
	closed        map[int64]bool
	stored        []stored
	renewals      int
	// Faults to inject.
	rejectRegister bool
	rejectMessage  string // a Log with this message is INVALID_ARGUMENT
	loseAnswers    int    // store the next n logs, then answer UNAVAILABLE
	forgetCalls    int    // answer NOT_FOUND to the next n calls on a known instance
	// changed is closed on every call the agent answers, then replaced: the
	// tests wait on it instead of sleeping.
	changed chan struct{}
}

type stored struct {
	instance, sequence int64
	request            *agentv1.LogRequest
}

func newFakeAgent(t *testing.T) *fakeAgent {
	t.Helper()
	dir := t.TempDir()
	a := &fakeAgent{t: t, socket: filepath.Join(dir, "agent.sock"), crashDir: filepath.Join(dir, "crash"),
		last: map[int64]int64{}, closed: map[int64]bool{}, changed: make(chan struct{})}
	if err := os.MkdirAll(a.crashDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.stop)
	return a
}

func (a *fakeAgent) start() *fakeAgent {
	a.t.Helper()
	_ = os.Remove(a.socket)
	listener, err := net.Listen("unix", a.socket)
	if err != nil {
		a.t.Fatal(err)
	}
	server := grpc.NewServer()
	agentv1.RegisterAgentServiceServer(server, a)
	a.mu.Lock()
	a.server = server
	a.mu.Unlock()
	go func() { _ = server.Serve(listener) }()
	return a
}

func (a *fakeAgent) stop() {
	a.mu.Lock()
	server := a.server
	a.server = nil
	a.mu.Unlock()
	if server != nil {
		server.Stop()
	}
}

func (a *fakeAgent) set(change func(*fakeAgent)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	change(a)
}

func (a *fakeAgent) Register(_ context.Context, req *agentv1.RegisterRequest) (*agentv1.RegisterResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer a.notifyLocked()
	if a.rejectRegister {
		return nil, status.Error(codes.InvalidArgument, "application exceeds 200 bytes")
	}
	a.registrations = append(a.registrations, req)
	id := int64(len(a.registrations))
	a.last[id] = 0
	resp := &agentv1.RegisterResponse{InstanceId: id}
	if req.GetCrashOutput() {
		resp.CrashOutputPath = filepath.Join(a.crashDir, strconv.FormatInt(id, 10)+".log")
	}
	return resp, nil
}

func (a *fakeAgent) known(id int64) bool {
	_, ok := a.last[id]
	if ok && a.forgetCalls > 0 {
		a.forgetCalls--
		return false
	}
	return ok && !a.closed[id]
}

// notifyLocked wakes every test waiting for a change; a.mu is held.
func (a *fakeAgent) notifyLocked() {
	close(a.changed)
	a.changed = make(chan struct{})
}

func (a *fakeAgent) changes() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.changed
}

func (a *fakeAgent) Renew(_ context.Context, req *agentv1.RenewRequest) (*agentv1.RenewResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer a.notifyLocked()
	if !a.known(req.GetInstanceId()) {
		return nil, status.Error(codes.NotFound, "unknown instance")
	}
	a.renewals++
	return &agentv1.RenewResponse{}, nil
}

func (a *fakeAgent) Close(_ context.Context, req *agentv1.CloseRequest) (*agentv1.CloseResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer a.notifyLocked()
	if !a.known(req.GetInstanceId()) {
		return nil, status.Error(codes.NotFound, "unknown instance")
	}
	a.closed[req.GetInstanceId()] = true
	return &agentv1.CloseResponse{}, nil
}

func (a *fakeAgent) Log(_ context.Context, req *agentv1.LogRequest) (*agentv1.LogResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer a.notifyLocked()
	id := req.GetInstanceId()
	if !a.known(id) {
		return nil, status.Error(codes.NotFound, "unknown instance")
	}
	if req.GetMessage() == a.rejectMessage && a.rejectMessage != "" {
		return nil, status.Error(codes.InvalidArgument, "message exceeds 16 KiB")
	}
	if req.GetSequence() <= a.last[id] {
		return &agentv1.LogResponse{Duplicate: true}, nil
	}
	a.last[id] = req.GetSequence()
	a.stored = append(a.stored, stored{instance: id, sequence: req.GetSequence(), request: req})
	if a.loseAnswers > 0 {
		a.loseAnswers--
		return nil, status.Error(codes.Unavailable, "answer lost")
	}
	return &agentv1.LogResponse{}, nil
}

// messages lists the stored messages, in order.
func (a *fakeAgent) messages() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, s := range a.stored {
		out = append(out, s.request.GetMessage())
	}
	return out
}

func (a *fakeAgent) snapshot() (int, []stored, int, map[int64]bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	closedCopy := map[int64]bool{}
	for k, v := range a.closed {
		closedCopy[k] = v
	}
	return len(a.registrations), append([]stored(nil), a.stored...), a.renewals, closedCopy
}

// until waits for cond, for at most 10 s. Between checks it fires the client's
// next timer (moving its fake time) and waits for the agent to answer a call:
// nothing sleeps. A short real timeout covers what neither clock drives, such
// as gRPC reconnecting to an agent that has just started.
func until(t *testing.T, clk *fakeClock, a *fakeAgent, what string, cond func() bool) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for !cond() {
		changed := a.changes()
		if clk != nil {
			clk.fireNext()
		}
		select {
		case <-changed:
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatalf("%s: did not happen in 10 s", what)
		}
	}
}
