// Command driver lets the language-neutral conformance suite of the Monitor
// (monitor-platform/conformance) drive this SDK. It reads one JSON command per
// line on stdin and writes one JSON answer per line on stdout; the protocol is
// in monitor-platform/conformance/README.md. It is test tooling, not part of
// the SDK's API.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	monitorsdk "github.com/ads-iscte-rg-ja/monitor-go-sdk"
)

type command struct {
	Op           string  `json:"op"`
	Socket       string  `json:"socket"`
	App          string  `json:"app"`
	Environment  string  `json:"environment"`
	LeaseSeconds int     `json:"lease_seconds"`
	QueueLimit   int     `json:"queue_limit"`
	Level        string  `json:"level"`
	Message      string  `json:"message"`
	StackTrace   *string `json:"stack_trace"`
	Metadata     *string `json:"metadata"`
	CreatedAt    *string `json:"created_at"`
	TimeoutMS    int     `json:"timeout_ms"`
}

type answer struct {
	OK      bool   `json:"ok"`
	Kind    string `json:"kind,omitempty"`
	Error   string `json:"error,omitempty"`
	Queued  *int   `json:"queued,omitempty"`
	Dropped *int64 `json:"dropped,omitempty"`
	SDK     string `json:"sdk,omitempty"`
	Version string `json:"version,omitempty"`
}

func main() {
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 1<<16), 1<<20)
	out := json.NewEncoder(os.Stdout)
	var client *monitorsdk.Client
	for in.Scan() {
		var cmd command
		if err := json.Unmarshal(in.Bytes(), &cmd); err != nil {
			_ = out.Encode(answer{Kind: "protocol", Error: err.Error()})
			continue
		}
		var reply answer
		client, reply = execute(client, cmd)
		if err := out.Encode(reply); err != nil {
			os.Exit(1)
		}
	}
}

func execute(client *monitorsdk.Client, cmd command) (*monitorsdk.Client, answer) {
	ctx := context.Background()
	switch cmd.Op {
	case "hello":
		return client, answer{OK: true, SDK: monitorsdk.Name, Version: monitorsdk.Version}
	case "open":
		opened, err := monitorsdk.Open(ctx, monitorsdk.Config{AgentSocket: cmd.Socket, App: cmd.App, Environment: cmd.Environment,
			LeasePeriod: time.Duration(cmd.LeaseSeconds) * time.Second, QueueLimit: cmd.QueueLimit})
		if err != nil {
			return client, failure(err)
		}
		return opened, answer{OK: true}
	case "log":
		if client == nil {
			return client, answer{Kind: "protocol", Error: "log before open"}
		}
		details, err := details(cmd)
		if err != nil {
			return client, answer{Kind: "protocol", Error: err.Error()}
		}
		return client, result(client.Log(ctx, cmd.Level, cmd.Message, details))
	case "stats":
		if client == nil {
			return client, answer{Kind: "protocol", Error: "stats before open"}
		}
		stats := client.Stats()
		return client, answer{OK: true, Queued: &stats.Queued, Dropped: &stats.Dropped}
	case "close":
		if client == nil {
			return client, answer{Kind: "protocol", Error: "close before open"}
		}
		ctx, cancel := context.WithTimeout(ctx, time.Duration(cmd.TimeoutMS)*time.Millisecond)
		defer cancel()
		return client, result(client.Close(ctx))
	case "crash":
		// An error the language does not handle: the process dies.
		go func() { panic("conformance crash") }()
		select {}
	case "exit":
		// A process that ends without Close.
		os.Exit(0)
	}
	return client, answer{Kind: "protocol", Error: fmt.Sprintf("unknown op %q", cmd.Op)}
}

func details(cmd command) (monitorsdk.ErrorDetails, error) {
	d := monitorsdk.ErrorDetails{StackTrace: cmd.StackTrace}
	if cmd.Metadata != nil {
		d.Metadata = json.RawMessage(*cmd.Metadata)
	}
	if cmd.CreatedAt != nil {
		at, err := time.Parse(time.RFC3339Nano, *cmd.CreatedAt)
		if err != nil {
			return d, fmt.Errorf("created_at: %w", err)
		}
		d.CreatedAt = at
	}
	return d, nil
}

func result(err error) answer {
	if err == nil {
		return answer{OK: true}
	}
	return failure(err)
}

// failure names the error by the kinds the suite checks.
func failure(err error) answer {
	reply := answer{Kind: "other", Error: err.Error()}
	for kind, target := range map[string]error{
		"invalid_record": monitorsdk.ErrInvalidRecord,
		"invalid_config": monitorsdk.ErrInvalidConfig,
		"queue_full":     monitorsdk.ErrQueueFull,
		"closed":         monitorsdk.ErrClosed,
	} {
		if errors.Is(err, target) {
			reply.Kind = kind
		}
	}
	return reply
}
