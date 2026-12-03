# Monitor Go SDK

A small Go library that reports an application's errors, and its deaths, to the
Monitor through the agent on its host, [monitor-remote](../monitor-remote/README.md).
The SDK calls the agent's local API over a Unix socket; the agent stores,
delivers to central, retries and cleans up. The SDK needs no central URL, no API
key and no access to the agent's storage.

Module: `github.com/ads-iscte-rg-ja/monitor-go-sdk` · Package: `monitorsdk`

## Setup

1. Use **Go 1.26+**. No C compiler or CGO is needed (v0.3.0 onwards).
2. Run monitor-remote on the host. The application needs access to its agent
   socket (`AGENT_SOCKET`, mode 0660): run it as the agent's user or in its
   group. An application in a container mounts the socket's directory, and the
   agent's crash output directory at the same path, to report crashes.

Released versions are tags (`v0.1.0` onwards; the latest is `v0.3.2`):

```sh
go get github.com/ads-iscte-rg-ja/monitor-go-sdk@v0.3.2
```

For local work across all repositories, `monitor-platform/scripts/go-work.sh`
creates a `go.work` in the parent directory.

## Usage

```go
package main

import (
    "context"
    "errors"
    "log"
    "os"
    "os/signal"
    "syscall"

    monitorsdk "github.com/ads-iscte-rg-ja/monitor-go-sdk"
)

func main() {
    // A clean stop (Ctrl+C, systemd, docker stop) must reach Close.
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    monitor, err := monitorsdk.Open(ctx, monitorsdk.Config{
        AgentSocket: os.Getenv("MONITOR_AGENT_SOCKET"),
        App:         "web-api",
        Environment: "production",
        OnError:     func(err error) { log.Print("monitor: ", err) },
    })
    if err != nil {
        log.Fatal(err)
    }
    defer monitor.Close(context.Background())

    err = monitor.Log(ctx, monitorsdk.LevelError, "Database timeout")
    if errors.Is(err, monitorsdk.ErrInvalidRecord) {
        log.Print("fix the call, a retry will not help: ", err)
    } else if err != nil {
        log.Print("could not record the error: ", err)
    }
    // ... the application runs until ctx is done.
}
```

```sh
MONITOR_AGENT_SOCKET=/run/monitor-remote/agent.sock go run .
```

`MONITOR_AGENT_SOCKET` is read by this example; the SDK takes the socket in
`Config`.

## API

- **`Open(ctx, Config)`** connects to the agent and registers this process for
  failure detection. `Config` holds `AgentSocket`, `App` and `Environment`
  (required), plus the options below. Open one `Client` per process. If the agent
  is down, `Open` still succeeds and registers in the background.
- **`(*Client).Log(ctx, level, message, details...)`** records an error. The
  agent checks it and stores it before answering, so `nil` means stored on this
  host, and central delivery happens later even if central is down. While the
  agent itself is unavailable, `nil` means queued (see below).
- **`(*Client).Close(ctx)`** is the clean exit: it delivers the queue while `ctx`
  allows, ends the instance so no death is reported, and releases the crash
  output. `Log` then returns `ErrClosed`.
- **`(*Client).Stats()`** counts the records queued and dropped.
- **`ErrorDetails`** optionally supplies `StackTrace`, JSON `Metadata`, and the
  original `CreatedAt` (zero means the time of `Log`, kept while queued).

A `Client` is safe for concurrent use; records reach the agent in the order of
the `Log` calls. Supported levels: **INFO, WARN, ERROR, CRITICAL, PANIC**, exported
as `monitorsdk.LevelInfo` … `monitorsdk.LevelPanic` and, in order of severity,
`monitorsdk.Levels`.

### Errors

| Error | Meaning |
| --- | --- |
| `ErrInvalidRecord` | the record breaks a rule; the agent's reason follows. Never retry it |
| `ErrInvalidConfig` | `Open` was given an invalid `Config`, or another `Client` owns the crash output |
| `ErrQueueFull` | the agent is unavailable and the queue holds only more severe records: this one was dropped |
| `ErrClosed` | `Log` after `Close` |

The agent is the only judge of a record (ADR-0026): application and environment
up to 200 and 100 bytes, a message up to 16 KiB, a stack trace up to 64 KiB,
metadata as a JSON object up to 32 KiB, an event time not in the future. The SDK
itself refuses only what cannot be sent: an unknown level, text that is not
UTF-8, or a record over 256 KiB once encoded (`agentv1.MaxMessageBytes`, more
than any record within the agent's limits).

## When the agent is unavailable

The agent restarts, or the application starts before it. Meanwhile:

- `Log` keeps the record in a memory queue (`Config.QueueLimit`, 10,000 by
  default) and returns `nil`. When the queue is full, the least severe record is
  dropped, the oldest first; `OnError` reports each drop.
- In the background, the client retries every 0.5 s, backing off to half a lease
  at most, registers if it must, and delivers the queue in order. Each record
  keeps its sequence number, so a record whose answer was lost is stored once.
- A queued record that the agent refuses reaches `OnError` with
  `ErrInvalidRecord`.

The queue lives in memory: records still queued when the process dies are lost.
`Close` reports how many it could not deliver.

## Failure detection

`Log` only reports what the application reports. A process that dies without
calling it — an unrecovered panic, a runtime `fatal error`, `os.Exit`, `SIGKILL`,
the OOM killer — would leave no trace. From `Open` to `Close`, the agent reports
it instead (ADR-0024). The client renews a lease every 10 s and sends the
runtime's crash output (the panic and its stack trace) to the file the agent
named at registration, created with mode 0640.

| What happened | What central receives |
| --- | --- |
| Unrecovered panic or runtime fatal error | `PANIC` "application crashed: …" with the stack trace, `metadata.kind = "app_crash"` |
| Process gone without `Close` (`os.Exit`, `SIGKILL`, OOM…) | `CRITICAL` "application instance lost…", `metadata.kind = "app_lost"`, `reason = "process_gone"` |
| No lease renewal for 3 periods (process not visible, e.g. another container) | the same, with `reason = "lease_expired"` |

Notes:

- **Handle `SIGTERM`** and call `Close`, as in the example: by default, Go exits
  on `SIGTERM` without running deferred calls, and that exit is reported as lost.
- One client per process owns the crash output (the runtime keeps one). If the
  application already uses `debug.SetCrashOutput`, set
  `Config.DisableCrashOutput`: deaths are then reported as lost.
- `Config.LeasePeriod` (1 s to 5 min, whole seconds) is optional.
- The lease detects a dead process, not a hung one: the renewal runs in its own
  goroutine.

## Other languages

The contract is
[`monitor.agent.v1`](https://github.com/ads-iscte-rg-ja/monitor-api/blob/main/proto/monitor/agent/v1/agent.proto).
An SDK in another language implements it with the same API and proves it with the
conformance suite in `monitor-platform/conformance`; this SDK's driver is in
`conformance/driver`.

## Upgrading from v0.2

`ConnectDB` and `LogError`, which wrote the agent's SQLite buffer directly, are
gone. Replace them with `Open` and `Client.Log`:

```go
// v0.2
db, _ := monitorsdk.ConnectDB(bufferPath)
monitorsdk.LogError(ctx, db, "web-api", "production", monitorsdk.LevelError, "Database timeout")

// v0.3
monitor, _ := monitorsdk.Open(ctx, monitorsdk.Config{AgentSocket: socket, App: "web-api", Environment: "production"})
defer monitor.Close(context.Background())
monitor.Log(ctx, monitorsdk.LevelError, "Database timeout")
```

For a runnable example, see [monitor-hello-world](../monitor-hello-world/README.md).
