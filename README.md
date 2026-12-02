# Monitor Go SDK

A small Go library that reports an application's errors, and its deaths, to the
Monitor through the agent on its host, [monitor-remote](../monitor-remote/README.md).
Remote handles collection, central delivery, retries, and cleanup. The SDK needs
no central URL or API key.

Module: `github.com/ads-iscte-rg-ja/monitor-go-sdk` · Package: `monitorsdk`

## Setup

1. Use **Go 1.25+**, a **C compiler**, and **`CGO_ENABLED=1`**.
2. Initialize the SQLite file through remote before connecting your application.
3. Give the application access to that same persistent file. Applications and
   remote normally run under the same OS user.

Released versions are tags (`v0.1.0` onwards; the latest is `v0.3.0`):

```sh
go get github.com/ads-iscte-rg-ja/monitor-go-sdk@v0.3.0
```

For local work across all repositories, `monitor-platform/scripts/go-work.sh`
creates a `go.work` in the parent directory. To use an unreleased checkout from
an application with an existing `go.mod` beside `monitor-go-sdk/`, add:

```sh
go mod edit -require=github.com/ads-iscte-rg-ja/monitor-go-sdk@v0.0.0
go mod edit -replace=github.com/ads-iscte-rg-ja/monitor-go-sdk=../monitor-go-sdk
```

Adjust the replacement path to your checkout. After adding the import below,
run `go mod tidy` in your application.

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
        BufferPath:  os.Getenv("MONITOR_DB_PATH"),
        App:         "web-api",
        Environment: "production",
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

Run your application with the buffer path, for example:

```sh
MONITOR_DB_PATH=/absolute/path/to/remote-monitor.db CGO_ENABLED=1 go run .
```

`MONITOR_DB_PATH` is read by this example; the SDK takes the path in `Config`.

## API

- **`Open(ctx, Config)`** connects to the buffer that remote prepared and
  registers this process for failure detection. `Config` holds `BufferPath`,
  `App` and `Environment` (required), plus the options below. Open one `Client`
  per process.
- **`(*Client).Log(ctx, level, message, details...)`** records an error. It is
  checked as remote will check it, and written atomically with its delivery
  entry. `nil` means accepted on this host; central delivery happens later, even
  if central or remote is down now.
- **`(*Client).Close(ctx)`** is the clean exit. `Log` then returns `ErrClosed`.
- **`ErrorDetails`** optionally supplies `StackTrace`, JSON `Metadata`, and the
  original `CreatedAt` timestamp.
- **`ErrInvalidRecord`** is wrapped by every error caused by the record itself.

A `Client` is safe for concurrent use. How the SDK reaches remote is not part of
the API (ADR-0025): today it writes the SQLite buffer directly, and it may change
without changing your code.

Supported levels: **INFO, WARN, ERROR, CRITICAL, PANIC**, exported as
`monitorsdk.LevelInfo` … `monitorsdk.LevelPanic` and, in order of severity,
`monitorsdk.Levels`.

### Records the SDK refuses

The SDK refuses at once what remote would otherwise quarantine later, without
delivering it (ADR-0015, the same limits as remote):

| Field | Rule |
| --- | --- |
| `App`, `Environment` | required; at most 200 and 100 bytes |
| level | one of `Levels`, case-insensitive |
| message | required; at most 16 KiB |
| `StackTrace` | at most 64 KiB |
| `Metadata` | valid JSON; at most 32 KiB; `{}` when empty |
| `CreatedAt` | not in the future; now when zero |
| all text | valid UTF-8 |

### Deprecated (removed in v0.4.0)

`ConnectDB(path)` and `LogError(ctx, db, app, environment, level, message,
details...)` still work, with the same checks as `Log`, but they expose the
buffer and do not report deaths. Replace them with `Open` and `Client.Log`.

## Failure detection (v0.3.0 onwards)

`Log` only reports what the application reports. A process that dies without
calling it — an unrecovered panic, a runtime `fatal error`, `os.Exit`, `SIGKILL`,
the OOM killer — would leave no trace. From `Open` to `Close`, remote reports it
instead (ADR-0024). The client renews a lease every 10 s in the background and
sends the runtime's crash output (the panic and its stack trace) to a file next
to the buffer, `<buffer path>.crash/<instance id>.log`.

remote checks the running instances every few seconds:

| What happened | What central receives |
| --- | --- |
| Unrecovered panic or runtime fatal error | `PANIC` "application crashed: …" with the stack trace, `metadata.kind = "app_crash"` |
| Process gone without `Close` (`os.Exit`, `SIGKILL`, OOM…) | `CRITICAL` "application instance lost…", `metadata.kind = "app_lost"`, `reason = "process_gone"` |
| No lease renewal for 3 periods (process not visible, e.g. another container) | the same, with `reason = "lease_expired"` |

The existing `error_level` alert rules fire on these events. Notes:

- **Handle `SIGTERM`** and call `Close`, as in the example: by default, Go exits
  on `SIGTERM` without running deferred calls, and that exit is reported as lost.
- One client per process owns the crash output (the runtime keeps one). If the
  application already uses `debug.SetCrashOutput`, set
  `Config.DisableCrashOutput`: deaths are then reported as lost.
- `Config.LeasePeriod` (1 s to 5 min, whole seconds) and `Config.OnError`
  (failures of the background lease renewal, which never make the application
  fail) are optional.
- The lease detects a dead process, not a hung one: the renewal runs in its own
  goroutine.
- `Open` needs a buffer prepared by monitor-remote with ADR-0024 (the
  `app_instances` table).

The SDK never creates schemas or migrates buffers. Preserve the shared database
across restarts. For a runnable integration example, see
[monitor-hello-world](../monitor-hello-world/README.md).
