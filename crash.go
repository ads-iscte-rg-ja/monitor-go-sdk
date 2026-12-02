package monitorsdk

import (
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
)

// crashOutput is this process's runtime crash output, sent to the file that
// the agent names at registration (ADR-0024). The runtime keeps a single crash
// output per process, so only one Client may own it at a time.
type crashOutput struct {
	path string // "" until a registration gave a file
}

var crashOwner struct {
	sync.Mutex
	taken bool
}

func takeCrashOutput() (*crashOutput, error) {
	crashOwner.Lock()
	defer crashOwner.Unlock()
	if crashOwner.taken {
		return nil, fmt.Errorf("%w: another Client in this process owns the crash output; close it or set DisableCrashOutput", ErrInvalidConfig)
	}
	crashOwner.taken = true
	return &crashOutput{}, nil
}

// use sends the crash output to path, created for this process only. The
// agent's crash directory is setgid, so the file belongs to the agent's group,
// which may read it (0640) to report the crash.
func (o *crashOutput) use(path string) error {
	if path == o.path {
		return nil
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640) //nolint:gosec // G302/G304: the path comes from the agent; its group reads the file
	if err != nil {
		return fmt.Errorf("create crash output file: %w", err)
	}
	// The runtime duplicates the descriptor, so the file can be closed at once.
	defer file.Close()
	if err := debug.SetCrashOutput(file, debug.CrashOptions{}); err != nil {
		return fmt.Errorf("set crash output: %w", err)
	}
	previous := o.path
	o.path = path
	if previous != "" {
		_ = os.Remove(previous) // an earlier instance's empty file
	}
	return nil
}

// release restores the crash output and removes the file: a clean exit has no
// crash to report.
func (o *crashOutput) release() error {
	var errs []error
	if o.path != "" {
		if err := debug.SetCrashOutput(nil, debug.CrashOptions{}); err != nil {
			errs = append(errs, fmt.Errorf("restore crash output: %w", err))
		}
		if err := os.Remove(o.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove crash output file: %w", err))
		}
		o.path = ""
	}
	crashOwner.Lock()
	crashOwner.taken = false
	crashOwner.Unlock()
	return errors.Join(errs...)
}
