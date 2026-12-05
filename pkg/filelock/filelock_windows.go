//go:build windows

package filelock

import (
	"fmt"
	"os"

	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sys/windows"
)

// Lock takes an exclusive lock on the file at path, creating it, or fails
// at once with ErrBusy when another process holds it. Closing the file
// releases the lock.
func Lock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open lock %s: %w", path, err)
	}
	var overlapped windows.Overlapped
	if err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped); err != nil {
		utils.CloseAndLog(f)
		return nil, fmt.Errorf("%w: %w", ErrBusy, err)
	}
	return f, nil
}
