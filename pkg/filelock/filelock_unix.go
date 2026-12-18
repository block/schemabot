//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly || solaris

package filelock

import (
	"fmt"
	"os"
	"syscall"

	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sys/unix"
)

// Lock takes an exclusive lock on the file at path, creating it, or fails
// at once with ErrBusy when another process holds it. Closing the file
// releases the lock. Never unlink a lock file: every holder must agree on the
// same inode.
func Lock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, fmt.Errorf("open lock %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		utils.CloseAndLog(f)
		return nil, fmt.Errorf("inspect lock %s: %w", path, err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		utils.CloseAndLog(f)
		return nil, fmt.Errorf("lock %s must be a private regular file", path)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		utils.CloseAndLog(f)
		return nil, fmt.Errorf("%w: %w", ErrBusy, err)
	}
	return f, nil
}
