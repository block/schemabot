//go:build !darwin && !linux && !windows && !freebsd && !openbsd && !netbsd && !dragonfly && !solaris

package filelock

import (
	"fmt"
	"os"
)

// Lock reports that file locks are unsupported on this platform.
func Lock(string) (*os.File, error) {
	return nil, fmt.Errorf("file locks are unsupported on this platform")
}
