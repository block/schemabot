// Package filelock holds an exclusive lock on a file across processes, so
// two runs of the CLI never change the same local state at once.
package filelock

import "errors"

// ErrBusy reports a lock another process holds.
var ErrBusy = errors.New("held by another process")
