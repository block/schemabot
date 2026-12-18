//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly || solaris || windows

package filelock

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A lock is held until the file is closed: a second Lock fails at once with
// ErrBusy while it is held, and succeeds after it is released.
func TestLockIsExclusiveUntilReleased(t *testing.T) {
	path := filepath.Join(t.TempDir(), "setup.lock")

	held, err := Lock(path)
	require.NoError(t, err)

	_, err = Lock(path)
	require.ErrorIs(t, err, ErrBusy)

	require.NoError(t, held.Close())
	again, err := Lock(path)
	require.NoError(t, err)
	require.NoError(t, again.Close())
	assert.FileExists(t, path, "the lock file stays, so every holder locks the same file")
}

// A lock in a folder that does not exist fails rather than creating it.
func TestLockNeedsItsFolder(t *testing.T) {
	_, err := Lock(filepath.Join(t.TempDir(), "missing", "setup.lock"))
	require.ErrorIs(t, err, os.ErrNotExist)
}
