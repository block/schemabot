//go:build unix

package awsdeploy

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Terraform runs in a process group of its own, so a Ctrl+C at the
// terminal reaches it only through the CLI's cancel: one interrupt, which
// lets it save the state and release the lock, rather than two, which
// makes it exit at once.
func TestTerraformRunsInItsOwnProcessGroup(t *testing.T) {
	dir := t.TempDir()
	pgid := filepath.Join(dir, "pgid")
	script := "#!/bin/sh\nps -o pgid= -p $$ > " + pgid + "\n"
	binary := filepath.Join(dir, "terraform")
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))

	require.NoError(t, Terraform{Binary: binary, Dir: dir, Stdout: io.Discard, Stderr: io.Discard}.run(t.Context(), "version"))
	out, err := os.ReadFile(pgid)
	require.NoError(t, err)
	group, err := strconv.Atoi(strings.TrimSpace(string(out)))
	require.NoError(t, err)
	assert.NotEqual(t, syscall.Getpgrp(), group)
}
