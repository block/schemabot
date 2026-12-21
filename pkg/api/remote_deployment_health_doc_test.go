package api

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMeshDocHealthIntervalMatchesSweep fails when the health sweep interval
// changes without docs/configuration.md, which tells operators how often the
// control plane sends Health through the mesh.
func TestMeshDocHealthIntervalMatchesSweep(t *testing.T) {
	raw, err := os.ReadFile("../../docs/configuration.md")
	require.NoError(t, err)
	doc := string(raw)

	seconds := int(RemoteDeploymentHealthCheckInterval.Seconds())
	assert.Contains(t, doc, fmt.Sprintf("runs a `Health` sweep every %d seconds (`RemoteDeploymentHealthCheckInterval`", seconds))
	assert.Contains(t, doc, fmt.Sprintf("its own %d-second check", seconds))
}
