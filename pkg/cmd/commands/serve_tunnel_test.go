package commands

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/tunnel"
)

// serve --tunnel in a build that ships no tunnel fails at once with how to get
// one, before it reads any config or opens any storage.
func TestServeTunnelWithoutATunnelInTheBuild(t *testing.T) {
	require.Nil(t, tunnel.Registered(), "the main module registers no tunnel")
	t.Setenv("SCHEMABOT_CONFIG", "")
	t.Setenv("SCHEMABOT_CONFIG_FILE", "")
	cmd := &ServeCmd{Tunnel: true}
	err := cmd.Run(t.Context(), &Globals{Version: "dev"})
	require.ErrorIs(t, err, errNoTunnel)
	require.ErrorContains(t, err, "brew install block/tap/schemabot")
}
