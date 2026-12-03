package tunnel

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

// A binary that ships a tunnel registers it once; the CLI reads it back.
func TestRegisterMakesTheTunnelAvailable(t *testing.T) {
	require.Nil(t, Registered())
	t.Cleanup(func() { Register(nil) })

	errOpened := errors.New("opened")
	Register(func(context.Context, string, *slog.Logger) (Tunnel, error) { return nil, errOpened })
	open := Registered()
	require.NotNil(t, open)
	_, err := open(t.Context(), "http://127.0.0.1:1", slog.Default())
	require.ErrorIs(t, err, errOpened)
}
