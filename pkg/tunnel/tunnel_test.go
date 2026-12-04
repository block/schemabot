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
	t.Cleanup(unregister)

	errOpened := errors.New("opened")
	Register(Provider{
		Open:   func(context.Context, string, *slog.Logger) (Tunnel, error) { return nil, errOpened },
		Issued: func(url string) bool { return url == "https://a.example" },
	})
	p := Registered()
	require.NotNil(t, p)
	_, err := p.Open(t.Context(), "http://127.0.0.1:1", slog.Default())
	require.ErrorIs(t, err, errOpened)
	require.True(t, p.Issued("https://a.example"))
	require.False(t, p.Issued("https://schemabot.example.com/webhook"))
}
