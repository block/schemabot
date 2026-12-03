// Package tunnel gives a server on a laptop a public HTTPS address, so GitHub
// can deliver webhooks to it. SchemaBot's own module carries no tunnel: the
// binary that ships one registers it here, which keeps the tunnel's
// dependencies out of every module that embeds SchemaBot.
package tunnel

import (
	"context"
	"log/slog"
	"sync"
)

// Tunnel forwards a public HTTPS address to a local origin until it is
// closed.
type Tunnel interface {
	// URL is the public origin, such as https://example.trycloudflare.com,
	// with no trailing slash.
	URL() string
	// Done delivers why the tunnel stopped, once, if it stops before Close.
	Done() <-chan error
	// Close stops the tunnel.
	Close() error
}

// Opener opens a tunnel to origin, a local http:// address. It returns once
// a request to the tunnel's URL reaches origin, so the caller can hand the
// URL to GitHub right away.
type Opener func(ctx context.Context, origin string, logger *slog.Logger) (Tunnel, error)

var (
	mu         sync.Mutex
	registered Opener
)

// Register makes open the tunnel this binary uses. A binary that ships a
// tunnel calls it once, before the CLI starts.
func Register(open Opener) {
	mu.Lock()
	defer mu.Unlock()
	registered = open
}

// Registered returns the tunnel this binary ships, or nil when it ships none.
func Registered() Opener {
	mu.Lock()
	defer mu.Unlock()
	return registered
}
