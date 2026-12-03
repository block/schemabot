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

// Opener opens a tunnel to origin, a local http:// address that is already
// serving when Opener is called. It returns once the tunnel forwards
// requests to origin, so the caller can hand the URL to GitHub right away.
type Opener func(ctx context.Context, origin string, logger *slog.Logger) (Tunnel, error)

// Provider is a kind of tunnel a binary ships.
type Provider struct {
	// Open opens a tunnel.
	Open Opener
	// Issued reports whether url is an address this provider hands out. A
	// GitHub App has one webhook URL, so a server takes over an App's webhook
	// only when it is unset or points at an earlier tunnel of this provider,
	// never when it points at a deployment.
	Issued func(url string) bool
}

var (
	mu         sync.Mutex
	registered *Provider
)

// Register makes p the tunnel this binary uses. A binary that ships a tunnel
// calls it once, before the CLI starts.
func Register(p Provider) {
	mu.Lock()
	defer mu.Unlock()
	registered = &p
}

// Registered returns the tunnel this binary ships, or nil when it ships none.
func Registered() *Provider {
	mu.Lock()
	defer mu.Unlock()
	if registered == nil {
		return nil
	}
	p := *registered
	return &p
}

// unregister forgets the registered tunnel, for tests.
func unregister() {
	mu.Lock()
	defer mu.Unlock()
	registered = nil
}
