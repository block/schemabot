// Command schemabot is the schemabot binary people install: the CLI from
// pkg/cmd/cli with a Cloudflare quick tunnel built in, so `schemabot serve
// --tunnel` can give a laptop a public webhook address. It is its own module
// because the tunnel needs a newer Go and dependencies that embedders of
// github.com/block/schemabot should never inherit.
package main

import (
	"github.com/block/schemabot/cmd/schemabot/quicktunnel"
	"github.com/block/schemabot/pkg/cmd/cli"
	"github.com/block/schemabot/pkg/tunnel"
)

// Set by ldflags at build time.
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func main() {
	tunnel.Register(quicktunnel.Provider(version))
	cli.Main(cli.Build{Version: version, Commit: commit, Date: date})
}
