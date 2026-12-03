// Command schemabot provides CLI commands for managing database schema changes
// and running the SchemaBot server. Run 'schemabot help' for usage.
package main

import "github.com/block/schemabot/pkg/cmd/cli"

// Set by ldflags at build time.
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func main() {
	cli.Main(cli.Build{Version: version, Commit: commit, Date: date})
}
