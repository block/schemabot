//go:build integration

package postgresconn

import (
	"os"
	"testing"

	"github.com/block/schemabot/pkg/testutil"
)

// TestMain stops the PostgreSQL server the package's tests share once they
// have run.
func TestMain(m *testing.M) {
	os.Exit(testutil.RunWithSharedPostgres(m))
}
