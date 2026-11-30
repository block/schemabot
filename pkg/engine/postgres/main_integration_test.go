//go:build integration

package postgres

import (
	"fmt"
	"os"
	"testing"

	"github.com/block/schemabot/pkg/testutil"
)

// TestMain stops the PostgreSQL server the package's tests share once they
// have run.
func TestMain(m *testing.M) {
	code := m.Run()
	if err := testutil.StopSharedPostgres(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
