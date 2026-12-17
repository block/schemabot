package webhook

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// The confirm compares its re-plan against the plan the operator saw, and both
// come from prPlanRequest. The fixture sets every schema result field, so a new
// field fails here until someone decides whether the plan request carries it.
func TestPRPlanRequestCarriesTheSchemaResult(t *testing.T) {
	files := map[string]*ternv1.SchemaFiles{"orders": {}}
	schemaResult := &ghclient.SchemaRequestResult{
		Database: "orders", Environments: []string{"staging"}, Type: "mysql", SchemaFiles: files,
		Repository: "octo/app", PullRequest: 7, SchemaPath: "schema/orders", SchemaLinkPath: "schema/link",
		ConfigPath: "schema/orders/schemabot.yaml", HeadSHA: "abc123", IgnoredNamespaces: []string{"archive"},
		IgnoreNamespaces: []string{"scratch"}, IgnoreTables: []string{"tmp"}, DropTables: []string{"old"},
	}
	for v, i := reflect.ValueOf(*schemaResult), 0; i < v.NumField(); i++ {
		require.False(t, v.Field(i).IsZero(), "set %s in the fixture", v.Type().Field(i).Name)
	}

	pr, sha := int32(7), "abc123"
	assert.Equal(t, api.PlanRequest{
		Database: "orders", Environment: "staging", Type: "mysql", SchemaFiles: files,
		Repository: "octo/app", PullRequest: &pr, HeadSHA: &sha, SchemaPath: "schema/orders",
		IgnoredNamespaces: []string{"archive"}, IgnoreNamespaces: []string{"scratch"},
		IgnoreTables: []string{"tmp"}, DropTables: []string{"old"}, SourceTrusted: true,
	}, prPlanRequest("octo/app", 7, "staging", schemaResult))
}
