package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// The confirm compares its re-plan against the plan the operator saw, and both
// come from prPlanRequest, so the request carries every schema result field the
// plan reads.
func TestPRPlanRequestCarriesTheSchemaResult(t *testing.T) {
	files := map[string]*ternv1.SchemaFiles{"orders": {}}
	schemaResult := &ghclient.SchemaRequestResult{
		Database: "orders", Environments: []string{"staging"}, Type: "mysql", SchemaFiles: files,
		Repository: "octo/app", PullRequest: 7, SchemaPath: "schema/orders", SchemaLinkPath: "schema/link",
		ConfigPath: "schema/orders/schemabot.yaml", HeadSHA: "abc123", IgnoredNamespaces: []string{"archive"},
		IgnoreNamespaces: []string{"scratch"}, IgnoreTables: []string{"tmp"}, DropTables: []string{"old"},
	}
	pr, sha := int32(7), "abc123"
	assert.Equal(t, api.PlanRequest{
		Database: "orders", Environment: "staging", Type: "mysql", SchemaFiles: files,
		Repository: "octo/app", PullRequest: &pr, HeadSHA: &sha, SchemaPath: "schema/orders",
		IgnoredNamespaces: []string{"archive"}, IgnoreNamespaces: []string{"scratch"},
		IgnoreTables: []string{"tmp"}, DropTables: []string{"old"}, SourceTrusted: true,
	}, prPlanRequest("octo/app", 7, "staging", schemaResult))
}
