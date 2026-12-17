package webhook

import (
	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
)

// prPlanRequest builds every PR plan's request from the schema read from the
// PR. The confirm compares its re-plan against the plan the operator saw, so
// both must be built alike. Callers add only what their command decides: the
// rollout member, the shards, and how the apply groups its work.
func prPlanRequest(repo string, pr int, environment string, schemaResult *ghclient.SchemaRequestResult) api.PlanRequest {
	prNumber := int32(pr)
	return api.PlanRequest{
		Database:          schemaResult.Database,
		Environment:       environment,
		Type:              schemaResult.Type,
		SchemaFiles:       schemaResult.SchemaFiles,
		Repository:        repo,
		PullRequest:       &prNumber,
		HeadSHA:           &schemaResult.HeadSHA,
		SchemaPath:        schemaResult.SchemaPath,
		IgnoredNamespaces: schemaResult.IgnoredNamespaces,
		IgnoreNamespaces:  schemaResult.IgnoreNamespaces,
		IgnoreTables:      schemaResult.IgnoreTables,
		DropTables:        schemaResult.DropTables,
		SourceTrusted:     true,
	}
}
