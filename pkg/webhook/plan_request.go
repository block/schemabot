package webhook

import (
	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
)

// prPlanRequest builds the plan request for a PR's schema in one environment,
// carrying every field the schema read from the PR decides. Every PR plan goes
// through here: the plan command, the plan an apply command posts for the
// operator to confirm, the re-plan the confirm runs before applying, and the
// merge gate's refresh. The confirm compares its re-plan against the plan the
// operator saw, so a field set on one of these paths and not another would make
// the two plans differ for a reason that has nothing to do with the schema.
//
// Callers add only what their own command decides: the rollout member and
// shards it is narrowed to, and how the apply will group its work.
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
