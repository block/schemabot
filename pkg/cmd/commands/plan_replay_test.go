package commands

import (
	"cmp"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/webhook"
)

// The replay flags let a contributor render saved plans through the current
// code before a merge or a release, without a server, a database or GitHub.
// Save the plans with `schemabot plan -s <dir> --json`, which reports one plan
// per environment, then:
//
//	go test ./pkg/cmd/commands -run TestReplaySavedPlans -count=1 \
//	  -args -replay.plans plans.json -replay.out comment.md
//	go test ./pkg/cmd/commands -run TestReplaySavedPlans -count=1 \
//	  -args -replay.plans plans.json -replay.surface cli -replay.out cli.txt
//
// Capture the plans with a CLI at least as new as the server. An older CLI
// drops the fields it does not know, such as the schema each rollout member
// runs under, and the replay then renders a comment the server never posts.
// The PR comment leaves out what the webhook reads from storage or GitHub
// when it posts: see webhook.ReplayMultiEnvPlanComment.
var (
	replayPlans        = flag.String("replay.plans", "", "file holding the output of `schemabot plan --json`; empty replays a fictional plan")
	replayOut          = flag.String("replay.out", "", "file the rendering is written to; required with -replay.plans")
	replaySurface      = flag.String("replay.surface", "comment", "what to render: comment (the PR comment markdown) or cli")
	replayEnvironments = flag.String("replay.environments", "", "comma-separated environments to render, in the order schemabot.yaml names them; one renders the comment `schemabot plan -e <environment>` posts")
	replayDatabase     = flag.String("replay.database", "", "database the plans are for, when they leave it out")
	replayDatabaseType = flag.String("replay.database-type", "mysql", "database type, when the plans leave it out")
	replayAtOnce       = flag.String("replay.operations-at-once", "", "operations the server runs at once for an apply, per environment: production=64,sandbox=8")
	replayPRDatabases  = flag.Int("replay.pr-databases", 1, "databases the PR's schema changes touch; above one, the auto-plan comment's commands name the database")
	replayRequestedDB  = flag.String("replay.requested-database", "", "the -d value of the `plan -e` command a single-environment replay renders; empty renders a bare `plan -e`")
	replayIgnored      = flag.String("replay.ignored-namespaces", "", "comma-separated namespace directories the repository's ignore_namespaces kept out, which plan output does not carry")
	replayCLIName      = flag.String("replay.cli-name", "", "CLI name the comment's hints use")
	replayAgentHint    = flag.String("replay.agent-hint", "", "agent hint the comment ends with")
	replaySchemaDir    = flag.String("replay.schema-dir", "schema", "schema directory the CLI output names")
)

// TestReplaySavedPlans renders the plans named by -replay.plans to
// -replay.out. Without -replay.plans it replays a fictional two-target plan
// through both surfaces, so the replay path stays covered in CI.
func TestReplaySavedPlans(t *testing.T) {
	opts := webhook.PlanReplayOptions{
		Database:              *replayDatabase,
		DatabaseType:          *replayDatabaseType,
		Repository:            "example/app",
		PullRequest:           1,
		HeadSHA:               strings.Repeat("0", 40),
		CLIName:               *replayCLIName,
		AgentHint:             *replayAgentHint,
		CommandScopeDatabases: *replayPRDatabases,
		RequestedDatabase:     *replayRequestedDB,
	}
	if *replayIgnored != "" {
		opts.IgnoredNamespaces = strings.Split(*replayIgnored, ",")
	}
	atOnce, err := parseReplayOperationsAtOnce(*replayAtOnce)
	require.NoError(t, err)
	opts.OperationsAtOnce = atOnce
	if *replayEnvironments != "" {
		opts.Environments = strings.Split(*replayEnvironments, ",")
	}

	if *replayPlans == "" {
		plans := map[string]*apitypes.PlanResponse{"staging": fictionalReplayPlan(t)}
		opts.Database = "ledger"
		comment, err := renderReplayComment(plans, opts)
		require.NoError(t, err)
		cli := renderReplayCLI(plans, opts.Database, *replaySchemaDir)
		for name, out := range map[string]string{"comment": comment, "CLI": cli} {
			assert.Contains(t, out, "memo", "%s: the change is shown", name)
			assert.Contains(t, out, "ledger-002", "%s: the second target is named", name)
		}
		return
	}

	require.NotEmpty(t, *replayOut, "-replay.out is required with -replay.plans")
	plans, err := readReplayPlans(*replayPlans, opts.Environments)
	require.NoError(t, err)
	var out string
	switch *replaySurface {
	case "comment":
		out, err = renderReplayComment(plans, opts)
		require.NoError(t, err)
	case "cli":
		out = renderReplayCLI(plans, cmp.Or(replayDatabaseOf(plans), opts.Database), *replaySchemaDir)
	default:
		require.Failf(t, "unknown surface", "-replay.surface must be comment or cli, not %q", *replaySurface)
	}
	require.NoError(t, os.WriteFile(*replayOut, []byte(out), 0o644))
}

// fictionalReplayPlan is the plan the CLI prints for two targets that each
// add the same column in a schema of their own.
func fictionalReplayPlan(t *testing.T) *apitypes.PlanResponse {
	t.Helper()
	var diffs []api.DeploymentPlanDiff
	var members []routing.ExecutionTarget
	for i := 1; i <= 2; i++ {
		namespace := fmt.Sprintf("ledger_%d", i)
		target := fmt.Sprintf("ledger-%03d", i)
		diffs = append(diffs, api.DeploymentPlanDiff{
			DatabaseType: "mysql", Deployment: "commerce", Target: target,
			Changes: []*ternv1.SchemaChange{{Namespace: namespace, TableChanges: []*ternv1.TableChange{{
				TableName: "entries", Namespace: namespace, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)",
			}}}},
		})
		members = append(members, routing.ExecutionTarget{Deployment: "commerce", Target: target})
	}
	rollup, err := api.RollupDeploymentDiffs(diffs, members, api.PlanIndependent)
	require.NoError(t, err)
	rollout := api.PlanRolloutResponse(rollup)
	require.NotEmpty(t, rollout.Groups)
	return &apitypes.PlanResponse{PlanID: "plan-replay", Changes: rollout.Groups[0].Changes, Rollout: rollout}
}

// renderReplayComment renders the PR comment for the plans: the one
// `schemabot plan -e <environment>` posts when one environment is named, else
// the comment a PR's auto-plan posts.
func renderReplayComment(plans map[string]*apitypes.PlanResponse, opts webhook.PlanReplayOptions) (string, error) {
	if len(opts.Environments) == 1 {
		env := opts.Environments[0]
		return webhook.ReplayPlanComment(plans[env], env, opts)
	}
	return webhook.ReplayMultiEnvPlanComment(plans, opts)
}

// renderReplayCLI renders the plans the way `schemabot plan` prints them.
func renderReplayCLI(plans map[string]*apitypes.PlanResponse, database, schemaDir string) string {
	return captureStdout(func() { outputMultiEnvPlanResult(plans, database, schemaDir) })
}

// parseReplayOperationsAtOnce reads env=count pairs, comma-separated.
func parseReplayOperationsAtOnce(value string) (map[string]int, error) {
	if value == "" {
		return nil, nil
	}
	counts := make(map[string]int)
	for pair := range strings.SplitSeq(value, ",") {
		env, count, ok := strings.Cut(pair, "=")
		if !ok {
			return nil, fmt.Errorf("-replay.operations-at-once takes env=count pairs, not %q", pair)
		}
		n, err := strconv.Atoi(count)
		if err != nil {
			return nil, fmt.Errorf("-replay.operations-at-once count for %s: %w", env, err)
		}
		counts[env] = n
	}
	return counts, nil
}

// readReplayPlans reads the plans `schemabot plan --json` saved, keyed by
// environment, keeping only envs when any are named.
func readReplayPlans(path string, envs []string) (map[string]*apitypes.PlanResponse, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read plans: %w", err)
	}
	var plans map[string]*apitypes.PlanResponse
	if err := json.Unmarshal(raw, &plans); err != nil {
		return nil, fmt.Errorf("decode plans in %s: %w", path, err)
	}
	if len(plans) == 0 {
		return nil, fmt.Errorf("%s holds no plans", path)
	}
	if len(envs) == 0 {
		return plans, nil
	}
	kept := make(map[string]*apitypes.PlanResponse, len(envs))
	for _, env := range envs {
		plan, ok := plans[env]
		if !ok {
			return nil, fmt.Errorf("%s holds no %s plan", path, env)
		}
		kept[env] = plan
	}
	return kept, nil
}

// replayDatabaseOf names the database the plans are for.
func replayDatabaseOf(plans map[string]*apitypes.PlanResponse) string {
	for _, env := range slices.Sorted(maps.Keys(plans)) {
		if plans[env] != nil && plans[env].Database != "" {
			return plans[env].Database
		}
	}
	return ""
}
