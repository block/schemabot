package commands

import (
	"strings"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// A shard name can start with a dash, so it is written --shard=-80; a name
// that does not can follow the flag as its own word. --shard takes a
// comma-separated list, and each --shard adds its shards to the rest.
func TestPlanAndApplyCmdsParseShards(t *testing.T) {
	var cli struct {
		Plan  PlanCmd  `cmd:""`
		Apply ApplyCmd `cmd:""`
	}
	parser, err := kong.New(&cli, kong.Vars{"cli_name": "schemabot"})
	require.NoError(t, err)

	_, err = parser.Parse([]string{"plan", "-e", "production", "--shard=-80", "--shard", "80-"})
	require.NoError(t, err)
	assert.Equal(t, []string{"-80", "80-"}, cli.Plan.Shards)

	_, err = parser.Parse([]string{"apply", "-s", ".", "-e", "production", "--shard=-80,80-c0,c0-"})
	require.NoError(t, err)
	assert.Equal(t, []string{"-80", "80-c0", "c0-"}, cli.Apply.Shards, "a comma separates shard names")

	_, err = parser.Parse([]string{"plan", "-e", "production", "--shard=-80,80-c0", "--shard=c0-"})
	require.NoError(t, err)
	assert.Equal(t, []string{"-80", "80-c0", "c0-"}, cli.Plan.Shards, "a list and a repeated flag add up")
}

// A list with an empty name in it, from a doubled or trailing comma, names
// no shard, so plan and apply refuse it before anything is sent.
func TestPlanAndApplyCmdsRefuseAnEmptyShardName(t *testing.T) {
	var cli struct {
		Plan PlanCmd `cmd:""`
	}
	parser, err := kong.New(&cli, kong.Vars{"cli_name": "schemabot"})
	require.NoError(t, err)
	_, err = parser.Parse([]string{"plan", "-e", "production", "--shard=-80,,c0-"})
	require.NoError(t, err)
	require.Contains(t, cli.Plan.Shards, "", "kong keeps the empty name for the command to refuse")

	want := "--shard lists an empty shard name; separate shard names with single commas, as in --shard=-80,80-c0"
	plan := PlanCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", Shards: cli.Plan.Shards}
	assert.EqualError(t, plan.Run(&Globals{Endpoint: "http://unreachable.invalid"}), want)

	apply := ApplyCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", Shards: []string{"-80", ""}}
	assert.EqualError(t, apply.Run(t.Context(), &Globals{Endpoint: "http://unreachable.invalid"}), want)
}

// A space after a comma is not part of the shard name, so --shard="-80, 80-c0"
// sends 80-c0 and the server judges the shard the operator meant.
func TestApplyCmdTrimsSpacesAroundShardNames(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, shardNarrowedPlanOf([]string{"-80", "80-c0"}, createUsers()))

	cmd := shardNarrowedApplyCmd(t)
	cmd.Shards = []string{"-80", " 80-c0"}
	captureStdout(func() {
		require.NoError(t, cmd.Run(t.Context(), &Globals{Endpoint: endpoint}))
	})

	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"-80", "80-c0"}, recorded.planReq.Shards)
}

// A pull request's plan is applied to some of its shards from a comment on
// the pull request, so apply refuses --shard with --repository and
// --pull-request before it plans or asks for confirmation, and names the
// comment.
func TestApplyCmdRefusesShardsOfAPullRequest(t *testing.T) {
	cmd := shardNarrowedApplyCmd(t)
	cmd.Repository, cmd.PullRequest = "octo/shop", 42
	err := cmd.Run(t.Context(), &Globals{Endpoint: "http://unreachable.invalid"})
	assert.EqualError(t, err, "--shard cannot be used with --repository and --pull-request: only an apply from a comment on the pull request keeps its check blocked until every shard has the change. Comment schemabot apply -e production --shard=-80 on the pull request instead")
}

// A plan narrowed to shards for a pull request could never be applied from
// the CLI, so plan refuses it before anything is sent, as apply does, and
// names the comment with the plan's own environment and shards.
func TestPlanCmdRefusesShardsOfAPullRequest(t *testing.T) {
	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", Shards: []string{"-80", "80-c0"}, Repository: "octo/shop", PullRequest: 42}
	err := cmd.Run(&Globals{Endpoint: "http://unreachable.invalid"})
	assert.EqualError(t, err, "--shard cannot be used with --repository and --pull-request: only an apply from a comment on the pull request keeps its check blocked until every shard has the change. Comment schemabot plan -e production --shard=-80,80-c0 on the pull request instead")
}

// The unsafe-change retry names every shard of the plan in one list, so the
// operator re-runs the change on the same shards.
func TestBlockUnsafeApplyRetryListsEveryShard(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, shardNarrowedPlanOf([]string{"-80", "80-c0"}, &apitypes.TableChangeResponse{
		DDL: "DROP TABLE users", ChangeType: "DROP", TableName: "users", IsUnsafe: true,
	}))

	cmd := shardNarrowedApplyCmd(t)
	cmd.Shards = []string{"-80", "80-c0"}
	var runErr error
	out := stripAnsi(captureStdout(func() {
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))

	require.ErrorIs(t, runErr, ErrSilent)
	assert.Contains(t, out, "-e production --shard=-80,80-c0 --allow-unsafe")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"-80", "80-c0"}, recorded.planReq.Shards)
}

// Shards belong to one environment's target, so planning every environment
// with them is refused before anything is sent.
func TestPlanCmd_ShardsRequireEnvironment(t *testing.T) {
	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t), Shards: []string{"-80"}}
	err := cmd.Run(&Globals{Endpoint: "http://unreachable.invalid"})
	require.Error(t, err)
	assert.Equal(t, "--shard names shards of one environment's target; pass -e with it", err.Error())
}

// shardNarrowedPlan is a plan the server narrowed to shard -80.
func shardNarrowedPlan(tables ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
	return shardNarrowedPlanOf([]string{"-80"}, tables...)
}

// shardNarrowedPlanOf is a plan the server narrowed to the given shards.
func shardNarrowedPlanOf(shards []string, tables ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
	plan := planWithTablesAndEngine("mysql", tables...)
	plan.PlanID = "plan-canary"
	plan.NarrowedToShards = shards
	return plan
}

func shardNarrowedApplyCmd(t *testing.T) ApplyCmd {
	return ApplyCmd{
		SchemaDir:   writeTestSchemaDir(t),
		Environment: "production",
		Shards:      []string{"-80"},
		AutoApprove: true,
		NoLock:      true,
		Output:      OutputFormatInteractive,
	}
}

// apply --shard=-80 sends the shard with the plan, applies the plan the server
// narrowed to it, and says the apply runs on that shard alone, so the operator
// knows a second apply finishes the change.
func TestApplyCmd_ShardsNarrowPlanAndApply(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, shardNarrowedPlan(createUsers()))

	cmd := shardNarrowedApplyCmd(t)
	out := stripAnsi(captureStdout(func() {
		require.NoError(t, cmd.Run(t.Context(), &Globals{Endpoint: endpoint}))
	}))

	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"-80"}, recorded.planReq.Shards)
	assert.Empty(t, recorded.planReq.Target)
	assert.Equal(t, "plan-canary", recorded.applyReq.PlanID)
	assert.Equal(t, 1, strings.Count(out, "Shards: -80 (an apply of this plan runs on these shards alone; apply again without --shard to finish)"),
		"the narrowing is disclosed once:\n%s", out)
}

// An unsafe change planned for shard -80 is blocked with a retry command that
// keeps the shard, so following it re-runs the change on that shard and not on
// every shard.
func TestApplyCmd_UnsafeRetryKeepsShards(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, shardNarrowedPlan(&apitypes.TableChangeResponse{
		DDL: "DROP TABLE users", ChangeType: "DROP", TableName: "users", IsUnsafe: true,
	}))

	cmd := shardNarrowedApplyCmd(t)
	var runErr error
	out := stripAnsi(captureStdout(func() {
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))

	require.ErrorIs(t, runErr, ErrSilent)
	assert.Contains(t, out, "-e production --shard=-80 --allow-unsafe")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.NotContains(t, recorded.paths, "/api/apply", "a blocked unsafe change is never applied")
}
