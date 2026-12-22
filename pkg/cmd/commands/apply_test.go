package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

func TestBranchFlagValidation(t *testing.T) {
	tests := []struct {
		name    string
		branch  string
		wantErr string
	}{
		{
			name:   "empty branch is allowed",
			branch: "",
		},
		{
			name:   "development branch is allowed",
			branch: "my-feature-branch",
		},
		{
			name:    "main branch is rejected",
			branch:  "main",
			wantErr: "cannot reuse the main branch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBranchFlag(tt.branch)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// The interactive watcher needs a terminal on stdin and stdout, so without
// one a command follows progress as log lines. A format the operator chose,
// log or json, is kept either way.
func TestOutputFormatForTerminal(t *testing.T) {
	tests := []struct {
		format      OutputFormat
		hasTerminal bool
		want        OutputFormat
	}{
		{OutputFormatInteractive, true, OutputFormatInteractive},
		{OutputFormatInteractive, false, OutputFormatLog},
		{"", false, OutputFormatLog},
		{OutputFormatLog, true, OutputFormatLog},
		{OutputFormatJSON, false, OutputFormatJSON},
		{OutputFormatJSON, true, OutputFormatJSON},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, tt.format.forTerminal(tt.hasTerminal), "format %q, terminal %v", tt.format, tt.hasTerminal)
	}
}

// Whether a PlanetScale deploy is held for review follows the format the
// operator chose, never whether stdout is a terminal. A redirected default
// output still holds the deploy request, as the watcher would, and the
// operator deploys without review only by choosing -o log, -o json, or
// --no-watch.
func TestReviewsDeploy(t *testing.T) {
	tests := []struct {
		name        string
		deferDeploy bool
		watch       bool
		chosen      OutputFormat
		want        bool
	}{
		{name: "the interactive watcher reviews the deploy", watch: true, chosen: OutputFormatInteractive, want: true},
		{name: "an empty format is interactive, as the watcher reads it", watch: true, chosen: "", want: true},
		{name: "explicit log output deploys without review", watch: true, chosen: OutputFormatLog},
		{name: "explicit json output deploys without review", watch: true, chosen: OutputFormatJSON},
		{name: "no watch deploys without review", chosen: OutputFormatInteractive},
		{name: "--defer-deploy holds the deploy with any output", deferDeploy: true, watch: true, chosen: OutputFormatLog, want: true},
		{name: "--defer-deploy holds the deploy without a watch", deferDeploy: true, chosen: OutputFormatJSON, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, reviewsDeploy(tt.deferDeploy, tt.watch, tt.chosen))
		})
	}
}

// A default-output apply with stdout redirected follows progress as log lines,
// and still holds its PlanetScale deploy request for review. An explicit
// -o log is the unattended request, and deploys at once.
func TestRedirectedDefaultOutputStillHoldsTheDeploy(t *testing.T) {
	plan := &apitypes.PlanResponse{Engine: storage.EnginePlanetScale}

	chosen := OutputFormatInteractive
	redirected := buildApplyOptions(plan, false, reviewsDeploy(false, true, chosen), false, false, "")
	assert.Equal(t, OutputFormatLog, chosen.forTerminal(false), "the watch follows as log lines without a terminal")
	assert.Equal(t, "true", redirected["defer_deploy"], "a redirected default output still reviews the deploy")

	unattended := buildApplyOptions(plan, false, reviewsDeploy(false, true, OutputFormatLog), false, false, "")
	assert.NotContains(t, unattended, "defer_deploy", "an explicit -o log deploys without review")
}

func TestBuildApplyOptionsDefersDeployOnlyForPlanetScale(t *testing.T) {
	tests := []struct {
		name         string
		engine       string
		deferDeploy  bool
		wantDeferred bool
	}{
		{name: "a PlanetScale apply holds the deploy", engine: storage.EnginePlanetScale, deferDeploy: true, wantDeferred: true},
		{name: "a PlanetScale apply not held deploys", engine: storage.EnginePlanetScale},
		{name: "a MySQL apply has no deploy request to hold", engine: storage.EngineSpirit, deferDeploy: true},
		{name: "an unknown engine has no deploy request to hold", engine: "", deferDeploy: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := buildApplyOptions(&apitypes.PlanResponse{Engine: tt.engine}, false, tt.deferDeploy, false, false, "")
			_, gotDeferred := options["defer_deploy"]
			assert.Equal(t, tt.wantDeferred, gotDeferred)
		})
	}
}

func TestBuildApplyOptionsPreservesOtherOptions(t *testing.T) {
	options := buildApplyOptions(&apitypes.PlanResponse{Engine: storage.EnginePlanetScale}, true, true, true, true, "feature-branch")

	require.Equal(t, "true", options["defer_cutover"])
	require.Equal(t, "true", options["defer_deploy"])
	require.Equal(t, "true", options["skip_revert"])
	require.Equal(t, "true", options["allow_unsafe"])
	require.Equal(t, "feature-branch", options["branch"])
}

// A blocked primary plan refuses before any lock request or confirmation, for
// a single target, a whole rollout beside a converged secondary, and a narrowed
// apply. A blocked verdict on a divergent shard is equally binding; neither
// unsafe consent nor automatic approval permits it, and --yield has no lock to
// release.
func TestApplyCmd_BlockedPrimaryRefusesBeforeLockOrPrompt(t *testing.T) {
	for _, scope := range []string{"single", "whole-rollout", "narrowed"} {
		for _, work := range []string{"namespace", "shard-only"} {
			for _, output := range []OutputFormat{OutputFormatInteractive, OutputFormatLog, OutputFormatJSON} {
				for _, consent := range []struct {
					name        string
					allowUnsafe bool
					autoApprove bool
				}{
					{name: "attended"},
					{name: "attended-allow-unsafe", allowUnsafe: true},
					{name: "auto-approved-allow-unsafe", allowUnsafe: true, autoApprove: true},
				} {
					t.Run(scope+"/"+work+"/"+string(output)+"/"+consent.name, func(t *testing.T) {
						blocked := &apitypes.TableChangeResponse{
							TableName: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY", ChangeType: "alter",
							ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "direct execution is disabled",
							IsUnsafe: true, UnsafeReason: "drops a primary key",
						}
						plan := planWithTablesAndEngine("mysql", blocked)
						plan.PlanID = "plan-blocked"
						if work == "shard-only" {
							// The namespace-level change is the collapsed view
							// and carries no verdict; only the divergent shard's
							// row is blocked.
							collapsed := *blocked
							collapsed.ExecutionMode, collapsed.ModeReason = "", ""
							plan.Changes = []*apitypes.SchemaChangeResponse{{Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{&collapsed}}}
							plan.Shards = []*apitypes.ShardPlanResponse{{Namespace: "orders", Shard: "-80", Changes: []*apitypes.TableChangeResponse{blocked}}}
						}
						var target string
						paths := []string{"/api/status", "/api/plan"}
						switch scope {
						case "whole-rollout":
							plan.Rollout = &apitypes.PlanRolloutResponse{
								Members: 2, Independent: true,
								Groups: []*apitypes.PlanMemberGroupResponse{
									{Members: []string{"prod/payments-001"}, Primary: true, Changes: plan.Changes, Shards: plan.Shards},
									{Members: []string{"prod/payments-002"}},
								},
							}
						case "narrowed":
							target = "payments-002"
							plan.Deployment, plan.Target, plan.NarrowedTo = "prod", target, "prod/"+target
							paths = []string{"/api/plan", "/api/status"}
						}
						recorded, endpoint := newNarrowedPlanServer(t, plan)
						answerPrompt(t, "yes")
						cmd := ApplyCmd{
							SchemaDir: writeTestSchemaDir(t), Environment: "production", Target: target,
							AllowUnsafe: consent.allowUnsafe, AutoApprove: consent.autoApprove, Yield: true, Output: output,
						}
						var runErr error
						out := stripAnsi(captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint}) }))

						label := "users"
						if work == "shard-only" {
							label = "users (shard -80)"
						}
						if output == OutputFormatJSON {
							assert.EqualError(t, runErr, "nothing was applied, because the engine refuses to execute 1 change. The refused change and its reason:\n- "+label+": direct execution is disabled\nMake the fix its reason names, then plan again.")
							var blocked *PlanBlockedError
							require.ErrorAs(t, runErr, &blocked)
							assert.Equal(t, apitypes.ErrCodePlanBlocked, blocked.ErrorCode(), "JSON output carries the API's code for a blocked plan")
						} else {
							assert.EqualError(t, runErr, "nothing was applied, because the engine refuses to execute 1 change (listed above). Make the fix its reason names, then plan again.")
							assert.Contains(t, out, "- "+label+": direct execution is disabled", "the list the error points at")
						}
						if output == OutputFormatJSON {
							assert.NotContains(t, out, "DROP PRIMARY KEY", "JSON output renders no plan; the error carries the refusal")
						} else {
							assert.Contains(t, out, "DROP PRIMARY KEY", "the refused statement is shown before the refusal")
						}
						assert.NotContains(t, out, "Do you want to apply these changes?")
						assert.NotContains(t, out, "--allow-unsafe", "unsafe consent cannot permit a blocked change")
						recorded.mu.Lock()
						defer recorded.mu.Unlock()
						assert.Equal(t, paths, recorded.paths, "no lock is checked, acquired, or released and no apply is requested")
						assert.Equal(t, target, recorded.planReq.Target)
					})
				}
			}
		}
	}
}

// An executable plan still shows its work, asks for consent, and sends the
// apply to the selected target after the operator answers yes.
func TestApplyCmd_ExecutablePrimaryStillPromptsAndApplies(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, narrowedPlan(createUsers()))
	answerPrompt(t, "yes")
	cmd := targetedApplyCmd(t)
	cmd.AutoApprove = false
	cmd.NoLock = false
	cmd.Output = OutputFormatInteractive
	var runErr error
	out := stripAnsi(captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint}) }))

	require.NoError(t, runErr)
	assertBefore(t, out, "CREATE TABLE `users` (\n           `id` bigint PRIMARY KEY\n       );", "Do you want to apply these changes?")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"/api/plan", "/api/status", "/api/locks/testdb/mysql", "/api/locks/acquire", "/api/apply"}, recorded.paths)
	assert.Equal(t, "plan-narrowed", recorded.applyReq.PlanID)
	assert.Equal(t, "prod/payments-002", recorded.applyReq.Target)
}

// The refusal names the blocked table and the engine's reason, which carries
// the remedy: here a grant to provision, not a schema file to change.
func TestApplyCmd_BlockedPrimaryRefusalNamesTableAndReason(t *testing.T) {
	reason := "dropping primary key is not supported. Direct execution is on, but SchemaBot cannot end sessions that block the statement. Grant its database user `PROCESS` and `CONNECTION_ADMIN`, then plan again."
	plan := planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
		TableName: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY", ChangeType: "alter",
		ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason,
	})
	recorded, endpoint := newNarrowedPlanServer(t, plan)
	cmd := ApplyCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", AutoApprove: true, Output: OutputFormatJSON}
	var runErr error
	captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint}) })

	require.Error(t, runErr)
	assert.Contains(t, runErr.Error(), "- users: "+reason)
	assert.NotContains(t, runErr.Error(), "change the schema files")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"/api/status", "/api/plan"}, recorded.paths)
}

// A change blocked for several independent reasons lists each on its own
// line, so an operator fixing the first is not surprised by the second on the
// next attempt. Interactive output shows the refused statement first; JSON
// output renders no plan and carries the whole refusal in the error.
func TestApplyCmd_BlockedPrimaryRefusalListsEachCause(t *testing.T) {
	reason := engine.JoinBlockedCauses([]string{
		"dropping primary key is not supported. Direct execution only changes tables up to 1,000,000 rows.",
		"the target denies a grant the kill needs: grant it PROCESS, then plan again",
	})
	causes := "- users: dropping primary key is not supported. Direct execution only changes tables up to 1,000,000 rows.\n" +
		"  - the target denies a grant the kill needs: grant it PROCESS, then plan again"
	for _, output := range []OutputFormat{OutputFormatInteractive, OutputFormatJSON} {
		t.Run(string(output), func(t *testing.T) {
			plan := planWithTablesAndEngine("mysql", &apitypes.TableChangeResponse{
				TableName: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY", ChangeType: "alter",
				ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason,
			})
			plan.PlanID = "plan-blocked"
			recorded, endpoint := newNarrowedPlanServer(t, plan)
			cmd := ApplyCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", AutoApprove: true, Output: output}
			var runErr error
			out := stripAnsi(captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint}) }))

			if output == OutputFormatJSON {
				assert.EqualError(t, runErr, "nothing was applied, because the engine refuses to execute 1 change. The refused change and its reason:\n"+causes+"\nMake the fix its reason names, then plan again.")
				assert.Empty(t, out)
			} else {
				assert.EqualError(t, runErr, "nothing was applied, because the engine refuses to execute 1 change (listed above). Make the fix its reason names, then plan again.")
				assert.Contains(t, out, "ALTER TABLE `users`\n           DROP PRIMARY KEY;")
				assert.Contains(t, out, "  - users: dropping primary key is not supported. Direct execution only changes tables up to 1,000,000 rows.\n"+
					"    - the target denies a grant the kill needs: grant it PROCESS, then plan again", "the list the error points at")
			}
			recorded.mu.Lock()
			defer recorded.mu.Unlock()
			assert.Equal(t, []string{"/api/status", "/api/plan"}, recorded.paths)
		})
	}
}

// A blocked primary is refused before the rollout's member refusals: their
// remedy is to apply the refused members on their own and then the rollout
// again, which the primary's verdict would refuse after those members had
// changed, leaving the rollout split.
func TestApplyCmd_BlockedPrimaryRefusesBeforeMemberReruns(t *testing.T) {
	blocked := &apitypes.TableChangeResponse{
		TableName: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY", ChangeType: "alter",
		ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "dropping primary key is not supported. Direct execution only changes tables up to 1,000,000 rows.",
	}
	plan := planWithTablesAndEngine("mysql", blocked)
	plan.PlanID = "plan-blocked"
	plan.Rollout = &apitypes.PlanRolloutResponse{
		Members: 2, Independent: true,
		Groups: []*apitypes.PlanMemberGroupResponse{
			{Members: []string{"prod/payments-001"}, Primary: true, Changes: plan.Changes},
			{Members: []string{"prod/payments-002"}, Changes: plan.Changes},
		},
		Refused: []*apitypes.PlanMemberRefusalResponse{{
			Member: "prod/payments-002", Target: "payments-002", Reason: apitypes.PlanMemberNeedsTarget,
			Detail: `runs table "users" as direct-execution DDL, which a rollout-wide apply runs only from the pull request comment that discloses it under this target`,
		}},
	}
	recorded, endpoint := newNarrowedPlanServer(t, plan)
	cmd := ApplyCmd{SchemaDir: writeTestSchemaDir(t), Environment: "production", AllowUnsafe: true, AutoApprove: true, Yield: true, Output: OutputFormatInteractive}
	var runErr error
	out := stripAnsi(captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint}) }))

	assert.EqualError(t, runErr, "nothing was applied, because the engine refuses to execute 1 change (listed above). Make the fix its reason names, then plan again.")
	assert.Contains(t, out, "- users: dropping primary key is not supported. Direct execution only changes tables up to 1,000,000 rows.")
	assert.NotContains(t, out, "then apply the rollout again for the rest")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"/api/status", "/api/plan"}, recorded.paths)
}
