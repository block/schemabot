//go:build integration

package webhook

import (
	"fmt"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

const removedSchemaUsersDDL = "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// removedSchemaScenario is a pull request whose earlier commit added the
// `users` table to a database, ran that change to staging, and whose head
// "abc123" no longer changes the database's schema files.
type removedSchemaScenario struct {
	svc    *api.Service
	h      *Handler
	flow   *planFlowResult
	dbName string
}

// newRemovedSchemaScenario declares the `users` table in the repository at the
// head and serves a pull request that changes no schema file.
func newRemovedSchemaScenario(t *testing.T, dbName string) *removedSchemaScenario {
	t.Helper()
	svc := setupE2EService(t, dbName)
	mux, client := newFakeGitHub(t)
	flow := setupFakeGitHubForPlanWithPRFiles(t, mux,
		map[string]string{"users.sql": removedSchemaUsersDDL + ";"},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName, []*gh.CommitFile{})
	return &removedSchemaScenario{svc: svc, h: newE2EHandler(t, svc, client), flow: flow, dbName: dbName}
}

// seedApply stores the apply that ran pull request pr's earlier commit, from a
// plan that read the schema at "schema", and the row it owns on that commit.
func (s *removedSchemaScenario) seedApply(t *testing.T, pr int, applyState string) int64 {
	t.Helper()
	return s.seedApplyFrom(t, removedApply{pr: pr, applyPR: pr, state: applyState, schemaPath: "schema"})
}

// removedApply is an apply that ran for pull request applyPR from a plan that
// read the schema at schemaPath, and owns pull request pr's row. The plan
// declared the database's own namespace, and extraNamespaces besides.
type removedApply struct {
	pr, applyPR       int
	state, schemaPath string
	extraNamespaces   []string
}

func (s *removedSchemaScenario) seedApplyFrom(t *testing.T, a removedApply) int64 {
	t.Helper()
	pr, applyPR, applyState, schemaPath := a.pr, a.applyPR, a.state, a.schemaPath
	ctx := t.Context()
	now := time.Now()
	planIdentifier := fmt.Sprintf("plan_removed_%s_%d", s.dbName, pr)
	declared := schema.SchemaFiles{s.dbName: {Files: map[string]string{"users.sql": removedSchemaUsersDDL + ";"}}}
	for _, namespace := range a.extraNamespaces {
		declared[namespace] = &schema.Namespace{Files: map[string]string{"audit_log.sql": ordersTableDDL + ";"}}
	}
	planID, err := s.svc.Storage().Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: planIdentifier, Database: s.dbName, DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/hello-world", PullRequest: applyPR, Environment: "staging",
		SchemaPath: schemaPath, SchemaFiles: declared, CreatedAt: now,
	})
	require.NoError(t, err)
	applyID, err := s.svc.Storage().Applies().CreateWithTasks(ctx, &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_removed_%s_%d", s.dbName, pr),
		PlanID:          planID,
		Database:        s.dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     applyPR,
		Engine:          storage.EngineSpirit,
		State:           applyState,
		Options:         []byte("{}"),
		CreatedAt:       now,
		UpdatedAt:       now,
	}, []*storage.Task{{
		TaskIdentifier: fmt.Sprintf("task_removed_%s_%d", s.dbName, pr),
		PlanID:         planID,
		Database:       s.dbName,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		Repository:     "octocat/hello-world",
		PullRequest:    applyPR,
		Environment:    "staging",
		State:          state.Task.Completed,
		Namespace:      s.dbName,
		TableName:      "users",
		DDL:            removedSchemaUsersDDL,
		DDLAction:      "create",
		Options:        []byte("{}"),
		CreatedAt:      now,
		UpdatedAt:      now,
	}})
	require.NoError(t, err)
	status := checkStatusCompleted
	if !state.IsTerminalApplyState(applyState) {
		status = checkStatusInProgress
	}
	require.NoError(t, s.svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository: "octocat/hello-world", PullRequest: pr, HeadSHA: "oldsha111",
		Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: s.dbName,
		ApplyID: applyID, HasChanges: true, Status: status, Conclusion: completedConclusion(status),
		ChangeSummary: "1 create",
	}))
	return applyID
}

func completedConclusion(status string) string {
	if status == checkStatusCompleted {
		return checkConclusionSuccess
	}
	return ""
}

// push runs the stale cleanup a push of "abc123" runs, and waits for every
// plan it starts.
func (s *removedSchemaScenario) push(t *testing.T) {
	t.Helper()
	s.h.cleanupStaleChecks("octocat/hello-world", 1, "abc123", 0, nil)
	s.h.DrainInProcessWebhookWork(t.Context())
}

func (s *removedSchemaScenario) row(t *testing.T, pr int) *storage.Check {
	t.Helper()
	check, err := s.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", pr, "staging", storage.DatabaseTypeMySQL, s.dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	return check
}

// requireReconciliationOwed asserts the row still blocks the merge for the
// apply that changed staging, waiting for the person who reconciles it.
func (s *removedSchemaScenario) requireReconciliationOwed(t *testing.T, pr int, applyID int64) {
	t.Helper()
	check := s.row(t, pr)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)
	assert.Equal(t, applyID, check.ApplyID)
}

// A pull request ran its change to staging and then a push removed the change.
// Staging already holds exactly the schema the head declares, so SchemaBot's
// own plan of the database finds nothing to do and the row passes: nothing is
// left for a person to reconcile.
func TestE2ERemovedSchemaPassesWhenPlanFindsTargetMatches(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_matches")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	s.seedApply(t, 1, state.Apply.Completed)

	s.push(t)

	check := s.row(t, 1)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Empty(t, check.BlockingReason)
	assert.Zero(t, check.ApplyID)
	assert.False(t, check.HasChanges)
	assert.Empty(t, check.ChangeSummary)
	waitForStoredAggregate(t, s.svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionSuccess)
	for _, run := range received(s.flow.checkRuns) {
		assert.NotEqual(t, checkConclusionActionRequired, run.Conclusion,
			"the Check Run on %s must go straight to the plan's answer, never to the block the plan lifts", run.HeadSHA)
	}
}

// received returns every value the fake GitHub has recorded on ch so far,
// without waiting for more.
func received[T any](ch chan T) []T {
	var out []T
	for {
		select {
		case v := <-ch:
			out = append(out, v)
		default:
			return out
		}
	}
}

// Staging has a table the head no longer declares. The plan would drop it, so
// the target differs from the pull request and the block stays for a person to
// reconcile, with the aggregate naming the reconciliation it owes.
func TestE2ERemovedSchemaKeepsBlockWhenPlanFindsWork(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_differs")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	seedTargetTable(t, s.dbName, "CREATE TABLE `orders` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	applyID := s.seedApply(t, 1, state.Apply.Completed)

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
	aggregate := waitForStoredAggregate(t, s.svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionActionRequired)
	assert.NotEqual(t, checkConclusionSuccess, aggregate.Conclusion)
}

// The apply's plan read the schema from a directory the head no longer has a
// config in. The plan cannot run, and a plan that did not run proves nothing,
// so the block stays.
func TestE2ERemovedSchemaKeepsBlockWhenPlanFails(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_fails")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApplyFrom(t, removedApply{pr: 1, applyPR: 1, state: state.Apply.Completed, schemaPath: "moved/schema"})

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
}

// A push removes the schema change while its apply is still running. The row
// keeps blocking while the apply can still change staging. Once the apply
// completes, SchemaBot plans the database, finds staging already matches the
// head, and the row passes without anyone pushing or commenting again.
func TestE2ERemovedSchemaPlansOnceTheRunningApplyFinishes(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_running")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApply(t, 1, state.Apply.Running)

	// The drain that waits for SchemaBot's plan runs once the apply finishes.
	s.h.cleanupStaleChecks("octocat/hello-world", 1, "abc123", 0, nil)

	check := s.row(t, 1)
	assert.Equal(t, checkStatusInProgress, check.Status)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)
	assert.Equal(t, applyID, check.ApplyID)

	apply, err := s.svc.Storage().Applies().Get(t.Context(), applyID)
	require.NoError(t, err)
	apply.State = state.Apply.Completed
	require.NoError(t, s.svc.Storage().Applies().Update(t.Context(), apply))
	updated, err := s.h.updateCheckRecordForApplyResult(t.Context(), "octocat/hello-world", 1, apply)
	require.NoError(t, err)
	require.True(t, updated)
	s.h.DrainInProcessWebhookWork(t.Context())

	check = s.row(t, 1)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Empty(t, check.BlockingReason)
	assert.Zero(t, check.ApplyID)
}

// A push that leaves only a plan-only row behind settles that row as before and
// plans nothing: no stored plan is added for the database.
func TestE2ERemovedSchemaPlansNothingWithoutAnApply(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_only")
	seedPlanCheck(t, s.svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, s.dbName, 0, true, checkConclusionActionRequired)

	s.push(t)

	check := s.row(t, 1)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	plans, err := s.svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, s.dbName, plan.Database, "a push with no apply-owned row runs no plan")
	}
}

// The row's apply ran for another pull request. Its plan would answer for that
// pull request's change, not this one's, so SchemaBot plans nothing and the
// block stays even though staging matches the head.
func TestE2ERemovedSchemaPlansNothingForAnotherPullRequestsApply(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_other_pr")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApplyFrom(t, removedApply{pr: 1, applyPR: 2, state: state.Apply.Completed, schemaPath: "schema"})

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
}

// Another pull request is blocked the same way on the same database. The push
// to this pull request settles only its own row; the other pull request's row
// keeps blocking until that pull request is pushed or reconciled.
func TestE2ERemovedSchemaLeavesSiblingPullRequestBlocked(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_sibling")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	s.seedApply(t, 1, state.Apply.Completed)
	siblingApplyID := s.seedApply(t, 2, state.Apply.Completed)
	sibling := s.row(t, 2)
	sibling.BlockingReason = schemaRemovedAfterApplyBlock.blockingReason
	sibling.ErrorMessage = schemaRemovedAfterApplyBlock.message
	blocked, err := s.svc.Storage().Checks().BlockStaleStartedApply(t.Context(), sibling, "siblingsha")
	require.NoError(t, err)
	require.True(t, blocked)

	s.push(t)

	assert.Equal(t, checkConclusionSuccess, s.row(t, 1).Conclusion)
	s.requireReconciliationOwed(t, 2, siblingApplyID)
	assert.Equal(t, "siblingsha", s.row(t, 2).HeadSHA)
}

// planCommand runs what a `schemabot plan -e staging` comment runs on a pull
// request whose head changes no SchemaBot file, and waits for its work.
func (s *removedSchemaScenario) planCommand(t *testing.T) {
	t.Helper()
	client, err := s.h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)
	handled, err := s.h.handleNoManagedSchemaChangesForCommand(t.Context(), client, "octocat/hello-world", 1, 0,
		"staging", "", "octocat", CommandResult{Action: action.Plan})
	require.NoError(t, err)
	require.True(t, handled)
	s.h.DrainInProcessWebhookWork(t.Context())
}

// ordersTableDDL is a table staging holds and the head never declares.
const ordersTableDDL = "CREATE TABLE `orders` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// A push removed a change whose apply completed, and staging still had a table
// the head does not declare, so SchemaBot's own plan kept the block. Someone
// drops that table and comments `schemabot plan`. The comment plans the
// database, finds staging now matches the head, and passes the row instead of
// answering with the reconciliation comment.
func TestE2ERemovedSchemaPlanCommandPassesOnceTargetMatches(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_command_matches")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	seedTargetTable(t, s.dbName, ordersTableDDL)
	applyID := s.seedApply(t, 1, state.Apply.Completed)
	s.h.cleanupStaleChecks("octocat/hello-world", 1, "abc123", 0, nil)
	s.requireReconciliationOwed(t, 1, applyID)

	seedTargetTable(t, s.dbName, "DROP TABLE `orders`")
	s.planCommand(t)

	check := s.row(t, 1)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Empty(t, check.BlockingReason)
	assert.Zero(t, check.ApplyID)
	waitForStoredAggregate(t, s.svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionSuccess)
	for _, comment := range received(s.flow.comments) {
		assert.NotContains(t, comment, "Schema Change Reconciliation Required")
	}
}

// The same comment while staging still holds the extra table keeps the block
// and answers with the reconciliation the pull request still owes.
func TestE2ERemovedSchemaPlanCommandKeepsBlockWhileTargetDiffers(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_command_differs")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	seedTargetTable(t, s.dbName, ordersTableDDL)
	applyID := s.seedApply(t, 1, state.Apply.Completed)
	s.h.cleanupStaleChecks("octocat/hello-world", 1, "abc123", 0, nil)

	s.planCommand(t)

	s.requireReconciliationOwed(t, 1, applyID)
	comments := received(s.flow.comments)
	require.Len(t, comments, 1)
	assert.Contains(t, comments[0], "Schema Change Reconciliation Required")
}

// requirePlansStored asserts how many plans of the database are stored for the
// pull request: the apply's own plan, and one for each plan SchemaBot ran.
func (s *removedSchemaScenario) requirePlansStored(t *testing.T, want int) {
	t.Helper()
	plans, err := s.svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	stored := 0
	for _, plan := range plans {
		if plan.Database == s.dbName {
			stored++
		}
	}
	assert.Equal(t, want, stored)
}

// The pull request comes from a fork whose author the repository does not
// trust. SchemaBot plans such a pull request only when someone trusted asks,
// so it does not plan the database on its own and the block stays, even though
// staging matches the head.
func TestE2ERemovedSchemaPlansNothingForAnUntrustedFork(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_fork")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApply(t, 1, state.Apply.Completed)
	s.flow.ForkAuthorAssociation.Store(new("NONE"))

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
	s.requirePlansStored(t, 1)
}

// A second push lands while SchemaBot plans the database, before its webhook
// reaches the row. The plan answered for the head the block was written on, so
// it does not settle the row: the row keeps blocking until the new head's own
// cleanup decides it.
func TestE2ERemovedSchemaKeepsBlockWhenTheHeadMovesWhilePlanning(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_head_moves")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApply(t, 1, state.Apply.Completed)
	// The plan lists the pull request's files once it has read the head its
	// schema files come from, so a push that lands after that listing lands
	// after the plan read its inputs at the head the block was written on.
	moveHeadAfterSchemaRead := func() {
		if s.flow.prFilesRequests.Load() > 0 {
			s.flow.MovedHeadSHA.Store(new("def999"))
		}
	}
	s.flow.BeforePRRead.Store(&moveHeadAfterSchemaRead)

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
}

// The apply's plan declared a second namespace, `audit`, which the head no
// longer declares. A plan compares only the namespaces the head declares, so
// finding nothing to do would say nothing about the tables `audit` holds on
// staging, and the block stays.
func TestE2ERemovedSchemaKeepsBlockWhenTheHeadStopsDeclaringANamespace(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_namespace")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApplyFrom(t, removedApply{pr: 1, applyPR: 1, state: state.Apply.Completed, schemaPath: "schema",
		extraNamespaces: []string{"audit"}})

	s.push(t)

	s.requireReconciliationOwed(t, 1, applyID)
	s.requirePlansStored(t, 1)
}

// A Check Run backfill without --plan reaches a pull request whose head
// changes no schema. Its cleanup records the block the removed change owes,
// but it plans nothing, so it reads no live database.
func TestE2ERemovedSchemaBackfillWithoutPlanLeavesTheBlock(t *testing.T) {
	s := newRemovedSchemaScenario(t, "removed_schema_plan_backfill")
	seedTargetTable(t, s.dbName, removedSchemaUsersDDL)
	applyID := s.seedApply(t, 1, state.Apply.Completed)

	_, err := s.h.BackfillPRCheckRuns(t.Context(), "octocat/hello-world", 1, 0, api.CheckRunBackfillOptions{})
	require.NoError(t, err)
	s.h.DrainInProcessWebhookWork(t.Context())

	s.requireReconciliationOwed(t, 1, applyID)
	s.requirePlansStored(t, 1)
}

// A removed change's database shares its production target with another
// database, whose ignore_tables SchemaBot's own plan compares. It looks that
// database's schemabot.yaml up only in the directories the server allows the
// config in. With none configured it does not search the repository, and the
// block stays.
func TestE2ERemovedSchemaLooksPeerConfigsUpOnlyInTheirDirectories(t *testing.T) {
	row := removedSchemaRow{repo: "octocat/hello-world", pr: 1, headSHA: "abc123", check: &storage.Check{
		DatabaseName: sharedSchemaUnshardedDB, DatabaseType: storage.DatabaseTypeMySQL, Environment: "production"}}
	peerConfigs := func(t *testing.T, h *sharedSchemaHarness) (*sharedSchemaPeerConfigs, error) {
		t.Helper()
		client, err := h.handler.clientForRepo("octocat/hello-world", 0)
		require.NoError(t, err)
		return row.sharedSchemaPeerConfigs(t.Context(), client, h.handler.service.Config(), sharedSchemaUnshardedDB)
	}

	_, err := peerConfigs(t, newSharedSchemaHarness(t, sharedSchemaUnshardedConfig, nil, sharedSchemaBaseFiles))
	require.ErrorContains(t, err, "no directories bound")

	allowDirs := func(c *api.ServerConfig) {
		for name, dir := range map[string]string{sharedSchemaUnshardedDB: "schema/shop", sharedSchemaShardedDB: "schema/shop_sharded"} {
			db := c.Databases[name]
			db.AllowedDirs = []string{dir}
			c.Databases[name] = db
		}
	}
	configs, err := peerConfigs(t, newSharedSchemaHarness(t, sharedSchemaUnshardedConfig, nil, sharedSchemaBaseFiles, allowDirs))
	require.NoError(t, err)
	assert.Equal(t, "schema/shop_sharded", configs.found[sharedSchemaShardedDB].configDir)
}
