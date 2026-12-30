//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// applyRefusalCase is an apply or apply-confirm that a refusal ends before it
// takes any action on the database: the fixture that leads the command to the
// refusal, the command core, a phrase of the comment that carries the refusal,
// and what the refusal leaves of the PR's lock.
type applyRefusalCase struct {
	name    string
	dbName  string
	action  string
	command string
	files   map[string]string
	// setup returns the service the command runs against.
	setup func(t *testing.T, dbName string) *api.Service
	// core runs one attempt of the command.
	core issueCommentCommandCore
	// heading is text only the refusal comment carries.
	heading string
	// keepsPin is true for a refusal that leaves a plan pinned on the PR's
	// lock: an apply-confirm's, which keeps the pending confirmation for the
	// retry the refusal asks for, and the unsafe changes refusal an automatic
	// apply gives after its re-plan, which leaves the plan it posted pinned.
	keepsPin bool
}

func applyCore(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
	return h.applyCommandCore(ctx, c.repo, c.pr, driftEnv, "", c.installationID, c.requestedBy, c.result)
}

func applyConfirmCore(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
	return h.applyConfirmCommandCore(ctx, c.repo, c.pr, driftEnv, "", c.installationID, c.requestedBy, c.result)
}

// singleTargetService is a one-target rollout whose target holds liveSchema.
func singleTargetService(liveSchema string) func(*testing.T, string) *api.Service {
	return func(t *testing.T, dbName string) *api.Service {
		t.Helper()
		return setupE2ERolloutService(t, dbName, []deploymentSpec{{name: "us", liveSchema: liveSchema}}, api.PlanIndependent)
	}
}

// changedWhileStarting is a rollout whose target runs ddl out of band once the
// apply command has taken the lock for the plan it posted, before the re-plan
// the apply runs from.
func changedWhileStarting(specs []deploymentSpec, planning api.MemberPlanning, target, ddl string) func(*testing.T, string) *api.Service {
	return func(t *testing.T, dbName string) *api.Service {
		t.Helper()
		var hooked *afterLockStorage
		svc := setupE2ERolloutServiceWithStorage(t, dbName, specs, planning, func(st storage.Storage) storage.Storage {
			hooked = &afterLockStorage{Storage: st}
			return hooked
		})
		db := openDriftDB(t, driftDSN(t, dbName+"_"+target))
		hooked.onAcquire = func(*storage.Lock) {
			_, err := db.ExecContext(t.Context(), ddl)
			require.NoError(t, err)
		}
		return svc
	}
}

// withDirectExecutionOff is setup on a server that never runs a change the
// engine refuses as direct execution, so the engine's refusal blocks it.
func withDirectExecutionOff(setup func(*testing.T, string) *api.Service) func(*testing.T, string) *api.Service {
	return func(t *testing.T, dbName string) *api.Service {
		t.Helper()
		svc := setup(t, dbName)
		svc.Config().DirectExecution = &api.DirectExecutionConfig{Enabled: false}
		return svc
	}
}

// reshapePrimaryKey widens the primary key of `users`, which bringing the table
// back to a PR's schema has to undo.
const reshapePrimaryKey = "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `name`)"

// usersWithInvisibleNameIndexSchema is usersBaseSchema with an index on `name`
// already made invisible, which a PR can drop without --allow-unsafe.
const usersWithInvisibleNameIndexSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `name` varchar(255) NOT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `idx_name` (`name`) /*!80000 INVISIBLE */\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

func applyRefusalCases() []applyRefusalCase {
	return slices.Concat(applyCommandRefusalCases(), automaticApplyReplanRefusalCases(), applyConfirmRefusalCases())
}

// applyCommandRefusalCases are the refusals the apply command gives before it
// takes the lock.
func applyCommandRefusalCases() []applyRefusalCase {
	return []applyRefusalCase{
		{
			// The PR drops a column the target still has, and the apply was not
			// given --allow-unsafe.
			name:    "an apply with an unsafe change",
			dbName:  "webhook_refusal_apply_unsafe",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup:   singleTargetService(usersWithLegacySchema),
			core:    applyCore,
			heading: "To proceed with these destructive changes",
		},
		{
			// The PR widens the primary key, a change the schema change engine
			// refuses whatever flags the apply carries.
			name:    "an apply with a change the engine refuses",
			dbName:  "webhook_refusal_apply_blocked",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": pkSwapSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				svc := singleTargetService(pkNarrowSchema)(t, dbName)
				svc.Config().DirectExecution = &api.DirectExecutionConfig{Enabled: false}
				return svc
			},
			core:    applyCore,
			heading: "the engine refuses to execute",
		},
		{
			// The primary target (eu) already has the PR's schema, and bringing
			// us to it drops a column only us carries.
			name:    "an apply whose unsafe change only another target's plan carries",
			dbName:  "webhook_refusal_apply_member_unsafe",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				return setupE2ERolloutService(t, dbName, []deploymentSpec{
					{name: "eu", liveSchema: usersWithEmailSchema},
					{name: "us", liveSchema: usersWithLegacySchema},
				}, api.PlanIndependent)
			},
			core:    applyCore,
			heading: "To proceed with these destructive changes",
		},
		{
			// The target the apply does not name has drifted behind the primary
			// target, so the rollout has work this apply cannot run.
			name:    "an apply whose rollout has pending work",
			dbName:  "webhook_refusal_apply_pending",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				return setupE2EReviewDriftService(t, dbName, []deploymentSpec{
					{name: "eu", liveSchema: usersWithEmailSchema},
					{name: "us", liveSchema: usersBaseSchema},
				})
			},
			core:    applyCore,
			heading: "could not confirm that the other targets do",
		},
	}
}

// automaticApplyReplanRefusalCases are the refusals the re-plan an automatic
// apply runs from gives, after a target changes out of band once the apply
// command has taken the lock.
func automaticApplyReplanRefusalCases() []applyRefusalCase {
	return []applyRefusalCase{
		{
			// The PR drops an index the target has already made invisible, so
			// the apply runs without --allow-unsafe. The index is made visible
			// again before the re-plan, so the same DROP INDEX is now unsafe.
			name:    "an automatic apply whose re-plan finds an unsafe change",
			dbName:  "webhook_refusal_auto_unsafe",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersBaseSchema},
			setup: changedWhileStarting([]deploymentSpec{{name: "us", liveSchema: usersWithInvisibleNameIndexSchema}}, api.PlanIndependent,
				"us", "ALTER TABLE `users` ALTER INDEX `idx_name` VISIBLE"),
			core:     applyCore,
			heading:  "To proceed with these destructive changes",
			keepsPin: true,
		},
		{
			// The PR adds a column, which the apply runs at once. Before the
			// re-plan, the target's primary key is reshaped out of band, so the
			// re-plan has to change it back, which the engine refuses.
			name:    "an automatic apply whose re-plan the engine refuses",
			dbName:  "webhook_refusal_auto_blocked",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: withDirectExecutionOff(changedWhileStarting([]deploymentSpec{{name: "us", liveSchema: usersBaseSchema}}, api.PlanIndependent,
				"us", reshapePrimaryKey)),
			core:    applyCore,
			heading: "the engine refuses to execute",
		},
		{
			// The apply runs us's plan from a primary target (eu) that already
			// has the PR's schema. Before the re-plan, eu's primary key is
			// reshaped out of band, so the primary plan has to change it back,
			// which the engine refuses.
			name:    "an automatic apply whose primary re-plan in a rollout the engine refuses",
			dbName:  "webhook_refusal_auto_rollout_blocked",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: withDirectExecutionOff(changedWhileStarting([]deploymentSpec{
				{name: "eu", liveSchema: usersWithEmailSchema},
				{name: "us", liveSchema: usersBaseSchema},
			}, api.PlanIndependent, "eu", reshapePrimaryKey)),
			core:    applyCore,
			heading: "the engine refuses to execute",
		},
		{
			// Both targets mirror the primary target's plan. Before the re-plan,
			// us gains a different `email` column out of band, so it no longer
			// matches the primary target and the rollout cannot confirm it.
			name:    "an automatic apply whose rollout cannot confirm every target after the plan was posted",
			dbName:  "webhook_refusal_auto_pending",
			action:  action.Apply,
			command: "schemabot apply -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: changedWhileStarting([]deploymentSpec{
				{name: "eu", liveSchema: usersBaseSchema},
				{name: "us", liveSchema: usersBaseSchema},
			}, api.PlanMirrored, "us", "ALTER TABLE `users` ADD COLUMN `email` varchar(16) DEFAULT NULL"),
			core:    applyCore,
			heading: "could not confirm the plan of every target",
		},
	}
}

// applyConfirmRefusalCases are the refusals the re-plan an apply-confirm runs
// from gives.
func applyConfirmRefusalCases() []applyRefusalCase {
	return []applyRefusalCase{
		{
			// The PR drops a column the target still has, and the operator
			// confirms the plan it showed without --allow-unsafe.
			name:    "an apply-confirm with an unsafe change",
			dbName:  "webhook_refusal_confirm_unsafe",
			action:  action.ApplyConfirm,
			command: "schemabot apply-confirm -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				svc := singleTargetService(usersWithLegacySchema)(t, dbName)
				pinRolloutConfirmation(t, svc, dbName, nil)
				return svc
			},
			core:     applyConfirmCore,
			heading:  "To proceed with these destructive changes",
			keepsPin: true,
		},
		{
			// The operator confirms a plan that widens the primary key, a change
			// the schema change engine refuses whatever flags the apply carries.
			name:    "an apply-confirm whose re-plan the engine refuses",
			dbName:  "webhook_refusal_confirm_blocked",
			action:  action.ApplyConfirm,
			command: "schemabot apply-confirm -e " + driftEnv,
			files:   map[string]string{"users.sql": pkSwapSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				svc := singleTargetService(pkNarrowSchema)(t, dbName)
				svc.Config().DirectExecution = &api.DirectExecutionConfig{Enabled: false}
				pinRolloutConfirmation(t, svc, dbName, map[string]string{"users.sql": pkSwapSchema})
				return svc
			},
			core:     applyConfirmCore,
			heading:  "the engine refuses to execute",
			keepsPin: true,
		},
		{
			// The operator confirms a plan whose primary target (eu) already
			// has the PR's schema, while the other target (us) has drifted
			// behind it, so the rollout has work this apply cannot run.
			name:    "an apply-confirm whose rollout has pending work",
			dbName:  "webhook_refusal_confirm_pending",
			action:  action.ApplyConfirm,
			command: "schemabot apply-confirm -e " + driftEnv,
			files:   map[string]string{"users.sql": usersWithEmailSchema},
			setup: func(t *testing.T, dbName string) *api.Service {
				t.Helper()
				svc := setupE2EReviewDriftService(t, dbName, []deploymentSpec{
					{name: "eu", liveSchema: usersWithEmailSchema},
					{name: "us", liveSchema: usersBaseSchema},
				})
				pinRolloutConfirmation(t, svc, dbName, nil)
				return svc
			},
			core:     applyConfirmCore,
			heading:  "could not confirm that the other targets do",
			keepsPin: true,
		},
	}
}

// applyRefusalRun is one command, ready to be driven from a claimed delivery.
type applyRefusalRun struct {
	svc       *api.Service
	h         *Handler
	result    *planFlowResult
	events    storage.WebhookEventStore
	schemabot *sql.DB
	tc        applyRefusalCase
}

func newApplyRefusalRun(t *testing.T, tc applyRefusalCase, failFirstPost bool) *applyRefusalRun {
	t.Helper()
	svc := tc.setup(t, tc.dbName)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), tc.dbName, "mysql")
	})
	h, result := newRolloutHandler(t, svc, tc.dbName, tc.files)
	if failFirstPost {
		heading := tc.heading
		result.FailCommentPostContaining.Store(&heading)
	}
	run := &applyRefusalRun{svc: svc, h: h, result: result, events: svc.Storage().WebhookEvents(), tc: tc}
	var err error
	run.schemabot, err = sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(run.schemabot) })
	return run
}

// claim stores the command as a delivery and claims it, as the durable driver
// does. The shared inbox is emptied first so this delivery is the next claimed.
func (r *applyRefusalRun) claim(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	_, err := r.schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)
	event := durableIssueCommentEvent(r.tc.command)
	event.DeliveryID = "delivery-" + r.tc.dbName
	event.PullRequest = 1
	event.Payload = durableIssueCommentPayloadOnPR(r.tc.command, 1)
	inserted, err := r.events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)
	return r.claimNext(t)
}

func (r *applyRefusalRun) claimNext(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	claimed, err := r.events.FindNext(t.Context(), "apply-refusal/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, "delivery-"+r.tc.dbName, claimed.DeliveryID)
	return claimed
}

// attempt runs the command from the claimed delivery the way the durable driver
// does, and counts how often the command itself ran.
func (r *applyRefusalRun) attempt(t *testing.T, claimed *storage.WebhookEvent, durable bool, executions *int) (bool, error) {
	t.Helper()
	result := CommandResult{Action: r.tc.action, Environment: driftEnv, SuppressRetryComments: durable}
	if durable {
		result.DeliveryID = claimed.DeliveryID
		result.Delivery = claimed
	}
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		*executions++
		return r.tc.core(ctx, h, c)
	}
	command := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: result}
	if !durable {
		return core(t.Context(), r.h, command)
	}
	return r.h.runDurableCommandCore(t.Context(), core, command)
}

// requireNothingRan checks that the refusal left the database and the PR's lock
// as the command found them.
func (r *applyRefusalRun) requireNothingRan(t *testing.T) {
	t.Helper()
	requireNoApplies(t, r.svc, r.tc.dbName)
	if r.tc.keepsPin {
		requirePendingConfirmationKept(t, r.svc, r.tc.dbName)
		return
	}
	requireNoApplyLock(t, r.svc, r.tc.dbName)
}

// An operator's apply or apply-confirm ends in a refusal that depends on the
// PR's schema files or on what the other targets have pending: an unsafe change
// without --allow-unsafe, a change the engine refuses, or work on another
// target the apply cannot run. The apply command can refuse before it takes the
// lock, and the re-plan an automatic apply or an apply-confirm runs from can
// refuse after it. GitHub fails to take the refusal with a 503, so the durable
// delivery stays retryable instead of completing with nothing on the PR. The
// author may change the PR before the driver re-drives the
// delivery, so the re-drive posts the refusal the first attempt recorded, once,
// without running the command again, and nothing is applied.
func TestE2EDurableApplyRefusalGitHubFailedToPostIsPostedOnReDrive(t *testing.T) {
	for _, tc := range applyRefusalCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := newApplyRefusalRun(t, tc, true)
			first := run.claim(t)
			executions := 0

			retry, err := run.attempt(t, first, true, &executions)

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry, "GitHub failed to take the refusal, so the delivery stays retryable")
			awaitCommentContaining(t, run.result, tc.heading)
			assert.Equal(t, 1, executions)
			run.requireNothingRan(t)

			run.result.FailCommentPostContaining.Store(nil)
			require.NoError(t, run.events.Release(t.Context(), first.ID, first.LeaseToken))
			retry, err = run.attempt(t, run.claimNext(t), true, &executions)

			require.NoError(t, err)
			assert.False(t, retry, "the refusal landed, so the delivery is done")
			refusals := slices.DeleteFunc(awaitAcceptedComment(t, run.result, tc.heading),
				func(c postedComment) bool { return !strings.Contains(c.Body, tc.heading) })
			assert.Len(t, refusals, 1, "the refusal is posted once")
			assert.Equal(t, 1, executions, "the re-drive posts the recorded refusal and does not run the command again")
			run.requireNothingRan(t)
		})
	}
}

// A refusal of a command run synchronously, with nothing to re-drive it, is
// posted once and ends the command whether or not GitHub takes the post.
func TestE2EApplyRefusalPostIsBestEffortWhenRunSynchronously(t *testing.T) {
	for _, tc := range applyRefusalCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := newApplyRefusalRun(t, tc, true)
			executions := 0

			retry, err := run.attempt(t, nil, false, &executions)

			require.NoError(t, err)
			assert.False(t, retry)
			awaitCommentContaining(t, run.result, tc.heading)
			assert.Equal(t, 1, executions)
			run.requireNothingRan(t)
		})
	}
}
