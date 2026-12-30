//go:build integration

package tern

import (
	"context"
	"database/sql"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

const releaseRetryHelper = "users_name_not_null_check"

// An apply making users.name NOT NULL is cancelled after its first step added
// the helper CHECK NOT VALID, while an open transaction reads the table. The
// cancel's release cannot get the brief lock the drop needs, so the helper
// stays and goes on rejecting NULL writes. The release records what it left,
// and the apply log says SchemaBot retries the drop. Once the transaction
// ends, the operator's retry drops the helper, NULL writes land again, and
// the record completes. The step stays unmarked: only the release that runs
// before the outcome is recorded marks a step, so every surface that already
// rendered the outcome keeps agreeing with the stored tasks.
func TestLocalClientPostgresRetriesTheHelperDropALockHolderBlocked(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := cancelSetNotNullBehindAReader(t, "release_retry")
	tasks, err := rig.stor.Tasks().GetByApplyID(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.NotContains(t, taskConstraintsRemoved(tasks), true, "the helper is still on the table, so no step is marked")

	require.NoError(t, rig.reader.Rollback())
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry drops the helper once the reader ends")
	tasks, err = rig.stor.Tasks().GetByApplyID(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	require.NotEmpty(t, tasks)
	assert.NotContains(t, taskConstraintsRemoved(tasks), true, "a retry after the outcome is recorded marks no step")
	_, err = rig.targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, NULL)`)
	require.NoError(t, err, "a NULL write lands again, as it did before the apply")

	release := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseCompleted, release.Status)
	assert.Empty(t, release.Remaining)

	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Removed constraint users_name_not_null_check from public.users. The cancelled schema change added it`),
		"the apply log names the constraint the retry removed")
	assert.Equal(t, 1, countLogMessagesContaining(logs, `Constraint users_name_not_null_check is still on public.users`),
		"the retry does not report the constraint as remaining a second time")
}

// The same cancel leaves the helper behind a reader, but another apply is
// created on the target before the retry runs. That apply was planned
// against the table with the helper on it, so the retry stops: it leaves the
// helper, records the release abandoned, and the apply log names the
// statement that drops it.
func TestLocalClientPostgresStopsRetryingAHelperDropOnceALaterApplyExists(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := cancelSetNotNullBehindAReader(t, "release_superseded")

	plan, err := rig.client.Plan(t.Context(), &ternv1.PlanRequest{Database: rig.database, Type: storage.DatabaseTypePostgres,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"logical": {Files: map[string]string{
			"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, name text NOT NULL);",
			"audit.sql": "CREATE TABLE audit (id bigint PRIMARY KEY);",
		}}}})
	require.NoError(t, err)
	require.NotEmpty(t, plan.Changes)
	later, err := rig.client.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: plan.PlanId, Environment: localClientTestEnvironment,
		DdlChanges: plan.Changes[0].TableChanges})
	require.NoError(t, err)
	require.True(t, later.Accepted, later.ErrorMessage)

	require.NoError(t, rig.reader.Rollback())
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry leaves the helper the later apply was planned against")
	release := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, release.Status)
	assert.Contains(t, release.LastError, later.ApplyId)

	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot stopped retrying the drop of constraint users_name_not_null_check on public.users because `+later.ApplyId+` was created on the same target`),
		"the apply log says why the retry stopped")
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Drop it with: ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`),
		"the cancel's release names the statement that drops the helper")
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Once `+later.ApplyId+` finishes, if its schema does not keep the constraint, drop it with: ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`),
		"the stopped retry sends the operator to the later apply before the drop")
}

// The same cancel leaves the helper behind a reader. Before the retry runs,
// someone drops it and adds a different rule under the same name. The retry
// was authorized to drop only the constraint the release recorded, so it
// leaves the replacement in place, says so in the apply log, and completes:
// the constraint the schema change added is gone.
func TestLocalClientPostgresRetryLeavesAConstraintReplacedUnderTheSameName(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := cancelSetNotNullBehindAReader(t, "release_replaced")

	require.NoError(t, rig.reader.Rollback())
	_, err := rig.targetDB.ExecContext(t.Context(), `
		ALTER TABLE public.users DROP CONSTRAINT `+releaseRetryHelper+`;
		ALTER TABLE public.users ADD CONSTRAINT `+releaseRetryHelper+` CHECK (name <> '') NOT VALID`)
	require.NoError(t, err)
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry leaves the replacement it was not authorized to drop")
	_, err = rig.targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, '')`)
	require.Error(t, err, "the replacement goes on checking writes")
	release := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseCompleted, release.Status)
	assert.Empty(t, release.Remaining)

	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Constraint users_name_not_null_check is still on public.users. No finished step of the cancelled schema change added it, so SchemaBot left it`),
		"the apply log says the retry left the replacement")
	assert.Zero(t, countLogMessagesContaining(logs, `Removed constraint users_name_not_null_check`),
		"the retry does not report removing the replacement")
}

// A cancel lands while the SET NOT NULL of an apply making users.name NOT
// NULL waits on a lock, after the helper's ADD and VALIDATE completed. The
// cancel path hands the release the apply's tasks newest first, so the
// helper's DROP comes before its ADD. The release reads them in plan order,
// so it drops the helper as the plan's own, and the column accepts NULL
// again, as it did before the apply.
//
// The apply runs to completion first, and the table is then put back as such
// a cancel leaves it, because a cancel cannot be timed to land between the
// helper's validation and the SET NOT NULL.
func TestLocalClientPostgresCancelAfterTheHelperValidatesDropsTheHelper(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig, steps := completeSetNotNull(t, "release_after_validate")
	for _, ddl := range []string{`ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL`, steps[0].Ddl, steps[1].Ddl} {
		_, err := rig.targetDB.ExecContext(t.Context(), ddl)
		require.NoError(t, err)
	}
	require.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper))

	tasks, err := rig.stor.Tasks().GetByApplyID(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 4)
	tasks[2].State = state.Task.Cancelled
	tasks[3].State = state.Task.Cancelled
	newestFirst := slices.Clone(tasks)
	slices.Reverse(newestFirst)
	require.NoError(t, rig.client.releaseCancelledArtifacts(t.Context(), rig.client.getEngine(), rig.apply, newestFirst))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the release drops the helper the plan added")
	_, err = rig.targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, NULL)`)
	require.NoError(t, err, "a NULL write lands again, as it did before the apply")
}

// An apply making users.name NOT NULL fails at the helper's validation while
// an open transaction reads the table. The failure's release cannot get the
// brief lock the drop needs, so the helper stays and goes on rejecting NULL
// writes. The release records what it left, as a cancel's does, and the apply
// log says SchemaBot retries the drop. Once the transaction ends, the
// operator's retry drops the helper and NULL writes land again.
func TestLocalClientPostgresRetriesTheHelperDropAFailedApplyLeft(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig, _ := completeSetNotNull(t, "failed_release_retry")
	stor, client, targetDB, apply := rig.stor, rig.client, rig.targetDB, rig.apply
	tasks, err := stor.Tasks().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 4)
	addHelper := tasks[0].DDL

	// The drive's copies of the steps as a failed validation leaves them: the
	// helper added, its validation failed, and the last two never run.
	_, err = targetDB.ExecContext(t.Context(), `ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL`)
	require.NoError(t, err)
	_, err = targetDB.ExecContext(t.Context(), addHelper)
	require.NoError(t, err)
	tasks[1].State = state.Task.Failed
	tasks[2].State = state.Task.Cancelled
	tasks[3].State = state.Task.Cancelled

	reader, err := targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.ExecContext(t.Context(), `SELECT count(*) FROM public.users`)
	require.NoError(t, err)

	client.releaseFailedApplyArtifacts(t.Context(), apply, tasks, tasks[1])

	assert.Equal(t, 1, checkConstraintCount(t, targetDB, releaseRetryHelper), "the helper stays while the reader holds the table")
	release := pendingRelease(t, stor, apply.ID)
	assert.Equal(t, "failed", release.Outcome)
	require.Len(t, release.Remaining, 1)
	assert.Equal(t, releaseRetryHelper, release.Remaining[0].Name)
	assert.Equal(t, "CHECK ((name IS NOT NULL)) NOT VALID", release.Remaining[0].Definition,
		"the release records the definition it left, so a retry drops only that constraint")
	logs, err := stor.ApplyLogs().GetByApply(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot retries dropping users_name_not_null_check on public.users until the drop succeeds, starting in 1m0s`),
		"the apply log says SchemaBot retries the drop")

	require.NoError(t, reader.Rollback())
	require.NoError(t, client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Zero(t, checkConstraintCount(t, targetDB, releaseRetryHelper), "the retry drops the helper once the reader ends")
	_, err = targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, NULL)`)
	require.NoError(t, err, "a NULL write lands again, as it did before the apply")
	assert.Equal(t, storage.ArtifactReleaseCompleted, onlyRelease(t, stor, apply.ID).Status)
	logs, err = stor.ApplyLogs().GetByApply(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Removed constraint users_name_not_null_check from public.users. The failed schema change added it`),
		"the apply log names the constraint the retry removed")
}

// An apply making users.name NOT NULL failed retryably at the helper's
// validation, and a retryable failure keeps the helper for the resume. The
// retry budget then ran out, and the operator's expiry settled the apply
// failed in storage without a drive: the validation is failed, the two steps
// after it are cancelled. The same transaction recorded the release the
// expiry owes. The reaper claims that row and runs it, which drops the helper,
// so NULL writes land again, as they would after a drive failed the apply.
func TestLocalClientPostgresReleasesTheHelperOfAnExpiredApply(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release")
	owed := owedRelease(t, rig)
	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the expiry itself does not touch the target")

	claimed, err := rig.stor.ArtifactReleases().ClaimOwed(t.Context(), rig.apply.ID, owed.ApplyOperationID, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed, "the reaper claims the row the expiry owes without waiting for its grace")
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), claimed))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the release drops the helper the expired apply left")
	_, err = rig.targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, NULL)`)
	require.NoError(t, err, "a NULL write lands again, as it did before the apply")
	assert.Equal(t, storage.ArtifactReleaseCompleted, onlyRelease(t, rig.stor, rig.apply.ID).Status)
	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`Removed constraint users_name_not_null_check from public.users. The failed schema change added it`),
		"the apply log names the constraint the release removed")
}

// The same expired apply, but the process that expired it stopped before it
// released anything, so no release ran in that process. The row the expiry
// recorded is all that is left of the release, and it is enough: once its grace
// passes, the artifact release retry pass claims it and runs the same release,
// which drops the helper.
func TestLocalClientPostgresReleasesTheHelperOfAnExpiredApplyAfterTheExpiringProcessStopped(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_crash")
	owed := owedRelease(t, rig)
	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "nothing ran after the expiry, so the helper is still on the table")
	assert.True(t, owed.NextAttemptAt.After(time.Now()), "the retry pass leaves the row alone for its grace, so the expiring process can run it first")

	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry pass drops the helper the stopped process never released")
	assert.Equal(t, storage.ArtifactReleaseCompleted, onlyRelease(t, rig.stor, rig.apply.ID).Status)
}

// The same expired apply, but an open transaction reads the table while the
// first release runs, so the drop cannot get the lock it needs and the helper
// stays. The release reached the table and named the helper, so it records
// the helper and counts the attempt, as every release does. The retry then
// drops the helper once the transaction ends.
func TestLocalClientPostgresRecordsTheHelperAnExpiredApplysReleaseCouldNotDrop(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_blocked")
	owed := owedRelease(t, rig)
	reader, err := rig.targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.ExecContext(t.Context(), `SELECT count(*) FROM public.users`)
	require.NoError(t, err)

	claimed, err := rig.stor.ArtifactReleases().ClaimOwed(t.Context(), rig.apply.ID, owed.ApplyOperationID, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), claimed))

	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the helper stays while the reader holds the table")
	release := pendingRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseOutcomeFailed, release.Outcome,
		"once inspected, the row is the failed apply's release, which every instance retries")
	assert.Equal(t, 1, release.Attempts, "the inspection counts as the first attempt, so the row is no longer owed")
	assert.False(t, release.AwaitsFirstInspection())
	require.Len(t, release.Remaining, 1)
	assert.Equal(t, releaseRetryHelper, release.Remaining[0].Name)
	assert.Equal(t, "public.users", release.Remaining[0].Table)
	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot retries dropping users_name_not_null_check on public.users until the drop succeeds, starting in 1m0s`),
		"the apply log says SchemaBot retries the drop")

	require.NoError(t, reader.Rollback())
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), rig.claim(t)))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry drops the helper once the reader ends")
	assert.Equal(t, storage.ArtifactReleaseCompleted, onlyRelease(t, rig.stor, rig.apply.ID).Status)
}

// The same expired apply, but another apply was created on the target after
// the settlement freed it. That apply was planned against the table with the
// helper on it, so the release leaves the helper, records itself abandoned,
// and the apply log says why.
func TestLocalClientPostgresLeavesTheHelperOfAnExpiredApplyALaterApplyWasPlannedAgainst(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_later")
	owed := owedRelease(t, rig)
	plan, err := rig.client.Plan(t.Context(), &ternv1.PlanRequest{Database: rig.database, Type: storage.DatabaseTypePostgres,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"logical": {Files: map[string]string{
			"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, name text NOT NULL);",
			"audit.sql": "CREATE TABLE audit (id bigint PRIMARY KEY);",
		}}}})
	require.NoError(t, err)
	require.NotEmpty(t, plan.Changes)
	later, err := rig.client.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: plan.PlanId, Environment: localClientTestEnvironment,
		DdlChanges: plan.Changes[0].TableChanges})
	require.NoError(t, err)
	require.True(t, later.Accepted, later.ErrorMessage)

	// The later apply is still active and holds the target. The release finds
	// it before asking for the hold, leaves the helper it was planned against,
	// and stops, rather than staying owed until that apply ends.
	claimed, err := rig.stor.ArtifactReleases().ClaimOwed(t.Context(), rig.apply.ID, owed.ApplyOperationID, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), claimed))

	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the release leaves what the later apply may expect")
	release := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, release.Status)
	assert.Contains(t, release.LastError, later.ApplyId)
	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`What the failed schema change left on the target was not reclaimed because `+later.ApplyId+` was created on the same target`),
		"the apply log names the later apply, whether or not it still holds the target")
	assert.Zero(t, countLogMessagesContaining(logs, `another schema change is running against the same target`),
		"the check before the hold names the later apply, so the log does not fall back to the hold's refusal")
}

// laterApplyAfterFirstCheckStorage serves laterApplyAfterFirstCheckApplies as
// the apply store.
type laterApplyAfterFirstCheckStorage struct {
	storage.Storage
	applies *laterApplyAfterFirstCheckApplies
}

func (s *laterApplyAfterFirstCheckStorage) Applies() storage.ApplyStore { return s.applies }

// laterApplyAfterFirstCheckApplies delegates to the real apply store. After
// the first check for a later apply, it runs afterFirstCheck once.
type laterApplyAfterFirstCheckApplies struct {
	storage.ApplyStore
	afterFirstCheck func(ctx context.Context)
}

func (s *laterApplyAfterFirstCheckApplies) GetNextOnDeployment(ctx context.Context, apply *storage.Apply, deployment string) (*storage.Apply, error) {
	next, err := s.ApplyStore.GetNextOnDeployment(ctx, apply, deployment)
	if hook := s.afterFirstCheck; hook != nil {
		s.afterFirstCheck = nil
		hook(ctx)
	}
	return next, err
}

// The same expired apply, with no later apply when the release first checks.
// A later apply is created on the same target after that check and ends before
// the release takes the hold, so the hold is free. The check under the hold
// finds the later apply, leaves the helper it was planned against, and names
// it in the apply log.
func TestLocalClientPostgresChecksForALaterApplyAgainUnderTheHold(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_later_under_hold")
	owed := owedRelease(t, rig)
	var laterID string
	applies := &laterApplyAfterFirstCheckApplies{ApplyStore: rig.stor.Applies(), afterFirstCheck: func(ctx context.Context) {
		expired, err := rig.stor.Applies().Get(ctx, rig.apply.ID)
		require.NoError(t, err)
		later := *expired
		later.ID = 0
		later.ApplyIdentifier = "apply-later-" + rig.database
		later.State = state.Apply.Completed
		_, err = rig.stor.Applies().Create(ctx, &later)
		require.NoError(t, err)
		laterID = later.ApplyIdentifier
	}}
	client, err := NewLocalClient(LocalConfig{Database: rig.database, Type: storage.DatabaseTypePostgres, TargetDSN: rig.targetDSN,
		SchemaOverrides: map[string]string{"logical": "public"}}, &laterApplyAfterFirstCheckStorage{Storage: rig.stor, applies: applies}, slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(client) })

	claimed, err := rig.stor.ArtifactReleases().ClaimOwed(t.Context(), rig.apply.ID, owed.ApplyOperationID, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.NoError(t, client.RetryArtifactRelease(t.Context(), claimed))

	require.NotEmpty(t, laterID, "the release checked for a later apply before the hold")
	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the release leaves what the later apply may expect")
	release := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, release.Status)
	assert.Contains(t, release.LastError, laterID)
	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`What the failed schema change left on the target was not reclaimed because `+laterID+` was created on the same target`))
}

// The same expired apply, released through a client bound to another
// database, as a shared storage database's fallback client would be. The
// release refuses the operation before it reads a task and returns an error,
// the helper stays, and the row stays owed so the client that owns the target
// runs it once this claim passes.
func TestLocalClientPostgresRefusesToReleaseAnExpiredApplyOutsideItsScope(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_scope")
	owed := owedRelease(t, rig)
	other, err := NewLocalClient(LocalConfig{Database: "another_database", Type: storage.DatabaseTypePostgres, TargetDSN: rig.targetDSN,
		SchemaOverrides: map[string]string{"logical": "public"}}, rig.stor, slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(other) })

	claimed, err := rig.stor.ArtifactReleases().ClaimOwed(t.Context(), rig.apply.ID, owed.ApplyOperationID, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	err = other.RetryArtifactRelease(t.Context(), claimed)

	require.ErrorContains(t, err, "outside this client's database scope")
	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the helper stays for the client that owns the target")
	stillOwed := onlyRelease(t, rig.stor, rig.apply.ID)
	assert.Equal(t, storage.ArtifactReleasePending, stillOwed.Status, "a refusal does not abandon the release")
	assert.True(t, stillOwed.AwaitsFirstInspection())
}

// The same expired apply, asked to release an operation its failed task does
// not belong to. The release reads only that operation's tasks, so it finds
// nothing failed and leaves the helper, which is the other operation's to
// release on its own deployment.
func TestLocalClientPostgresReleasesOnlyTheNamedOperationsTasks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := expireSetNotNullAtTheHelperValidation(t, "expired_release_other_operation")
	owed := owedRelease(t, rig)
	require.NotZero(t, owed.ApplyOperationID, "the failed task belongs to an operation")

	tasks, err := rig.client.releaseOperationTasks(t.Context(), rig.apply, owed.ApplyOperationID+1)
	require.NoError(t, err)
	assert.Empty(t, tasks, "no task belongs to another operation, so nothing of it is released")
	tasks, err = rig.client.releaseOperationTasks(t.Context(), rig.apply, owed.ApplyOperationID)
	require.NoError(t, err)
	assert.Len(t, tasks, 4, "the operation's own tasks are all read")
}

// owedRelease loads the one release the expiry recorded for the rig's apply
// and checks it is the owed row: pending, naming no constraint, not yet looked
// at, and not due before its grace has passed.
func owedRelease(t *testing.T, rig *releaseRetryRig) *storage.ArtifactRelease {
	t.Helper()
	release := pendingRelease(t, rig.stor, rig.apply.ID)
	require.True(t, release.AwaitsFirstInspection(), "the expiry records the release it owes, outcome %q, attempts %d", release.Outcome, release.Attempts)
	assert.Empty(t, release.Remaining)
	assert.Equal(t, storage.ArtifactReleaseOutcomeExpired, release.Outcome)
	return release
}

// expireSetNotNullAtTheHelperValidation puts a completed SET NOT NULL apply
// where an expiry finds it after a retryable failure at the helper's
// validation, and expires it through the storage the reaper uses: the helper is
// on the table, the first step is completed, the validation is failed
// retryably, the last two steps are pending, and the apply's retry budget is
// spent. The expiry settles the validation failed, cancels the last two steps,
// and records the release it owes in the same transaction.
func expireSetNotNullAtTheHelperValidation(t *testing.T, database string) *releaseRetryRig {
	t.Helper()
	rig, steps := completeSetNotNull(t, database)
	for _, ddl := range []string{`ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL`, steps[0].Ddl} {
		_, err := rig.targetDB.ExecContext(t.Context(), ddl)
		require.NoError(t, err)
	}
	require.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper))
	cleanupArtifactReleases(t, rig.storageDSN)

	tasks, err := rig.stor.Tasks().GetByApplyID(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 4)
	for i, unsettled := range []string{state.Task.Completed, state.Task.FailedRetryable, state.Task.Pending, state.Task.Pending} {
		tasks[i].State = unsettled
		require.NoError(t, rig.stor.Tasks().Update(t.Context(), tasks[i]))
	}
	db, err := sql.Open("block-mysql", rig.storageDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), "UPDATE applies SET state = ?, attempt = 1000 WHERE id = ?", state.Apply.FailedRetryable, rig.apply.ID)
	require.NoError(t, err)

	expired, err := rig.stor.Applies().ExpireRetryable(t.Context(), nil, 100)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(expired, func(e *storage.RetryableApplyExpiration) bool { return e.Apply.ID == rig.apply.ID }),
		"the expiry settles the rig's apply")
	return rig
}

// releaseRetryRig is a cancelled SET NOT NULL whose release left the helper
// behind an open reader.
type releaseRetryRig struct {
	database   string
	targetDSN  string
	storageDSN string
	stor       storage.Storage
	client     *LocalClient
	targetDB   *sql.DB
	reader     *sql.Tx
	apply      *storage.Apply
}

// cancelSetNotNullBehindAReader runs an apply making users.name NOT NULL,
// puts the helper its first step adds back on the table as a cancel between
// the first and last steps leaves it, opens a transaction reading the table,
// and runs the cancel's release. It checks the release left the helper and
// recorded a pending release naming it.
//
// The apply runs to completion first because a cancel cannot be timed to land
// between the helper's step and its drop: the steps that follow need no lock
// a reader would hold them on before the SET NOT NULL itself.
func cancelSetNotNullBehindAReader(t *testing.T, database string) *releaseRetryRig {
	t.Helper()
	rig, steps := completeSetNotNull(t, database)
	stor, client, targetDB, apply := rig.stor, rig.client, rig.targetDB, rig.apply
	addHelper := steps[0].Ddl

	_, err := targetDB.ExecContext(t.Context(), `ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL`)
	require.NoError(t, err)
	_, err = targetDB.ExecContext(t.Context(), addHelper)
	require.NoError(t, err)
	require.Equal(t, 1, checkConstraintCount(t, targetDB, releaseRetryHelper))

	reader, err := targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.ExecContext(t.Context(), `SELECT count(*) FROM public.users`)
	require.NoError(t, err)

	// The drop waits for the reader until the engine's statement limit, which
	// bounds the release, and then gives up.
	tasks, err := stor.Tasks().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	err = client.releaseCancelledArtifacts(t.Context(), client.getEngine(), apply, tasks)
	require.Error(t, err, "the reader keeps the release from dropping the helper")

	assert.Equal(t, 1, checkConstraintCount(t, targetDB, releaseRetryHelper), "the helper stays while the reader holds the table")
	release := pendingRelease(t, stor, apply.ID)
	assert.Equal(t, "cancelled", release.Outcome)
	assert.Equal(t, 1, release.Attempts)
	require.Len(t, release.Remaining, 1)
	assert.Equal(t, releaseRetryHelper, release.Remaining[0].Name)
	assert.Equal(t, "public.users", release.Remaining[0].Table)
	assert.Equal(t, `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`, release.Remaining[0].Removal)
	assert.Equal(t, "CHECK ((name IS NOT NULL)) NOT VALID", release.Remaining[0].Definition,
		"the release records the definition it left, so a retry drops only that constraint")

	logs, err := stor.ApplyLogs().GetByApply(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot retries dropping users_name_not_null_check on public.users until the drop succeeds, starting in 1m0s`),
		"the apply log says SchemaBot retries the drop")

	rig.reader = reader
	return rig
}

// completeSetNotNull runs an apply making users.name NOT NULL to completion
// and returns a rig with no reader, along with the plan's steps: the helper's
// ADD, its VALIDATE, the SET NOT NULL, and the helper's DROP.
func completeSetNotNull(t *testing.T, database string) (*releaseRetryRig, []*ternv1.TableChange) {
	t.Helper()
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	cleanupArtifactReleases(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	_, err := targetDB.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY, name text);
		INSERT INTO public.users VALUES (1, 'ada'), (2, 'grace')`)
	require.NoError(t, err)

	stor := createStorage(t, storageDSN)
	t.Cleanup(func() { utils.CloseAndLog(stor) })
	client, err := NewLocalClient(LocalConfig{Database: database, Type: storage.DatabaseTypePostgres, TargetDSN: targetDSN,
		SchemaOverrides: map[string]string{"logical": "public"}}, stor, slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(client) })

	plan, err := client.Plan(t.Context(), &ternv1.PlanRequest{Database: database, Type: storage.DatabaseTypePostgres,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"logical": {Files: map[string]string{
			"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, name text NOT NULL);",
		}}}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 4, "helper, validate, SET NOT NULL, drop helper")
	require.Contains(t, plan.Changes[0].TableChanges[0].Ddl, `ADD CONSTRAINT "`+releaseRetryHelper+`"`)

	result, err := client.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: plan.PlanId, Environment: localClientTestEnvironment,
		DdlChanges: plan.Changes[0].TableChanges})
	require.NoError(t, err)
	require.True(t, result.Accepted, result.ErrorMessage)
	startTestOperator(t, stor, client, result.ApplyId)
	apply := waitForTerminalApply(t, stor, result.ApplyId)
	require.True(t, state.IsState(apply.State, state.Apply.Completed), "apply settled %s: %s", apply.State, apply.ErrorMessage)
	return &releaseRetryRig{database: database, targetDSN: targetDSN, storageDSN: storageDSN, stor: stor, client: client, targetDB: targetDB, apply: apply},
		plan.Changes[0].TableChanges
}

// onlyRelease loads the one artifact release the apply recorded.
func onlyRelease(t *testing.T, stor storage.Storage, applyID int64) *storage.ArtifactRelease {
	t.Helper()
	releases, err := stor.ArtifactReleases().ListByApply(t.Context(), applyID)
	require.NoError(t, err)
	require.Len(t, releases, 1, "the apply has no operations, so it records one release")
	return releases[0]
}

// pendingRelease loads the apply's artifact release and checks it is pending.
func pendingRelease(t *testing.T, stor storage.Storage, applyID int64) *storage.ArtifactRelease {
	t.Helper()
	release := onlyRelease(t, stor, applyID)
	require.Equal(t, storage.ArtifactReleasePending, release.Status)
	return release
}

// claim makes the rig's pending release due now, rather than after its first
// retry delay, and claims it as the operator's retry pass does.
func (rig *releaseRetryRig) claim(t *testing.T) *storage.ArtifactRelease {
	t.Helper()
	db, err := sql.Open("block-mysql", rig.storageDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(),
		"UPDATE artifact_releases SET next_attempt_at = NOW() - INTERVAL 1 SECOND WHERE apply_id = ? AND status = ?",
		rig.apply.ID, string(storage.ArtifactReleasePending))
	require.NoError(t, err)
	claimed, err := rig.stor.ArtifactReleases().ClaimNext(t.Context(), time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed, "the pending release is due")
	require.Equal(t, rig.apply.ID, claimed.ApplyID)
	return claimed
}

// cleanupArtifactReleases removes every recorded release, so a claim takes the
// one this test's cancel recorded rather than one an earlier test left due.
func cleanupArtifactReleases(t *testing.T, dsn string) {
	t.Helper()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), "DELETE FROM artifact_releases")
	require.NoError(t, err)
}
