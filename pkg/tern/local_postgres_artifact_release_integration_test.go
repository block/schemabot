//go:build integration

package tern

import (
	"database/sql"
	"log/slog"
	"testing"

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
// the record completes.
func TestLocalClientPostgresRetriesTheHelperDropALockHolderBlocked(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	rig := cancelSetNotNullBehindAReader(t, "release_retry")

	require.NoError(t, rig.reader.Rollback())
	pending := pendingRelease(t, rig.stor, rig.apply.ID)
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), pending))

	assert.Zero(t, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry drops the helper once the reader ends")
	_, err := rig.targetDB.ExecContext(t.Context(), `INSERT INTO public.users VALUES (3, NULL)`)
	require.NoError(t, err, "a NULL write lands again, as it did before the apply")

	release, err := rig.stor.ArtifactReleases().Get(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	require.NotNil(t, release)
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
	pending := pendingRelease(t, rig.stor, rig.apply.ID)
	require.NoError(t, rig.client.RetryArtifactRelease(t.Context(), pending))

	assert.Equal(t, 1, checkConstraintCount(t, rig.targetDB, releaseRetryHelper), "the retry leaves the helper the later apply was planned against")
	release, err := rig.stor.ArtifactReleases().Get(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	require.NotNil(t, release)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, release.Status)
	assert.Contains(t, release.LastError, later.ApplyId)

	logs, err := rig.stor.ApplyLogs().GetByApply(t.Context(), rig.apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot stopped retrying the drop of constraint users_name_not_null_check on public.users because `+later.ApplyId+` was created on the same target`),
		"the apply log says why the retry stopped")
	assert.Equal(t, 2, countLogMessagesContaining(logs,
		`Drop it with: ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`),
		"the cancel's release and the stopped retry each name the statement that drops the helper")
}

// releaseRetryRig is a cancelled SET NOT NULL whose release left the helper
// behind an open reader.
type releaseRetryRig struct {
	database string
	stor     storage.Storage
	client   *LocalClient
	targetDB *sql.DB
	reader   *sql.Tx
	apply    *storage.Apply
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
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartPostgres(t, database)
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
	addHelper := plan.Changes[0].TableChanges[0].Ddl
	require.Contains(t, addHelper, `ADD CONSTRAINT "`+releaseRetryHelper+`"`)

	result, err := client.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: plan.PlanId, Environment: localClientTestEnvironment,
		DdlChanges: plan.Changes[0].TableChanges})
	require.NoError(t, err)
	require.True(t, result.Accepted, result.ErrorMessage)
	startTestOperator(t, stor, client, result.ApplyId)
	apply := waitForTerminalApply(t, stor, result.ApplyId)
	require.True(t, state.IsState(apply.State, state.Apply.Completed), "apply settled %s: %s", apply.State, apply.ErrorMessage)

	_, err = targetDB.ExecContext(t.Context(), `ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL`)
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

	logs, err := stor.ApplyLogs().GetByApply(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs,
		`SchemaBot retries dropping users_name_not_null_check on public.users until the drop succeeds, starting in 1m0s`),
		"the apply log says SchemaBot retries the drop")

	return &releaseRetryRig{database: database, stor: stor, client: client, targetDB: targetDB, reader: reader, apply: apply}
}

// pendingRelease loads the apply's artifact release and checks it is pending.
func pendingRelease(t *testing.T, stor storage.Storage, applyID int64) *storage.ArtifactRelease {
	t.Helper()
	release, err := stor.ArtifactReleases().Get(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, release, "the release recorded what it left")
	require.Equal(t, storage.ArtifactReleasePending, release.Status)
	return release
}
