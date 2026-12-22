//go:build integration

package tern

import (
	"log/slog"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// A pull request turns on row security for h_plain with a "read all" policy,
// and SchemaBot applies it. A second pull request reverts the first, so the
// file is the bare table again. The plan for the revert blocks the table in
// the environment the policy was applied to, rather than reported as no changes
// while the policy stays. Another environment, where SchemaBot never applied
// it, still plans the file as the table definition alone.
func TestLocalClientPostgresPlanRefusesARevertOfAppliedRowSecurity(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const database = "removed_row_security"
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	_, err := targetDB.ExecContext(t.Context(), `CREATE TABLE public.h_plain (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	stor := createStorage(t, storageDSN)
	defer utils.CloseAndLog(stor)
	client, err := NewLocalClient(LocalConfig{
		Database:  database,
		Type:      storage.DatabaseTypePostgres,
		TargetDSN: targetDSN,
	}, stor, slog.Default())
	require.NoError(t, err)
	defer utils.CloseAndLog(client)

	planFile := func(environment, file string) (*ternv1.PlanResponse, error) {
		return client.Plan(t.Context(), &ternv1.PlanRequest{
			Database:    database,
			Type:        storage.DatabaseTypePostgres,
			Environment: environment,
			SchemaFiles: map[string]*ternv1.SchemaFiles{"public": {Files: map[string]string{"h_plain.sql": file}}},
		})
	}

	enable, err := planFile(localClientTestEnvironment, `CREATE TABLE h_plain (id bigint PRIMARY KEY);
ALTER TABLE h_plain ENABLE ROW LEVEL SECURITY;
CREATE POLICY "read all" ON h_plain FOR SELECT USING (true);`)
	require.NoError(t, err)
	require.Len(t, enable.Changes, 1)
	applyResponse, err := client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:      enable.PlanId,
		Environment: localClientTestEnvironment,
		DdlChanges:  enable.Changes[0].TableChanges,
		Options:     map[string]string{"allow_unsafe": "true"},
	})
	require.NoError(t, err)
	require.True(t, applyResponse.Accepted, applyResponse.ErrorMessage)
	driveQueuedApply(t, stor, client, applyResponse.ApplyId)
	apply, err := stor.Applies().GetByApplyIdentifier(t.Context(), applyResponse.ApplyId)
	require.NoError(t, err)
	require.NotNil(t, apply)
	require.Equal(t, state.Apply.Completed, apply.State, apply.ErrorMessage)

	revert, err := planFile(localClientTestEnvironment, `CREATE TABLE h_plain (id bigint PRIMARY KEY);`)
	require.NoError(t, err)
	var blocked []*ternv1.TableChange
	for _, change := range revert.GetChanges() {
		for _, tc := range change.GetTableChanges() {
			if tc.GetExecutionMode() == engine.ExecutionModeBlocked {
				blocked = append(blocked, tc)
			}
		}
	}
	require.Len(t, blocked, 1, "a revert of applied row security never plans as no changes")
	assert.Equal(t, "h_plain", blocked[0].GetTableName())
	assert.Contains(t, blocked[0].GetModeReason(), `add the statement `+"`"+`ALTER TABLE "h_plain" DISABLE ROW LEVEL SECURITY;`+"`"+` to turn off row level security and drop policy "read all" on table "h_plain"`)

	other, err := planFile("production", `CREATE TABLE h_plain (id bigint PRIMARY KEY);`)
	require.NoError(t, err)
	assert.Empty(t, other.Changes, "an environment SchemaBot never applied the row security to leaves it alone")
}
