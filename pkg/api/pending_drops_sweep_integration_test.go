//go:build integration

package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// In bundled mode the server is both control plane and data plane. One sweep
// pass indexes what an apply quarantined, drops the copy past its retention
// and marks its row dropped, and keeps the fresh copy. Once someone removes
// the fresh copy on the server by hand, the next pass marks its row missing.
func TestPendingDropsSweepInBundledMode(t *testing.T) {
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	stor := mysqlstore.New(openStorageDB(t, newStorageDatabaseWithSchema(t).DSN))
	target := newStorageDatabase(t)
	targetDB := openStorageDB(t, target.DSN)

	applyIdentifier := "apply-sweep-" + target.Name
	_, err := stor.Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: applyIdentifier,
		Database:        target.Name,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     7,
		Environment:     "staging",
		Deployment:      target.Name,
		Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
		State:           state.Apply.Completed,
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{}),
	})
	require.NoError(t, err)
	apply, err := stor.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, apply)

	quarantine := func(table string, at time.Time) pendingdrops.QuarantinedTable {
		t.Helper()
		_, err := targetDB.ExecContext(ctx, fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY)", target.Name, table))
		require.NoError(t, err)
		moved, err := pendingdrops.Destinations([]pendingdrops.TableMove{{SchemaName: target.Name, TableName: table}}, at)
		require.NoError(t, err)
		moved, err = pendingdrops.RecordQuarantines(ctx, targetDB, logger, applyIdentifier, pendingdrops.ReasonDrop, moved, at)
		require.NoError(t, err)
		require.NoError(t, pendingdrops.MoveTablesTo(ctx, targetDB, logger, moved))
		require.NotEmpty(t, moved[0].DropID)
		// The quarantine is shared by every test on the server, so the
		// copy goes with the test even when an assertion stops it early.
		t.Cleanup(func() {
			_, err := targetDB.ExecContext(context.WithoutCancel(t.Context()), fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", pendingdrops.Database, moved[0].QuarantineTable))
			assert.NoError(t, err, "drop the test's quarantined copy")
		})
		return moved[0]
	}
	expired := quarantine("refunds", time.Now().Add(-48*time.Hour))
	fresh := quarantine("refund_notes", time.Now().Add(-time.Hour))

	svc := New(stor, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			target.Name: {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {DSN: target.DSN}},
			},
		},
		PendingDrops: PendingDropsConfig{Enabled: &pendingDropsEnabled, Retention: "24h"},
	}, nil, logger)

	svc.runPendingDropsSweepPass(ctx)

	assertQuarantineHolds := func(table string, want bool) {
		t.Helper()
		var count int
		require.NoError(t, targetDB.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
			pendingdrops.Database, table).Scan(&count))
		assert.Equal(t, want, count == 1, "quarantine holds %s", table)
	}
	assertQuarantineHolds(expired.QuarantineTable, false)
	assertQuarantineHolds(fresh.QuarantineTable, true)

	row, err := stor.PendingDrops().Get(ctx, expired.DropID)
	require.NoError(t, err)
	require.NotNil(t, row, "the expired copy was indexed before it was dropped")
	assert.Equal(t, storage.PendingDropDropped, row.State)

	row, err = stor.PendingDrops().Get(ctx, fresh.DropID)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.PendingDropQuarantined, row.State)
	assert.Equal(t, apply.ID, row.ApplyID)
	assert.Equal(t, target.Name, row.Database)
	assert.Equal(t, "staging", row.Environment)
	assert.Equal(t, target.Name, row.Target)
	assert.Equal(t, fresh.QuarantineTable, row.QuarantineTable)
	assert.Equal(t, "refund_notes", row.SourceTable)
	assert.Equal(t, pendingdrops.ReasonDrop, row.Reason)

	_, err = targetDB.ExecContext(ctx, fmt.Sprintf("DROP TABLE `%s`.`%s`", pendingdrops.Database, fresh.QuarantineTable))
	require.NoError(t, err)
	svc.runPendingDropsSweepPass(ctx)

	row, err = stor.PendingDrops().Get(ctx, fresh.DropID)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.PendingDropMissing, row.State)
}
