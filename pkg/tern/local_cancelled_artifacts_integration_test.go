//go:build integration

package tern

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	spiritutils "github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// newSpiritControlClient builds a local client that drives the real Spirit
// engine, so a cancel exercises the artifact release the engine actually
// implements rather than a stub's.
func newSpiritControlClient(t *testing.T, dsn string, stor storage.Storage) *LocalClient {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	client, err := NewLocalClient(LocalConfig{
		Database:  "testdb",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: dsn,
		Metadata:  map[string]string{"pending_drops": "true"},
	}, stor, logger)
	require.NoError(t, err)
	t.Cleanup(func() { spiritutils.CloseAndLog(client) })
	return client
}

// seedAbandonedCopy stands in for what a schema change left on the target when
// it stopped partway through copying rows.
func seedAbandonedCopy(t *testing.T, dsn, table string, rows int) {
	t.Helper()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err, "open target to seed the abandoned copy")
	defer spiritutils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))

	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		cleanupDB, err := sql.Open("block-mysql", dsn)
		if err != nil {
			return
		}
		defer spiritutils.CloseAndLog(cleanupDB)
		for _, name := range []string{spiritutils.NewTableName(table), spiritutils.CheckpointTableName(table)} {
			_, _ = cleanupDB.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS `"+name+"`")
		}
	})

	for _, name := range []string{spiritutils.NewTableName(table), spiritutils.CheckpointTableName(table)} {
		_, err := db.ExecContext(t.Context(),
			fmt.Sprintf("CREATE TABLE `%s` (id INT PRIMARY KEY AUTO_INCREMENT)", name))
		require.NoError(t, err, "create abandoned artifact %s", name)
	}
	for range rows {
		_, err := db.ExecContext(t.Context(),
			fmt.Sprintf("INSERT INTO `%s` VALUES ()", spiritutils.NewTableName(table)))
		require.NoError(t, err, "seed the abandoned copy")
	}
}

// targetTableExists reports whether a table is present in the target schema.
func targetTableExists(t *testing.T, dsn, table string) bool {
	t.Helper()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer spiritutils.CloseAndLog(db)

	var count int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
		table).Scan(&count))
	return count > 0
}

// stopApplyAndTasks puts the apply and its tasks in the state a schema change
// reaches when an operator stops it: no runner is left holding the copy, and
// nothing on the target is being written any more.
func stopApplyAndTasks(t *testing.T, stor storage.Storage, apply *storage.Apply) {
	t.Helper()
	ctx := t.Context()

	tasks, err := stor.Tasks().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	require.NotEmpty(t, tasks, "the dispatched apply must carry its task")
	for _, task := range tasks {
		task.State = state.Task.Stopped
		require.NoError(t, stor.Tasks().Update(ctx, task))
	}

	stored, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	stored.State = state.Apply.Stopped
	require.NoError(t, stor.Applies().Update(ctx, stored))
}

// startContendingApply puts a second, running apply on the same target as the
// given one. Storage refuses to create a second active apply for a target, so
// the running state is written directly: this stands in for the apply that wins
// the race the drive re-checks under the target lock, without which a cancel
// could reclaim a copy that is still being written.
func startContendingApply(t *testing.T, stor storage.Storage, dsn string, target *storage.Apply) *storage.Apply {
	t.Helper()
	ctx := t.Context()

	now := time.Now()
	contender := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply-contending-%d", now.UnixNano()),
		Database:        target.Database,
		DatabaseType:    target.DatabaseType,
		Deployment:      target.Deployment,
		Environment:     target.Environment,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Completed,
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{}),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	id, err := stor.Applies().Create(ctx, contender)
	require.NoError(t, err)
	contender.ID = id

	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer spiritutils.CloseAndLog(db)
	require.NoError(t, db.PingContext(ctx))
	_, err = db.ExecContext(ctx, "UPDATE applies SET state = ? WHERE id = ?", state.Apply.Running, id)
	require.NoError(t, err, "start the contending apply on the target")

	contender.State = state.Apply.Running
	return contender
}

// driveCancelForStoppedApply claims the stopped apply the way an operator
// driver does and consumes its pending cancel request.
func driveCancelForStoppedApply(t *testing.T, stor storage.Storage, client *LocalClient, applyID int64) {
	t.Helper()
	ctx := t.Context()

	claimed, err := stor.Applies().ClaimApplyByID(ctx, applyID, "test-operator-"+t.Name())
	require.NoError(t, err)
	require.NotNil(t, claimed, "a stopped apply with a pending cancel must be claimable")

	driveCtx := storage.WithApplyLease(ctx, claimed.Lease())
	handled, err := client.processPendingCancelControlRequest(driveCtx, claimed)
	require.NoError(t, err)
	require.True(t, handled, "the drive must consume the pending cancel")
}

// Cancelling a schema change that stopped partway through its row copy reclaims
// what it left on the target. No runner is alive to ask by then, so the release
// works from the target and the apply's tables alone. The copy holds only rows
// the original table still has, so it is dropped outright along with the
// checkpoint describing it.
func TestLocalClient_CancelReclaimsStoppedApplyArtifacts(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn)
	defer spiritutils.CloseAndLog(stor)
	client := newSpiritControlClient(t, dsn, stor)

	apply := dispatchQueuedApply(t, stor, client, []storage.TableChange{{
		Namespace: "testdb",
		Table:     "abandoned_users",
		DDL:       "ALTER TABLE `abandoned_users` ADD COLUMN abandoned_note VARCHAR(255)",
		Operation: "alter",
	}})
	stopApplyAndTasks(t, stor, apply)
	seedAbandonedCopy(t, dsn, "abandoned_users", 6)

	cancelResp, err := client.Cancel(ctx, &ternv1.CancelRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: localClientTestEnvironment,
	})
	require.NoError(t, err)
	require.True(t, cancelResp.Accepted)

	driveCancelForStoppedApply(t, stor, client, apply.ID)

	settled, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, state.Apply.Cancelled, settled.State)

	assert.False(t, targetTableExists(t, dsn, spiritutils.NewTableName("abandoned_users")),
		"the abandoned copy must be dropped")
	assert.False(t, targetTableExists(t, dsn, spiritutils.CheckpointTableName("abandoned_users")),
		"the checkpoint describing the copy must be dropped")

	logs, err := stor.ApplyLogs().GetByApply(ctx, apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs, "left by the cancelled schema change: testdb."+spiritutils.NewTableName("abandoned_users")),
		"the schema change's log must name the copy it dropped")
}

// A cancel cannot tell an abandoned copy from one another apply is actively
// writing: both are named after the same target table. When a live apply owns
// the target, the cancel still completes — an undeliverable cancel wedges the
// pull request, while leftover artifacts are inert — but it leaves the copy
// alone rather than destroying the running apply's work.
func TestLocalClient_CancelLeavesArtifactsWhileAnotherApplyOwnsTheTarget(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn)
	defer spiritutils.CloseAndLog(stor)
	client := newSpiritControlClient(t, dsn, stor)

	apply := dispatchQueuedApply(t, stor, client, []storage.TableChange{{
		Namespace: "testdb",
		Table:     "contested_users",
		DDL:       "ALTER TABLE `contested_users` ADD COLUMN contested_note VARCHAR(255)",
		Operation: "alter",
	}})
	stopApplyAndTasks(t, stor, apply)
	seedAbandonedCopy(t, dsn, "contested_users", 4)

	// A second apply owns the same target while the first is stopped.
	startContendingApply(t, stor, dsn, apply)

	cancelResp, err := client.Cancel(ctx, &ternv1.CancelRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: localClientTestEnvironment,
	})
	require.NoError(t, err)
	require.True(t, cancelResp.Accepted)

	driveCancelForStoppedApply(t, stor, client, apply.ID)

	settled, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, state.Apply.Cancelled, settled.State,
		"a refused release must never block the cancel")

	assert.True(t, targetTableExists(t, dsn, spiritutils.NewTableName("contested_users")),
		"the copy the live apply may own must be left alone")
	assert.True(t, targetTableExists(t, dsn, spiritutils.CheckpointTableName("contested_users")),
		"a refused release must drop nothing")

	logs, err := stor.ApplyLogs().GetByApply(ctx, apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs, "another schema change is running against the same target"),
		"the operator must find why the copy outlived the cancel")
}

// seedTargetTables creates tables on the target and removes them afterwards, so
// a test can stand up residue left by work SchemaBot did not start.
func seedTargetTables(t *testing.T, dsn string, names ...string) {
	t.Helper()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err, "open target to seed tables")
	defer spiritutils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))

	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		cleanupDB, err := sql.Open("block-mysql", dsn)
		if err != nil {
			return
		}
		defer spiritutils.CloseAndLog(cleanupDB)
		for _, name := range names {
			_, _ = cleanupDB.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS `"+name+"`")
		}
	})

	for _, name := range names {
		_, err := db.ExecContext(t.Context(),
			fmt.Sprintf("CREATE TABLE `%s` (id INT PRIMARY KEY AUTO_INCREMENT)", name))
		require.NoError(t, err, "create %s", name)
	}
}

// The apply-target lock excludes SchemaBot's own applies and nothing else. A
// schema change run against the same schema from outside SchemaBot holds no
// apply for the re-check to find, so the artifacts every change in the schema
// shares cannot be attributed to the cancelled one, and one of them is the gate
// a deferred cutover waits on. The cancel reclaims what its own tables account
// for and reports the shared pair as left behind, rather than releasing a
// cutover nobody asked to release.
func TestLocalClient_CancelRetainsSharedArtifactsWhileTheSchemaIsBusy(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn)
	defer spiritutils.CloseAndLog(stor)
	client := newSpiritControlClient(t, dsn, stor)

	apply := dispatchQueuedApply(t, stor, client, []storage.TableChange{{
		Namespace: "testdb",
		Table:     "stranded_users",
		DDL:       "ALTER TABLE `stranded_users` ADD COLUMN stranded_note VARCHAR(255)",
		Operation: "alter",
	}})
	stopApplyAndTasks(t, stor, apply)
	seedAbandonedCopy(t, dsn, "stranded_users", 3)

	// The shared checkpoint and the deferred cutover sentinel, plus the residue
	// of a schema change SchemaBot never started. The engine owns these names;
	// they are spelled out here because a test in this package is a second
	// reader of the same target, not a caller of the engine's derivations.
	const sharedCheckpoint = "_spirit_checkpoint"
	const cutoverSentinel = "_spirit_sentinel"
	outsiderCopy := spiritutils.NewTableName("outsider_users")
	seedTargetTables(t, dsn, sharedCheckpoint, cutoverSentinel, outsiderCopy)

	cancelResp, err := client.Cancel(ctx, &ternv1.CancelRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: localClientTestEnvironment,
	})
	require.NoError(t, err)
	require.True(t, cancelResp.Accepted)

	driveCancelForStoppedApply(t, stor, client, apply.ID)

	settled, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, state.Apply.Cancelled, settled.State,
		"retaining a shared artifact must never block the cancel")

	assert.False(t, targetTableExists(t, dsn, spiritutils.NewTableName("stranded_users")),
		"the cancelled schema change's own copy is still reclaimed")

	for _, survivor := range []string{sharedCheckpoint, cutoverSentinel, outsiderCopy} {
		assert.True(t, targetTableExists(t, dsn, survivor),
			"%s may belong to the schema change SchemaBot did not start", survivor)
	}

	logs, err := stor.ApplyLogs().GetByApply(ctx, apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs, "testdb."+cutoverSentinel),
		"an operator reclaiming the shared tables by hand must find them named")
	assert.Equal(t, 1, countLogMessagesContaining(logs, "left by the cancelled schema change: testdb."+spiritutils.NewTableName("stranded_users")),
		"the log must name the copy that was dropped")
}

// pinTargetTable makes dropping a target table fail, by pointing a foreign key
// at it from a table outside the release, so a test can stop a release after it
// has already dropped the copy.
func pinTargetTable(t *testing.T, dsn, table string) {
	t.Helper()
	const holder = "artifact_pin"
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer spiritutils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	_, err = db.ExecContext(t.Context(), fmt.Sprintf(
		"CREATE TABLE `%s` (id INT PRIMARY KEY, FOREIGN KEY (id) REFERENCES `%s` (id))", holder, table))
	require.NoError(t, err, "pin %s", table)

	// Registered after the pinned table's own cleanup, so it runs first and the
	// pinned table can be dropped behind it.
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		cleanupDB, err := sql.Open("block-mysql", dsn)
		if !assert.NoError(t, err, "open target to unpin %s", table) {
			return
		}
		defer spiritutils.CloseAndLog(cleanupDB)
		_, err = cleanupDB.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS `"+holder+"`")
		assert.NoError(t, err, "unpin %s", table)
	})
}

// A release that drops the copy and then fails to drop the checkpoint has not
// left the copy in place. The schema change's log names the copy it dropped and
// says the release stopped part-way, rather than telling an operator to look
// for the copy where it no longer is. The cancel still completes.
func TestLocalClient_CancelReportsAReleaseThatStoppedPartWay(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn)
	defer spiritutils.CloseAndLog(stor)
	client := newSpiritControlClient(t, dsn, stor)

	const table = "partial_users"
	apply := dispatchQueuedApply(t, stor, client, []storage.TableChange{{
		Namespace: "testdb",
		Table:     table,
		DDL:       "ALTER TABLE `partial_users` ADD COLUMN partial_note VARCHAR(255)",
		Operation: "alter",
	}})
	stopApplyAndTasks(t, stor, apply)
	seedAbandonedCopy(t, dsn, table, 4)
	pinTargetTable(t, dsn, spiritutils.CheckpointTableName(table))

	cancelResp, err := client.Cancel(ctx, &ternv1.CancelRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: localClientTestEnvironment,
	})
	require.NoError(t, err)
	require.True(t, cancelResp.Accepted)

	driveCancelForStoppedApply(t, stor, client, apply.ID)

	settled, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, state.Apply.Cancelled, settled.State, "a failed release must not abandon the cancel")

	assert.False(t, targetTableExists(t, dsn, spiritutils.NewTableName(table)),
		"the copy must have been dropped before the failure")
	assert.True(t, targetTableExists(t, dsn, spiritutils.CheckpointTableName(table)),
		"the pinned checkpoint must still be on the target")

	logs, err := stor.ApplyLogs().GetByApply(ctx, apply.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, countLogMessagesContaining(logs, "left by the cancelled schema change: testdb."+spiritutils.NewTableName(table)),
		"the schema change's log must name the copy it dropped")
	assert.Equal(t, 1, countLogMessagesContaining(logs, "stopped in testdb because the release failed"),
		"the schema change's log must say where the release stopped")
	assert.Zero(t, countLogMessagesContaining(logs, "was not reclaimed because"),
		"the copy was dropped, so the log must not say it was left in place")
}
