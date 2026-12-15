//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

func postgresSettleRequest(table string, mode SettleMode) SettleRequest {
	return SettleRequest{
		Database:     "app",
		Environment:  "staging",
		SourceSchema: "public",
		SourceTable:  table,
		DropID:       engine.PendingDropID("apply-1", "public", table),
		Mode:         mode,
		Record:       true,
	}
}

// recordPostgresMoveIntent writes the quarantine log intent of a move of
// public.<table> that has not run, leaving the table in place.
func recordPostgresMoveIntent(t *testing.T, db *sql.DB, table string, at time.Time) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{"public", table}.Sanitize()+" (id bigserial PRIMARY KEY)")
	require.NoError(t, err)
	schema := QuarantineSchemaName("public", table, at, 0)
	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-1", QuarantinedTable{
		SchemaName: "public", TableName: table, QuarantineSchema: schema, QuarantineTable: table,
		DropID: engine.PendingDropID("apply-1", "public", table),
	}, at))
	return schema
}

func postgresRecordRecorded(t *testing.T, db *sql.DB, schema string) bool {
	t.Helper()
	var recorded bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT recorded FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", schema).Scan(&recorded))
	return recorded
}

// A PostgreSQL target settles each state of a DROP of public.<table> to what
// a MySQL target settles the same state to. A move that landed is recorded,
// so only the control plane expires its copy. A move that has not run is
// fenced in final mode and left to the apply's replay in resume mode. A move
// whose copy and source are both gone is reported missing.
func TestSettlePostgresConcludesWhatMySQLConcludes(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_settle")
	now := time.Now().UTC()

	t.Run("landed", func(t *testing.T) {
		schema := quarantinePostgresTable(t, db, "landed", now)
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("landed", SettleFinal))
		require.NoError(t, err)
		assert.Equal(t, SettleMoved, result.Outcome)
		assert.Equal(t, schema, result.Copy.Schema)
		assert.Equal(t, "landed", result.Copy.Table)
		assert.Equal(t, "apply-1", result.Copy.ApplyIdentifier)
		assert.False(t, result.Fenced)
		assert.True(t, postgresRecordRecorded(t, db, schema))
		assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, schema))
	})

	t.Run("intent only, resume", func(t *testing.T) {
		schema := recordPostgresMoveIntent(t, db, "resumed", now)
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("resumed", SettleResume))
		require.NoError(t, err)
		assert.Equal(t, SettleNeverMoved, result.Outcome)
		assert.False(t, result.Fenced)
		assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, schema), "the replay still owns a move a resume finds unrun")
	})

	t.Run("intent only, final", func(t *testing.T) {
		schema := recordPostgresMoveIntent(t, db, "fenced", now)
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("fenced", SettleFinal))
		require.NoError(t, err)
		assert.Equal(t, SettleNeverMoved, result.Outcome)
		assert.True(t, result.Fenced)
		assert.Equal(t, statusFenced, postgresRecordStatus(t, db, schema))
		assert.False(t, postgresRecordRecorded(t, db, schema))

		retried, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("fenced", SettleFinal))
		require.NoError(t, err)
		assert.Equal(t, SettleNeverMoved, retried.Outcome)
		assert.False(t, retried.Fenced, "a retry finds the fence already written")
	})

	t.Run("no intent, final", func(t *testing.T) {
		_, err := db.ExecContext(t.Context(), "CREATE TABLE public.unrecorded (id int)")
		require.NoError(t, err)
		req := postgresSettleRequest("unrecorded", SettleFinal)
		result, err := SettlePostgres(t.Context(), db, slog.Default(), req)
		require.NoError(t, err)
		assert.Equal(t, SettleNeverMoved, result.Outcome)
		assert.True(t, result.Fenced)
		var status string
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT status FROM _pending_drops.schemabot_quarantine_log WHERE drop_identifier = $1 AND source_table = 'unrecorded'", req.DropID).Scan(&status))
		assert.Equal(t, statusFenced, status)
	})

	t.Run("copy and source gone", func(t *testing.T) {
		recordPostgresMoveIntent(t, db, "vanished", now)
		_, err := db.ExecContext(t.Context(), "DROP TABLE public.vanished")
		require.NoError(t, err)
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("vanished", SettleFinal))
		require.NoError(t, err)
		assert.Equal(t, SettleMissing, result.Outcome)
		assert.False(t, result.Fenced)
	})

	t.Run("copy dropped", func(t *testing.T) {
		schema := quarantinePostgresTable(t, db, "dropped", now)
		_, err := db.ExecContext(t.Context(), "UPDATE _pending_drops.schemabot_quarantine_log SET status = 'dropped' WHERE quarantine_schema = $1", schema)
		require.NoError(t, err)
		_, err = SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("dropped", SettleFinal))
		require.ErrorIs(t, err, ErrRecordChanged)
		assert.False(t, postgresRecordRecorded(t, db, schema))
	})

	t.Run("expected server", func(t *testing.T) {
		schema := quarantinePostgresTable(t, db, "server", now)
		req := postgresSettleRequest("server", SettleFinal)
		req.ExpectedServerIdentity = "server-a"
		_, err := SettlePostgres(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrServerChanged)
		assert.False(t, postgresRecordRecorded(t, db, schema))
	})
}

// A move still in flight holds its lock on the source table. A settle that
// runs while it holds it waits, and once the move commits finds the copy
// landed, so it never fences or reports missing a move about to land.
func TestSettlePostgresWaitsOutAMoveInFlight(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_settle_inflight")
	schema := recordPostgresMoveIntent(t, db, "orders", time.Now().UTC())

	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "ALTER TABLE public.orders SET SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)

	settled := make(chan *SettleResult, 1)
	failed := make(chan error, 1)
	go func() {
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest("orders", SettleFinal))
		if err != nil {
			failed <- err
			return
		}
		settled <- result
	}()
	waitForPostgresLockWaiter(t, db)
	require.NoError(t, tx.Commit())

	select {
	case err := <-failed:
		require.NoError(t, err)
	case result := <-settled:
		assert.Equal(t, SettleMoved, result.Outcome)
		assert.Equal(t, schema, result.Copy.Schema)
		assert.False(t, result.Fenced)
	case <-time.After(pgPollDeadline):
		require.FailNow(t, "the settle did not finish after the move committed")
	}
	assert.True(t, postgresRecordRecorded(t, db, schema))
}

// pgPollDeadline bounds each wait on another PostgreSQL session.
const pgPollDeadline = 30 * time.Second

// waitForPostgresLockWaiter waits until a session is blocked on a relation
// lock, which is the settle's probe waiting on the move.
func waitForPostgresLockWaiter(t *testing.T, db *sql.DB) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE NOT granted AND locktype = 'relation')").Scan(&waiting))
		return waiting
	}, pgPollDeadline, 20*time.Millisecond)
}

func postgresPruneRequest(records ...PruneRecord) PruneRequest {
	return PruneRequest{Database: "app", Environment: "staging", Cleanup: CleanupDrops, Records: records}
}

// A PostgreSQL prune keeps and deletes the records a MySQL prune keeps and
// deletes for the same states: it deletes the record of a dropped copy, keeps
// one whose copy is still present, one no control plane recorded and one
// named as the copy of another table, and reports one the log no longer
// holds as already gone.
func TestPrunePostgresDeletesOnlyFinishedRecordedRecords(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_prune")
	expired := time.Now().UTC().Add(-8 * 24 * time.Hour)

	dropped := quarantineRecordedPostgresCopy(t, db, "dropped", expired)
	_, err := DropPostgres(t.Context(), db, slog.Default(), postgresDropRequest(dropped, "dropped"))
	require.NoError(t, err)
	present := quarantineRecordedPostgresCopy(t, db, "present", expired)
	unrecorded := quarantinePostgresTable(t, db, "unrecorded", expired)
	_, err = db.ExecContext(t.Context(), "UPDATE _pending_drops.schemabot_quarantine_log SET status = 'dropped' WHERE quarantine_schema = $1", unrecorded)
	require.NoError(t, err)
	renamed := quarantineRecordedPostgresCopy(t, db, "renamed", expired)

	result, err := PrunePostgres(t.Context(), db, slog.Default(), postgresPruneRequest(
		PruneRecord{Schema: dropped, Table: "dropped", DropID: engine.PendingDropID("apply-1", "public", "dropped")},
		PruneRecord{Schema: present, Table: "present", DropID: engine.PendingDropID("apply-1", "public", "present")},
		PruneRecord{Schema: unrecorded, Table: "unrecorded", DropID: engine.PendingDropID("apply-1", "public", "unrecorded")},
		PruneRecord{Schema: renamed, Table: "other", DropID: engine.PendingDropID("apply-1", "public", "renamed")},
		PruneRecord{Schema: "_pending_drops_20000101000000000_gone", Table: "gone", DropID: "drop_gone"},
	))
	require.NoError(t, err)
	require.Len(t, result.Records, 5)
	assert.Equal(t, PruneDeleted, result.Records[0].Outcome)
	assert.Equal(t, PruneKept, result.Records[1].Outcome)
	assert.ErrorIs(t, result.Records[1].Reason, ErrCopyStillPresent)
	assert.Equal(t, PruneKept, result.Records[2].Outcome)
	assert.ErrorIs(t, result.Records[2].Reason, ErrRecordChanged)
	assert.Equal(t, PruneKept, result.Records[3].Outcome)
	assert.ErrorIs(t, result.Records[3].Reason, ErrRecordChanged)
	assert.Equal(t, PruneAlreadyGone, result.Records[4].Outcome)

	assert.Equal(t, []string{present, renamed, unrecorded}, postgresLogRecordNames(t, db))

	_, err = PrunePostgres(t.Context(), db, slog.Default(), postgresPruneRequest(PruneRecord{Table: "dropped", DropID: "drop_x"}))
	require.ErrorContains(t, err, "quarantine schema is required")
}

func postgresLogRecordNames(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT quarantine_schema FROM _pending_drops.schemabot_quarantine_log ORDER BY quarantine_schema")
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	return names
}

// A settle fences two moves that never ran: one whose intent the log holds
// and one with no record at all. A control plane that marks both fences
// recorded and then asks to prune them gets both kept, so a replay of either
// move is still refused and its table stays where it is.
func TestPostgresFencesOutliveAPrune(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_fence_prune")
	now := time.Now().UTC()
	recordPostgresMoveIntent(t, db, "intended", now)
	_, err := db.ExecContext(t.Context(), "CREATE TABLE public.unintended (id int)")
	require.NoError(t, err)
	tables := []string{"intended", "unintended"}
	var records []PruneRecord
	for _, table := range tables {
		result, err := SettlePostgres(t.Context(), db, slog.Default(), postgresSettleRequest(table, SettleFinal))
		require.NoError(t, err)
		require.True(t, result.Fenced, "the settle fences %s", table)
		var schema string
		require.NoError(t, db.QueryRowContext(t.Context(),
			"UPDATE _pending_drops.schemabot_quarantine_log SET recorded = true WHERE source_table = $1 RETURNING quarantine_schema", table).Scan(&schema))
		records = append(records, PruneRecord{Schema: schema, Table: table, DropID: engine.PendingDropID("apply-1", "public", table)})
	}

	result, err := PrunePostgres(t.Context(), db, slog.Default(), postgresPruneRequest(records...))
	require.NoError(t, err)
	require.Len(t, result.Records, len(records))
	for i, pruned := range result.Records {
		assert.Equal(t, PruneKept, pruned.Outcome, "the fence of %s is kept", tables[i])
		require.ErrorIs(t, pruned.Reason, ErrRecordChanged)
		assert.ErrorContains(t, pruned.Reason, "is a fence, which is never pruned")
	}

	for _, table := range tables {
		err := QuarantinePostgres(t.Context(), db, slog.Default(), "apply-1", QuarantinedTable{
			SchemaName: "public", TableName: table, QuarantineSchema: QuarantineSchemaName("public", table, now, 1), QuarantineTable: table,
			DropID: engine.PendingDropID("apply-1", "public", table),
		}, now, func(context.Context) error { return errors.New("the fenced move ran") })
		require.ErrorIs(t, err, ErrMoveFenced, "the replay of %s is still fenced", table)
		assert.True(t, testutil.PostgresTableExists(t, db, "public", table))
	}
}
