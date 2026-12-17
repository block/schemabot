//go:build integration

package pendingdrops

import (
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

// quarantinePostgresDrop creates schema.table holding one row and moves it
// into its quarantine schema as of at, the way a PostgreSQL DROP does, with
// the drop ID dropID. It returns the quarantine schema.
func quarantinePostgresDrop(t *testing.T, db *sql.DB, dropID, schema, table string, at time.Time) string {
	t.Helper()
	source := pgx.Identifier{schema, table}.Sanitize()
	_, err := db.ExecContext(t.Context(), "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE TABLE "+source+" (id bigserial PRIMARY KEY, note text)")
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "INSERT INTO "+source+" (note) VALUES ('kept in "+schema+"')")
	require.NoError(t, err)
	// A name another copy already took is retried with the next attempt, as
	// a DROP retries it.
	quarantine := QuarantineSchemaName(schema, table, at, 0)
	for attempt := 1; schemaExists(t, db, quarantine); attempt++ {
		quarantine = QuarantineSchemaName(schema, table, at, attempt)
	}
	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-restore", QuarantinedTable{
		SchemaName: schema, TableName: table, QuarantineSchema: quarantine, QuarantineTable: table, DropID: dropID,
	}, at))
	_, err = db.ExecContext(t.Context(), "CREATE SCHEMA "+pgx.Identifier{quarantine}.Sanitize()+
		"; ALTER TABLE "+source+" SET SCHEMA "+pgx.Identifier{quarantine}.Sanitize())
	require.NoError(t, err)
	return quarantine
}

func postgresRestoreRequest(dropID string, quarantineSchemas ...string) RestoreRequest {
	return RestoreRequest{Database: "app", Environment: "staging", DropID: dropID, QuarantineSchemas: quarantineSchemas}
}

// noteIn reads the one row's note from schema.table.
func noteIn(t *testing.T, db *sql.DB, schema, table string) string {
	t.Helper()
	var note string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT note FROM "+pgx.Identifier{schema, table}.Sanitize()).Scan(&note))
	return note
}

// A PostgreSQL DROP moved public.orders and shop.orders into quarantine. A
// check lists both copies and moves nothing. The restore moves both back with
// their rows and their id sequences, drops both quarantine schemas and marks
// both records restored. A retry after a lost response finds nothing left to
// move and reports both copies as already restored.
func TestRestorePostgresMovesEveryCopyBack(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_restore")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	dropID := engine.PendingDropID("apply-restore", "app", "orders")
	public := quarantinePostgresDrop(t, db, dropID, "public", "orders", at)
	shop := quarantinePostgresDrop(t, db, dropID, "shop", "orders", at)

	check := postgresRestoreRequest(dropID)
	check.CheckOnly = true
	checked, err := RestorePostgres(t.Context(), db, slog.Default(), check)
	require.NoError(t, err)
	require.Len(t, checked.Copies, 2)
	assert.Equal(t, []string{public, shop}, []string{checked.Copies[0].Schema, checked.Copies[1].Schema})
	assert.True(t, schemaExists(t, db, public), "a check moves nothing")

	restored, err := RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, public, shop))
	require.NoError(t, err)
	require.Len(t, restored.Copies, 2)
	assert.False(t, restored.Incomplete)
	assert.Empty(t, restored.LogRecordsKept)
	assert.Equal(t, "kept in public", noteIn(t, db, "public", "orders"))
	assert.Equal(t, "kept in shop", noteIn(t, db, "shop", "orders"))
	for _, schema := range []string{public, shop} {
		assert.False(t, schemaExists(t, db, schema), "the emptied quarantine schema %s is dropped", schema)
		assert.Equal(t, statusRestored, postgresRecordStatus(t, db, schema))
	}
	_, err = db.ExecContext(t.Context(), "INSERT INTO public.orders (note) VALUES ('after the restore')")
	require.NoError(t, err, "the id sequence moved back with its table")

	retried, err := RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, public, shop))
	require.NoError(t, err)
	assert.Empty(t, retried.Copies)
	require.Len(t, retried.AlreadyRestored, 2)
	assert.Equal(t, public, retried.AlreadyRestored[0].Schema)
}

// A restore covers only the source schemas it names, and leaves a copy from
// any other schema where it is.
func TestRestorePostgresLeavesSchemasItDoesNotCover(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_restore_scope")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	dropID := engine.PendingDropID("apply-restore", "app", "orders")
	public := quarantinePostgresDrop(t, db, dropID, "public", "orders", at)
	shop := quarantinePostgresDrop(t, db, dropID, "shop", "orders", at)

	req := postgresRestoreRequest(dropID, shop)
	req.Schemas = []string{"shop"}
	result, err := RestorePostgres(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	require.Len(t, result.Copies, 1)
	assert.Equal(t, "kept in shop", noteIn(t, db, "shop", "orders"))
	assert.True(t, schemaExists(t, db, public), "the copy from public stays in quarantine")
	assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, public))
}

// A restore refuses, moving nothing, when the database holds no copy of the
// drop, the copies are not the ones the caller checked, a schema holds two
// copies, a source schema is gone, or the source schema already holds a name
// the copy needs: the table's own, one of its indexes' or sequences', or its
// row type's. Every copy is checked before any moves, so a refusal on the second
// copy leaves the first in quarantine too.
func TestRestorePostgresRefusals(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_restore_refusals")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)

	tests := []struct {
		name   string
		table  string
		setup  func(t *testing.T, dropID string) []string
		reason error
	}{
		{name: "no copy", table: "absent", setup: func(*testing.T, string) []string { return nil }, reason: ErrCopyNotFound},
		{name: "checked other copies", table: "changed", setup: func(t *testing.T, dropID string) []string {
			quarantinePostgresDrop(t, db, dropID, "public", "changed", at)
			return []string{"_pending_drops_unchecked"}
		}, reason: ErrCopyChanged},
		{name: "two copies from one schema", table: "twice", setup: func(t *testing.T, dropID string) []string {
			first := quarantinePostgresDrop(t, db, dropID, "public", "twice", at)
			second := quarantinePostgresDrop(t, db, dropID, "public", "twice", at.Add(time.Second))
			return []string{first, second}
		}, reason: ErrDuplicateCopies},
		{name: "source schema gone", table: "orphan", setup: func(t *testing.T, dropID string) []string {
			schema := quarantinePostgresDrop(t, db, dropID, "gone", "orphan", at)
			_, err := db.ExecContext(t.Context(), "DROP SCHEMA gone")
			require.NoError(t, err)
			return []string{schema}
		}, reason: ErrSourceSchemaMissing},
		{name: "a view has the source name", table: "taken", setup: func(t *testing.T, dropID string) []string {
			first := quarantinePostgresDrop(t, db, dropID, "public", "taken", at)
			second := quarantinePostgresDrop(t, db, dropID, "shop", "taken", at)
			_, err := db.ExecContext(t.Context(), "CREATE VIEW shop.taken AS SELECT 1 AS one")
			require.NoError(t, err)
			return []string{first, second}
		}, reason: ErrSourceTableExists},
		{name: "an index has the name of the copy's index", table: "indexed", setup: func(t *testing.T, dropID string) []string {
			schema := quarantinePostgresDrop(t, db, dropID, "shop", "indexed", at)
			_, err := db.ExecContext(t.Context(), "CREATE TABLE shop.neighbor (id int); CREATE INDEX indexed_pkey ON shop.neighbor (id)")
			require.NoError(t, err)
			return []string{schema}
		}, reason: ErrSourceTableExists},
		{name: "a sequence has the name of the copy's sequence", table: "sequenced", setup: func(t *testing.T, dropID string) []string {
			schema := quarantinePostgresDrop(t, db, dropID, "shop", "sequenced", at)
			_, err := db.ExecContext(t.Context(), "CREATE SEQUENCE shop.sequenced_id_seq")
			require.NoError(t, err)
			return []string{schema}
		}, reason: ErrSourceTableExists},
		{name: "an enum has the name of the copy's row type", table: "typed", setup: func(t *testing.T, dropID string) []string {
			schema := quarantinePostgresDrop(t, db, dropID, "shop", "typed", at)
			_, err := db.ExecContext(t.Context(), "CREATE TYPE shop.typed AS ENUM ('a')")
			require.NoError(t, err)
			return []string{schema}
		}, reason: ErrSourceTableExists},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dropID := engine.PendingDropID("apply-restore", "app", tt.table)
			checked := tt.setup(t, dropID)
			result, err := RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, checked...))
			require.ErrorIs(t, err, tt.reason)
			_, refused := errors.AsType[*RefusedError](err)
			assert.True(t, refused, "the restore is refused, not failed: %v", err)
			assert.Nil(t, result)
			for _, schema := range checked {
				if schemaExists(t, db, schema) {
					assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, schema), "a refused restore marks nothing")
				}
			}
		})
	}
}

// A drop moved public.ledger and shop.ledger into quarantine, and a long
// reader holds shop's copy. The restore moves public's copy back, then waits
// past its lock bound on shop's and fails. The whole restore rolls back: both
// tables stay in their quarantine schemas with their records unmarked, and
// public.ledger does not exist. A retry once the reader is done moves both
// back.
func TestRestorePostgresRollsBackEveryMoveWhenOneFails(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_restore_rollback")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	dropID := engine.PendingDropID("apply-restore", "app", "ledger")
	public := quarantinePostgresDrop(t, db, dropID, "public", "ledger", at)
	shop := quarantinePostgresDrop(t, db, dropID, "shop", "ledger", at)

	reader, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	var rows int
	require.NoError(t, reader.QueryRowContext(t.Context(), "SELECT count(*) FROM "+pgx.Identifier{shop, "ledger"}.Sanitize()).Scan(&rows))

	_, err = RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, public, shop))
	require.ErrorContains(t, err, "lock timeout")
	for _, schema := range []string{public, shop} {
		assert.True(t, schemaExists(t, db, schema), "the copy in %s stays in quarantine", schema)
		assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, schema), "a restore that rolled back marks nothing")
	}
	assert.Equal(t, "kept in public", noteIn(t, db, public, "ledger"), "the first move rolled back with the second")
	var restored *string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_catalog.to_regclass('public.ledger')::text").Scan(&restored))
	assert.Nil(t, restored, "public.ledger does not exist")

	require.NoError(t, reader.Rollback())
	retried, err := RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, public, shop))
	require.NoError(t, err)
	assert.Len(t, retried.Copies, 2)
	assert.Equal(t, "kept in public", noteIn(t, db, "public", "ledger"))
	assert.Equal(t, "kept in shop", noteIn(t, db, "shop", "ledger"))
}

// A quarantine schema that also holds an object the quarantine did not put
// there still gives its copy back: the copy moves home, the schema stays
// with that object in it, and the record says restored.
func TestRestorePostgresKeepsACrowdedQuarantineSchema(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_restore_crowded")
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	dropID := engine.PendingDropID("apply-restore", "app", "orders")
	schema := quarantinePostgresDrop(t, db, dropID, "public", "orders", at)
	_, err := db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{schema, "scratch"}.Sanitize()+" (id int)")
	require.NoError(t, err)

	result, err := RestorePostgres(t.Context(), db, slog.Default(), postgresRestoreRequest(dropID, schema))
	require.NoError(t, err)
	require.Len(t, result.Copies, 1)
	assert.Equal(t, "kept in public", noteIn(t, db, "public", "orders"))
	assert.True(t, schemaExists(t, db, schema), "the schema stays with the table the quarantine did not put there")
	present, err := postgresHasTable(t.Context(), db, schema, "scratch")
	require.NoError(t, err)
	assert.True(t, present)
	assert.Equal(t, statusRestored, postgresRecordStatus(t, db, schema))
}
