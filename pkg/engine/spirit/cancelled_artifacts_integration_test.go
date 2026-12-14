//go:build integration

package spirit

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
)

// releaseTestCleanup empties the target and the quarantine after the test. A
// release deliberately leaves the live table behind and may leave preserved
// copies in the quarantine, and the tests that plan against this database
// expect to find only what they created themselves.
func releaseTestCleanup(t *testing.T, db *sql.DB, tables ...string) {
	t.Helper()
	dropTablesOnCleanup(t, db, tables...)
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		_, err := db.ExecContext(cleanupCtx,
			fmt.Sprintf("DROP DATABASE IF EXISTS %s", sqlescape.EscapeIdentifier(pendingdrops.Database)))
		assert.NoError(t, err, "drop pending drops database")
	})
}

// seedArtifact creates an artifact table with the given number of rows so a
// test can tell a preserved copy from an empty stand-in.
func seedArtifact(t *testing.T, db *sql.DB, name string, rows int) {
	t.Helper()
	_, err := db.ExecContext(t.Context(),
		fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY AUTO_INCREMENT)", sqlescape.EscapeIdentifier(name)))
	require.NoError(t, err, "create artifact %s", name)
	for range rows {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("INSERT INTO %s VALUES ()", sqlescape.EscapeIdentifier(name)))
		require.NoError(t, err, "seed artifact %s", name)
	}
}

// quarantinedRowCount returns the number of rows in a quarantined table.
func quarantinedRowCount(t *testing.T, db *sql.DB, name string) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(),
		fmt.Sprintf("SELECT COUNT(*) FROM %s.%s", sqlescape.EscapeIdentifier(pendingdrops.Database), sqlescape.EscapeIdentifier(name)),
	).Scan(&count), "count rows in quarantined %s", name)
	return count
}

// tablesIn returns every table in a schema, so a test can assert on what a
// release changed by comparing the whole schema before and after rather than
// probing the names it expected to be touched.
func tablesIn(t *testing.T, db *sql.DB, schema string) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ? ORDER BY table_name", schema)
	require.NoError(t, err, "list tables in %s", schema)
	defer utils.CloseAndLog(rows)

	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	return tables
}

// quarantineDatabaseExists reports whether the quarantine database was created.
func quarantineDatabaseExists(t *testing.T, db *sql.DB) bool {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?",
		pendingdrops.Database).Scan(&count))
	return count > 0
}

// Cancelling a schema change that stopped before cutover leaves only the shadow
// table it was copying into. Those rows are preserved in the quarantine so the
// work stays recoverable, the checkpoints describing a copy that no longer
// exists are dropped, and the user's live table is untouched.
func TestEngine_ReleaseCancelledArtifacts_PreCutoverPreservesCopy(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "orders"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 3)
	seedArtifact(t, db, utils.NewTableName(baseTable), 7)
	seedArtifact(t, db, utils.CheckpointTableName(baseTable), 1)
	seedArtifact(t, db, sharedCheckpointTable, 1)
	seedArtifact(t, db, deferredCutoverSentinelTable, 1)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")
	require.NotNil(t, result)

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table must leave the target")

	require.Len(t, result.Preserved, 1, "only the shadow table holds rows before cutover")
	assert.Equal(t, "testdb."+utils.NewTableName(baseTable), result.Preserved[0].Source)

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 1)
	assert.Contains(t, quarantined[0], utils.NewTableName(baseTable))
	assert.Equal(t, pendingdrops.Database+"."+quarantined[0], result.Preserved[0].Destination)
	quarantinedAt, ok := pendingdrops.ParseTimestamp(quarantined[0])
	require.True(t, ok, "quarantined name %q must carry a parseable timestamp", quarantined[0])
	assert.WithinDuration(t, time.Now(), quarantinedAt, time.Minute)
	assert.Equal(t, 7, quarantinedRowCount(t, db, quarantined[0]), "the copied rows must survive")

	assert.ElementsMatch(t, []string{
		"testdb." + utils.CheckpointTableName(baseTable),
		"testdb." + sharedCheckpointTable,
		"testdb." + deferredCutoverSentinelTable,
	}, result.Discarded)
	for _, qualified := range result.Discarded {
		name := strings.TrimPrefix(qualified, "testdb.")
		assert.False(t, tableExists(t, db, name), "metadata artifact should be dropped: %s", qualified)
	}
}

// A schema change cancelled after its tables were swapped leaves both the
// shadow table and the original it replaced. Both hold rows, so both are
// preserved in the same move.
func TestEngine_ReleaseCancelledArtifacts_PostCutoverPreservesBothCopies(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "payments"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 2)
	seedArtifact(t, db, utils.NewTableName(baseTable), 5)
	seedArtifact(t, db, utils.OldTableName(baseTable), 9)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	require.Len(t, result.Preserved, 2)
	assert.ElementsMatch(t, []string{
		"testdb." + utils.NewTableName(baseTable),
		"testdb." + utils.OldTableName(baseTable),
	}, []string{result.Preserved[0].Source, result.Preserved[1].Source})

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 2)
	rowCounts := map[string]int{}
	for _, name := range quarantined {
		rowCounts[name] = quarantinedRowCount(t, db, name)
	}
	assert.ElementsMatch(t, []int{5, 9}, []int{rowCounts[quarantined[0]], rowCounts[quarantined[1]]},
		"both copies keep their rows")
}

// A schema change cancelled after cutover belongs to an apply, so the release
// records each copy it keeps in the quarantine log before moving it, under the
// apply on this server and a drop ID of its own derived from the apply the
// control plane named, the repository's name for the schema, and the table.
// The shadow table and the swapped-out original are two drops, and a restore
// by the shadow table's drop ID brings it back without touching the other.
func TestEngine_ReleaseCancelledArtifacts_RecordsEachKeptCopyUnderItsDropID(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "invoices"
	shadow, original := utils.NewTableName(baseTable), utils.OldTableName(baseTable)
	releaseTestCleanup(t, db, baseTable, shadow)
	seedArtifact(t, db, baseTable, 2)
	seedArtifact(t, db, shadow, 5)
	seedArtifact(t, db, original, 9)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:              "testdb",
		Tables:                []string{baseTable},
		Credentials:           &engine.Credentials{DSN: dsn},
		ApplyIdentifier:       "apply-dataplane",
		OriginApplyIdentifier: "apply-origin",
		CanonicalSchemas:      map[string]string{"testdb": "shop"},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	shadowDrop := engine.PendingDropID("apply-origin", "shop", shadow)
	originalDrop := engine.PendingDropID("apply-origin", "shop", original)
	require.NotEqual(t, shadowDrop, originalDrop)
	dropIDs := map[string]string{}
	for _, preserved := range result.Preserved {
		dropIDs[preserved.Source] = preserved.DropID
		assert.Equal(t, baseTable, preserved.Table, "each copy names the table whose schema change made it")
		assert.Equal(t, "testdb", preserved.Copy.SourceSchema)
		assert.Equal(t, preserved.Source, "testdb."+preserved.Copy.SourceTable)
		assert.Equal(t, preserved.Destination, preserved.Copy.QuarantineSchema+"."+preserved.Copy.QuarantineTable)
		assert.Equal(t, preserved.DropID, preserved.Copy.DropID)
		assert.WithinDuration(t, time.Now(), preserved.Copy.QuarantinedAt, time.Minute, "the copy carries the time its name records")
	}
	assert.Equal(t, map[string]string{"testdb." + shadow: shadowDrop, "testdb." + original: originalDrop}, dropIDs)

	listed, err := pendingdrops.List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, listed, 2)
	for _, copied := range listed {
		assert.Equal(t, "apply-dataplane", copied.ApplyIdentifier, "the record names the apply on this server")
		assert.Equal(t, "testdb", copied.SourceSchema)
		assert.Equal(t, dropIDs["testdb."+copied.SourceTable], copied.DropID, "the record carries the copy's drop ID")
	}

	req := pendingdrops.RestoreRequest{Database: "shop", Environment: "staging", DropID: shadowDrop, CheckOnly: true}
	checked, err := pendingdrops.Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	require.Len(t, checked.Copies, 1)
	req.CheckOnly = false
	req.Tables = []string{checked.Copies[0].Table}
	restored, err := pendingdrops.Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	require.Len(t, restored.Copies, 1)
	assert.True(t, tableExists(t, db, shadow), "the restore renames the shadow table back")
	assert.False(t, tableExists(t, db, original), "the swapped-out original is another drop and stays quarantined")
	left, err := pendingdrops.List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, left, 1)
	assert.Equal(t, originalDrop, left[0].DropID)
}

// Cancelling a running schema change releases its copies from the runner,
// before the caller's own release reads the target. That second release finds
// the copies gone, so it reports the ones the apply's earlier release kept and
// that are still in the quarantine, with the drop IDs they were recorded
// under, so the caller can still track them on the apply's tasks. It moves
// nothing, reports no copy another apply kept, and leaves out a copy that has
// since been restored.
func TestEngine_ReleaseCancelledArtifacts_ReportsCopiesAnEarlierReleaseKept(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "refunds"
	shadow, original := utils.NewTableName(baseTable), utils.OldTableName(baseTable)
	releaseTestCleanup(t, db, baseTable, shadow)
	seedArtifact(t, db, baseTable, 2)
	seedArtifact(t, db, shadow, 5)
	seedArtifact(t, db, original, 9)

	eng := New(Config{})
	request := func(applyIdentifier string) *engine.ReleaseArtifactsRequest {
		return &engine.ReleaseArtifactsRequest{
			Database:              "testdb",
			Tables:                []string{baseTable},
			Credentials:           &engine.Credentials{DSN: dsn},
			ApplyIdentifier:       applyIdentifier,
			OriginApplyIdentifier: "apply-origin",
		}
	}
	first, err := eng.ReleaseCancelledArtifacts(t.Context(), request("apply-dataplane"))
	require.NoError(t, err, "first release")
	require.Len(t, first.Preserved, 2)
	assert.Empty(t, first.AlreadyPreserved, "nothing was kept before the first release")

	second, err := eng.ReleaseCancelledArtifacts(t.Context(), request("apply-dataplane"))
	require.NoError(t, err, "second release")
	assert.Empty(t, second.Preserved, "the second release finds nothing on the target to move")
	assert.ElementsMatch(t, first.Preserved, second.AlreadyPreserved, "the second release reports the copies the first kept, as the first reported them")

	other, err := eng.ReleaseCancelledArtifacts(t.Context(), request("apply-other"))
	require.NoError(t, err, "another apply's release")
	assert.Empty(t, other.AlreadyPreserved, "another apply's release reports no copy this apply kept")

	shadowDrop := engine.PendingDropID("apply-origin", "testdb", shadow)
	req := pendingdrops.RestoreRequest{Database: "testdb", Environment: "staging", DropID: shadowDrop, CheckOnly: true}
	checked, err := pendingdrops.Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	require.Len(t, checked.Copies, 1)
	req.CheckOnly = false
	req.Tables = []string{checked.Copies[0].Table}
	_, err = pendingdrops.Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	// The restored shadow table is dropped so the next release does not move it again.
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE %s", sqlescape.EscapeIdentifier(shadow)))
	require.NoError(t, err, "drop the restored shadow table")

	third, err := eng.ReleaseCancelledArtifacts(t.Context(), request("apply-dataplane"))
	require.NoError(t, err, "release after a restore")
	require.Len(t, third.AlreadyPreserved, 1, "a restored copy is no longer in the quarantine to report")
	assert.Equal(t, "testdb."+original, third.AlreadyPreserved[0].Source)
	assert.Equal(t, engine.PendingDropID("apply-origin", "testdb", original), third.AlreadyPreserved[0].DropID)
	assert.Equal(t, baseTable, third.AlreadyPreserved[0].Table)
}

// A schema change that names no apply has no apply to record its copies
// under, so the release keeps them in the quarantine as before, without a
// record and without a drop ID.
func TestEngine_ReleaseCancelledArtifacts_KeepsACopyWithNoApplyUnrecorded(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "receipts"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 2)
	seedArtifact(t, db, utils.NewTableName(baseTable), 4)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")
	require.Len(t, result.Preserved, 1)
	assert.Empty(t, result.Preserved[0].DropID)

	listed, err := pendingdrops.List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Empty(t, listed[0].ApplyIdentifier, "no record names an apply for the copy")
	assert.Equal(t, 4, quarantinedRowCount(t, db, listed[0].Table))
}

// Spirit's `_<table>_new` and `_<table>_old` names for a 44-character table
// are both 49 characters. Shortened to fit MySQL's 64-character limit behind
// the timestamp prefix, the two used to become the same quarantine name, and
// MySQL refused the RENAME that would have preserved them, so a cancelled
// post-cutover change on such a table could never be released. Each copy now
// gets its own name and keeps its rows.
func TestEngine_ReleaseCancelledArtifacts_PostCutoverLongNamesGetDistinctCopies(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	baseTable := strings.Repeat("t", 44)
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 2)
	seedArtifact(t, db, utils.NewTableName(baseTable), 5)
	seedArtifact(t, db, utils.OldTableName(baseTable), 9)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	require.Len(t, result.Preserved, 2)
	assert.NotEqual(t, result.Preserved[0].Destination, result.Preserved[1].Destination,
		"each copy must be quarantined under its own name")

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 2)
	rowCounts := map[string]int{}
	for _, name := range quarantined {
		rowCounts[name] = quarantinedRowCount(t, db, name)
	}
	assert.ElementsMatch(t, []int{5, 9}, []int{rowCounts[quarantined[0]], rowCounts[quarantined[1]]},
		"both copies keep their rows")
}

// A deployment that runs no quarantine also runs no cleaner to empty one, so
// preserving a copy there would strand it in a database nothing ever sweeps.
// The copy is dropped outright instead, the same disposal the deployment chose
// for tables an operator asked to delete.
func TestEngine_ReleaseCancelledArtifacts_QuarantineDisabledDropsCopy(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "shipments"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 1)
	seedArtifact(t, db, utils.NewTableName(baseTable), 4)
	seedArtifact(t, db, utils.CheckpointTableName(baseTable), 1)

	eng := New(Config{DisablePendingDrops: true})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table must be dropped")
	assert.Empty(t, result.Preserved, "nothing is preserved where the quarantine is off")
	assert.ElementsMatch(t, []string{
		"testdb." + utils.NewTableName(baseTable),
		"testdb." + utils.CheckpointTableName(baseTable),
	}, result.Discarded)
	assert.False(t, quarantineDatabaseExists(t, db),
		"no quarantine database should be created when the quarantine is disabled")
}

// Releasing a target that carries no artifacts succeeds and touches nothing, so
// a cancel that arrives after cleanup already ran, or for a schema change that
// never reached the copy phase, is not turned into an error.
func TestEngine_ReleaseCancelledArtifacts_NothingToRelease(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "invoices"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 1)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	assert.Empty(t, result.Preserved)
	assert.Empty(t, result.Discarded)
	assert.False(t, quarantineDatabaseExists(t, db),
		"a release with nothing to preserve must not create the quarantine database")
}

// A release reclaims artifacts for the tables it was given and leaves every
// other table on the target alone — the live tables it was not asked about, and
// the artifacts belonging to a different table's schema change.
func TestEngine_ReleaseCancelledArtifacts_LeavesUnnamedTablesAlone(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const named = "orders"
	const unnamed = "customers"
	releaseTestCleanup(t, db, named, unnamed)
	seedArtifact(t, db, named, 1)
	seedArtifact(t, db, utils.NewTableName(named), 4)
	seedArtifact(t, db, unnamed, 1)
	seedArtifact(t, db, utils.NewTableName(unnamed), 6)
	seedArtifact(t, db, utils.OldTableName(unnamed), 6)
	seedArtifact(t, db, utils.CheckpointTableName(unnamed), 1)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{named},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	require.Len(t, result.Preserved, 1, "only the named table's copy is reclaimed")
	assert.Equal(t, "testdb."+utils.NewTableName(named), result.Preserved[0].Source)
	assert.Empty(t, result.Discarded, "the named table left no metadata behind")

	for _, survivor := range []string{
		named,
		unnamed,
		utils.NewTableName(unnamed),
		utils.OldTableName(unnamed),
		utils.CheckpointTableName(unnamed),
	} {
		assert.True(t, tableExists(t, db, survivor),
			"a release must not reach %s: it was not named", survivor)
	}

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 1, "only the named table's copy is quarantined")
	assert.Contains(t, quarantined[0], utils.NewTableName(named))
}

// A release leaves the schema exactly as it found it apart from the artifacts
// of the table it was given. This asserts on the whole schema rather than the
// names a release was expected to touch, so a release that reached something
// nobody thought to check for fails here: near-misses of the artifact naming,
// another table's artifacts, and a timestamped copy from a run that was told to
// keep it all have to survive.
//
// Another table's artifacts are also what holds back the schema-scoped pair, so
// they survive here too and are reported as retained rather than reclaimed.
func TestEngine_ReleaseCancelledArtifacts_ChangesNothingElseInTheSchema(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const target = "orders"
	decoys := []string{
		target,
		"customers",
		utils.NewTableName("customers"),
		utils.OldTableName("customers"),
		utils.CheckpointTableName("customers"),
		// Near-misses of the naming: an artifact's suffix without its prefix,
		// its prefix without its suffix, a doubly-derived name, and a name that
		// only begins like a schema-level table.
		target + "_new",
		"_" + target,
		utils.NewTableName(utils.NewTableName(target)),
		deferredCutoverSentinelTable + "_backup",
		// A run told to keep the table it swapped out names it with a
		// timestamp, which no derivation a release performs reproduces.
		utils.OldTableNameWithTimestamp(target, "20260101_000000"),
		// Another table's artifacts mean the schema is not idle, so the pair
		// belonging to whichever schema change owns it stays where it is.
		sharedCheckpointTable,
		deferredCutoverSentinelTable,
	}
	reclaimed := []string{
		utils.NewTableName(target),
		utils.CheckpointTableName(target),
	}

	releaseTestCleanup(t, db, append(append([]string{}, decoys...), reclaimed...)...)
	for _, name := range append(append([]string{}, decoys...), reclaimed...) {
		seedArtifact(t, db, name, 1)
	}
	before := tablesIn(t, db, "testdb")

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{target},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.ElementsMatch(t, decoys, tablesIn(t, db, "testdb"),
		"a release must change nothing in the schema but the artifacts of the table it was given")
	assert.Len(t, before, len(decoys)+len(reclaimed), "every seeded table must have existed to begin with")
	assert.ElementsMatch(t, []string{
		"testdb." + sharedCheckpointTable,
		"testdb." + deferredCutoverSentinelTable,
	}, result.Retained, "what a release leaves behind must be reported, not left silent")
}

// A release refused for want of a table list must be refused before it reaches
// the target, not part way through it. The schema-level artifacts are the ones
// an empty list would otherwise reclaim, so they are the ones that prove the
// refusal came first.
func TestEngine_ReleaseCancelledArtifacts_RefusedReleaseTouchesNothing(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	releaseTestCleanup(t, db, sharedCheckpointTable, deferredCutoverSentinelTable)
	seedArtifact(t, db, sharedCheckpointTable, 1)
	seedArtifact(t, db, deferredCutoverSentinelTable, 1)
	before := tablesIn(t, db, "testdb")

	eng := New(Config{})
	_, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.ErrorContains(t, err, "tables are required")

	assert.Equal(t, before, tablesIn(t, db, "testdb"),
		"a refused release must leave the target as it found it")
	assert.False(t, quarantineDatabaseExists(t, db),
		"a refused release must not create the quarantine database")
}

// A release reaches only the schema it was pointed at. The schema-level
// artifacts carry the same name in every schema, so an identically named copy
// of one next door is what proves the release stayed where it belongs.
func TestEngine_ReleaseCancelledArtifacts_StaysInItsOwnSchema(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const neighbour = "neighbourdb"
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		_, err := db.ExecContext(cleanupCtx,
			fmt.Sprintf("DROP DATABASE IF EXISTS %s", sqlescape.EscapeIdentifier(neighbour)))
		assert.NoError(t, err, "drop neighbouring database")
	})
	_, err := db.ExecContext(t.Context(),
		fmt.Sprintf("CREATE DATABASE %s", sqlescape.EscapeIdentifier(neighbour)))
	require.NoError(t, err, "create neighbouring database")

	const target = "orders"
	for _, name := range []string{
		utils.NewTableName(target), utils.CheckpointTableName(target),
		sharedCheckpointTable, deferredCutoverSentinelTable,
	} {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE %s.%s (id INT PRIMARY KEY)",
			sqlescape.EscapeIdentifier(neighbour), sqlescape.EscapeIdentifier(name)))
		require.NoError(t, err, "seed %s in the neighbouring database", name)
	}
	neighbourBefore := tablesIn(t, db, neighbour)

	releaseTestCleanup(t, db, target, utils.NewTableName(target), deferredCutoverSentinelTable)
	seedArtifact(t, db, target, 1)
	seedArtifact(t, db, utils.NewTableName(target), 2)
	seedArtifact(t, db, deferredCutoverSentinelTable, 1)

	eng := New(Config{})
	_, err = eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{target},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.Equal(t, neighbourBefore, tablesIn(t, db, neighbour),
		"a release must not reach a schema it was not pointed at")
	assert.False(t, tableExists(t, db, deferredCutoverSentinelTable),
		"the target schema's own sentinel is reclaimed")
}

// A caller that names the same table twice reclaims its artifacts once. The
// quarantine move is a single atomic RENAME, so a source repeated within it
// would fail the whole release and leave every artifact on the target.
func TestEngine_ReleaseCancelledArtifacts_RepeatedTableReleasedOnce(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "receipts"
	releaseTestCleanup(t, db, baseTable)
	seedArtifact(t, db, baseTable, 1)
	seedArtifact(t, db, utils.NewTableName(baseTable), 5)
	seedArtifact(t, db, utils.CheckpointTableName(baseTable), 1)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable, baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "ReleaseCancelledArtifacts()")
	require.NotNil(t, result)

	require.Len(t, result.Preserved, 1, "the copy must be preserved exactly once")
	assert.Equal(t, "testdb."+utils.NewTableName(baseTable), result.Preserved[0].Source)
	assert.Equal(t, []string{"testdb." + utils.CheckpointTableName(baseTable)}, result.Discarded)

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table must leave the target")

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 1)
	assert.Equal(t, 5, quarantinedRowCount(t, db, quarantined[0]), "the copied rows must survive")
}

// The schema-scoped artifacts are shared by every schema change in the schema,
// and one of them is the gate a deferred cutover waits on. Reclaiming them on a
// cancelled change's behalf would release the cutover a live change is still
// waiting on, so while the schema holds an artifact the cancelled change's own
// tables do not account for, they are retained and reported. The cancelled
// change's own artifacts are reclaimed either way, and once the residue is gone
// the same release reclaims the shared pair too.
func TestEngine_ReleaseCancelledArtifacts_RetainsSharedMetadataWhileTheSchemaIsBusy(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const cancelled = "orders"
	const live = "customers"
	seeded := []string{
		cancelled,
		utils.NewTableName(cancelled),
		utils.CheckpointTableName(cancelled),
		live,
		utils.NewTableName(live),
		utils.CheckpointTableName(live),
		sharedCheckpointTable,
		deferredCutoverSentinelTable,
	}
	releaseTestCleanup(t, db, seeded...)
	for _, name := range seeded {
		seedArtifact(t, db, name, 1)
	}

	eng := New(Config{})
	req := &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{cancelled},
		Credentials: &engine.Credentials{DSN: dsn},
	}

	result, err := eng.ReleaseCancelledArtifacts(t.Context(), req)
	require.NoError(t, err, "ReleaseCancelledArtifacts()")

	assert.ElementsMatch(t, []string{
		"testdb." + sharedCheckpointTable,
		"testdb." + deferredCutoverSentinelTable,
	}, result.Retained)
	assert.NotEmpty(t, result.RetainedReason,
		"an operator reclaiming these by hand has to be told why they are still there")
	for _, survivor := range []string{sharedCheckpointTable, deferredCutoverSentinelTable} {
		assert.True(t, tableExists(t, db, survivor),
			"%s may belong to the live schema change, so it must survive", survivor)
	}

	// Retention is scoped to what another schema change could own. Everything
	// derived from the cancelled change's own tables is still reclaimed.
	assert.Equal(t, []string{"testdb." + utils.CheckpointTableName(cancelled)}, result.Discarded)
	require.Len(t, result.Preserved, 1)
	assert.Equal(t, "testdb."+utils.NewTableName(cancelled), result.Preserved[0].Source)

	for _, name := range []string{utils.NewTableName(live), utils.CheckpointTableName(live)} {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE %s", sqlescape.EscapeIdentifier(name)))
		require.NoError(t, err, "drop %s", name)
	}
	seedArtifact(t, db, utils.CheckpointTableName(cancelled), 1)

	result, err = eng.ReleaseCancelledArtifacts(t.Context(), req)
	require.NoError(t, err, "ReleaseCancelledArtifacts() against an idle schema")
	assert.Empty(t, result.Retained, "nothing is retained once no other change's artifacts remain")
	assert.Empty(t, result.RetainedReason)
	assert.ElementsMatch(t, []string{
		"testdb." + utils.CheckpointTableName(cancelled),
		"testdb." + sharedCheckpointTable,
		"testdb." + deferredCutoverSentinelTable,
	}, result.Discarded)
}

// pinArtifact makes dropping the named artifact fail, by pointing a foreign key
// at it from a table outside the release. It is how a test stops a release
// part-way at a known step.
func pinArtifact(t *testing.T, db *sql.DB, artifact string) {
	t.Helper()
	const holder = "artifact_pin"
	_, err := db.ExecContext(t.Context(), fmt.Sprintf(
		"CREATE TABLE %s (id INT PRIMARY KEY, FOREIGN KEY (id) REFERENCES %s (id))",
		sqlescape.EscapeIdentifier(holder), sqlescape.EscapeIdentifier(artifact)))
	require.NoError(t, err, "pin artifact %s", artifact)
	// Registered after the release's own cleanup, so it runs first and the
	// pinned artifact can be dropped behind it.
	dropTablesOnCleanup(t, db, holder)
}

// A release that fails after moving the copy into the quarantine still reports
// where the copy went. Reporting only the error would tell an operator the copy
// was left in place, and they would look for it where it no longer is.
func TestEngine_ReleaseCancelledArtifacts_FailureAfterPreservingReportsTheCopy(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "invoices"
	checkpoint := utils.CheckpointTableName(baseTable)
	releaseTestCleanup(t, db, baseTable, checkpoint)
	seedArtifact(t, db, baseTable, 1)
	seedArtifact(t, db, utils.NewTableName(baseTable), 5)
	seedArtifact(t, db, checkpoint, 1)
	pinArtifact(t, db, checkpoint)

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.Error(t, err, "dropping the pinned checkpoint must fail the release")
	assert.Contains(t, err.Error(), "testdb."+checkpoint, "the error must name the artifact it could not drop")
	require.NotNil(t, result, "a release that moved the copy must say so alongside its error")

	quarantined := listQuarantinedTables(t, db)
	require.Len(t, quarantined, 1, "the copy must have reached the quarantine before the failure")
	require.Len(t, result.Preserved, 1)
	assert.Equal(t, "testdb."+utils.NewTableName(baseTable), result.Preserved[0].Source)
	assert.Equal(t, pendingdrops.Database+"."+quarantined[0], result.Preserved[0].Destination)
	assert.Equal(t, 5, quarantinedRowCount(t, db, quarantined[0]), "the copied rows must survive")
	assert.Empty(t, result.Discarded, "the only table it tried to drop was the pinned one")
	assert.True(t, tableExists(t, db, checkpoint), "the pinned checkpoint must still be on the target")
}

// Where the quarantine is off, a release that fails part-way still reports the
// tables it had already dropped, since they are gone either way.
func TestEngine_ReleaseCancelledArtifacts_FailureAfterDroppingReportsTheDrops(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	cleanupPendingDropsDB(t, db)

	const baseTable = "refunds"
	checkpoint := utils.CheckpointTableName(baseTable)
	releaseTestCleanup(t, db, baseTable, checkpoint)
	seedArtifact(t, db, baseTable, 1)
	seedArtifact(t, db, utils.NewTableName(baseTable), 2)
	seedArtifact(t, db, checkpoint, 1)
	pinArtifact(t, db, checkpoint)

	eng := New(Config{DisablePendingDrops: true})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.Error(t, err, "dropping the pinned checkpoint must fail the release")
	require.NotNil(t, result, "a release that dropped tables must say so alongside its error")

	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table was dropped before the failure")
	assert.Equal(t, []string{"testdb." + utils.NewTableName(baseTable)}, result.Discarded)
	assert.Empty(t, result.Preserved)
	assert.True(t, tableExists(t, db, checkpoint), "the pinned checkpoint must still be on the target")
}
