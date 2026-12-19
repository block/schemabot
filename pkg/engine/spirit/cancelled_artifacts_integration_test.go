//go:build integration

package spirit

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
)

// releaseTestCleanup empties the target and the quarantine after the test. A
// release deliberately leaves the live table behind, and the tests that plan
// against this database expect to find only what they created themselves.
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

// seedArtifact creates an artifact table holding the given number of rows, so
// a test releases a copy that carries data, as a real shadow table does.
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

// Cancelling a schema change that stopped before cutover leaves the shadow
// table it was copying into and the checkpoints describing that copy. A cancel
// is final, so all of it is dropped outright and nothing is moved into the
// pending drops quarantine, and the user's live table is untouched.
func TestEngine_ReleaseCancelledArtifacts_PreCutoverDropsCopy(t *testing.T) {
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

	assert.False(t, quarantineDatabaseExists(t, db), "a cancel moves nothing into the quarantine")

	assert.ElementsMatch(t, []string{
		"testdb." + utils.NewTableName(baseTable),
		"testdb." + utils.CheckpointTableName(baseTable),
		"testdb." + sharedCheckpointTable,
		"testdb." + deferredCutoverSentinelTable,
	}, result.Discarded)
	for _, qualified := range result.Discarded {
		name := strings.TrimPrefix(qualified, "testdb.")
		assert.False(t, tableExists(t, db, name), "artifact should be dropped: %s", qualified)
	}
}

// A schema change cancelled after its tables were swapped leaves both the
// shadow table and the original it replaced. Both are dropped: the cutover
// itself drops the original unless a revert window keeps it, and a cancel is
// refused during a revert window.
func TestEngine_ReleaseCancelledArtifacts_PostCutoverDropsBothCopies(t *testing.T) {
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
	assert.ElementsMatch(t, []string{
		"testdb." + utils.NewTableName(baseTable),
		"testdb." + utils.OldTableName(baseTable),
	}, result.Discarded)
	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table must leave the target")
	assert.False(t, tableExists(t, db, utils.OldTableName(baseTable)), "the swapped-out original must leave the target")
	assert.False(t, quarantineDatabaseExists(t, db), "a cancel moves nothing into the quarantine")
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
	assert.Empty(t, result.Discarded)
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

	assert.Equal(t, []string{"testdb." + utils.NewTableName(named)}, result.Discarded, "only the named table's copy is reclaimed")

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

// A caller that names the same table twice reclaims its artifacts once, and
// reports each artifact it dropped once.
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

	assert.Equal(t, []string{
		"testdb." + utils.NewTableName(baseTable),
		"testdb." + utils.CheckpointTableName(baseTable),
	}, result.Discarded)

	assert.True(t, tableExists(t, db, baseTable), "the live table must be left alone")
	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table must leave the target")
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
	assert.Equal(t, []string{
		"testdb." + utils.NewTableName(cancelled),
		"testdb." + utils.CheckpointTableName(cancelled),
	}, result.Discarded)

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

// A release that fails part-way still reports the tables it had already
// dropped, since they are gone either way. Reporting only the error would tell
// an operator the copy is still on the target.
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

	eng := New(Config{})
	result, err := eng.ReleaseCancelledArtifacts(t.Context(), &engine.ReleaseArtifactsRequest{
		Database:    "testdb",
		Tables:      []string{baseTable},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.Error(t, err, "dropping the pinned checkpoint must fail the release")
	assert.Contains(t, err.Error(), "testdb."+checkpoint, "the error must name the artifact it could not drop")
	require.NotNil(t, result, "a release that dropped tables must say so alongside its error")

	assert.False(t, tableExists(t, db, utils.NewTableName(baseTable)), "the shadow table was dropped before the failure")
	assert.Equal(t, []string{"testdb." + utils.NewTableName(baseTable)}, result.Discarded)
	assert.True(t, tableExists(t, db, checkpoint), "the pinned checkpoint must still be on the target")
}
