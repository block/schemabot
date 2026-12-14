//go:build integration

package pendingdrops

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An operator lists a server's quarantined tables to find one to restore. The
// list pairs each copy with the table and apply the quarantine log records for
// it, shows newest first, leaves out the log itself and records whose copy
// never arrived, and still shows a copy the log has no record of, last when
// its age is unknown.
func TestListPairsCopiesWithTheirRecordedSource(t *testing.T) {
	db := setupQuarantineTest(t)

	copies, err := List(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, copies, "a server without the pending drops database has no copies")

	now := time.Now().UTC().Truncate(time.Millisecond)
	older := recordQuarantine(t, db, "apply-a", "orders", now.Add(-48*time.Hour))
	createRecordedCopy(t, db, older)
	newer := recordQuarantine(t, db, "apply-b", "orders", now.Add(-time.Hour))
	createRecordedCopy(t, db, newer)
	recordQuarantine(t, db, "apply-c", "never_arrived", now)
	unrecorded := createQuarantinedTable(t, db, "_users_new", now.Add(-2*time.Hour))
	createUnparseableQuarantineTable(t, db, "hand_made")
	_, err = db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET `"+recordedColumn+"` = 1 WHERE quarantine_table = ?", newer)
	require.NoError(t, err, "a control plane records the newer copy")

	copies, err = List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, copies, 4)

	assert.Equal(t, Copy{Table: newer, DropID: recordedDropID(t, db, newer), QuarantinedAt: now.Add(-time.Hour), SourceSchema: "testdb", SourceTable: "orders", ApplyIdentifier: "apply-b", Recorded: true},
		withoutSize(copies[0]), "a copy a control plane recorded says so")
	assert.Regexp(t, `^drop-[0-9a-f]{16}$`, copies[0].DropID, "a recorded copy carries its drop identifier")
	assert.Equal(t, Copy{Table: unrecorded, QuarantinedAt: now.Add(-2 * time.Hour)}, withoutSize(copies[1]),
		"a copy the log has no record of is still listed, with no source")
	assert.Equal(t, Copy{Table: older, DropID: recordedDropID(t, db, older), QuarantinedAt: now.Add(-48 * time.Hour), SourceSchema: "testdb", SourceTable: "orders", ApplyIdentifier: "apply-a"},
		withoutSize(copies[2]))
	assert.NotEqual(t, copies[0].DropID, copies[2].DropID, "each copy has its own drop identifier")
	assert.Equal(t, Copy{Table: "hand_made"}, withoutSize(copies[3]), "a copy whose age is unknown is listed last")

	assert.Equal(t, now.Add(-time.Hour).Add(DefaultRetention), copies[0].ExpiresAt(DefaultRetention))
	assert.True(t, copies[3].ExpiresAt(DefaultRetention).IsZero(), "the cleaner never drops a copy whose age is unknown")
	assert.True(t, copies[0].ExpiresAt(0).IsZero(), "an unknown retention has no expiry")
}

// An account that can read the application schema but not the pending drops
// database sees no copies in information_schema. The list fails instead of
// reporting an empty quarantine, so the operator does not conclude a dropped
// table is gone.
func TestListFailsWhenTheAccountCannotReadThePendingDropsDatabase(t *testing.T) {
	db := setupQuarantineTest(t)
	createRecordedCopy(t, db, recordQuarantine(t, db, "apply-a", "orders", time.Now().UTC()))

	for _, stmt := range []string{
		"DROP USER IF EXISTS 'pd_list_reader'@'%'",
		"CREATE USER 'pd_list_reader'@'%' IDENTIFIED BY 'reader'",
		"GRANT SELECT ON `testdb`.* TO 'pd_list_reader'@'%'",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	cfg, err := mysql.ParseDSN(sharedDSN)
	require.NoError(t, err)
	cfg.User, cfg.Passwd = "pd_list_reader", "reader"
	reader, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	require.NoError(t, reader.PingContext(t.Context()))

	_, err = List(t.Context(), reader)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read _pending_drops.schemabot_quarantine_log")
}

// createRecordedCopy creates the copy a quarantine log record names.
func createRecordedCopy(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT)", Database, name))
	require.NoError(t, err, "create recorded copy")
}

// recordedDropID reads the drop identifier the quarantine log records for the
// copy named name.
func recordedDropID(t *testing.T, db *sql.DB, name string) string {
	t.Helper()
	var dropID sql.NullString
	err := db.QueryRowContext(t.Context(),
		fmt.Sprintf("SELECT drop_identifier FROM `%s`.`%s` WHERE quarantine_table = ?", Database, LogTable), name).Scan(&dropID)
	require.NoError(t, err, "read the drop identifier of %s", name)
	return dropID.String
}

func withoutSize(c Copy) Copy {
	c.Rows, c.Bytes = 0, 0
	return c
}
