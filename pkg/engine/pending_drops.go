package engine

import (
	"context"
	"errors"
	"time"
)

// PendingDropQuarantine is an optional capability for engines that can move a
// dropped table into a quarantine on its target instead of destroying it, list
// what the quarantine holds, and restore a table from it to the table it was
// moved from. An engine that does not implement it has no quarantine: its
// drops are protected only by the consent gate, and a request to list or
// restore one is refused as unsupported rather than answered as empty.
//
// The quarantine belongs to the target server, not to one database, so a list
// returns the copies of every database the server holds.
type PendingDropQuarantine interface {
	// ListPendingDrops returns every table held in the quarantine of the
	// server creds connect to, newest first.
	ListPendingDrops(ctx context.Context, creds *Credentials) ([]PendingDrop, error)

	// RestorePendingDrop moves one quarantined table back to the table it
	// was moved from. It checks the quarantine's own record of the table
	// against the request first, and refuses with one of the
	// ErrPendingDrop... errors, changing nothing, when the table cannot be
	// restored as asked. The caller holds the apply target, so no apply runs
	// while it restores; the engine keeps its own cleanup off the table.
	RestorePendingDrop(ctx context.Context, req *RestorePendingDropRequest) (*RestorePendingDropResult, error)

	// DropPendingDrop permanently drops one quarantined table whose
	// retention has passed, with the quarantine's record of it. The caller
	// decides which tables are due; the engine checks again, by its own
	// clock and its own record, and refuses with one of the ErrPendingDrop...
	// errors, changing nothing, when the table is not due or not the one the
	// caller read. The engine keeps a restore off the table while it drops.
	DropPendingDrop(ctx context.Context, req *DropPendingDropRequest) (*DropPendingDropResult, error)
}

// The reasons a table is quarantined.
const (
	// PendingDropReasonDrop is a table a DROP TABLE moved.
	PendingDropReasonDrop = "drop"
	// PendingDropReasonCancel is the copy a cancelled schema change left.
	PendingDropReasonCancel = "cancel"
)

// PendingDrop is one table held in a target's quarantine.
type PendingDrop struct {
	// Table is the table's name in the quarantine.
	Table string
	// DropID is the table's drop ID, from NewPendingDropID, or empty for a
	// table quarantined before drop IDs existed.
	DropID string
	// Reason is PendingDropReasonDrop or PendingDropReasonCancel, or empty
	// for a table the quarantine has no record of.
	Reason string
	// QuarantinedAt is when the table was moved, or zero when the engine
	// cannot tell.
	QuarantinedAt time.Time
	// SourceSchema and SourceTable are the table it was moved from, and
	// ApplyIdentifier the apply that moved it, all empty for a table the
	// quarantine has no record of.
	SourceSchema    string
	SourceTable     string
	ApplyIdentifier string
	// Rows and Bytes are the engine's estimates of the table's size.
	Rows  int64
	Bytes int64
}

// RestorePendingDropRequest names a quarantined table and the record of it the
// caller read. The engine refuses when its record no longer says the same.
type RestorePendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the restore
	// is authorized against, which scope the engine's cleanup lock.
	Database    string
	Environment string
	// Table is the table's name in the quarantine.
	Table           string
	SourceSchema    string
	SourceTable     string
	ApplyIdentifier string
	// DropID, when set, is the drop ID the record must carry.
	DropID string
}

// RestorePendingDropResult is what a restore moved.
type RestorePendingDropResult struct {
	// Restored is the table as the quarantine recorded it before the move.
	Restored PendingDrop
	// RecordKept reports that the table was restored but the quarantine's
	// record of it could not be removed.
	RecordKept bool
}

// DropPendingDropRequest names an expired quarantined table and the drop ID
// the caller read for it.
type DropPendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the request
	// came through, which scope the engine's cleanup lock.
	Database    string
	Environment string
	// Table is the table's name in the quarantine.
	Table string
	// DropID is the drop ID the caller read, empty for a table recorded
	// before drop IDs existed or not recorded at all. The record must carry
	// the same.
	DropID string
	// Retention is how long the deployment keeps a quarantined table. A
	// table younger than it is refused.
	Retention time.Duration
}

// DropPendingDropResult is what a drop removed.
type DropPendingDropResult struct {
	// Dropped is the table as the quarantine recorded it before the drop.
	Dropped PendingDrop
	// RecordKept reports that the table was dropped but the quarantine's
	// record of it could not be removed.
	RecordKept bool
}

// The refusals RestorePendingDrop and DropPendingDrop return. An engine wraps its own failure in
// the one that says what kept the table from being restored, so every
// operator surface explains it the same way whatever the engine.
var (
	// ErrPendingDropNotFound is a table the quarantine does not hold.
	ErrPendingDropNotFound = errors.New("no such table in the pending drops quarantine")
	// ErrPendingDropNotRecorded is a table the quarantine holds with no
	// record of where it came from.
	ErrPendingDropNotRecorded = errors.New("the pending drops quarantine has no record of the table")
	// ErrPendingDropRecordChanged is a record that no longer says what the
	// request read.
	ErrPendingDropRecordChanged = errors.New("the pending drops record of the table changed")
	// ErrPendingDropSourceSchemaMissing is a source schema that no longer
	// exists.
	ErrPendingDropSourceSchemaMissing = errors.New("the source schema does not exist")
	// ErrPendingDropSourceTableExists is a source name another table holds.
	ErrPendingDropSourceTableExists = errors.New("a table with the source name already exists")
	// ErrPendingDropCancelledCopy is the copy a cancelled schema change
	// left, which has no table to restore it to.
	ErrPendingDropCancelledCopy = errors.New("the table is what a cancelled schema change left")
	// ErrPendingDropCleanupRunning is a restore or drop that met another
	// holding the quarantine's cleanup lock.
	ErrPendingDropCleanupRunning = errors.New("a pending drops cleanup pass is running")
	// ErrPendingDropAgeUnknown is a table whose quarantine time the engine
	// cannot tell, which is never dropped automatically.
	ErrPendingDropAgeUnknown = errors.New("the quarantine time of the table is unknown")
	// ErrPendingDropNotExpired is a table younger than the retention.
	ErrPendingDropNotExpired = errors.New("the table is younger than the retention")
)
