package engine

import (
	"context"
	"errors"
	"time"
)

// PendingDropQuarantine is an optional capability for engines that can move a
// dropped table into a quarantine on its target instead of destroying it, list
// what the quarantine holds, and restore a drop from it to the tables it was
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

	// RestorePendingDrop checks, or moves back, the copies of one drop that
	// come from the request's schemas. When a copy cannot be restored as
	// asked, it changes nothing and returns a *PendingDropRefusedError whose
	// reason is one of the ErrPendingDrop... errors. It returns a result
	// whenever it reached the server, with an error too when it refused or
	// renamed only part of the drop, so the caller always learns the server
	// it reached and what moved. The caller holds the apply target, so no
	// apply runs while it restores; the engine keeps its own cleanup off the
	// copies.
	RestorePendingDrop(ctx context.Context, req *RestorePendingDropRequest) (*RestorePendingDropResult, error)
}

// PendingDrop is one table held in a target's quarantine.
type PendingDrop struct {
	// QuarantineSchema is the schema that holds the table, and Table its
	// name there.
	QuarantineSchema string
	Table            string
	// DropID is the drop the table belongs to, from NewPendingDropID, or
	// empty for a table the quarantine has no record of.
	DropID string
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

// MovedCopy is one table a schema change moved into its target's quarantine
// instead of dropping it: where the table was, where its data is now, and the
// drop it belongs to. An engine reports a copy only once the move has landed,
// so each one is a table SchemaBot holds the data of.
type MovedCopy struct {
	SourceSchema     string
	SourceTable      string
	QuarantineSchema string
	QuarantineTable  string
	// DropID is the drop the copy belongs to, from PendingDropID, or empty
	// when the schema change names no apply to derive one from.
	DropID string
	// QuarantinedAt is when the copy was made, read from the timestamp its
	// name carries, or zero when the engine cannot tell.
	QuarantinedAt time.Time
}

// RestorePendingDropRequest names a drop and the schemas its copies may be
// restored into.
type RestorePendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the restore
	// is authorized against.
	Database    string
	Environment string
	// DropID is the drop to restore.
	DropID string
	// Schemas are the source schemas the target serves, when the caller maps
	// them itself, as schema overrides do. Only copies from these schemas are
	// checked or restored. When the list is empty, the engine works out the
	// schemas the target serves, and a target that serves none restores
	// nothing.
	Schemas []string
	// CheckOnly checks that every copy can be restored and renames nothing.
	CheckOnly bool
	// Tables, when set, are the quarantine names a check returned. The
	// restore refuses when the copies it finds are no longer those.
	Tables []string
}

// RestorePendingDropResult is what a restore checked or moved.
type RestorePendingDropResult struct {
	// ServerIdentity names the server the restore reached, so a caller that
	// reaches one server through two targets restores it once.
	ServerIdentity string
	// Copies are the copies checked, or with CheckOnly unset, restored, as
	// the quarantine recorded them before the move.
	Copies []PendingDrop
	// Incomplete reports a restore that renamed some copies and then failed;
	// Failed is the copy it stopped at, which is still quarantined.
	Incomplete bool
	Failed     PendingDrop
	// LogRecordsKept are the restored tables whose quarantine records could
	// not be removed.
	LogRecordsKept []string
	// AlreadyRestored are copies an earlier restore of the drop moved back.
	AlreadyRestored []PendingDrop
}

// The reasons RestorePendingDrop refuses. An engine wraps its own failure in
// the one that says what kept the drop from being restored, so every operator
// surface explains it the same way whatever the engine.
var (
	// ErrPendingDropNotFound is a drop with no copy in the quarantine.
	ErrPendingDropNotFound = errors.New("no copy of the drop is in the pending drops quarantine")
	// ErrPendingDropCopiesChanged is a drop whose copies are no longer the
	// ones a check returned.
	ErrPendingDropCopiesChanged = errors.New("the copies of the drop changed since they were checked")
	// ErrPendingDropDuplicateCopies is a schema that holds two copies of the
	// drop, so the engine cannot tell which to restore.
	ErrPendingDropDuplicateCopies = errors.New("the schema holds more than one copy of the drop")
	// ErrPendingDropSourceSchemaMissing is a source schema that no longer
	// exists.
	ErrPendingDropSourceSchemaMissing = errors.New("the source schema does not exist")
	// ErrPendingDropSourceTableExists is a source name another table holds.
	ErrPendingDropSourceTableExists = errors.New("a table with the source name already exists")
	// ErrPendingDropCleanupRunning is a restore that met a cleanup pass.
	ErrPendingDropCleanupRunning = errors.New("a pending drops cleanup pass is running")
)

// PendingDropRefusedError is a restore the engine refused. Reason is one of
// the ErrPendingDrop... refusals, and Copy the copy it is about, when the
// refusal names one.
type PendingDropRefusedError struct {
	Reason error
	Copy   PendingDrop
	// Cause is the engine's own error, kept for the logs.
	Cause error
}

func (e *PendingDropRefusedError) Error() string {
	if e.Cause == nil {
		return e.Reason.Error()
	}
	return e.Cause.Error()
}

// Unwrap returns both the refusal and its cause, so errors.Is matches either.
func (e *PendingDropRefusedError) Unwrap() []error { return []error{e.Reason, e.Cause} }
