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

	// DropPendingDrop drops one expired copy from the quarantine, under the
	// lock every move, restore and settle on the server takes. When the copy
	// cannot be dropped, it changes nothing and returns a
	// *PendingDropRefusedError whose reason is one of the ErrPendingDrop...
	// errors. It returns a result whenever it reached the server, with an
	// error too when it refused, so the caller always learns the server it
	// reached.
	DropPendingDrop(ctx context.Context, req *DropPendingDropRequest) (*DropPendingDropResult, error)

	// SettlePendingDrop reads what became of one table's move, under the
	// same server lock, and concludes that it landed, never ran, or lost its
	// copy outside SchemaBot. A landed move's copy is marked recorded when
	// the request asks, so the caller's drivers can drop it. In final mode a move that has
	// not run is fenced. A fence covers only a move that starts after it
	// and reads the fence; a rename the server already has queued can still
	// land, so the caller settles again before it treats the move as never
	// run for good. A settle with no
	// move left to settle, or that meets the lock held, changes nothing and
	// returns a *PendingDropRefusedError. It returns a result whenever it
	// reached the server, with an error too when it refused.
	SettlePendingDrop(ctx context.Context, req *SettlePendingDropRequest) (*SettlePendingDropResult, error)

	// PrunePendingDropRecords deletes the quarantine's records of copies the
	// caller has finished with, under the same server lock. It deletes a
	// record only when a restore or drop finished with its copy or the copy
	// is gone, and keeps any other, saying why. A prune the deployment's
	// cleanup does not allow, or that meets the lock held, changes nothing
	// and returns a *PendingDropRefusedError. It returns a result whenever it
	// reached the server, with an error too when it refused. A prune that
	// fails part-way returns the records it finished with the error, in
	// request order: their outcomes are final, and the records after them
	// are untouched and safe to name again. A request names at most
	// MaxPrunePendingDropRecords records.
	PrunePendingDropRecords(ctx context.Context, req *PrunePendingDropRecordsRequest) (*PrunePendingDropRecordsResult, error)
}

// PendingDrop is one table held in a target's quarantine.
type PendingDrop struct {
	// QuarantineNamespace is the namespace that holds the table, and Table its
	// name there.
	QuarantineNamespace string
	Table               string
	// DropID is the drop the table belongs to, from NewPendingDropID, or
	// empty for a table the quarantine has no record of.
	DropID string
	// QuarantinedAt is when the table was moved, or zero when the engine
	// cannot tell.
	QuarantinedAt time.Time
	// SourceNamespace and SourceTable are the table it was moved from, and
	// ApplyIdentifier the apply that moved it, all empty for a table the
	// quarantine has no record of.
	SourceNamespace string
	SourceTable     string
	ApplyIdentifier string
	// Rows and Bytes are the engine's estimates of the table's size.
	Rows  int64
	Bytes int64
	// Recorded is true when a control plane recorded the table as a copy it
	// expires itself, so the deployment's expiry drops it.
	Recorded bool
	// NamespaceObjects are the other objects in the table's quarantine
	// namespace, and Dependents the objects that depend on the table, each as
	// the engine describes it. Either keeps a drop of the table from going
	// ahead. Both are empty on an engine whose drop refuses on neither.
	NamespaceObjects []string
	Dependents       []string
	// BlockersReported is true when the engine read NamespaceObjects and
	// Dependents, so empty lists mean nothing keeps the table.
	BlockersReported bool
}

// MovedCopy is one table a schema change moved into its target's quarantine
// instead of dropping it: where the table was, where its data is now, and the
// drop it belongs to. An engine reports a copy only once the move has landed,
// so each one is a table SchemaBot holds the data of.
type MovedCopy struct {
	SourceNamespace     string
	SourceTable         string
	QuarantineNamespace string
	QuarantineTable     string
	// DropID is the drop the copy belongs to, from PendingDropID, or empty
	// when the schema change names no apply to derive one from.
	DropID string
	// QuarantinedAt is when the copy was made, read from the timestamp its
	// name carries, or zero when the engine cannot tell.
	QuarantinedAt time.Time
	// ExpiresAt is when the deployment that holds the copy may drop it: the
	// quarantine time plus the deployment's retention. It is zero when either
	// is unknown. Engines leave it zero; the deployment's client sets it.
	ExpiresAt time.Time
}

// RestorePendingDropRequest names a drop and the namespaces its copies may
// be restored into.
type RestorePendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the restore
	// is authorized against.
	Database    string
	Environment string
	// DropID is the drop to restore.
	DropID string
	// Namespaces are the source namespaces the target serves, when the caller
	// maps them itself, as schema overrides do. Only copies from these
	// namespaces are checked or restored. When the list is empty, the engine
	// works out the namespaces the target serves, and a target that serves
	// none restores nothing.
	Namespaces []string
	// CheckOnly checks that every copy can be restored and renames nothing.
	CheckOnly bool
	// Tables, when set, are the quarantine names a check returned. The
	// restore refuses when the copies it finds are no longer those.
	Tables []string
	// QuarantineNamespaces are the quarantine namespaces of the copies a
	// check returned, in the order of Tables, so each copy is named by its
	// namespace and table together. Empty from a caller that predates them.
	QuarantineNamespaces []string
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

// PendingDropsCleanup is what the deployment that executes against a target
// does with a quarantined copy once its retention expires.
type PendingDropsCleanup int

const (
	// PendingDropsCleanupUnreported is a deployment that does not say. It
	// drops nothing.
	PendingDropsCleanupUnreported PendingDropsCleanup = iota
	// PendingDropsCleanupDrops drops expired copies.
	PendingDropsCleanupDrops
	// PendingDropsCleanupDryRun logs expired copies and keeps them.
	PendingDropsCleanupDryRun
	// PendingDropsCleanupOff drops nothing.
	PendingDropsCleanupOff
)

// DropPendingDropRequest names one expired copy to drop and the policy of the
// deployment that governs it.
type DropPendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the drop is
	// authorized against.
	Database    string
	Environment string
	// SourceNamespace is the namespace the copy came from, as the move
	// reported it, QuarantineNamespace and Table where the quarantine holds
	// it, and DropID the drop the caller expects it to belong to.
	// QuarantineNamespace is empty from a caller that predates it.
	SourceNamespace     string
	QuarantineNamespace string
	Table               string
	DropID              string
	// Retention is how long the deployment keeps a copy, and Cleanup what it
	// does with one past it. Only PendingDropsCleanupDrops drops.
	Retention time.Duration
	Cleanup   PendingDropsCleanup
	// ExpectedServerIdentity, when set, is the server the caller expects the
	// copy to be on. The drop refuses, changing nothing, on any other server.
	ExpectedServerIdentity string
}

// DropPendingDropResult is what a drop removed.
type DropPendingDropResult struct {
	// ServerIdentity names the server the drop reached.
	ServerIdentity string
	// Copy is the copy, as the quarantine recorded it.
	Copy PendingDrop
	// AlreadyDropped reports a copy an earlier drop removed, as a retry after
	// a lost response or a crash finds.
	AlreadyDropped bool
	// LogRecordKept reports a dropped copy whose quarantine record could not
	// be marked dropped.
	LogRecordKept bool
}

// The reasons DropPendingDrop refuses, besides ErrPendingDropNotFound and
// ErrPendingDropCleanupRunning, which it shares with RestorePendingDrop.
var (
	// ErrPendingDropRecordChanged is a copy the quarantine no longer records
	// as the caller's recorded copy of the drop, or a move a settle finds
	// already acted on. A restore refuses with it too when a copy's record
	// changes before the restore can mark it restored.
	ErrPendingDropRecordChanged = errors.New("the quarantine no longer records the copy as expected")
	// ErrPendingDropAgeUnknown is a copy whose age the quarantine cannot
	// tell, which is never dropped automatically.
	ErrPendingDropAgeUnknown = errors.New("the copy's age is unknown")
	// ErrPendingDropNotExpired is a copy younger than the retention, by the
	// target's clock.
	ErrPendingDropNotExpired = errors.New("the copy has not passed its retention")
	// ErrPendingDropCleanupOff is a deployment that drops no expired copy.
	ErrPendingDropCleanupOff = errors.New("pending drops cleanup is off for this deployment")
	// ErrPendingDropCleanupDryRun is a deployment that logs expired copies
	// and keeps them.
	ErrPendingDropCleanupDryRun = errors.New("pending drops cleanup is a dry run for this deployment")
	// ErrPendingDropCopyPresent is a record a prune keeps because its copy
	// is still in the quarantine and nothing has finished with it.
	ErrPendingDropCopyPresent = errors.New("the copy is still in the quarantine")
	// ErrPendingDropServerChanged is a target that reached a server other
	// than the one the caller expects to hold the copy.
	ErrPendingDropServerChanged = errors.New("the target reached a server other than the expected one")
	// ErrPendingDropRestored is a copy a restore renamed back to its source,
	// as the quarantine records.
	ErrPendingDropRestored = errors.New("a restore renamed the copy back to its source")
	// ErrPendingDropNamespaceHoldsOtherObjects is a copy whose quarantine
	// namespace holds objects the quarantine did not put there, so the copy
	// is left as it is.
	ErrPendingDropNamespaceHoldsOtherObjects = errors.New("the copy's quarantine namespace holds other objects")
	// ErrPendingDropHasDependents is a copy another object, such as a view,
	// depends on, so dropping it would remove or break that object.
	ErrPendingDropHasDependents = errors.New("another object depends on the copy")
)

// PendingDropSettleMode says what a settle may conclude about a move that
// has not run.
type PendingDropSettleMode int

const (
	// PendingDropSettleResume is the read of a driver that takes over a live
	// apply. It writes no fence, because the apply's replay still owns the
	// move.
	PendingDropSettleResume PendingDropSettleMode = iota + 1
	// PendingDropSettleFinal is the read made before an apply settles, or
	// after it did. It fences a move that has not run.
	PendingDropSettleFinal
)

// PendingDropSettleOutcome is what a settle concluded about a move.
type PendingDropSettleOutcome int

const (
	// PendingDropSettleMoved is a move that landed. Its copy is now recorded.
	PendingDropSettleMoved PendingDropSettleOutcome = iota + 1
	// PendingDropSettleNeverMoved is a move whose rename never ran.
	PendingDropSettleNeverMoved
	// PendingDropSettleMissing is a move whose copy and source table are both
	// gone, removed outside SchemaBot.
	PendingDropSettleMissing
)

// SettlePendingDropRequest names one table's move by the drop that made it.
type SettlePendingDropRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the settle
	// is authorized against.
	Database    string
	Environment string
	// SourceNamespace and SourceTable name the table the move took, as the move
	// reported it, and DropID the drop it belonged to. OperationKey names
	// the operation that ran the move, which routes the settle on an engine
	// that runs one target's operations on several servers.
	SourceNamespace string
	SourceTable     string
	OperationKey    string
	DropID          string
	Mode            PendingDropSettleMode
	// Record marks the quarantine log record of a move that landed recorded,
	// so the caller's drivers can drop its copy. Only a caller whose
	// plane expires recorded copies sets it.
	Record bool
	// ExpectedServerIdentity, when set, is the server identity the caller
	// expects the move's server to have. The settle is refused with
	// ErrPendingDropServerChanged, changing nothing, when the target reaches
	// another server.
	ExpectedServerIdentity string
}

// SettlePendingDropResult is what a settle concluded.
type SettlePendingDropResult struct {
	// ServerIdentity names the server the settle reached.
	ServerIdentity string
	Outcome        PendingDropSettleOutcome
	// Copy is the copy a landed move made. It is zero for any other outcome.
	Copy PendingDrop
	// Fenced reports that this settle wrote or marked the fence. A fence
	// covers only a move that starts after it and reads the fence.
	Fenced bool
}

// PendingDropRecord names one record of a target's quarantine by its copy
// and the drop the caller expects it to belong to. QuarantineNamespace is the
// namespace that holds the copy, empty from a caller that predates it.
type PendingDropRecord struct {
	QuarantineNamespace string
	Table               string
	DropID              string
}

// MaxPrunePendingDropRecords is the most records one prune may name, so one
// call holds the server's cleanup lock for a bounded time. A caller with more
// records splits them across calls.
const MaxPrunePendingDropRecords = 500

// PrunePendingDropRecordsRequest names the records of copies the caller has
// finished with, and the policy of the deployment that governs them. It
// names at most MaxPrunePendingDropRecords records.
type PrunePendingDropRecordsRequest struct {
	Credentials *Credentials
	// Database and Environment are the database and environment the prune
	// is authorized against.
	Database    string
	Environment string
	Records     []PendingDropRecord
	// Cleanup is what the deployment does with an expired copy. Only
	// PendingDropsCleanupDrops prunes, so a deployment that keeps its copies
	// keeps their records too.
	Cleanup PendingDropsCleanup
}

// PendingDropPruneOutcome is what a prune did with one record.
type PendingDropPruneOutcome int

const (
	// PendingDropPruneDeleted is a record the prune deleted.
	PendingDropPruneDeleted PendingDropPruneOutcome = iota + 1
	// PendingDropPruneAlreadyGone is a record the quarantine no longer
	// holds, as a retry after a lost response finds.
	PendingDropPruneAlreadyGone
	// PendingDropPruneKept is a record the prune left, for its reason.
	PendingDropPruneKept
)

// PrunedPendingDropRecord is what a prune did with one record.
type PrunedPendingDropRecord struct {
	Record  PendingDropRecord
	Outcome PendingDropPruneOutcome
	// Reason says why a kept record was kept: a *PendingDropRefusedError
	// whose reason is ErrPendingDropRecordChanged or
	// ErrPendingDropCopyPresent.
	Reason error
}

// PrunePendingDropRecordsResult reports each record in the order the
// request named them. With an error that is not a refusal, it holds only the
// records the prune finished with before it failed.
type PrunePendingDropRecordsResult struct {
	// ServerIdentity names the server the prune reached.
	ServerIdentity string
	Records        []PrunedPendingDropRecord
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
	// ErrPendingDropSourceTableExists is a name the restored table needs, its
	// own or one that moves with it, that the source schema already holds.
	ErrPendingDropSourceTableExists = errors.New("the source schema already holds a name the restored table needs")
	// ErrPendingDropCleanupRunning is a restore or drop that met another
	// pending drops operation, or an older release's cleaner, holding the
	// server's lock.
	ErrPendingDropCleanupRunning = errors.New("another pending drops operation holds the server lock")
)

// PendingDropRefusedError is a restore or drop the engine refused. Reason is one of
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
