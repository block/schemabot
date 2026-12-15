package storage

import (
	"context"
	"errors"
	"slices"
	"time"
)

// ErrPendingDropLeaseLost reports that a pending drop's lease no longer
// belongs to the driver that wrote with it: it expired and another driver
// claimed the drop. The write changed nothing.
var ErrPendingDropLeaseLost = errors.New("pending drop lease lost")

// PendingDropRequest is the operator request a pending drop holds open.
type PendingDropRequest string

const (
	// PendingDropRequestNone means no request is open.
	PendingDropRequestNone PendingDropRequest = "none"
	// PendingDropRequestRestore asks the driver to restore every copy.
	PendingDropRequestRestore PendingDropRequest = "restore"
)

// PendingDropTargetState is where one copy of a pending drop stands.
type PendingDropTargetState string

const (
	// PendingDropTargetExpected is written with the apply, before its DROP
	// phase runs: the copy is expected but not yet seen on the target.
	PendingDropTargetExpected PendingDropTargetState = "expected"
	// PendingDropTargetQuarantined means the target holds the copy.
	PendingDropTargetQuarantined PendingDropTargetState = "quarantined"
	// PendingDropTargetNeverMoved means the table never left its source on
	// this target.
	PendingDropTargetNeverMoved PendingDropTargetState = "never_moved"
	// PendingDropTargetRestored means the target renamed the copy back.
	PendingDropTargetRestored PendingDropTargetState = "restored"
	// PendingDropTargetDropped means the target dropped the copy past
	// retention.
	PendingDropTargetDropped PendingDropTargetState = "dropped"
	// PendingDropTargetMissing means the target answered and holds no copy,
	// and its log shows neither a restore nor a drop. A copy whose log shows a
	// restore is PendingDropTargetRestored.
	PendingDropTargetMissing PendingDropTargetState = "missing"
)

// PendingDropArm is the kind of work a driver claims a pending drop for.
type PendingDropArm string

const (
	// PendingDropArmConfirm claims a drop whose apply has settled, whose
	// DROP TABLE tasks are terminal, and which still has an expected copy.
	PendingDropArmConfirm PendingDropArm = "confirm"
	// PendingDropArmExpiry claims a drop with no open request that has a
	// quarantined copy due for its drop: see PendingDropTarget.ExpiryDue.
	PendingDropArmExpiry PendingDropArm = "expiry"
)

// Outcomes a driver records on a copy that a target call left in place. A
// target refusal is recorded by the refusal's own name.
const (
	// PendingDropOutcomeCleanupOff is the refusal of a deployment whose
	// cleanup is off.
	PendingDropOutcomeCleanupOff = "CLEANUP_OFF"
	// PendingDropOutcomeCleanupDryRun is the refusal of a deployment whose
	// cleanup is a dry run.
	PendingDropOutcomeCleanupDryRun = "CLEANUP_DRY_RUN"
	// PendingDropOutcomeRecordChanged is the refusal of a target whose log no
	// longer records the copy as this drop's.
	PendingDropOutcomeRecordChanged = "RECORD_CHANGED"
	// PendingDropOutcomeUnimplemented is a data plane that predates the call.
	PendingDropOutcomeUnimplemented = "UNIMPLEMENTED"
	// PendingDropOutcomeAgeUnknown is the refusal of a target whose copy's
	// name carries no quarantine time, so it is never dropped automatically.
	PendingDropOutcomeAgeUnknown = "AGE_UNKNOWN"
	// PendingDropOutcomeNoRetention is the refusal of a deployment that drops
	// expired copies but reports no retention.
	PendingDropOutcomeNoRetention = "NO_RETENTION"
	// PendingDropOutcomeNoQuarantine is a target whose engine has no pending
	// drops quarantine.
	PendingDropOutcomeNoQuarantine = "NO_QUARANTINE"
	// PendingDropOutcomeRestored is the refusal of a target whose copy a
	// restore renamed back to its source.
	PendingDropOutcomeRestored = "RESTORED"
	// PendingDropOutcomeNamespaceHoldsOtherObjects is the refusal of a target
	// whose copy shares its quarantine namespace with other objects.
	PendingDropOutcomeNamespaceHoldsOtherObjects = "NAMESPACE_HOLDS_OTHER_OBJECTS"
	// PendingDropOutcomeCopyHasDependents is the refusal of a target where
	// another object depends on the copy.
	PendingDropOutcomeCopyHasDependents = "COPY_HAS_DEPENDENTS"
	// PendingDropOutcomeError is a call that failed without an answer.
	PendingDropOutcomeError = "ERROR"
)

const (
	// PendingDropRetryAfter is how long a copy a driver just called its
	// target for waits before a claim takes it again. It is longer than the
	// claim poll, so a target that refused a copy, such as one whose clock
	// says the copy has not yet expired, is asked again every few minutes
	// rather than on every poll of every server process. A copy whose drop
	// another object blocks waits only this long too, so a drop goes ahead
	// within minutes of the operator removing the object.
	PendingDropRetryAfter = 5 * time.Minute
	// PendingDropBackoff is how long a copy waits after an outcome that a
	// later poll would only repeat: the deployment's cleanup is off or a dry
	// run or reports no retention, the target has no quarantine, the log no
	// longer records the copy as this drop's, the copy's age is unknown, or
	// the data plane predates the call. Each changes only when an operator
	// changes the deployment or the record.
	PendingDropBackoff = 6 * time.Hour
)

// PendingDropBackoffOutcomes are the outcomes that wait PendingDropBackoff
// rather than PendingDropRetryAfter.
var PendingDropBackoffOutcomes = []string{
	PendingDropOutcomeCleanupOff,
	PendingDropOutcomeCleanupDryRun,
	PendingDropOutcomeRecordChanged,
	PendingDropOutcomeUnimplemented,
	PendingDropOutcomeAgeUnknown,
	PendingDropOutcomeNoRetention,
	PendingDropOutcomeNoQuarantine,
}

// PendingDrop is one table an apply drops, tracked from the apply's admission
// until every copy of it is settled. It is the unit a driver claims.
type PendingDrop struct {
	ID int64
	// DropIdentifier is the drop ID, the same on every target: see
	// engine.PendingDropID.
	DropIdentifier string
	// ApplyID is applies.id of the apply that drops the table.
	ApplyID      int64
	Database     string
	DatabaseType string
	Environment  string
	// SchemaName is the canonical schema the table is dropped from, as the
	// plan names it. It is empty for an engine whose tables have no schema.
	SchemaName string
	TableName  string

	Request     PendingDropRequest
	RequestedBy string
	RequestedAt *time.Time

	LeaseOwner     string
	LeaseToken     string
	LeaseHeartbeat *time.Time

	CreatedAt time.Time
	UpdatedAt time.Time
}

// LogAttrs returns the triage attributes of a pending drop log line.
func (d *PendingDrop) LogAttrs() []any {
	if d == nil {
		return nil
	}
	return []any{
		"drop_id", d.DropIdentifier,
		"database", d.Database,
		"database_type", d.DatabaseType,
		"environment", d.Environment,
		"schema", d.SchemaName,
		"table", d.TableName,
	}
}

// PendingDropTarget is one copy of a pending drop: one apply operation's
// table on one target.
type PendingDropTarget struct {
	ID            int64
	PendingDropID int64
	// Deployment is the deployment the apply ran this target on, whose
	// retention and cleanup mode govern the copy.
	Deployment string
	Target     string
	// OperationKey tells apart the operations of a keyed or sharded apply
	// that run against one target, each on a physical schema of its own.
	OperationKey string
	// SourceNamespace is the physical namespace the copy came from, recorded at
	// confirm.
	SourceNamespace string
	// QuarantineNamespace and QuarantineTable are where the target's quarantine
	// holds the copy, once confirmed. QuarantineNamespace is empty for a copy
	// recorded before it was kept.
	QuarantineNamespace string
	QuarantineTable     string
	// QuarantinedAt is the time in the copy's name, once confirmed.
	QuarantinedAt *time.Time
	// RetentionSeconds is the deployment's retention as it last reported it.
	RetentionSeconds int64
	State            PendingDropTargetState
	// Outcome is the target's last answer for this copy: a skip reason or a
	// refusal code.
	Outcome        string
	OutcomeAt      *time.Time
	RecordPrunedAt *time.Time

	CreatedAt time.Time
	UpdatedAt time.Time
}

// PendingDropStore holds the pending drops the admitting plane tracks. Only
// the plane that admits an apply writes its rows, in the transaction that
// creates the apply, and a driver changes a drop's target rows only under the
// drop's lease.
type PendingDropStore interface {
	// Get returns the pending drop with dropID, or nil when there is none.
	Get(ctx context.Context, dropID string) (*PendingDrop, error)

	// ListByApply returns the pending drops of an apply, oldest first.
	ListByApply(ctx context.Context, applyID int64) ([]*PendingDrop, error)

	// ListTargets returns the copies of a pending drop, in the order they
	// were written.
	ListTargets(ctx context.Context, pendingDropID int64) ([]*PendingDropTarget, error)

	// ClaimNext claims, for owner, the pending drop with the lowest ID above
	// after that arm has work for and no live lease holds. It returns nil when
	// there is none. A pass that passes the ID of each drop it claims as the
	// next after claims every drop at most once, so a drop that stays due
	// never keeps the pass from the drops behind it.
	ClaimNext(ctx context.Context, owner string, arm PendingDropArm, after int64) (*PendingDrop, error)

	// Heartbeat renews drop's lease. It returns ErrPendingDropLeaseLost when
	// the lease is no longer drop's.
	Heartbeat(ctx context.Context, drop *PendingDrop) error

	// Release gives up drop's lease. A lease that is no longer drop's is
	// left as it is.
	Release(ctx context.Context, drop *PendingDrop) error

	// UpdateTarget writes target's state, outcome, and confirmed fields under
	// drop's lease. It returns ErrPendingDropLeaseLost, and changes nothing,
	// when the lease is no longer drop's.
	UpdateTarget(ctx context.Context, drop *PendingDrop, target *PendingDropTarget) error
}

// ExpiryDue reports whether the copy is due for its drop at now: it is
// quarantined with a known quarantine time, its retention has passed by that
// time or its deployment has not reported one yet, and the wait after its
// last outcome has passed. The target rechecks the age by its own clock, so a
// copy called due early is only refused. The expiry arm's claim query states
// the same condition.
func (t *PendingDropTarget) ExpiryDue(now time.Time) bool {
	if t.State != PendingDropTargetQuarantined || t.QuarantinedAt == nil {
		return false
	}
	if t.RetentionSeconds > 0 && now.Before(t.QuarantinedAt.Add(time.Duration(t.RetentionSeconds)*time.Second)) {
		return false
	}
	next, ok := t.NextExpiryAttemptAt()
	return !ok || !now.Before(next)
}

// NextExpiryAttemptAt is the earliest a driver tries the copy again after its
// last outcome, and false when the copy has no outcome to wait out.
func (t *PendingDropTarget) NextExpiryAttemptAt() (time.Time, bool) {
	if t.OutcomeAt == nil {
		return time.Time{}, false
	}
	wait := PendingDropRetryAfter
	if slices.Contains(PendingDropBackoffOutcomes, t.Outcome) {
		wait = PendingDropBackoff
	}
	return t.OutcomeAt.Add(wait), true
}
