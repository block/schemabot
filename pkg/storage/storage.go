// Package storage defines the storage interface for SchemaBot.
// Implemented by the MySQL backend (pkg/storage/mysqlstore) and the
// PostgreSQL backend (pkg/storage/postgresstore).
package storage

import (
	"context"
	"errors"
	"time"
)

// ApplyLeaseStaleAfter is how long an apply or apply_operation lease heartbeat
// (updated_at) may go unrefreshed before peer drivers treat the lease as
// expired and reclaim the row for crash recovery. The claim queries in
// mysqlstore derive their SQL staleness window from this constant.
//
// The window is also the driver-side presumed-lost bound: a driver whose
// heartbeats have been failing for this long must assume a peer can already
// have reclaimed the work, stop driving, and stop writing apply state. Storage
// writes remain lease-guarded either way; presuming the lease lost bounds how
// long two drivers can run the same engine work concurrently.
const ApplyLeaseStaleAfter = time.Minute

// MaxApplyLogPurgeBatch is the most entries one
// ApplyLogStore.DeleteForSettledAppliesOlderThan call may delete. The delete
// binds one placeholder per entry, so a ceiling well under the MySQL and
// PostgreSQL placeholder limits keeps one configured value from building a
// statement the server refuses, and it bounds how long one delete holds row
// locks.
const MaxApplyLogPurgeBatch = 10000

// ApplyLogPurgeCursor marks how far a run of
// ApplyLogStore.DeleteForSettledAppliesOlderThan calls has walked through the
// settled applies, in the order the purge takes them. It names the last apply
// whose eligible log entries the walk has finished with, so the next call
// starts after it instead of probing every apply it has already emptied.
//
// The zero value starts the walk at the apply that settled longest ago. A
// caller passes back the cursor the previous call returned and otherwise treats
// it as opaque. Applies whose entries only became eligible behind the cursor,
// such as one a driver still leased when the walk passed it, are found by the
// next walk that starts from the zero value, so a caller goes back to the zero
// value once a walk reaches the end.
type ApplyLogPurgeCursor struct {
	CompletedAt time.Time
	State       string
	ApplyID     int64
}

// IsStart reports whether the cursor starts the walk at the apply that settled
// longest ago.
func (c ApplyLogPurgeCursor) IsStart() bool {
	return c.ApplyID == 0
}

// ApplyDriveStallAfter bounds how long a drive may go without mirroring any
// task progress to storage before its driver presumes the drive goroutine is
// wedged and cancels the run. A healthy drive's poll loop writes every task row
// on every full poll: every tick, except that a drive held at a deferred
// cutover runs its full poll only on a slower refresh interval
// (tern.parkedFullPollInterval). Legitimate silence is therefore far shorter
// than this window, and tightening the window must keep it well above that
// refresh interval. The window is kept generous so slow pre-poll phases (target schema pulls,
// re-planning, engine acceptance) have the full window before their first
// mirror write.
//
// That makes tasks.updated_at the drive's liveness signal, and this the bound
// past which no drive the operator would still let run has spoken for a row.
// The stranded-active reaper derives its own window from it for that reason, so
// the two cannot drift: a row the operator would cancel a drive over is the
// same row the reaper may settle.
//
// The reaper waits a multiple of this window rather than matching it, because
// cancelling a run is recoverable and writing a verdict onto a row is not. Both
// read the same signal; only one of them can be wrong in a way an operator
// cannot undo.
const ApplyDriveStallAfter = 5 * time.Minute

// DefaultMaxDriversPerApply is the per-apply driver cap used when a deployment
// does not configure max_drivers_per_apply.
//
// The cap bounds how many operation leases one apply may hold at once. A wide
// fan-out claims its operations oldest-first like any other work, so without a
// bound a single apply takes every driver on the plane and holds them for as
// long as its slowest operation runs — starving every other database behind it
// with no limit. The cap is what keeps the plane available: capacity always
// remains to claim another tenant's work and to consume control requests.
//
// It gates every claim that starts work — a first start, a resume after a stop,
// and a deferred deploy — and no claim that recovers or controls. That split is
// the whole design: recovering a crashed operation and consuming a stop or
// cancel must never be capped, or the cap wedges the apply it is bounding, while
// leaving any start path uncapped is a way around the bound rather than an
// exception to it. A stop/start cycle is the case that makes this concrete: stop
// moves every pending sibling to stopped at once, so an uncapped resume would
// hand one apply the whole pool for the rest of its rollout.
//
// The count lives in storage, so the cap is plane-wide across pods with no
// extra coordination, and both planes enforce it because both run these claim
// queries against their own storage.
//
// It is deliberately soft, and softer than a ceiling of one over. Claims run at
// READ COMMITTED and count sibling rows rather than the row they lock, so
// concurrent claimers never exclude each other: every driver whose claim reads
// the count before the others commit sees the same pre-claim value and claims on
// it. The transient overshoot is therefore bounded by how many drivers claim in
// that window, not by one. It is self-correcting rather than durable — once
// those leases commit, the next claim counts them and the cap binds — so the
// steady-state occupancy is the cap and the excess drains as operations finish.
// Size the cap for the steady state; do not read it as a hard admission limit
// that some other guard will hold to cap+1. Paying for a hard bound would mean
// serializing every claim behind a per-apply lock, which is the contention the
// cap exists to avoid.
//
// It is configurable because the value only means something relative to a
// plane's pods x drivers: too high and it bounds nothing, too low and a wide
// sharded fan-out serializes. The default suits a plane running the default
// driver count on more than one pod; size it deliberately when either differs.
const DefaultMaxDriversPerApply = 2

// Storage provides access to all stores.
type Storage interface {
	// Locks returns the lock store.
	Locks() LockStore

	// Plans returns the plan store.
	Plans() PlanStore

	// Applies returns the apply store.
	Applies() ApplyStore

	// Tasks returns the task store.
	Tasks() TaskStore

	// ApplyLogs returns the apply logs store.
	ApplyLogs() ApplyLogStore

	// ControlRequests returns the apply control request store.
	ControlRequests() ControlRequestStore

	// ApplyComments returns the apply comment store.
	ApplyComments() ApplyCommentStore

	// PlanComments returns the plan comment store.
	PlanComments() PlanCommentStore

	// ApplyOperations returns the apply-operations store.
	ApplyOperations() ApplyOperationStore

	// Checks returns the check store.
	Checks() CheckStore

	// Settings returns the settings store.
	Settings() SettingsStore

	// Freezes returns the environment freeze store.
	Freezes() FreezeStore

	// FreezeOverrides returns the store of freeze override requests.
	FreezeOverrides() FreezeOverrideStore

	// WebhookEvents returns the durable webhook event inbox store.
	WebhookEvents() WebhookEventStore

	// MergeGateRequests returns the durable merge gate request store.
	MergeGateRequests() MergeGateRequestStore
	// DriverPools returns the driver pool of each server running an operator.
	DriverPools() DriverPoolStore

	// ArtifactReleases returns the artifact releases that left a constraint
	// on a live table, which a later pass retries.
	ArtifactReleases() ArtifactReleaseStore

	// PendingDrops returns the tables admitted applies drop, tracked until
	// every copy of each is settled.
	PendingDrops() PendingDropStore

	// WriteCutoff returns a time on the database's clock that splits row
	// writes by their updated_at: a row whose updated_at is before the
	// returned time was last written before WriteCutoff returned, and a write
	// that starts after it returns stamps updated_at at or after it. Where
	// writes stamp updated_at more coarsely than the clock, it waits for the
	// clock to reach the next stamp value, so it can take up to one stamp
	// interval.
	WriteCutoff(ctx context.Context) (time.Time, error)

	// Ping verifies the database connection is alive.
	Ping(ctx context.Context) error

	// Close closes all underlying connections.
	Close() error
}

// LockStore manages database-level deployment locks.
// Locks prevent concurrent schema changes to the same database.
// Lock key is database:type (not per-environment) to block concurrent changes
// across environments and PRs.
// Methods accepting a *Lock canonicalize its repository, database name, and database type in place before persisting.
type LockStore interface {
	// Acquire attempts to acquire a lock. Returns ErrLockHeld if already held by another owner.
	// If the same owner already holds the lock, this is a no-op (idempotent).
	// When Acquire creates the lock row it sets lock.ID to the new row's ID; a
	// re-acquire leaves lock.ID as passed, so a caller passing a new Lock can
	// tell a row it created (non-zero ID) from one the owner already held.
	Acquire(ctx context.Context, lock *Lock) error

	// AcquireIfPendingPlanID acquires like Acquire, but only while the lock is
	// in the state the caller observed: free when observedPendingPlanID is
	// empty, or held by the same owner with observedPendingPlanID as its
	// pending plan. Any other same-owner state returns ErrLockIntentChanged and
	// leaves the stored pending plan alone, so a command that planned against
	// one intent can never overwrite an intent another command pinned since.
	// A lock released since a non-empty observedPendingPlanID was observed
	// also returns ErrLockIntentChanged and re-creates nothing: the pin the
	// caller planned against is gone. A non-zero lock.ID names the row the
	// caller observed: only that row is re-pinned, and a lock released or
	// replaced since returns ErrLockIntentChanged and is never re-created,
	// whatever pin was observed.
	AcquireIfPendingPlanID(ctx context.Context, lock *Lock, observedPendingPlanID string) error

	// Release releases a lock. Only succeeds if caller is the owner.
	// Returns ErrLockNotOwned if the lock is not owned by the caller.
	Release(ctx context.Context, database, dbType, owner string) error

	// ReleaseByID releases the lock only while the row with the given ID still
	// holds it under the given owner and pending plan, so a caller that
	// authorized the release against the row it read can never delete a newer
	// lock, nor a lock its owner acquired again for a new plan since. It
	// returns ErrLockNotFound when no lock is held, ErrLockReplaced when a
	// different row holds the lock, ErrLockNotOwned when the row is held under
	// another owner, and ErrLockIntentChanged when the row now carries another
	// pending plan.
	ReleaseByID(ctx context.Context, id int64, database, dbType, owner, pendingPlanID string) error

	// ReleaseByIDIfUnused releases the lock like ReleaseByID, and also only
	// while no apply whose outcome can still change records the row as its
	// lock. A stopped apply keeps the lock, since it can be resumed under it,
	// and so does a terminal apply with an operation still in progress. Only
	// applies that record this row count: an apply still running under an
	// older row of the same database, left behind by a force release, does
	// not keep the current owner's lock, so a caller that also refuses while
	// any apply runs on the database checks that itself.
	// The row is held for the decision, so an apply created under the row in
	// a transaction that locks it either commits before the check and keeps
	// the lock, or fails without creating the apply. A create that waited for
	// the release can fail with a deadlock or serialization error rather than
	// ErrLockIntentChanged. It returns nil
	// when it released the lock; a *LockInUseError, matching ErrLockInUse and
	// naming the apply, when it kept the lock for that apply; and the errors
	// ReleaseByID returns when the row no longer holds the lock as given.
	ReleaseByIDIfUnused(ctx context.Context, id int64, database, dbType, owner, pendingPlanID string) error

	// ReleaseIfPendingPlanID releases a lock only while both its owner and
	// pending plan still match. A mismatch is a no-op so a superseding apply or
	// rollback intent owned by the same PR remains intact.
	ReleaseIfPendingPlanID(ctx context.Context, database, dbType, owner, pendingPlanID string) (bool, error)

	// ClearPendingPlanID withdraws a pending plan from a lock the owner keeps
	// holding, only while both its owner and pending plan still match: the lock
	// stays held with no pending plan and no disclosure record. The observed
	// lock supplies the database, owner and pending plan, and nothing else is
	// read from it. It reports
	// whether it cleared the plan; a mismatch is a no-op so a newer intent
	// pinned since stays intact. An empty pendingPlanID never matches. A
	// rollback pin (RollbackPendingPlanPrefix) whose plan already produced an
	// apply is not cleared: it returns false and ErrRollbackPlanAlreadyApplied,
	// since that apply was created from the pin and later confirms find it
	// through it (ST-2). A non-nil lease also makes a rollback pin's
	// withdrawal conditional on that webhook delivery lease, as for
	// ReleaseUnconsumedRollbackPin; any other pending plan ignores it.
	ClearPendingPlanID(ctx context.Context, observed *Lock, lease *WebhookEventLease) (bool, error)

	// ReleaseUnconsumedRollbackPin releases a lock only while its owner and
	// rollback pin (RollbackPendingPlanPrefix) still match and no apply was
	// stored from the pinned plan. The observed lock supplies the database,
	// owner and pin, and nothing else is read from it. A mismatch is a no-op
	// that reports false. A
	// plan that already produced an apply returns false and
	// ErrRollbackPlanAlreadyApplied, naming the apply, and the lock stays held.
	// The apply check and the release are decided under the lock row's lock, so a
	// rollback-confirm storing its apply concurrently either commits first and
	// the release refuses, or finds the lock gone.
	// A non-nil lease also makes the release conditional on that webhook
	// delivery still carrying the lease token, decided in the same
	// transaction and serialized against a claim of the delivery: a delivery
	// another driver holds now returns false and ErrWebhookEventLeaseLost, and
	// the lock stays held with its pin, since the driver that holds the
	// delivery resumes from the pin. A lease with RecordUncertain keeps the pin
	// that way only when the delivery records it, and otherwise the release
	// goes ahead, since no attempt can find the pin.
	ReleaseUnconsumedRollbackPin(ctx context.Context, observed *Lock, lease *WebhookEventLease) (bool, error)

	// ForceRelease releases a lock regardless of owner (admin override).
	// Used by `schemabot unlock` command and --force flag.
	ForceRelease(ctx context.Context, database, dbType string) error

	// ForceReleaseByID releases a lock regardless of owner, but only while the
	// row with the given ID still holds it, so an administrator who was shown
	// one lock never deletes a different one taken since. It returns
	// ErrLockNotFound when no lock is held, and a *LockReplacedError, which
	// matches ErrLockReplaced and names the row held now, when a different row
	// holds the lock. Either way nothing is deleted. The pin is the row, not its
	// contents: a same-owner re-acquire that pins a new plan keeps the row and its
	// ID, so the release still removes it.
	ForceReleaseByID(ctx context.Context, id int64, database, dbType string) error

	// Get returns a lock by database name and type, or nil if not found.
	Get(ctx context.Context, database, dbType string) (*Lock, error)

	// List returns all active locks.
	List(ctx context.Context) ([]*Lock, error)

	// Update touches updated_at to mark liveness of the caller's own lock.
	// The touch is owner-scoped: it returns ErrLockNotFound when no lock
	// exists for the database, and ErrLockNotOwned when another owner holds
	// it — a caller whose lock was force-released and re-acquired elsewhere
	// must not refresh the new owner's row.
	Update(ctx context.Context, lock *Lock) error

	// GetByPR returns all locks associated with a PR (for cleanup on merge/close).
	GetByPR(ctx context.Context, repo string, pr int) ([]*Lock, error)
}

// CheckStore manages SchemaBot's stored check state.
// Per-database rows track internal status for a PR/environment/database.
// Aggregate rows store the GitHub check_run_id for the visible GitHub Check Run.
// Methods accepting a *Check canonicalize its repository, database name, database type, and environment in place before persisting.
type CheckStore interface {
	// Upsert creates or updates stored check state.
	Upsert(ctx context.Context, check *Check) error

	// UpsertPlanResult creates or updates stored check state from a plan result.
	// It fails closed: an in-progress apply-owned row for the same
	// PR/environment/database is preserved regardless of head SHA. Ownership is
	// released only by apply completion (CompleteForApply), rollback completion
	// (MarkActionRequiredForApply), or the explicit same-head no-op recovery
	// path (RecoverApplyOwnedCheckWithNoOpPlan).
	//
	// drift declares how this write treats a review-time deployment drift block:
	// a write from a path that re-ran the drift rollup can clear a stale block
	// (PlanDriftClean) or set one (PlanDriftBlocked); a write from a path that
	// did not evaluate drift (PlanDriftNotEvaluated, e.g. an apply-time plan)
	// must preserve any existing drift block rather than silently clearing it.
	//
	// Returns stored=false only when the ownership guard refused the write. The
	// refusal is a correct outcome, not an error, but it leaves the stored row
	// on the apply's commit: callers must surface it, because a plan whose
	// result never landed cannot converge the PR's checks on its own.
	//
	// A write whose target row no longer exists — the PR closed and its check
	// state was cleaned up while the plan ran — returns ErrCheckNotFound rather
	// than a refusal, so callers never report a vanished gate as one an apply
	// is holding.
	//
	// order places the write among the target's merge gate requests. An
	// ordered write older than the stored result returns
	// ErrCheckPlannedThroughNewerRequest and leaves the row as it is; the row's
	// PlannedThroughRequestID only ever grows.
	UpsertPlanResult(ctx context.Context, check *Check, drift PlanDriftState, order PlanOrder) (stored bool, err error)

	// UpsertGuardBlock records a guard block over plan-derived check state. Like
	// UpsertPlanResult it refuses (stored=false) while an in-progress apply owns
	// the row. A row whose stored blocking reason is in preserve keeps that block:
	// the write refreshes only its head SHA and check run id, so a weaker block
	// never replaces a stronger one. The stored reason is read under the same row
	// lock as the write.
	UpsertGuardBlock(ctx context.Context, check *Check, preserve []string) (stored bool, err error)

	// RecoverApplyOwnedCheckWithNoOpPlan updates same-head apply-owned stored check state
	// from in_progress to a successful no-op plan result. Returns true when recovery occurred.
	RecoverApplyOwnedCheckWithNoOpPlan(ctx context.Context, check *Check, order PlanOrder) (bool, error)

	// MarkStalePlanSuccessful marks plan-only stored check state successful on
	// check.HeadSHA when nothing will replace the row. It fails closed: the
	// update is skipped when the row is in_progress or owns an apply ID, so a
	// started apply that began after stale cleanup read the row keeps blocking
	// the PR. readHeadSHA is the head the caller read the row at; a row a newer
	// write moved to any head other than readHeadSHA or check.HeadSHA belongs to
	// that write and is left alone. The change summary, rollout target counts,
	// and plan refusal are written as given, an empty summary included, so
	// nothing of the earlier head's plan stays on the row. Returns true when
	// the row is plan-only successful on check.HeadSHA after the call.
	MarkStalePlanSuccessful(ctx context.Context, check *Check, readHeadSHA string) (bool, error)

	// BlockStaleStartedApply records that the schema change a started apply
	// owns is gone from the PR: it moves the row onto headSHA with check's
	// blocking reason and message, keeping an in-progress row in_progress and
	// turning a settled one into action_required. check is the row as the
	// caller read it; its HeadSHA and ApplyID pin that read. The status is
	// decided from the row as stored at write time, under the same row lock
	// as the write, so a completion that lands after the caller read the row
	// is never rewound to in_progress. It writes nothing and returns false
	// when no started apply owns the row any more, when a different apply
	// owns it than the caller read, or when the stored head is neither the
	// head the caller read nor headSHA, because a newer write owns the row.
	// On a landed write, check.HeadSHA, check.Status, and check.Conclusion
	// hold the values stored.
	BlockStaleStartedApply(ctx context.Context, check *Check, headSHA string) (bool, error)

	// SettleRemovedSchemaWithNoOpPlan passes the row of an apply that settled
	// after the pull request stopped changing its database, once a plan of
	// the database at check.HeadSHA found the target matches what the pull
	// request declares. It writes only while the row is still that block:
	// completed with SchemaRemovedAfterApplyStartedBlockingReason, on
	// check.HeadSHA, owned by applyID. Any other write that landed since the
	// caller read the row wins, and an ordered plan older than the row's
	// stored position is refused (MG-4). The settled row releases the apply's
	// ownership and records no change, like a plan-only row the pull request
	// no longer changes. Returns true when the row was settled.
	SettleRemovedSchemaWithNoOpPlan(ctx context.Context, check *Check, applyID int64, order PlanOrder) (bool, error)

	// MarkPlanPending inserts a blocking placeholder or invalidates a successful
	// result before retrying a failed plan. Existing blocking state and apply
	// ownership are preserved; only a replacement result may restore success.
	// The placeholder's summary is check.ChangeSummary when it is set, and
	// PlanPendingSummary otherwise.
	MarkPlanPending(ctx context.Context, check *Check) error

	// ClearAggregateBlock clears the blocking reason on stored aggregate check
	// state after the PR-level guards re-verified that the blocking condition
	// no longer applies. The update is conditional on the head SHA and blocking
	// reason the caller read, so a block recorded concurrently by another
	// writer (for example for a newer commit) is never erased. Returns true
	// when the row was cleared.
	ClearAggregateBlock(ctx context.Context, check *Check) (bool, error)

	// CompleteForApply updates stored check state to a terminal state only if
	// it still belongs to the given apply and no newer apply exists for the
	// same PR/environment/database. Returns false when another driver changed
	// the stored state first. A row stale cleanup already blocked with
	// SchemaRemovedAfterApplyStartedBlockingReason keeps its head SHA, reason,
	// and message, and a successful completion of it lands as action_required.
	// On a landed write, check holds the head SHA, has_changes, conclusion,
	// blocking reason, and message stored.
	CompleteForApply(ctx context.Context, check *Check, apply *Apply) (bool, error)

	// MarkActionRequiredForApply marks stored check state action_required for a
	// terminal apply only if no newer apply exists for the same target. The row
	// may be owned by this apply, an older apply, or no apply: completed rollbacks
	// must block stale success even when their claim never landed, and safely
	// cancelled forward applies must be able to release retained ownership.
	// Returns false when any newer apply exists for the target or a cancelled
	// forward apply has completed task history, whether or not a newer apply has
	// claimed the row.
	MarkActionRequiredForApply(ctx context.Context, check *Check, apply *Apply) (bool, error)

	// MarkActionRequiredForHeldApply is MarkActionRequiredForApply restricted to
	// a row the apply still holds in progress. It is for a writer that publishes
	// a terminal outcome after the fact: once the row is settled, whether by the
	// apply's own terminal write or by a later plan that reconciled it, the
	// outcome is already recorded or superseded, and the write changes nothing.
	MarkActionRequiredForHeldApply(ctx context.Context, check *Check, apply *Apply) (bool, error)

	// MarkActionRequiredBeforeRollbackRestore blocks stored check state before
	// a rollback restores tables. Like MarkActionRequiredForApply it releases
	// ownership and returns false when an apply newer than newest exists for
	// the target, but it records no outcome of newest, so neither newest's
	// lease nor a cancelled newest's completed task history refuses it.
	MarkActionRequiredBeforeRollbackRestore(ctx context.Context, check *Check, newest *Apply) (bool, error)

	// MarkCancelledApplyFailed marks stored check state as a terminal failure
	// owned by a cancelled apply when a completed forward task proves that apply
	// may have changed the target. The row may be owned by this apply, an older
	// apply, or no apply, so a cancelled apply whose claim never landed can still
	// block the stale check the owning apply left behind. It also accepts an
	// already-completed owned row so stale reconciliation can durably record the
	// decision. Returns false when the task evidence is absent or a newer apply
	// exists for the target.
	MarkCancelledApplyFailed(ctx context.Context, check *Check, apply *Apply) (bool, error)

	// ClearOutcomePublishToken records that the apply outcome the row's
	// OutcomePublishToken names is owed no further publish: the GitHub Check
	// Run shows it, or nothing gates the PR on it. It clears the token
	// only while the row still carries the one given, so an outcome written
	// after the caller read the row stays owed. Stored check state is
	// otherwise unchanged, updated_at included. Returns true when the token
	// was cleared.
	ClearOutcomePublishToken(ctx context.Context, check *Check, token string) (bool, error)

	// Get returns stored check state by its unique key (PR + env + database), or nil if not found.
	Get(ctx context.Context, repo string, pr int, environment, dbType, database string) (*Check, error)

	// GetAggregateRender returns the AggregateRender the row was last upserted
	// with, or nil when the row is missing or none is stored.
	GetAggregateRender(ctx context.Context, repo string, pr int, environment, dbType, database string) ([]byte, error)

	// GetByCheckRunID returns stored check state by GitHub's check run ID, or nil if not found.
	// Used for handling check_run webhooks from GitHub.
	GetByCheckRunID(ctx context.Context, checkRunID int64) (*Check, error)

	// GetByPR returns all stored check state for a PR (for PR cleanup on close).
	GetByPR(ctx context.Context, repo string, pr int) ([]*Check, error)

	// GetByDatabase returns all stored check state for a database across all PRs.
	// Used for cross-PR coordination (blocking other PRs when one is applying).
	GetByDatabase(ctx context.Context, repo, environment, dbType, database string) ([]*Check, error)

	// GetByTarget returns one page of stored check state for a target across
	// all repositories and PRs: at most limit rows with an id greater than
	// afterID, in id order. A caller reads every page by passing the last
	// row's id as the next afterID until a page comes back short. The merge
	// gate fan-out uses it: a CLI/gRPC apply carries no repository, so the
	// fan-out must find every PR whose plan was computed against the target's
	// previous live schema regardless of repo.
	GetByTarget(ctx context.Context, environment, dbType, database string, afterID int64, limit int) ([]*Check, error)

	// MarkBlockedForFailedRefresh flips stored check state to a blocking
	// conclusion after a merge gate re-plan failed or was deferred, so a plan
	// computed against a schema that has since changed cannot keep passing. The update
	// is conditional on the head SHA the refresher read: a racing synchronize
	// that already re-planned a newer commit wins and is preserved. It never
	// touches a row an apply in flight owns, or a settled apply's row that
	// already blocks, because the apply's lifecycle stays authoritative; a
	// settled apply's row that still passes is blocked and keeps its apply ID.
	// It leaves a row alone when its stored plan already read the live schema
	// through check.PlannedThroughRequestID, since that plan is newer than the
	// block, and it leaves a row blocked for a review-time reason
	// (ReviewTimeBlockingReasons) blocked by that reason.
	// Returns true when the row carries a completed blocking conclusion at
	// this head and no apply in flight owns it, whether this call wrote the
	// block or one was already stored; false when an apply, or a plan that
	// covers the block, owns the row. A row that moved to a newer head is left
	// alone, and returns false when the newer head's stored plan covers the
	// block and ErrCheckHeadMovedPastBlock when it does not, because that plan
	// predates the schema change and the newer head must be evaluated again.
	// The row's PlannedThroughRequestID rises to check.PlannedThroughRequestID
	// when that is higher, so a plan that started before the failed refresh
	// cannot replace the block.
	MarkBlockedForFailedRefresh(ctx context.Context, check *Check) (bool, error)

	// RaiseMergeGateBlockPosition raises the plan position of a row that
	// still holds the merge gate block check.BlockingReason at check.HeadSHA,
	// with no apply owning it, to check.PlannedThroughRequestID when that is
	// higher. It writes nothing else, so the block's message and summary stay
	// as the request that wrote it published them. The raise is what keeps a
	// plan that read the live schema before a later apply from replacing the
	// block. Returns false, writing nothing, when the row no longer holds that
	// block at that head; the caller then blocks the row again in full.
	RaiseMergeGateBlockPosition(ctx context.Context, check *Check) (bool, error)

	// Delete removes stored check state by ID.
	Delete(ctx context.Context, id int64) error

	// DeleteStalePlanOnly removes check's plan-only row when no plan can store
	// it again. It fails closed: a row that is in_progress or owns an apply ID
	// is kept, and so is a row a newer write moved off readHeadSHA, the head the
	// caller read it at. Returns true when no row is stored for check's key
	// after the call.
	DeleteStalePlanOnly(ctx context.Context, check *Check, readHeadSHA string) (bool, error)

	// ListRemovableOnPRClose returns the stored check state a close of the PR
	// removes, retaining apply-owned rows the close must not unblock. Once
	// an apply has started, its stored check state stays authoritative across
	// a close and reopen until an operator reconciles the target environment.
	// Plan-only rows (no apply_id) are always listed. Apply-owned rows are
	// handled by close kind:
	//
	//   - merged close: rows that are in_progress or whose conclusion is
	//     anything but success are retained; rows that concluded successfully
	//     are listed, because the merged PR carries the applied schema and
	//     nothing remains for the row to block.
	//   - unmerged close: every apply-owned row is retained, including rows
	//     whose conclusion is success. A stored success only proves the
	//     database matched the PR when the row was last written — a commit
	//     that removed the applied change may not have been reconciled into
	//     the row yet, and the unmerged branch means the change never landed.
	//     Reopen-time stale cleanup converges the retained row: it converts
	//     it to action_required when the schema change is gone from the PR,
	//     or a fresh plan result replaces it when the change is still present.
	ListRemovableOnPRClose(ctx context.Context, repo string, pr int, merged bool) ([]*Check, error)

	// DeleteListedIfUnchanged deletes each row ListRemovableOnPRClose listed
	// only while every column it was listed with, updated_at and the write
	// revision included, is unchanged, and returns the rows it kept because
	// they were written since the listing, even when a write stored the values
	// the row already held. A row is compared and deleted under its row lock,
	// so a write after the comparison cannot be deleted. A listed row already
	// gone is neither deleted nor kept, and a row inserted since the listing
	// is never touched.
	DeleteListedIfUnchanged(ctx context.Context, listed []*Check) (kept []*Check, err error)
}

// FreezeStore records environment freezes. While a freeze is in effect,
// SchemaBot refuses new changes in its scope unless they carry an override.
// Freezes may overlap, and each is lifted by its own identifier. A row stays
// after its freeze ends or is lifted, as the audit trail.
//
// Environments, deployments and databases are identity strings: the store
// passes them through CanonicalKey.
type FreezeStore interface {
	// Create records a freeze and returns it as stored. It returns
	// ErrFreezeExists when the identifier, or the source and external id, is
	// already taken.
	Create(ctx context.Context, freeze *EnvironmentFreeze) (*EnvironmentFreeze, error)

	// Get returns the freeze with this identifier, or ErrFreezeNotFound.
	Get(ctx context.Context, identifier string) (*EnvironmentFreeze, error)

	// Lift ends a freeze early and returns it as lifted. The update is
	// conditional, so two concurrent lifts end it once. It returns
	// ErrFreezeNotFound when there is no such freeze, ErrFreezeAlreadyLifted
	// when someone lifted it first, and ErrFreezeEnded when it already
	// reached its end time. The lift time is the database's clock.
	Lift(ctx context.Context, identifier, liftedBy, reason string) (*EnvironmentFreeze, error)

	// ListInEffect returns the freezes in effect now, oldest start first.
	// An empty environment returns every environment's freezes. "Now" is the
	// database's clock, so every pod agrees at the edges of a freeze.
	ListInEffect(ctx context.Context, environment string) ([]*EnvironmentFreeze, error)

	// List reads one consistent view of the freezes: the ones in effect or
	// scheduled at the database's clock, and up to recent freezes of any
	// state. An empty environment returns every environment's freezes.
	List(ctx context.Context, environment string, recent int) (*FreezeListing, error)

	// Now returns the database's clock, the one ListInEffect compares
	// against. A caller that labels a freeze as in effect or scheduled uses
	// it, so the label agrees with the query.
	Now(ctx context.Context) (time.Time, error)

	// Epoch returns the environment's freeze epoch, which Create bumps in
	// the transaction that inserts a freeze. The change gate reads it
	// before ListInEffect and passes it to the admission write in a
	// FreezeEpochGuard. Epoch records the environment with epoch 0 if it has
	// no row yet, so the admission write always has a row to lock.
	Epoch(ctx context.Context, environment string) (int64, error)
}

// FreezeOverrideStore records requests to let one change through the freezes
// that hold it, and their approvals. Requests are never deleted, so they are
// the audit record of every override.
type FreezeOverrideStore interface {
	// Create records a request and returns it as stored.
	Create(ctx context.Context, request *FreezeOverrideRequest) (*FreezeOverrideRequest, error)

	// CreateOnReason records a request that its requester's reason admits,
	// for a server whose override policy needs no second approver. It is
	// stored approved by its requester at creation, by the database clock,
	// so every later check finds it as an approved override. Its other
	// rules are Create's.
	CreateOnReason(ctx context.Context, request *FreezeOverrideRequest) (*FreezeOverrideRequest, error)

	// Get returns the request with this identifier, or
	// ErrFreezeOverrideNotFound.
	Get(ctx context.Context, identifier string) (*FreezeOverrideRequest, error)

	// Approve records approver's approval and returns the approved request.
	// It refuses the requester and the pull request's author
	// (ErrFreezeOverrideSelfApproval), a request already approved
	// (ErrFreezeOverrideAlreadyApproved), and one past its expiry by the
	// database clock (ErrFreezeOverrideExpired). Of two racing approvals,
	// exactly one succeeds.
	Approve(ctx context.Context, identifier, approver string) (*FreezeOverrideRequest, error)

	// ListApproved returns the approved requests for one change that have
	// not expired by the database clock, most recently approved first.
	ListApproved(ctx context.Context, target FreezeOverrideTarget) ([]*FreezeOverrideRequest, error)

	// ListPending returns the requests for one change that are not yet
	// approved and have not expired by the database clock, newest first.
	ListPending(ctx context.Context, target FreezeOverrideTarget) ([]*FreezeOverrideRequest, error)
}

// FreezeOverrideTarget names the change an override request is for.
type FreezeOverrideTarget struct {
	Environment string
	Action      string
	// TargetID is the plan an apply would run, or the apply a cutover or
	// start would act on.
	TargetID string
}

// FreezeListing is what FreezeStore.List read. Both lists come from one
// snapshot of the store, and Now is the database clock they were filtered
// by, so a caller that labels them by Now never contradicts itself.
type FreezeListing struct {
	Now time.Time
	// Current holds the freezes in effect or scheduled at Now, oldest start
	// first.
	Current []*EnvironmentFreeze
	// Recent holds the most recent freezes that have ended, lifted or past
	// their end at Now, newest start first. It never repeats one in Current,
	// so a limit on it is spent only on ended freezes.
	Recent []*EnvironmentFreeze
}

// SettingsStore manages admin-level SchemaBot settings (global config).
// Examples: feature flags, default options, maintenance mode.
// Repo-level settings may be added later if needed.
type SettingsStore interface {
	// Get returns a setting by key, or nil if not found.
	Get(ctx context.Context, key string) (*Setting, error)

	// Set saves a setting. Creates if not exists, updates if exists.
	Set(ctx context.Context, key string, value string) error

	// CompareAndSet writes value under key only while the stored setting still
	// matches previous: a nil previous means no setting may exist yet, and a
	// non-nil previous means the stored value must equal previous.Value. It
	// reports whether the write happened. A writer that reads a setting,
	// derives the next value from it, and writes it back uses this so a
	// slower writer cannot overwrite a value a faster one already advanced.
	CompareAndSet(ctx context.Context, key string, previous *Setting, value string) (bool, error)

	// List returns all settings, ordered by key ascending.
	List(ctx context.Context) ([]*Setting, error)

	// Delete removes a setting by key. It returns ErrSettingNotFound when no
	// setting with that key exists.
	Delete(ctx context.Context, key string) error
}

// DriverPoolLiveWindow is how recently a server must have heartbeated for
// DriverPoolStore.ListLive to count its drivers. It matches ApplyLeaseStaleAfter, so a server's drivers leave the
// count at the moment its leases become reclaimable by peers.
const DriverPoolLiveWindow = ApplyLeaseStaleAfter

// DriverPoolRetention is how long a server's row outlives its last
// heartbeat before Heartbeat removes it. A server that exits cleanly removes
// its own row; this bounds the rows a crashed one leaves behind.
const DriverPoolRetention = time.Hour

// DriverPoolStore holds the driver pool of each server running an operator:
// how many drivers it runs. Each server heartbeats its own row, so the drivers live
// across every replica are read from storage rather than configured, and they
// follow the replica count as it changes.
type DriverPoolStore interface {
	// Heartbeat records that server's operator is running now, with its
	// driver count, creating its row on the first beat. The time recorded is
	// the database's clock, so servers whose clocks disagree are still
	// compared on one.
	Heartbeat(ctx context.Context, server *DriverPool) error

	// PruneStale removes the rows not heard from within
	// DriverPoolRetention. A stale row already stops counting once it
	// leaves DriverPoolLiveWindow, so pruning only keeps the table small.
	PruneStale(ctx context.Context) error

	// Deregister removes server's row. Removing a row that does not exist is
	// not an error.
	Deregister(ctx context.Context, serverID string) error

	// ListLive returns the servers that heartbeated within
	// DriverPoolLiveWindow, ordered by server ID.
	ListLive(ctx context.Context) ([]*DriverPool, error)
}

// ArtifactReleaseStore records each artifact release that left a constraint
// it added on a live table, such as a helper that rejects writes, because
// something held the table when the release tried to drop it. The record is
// what lets a later pass retry the release once the table is free, and what
// tells an operator the constraint is still there until then. Each apply
// operation has at most one row, and so does an apply without operations.
//
// A retry owns a release only through the claim ClaimNext hands it: every
// write of a retry's outcome carries the claim's token and changes nothing
// once another claim has replaced it, so a retry that outlived its claim
// cannot reopen or settle a release another retry now owns.
type ArtifactReleaseStore interface {
	// RecordPending records the first release of an apply operation that
	// left release.Remaining on its target, as a pending release whose next
	// attempt is retryAfter from now at the database's clock. It reports
	// false, and changes nothing, when the operation already has a release:
	// that one's retries cover the same constraints.
	RecordPending(ctx context.Context, release *ArtifactRelease, retryAfter time.Duration) (bool, error)

	// ClaimNext claims the pending release whose next attempt has been due
	// the longest at the database's clock, moving its next attempt hold from
	// now and giving it a new claim token, or returns nil when none is due.
	// A retry records its outcome before hold passes; one whose instance
	// died is claimed again once it has.
	//
	// One instance claims at a time, guarded by an advisory lock;
	// ErrArtifactReleaseRetryBusy reports that another instance holds it.
	ClaimNext(ctx context.Context, hold time.Duration) (*ArtifactRelease, error)

	// ClaimOwed claims the apply operation's release that an expiry owes and
	// no release has inspected yet (ArtifactRelease.AwaitsFirstInspection),
	// whether or not its next attempt is due, so the instance that ran the
	// expiry can run the release at once. The claim moves the next attempt
	// hold from now and gives the release a new claim token, as ClaimNext
	// does. It returns nil when the operation has no such release, or when
	// another claim on it is still held.
	ClaimOwed(ctx context.Context, applyID, applyOperationID int64, hold time.Duration) (*ArtifactRelease, error)

	// RecordRetry records that the claimed release's retry left remaining on
	// the target, counting the attempt, storing lastError, ending the claim
	// and setting the next attempt retryAfter from now. A release with outcome
	// ArtifactReleaseOutcomeExpired takes ArtifactReleaseOutcomeFailed, since
	// the release that inspected its target was the failed apply's own. It
	// reports whether the claim was still the release's, and changes nothing
	// when it was not.
	RecordRetry(ctx context.Context, claimed *ArtifactRelease, remaining []ReleaseConstraint, lastError string, retryAfter time.Duration) (bool, error)

	// Settle ends the claimed release with status, which is
	// ArtifactReleaseCompleted or ArtifactReleaseAbandoned, recording reason
	// as its last error. A completed release's remaining constraints are
	// cleared, and an abandoned one stores claimed.Remaining, which a caller
	// extends with constraints its release found before it stopped. It
	// reports whether the claim was still the release's, and changes nothing
	// when it was not.
	Settle(ctx context.Context, claimed *ArtifactRelease, status ArtifactReleaseStatus, reason string) (bool, error)

	// ListByApply returns the apply's releases, by operation.
	ListByApply(ctx context.Context, applyID int64) ([]*ArtifactRelease, error)
}

// WebhookEventStore manages durable webhook inbox rows. It is the storage
// primitive behind fast webhook acknowledgement: handlers can persist a delivery
// before returning 2xx, and drivers can claim/retry the stored event after the
// HTTP request has finished.
// Create canonicalizes the provided event's repository in place before
// persisting. The coalescing reads (HasCoveringSuccessor, SupersedeIfCovered)
// fold the repository only inside their SQL predicates and leave the caller's
// event untouched.
type WebhookEventStore interface {
	// Create records a webhook delivery in the pending state. Returns
	// inserted=false when provider + delivery GUID already exists, so callers
	// can deduplicate redeliveries. One exception: when the existing row is
	// terminal — failed, permanently failed, completed, or superseded —
	// Create re-opens it (pending, attempts reset, fresh payload) and returns
	// inserted=true, so GitHub's "Redeliver" button — which reuses the
	// original delivery GUID — is a real remediation for a terminal delivery
	// instead of a permanent no-op. Redeliver is also the only lever that
	// revives a permanently failed row — the reconciler never re-Creates its
	// GUID because HasEventForHead reports the dead-lettered head as covered —
	// and it exists only for organic GUIDs; a synthesized dead-lettered row
	// stays terminal, its head advancing only through a fresh delivery.
	//
	// A non-nil RetryAfter on the event is persisted as a not-before time: the
	// delivery is durable immediately but FindNext will not claim it until the
	// time passes. Producers of deferred work — a redundant convergence signal
	// that should lose the race to the primary delivery — set it to schedule
	// dispatch; nil means immediately claimable. A redelivery reopen clears it.
	//
	// Only a fresh insert populates event.ID; a reopen returns inserted=true
	// with event.ID left zero, so callers whose behavior differs between the
	// two — a deferred producer whose not-before time a reopen discards, for
	// example — can tell them apart.
	Create(ctx context.Context, event *WebhookEvent) (inserted bool, err error)

	// GetByDeliveryID returns a webhook event by provider + delivery GUID, or nil if not found.
	GetByDeliveryID(ctx context.Context, provider, deliveryID string) (*WebhookEvent, error)

	// HasEventForHead reports whether a plan-trigger delivery — an
	// auto-plannable pull_request row (AutoPlanPullRequestActions) — is
	// recorded for the given provider + repository + pull request + head
	// SHA. The reconciliation loop uses it to detect open PR heads whose
	// auto-plan delivery never reached the inbox. Rows of other event types
	// or actions can carry the same PR + head SHA without planning it, so
	// they do not cover the head. A plain failed organic row covers its head
	// for WebhookEventFailedCoverageCoolOff after it failed (the window for
	// the operator's GitHub Redeliver lever), after which the reconciler
	// re-plans the head. A plain failed synthesized row
	// (SynthesizedWebhookDeliveryIDPrefix) never covers — there is no Redeliver lever for
	// a synthesized GUID, so the reconciler must be able to synthesize a
	// fresh recovery delivery that reopens it through Create's
	// duplicate-GUID branch. A permanently failed (dead-lettered) row covers
	// its head in either GUID form: the driver proved no retry can plan that
	// head, so no reconciler synthesis may resurrect it. A superseded row
	// never covers: it was discarded on the promise that a covering successor
	// performs its work, so it cannot itself attest that the head was
	// planned — if the successor's coverage lapses, the reconciler must be
	// able to synthesize afresh.
	HasEventForHead(ctx context.Context, provider, repository string, pullRequest int, headSHA string) (bool, error)

	// HasCoveringSuccessor reports whether a covering successor — as defined
	// by SupersedeIfCovered — currently exists for the claimed event's
	// (provider, repository, pull request). It is a read-only, advisory
	// probe with no lease semantics: the answer can change the moment it
	// returns, so a true result is a reason to verify the claimed head
	// against the live PR before discarding, never permission to discard by
	// itself — SupersedeIfCovered re-evaluates the predicate atomically with
	// its lease-guarded write.
	HasCoveringSuccessor(ctx context.Context, event *WebhookEvent) (bool, error)

	// SupersedeIfCovered marks a claimed auto-plannable pull_request event
	// superseded when a covering successor exists for the same
	// (provider, repository, pull request), and reports whether it did. The
	// caller must hold the claim: the write is guarded by the event's lease
	// token and its processing state, and returns ErrWebhookEventLeaseLost /
	// ErrWebhookEventNotFound like the other lease-guarded writes.
	//
	// A successor is a strictly newer pull_request delivery for the same PR —
	// strictly greater received_at, so a Redeliver-reopened row (which
	// refreshes received_at) is never superseded by rows that predate the
	// operator's redelivery, and deliveries whose received_at ties at the
	// column's timestamp precision never cover each other (they both
	// process, the safe direction for an optimization) — that either plans
	// the PR (AutoPlanPullRequestActions) or closes it
	// (PullRequestClosedAction). received_at is webhook arrival order, not
	// Git push order: GitHub does not guarantee delivery order and a
	// Redeliver refreshes received_at on an old-head row, so a newer
	// received_at proves only that newer-arriving work exists, never that
	// the claimed head is stale. Callers must independently confirm against
	// the live PR that the claimed head is no longer current before
	// invoking this — the durable dispatcher fetches the PR from GitHub and
	// skips coalescing when the claimed delivery carries the current head.
	//
	// A successor covers only when its own work will run, is running, or
	// has run: pending, processing (live lease, or reclaimable under the
	// attempt cap), retryable under the attempt cap, or completed.
	// Terminally failed and superseded successors never cover — discarding
	// old work on the strength of a successor that will not run would lose
	// the PR's plan. Coverage is a promise evaluated once, at supersede
	// time: a covering successor that later terminally fails does not
	// resurrect the superseded row. Recovery for that loss is the operator
	// Redeliver lever, plus reconciler synthesis when the lost work
	// targeted the PR's current head. Coalescing is keyed per PR, not per
	// head SHA: distinct PRs sharing a head remain independent.
	//
	// The asymmetry for closed deliveries: a newer closed delivery covers
	// older auto-plan work (planning a closed PR is pointless, and a reopen
	// arrives as its own auto-plannable delivery), but a closed delivery is
	// never itself superseded — its cleanup must always run, which the
	// auto-plan-only guard on the updated row enforces.
	SupersedeIfCovered(ctx context.Context, event *WebhookEvent) (bool, error)

	// FindNext atomically claims one pending, retryable, or lease-expired event.
	// The claim rotates lease_owner/lease_token, increments attempts, and sets a
	// lease expiry in the same transaction. A pending row with a future
	// retry_after (not-before time) is not claimable until it passes. Retryable
	// and lease-expired rows are only reclaimed while attempts <
	// MaxWebhookEventAttempts, so a poison event cannot be reclaimed forever.
	// Returns nil when no event is claimable.
	//
	// The claim consumes retry_after (the persisted row's is cleared); the
	// returned event carries ClaimableSince — the later of receipt and the
	// consumed not-before time — so the dispatcher can measure dispatch lag
	// from when the row became eligible rather than from receipt.
	//
	// Ordering is global FIFO (created_at, id); callers should not depend on
	// cross-key ordering. A row that spent time deferred re-enters dispatch
	// at its original insertion position once due — ahead of rows created
	// during its deferral — not at its due time. Stale auto-plan claims are
	// coalesced after the claim, not here: for each claimed auto-plannable
	// pull_request event the driver probes HasCoveringSuccessor, confirms
	// against the live PR that the claimed head is no longer current, and
	// only then calls SupersedeIfCovered.
	FindNext(ctx context.Context, owner string, leaseDuration time.Duration) (*WebhookEvent, error)

	// Heartbeat extends the current lease. Returns ErrWebhookEventNotFound when
	// the event no longer exists, and ErrWebhookEventLeaseLost when the token is
	// stale, so drivers can abandon work whose result has nowhere to land.
	Heartbeat(ctx context.Context, id int64, leaseToken string, leaseDuration time.Duration) error

	// MarkCompleted marks a claimed event terminal-successful.
	MarkCompleted(ctx context.Context, id int64, leaseToken string) error

	// MarkSuperseded marks a claimed auto-plannable pull_request event
	// superseded because the driver found, while processing it, that the
	// pull request's head had already moved past the event's head, so nothing
	// was planned. Unlike a completed row, a superseded row never counts as
	// coverage for its head, so a completed covering row always means its
	// head was evaluated while it was the pull request's head. Returns
	// ErrWebhookEventLeaseLost when the lease token is stale, and
	// ErrWebhookEventNotFound when the row is gone.
	MarkSuperseded(ctx context.Context, id int64, leaseToken string) error

	// MarkFailed marks a claimed event failed. A non-nil retryAfter keeps it
	// retryable after that time; nil makes the failure terminal but still
	// recoverable: the reconciler may synthesize a recovery delivery for its
	// head, and GitHub Redeliver reopens it.
	MarkFailed(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter *time.Time) error

	// MarkFailedUncharged marks a claimed event retryable after retryAfter,
	// like MarkFailed with a retry time, and refunds the attempt its claim
	// consumed. Drivers use it when the delivery could not run yet for a
	// reason that has a known end, such as a GitHub quota that resets at a
	// known time, so waiting for that end does not spend the retry budget.
	// The caller bounds how often a delivery is rescheduled this way. Unlike
	// Release it keeps started_at, since processing did begin. Repeating the
	// call with the same lease token refunds nothing more and returns nil.
	// Returns ErrWebhookEventLeaseLost when the lease token is stale.
	MarkFailedUncharged(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter time.Time) error

	// RecordQuotaWaitNote records an attempt to tell the pull request this
	// delivery waits for the GitHub quota to reset, and reports whether this
	// call recorded it. The record precedes the post, so it means a note was
	// attempted, not that one reached the PR. It returns true at most once per
	// delivery, so a driver that posts the note only when it returns true
	// posts it once, however often the delivery is deferred and whichever pod
	// defers it. The caller
	// must hold the claim: the write is guarded by the lease token, which a
	// deferring write keeps on the row until the next claim rotates it. It
	// returns false with a nil error when the note was already recorded,
	// ErrWebhookEventLeaseLost when the lease token is stale, and
	// ErrWebhookEventNotFound when the row is gone. A Redeliver reopen clears
	// the record, since the reopened delivery runs afresh.
	RecordQuotaWaitNote(ctx context.Context, id int64, leaseToken string) (bool, error)

	// RecordCommandPlan records the plan a PR comment command pinned on a
	// lock while driving this delivery, and clears any comment progress and
	// hand-over mark, since a newly recorded plan has no comment yet and has
	// not been handed over to an apply. The caller records it after
	// pinning and before posting the plan comment. FindNext and
	// GetByDeliveryID return what was recorded as the event's
	// CommandProgress, so a later attempt at the delivery can compare it with
	// the live lock instead of planning again. The record is a hint to check
	// against the live lock, not proof the pin still holds. The write is
	// guarded by the lease token: it returns ErrWebhookEventLeaseLost when the
	// token is stale, leaving the row unchanged, and ErrWebhookEventNotFound
	// when the row is gone. The record belongs to the delivery's current
	// receipt: after a Redeliver reopen it is no longer returned, since the
	// reopened delivery runs afresh, even when the pod that reopened it left
	// the record on the row.
	RecordCommandPlan(ctx context.Context, id int64, leaseToken string, plan WebhookCommandPlan) error

	// ClearCommandPlan clears the plan, comment progress, and hand-over mark
	// recorded on this delivery, so a later attempt finds no record and starts
	// the command afresh. A command calls it when the recorded plan stops
	// describing what a later attempt should resume, such as when it moves on
	// to running the apply. It is guarded by the lease token like
	// RecordCommandPlan and returns the same errors.
	ClearCommandPlan(ctx context.Context, id int64, leaseToken string) error

	// RecordCommandAnswer records the terminal answer a PR comment command
	// decided on while driving this delivery. The caller records it before
	// posting the answer, so an attempt that follows a failed post can post
	// the recorded answer instead of running the command again, which could
	// reach a different answer once the state the command read has changed.
	// FindNext and GetByDeliveryID return it as the event's CommandAnswer. A
	// later call replaces it, and an empty answer is refused. The write is
	// guarded by the lease token like RecordCommandPlan and returns the same
	// errors. The answer belongs to the delivery's current receipt: after a
	// Redeliver reopen it is no longer returned, since the reopened delivery
	// runs afresh.
	RecordCommandAnswer(ctx context.Context, id int64, leaseToken string, answer string) error

	// MarkCommandCommentPosting records that the command is about to post
	// its plan comment. The caller posts only after it returns nil. The
	// lease token guard stops an attempt from posting once another driver has
	// claimed the delivery, but it narrows the window for a double post rather
	// than closing it: an attempt whose lease expired before anyone reclaimed
	// the delivery still passes the guard, and an attempt that loses its lease
	// after the guard still posts. It returns ErrWebhookEventLeaseLost when
	// the token is stale, ErrWebhookCommandPlanNotRecorded when no plan is
	// recorded for the delivery's current receipt, leaving the row unchanged
	// in both cases, and ErrWebhookEventNotFound when the row is gone. The
	// record precedes the post, so it means a post was attempted, not that a
	// comment reached the PR. The same write records kind, what the comment
	// asks of the operator, so a later attempt can tell which comment it may
	// find on the PR, and binds the kind to the recorded plan, so the kind is
	// no longer returned once another plan replaces it, even when the release
	// that replaced it left the kind on the row. A kind that is not Valid is
	// refused. It also clears the posted mark and comment ID an earlier post
	// left, since those describe a different comment than the one about to be
	// posted.
	MarkCommandCommentPosting(ctx context.Context, id int64, leaseToken string, kind WebhookCommandCommentKind) error

	// MarkCommandCommentPosted records the GitHub ID of the plan comment the
	// command posted. It is guarded like MarkCommandCommentPosting and
	// returns the same errors.
	MarkCommandCommentPosted(ctx context.Context, id int64, leaseToken string, commentID int64) error

	// MarkCommandHandedOver records that the command is about to hand its
	// recorded plan over to run as an apply. The caller creates the apply
	// only after it returns nil, so like MarkCommandCommentPosting the lease
	// token guard stops a displaced attempt from creating it, and it returns
	// the same errors. The record precedes the apply, so it means an apply
	// may have been created against the recorded pin, not that one was;
	// ApplyStore.GetByLockAndPendingPlan tells which. RecordCommandPlan,
	// ClearCommandPlan, and a Redeliver reopen clear it, and like the comment
	// kind it is bound to the recorded plan.
	MarkCommandHandedOver(ctx context.Context, id int64, leaseToken string) error

	// MarkFailedPermanent dead-letters a claimed event: the driver proved the
	// delivery can never succeed for its head, so no retry, reconciler
	// synthesis, or attempt-budget reset may revive it. The row counts as head
	// coverage in HasEventForHead. Only an explicit GitHub Redeliver reopens
	// the row itself, and only an organic delivery has one — a synthesized
	// delivery has no GitHub delivery to redeliver, so its head moves forward
	// only through a fresh delivery (a new head push or a check re-run).
	MarkFailedPermanent(ctx context.Context, id int64, leaseToken string, errMsg string) error

	// Release returns a claimed event to pending and refunds the attempt its
	// claim consumed. Drivers use it when shutdown cancels in-flight
	// processing: an interrupted claim must not consume retry budget, or
	// repeated deploy restarts could terminally fail a delivery that never got
	// a real processing attempt. Returns ErrWebhookEventLeaseLost when the
	// lease token is stale.
	Release(ctx context.Context, id int64, leaseToken string) error

	// InboxStats returns a point-in-time snapshot of the inbox for steady-state
	// observability: row counts per state, claimable depth and oldest age
	// (backlog latency), and the count of
	// rows wedged in processing past the attempt cap with an expired lease. It
	// is read-only and safe to call on a periodic cadence.
	InboxStats(ctx context.Context) (*WebhookInboxStats, error)

	// TerminateStuckProcessing marks as terminally failed every processing row
	// whose lease has expired and whose attempts have reached
	// MaxWebhookEventAttempts. Such a row is a driver that was hard-killed on
	// its final attempt before recording a terminal state — FindNext never
	// reclaims it (it stops reclaiming at the cap). GitHub Redeliver can already
	// reopen an expired-lease processing row on demand (see
	// reopenTerminalWebhookEvent), so this sweep is the automatic complement: it
	// terminalizes rows nobody redelivered, emitting each as a durable failure
	// (for metrics/alerting) and draining the stuck-processing gauge without
	// operator action. Returns exactly the rows this call terminated, as they
	// were read just before the update, so the caller can answer a command that
	// would otherwise never hear back. A row that another caller terminated or a
	// redelivery reopened first is not returned, so one row is handed to one
	// caller. When it fails part-way, the rows already terminated are returned
	// together with the error.
	TerminateStuckProcessing(ctx context.Context, reason string) ([]*WebhookEvent, error)

	// DeleteTerminalOlderThan deletes at most limit rows that are in a terminal
	// state (WebhookEventStatesTerminal) and were received more than age ago,
	// oldest first after the cursor after, and returns how many it deleted. It
	// never deletes a pending, processing, or retryable row, however old. The
	// cutoff is measured on the database clock, so clock skew between server
	// pods cannot move it. A caller
	// that wants to drain a backlog calls it repeatedly until it returns fewer
	// rows than limit. A short count can also mean another caller deleted part
	// of the same page or a redelivery reopened a row in it, so a sweep runs
	// under WithStorageRetentionElection to run alone and leaves anything still old for its next
	// pass. An age or limit that is not positive, or a limit above
	// MaxWebhookEventPurgeBatch, is an error and deletes nothing.
	//
	// It keeps the newest covering row of each pull request. A row that
	// HasEventForHead would count as coverage (a completed row, a dead-lettered
	// row, or a failed organic row inside its cool-off) is deleted only when a
	// newer row that covers permanently, a completed or permanently failed
	// auto-plan row in either GUID form, exists for the same provider,
	// repository, and pull request, where newer means a higher row id. A newer
	// row that is still in flight, or failed inside its cool-off, covers now but
	// can lose that coverage, so it never justifies a delete. The id, not
	// received_at, orders them because a Redeliver reopen keeps a row's id and
	// resets its received_at. The table keeps about one row per pull request however
	// old it is. The keep is per pull request, not per head, and the delivery that
	// recorded the pull request's current target can be deleted on age alone, so a
	// purge can make the reconciler evaluate a pull request once more. It never
	// makes an unplanned head read as planned. Rows
	// that cover nothing (failed outside its cool-off, failed synthesized,
	// superseded, other event types or actions, rows with no pull request) are
	// deleted on age alone.
	//
	// The call reads only rows after the cursor after, and returns the cursor to
	// pass to the next call: the last row it selected to delete, or the zero
	// value when it selected fewer than limit rows, because the walk has
	// reached the end and WebhookEventPurgeCursor says why the next walk starts
	// from the oldest row. Rows received in the same instant are taken in id
	// order, so a run of calls takes each of them once. A call that selected a
	// full page but deleted fewer rows, because a redelivery or a concurrent
	// purge took some of them in the meantime, still returns its last row, so
	// a caller passes back whatever cursor the call returned.
	DeleteTerminalOlderThan(ctx context.Context, age time.Duration, limit int, after WebhookEventPurgeCursor) (int64, WebhookEventPurgeCursor, error)

	// CountTerminalOlderThan returns how many rows DeleteTerminalOlderThan
	// would be free to delete for the same age: terminal rows received more than
	// age ago, measured on the database clock, other than the newest covering
	// row of each pull request. It changes nothing, so a dry run can report what
	// a purge would remove. An age that is not positive is an error.
	CountTerminalOlderThan(ctx context.Context, age time.Duration) (int64, error)
}

// PlanListPosition is a plan's place in the newest-first plan listing: its
// creation time, with its row id breaking ties between plans created in the
// same instant.
type PlanListPosition struct {
	CreatedAt time.Time
	ID        int64
}

// PlanListAnchor is a plan named to continue a listing after: its place in
// the listing and the fields that decide which listings it belongs to.
type PlanListAnchor struct {
	Position    PlanListPosition
	Database    string
	Environment string
	Repository  string
	PullRequest int
}

// MergeGateRequestStore manages durable merge gate requests. A request
// records that an apply successfully changed a target's live schema, so stored
// check state on every other open change against that target must be re-planned.
// The row is behavioral state, not just audit: the merge gate processor
// consumes pending rows to recover the fan-out after process restarts.
type MergeGateRequestStore interface {
	// Record records a pending merge gate request for a completed apply. Returns
	// recorded=false when a request for the apply already exists (any state),
	// so recording is idempotent across drive tails and the backfill sweep.
	Record(ctx context.Context, req *MergeGateRequest) (recorded bool, err error)

	// GetByApplyID returns the request for an originating apply, or nil if not
	// found.
	GetByApplyID(ctx context.Context, applyID int64) (*MergeGateRequest, error)

	// ClaimNext atomically claims one pending, retryable, or lease-expired
	// request. The claim rotates lease_owner/lease_token, increments attempts,
	// and sets a lease expiry in the same transaction. Retryable and
	// lease-expired rows are only reclaimed while attempts <
	// MaxMergeGateAttempts, so a poison request cannot be reclaimed forever.
	// Returns nil when no request is claimable.
	ClaimNext(ctx context.Context, owner string, leaseDuration time.Duration) (*MergeGateRequest, error)

	// PendingForTarget returns the pending requests for the claimed request's
	// (environment, database_type, database_name) target, excluding the
	// claimed request itself. The processor coalesces them: one fan-out covers
	// every schema change recorded before it started, so the siblings complete
	// together with the claimed request. Only requests at or below the claim's
	// CoalesceThroughID are returned, so a request recorded after the claim
	// keeps its own fan-out however late the caller reads its siblings.
	// Returns an error when claimed did not come from ClaimNext.
	PendingForTarget(ctx context.Context, claimed *MergeGateRequest) ([]*MergeGateRequest, error)

	// LatestIDForTarget returns the highest request id recorded for the
	// target in any state, or zero when none was. A plan reads it before it
	// reads the live schema, and the result is the plan's PlanOrder.
	//
	// Stored check state keeps the highest position it has seen and refuses a
	// plan with a lower one, so this value must never go down for a target.
	// Rows in merge_gate_requests are therefore never deleted: removing the
	// newest request for a target would make every later plan on its rows
	// read as older than the stored result and be refused until the PR closes.
	LatestIDForTarget(ctx context.Context, environment, dbType, database string) (int64, error)

	// Heartbeat extends the lease on a claimed request so a fan-out that spans
	// many PRs can outlive the initial lease without being reclaimed
	// mid-flight. Returns ErrMergeGateLeaseLost when the lease token is stale
	// or the request is no longer processing, so a successful heartbeat is
	// evidence the drive it belongs to is still live.
	Heartbeat(ctx context.Context, id int64, leaseToken string, leaseDuration time.Duration) error

	// Release returns a claimed request to the pending queue and refunds the
	// attempt it was claimed under, for a driver that is standing down without
	// having decided the request's outcome — a shutdown, or a precondition
	// that disappeared before any fan-out work began. Returns
	// ErrMergeGateLeaseLost when the lease token is stale or the request is no
	// longer processing.
	Release(ctx context.Context, id int64, leaseToken string) error

	// MarkCompleted marks a claimed request terminal-successful. Returns
	// ErrMergeGateLeaseLost when the lease token is stale.
	MarkCompleted(ctx context.Context, id int64, leaseToken string) error

	// CompletePendingCoalesced marks a still-pending sibling request completed
	// because a fan-out for the same target covered it. Returns true when the
	// row was completed; false when it was no longer pending (for example a
	// concurrent claim), in which case its own lifecycle finishes it.
	CompletePendingCoalesced(ctx context.Context, id int64) (bool, error)

	// MarkFailed marks a claimed request failed. A non-nil retryAfter keeps it
	// retryable after that time; nil makes the failure terminal. A retryable
	// failure recorded at MaxMergeGateAttempts is stored terminally instead,
	// since the claim predicate would never take that row again. Returns
	// ErrMergeGateLeaseLost when the lease token is stale.
	MarkFailed(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter *time.Time) error

	// FindCompletedAppliesMissingRequest returns applies that reached the
	// completed state within the lookback window, and at or after floor, but
	// have no merge gate request row. The applies table is the outbox: a pod crash between an apply's
	// terminal write and its merge gate recording loses the in-line record, and
	// this sweep is how the processor backfills it.
	//
	// Scope: completed applies only. An apply that failed part-way through a
	// multi-operation change has mutated the target schema without reaching
	// the completed state, so this sweep does not backfill it — the schema
	// that other PRs are gated against has moved, and no request exists to
	// re-plan them. Recovering that case needs an operator to reconcile the
	// environment, which is why it is deliberately not automated here.
	//
	// The floor is the time the merge gate first ran on this deployment. An
	// apply that completed before it was never going to have a request: no
	// drive tail recorded one, and every sibling PR planned since then already
	// read the schema it left behind. Backfilling those would re-plan every
	// sibling of every recent apply on the first boot.
	//
	// It returns at most limit applies, oldest completion first. The next
	// sweep pass picks up the rest, since a backfilled apply no longer
	// matches.
	FindCompletedAppliesMissingRequest(ctx context.Context, lookback time.Duration, floor time.Time, limit int) ([]*Apply, error)

	// ListStuckProcessing returns every processing request whose lease has
	// expired and whose attempts have reached MaxMergeGateAttempts: a driver
	// that stopped on its final attempt. ClaimNext never reclaims one, so the
	// caller fails its target's sibling checks closed and then terminates it
	// with TerminateStuck.
	ListStuckProcessing(ctx context.Context) ([]*MergeGateRequest, error)

	// TerminateStuck marks one request returned by ListStuckProcessing as
	// terminally failed. It reports false when the request no longer matches,
	// because another sweep already terminated it.
	TerminateStuck(ctx context.Context, id int64, reason string) (bool, error)
}

// ListPlansOptions filters and bounds a plan listing. Zero-value fields are
// not applied, so an empty options value with a Limit lists the newest plans
// across every database and environment.
type ListPlansOptions struct {
	// Database, when set, restricts results to plans for that database name.
	Database string
	// Environment, when set, restricts results to plans for that environment.
	Environment string
	// Repository, when set, restricts results to plans generated for PRs in
	// that repository (owner/name).
	Repository string
	// PullRequest, when positive, restricts results to plans generated for
	// that PR number. Requires Repository — a PR number is only meaningful
	// within one repository, so List errors when it is set alone.
	PullRequest int
	// PrimaryPlanIdentifier, when set, restricts results to the member plans
	// produced alongside that primary plan — the one review round's members,
	// rather than every plan stored for the pull request.
	PrimaryPlanIdentifier string
	// Since, when set, restricts results to plans created at or after this
	// instant.
	Since time.Time
	// StartAfter, when set, lists the plans that follow this one in the
	// newest-first order, so a caller can walk the listing page by page.
	// Plans never change once created, so the position is stable.
	StartAfter *PlanListPosition
	// Limit bounds the number of plans returned. It must be positive unless
	// PrimaryPlanIdentifier names one review round, which bounds the listing to
	// that round's member plans on its own; every other listing is open-ended
	// and must say how many rows it wants.
	Limit int
}

// PlanStore manages schema change plans.
// Plans are created by Plan() and stored for Apply() and staleness detection.
// Both GRPCClient and LocalClient are stateless - SchemaBot owns plan storage.
// Create canonicalizes the provided plan's repository, environment, database, and database type in place before persisting.
type PlanStore interface {
	// Create stores a new plan and returns its ID. Returns error if plan_identifier already exists.
	Create(ctx context.Context, plan *Plan) (int64, error)

	// Get returns a plan by plan_identifier (external identifier), or nil if not found.
	Get(ctx context.Context, planIdentifier string) (*Plan, error)

	// GetByID returns a plan by ID, or nil if not found.
	GetByID(ctx context.Context, id int64) (*Plan, error)

	// GetListAnchor returns a plan's place in the plan listing and the fields
	// a listing filters on, or nil if not found. It reads none of the stored
	// schema or plan data, so a listing can continue after a plan without
	// loading it.
	GetListAnchor(ctx context.Context, planIdentifier string) (*PlanListAnchor, error)

	// GetByLock is not implemented: plans carry no direct lock association,
	// and every implementation returns ErrNotImplemented so a caller can
	// never mistake the missing capability for "no plans".
	GetByLock(ctx context.Context, lockID int64) ([]*Plan, error)

	// GetByPR returns all plans for a PR.
	GetByPR(ctx context.Context, repo string, pr int) ([]*Plan, error)

	// UpdateRoute restamps the stored plan with the rollout member it was
	// planned for: its deployment and target, and narrowedTo, the member a
	// narrowed plan is held to ("" for a plan of the whole rollout). It is for
	// the service's own row write finding the row a planner sharing this
	// storage already stored under the same identifier, stamped with the route
	// the planner knew and no narrowing. It never replaces a narrowing the row
	// already records with a different one, the empty one included: such a row
	// is left unchanged and an error is returned. It changes nothing else on
	// the row.
	UpdateRoute(ctx context.Context, planIdentifier, deployment, target, narrowedTo string) error

	// MarkPosting records that a PR comment rendering each of the plans is
	// about to be posted, stamping PostingAt on those not yet shown. It runs
	// before the post, so a comment that posts without ShownAt being recorded
	// still leaves a record that it may have posted. Records of plans of one
	// repository, pull request, database, database type and environment, by
	// this and by MarkPostingUnlessNewerPosting, run one at a time, so
	// PostingAt orders them as they ran.
	MarkPosting(ctx context.Context, planIdentifiers []string) error

	// MarkPostingUnlessNewerPosting is MarkPosting for the comment of plan,
	// refused when a primary plan of plan's repository, pull request,
	// database, database type and environment stored after it (a higher ID)
	// has begun posting its own comment. Such a comment shows a newer plan, so
	// plan's comment posting after it would retire it and leave an obsolete
	// plan as the PR's answer. The check and the stamp are one operation: a
	// newer plan that begins posting while this runs is either seen, or held
	// off until the stamp commits. It returns the identifier of the newer plan
	// that refused the claim, and stamps nothing then; an empty identifier
	// means the plans were stamped.
	MarkPostingUnlessNewerPosting(ctx context.Context, planIdentifiers []string, plan *Plan) (newerPlanIdentifier string, err error)

	// ClearPosting removes PostingAt from those of the plans not yet shown,
	// after the comment rendering them failed to post.
	ClearPosting(ctx context.Context, planIdentifiers []string) error

	// MarkShown records that a PR comment rendering each of the plans was
	// posted, stamping ShownAt on those not yet stamped. An identifier no plan
	// carries is ignored, and a plan already stamped keeps its first time.
	MarkShown(ctx context.Context, planIdentifiers []string) error

	// List returns plans matching opts, newest first. Ordering is
	// deterministic on created_at ties (see the sqlstore GetByPR ordering
	// rationale). Returned plans omit SchemaFiles — the full desired-schema
	// DDL is the bulk of a plan row and listings never need it; fetch a single
	// plan via Get for the complete record. Returns an error when opts.Limit
	// is not positive and opts.PrimaryPlanIdentifier is unset, or when
	// opts.PullRequest is set without opts.Repository.
	List(ctx context.Context, opts ListPlansOptions) ([]*Plan, error)

	// Delete removes a plan by ID.
	Delete(ctx context.Context, id int64) error

	// DeleteByPR removes all plans for a PR (cleanup on PR close/merge).
	DeleteByPR(ctx context.Context, repo string, pr int) error
}

// UnsettledWork names an apply whose work can still change its target. The
// operation fields are set when the apply has settled and one of its
// operations has not.
type UnsettledWork struct {
	ApplyIdentifier     string
	ApplyState          string
	OperationDeployment string
	OperationState      string
}

// ApplyStore manages schema change execution state.
// Applies are created when Apply() is called and updated during execution.
// Methods accepting *Apply canonicalize repository, database, database type,
// and environment in place before persisting; Update rewrites these fields on
// the struct even though its SQL statement writes only state and progress.
type ApplyStore interface {
	// Create stores a new apply and returns its ID. It records StartedAt and
	// CompletedAt when they are set, so an apply stored already terminal, such
	// as a rollback whose only work was restoring tables, carries the times
	// terminal readers order and filter by.
	// Returns ErrActiveApplyExists if another active apply already exists for
	// the same database, database type, and environment.
	Create(ctx context.Context, apply *Apply) (int64, error)

	// CreateWithTasks stores a new apply and its initial tasks in one
	// transaction. Pending applies become operator-claimable only after the
	// task rows are committed.
	CreateWithTasks(ctx context.Context, apply *Apply, tasks []*Task) (int64, error)

	// CreateWithTasksAndOperations stores a new apply, its initial tasks, and
	// its per-deployment apply_operations rows in a single transaction. Each
	// operation row's ApplyID is set to the new apply ID before insert.
	// Pending applies become operator-claimable only after every row is
	// committed, so the operator never observes a partially-populated apply.
	//
	// Each apply named in apply.TakesOverApplyIDs is stamped with the new apply's
	// identifier as its SupersededBy marker in the same transaction, with the
	// write-once semantics of MarkSuperseded: a holder an earlier successor
	// already stamped is left alone. A holder that does not exist, or a stamp that
	// does not land, fails the create and leaves neither the apply nor any marker.
	CreateWithTasksAndOperations(ctx context.Context, apply *Apply, tasks []*Task, operations []*ApplyOperation) (int64, error)

	// CreateWithGroupedOperations stores a new apply and grouped per-deployment
	// operation/task rows in a single transaction. Each operation row's ApplyID is
	// set to the new apply ID before insert, and each group's tasks are linked to
	// that operation after its auto-increment ID is known.
	CreateWithGroupedOperations(ctx context.Context, apply *Apply, groups []*ApplyOperationWithTasks) (int64, error)

	// AttachOperationWithTasks stores one additional apply_operations row and
	// its tasks under an existing apply in a single transaction. The apply's
	// state is re-read under a row lock inside the transaction and the attach
	// fails with an *ApplyNotActiveError, which matches ErrApplyNotActive and
	// carries the state it read, when the apply is terminal. New
	// work must never land on an apply no drive will pick up again, and the
	// caller settles the refused work against that stored state rather than
	// against its own copy of the apply. The (apply_id, deployment,
	// operation_key) unique index is the idempotency guard: a concurrent attach
	// of the same operation loses with ErrApplyOperationExists, which the
	// caller resolves by re-reading the winner's row. Under the same lock, an
	// operation keyed by its target is refused with
	// ErrApplyOperationKeyingMismatch when the deployment's existing work
	// operations of the apply are not keyed that way, and the reverse, so one
	// target's work can never attach under two keys. An attach to an apply
	// whose work a newer generation took over (Apply.SupersededBy) fails with
	// ErrApplyTakenOver. Each apply named in apply.TakesOverApplyIDs is stamped
	// with apply's identifier as its SupersededBy marker in the same
	// transaction, with the write-once semantics of MarkSuperseded: a holder an
	// earlier successor already stamped is left alone. A holder that does not
	// exist, equals apply itself, or whose stamp does not land fails the attach
	// and leaves neither the operation nor any marker. On success the operation's
	// ID and every task's ID and ApplyOperationID are populated.
	AttachOperationWithTasks(ctx context.Context, apply *Apply, operation *ApplyOperation, tasks []*Task) error

	// Get returns an apply by ID, or nil if not found.
	Get(ctx context.Context, id int64) (*Apply, error)

	// GetByApplyIdentifier returns an apply by apply_identifier, or nil if not found.
	// apply_identifier is the external identifier (e.g., "apply_abc123").
	GetByApplyIdentifier(ctx context.Context, applyIdentifier string) (*Apply, error)

	// GetByIdempotencyKey returns the apply stamped with the given idempotency
	// key, or nil if none exists. An empty key always returns nil (NULL keys are
	// not deduplicated), so callers must guard against the empty case.
	GetByIdempotencyKey(ctx context.Context, idempotencyKey string) (*Apply, error)

	// GetByPlan returns the apply for a plan_id, or nil if not found.
	GetByPlan(ctx context.Context, planID int64) (*Apply, error)

	// GetByLock returns applies for a lock (0-2: staging + production).
	GetByLock(ctx context.Context, lockID int64) ([]*Apply, error)

	// GetByLockAndPendingPlan returns the applies created on a lock against
	// the pending plan pin pendingPlanID, newest first: the applies whose
	// create verified the lock still pinned that plan. It answers whether a
	// command that pinned the plan already created its apply. An apply
	// created without an expected pin, or by a release that did not record
	// it, is never returned. An empty pendingPlanID is refused, since no
	// apply records an empty pin.
	GetByLockAndPendingPlan(ctx context.Context, lockID int64, pendingPlanID string) ([]*Apply, error)

	// GetByDatabase returns applies for a specific database and environment.
	// Used for checking active schema changes before starting a new one.
	GetByDatabase(ctx context.Context, database, dbType, environment string) ([]*Apply, error)

	// GetLatestByDatabase returns the most recently created apply for a
	// database, or nil when it has none. An empty dbType or environment is not
	// used as a filter, as for GetByDatabase.
	GetLatestByDatabase(ctx context.Context, database, dbType, environment string) (*Apply, error)

	// GetNextOnDeployment returns the first apply created after apply on its
	// database, type and environment that targets deployment, as its own
	// deployment or as one of its operations', or nil when there is none.
	GetNextOnDeployment(ctx context.Context, apply *Apply, deployment string) (*Apply, error)

	// Update updates apply state and fields.
	// Returns ErrActiveApplyExists when moving an apply into an active state
	// would overlap another active apply for the same database, database type,
	// and environment.
	// Returns ErrApplyReopenRefused when the write would reopen a finished
	// apply: an active state over a terminal row, or stopped over a settled
	// one, since a stopped apply can be claimed to resume. Returns
	// ErrApplyOutcomeSettled when the write would replace a settled outcome
	// with a different one. Every other terminal write is allowed, including
	// cancelling a stopped apply and same-state refreshes. Returns
	// ErrApplyNotFound when a guarded write matches no row because the apply
	// does not exist.
	Update(ctx context.Context, apply *Apply) error

	// UpdateDerivedState compare-and-swaps the rollout-projected applies.state.
	//
	// It writes only the fields owned by the rollout projection (state,
	// error_message, started_at, completed_at, updated_at) and only when the row
	// still holds expectedState, so a stale projection computed from an earlier
	// read cannot clobber a newer state another sibling drive already wrote.
	// started_at is stamped only when it is still NULL, so the projection can
	// move the parent into an active state without ever rewinding a recorded
	// start time.
	//
	// The write is authorized by whichever lease is on the context: an operation
	// lease (the operation row must still hold its token and belong to applyID)
	// takes precedence over the parent apply lease, so a multi-operation drive
	// can advance the parent only through this projection. If neither lease is
	// present the write is unguarded.
	//
	// swapped=false means the row no longer matched expectedState: the caller's
	// view is stale, so it must skip apply-level side-effects that assume its
	// write landed and let the next poll reconcile. A lost lease is returned as
	// an error (ErrApplyLeaseLost), not swapped=false, so leased callers still
	// fail closed on ownership changes.
	UpdateDerivedState(ctx context.Context, applyID int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (swapped bool, err error)

	// GetRecent returns applies across all databases for `schemabot status` (no
	// args), newest first by when each was created. The order never changes for
	// an apply, so a caller pages through it with AfterID without skipping or
	// repeating an apply whose state moves between pages. A caller that shows
	// in-flight work first lists it separately with ActiveOnly, and the rest
	// with FinishedOnly.
	GetRecent(ctx context.Context, filter RecentAppliesFilter) ([]*Apply, error)

	// CountRecentByState returns how many applies match the filter, grouped by
	// state. The filter's Limit is ignored: counts cover every matching row, so
	// a status summary is not truncated by list pagination.
	CountRecentByState(ctx context.Context, filter RecentAppliesFilter) (map[string]int, error)

	// GetInProgress returns all applies in non-terminal states.
	// Note: For recovery, use ClaimApplyByID which handles locking.
	GetInProgress(ctx context.Context) ([]*Apply, error)

	// GetUnsettled returns every apply a driver may still claim: the
	// non-terminal applies GetInProgress returns, and the stopped ones, which
	// are terminal for claiming but resumable (state.SettledApplyStates). A
	// reader deciding whether an apply's engine resources are still in use
	// reads this set, since a stopped apply resumes from them.
	GetUnsettled(ctx context.Context) ([]*Apply, error)

	// FindStuckPendingApplies returns pending applies that a driver should
	// already have claimed — pending with child rows (the child-rows arm of
	// ClaimApplyByID's pending predicate) — but whose created_at is older than
	// olderThan, ordered oldest first and capped at limit. It is a read-only
	// diagnostic: apply creation rejects a second active apply for the same
	// target rather than queuing it, so a pending apply this old is not waiting
	// its turn — either no driver is claiming (a starved or crash-looping
	// operator pool) or the claim path is wedged. Returns an empty slice when
	// nothing is stuck. A non-positive limit means no cap.
	FindStuckPendingApplies(ctx context.Context, olderThan time.Duration, limit int) ([]*Apply, error)

	// ClaimApplyByID atomically claims one specific apply by ID when it needs a
	// driver: pending with child rows, stale active state, retryable within
	// budget, a pending start control request, or stopped with a pending cancel
	// control request. On a successful claim it rotates the lease (owner, token,
	// acquired_at) and refreshes the heartbeat so operator-owned writes can fail
	// closed after ownership changes.
	//
	// Terminal state is not by itself a refusal: stopped is terminal, and a
	// stopped apply is claimable both for a pending start (to resume it) and for
	// a pending cancel (to terminalize it). Every other terminal state is
	// refused. A claim for cancel leaves the apply stopped and rotates only the
	// lease, so it is admitted at most once per request until the lease goes
	// stale.
	//
	// Claiming a stopped apply settles a conflicting request as a side effect: a
	// claim for cancel fails any pending start request on the same apply, so the
	// cancel wins rather than racing a resume. A stopped claim refused because
	// the apply was superseded (see MarkSuperseded) or because another active
	// apply owns the target likewise fails the pending start request, with the
	// reason, instead of stranding it.
	//
	// Returns the claimed apply, or nil if the apply does not exist or is not
	// currently claimable — another driver holds a fresh lease, the apply is
	// terminal without a request that admits it, the target's exclusion lock
	// is held elsewhere, a stopped claim was refused as above, or the apply is
	// failed_retryable but superseded, which excludes it from automatic retry.
	// Used by the operation-level claim loop to acquire the parent apply lease
	// after claiming an apply_operations row.
	ClaimApplyByID(ctx context.Context, applyID int64, owner string) (*Apply, error)

	// FindNextApplyForStopReconciliation atomically claims one apply eligible for
	// stop reconciliation — pending or one of the active recovery-claimable states
	// (the claimableApplyStates set); the resumable non-terminal states
	// failed_retryable and stopped are excluded because they have their own resume
	// paths — that has a pending stop or cancel control request, at least one
	// pending operation, and no active operation (none being driven and none
	// awaiting stale recovery), rotating the lease onto it like ClaimApplyByID. It
	// is the trigger for stop reconciliation when no operation is claimable to
	// carry the request: the claim gate keeps pending operations from starting
	// while a stop or cancel is pending, so an apply left with only terminal and
	// pending operations (a failed earlier sibling under on_failure "continue",
	// or a handoff between rollout members) would otherwise strand non-terminal
	// with its request pending forever. Skipping applies with any active
	// operation leaves in-flight (and crash-recovered) drives to deliver the
	// request themselves. Returns nil when no such apply exists or it is locked
	// by a peer.
	FindNextApplyForStopReconciliation(ctx context.Context, owner string) (*Apply, error)

	// FindNextApplyForOperationProjection atomically claims one apply whose
	// operation rows have all settled while the apply itself is still
	// non-terminal and its heartbeat has gone stale, rotating the lease onto it
	// like ClaimApplyByID. It is the repair path for a parent left behind its own
	// children: an operation drive writes its terminal operation row and then
	// projects the parent, so a crash between those two writes leaves nothing to
	// finish the projection — every operation is terminal, so no operation-level
	// claim arm matches, and the one-active-apply guard keeps that target blocked
	// until the parent settles. Requiring a stale heartbeat is what keeps this off
	// live rollouts: a driver mid-projection still holds a fresh lease. A row no
	// claim will ever start — a finalizer whose work failed, or a table step
	// behind one that can never pass — counts as settled, because the rollout
	// derivation settles the parent without it. Applies with no operation rows
	// are excluded (there is nothing to project from), as are pending, stopped,
	// and failed_retryable parents, which have their own resume paths. Returns
	// nil when no such apply exists or it is locked by a peer.
	FindNextApplyForOperationProjection(ctx context.Context, owner string) (*Apply, error)

	// Heartbeat updates the apply's updated_at timestamp to maintain the lease.
	// Should be called every 10 seconds while working on an apply.
	// If not called for > 1 minute, another driver can claim the apply.
	Heartbeat(ctx context.Context, applyID int64) error

	// ReleaseClaim releases an apply lease the calling driver holds but will not
	// drive any further — a process shutting down hands its claimed applies back
	// rather than holding them until the lease goes stale on its own. It clears
	// the lease fields and backdates the heartbeat past the staleness window so
	// the row is re-claimable on the next poll. The apply's state is left
	// unchanged: the released row re-enters through the same stale-recovery path
	// that recovers a crashed driver's work. Mirrors
	// ApplyOperationStore.ReleaseClaim.
	//
	// The write is guarded on the lease token. Reports false when the lease no
	// longer matches (another writer rotated or cleared it), in which case the
	// row has moved on and needs nothing from the caller.
	ReleaseClaim(ctx context.Context, lease ApplyLease) (bool, error)

	// MarkStaleApplyRetryable moves an apply whose driver is gone from an
	// active state to failed_retryable, together with the operation named in
	// req when one is, so its next recovery goes through the retryable claim,
	// which charges and enforces the retry budget (attempt). The stale-active
	// claim that would otherwise re-lease it charges nothing, so work that keeps
	// failing without a driver to record it would retry forever.
	//
	// Each row moves only while it is in a state a retry restarts from running:
	// copying, or staging the change before any rows move. An apply waiting
	// for a deploy, at or past its cutover, or in its revert window is left to
	// the stale-active claim, since the retryable claim writes running over the
	// state it finds and running does not describe work that far along. The
	// row must also still carry the lease token the caller observed, and that
	// lease must not be fresh (no owner, or a heartbeat older than
	// ApplyLeaseStaleAfter). The apply additionally moves only while no
	// operation under it holds a fresh lease, checked with the parent and its
	// operations locked so a sibling claim cannot land between the check and
	// the write, and the operation must belong to the apply. Both rows clear
	// their lease, record ErrorMessage, and keep no completion time; nothing
	// else is written, so attempt is left for the claim to charge and the
	// takeover marker and tasks are untouched.
	//
	// The rows move together or not at all, in one transaction. Reports false,
	// with nothing written, when either row does not match: a newer claim
	// rotated the token, a live drive holds a lease, the apply row is gone, or
	// the row has left the restartable states. A terminal or resting apply is
	// never reopened. The store logs which row refused at debug level; the
	// caller owns the operator-facing log and keeps the apply's previous state
	// for it, because a false here means the row is whatever it was before.
	MarkStaleApplyRetryable(ctx context.Context, req StaleRetryableRequest) (bool, error)

	// SetRevertSkipped records when skip-revert was dispatched for an apply, so
	// progress consumers can show that revert was skipped and finalization is in
	// progress. It is a targeted write of revert_skipped_at that preserves the
	// apply's updated_at lease heartbeat and touches no other fields; both the
	// control-plane skip-revert handler (no lease) and the data-plane finalizer
	// call it without disturbing recovery-claim staleness.
	SetRevertSkipped(ctx context.Context, applyID int64, at time.Time) error

	// MarkSuperseded records that successor took over the apply's unfinished
	// work, by ApplyIdentifier. It is a targeted write of superseded_by that
	// preserves the apply's updated_at lease heartbeat and touches no other
	// fields, so the apply that handed off keeps whatever terminal state it
	// settled in.
	//
	// The marker is write-once: it must outlive the successor, so it is never
	// cleared and never reassigned. Marking again with the same successor
	// succeeds, since a redelivered handoff records the same fact. Marking with
	// a different successor returns ErrApplyAlreadySuperseded — two applies
	// claiming the same handoff means the takeover decision is ambiguous, and an
	// ambiguous decision must not be resolved by overwriting. A successor equal
	// to the apply's own identifier is rejected: the marker is never cleared, so
	// a self-referential handoff would refuse the apply forever while pointing
	// the operator back at the refused apply itself.
	//
	// A dispatch that creates its successor, or attaches an operation to an
	// existing apply, records the takeover through Apply.TakesOverApplyIDs on that
	// create or attach, in its transaction, rather than with this method: the
	// marker then never names an apply that does not exist, and no takeover is
	// left without its marker. This method is for a takeover recorded after the
	// fact. The marker does not carry the window
	// alone: while the successor is active, a claim on the handed-off apply is
	// refused by the claim-time one-active-apply re-check; the marker is what
	// keeps refusing once the successor settles and that re-check has nothing
	// left to catch. A takeover recorded through this method whose mark never
	// lands — a failed write, or a crash between the successor's commit and the
	// mark — therefore leaves an apply that becomes startable again once its
	// successor settles; the failed write is logged with both applies named,
	// and neither case is retried.
	//
	// The refusal the marker backs is apply-granular even when the successor
	// took over only part of the apply's work: start is apply-wide and would
	// replay everything, including the part the successor now owns. Work the
	// successor did not take over reaches the database through a fresh
	// dispatch — the marked apply's hold on the database was already released
	// when the marker was earned.
	MarkSuperseded(ctx context.Context, applyID int64, successor string) error

	// GetSupersededBy returns the apply's superseded_by marker, the identifier
	// of the apply that took over its work, or "" when nothing has. It reads
	// the one column, so a driver checking the marker on every projection pass
	// does not reload the whole row. It returns ErrApplyNotFound when the apply
	// does not exist.
	GetSupersededBy(ctx context.Context, applyID int64) (string, error)

	// CheckLease verifies that an operator apply lease is still current without
	// mutating the apply row.
	CheckLease(ctx context.Context, lease ApplyLease) error

	// WithExclusiveTarget runs fn while holding the apply target's advisory
	// lock, having first refused to run it at all if another active apply owns
	// that target.
	//
	// It is for work that touches the target database rather than storage, and
	// that would destroy another apply's live work if it ran alongside one —
	// reclaiming what a cancelled schema change left on the target, say, where
	// the leftovers are named after the target's own tables and so are
	// indistinguishable from a running apply's. What fn is given is the lock,
	// held for its whole run, rather than a fact about the target read once at
	// the start: the lock is what keeps the next apply out while fn works,
	// where a read would only ever have been true of the instant it happened.
	// Task rows are not a substitute for either, because they see only one
	// deployment's work and fail toward "nothing is running", the wrong
	// direction for a destructive one.
	//
	// The lock keeps SchemaBot's own applies off the target. It says nothing
	// about a schema change run against the same schema from outside
	// SchemaBot, which takes no lock here and leaves no active apply for the
	// re-check to find. Work under fn that could destroy such a change's
	// artifacts needs a guard of its own; this is not it.
	//
	// Returns ErrActiveApplyExists without running fn when another active apply
	// owns the target, so the caller can report the skip rather than proceed.
	//
	// The lock is held for as long as fn runs, so fn must be bounded: every
	// apply competing for this target waits behind it.
	WithExclusiveTarget(ctx context.Context, apply *Apply, fn func(context.Context) error) error

	// WithTargetHeld runs fn while holding the advisory lock of the apply
	// target named by database, dbType, and environment. It is the hold
	// WithExclusiveTarget gives without its refusal: fn runs alongside the
	// applies that already own the target, and what the lock gives it is that
	// no apply is created for, or claimed on, the target until fn returns.
	//
	// It is for work that reclaims what no apply owns any more, decided from
	// the applies in storage: fn reads them under the lock, so the set it reads
	// is still the set when its last statement runs. Like WithExclusiveTarget it
	// binds SchemaBot's own applies and nothing else, and fn must be bounded,
	// because every apply competing for the target waits behind it.
	WithTargetHeld(ctx context.Context, database, dbType, environment string, fn func(context.Context) error) error

	// UnsettledWorkOnTarget returns an apply of the target named by database,
	// dbType, and environment whose work can still change the target, or nil
	// when there is none. That is an apply that has not settled, stopped
	// included because it can be started again, or a settled apply with an
	// operation that has not settled: a sibling's failure can settle the parent
	// while an operation is still under way, and its drive can reopen the
	// parent (ST-1, OW-5). Read it under WithTargetHeld, so no apply is created
	// or claimed between the read and the held work's last statement.
	UnsettledWorkOnTarget(ctx context.Context, database, dbType, environment string) (*UnsettledWork, error)

	// ExpireRetryable transitions failed_retryable applies that exhausted their
	// retry budget or recovery freshness window to permanent failed, settling
	// their task and operation rows against that verdict. Returns the applies
	// updated, oldest first, at most limit of them.
	//
	// An apply is taken whole or not at all, and only when no driver is part-way
	// through driving an operation under it. An apply it passes over is offered
	// again on the next pass, so a live drive keeps its own rows and loses
	// nothing but the interval. The pass locks the parent and every operation,
	// then rechecks leases before writing. A fresh lease excludes expiry even
	// in failed_retryable: a new retry still carries that state. Leases left
	// behind by finished drives must be released or go stale first.
	//
	// One instance expires per pass, guarded by an advisory lock;
	// ErrRetryableExpiryBusy reports that another instance holds it. The lock is
	// an efficiency gate, not a safety one: the selection is guarded, so
	// concurrent passes would be correct but would each pay the full scan.
	//
	// It passes over every apply ListAppliesHeldByEndedOperation takes for
	// endedOperationStopTypes, so the two sweeps never select one apply
	// between them. Empty passes over none.
	ExpireRetryable(ctx context.Context, endedOperationStopTypes []string, limit int) ([]*RetryableApplyExpiration, error)

	// ListAppliesHeldByEndedOperation returns applies that deferred their
	// cutover, have an operation that ended before the cutover, and still have
	// other operations running, waiting for the cutover, or not yet started,
	// oldest first, at most limit of them. An operation has ended when it
	// failed under the halt policy, or when it waits on a retry the apply has
	// spent its budget or freshness window for. Such an apply can never run its
	// cutover for every operation, so the caller stops it. An apply with a
	// pending stop or cancel is left out: that request is already ending it.
	// Only applies of the given database types are listed: the caller names the
	// types whose stop pauses the work, since stopping any other would end the
	// work it is meant to save.
	//
	// One instance lists per pass, guarded by an advisory lock;
	// ErrEndedOperationStopBusy reports that another instance holds it.
	ListAppliesHeldByEndedOperation(ctx context.Context, databaseTypes []string, limit int) ([]*EndedOperationApply, error)

	// SettleAppliesStoppedForEndedOperation settles failed the applies that
	// ListAppliesHeldByEndedOperation found and SchemaBot then stopped (a
	// pending stop requested by EndedOperationStopCaller), once no operation is
	// running or driven any more. Each stopped operation settles failed with
	// EndedByOperationID naming the ended operation, and its tasks stay stopped
	// so a new apply resumes the work they saved. Returns the applies settled,
	// oldest first, at most limit of them.
	//
	// An apply is taken whole or not at all, under the same lease gate as
	// ExpireRetryable. The pending stop and any pending cutover are left for
	// the caller to answer now that the apply is failed. One instance settles
	// per pass; ErrEndedOperationSettleBusy reports that another instance holds
	// the lock.
	SettleAppliesStoppedForEndedOperation(ctx context.Context, limit int) ([]*EndedOperationApply, error)

	// ExpireRetryableOperations transitions failed_retryable operation rows
	// under running_degraded applies to permanent failed, settling their task
	// rows against that verdict, once the apply's retry budget or recovery
	// freshness window is spent. The budget is each operation's own, as it is
	// for ExpireRetryable: the paused operation's attempt is what decides it.
	// Returns one entry per operation updated, oldest apply first, over at most
	// limit applies.
	//
	// A rollout whose sibling halt-failed holds the parent at running_degraded
	// over a paused retry rather than moving it back to failed_retryable, so
	// ExpireRetryable never reaches the paused row. The parent is left as it
	// is: expiring the row is what lets the rollout's remaining work settle,
	// and the rollout projection derives the parent's verdict from its rows
	// once they have. Healthy siblings — pending, parked at the cutover
	// barrier, or settled — are not touched.
	//
	// Eligibility, locking, and the election are those of ExpireRetryable: an
	// apply is considered only when no driver holds an operation under it, its
	// parent and every operation are locked and leases rechecked before the
	// write, and one instance expires per pass under the same advisory lock,
	// reporting ErrRetryableExpiryBusy when another holds it. Unlike
	// ExpireRetryable, an apply the ended-operation sweeps are ending is not
	// passed over: both settle a paused operation failed, so whichever reaches
	// the row first records the same verdict on it.
	ExpireRetryableOperations(ctx context.Context, limit int) ([]*RetryableOperationExpiration, error)

	// WithBranchReconcileElection runs fn on the one instance elected to
	// reconcile engine branches this pass, under an advisory lock held for as
	// long as fn runs. ErrBranchReconcileBusy reports that another instance
	// holds the lock, and fn does not run. The lock is an efficiency gate,
	// not a safety one: it keeps two instances from listing every branch at
	// once, while each delete is made safe by the apply target hold the
	// reconcile takes around it.
	WithBranchReconcileElection(ctx context.Context, fn func(context.Context) error) error

	// WithStorageRetentionElection runs fn on the one instance elected to
	// purge old rows from SchemaBot's own tables this pass, under an advisory
	// lock held for as long as fn runs. ErrStorageRetentionBusy reports that
	// another instance holds the lock, and fn does not run. The lock is an
	// efficiency gate, not a safety one: every purge delete is idempotent and
	// repeats its own state and age predicate, so two instances running at once
	// would be correct, just wasteful.
	WithStorageRetentionElection(ctx context.Context, fn func(context.Context) error) error

	// FindMissingSummaryComment returns GitHub-backed applies that recently
	// reached a terminal state (including stopped, judged by updated_at since a
	// resumable stop keeps completed_at NULL) but whose progress comment was
	// never followed by a summary comment — no summary marker exists, the
	// marker is superseded (a stop's summary consumed by a resume rotation, so
	// the current terminal state's summary was never posted), the posted
	// marker records a state other than the apply's current one (a summary of
	// an earlier terminal state, or one a resume rotated past), or only a claim
	// sentinel stale for longer than SummaryClaimStaleAfter remains from a
	// publisher that crashed before posting. "Recently" is MissingSummaryLookback.
	// An apply qualifies only once it has been terminal for at least settledFor,
	// so a reconciler never races the live publisher that is still delivering
	// the summary moments after the terminal write; zero disables the floor.
	// Returns at most limit applies, most recently updated first.
	// Used by summary reconciliation, at startup and on every reconcile pass, to
	// post summary comments a failed or interrupted publisher left missing.
	FindMissingSummaryComment(ctx context.Context, settledFor time.Duration, limit int) ([]*Apply, error)

	// FindTerminalWithInProgressCheck returns GitHub-backed applies in a
	// terminal state (stopped excluded: a stop deliberately leaves its check in
	// progress) that stored check state still names as its in-progress apply,
	// with no newer apply for the same target. Every terminal check write moves
	// the stored state out of in_progress, so each result is an apply whose
	// terminal check refresh never landed. Returns at most limit applies, most
	// recently updated first.
	FindTerminalWithInProgressCheck(ctx context.Context, limit int) ([]*Apply, error)

	// FindTerminalWithUnpublishedCheck returns GitHub-backed applies in a
	// terminal state (stopped excluded) that are the newest apply for a
	// target whose completed stored check state still carries an
	// OutcomePublishToken: the outcome is stored, but no aggregate fold is
	// known to have published it on the GitHub Check Run. A row qualifies
	// once it has gone unchanged for settledFor, so a publisher still
	// delivering the outcome is not raced, and only within
	// UnpublishedOutcomeLookback of that write. Zero settledFor disables the
	// floor. Returns at most limit applies with an ID above afterApplyID, in
	// ID order, so a caller that passes the last ID of a full page and zero
	// after a short one gives every owed row a turn, however many keep
	// failing to publish. Zero afterApplyID starts from the first.
	FindTerminalWithUnpublishedCheck(ctx context.Context, settledFor time.Duration, afterApplyID int64, limit int) ([]*Apply, error)

	// GetByPR returns all applies for a PR.
	GetByPR(ctx context.Context, repo string, pr int) ([]*Apply, error)

	// ExistsForDatabaseHead reports whether any apply for the PR and database
	// was created from a plan for headSHA. An apply whose plan row no longer
	// exists also counts: without the plan there is no proof of which head it
	// came from, so callers deciding whether a record is safe to retire must
	// treat it as owning.
	ExistsForDatabaseHead(ctx context.Context, repo string, pr int, database, databaseType, headSHA string) (bool, error)
}

// ApplyOperationWithTasks groups one apply_operations row with the task rows it owns.
type ApplyOperationWithTasks struct {
	Operation *ApplyOperation
	Tasks     []*Task
}

// RecentAppliesFilter controls recent apply queries for status views.
type RecentAppliesFilter struct {
	Limit       int
	Environment string
	Deployment  string
	Database    string
	States      []string
	// ActiveOnly restricts results to applies that have not reached a terminal
	// state — the ones that still own their target. It is expressed as "not
	// terminal" rather than as a list of live states so that a state the registry
	// does not know counts as active: a caller asking whether a target is busy
	// must not be told it is free because a state was missed.
	ActiveOnly bool
	// FinishedOnly restricts results to applies in a terminal state: the
	// complement of ActiveOnly, so the two split every apply between them and
	// a caller listing both sections lists each apply once.
	FinishedOnly bool
	// UpdatedSince, when set, restricts results to applies whose last activity
	// — the latest lease heartbeat on the apply row or any of its operations —
	// falls at or after this instant. Windowing on activity rather than start
	// time keeps two kinds of applies visible in a window: those that reached a
	// terminal state within it, and those started earlier but still running,
	// including a fanned-out apply whose heartbeats land only on its operations.
	UpdatedSince time.Time
	// AfterID, when set, is the row id of an apply from an earlier page: the
	// list starts with the applies created before it, rather than at the top,
	// so a caller walks the list page by page from the last apply each page
	// showed. The list is ordered by row id alone, which never changes, so the
	// anchor keeps its place however its state moves during the walk.
	// CountRecentByState ignores it: counts always cover every matching apply.
	AfterID int64
}

// RetryableExpirationReason identifies why operator retry recovery stopped.
type RetryableExpirationReason string

const (
	RetryableExpirationAttemptBudget  RetryableExpirationReason = "retry_budget_exhausted"
	RetryableExpirationRecoveryWindow RetryableExpirationReason = "recovery_window_expired"
)

// ErrRetryableExpiryBusy reports that another instance holds the retryable-apply
// expiry lock, so this pass did no work. It is an expected outcome on every
// instance but one, not a failure.
var ErrRetryableExpiryBusy = errors.New("another instance is expiring retryable applies")

// ErrBranchReconcileBusy reports that another instance holds the branch
// reconcile lock, so this pass did no work. It is an expected outcome on every
// instance but one, not a failure.
var ErrBranchReconcileBusy = errors.New("another instance is reconciling engine branches")

// ErrStorageRetentionBusy reports that another instance holds the storage
// retention lock, so this pass did no work. It is an expected outcome on every
// instance but one, not a failure.
var ErrStorageRetentionBusy = errors.New("another instance is purging old storage rows")

// ErrArtifactReleaseRetryBusy reports that another instance holds the lock
// for claiming artifact releases due a retry this pass. It is an expected
// outcome on every instance but one, not a failure.
var ErrArtifactReleaseRetryBusy = errors.New("another instance is claiming artifact releases due a retry")

// ErrEndedOperationStopBusy reports that another instance holds the lock for
// listing applies held by an ended operation this pass.
var ErrEndedOperationStopBusy = errors.New("another instance is listing applies held by an ended operation")

// ErrEndedOperationSettleBusy reports that another instance holds the lock for
// settling applies stopped for an ended operation this pass.
var ErrEndedOperationSettleBusy = errors.New("another instance is settling applies stopped for an ended operation")

// EndedOperationApply is an apply that deferred its cutover and had an
// operation end before the cutover ran.
type EndedOperationApply struct {
	Apply *Apply
	// EndedOperation is the operation that ended the apply: the first, by id,
	// that failed under the halt policy, else the first waiting on a spent
	// retry.
	EndedOperation *ApplyOperation
	// SettledFrom is the state the apply was in when the settle sweep took it,
	// set only on what that sweep returns; Apply then reads failed.
	SettledFrom string
}

// RetryableApplyExpiration is a failed_retryable apply that was made permanent
// because operator recovery should no longer retry it automatically.
type RetryableApplyExpiration struct {
	Apply  *Apply
	Reason RetryableExpirationReason
}

// RetryableOperationExpiration is a failed_retryable operation row under a
// running_degraded apply that was made permanent because operator recovery
// should no longer retry it automatically. Apply is the parent as it stood when
// the row was expired; the parent itself is not transitioned.
type RetryableOperationExpiration struct {
	Apply     *Apply
	Operation *ApplyOperation
	Reason    RetryableExpirationReason
}

// StaleRetryableRequest names the rows ApplyStore.MarkStaleApplyRetryable moves
// to failed_retryable and the lease tokens the caller observed on them. An
// observed token may be empty, for a row whose lease was already handed back;
// it still has to match the stored token. OperationID is zero when no
// operation row moves with the apply.
type StaleRetryableRequest struct {
	ApplyID             int64
	ApplyLeaseToken     string
	OperationID         int64
	OperationLeaseToken string
	ErrorMessage        string
}

// TaskStore manages schema change tasks (individual DDLs within an apply).
// Each task represents one table operation. For multi-table changes,
// one apply contains multiple tasks.
// Create and UpsertShardProgress canonicalize repository, database, database
// type, and environment in place before persisting. Update leaves those
// identity fields untouched: its SQL statement writes only state and progress.
type TaskStore interface {
	// Create stores a new task and returns its ID.
	Create(ctx context.Context, task *Task) (int64, error)

	// Get returns a task by task_identifier (external identifier), or nil if not found.
	Get(ctx context.Context, taskIdentifier string) (*Task, error)

	// Update writes an existing task's mutable columns: its state, progress,
	// execution mode, engine identifiers, timestamps, and statement text. The
	// statement is written because a task may adopt the deployment's own
	// rendering of its reviewed statement; every operator surface re-reads
	// it from the row, and so does the next dispatch of the task, which
	// sends the stored statement to that deployment. Identity columns
	// (apply, operation, namespace, table, shard) never change through
	// Update.
	// Returns ErrTaskNotFound if the task does not exist. Under an operation
	// lease, returns ErrTaskOutsideOperationLease for a task of another
	// operation or of none, without writing it.
	Update(ctx context.Context, task *Task) error

	// UpsertShardProgress creates or updates the per-shard task row for
	// (apply_operation_id, namespace, table_name, shard). It is the operator's
	// write-through for reflected per-shard progress (e.g. PlanetScale shards
	// discovered via SHOW VITESS_MIGRATIONS). It requires the operation lease on
	// the context: the single lease-holding operator is the only writer of an
	// operation's per-shard rows, so the lookup-then-write is serialized by that
	// lease. The store also assigns a new row's TaskIdentifier from its key, so
	// storage itself refuses a second row for the same shard; the caller's
	// TaskIdentifier is not used for a shard row. A displaced operator (lost lease)
	// fails closed with ErrApplyLeaseLost. On conflict the row is rewritten
	// through Update: identity is preserved, and the statement text follows
	// the caller's task like every other mutable column.
	// Documented in docs/storage-schema.md (What the `tasks.shard` column holds);
	// update it in the same change.
	UpsertShardProgress(ctx context.Context, task *Task) error

	// GetByApplyID returns all tasks for an apply, in creation order — the
	// plan's statement order. Apply-level drives execute tasks sequentially in
	// the order returned here, and state aggregation reads the same list.
	GetByApplyID(ctx context.Context, applyID int64) ([]*Task, error)

	// CountByApplyID returns the number of task rows an apply owns, with no
	// shard or operation filtering. It answers "does this apply own any task
	// work at all?" — the invariant behind the operator's claim gate — so a
	// drive can distinguish a genuinely task-less apply from one whose rows a
	// filtered loader did not return.
	CountByApplyID(ctx context.Context, applyID int64) (int64, error)

	// GetByApplyOperationID returns the drive tasks for a single apply_operation,
	// in creation order — the plan's statement order, which the sequential drive
	// executes as-is. Unsharded operations return their per-table tasks. Sharded
	// work operations return the task whose namespace/shard/table matches the
	// operation key so the drive can rebuild its shard selector. Reflected
	// per-shard progress rows that do not match a sharded work operation key are
	// excluded — read them via GetShardProgressByApplyOperationID.
	GetByApplyOperationID(ctx context.Context, applyOperationID int64) ([]*Task, error)

	// GetShardProgressByApplyOperationID returns the per-shard detail task rows
	// (shard != "") for an operation. These are a reflected read-model the
	// per-table loaders exclude, so they never re-enter the per-table pipeline;
	// the renderer reads the per-shard breakdown through this method.
	GetShardProgressByApplyOperationID(ctx context.Context, applyOperationID int64) ([]*Task, error)

	// GetByDatabase returns all tasks for a database.
	GetByDatabase(ctx context.Context, database string) ([]*Task, error)

	// GetNonTerminalByDatabase returns the tasks for a database that are not in
	// a terminal state, newest first: work still running, waiting, or stopped
	// and resumable. A state outside the terminal set, including an unknown one,
	// is returned. Callers that act only on unsettled work read this instead of
	// GetByDatabase, whose cost grows with the database's whole task history.
	//
	// The filter compares the stored state, and a returned task carries the
	// normalized one. A row stored under an engine's own name for a terminal
	// state is therefore returned and reads as terminal, so a caller that must
	// act only on unsettled work still checks state.IsTerminalTaskState on the
	// tasks it gets.
	GetNonTerminalByDatabase(ctx context.Context, database string) ([]*Task, error)

	// GetActive returns all tasks in non-terminal states.
	GetActive(ctx context.Context) ([]*Task, error)

	// GetByPR returns all tasks for a repository and pull request.
	GetByPR(ctx context.Context, repo string, pr int) ([]*Task, error)

	// FindTableOwners returns the pull requests that stored tasks attribute a
	// table to, most recently seen first. The plan path uses it to tell a drop
	// the planning PR proposes from a drop of a table another pull request
	// created and has not merged yet — SchemaBot's schema-first
	// workflow applies from the PR before the code merges, so the live database
	// legitimately carries tables no merged tree describes.
	//
	// Tasks from CLI-originated applies carry no pull request and are excluded;
	// every other state is included, since a task that named the table is an
	// ownership signal regardless of how its apply ended.
	//
	// The result is capped at a recency window rather than returning a table's
	// whole history, because the caller resolves each owner's state against
	// GitHub one at a time.
	FindTableOwners(ctx context.Context, ref TableRef) ([]TableOwner, error)

	// List returns tasks matching the filter criteria.
	List(ctx context.Context, filter TaskFilter) ([]*Task, error)

	// ReapStrandedRetryable hardens to failed the failed_retryable task rows
	// whose parent apply has already settled, returning what it reaped (at
	// most limit rows, oldest first). A failed_retryable task promises a retry, but
	// retries are dispatched by the parent's recovery path: once the parent has
	// settled, no driver will ever pick the row up again, so the promise is
	// dead. Left in place, the row poisons every reader that treats
	// failed_retryable as "a retry is coming" — most critically the control
	// plane's remote-progress snapshot, which copies the row verbatim and reads
	// it as a permanent retryable pause. Such rows are the residue of a partial
	// failure write: a task update that errored mid-transition, or a retryable
	// writer racing a concurrent failure writer.
	//
	// The row keeps its own error message — its failure is real; only the
	// retry promise is retired — so the task is hardened to failed rather than
	// mirroring the parent's state. Only settled parents (completed, failed,
	// cancelled, reverted) that have been quiescent past the retryable-task
	// reaper's own window qualify — longer than the retryable-recovery
	// freshness window (and than ReapStranded's), so a retry admitted at the
	// freshness window's edge, which refreshes the parent heartbeat on claim,
	// can never race the reap. Stopped and failed_retryable parents are
	// resumable, and their failed_retryable tasks belong to the resume/retry
	// path. A row whose apply_operation carries a live lease is left alone
	// whatever its parent says, because a driver holds it. Each write
	// re-verifies the row is still failed_retryable, the parent is still
	// settled, and the operation is still unleased, so a row a concurrent writer
	// advanced or a driver claimed is skipped rather than overwritten. The parent
	// apply row is never touched.
	//
	// One instance reaps per pass, guarded by an advisory lock;
	// ErrStrandedTaskReaperBusy reports that another instance holds it. As with
	// ReapStranded, the lock is an efficiency gate, not a safety one.
	ReapStrandedRetryable(ctx context.Context, limit int) ([]*ReapedTask, error)

	// ReapStrandedActive settles to their parent apply's recorded outcome the
	// task rows still in an active state under a settled parent, returning what
	// it reaped (at most limit rows, oldest first). A driver that records the
	// parent's verdict and exits before closing its task rows leaves them
	// describing work that will never resume: the verdict is final, so nothing
	// revisits the children, and the row reads as live work forever. That is
	// what makes a completed apply render a table still copying, and the only
	// writer that may correct it is one holding a lease — which a reader is not.
	//
	// The row takes the parent's verdict rather than a decided one: every
	// settled parent state is also a terminal task state, and a task whose own
	// outcome was never recorded is never assumed to have succeeded, so under a
	// failed parent it settles failed and carries the parent's explanation when
	// it has none of its own. completed_at is stamped because every settled
	// parent state is non-resumable.
	//
	// failed_retryable rows are excluded: they are ReapStrandedRetryable's, on a
	// far longer window, because the parent's recovery path may still dispatch
	// their retry. Only settled parents (completed, failed, cancelled, reverted)
	// quiescent past the reaper's window qualify — stopped and failed_retryable
	// parents are resumable, and their tasks belong to the resume path.
	//
	// A settled parent is not on its own a promise that nothing is running
	// underneath it: under a fan-out rollout one failed deployment settles the
	// apply while its siblings keep driving, and a sibling drive holds only an
	// operation lease, so it never touches the parent row. What excludes those
	// rows is the lease itself — a row whose apply_operation carries a
	// heartbeated lease belongs to the driver holding it, by the same test a
	// driver applies before taking an operation from a peer. Each write
	// re-verifies the row's state, the parent's, the row's own quiescence, and
	// that the operation is still unleased, so a row a concurrent writer advanced
	// or a driver claimed is skipped rather than overwritten. The parent apply row
	// is never touched.
	//
	// One instance reaps per pass, guarded by an advisory lock;
	// ErrStrandedActiveTaskReaperBusy reports that another instance holds it. As
	// with ReapStranded, the lock is an efficiency gate, not a safety one.
	ReapStrandedActive(ctx context.Context, limit int) ([]*ReapedTask, error)
}

// ErrStrandedTaskReaperBusy reports that another instance holds the stranded
// retryable-task reaper lock, so this pass did no work. It is an expected
// outcome on every instance but one, not a failure.
var ErrStrandedTaskReaperBusy = errors.New("another instance is reaping stranded retryable tasks")

// ErrStrandedActiveTaskReaperBusy reports that another instance holds the
// stranded active-task reaper lock, so this pass did no work. It is an expected
// outcome on every instance but one, not a failure.
var ErrStrandedActiveTaskReaperBusy = errors.New("another instance is reaping stranded active tasks")

// ReapedTask records one failed_retryable task row hardened to failed under a
// settled parent apply, carrying both rows so callers can log what the reaper
// did with the canonical triage attributes.
type ReapedTask struct {
	Task   *Task
	Parent *Apply
}

// TableRef names one table in a single deployment target. Namespace
// is deliberately absent: matching on the table name alone across a database's
// namespaces over-matches, and for the ownership lookup over-matching is the
// safe direction — it annotates a drop rather than presenting it bare.
type TableRef struct {
	Database     string
	DatabaseType string
	Environment  string
	TableName    string
}

// TableOwner is a pull request that stored tasks attribute a table to. LastSeen is the most recent task creation time for that pull request, so
// callers can present the newest attribution first.
type TableOwner struct {
	Repository  string
	PullRequest int
	LastSeen    time.Time
}

// ApplyCommentStore tracks GitHub PR comment IDs for apply lifecycle management.
// Enables edit-in-place behavior: comments are updated rather than posted anew.
type ApplyCommentStore interface {
	// Upsert creates or updates a comment record.
	// On conflict (same apply_id + comment_state), updates the github_comment_id.
	Upsert(ctx context.Context, comment *ApplyComment) error

	// Get returns a comment by (apply_id, comment_state), or nil if not found.
	Get(ctx context.Context, applyID int64, commentState string) (*ApplyComment, error)

	// ListByApply returns all comments for an apply, ordered by id ascending.
	ListByApply(ctx context.Context, applyID int64) ([]*ApplyComment, error)

	// IncrementEditCount atomically increments the edit count and updates
	// last_edited_at for a comment. Called after each successful edit.
	IncrementEditCount(ctx context.Context, applyID int64, commentState string) error

	// DeleteByApply removes all comment records for an apply. It is
	// deliberately lease-agnostic: it serves per-apply teardown where the
	// apply row itself is being removed, so no live drive holds a lease that
	// could fence it.
	DeleteByApply(ctx context.Context, applyID int64) error

	// Supersede retires the tracked comment for a single (apply_id, comment_state)
	// by stamping superseded_at — the row and the GitHub comment are kept, but
	// SchemaBot no longer treats it as the active comment for its state. A later
	// Upsert for the same state clears superseded_at. A missing or already-
	// superseded row is not an error.
	Supersede(ctx context.Context, applyID int64, commentState string) error

	// ClearPendingFreeze removes the owed-freeze marker an earlier release
	// wrote (PendingFreezeCommentID) for a single (apply_id, comment_state)
	// once the superseded comment's frozen rendering has landed on GitHub. A
	// missing row or an already-clear marker is not an error.
	ClearPendingFreeze(ctx context.Context, applyID int64, commentState string) error

	// RecordFrozenBody stores the frozen rendering owed to freezeCommentID,
	// before the GitHub edit is attempted. It writes only while the row still
	// owes that comment's freeze and has no body stored, and reports whether
	// it wrote; false means a body is already stored or the freeze is no
	// longer owed, and the caller reloads the row to see which.
	RecordFrozenBody(ctx context.Context, applyID int64, commentState string, freezeCommentID int64, body string) (bool, error)

	// ClearFreeze removes the owed freeze (FreezeCommentID and FrozenBody)
	// for a single (apply_id, comment_state) once freezeCommentID's frozen
	// rendering has landed on GitHub. It clears only a freeze owed to that
	// comment, so a newer rotation's marker is never dropped. A missing row
	// or an already-clear marker is not an error.
	ClearFreeze(ctx context.Context, applyID int64, commentState string, freezeCommentID int64) error

	// ClaimSummaryComment atomically claims the right to publish the terminal
	// summary comment for an apply in terminalState by inserting the summary
	// marker as a claim sentinel (github_comment_id = 0). A marker that records
	// a summary posted for an earlier terminal state does not block the claim:
	// it is converted back into a claim sentinel. That is a marker a resume
	// rotation superseded, or an active marker whose SummarizedState names a
	// different terminal state the apply can leave, such as a stop's summary
	// when the started apply completes before any rotation consumed it. A
	// marker for a settled state blocks every claim, since that outcome is
	// final and a claim for another state comes from a stale read. An active
	// marker for a different state converts only while the apply is still in
	// terminalState, so a claim read before the apply was started again cannot
	// record a summary of a state the apply has left. Exactly one caller wins
	// per terminal state: the winner posts the summary and records
	// the real comment ID and the state it describes via Upsert; every loser
	// skips. The claim — not the apply lease — is the exactly-once authority
	// for the summary, so a writer whose lease was re-claimed (stop
	// reconciliation, resume) can still be beaten to the post without a
	// duplicate. Returns true when this caller won the claim.
	ClaimSummaryComment(ctx context.Context, applyID int64, terminalState string) (bool, error)

	// SettleSummaryForResume settles the summary marker a resume rotation
	// rotated for, in one write decided under a lock on the apply row, and
	// reports what it did. It touches the marker only while the marker is
	// active and still records githubCommentID: a terminal publish that came
	// after the summary the rotation saw owns the marker from then on. While
	// the apply is active it consumes the marker, so the apply's next terminal
	// publish claims a fresh summary. Once the apply has reached its next
	// terminal state it marks the marker SummaryRotatedPast instead: consuming
	// it would leave the next resume nothing to rotate on, and leaving it
	// as it was would block the summary that state is owed. With a lease in
	// context the write requires it, and a lost lease surfaces as
	// ErrApplyLeaseLost.
	SettleSummaryForResume(ctx context.Context, applyID int64, githubCommentID int64) (ResumeSummarySettlement, error)

	// ReclaimStaleSummaryClaim takes over a summary claim sentinel whose holder
	// crashed between claiming and posting: a sentinel (github_comment_id = 0)
	// not updated for at least SummaryClaimStaleAfter. Ownership transfers by
	// bumping updated_at, so concurrent reclaimers race on the same conditional
	// update and exactly one wins. Returns true when this caller now owns the
	// claim; false when the sentinel is missing, fresh, or already a real
	// comment.
	ReclaimStaleSummaryClaim(ctx context.Context, applyID int64) (bool, error)

	// ReleaseSummaryClaim releases a summary claim this caller won but could not
	// convert into a posted comment, so a later publisher (or startup
	// reconciliation) can retry immediately instead of waiting out the stale-
	// claim window. Deletes only the sentinel form of the marker — a recorded
	// real comment is never released.
	ReleaseSummaryClaim(ctx context.Context, applyID int64) error

	// ClaimProgressCommentAuthority atomically claims — or renews for its
	// current holder — the durable authority to edit the tracked progress
	// comment of an apply whose parent apply lease is legitimately unheld
	// because its work runs under operation leases. The claim is a conditional
	// update on the tracked progress comment row: it succeeds when the row has
	// no recorded observer, when the caller already holds it, or when the
	// recorded observer's heartbeat is older than
	// ProgressCommentAuthorityStaleAfter (a crashed holder). Exactly one of any
	// set of concurrent claimants wins the same handover, so two observers can
	// never both believe they own the comment. Returns true when the caller now
	// holds the authority; false when another observer holds it or no tracked
	// progress comment row exists to claim. Deliberately lease-agnostic — the
	// claim itself is the authority, mirroring the terminal summary claim.
	ClaimProgressCommentAuthority(ctx context.Context, applyID int64, owner string) (bool, error)
}

// ProgressCommentAuthorityStaleAfter is how long the progress-comment
// authority may go without a renewal before its holder is considered gone and
// another observer may take the authority over. Holders renew on every
// admitted GitHub side effect (at least once per progress poll tick), so
// anything older than this window is a stopped observer, not a slow one. It
// matches the apply lease staleness bound so comment ownership hands over on
// the same clock as drive ownership.
const ProgressCommentAuthorityStaleAfter = ApplyLeaseStaleAfter

// SummaryClaimStaleAfter is how long a summary claim sentinel
// (apply_comments row with github_comment_id = 0) may go without an update
// before it is considered abandoned by a crashed publisher and becomes
// reclaimable. Claims are normally held only for the duration of one GitHub
// post, so anything older than this window is a crash, not a slow post.
const SummaryClaimStaleAfter = 2 * time.Minute

// MissingSummaryLookback is how long after reaching a terminal state an apply
// stays eligible for summary reconciliation. Reconciliation runs on every
// reconcile pass, so the window is what lets a summary whose publish failed
// during a long GitHub outage still be posted once GitHub recovers.
const MissingSummaryLookback = 24 * time.Hour

// UnpublishedOutcomeLookback is how long after its outcome was stored a check
// whose GitHub Check Run never showed that outcome stays eligible for terminal
// check reconciliation. The window lets the outcome publish once a long GitHub
// outage ends. Past it the Check Run keeps what it last showed, which for a
// finished apply is still "in progress" and still blocks merge, until the next
// fold of the PR's aggregate.
const UnpublishedOutcomeLookback = 24 * time.Hour

// PlanCommentStore tracks plan comments posted on PRs so a newer plan comment
// for the same database can retire the ones it supersedes — minimizing a
// comment an apply acted on, deleting one no apply acted on. Rows exist
// only for comments actually posted; minimized_at and deleted_at are set only
// after the corresponding GitHub call succeeded, so an unretired row is always
// retried by the next supersede.
// Insert canonicalizes the provided comment's repository, database, and
// database type in place before persisting. EnvironmentScope is stored as
// given: no query predicate filters on it, and its consumers compare it in Go
// against a scope built from the configured environment names.
type PlanCommentStore interface {
	// Insert stores a newly posted plan comment and sets comment.ID.
	Insert(ctx context.Context, comment *PlanComment) error

	// ListUnretiredForSlot returns the comments neither minimized nor deleted
	// for a (repository, pull_request, database) slot, ordered by id
	// ascending. The caller decides which of them a newly posted comment
	// supersedes.
	ListUnretiredForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*PlanComment, error)

	// ListForSlot returns every comment recorded for a (repository,
	// pull_request, database) slot, minimized and deleted ones included,
	// ordered by id ascending. A caller reconstructing which comment the PR
	// showed at an earlier moment needs the comments retired since, with the
	// times they were retired.
	ListForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*PlanComment, error)

	// ListUnretiredForRepoPR returns the comments neither minimized nor
	// deleted for a whole pull request, across every database, ordered by id
	// ascending. A caller that resolved no database — a delivery that
	// discovers no schema config, or one whose discovery failed — still has
	// to retire the plan comments an earlier head left behind, and has no
	// slot to key.
	ListUnretiredForRepoPR(ctx context.Context, repo string, pr int) ([]*PlanComment, error)

	// MarkMinimized stamps minimized_at after the GitHub minimize call
	// succeeded. An already-minimized row is not an error.
	MarkMinimized(ctx context.Context, id int64) error

	// MarkDeleted stamps deleted_at. The sweep stamps it before it calls the
	// GitHub delete, so every reader that lists unretired comments stops
	// treating the comment as shown while the delete is in flight. It reports
	// whether this call stamped the row: a row already marked, by another
	// sweep or an earlier delete, or a missing row, reports false and is not
	// an error, so only the sweep that stamped the row goes on to delete it
	// or clear the mark.
	MarkDeleted(ctx context.Context, id int64) (bool, error)

	// UnmarkDeleted clears deleted_at on a comment whose GitHub delete did not
	// happen, so the comment is listed as unretired again and a later sweep
	// retries it. Only the sweep whose MarkDeleted stamped the row calls it.
	// A row that is not marked deleted is not an error.
	UnmarkDeleted(ctx context.Context, id int64) error
}

// ApplyOperationStore manages per-(apply, deployment, operation_key) child rows
// for multi-operation applies. One apply owns 1..N apply_operations rows.
type ApplyOperationStore interface {
	// CountInProgress returns how many apply operations are in progress,
	// whatever their parent's state: started by a driver and not yet terminal,
	// by the rule that keeps a rollout's targets reserved. A terminal parent
	// can still have an operation copying, so a reader deciding whether any
	// work is live reads this beside ApplyStore.GetUnsettled.
	CountInProgress(ctx context.Context) (int, error)

	// Insert stores a new apply_operations row and returns its ID.
	// Fails with a uniqueness error if (apply_id, deployment, operation_key)
	// already exists.
	Insert(ctx context.Context, ad *ApplyOperation) (int64, error)

	// Get returns a child row by ID, or nil if not found.
	Get(ctx context.Context, id int64) (*ApplyOperation, error)

	// GetLocked returns a child row by ID read under its row lock, or nil if
	// not found. A claim holds that lock from the moment it selects the row
	// until it commits, so the answer reflects any claim in flight on the row
	// when GetLocked was called: it waits for that claim to commit or roll
	// back. Use it to confirm a decision a claim racing the read would change.
	GetLocked(ctx context.Context, id int64) (*ApplyOperation, error)

	// GetByApplyAndDeployment returns the legacy unkeyed child row for
	// (apply_id, deployment), or nil if not found.
	GetByApplyAndDeployment(ctx context.Context, applyID int64, deployment string) (*ApplyOperation, error)

	// GetByApplyDeploymentAndOperationKey returns the child row for
	// (apply_id, deployment, operation_key), or nil if not found.
	GetByApplyDeploymentAndOperationKey(ctx context.Context, applyID int64, deployment, operationKey string) (*ApplyOperation, error)

	// FailedSiblingHaltingOperation returns the failed work row that halts
	// the work row operationID of apply applyID, or nil when nothing halts
	// it. A row is halted when another work row of its own rollout member
	// (the same deployment and target, such as another shard of the same
	// target) has failed and its own on_failure is halt. An on_failure value
	// other than continue or pause behaves like halt. Pause holds the
	// rollout for an operator to release rather than ending it, so it halts
	// nothing that is already running. An apply a remote dispatch created
	// leaves its order to the dispatcher, so its rows are never halted here.
	// When several siblings have failed, the earliest one is returned.
	FailedSiblingHaltingOperation(ctx context.Context, applyID, operationID int64) (*ApplyOperation, error)

	// ListByApply returns all child rows for an apply in (created_at, id) order.
	ListByApply(ctx context.Context, applyID int64) ([]*ApplyOperation, error)

	// ListByApplies returns all child rows for the requested applies in
	// (apply_id, created_at, id) order.
	ListByApplies(ctx context.Context, applyIDs []int64) ([]*ApplyOperation, error)

	// ListRecentTargets returns each distinct (database, environment, target)
	// that an apply of databaseType ran an operation against, among applies
	// last written (updated_at) within lookback of the storage database's
	// clock, so an apply that settled recently counts however old it is,
	// ordered by
	// database, environment, then target, each compared bytewise, so every
	// dialect returns the same order. Tuples are distinct byte for byte, so
	// targets that differ only by case are listed separately, as the
	// resolver keys they are. Operations without a target are skipped. A
	// lookback under one microsecond is rejected. It
	// tells a data plane, which resolves targets on demand rather than
	// listing them in config, which targets it has applied to.
	ListRecentTargets(ctx context.Context, databaseType string, lookback time.Duration) ([]AppliedTarget, error)

	// UpdateState transitions a child row to a new state. Updates the state
	// column only; for transitions that should also stamp started_at or
	// completed_at, use MarkStarted / MarkCompleted / MarkFailed instead.
	UpdateState(ctx context.Context, id int64, newState string) error

	// MarkStoppedNeverStarted returns an operation claimed out of pending to
	// stopped before its first dispatch, clearing the started_at its claim
	// stamped, so the row still reads as never started: a later start requeues
	// it and a cancel settles it as never started. It is fenced like
	// UpdateState.
	MarkStoppedNeverStarted(ctx context.Context, id int64) error

	// MarkResumedRunning moves an operation a start resumed from resuming to
	// running once its engine is working again, and reports whether it did. It
	// changes nothing when the row has moved on from resuming. It requires the
	// operation lease in ctx for this row, and a row that no longer carries
	// that lease surfaces as ErrApplyLeaseLost.
	MarkResumedRunning(ctx context.Context, id int64) (bool, error)

	// MarkStarted sets state=running and started_at on a child row.
	MarkStarted(ctx context.Context, id int64) error

	// MarkCompleted sets state=completed and completed_at on a child row.
	MarkCompleted(ctx context.Context, id int64) error

	// MarkFailed sets state=failed, error_message, and completed_at on a child row.
	MarkFailed(ctx context.Context, id int64, errMsg string) error

	// MarkFailedRetryable pauses a child row for automatic retry: it sets
	// state=failed_retryable and error_message and leaves completed_at unset,
	// since the row is resumable rather than terminal. The claim re-leases the
	// row only while its parent apply is failed_retryable and has retry budget
	// left, so the pause is bounded by the parent's recovery budget. Use it for
	// a drive that records its own outcome on a row with no tasks to derive one
	// from, such as a group_finalizer; a row with tasks derives the state from
	// them and writes it through UpdateState.
	MarkFailedRetryable(ctx context.Context, id int64, errMsg string) error

	// MarkTerminal sets a terminal state and stamps completed_at on a child row.
	// Use for terminal states that record a reconciliation time (cancelled,
	// reverted). Do not use for stopped: stopped is resumable, so it keeps
	// completed_at nil (use UpdateState). Use MarkCompleted / MarkFailed for
	// completed / failed.
	MarkTerminal(ctx context.Context, id int64, newState string) error

	// SaveExternalID stores the remote data plane's apply_id, and its
	// apply_operation_id when the data plane named one (externalOperationID
	// may be empty), on the operation that owns the dispatch. Both ids land in
	// one write, so no reader ever sees an operation correlated to a remote
	// apply without the remote operation its progress and cutover address.
	// The write is atomic with its deployment invariant: in one transaction
	// the store locks the apply's operation rows, verifies the operation's
	// deployment records no remote apply id other than the one being stored
	// and the operation records no other remote operation id, and only then
	// writes. Sibling operations of one deployment persist concurrently across
	// the driver pool, so a check outside the writing transaction cannot stop
	// two of them from recording divergent ids. Deployment divergence returns
	// an error wrapping ErrRemoteApplyDeploymentIDConflict.
	SaveExternalID(ctx context.Context, applyID, operationID int64, externalID, externalOperationID string) error

	// ApplyIdentifierForRemoteApply returns the identifier of the apply this
	// control plane dispatched as the given remote apply, or "" when it
	// dispatched no such thing. It answers the question an operator asks about
	// someone else's work: the data plane names the change holding a database by
	// its own identifier, which resolves nowhere the operator can reach, and this
	// turns that into the handle their CLI accepts.
	//
	// A remote apply this control plane did not start is the ordinary empty
	// answer, not an error — another control plane or a direct engine run owns
	// it, and there is no handle to offer. A whole-apply drive records the
	// remote identifier on the apply row, and an operation-scoped drive on each
	// operation row, because a multi-operation apply has no single
	// authoritative remote identifier, so both are read. Every row carrying one
	// remote apply id belongs to the same parent, so more than one parent
	// matching means the correlation itself is broken and the store refuses to
	// guess.
	ApplyIdentifierForRemoteApply(ctx context.Context, externalID string) (string, error)

	// SaveEngineResumeState stores opaque engine resume state on the operation.
	SaveEngineResumeState(ctx context.Context, operationID int64, resumeState *EngineResumeState) error

	// GetEngineResumeState returns opaque engine resume state for the operation.
	GetEngineResumeState(ctx context.Context, operationID int64) (*EngineResumeState, error)

	// ClearEngineResumeState removes the operation's engine resume state, so a
	// later GetEngineResumeState reports ErrEngineResumeStateNotFound and the
	// next drive starts the engine work afresh. Use it only when the engine has
	// proved it holds none of the work the state described; state naming work
	// that may be live is never cleared. The write takes the same lease guard
	// as the other operation writes. Returns ErrApplyOperationNotFound if no
	// row matches the ID.
	ClearEngineResumeState(ctx context.Context, operationID int64) error

	// SaveProgressMetadata stores the latest engine progress display metadata.
	// A new attempt can display the prior attempt's position until its first progress save.
	SaveProgressMetadata(ctx context.Context, operationID int64, metadata map[string]string) error

	// FindNextApplyOperation atomically claims the next child row that needs
	// attention and rotates a fresh operation lease (owner + token) onto it in
	// the same transaction, returning the row populated with that lease.
	//
	// Pending rows are transitioned to running and stamped with started_at; a
	// stopped row whose parent apply has a pending start or cancel request is
	// claimable and is transitioned to resuming (so the request-gated stopped
	// predicate stops matching once the row is claimed); already-active rows whose
	// heartbeat has been stale for more than one minute are re-leased without
	// changing their state. Other terminal rows
	// (completed/failed/cancelled/reverted) are never claimed.
	//
	// A pending row starts only once its cutover_policy and on_failure admit it
	// past the earlier rollout members of its apply. A member is a (deployment,
	// target) pair, so the targets of one deployment are ordered exactly like the
	// deployments of a map, while the operations of one member (a sharded
	// target's per-shard work) do not gate each other's start. Under barrier
	// and parallel they cut over through FindNextApplyOperationCutover; under
	// rolling they cut over in their own drives. A member's finalizer starts
	// only once the work it finalizes has completed. Under rolling it then
	// waits for every earlier member to complete; under barrier and parallel it
	// waits for every earlier deployment to complete, and an earlier target of
	// its own deployment holds it only while that target has failed, is
	// retrying, or was stopped, cancelled or reverted, as at cutover.
	//
	// owner identifies the claiming driver and is required; it is recorded as
	// the operation's lease owner. Returns the claimed row, or nil if nothing
	// needs work. A row claimed from pending or stopped is returned with the
	// state it was claimed from, which is how the caller tells a claim that
	// starts an operation from a retry or a recovery.
	//
	// opts narrow what the claim may match; see OperationClaimFilter. With
	// ReportClaimContention, a claim that took nothing while a lock-free
	// reread found an operation it could take returns
	// ErrOperationClaimContended instead of nil.
	FindNextApplyOperation(ctx context.Context, owner string, opts ...OperationClaimOption) (*ApplyOperation, error)

	// FindNextApplyOperationCutover atomically claims the next operation parked
	// at the cutover barrier that no earlier sibling holds, and rotates a fresh
	// operation lease onto it in the same transaction. It is the cutover
	// counterpart to FindNextApplyOperation: that primitive gates the copy phase
	// (claims pending rows → running); this one gates the cutover phase.
	//
	// A waiting_for_cutover row is claimed and transitioned to cutting_over
	// once it is parked, unless an earlier operation of another deployment has
	// not completed, so deployments cut over strictly in order; an earlier
	// operation of its own deployment has failed, is retrying (by its own state
	// or a task retrying under it), or was stopped, cancelled or reverted (with
	// the on_failure "continue" exemption for a terminal-failed one); a stop
	// control request is pending
	// for the apply, or the apply already has as many cutovers in flight as its
	// per-apply driver cap allows. The cap is admitted under a lock on the
	// parent apply row, so concurrent drivers cannot overshoot it. An earlier
	// target of the same deployment that is still copying or cutting over does
	// not hold it.
	// Separately, a row already in cutting_over or
	// revert_window whose heartbeat has been stale for more than one minute is
	// re-leased without changing its state — recovering an in-flight cutover whose
	// driver died, which carries no ordering gate.
	//
	// owner identifies the claiming driver and is required. opts carry the
	// deployment caps (CapDeploymentDrivers) that also bound how many of a
	// deployment's operations cut over at once. Returns the claimed row, or nil
	// if nothing is ready to cut over.
	FindNextApplyOperationCutover(ctx context.Context, owner string, opts ...OperationClaimOption) (*ApplyOperation, error)

	// CutoverBlocker returns the earliest earlier operation of another rollout
	// member (deployment, target) that holds the operation's cutover, or nil
	// when nothing does. It applies the same rule as
	// FindNextApplyOperationCutover: an earlier operation of another deployment
	// holds until it has completed, and one of the same deployment holds only
	// while it has failed, is retrying (by its own state or a task under it),
	// or was stopped, cancelled or reverted, unless the rollout's on_failure
	// policy continues past its terminal failure. A
	// manually requested cutover uses it so that it is held exactly where the
	// automatic cutover claim would be. Operations of the same member, its
	// shards and tables, never hold each other's requested cutover: the request
	// addresses the member's remote apply, which takes whichever of them are
	// parked. It claims nothing.
	CutoverBlocker(ctx context.Context, operationID int64) (*ApplyOperation, error)

	// ReleaseClaim releases an operation lease the calling driver holds but
	// cannot use — typically because the parent apply lease it also needs was
	// transiently unclaimable. It clears the lease fields and backdates the
	// heartbeat past the staleness window so the row is re-claimable on the
	// next poll, instead of sitting on the fresh lease until it goes stale.
	// The row's state is left unchanged: the released row re-enters through
	// the stale-active recovery arm of FindNextApplyOperation, the same path
	// that recovers a crashed driver's work.
	//
	// The write is guarded on the lease token. Reports false when the lease no
	// longer matches (another writer rotated or cleared it), in which case the
	// row has moved on and needs nothing from the caller.
	ReleaseClaim(ctx context.Context, lease OperationLease) (bool, error)

	// ReturnUnstartedClaim hands back an operation a driver claimed to start
	// but will not start, as it was before the claim: an operation claimed out
	// of pending goes back to pending with no started_at, and one claimed out
	// of stopped goes back to stopped. claimedFrom is that earlier state,
	// pending or stopped. Unlike ReleaseClaim, the row does not re-enter as
	// active work a later claim would drive without starting it again. The
	// write is guarded on the lease token and on the state the claim moved
	// the row to; it reports false when either no longer matches.
	ReturnUnstartedClaim(ctx context.Context, lease OperationLease, claimedFrom string) (bool, error)

	// ResumeRetryClaim moves an operation a driver re-claimed out of
	// failed_retryable to running, as its drive begins. failed_retryable says
	// no driver is driving the operation, so a row that kept it under a live
	// drive would show as retrying until the drive ended. The write is a
	// compare-and-set on failed_retryable and the lease token; it reports
	// false when either no longer matches, which includes an operation the
	// claim already moved.
	ResumeRetryClaim(ctx context.Context, lease OperationLease) (bool, error)

	// ReleaseFinishedClaim hands back the lease on an operation whose drive has
	// ended. A drive that finishes leaves its lease in place, so the row it
	// walks away from is indistinguishable from one a driver just claimed —
	// same state, same owner, same fresh heartbeat. Anything reading the lease
	// to decide whether a drive is in progress therefore has to treat the
	// leftover as live until it goes stale. Clearing it at the point the drive
	// ends makes a fresh lease mean what it says.
	//
	// "Ended" is failed_retryable plus the settled states (SettledApplyStates:
	// terminal minus stopped). A stopped operation is terminal but still
	// addressable — a driver may claim it and resume writing under its lease —
	// so its lease is not this call's to clear.
	//
	// Unlike ReleaseClaim it carries the heartbeat forward instead of
	// backdating it: the write that ended the drive set it, so it already says
	// when the row last moved, and re-claim timing stays exactly as that write
	// left it.
	//
	// The write is guarded on the lease token and on the ended states, so it is
	// a no-op when a peer already rotated the lease or the row moved on. Reports
	// whether the lease was cleared.
	//
	// Callers must not invoke this during shutdown drain: an interrupted drive
	// reaches an ended state without its engine having come down, and the
	// shutdown handback is the path that waits for the halt before releasing.
	ReleaseFinishedClaim(ctx context.Context, lease OperationLease) (bool, error)

	// Heartbeat refreshes the child row's updated_at timestamp to extend the
	// claim's lease while a driver is acting on it. Mirrors ApplyStore.Heartbeat
	// semantics: silent no-op when the row no longer exists.
	Heartbeat(ctx context.Context, id int64) error

	// DeleteByApply removes all child rows for an apply (cleanup on apply delete).
	DeleteByApply(ctx context.Context, applyID int64) error

	// MarkPendingStoppedByApply transitions every still-pending operation of an
	// apply to stopped, returning the number of rows changed. Used by operator
	// stop reconciliation: once a stop is pending the claim gate keeps pending
	// siblings from starting, so they are terminalized here to let the apply
	// settle instead of stranding non-terminal under on_failure "continue". Only
	// pending rows are touched; running/terminal rows are left untouched. stopped
	// is resumable, so completed_at is left nil. Apply-lease guarded when a lease
	// is present in ctx.
	MarkPendingStoppedByApply(ctx context.Context, applyID int64) (int64, error)

	// MarkPendingCancelledByApply transitions every operation of an apply that
	// never started to cancelled, returning the number of rows changed: the
	// pending ones, and the stopped ones a stop reached while still pending.
	// Used once a cancel is pending: an operation that never started changed
	// nothing on its target, so it settles on the spot rather than outliving a
	// cancelled rollout. A stopped operation that had started is left to the
	// drive that delivers the cancel to it. completed_at is stamped, and writes
	// are lease guarded the same way as MarkPendingStoppedByApply.
	MarkPendingCancelledByApply(ctx context.Context, applyID int64) (int64, error)

	// RequeueNeverStartedForStartByApply moves every stopped operation of an
	// apply that never started back to pending, returning the number of rows
	// changed. A stop reaches such a row while it is still pending, so it has
	// written nothing to its target; once a start is pending it is queued
	// work again, and pending is what it is. The write happens only while a
	// start request is pending and neither a stop nor a cancel request is,
	// checked in the same transaction under the apply row's lock, so a stop
	// or cancel accepted after the start keeps every row it reached. The
	// caller's lease is checked in that transaction too.
	RequeueNeverStartedForStartByApply(ctx context.Context, applyID int64) (int64, error)

	// ReapStranded mirrors the parent's outcome onto pending, unleased operation
	// rows whose parent apply settled long enough ago to be quiescent, returning
	// what it reaped (at most limit rows, oldest first). A pending row under a
	// settled parent describes work that will never run — the rollout's verdict was
	// recorded on the parent — so leaving it pending makes that state mean two
	// different things and hides genuinely stranded work behind harmless history.
	//
	// Only completed, failed, cancelled, and reverted parents qualify. stopped and
	// failed_retryable parents are resumable: their pending rows belong to the
	// resume path, which claims them once the parent is active again. Each write
	// is guarded on the row still being pending and unleased, so a row a driver
	// claimed or advanced in the meantime is skipped rather than overwritten, and
	// the parent apply row is never touched.
	//
	// One instance reaps per pass, guarded by an advisory lock;
	// ErrStrandedReaperBusy reports that another instance holds it. The lock is an
	// efficiency gate, not a safety one: every write is already guarded and
	// idempotent, so concurrent reapers would be correct but would each pay the
	// full scan to find rows the first one already settled.
	ReapStranded(ctx context.Context, limit int) ([]*ReapedOperation, error)
}

// ErrStrandedReaperBusy reports that another instance holds the stranded-operation
// reaper lock, so this pass did no work. It is an expected outcome on every
// instance but one, not a failure.
var ErrStrandedReaperBusy = errors.New("another instance is reaping stranded apply operations")

// ReapedOperation records one operation row settled from its parent apply's
// outcome, carrying both rows so callers can log what the reaper did with the
// canonical triage attributes.
type ReapedOperation struct {
	Operation *ApplyOperation
	Parent    *Apply
}

// ApplyLogStore manages apply log entries for debugging and audit.
// Logs capture state transitions, errors, and events during schema changes.
// Logs of a stopped or in-flight apply are kept for as long as the apply can
// still change. Logs of a settled apply are kept for audit purposes until a
// retention sweep removes them with DeleteForSettledAppliesOlderThan.
//
// Ordering contract: every read returns entries ordered by created_at
// ascending, with ties on created_at broken by ascending id so entries keep
// their insertion order. Callers rendering log tails (PR comments, the logs
// API) depend on same-timestamp bursts reading in the order they were
// appended, so implementations must provide the tie-break regardless of the
// backing store's timestamp precision.
type ApplyLogStore interface {
	// Append adds a new log entry.
	Append(ctx context.Context, log *ApplyLog) error

	// GetByApply returns all logs for an apply, ordered by created_at
	// ascending with ties broken by ascending id.
	GetByApply(ctx context.Context, applyID int64) ([]*ApplyLog, error)

	// GetRecentByApply returns the newest limit logs for an apply, ordered by
	// created_at ascending (ties broken by ascending id) so the result reads
	// chronologically. The query is bounded — long-running applies can
	// accumulate far more log rows than a caller rendering a tail needs.
	GetRecentByApply(ctx context.Context, applyID int64, limit int) ([]*ApplyLog, error)

	// List returns the newest Limit logs matching the filter criteria,
	// ordered by created_at ascending (ties broken by ascending id) so the
	// result reads chronologically.
	List(ctx context.Context, filter ApplyLogFilter) ([]*ApplyLog, error)

	// DeleteForSettledAppliesOlderThan deletes at most limit log entries that
	// belong to an apply settled more than age ago, and returns how many it
	// deleted. It takes the applies that settled longest ago first, and makes no
	// promise about the order of one apply's entries. Settled means one of
	// state.SettledApplyStates
	// (completed, failed, cancelled, reverted), and the age is measured from the
	// apply's completed_at. It never deletes an entry of a stopped apply, which
	// can be resumed, or of any in-flight apply, however old their entries are,
	// and it never deletes an entry of an apply with no completed_at. An apply a
	// driver still holds a fresh lease on, on the apply or on any operation, also
	// keeps its entries: under a rollout one deployment's failure settles the
	// apply while a sibling is still driven.
	//
	// The cutoff is evaluated on the database clock rather than the caller's, so
	// the same age cuts at the same instant on every pod. A non-positive age or
	// limit, or a limit above MaxApplyLogPurgeBatch, is an error and deletes
	// nothing.
	//
	// The call reads only applies after the cursor after, and returns the cursor
	// to pass to the next call: the last apply it finished with, or after itself
	// when it finished with none. Applies that settled in the same second are
	// taken in a fixed order, so a run of calls takes each of them once. A call
	// that deletes fewer than limit entries either found nothing more to take
	// after the cursor or lost some entries to a driver that claimed their apply
	// in the meantime. Either way a caller can start again from the zero value,
	// and ApplyLogPurgeCursor says why it should.
	DeleteForSettledAppliesOlderThan(ctx context.Context, age time.Duration, limit int, after ApplyLogPurgeCursor) (int64, ApplyLogPurgeCursor, error)

	// CountForSettledAppliesOlderThan returns how many log entries
	// DeleteForSettledAppliesOlderThan would be free to delete for the same age,
	// with no limit: entries of applies settled more than age ago, measured on the
	// database clock, that no driver holds a fresh lease on. It changes nothing,
	// so a dry run can report what a purge would remove. The figure holds as of
	// the call: a later purge can remove more or fewer entries. The count reads
	// every eligible entry, so callers bound it with a deadline and treat a
	// deadline error as no count, never as zero. An age that is not positive is
	// an error.
	CountForSettledAppliesOlderThan(ctx context.Context, age time.Duration) (int64, error)
}

// ControlRequestStore manages durable user control requests.
// A control request is behavioral state, not just audit: operator drivers use
// pending rows to recover accepted operations after process restarts.
type ControlRequestStore interface {
	// RequestPending records a pending request for an apply operation. If the
	// same operation is already pending for the apply, the existing request is
	// returned with alreadyPending=true. Re-arming a settled request keeps the
	// operator command it carries (ApplyControlRequest.ControlCommandID), so a
	// later re-send of that command still finds the request settled by it.
	// Re-arming a stop request keeps the later of the two stops' sent times
	// (WithStopSentAt). A start it would record is refused with
	// ErrStartSentBeforeLatestStop when ctx carries the start's sent time
	// (WithStartSentAt) and the apply's stop request refuses it
	// (ApplyControlRequest.RefusesStartSentAt).
	RequestPending(ctx context.Context, req *ApplyControlRequest) (*ApplyControlRequest, bool, error)

	// RequestPendingCommand records req as RequestPending does, for the
	// operator command req carries (ApplyControlRequest.ControlCommandID). A
	// settled row that already carries that command is returned unchanged,
	// with alreadyPending false: the command has run, and re-arming the row
	// would retry it without the operator asking again. The caller tells that
	// answer apart by the returned row's status. A command that joins a
	// pending row is recorded on it when it is the latest to reach it
	// (ApplyControlRequest.JoinedByControlCommand), so its own re-send finds the
	// row settled once it settles. A req that carries no command is recorded as
	// RequestPending records it.
	RequestPendingCommand(ctx context.Context, req *ApplyControlRequest) (*ApplyControlRequest, bool, error)

	// RequestPendingSuperseding records req as RequestPending does and, in the
	// same transaction, completes the apply's pending request for superseded,
	// whose effect req replaces. Either both writes land or neither does, so a
	// failed request leaves the superseded one still deliverable.
	RequestPendingSuperseding(ctx context.Context, req *ApplyControlRequest, superseded ControlOperation) (*ApplyControlRequest, bool, error)

	// StopQueuedStart records stop against a stopped apply whose start request
	// no driver has acted on yet, completing that start in the same
	// transaction. It locks the apply and its operation rows, so it is ordered
	// against every claim that would resume the apply: a claim that already
	// took the apply out of stopped leaves nothing written and the outcome says
	// so. The stop is recorded completed when nothing is left to stop, and
	// pending when operationLease is set and an operation was already claimed,
	// so the drive that claimed it stands down. operationLease reports whether
	// the apply's operations are driven under their own leases (see
	// tern.ApplyDrivesUnderOperationLease). With no start queued, the outcome
	// is QueuedStartNone and, under the same lock, the stop's sent time is
	// recorded on the apply's stop request, so a start sent before it is
	// refused: a stop request that failed, or none at all, is recorded
	// completed, and one already in effect takes only the later sent time. A
	// stop that carries no sent time, or a freeze's stop, records nothing then.
	// Re-arming the stop request keeps the later of the two sent times.
	StopQueuedStart(ctx context.Context, stop *ApplyControlRequest, operationLease bool) (*ApplyControlRequest, QueuedStartStop, error)

	// UpdateMetadata rewrites the metadata of the apply's request for operation
	// under a row lock, so callers that read, change, and write it serialize.
	// update receives the locked request and returns the metadata to store, or
	// nil to leave the row as it is. found is false when the apply has no
	// request for operation. update runs again when a lock conflict retries the
	// write, so it must decide from the request it is given. The request's
	// status and timestamps are left as they are.
	UpdateMetadata(ctx context.Context, applyID int64, operation ControlOperation, update func(*ApplyControlRequest) ([]byte, error)) (found bool, err error)

	// RecordCommandOnObserved records the operator command commandID on the
	// apply's request for operation, the one the caller read at revision
	// observed, when it is the latest command to reach that request
	// (ApplyControlRequest.TakesControlCommand). The check and the write are
	// made under the request's row lock and change only its metadata: the
	// request keeps its status and revision, so recording a command never
	// re-arms a request, and the driver that settles the request settles the
	// same one that now answers one more command.
	//
	// A request that settled after the caller read it still records the
	// command, so a re-send of the command finds the request settled
	// (ApplyControlRequest.SettledByControlCommand); CommandRecord.Request
	// carries its status for the caller to answer with. A request whose
	// revision is no longer observed was re-armed by a later command and is
	// never written: the outcome is CommandRevisionMoved. A commandID that
	// names no command records nothing and is CommandKept.
	RecordCommandOnObserved(ctx context.Context, applyID int64, operation ControlOperation, observed int64, commandID string) (CommandRecord, error)

	// GetPending returns the pending request for an apply operation.
	GetPending(ctx context.Context, applyID int64, operation ControlOperation) (*ApplyControlRequest, error)

	// ListPending returns every pending request for an apply, ordered by
	// operation ascending, or an empty result when none is pending. A drive
	// that checks several operations on each poll reads them here once rather
	// than once per operation; the ordering is lowercase ASCII and so the same
	// on every dialect, as ListSettled notes.
	ListPending(ctx context.Context, applyID int64) ([]*ApplyControlRequest, error)

	// GetByOperation returns the request for an apply operation regardless of
	// status (nil if none). Unlike GetPending it does not filter on status, so
	// callers can observe a completed or failed latch — for example the release
	// latch that exempts a paused rollout (see ReleasesPausedRollout). At most
	// one row exists per (apply_id, operation).
	GetByOperation(ctx context.Context, applyID int64, operation ControlOperation) (*ApplyControlRequest, error)

	// CompletePending marks the pending request for an apply operation completed.
	CompletePending(ctx context.Context, applyID int64, operation ControlOperation) error

	// FailPending marks the pending request for an apply operation failed with an
	// operator-visible reason.
	FailPending(ctx context.Context, applyID int64, operation ControlOperation, errorMessage string) error

	// SettlePendingRevision settles req as completed or failed only while its
	// row is still pending at req's Revision. The row is re-armed in place for
	// the next command of the same operation, so a writer that evaluated one
	// command settles that command and never a later one recorded on the same
	// row. settled is false when the row has moved on. errorMessage is stored
	// only when status is failed.
	SettlePendingRevision(ctx context.Context, req *ApplyControlRequest, status ControlRequestStatus, errorMessage string) (settled bool, err error)

	// ListSettled returns every control request for an apply that has reached a
	// terminal status, ordered by operation ascending, so the plane that
	// accepted a control RPC can learn whether the operation took effect:
	// accepting a request only queues it. The ordering is a varchar sort and
	// therefore collation-dependent in principle; every ControlOperation value
	// is lowercase ASCII, which all supported dialects order identically.
	ListSettled(ctx context.Context, applyID int64) ([]*ApplyControlRequest, error)

	// ListByApply returns every control request for an apply, whatever its
	// status, ordered by operation ascending, read in one statement so each
	// operation appears once and from one snapshot. A reader reporting whether
	// a command took effect uses it: two status-filtered reads can each miss a
	// row that settles or re-arms between them.
	ListByApply(ctx context.Context, applyID int64) ([]*ApplyControlRequest, error)

	// RecordRemoteFailure records the terminal failure another plane reported
	// for a control request, and creates the row when the local plane never held
	// one. A locally completed row means the request was queued there, which a
	// later rejection overtakes; a locally pending row is a live request this
	// plane has not forwarded yet, so a settled report necessarily describes a
	// superseded attempt and is ignored rather than dropping the command. It
	// reports whether the stored row changed, so a caller polling the same
	// rejection every tick surfaces it exactly once.
	RecordRemoteFailure(ctx context.Context, req *ApplyControlRequest) (bool, error)

	// ClearRemoteFailure retires a rejection this plane mirrored from another,
	// for use when that plane later reports the same operation succeeded. It
	// only touches a failed row the mirror itself created: rows this plane
	// queued are cleared by their own request lifecycle, and a row with no
	// lifecycle here — an operation this plane only proxies — would otherwise
	// keep warning about a command the operator has since re-issued
	// successfully. It reports whether the stored row changed.
	ClearRemoteFailure(ctx context.Context, applyID int64, operation ControlOperation) (bool, error)

	// ListStrandedPending returns pending control requests whose apply has
	// settled with no drive left to answer them, at most limit rows, oldest
	// first, each with the apply it belongs to. A drive answers the requests of
	// an apply it settles, but when that answer does not land nothing re-claims
	// a settled apply to try again, so the request would stay pending forever.
	// This is the read the operator's reaper sweeps on to answer them instead.
	//
	// Only settled applies (completed, failed, cancelled, reverted) quiescent
	// past the stranded-operation window qualify: a stopped or failed_retryable
	// apply is resumable, and its pending start is the request that resumes it.
	// An apply with a fresh operation lease is excluded whatever its state,
	// because under a fan-out rollout a sibling drive can still be working under
	// a settled parent, and that drive's own post-drive settlement answers the
	// request. The rows are read, not written: settlement is left to the caller
	// so the outcome it discloses matches what a drive would have disclosed.
	//
	// One instance lists per pass, guarded by an advisory lock;
	// ErrStrandedControlRequestReaperBusy reports that another instance holds
	// it. As with ReapStranded, the lock is an efficiency gate, not a safety one:
	// every settlement the caller makes is conditional on the row still pending.
	ListStrandedPending(ctx context.Context, limit int) ([]*StrandedControlRequest, error)
}

// ErrStrandedControlRequestReaperBusy reports that another instance holds the
// stranded control-request reaper lock, so this pass did no work. It is an
// expected outcome on every instance but one, not a failure.
var ErrStrandedControlRequestReaperBusy = errors.New("another instance is reaping stranded control requests")

// StrandedControlRequest is one pending control request left behind on a
// settled apply, carrying the apply so callers can settle the request against
// the recorded outcome and log it with the canonical triage attributes.
type StrandedControlRequest struct {
	Request *ApplyControlRequest
	Apply   *Apply
}
