package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
)

// MaxRecoveryAttempts is the operator retry budget for failed_retryable
// applies: how many automatic redispatches an interrupted apply gets before it
// is terminalized as failed. The original apply attempt is separate. Surfaced
// in operator-facing progress (the PR comment's retry counter) and enforced by
// the storage claim/expiry paths.
//
// The budget is per operation. Each operation of an apply counts its own
// redispatches, and the apply's attempt records the highest of them, so the
// apply is terminalized once any one operation has spent its budget. One
// interruption that reaches every operation at once costs each of them one
// attempt, rather than costing the apply one attempt per operation.
const MaxRecoveryAttempts = 10

// ApplyTargetLockWait is how long a claim blocks waiting for another instance
// to release an apply target's advisory lock. It is the longest a statement on
// the storage pool legitimately blocks, which makes it the floor any
// statement budget configured for that pool must stay above: the wait blocks
// inside a lock acquisition, and statement_timeout bounds a blocked statement
// as readily as a computing one. A budget below this wait cancels the
// acquisition with SQLSTATE 57014 before the lock timeout can report the
// ordinary 55P03 "someone else holds it", turning routine contention into a
// failure that looks nothing like a lock conflict. Exported so config
// validation can enforce that floor.
const ApplyTargetLockWait = 10 * time.Second

// MaxWebhookEventAttempts is the claim budget for webhook inbox rows: how many
// times FindNext will hand out a given delivery (each claim increments
// attempts) before the row stops being claimable. It bounds the blast radius
// of a poison event whose processing hard-kills drivers before MarkFailed can
// run — without it, such a row's expired lease would be reclaimed forever,
// ahead of every newer delivery. Rows that exhaust the budget without reaching
// a terminal state are left for reconciliation/monitoring to surface.
//
// Documented in docs/webhook-recovery.md (Retries and the dead letter); update it in the same change.
const MaxWebhookEventAttempts = 5

// MaxWebhookEventPurgeBatch is the most rows one DeleteTerminalOlderThan call
// may delete. The delete binds one placeholder per row, so a ceiling well under
// the MySQL and PostgreSQL placeholder limits keeps one configured value from
// building a statement the server refuses, and it bounds how long one delete
// holds row locks on a table that stores whole payloads.
const MaxWebhookEventPurgeBatch = 10000

// WebhookEventPurgeCursor marks how far a run of
// WebhookEventStore.DeleteTerminalOlderThan calls has walked through the
// webhook inbox, in the order the purge takes rows: received_at, then id. It
// names the last row the walk has finished with, so the next call starts after
// it instead of reading again every row the purge keeps, such as the newest
// covering row of each pull request, that an earlier call already passed.
//
// The zero value starts the walk at the row received longest ago. A caller
// passes back the cursor the previous call returned and otherwise treats it as
// opaque. A row can become deletable behind the cursor, such as a kept row
// whose pull request gets a newer covering row, and only a walk that starts
// from the zero value finds it, so a call that reaches the end of the walk
// returns the zero value.
type WebhookEventPurgeCursor struct {
	ReceivedAt time.Time
	ID         int64
}

// IsStart reports whether the cursor starts the walk at the row received
// longest ago.
func (c WebhookEventPurgeCursor) IsStart() bool {
	return c.ID == 0
}

// Cutover policies control how a multi-member rollout sequences the copy and
// cutover phases of its members: the deployments of a deployments map, or the
// targets of a targets list, each ordered the same way. The value is resolved from the
// environment config at apply-create time and persisted on each apply_operations
// row so the policy in force when the apply was created travels with it.
const (
	// CutoverPolicyRolling keeps the rollout fully serial: a later deployment
	// does not start until every earlier sibling in deployment_order has
	// completed. It is the default for an environment with any member outside
	// a targets list, and the fallback for an operation inserted without a
	// policy.
	CutoverPolicyRolling = "rolling"

	// CutoverPolicyBarrier lets later deployments run their copy phase once
	// earlier siblings reach the cutover barrier. Deployments then cut over
	// strictly in order, each once every earlier deployment has completed.
	// Within one deployment each target cuts over as soon as its own copy is
	// parked; an earlier target holds a later one's cutover only while it has
	// failed, is retrying, or was stopped, cancelled or reverted.
	CutoverPolicyBarrier = "barrier"

	// CutoverPolicyParallel drops copy-phase ordering: deployments copy
	// concurrently, bounded by the driver cap and on_failure admission, and
	// cut over exactly like barrier. This collapses wall-clock toward "longest
	// copy" for rollouts whose hours-long copy dominates. It is the default for
	// an environment whose every member comes from a targets list.
	CutoverPolicyParallel = "parallel"
)

// IsOrderedCutoverPolicy reports whether a cutover policy parks each
// multi-deployment operation at the cutover barrier and drives the high-risk
// swaps in deployment order via the cutover-claim path. Both barrier and
// parallel share this ordered-cutover behaviour; they differ only in the
// copy-start gate (barrier staggers copies, parallel runs them concurrently).
// rolling and any unrecognized value are not ordered-cutover policies.
func IsOrderedCutoverPolicy(policy string) bool {
	return policy == CutoverPolicyBarrier || policy == CutoverPolicyParallel
}

// On-failure policies control multi-deployment rollout continuation when an
// earlier deployment terminally fails. Like the cutover policy, the value is
// resolved from the environment config at apply-create time and persisted on
// each apply_operations row so the policy in force when the apply was created
// travels with it.
const (
	// OnFailureHalt is the default: a terminal-failed earlier deployment blocks
	// every later deployment of the same apply, so the rollout stops at the
	// first failure.
	OnFailureHalt = "halt"

	// OnFailureContinue treats a terminal-failed earlier deployment as settled
	// so it no longer blocks later deployments; the rollout attempts every
	// deployment instead of stopping at the first failure.
	OnFailureContinue = "continue"

	// OnFailurePause holds the rollout after a failure until a human releases it
	// (via the release control op) so the remaining deployments proceed; to
	// abort instead, use the separate stop/cancel control op. Until released,
	// later deployments do not start and the apply reports the non-terminal
	// paused state; the merge gate stays fail-closed on the failed deployment.
	OnFailurePause = "pause"
)

// RollbackPendingPlanPrefix tags a lock pin created for rollback confirmation.
const RollbackPendingPlanPrefix = "rollback:"

// Lock represents a database-level deployment lock.
// Locks prevent concurrent schema changes to the same database across
// all environments and PRs. Lock key is database:type (no environment).
type Lock struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// DatabaseName is the name of the database being locked.
	DatabaseName string

	// DatabaseType is the type of database (one of the DatabaseType* constants).
	DatabaseType string

	// Repository is the GitHub repository (owner/repo format).
	Repository string

	// PullRequest is the PR number that holds the lock (0 for CLI).
	PullRequest int

	// Owner identifies who holds the lock.
	// For PR-based: "repo#pr" (e.g., "block/myapp#123")
	// For CLI: "cli:user@hostname" or similar
	Owner string

	// PendingPlanID is the plan_identifier of the apply-confirmation plan that
	// posted this lock. apply-confirm loads this exact plan to evaluate the
	// cross-delivery freshness invariant, instead of guessing from "newest plan
	// for repo+pr+env+database" (which can pick up plain `schemabot plan`
	// results posted after the confirmation plan).
	//
	// Empty when the lock was acquired outside the apply path (rollback, CLI
	// unlock/lock, or a row written before this column existed). The confirm
	// path treats empty as "skip the freshness check" rather than fail closed.
	PendingPlanID string

	// DisclosedCopyDiscard records that the comment this pending confirmation
	// was posted with told the operator applying would throw away an unfinished
	// row copy on the target the apply's own plan was planned against. It is
	// kept for builds that read only the flag, which check it against that
	// target's copies alone, so it is true exactly when DisclosedCopies includes
	// one there (DisclosesPrimaryCopy): a disclosure of another target's copy
	// never reads as consent to discard this one's. Consent is checked against
	// DisclosedCopies.
	//
	// False for locks acquired outside the PR apply path (rollback, CLI) and for
	// rows written before this column existed, which is the safe default.
	DisclosedCopyDiscard bool

	// DisclosedCopies are the unfinished copies the comment this pending
	// confirmation was posted with told the operator applying throws away, each
	// named by its target. It is a consent record: an apply proceeds over a
	// discard only when every copy it would discard is one of these, so a copy
	// that comes to be discarded after the operator was asked, on any target,
	// stops the apply and asks again.
	//
	// It travels with PendingPlanID and is written by the same statement, so it
	// always describes the plan the confirm command loads. It names the copies
	// rather than recording their disposition: a disposition is a reading of the
	// target that is always re-read at apply time, and only the answer to "were
	// they shown this copy?" has to be durable.
	//
	// The lock carries no environment dimension, so readers pair it with the
	// pinned plan's environment before treating it as consent for the apply at
	// hand.
	//
	// Empty for locks acquired outside the PR apply path and for rows written by
	// a build that recorded only DisclosedCopyDiscard. An unrecorded disclosure
	// is treated as no disclosure, so the apply asks again rather than assuming
	// consent.
	DisclosedCopies []DisclosedCopy

	// Acquirer records the verified caller that created this lock row, for
	// deciding whose operator grant the lock falls under. Owner cannot answer
	// that: it is a caller-supplied match token, readable by anyone who can
	// list locks.
	//
	// Nil when nobody verified was behind the acquire: locks taken server-side
	// (a PR's apply), locks acquired on a deployment with no scoped operator
	// grants configured, and rows written before this was recorded. Readers
	// must treat nil as "shares a grant with nobody", never as "shares a grant
	// with everybody".
	//
	// Only the insert that creates the row writes it. A same-owner re-acquire
	// leaves it untouched, so for a given lock ID the recorded acquirer never
	// changes.
	Acquirer *LockAcquirer

	// CreatedAt is when the lock was acquired.
	CreatedAt time.Time

	// UpdatedAt is when the lock was last updated.
	UpdatedAt time.Time
}

// DisclosedCopy names one unfinished copy a confirmation comment disclosed as
// discarded. Target is the member ID of the rollout member the copy is on, and
// is empty for a copy on the target the apply's own plan was planned against.
// It is the member ID rather than the name the comment shows, because that name
// is qualified against the whole rollout and changes when a target is added.
// Tables are sorted, so two readings of the same copy compare equal.
type DisclosedCopy struct {
	Target    string   `json:"target,omitempty"`
	Namespace string   `json:"namespace,omitempty"`
	Tables    []string `json:"tables,omitempty"`
	Statement string   `json:"statement,omitempty"`
}

// Equal reports whether c and o name the same copy.
func (c DisclosedCopy) Equal(o DisclosedCopy) bool {
	return c.Target == o.Target && c.Namespace == o.Namespace && c.Statement == o.Statement && slices.Equal(c.Tables, o.Tables)
}

// DisclosesPrimaryCopy reports whether copies include one on the target the
// apply's own plan was planned against. It is what DisclosedCopyDiscard is
// written from, since a build that reads only the flag reads it as consent to
// discard that target's copies and no other's.
func DisclosesPrimaryCopy(copies []DisclosedCopy) bool {
	return slices.ContainsFunc(copies, func(c DisclosedCopy) bool { return c.Target == "" })
}

// LockAcquirer is the verified caller behind a lock acquire.
type LockAcquirer struct {
	// Subject is the caller's verified identity from the auth layer, never
	// a client-supplied string.
	Subject string

	// OperatorGroups are the configured operator groups of the locked database
	// the caller was a member of when they acquired the lock, by their
	// configured names, sorted. Empty when the caller held none of them (for
	// example a deployment admin acting through a write group alone).
	OperatorGroups []string
}

// Check terminology:
//   - GitHub Check Run: the external GitHub Checks API object visible on a PR.
//   - Stored check state: a row in SchemaBot's checks table.
//
// Check represents stored check state. SchemaBot writes per-database stored
// state when planning, starting an apply, completing an apply, reconciling stale
// applies, or processing rollback completion. Those per-database rows do not
// create per-database GitHub Check Runs; they are internal inputs to aggregate
// calculation.
//
// SchemaBot stores this state because GitHub only owns the visible merge-gate
// object, not SchemaBot's per-database workflow state. Durable stored state lets
// SchemaBot recompute aggregates, survive restarts, reconcile stale applies,
// enforce ordering rules, clean up on PR close, and answer internal safety
// checks without treating the GitHub API as the source of truth.
//
// The aggregate check path reads the per-database stored state, creates or
// updates the visible GitHub Check Run, then writes an aggregate stored state
// row whose CheckRunID points at that GitHub object. Later GitHub check_run
// webhooks use CheckRunID to find the matching stored state.

// PlanDriftState declares how a plan-result write treats a stored review-time
// deployment drift block. It lets UpsertPlanResult tell "the drift rollup ran
// and this deployment set is clean" apart from "drift was not evaluated on this
// write" — two cases that both carry an empty BlockingReason but must clear vs
// preserve an existing drift block respectively.
type PlanDriftState int

const (
	// PlanDriftNotEvaluated means the write did not run the drift rollup (e.g. an
	// apply-time plan). It is the zero value so an unset drift argument fails
	// safe: an existing drift block is preserved, never silently cleared.
	PlanDriftNotEvaluated PlanDriftState = iota
	// PlanDriftClean means the rollup ran and every deployment matched the
	// primary plan, so a stale drift block may be cleared.
	PlanDriftClean
	// PlanDriftBlocked means the rollup ran and a deployment diverged or could
	// not be confirmed, so the write records the drift block.
	PlanDriftBlocked
)

// PlanOrder places a plan-result write among the merge gate requests of its
// target, so a plan that read the live schema before an apply completed
// cannot replace a result planned after it.
//
// An ordered write is refused with ErrCheckPlannedThroughNewerRequest when the
// stored row is already planned through a newer request than the write. An
// unordered write is always stored and leaves the stored marker as it is. Writes
// that record a block with no plan behind it (a placement refusal, a narrowed
// apply, a plan that could not run) are unordered: refusing one would drop a
// block and leave an older passing result in place.
type PlanOrder struct {
	// Ordered marks a write that carries a plan's position.
	Ordered bool
	// ThroughRequestID is the newest merge gate request recorded for the
	// target before the plan read the live schema; zero when none was.
	ThroughRequestID int64
}

// UnorderedPlan is the PlanOrder of a write with no plan position.
var UnorderedPlan = PlanOrder{}

// OrderedPlan is the PlanOrder of a plan that started after every merge gate
// request up to throughRequestID was recorded for its target.
func OrderedPlan(throughRequestID int64) PlanOrder {
	return PlanOrder{Ordered: true, ThroughRequestID: throughRequestID}
}

// OlderThan reports whether a row already planned through storedThrough
// reflects a newer schema than this write, so the write must not replace it.
func (o PlanOrder) OlderThan(storedThrough int64) bool {
	return o.Ordered && storedThrough > o.ThroughRequestID
}

// ReviewTimeDeploymentDriftBlockingReason is the stable Check.BlockingReason
// value for a review-time deployment drift block. It is defined here so the
// plan-result write guard and the webhook block reason share one source of
// truth: UpsertPlanResult preserves a row carrying this reason on a
// not-evaluated write instead of clearing it.
const ReviewTimeDeploymentDriftBlockingReason = "review_time_deployment_drift"

// NamespacePlacementRefusedBlockingReason is the stable Check.BlockingReason
// value for an environment whose plan was refused because its targets entries
// and the schema files disagree on where a namespace lives. It is written with
// the review-time write intent (PlanDriftBlocked) and preserved on a
// not-evaluated write exactly like a drift block, since only a plan that
// re-evaluates placement can lift it.
const NamespacePlacementRefusedBlockingReason = "namespace_placement_refused"

// ReviewTimeBlockingReasons returns the blocking reasons that only a plan which
// re-evaluates review-time state may lift. A write that did not re-run that
// evaluation, such as an apply-time plan or a merge gate re-plan failure,
// leaves a row carrying one of these reasons blocked by it.
func ReviewTimeBlockingReasons() []string {
	return []string{ReviewTimeDeploymentDriftBlockingReason, NamespacePlacementRefusedBlockingReason}
}

// MergeGateReplanFailedBlockingReason and MergeGateReplanDeferredBlockingReason
// are the stable Check.BlockingReason values the merge gate writes when it
// blocks a sibling PR instead of storing a plan: its re-plan failed, or it had
// no re-plan slot. A row carrying one holds a block, not a plan, so its plan
// position records the block's position rather than how far a plan reached.
const (
	MergeGateReplanFailedBlockingReason   = "schema_changed_replan_failed"
	MergeGateReplanDeferredBlockingReason = "schema_changed_replan_deferred"
)

// MergeGateBlockingReasons lists the blocking reasons the merge gate writes in
// place of a plan.
func MergeGateBlockingReasons() []string {
	return []string{MergeGateReplanFailedBlockingReason, MergeGateReplanDeferredBlockingReason}
}

// SchemaRemovedAfterApplyStartedBlockingReason is the stable
// Check.BlockingReason value for a row whose schema change left the PR after
// an apply started. CompleteForApply keeps a row carrying this reason blocked,
// so an apply finishing after stale cleanup recorded it cannot write it away.
const SchemaRemovedAfterApplyStartedBlockingReason = "schema_removed_after_apply_started"

// PlanPendingSummary is the Check.ChangeSummary MarkPlanPending stores on a
// row that waits for a fresh plan, when the caller names no summary of its own.
const PlanPendingSummary = "Waiting for a fresh plan"

type Check struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// Repository is the GitHub repository (owner/repo format).
	Repository string

	// PullRequest is the PR number.
	PullRequest int

	// HeadSHA is the commit SHA the check is associated with.
	HeadSHA string

	// Environment is the target environment: "staging" or "production".
	Environment string

	// DatabaseType is the database type (one of the DatabaseType* constants).
	DatabaseType string

	// DatabaseName is the name of the database.
	DatabaseName string

	// CheckRunID is the GitHub Check Run ID used to update GitHub via the Checks API.
	CheckRunID int64

	// ApplyID is the storage apply ID this stored state currently represents.
	// It is set while apply state is in_progress so terminal updates cannot
	// overwrite a newer apply's stored check state.
	ApplyID int64

	// HasChanges indicates whether schema changes were detected.
	HasChanges bool

	// Status is SchemaBot's stored status: "pending_apply", "applying", "completed", etc.
	Status string

	// Conclusion is the GitHub Check Run conclusion set when the check completes.
	// Values: "success", "failure", "action_required", "neutral", "cancelled", "skipped".
	Conclusion string

	// BlockingReason is a machine-readable reason code explaining why stored
	// check state must keep the aggregate check from passing.
	// ErrorMessage remains human-readable display text.
	BlockingReason string

	// ErrorMessage contains a human-readable explanation when the check state fails.
	// Displayed in the GitHub Check Run details and PR comment.
	ErrorMessage string

	// ChangeSummary is a human-readable per-database summary of the planned
	// schema change (e.g. "5 created, 3 altered · 2 vschema updates"). It is set
	// at plan time and preserved across apply-state transitions. Empty for
	// aggregate rows and for rows recorded before this field existed.
	ChangeSummary string

	// RolloutTargets and RolloutTargetsWithWork count the targets of a rollout
	// of several and how many of them the change summary's work is on, so the
	// aggregate title can say how far the change has rolled out. They are
	// written with ChangeSummary and kept with it: a write that keeps the stored
	// summary keeps the stored counts too. Zero when the summary describes no
	// rollout of several targets.
	RolloutTargets         int
	RolloutTargetsWithWork int

	// PlanRefused records that the plan behind the change summary completed
	// and named a change the engine refuses to run, with no plan errors and no
	// durable block. It is written with ChangeSummary and kept with it, like
	// the rollout counts. False for rows recorded before this field existed,
	// which read as a failed plan rather than a refused one.
	PlanRefused bool

	// PlannedThroughRequestID is the newest merge gate request for this row's
	// target that the stored plan result already reflects: the highest request
	// id recorded for the target before that plan read the live schema. A
	// request is recorded only after its apply completed, so a plan that
	// started after a request was recorded saw that apply's schema. A plan
	// result older than the stored one is refused (PlanOrder), and the merge
	// gate fan-out skips a row already planned through the requests it covers.
	// Zero when no ordered plan has written the row. It never decreases.
	PlannedThroughRequestID int64

	// AggregateRender is what an aggregate row's Check Run text was rendered
	// from, so the text can be rendered again with newer rollout counts
	// without re-reading the PR. The encoding belongs to the caller. Upsert
	// writes it, so an Upsert that leaves it empty clears it. GetAggregateRender
	// returns it, and ListRemovableOnPRClose loads it so close cleanup can tell
	// a render-only rewrite from an untouched row; other reads do not load it.
	// Empty on per-database rows.
	AggregateRender []byte `json:"-"`

	// OutcomePublishToken is set by every write that records an apply's
	// terminal outcome on the row, in the same statement, and names that
	// write. It stays set until an aggregate fold that started after the
	// write either writes the GitHub Check Run that gates the row's
	// environment or finds that SchemaBot gates nothing on the PR, and
	// clears it with ClearOutcomePublishToken. A row that still carries one
	// has a stored outcome no Check Run is known to show, and terminal check
	// reconciliation publishes it again. Empty when nothing is owed.
	OutcomePublishToken string `json:"-"`

	// WriteRevision counts the writes to the row since it was inserted. Every
	// write that updates the row raises it, including one that stores the
	// values the row already holds, so close cleanup can tell a rewrite from
	// an untouched row when both carry the same whole-second timestamp.
	// ListRemovableOnPRClose loads it; other reads do not.
	WriteRevision int64 `json:"-"`

	// CreatedAt is when the check was created.
	CreatedAt time.Time

	// UpdatedAt is when the check was last updated.
	UpdatedAt time.Time
}

// CheckStatus constants.
const (
	CheckStatusPending = "pending"
	CheckStatusSuccess = "success"
	CheckStatusFailure = "failure"
)

// Freeze kinds say how a freeze was set.
const (
	// FreezeKindOnDemand is a freeze that starts when it is set, for any
	// reason, such as an incident. It may have no end time, in which case it
	// lasts until someone lifts it.
	FreezeKindOnDemand = "on_demand"

	// FreezeKindPlanned is a freeze with a known window, such as a code
	// freeze on a calendar. It ends on its own at its end time.
	FreezeKindPlanned = "planned"
)

// Freeze running policies say what happens to applies admitted before a
// freeze started. A freeze always refuses new applies; the policy decides
// whether admitted ones finish or stop.
const (
	// FreezeRunningContinue lets admitted applies run to the end, every
	// operation and the cutover included. It suits a calendar freeze.
	FreezeRunningContinue = "continue"

	// FreezeRunningStop stops admitted applies, and keeps an admitted apply
	// from starting an operation it has not started. It suits an incident.
	FreezeRunningStop = "stop"
)

// FreezeSourceManual is the source of a freeze set by a person or a direct
// API caller. Other sources are synced from an external system, and each
// source owns its own freezes.
const FreezeSourceManual = "manual"

// EnvironmentFreeze is one freeze of an environment, or of part of it.
// While a freeze is in effect, SchemaBot refuses new changes in its scope
// unless a second person approved an override. The row stays after the freeze ends or is
// lifted, as the audit trail.
type EnvironmentFreeze struct {
	ID         int64  // internal; Identifier is the handle users and logs see
	Identifier string // "freeze-..."

	// Environment is the frozen environment. Deployments and Databases
	// narrow the freeze; an empty list covers everything at that level.
	Environment string
	Deployments []string
	Databases   []string

	Kind    string // FreezeKindOnDemand or FreezeKindPlanned
	Running string // FreezeRunningContinue or FreezeRunningStop

	// StartsAt is when the freeze takes effect. EndsAt is when it ends on
	// its own; nil means it lasts until someone lifts it.
	StartsAt time.Time
	EndsAt   *time.Time

	Reason    string
	CreatedBy string // the verified caller who set the freeze

	// Source is FreezeSourceManual or the external system the freeze was
	// synced from; ExternalID identifies it there and is empty for manual.
	Source     string
	ExternalID string

	// LiftedBy, LiftReason and LiftedAt are set when the freeze is lifted
	// early; LiftReason is optional.
	LiftedBy   string
	LiftReason string
	LiftedAt   *time.Time

	CreatedAt time.Time
}

// InEffectAt reports whether the freeze blocks changes at t: it has started,
// it has not reached its end time, and nobody has lifted it.
func (f *EnvironmentFreeze) InEffectAt(t time.Time) bool {
	if f == nil || f.LiftedAt != nil {
		return false
	}
	if t.Before(f.StartsAt) {
		return false
	}
	return f.EndsAt == nil || t.Before(*f.EndsAt)
}

// EndedAt reports whether the freeze's window closed at its planned end by t
// with nobody lifting it. Before its start a planned freeze is not in effect
// either, so only this tells the two apart.
func (f *EnvironmentFreeze) EndedAt(t time.Time) bool {
	if f == nil || f.LiftedAt != nil {
		return false
	}
	return f.EndsAt != nil && !t.Before(*f.EndsAt)
}

// Covers reports whether a change to database in deployment falls inside the
// freeze's scope. Deployment and database are compared in canonical form.
func (f *EnvironmentFreeze) Covers(deployment, database string) bool {
	if f == nil {
		return false
	}
	return scopeIncludes(f.Deployments, deployment) && scopeIncludes(f.Databases, database)
}

// scopeIncludes reports whether value is in scope, where an empty scope
// includes everything.
func scopeIncludes(scope []string, value string) bool {
	if len(scope) == 0 {
		return true
	}
	value = CanonicalKey(value)
	for _, entry := range scope {
		if CanonicalKey(entry) == value {
			return true
		}
	}
	return false
}

// hasBlankEntry reports whether scope names an empty entry. An empty scope
// list covers everything, so a blank entry must be refused rather than
// dropped: dropping it would widen the freeze to the whole level.
func hasBlankEntry(scope []string) bool {
	for _, entry := range scope {
		if strings.TrimSpace(entry) == "" {
			return true
		}
	}
	return false
}

// Validate reports the first problem that makes the freeze unfit to store.
func (f *EnvironmentFreeze) Validate() error {
	switch {
	case f == nil:
		return errors.New("freeze is required")
	case strings.TrimSpace(f.Identifier) == "":
		return errors.New("freeze identifier is required")
	case strings.TrimSpace(f.Environment) == "":
		return errors.New("freeze environment is required")
	case f.Kind != FreezeKindOnDemand && f.Kind != FreezeKindPlanned:
		return fmt.Errorf("freeze kind %q is not %q or %q", f.Kind, FreezeKindOnDemand, FreezeKindPlanned)
	case f.Running != FreezeRunningContinue && f.Running != FreezeRunningStop:
		return fmt.Errorf("freeze running policy %q is not %q or %q", f.Running, FreezeRunningContinue, FreezeRunningStop)
	case f.StartsAt.IsZero():
		return errors.New("freeze start time is required")
	case f.EndsAt != nil && !f.EndsAt.After(f.StartsAt):
		return errors.New("freeze end time must be after its start time")
	case f.Kind == FreezeKindPlanned && f.EndsAt == nil:
		return errors.New("a planned freeze needs an end time")
	case hasBlankEntry(f.Deployments):
		return errors.New("freeze deployments must not contain an empty name")
	case hasBlankEntry(f.Databases):
		return errors.New("freeze databases must not contain an empty name")
	case strings.TrimSpace(f.Reason) == "":
		return errors.New("freeze reason is required")
	case utf8.RuneCountInString(f.Reason) > FreezeReasonMax:
		// The reason is counted as stored, so padding cannot carry one
		// past the cap.
		return fmt.Errorf("freeze reason is %d characters. The limit is %d",
			utf8.RuneCountInString(f.Reason), FreezeReasonMax)
	case strings.TrimSpace(f.CreatedBy) == "":
		return errors.New("freeze creator is required")
	case strings.TrimSpace(f.Source) == "":
		return errors.New("freeze source is required")
	case f.Source == FreezeSourceManual && f.ExternalID != "":
		return errors.New("a manual freeze has no external id")
	case f.Source != FreezeSourceManual && f.ExternalID == "":
		return fmt.Errorf("a freeze from source %q needs an external id", f.Source)
	}
	return nil
}

// Freeze override actions: the change an override request lets through.
const (
	// FreezeOverrideActionApply creates an apply from a plan.
	FreezeOverrideActionApply = "apply"
	// FreezeOverrideActionCutover records a deferred cutover for an apply.
	FreezeOverrideActionCutover = "cutover"
	// FreezeOverrideActionStart records a start for a stopped or waiting
	// apply.
	FreezeOverrideActionStart = "start"
)

// FreezeOverrideReasonMax caps an override reason so it fits on a pull
// request.
const FreezeOverrideReasonMax = 500

// FreezeReasonMax caps a freeze reason and a lift reason. Every refusal under
// the freeze quotes its reason, so it stays short enough to read there, like
// an override reason, and a lift reason sits beside it on the freeze's record.
const FreezeReasonMax = FreezeOverrideReasonMax

// ValidateFreezeLiftReason refuses a lift reason longer than FreezeReasonMax,
// counted as stored.
func ValidateFreezeLiftReason(reason string) error {
	if n := utf8.RuneCountInString(reason); n > FreezeReasonMax {
		return fmt.Errorf("lift reason is %d characters. The limit is %d", n, FreezeReasonMax)
	}
	return nil
}

// FreezeOverrideMaxLifetime caps how long after its creation, by the
// database clock, an override request may expire. The request is the only
// record that an override exists, so storage refuses one meant to outlive
// any incident, whatever its caller.
const FreezeOverrideMaxLifetime = 24 * time.Hour

// FreezeOverrideRequest asks to let one change through the freezes that hold
// it. Under the approval override policy nobody overrides alone: a second
// person approves the request. Under the reason policy, the default, the
// request is stored approved by its requester, on their reason, and admits
// only the command that gave it. Either way the change goes
// ahead only while every blocker it meets is one the request names.
type FreezeOverrideRequest struct {
	ID          int64
	Identifier  string
	Environment string
	// Action is the change the request lets through; TargetID is the schema
	// an apply asks for, or the apply a cutover or start would act on.
	Action   string
	TargetID string
	Database string
	// Repository and PullRequest name the pull request the change came
	// from, when it came from one. A request from a pull request must name
	// its repository and author; a request with no pull request has neither.
	Repository  string
	PullRequest int
	// PRAuthor is that pull request's author, who may not approve.
	PRAuthor string
	// Blockers are the blockers the request covers, each "gate id".
	Blockers    []string
	Reason      string
	RequestedBy string
	ApprovedBy  string
	ApprovedAt  *time.Time
	// ExpiresAt is when the request stops counting, approved or not.
	ExpiresAt time.Time
	CreatedAt time.Time
}

// Validate reports the first problem that makes the request unfit to store.
func (r *FreezeOverrideRequest) Validate() error {
	switch {
	case r == nil:
		return errors.New("freeze override request is required")
	case strings.TrimSpace(r.Identifier) == "":
		return errors.New("freeze override request identifier is required")
	case strings.TrimSpace(r.Environment) == "":
		return errors.New("freeze override request environment is required")
	case r.Action != FreezeOverrideActionApply && r.Action != FreezeOverrideActionCutover && r.Action != FreezeOverrideActionStart:
		return fmt.Errorf("freeze override action %q is not %q, %q or %q", r.Action,
			FreezeOverrideActionApply, FreezeOverrideActionCutover, FreezeOverrideActionStart)
	case strings.TrimSpace(r.TargetID) == "":
		return errors.New("freeze override request target is required")
	case strings.TrimSpace(r.Database) == "":
		return errors.New("freeze override request database is required")
	case r.PullRequest < 0:
		return fmt.Errorf("freeze override pull request %d is not a PR number", r.PullRequest)
	case r.PullRequest > 0 && strings.TrimSpace(r.Repository) == "":
		return errors.New("freeze override request from a pull request needs its repository")
	case r.PullRequest > 0 && strings.TrimSpace(r.PRAuthor) == "":
		// Without the author, Approve could not refuse them.
		return errors.New("freeze override request from a pull request needs its author")
	case len(r.Blockers) == 0:
		return errors.New("a freeze override request covers at least one blocker")
	case hasBlankEntry(r.Blockers):
		return errors.New("freeze override blockers must not contain an empty entry")
	case strings.TrimSpace(r.Reason) == "":
		return errors.New("freeze override reason is required")
	case len([]rune(strings.TrimSpace(r.Reason))) > FreezeOverrideReasonMax:
		return fmt.Errorf("freeze override reason is longer than %d characters", FreezeOverrideReasonMax)
	case strings.TrimSpace(r.RequestedBy) == "":
		return errors.New("freeze override requester is required")
	case r.ExpiresAt.IsZero():
		return errors.New("freeze override request expiry is required")
	}
	return nil
}

// Covers reports whether the request names every one of blockers. An empty
// blockers is covered: a change with no blockers is not held.
func (r *FreezeOverrideRequest) Covers(blockers []string) bool {
	for _, blocker := range blockers {
		if !slices.Contains(r.Blockers, blocker) {
			return false
		}
	}
	return true
}

// GitHubIdentityPrefix marks an identity from a pull request command. SchemaBot
// cannot map a GitHub login to a forward-auth subject, so the two never compare
// equal by name; the prefix keeps each in its own domain.
const GitHubIdentityPrefix = "github:"

// GitHubIdentity returns the identity of a GitHub login in the pull request
// domain.
func GitHubIdentity(login string) string { return GitHubIdentityPrefix + login }

// IsGitHubIdentity reports whether who is in the pull request domain. The
// prefix matches in any case, as people do (IsPersonOf), so "GitHub:dave" is
// in the domain too.
func IsGitHubIdentity(who string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(who)), GitHubIdentityPrefix)
}

// FromPullRequest reports whether the request was asked for on a pull request,
// so only a pull request approves it. Either marker puts it there.
func (r *FreezeOverrideRequest) FromPullRequest() bool {
	return r.PullRequest > 0 || IsGitHubIdentity(r.RequestedBy)
}

// IsPersonOf reports whether who is the request's requester or its pull
// request's author, compared case-insensitively.
func (r *FreezeOverrideRequest) IsPersonOf(who string) bool {
	who = CanonicalKey(strings.TrimSpace(who))
	return who == CanonicalKey(r.RequestedBy) || (r.PRAuthor != "" && who == CanonicalKey(r.PRAuthor))
}

// OnReason reports whether the request was admitted on its requester's own
// reason, under the reason override policy, rather than approved by someone
// else. Approve refuses the requester, so only CreateOnReason stores one.
func (r *FreezeOverrideRequest) OnReason() bool {
	return r.ApprovedAt != nil && CanonicalKey(r.ApprovedBy) == CanonicalKey(r.RequestedBy)
}

// Setting represents an admin-level SchemaBot setting.
// Examples: feature flags, default options, maintenance mode.
type Setting struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// Key is the unique setting name.
	Key string

	// Value is the setting value. Use JSON for complex values.
	Value string

	// CreatedAt is when the setting was created.
	CreatedAt time.Time

	// UpdatedAt is when the setting was last updated.
	UpdatedAt time.Time
}

// WebhookReconcileScanCursorSettingKeyPrefix namespaces the settings rows in
// which the webhook reconciler persists each repository's scan cursor. The
// reconciler owns and derives those rows; they are component state that
// shares the settings table, not configuration an operator chooses.
const WebhookReconcileScanCursorSettingKeyPrefix = "webhook_reconcile_scan_cursor:"

// MergeGateSweepFloorSettingKey names the settings row that holds the merge
// gate sweep floor: the time the merge gate first ran on this deployment. The
// sweep backfills merge gate requests only for applies that completed at or
// after it, so the first boot never re-plans sibling PRs for applies that
// finished before the merge gate existed. The merge gate writes it once and
// never moves it; it is component state, not configuration.
const MergeGateSweepFloorSettingKey = "merge_gate_sweep_floor"

// MaxSettingKeyBytes is the longest settings key storage keeps whole. It is
// the width of the setting_key column (varchar(255)) in pkg/schema/mysql and
// pkg/schema/postgres. A key that passes IsPrintableASCIISettingKey takes one
// byte per character, so the byte count and the column's character count agree.
const MaxSettingKeyBytes = 255

// MaxSettingValueBytes is the largest settings value storage keeps whole. It
// is the size of a MySQL TEXT column, which holds 65,535 bytes and is what
// setting_value is in pkg/schema/mysql. The PostgreSQL column is unbounded
// text, but the limit is the same on every dialect so a value accepted on one
// is accepted on the other.
const MaxSettingValueBytes = 65535

// IsComponentStateSettingKey reports whether key names a row a component
// keeps for its own state rather than an operator setting. The settings
// listing leaves such rows out so it shows only what an operator can act on;
// fetching one by key still works, for inspection. Scan cursor keys carry a
// repository name, so they contain a slash and travel percent-encoded on the
// settings path.
//
// The prefix and the merge gate sweep floor key match in any letter case. Storage decides which row a key
// names with its own text comparison, and a dialect whose comparison ignores
// letter case stores "WEBHOOK_RECONCILE_SCAN_CURSOR:octo/payments" in the
// reconciler's row. A dialect that compares keys exactly would keep that
// spelling in a row of its own, and it is refused there as well: the rule is
// the same on every dialect, set by the one that compares most loosely. A
// comparison that ignores case can ignore accents,
// character width and invisible characters too, which this check cannot see:
// a caller deciding whether to write a key checks IsPrintableASCIISettingKey
// first, and among such keys letter case is the only difference left.
func IsComponentStateSettingKey(key string) bool {
	lower := strings.ToLower(key)
	return strings.HasPrefix(lower, WebhookReconcileScanCursorSettingKeyPrefix) ||
		lower == MergeGateSweepFloorSettingKey
}

// IsPrintableASCIISettingKey reports whether key is made only of printable
// ASCII characters, space included. Two such keys name the same settings row
// on every storage dialect only when they are equal or differ in letter case
// alone, so a check written in Go agrees with storage about which row a write
// lands on. That rests on storage keeping a trailing space significant, which
// the settings table's text comparison does on both dialects. Outside
// printable ASCII it stops being true: an accented or full-width letter, or
// an invisible character, can make a key name another key's row.
func IsPrintableASCIISettingKey(key string) bool {
	for i := range len(key) {
		if key[i] < ' ' || key[i] > '~' {
			return false
		}
	}
	return true
}

// DatabaseType constants.
const (
	DatabaseTypeVitess   = "vitess"
	DatabaseTypeMySQL    = "mysql"
	DatabaseTypeStrata   = "strata"
	DatabaseTypePostgres = "postgres"
)

// Engine constants.
const (
	EngineSpirit      = "spirit"
	EnginePlanetScale = "planetscale"
	EngineStrata      = "strata"
	EnginePostgres    = "postgres"
)

// Engines lists every engine constant above, for checks that must hold on
// every engine. TestEnginesListsEveryEngineConstant keeps it complete.
var Engines = []string{EngineSpirit, EnginePlanetScale, EngineStrata, EnginePostgres}

// ApplyOperationKind constants classify operation rows by scheduling role.
const (
	ApplyOperationKindWork           = "work"
	ApplyOperationKindGroupFinalizer = "group_finalizer"
)

// OperationKeyDelimiter separates the components of an operation key. A
// component containing it would make the key ambiguous to split, so producers
// refuse the delimiter inside a component rather than escaping it. It is the
// rollout projection's delimiter, which reads a finalizer's scope back out of
// the key (see state.FinalizerFinalizesWork).
const OperationKeyDelimiter = state.OperationKeyDelimiter

// ShardOperationKey builds the operation key for one shard's work on one table
// ("<namespace>/<shard>/<table>"). It is the canonical key for shard-scoped
// work operations: the control plane's sharded fan-out stamps it on each
// per-shard apply_operation, a shard-scoped dispatch stamps it on the data
// plane's operation row, and the task loaders match shard-tagged task rows
// against it to distinguish drive tasks from reflected per-shard progress rows.
// Documented in docs/storage-schema.md (What the `tasks.shard` column holds);
// update it in the same change.
func ShardOperationKey(namespace, shard, table string) string {
	return namespace + OperationKeyDelimiter + shard + OperationKeyDelimiter + table
}

// TargetOperationKey builds the operation key for one target's work when a
// single apply addresses several targets. The target leads the key because it
// is the coarsest scope: an apply's members are its targets, and any narrower
// division of one target's work hangs off it.
//
// scopedKey is the narrower key within that target, or empty for work that
// covers the whole target. Passing a ShardOperationKey composes the two, so a
// sharded target yields one key per (target, namespace, shard, table):
//
//	TargetOperationKey("orders-002", "")                                 -> "orders-002"
//	TargetOperationKey("orders-002", ShardOperationKey("main", "-80", "t")) -> "orders-002/main/-80/t"
func TargetOperationKey(target, scopedKey string) string {
	if scopedKey == "" {
		return target
	}
	return target + OperationKeyDelimiter + scopedKey
}

// RolloutStepOperationKey is the key within a target for its work on one table
// step of a rollout run table by table ("step-2"). Behind TargetOperationKey it
// names one target's rows of one step ("orders-002/step-2"). It carries the
// step's number rather than its tables, so the key stays one component however
// many statements the step runs and no reader mistakes it for a shard key.
func RolloutStepOperationKey(step int) string {
	return fmt.Sprintf("step-%d", step)
}

// KeyedByTarget reports whether the operation is whole-target work keyed by
// its target alone (TargetOperationKey(target, "")), the key each target of a
// deployment addressing several attaches its own work under. Within one apply,
// a deployment's work operations are either all keyed this way or none are:
// the same target's work under a second key shape would run its DDL twice. A
// group_finalizer is never reported as keyed this way, because its key alone
// cannot say whether it leads with a target; ApplyOptions.OperationKeysLeadWithTarget
// records that for the apply.
func (op *ApplyOperation) KeyedByTarget() bool {
	if op == nil || op.Target == "" || op.OperationKind == ApplyOperationKindGroupFinalizer {
		return false
	}
	return op.OperationKey == TargetOperationKey(op.Target, "")
}

// TasksByOperation buckets tasks by their owning apply_operation, keeping
// each operation's tasks in the order given. Tasks with no apply_operation_id
// (legacy rows predating the per-deployment back-fill) are not attributable
// to an operation and are omitted; in a genuine multi-deployment apply every
// task carries the id.
func TasksByOperation(tasks []*Task) map[int64][]*Task {
	byOp := make(map[int64][]*Task)
	for _, t := range tasks {
		if t.ApplyOperationID == nil {
			continue
		}
		byOp[*t.ApplyOperationID] = append(byOp[*t.ApplyOperationID], t)
	}
	return byOp
}

// FailureMessage is why the operation failed, as every surface reads it: its
// own error message, or, when the row carries none, the first error among
// tasks, the operation's own tasks in order. A remote failure records its
// error on the operation's tasks, and the row may never be stamped with it,
// so without the fallback a failed shard would show no reason on one surface
// while another named it.
func (op *ApplyOperation) FailureMessage(tasks []*Task) string {
	if op.ErrorMessage != "" {
		return op.ErrorMessage
	}
	for _, t := range tasks {
		if t.ErrorMessage != "" {
			return t.ErrorMessage
		}
	}
	return ""
}

// PlanIDForOperation resolves which plan an operation executes: its own when it
// has one, and its parent apply's otherwise. Members of one apply share the
// apply's plan when they are planned together, and carry their own plan when
// each was planned against its own live schema.
//
// An operation with no plan on either row is not executable — a dispatch would
// have no DDL to run — so that case is an error rather than a zero return the
// caller might mistake for a valid plan.
func PlanIDForOperation(apply *Apply, op *ApplyOperation) (int64, error) {
	if op == nil {
		return 0, fmt.Errorf("resolve plan for operation: no operation")
	}
	if op.PlanID != 0 {
		return op.PlanID, nil
	}
	if apply == nil {
		return 0, fmt.Errorf("resolve plan for operation on deployment %q (operation key %q): operation has no plan and its apply was not loaded", op.Deployment, op.OperationKey)
	}
	if apply.PlanID == 0 {
		return 0, fmt.Errorf("resolve plan for operation on deployment %q (operation key %q): neither the operation nor apply %s names a plan", op.Deployment, op.OperationKey, apply.ApplyIdentifier)
	}
	return apply.PlanID, nil
}

// EngineForType returns the engine name for a database type.
func EngineForType(dbType string) string {
	switch dbType {
	case DatabaseTypeVitess:
		return EnginePlanetScale
	case DatabaseTypeStrata:
		return EngineStrata
	case DatabaseTypePostgres:
		return EnginePostgres
	default:
		return EngineSpirit
	}
}

// TableChange represents a DDL change to a single table.
type TableChange struct {
	// Namespace is the schema name (MySQL) or keyspace (Vitess).
	Namespace string `json:"namespace,omitempty"`

	// Table is the table name.
	Table string `json:"table"`

	// DDL is the DDL statement to execute.
	DDL string `json:"ddl"`

	// Operation is "create", "alter", or "drop".
	Operation string `json:"operation"`

	// IsUnsafe records whether the planner marked this change unsafe.
	IsUnsafe bool `json:"is_unsafe,omitempty"`

	// UnsafeReason records the planner's reason for unsafe changes.
	UnsafeReason string `json:"unsafe_reason,omitempty"`

	// ExecutionMode records the planner's execution-mode verdict. Empty means
	// the engine's default path; "blocked" means the engine deterministically
	// refuses the statement and the apply will fail; "direct" means the
	// database's direct execution policy routes the refused statement to
	// native DDL on the target instead.
	ExecutionMode string `json:"execution_mode,omitempty"`

	// ModeReason records the engine's reason for any non-empty ExecutionMode
	// verdict.
	ModeReason string `json:"mode_reason,omitempty"`

	// EstimatedRows is the planner's approximate row count for the table,
	// summed across shards for sharded targets. Display only — estimates come
	// from engine statistics and may be stale. Nil when no estimate was
	// available at plan time.
	EstimatedRows *int64 `json:"estimated_rows,omitempty"`

	// ShardCount is the number of shards this table change spans. Zero when
	// the target is not sharded or the shard topology is unknown.
	ShardCount int `json:"shard_count,omitempty"`

	// LargestShardRows is the approximate row count of the largest single
	// shard. Nil when the target is not sharded or no estimate was available.
	LargestShardRows *int64 `json:"largest_shard_rows,omitempty"`

	// EstimatedBytes is the planner's approximate on-disk footprint for the
	// table (data plus indexes), summed across shards for sharded targets.
	// Display only, like EstimatedRows. Nil when no estimate was available.
	EstimatedBytes *int64 `json:"estimated_bytes,omitempty"`

	// CatalogOnly reports that the engine proved this change touches only the
	// database's catalog, so its cost does not grow with the table. Display
	// only: it labels the change in the plan and gates nothing.
	CatalogOnly bool `json:"catalog_only,omitempty"`

	// CollationChanges lists the existing columns whose collation this change
	// moves, with how each move changes the way values compare. Empty when
	// the change re-collates no column, or the engine does not report it.
	CollationChanges []CollationChange `json:"collation_changes,omitempty"`

	// Notes are facts about running this change that its DDL does not show
	// (engine.TableChange.Notes). Display only.
	Notes []string `json:"notes,omitempty"`

	// Metadata is what the engine recorded about this change at plan time
	// and needs back at apply time (engine.TableChange.Metadata). It is
	// stored with the reviewed plan so the apply runs against what was
	// reviewed rather than against a fresh read of the target.
	Metadata map[string]string `json:"metadata,omitempty"`
}

// CollationChange is one existing column a planned change moves onto another
// collation.
type CollationChange struct {
	Column string `json:"column"`
	// From is the collation the column compares under now; To is the one it
	// compares under once the change applies, empty when the change leaves it
	// to a server default the plan cannot read.
	From string `json:"from"`
	To   string `json:"to,omitempty"`
	// Case and TrailingSpaces say how the comparison of values differing only
	// in letter case, and only in trailing spaces, moves: "unchanged",
	// "becomes_sensitive", "becomes_insensitive", or "unknown" when either
	// collation's properties are not known. "unknown" is a possible change.
	Case           string `json:"case"`
	TrailingSpaces string `json:"trailing_spaces"`
	// CanMergeValues reports whether values that compare unequal now can
	// compare equal after the move, whether or not Case and TrailingSpaces
	// name the reason. It is false only for a move onto a binary collation of
	// the same charset that does not start ignoring trailing spaces.
	CanMergeValues bool `json:"can_merge_values"`
	// UniqueIndexes names the primary key and unique indexes that cover the
	// column when CanMergeValues, since those are the indexes that reject
	// values once they compare equal.
	UniqueIndexes []string `json:"unique_indexes,omitempty"`
}

// TaskEstimatedBytes returns the byte estimate a task created from this change
// carries. The plan's estimate covers every shard of the table, so a task that
// spans the whole table carries it, and a task scoped to one shard carries
// none rather than a figure that would read as that shard's size.
func (tc TableChange) TaskEstimatedBytes(shard string) *int64 {
	if shard != "" || tc.EstimatedBytes == nil {
		return nil
	}
	bytes := *tc.EstimatedBytes
	return &bytes
}

// TaskEstimatedRows returns the row estimate a task created from this change
// carries, under the same whole-table rule as TaskEstimatedBytes: a task
// scoped to one shard carries none rather than the whole table's count. Only
// a change that works through the table's rows carries one: an ALTER copies
// them, and a separate CREATE INDEX statement, which is how PostgreSQL adds an
// index, reads them all to build it. A task for any other change carries none:
// the plan sizes a table it drops, but that is not work the task will do.
func (tc TableChange) TaskEstimatedRows(shard string) *int64 {
	if shard != "" || tc.EstimatedRows == nil {
		return nil
	}
	if !strings.EqualFold(tc.Operation, "alter") && !strings.EqualFold(tc.Operation, "create_index") {
		return nil
	}
	rows := *tc.EstimatedRows
	return &rows
}

// RequiresUnsafeOptIn reports whether applying this change requires explicit
// unsafe opt-in. Stored plans keep the planner's unsafe metadata; drop remains
// fail-closed so older plans without the metadata cannot queue table deletion as
// safe.
func (tc TableChange) RequiresUnsafeOptIn() bool {
	return tc.IsUnsafe || strings.EqualFold(tc.Operation, "drop")
}

// EngineBlocked reports whether the planner marked this change blocked: the
// engine deterministically refuses the statement, so an apply that includes
// it is guaranteed to fail.
func (tc TableChange) EngineBlocked() bool {
	return strings.EqualFold(tc.ExecutionMode, "blocked")
}

// DirectExecution reports whether the planner routed this change to direct
// execution: native DDL on the target instead of the schema change engine.
func (tc TableChange) DirectExecution() bool {
	return strings.EqualFold(tc.ExecutionMode, "direct")
}

// UnsafeOptInReason returns the planner-provided unsafe reason, or a generic
// table-drop reason for older/malformed plans that only persisted the operation.
func (tc TableChange) UnsafeOptInReason() string {
	if tc.UnsafeReason != "" {
		return tc.UnsafeReason
	}
	if strings.EqualFold(tc.Operation, "drop") {
		return "DROP TABLE removes all data"
	}
	return "unsafe schema change requires explicit opt-in"
}

// VSchemaArtifactName is the plan artifact holding a namespace's desired Vitess
// VSchema. A namespace changes its VSchema exactly when its plan data carries
// this artifact; it lives here, next to the plan data, so every plane asks that
// question the same way.
const VSchemaArtifactName = "vschema.json"

// RollbackBlocker is a live table that kept a plan from saving its
// namespace's current schema, and why.
type RollbackBlocker struct {
	Table  string `json:"table"`
	Reason string `json:"reason"`
}

// PlanRestore is a table a rollback plan restores from quarantine
// (NamespacePlanData.Restores).
type PlanRestore struct {
	Table string `json:"table"`
	// DropID is the pending drop whose copy the rollback restores.
	DropID string `json:"drop_id"`
	// SourceApply is the identifier of the apply that dropped the table, the
	// apply the rollback reverses. An apply of the plan restores the drop only
	// while its quarantine records still name this apply.
	SourceApply string `json:"source_apply"`
	// EstimatedRows and EstimatedBytes are the table's size when the source
	// apply planned its drop, when the engine reported one.
	EstimatedRows  *int64 `json:"estimated_rows,omitempty"`
	EstimatedBytes *int64 `json:"estimated_bytes,omitempty"`
	// ExpiresAt is the earliest time a copy of the drop is due to be dropped
	// for good, unset while a target has not reported its retention.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// PlanEmptyTable is a table a rollback plan creates again without its rows,
// because no copy of it can be restored (NamespacePlanData.EmptyTables).
type PlanEmptyTable struct {
	Table string `json:"table"`
	// Reason says why no copy can be restored, as the API reports it.
	Reason string `json:"reason"`
}

// NamespacePlanData contains plan data for a single namespace. OriginalFiles is
// captured once for the namespace and applies to every table/artifact change in
// Tables and Artifacts.
type NamespacePlanData struct {
	Tables                []TableChange     `json:"tables,omitempty"`
	Shards                []ShardPlan       `json:"shards,omitempty"`
	OriginalFiles         map[string]string `json:"original_files,omitempty"`
	OriginalFilesCaptured bool              `json:"original_files_captured,omitempty"`
	Artifacts             map[string]string `json:"artifacts,omitempty"`

	// RollbackBlockers names the live tables that kept the plan from saving
	// the namespace's current schema, each with why. It is set exactly when
	// OriginalFilesCaptured is false for a namespace the engine could have
	// saved, so a stored plan says why its apply cannot be rolled back, as
	// the response to the plan request did.
	RollbackBlockers []RollbackBlocker `json:"rollback_blockers,omitempty"`

	// Metadata is the subset of the engine's plan change-metadata that
	// apply-time consumers read (see VSchemaPlanMetadata): the safety-gate
	// keys and the rendered VSchema diff apply-time display shows.
	Metadata map[string]string `json:"metadata,omitempty"`

	// IgnoreTables is the ignore_tables config the plan was reviewed under: the
	// entries the planner was asked to withhold, not the subset that matched a
	// live table here. A re-plan of a stored plan — a rollback, a resume, a
	// member's drift check — must be asked to withhold the same entries, or a
	// table this plan never captured comes back as a DROP TABLE proposal, the
	// inverse of the exclusion the repository asked for.
	//
	// The whole list is kept rather than the matched subset because the plan
	// travels to targets this one never read. An entry that matches nothing on
	// the deployment that planned still names a table a member holds, and a
	// member re-planning under the narrower subset would propose dropping it
	// and then fail its own drift check against a plan that can never match.
	//
	// It is the plan's record and not the repository's live config, so editing
	// schemabot.yaml between plan and apply cannot move an apply-time verdict.
	//
	// The exclusions are the plan's, not the namespace's: ignore_tables applies
	// to every namespace a plan covers, and plan_data is namespace-keyed with
	// no plan-level slot, so every stored namespace carries the same list and
	// Plan.IgnoreTables reads their union. A re-plan that rebuilds only some
	// of the plan's namespaces therefore still withholds all of them.
	IgnoreTables []string `json:"ignore_tables,omitempty"`

	// DropTables is the drop_tables config the plan was reviewed under: every
	// entry the planner was asked to drop, not the subset that named a live
	// table here. A re-plan of a stored plan must be asked to drop the same
	// entries, or it no longer proposes the reviewed DROP TABLE statements and
	// disagrees with the plan it is checking. Like IgnoreTables, it is the
	// plan's record rather than the live config, the whole list is kept for
	// the members this plan travels to, and every stored namespace carries
	// the same list; Plan.DropTables reads their union.
	DropTables []string `json:"drop_tables,omitempty"`

	// Finalize records that the engine asked for this namespace's group
	// finalizer to run once every shard's DDL has landed, independent of a
	// VSchema change (engine.MetadataNeedsFinalizer). It is a typed field
	// rather than a Metadata key because Metadata is the VSchema safety gate's
	// record: a namespace carrying Metadata without a VSchema document is one
	// the gate treats as divergent and fails closed on.
	Finalize bool `json:"finalize,omitempty"`

	// Restores lists, on a rollback plan only, the tables of this namespace
	// the rollback puts back by restoring the copy the rolled-back apply
	// quarantined, rows included, instead of creating them empty. The plan
	// withholds these tables, so it carries no statement for them.
	Restores []PlanRestore `json:"restores,omitempty"`

	// EmptyTables lists, on a rollback plan only, the tables of this
	// namespace the rolled-back apply dropped that the rollback creates again
	// without their rows, each with why. The plan's CREATE TABLE statements
	// bring them back; this records that their rows do not come with them,
	// so a stored plan discloses it as the fresh plan did.
	EmptyTables []PlanEmptyTable `json:"empty_tables,omitempty"`
}

// ChangesVSchema reports whether this namespace carries a VSchema change.
func (n *NamespacePlanData) ChangesVSchema() bool {
	if n == nil {
		return false
	}
	return n.Artifacts[VSchemaArtifactName] != ""
}

// FinalizesWithoutVSchemaChange reports whether the engine finalizes this
// namespace with no VSchema change for plan and apply surfaces to show: its
// finalizer runs, but there is nothing of its own to review.
func (n *NamespacePlanData) FinalizesWithoutVSchemaChange() bool {
	return n != nil && n.Finalize && !n.ShowsVSchemaChange()
}

// ShowsVSchemaChange reports whether plan and apply surfaces show this
// namespace's VSchema change as one. It is the stored-plan counterpart of
// apitypes.SchemaChangeResponse.ShowsVSchemaChange: a change the engine
// generated entirely from the plan's DDL, with no diff to review, no recorded
// deletion or mutation, and a finalize to write it, is left to the DDL and
// that finalize.
func (n *NamespacePlanData) ShowsVSchemaChange() bool {
	if !n.ChangesVSchema() {
		return false
	}
	return !n.vschemaChangeGeneratedFromDDL()
}

// vschemaChangeGeneratedFromDDL reports whether the stored plan marks this
// namespace's VSchema change generated from the DDL, with no diff and no
// deletion or mutation record, and finalizes the namespace.
func (n *NamespacePlanData) vschemaChangeGeneratedFromDDL() bool {
	meta := n.Metadata
	generatedOnly := meta[PlanMetadataVSchemaGeneratedOnly] == "true"
	noDiff := meta[PlanMetadataVSchemaDiff] == ""
	noUnsafeRecord := meta[PlanMetadataVSchemaDeletions] == "" && meta[PlanMetadataVSchemaMutations] == ""
	return generatedOnly && noDiff && noUnsafeRecord && n.Finalize
}

// NeedsFinalizer reports whether an apply of this namespace ends with a group
// finalizer: its VSchema changes, which only the finalizer applies, or the
// engine asked for one.
func (n *NamespacePlanData) NeedsFinalizer() bool {
	if n == nil {
		return false
	}
	return n.ChangesVSchema() || n.Finalize
}

// ShardPlan records per-shard membership and drift captured at plan time for a
// sharded namespace. It is generic storage metadata used by apply-create to
// reconstruct operation groups after the original plan request has returned.
type ShardPlan struct {
	Shard     string `json:"shard"`
	Namespace string `json:"namespace,omitempty"`
	// Changes are this shard's own table changes; a shard is changing when this
	// is non-empty. Persisting the changes (rather than a separate membership
	// flag) lets a keyspace whose shards diverge — drift, or a partially-applied
	// canary rollout — be represented per shard, and makes the reviewed DDL the
	// exact DDL that gets applied.
	Changes []TableChange `json:"changes,omitempty"`
	// Placement names where the engine runs this shard's copy, in its own
	// terms. The shard's operations carry it, and an apply copies one of them
	// at a time per placement. Empty places no limit. It describes where the
	// work runs at plan time, never what the plan changes.
	Placement string `json:"placement,omitempty"`
}

// PlacementMaxLen is the longest placement an apply operation stores, the
// width of apply_operations.placement.
const PlacementMaxLen = 255

// Plan represents a schema change plan generated by tern.Client.Plan().
// Plans are immutable after creation - they capture the schema state at plan time.
// SchemaBot stores plans so both GRPCClient and LocalClient can be stateless.
type Plan struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// PlanIdentifier is the external identifier for API (e.g., "plan_abc123").
	PlanIdentifier string

	// Database is the target database name.
	Database string

	// DatabaseType is one of the DatabaseType* constants.
	DatabaseType string

	// Deployment is the Tern deployment selected by server config at plan time.
	Deployment string

	// Target is the Tern-facing target selected by server config at plan time.
	Target string

	// Repository is the GitHub repository (owner/repo format).
	Repository string

	// PullRequest is the PR number that generated this plan.
	PullRequest int

	// SchemaPath is the repo-relative directory that generated this plan.
	SchemaPath string

	// Environment is "staging" or "production".
	Environment string

	// SchemaFiles contains the input schema files organized by namespace.
	// Stored as JSON for audit trail and DDL re-generation if needed.
	SchemaFiles schema.SchemaFiles

	// Namespaces contains per-namespace plan data: table changes, original files,
	// shard metadata, and engine-specific desired artifacts keyed by filename.
	// The key is the database/schema name for MySQL, or keyspace name for Vitess.
	Namespaces map[string]*NamespacePlanData

	// Shards is the flattened per-shard membership and drift captured at plan
	// time. PlanStore stores this under Namespaces so plan_data remains
	// namespace-keyed; the flattened field is the convenient read/write API.
	// Because shard metadata is optional, old plan_data rows without shards still
	// decode cleanly.
	Shards []ShardPlan

	// HeadSHA is the PR HEAD SHA at the time the plan was rendered. It is the
	// durable record of "which commit did the user actually review". apply-confirm
	// compares this against the current PR HEAD (via FetchPullRequestNoCache) to
	// catch the cross-delivery race where HEAD advances between the plan being
	// posted and the user clicking apply-confirm.
	//
	// Empty for plans created before this column existed. Callers that enforce the
	// cross-delivery freshness invariant must treat an empty value as "skip" (the
	// invariant cannot be evaluated) rather than fail closed.
	HeadSHA string

	// PrimaryPlanIdentifier names the primary plan this one was produced
	// alongside, for a rollout member planned against its own live schema. It is
	// the durable link between a member's plan and the review round the operator
	// approved: an apply created from the primary plan selects its members'
	// plans by this identifier, so a plan from a later re-plan of the same commit
	// is a different round and is never substituted for the one approved.
	//
	// Empty on the primary plan itself, and on every plan of an environment
	// whose members all run the primary plan.
	PrimaryPlanIdentifier string

	// DirectExecution is the direct execution policy this plan's execution
	// verdicts were computed under. An apply created from the plan runs under
	// it rather than under a policy resolved again at admission, so the
	// verdict the operator reviewed and the policy the statement runs under
	// are the same one even when the configuration changes in between — which
	// it routinely has by the time a rollback reverses a change.
	//
	// A plan judged under no grant records a disabled policy rather than
	// nothing, so nil distinguishes exactly one case: a plan created before
	// this column existed, whose policy is resolved from configuration at
	// admission the way it always was.
	DirectExecution *DirectExecutionPolicy

	// NarrowedTo is the MemberID (deployment/target) of the one rollout member
	// a narrowed plan was made for, in an environment of several members.
	// Empty for a plan of the whole rollout. A narrowed plan says nothing
	// about the other members, so an apply of it runs on that member alone.
	NarrowedTo string

	// NarrowedToShards names, in sorted order, the shards a plan narrowed to
	// some of its shards was made for, as a canary rollout plans its first
	// step. Empty for a plan of every shard it changes. A shard named here is
	// that shard of every namespace the plan changes it in. An apply of the
	// plan changes those shards alone and holds each namespace's finalizer,
	// which waits for the apply that brings every shard the change.
	NarrowedToShards []string

	// PostingAt is when a PR comment rendering this plan was first about to be
	// posted, recorded before the post and cleared when the post fails. With
	// ShownAt nil it means the comment is still posting, or posted without
	// ShownAt being recorded, so nobody can tell from storage whether the PR
	// shows this plan. It orders the plans by when the PR showed each one.
	PostingAt *time.Time

	// ShownAt is when a PR comment rendering this plan was first posted, and
	// nil while no comment that renders it has posted. A plan is stored before
	// its comment, so a plan whose comment failed to post, or was not posted
	// because the PR's visible comment still answered for it, has none.
	ShownAt *time.Time

	// CreatedAt is when the plan was generated.
	CreatedAt time.Time
}

// MemberID names the rollout member the plan was made for.
func (p *Plan) MemberID() string {
	return routing.ExecutionTarget{Deployment: p.Deployment, Target: p.Target}.MemberID()
}

// HasWork reports whether applying the plan would change anything: a table
// change, a namespace to finalize (a VSchema document or an engine-requested
// finalize), or a shard with changes of its own. A plan without work is the plan
// of a target already at the desired schema.
func (p *Plan) HasWork() bool {
	if p == nil {
		return false
	}
	if len(p.FlatDDLChanges()) > 0 || len(p.FinalizerNamespaces()) > 0 {
		return true
	}
	for _, shard := range p.Shards {
		if len(shard.Changes) > 0 {
			return true
		}
	}
	return false
}

// AllChangesDirect reports whether every change in the plan runs as direct
// execution, and at least one exists. A namespace to finalize is work for the
// schema change engine, so a plan with one is not all-direct. A namespace whose
// shards carry changes of their own runs as those shard changes, so its
// namespace-level rows, a collapsed view of them, are not consulted.
func (p *Plan) AllChangesDirect() bool {
	if p == nil || len(p.FinalizerNamespaces()) > 0 {
		return false
	}
	carriedByShards := map[string]bool{}
	for _, shard := range p.Shards {
		if len(shard.Changes) > 0 {
			carriedByShards[shard.Namespace] = true
		}
	}
	total := 0
	for _, change := range p.FlatDDLChanges() {
		if carriedByShards[change.Namespace] {
			continue
		}
		if !change.DirectExecution() {
			return false
		}
		total++
	}
	for _, shard := range p.Shards {
		for _, change := range shard.Changes {
			if !change.DirectExecution() {
				return false
			}
			total++
		}
	}
	return total > 0
}

// ShardCopyEstimatedRows returns the plan's row estimate for the copy one
// shard runs for a table: the estimate on the shard's own change, when that
// change is an ALTER, the only change that copies rows. It is nil when the
// plan records no change for the table on that shard, the change copies no
// rows, or the planner had no estimate. A negative estimate is a statistics
// sentinel rather than a count, so it reads as no estimate. It never falls
// back to the keyspace's estimate, which covers every shard.
func (p *Plan) ShardCopyEstimatedRows(namespace, shard, table string) *int64 {
	if p == nil || p.Namespaces[namespace] == nil {
		return nil
	}
	for _, sp := range p.Namespaces[namespace].Shards {
		if sp.Shard != shard {
			continue
		}
		for _, tc := range sp.Changes {
			if tc.Table != table || tc.EstimatedRows == nil || !strings.EqualFold(tc.Operation, "alter") {
				continue
			}
			if *tc.EstimatedRows < 0 {
				return nil
			}
			rows := *tc.EstimatedRows
			return &rows
		}
	}
	return nil
}

// FlatDDLChanges returns all DDL changes across namespaces, sorted by namespace key.
func (p *Plan) FlatDDLChanges() []TableChange {
	if len(p.Namespaces) == 0 {
		return nil
	}
	keys := make([]string, 0, len(p.Namespaces))
	for k := range p.Namespaces {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var result []TableChange
	for _, k := range keys {
		for _, tc := range p.Namespaces[k].Tables {
			if tc.Namespace == "" {
				tc.Namespace = k
			}
			result = append(result, tc)
		}
	}
	return result
}

// RollbackKeptChanges returns the plan's type changes, in the order an apply
// of the plan runs them. A rollback of that apply leaves every one in place:
// the originals a plan captures describe only the namespace's tables, so the
// rollback restores tables, and PostgreSQL cannot drop an enum label at all.
// A type created together with the tables that use it travels inside that
// change's DDL, so each such type is returned as a change of its own. A set
// that creates no table is stored as an alter of the first existing table it
// adds a column to, so an alter is read for types the same way.
func (p *Plan) RollbackKeptChanges() ([]TableChange, error) {
	var kept []TableChange
	for _, tc := range p.FlatDDLChanges() {
		switch ddl.OpToStatementType(tc.Operation) {
		case ddl.StatementCreateType, ddl.StatementAlterType:
			kept = append(kept, tc)
		case ddl.StatementCreateTable, ddl.StatementAlterTable:
			types, err := p.typesCreatedWith(tc)
			if err != nil {
				return nil, err
			}
			kept = append(kept, types...)
		}
	}
	return kept, nil
}

// typesCreatedWith returns a create type change for each enum type a set of
// new objects creates along with tc's table, whether the set creates the table
// or adds columns to it. A change that is not such a set creates no type.
func (p *Plan) typesCreatedWith(tc TableChange) ([]TableChange, error) {
	set, isSet, err := ReadNewObjectSet(p.DatabaseType, tc.DDL)
	if err != nil {
		return nil, fmt.Errorf("plan %s: read the types created with table %s.%s: %w", p.PlanIdentifier, tc.Namespace, tc.Table, err)
	}
	if !isSet {
		// A create that starts with its table, alone or with its indexes,
		// creates no type, and neither does a plain alter.
		return nil, nil
	}
	types := make([]TableChange, 0, len(set.Types))
	for i, name := range set.Types {
		types = append(types, TableChange{
			Namespace: tc.Namespace,
			Table:     name,
			Operation: ddl.StatementTypeToOp(ddl.StatementCreateType),
			DDL:       set.Statements[i],
		})
	}
	return types, nil
}

// NewObjectSetCandidateLimit bounds how many pull requests' stored sets of new
// objects the table owner lookup reads for one table, most recent first. A
// candidate is a set whose DDL mentions the table's name, so a set holding a
// foreign key to the table matches too, and each is parsed to confirm it
// creates the table. The bound is wider than the number of owners a lookup
// returns, so sets that only reference the table do not crowd out the one
// that created it. A pull request older than this many later ones that
// stored a set naming the table has long since merged or closed, the same
// reasoning that bounds the lookup's owners.
const NewObjectSetCandidateLimit = 80

// ReadNewObjectSet reads a stored DDL as a PostgreSQL set of new objects:
// enum types and the new tables that use them, stored as one change under the
// set's first table. Only PostgreSQL plans hold sets, so for any other
// database type, and for any other DDL, it returns isSet false. A DDL that
// starts like a set and cannot be read as one is an error.
func ReadNewObjectSet(databaseType, ddlText string) (set ddl.NewObjectSet, isSet bool, err error) {
	dialect := schema.DialectForDatabaseType(databaseType)
	if dialect != schema.DialectPostgres {
		return ddl.NewObjectSet{}, false, nil
	}
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return ddl.NewObjectSet{}, false, fmt.Errorf("resolve the %s statement parser: %w", dialect, err)
	}
	return ddl.ReadNewObjectSet(parser, ddlText)
}

// RecordIgnoreTables stores the ignore_tables config the plan was reviewed
// under on every namespace it carries, so a re-plan of this plan — a rollback,
// a resume, a member's drift check — is asked to withhold the same entries
// instead of proposing to drop the tables the plan never captured. plan_data is
// namespace-keyed with no plan-level slot, which is why every namespace carries
// the whole list; IgnoreTables reads it back.
func (p *Plan) RecordIgnoreTables(tables []string) {
	if p == nil || len(tables) == 0 {
		return
	}
	normalized := slices.Clone(tables)
	sort.Strings(normalized)
	normalized = slices.Compact(normalized)
	for _, nsData := range p.Namespaces {
		if nsData == nil {
			continue
		}
		nsData.IgnoreTables = slices.Clone(normalized)
	}
}

// IgnoreTables returns, in sorted order, the ignore_tables entries the plan was
// reviewed under, across all namespaces. A re-plan of a stored plan passes
// these back so the tables this plan withheld stay withheld: they were never
// captured in the plan's original files, so a re-plan that saw them would
// propose dropping them.
func (p *Plan) IgnoreTables() []string {
	if p == nil {
		return nil
	}
	var tables []string
	for _, nsData := range p.Namespaces {
		if nsData == nil {
			continue
		}
		tables = append(tables, nsData.IgnoreTables...)
	}
	sort.Strings(tables)
	return slices.Compact(tables)
}

// RecordDropTables stores the drop_tables config the plan was reviewed under
// on every namespace it carries, so a re-plan of this plan — a rollback, a
// resume, a member's drift check — is asked to drop the same tables and
// proposes the same DROP TABLE statements the plan was reviewed with.
// DropTables reads it back.
func (p *Plan) RecordDropTables(tables []string) {
	if p == nil || len(tables) == 0 {
		return
	}
	normalized := slices.Clone(tables)
	sort.Strings(normalized)
	normalized = slices.Compact(normalized)
	for _, nsData := range p.Namespaces {
		if nsData == nil {
			continue
		}
		nsData.DropTables = slices.Clone(normalized)
	}
}

// DropTables returns, in sorted order, the drop_tables entries the plan was
// reviewed under, across all namespaces. A re-plan of a stored plan passes
// these back so it proposes the same drops the plan was reviewed with.
func (p *Plan) DropTables() []string {
	if p == nil {
		return nil
	}
	var tables []string
	for _, nsData := range p.Namespaces {
		if nsData == nil {
			continue
		}
		tables = append(tables, nsData.DropTables...)
	}
	sort.Strings(tables)
	return slices.Compact(tables)
}

// RecordRestores stores the tables a rollback plan restores from quarantine,
// keyed by namespace. A restored table is withheld from the plan, so its
// namespace can have no other change; the namespace is added for it then.
// Record restores before ignore_tables, which every stored namespace carries.
func (p *Plan) RecordRestores(restores map[string][]PlanRestore) {
	if p == nil || len(restores) == 0 {
		return
	}
	if p.Namespaces == nil {
		p.Namespaces = make(map[string]*NamespacePlanData, len(restores))
	}
	for ns, tables := range restores {
		nsData := p.Namespaces[ns]
		if nsData == nil {
			nsData = &NamespacePlanData{}
			p.Namespaces[ns] = nsData
		}
		nsData.Restores = slices.Clone(tables)
	}
}

// Restores returns the tables the plan restores from quarantine, keyed by
// namespace. It is empty on every plan but a rollback that restores a table.
func (p *Plan) Restores() map[string][]PlanRestore {
	if p == nil {
		return nil
	}
	var restores map[string][]PlanRestore
	for ns, nsData := range p.Namespaces {
		if nsData == nil || len(nsData.Restores) == 0 {
			continue
		}
		if restores == nil {
			restores = make(map[string][]PlanRestore)
		}
		restores[ns] = nsData.Restores
	}
	return restores
}

// RecordEmptyTables stores the tables a rollback plan creates again without
// their rows, keyed by namespace.
func (p *Plan) RecordEmptyTables(empty map[string][]PlanEmptyTable) {
	if p == nil || len(empty) == 0 {
		return
	}
	if p.Namespaces == nil {
		p.Namespaces = make(map[string]*NamespacePlanData, len(empty))
	}
	for ns, tables := range empty {
		nsData := p.Namespaces[ns]
		if nsData == nil {
			nsData = &NamespacePlanData{}
			p.Namespaces[ns] = nsData
		}
		nsData.EmptyTables = slices.Clone(tables)
	}
}

// EmptyTables returns the tables the plan creates again without their rows,
// keyed by namespace. It is empty on every plan but a rollback that brings a
// dropped table back empty.
func (p *Plan) EmptyTables() map[string][]PlanEmptyTable {
	if p == nil {
		return nil
	}
	var empty map[string][]PlanEmptyTable
	for ns, nsData := range p.Namespaces {
		if nsData == nil || len(nsData.EmptyTables) == 0 {
			continue
		}
		if empty == nil {
			empty = make(map[string][]PlanEmptyTable)
		}
		empty[ns] = nsData.EmptyTables
	}
	return empty
}

// VSchemaNamespaces returns, in sorted order, every namespace in the plan that
// changes its VSchema.
func (p *Plan) VSchemaNamespaces() []string {
	if p == nil {
		return nil
	}
	var namespaces []string
	for namespace, nsData := range p.Namespaces {
		if nsData.ChangesVSchema() {
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// FinalizerNamespaces returns, in sorted order, every namespace in the plan
// whose apply ends with a group finalizer (see NamespacePlanData.NeedsFinalizer).
// It is the set the finalizer is scheduled and driven from; VSchemaNamespaces
// is the subset whose finalizer applies a VSchema document.
func (p *Plan) FinalizerNamespaces() []string {
	if p == nil {
		return nil
	}
	var namespaces []string
	for namespace, nsData := range p.Namespaces {
		if nsData.NeedsFinalizer() {
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// EngineFinalizedNamespaces returns, in sorted order, every namespace the
// engine asked to finalize (NamespacePlanData.Finalize), whether or not its
// VSchema also changes.
func (p *Plan) EngineFinalizedNamespaces() []string {
	if p == nil {
		return nil
	}
	var namespaces []string
	for namespace, nsData := range p.Namespaces {
		if nsData != nil && nsData.Finalize {
			namespaces = append(namespaces, namespace)
		}
	}
	sort.Strings(namespaces)
	return namespaces
}

// IsVSchemaOnly reports whether the plan's only change is VSchema: no DDL, and
// at least one namespace changing its VSchema. Such a plan produces no task
// rows, so a drive that resolves no tasks for it is doing the right thing
// rather than acting on an invalid claim.
func (p *Plan) IsVSchemaOnly() bool {
	if p == nil {
		return false
	}
	return len(p.FlatDDLChanges()) == 0 && len(p.VSchemaNamespaces()) > 0
}

// UnsafeDDLChanges returns stored DDL changes that require explicit unsafe
// opt-in before queueing operator work.
func (p *Plan) UnsafeDDLChanges() []TableChange {
	var result []TableChange
	appendUnsafe := func(tc TableChange) {
		if tc.RequiresUnsafeOptIn() {
			result = append(result, tc)
		}
	}
	for _, tc := range p.FlatDDLChanges() {
		appendUnsafe(tc)
	}
	for _, shard := range p.Shards {
		for _, tc := range shard.Changes {
			if tc.Namespace == "" {
				tc.Namespace = shard.Namespace
			}
			appendUnsafe(tc)
		}
	}
	return result
}

// BlockedChanges returns stored DDL changes carrying the blocked
// execution-mode verdict, across namespace-level and per-shard changes. A
// blocked change guarantees the apply fails, so gates use this to reject the
// apply before queueing operator work.
func (p *Plan) BlockedChanges() []TableChange {
	var result []TableChange
	for _, tc := range p.FlatDDLChanges() {
		if tc.EngineBlocked() {
			result = append(result, tc)
		}
	}
	for _, shard := range p.Shards {
		for _, tc := range shard.Changes {
			if tc.EngineBlocked() {
				if tc.Namespace == "" {
					tc.Namespace = shard.Namespace
				}
				result = append(result, tc)
			}
		}
	}
	return result
}

// BlockedApplyError returns the operator-facing refusal for a plan containing
// a blocked change. Keeping this with the whole-plan verdict ensures every
// admission path gives the same remedy.
func (p *Plan) BlockedApplyError() error {
	return BlockedChangeError(p.PlanIdentifier, p.BlockedChanges())
}

// BlockedChangeError returns the whole-plan refusal for the first blocked
// change among changes of the named plan, or nil when none is blocked. An
// admission path judging a subset of a plan's changes, such as a shard
// dispatch's re-planned scope, refuses with it so it gives the same remedy as
// BlockedApplyError.
func BlockedChangeError(planIdentifier string, changes []TableChange) error {
	i := slices.IndexFunc(changes, TableChange.EngineBlocked)
	if i < 0 {
		return nil
	}
	change := changes[i]
	reason := change.ModeReason
	if reason == "" {
		reason = "the engine refuses this statement"
	}
	// Independent causes are listed one per line so an operator fixing the
	// first is not surprised by the second on the next attempt.
	if causes := engine.BlockedCauses(reason); len(causes) > 1 {
		return fmt.Errorf("stored plan %s contains a blocked change for table %q:\n- %s", planIdentifier, change.Table, strings.Join(engine.BlockedCauseTexts(causes, "    "), "\n- "))
	}
	return fmt.Errorf("stored plan %s contains a blocked change for table %q: %s", planIdentifier, change.Table, engine.BlockedCauseText(reason, "  "))
}

// HasOriginalFilesCapture reports whether every stored namespace has an
// explicit original-files capture, including intentionally empty captures.
func (p *Plan) HasOriginalFilesCapture() bool {
	if p == nil || len(p.Namespaces) == 0 {
		return false
	}
	for _, ns := range p.Namespaces {
		if ns == nil || !ns.OriginalFilesCaptured {
			return false
		}
	}
	return true
}

// Apply represents a schema change execution from SchemaBot's perspective.
// Created when Apply() is called, updated during execution.
// Engine-specific state is stored in Tern (either via gRPC or LocalClient storage).
//
// Naming: "Apply" matches the CLI command (`schemabot apply`) and natural speech
// ("the apply is running"). Each Apply contains one or more Tasks (individual DDLs)
// in SchemaBot's storage.
type Apply struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// ApplyIdentifier is the external identifier for API (e.g., "apply_abc123").
	// Used in API responses and CLI commands.
	ApplyIdentifier string

	// LockID points to locks.id.
	LockID int64

	// ExpectedLockOwner and ExpectedPendingPlanID are optional creation-time
	// guards. When set, the apply store verifies the captured lock intent in
	// the same transaction that makes the apply durable. ExpectedLockOwner is
	// not persisted. A non-empty ExpectedPendingPlanID is recorded on the row
	// as the pin the apply was created against, which
	// ApplyStore.GetByLockAndPendingPlan looks up; reads do not fill it back
	// in, so an apply that is read and stored again carries no guard.
	ExpectedLockOwner     string
	ExpectedPendingPlanID string

	// PlanCommentID points to plan_comments.id: the plan comment the PR
	// showed for the apply's database and environment when the apply was
	// made, which is the plan the apply acted on. It is written when the apply
	// is created and never changed. Zero (stored as NULL) means not recorded:
	// the apply was made by a release that did not record it, by a path that
	// does not act on a PR's plan comment, or while the PR showed no such
	// comment. Plan comment clean-up then falls back to recorded times to tell
	// which comment the apply acted on.
	PlanCommentID int64

	// PlanID points to plans.id.
	PlanID int64

	// Database is the target database name (denormalized from lock for queries).
	Database string

	// DatabaseType is one of the DatabaseType* constants (denormalized from lock for queries).
	DatabaseType string

	// Repository is the GitHub repository (denormalized from lock for GetByPR).
	Repository string

	// PullRequest is the PR number (denormalized from lock for GetByPR).
	PullRequest int

	// Environment is "staging" or "production".
	Environment string

	// Deployment is the Tern deployment name used for this apply.
	// Local mode stores the database name so recovery and controls can route
	// using the same plan-time decision as gRPC mode.
	Deployment string

	// Caller identifies who initiated this apply.
	// For CLI: "cli:user@hostname", for PR: "repo#pr"
	Caller string

	// InstallationID is the GitHub App installation ID (for webhook-triggered applies).
	InstallationID int64

	// ExternalID is the remote engine's identifier for this apply.
	// For gRPC mode: the remote Tern's apply_id (the remote engine's apply identifier).
	// Empty for local mode (SchemaBot IS the engine).
	ExternalID string

	// IdempotencyKey deduplicates remote apply dispatch. The control plane stamps
	// a deterministic key per dispatch generation onto the data-plane apply it
	// creates, so a re-dispatch after a lost response returns the same apply
	// instead of starting a duplicate. Empty (stored as NULL) for applies that
	// are not created through an idempotent remote dispatch (CLI, local mode).
	IdempotencyKey string

	// ExpectedOperationKeys is the generation manifest of a deployment-keyed
	// apply: every operation key the dispatcher declared it will send to this
	// apply, recorded at creation from the first dispatch and immutable after.
	// A keyed apply's operations attach one dispatch at a time, so the attached
	// rows alone cannot prove the generation is complete — the manifest is the
	// completion authority: the state projection derives completed only when
	// every listed key has an attached, terminal operation, and an attach for a
	// key outside the manifest is refused. Empty (stored as NULL) means the
	// apply carries no manifest and completion derives from attached rows alone.
	ExpectedOperationKeys []string

	// TakesOverApplyIDs names the stopped applies whose unfinished work this
	// apply takes over, by row ID. It is read only when the apply is created
	// through CreateWithTasksAndOperations or CreateWithGroupedOperations, or
	// when an operation is attached to it through AttachOperationWithTasks. Those
	// paths stamp each named apply's SupersededBy with this apply's identifier in the
	// transaction that creates the apply or attaches the operation, so the work
	// and the handoff become visible together or not at all. It is never stored
	// on this apply's own row.
	TakesOverApplyIDs []int64

	// RecordsPendingDrops says this apply is being admitted on the plane that
	// tracks its pending drops. CreateWithGroupedOperations then writes a
	// pending drop for each table the apply drops in the transaction that
	// creates it, and every other create path refuses an apply that sets it.
	// A data plane's own apply for a dispatched
	// operation leaves it unset, so only one plane ever drives a drop. It is
	// never stored on the apply's row.
	RecordsPendingDrops bool

	// Engine is the schema change engine: "spirit", "planetscale", etc.
	Engine string

	// State is the current execution state.
	State string

	// ErrorMessage contains error details if state is failed.
	ErrorMessage string

	// Options contains durable apply options and operator metadata as JSON.
	// Use ParseApplyOptions() to get typed access.
	Options []byte

	// Attempt tracks operator retry attempts for failed_retryable applies.
	// Once the retry budget is exhausted, the apply becomes failed.
	Attempt int

	// LeaseOwner identifies the driver that last claimed this apply. It is
	// operator-facing context; LeaseToken is the ownership capability used for
	// correctness.
	LeaseOwner string

	// LeaseToken is rotated on each claim. Owned writes must include the current
	// token to avoid stale drivers overwriting a newer owner.
	LeaseToken string

	// LeaseAcquiredAt records when the current lease was acquired.
	LeaseAcquiredAt *time.Time

	// CreatedAt is when the apply was created.
	CreatedAt time.Time

	// StartedAt is when the apply started running.
	StartedAt *time.Time

	// CompletedAt is when the apply reached a terminal state.
	CompletedAt *time.Time

	// RevertSkippedAt records when skip-revert was dispatched for this apply.
	// Non-nil means revert was skipped and finalization is in progress; it is
	// core control state surfaced to progress consumers, set by both the
	// control-plane skip-revert handler and the data-plane finalizer.
	RevertSkippedAt *time.Time

	// SupersededBy names the apply that took over this one's unfinished work,
	// by ApplyIdentifier. Empty means nothing took over.
	//
	// It records a handoff that the apply's own state cannot express: a stopped
	// apply whose copy a later apply adopted or discarded is still stopped, and
	// once the successor settles nothing else distinguishes it from a stopped
	// apply nobody touched. Starting it would replay its statements against a
	// target where that work already happened, so an apply carrying this marker
	// can never be started — the marker outlives the successor and is never
	// cleared.
	//
	// The refusal is enforced at every surface that can begin the work again:
	// the control plane rejects a start request up front, a stopped-apply claim
	// refuses to resume and fails the pending start request with the reason,
	// and the claim predicate excludes a marked failed_retryable apply from
	// automatic retry. The remaining claim paths cannot encounter the marker: a
	// pending dispatch starts work that has never run, and work must have run
	// before a successor can take it over; an active apply (including one
	// waiting for a deploy) gains a successor only when a new generation is
	// admitted past it while it is held open for operations that never
	// attached, with everything that did attach settled. Creation refuses a
	// second apply beside any other non-terminal one. A held apply carrying the
	// marker reserves no targets, refuses every late attach, and is settled by
	// its driver over what attached.
	SupersededBy string

	// UpdatedAt is when the apply was last updated.
	UpdatedAt time.Time
}

// Lease returns the ownership token for this apply.
func (a *Apply) Lease() ApplyLease {
	if a == nil {
		return ApplyLease{}
	}
	return ApplyLease{
		ApplyID: a.ID,
		Owner:   a.LeaseOwner,
		Token:   a.LeaseToken,
	}
}

// HasFreshLease reports whether a driver holds this apply's lease with a
// heartbeat newer than ApplyLeaseStaleAfter. A fresh lease means a live driver
// owns the apply and its work right now; a stale or absent lease means no
// driver is heartbeating and the apply is eligible for stale-claim recovery.
// This mirrors the claim queries' staleness bound: drivers refresh UpdatedAt on
// every heartbeat, so the row's last write is the liveness signal.
func (a *Apply) HasFreshLease(now time.Time) bool {
	if a == nil || a.LeaseOwner == "" {
		return false
	}
	return now.Sub(a.UpdatedAt) < ApplyLeaseStaleAfter
}

// AllowsOperationKey reports whether an operation with the given key may
// attach to this apply. An apply without a generation manifest accepts any
// key (completion derives from attached rows alone, so an extra operation is
// counted like any other); an apply with a manifest accepts only the keys the
// dispatcher declared, because an undeclared operation would either never
// gate completion or signal the two planes disagree about the generation.
func (a *Apply) AllowsOperationKey(key string) bool {
	if a == nil || len(a.ExpectedOperationKeys) == 0 {
		return true
	}
	return slices.Contains(a.ExpectedOperationKeys, key)
}

// MissingExpectedOperationKeys returns the manifest keys with no attached
// operation row, in the manifest's stored order. An apply without a manifest
// is missing nothing. The state projection holds an apply's success verdict
// until this is empty: every operation the dispatcher declared must attach
// (and then reach a terminal state) before the generation can complete.
func (a *Apply) MissingExpectedOperationKeys(ops []*ApplyOperation) []string {
	if a == nil || len(a.ExpectedOperationKeys) == 0 {
		return nil
	}
	attached := make(map[string]bool, len(ops))
	for _, op := range ops {
		attached[op.OperationKey] = true
	}
	var missing []string
	for _, key := range a.ExpectedOperationKeys {
		if !attached[key] {
			missing = append(missing, key)
		}
	}
	return missing
}

// IsRollback reports whether this apply reverts a previously applied schema
// change. It reads the durable rollback option so any terminal path can tell a
// rollback from an ordinary apply without the rollback command's in-memory
// context.
func (a *Apply) IsRollback() bool {
	if a == nil {
		return false
	}
	return ParseApplyOptions(a.Options).Rollback
}

// AppliedTarget is one target an apply ran an operation against: the
// database identifier the apply was registered under, its environment, and
// the opaque target the data plane resolved.
type AppliedTarget struct {
	Database    string
	Environment string
	Target      string
}

// DriverPool is one server's pool of drivers, its row in driver_pools.
type DriverPool struct {
	// ServerID identifies one run of a server's operator.
	ServerID string
	// Drivers is how many drivers the operator runs.
	Drivers int
	// MovesHonorPendingDropFence says the operator's drivers move a dropped
	// table into the pending drops quarantine only under the server lock, and
	// rename nothing once a settle fenced the drop. A row an older release
	// wrote reads false.
	MovesHonorPendingDropFence bool
	CreatedAt                  time.Time
	// UpdatedAt is the server's last heartbeat, at the database's clock.
	UpdatedAt time.Time
}

// ArtifactReleaseStatus is where an artifact release that left a constraint
// on a live table stands.
type ArtifactReleaseStatus string

const (
	// ArtifactReleasePending is a release that left a constraint it added on
	// the target, which a later pass retries.
	ArtifactReleasePending ArtifactReleaseStatus = "pending"
	// ArtifactReleaseCompleted is a release that has since removed every
	// constraint it left.
	ArtifactReleaseCompleted ArtifactReleaseStatus = "completed"
	// ArtifactReleaseAbandoned is a release SchemaBot stopped retrying, such
	// as one whose target a later apply has planned against, so the
	// constraints it left are the operator's to drop.
	ArtifactReleaseAbandoned ArtifactReleaseStatus = "abandoned"
)

const (
	// ArtifactReleaseOutcomeExpired is the outcome of a release an expiry
	// owes. Operator recovery settled the apply, or one deployment of a
	// degraded rollout, failed with no drive, and the release a failed drive
	// runs has not run for it yet or has left constraints behind.
	ArtifactReleaseOutcomeExpired = "expired"

	// ArtifactReleaseOutcomeFailed is the outcome of the release a failed
	// apply runs. An expired release takes it once its first release has
	// inspected the target and left constraints for a retry, since that
	// release is the failed apply's own (RecordRetry).
	ArtifactReleaseOutcomeFailed = "failed"

	// ExpiredReleaseGrace is how long after an expiry the release it owes
	// stays out of the artifact release retry pass. The expiring instance
	// runs the release itself straight away, so the retry pass only takes
	// the row when that instance died or could not run it.
	ExpiredReleaseGrace = 5 * time.Minute
)

// ArtifactRelease is one row in artifact_releases: the release of one apply
// operation's artifacts, or of the apply's own when it has no operations.
type ArtifactRelease struct {
	// ApplyID points to applies.id.
	ApplyID int64
	// ApplyOperationID points to apply_operations.id, or is 0 for a release
	// of an apply that runs without operations.
	ApplyOperationID int64
	// Deployment is the deployment the release ran against, which is where
	// a retry runs.
	Deployment string
	// Outcome is how the apply stopped, which picks the release to retry,
	// such as "cancelled".
	Outcome string
	Status  ArtifactReleaseStatus
	// Remaining is the constraints the release left on the target.
	Remaining []ReleaseConstraint
	// Attempts counts the releases that left a constraint behind.
	Attempts int
	// LastError is why the last attempt left a constraint, or why the
	// release was settled.
	LastError string
	// ClaimToken is set on a release ClaimNext returned, and names that
	// claim: only a write that carries it records the retry's outcome.
	ClaimToken    string
	NextAttemptAt time.Time
	CompletedAt   *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// AwaitsFirstInspection reports whether an expiry owes this release and no
// release has finished inspecting the target for it. Such a row names no
// constraint because nothing has looked yet, so its empty list does not say
// the target is clean. The first release that inspects every table counts
// the attempt, which is what tells this row from one that recorded what it
// left.
func (r *ArtifactRelease) AwaitsFirstInspection() bool {
	return r.Status == ArtifactReleasePending && r.Outcome == ArtifactReleaseOutcomeExpired && r.Attempts == 0
}

// ReleaseConstraint is a constraint an artifact release left on a live table.
type ReleaseConstraint struct {
	// Table is the schema-qualified table the constraint is on.
	Table string `json:"table"`
	// Name is the constraint's name.
	Name string `json:"name"`
	// Definition is the constraint's definition as the release read it. A
	// retry drops a constraint under Name only while its definition still
	// matches, so one replaced under the name since is left alone.
	Definition string `json:"definition"`
	// Effect is what the constraint does to writes, phrased to follow "it".
	Effect string `json:"effect"`
	// Removal is the statement that drops it.
	Removal string `json:"removal"`
}

// ApplyOperation represents one child row in the apply_operations table:
// the per-(deployment, operation_key) slice of a multi-operation apply, and the
// unit of work the driver claim loop reconciles.
//
// In the multi-operation data model, one applies row owns 1..N
// apply_operations rows. Each row carries its
// own state machine (mirroring state.Apply, so cutover/stop/revert/triage
// work per-row), its own lock identity, and its own progress; the driver
// can act on each operation independently while keeping `apply_id` as the
// user-facing handle for the whole rollout. applies.state is derived from
// the child rows' states via the existing state.DeriveApplyState().
type ApplyOperation struct {
	// StartsAttempt is set only on the snapshot returned by a fresh work claim.
	StartsAttempt bool

	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// ApplyID points to applies.id. Unique together with Deployment and
	// OperationKey.
	ApplyID int64

	// PlanID points to the plans.id this operation executes, when the operation
	// has a plan of its own. Zero means the operation executes its parent
	// apply's plan; resolve it with PlanIDForOperation rather than reading this
	// field directly, so the fallback is applied consistently.
	//
	// An operation carries its own plan when the members of one apply do not
	// share a single desired-vs-live diff — each member is planned against its
	// own live schema, so each gets its own persisted plan row. Members that do
	// share the parent's plan leave this zero.
	PlanID int64

	// Deployment is the Tern deployment name this child row targets
	// (e.g. "region-a", "payments-eu"). Drawn from the resolved
	// environment-level deployments map in server config.
	Deployment string

	// OperationKey disambiguates multiple execution operations in the same apply
	// and deployment. Empty is the legacy single-operation key.
	OperationKey string

	// OperationKind classifies the operation's scheduling role. The default
	// "work" kind is ordinary engine work; "group_finalizer" runs after its
	// grouped work siblings succeed.
	OperationKind string

	// Target is the Tern-facing address resolved for this deployment at apply
	// time. Mirrors plans.target / applies.target
	// semantics. Empty for legacy / single-deployment shapes.
	Target string

	// ExternalID is the remote data plane's stable apply identifier for this
	// operation. It is scoped to the operation because a multi-operation parent
	// apply has no single authoritative remote apply identifier.
	ExternalID string

	// ExternalOperationID is the remote data plane's numeric operation row ID for
	// this operation. Empty for local applies and for remote data planes that do
	// not return operation IDs.
	ExternalOperationID string

	// State is the per-operation state machine value. See state.ApplyOperation.
	State string

	// ErrorMessage contains error details if state is failed.
	ErrorMessage string

	// CutoverPolicy is the rollout sequencing policy captured for this
	// operation's parent apply at apply-create time, drawn from the resolved
	// environment config. "rolling" keeps the fully serial rollout — a later
	// deployment waits for every earlier sibling to complete. "barrier" allows
	// later deployments to run their copy phase once earlier siblings reach the
	// cutover barrier, and "parallel" starts their copies without waiting. Persisted on each row so the policy in
	// force when the apply was created travels with the operation. Insert treats
	// an empty value as "rolling", matching the column's NOT NULL DEFAULT.
	CutoverPolicy string

	// OnFailure is the rollout-continuation policy captured for this operation's
	// parent apply at apply-create time, drawn from the resolved environment
	// config. "halt" (the default) blocks every later deployment of the same
	// apply once an earlier sibling terminally fails — the rollout stops at the
	// first failure. "continue" treats a terminal-failed earlier sibling as
	// settled so it no longer blocks later siblings, and the rollout attempts
	// every deployment instead of halting. It governs only rollout
	// continuation, never the apply's pass/fail verdict or the merge gate,
	// which stay fail-closed on any failed deployment. Insert treats an empty
	// value as "halt", matching the column's NOT NULL DEFAULT, so a caller that
	// omits the policy never silently degrades to the less-safe behaviour.
	OnFailure string

	// Attempt counts deliberate redispatches of this operation. It starts at 0
	// and advances only when a driver re-claims the row as a deliberate retry —
	// the operation is failed_retryable and so is its parent apply. It does not
	// advance on a crash-recovery re-lease (a still-active parent with a stale
	// heartbeat, or an in-flight drive whose driver died), so the
	// count records only retries. It is the operation's retry budget: a
	// deliberate redispatch is admitted only while it is below
	// MaxRecoveryAttempts. It is never reset, so the budget counts every
	// redispatch in the operation's life. applies.attempt records the highest
	// of any of its operations; a sibling's retry raises that but never this
	// row's. It is not a dispatch generation: the operation-scoped
	// idempotency key ignores it, so every dispatch of a deployment, retries
	// included, carries the same key and lands on the deployment's one remote
	// apply (OW-5).
	Attempt int

	// AlreadyConverged is true for an operation recorded completed when its
	// apply was created, because its target already held the change and had
	// nothing left to run. It is set only at creation, on a completed row no
	// driver started. A row a reaper later settled to its parent's outcome is
	// also completed and never started, so this flag, not the missing start, is
	// what says the target already had the change.
	AlreadyConverged bool

	// RolloutStep is the table step of a rollout that runs table by table:
	// each of a target's tables is a step, numbered from 1 in rollout order,
	// and one operation runs one target's step. Zero is an operation that runs
	// a member's whole change.
	RolloutStep int

	// Placement names where the engine runs this operation's copy, taken from
	// its shard's plan. An apply copies at most one operation per placement at
	// a time, so shards that share a host take turns rather than contending
	// for it. Empty places no limit.
	Placement string

	// EndedByOperationID names the sibling operation whose failure ended this
	// one, or 0 when it ended on its own outcome. It is set when an apply that
	// deferred its cutover fails because one operation ended before the
	// cutover: SchemaBot stops the operations still waiting and settles them
	// failed, and this records which sibling they failed for. Their tasks stay
	// stopped, because the work they did is saved and a new apply resumes it.
	EndedByOperationID int64

	// StartedAt is when the operator claimed this child row and execution began.
	StartedAt *time.Time

	// CompletedAt is when this child row reached a non-resumable terminal state
	// (completed, failed, cancelled, reverted). It stays nil for the resumable
	// stopped state, matching the apply-level convention, since stopped work may
	// still resume.
	CompletedAt *time.Time

	// LeaseOwner, LeaseToken, and LeaseAcquiredAt are the operation's own claim
	// lease, rotated when a driver claims the row via FindNextApplyOperation and
	// refreshed by its heartbeat. They mirror the apply-level lease columns so a
	// driver can guard operation-scoped writes on this row's token instead of the
	// parent apply's, letting sibling deployments run independently.
	LeaseOwner      string
	LeaseToken      string
	LeaseAcquiredAt *time.Time

	// EngineResumeContext and EngineResumeMetadata are opaque state owned by the
	// engine package and scoped to this execution operation. SchemaBot stores and
	// replays them but does not interpret them for control/progress calls.
	EngineResumeContext  string
	EngineResumeMetadata string
	// ProgressMetadata is the latest engine progress display metadata encoded as
	// JSON. It is durable read-model state and is not replayed into the engine.
	// A new attempt can display the prior attempt's position until its first progress save.
	ProgressMetadata string

	// CreatedAt is when the child row was inserted (typically at apply create).
	CreatedAt time.Time

	// UpdatedAt is when the child row was last updated.
	UpdatedAt time.Time
}

// IsTasklessVSchemaOnlyWork reports whether this operation is the one work shape
// that legitimately carries no task rows: a whole-deployment work operation for
// a VSchema-only plan. Every other task-less work operation is an invalid or
// stale claim and must fail closed rather than dispatch.
func (op *ApplyOperation) IsTasklessVSchemaOnlyWork(plan *Plan) bool {
	if op == nil || op.OperationKind != ApplyOperationKindWork || op.OperationKey != "" {
		return false
	}
	return plan.IsVSchemaOnly()
}

// HasFreshLease reports whether a driver holds this apply_operation's lease
// with a heartbeat newer than ApplyLeaseStaleAfter according to the supplied
// clock. A drive heartbeats its operation row, so the row's last write is the
// liveness signal. Under a multi-operation drive this
// is the only live lease — the parent apply row's heartbeat can be stale, or
// carry a leftover owner, while the operation's drive is running.
func (op *ApplyOperation) HasFreshLease(now time.Time) bool {
	if op == nil || op.LeaseOwner == "" {
		return false
	}
	return now.Sub(op.UpdatedAt) < ApplyLeaseStaleAfter
}

// CutoverHoldState returns the state in which op, an earlier member of an
// ordered rollout, holds a later member's cutover, as
// FindNextApplyOperationCutover and CutoverBlocker read it. A row in a state
// the rollout halts on holds in that state. A live drive riding out a
// data-plane retry keeps its row active and records the retry only on the
// operation's tasks, so an active row with a retrying task holds as
// failed_retryable. Otherwise the row's own state is returned, the state an
// earlier deployment that has not yet completed holds in. tasks are op's own
// tasks.
func (op *ApplyOperation) CutoverHoldState(tasks []*Task) string {
	if state.IsState(op.State,
		state.ApplyOperation.Failed,
		state.ApplyOperation.FailedRetryable,
		state.ApplyOperation.Stopped,
		state.ApplyOperation.Cancelled,
		state.ApplyOperation.Reverted,
	) {
		return op.State
	}
	if TasksRetrying(tasks) {
		return state.ApplyOperation.FailedRetryable
	}
	return op.State
}

// TasksRetrying reports whether any of tasks is riding out a retryable
// failure.
func TasksRetrying(tasks []*Task) bool {
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.FailedRetryable) {
			return true
		}
	}
	return false
}

// Lease returns the ownership token for this apply_operation.
func (op *ApplyOperation) Lease() OperationLease {
	if op == nil {
		return OperationLease{}
	}
	return OperationLease{
		ApplyID:     op.ApplyID,
		OperationID: op.ID,
		Owner:       op.LeaseOwner,
		Token:       op.LeaseToken,
	}
}

// ApplyOptions contains durable user and engine options for an apply.
// Stored as JSON in the database for flexibility across engine types.
type ApplyOptions struct {
	// ChangeEventApp is the managed app label forwarded to a remote worker for
	// change events. It is stored on the worker's apply and kept out of engine
	// options.
	ChangeEventApp string `json:"change_event_app,omitempty"`

	// OriginApplyIdentifier names the apply as the control plane that
	// dispatched it names it, so a resumed drive passes the engine the same
	// origin as the first (engine.ApplyRequest.OriginApplyIdentifier). It is
	// stored on the data plane's apply and kept out of engine options, and is
	// empty when this server admitted the apply itself.
	OriginApplyIdentifier string `json:"origin_apply_identifier,omitempty"`

	// MarkPendingDropCopies says the plane that admitted the apply records
	// each copy the apply moves into pending drops and expires it, so the
	// copy's quarantine log record is marked recorded: the drivers drop only
	// a marked copy, and an older release's cleaner leaves one alone. Unset,
	// the copy stays unmarked, since a marked copy that no plane expires would
	// stay in the quarantine forever. The admitting plane sets it from its own
	// configuration, and it reaches a data plane in the apply's options.
	// Absent means unset, so an older control plane, which never sends it,
	// leaves every copy unmarked.
	MarkPendingDropCopies bool `json:"mark_pending_drop_copies,omitempty"`

	// AllowUnsafe permits destructive changes (DROP TABLE, DROP COLUMN).
	AllowUnsafe bool `json:"allow_unsafe,omitempty"`

	// Branch is the name of an existing PlanetScale branch to reuse.
	// When set, the engine refreshes the branch schema from main instead
	// of creating a new branch. The engine reads it back from the stored
	// apply on every resume, through Map, to decide whether the deploy
	// request it creates deletes the branch: it must survive the round trip,
	// or a resumed drive deletes a branch the operator owns.
	Branch string `json:"branch,omitempty"`

	// DeferCutover pauses at cutover and waits for explicit trigger.
	DeferCutover bool `json:"defer_cutover,omitempty"`

	// DeferDeploy pauses before deploying the deploy request and waits for
	// explicit trigger (PlanetScale only). The user can review the deploy
	// request diff on PlanetScale before proceeding.
	DeferDeploy bool `json:"defer_deploy,omitempty"`

	// SkipRevert skips the revert window after completion (Vitess only).
	SkipRevert bool `json:"skip_revert,omitempty"`

	// Target is the opaque endpoint-discovery target forwarded to Tern.
	// Defaults to the apply database when empty.
	Target string `json:"target,omitempty"`

	// DirectExecution is the direct execution policy this apply was admitted
	// under, recorded at creation from the dispatching caller. It is durable
	// because the drive that acts on it can be a later one on another pod:
	// the caller's policy arrives once, with the dispatch, while routing a
	// refused statement is decided every time a drive reaches it. Nil means
	// the caller stated no policy and the executing server's own
	// configuration decides.
	DirectExecution *DirectExecutionPolicy `json:"direct_execution,omitempty"`

	// Rollback marks an apply that reverts a previously applied schema change
	// (executed from a rollback plan). It is durable so any terminal path can
	// distinguish a rollback from an ordinary apply: a completed rollback must
	// leave the required check action_required (the PR's change has been reverted
	// and must not merge as-is), not success.
	Rollback bool `json:"rollback,omitempty"`

	// PinnedRollback marks a rollback the PR rollback command pinned, which
	// storage verified against the lock when it created the apply. The
	// change gates never hold one, at creation or at a later start or
	// cutover. It is recorded at creation and never read from caller
	// options: the rollback option above is the caller's to set.
	PinnedRollback bool `json:"pinned_rollback,omitempty"`

	// FreezeOverride is the identifier of the approved freeze override request
	// that let this apply past a freeze at creation. It is recorded at
	// creation and never read from caller options.
	FreezeOverride string `json:"freeze_override,omitempty"`

	// NarrowedTo is the MemberID (deployment/target) of the one rollout member
	// a narrowed apply ran on. Empty for an apply of the whole rollout. It is
	// recorded at creation and never read from caller options, so a rollback
	// can tell an apply that changed one member from one that changed them all.
	NarrowedTo string `json:"narrowed_to,omitempty"`

	// NarrowedToShards names, in sorted order, the shards an apply narrowed to
	// some of its plan's shards ran on. Empty for an apply of every shard the
	// plan changes. It is recorded at creation from the plan and never read
	// from caller options, so the apply's success is never read as the whole
	// environment having the change.
	NarrowedToShards []string `json:"narrowed_to_shards,omitempty"`

	// OperationKeysLeadWithTarget marks an apply whose operations are each
	// keyed behind their own target (storage.TargetOperationKey): a data-plane
	// apply that the targets of one deployment share, one operation each. It is
	// recorded when the apply is created, from the dispatch that names its
	// rollout member target, and never read from caller options. Without it a
	// reader could not tell "orders/group_finalizer" apart as target orders'
	// deployment-scoped finalizer or namespace orders' finalizer until a sibling
	// target's operation had attached.
	OperationKeysLeadWithTarget bool `json:"operation_keys_lead_with_target,omitempty"`
}

// DirectExecutionPolicy is an apply's durable record of the direct execution
// policy its dispatch was admitted under. It mirrors the policy the caller
// sent rather than restating the rules: the engine reading it back off the
// metadata keys is what enforces them, including refusing an enabled policy
// that carries no size bound, or both.
type DirectExecutionPolicy struct {
	Enabled bool `json:"enabled"`
	// MaxTableRows is the optional bound on the table's row count. Zero
	// states no row bound.
	MaxTableRows int64 `json:"max_table_rows,omitempty"`
	// MaxTableBytes is the optional bound on the table's data plus index
	// footprint, in bytes. Zero states no byte bound.
	MaxTableBytes                 int64 `json:"max_table_bytes,omitempty"`
	LockAcquisitionTimeoutSeconds int64 `json:"lock_acquisition_timeout_seconds,omitempty"`
}

// EngineMetadata renders the policy into the engine metadata keys that carry
// it to the engine. A nil policy renders nothing: the apply recorded no
// policy and the executing server's own configuration decides. A disabled
// policy renders the enabled key as false, because an apply that recorded one
// stated its opt-out and a surface that cannot read that back would overlay
// its own grant onto it.
func (p *DirectExecutionPolicy) EngineMetadata() map[string]string {
	if p == nil {
		return nil
	}
	return engine.DirectExecutionMetadata(engine.DirectExecutionSettings{
		Enabled:                       p.Enabled,
		MaxTableRows:                  p.MaxTableRows,
		MaxTableBytes:                 p.MaxTableBytes,
		LockAcquisitionTimeoutSeconds: p.LockAcquisitionTimeoutSeconds,
	})
}

// ControlOperation identifies a user-requested control operation.
type ControlOperation string

const (
	// ControlOperationStart resumes a stopped apply.
	ControlOperationStart ControlOperation = "start"
	// ControlOperationStop stops an active apply.
	ControlOperationStop ControlOperation = "stop"
	// ControlOperationCancel terminates an active apply.
	ControlOperationCancel ControlOperation = "cancel"
	// ControlOperationCutover triggers deferred cutover.
	ControlOperationCutover ControlOperation = "cutover"
	// ControlOperationRevert undoes a completed PlanetScale schema change during
	// its revert window. Durable so a comment-driven revert survives the API
	// process dying before the engine call lands, and so the apply owner (which
	// for a remote apply is the data-plane operator, not the webhook pod) drives
	// it to completion.
	ControlOperationRevert ControlOperation = "revert"
	// ControlOperationSkipRevert closes the revert window, making a PlanetScale
	// schema change permanent. Durable so a comment-driven skip-revert survives
	// the API process dying before the engine call lands, and so the apply owner
	// (which for a remote apply is the data-plane operator, not the webhook pod)
	// drives it to completion.
	ControlOperationSkipRevert ControlOperation = "skip_revert"
	// ControlOperationRelease releases a rollout paused after a failure under
	// on_failure 'pause', letting the held later deployments proceed (like
	// 'continue'). It is a one-way latch and is deliberately distinct from
	// 'start': 'start' resumes stopped work and carries no claim-ordering
	// clause, so it cannot release a paused rollout.
	ControlOperationRelease ControlOperation = "release"
)

// controlOperations are the operations this release implements. It is the
// registry the operator surfaces are checked against: every operation here is
// a command on the PR comment, the CLI, and the HTTP API, and every one of
// them is refused without the apply ID it acts on (CO-11).
var controlOperations = []ControlOperation{
	ControlOperationStart, ControlOperationStop, ControlOperationCancel,
	ControlOperationCutover, ControlOperationRevert, ControlOperationSkipRevert,
	ControlOperationRelease,
}

// ControlOperations returns every operation this release implements.
func ControlOperations() []ControlOperation {
	return slices.Clone(controlOperations)
}

// Valid reports whether the operation is one SchemaBot recognizes. Control
// operations cross the control-plane / data-plane boundary as strings, so a
// value read off the wire is checked here before it reaches storage.
func (o ControlOperation) Valid() bool {
	return slices.Contains(controlOperations, o)
}

// Command returns the operation spelled as the command an operator types
// (skip-revert, not the stored skip_revert), for surfaces that name the command
// back to them.
func (o ControlOperation) Command() string {
	return strings.ReplaceAll(string(o), "_", "-")
}

// retiredControlOperations are operations a previous release recognized that
// this release removed. Durable rows and data-plane reports naming them can
// survive an upgrade; no driver services them anymore, so consumers skip them
// quietly and the terminal sweep settles their leftover pending rows. Remove
// an entry once no deployment still holds rows for it.
var retiredControlOperations = []ControlOperation{"volume"}

// Retired reports whether the operation was recognized by a previous release
// and removed since. A retired operation read from storage or off the wire is
// leftover pre-upgrade state, not a sign of a newer peer speaking an unknown
// operation.
func (o ControlOperation) Retired() bool {
	return slices.Contains(retiredControlOperations, o)
}

// RetiredControlOperations returns the retired operations, for the terminal
// sweep that settles their leftover pending rows.
func RetiredControlOperations() []ControlOperation {
	return slices.Clone(retiredControlOperations)
}

// mirroredControlRequestMetadataKey marks a control request row this plane never
// queued: the row exists only because another plane reported the operation
// rejected, as happens for an operation this plane only proxies, where the
// request lives entirely in the serving plane. Such a row has no local
// lifecycle to reset it,
// so it is the mirror's to clear when the operation later succeeds. Rows this
// plane queued itself carry no marker and are only ever cleared by their own
// request lifecycle.
const mirroredControlRequestMetadataKey = "mirrored_remote_rejection"

// MirroredControlRequestMetadata returns the metadata stamped on a control
// request row created solely to carry another plane's rejection.
func MirroredControlRequestMetadata() []byte {
	return []byte(`{"` + mirroredControlRequestMetadataKey + `":true}`)
}

// cutoverRequestOperationMetadataKey binds a cutover request to the one
// operation that is to take it. A cutover request is apply-level, so under an
// ordered cutover policy the binding is what keeps one operator command on the
// member it was accepted for, rather than letting
// it pass on to the next member once that one has finished.
const cutoverRequestOperationMetadataKey = "apply_operation_id"

// CutoverRequestMetadata returns the metadata that binds a cutover request to
// the operation that is to take it.
func CutoverRequestMetadata(applyOperationID int64) []byte {
	return []byte(`{"` + cutoverRequestOperationMetadataKey + `":` + strconv.FormatInt(applyOperationID, 10) + `}`)
}

// cutoverRequestOperationsMetadataKey binds a cutover request to every
// operation free to cut over when the operator issued it. One command then cuts
// over each of them, the way a deferred cutover releases every target that is
// held at once, and still cannot pass on to an operation that became free
// later.
const cutoverRequestOperationsMetadataKey = "apply_operation_ids"

// CutoverRequestSetMetadata returns the metadata that binds a cutover request
// to the operations in ids. A single operation is bound exactly as
// CutoverRequestMetadata binds it. A larger set also names its first operation
// under the single-operation key, so a server that reads only that key takes
// the request for that one operation rather than as an unbound request.
func CutoverRequestSetMetadata(ids []int64) ([]byte, error) {
	switch len(ids) {
	case 0:
		return nil, fmt.Errorf("a cutover request set needs at least one operation")
	case 1:
		return CutoverRequestMetadata(ids[0]), nil
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	if len(slices.Compact(slices.Clone(sorted))) != len(sorted) {
		return nil, fmt.Errorf("a cutover request set names an operation more than once: %v", ids)
	}
	payload := map[string]any{
		cutoverRequestOperationMetadataKey:  sorted[0],
		cutoverRequestOperationsMetadataKey: sorted,
	}
	metadata, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode cutover request set %v: %w", ids, err)
	}
	return metadata, nil
}

// cutoverRequestBinding is the decoded operation binding of a cutover request.
type cutoverRequestBinding struct {
	ApplyOperationID  int64   `json:"apply_operation_id"`
	ApplyOperationIDs []int64 `json:"apply_operation_ids"`
}

// controlCommandMetadataKey records the operator command a control request
// carries when it arrived from another plane, which sends the same command
// more than once. A request that carries one is recorded once per command:
// see ControlRequestStore.RequestPendingCommand.
const controlCommandMetadataKey = "command_id"

// WithControlCommandID returns metadata with commandID recorded as the
// operator command the request carries. An empty commandID leaves metadata as
// it is.
func WithControlCommandID(metadata []byte, commandID string) ([]byte, error) {
	if commandID == "" {
		return metadata, nil
	}
	payload := map[string]any{}
	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &payload); err != nil {
			return nil, fmt.Errorf("parse control request metadata to record command %s: %w", commandID, err)
		}
	}
	payload[controlCommandMetadataKey] = commandID
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode control request metadata with command %s: %w", commandID, err)
	}
	return encoded, nil
}

// stopSentAtMetadataKey records on an apply's stop request when the latest
// stop to reach it was sent. A start sent before then is refused, so a start
// that is delivered late never undoes a stop sent after it (CO-4).
const stopSentAtMetadataKey = "sent_at"

// WithStopSentAt returns stop request metadata with sentAt recorded as when
// its stop was sent, keeping a later time already recorded there, so the
// record only moves forward. changed is false when metadata already records
// sentAt or a later time, and metadata is then returned as it is.
func WithStopSentAt(metadata []byte, sentAt time.Time) (updated []byte, changed bool, err error) {
	payload := map[string]any{}
	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &payload); err != nil {
			return nil, false, fmt.Errorf("parse stop request metadata to record when the stop was sent: %w", err)
		}
	}
	recorded, found, err := stopSentAtFromPayload(payload)
	if err != nil {
		return nil, false, err
	}
	if found && !sentAt.After(recorded) {
		return metadata, false, nil
	}
	payload[stopSentAtMetadataKey] = sentAt.UTC().Format(time.RFC3339Nano)
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, false, fmt.Errorf("encode stop request metadata with when the stop was sent: %w", err)
	}
	return encoded, true, nil
}

// StopSentAt returns when the latest stop to reach this stop request was sent
// (WithStopSentAt). found is false when the request records no time, as a
// stop recorded by an older server does. Metadata that does not parse is an
// error, so a start is never let through on a record that could not be read.
func (r *ApplyControlRequest) StopSentAt() (sentAt time.Time, found bool, err error) {
	if r == nil || len(r.Metadata) == 0 {
		return time.Time{}, false, nil
	}
	payload := map[string]any{}
	if err := json.Unmarshal(r.Metadata, &payload); err != nil {
		return time.Time{}, false, fmt.Errorf("parse metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	sentAt, found, err = stopSentAtFromPayload(payload)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	return sentAt, found, nil
}

// stopSentAtFromPayload reads the stop's sent time from decoded metadata.
func stopSentAtFromPayload(payload map[string]any) (time.Time, bool, error) {
	raw, found := payload[stopSentAtMetadataKey]
	if !found {
		return time.Time{}, false, nil
	}
	text, ok := raw.(string)
	if !ok {
		return time.Time{}, false, fmt.Errorf("stop request %s is %T, not a timestamp", stopSentAtMetadataKey, raw)
	}
	sentAt, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse stop request %s %q: %w", stopSentAtMetadataKey, text, err)
	}
	return sentAt, true, nil
}

// NewControlCommandID names an operator command sent from another plane by
// where it was issued (origin) and its place in the commands issued there
// (sequence). Commands from one origin are ordered by sequence, so a data plane
// can tell a delayed send of an earlier command from a newer command.
func NewControlCommandID(origin, sequence int64) string {
	return fmt.Sprintf("%d.%d", origin, sequence)
}

// parseControlCommandID splits a NewControlCommandID id into its origin and
// sequence. ok is false for any other id, which is compared only for equality.
func parseControlCommandID(commandID string) (origin, sequence int64, ok bool) {
	originPart, sequencePart, found := strings.Cut(commandID, ".")
	if !found {
		return 0, 0, false
	}
	origin, err := strconv.ParseInt(originPart, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	sequence, err = strconv.ParseInt(sequencePart, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return origin, sequence, true
}

// SettledByControlCommand reports whether a send of the operator command
// commandID must leave r settled (ControlRequestStore.RequestPendingCommand):
// r is settled and carries that command, or carries a later command from the
// same origin (NewControlCommandID). A send of an earlier command arrives only
// as a delayed re-send, since its origin issued a newer one since, so it never
// retries work the newer command already settled.
func (r *ApplyControlRequest) SettledByControlCommand(commandID string) (bool, error) {
	if r == nil || commandID == "" || r.Status == ControlRequestPending {
		return false, nil
	}
	recorded, err := r.ControlCommandID()
	if err != nil {
		return false, err
	}
	if recorded == commandID {
		return true, nil
	}
	return supersedesControlCommand(recorded, commandID), nil
}

// PendingForControlCommand reports whether r is still pending for the
// operator command commandID: r is pending and carries that command, or a
// later command from the same origin. A send of commandID then finds its
// request already in effect, whatever the apply's state has become since.
func (r *ApplyControlRequest) PendingForControlCommand(commandID string) (bool, error) {
	if r == nil || commandID == "" || r.Status != ControlRequestPending {
		return false, nil
	}
	recorded, err := r.ControlCommandID()
	if err != nil {
		return false, err
	}
	if recorded == commandID {
		return true, nil
	}
	return supersedesControlCommand(recorded, commandID), nil
}

// JoinedByControlCommand reports whether a send of the operator command
// commandID that finds r pending must record commandID on r: r carries no
// command yet, or carries an earlier command from the same origin. Recording
// the latest command to reach a pending request is what lets every command it
// answered find the request settled once it settles (SettledByControlCommand),
// since a recorded command also answers each earlier one from its origin. A
// command with no order against the recorded one, such as one from another
// origin or one that does not parse as a NewControlCommandID id, leaves it in
// place and is not recorded: once the request settles, a re-send of that
// command re-arms it. A request answers only one such command, so a producer
// of unordered ids cannot rely on its joiners being recorded.
func (r *ApplyControlRequest) JoinedByControlCommand(commandID string) (bool, error) {
	if r == nil || r.Status != ControlRequestPending {
		return false, nil
	}
	return r.TakesControlCommand(commandID)
}

// TakesControlCommand is the rule JoinedByControlCommand applies, whatever r's
// status: r carries no command yet, or carries an earlier command from the
// same origin. A command that found r pending and reaches it only after it
// settled is recorded by this rule, so a re-send of that command finds r
// settled (SettledByControlCommand) rather than starting r's operation again.
func (r *ApplyControlRequest) TakesControlCommand(commandID string) (bool, error) {
	if r == nil || commandID == "" {
		return false, nil
	}
	recorded, err := r.ControlCommandID()
	if err != nil {
		return false, err
	}
	if recorded == "" {
		return true, nil
	}
	return supersedesControlCommand(commandID, recorded), nil
}

// CommandRecordOutcome is what ControlRequestStore.RecordCommandOnObserved did
// with the command it was asked to record.
type CommandRecordOutcome string

const (
	// CommandRecorded means the command is now the one the request carries.
	CommandRecorded CommandRecordOutcome = "recorded"
	// CommandKept means the request keeps the command it already carries,
	// because the given command is the same, an earlier one from the same
	// origin, one with no order against it, or none at all.
	CommandKept CommandRecordOutcome = "kept"
	// CommandRevisionMoved means the request was re-armed after the caller read
	// it. It is a later request and is left as it is.
	CommandRevisionMoved CommandRecordOutcome = "revision_moved"
	// CommandRequestMissing means the apply has no request for the operation.
	CommandRequestMissing CommandRecordOutcome = "request_missing"
)

// CommandRecord is the answer of ControlRequestStore.RecordCommandOnObserved.
// Request is the request as it stands after the call, in whatever status it
// has reached, and is nil when Outcome is CommandRequestMissing.
type CommandRecord struct {
	Outcome CommandRecordOutcome
	Request *ApplyControlRequest
}

// supersedesControlCommand reports whether the recorded command was issued
// after commandID by the same origin. Ids that do not both parse as
// NewControlCommandID ids, or come from different origins, have no order.
func supersedesControlCommand(recorded, commandID string) bool {
	recordedOrigin, recordedSequence, ok := parseControlCommandID(recorded)
	if !ok {
		return false
	}
	origin, sequence, ok := parseControlCommandID(commandID)
	if !ok {
		return false
	}
	return recordedOrigin == origin && recordedSequence > sequence
}

// ControlCommandID returns the operator command a control request carries
// (WithControlCommandID), or "" when it records none. Metadata that does not
// parse is an error, so a request is never taken for a command it may not
// carry.
func (r *ApplyControlRequest) ControlCommandID() (string, error) {
	if r == nil || len(r.Metadata) == 0 {
		return "", nil
	}
	var command struct {
		CommandID string `json:"command_id"`
	}
	if err := json.Unmarshal(r.Metadata, &command); err != nil {
		return "", fmt.Errorf("parse metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	return command.CommandID, nil
}

func (r *ApplyControlRequest) cutoverBinding() (cutoverRequestBinding, error) {
	var binding cutoverRequestBinding
	if r == nil || len(r.Metadata) == 0 {
		return binding, nil
	}
	if err := json.Unmarshal(r.Metadata, &binding); err != nil {
		return binding, fmt.Errorf("parse metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	return binding, nil
}

// CutoverOperationID returns the operation a cutover request is bound to, or 0
// when the request names none. A request bound to a set of operations names
// its first one here; CutoverOperationIDs returns the whole set. Metadata that
// does not parse is an error rather than an unbound request, so a drive never
// takes a request it cannot read.
func (r *ApplyControlRequest) CutoverOperationID() (int64, error) {
	binding, err := r.cutoverBinding()
	if err != nil {
		return 0, err
	}
	return binding.ApplyOperationID, nil
}

// CutoverOperationIDs returns every operation a cutover request is bound to,
// sorted: the set when it names one, the single bound operation otherwise, and
// nil when the request names none.
func (r *ApplyControlRequest) CutoverOperationIDs() ([]int64, error) {
	binding, err := r.cutoverBinding()
	if err != nil {
		return nil, err
	}
	if len(binding.ApplyOperationIDs) > 0 {
		ids := slices.Clone(binding.ApplyOperationIDs)
		slices.Sort(ids)
		return ids, nil
	}
	if binding.ApplyOperationID != 0 {
		return []int64{binding.ApplyOperationID}, nil
	}
	return nil, nil
}

// cutoverOutcomeUnknownSinceMetadataKey records when a cutover request's
// outcome became unknown: a send whose answer was lost may have started the
// cutover. Its value is an object keyed by the decimal apply_operation id the
// send was for, "0" for a request not bound to an operation, each holding the
// moment that operation's send first lost its answer. A request bound to a
// set of operations is sent once per member, so the stamps are kept apart:
// one member's lost answer says nothing about another member's first send. It
// lives on the request row, so it outlasts the drive that sent the request
// and is cleared when the row is re-armed for a new command.
const cutoverOutcomeUnknownSinceMetadataKey = "outcome_unknown_since"

// cutoverOutcomeUnknownStamps decodes the per-operation stamps under
// cutoverOutcomeUnknownSinceMetadataKey from the request's metadata, and
// returns the remaining metadata fields so a stamp can be written back
// without losing them.
func (r *ApplyControlRequest) cutoverOutcomeUnknownStamps() (map[string]json.RawMessage, map[string]time.Time, error) {
	fields := map[string]json.RawMessage{}
	stamps := map[string]time.Time{}
	if r == nil || len(r.Metadata) == 0 {
		return fields, stamps, nil
	}
	if err := json.Unmarshal(r.Metadata, &fields); err != nil {
		return nil, nil, fmt.Errorf("parse metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	raw, ok := fields[cutoverOutcomeUnknownSinceMetadataKey]
	if !ok {
		return fields, stamps, nil
	}
	if err := json.Unmarshal(raw, &stamps); err != nil {
		return nil, nil, fmt.Errorf("parse %s of %s control request %d: %w", cutoverOutcomeUnknownSinceMetadataKey, r.Operation, r.ID, err)
	}
	return fields, stamps, nil
}

// CutoverOutcomeUnknownSince returns when the request's send for operationID
// (0 for a request not bound to an operation) first lost its answer, or the
// zero time when no send for that operation has.
func (r *ApplyControlRequest) CutoverOutcomeUnknownSince(operationID int64) (time.Time, error) {
	_, stamps, err := r.cutoverOutcomeUnknownStamps()
	if err != nil {
		return time.Time{}, err
	}
	return stamps[strconv.FormatInt(operationID, 10)], nil
}

// WithCutoverOutcomeUnknownSince returns the request's metadata with since
// recorded as the moment its send for operationID (0 for a request not bound
// to an operation) lost its answer, keeping every other key and every other
// operation's stamp.
func (r *ApplyControlRequest) WithCutoverOutcomeUnknownSince(operationID int64, since time.Time) ([]byte, error) {
	fields, stamps, err := r.cutoverOutcomeUnknownStamps()
	if err != nil {
		return nil, err
	}
	stamps[strconv.FormatInt(operationID, 10)] = since.UTC()
	raw, err := json.Marshal(stamps)
	if err != nil {
		return nil, fmt.Errorf("encode %s of %s control request %d: %w", cutoverOutcomeUnknownSinceMetadataKey, r.Operation, r.ID, err)
	}
	fields[cutoverOutcomeUnknownSinceMetadataKey] = raw
	metadata, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("encode metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	return metadata, nil
}

// WithoutOutcomeUnknownSince returns the request's metadata without the stamp
// for operationID, keeping every other key and every other operation's stamp.
// A send that is answered ends the run of lost answers the stamp measured.
func (r *ApplyControlRequest) WithoutOutcomeUnknownSince(operationID int64) ([]byte, error) {
	fields, stamps, err := r.cutoverOutcomeUnknownStamps()
	if err != nil {
		return nil, err
	}
	delete(stamps, strconv.FormatInt(operationID, 10))
	if len(stamps) == 0 {
		delete(fields, cutoverOutcomeUnknownSinceMetadataKey)
	} else {
		raw, err := json.Marshal(stamps)
		if err != nil {
			return nil, fmt.Errorf("encode %s of %s control request %d: %w", cutoverOutcomeUnknownSinceMetadataKey, r.Operation, r.ID, err)
		}
		fields[cutoverOutcomeUnknownSinceMetadataKey] = raw
	}
	metadata, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("encode metadata of %s control request %d: %w", r.Operation, r.ID, err)
	}
	return metadata, nil
}

// ForwardingControlRequestCaller is the requester recorded for a control
// request that reached this plane over the data-plane RPC boundary. The control
// RPCs carry no operator identity, so this names the path the request arrived
// on rather than the person who issued it.
const ForwardingControlRequestCaller = "tern-grpc"

// EndedOperationStopCaller is the requester recorded for the stop SchemaBot
// itself requests on an apply that deferred its cutover when one of its
// operations ends before the cutover. No operator issued it, so it names
// SchemaBot.
const EndedOperationStopCaller = "schemabot"

// freezeStopCallerPrefix starts the requester recorded for the stop a freeze
// with running policy FreezeRunningStop issues on an admitted apply. The rest
// is the freeze's identifier.
const freezeStopCallerPrefix = "freeze:"

// FreezeStopCaller is the requester recorded for the stop that the freeze
// with this identifier issues. No operator issued it, so it names the freeze,
// and status can say which freeze stopped the apply.
func FreezeStopCaller(freezeID string) string {
	return freezeStopCallerPrefix + freezeID
}

// IsFreezeStopCaller reports whether requestedBy is in the form SchemaBot
// reserves for the stop a freeze issues.
func IsFreezeStopCaller(requestedBy string) bool {
	return strings.HasPrefix(requestedBy, freezeStopCallerPrefix)
}

// FreezeFromStopCaller returns the identifier of the freeze that issued a
// stop, when requestedBy is a FreezeStopCaller.
func FreezeFromStopCaller(requestedBy string) (string, bool) {
	freezeID, ok := strings.CutPrefix(requestedBy, freezeStopCallerPrefix)
	if !ok || freezeID == "" {
		return "", false
	}
	return freezeID, true
}

// ControlRequestNamesAnOperator reports whether a requester identifies the
// operator who issued the command. Only such a value is worth showing in the
// PR notice, whose whole purpose is telling an operator which of their commands
// did not take effect.
func ControlRequestNamesAnOperator(requestedBy string) bool {
	return requestedBy != "" && requestedBy != ForwardingControlRequestCaller && requestedBy != EndedOperationStopCaller &&
		!IsFreezeStopCaller(requestedBy)
}

// IsMirroredRemoteRejection reports whether this row exists only to carry
// another plane's rejection, so no local request lifecycle will ever clear it.
func (r *ApplyControlRequest) IsMirroredRemoteRejection() bool {
	if r == nil || len(r.Metadata) == 0 {
		return false
	}
	var payload map[string]any
	if err := json.Unmarshal(r.Metadata, &payload); err != nil {
		return false
	}
	marked, _ := payload[mirroredControlRequestMetadataKey].(bool)
	return marked
}

// ControlRequestStatus is the durable processing status for a control request.
type ControlRequestStatus string

const (
	// ControlRequestPending means an operator driver still needs to act.
	ControlRequestPending ControlRequestStatus = "pending"
	// ControlRequestCompleted means the requested operation has been accepted.
	ControlRequestCompleted ControlRequestStatus = "completed"
	// ControlRequestFailed means the requested operation reached a terminal error.
	ControlRequestFailed ControlRequestStatus = "failed"
)

// QueuedStartStop is what ControlRequestStore.StopQueuedStart found and did.
type QueuedStartStop string

const (
	// QueuedStartApplyNotStopped means a claim already took the apply out of
	// stopped. Nothing was written; the stop takes the path for a running apply.
	QueuedStartApplyNotStopped QueuedStartStop = "apply_not_stopped"
	// QueuedStartNone means the apply is stopped with no pending start, so
	// there is nothing to stop. Nothing was written.
	QueuedStartNone QueuedStartStop = "no_queued_start"
	// QueuedStartWithdrawn means the start was completed before any driver
	// acted on it and the stop was recorded completed: the apply stays stopped.
	QueuedStartWithdrawn QueuedStartStop = "withdrawn"
	// QueuedStartStopPending means the start was completed and the stop was
	// recorded pending for the drive that already claimed an operation.
	QueuedStartStopPending QueuedStartStop = "stop_pending"
)

// ApplyControlRequest records durable user control intent.
// Use this when an HTTP control operation can be accepted before the engine has
// actually performed the operation.
type ApplyControlRequest struct {
	ID           int64
	ApplyID      int64
	Operation    ControlOperation
	Status       ControlRequestStatus
	RequestedBy  string
	ErrorMessage string
	Metadata     []byte
	CompletedAt  *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
	// Revision counts how many times the row has been re-armed: 0 for the
	// command it was created with, advanced in the same write that re-arms it
	// for a new one. It tells two commands on one row apart even when both were
	// recorded within the same second, which the timestamps cannot.
	Revision int64
}

// ReleasesPausedRollout reports whether this request latches a rollout paused
// under on_failure 'pause' open, so the held later deployments may proceed.
// release is a one-way latch: a release request that is pending or completed
// releases the rollout; a failed release attempt does not latch, so the rollout
// stays paused (fail-closed). Any non-release operation never releases.
func (r *ApplyControlRequest) ReleasesPausedRollout() bool {
	return r != nil &&
		r.Operation == ControlOperationRelease &&
		(r.Status == ControlRequestPending || r.Status == ControlRequestCompleted)
}

// MarkPendingDropCopiesOption is the apply option that carries
// ApplyOptions.MarkPendingDropCopies from the control plane to a data plane.
const MarkPendingDropCopiesOption = "mark_pending_drop_copies"

// ApplyOptionsFromMap converts API/proto option strings into typed storage options.
func ApplyOptionsFromMap(options map[string]string) ApplyOptions {
	opts := ApplyOptions{
		AllowUnsafe:  options["allow_unsafe"] == "true",
		Branch:       options["branch"],
		DeferCutover: options["defer_cutover"] == "true",
		DeferDeploy:  options["defer_deploy"] == "true",
		SkipRevert:   options["skip_revert"] == "true",
		Target:       options["target"],
		Rollback:     options["rollback"] == "true",
		// Only the plane that admitted the apply decides this; the control
		// plane overwrites whatever a caller's options said before it stores
		// the apply, so here the key only carries that decision to a data
		// plane.
		MarkPendingDropCopies: options[MarkPendingDropCopiesOption] == "true",
	}
	opts.DirectExecution = directExecutionPolicyFromMap(options)
	return opts
}

// directExecutionPolicyFromMap reads the direct execution policy back out of
// an options map. A map carrying none of the keys states no policy, which is
// distinct from one that states the policy disabled: the first defers to the
// executing server's configuration, the second overrides it.
//
// A malformed number does not fail here; it reads as a value the engine
// refuses, so a garbled bound blocks the statement instead of changing the
// policy — the one direction this is allowed to fail in. Both size bounds are
// optional, so zero would mean "no such bound" and silently drop it; a bound
// that is present but not a positive integer reads as -1 instead, which
// renders back onto the metadata and the engine refuses.
func directExecutionPolicyFromMap(options map[string]string) *DirectExecutionPolicy {
	raw, ok := options[engine.MetadataDirectExecution]
	if !ok {
		return nil
	}
	lockWait, _ := strconv.ParseInt(options[engine.MetadataDirectExecutionLockAcquisitionTimeoutSeconds], 10, 64)
	return &DirectExecutionPolicy{
		Enabled:                       raw == "true",
		MaxTableRows:                  storedSizeBound(options, engine.MetadataDirectExecutionMaxTableRows),
		MaxTableBytes:                 storedSizeBound(options, engine.MetadataDirectExecutionMaxTableBytes),
		LockAcquisitionTimeoutSeconds: lockWait,
	}
}

// storedSizeBound reads an optional size bound back out of an options map:
// zero when absent, -1 when present but not a positive integer.
func storedSizeBound(options map[string]string, key string) int64 {
	raw, ok := options[key]
	if !ok {
		return 0
	}
	bound, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || bound <= 0 {
		return -1
	}
	return bound
}

// GroupsEngineExecution reports whether an apply against databaseType hands the
// engine every ALTER at once rather than driving one table at a time, given
// whether its cutover is deferred.
//
// Two things depend on the answer and must agree. The drive uses it to pick how
// it executes, and an engine predicting what an apply will do to unfinished
// work already on the target uses it to know which stored progress that apply
// could continue — progress is kept per batch, so the two shapes look in
// different places. A prediction made for the shape the apply does not use
// reports work as lost that would in fact be resumed.
//
// Grouping is opted into: Vitess groups because a deploy request covers the
// whole change, and MySQL groups only when the caller asked to defer cutover so
// every table can swap together. Everything else runs a table at a time.
//
// deferCutover must be the decision the drive will act on, not merely the
// option the operator typed: a drive can defer cutover on its own (an
// operation parked at a cutover barrier, see effectiveCopyDriveOptions in
// pkg/tern), and a caller predicting for such an apply has to pass that
// effective decision or its prediction describes the wrong shape.
func GroupsEngineExecution(databaseType string, deferCutover bool) bool {
	if databaseType == DatabaseTypeVitess {
		return true
	}
	return databaseType == DatabaseTypeMySQL && deferCutover
}

// Map converts typed storage options back into API/proto option strings.
func (opts ApplyOptions) Map() map[string]string {
	options := make(map[string]string)
	if opts.AllowUnsafe {
		options["allow_unsafe"] = "true"
	}
	if opts.Branch != "" {
		options["branch"] = opts.Branch
	}
	if opts.DeferCutover {
		options["defer_cutover"] = "true"
	}
	if opts.DeferDeploy {
		options["defer_deploy"] = "true"
	}
	if opts.SkipRevert {
		options["skip_revert"] = "true"
	}
	if opts.Target != "" {
		options["target"] = opts.Target
	}
	if opts.Rollback {
		options["rollback"] = "true"
	}
	if opts.MarkPendingDropCopies {
		options[MarkPendingDropCopiesOption] = "true"
	}
	if policy := opts.DirectExecution; policy != nil {
		// A disabled policy still states itself, so the drive can tell "the
		// caller turned direct execution off for this apply" from "the caller
		// said nothing"; the engine reads the same absent-or-false as blocked
		// either way.
		options[engine.MetadataDirectExecution] = strconv.FormatBool(policy.Enabled)
		maps.Copy(options, policy.EngineMetadata())
	}
	return options
}

// ParseProgressMetadata decodes the operation's persisted progress display
// metadata. An operation that has never persisted metadata, or whose stored
// value is a JSON null, yields an empty non-nil map so callers can overlay
// into it directly; malformed JSON is an error, because a row that cannot be
// decoded is worth a log line rather than a silently empty progress view.
func (op *ApplyOperation) ParseProgressMetadata() (map[string]string, error) {
	metadata := make(map[string]string)
	if op.ProgressMetadata == "" {
		return metadata, nil
	}
	if err := json.Unmarshal([]byte(op.ProgressMetadata), &metadata); err != nil {
		return nil, fmt.Errorf("decode apply operation progress metadata: %w", err)
	}
	if metadata == nil {
		metadata = make(map[string]string)
	}
	return metadata, nil
}

// Narrowed reports whether the apply ran on part of its environment: one
// rollout member of several, or some shards of its one target. Either way its
// success says nothing about the rest, so it never passes a check.
func (o ApplyOptions) Narrowed() bool {
	return o.NarrowedTo != "" || len(o.NarrowedToShards) > 0
}

// NormalizeShardNarrowing returns the shard names a plan or apply is narrowed
// to in the form both record them: sorted, without repeats, and nil for a
// narrowing to no shards, which is no narrowing at all.
func NormalizeShardNarrowing(shards []string) []string {
	if len(shards) == 0 {
		return nil
	}
	normalized := slices.Clone(shards)
	sort.Strings(normalized)
	return slices.Compact(normalized)
}

// ShardsOutsideChanges reports how a shard narrowing falls outside the shards
// a plan changes: the named shards the plan does not change, and whether the
// narrowing names every shard the plan does change, which leaves none for
// later. A shard changes when it carries changes of its own.
func ShardsOutsideChanges(shards []ShardPlan, narrowing []string) (unchanged []string, namesEvery bool) {
	changing := make(map[string]bool)
	for _, shard := range shards {
		if len(shard.Changes) > 0 {
			changing[shard.Shard] = true
		}
	}
	named := NormalizeShardNarrowing(narrowing)
	for _, name := range named {
		if !changing[name] {
			unchanged = append(unchanged, name)
		}
	}
	return unchanged, len(named) > 0 && len(named)-len(unchanged) == len(changing)
}

// ParseApplyOptions parses the JSON options into ApplyOptions.
// Returns empty options if parsing fails or options is nil/empty.
func ParseApplyOptions(data []byte) ApplyOptions {
	if len(data) == 0 {
		return ApplyOptions{}
	}
	var opts ApplyOptions
	if err := json.Unmarshal(data, &opts); err != nil {
		return ApplyOptions{}
	}
	return opts
}

// MarshalApplyOptions serializes ApplyOptions to JSON.
func MarshalApplyOptions(opts ApplyOptions) []byte {
	data, err := json.Marshal(opts)
	if err != nil {
		return []byte("{}")
	}
	return data
}

// GetOptions returns parsed options for the Apply.
func (a *Apply) GetOptions() ApplyOptions {
	return ParseApplyOptions(a.Options)
}

// SetOptions sets the options on the Apply.
func (a *Apply) SetOptions(opts ApplyOptions) {
	a.Options = MarshalApplyOptions(opts)
}

// Task represents a schema change task (individual DDL within an apply).
// For multi-table changes, one apply contains multiple tasks.
type Task struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// TaskIdentifier is the external identifier for API (e.g., "task_abc123").
	TaskIdentifier string

	// ApplyID points to applies.id.
	ApplyID int64

	// ApplyOperationID points to apply_operations.id when the task is
	// owned by a specific per-deployment operation row. Nullable for
	// backwards compatibility with rows written before the apply-create
	// path started populating this column; once the operator claim loop
	// owns task creation in the multi-deployment world, every new task
	// carries a value.
	ApplyOperationID *int64

	// PlanID points to plans.id.
	PlanID int64

	// Database is the target database name.
	Database string

	// DatabaseType is one of the DatabaseType* constants.
	DatabaseType string

	// Engine is the schema change engine: "spirit", "planetscale", etc.
	Engine string

	// Repository is the GitHub repository (owner/repo format).
	// Denormalized from Apply for query convenience.
	Repository string

	// PullRequest is the PR number.
	// Denormalized from Apply for query convenience.
	PullRequest int

	// Environment is "staging" or "production".
	Environment string

	// State is the current execution state.
	State string

	// ErrorMessage contains error details if state is failed.
	ErrorMessage string

	// Options contains engine-specific options as JSON.
	Options []byte

	// Attempt tracks how many times this task has been retried by operator recovery.
	Attempt int

	// Namespace is the schema name (MySQL) or keyspace (Vitess) this table belongs to.
	Namespace string

	// TableName is the table being modified (empty for multi-table atomic).
	TableName string

	// Shard is the shard this task tracks for sharded engines (e.g. "-80",
	// "80-"). Empty for unsharded engines (MySQL), which have a single shard.
	// A task is the per-(table, shard) execution record; the per-table headline
	// is aggregated across a table's shard rows at read time, never stored.
	Shard string

	// DDL is the full DDL statement.
	DDL string

	// DDLAction is "alter", "create", or "drop".
	DDLAction string

	// PlanChangeOrdinal is the 1-based position, among the plan's changes to
	// this task's namespace and table, of the change the task runs. It tells
	// apart changes that carry the same statement, whose engine metadata can
	// differ. 0 means unknown, as on a task written by an older binary; the
	// drive then matches the task to its change by statement.
	PlanChangeOrdinal int

	// Progress tracking (for copy-based schema changes)
	RowsCopied      int64 // Rows copied so far
	RowsTotal       int64 // Total rows to copy
	ProgressPercent int   // 0-100
	ETASeconds      int   // Estimated seconds remaining
	// EstimatedBytes is the planner's approximate on-disk footprint of the
	// table (data plus indexes), copied from the plan change this task was
	// created from so progress can show the table's scale beside its row
	// counts. Display only and written once: progress updates never change
	// it. Nil when the plan had no estimate, and for per-shard rows, since a
	// plan's estimate covers the whole table.
	EstimatedBytes *int64
	// EstimatedRows is the planner's approximate row count for the table,
	// copied from the plan change like EstimatedBytes and under the same
	// rules, so a task that has not started copying can still show how much
	// it will copy. The engine's RowsTotal replaces it once the copy reports.
	EstimatedRows *int64
	// Checksum phase progress: rows verified so far and total to verify.
	// Non-zero only while the task is checksumming (verifying copied data).
	ChecksumRowsChecked int64
	ChecksumRowsTotal   int64
	// Throttled reports that the engine's throttler is pausing this table's
	// active phase (row copy or checksum verification), so stalled row counts read
	// as a deliberate pause rather than a hang. Cleared when the pause lifts.
	Throttled bool
	// ThrottleReason names the signal pausing the work, for display (e.g.
	// "replica-lag 5s >= 2s"). Empty when Throttled is false.
	ThrottleReason string
	// ExecutionMode is the admitting deployment's execution verdict, copied
	// from the plan change that deployment judged when this task was created.
	ExecutionMode string
	// ModeReason is the admitting deployment's reason for ExecutionMode.
	ModeReason      string
	CutoverAttempts int // Number of cutover attempts for this shard
	// ConstraintsRemoved marks a completed task whose constraints a release
	// removed after the apply failed or was cancelled: the statement ran, but
	// what it added to the table is gone. The task stays completed, since its
	// state records what the statement did; this records what became of it.
	ConstraintsRemoved bool
	// MovedCopies lists the tables the task's statement moved into the
	// target's pending drops quarantine instead of dropping, as the engine
	// reported them. A write never clears them: a write with none keeps the
	// copies already recorded, since a copy that landed stays in pending drops
	// whatever happens to the task afterwards.
	MovedCopies []engine.MovedCopy

	// Execution flags
	IsInstant         bool   // True if INSTANT DDL (no copy needed)
	EngineMigrationID string // Engine-specific migration ID

	// Timestamps
	CreatedAt   time.Time
	UpdatedAt   time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time
}

// EngineBlocked reports whether the admitting deployment marked this task's
// statement blocked by the engine.
func (t Task) EngineBlocked() bool {
	return strings.EqualFold(t.ExecutionMode, "blocked")
}

// TaskFilter specifies criteria for listing tasks.
type TaskFilter struct {
	Repository       string    // Filter by repository (optional)
	PullRequest      int       // Filter by PR number, requires Repository (optional)
	IncludeCompleted bool      // Include terminal states (default: active only)
	Since            time.Time // Only tasks started after this time (optional)
}

// SummaryRotatedPast is the SummarizedState of a summary marker a resume
// rotation rotated past after the apply had already reached its next terminal
// state, so the summary it records describes no state the apply is in. The
// marker stays active, so the next resume still rotates on it, but it names no
// terminal state: the publish of the state the apply reached reclaims it, and
// summary reconciliation posts that summary when the publish already lost its
// claim to the marker.
const SummaryRotatedPast = "rotated_past"

// ResumeSummarySettlement is what a resume rotation's write did to the summary
// marker it rotated for.
type ResumeSummarySettlement int

const (
	// ResumeSummaryLeftInPlace means the marker no longer records the summary
	// the rotation rotated for: it was already consumed, or a later terminal
	// publish has claimed or posted it. The write left it alone.
	ResumeSummaryLeftInPlace ResumeSummarySettlement = iota
	// ResumeSummaryConsumed means the apply was still active, so the write
	// superseded the marker and the apply's next terminal publish claims a
	// fresh summary.
	ResumeSummaryConsumed
	// ResumeSummaryRotatedPast means the apply had already reached its next
	// terminal state, so the write marked the marker SummaryRotatedPast: it
	// stays active for the next resume and no longer blocks that state's
	// summary.
	ResumeSummaryRotatedPast
)

// ApplyComment tracks a GitHub PR comment associated with an apply.
type ApplyComment struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// ApplyID points to applies.id.
	ApplyID int64

	// CommentState is the comment lifecycle state: "progress", "cutover", "summary".
	CommentState string

	// GitHubCommentID is the GitHub comment ID for editing.
	GitHubCommentID int64

	// PostedPhase records the control-operation phase the apply was in when a
	// progress comment was posted (e.g. reverting, skipping revert, the
	// post-cutover revert window) — empty when the apply was in no such phase.
	// An apply in a control phase whose tracked progress comment records a
	// different phase predates that phase, so the observer rotates in a fresh
	// comment to track it. Nil (a comment state where the phase is not
	// meaningful, or a row predating phase tracking) is treated the same as
	// empty: the comment still predates whatever phase the apply is in now.
	PostedPhase *string

	// PostedCutoverOperationID records which rollout member's cutover a
	// progress comment posted at or past a deferred cutover tracks: the
	// operation the apply's cutover request was bound to at post time. A
	// cutover request is apply-level and is re-bound to each member in turn,
	// so the phase alone cannot tell one member's cutover from the next; a
	// request bound to a different member than the tracked comment records is
	// a cutover the comment does not track yet. Nil when the comment tracks no
	// member's cutover, including an apply whose cutover request names none.
	PostedCutoverOperationID *int64

	// PendingFreezeCommentID is the owed-freeze marker an earlier release
	// wrote: the GitHub comment ID of a superseded progress comment whose
	// frozen rendering had not landed. That release did not store the frozen
	// body, so finishing its marker reads the comment from GitHub to tell
	// whether the freeze already landed. The current release never sets it;
	// it records owed freezes in FreezeCommentID instead. The column is being
	// retired; docs/storage-schema.md ("Retiring a column") has its plan.
	PendingFreezeCommentID *int64

	// FreezeCommentID records the GitHub comment ID of a progress comment
	// this row's comment superseded whose frozen rendering has not yet landed
	// on GitHub. It is written in the same upsert that tracks the successor,
	// so a failed freeze edit (or a pod dying before it) leaves a durable
	// marker any later observer can reconcile; it is cleared, together with
	// FrozenBody, once the freeze lands. Nil means no freeze is owed. It is a
	// separate column from PendingFreezeCommentID so a release that predates
	// stored frozen bodies never acts on a freeze this release owes.
	FreezeCommentID *int64

	// FrozenBody is the frozen rendering owed to FreezeCommentID, stored
	// before the GitHub edit is attempted. A retry sends this body again
	// instead of reading the comment back, so retrying is idempotent whether
	// or not an earlier edit landed. Nil means the body has not been rendered
	// yet, which also means no edit for this freeze has been attempted.
	FrozenBody *string

	// EditCount tracks how many times this comment was edited.
	EditCount int

	// LastEditedAt is when the comment was last edited via the GitHub API.
	LastEditedAt *time.Time

	// SupersededAt is set when this comment has been retired by a newer one
	// (e.g. a stopped-summary marker consumed when the apply resumes). The row and
	// the GitHub comment are kept; SchemaBot just no longer treats it as the active
	// comment for its state. Nil means active.
	SupersededAt *time.Time

	// SummarizedState is, on the summary marker, the terminal apply state its
	// posted summary describes. A stopped apply can be started and reach
	// another terminal state, and the marker of the stop's summary can still
	// be active when it does, so the state is what tells the summary the
	// current terminal state is owed from one already posted for it.
	// SummaryRotatedPast when a resume rotated past the summary after the
	// apply had already reached its next terminal state. Nil on other comment
	// states, on a claim sentinel, and on a marker recorded before the state
	// was tracked.
	SummarizedState *string

	// CreatedAt is when the comment was first posted.
	CreatedAt time.Time

	// UpdatedAt is when the comment was last edited.
	UpdatedAt time.Time
}

// PlanComment tracks a plan comment posted on a PR so a newer plan comment for
// the same database can retire it on GitHub. Rows are written only when a
// comment is actually posted — a plan whose comment was suppressed leaves no
// row. Retirement takes one of two forms: a comment an apply acted on is
// minimized (collapsed in the PR timeline but still expandable as the
// record of what was planned for that apply), while a comment no apply ever
// acted on is deleted from the timeline entirely. The row itself is never
// deleted, so the identifiers of a deleted comment remain available for
// triage.
type PlanComment struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// Repository is the "owner/name" repository the comment was posted on.
	Repository string

	// PullRequest is the PR number the comment was posted on.
	PullRequest int

	// DatabaseName and DatabaseType identify the database the plan comment
	// describes. Together with Repository and PullRequest they form the slot a
	// newer plan comment supersedes.
	DatabaseName string
	DatabaseType string

	// EnvironmentScope names the environments the comment covers, sorted and
	// comma-joined (e.g. "production,staging" for a multi-environment comment,
	// "staging" for a single-environment one).
	EnvironmentScope string

	// HeadSHA is the PR head commit the plan was computed against.
	HeadSHA string

	// GitHubCommentID is the REST comment ID, kept for triage and reconciliation.
	GitHubCommentID int64

	// GitHubNodeID is the GraphQL node ID required by the minimizeComment
	// mutation.
	GitHubNodeID string

	// UpToDate records that the comment showed nothing to act on: no changes,
	// rollout work, errors, drift, or base-schema notice. A later plan that
	// flips between nothing to act on and something to act on replaces the
	// comment even when the schema inputs did not change. The bit does not compare the DDL itself:
	// two plans that both have work count as the same outcome. False is the
	// safe default: a comment not known to be up to date is replaced by an
	// up-to-date plan.
	UpToDate bool

	// BaseSchemaNotice records that the comment warned the base branch has
	// newer changes to the schema, or that it could not check. The base branch
	// moves without a push to the PR, so a later plan whose notice differs
	// replaces the comment even when the schema inputs did not change. False
	// is the right default for a comment recorded without it: such a comment
	// showed no notice.
	BaseSchemaNotice bool

	// PostingAt is the newest PostingAt of the plans the comment renders, as
	// stamped before it posted. Those stamps are written one at a time per
	// scope, so PostingAt orders the comments of one scope as they began
	// posting, which their row IDs do not: a row is inserted when its GitHub
	// request returns, and two requests can return in either order. Nil on a
	// row an older SchemaBot recorded, or for a comment that renders no stored
	// plan; such rows are ordered by ID.
	PostingAt *time.Time

	// MinimizedAt is set only after the GitHub minimize call succeeded. Nil
	// means the comment was not minimized — including after a failed
	// minimize, so the next supersede retries it.
	MinimizedAt *time.Time

	// DeletedAt is set only after the GitHub delete call succeeded (or
	// confirmed the comment already gone). Nil means the comment was not
	// deleted — including after a failed delete, so the next supersede
	// retries it. A row with both MinimizedAt and DeletedAt nil is still
	// fully visible on the PR.
	DeletedAt *time.Time

	// CreatedAt is when the comment's row was recorded, just after GitHub
	// published the comment, so the comment can have been on the PR a little
	// earlier.
	CreatedAt time.Time

	// UpdatedAt is when this record last changed.
	UpdatedAt time.Time
}

// ApplyLogLevel constants for log entry severity.
const (
	LogLevelDebug = "debug"
	LogLevelInfo  = "info"
	LogLevelWarn  = "warn"
	LogLevelError = "error"
)

// ApplyLogEventType constants for categorizing log entries.
const (
	LogEventStateTransition     = "state_transition"
	LogEventTaskUpdate          = "task_update"
	LogEventStopRequested       = "stop_requested"
	LogEventCancelRequested     = "cancel_requested"
	LogEventStartRequested      = "start_requested"
	LogEventReleaseRequested    = "release_requested"
	LogEventDeployTriggered     = "deploy_triggered"
	LogEventCutoverTriggered    = "cutover_triggered"
	LogEventSkipRevertTriggered = "skip_revert_triggered"
	LogEventRevertTriggered     = "revert_triggered"
	LogEventError               = "error"
	LogEventInfo                = "info"
	LogEventProgress            = "progress"
)

// ApplyLogSource constants for identifying the origin of log entries.
const (
	LogSourceSchemaBot = "schemabot" // Logs from SchemaBot orchestration
	LogSourceSpirit    = "spirit"    // Logs from Spirit engine
)

// ApplyLog represents a single log entry for an apply.
// Logs capture state transitions, events, and debugging info.
type ApplyLog struct {
	// ID is the unique identifier (BIGINT AUTO_INCREMENT).
	ID int64

	// ApplyID points to applies.id.
	ApplyID int64

	// TaskID points to tasks.id (optional, for task-specific events).
	TaskID *int64

	// ApplyOperationID points to apply_operations.id: the operation whose
	// drive wrote the entry. Append fills it from the operation lease on the
	// context when the caller leaves it unset, so every entry an
	// operation-scoped drive writes is attributed to its operation, including
	// the ones no single task owns. Nil for an entry about the whole apply.
	ApplyOperationID *int64

	// ApplyWide marks an entry about the whole apply that an operation's drive
	// writes under its own lease, such as the parent state it projects from
	// every operation. Append leaves ApplyOperationID nil for it, so a read
	// scoped to any one target still shows it. It is not stored: an entry
	// with no operation and no task is how storage records an apply-wide one.
	ApplyWide bool

	// Level is the log level: "debug", "info", "warn", "error".
	Level string

	// EventType categorizes the log entry.
	// Examples: "state_transition", "task_update", "stop_requested".
	EventType string

	// Source identifies where the log came from: "schemabot" or "spirit".
	Source string

	// Message is the human-readable log message.
	Message string

	// OldState and NewState for state transitions (optional).
	OldState string
	NewState string

	// Metadata contains additional structured data as JSON.
	Metadata []byte

	// CreatedAt is when the log entry was created.
	CreatedAt time.Time
}

// LogOperationsOnTarget returns the ApplyLogFilter.OperationIDs of a log read
// scoped to target: the IDs of the apply's operations that run on it, or nil
// when none does. The IDs stay explicit even when every operation the caller
// listed runs on target, since another target's operation can join the apply
// between that listing and the log read.
func LogOperationsOnTarget(ops []*ApplyOperation, target string) []int64 {
	var operationIDs []int64
	for _, op := range OperationsOnTarget(ops, target) {
		operationIDs = append(operationIDs, op.ID)
	}
	return operationIDs
}

// DistinctOperationTargets lists the distinct targets of ops in sorted order.
// An operation that names no target adds none.
func DistinctOperationTargets(ops []*ApplyOperation) []string {
	seen := make(map[string]bool, len(ops))
	var targets []string
	for _, op := range ops {
		if op.Target != "" && !seen[op.Target] {
			seen[op.Target] = true
			targets = append(targets, op.Target)
		}
	}
	slices.Sort(targets)
	return targets
}

// OperationsOnTarget keeps the operations of ops that run on target.
func OperationsOnTarget(ops []*ApplyOperation, target string) []*ApplyOperation {
	var onTarget []*ApplyOperation
	for _, op := range ops {
		if op.Target == target {
			onTarget = append(onTarget, op)
		}
	}
	return onTarget
}

// OperationShard returns the shard a sharded work operation runs on: the shard
// of its ShardOperationKey, on its own or behind the operation's target, as
// state.ShardWorkKey reads it. An operation that covers no single shard (a
// whole-target key, a rollout step, a group finalizer) reports false. No
// component can contain the delimiter, so the component count tells the key
// shapes apart, with one exception: a group finalizer behind its target
// ("shop-002/main/group_finalizer") has as many components as a shard key on
// its own, so the operation's kind rules it out.
func OperationShard(kind, key, target string) (string, bool) {
	if kind == ApplyOperationKindGroupFinalizer {
		return "", false
	}
	// A key whose namespace happens to equal the target ("main/-80/orders" on
	// target "main") is a shard key on its own, so the target prefix is
	// stripped only when what remains is a whole shard key.
	if target != "" {
		if rest, ok := strings.CutPrefix(key, target+OperationKeyDelimiter); ok {
			if _, shard, _, ok := state.ShardWorkKey(rest); ok {
				return shard, true
			}
		}
	}
	_, shard, _, ok := state.ShardWorkKey(key)
	return shard, ok
}

// LogOperationsOnShard returns the ApplyLogFilter.OperationIDs of a log read
// scoped to shard: the IDs of the operations whose work runs on it, or nil when
// none does. A read that also names a target narrows ops to it first, since a
// shard name such as "-80" repeats across targets.
func LogOperationsOnShard(ops []*ApplyOperation, shard string) []int64 {
	var operationIDs []int64
	for _, op := range ops {
		if opShard, ok := OperationShard(op.OperationKind, op.OperationKey, op.Target); ok && opShard == shard {
			operationIDs = append(operationIDs, op.ID)
		}
	}
	return operationIDs
}

// DistinctOperationShards lists the distinct shards ops' keys scope them to, in
// sorted order. An operation that covers no single shard adds none.
func DistinctOperationShards(ops []*ApplyOperation) []string {
	seen := make(map[string]bool, len(ops))
	var shards []string
	for _, op := range ops {
		if shard, ok := OperationShard(op.OperationKind, op.OperationKey, op.Target); ok && !seen[shard] {
			seen[shard] = true
			shards = append(shards, shard)
		}
	}
	slices.Sort(shards)
	return shards
}

// ApplyLogFilter specifies criteria for listing apply logs.
type ApplyLogFilter struct {
	ApplyID   int64  // Required: filter by apply
	TaskID    *int64 // Optional: filter by task
	Level     string // Optional: filter by level
	EventType string // Optional: filter by event type
	Limit     int    // Optional: limit results (default 100)

	// OperationIDs, when non-empty, keeps the entries attributed to one of
	// these operations, written by the operation's drive or about one of its
	// tasks, plus the entries about the whole apply, which name no operation
	// and no task. Entries attributed to any other operation are left out.
	OperationIDs []int64
}

// EngineResumeState stores opaque resume data owned by the engine package.
type EngineResumeState struct {
	ApplyOperationID int64
	MigrationContext string
	Metadata         string
}

// Durable code-host providers, shared by every table that attributes a row
// to the code host it came from (webhook events, merge gate requests).
const (
	ProviderGitHub = "github"
)

// Durable webhook event states. Two states are terminal failures with
// different recovery semantics:
//
//   - WebhookEventFailed: the delivery exhausted its retry budget (or a
//     reconciler sweep terminalized a wedged row), but a later attempt could
//     still succeed — the cause was transient or unproven. GitHub Redeliver
//     reopens it. A synthesized row (SynthesizedWebhookDeliveryIDPrefix) has
//     no Redeliver lever, so the reconciler re-synthesizes its head at once,
//     which reopens it and counts the reopen in Reopens, until the driver
//     dead-letters a recovery that has been reopened too often;
//     an organic row stops covering its head after
//     WebhookEventFailedCoverageCoolOff, so the reconciler re-plans it even
//     when nobody redelivers it.
//   - WebhookEventFailedPermanent: the driver proved the delivery can never
//     succeed for its head (a deterministic failure such as GitHub's per-PR
//     file-listing cap), so it is dead-lettered. It counts as head coverage in
//     HasEventForHead regardless of GUID form, which keeps the reconciler from
//     resurrecting it; only an explicit GitHub Redeliver reopens it.
const (
	WebhookEventPending         = "pending"
	WebhookEventProcessing      = "processing"
	WebhookEventCompleted       = "completed"
	WebhookEventFailedRetryable = "failed_retryable"
	WebhookEventFailed          = "failed"
	WebhookEventFailedPermanent = "failed_permanent"

	// WebhookEventSuperseded is the terminal state for an auto-plan delivery
	// whose work was never performed: discarded at claim time because a newer
	// covering delivery exists for the same pull request (see
	// WebhookEventStore.SupersedeIfCovered), or found during processing to
	// carry a head the pull request had already moved past (see
	// WebhookEventStore.MarkSuperseded). The delivery for the newer head plans
	// it instead.
	WebhookEventSuperseded = "superseded"
)

// SynthesizedWebhookDeliveryIDPrefix marks delivery GUIDs minted by the
// webhook reconciler for synthesized recovery rows, distinguishing them from
// organic GitHub delivery GUIDs. The distinction is behavioral, not
// cosmetic: a terminally failed organic row has a GitHub Redeliver lever, so
// it covers its head for WebhookEventFailedCoverageCoolOff, while a terminally
// failed synthesized row has no such lever and covers nothing — the inbox
// coverage query (HasEventForHead) keys its failed-row exclusion off this
// prefix.
const SynthesizedWebhookDeliveryIDPrefix = "recon:"

// WebhookEventFailedCoverageCoolOff is how long a failed organic auto-plan
// delivery keeps covering its head after it failed. Within the window an
// operator can still use GitHub Redeliver, and the reconciler leaves the head
// alone. Once the window passes, HasEventForHead stops counting the row, so
// the reconciler (or a check_suite recovery) enqueues a synthesized recovery
// delivery and the PR is planned without anyone having to notice the failure.
// The failure was transient or unproven, so a later attempt can succeed; a
// failure the driver proved deterministic is dead-lettered as
// WebhookEventFailedPermanent instead and covers its head for good.
//
// The window is the earliest a recovery can start, not when it starts. The
// reconciler acts on the first scan that reaches the head after the window,
// so the wait is the window plus up to one reconcile interval, and longer
// for a head deep in a busy repository's open PR listing, which a scan
// reaches once per cycle rather than once per pass.
//
// Documented in docs/webhook-recovery.md (What the scan looks at); update it in the same change.
const WebhookEventFailedCoverageCoolOff = 30 * time.Minute

// AutoPlanPullRequestActions are the pull_request actions that trigger
// auto-plan for a PR head. This is the single source for every layer that
// answers "does this delivery plan its head": the webhook enqueue/dispatch
// predicate and the inbox coverage query (HasEventForHead) both derive from
// it, so an action added in one place cannot silently diverge from the other —
// a divergence would either mask lost deliveries from the reconciler or
// enqueue rows the dispatcher completes without planning.
var AutoPlanPullRequestActions = []string{"opened", "synchronize", "reopened"}

// PullRequestClosedAction is the pull_request action GitHub delivers when a PR
// is closed (merged or not). A closed delivery participates asymmetrically in
// claim-time coalescing (SupersedeIfCovered): a later closed delivery covers
// older unprocessed auto-plan deliveries — planning a closed PR is pointless —
// but a closed delivery itself is never superseded, because its cleanup must
// always run.
const PullRequestClosedAction = "closed"

// PullRequestSynchronizeAction is the pull_request action GitHub delivers when
// new commits are pushed to a PR's head branch, force-pushes included. Pushes
// arrive in bursts, so it is the one auto-plan action a webhook handler may
// hold back for a quiet period before a driver can claim it.
const PullRequestSynchronizeAction = "synchronize"

// WebhookEventStatesAll lists every canonical webhook inbox state, ordered from
// earliest to terminal. Use it to enumerate states for metrics and stats so a
// series is always present even when a state is momentarily empty.
var WebhookEventStatesAll = []string{
	WebhookEventPending,
	WebhookEventProcessing,
	WebhookEventFailedRetryable,
	WebhookEventCompleted,
	WebhookEventFailed,
	WebhookEventFailedPermanent,
	WebhookEventSuperseded,
}

// WebhookEventStatesTerminal lists the webhook inbox states no driver or sweep
// moves a row out of. Only an explicit GitHub Redeliver reopens such a row, so
// these are the only states retention may delete. A completed or permanently
// failed row is also what HasEventForHead counts as coverage for its head, so
// DeleteTerminalOlderThan keeps the newest covering row of each pull request.
// Purging never makes an unplanned head read as planned.
var WebhookEventStatesTerminal = []string{
	WebhookEventCompleted,
	WebhookEventFailed,
	WebhookEventFailedPermanent,
	WebhookEventSuperseded,
}

// WebhookInboxStats is a point-in-time snapshot of the durable webhook inbox
// used for steady-state observability.
type WebhookInboxStats struct {
	// CountsByState is the number of rows in each state. Every canonical state
	// is present, defaulting to 0, so a gauge series never disappears when a
	// state momentarily empties.
	CountsByState map[string]int64

	// ClaimableDepth counts rows ready for FindNext now: due pending/retryable
	// deliveries and expired processing leases with attempts remaining.
	ClaimableDepth int64

	// OldestClaimableAge is how long the oldest ready-to-claim-but-unclaimed row
	// (due pending/retryable work or an expired processing lease under the
	// attempt cap) has been claimable. Age is measured from when the row
	// became claimable — the later of receipt and its retry_after — not from
	// receipt, so a row that spent time deliberately deferred does not report
	// its grace period as backlog. It is the inbox's backlog latency; zero
	// when nothing is waiting.
	OldestClaimableAge time.Duration

	// StuckProcessing is the number of rows wedged in processing with an expired
	// lease at the attempt cap — deliveries a driver can no longer reclaim.
	StuckProcessing int64
}

// MaxMergeGateAttempts is the claim budget for merge gate requests: how
// many times a request may be claimed before a failure is recorded as
// terminal. Attempts increment on claim, so a request that keeps failing (for
// example against a misconfigured repository) cannot retry forever.
const MaxMergeGateAttempts = 5

// Merge gate request states.
const (
	MergeGatePending    = "pending"
	MergeGateProcessing = "processing"
	MergeGateCompleted  = "completed"
	MergeGateFailed     = "failed"
)

// MergeGateRequest is a durable request to re-evaluate stored check state
// for every open change targeting one (environment, database_type,
// database_name) after an apply successfully changed that target's live
// schema. Plans and merge-gate statuses on sibling changes were computed
// against the previous live schema, so each request fans out to those changes
// and re-plans them; the request row is the durable record that the fan-out
// must happen, surviving pod restarts and lease handovers.
//
// One row exists per originating apply (unique on apply_id), so recording is
// idempotent and a sweep over recently completed applies can backfill any
// request lost between the apply's terminal write and its recording.
type MergeGateRequest struct {
	ID int64
	// ApplyID is the internal row id of the originating apply, used only for
	// the uniqueness guard and sweep join. Logs and operator-facing text use
	// ApplyIdentifier.
	ApplyID int64
	// ApplyIdentifier is the originating apply's user-facing string identifier,
	// carried for attribution in refreshed check summaries and logs.
	ApplyIdentifier string
	Environment     string
	DatabaseType    string
	DatabaseName    string
	// Provider names the code host the originating change lives on (for
	// example "github"). Empty means the storage default, "github".
	Provider string
	// Repository and ChangeKey identify the change that originated the apply,
	// when there is one. ChangeKey is the provider-scoped handle for the
	// change within Repository — a PR number rendered as a string on GitHub;
	// other providers use their own change identity. The fan-out does not
	// re-plan that change, whose stored check state records the apply's own
	// outcome; it publishes that outcome on the change's aggregate Check Runs
	// instead. Both are empty for CLI/gRPC applies, which have no originating
	// change and therefore exclude nothing.
	Repository string
	ChangeKey  string
	// RequestedBy is the originating apply's caller, carried for attribution.
	RequestedBy    string
	State          string
	Attempts       int
	LeaseOwner     string
	LeaseToken     string
	LeaseExpiresAt *time.Time
	RetryAfter     *time.Time
	LastError      string
	CompletedAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	// CoalesceThroughID is set by ClaimNext and is not stored. It is the
	// highest request id that existed when the claim committed. A request is
	// recorded only after its apply completed, so every request at or below
	// this id belongs to an apply the claimed fan-out already sees.
	// PendingForTarget coalesces only those.
	CoalesceThroughID int64
	// CoveredThroughID is set by the driver and is not stored. It is the
	// highest id among the claimed request and the pending siblings its
	// fan-out covers. A stored check planned through this id already
	// reflects every covered apply.
	CoveredThroughID int64
}

// ChangeKeyForPullRequest renders a GitHub pull request number as a merge
// gate change key. Zero (no originating PR) renders as the empty key, which
// the fan-out treats as "exclude nothing".
func ChangeKeyForPullRequest(pr int) string {
	if pr <= 0 {
		return ""
	}
	return strconv.Itoa(pr)
}

// WebhookEvent is a durable inbox row for one SCM/webhook delivery.
type WebhookEvent struct {
	ID             int64
	Provider       string
	DeliveryID     string
	Event          string
	Action         string
	Repository     string
	PullRequest    int
	HeadSHA        string
	TenantID       string
	Payload        []byte
	State          string
	Attempts       int
	LeaseOwner     string
	LeaseToken     string
	LeaseExpiresAt *time.Time
	RetryAfter     *time.Time
	// ClaimableSince is when the row became eligible for dispatch: the later
	// of receipt and its not-before time (retry_after). It is not a column —
	// FindNext derives it on the returned event because the claim consumes
	// retry_after, and the dispatcher needs the original eligibility time to
	// measure dispatch lag without counting a deliberate deferral as backlog.
	ClaimableSince time.Time
	LastError      string
	ReceivedAt     time.Time
	StartedAt      *time.Time
	CompletedAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	// QuotaWaitNotedAt is when the driver recorded, through
	// RecordQuotaWaitNote, that it would attempt to tell the pull request this
	// delivery waits for the GitHub quota to reset. It is written before the
	// comment is posted, so a set value records an attempt, not a comment on
	// the PR: a crash, a listen-only repository, or a failed post leaves it set
	// with no comment. Nil means no note was attempted.
	QuotaWaitNotedAt *time.Time
	// Reopens counts how many times a later Create of the same delivery GUID
	// reopened this row after it had finished or been abandoned. Each reopen
	// resets Attempts, so Reopens is the only count of how many attempt
	// budgets the delivery has spent. For a synthesized recovery delivery it
	// counts the recoveries of its head after the first.
	Reopens int
	// CommandProgress is what the PR comment command this delivery carries
	// recorded, through RecordCommandPlan and the comment marks, about the
	// plan it pinned and the comment that discloses it. Nil means no plan was
	// recorded for this delivery.
	CommandProgress *WebhookCommandProgress
	// CommandAnswer is the terminal answer the PR comment command this
	// delivery carries recorded through RecordCommandAnswer before posting
	// it. A later attempt posts it as it is instead of running the command
	// again. Empty means no answer was recorded for this delivery.
	CommandAnswer string
}

// WebhookEventLease names the lease an attempt holds on a durable webhook
// delivery: the delivery's row ID and the lease token it was claimed under. A
// write conditional on it applies only while the delivery still carries that
// token.
type WebhookEventLease struct {
	// ID is the webhook_events row ID of the delivery.
	ID int64
	// Token is the lease token the attempt claimed the delivery under.
	Token string
	// RecordUncertain says the attempt tried to record the pinned plan on the
	// delivery and cannot tell whether that write committed. A rollback pin's
	// withdrawal then gives way to a lost lease only when the delivery records
	// the pinned plan. Otherwise no attempt can find the pin, so it is
	// withdrawn.
	RecordUncertain bool
}

// WebhookCommandPlan identifies the plan a PR comment command pinned on a
// database lock while driving one delivery. It is what a later attempt at the
// same delivery compares with the live lock to tell whether its pin is intact.
type WebhookCommandPlan struct {
	// PlanID is the plan the command made.
	PlanID string
	// LockOwner is the lock owner the command pinned the plan under.
	LockOwner string
}

// WebhookCommandProgress is a delivery's recorded plan and the progress of
// the comment that discloses it to the pull request. Its timestamps are for
// display: they can be stored at a precision of one second, so two of them
// can tie. Test whether each is set rather than comparing them.
type WebhookCommandProgress struct {
	WebhookCommandPlan
	// CommentPostingAt is when the command recorded that it was about to post
	// the plan comment. It is written before the post, so a set value with no
	// CommentPostedAt means a post was attempted and its result is unknown:
	// the comment may or may not be on the PR.
	CommentPostingAt *time.Time
	// CommentPostedAt is when the command recorded the posted plan comment.
	CommentPostedAt *time.Time
	// CommentID is the GitHub ID of the posted plan comment, zero until
	// CommentPostedAt is set.
	CommentID int64
	// CommentKind is what the plan comment the command last began posting asks
	// of the operator, recorded with CommentPostingAt. The store keeps the
	// plan each kind was written for and returns the kind only when that plan
	// is PlanID, since a release that does not know the kind rewrites the
	// plan without clearing it. Empty means no post was recorded, or storage
	// cannot show the kind was written for PlanID: it was written for an
	// earlier plan, or by a release that did not record the kind or its plan.
	// Which comment the PR shows is then unknown.
	CommentKind WebhookCommandCommentKind
	// HandedOverAt is when the command recorded that it handed the recorded
	// plan over to run as an apply. It is written before the apply is
	// created, so a set value means the apply may or may not exist: the
	// applies created against the recorded pin tell which. Like CommentKind,
	// it is returned only when it was written for PlanID.
	HandedOverAt *time.Time
}

// WebhookCommandCommentKind names what a PR comment command's plan comment
// asks of the operator.
type WebhookCommandCommentKind string

const (
	// WebhookCommandCommentPendingConfirmation is a plan comment that waits
	// for a confirm command, such as apply-confirm or rollback-confirm,
	// before anything runs.
	WebhookCommandCommentPendingConfirmation WebhookCommandCommentKind = "pending_confirmation"
	// WebhookCommandCommentAutomaticApply is a plan comment that announces an
	// apply running without a confirmation.
	WebhookCommandCommentAutomaticApply WebhookCommandCommentKind = "automatic_apply"
)

// Valid reports whether k is one of the comment kinds a command records.
func (k WebhookCommandCommentKind) Valid() bool {
	switch k {
	case WebhookCommandCommentPendingConfirmation, WebhookCommandCommentAutomaticApply:
		return true
	}
	return false
}
