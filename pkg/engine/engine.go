// Package engine provides the interface for schema change backends.
//
// SchemaBot supports multiple backends (engines) for executing schema changes:
//   - Spirit: Uses gh-ost-style online DDL for MySQL (implemented)
//   - PlanetScale: Uses PlanetScale's branch/deploy request API (stub)
//   - Postgres: Uses pg-osc for PostgreSQL (stub)
//
// Each engine implements the same interface, allowing SchemaBot to support
// different database platforms with the same API.
package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/schema"
)

// Engine defines the interface that all schema change backends must implement.
//
// The Engine interface follows a state machine pattern:
//  1. Plan() - Compute what changes are needed
//  2. Apply() - Start executing the changes
//  3. Progress() - Check current status (poll this)
//  4. Control operations: Stop/Start/Cutover/Revert/SkipRevert
//
// Engines must support resume: if the server restarts part-way through a schema
// change, the engine must be able to resume from where it left off using stored
// state.
type Engine interface {
	// Name returns the engine identifier (e.g., "planetscale", "spirit").
	Name() string

	// Plan computes the changes needed to reach the desired schema.
	// Returns a PlanResult with DDL statements and metadata.
	Plan(ctx context.Context, req *PlanRequest) (*PlanResult, error)

	// Apply starts executing a schema change plan.
	// This is asynchronous - call Progress() to monitor status.
	Apply(ctx context.Context, req *ApplyRequest) (*ApplyResult, error)

	// Progress returns the current status of a schema change.
	// Poll this to track progress.
	Progress(ctx context.Context, req *ProgressRequest) (*ProgressResult, error)

	// Stop pauses a running schema change.
	Stop(ctx context.Context, req *ControlRequest) (*ControlResult, error)

	// Cancel terminates a running schema change permanently.
	Cancel(ctx context.Context, req *ControlRequest) (*ControlResult, error)

	// Start resumes a stopped schema change, or starts the deploy of one
	// waiting for it. A *PermanentError means the engine did not start the
	// change and a retry cannot succeed; its message names the operator's next
	// step. Before returning one, the engine may retire the change it refused so
	// nothing can start it later, after which Progress reports it cancelled.
	// Return any other error when the engine cannot tell whether the change
	// started.
	Start(ctx context.Context, req *ControlRequest) (*ControlResult, error)

	// Cutover triggers the final table swap.
	Cutover(ctx context.Context, req *ControlRequest) (*ControlResult, error)

	// Revert rolls back a completed schema change during the revert window.
	Revert(ctx context.Context, req *ControlRequest) (*ControlResult, error)

	// SkipRevert ends the revert window early, making changes permanent.
	SkipRevert(ctx context.Context, req *ControlRequest) (*ControlResult, error)
}

// Drainer is an optional interface that engines can implement to allow callers
// to wait for any in-flight background work to complete before starting new
// operations. This is used during sequential resume to ensure the previous
// schema change's goroutine has fully exited (releasing DB connections) before
// checking whether the next table still needs changes.
type Drainer interface {
	// DrainContext waits for any in-flight background work to complete and
	// clears it. When ctx ends first it returns an error and leaves the work
	// tracked.
	DrainContext(ctx context.Context) error
}

// DrainTarget names the table a drive is about to start work on: the table in
// its namespace, on the shard it lives on when the namespace is sharded.
type DrainTarget struct {
	Namespace string
	Shard     string
	Table     string
}

// TargetDrainer is an optional interface for an engine that runs each table's
// work on each shard as its own schema change. A drive about to start a task
// waits only for the in-flight work on that task's table, the only work that
// can race the drive's read of the table. Copies on sibling shards keep running
// alongside it instead of finishing one at a time, and a schema change on
// another table, such as one holding at a deferred cutover, never holds the
// drive back. It embeds Drainer because a drive that covers the whole apply
// still waits for all of the engine's work.
type TargetDrainer interface {
	Drainer
	// DrainTargetContext waits for any in-flight background work on target to
	// complete and clears it, leaving all other work running. When ctx ends
	// first it returns an error and leaves the work tracked.
	DrainTargetContext(ctx context.Context, target DrainTarget) error
}

// ShutdownHalter is an optional capability for engines whose schema change work
// runs inside this process. Such an engine holds resources on the target — for
// Spirit, an advisory lock on the table it is copying — for exactly as long as
// its in-process work lives, and that work outlives the drive that started it.
// Without a way to bring it down, a process that stops renewing the apply's
// lease, because it is shutting down or because its drive was displaced, keeps
// holding the target, and peer drivers reclaim work they cannot execute.
//
// An engine whose work runs elsewhere (a remote online-DDL service) must not
// implement this: its schema change is unaffected by this process going away,
// and the lease handover alone is the correct behavior.
type ShutdownHalter interface {
	// HaltForShutdown brings this instance's in-flight schema change down now,
	// checkpointed so another driver can resume it, and returns once the engine
	// no longer holds the target's resources. It is not an operator stop: it
	// records no operator intent and leaves the apply active for reclaim.
	// It returns an error if the work has not come down by the time ctx expires,
	// so a caller can report that the target may still be held. Work that has
	// already ended leaves nothing to halt.
	HaltForShutdown(ctx context.Context) error
}

// OwnedWorkHalter is an optional capability, alongside ShutdownHalter, for an
// engine that can halt one drive's in-process work without touching another's.
// A drive that hands its apply back halts through it, so its run does not keep
// holding the target under nobody's claim.
//
// It is separate from ShutdownHalter so an engine that only halts for shutdown
// keeps that halt. Such an engine's drives hand the apply back without halting
// anything, as they did before this capability existed.
type OwnedWorkHalter interface {
	// HaltWorkOwnedBy halts like HaltForShutdown, but only the work started
	// under owner (see WithWorkOwner). One engine serves every drive of a
	// target in this process, so the drive that hands an apply back must not
	// bring down the run a later drive has already started in its place.
	HaltWorkOwnedBy(ctx context.Context, owner string) error
}

// HaltEngineForShutdown brings eng's in-process schema change work down when it
// has any, and reports whether the engine implements the capability at all. An
// engine that does not is one whose work is unaffected by this process exiting,
// so there is nothing to halt and nothing to wait for.
func HaltEngineForShutdown(ctx context.Context, eng Engine) (supported bool, err error) {
	halter, ok := eng.(ShutdownHalter)
	if !ok {
		return false, nil
	}
	return true, halter.HaltForShutdown(ctx)
}

// HaltEngineWorkOwnedBy halts the work eng started under owner when eng
// implements OwnedWorkHalter, and reports whether it does.
func HaltEngineWorkOwnedBy(ctx context.Context, eng Engine, owner string) (supported bool, err error) {
	halter, ok := eng.(OwnedWorkHalter)
	if !ok {
		return false, nil
	}
	return true, halter.HaltWorkOwnedBy(ctx, owner)
}

type workOwnerContextKey struct{}

// WithWorkOwner names the owner of the engine work started under ctx. An
// engine that runs its work in this process records the owner on the work
// when it accepts an Apply or a Start, and HaltWorkOwnedBy halts by it. Work
// started with no owner belongs to the empty owner.
func WithWorkOwner(ctx context.Context, owner string) context.Context {
	return context.WithValue(ctx, workOwnerContextKey{}, owner)
}

// WorkOwnerFromContext returns the owner WithWorkOwner attached to ctx, or
// the empty owner.
func WorkOwnerFromContext(ctx context.Context) string {
	owner, _ := ctx.Value(workOwnerContextKey{}).(string)
	return owner
}

// DeferredCutoverSignalChecker is an optional capability for engines that can
// persist deferred-cutover intent in the target data plane. SchemaBot uses this
// during restart recovery to decide whether it must reattach to a deferred
// cutover wait before accepting cutover requests.
type DeferredCutoverSignalChecker interface {
	// DeferredCutoverSignalExists reports whether the engine's durable cutover
	// signal still exists for the target database.
	DeferredCutoverSignalExists(ctx context.Context, req *DeferredCutoverSignalRequest) (bool, error)
}

// ExternallyAuthoritativeProgress is an optional interface for engines whose
// Progress result reflects authoritative external state (for example a remote
// online-DDL service) rather than instance-local in-memory state.
//
// This distinction matters when one logical data-plane route is served by
// multiple instances that share storage. A progress request can be balanced
// onto any instance. An engine that reads progress from instance-local memory
// only knows about the schema change that instance is running, so a request
// served by another instance would observe unrelated or stale state — its
// progress must instead come from shared storage, which the instance driving
// the schema change keeps current. An engine that reads progress from external
// authoritative state returns the same correct answer on every instance, so it
// may be queried directly regardless of which instance answers.
//
// Engines that do not implement this interface are treated as instance-local:
// their progress is served from shared storage. This fails closed — a new
// engine is never trusted cross-instance unless it explicitly declares its
// progress authoritative.
type ExternallyAuthoritativeProgress interface {
	// ProgressIsExternallyAuthoritative reports whether this engine's Progress
	// result is correct regardless of which instance answers.
	ProgressIsExternallyAuthoritative() bool
}

// ProgressIsExternallyAuthoritative reports whether eng declares its Progress
// result authoritative regardless of which instance answers. Engines that do
// not implement ExternallyAuthoritativeProgress are treated as instance-local —
// this fails closed: a new engine's progress is never trusted as backend truth
// unless it explicitly declares it.
func ProgressIsExternallyAuthoritative(eng Engine) bool {
	auth, ok := eng.(ExternallyAuthoritativeProgress)
	return ok && auth.ProgressIsExternallyAuthoritative()
}

// SynchronousWorkRegistration is an optional interface for engines whose Apply
// registers accepted work before it returns, so the engine can never report
// pending for work it has accepted but has not begun executing.
//
// This distinction decides how a driver reads a pending progress report for a
// task whose durable state says the work is in flight. Pending is an overloaded
// report. An engine that provisions resources after accepting the work — cutting
// a branch, opening and validating a deploy request — reports pending for real,
// healthy work for as long as that setup takes, so a driver has to give it time
// before concluding anything from the report. An engine that registers the work
// synchronously has no such phase: once Apply has returned, the work is either
// running or it is gone, and a single pending report is already conclusive.
//
// Engines that do not implement this interface are treated as having a setup
// phase. That is the safe default for a healthy schema change: an undeclared
// engine is given the driver's full trust budget, so provisioning is never
// mistaken for lost work and a change that was about to run is never bounced.
type SynchronousWorkRegistration interface {
	// RegistersWorkSynchronously reports whether Apply registers accepted work
	// before returning, which makes a pending progress report conclusive
	// evidence that accepted work is gone rather than not yet started.
	RegistersWorkSynchronously() bool
}

// RegistersWorkSynchronously reports whether eng declares that Apply registers
// accepted work before returning. Engines that do not implement
// SynchronousWorkRegistration are treated as having a post-acceptance setup
// phase, so a pending report about in-flight work is never read as conclusive
// on its own.
func RegistersWorkSynchronously(eng Engine) bool {
	reg, ok := eng.(SynchronousWorkRegistration)
	return ok && reg.RegistersWorkSynchronously()
}

// ShardKeyedPlanning is an optional interface for engines whose Plan describes
// each shard of a sharded namespace on its own, and lists every shard that
// still needs a change.
//
// This decides how a driver reads a re-plan that does not mention a task that
// ran on one shard. An engine that fans a change out to its shards behind one
// endpoint reports a namespace as a unit, so a shard missing from its plan says
// nothing about that shard. An engine that plans each shard itself leaves a
// shard out exactly when that shard already has the reviewed schema. That
// includes the namespace whose every shard has it, which such a plan does not
// mention at all, so the driver cannot tell the two kinds of plan apart from
// the plan alone. Only the engine knows which kind it produces.
//
// Engines that do not implement this interface are treated as reporting
// namespaces as a unit. A shard-tagged task the plan does not mention is then
// never settled as completed on that evidence; the driver runs its reviewed
// statement again instead.
type ShardKeyedPlanning interface {
	// PlansEachShard reports whether Plan lists every shard that still needs a
	// change, so a shard it leaves out already has the reviewed schema.
	PlansEachShard() bool
}

// PlansEachShard reports whether eng declares that its Plan lists every shard
// that still needs a change. Engines that do not implement ShardKeyedPlanning
// are treated as reporting namespaces as a unit, so their silence about a
// shard is never read as the shard having the reviewed schema.
func PlansEachShard(eng Engine) bool {
	planner, ok := eng.(ShardKeyedPlanning)
	return ok && planner.PlansEachShard()
}

// ShardSubsetApply is an optional capability for sharded engines that can
// apply a plan to some of a namespace's shards first and to the rest in a
// later apply, as a canary rollout does. Between the two applies the
// namespace's shards carry different schemas, so an engine declares this only
// when its namespaces stay correct while they do, and when the work that
// completes a namespace once every shard has the change (its group finalizer)
// is safe to hold until the apply that finishes the rollout. That apply is
// planned again, and the engine's Plan must report a shard that already has
// the change as having none, so it leaves the shards the first apply changed
// alone.
//
// An engine that does not implement it applies a sharded plan to every shard
// the plan changes at once, and a request to narrow a plan to some of its
// shards is refused.
type ShardSubsetApply interface {
	// AppliesShardSubsets reports whether a plan can be applied to some of a
	// namespace's shards before the rest.
	AppliesShardSubsets() bool
}

// AppliesShardSubsets reports whether eng declares that a plan can be applied
// to some of a namespace's shards before the rest. Engines that do not
// implement ShardSubsetApply apply every shard a plan changes together.
func AppliesShardSubsets(eng Engine) bool {
	applier, ok := eng.(ShardSubsetApply)
	return ok && applier.AppliesShardSubsets()
}

// DeferredCutoverSignalRequest identifies the target database whose deferred
// cutover signal should be inspected.
type DeferredCutoverSignalRequest struct {
	Database    string
	Credentials *Credentials
}

// CancelledArtifactReleaser is an optional capability for engines that leave
// their unfinished work on the target database as objects the engine itself
// owns. Such an engine copies rows into its own tables, or adds a constraint
// of its own to a live table as a step of the change, and cancelling the
// schema change abandons them: nothing in the engine's own lifecycle reclaims
// them, and they can outlive the process, the apply, and the pull request that
// created them. A constraint is the costlier of the two, because it goes on
// checking the application's writes for as long as it stays.
//
// An engine whose unfinished work lives in the service it drives (a remote
// online-DDL service) must not implement this. Cancelling there releases the
// work server-side and there is nothing locally to reclaim, so implementing the
// capability would claim a responsibility the engine does not have.
//
// The release is stateless by design. It reclaims work belonging to a schema
// change this process may never have run — one cancelled days later, on an
// instance that has restarted since — so it takes the target and the tables
// from the caller rather than from anything held in memory.
type CancelledArtifactReleaser interface {
	// ReleaseCancelledArtifacts reclaims what a cancelled schema change left on
	// the target and reports what it reclaimed. A cancel is final, so the
	// release drops the data the schema change copied and the metadata
	// describing where the copy had got to, and keeps nothing to restore.
	//
	// Callers must hold the mechanisms that keep another writer off the target
	// for as long as the release runs — the claim on the apply being cancelled,
	// and the apply-target lock that keeps a second apply off that target.
	// Having read that nothing was running is not the same thing: the read is
	// true of the instant it happened, and the release destroys tables for
	// however long it takes after that.
	//
	// Those mechanisms cover the schema changes the caller can see. They do not
	// cover one started outside it, so the engine defends the artifacts that a
	// schema change other than the cancelled one can own: the schema-scoped
	// ones, shared by every schema change in the schema, one of which can be a
	// cutover gate. Reclaiming that gate on a cancelled change's behalf releases
	// the cutover a live change is still waiting on. Where the schema holds an
	// artifact the request's tables do not account for, those shared artifacts
	// are retained rather than reclaimed, and reported as retained. Artifacts
	// derived from the request's own tables are always reclaimed.
	//
	// Tables must not be empty. Every schema change names at least one table, so
	// an empty list is a lost one, and the schema-scoped artifacts above would
	// be reclaimed regardless of it.
	//
	// A release that fails part-way returns what it reclaimed before failing
	// alongside the error, or nil when it failed before reclaiming anything. A
	// caller must not read the error as nothing having been reclaimed: by then
	// the copy may already be dropped, and an operator told it was left in
	// place would look for a table that is gone.
	ReleaseCancelledArtifacts(ctx context.Context, req *ReleaseArtifactsRequest) (*ReleaseArtifactsResult, error)
}

// ReleaseArtifactsRequest names the target and the tables whose cancelled
// schema change artifacts should be reclaimed. Tables are the target's own
// table names, not the engine's derived ones — deriving those is the engine's
// job, because only the engine knows how it names them.
type ReleaseArtifactsRequest struct {
	// Database is the schema the tables live in on the target, after any
	// schema override, not the namespace the schema files name.
	Database    string
	Tables      []string
	Credentials *Credentials
	// AddedConstraints names, per table, the constraints the cancelled
	// apply's own statements added: those of its tasks that ran. An engine
	// removes a constraint a stopped change left only when the apply added
	// it, since a constraint of the same name that was already on the table
	// belongs to whatever put it there.
	AddedConstraints map[string][]string
	// ValidatedConstraints names, per table, the constraints the apply's plan
	// validates in a step of its own, whether or not that step ran. A
	// constraint the schema change added unvalidated to check it apart from
	// the add is one of these, and a release drops it only when it is also
	// in AddedConstraints. One the schema change wanted left unvalidated is
	// in neither, and stays.
	ValidatedConstraints map[string][]string
	// LeftDefinitions is set only when SchemaBot retries a release that left
	// constraints on the target. It maps, per table and constraint name, the
	// definition each constraint had when the earlier release left it. The
	// engine drops a constraint only while its definition under that name is
	// unchanged, and reports one that differs as preexisting: it was replaced
	// under the name since, so it is not the one the apply added.
	LeftDefinitions map[string]map[string]string
	// StartedStatements names, per table, the statements of the apply's tasks
	// that began to run and did not finish, in plan order. A statement that
	// stops part-way can leave debris on the table, and an engine removes the
	// debris of a statement that is in this list and only of one. Nil means
	// the caller did not state them, as a retry of an earlier release does
	// not, and the release removes nothing on their account.
	StartedStatements map[string][]string
}

// ReleaseArtifactsResult reports what a release reclaimed and what it left
// alone, so a caller can tell an operator where their copy went and what is
// still on the target. Every field is empty when the schema change left nothing
// behind, which is the ordinary outcome for a cancel that arrives before any
// copying started.
//
// Every table in every field is named in full, as schema.table, so an operator
// reading one release can act on any line of it without having to supply the
// schema from context — including the lines naming tables that left the schema
// the release ran against.
type ReleaseArtifactsResult struct {
	// Discarded names each table that was removed outright.
	Discarded []string
	// Retained names each artifact the release deliberately left on the target
	// because another schema change may own it, with RetainedReason saying what
	// the engine saw. An operator reclaims these by hand once they know the
	// schema is idle; a release never guesses on their behalf.
	Retained []string
	// RetainedReason states why Retained was left alone, in terms an operator
	// can act on. Empty when Retained is empty.
	RetainedReason string
	// RemovedConstraints names each constraint the release dropped: one the
	// schema change added to a live table as a step of the change.
	RemovedConstraints []EngineConstraint
	// RemainingConstraints names each such constraint the release found and
	// could not drop, with the statement that drops it by hand. It still
	// checks the application's writes.
	RemainingConstraints []EngineConstraint
	// PreexistingConstraints names each constraint of the same kind the
	// release found and left because the schema change did not add it, with
	// the statement that drops it by hand. It still checks the application's
	// writes.
	PreexistingConstraints []EngineConstraint
	// RemovedIndexes names each index the release dropped, as schema.index:
	// the unfinished index a started statement left on a live table.
	RemovedIndexes []string
	// RemainingIndexes names each such index the release tried to drop and
	// did not, with why. One that is still there goes on checking the
	// application's writes.
	RemainingIndexes []EngineIndex
	// UnreadTables names each table whose constraints the release could not
	// read, so it cannot say what that table still holds. Its
	// RemainingConstraints for the table may name some constraints and miss
	// others.
	UnreadTables []string
}

// EngineIndex is an index a stopped schema change may have left on a live
// table, which the release did not drop.
type EngineIndex struct {
	// Name is the index's name, as schema.index.
	Name string
	// Reason says, in full sentences, why the release did not drop it and
	// what to check before removing it by hand. It names no statement to
	// run, since the release could not prove the index safe to drop.
	Reason string
}

// EngineConstraint is a constraint an engine added to a live table as a step
// of a schema change.
type EngineConstraint struct {
	// Table is the constraint's table, as schema.table.
	Table string
	// Name is the constraint's name.
	Name string
	// Definition is the constraint's definition as the engine read it,
	// which a retry of the release checks before it drops the constraint.
	Definition string
	// Effect says what the constraint does to writes while it stays, such
	// as `rejects writes that leave "email" NULL`.
	Effect string
	// Removal is the statement that drops the constraint by hand. Set only
	// on a remaining or preexisting constraint.
	Removal string
}

// ReleaseCancelledArtifacts reclaims eng's leftovers for the given target when
// eng owns any, and reports whether the engine implements the capability at
// all. An engine that does not is one whose unfinished work is not this
// process's to reclaim, so there is nothing to release and nothing to report.
func ReleaseCancelledArtifacts(ctx context.Context, eng Engine, req *ReleaseArtifactsRequest) (supported bool, result *ReleaseArtifactsResult, err error) {
	releaser, ok := eng.(CancelledArtifactReleaser)
	if !ok {
		return false, nil, nil
	}
	result, err = releaser.ReleaseCancelledArtifacts(ctx, req)
	return true, result, err
}

// FailedArtifactReleaser is an optional capability for engines that add a
// constraint of their own to a live table as a step of a change and remove it
// in a later step. When a drive ends the apply failed between the two,
// nothing is left to drive the change, and the constraint goes on checking
// the application's writes, the same cost a cancel would leave. The release
// removes the constraints the failed apply added, as a cancel does.
//
// A drive runs the release when it settles the failure. An apply that stops
// retrying because its retries or its freshness window ran out is settled
// without a drive, so the operator runs the same release after the
// settlement, unless a later apply was created on the target, which may
// expect the constraint.
//
// Row copies are out of scope: an engine may resume a failed apply's copy
// from them, so a failure keeps them. Callers hold the same claim and
// apply-target lock a cancelled release needs.
type FailedArtifactReleaser interface {
	// ReleaseFailedArtifacts removes the constraints req.AddedConstraints
	// names that the failed schema change left on req.Tables, and reports
	// what it removed and what it left.
	ReleaseFailedArtifacts(ctx context.Context, req *ReleaseArtifactsRequest) (*ReleaseArtifactsResult, error)
}

// ReleaseFailedArtifacts removes eng's constraints a failed apply left on the
// target when eng owns any, and reports whether the engine implements the
// capability at all. An engine that does not leaves nothing a failure
// strands, so there is nothing to release and nothing to report.
func ReleaseFailedArtifacts(ctx context.Context, eng Engine, req *ReleaseArtifactsRequest) (supported bool, result *ReleaseArtifactsResult, err error) {
	releaser, ok := eng.(FailedArtifactReleaser)
	if !ok {
		return false, nil, nil
	}
	result, err = releaser.ReleaseFailedArtifacts(ctx, req)
	return true, result, err
}

// CancelledResumeStateReclaimer is an optional capability for engines whose
// drive sets up work in the service it drives before anything in that service
// owns the work's teardown, and records the work in the apply's stored resume
// state so a later drive can continue from it. A PlanetScale branch is one:
// its deploy request tears the branch down when its deploy finishes, and
// until then the branch is kept only so a resume can finish preparing it or
// the deploy can run from it.
//
// A driver consumes a cancel at its checkpoints, which run between engine
// calls, so the drive that consumes it stands down without any engine call
// holding the work: the drive that recorded the work has exited, or the drive
// consuming the cancel has not yet resumed from it. The stored state is then
// the only record of the work, and this capability is how the cancel reclaims
// it. An engine also reclaims such work itself when a drive's context ends
// with ErrCancelledByOperator while the engine holds it; the two finding each
// other's reclaim already landed is harmless.
//
// The reclaim is stateless by design, like ReleaseCancelledArtifacts: it may
// run on an instance that never drove the apply, so it takes the stored state
// and the apply's options from the caller rather than from memory. Work the
// service will still tear down (a branch whose deploy request is open or
// deployed) is left to the service; work SchemaBot did not create (an
// operator-supplied branch) is left to its owner. Work nothing will tear down
// any more (a branch whose deploy request closed without deploying) is
// reclaimed. Work the engine cannot prove is safe to remove is kept and
// returned in the result, so the caller can tell an operator.
type CancelledResumeStateReclaimer interface {
	// ReclaimCancelledResumeState removes the work the stored resume state
	// names when nothing else owns its teardown and SchemaBot created it, and
	// reports what it removed and what it left in place. Callers must hold
	// the claim on the cancelled apply, so no drive is resuming from the same
	// state while the reclaim runs. Work already gone from the service is not
	// an error, whatever removed it.
	//
	// A reclaim that fails returns the work it had to leave behind in the
	// result alongside the error, so the caller can tell an operator what to
	// remove by hand without reading the error text.
	ReclaimCancelledResumeState(ctx context.Context, req *ReclaimResumeStateRequest) (*ReclaimResumeStateResult, error)
}

// ReclaimResumeStateResult reports what a reclaim removed and what it left in
// place, in words an operator recognises from the service the engine drives.
// Both are empty when the stored state named nothing that needed reclaiming,
// which is the ordinary outcome for a cancel of an apply whose work the
// service already owns.
type ReclaimResumeStateResult struct {
	// Reclaimed names each piece of work the reclaim removed.
	Reclaimed []string
	// Kept names each piece of work the reclaim left in place, and KeptReason
	// says why in terms an operator can act on. Empty when Kept is empty.
	Kept       []string
	KeptReason string
}

// ReclaimResumeStateRequest carries what a reclaim needs to find the work and
// decide whether it is SchemaBot's to remove.
type ReclaimResumeStateRequest struct {
	Database    string
	Credentials *Credentials
	// Options are the apply's stored options as a whole, as the drive received
	// them; an engine reads them to tell work it created from work the operator
	// supplied. A subset built for another purpose can hand an operator's work
	// to the reclaim.
	Options map[string]string
	// ResumeState is the apply's stored engine state. Nil means nothing was
	// ever persisted, so there is nothing to reclaim.
	ResumeState *ResumeState
	// Logger is an optional logger scoped to the schema change, as on
	// ApplyRequest. Nil falls back to the engine's configured logger.
	Logger *slog.Logger
}

// ReclaimCancelledResumeState reclaims the work eng's stored resume state
// names when eng owns such work at all, and reports whether the engine
// implements the capability. An engine that does not keeps no work between
// drives that a cancel must reclaim, so there is nothing to do and nothing to
// report.
func ReclaimCancelledResumeState(ctx context.Context, eng Engine, req *ReclaimResumeStateRequest) (supported bool, result *ReclaimResumeStateResult, err error) {
	reclaimer, ok := eng.(CancelledResumeStateReclaimer)
	if !ok {
		return false, nil, nil
	}
	result, err = reclaimer.ReclaimCancelledResumeState(ctx, req)
	return true, result, err
}

// Credentials contains the resolved credentials for accessing a database.
// These are populated by the service layer from discovery before calling the engine.
type Credentials struct {
	// DSN is the primary connection endpoint (vtgate MySQL DSN, direct MySQL DSN, etc.)
	DSN string

	// Metadata holds engine-specific key-value pairs.
	// PlanetScale: "organization", "token_name", "token_value", "main_branch"
	// Spirit: (none currently)
	Metadata map[string]string
}

// AppliedSchemaFiles looks up the schema files SchemaBot last applied to a
// namespace of a plan's target, in the plan's environment: the files of the
// newest completed apply that addressed namespace, or nil when no completed
// apply has. An error means the history could not be read, and the engine
// must not plan as if nothing had been applied. Reading them walks the apply
// history, so an engine asks only for a namespace it needs.
type AppliedSchemaFiles func(ctx context.Context, namespace string) (*schema.Namespace, error)

// NamespacesManaged sorts, among the namespaces named, those SchemaBot managed
// on a plan's target in the plan's environment: a completed apply addressed
// them. A namespace the target's selection leaves to another target is never
// returned. An error means the history could not be read, and the engine must
// not plan as if the namespaces had never been managed. Answering reads the
// history once for the whole list, so an engine asks once, and only about
// namespaces that hold live tables no schema file declares.
type NamespacesManaged func(ctx context.Context, namespaces []string) (ManagedNamespaces, error)

// ManagedNamespaces is the answer to NamespacesManaged, in the engine's names.
type ManagedNamespaces struct {
	// Managed are the namespaces whose live tables the engine discloses.
	Managed []string
	// Ignored are the namespaces SchemaBot managed that the configuration's
	// ignore_namespaces withholds. The engine discloses nothing for them, and
	// reports in PlanResult.IgnoredManagedNamespaces each one that still holds
	// a table the disclosure would have named.
	Ignored []string
}

// PlanRequest contains the input for computing a schema change plan.
type PlanRequest struct {
	Database     string             // Target database name
	DatabaseType string             // "vitess" or "mysql"
	SchemaFiles  schema.SchemaFiles // Namespace -> files (see schema.SchemaFiles)
	Repository   string             // GitHub repo for context (optional)
	PullRequest  int                // PR number for context (optional)
	Credentials  *Credentials       // Resolved credentials (from discovery)

	// AppliedSchemaFiles looks up what SchemaBot last declared for a
	// namespace of the target, so an engine can tell a declaration a file
	// removed from one it never made. It is nil when the plan has no history
	// to read.
	AppliedSchemaFiles AppliedSchemaFiles

	// NamespacesManaged lets an engine tell a namespace SchemaBot stopped
	// managing from one it never managed. A namespace the schema files leave
	// out is never planned as a drop, whatever the target holds, so an engine
	// that finds live tables in some asks here, once, and discloses them
	// through ExemptTables under ExemptReasonUnmanagedNamespace when they were
	// managed. It is nil when the plan has no history to read, and no namespace
	// is then disclosed.
	NamespacesManaged NamespacesManaged

	// GroupedExecution reports whether an apply of this plan will hand the
	// engine every ALTER at once or one table at a time.
	//
	// It exists for predictions an engine makes about work already on the
	// target. Progress an unfinished change left behind is stored per batch, so
	// what a later apply can resume depends on the grouping it runs under, not
	// only on the statements. A prediction made for the wrong grouping looks for
	// progress under a key the apply will never use, and reports work as lost
	// that the apply would in fact continue.
	//
	// A caller that does not yet know the grouping leaves this false, which is
	// the ungrouped default every engine falls back to. Grouping is opted into,
	// so a plan made before that choice predicts the shape it would get today,
	// and the re-plan an apply runs predicts the shape it is actually about to
	// use.
	GroupedExecution bool

	// IgnoreTables lists the live tables the repository's ignore_tables config
	// withholds from the planner, so a table no schema file declares is not
	// proposed for DROP TABLE. Entries are matched against the target's own
	// catalog, in every namespace the plan covers: a plain entry exactly and
	// case-sensitively, an entry wrapped in slashes as a regular expression over
	// the whole name. An entry that does not compile fails the plan.
	// Every engine honors the list, discloses what it actually withheld through
	// ExemptTables, and refuses a table the config withholds that a schema file
	// also declares (see IgnoredTables).
	IgnoreTables []string

	// DropTables lists live tables the repository's drop_tables config asks
	// the planner to drop although no schema file declares them, including
	// tables an engine otherwise leaves out of every plan by their names, such
	// as an online schema change's leftover tables. Entries are exact table
	// names. A listed table that exists is planned as DROP TABLE, an unsafe
	// change that needs the usual confirmation. Only the MySQL engine honors
	// the list; every other engine refuses a plan that carries one (see
	// DroppedTables).
	DropTables []string

	// Target names the execution target the plan reads, for the engine's
	// logs: an environment with several targets plans each one separately,
	// and a slow plan is only actionable once the log says which target it
	// read. Empty when the caller addresses the database without naming a
	// target.
	Target string

	// Shards restricts a sharded engine's plan to the named shards, using the
	// names the engine reports in SchemaChange.Shard. A check about one shard
	// then reads that shard alone instead of every shard of the database. An
	// engine that cannot plan part of a target ignores the field and plans all
	// of it, so a caller that sets it still selects its shards from the result
	// and must not read a missing shard as one with nothing to change. Empty
	// plans every shard.
	Shards []string
}

// PlanResult contains the computed schema change plan.
type PlanResult struct {
	PlanID    string         // Unique plan identifier
	Changes   []SchemaChange // Per-namespace changes (DDL + file diffs)
	NoChanges bool           // True if schema is already in desired state

	// Lint results from schema analysis. Violations with Severity "error" block
	// apply unless overridden with --allow-unsafe.
	LintViolations []LintViolation

	// ExistingCopies is unfinished work earlier schema changes left on the
	// target that applying this plan will continue or destroy, one entry per
	// namespace that holds any. Empty when the target holds none, which is the
	// ordinary case.
	ExistingCopies []*ExistingCopy

	// ExistingCopiesChecked is set by an engine that read the target for every
	// copy applying this plan could meet, so an empty ExistingCopies means the
	// target holds none. It stays false when the engine does not look, or when
	// any lookup failed, and a caller that must know nothing is at stake treats
	// that as unknown rather than clean.
	ExistingCopiesChecked bool

	// ExemptTables lists live tables intentionally excluded from a plan verdict,
	// grouped by namespace and carrying the engine-agnostic reason for exemption.
	ExemptTables []*ExemptTables

	// UnmatchedDropTables lists the request's drop_tables entries that name no
	// live table on the target, in the order the config lists them: a typo, a
	// case mismatch, or a table already dropped. Such an entry plans nothing,
	// and only the engine can tell, because a listed table that exists is
	// planned as a drop and a missing one appears nowhere in the plan. Empty
	// when every entry matched or the request carried none.
	UnmatchedDropTables []string

	// IgnoredManagedNamespaces lists the namespaces SchemaBot managed on the
	// target that the configuration's ignore_namespaces kept out of the plan
	// and that still hold a table the unmanaged namespace disclosure would have
	// named, in name order. Each would otherwise be disclosed as a namespace
	// SchemaBot no longer manages, so the ignore_namespaces entry naming it
	// excludes something even when no schema directory matches it. Empty when
	// the plan asked nothing about namespaces.
	IgnoredManagedNamespaces []string
}

// ExemptTables describes live tables exempt from a plan verdict in one namespace.
type ExemptTables struct {
	Namespace string
	Tables    []string
	Reason    string
}

// ExemptReasonLeadingUnderscore is the exemption reason a MySQL plan carries
// for a live table whose name starts with "_". Online schema change tools name
// their shadow, checkpoint and leftover tables that way, so the planner never
// diffs, drops or creates one, and a no-change plan is where a reviewer learns
// that such a table is still on the target.
const ExemptReasonLeadingUnderscore = "leading underscore"

// ExemptReasonUnmanagedNamespace is the exemption reason a plan carries for the
// live tables of a namespace that SchemaBot managed before and that the plan's
// schema files no longer include. The plan leaves the tables alone rather than
// dropping them, because a directory that vanished is as likely renamed or
// moved as retired.
const ExemptReasonUnmanagedNamespace = "unmanaged namespace"

// HasErrors returns true if any lint warning has error severity.
// Error-severity violations block apply unless overridden with --allow-unsafe.
func (r *PlanResult) HasErrors() bool {
	for _, w := range r.LintViolations {
		if w.Severity == "error" {
			return true
		}
	}
	return false
}

// Errors returns only the error-severity lint violations (blocking violations).
func (r *PlanResult) Errors() []LintViolation {
	var errors []LintViolation
	for _, w := range r.LintViolations {
		if w.Severity == "error" {
			errors = append(errors, w)
		}
	}
	return errors
}

// Warnings returns only the non-error lint violations (warning + info severity).
func (r *PlanResult) Warnings() []LintViolation {
	var warnings []LintViolation
	for _, w := range r.LintViolations {
		if w.Severity != "error" {
			warnings = append(warnings, w)
		}
	}
	return warnings
}

// FlatDDL returns all DDL statements across all namespaces.
func (r *PlanResult) FlatDDL() []string {
	var ddl []string
	for _, sc := range r.Changes {
		for _, tc := range sc.TableChanges {
			ddl = append(ddl, tc.DDL)
		}
	}
	return ddl
}

// FlatTableChanges returns all table changes across all namespaces.
func (r *PlanResult) FlatTableChanges() []TableChange {
	var tables []TableChange
	for _, sc := range r.Changes {
		tables = append(tables, sc.TableChanges...)
	}
	return tables
}

// SchemaChange is a namespace-level bundle. Engines emit at most one
// SchemaChange per namespace; OriginalFiles is captured once for that namespace
// and applies to every table/artifact change in the bundle.
type SchemaChange struct {
	Namespace string // MySQL schema, Vitess keyspace, Postgres schema
	// Shard identifies the shard this change targets within Namespace. A plan is
	// a slice of SchemaChange keyed by (Namespace, Shard): a sharded engine emits
	// one SchemaChange per changed shard, each carrying that shard's own
	// TableChanges, so shards that have drifted — e.g. one was offline during a
	// prior apply, or a change was canaried to a subset — can carry different
	// DDL. Non-sharded engines (Spirit) leave it zero, targeting the whole
	// namespace.
	Shard        Shard
	TableChanges []TableChange // Per-table DDL changes for this (Namespace, Shard)
	// Metadata contains engine-specific plan annotations, such as display diffs
	// or apply flags. It is not rollback input; rollback uses OriginalFiles.
	Metadata              map[string]string
	OriginalFiles         map[string]string // Declarative schema files and artifacts for this namespace before applying
	OriginalFilesCaptured bool              // True when OriginalFiles was captured, including an empty namespace
	// RollbackBlockers names the tables that kept OriginalFiles from being
	// captured, each with what it carries that a schema file cannot
	// describe. The plan still proceeds, but the apply it starts cannot be
	// rolled back, and the plan says so. Empty when OriginalFilesCaptured.
	RollbackBlockers []RollbackBlocker
}

// RollbackBlocker is one table whose live definition no schema file can
// describe, so the plan could not capture the namespace's original schema
// as a rollback baseline.
type RollbackBlocker struct {
	Table string
	// Reason says what the table carries that a schema file cannot
	// describe, such as "foreign keys are not supported in desired row
	// security".
	Reason string
}

// MetadataNeedsFinalizer is the plan change-metadata key ("true") an engine
// sets on a namespace's change when the namespace needs its group finalizer to
// run once every shard's DDL has landed, whether or not its VSchema changes.
// It is the scheduling signal for the finalizer; a VSchema change schedules one
// too, because applying the VSchema is finalizer work. Engines that finish a
// namespace's work in its DDL never set it.
const MetadataNeedsFinalizer = "needs_finalizer"

// MetadataVSchemaGeneratedOnly is the plan change-metadata key ("true") an
// engine sets beside vschema_changed when every difference in the namespace's
// VSchema is one the engine generates from the plan's own DDL, such as the
// entries and column lists of the tables the plan creates or alters. The
// VSchema is still written, but there is nothing hand-written to review, so
// the engine sends no rendered diff, and plan surfaces show the namespace as
// finalized after its DDL rather than as a VSchema change with no diff.
// Engines set it on every change of the namespace that reports VSchema work; a
// sharded namespace whose changes disagree renders without it. Display-only:
// no scheduling or safety gate reads it.
const MetadataVSchemaGeneratedOnly = "vschema_generated_only"

// NeedsFinalizer reports whether the engine asked for this change's namespace
// to be finalized after its DDL.
func (sc SchemaChange) NeedsFinalizer() bool {
	return sc.Metadata[MetadataNeedsFinalizer] == "true"
}

// ShardName returns the shard this change targets, trimmed of surrounding
// whitespace. Empty when the change targets the whole namespace.
func (sc SchemaChange) ShardName() string {
	return strings.TrimSpace(sc.Shard.Name)
}

// Sharded reports whether the change targets one shard of its namespace. A
// sharded engine plans one SchemaChange per changed shard, so the same table
// repeats across a keyspace's shards; a non-sharded change lists each
// statement once, and a table may legitimately appear more than once when its
// change is a multi-statement sequence.
//
// An engine that fans a change out to its shards behind one endpoint reports
// a whole-namespace change like a single-node engine does, so any repeated
// table in it is a statement sequence, never a per-shard repeat. Per-shard
// changes come from callers that scope a change to one shard — a shard-scoped
// dispatch, or a task that recorded the shard it ran on.
func (sc SchemaChange) Sharded() bool {
	return sc.ShardName() != ""
}

// Shard identifies a shard within a namespace for a sharded schema change. It is
// the zero value for non-sharded engines, where a SchemaChange targets the whole
// namespace.
type Shard struct {
	Name string // Shard name (e.g., "-80", "80-")
	// Placement names where this shard's copy runs, in the engine's own terms,
	// such as the host that serves it. An apply copies at most one shard per
	// placement at a time, so shards that share a host take turns instead of
	// contending for its resources. Empty places no limit. It is read at plan
	// time and only schedules work; it never changes what the plan applies.
	Placement string
}

// LintViolation represents a lint finding from schema analysis.
type LintViolation struct {
	Table    string // Table name affected
	Column   string // Column name if applicable
	Linter   string // Name of the linter (e.g., "unsafe", "primary_key")
	Message  string // Human-readable description
	Severity string // "warning" or "error"
	// Suggestion is the linter's own advice on what to change, empty when the
	// linter offers none.
	Suggestion string
	// Context holds the linter's structured facts about the finding, such as
	// the values a column takes across tables, keyed by the linter's own
	// names. A list value is joined with commas. Nil when it reports none.
	Context map[string]string
	// Namespace is the MySQL schema, Vitess keyspace, or Postgres schema the
	// finding was raised in, set when a plan covers more than one. A linter
	// compares tables only within one namespace, so findings from different
	// namespaces never describe the same tables.
	Namespace string
}

// TableSizeProbeTimeout bounds the plan-time table-size statistics probe.
// Size estimates are display-only, so a probe that cannot answer within this
// budget is abandoned and the plan proceeds without sizes — a slow or wedged
// statistics read must never extend plan latency past this bound.
const TableSizeProbeTimeout = 5 * time.Second

// TableChange describes a change to a single table within a SchemaChange namespace.
type TableChange struct {
	Table     string // Table name
	Operation ddl.StatementType
	DDL       string // The DDL statement

	// Unsafe change tracking
	IsUnsafe     bool   // True if this is a destructive/unsafe change
	UnsafeReason string // Human-readable reason (e.g., "DROP COLUMN removes data")

	// Execution-mode verdict: how the engine will run this statement at apply
	// time. Empty means the engine's default path. "blocked" means the engine
	// deterministically refuses the statement — the apply will fail, and the
	// plan surfaces that up front. "direct" means the database's direct
	// execution policy routes the refused statement to native DDL on the
	// target instead. Distinct from IsUnsafe, which flags a change the engine
	// *can* run but the operator must acknowledge.
	ExecutionMode string
	ModeReason    string // Engine's reason for any non-empty ExecutionMode verdict

	// CatalogOnly reports that the engine proved, against the live table,
	// that this change touches only the database's catalog: it reads and
	// writes no rows, so its cost does not grow with the table. False means
	// unproven, not that the change rewrites the table. Display only; the
	// engine's own verdicts decide what runs.
	CatalogOnly bool

	// EstimatedRows is the approximate number of rows in the table at plan
	// time, for display only. Sourced from engine statistics, which may be
	// stale — never an exact count and never a gate input. An engine that
	// aggregates a sharded target itself reports the sum across shards; an
	// engine that emits one SchemaChange per shard reports each shard's own
	// estimate and the core sums them into the namespace-level view. Nil when
	// no estimate is available (e.g. the table is being created, or statistics
	// could not be read). Several TableChanges for one table each carry that
	// table's full estimate, so a consumer aggregating across changes must
	// dedupe by table.
	EstimatedRows *int64
	// EstimatedBytes is the table's approximate on-disk footprint (data plus
	// indexes) at plan time, for display only. Same sourcing, aggregation, and
	// nil semantics as EstimatedRows.
	EstimatedBytes *int64
	// ShardCount is the number of shards this table change spans. Zero means
	// there is no shard count to render: the target is not sharded, or its
	// shard topology could not be read. The two are indistinguishable here, so
	// a renderer must omit the shard count on zero rather than assert the
	// table is unsharded.
	ShardCount int
	// LargestShardRows is the approximate row count of the largest single
	// shard, the biggest chunk a shard-at-a-time apply works through at once.
	// Nil when the target is not sharded, or when any planned shard has no row
	// estimate: the shard with no estimate could be the largest, so a maximum
	// over the others would name a smaller shard as the largest.
	LargestShardRows *int64
	// CollationChanges lists the existing columns whose collation this change
	// moves, so a reviewer can see what it does to how their values sort and
	// compare equal. Empty when the change re-collates no column, and for an
	// engine that does not report it.
	CollationChanges []CollationChange
	// Notes are facts about running this change that its DDL does not show,
	// for a reviewer to read beside it. Each note is one callout: its first
	// line is a short sentence, and each later line, after a line feed, is a
	// detail of it. Display only: nothing gates on them. Empty for most
	// changes, and for an engine that does not report any.
	Notes []string
	// Metadata carries what the engine recorded about this change at plan
	// time and needs back at apply time, keyed by names the engine owns. The
	// plan stores it with the change, and every path that hands the change to
	// the engine for apply passes it back unchanged. Empty when the engine
	// recorded nothing.
	//
	// An engine records only the identity of the objects the change acts on,
	// never a value that differs between two plans of the same objects, such
	// as a timestamp or a row estimate. SchemaBot relies on that: two plans
	// of one statement act on the same objects exactly when their records are
	// equal, so a confirmation given against one plan does not cover a
	// re-plan whose record differs.
	Metadata map[string]string
}

// RefusesFile reports whether the change stands for a schema file the engine
// could not plan as written: it is blocked, and the planner produced no
// statement for it. It runs nothing, and its reason says what to change.
func (c TableChange) RefusesFile() bool {
	return c.ExecutionMode == ExecutionModeBlocked && strings.TrimSpace(c.DDL) == ""
}

// CollationChange is one existing column a planned change moves onto another
// collation.
type CollationChange struct {
	Column string
	// From is the collation the column compares under now, and To the one it
	// compares under once the change applies. To is empty when the change
	// leaves the collation to a server default the plan cannot read.
	From, To string
	// Case says whether 'abc' and 'ABC' stop or start comparing equal, and
	// TrailingSpaces whether 'abc' and 'abc ' do.
	Case, TrailingSpaces ComparisonChange
	// CanMergeValues reports whether values that compare unequal now can
	// compare equal after the move, whether or not Case and TrailingSpaces
	// name the reason: collations also differ in how they weigh accents and
	// other characters. It is false only for a move onto a binary collation of
	// the same charset that does not start ignoring trailing spaces.
	CanMergeValues bool
	// UniqueIndexes names the primary key and unique indexes that cover the
	// column when CanMergeValues, since those are the indexes that reject
	// values once they compare equal.
	UniqueIndexes []string
}

// ComparisonChange is how a collation change moves one way values compare.
type ComparisonChange string

// ComparisonChange values. Sensitive means the difference is significant:
// values that differ only by it compare unequal.
const (
	ComparisonUnchanged          ComparisonChange = "unchanged"
	ComparisonBecomesSensitive   ComparisonChange = "becomes_sensitive"
	ComparisonBecomesInsensitive ComparisonChange = "becomes_insensitive"
	// ComparisonUnknown is reported when either collation is not known, or
	// its properties cannot be read. A consumer treats it as a possible change.
	ComparisonUnknown ComparisonChange = "unknown"
)

// Execution-mode verdicts recorded on a planned table change. The verdict
// answers "how will this statement actually run?" so operators learn about
// engine limitations at plan time instead of at apply time.
const (
	// ExecutionModeBlocked marks a statement the engine deterministically
	// refuses. An apply containing it will fail, and retrying cannot succeed
	// until whatever the reason names changes: the statement itself for an
	// unsupported shape, or the target's provisioning for a refusal such as
	// a missing grant.
	ExecutionModeBlocked = "blocked"

	// ExecutionModeDirect marks a statement the engine refuses but that the
	// database's direct execution policy routes to native DDL on the target
	// instead: it runs synchronously and blocks writes to the table while it
	// runs.
	ExecutionModeDirect = "direct"
)

// blockedCauseSeparator separates independent reasons for a blocked verdict.
// The double vertical line is readable in raw text, unlike a control character,
// and is unlikely to occur in natural refusal prose. It is also distinct from
// the semicolon separator used for clauses within one reason and survives the
// reason sanitizers used by rendering surfaces.
const blockedCauseSeparator = " ‖ "

// blockedCauseSeparatorRune is the character that makes the separator
// distinctive. Its presence anywhere in a cause is what would let the cause
// masquerade as several, so neutralization targets the rune, not only the
// space-padded separator.
const blockedCauseSeparatorRune = "‖"

// blockedStepSeparator separates, within one cause, what blocks the change
// from each step of its fix, so a surface can show the steps as a numbered
// list instead of one sentence that chains them.
const blockedStepSeparator = " ⁞ "

// blockedStepSeparatorRune is the character that makes the step separator
// distinctive. Like the cause separator, it is neutralized wherever it
// appears in composed prose, so only BlockedCauseWithSteps can make a step.
const blockedStepSeparatorRune = "⁞"

// SanitizeBlockedCause makes composed refusal prose safe to carry in
// ModeReason by replacing the reserved separator characters. Cause text
// embeds identifiers from the planner and the target database, which a
// schema author controls, so without this a table named after a separator
// would decode as extra causes or steps and could forge a refusal the engine
// never issued. Engines call this on every reason they compose, and
// BlockedCauseWithSteps applies it to each part, so a cause reaching
// BlockedCauses is exactly one cause with exactly the steps it was given.
func SanitizeBlockedCause(cause string) string {
	return strings.ReplaceAll(sanitizeCauseSeparator(cause), blockedStepSeparatorRune, ":")
}

// sanitizeCauseSeparator neutralizes the cause separator alone, leaving the
// step separators a cause was encoded with in place.
func sanitizeCauseSeparator(cause string) string {
	return strings.ReplaceAll(cause, blockedCauseSeparatorRune, "//")
}

// BlockedCauseWithSteps encodes one cause as what blocks the change and the
// steps of its fix, in the order they are taken. A surface lists the steps
// beneath the headline; a cause with no steps is the headline alone.
func BlockedCauseWithSteps(headline string, steps []string) string {
	parts := []string{strings.TrimSpace(SanitizeBlockedCause(headline))}
	for _, step := range steps {
		if step = strings.TrimSpace(SanitizeBlockedCause(step)); step != "" {
			parts = append(parts, step)
		}
	}
	return strings.Join(parts, blockedStepSeparator)
}

// BlockedCause is one decoded cause: what blocks the change, and the steps
// of its fix, if the engine gave them as steps.
type BlockedCause struct {
	Headline string
	Steps    []string
}

// DecodeBlockedCause splits one cause from BlockedCauses into its headline
// and steps.
func DecodeBlockedCause(cause string) BlockedCause {
	parts := splitNonEmptyTrimmed(cause, blockedStepSeparator)
	if len(parts) == 0 {
		return BlockedCause{}
	}
	decoded := BlockedCause{Headline: parts[0]}
	if len(parts) > 1 {
		decoded.Steps = parts[1:]
	}
	return decoded
}

// BlockedCauseText is one cause as plain text for an error message: the
// headline, then each step on its own numbered line under indent.
func BlockedCauseText(cause, indent string) string {
	decoded := DecodeBlockedCause(cause)
	var b strings.Builder
	b.WriteString(decoded.Headline)
	for i, step := range decoded.Steps {
		fmt.Fprintf(&b, "\n%s%d. %s", indent, i+1, step)
	}
	return b.String()
}

// BlockedCauseTexts is BlockedCauseText for each of a reason's causes.
func BlockedCauseTexts(causes []string, indent string) []string {
	texts := make([]string, 0, len(causes))
	for _, cause := range causes {
		texts = append(texts, BlockedCauseText(cause, indent))
	}
	return texts
}

// JoinBlockedCauses encodes independent blocked causes in ModeReason. Each
// cause has its cause separator neutralized, so it decodes as the single
// cause it was given as, with the steps it was encoded with.
func JoinBlockedCauses(causes []string) string {
	clean := make([]string, 0, len(causes))
	for _, cause := range causes {
		if cause = strings.TrimSpace(sanitizeCauseSeparator(cause)); cause != "" {
			clean = append(clean, cause)
		}
	}
	return strings.Join(clean, blockedCauseSeparator)
}

// BlockedCauses decodes the independent causes carried by ModeReason. The
// separator is reserved: producers neutralize it with SanitizeBlockedCause
// before a cause enters ModeReason, so each decoded element is one cause.
func BlockedCauses(reason string) []string {
	if strings.TrimSpace(reason) == "" {
		return nil
	}
	return splitNonEmptyTrimmed(reason, blockedCauseSeparator)
}

func splitNonEmptyTrimmed(value, separator string) []string {
	parts := strings.Split(value, separator)
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			clean = append(clean, part)
		}
	}
	return clean
}

// CopyDisposition is what applying a plan will do with work an earlier schema
// change already did on the target and left behind — for engines that copy a
// table, the partly filled copy and the checkpoint describing it.
type CopyDisposition string

const (
	// CopyNone means the target holds no unfinished work for any table in the
	// plan. This is the ordinary case and is not surfaced.
	CopyNone CopyDisposition = "none"

	// CopyAdopt means applying continues the existing work rather than
	// repeating it. Nothing is destroyed, so it is disclosed and proceeds.
	CopyAdopt CopyDisposition = "adopt"

	// CopyDiscard means applying destroys the existing work and starts the
	// affected tables over. The cost is everything the earlier schema change
	// had done, which can be days of copying.
	CopyDiscard CopyDisposition = "discard"
)

// Discard reasons, kept distinct because they call for different operator
// advice: a plan that drifted from the copy's own batch can be restored, an
// expired checkpoint cannot, and a partial copy is not the operator's doing at
// all.
const (
	// DiscardStatementDiffers means the existing work was done for a different
	// set of statements than this plan will run, so the engine will not
	// continue it.
	DiscardStatementDiffers = "statement_differs"

	// DiscardCheckpointExpired means the statements match but the engine's
	// record of the existing work is too old to resume from.
	DiscardCheckpointExpired = "checkpoint_expired"

	// DiscardCopyIncomplete means the existing work covers only some of the
	// tables this plan changes. An engine that continues work continues all of
	// it or none, so the tables that did get copied are destroyed along with the
	// ones that never started.
	DiscardCopyIncomplete = "copy_incomplete"
)

// ExistingCopy is unfinished work an earlier schema change left on the target
// that applying this plan will either continue or destroy. It never carries
// CopyNone: a plan that destroys nothing reports no ExistingCopy at all.
type ExistingCopy struct {
	// Namespace names the target the work sits on, as the engine that read it
	// addresses that target. An engine planning each namespace separately
	// reports one ExistingCopy per namespace that holds any. Where several
	// namespaces share one target — schema subdirectories dividing a single
	// connection-scoped database only logically — the engine reads that target
	// once and this names the database it read, not the subdirectory the change
	// came from. Either way it names something an operator can go and look at,
	// which is what a disclosure has to do; it is not a key to group or route
	// on.
	Namespace string
	// Disposition is what applying will do with the existing work.
	Disposition CopyDisposition
	// Reason names why a discard cannot be avoided by applying as planned.
	// Empty for an adopt.
	Reason string
	// Tables are the tables in this plan that already hold unfinished work.
	Tables []string
	// Age is how long ago the engine last recorded progress on it. Zero when
	// the engine has no record to resume from, which is itself a discard.
	Age time.Duration
	// Statement is the schema change this work was started for, verbatim as
	// the engine recorded it. Empty when the engine has no record of it, which
	// is itself a reason the work cannot be resumed.
	//
	// It is what makes a statement-drift discard answerable rather than just
	// announced: a surface can say which change the work belongs to, so an
	// operator told "the schema change differs from the one that started it"
	// can see what it differs from and decide whether to restore it. For an
	// adopt it repeats the plan and says nothing new, so a surface renders it
	// only where the two disagree.
	Statement string
}

// Engine metadata keys carrying the direct execution policy from config
// surfaces (server config, embedder assemblers) to an engine via request
// credentials. Exported so producers and consumers share one spelling and
// cannot drift on the key strings.
const (
	// MetadataDirectExecution enables direct execution ("true") for ALTER
	// statements the engine deterministically refuses. Absent or "false"
	// leaves refused statements blocked.
	MetadataDirectExecution = "direct_execution"

	// MetadataDirectExecutionMaxTableRows bounds direct execution by the
	// target table's row count. An enabled policy carries exactly one of this
	// bound and the byte bound, so a native table rebuild can never run
	// unbounded. When present it must be a positive integer.
	MetadataDirectExecutionMaxTableRows = "direct_execution_max_table_rows"

	// MetadataDirectExecutionMaxTableBytes bounds direct execution by the
	// target table's on-disk footprint, data plus indexes, in bytes. Optional;
	// when present it must be a positive integer, and the row bound must be
	// absent. A statement runs directly when the table is within the bound
	// the policy sets; a table whose size cannot be determined stays blocked.
	MetadataDirectExecutionMaxTableBytes = "direct_execution_max_table_bytes"

	// MetadataDirectExecutionLockAcquisitionTimeoutSeconds bounds, in whole
	// seconds, how long each direct statement waits to acquire its locks
	// before failing with a retryable busy-table error instead of queueing
	// on the table's lock indefinitely. Optional; engines apply their
	// default when the key is absent.
	MetadataDirectExecutionLockAcquisitionTimeoutSeconds = "direct_execution_lock_acquisition_timeout_seconds"
)

// DirectExecutionSettings is a direct execution policy in the shape the
// metadata keys above carry it. Zero-valued optional bounds state nothing.
type DirectExecutionSettings struct {
	Enabled                       bool
	MaxTableRows                  int64
	MaxTableBytes                 int64
	LockAcquisitionTimeoutSeconds int64
}

// DirectExecutionMetadata renders a direct execution policy into the metadata
// keys above. It is the one place the policy becomes metadata, so the server
// config that states it, the wire that forwards it to the target that runs
// the statement, and an apply's durable record of the policy it was admitted
// under all spell the keys identically — a plan's verdict and the apply that
// acts on it cannot disagree because one surface omitted a key.
//
// A disabled policy renders the enabled key as false rather than rendering
// nothing. Both leave a refused statement blocked on the engine that reads
// them, but only the explicit key distinguishes an opt-out from a caller that
// stated no policy at all — and a surface that cannot tell those apart
// overlays its own grant onto the opt-out. A lock timeout of zero renders
// nothing, leaving the engine's own default in effect.
//
// Both size bounds are optional, and each renders whenever it is non-zero,
// negative included: a surface that could not read a stored bound records it
// as negative, and the engine must see that value to refuse it, where omitting
// it would quietly change the policy the apply was admitted under. An enabled
// policy with neither bound, or with both, renders as stated, and the engine
// refuses it.
func DirectExecutionMetadata(s DirectExecutionSettings) map[string]string {
	if !s.Enabled {
		return map[string]string{MetadataDirectExecution: "false"}
	}
	md := map[string]string{MetadataDirectExecution: "true"}
	if s.MaxTableRows != 0 {
		md[MetadataDirectExecutionMaxTableRows] = strconv.FormatInt(s.MaxTableRows, 10)
	}
	if s.MaxTableBytes != 0 {
		md[MetadataDirectExecutionMaxTableBytes] = strconv.FormatInt(s.MaxTableBytes, 10)
	}
	if s.LockAcquisitionTimeoutSeconds > 0 {
		md[MetadataDirectExecutionLockAcquisitionTimeoutSeconds] = strconv.FormatInt(s.LockAcquisitionTimeoutSeconds, 10)
	}
	return md
}

// DirectExecutionKeys are the metadata keys carrying the policy. They move as
// one: a surface that states any of them states the whole policy, so a
// default from elsewhere is never merged in to supply the bound a grant left
// out.
func DirectExecutionKeys() []string {
	return []string{
		MetadataDirectExecution,
		MetadataDirectExecutionMaxTableRows,
		MetadataDirectExecutionMaxTableBytes,
		MetadataDirectExecutionLockAcquisitionTimeoutSeconds,
	}
}

// ApplyRequest contains the input for starting a schema change.
// On first apply, set the resume context to group related DDL.
// On resume after restart, pass the full ResumeState from storage.
type ApplyRequest struct {
	PlanID string // Plan being executed (for tracing and apply→plan linkage)
	// ApplyIdentifier names the apply this request drives, the same identifier
	// on every attempt and resume of it. An engine that leaves durable records
	// on the target about work it did, such as which tables it quarantined,
	// keys them by it so a later attempt in another process can recognize its
	// own work. Empty when the caller drives no stored apply.
	ApplyIdentifier string
	// OriginApplyIdentifier names the apply as the control plane that admitted
	// it names it, when a data plane drives it under an apply of its own. Each
	// data plane mints its own ApplyIdentifier, so this is the one name every
	// target of the apply shares: an engine derives from it the identifiers a
	// person uses to act on the same work across all of them, such as a
	// dropped table's drop ID. Empty when ApplyIdentifier is itself the
	// origin, as it is when one server admits and drives the apply.
	OriginApplyIdentifier string
	// CanonicalSchemas maps each physical schema this target names differently
	// from the schema repository (schema overrides) to the repository's name
	// for it. An engine derives identifiers that must agree across targets,
	// such as a dropped table's drop ID, from the repository's name, so
	// targets whose physical schemas embed a region or environment still
	// agree. Empty when every schema is named as the repository names it.
	CanonicalSchemas map[string]string
	Database         string             // Target database
	Changes          []SchemaChange     // Per-namespace changes to apply (DDL + files from plan)
	TargetShards     []string           // Optional shard selector for sharded engines
	SchemaFiles      schema.SchemaFiles // Full declarative schema files (for engines that apply whole files)
	Options          map[string]string  // Options like "defer_cutover", "skip_revert"
	ResumeState      *ResumeState       // Fresh context or full resume state after restart
	Credentials      *Credentials       // Resolved credentials (from discovery)

	// IgnoreTables lists the live tables the plan was reviewed under the
	// ignore_tables config withholding (see PlanRequest.IgnoreTables). An engine
	// that compares a target's live schema against SchemaFiles during apply
	// leaves these tables out of the comparison, as the plan did.
	IgnoreTables []string

	// Logger is an optional logger scoped to this schema change, already bound with
	// the caller's triage identity (apply id, repo, PR, environment). Engines
	// use it for every log line about this schema change so engine lines stay
	// filterable by the same identity as the drive logs. Nil falls back to
	// the engine's configured logger.
	Logger *slog.Logger

	// OnStateChange is called by the engine to persist ResumeState at key milestones
	// during Apply (e.g., after branch creation, after deploy request creation).
	// This enables crash recovery: if the driver dies mid-Apply, the tern layer can
	// resume from the last persisted state instead of starting over.
	// Nil means no persistence (state is only returned at the end of Apply).
	// The returned error reports whether the state was durably saved, so an
	// engine never relies on a record that did not land.
	OnStateChange func(state *ResumeState) error

	// OnEvent is called by the engine to emit structured lifecycle events during Apply.
	// These events are recorded in apply_logs so operators can see intermediate progress
	// (e.g., branch created, DDL applied, deploy request opened). Nil means no event
	// recording — the engine still logs via slog regardless.
	OnEvent func(event ApplyEvent)
}

// ApplyOptionReattachOnly is the ApplyRequest option a resume sets, to "true",
// when the engine may only reattach to work that has already started. The
// resume sets it when its re-plan found the target drifted from the reviewed
// plan but kept a task because its stored resume state names engine work
// (RV-1). An engine whose resume would otherwise start recorded work that never
// began refuses it permanently instead.
const ApplyOptionReattachOnly = "reattach_only"

// ApplyEvent represents a structured lifecycle event emitted by an engine during Apply.
// Mirrors the OldState/NewState convention from storage.ApplyLog.
type ApplyEvent struct {
	Message  string            // Human-readable description (e.g., "Branch schemabot-mydb-123 created")
	Metadata map[string]string // Structured data (e.g., branch name, deploy request URL)

	// NewState is the apply state this event transitions to (e.g., state.Apply.ApplyingBranchChanges).
	// Empty means the event is informational and does not trigger a state transition.
	// Set by the engine; the tern layer derives OldState from the current apply record.
	NewState string
}

// FlatDDL returns all DDL statements across all namespaces in the apply request.
func (r *ApplyRequest) FlatDDL() []string {
	var ddl []string
	for _, sc := range r.Changes {
		for _, tc := range sc.TableChanges {
			ddl = append(ddl, tc.DDL)
		}
	}
	return ddl
}

// ResumeState contains the state needed to resume a schema change after restart.
// This is stored in the task table and passed to Apply() on resume.
// Engine-specific data (branch names, deploy request IDs, etc.) goes in Metadata.
type ResumeState struct {
	MigrationContext string // Groups related DDL operations for progress tracking
	Metadata         string // Engine-specific state (opaque JSON, interpreted only by the engine)
}

// ApplyResult contains the result of starting a schema change.
type ApplyResult struct {
	Accepted    bool         // True if schema change was accepted
	Message     string       // Human-readable status message
	ResumeState *ResumeState // State for polling progress and resuming after restart
}

// ProgressRequest contains the input for checking schema change status.
type ProgressRequest struct {
	Database    string       // Target database (engines track by database)
	ResumeState *ResumeState // State for querying progress
	Credentials *Credentials // Resolved credentials (from discovery)
}

// ProgressResult contains the current schema change status.
type ProgressResult struct {
	State        State  // Current state
	Progress     int    // 0-100 percent complete
	Message      string // Human-readable status
	ErrorMessage string // Error details when State is StateFailed
	Retryable    bool   // True when a failed progress result can be retried
	Tables       []TableProgress
	ResumeState  *ResumeState // Updated resume state (engines may update MigrationContext/Metadata during polling)

	// ResumedFromCheckpoint reports that this run reattached to a durable
	// checkpoint left by an earlier run rather than starting the copy from
	// scratch, so preserved progress can be told apart from a fresh restart.
	// False for engines without checkpoint resume.
	ResumedFromCheckpoint bool

	// TargetHeld reports that a failed result is the engine being refused the
	// target because another run holds it (ErrTargetHeld), not the schema
	// change failing. The drive waits for the holder instead of recording a
	// failure.
	TargetHeld bool

	// NoSessionAffinity reports that a failed result is the engine finding
	// that its connection to the target does not keep one database session,
	// as behind a transaction-mode pooler, so a lock or a session setting it
	// relied on did not survive from one statement to the next. Retrying
	// through the same endpoint finds the same pooler; the caller points the
	// connection at a direct session endpoint instead.
	NoSessionAffinity bool

	// Metadata carries engine-specific display fields for the progress response
	// (e.g. PlanetScale branch_name, deploy_request_url, is_instant). It lets the
	// engine surface structured status to the renderer without core decoding the
	// opaque ResumeState.Metadata or reading an engine-specific side table.
	//
	// The driver persists Metadata on the apply operation whenever it differs
	// from the last persisted value, so it is also the durable read model the
	// API serves once the engine is no longer polled. Engines must keep it
	// stable between polls while the underlying position is unchanged: a
	// value that moves on every poll (wall-clock elapsed time, a timestamp)
	// defeats the change detection and turns every poll into a storage write.
	Metadata map[string]string

	// PerShardProgressUnavailable is set by sharded engines when a progress poll
	// cannot produce per-shard/row-copy progress, carrying a machine-readable
	// reason (one of the PerShardUnavailable* constants). Empty means per-shard
	// progress was available (or the engine has no per-shard concept). The drive
	// surfaces this once per apply so an operator sees the degraded visibility in
	// Datadog without enabling debug logging.
	PerShardProgressUnavailable string

	// MovedCopies lists every table this schema change has moved into the
	// target's pending drops quarantine so far, oldest first, including the
	// copies an earlier attempt of the same apply moved that a replay found
	// in place. Empty when the schema change moved nothing, and for engines
	// without a quarantine.
	MovedCopies []MovedCopy
}

// Reasons a sharded engine could not report per-shard/row-copy progress for a
// progress poll, carried in ProgressResult.PerShardProgressUnavailable.
const (
	// PerShardUnavailableNoVtgateDSN means the target resolved without a vtgate
	// DSN, so SHOW VITESS_MIGRATIONS cannot be queried. This persists for the
	// whole apply — a target-resolution gap (missing vtgate endpoint).
	PerShardUnavailableNoVtgateDSN = "no_vtgate_dsn"
	// PerShardUnavailableNoChangeContext means no schema change context
	// identifier is known for the deploy yet, so per-shard rows cannot be
	// correlated to this apply. Transient during setup/recovery.
	PerShardUnavailableNoChangeContext = "no_change_context"
	// PerShardUnavailableNoShardRows means the per-shard query ran but returned
	// no rows for this schema change while the apply was active. Can occur
	// transiently at the start of the copy phase, before shard rows register.
	PerShardUnavailableNoShardRows = "no_shard_rows"
)

// TableProgress tracks progress for a single table.
type TableProgress struct {
	Namespace  string // Schema/keyspace name when the engine can distinguish it
	Table      string // Table name
	State      string // "pending", "copying", "ready", "complete", "failed"
	Progress   int    // 0-100 percent
	RowsCopied int64  // Actual rows copied
	RowsTotal  int64  // Total rows to copy
	ETASeconds int64  // Estimated seconds remaining
	// Checksum phase progress: rows verified so far and the total to verify.
	// Populated while the table is checksumming (verifying copied data), 0 otherwise.
	ChecksumRowsChecked int64
	ChecksumRowsTotal   int64
	// Throttled reports that the engine's throttler is currently pausing the
	// phase this table's work is in (the row copy or the checksum verification), so
	// stalled row counts read as a deliberate pause rather than a hang. False
	// in phases nothing paces, and cleared when the pause lifts.
	Throttled bool
	// ThrottleReason names the signal pausing the work, for display only
	// (e.g. "replica-lag 5s >= 2s"). Empty when Throttled is false or the
	// engine cannot explain the pause.
	ThrottleReason string
	Shards         []ShardProgress // Per-shard breakdown (for Vitess)
	IsInstant      bool            // True if using instant DDL
	// ProgressDetail is a free-text note an engine may attach to a table, such
	// as a summary line from before per-table progress exists or a marker that
	// a statement ran as native DDL outside the runner. It stops at the engine
	// boundary: nothing parses it, the drive writes task rows that carry no
	// detail column, and so it reaches no operator surface.
	ProgressDetail string
	DDL            string     // The DDL statement being applied
	StartedAt      *time.Time // When execution actually began (from engine, e.g., SHOW VITESS_MIGRATIONS started_timestamp)
	CompletedAt    *time.Time // When execution completed (from engine)
}

// ShardProgress tracks progress for a single shard.
type ShardProgress struct {
	Shard           string // Shard name (e.g., "-80", "80-")
	State           string // Migration state
	Progress        int    // 0-100 percent
	RowsCopied      int64
	RowsTotal       int64
	ETASeconds      int64
	CutoverAttempts int // Number of cutover attempts (0 if never attempted)
}

// State represents the overall schema change state.
type State string

const (
	StatePending           State = "pending"
	StateRunning           State = "running"
	StateWaitingForDeploy  State = "waiting_for_deploy"
	StateWaitingForCutover State = "waiting_for_cutover"
	StateCuttingOver       State = "cutting_over"
	StateRevertWindow      State = "revert_window"
	StateReverting         State = "reverting"
	StateCompleted         State = "completed"
	StateFailed            State = "failed"
	StateStopped           State = "stopped"
	StateCancelled         State = "cancelled"
	StateReverted          State = "reverted"
)

// MessageApplyingVSchema is the engine progress message emitted during the
// VSchema application phase of a deploy. Used to detect VSchema task transitions.
const MessageApplyingVSchema = "Applying VSchema changes"

// IsTerminal returns true if this is a final state.
func (s State) IsTerminal() bool {
	switch s {
	case StateCompleted, StateFailed, StateStopped, StateCancelled, StateReverted:
		return true
	}
	return false
}

// ControlRequest is used for Stop/Start/Cutover/Revert/SkipRevert operations.
type ControlRequest struct {
	Database    string       // Target database (engines track by database)
	ResumeState *ResumeState // State for querying progress
	Credentials *Credentials // Resolved credentials (from discovery)
}

// ControlOperation names the control action that will consume a ResumeState.
// Engines can use this to validate opaque metadata before a caller attempts an
// operation that would otherwise fail later against the backing service.
type ControlOperation string

const (
	ControlStop       ControlOperation = "stop"
	ControlCancel     ControlOperation = "cancel"
	ControlStart      ControlOperation = "start"
	ControlCutover    ControlOperation = "cutover"
	ControlRevert     ControlOperation = "revert"
	ControlSkipRevert ControlOperation = "skip_revert"
)

// ControlResumeValidator is an optional interface for engines whose resume
// metadata has operation-specific readiness requirements. The tern layer owns
// loading persisted data; engines own the meaning of ResumeState.Metadata.
type ControlResumeValidator interface {
	ValidateControlResumeState(operation ControlOperation, state *ResumeState) error
}

// ControlResult is the response from control operations.
type ControlResult struct {
	// Accepted reports whether the engine took the operation on. False is a
	// terminal refusal of this request, with Message as the reason: callers
	// resolve the request as refused and do not send it again. The one
	// exception is the drive's own automatic cutover, which no operator
	// request waits on: it counts a refusal as a failed attempt and sends the
	// cutover again up to its consecutive-failure bound. An engine that
	// cannot act yet but expects to once its backend catches up must return a
	// NotReadyError instead, which callers send again on a later tick.
	Accepted bool
	// Message is the engine's explanation of its answer. When Accepted is
	// false it is the reason shown to the operator.
	Message     string
	ResumeState *ResumeState
	// Metadata carries display fields the operation produced, in the same
	// form as ProgressResult.Metadata. A stop that took effect reports here
	// how long the stopped change can wait and still resume (see
	// apitypes.ParseResumeWindow); the caller persists it on the apply
	// operation, since the engine is no longer polled once the change stops.
	Metadata map[string]string
}

// EncodeResumeState serializes a ResumeState to JSON for storage in Task.EngineMigrationID.
// Returns empty string for nil input.
func EncodeResumeState(rs *ResumeState) (string, error) {
	if rs == nil {
		return "", nil
	}
	data, err := json.Marshal(rs)
	return string(data), err
}

// DecodeResumeState deserializes a ResumeState from Task.EngineMigrationID.
// Returns nil for empty strings and for Spirit's plain-string migration UUIDs
// (which aren't valid JSON or lack PlanetScale fields).
func DecodeResumeState(encoded string) *ResumeState {
	if encoded == "" {
		return nil
	}
	var rs ResumeState
	if err := json.Unmarshal([]byte(encoded), &rs); err != nil {
		return nil
	}
	if rs.MigrationContext == "" && rs.Metadata == "" {
		return nil
	}
	return &rs
}

// Config holds common configuration for engines.
type Config struct {
	// PlanetScale-specific
	PSTokenName    string // Service token name
	PSTokenValue   string // Service token value
	PSOrganization string // PlanetScale organization

	// Vitess-specific
	VTGateDSN string // DSN for vtgate (for vitess_migrations queries)

	// Timeouts
	BranchTimeout time.Duration // Timeout for branch creation/readiness
	DeployTimeout time.Duration // Timeout for deploy operations
}
