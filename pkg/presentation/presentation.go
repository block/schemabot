// Package presentation derives the user-facing rollup for a multi-deployment
// apply from its apply_operations rows. It is surface-agnostic: the PR comment
// renderer and the Admin CLI both build their output from the same Apply model,
// so the aggregate header, per-deployment labels, ordering context, and default
// expand/collapse are computed once and rendered identically everywhere.
//
// The derivation adds no persisted state. Labels such as "halted",
// "paused — <deployment> failed. Release or stop the rollout", "ready for cutover — held,
// <deployment> failed", and "queued — next in order" exist only here; they are
// projections of (operation state, earlier-sibling states, resolved order,
// cutover_policy, on_failure, release latch). The ordering context is derived
// from the same gate FindNextApplyOperation evaluates, so the presentation never
// contradicts what the operator will actually claim next.
//
// Apply.Deployments has one entry per rollout member, not per operation: a
// target whose rollout runs table by table folds its rows into one member. A
// caller reaches a member's operations through Deployment.Rows and
// Deployment.Row, never by the member's index.
//
// Vocabulary is deployment-facing only — the model never exposes the internal
// "apply_operation" term.
package presentation

import (
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
)

// Operation is the minimal, surface-neutral input the derivation needs for one
// deployment of an apply. Callers map their own rows (storage.ApplyOperation for
// the operator/webhook path, an API response for the CLI path) into this shape,
// resolving the two rollout-policy booleans at the boundary so the derivation
// stays free of storage and wire types.
type Operation struct {
	// Deployment is the deployment name this operation targets.
	Deployment string

	// Target is the address this operation runs against within its deployment.
	// One deployment can address several targets, in which case the deployment
	// name alone labels two different rollout members identically — the
	// derivation resolves an unambiguous name for each member from the two
	// together (see routing.DisplayNames).
	Target string

	// State is the canonical operation state (state.ApplyOperation, == state.Apply).
	State string

	// OperationKey, Work, Finalizer and NeverStarted carry the stored row's
	// key, kind and whether a driver ever claimed it. The aggregate reads them
	// through state.RolloutChildren, the same rules the stored derivation
	// applies, so a finalizer its own failed work orphaned, or a stop that
	// caught a row before it started, settles the header exactly as it
	// settles applies.state. Left zero, a row orphans nothing and counts as
	// possibly started, which holds the rollout open rather than settling it.
	OperationKey string
	Work         bool
	Finalizer    bool
	NeverStarted bool

	// AlreadyConverged carries the stored row's mark that its target already
	// held the change when the apply was created, so nothing ran there.
	AlreadyConverged bool

	// RolloutStep is the table step the row runs when the rollout runs table
	// by table, numbered from 1, and 0 for a row that runs its member's whole
	// change. A target's stepped rows read as one member, and TableSteps
	// counts a deployment's steps.
	RolloutStep int

	// Barrier is true when the operation's cutover_policy is "barrier" (resolved
	// by the caller from storage.CutoverPolicyBarrier). Under barrier an earlier
	// sibling stops blocking a later copy once it reaches the cutover barrier or
	// succeeds; under rolling only a completed earlier sibling stops blocking.
	Barrier bool

	// Parallel is true when the operation's cutover_policy is "parallel" (resolved
	// by the caller from storage.CutoverPolicyParallel). Under parallel the copy
	// phase has no earlier-sibling ordering — every deployment copies
	// concurrently from the start — so a pending operation is never shown
	// waiting for an earlier sibling, and a cancelled or reverted one does not
	// hold it. Failure admission still applies: a terminal-failed earlier
	// sibling holds it (halted, or paused under on_failure=pause) unless the
	// policy continues past the failure. Cutover ordering is unchanged (it is
	// strict-complete and policy-independent), so a parked parallel operation
	// still waits for earlier cutovers exactly like barrier. Barrier and Parallel
	// are mutually exclusive: the caller derives each from the same stored policy.
	Parallel bool

	// CopyMember names the rollout member a shard row belongs to, empty when
	// the row is a member of its own. The claim gate starts the copies of one
	// member's shards in parallel and holds them back only at the apply's
	// driver cap, so an earlier row of the same member never orders this
	// row's copy start: a pending row reads as waiting for or halted behind
	// only rows of other members, and as queued when none of those come
	// before it. A failed shard of the same member is the exception, since
	// the claim holds the member's unstarted shards behind it
	// (sameMemberFailure). Cutover ordering is unchanged.
	CopyMember string

	// ContinueOnFailure is true only when the operation's on_failure policy is
	// exactly "continue". A terminal-failed earlier sibling no longer blocks
	// later deployments and the aggregate is held running_degraded past the
	// failure; halt, pause, empty, and any unrecognized value must be false so
	// the projection fails closed.
	ContinueOnFailure bool

	// PauseOnFailure is true only when the operation's on_failure policy is
	// exactly "pause". A terminal-failed earlier sibling holds later deployments
	// for a human (rendered paused) until the rollout is released; once released
	// the failure is treated like continue (see Released).
	PauseOnFailure bool

	// Released is true when a release control request has latched the apply open
	// (the caller resolves it from storage.ApplyControlRequest.ReleasesPausedRollout
	// at the boundary). It only has meaning alongside PauseOnFailure: a released
	// pause behaves like continue, so the held siblings proceed and the aggregate
	// runs degraded instead of paused. A failed release does not latch, so it
	// leaves Released false (fail-closed).
	Released bool

	// Retrying is true when a task under the row is retrying a failure the
	// drive is riding out while the row itself still reads running. The
	// cutover claim holds a later member's cutover on that task evidence, so
	// the derivation reads it through holdState to agree with the claim.
	Retrying bool

	// CopiesNoRows is true when none of the row's table changes copies rows
	// (ChangeCopiesRows): a CREATE TABLE, a DROP TABLE or an instant ALTER.
	// A running row then reads as applying rather than as copying a table.
	// Left false, a running row reads as copying, the label a change that may
	// copy has always carried.
	CopiesNoRows bool

	// Error is the operation's error detail, set when State is failed.
	Error string

	// ExternalID and ExternalOperationID are the data-plane apply and
	// operation this operation runs as, for an operator to look up when it
	// needs attention.
	ExternalID          string
	ExternalOperationID string

	// EndedBy is set on a failed row that did not fail on its own: it waited
	// at a deferred cutover that another row's end meant could never run, so
	// SchemaBot stopped it, saved its copy, and failed it for that row. It
	// names the row that ended, and reads as stopped at cutover rather than
	// failed.
	EndedBy *OperationRef

	// endedByName is the member name EndedBy resolves to, set by Derive.
	endedByName string
}

// continuesPastFailure reports whether a terminal-failed earlier sibling stops
// blocking this deployment: on_failure=continue, or on_failure=pause once the
// rollout is released. Mirrors the claim predicate's released-failure exemption.
func (o Operation) continuesPastFailure() bool {
	return o.ContinueOnFailure || (o.PauseOnFailure && o.Released)
}

// holdState is the state the cutover hold rule reads for this row: its own
// state when that already holds, otherwise failed_retryable while one of its
// tasks retries a failure. It mirrors storage.ApplyOperation.CutoverHoldState.
func (o Operation) holdState() string {
	if o.Retrying && !holdsCutover(o.State, false) {
		return state.ApplyOperation.FailedRetryable
	}
	return o.State
}

// runningLabel names a running row: copying its table, or applying a change
// that copies no rows.
func runningLabel(copiesNoRows bool) string {
	if copiesNoRows {
		return RunningApplying
	}
	return "running table copy"
}

// pausesOnFailure reports whether a terminal-failed earlier sibling holds this
// deployment paused for a human: on_failure=pause and not yet released.
func (o Operation) pausesOnFailure() bool {
	return o.PauseOnFailure && !o.Released
}

// PresentationState is the semantic, render-time status of one deployment. It is
// richer than the raw operation state because the same state means different
// things depending on a deployment's earlier siblings (a pending operation may
// be next in order, waiting on an earlier copy, or halted by an earlier
// failure). Surfaces may switch on this for their own styling; Label/Emoji/Open
// carry the ready-to-render projection.
type PresentationState int

const (
	StateUnknown PresentationState = iota
	StateCompleted
	StateRunningCopy
	StateReadyForCutoverNext
	StateReadyForCutoverWaiting
	StateCuttingOver
	StateQueuedNext
	StateWaiting
	StateHalted
	StatePaused
	StateFailed
	StateRetrying
	StateStopped
	StateRevertWindow
	StateCancelled
	StateReverted
	// StateAlreadyApplied is a member whose target already held the change
	// when the apply was created, so nothing ran there. It is neither a
	// completed rollout member nor one still to report.
	StateAlreadyApplied
	// StateResuming is a stopped member a start has claimed again; its drive
	// is picking the work back up.
	StateResuming
	// StateStoppedAtCutover is a member SchemaBot stopped at a deferred
	// cutover once another member's failure meant the cutover could never
	// run. Its copy is saved for a new apply to resume.
	StateStoppedAtCutover

	// presentationStateCount is one past the last state, so a test can visit
	// every state and fail when a new one has no histogram category.
	presentationStateCount
)

// Deployment is the derived presentation for one deployment of the apply.
type Deployment struct {
	// Deployment is the deployment name.
	Deployment string

	// Target is the address this member runs against within its deployment.
	Target string

	// Name is the operator-facing identity of this member: the deployment name
	// on its own, or deployment/target when the deployment addresses several
	// targets in this apply and the deployment name would not tell its members
	// apart. Surfaces label a member with this rather than with Deployment, and
	// labels that reference another member (waiting for, halted by) name it the
	// same way.
	Name string

	// State is the raw operation state it was derived from.
	State string

	// Presentation is the semantic render-time status (see PresentationState).
	Presentation PresentationState

	// Label is the operator-facing summary, including any referenced deployment
	// (e.g. "ready for cutover — held, payments-eu failed", "halted —
	// payments-us failed"). It carries no progress percentage — fine-grained copy progress is
	// joined from the operation's tasks by the renderer (see the design note's
	// phase-source section).
	Label string

	// Emoji is the status glyph for the summary line.
	Emoji string

	// Open is the default expand/collapse for a details section: active or
	// problematic deployments default open, completed/queued default collapsed.
	Open bool

	// Error is the operation's error detail when it failed, for the renderer to
	// surface in the failed deployment's section.
	Error string

	// ExternalID and ExternalOperationID are the data-plane apply and
	// operation the member runs as. They are carried on the member, beside
	// its state and error, so a surface that names a member needing attention
	// reads its identifiers from the same row rather than pairing two lists.
	ExternalID          string
	ExternalOperationID string

	// NeverStarted is whether no driver ever claimed the member's operation.
	NeverStarted bool

	// AlreadyConverged is whether the member's operation was recorded as a
	// target that already held the change when the apply was created.
	AlreadyConverged bool

	// EndedBy names the member whose failure stopped this one at the
	// cutover, when its status is StateStoppedAtCutover. Empty when that
	// member is not among the apply's operations.
	EndedBy string

	// Rows are the indexes, into the operations Derive was given, of the rows
	// this member's work spans, in input order. Row is the one that speaks for
	// the member, most in need of an operator first: a surface that renders a
	// member's own identifiers reads them from that row.
	Rows []int
	Row  int
}

// NextActionKind is the semantic operator action the aggregate suggests. The
// derivation deliberately emits a semantic action plus its target deployment
// rather than a CLI command string, so each surface formats the actual verb and
// flags (and the verb set stays owned by the CLI, not duplicated here).
type NextActionKind int

const (
	// NextActionNone means no operator action is pending.
	NextActionNone NextActionKind = iota
	// NextActionCutover means the operator should cut over Deployment.
	NextActionCutover
	// NextActionResume means a stopped apply should be resumed.
	NextActionResume
	// NextActionReviewFailure means the operator should review the failed
	// Deployment before remediating.
	NextActionReviewFailure
)

// NextAction is the aggregate's suggested next operator action.
type NextAction struct {
	Kind NextActionKind
	// Deployment is the action's target, when the action is deployment-scoped.
	Deployment string
	// Target is that deployment's address, when the action is member-scoped.
	Target string
	// Name is the member's operator-facing identity (see Deployment.Name), for
	// surfaces that render the action as prose.
	Name string
}

// StateCount is one entry of the aggregate's per-status histogram.
type StateCount struct {
	Label string
	Count int
}

// Apply is the surface-agnostic rollup for one logical apply.
type Apply struct {
	// State is the aggregate apply state derived from the child operation states
	// via state.DeriveRolloutApplyState — the same policy-aware projection that
	// backs applies.state, so a rollout still in flight past a failed sibling
	// shows running_degraded here too rather than a premature failed.
	State string

	// Label is the operator-facing aggregate status (e.g. "waiting for cutover").
	Label string

	// Counts is the per-status histogram in a stable display order, with zero
	// entries omitted, so the operator sees rollout health without expanding.
	Counts []StateCount

	// NextAction is the suggested next operator action, if any.
	NextAction NextAction

	// FirstFailure is the first deployment, in resolved order, whose operation
	// is terminally failed, or nil when no deployment has failed. It is the
	// rendering counterpart of the persisted aggregate ErrorMessage (which is
	// also stamped from the first failed operation): surfaces lift the failed
	// deployment and its error to the aggregate header so an operator sees what
	// failed without expanding a per-deployment section. Under on_failure
	// continue this is populated while the aggregate is still running, so the
	// failure surfaces eagerly rather than only on the terminal comment.
	FirstFailure *Deployment

	// Deployments are the per-deployment presentations in resolved deployment
	// order (the order the caller supplies, which mirrors the rollout order).
	Deployments []Deployment

	// OperationsAtOnce is how many of the apply's operations SchemaBot runs
	// at once (max_drivers_per_apply), which the surface rendering the model
	// supplies; Derive leaves it zero. A running rollout states it beside its
	// counts (Apply.LimitPhrase), and zero leaves it unstated.
	OperationsAtOnce int

	// rows are the operations the model was derived from, which
	// Deployment.Rows index.
	rows []Operation
}

// Group is one deployment's members of a rollout, so a surface can show a
// deployment of hundreds of targets as one section.
type Group struct {
	Deployment string
	// Members indexes Apply.Deployments, in resolved order.
	Members []int
	// Lead is the member that most needs an operator, so one failed target
	// heads a group of running ones.
	Lead Deployment
	// Counts is the group's per-status histogram, in display order.
	Counts []StateCount
	// Open is true when any member is open.
	Open bool
}

// SoleTargetRollout returns the apply's one deployment when it addresses
// several targets. Such an apply has no other deployment to tell it apart
// from, so every surface states its status once, without naming the
// deployment or wrapping the table lines in a per-deployment section.
func SoleTargetRollout(groups []Group) (Group, bool) {
	if len(groups) == 1 && len(groups[0].Members) > 1 {
		return groups[0], true
	}
	return Group{}, false
}

// Groups partitions the rollout's members by deployment, in the order each
// deployment first appears in resolved order. A deployment's members form one
// group only when each is a distinct named target; members that divide one
// target's work, or carry no target at all, are not targets to count, so each
// stays a group of its own.
func (a Apply) Groups() []Group {
	var order []string
	byDeployment := make(map[string][]int)
	for i, d := range a.Deployments {
		if _, seen := byDeployment[d.Deployment]; !seen {
			order = append(order, d.Deployment)
		}
		byDeployment[d.Deployment] = append(byDeployment[d.Deployment], i)
	}
	var groups []Group
	for _, deployment := range order {
		members := byDeployment[deployment]
		if a.membersAreDistinctTargets(members) {
			groups = append(groups, a.group(deployment, members))
			continue
		}
		for _, i := range members {
			groups = append(groups, a.group(deployment, []int{i}))
		}
	}
	return groups
}

// membersAreDistinctTargets reports whether every member names a target of its
// own, which is what makes the members a deployment's targets.
func (a Apply) membersAreDistinctTargets(members []int) bool {
	seen := make(map[string]bool, len(members))
	for _, i := range members {
		target := a.Deployments[i].Target
		if target == "" || seen[target] {
			return false
		}
		seen[target] = true
	}
	return true
}

// group builds deployment's group from members, headed by the member most in
// need of an operator.
func (a Apply) group(deployment string, members []int) Group {
	g := Group{Deployment: deployment, Members: members, Lead: a.Deployments[members[0]]}
	ds := make([]Deployment, len(members))
	for j, i := range members {
		d := a.Deployments[i]
		ds[j] = d
		g.Open = g.Open || d.Open
		if attentionRank(d.Presentation) < attentionRank(g.Lead.Presentation) {
			g.Lead = d
		}
	}
	g.Counts = summaryCounts(ds)
	return g
}

// attentionOrder ranks presentations by how urgently they need an operator,
// most urgent first and settled members last. Resuming outranks stopped: the
// two coexist only while a start is claiming a group's stopped members one at
// a time, and the group has to lead with the start already under way rather
// than with a stopped member that invites a second one.
var attentionOrder = []PresentationState{
	StateFailed, StateRetrying, StatePaused, StateHalted, StateResuming, StateStopped,
	StateStoppedAtCutover, StateReadyForCutoverNext, StateCuttingOver, StateRunningCopy, StateRevertWindow,
	StateReadyForCutoverWaiting, StateWaiting, StateQueuedNext,
	StateCancelled, StateReverted, StateCompleted, StateAlreadyApplied,
}

// attentionRank is ps's position in attentionOrder; unnamed states rank last.
func attentionRank(ps PresentationState) int {
	if i := slices.Index(attentionOrder, ps); i >= 0 {
		return i
	}
	return len(attentionOrder)
}

// MultiDeployment reports whether the apply owns more than one deployment.
// Callers use it as the single↔multi render threshold: when false, the apply
// should render exactly as today's UX with no deployment hierarchy. It is
// derived from the deployment count rather than stored, so it can never drift
// from Deployments.
func (a Apply) MultiDeployment() bool {
	return len(a.Deployments) > 1
}

// Derive projects the ordered operations of one apply into its rollup. The input
// must be in resolved deployment order (as returned by ListByApply); earlier
// siblings are those before a given index. The returned Deployments are one per
// rollout member, in the order each member's first row appears: one per row,
// except that a target's rows of a rollout run table by table are one member
// however many tables they run (see memberRows). Each carries the rows it
// covers (Rows, Row), which callers use to key results back to their inputs.
// The aggregate state reads every row, as the stored apply state does.
func Derive(ops []Operation) Apply {
	rolloutOps := make([]state.RolloutOperation, len(ops))
	for i, op := range ops {
		rolloutOps[i] = state.RolloutOperation{
			Deployment:        op.Deployment,
			Target:            op.Target,
			OperationKey:      op.OperationKey,
			Work:              op.Work,
			Finalizer:         op.Finalizer,
			RolloutStep:       op.RolloutStep,
			State:             op.State,
			NeverStarted:      op.NeverStarted,
			ContinueOnFailure: op.continuesPastFailure(),
			PauseOnFailure:    op.pausesOnFailure(),
		}
	}
	children := state.RolloutChildren(rolloutOps)

	rows := memberRows(ops)
	members := make([]Operation, len(rows))
	memberOf := make([]int, len(ops))
	leads := make([]int, len(rows))
	for j, memberRows := range rows {
		members[j], leads[j] = foldMember(ops, memberRows)
		for _, i := range memberRows {
			memberOf[i] = j
		}
	}
	names := memberNames(members)
	resolveEndedBy(ops, members, names, memberOf)
	deployments := make([]Deployment, len(members))
	for j := range members {
		deployments[j] = deriveDeployment(members, names, j)
		deployments[j].Rows = rows[j]
		deployments[j].Row = leads[j]
	}
	orderFoldedMembersByRow(ops, members, names, memberOf, deployments)

	aggState := state.DeriveRolloutApplyState(children)
	return Apply{
		State:        aggState,
		Label:        aggregateLabel(aggState),
		Counts:       summaryCounts(deployments),
		NextAction:   nextAction(aggState, deployments, hasFailClosedFailure(ops)),
		FirstFailure: firstFailure(ops, deployments, memberOf),
		Deployments:  deployments,
		rows:         ops,
	}
}

// AwaitingResume reports whether a table of a resuming apply still stands
// where the stop left it on every part that runs it, each in the status at the
// same index of statuses: stopped on at least one, and every other one either
// finished it before the stop or has not begun it. Its stopped progress is from
// before the stop, so the table reads as resuming, and coverage counts the
// parts that finished or are still queued so the line keeps them. Once any
// part moves the table on, its own progress speaks for the table instead.
func AwaitingResume(statuses []string) (coverage string, ok bool) {
	var stopped, done, queued int
	for _, s := range statuses {
		switch state.NormalizeTaskStatus(s) {
		case state.Task.Stopped:
			stopped++
		case state.Task.Completed:
			done++
		case state.Task.Pending:
			queued++
		default:
			return "", false
		}
	}
	if stopped == 0 {
		return "", false
	}
	return TargetCoverage(done, 0, queued, 0, 0, RunningCopying, PendingQueued), true
}

// ResumeClaimed reads the operations of an apply in applyState. A start moves
// a stopped apply to resuming before its operations leave stopped: a drive
// claims them one at a time, and a remote data plane can report them stopped
// until it acts on the start. Every stopped operation of a resuming apply is
// one that start resumes, so it reads as resuming; rendered stopped, it would
// ask the operator for the start they already sent. One the stop reached
// before it began has nothing to resume: the start runs it in its turn, so it
// reads as still to run, behind the members ahead of it. Operations of an
// apply in any other state are returned as they are.
func ResumeClaimed(applyState string, ops []Operation) []Operation {
	if !state.IsState(applyState, state.Apply.Resuming) {
		return ops
	}
	claimed := slices.Clone(ops)
	for i := range claimed {
		if claimed[i].State != state.ApplyOperation.Stopped {
			continue
		}
		if claimed[i].NeverStarted {
			claimed[i].State = state.ApplyOperation.Pending
			continue
		}
		claimed[i].State = state.ApplyOperation.Resuming
	}
	return claimed
}

// firstFailure returns the deployment of the first row, in resolved order,
// whose raw operation state is terminally failed, or nil when none failed. A
// folded member's failure is placed by its failed row, so a target that
// failed a later table comes after one that failed an earlier one. memberOf
// maps each row to its deployment. failed_retryable
// is excluded: a retrying deployment is still in progress and surfaces no
// operator-facing failure. So is a member stopped at the cutover for another
// member's failure: the failure it names is that member's. The result is a copy, not an alias into Deployments,
// so a caller that later re-slices or sorts Deployments cannot turn it into a
// stale pointer.
func firstFailure(ops []Operation, deps []Deployment, memberOf []int) *Deployment {
	for i, op := range ops {
		if op.State != state.ApplyOperation.Failed {
			continue
		}
		if failed := deps[memberOf[i]]; failed.Presentation == StateFailed {
			return &failed
		}
	}
	return nil
}

// memberNames resolves the operator-facing name of every operation, so a label
// that names a member — its own or an earlier sibling it is waiting on — always
// identifies exactly one of them. The naming rule is shared with the plan
// comment and the check summary.
func memberNames(ops []Operation) []string {
	members := make([]routing.ExecutionTarget, len(ops))
	for i, op := range ops {
		members[i] = routing.ExecutionTarget{Deployment: op.Deployment, Target: op.Target}
	}
	return routing.DisplayNames(members)
}

// deriveDeployment projects operation i, using its earlier siblings for the
// ordering context that disambiguates pending and waiting_for_cutover. names is
// index-parallel to ops, so a label that references sibling j names it exactly
// as sibling j's own section is labelled.
func deriveDeployment(ops []Operation, names []string, i int) Deployment {
	op := ops[i]
	d := Deployment{
		Deployment: op.Deployment, Target: op.Target, Name: names[i], State: op.State, Error: op.Error,
		ExternalID: op.ExternalID, ExternalOperationID: op.ExternalOperationID, NeverStarted: op.NeverStarted,
		AlreadyConverged: op.AlreadyConverged,
	}

	switch op.State {
	case state.ApplyOperation.Completed:
		if d.AlreadyApplied() {
			d.set(StateAlreadyApplied, AlreadyAppliedLabel, "✅", false)
			break
		}
		d.set(StateCompleted, "completed", "✅", false)
	case state.ApplyOperation.Running:
		d.set(StateRunningCopy, runningLabel(op.CopiesNoRows), "🔄", true)
	case state.ApplyOperation.CuttingOver:
		d.set(StateCuttingOver, "cutting over", "🔁", true)
	case state.ApplyOperation.Failed:
		if op.EndedBy != nil {
			d.EndedBy = op.endedByName
			d.set(StateStoppedAtCutover, stoppedAtCutoverLabel(op.endedByName), "⏹️", true)
			break
		}
		d.set(StateFailed, "failed", glyph.Failed, true)
	case state.ApplyOperation.FailedRetryable:
		d.set(StateRetrying, "retrying", "🔁", true)
	case state.ApplyOperation.Stopped:
		d.set(StateStopped, "stopped — resume to continue", "⏹️", true)
	case state.ApplyOperation.Resuming:
		// A start claimed this stopped deployment and its drive is picking
		// the work back up; the row stays resuming until the drive settles.
		d.set(StateResuming, "resuming", "🔄", true)
	case state.ApplyOperation.RevertWindow:
		d.set(StateRevertWindow, "in revert window", "⏳", true)
	case state.ApplyOperation.Cancelled:
		d.set(StateCancelled, "cancelled", "🚫", false)
	case state.ApplyOperation.Reverted:
		d.set(StateReverted, "reverted", "↩️", false)
	case state.ApplyOperation.Pending:
		derivePending(&d, ops, names, i)
	case state.ApplyOperation.WaitingForCutover:
		deriveWaitingForCutover(&d, ops, names, i)
	default:
		// Unknown / engine-specific transient state: show it verbatim and keep it
		// open so an operator is never left without a status for a deployment.
		d.set(StateUnknown, op.State, "", true)
	}
	return d
}

// derivePending splits a pending operation into next-in-order, waiting-on, or
// halted, mirroring the pending sibling gate in FindNextApplyOperation so the
// label agrees with what the operator will claim next.
func derivePending(d *Deployment, ops []Operation, names []string, i int) {
	op := ops[i]
	if h := earlierStepHolder(ops, i); h >= 0 {
		setHeldByEarlierStep(d, ops[h], names[h])
		return
	}
	if op.Finalizer {
		deriveFinalizerPending(d, ops, names, i)
		return
	}
	if h := sameMemberFailure(ops, i); h >= 0 {
		setHeldByFailure(d, op, names[h])
		return
	}
	if op.CopyMember != "" {
		ops, names, i = otherMembersBefore(ops, names, i)
		if i == 0 {
			d.set(StateQueuedNext, PendingQueued, "⏳", false)
			return
		}
		op = ops[i]
	}
	// Under parallel the copy phase has no earlier-sibling ordering, so a
	// pending operation never waits for an earlier sibling and a cancelled or
	// reverted one does not hold it. Failure admission still applies: a
	// terminal-failed earlier sibling holds it unless the policy continues past
	// the failure. Mirror FindNextApplyOperation, whose copy-start gate matches
	// only the failure arm for parallel.
	if op.Parallel {
		if h := failedSibling(ops, i); h >= 0 {
			setHeldByFailure(d, op, names[h])
			return
		}
		d.set(StateQueuedNext, "queued — next in order", "⏳", false)
		return
	}
	deriveOrderedPending(d, ops, names, i)
}

// sameMemberFailure returns the index of a terminal-failed row of row i's own
// member, wherever it sits, or -1 when there is none or row i's policy
// continues past a failure. It mirrors the claim's same-member failure gate
// (sameMemberFailureGateSQL in FindNextApplyOperation), which holds a member's
// unstarted work once any of its work has failed, so a pending shard of a
// failed shard's target reads as held rather than as queued.
func sameMemberFailure(ops []Operation, i int) int {
	member := failureMember(ops[i])
	if member == "" || ops[i].continuesPastFailure() {
		return -1
	}
	for j, o := range ops {
		if j != i && o.State == state.ApplyOperation.Failed && failureMember(o) == member {
			return j
		}
	}
	return -1
}

// failureMember names the member the same-member failure gate groups a row
// under: its CopyMember on a shard row, its deployment and target on a work
// row, or "" for a row the gate does not hold. Work rows with no target in
// one deployment form one member, as the gate compares targets as stored.
func failureMember(o Operation) string {
	if o.CopyMember != "" {
		return o.CopyMember
	}
	if o.Work {
		return o.Deployment + "\x00" + o.Target
	}
	return ""
}

// otherMembersBefore returns the rows before row i that belong to another
// member than its copy's (Operation.CopyMember), followed by row i, with their
// names, and row i's index among them. Rows of the same member never order
// its copy start, so its pending label reads only the rest.
func otherMembersBefore(ops []Operation, names []string, i int) ([]Operation, []string, int) {
	kept := make([]Operation, 0, i+1)
	keptNames := make([]string, 0, i+1)
	for j := range i {
		if ops[j].CopyMember == ops[i].CopyMember {
			continue
		}
		kept = append(kept, ops[j])
		keptNames = append(keptNames, names[j])
	}
	kept = append(kept, ops[i])
	keptNames = append(keptNames, names[i])
	return kept, keptNames, len(kept) - 1
}

// deriveOrderedPending labels a pending row under an ordered policy: halted
// or paused behind an earlier member the rollout halts on, waiting behind one
// the policy still blocks on, or next in order.
func deriveOrderedPending(d *Deployment, ops []Operation, names []string, i int) {
	op := ops[i]
	if h := blockingSibling(ops, i); h >= 0 {
		if ops[h].State == state.ApplyOperation.Failed {
			setHeldByFailure(d, op, names[h])
			return
		}
		d.set(StateHalted, fmt.Sprintf("halted — %s %s", names[h], haltedReason(ops[h].State)), "⏸️", true)
		return
	}
	for j := range i {
		if blocksPending(ops[j].State, op.Barrier, op.continuesPastFailure()) {
			d.set(StateWaiting, fmt.Sprintf("waiting for %s", names[j]), "⏳", false)
			return
		}
	}
	d.set(StateQueuedNext, "queued — next in order", "⏳", false)
}

// deriveFinalizerPending labels a pending finalizer, mirroring the claim's
// finalizerStartGateSQL. A finalizer waits for the work it finalizes under
// every policy. Under barrier and parallel earlier members then hold it by the
// rule that holds a cutover (earlierHoldsCutover), since a finalizer is the
// step that makes its member's change live. Under rolling it waits for every
// earlier member to complete, as a pending copy does.
func deriveFinalizerPending(d *Deployment, ops []Operation, names []string, i int) {
	op := ops[i]
	if w := unfinishedFinalizedWork(ops, i); w >= 0 {
		if state.StepRowCanNeverPass(ops[w].State) {
			d.set(StateHalted, fmt.Sprintf("halted — %s %s", names[w], haltedReason(ops[w].State)), "⏸️", true)
			return
		}
		d.set(StateWaiting, fmt.Sprintf("waiting for %s", names[w]), "⏳", false)
		return
	}
	if !op.Barrier && !op.Parallel {
		deriveOrderedPending(d, ops, names, i)
		return
	}
	for j := range i {
		if ops[j].Deployment == op.Deployment && ops[j].Target == op.Target {
			continue
		}
		if !earlierHoldsCutover(ops[j], op) {
			continue
		}
		held := ops[j].holdState()
		if !holdsCutover(held, op.continuesPastFailure()) {
			d.set(StateWaiting, fmt.Sprintf("waiting for %s", names[j]), "⏳", false)
			return
		}
		if held == state.ApplyOperation.Failed {
			setHeldByFailure(d, op, names[j])
			return
		}
		d.set(StateHalted, fmt.Sprintf("halted — %s %s", names[j], haltedReason(held)), "⏸️", true)
		return
	}
	d.set(StateQueuedNext, "queued — next in order", "⏳", false)
}

// unfinishedFinalizedWork returns the index of a work row the finalizer at i
// finalizes that has not completed, preferring one that can never complete,
// or -1 when all of its work is done.
func unfinishedFinalizedWork(ops []Operation, i int) int {
	op := ops[i]
	holder := -1
	for j, w := range ops {
		if j == i || !w.Work || w.Deployment != op.Deployment {
			continue
		}
		if !state.FinalizerFinalizesWork(op.OperationKey, w.OperationKey) {
			continue
		}
		if w.State == state.ApplyOperation.Completed {
			continue
		}
		if state.StepRowCanNeverPass(w.State) {
			return j
		}
		if holder < 0 {
			holder = j
		}
	}
	return holder
}

// earlierStepHolder returns the index of the row that holds a pending table
// step behind an earlier one, or -1 when none does: a row of its deployment in
// an earlier step that has not completed. A row the step can never pass, one
// that failed, was cancelled or was reverted, is named ahead of one that is
// still running, since it is what the operator has to act on. It mirrors the
// claim's rolloutStepGateSQL, which holds a step under every cutover_policy and
// on_failure.
func earlierStepHolder(ops []Operation, i int) int {
	op := ops[i]
	if op.RolloutStep <= 0 {
		return -1
	}
	holder := -1
	for j, earlier := range ops {
		if earlier.Deployment != op.Deployment || earlier.RolloutStep <= 0 || earlier.RolloutStep >= op.RolloutStep {
			continue
		}
		if earlier.State == state.ApplyOperation.Completed {
			continue
		}
		if state.StepRowCanNeverPass(earlier.State) {
			return j
		}
		if holder < 0 {
			holder = j
		}
	}
	return holder
}

// setHeldByEarlierStep labels a pending table step held by an earlier step's
// row. A row that settled without completing halts the step for good, whatever
// on_failure says: the policy decides whether the rest of a step runs, never
// whether the next table starts on a fleet missing the last one, so there is
// nothing to release. Otherwise the step waits for that row.
func setHeldByEarlierStep(d *Deployment, holder Operation, holderName string) {
	if state.StepRowCanNeverPass(holder.State) {
		d.set(StateHalted, fmt.Sprintf("halted — %s %s", holderName, haltedReason(holder.State)), "⏸️", true)
		return
	}
	d.set(StateWaiting, fmt.Sprintf("waiting for %s", holderName), "⏳", false)
}

// deriveWaitingForCutover splits a copied-and-parked operation into ready-now,
// ready-but-waiting for an earlier deployment to complete, or ready-but-held
// by an earlier target the rollout halts on, mirroring the cutover claim's
// hold rule (earlierHoldsCutover).
func deriveWaitingForCutover(d *Deployment, ops []Operation, names []string, i int) {
	op := ops[i]
	for j := range i {
		if !earlierHoldsCutover(ops[j], op) {
			continue
		}
		held := ops[j].holdState()
		if !holdsCutover(held, op.continuesPastFailure()) {
			d.set(StateReadyForCutoverWaiting, fmt.Sprintf("ready for cutover — waiting for %s", names[j]), "🟡", true)
			return
		}
		label := fmt.Sprintf("ready for cutover — held, %s %s", names[j], haltedReason(held))
		if held == state.ApplyOperation.Failed && op.pausesOnFailure() {
			label += ". Release or stop the rollout"
		}
		d.set(StateReadyForCutoverWaiting, label, "⏸️", true)
		return
	}
	d.set(StateReadyForCutoverNext, "ready for cutover", "🟢", true)
}

// blockingSibling returns the index of the earliest earlier sibling that holds
// the rollout for a pending operation under an ordered cutover policy, or -1
// when none does. A terminal-failed sibling holds unless the policy continues
// past it (continue, or a released pause). A cancelled/reverted sibling always
// holds, matching the predicate's lack of an exemption for them. The index,
// rather than the operation, is what the caller needs: the label names the
// blocker by its resolved member name, which is only addressable by position.
func blockingSibling(ops []Operation, i int) int {
	op := ops[i]
	for j := range i {
		switch ops[j].State {
		case state.ApplyOperation.Failed:
			if op.continuesPastFailure() {
				continue
			}
			return j
		case state.ApplyOperation.Cancelled, state.ApplyOperation.Reverted:
			return j
		}
	}
	return -1
}

// failedSibling returns the index of the earliest terminal-failed earlier
// sibling that holds a pending operation, or -1 when none does or the policy
// continues past failure (continue, or a released pause). It is the failure
// admission arm of the copy-start gate alone, which is all that holds a
// pending operation under parallel: a cancelled or reverted sibling does not.
func failedSibling(ops []Operation, i int) int {
	op := ops[i]
	if op.continuesPastFailure() {
		return -1
	}
	for j := range i {
		if ops[j].State == state.ApplyOperation.Failed {
			return j
		}
	}
	return -1
}

// setHeldByFailure labels a pending operation held by an earlier sibling's
// terminal failure: paused for a human under on_failure=pause, halted
// otherwise. blocker is the failed sibling's resolved member name.
func setHeldByFailure(d *Deployment, op Operation, blocker string) {
	if op.pausesOnFailure() {
		d.set(StatePaused, fmt.Sprintf("paused — %s failed. Release or stop the rollout", blocker), "⏸️", true)
		return
	}
	d.set(StateHalted, fmt.Sprintf("halted — %s failed", blocker), "⏸️", true)
}

// blocksPending reports whether an earlier sibling in earlierState blocks a
// pending operation from being claimed. It mirrors the SQL sibling gate in
// FindNextApplyOperation exactly: the cutover_policy branch selects the
// non-blocking set, then the released-failure exemption is applied.
func blocksPending(earlierState string, barrier, continuesPastFailure bool) bool {
	var policyBlocks bool
	if barrier {
		policyBlocks = !isBarrierNonBlocking(earlierState)
	} else {
		policyBlocks = earlierState != state.ApplyOperation.Completed
	}
	if !policyBlocks {
		return false
	}
	// Released-failure exemption: a terminal-failed earlier sibling stops
	// blocking when the policy continues past it (continue, or a released pause).
	if continuesPastFailure && earlierState == state.ApplyOperation.Failed {
		return false
	}
	return true
}

// isBarrierNonBlocking reports whether an earlier sibling state is in the set
// that, under cutover_policy=barrier, no longer blocks a later copy: it has
// reached the cutover barrier or succeeded. This must match the IN-list in
// FindNextApplyOperation's barrier branch (waiting_for_cutover, cutting_over,
// revert_window, completed).
func isBarrierNonBlocking(s string) bool {
	switch s {
	case state.ApplyOperation.WaitingForCutover,
		state.ApplyOperation.CuttingOver,
		state.ApplyOperation.RevertWindow,
		state.ApplyOperation.Completed:
		return true
	default:
		return false
	}
}

// earlierHoldsCutover reports whether earlier, a sibling ahead of op, holds
// op's cutover, and its finalizer, under an ordered policy. It mirrors the
// storage claim's earlierHoldsUnderOrderedCutoverSQL: an earlier deployment
// holds until it has completed (blocksCutover), so deployments cut over
// strictly in order, while an earlier target of op's own deployment holds only
// in a state the rollout halts on (holdsCutover).
func earlierHoldsCutover(earlier, op Operation) bool {
	if earlier.Deployment != op.Deployment {
		return blocksCutover(earlier.State, op.continuesPastFailure())
	}
	return holdsCutover(earlier.holdState(), op.continuesPastFailure())
}

// blocksCutover reports whether an earlier deployment's sibling in
// earlierState blocks a later deployment's cutover. It blocks until it has
// completed, except a terminal-failed sibling the rollout is configured to
// continue past (continue, or a released pause).
func blocksCutover(earlierState string, continuesPastFailure bool) bool {
	if earlierState == state.ApplyOperation.Completed {
		return false
	}
	if earlierState == state.ApplyOperation.Failed && continuesPastFailure {
		return false
	}
	return true
}

// holdsCutover reports whether an earlier sibling of the same deployment in
// earlierState holds a later target's cutover. It mirrors the storage cutover
// claim's memberHoldStates: a sibling holds only while it has failed, is
// retrying, or was stopped, cancelled or reverted, except a terminal-failed
// sibling the rollout is configured to continue past (continue, or a released
// pause). A sibling still copying, parked, cutting over or complete holds
// nothing.
func holdsCutover(earlierState string, continuesPastFailure bool) bool {
	switch earlierState {
	case state.ApplyOperation.Failed:
		return !continuesPastFailure
	case state.ApplyOperation.FailedRetryable,
		state.ApplyOperation.Stopped,
		state.ApplyOperation.Cancelled,
		state.ApplyOperation.Reverted:
		return true
	default:
		return false
	}
}

// haltedReason returns the deployment-facing reason word for a halting blocker.
func haltedReason(blockerState string) string {
	switch blockerState {
	case state.ApplyOperation.Failed:
		return "failed"
	case state.ApplyOperation.Cancelled:
		return "cancelled"
	case state.ApplyOperation.Reverted:
		return "reverted"
	case state.ApplyOperation.FailedRetryable:
		return "retrying"
	default:
		return blockerState
	}
}

// aggregateLabel glosses the derived aggregate state into an operator-facing
// status word.
func aggregateLabel(s string) string {
	switch s {
	case state.Apply.Pending:
		return "queued"
	case state.Apply.Running:
		return "running"
	case state.Apply.RunningDegraded:
		return "running " + state.DegradedQualifier
	case state.Apply.CatchingUp:
		return "catching up"
	case state.Apply.Checksumming:
		return "checksumming"
	case state.Apply.PostChecksum:
		return "applying final changes"
	case state.Apply.Paused:
		return "paused"
	case state.Apply.WaitingForDeploy:
		return "waiting for deploy"
	case state.Apply.WaitingForCutover:
		return "waiting for cutover"
	case state.Apply.CuttingOver:
		return "cutting over"
	case state.Apply.RevertWindow:
		return "in revert window"
	case state.Apply.Completed:
		return "completed"
	case state.Apply.Failed:
		return "failed"
	case state.Apply.FailedRetryable:
		return "retrying"
	case state.Apply.Stopped:
		return "stopped"
	case state.Apply.Cancelled:
		return "cancelled"
	case state.Apply.Reverted:
		return "reverted"
	default:
		return s
	}
}

// failsClosed reports whether a terminal failure of this deployment forces the
// rollout's verdict rather than being absorbed by the deployment's own
// on_failure policy. Continue and pause absorb it; halt and any unrecognized
// policy fail closed, as does the invalid combination of both flags, so a
// caller bug cannot loosen what an operator is told by winning the continue
// branch. This mirrors the policy precedence in state.DeriveRolloutApplyState,
// which decides the aggregate state the same failure produces.
func (o Operation) failsClosed() bool {
	if o.ContinueOnFailure && o.PauseOnFailure {
		return true
	}
	return !o.continuesPastFailure() && !o.pausesOnFailure()
}

// hasFailClosedFailure reports whether a terminally failed deployment is fail
// closed under its own policy. Such a failure is already the rollout's verdict
// and nothing that has not started will start, so it is what an operator should
// be pointed at even while a sibling that was already running keeps the
// aggregate degraded. A continuing or pause-held rollout is a different
// situation — it still has work ahead of it — so there the aggregate leads.
func hasFailClosedFailure(ops []Operation) bool {
	for _, op := range ops {
		if !state.IsState(op.State, state.ApplyOperation.Failed) {
			continue
		}
		if op.failsClosed() {
			return true
		}
	}
	return false
}

// nextAction derives the aggregate's suggested operator action from the
// aggregate state and the per-deployment presentations, in operator-priority
// order: a failure to review, then a stop to resume, then an available cutover.
func nextAction(aggState string, deps []Deployment, failClosed bool) NextAction {
	// A fail-closed rollout: review the failure before anything else, even if an
	// earlier deployment is sitting ready for cutover. The aggregate can still
	// read running while that verdict settles, because refusing new claims does
	// not stop a sibling that a driver already started, so the failure rather
	// than the aggregate is what says there is nothing left to wait for.
	if aggState == state.Apply.Failed || failClosed {
		if d, ok := firstWithState(deps, state.ApplyOperation.Failed); ok {
			return memberAction(NextActionReviewFailure, d)
		}
		return NextAction{Kind: NextActionReviewFailure}
	}
	// A deliberately stopped rollout resumes before any cutover is offered.
	if aggState == state.Apply.Stopped {
		return NextAction{Kind: NextActionResume}
	}
	// A deployment that is ready for cutover is actionable even while the
	// aggregate is still running — an earlier deployment can cut over while a
	// later one is still copying (waiting_for_cutover does not roll the aggregate
	// up until every deployment has reached it). This covers both the
	// waiting_for_cutover aggregate and the running-with-one-ready case.
	if d, ok := firstWithPresentation(deps, StateReadyForCutoverNext); ok {
		return memberAction(NextActionCutover, d)
	}
	return NextAction{Kind: NextActionNone}
}

// memberAction scopes a next action to one rollout member, carrying both the
// routing pair a surface needs to address it and the name it renders it under.
func memberAction(kind NextActionKind, d Deployment) NextAction {
	return NextAction{Kind: kind, Deployment: d.Deployment, Target: d.Target, Name: d.Name}
}

// summaryCategoryOrder is the stable display order for the aggregate histogram.
var summaryCategoryOrder = []struct {
	label  string
	states []PresentationState
}{
	{"completed", []PresentationState{StateCompleted}},
	{AlreadyAppliedLabel, []PresentationState{StateAlreadyApplied}},
	{"cutting over", []PresentationState{StateCuttingOver}},
	{"ready for cutover", []PresentationState{StateReadyForCutoverNext, StateReadyForCutoverWaiting}},
	{"running", []PresentationState{StateRunningCopy}},
	{"resuming", []PresentationState{StateResuming}},
	{"waiting", []PresentationState{StateWaiting}},
	{"queued", []PresentationState{StateQueuedNext}},
	{"halted", []PresentationState{StateHalted}},
	{"paused", []PresentationState{StatePaused}},
	{"failed", []PresentationState{StateFailed}},
	{"retrying", []PresentationState{StateRetrying}},
	{"stopped", []PresentationState{StateStopped}},
	{StoppedAtCutoverLabel, []PresentationState{StateStoppedAtCutover}},
	{"in revert window", []PresentationState{StateRevertWindow}},
	{"cancelled", []PresentationState{StateCancelled}},
	{"reverted", []PresentationState{StateReverted}},
	{"unknown", []PresentationState{StateUnknown}},
}

// summaryCounts builds the per-status histogram in summaryCategoryOrder, omitting
// zero entries.
func summaryCounts(deps []Deployment) []StateCount {
	tally := make(map[PresentationState]int, len(deps))
	for _, d := range deps {
		tally[d.Presentation]++
	}
	var counts []StateCount
	for _, cat := range summaryCategoryOrder {
		n := 0
		for _, ps := range cat.states {
			n += tally[ps]
		}
		if n > 0 {
			counts = append(counts, StateCount{Label: cat.label, Count: n})
		}
	}
	return counts
}

func firstWithState(deps []Deployment, s string) (Deployment, bool) {
	for _, d := range deps {
		if d.State == s {
			return d, true
		}
	}
	return Deployment{}, false
}

func firstWithPresentation(deps []Deployment, ps PresentationState) (Deployment, bool) {
	for _, d := range deps {
		if d.Presentation == ps {
			return d, true
		}
	}
	return Deployment{}, false
}

// AlreadyAppliedLabel is the status of a member whose target already had the
// change, so a surface that leaves such targets out can find its count.
const AlreadyAppliedLabel = "already had it"

// AlreadyApplied reports whether the member's target already held the change
// when the apply was created, so nothing ran there. It reads the stored mark the
// apply records, never a missing start: an operation a reaper settled to its
// parent's outcome is completed without a start too, and its target may never
// have received the change.
func (d Deployment) AlreadyApplied() bool {
	return state.IsState(d.State, state.ApplyOperation.Completed) && d.AlreadyConverged
}

// FailedOrRetrying reports whether the member failed on its own or is
// retrying after a failure: the members an operator acts on. A member
// SchemaBot stopped at the cutover for another member's failure is not one of
// them, although its stored state is failed.
func (d Deployment) FailedOrRetrying() bool {
	return d.Presentation == StateFailed || d.Presentation == StateRetrying
}

func (d *Deployment) set(ps PresentationState, label, emoji string, open bool) {
	d.Presentation = ps
	d.Label = label
	d.Emoji = emoji
	d.Open = open
}

// TargetProgress is a multi-target group's progress as one status line reads
// it: how many of its targets finished running the change, how many already
// had it, and the histogram of the rest.
type TargetProgress struct {
	// Total is every target the group addresses.
	Total int
	// Done is the targets that ran the change to completion.
	Done int
	// AlreadyHad is the targets that already held the change, so ran nothing.
	AlreadyHad int
	// Others is the histogram of the remaining targets, in display order.
	Others []StateCount
	// Unsettled is the targets that can still change in this apply: every
	// target whose status is not final, an unknown one included. An apply can
	// settle while one of them is still going, so it is counted on its own.
	Unsettled int
}

// RolloutSettled reports whether g's rollout has settled with no target left
// to run: the apply is in a settled state and every target in g is too. A
// table still pending on some target then never starts there, so it reads as
// not started rather than queued.
func (a Apply) RolloutSettled(g Group) bool {
	return state.IsState(a.State, state.SettledApplyStates...) && a.TargetProgress(g).Unsettled == 0
}

// TargetProgress counts g's targets for its status line. Done and AlreadyHad
// are counted apart from the rest, so Done + AlreadyHad plus the Others counts
// is always Total.
func (a Apply) TargetProgress(g Group) TargetProgress {
	p := TargetProgress{Total: len(g.Members)}
	var rest []Deployment
	for _, i := range g.Members {
		d := a.Deployments[i]
		switch d.Presentation {
		case StateCompleted:
			p.Done++
		case StateAlreadyApplied:
			p.AlreadyHad++
		default:
			rest = append(rest, d)
		}
		if !d.Presentation.final() {
			p.Unsettled++
		}
	}
	p.Others = summaryCounts(rest)
	return p
}

// final reports whether a member's status is the outcome it keeps for this
// apply: it ran the change, already had it, or ended without it and will not
// run again. Every other status, an unknown one included, can still change.
func (s PresentationState) final() bool {
	switch s {
	case StateCompleted, StateAlreadyApplied, StateFailed, StateStoppedAtCutover, StateHalted, StateCancelled, StateReverted:
		return true
	default:
		return false
	}
}
