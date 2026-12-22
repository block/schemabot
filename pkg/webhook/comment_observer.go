package webhook

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// CommentObserver implements tern.ProgressObserver by posting PR comments.
// It replaces the separate watchApplyProgress goroutine — the progress poller
// in the tern layer calls OnProgress/OnTerminal directly, so one goroutine
// handles both execution and comment posting.
//
// Rate-limits progress updates to avoid excessive GitHub API calls.
// Errors from GitHub are logged but never block the schema change.
type CommentObserver struct {
	ghClient       github.GitHubClientFactory
	stor           storage.Storage
	repo           string
	pr             int
	installationID int64
	applyID        int64
	applyLease     storage.ApplyLease
	deferCutover   bool
	supportChannel api.SupportChannelConfig
	cliName        string
	tenant         string
	// engineLogs reads the engine's own lines back from the data planes that
	// ran an apply, for the engine-logs fold on a failed apply's summary.
	// Nil where no reader was wired; see EngineLogReader.
	engineLogs EngineLogReader
	// operationsAtOnce is how many of an apply's operations run at once,
	// stated on a running rollout's counts. Nil, or a zero result, leaves it
	// unstated.
	operationsAtOnce OperationsAtOnceFunc
	// cutoverFreeze says whether a freeze holds an apply's cutover. Nil
	// leaves the cutover footer as it is with no freeze.
	cutoverFreeze CutoverFreezeFunc
	// plans remembers the plan rows this apply's members run, so the progress
	// comment reads each once for the observer's life, not once per render.
	plans planIdentities
	// shardedPlans remembers what each sharded apply's stored plan says about
	// its finalizers and table sizes once it has been read; see
	// shardedPlanCache.
	shardedPlans *shardedPlanCache
	logger       interface {
		Debug(msg string, args ...any)
		Info(msg string, args ...any)
		Warn(msg string, args ...any)
		Error(msg string, args ...any)
	}

	// superseded latches once the observer's own lease loses the apply to a
	// newer claim. Losing the own lease is permanent for this observer — the
	// lease token never becomes current again — so later side-effect checks
	// skip the storage re-read and log at debug instead of repeating the
	// takeover warning on every progress tick.
	superseded atomic.Bool

	// OnTerminalHook is called after the summary comment is posted.
	// Used by the webhook handler to update check runs on terminal state.
	// Optional — nil means no hook.
	OnTerminalHook func(apply *storage.Apply)

	// onTargetsFinished is CommentObserverConfig.OnTargetsFinishedHook, and
	// finishedTargetsReported is the count of finished targets it last took,
	// guarded by mu.
	onTargetsFinished       func(apply *storage.Apply) bool
	finishedTargetsReported int

	// clock is the time source used for adaptive rate-limit math. Defaults
	// to clock.Real{} in NewCommentObserver; tests may inject a *clock.Fake
	// via clock.NewFake(start).
	clock clock.Clock

	// aggregateTerminalCASWinner marks a one-shot observer used by the operator
	// to publish an apply's single terminal summary after it won the transition
	// that made the apply terminal: the aggregate projection compare-and-swap,
	// or the retryable-expiry pass that settled the apply. Neither holds the
	// parent apply lease, so the per-driver apply-lease authority does not
	// apply; the won transition is the authority. It bypasses the apply-lease
	// checks and lease-scoped storage writes accordingly.
	aggregateTerminalCASWinner bool

	// authorityOwner identifies this process to the durable progress-comment
	// authority claim (see ClaimProgressCommentAuthority). It is
	// process-scoped, not observer-instance-scoped, so a replacement observer
	// in the same process (e.g. after a re-registration) takes the authority
	// over immediately instead of waiting out its predecessor's staleness
	// window, while observers on other pods still hand over only through the
	// claim.
	authorityOwner string

	mu               sync.Mutex
	lastProgressPost time.Time
	// lastRendered is the progress snapshot the tracked comment last showed;
	// progressCommentDue judges movement against it. Rotations that post a
	// fresh comment record only the state they rendered.
	lastRendered      progressSnapshot
	stagnantTicks     int
	hasCutoverComment bool
	resumeRotated     bool
	// terminalPublishedState is the terminal state this observer last
	// published, cleared when it next sees the apply in flight. A rollout's
	// operations run on several clients that each hold the observer and each
	// deliver the settled apply's terminal state, so a delivery of the same
	// state with no progress in between is a duplicate. A stop followed by a
	// start reaches the observer as progress first, so the later terminal
	// state still publishes.
	terminalPublishedState string

	// resumeSupersedePending marks that this observer's resume rotation posted
	// its fresh comment but failed to consume the summary marker. The marker is
	// the durable "summary owed" signal: left active with a posted comment ID,
	// the next terminal publish would lose both claim legs and the completion
	// summary would never post. Later ticks retry only the supersede until it
	// lands.
	resumeSupersedePending bool

	// resumeSummaryCommentID is the GitHub comment ID of the summary this
	// observer's resume rotation rotated for: the only summary marker the
	// rotation may consume.
	resumeSummaryCommentID int64

	// settledControlRotations records the control-phase rotations this
	// observer already rotated for (or confirmed the tracked comment
	// covers), so later ticks skip the storage re-read. Guarded by mu like
	// the other per-drive rotation flags.
	settledControlRotations map[controlRotationKey]bool

	// cutoverRotated marks that this observer already rotated in a fresh
	// progress comment after a deferred cutover completed (or confirmed the
	// tracked comment postdates the cutover), so later ticks skip the storage
	// re-read.
	cutoverRotated bool

	// pendingRotation remembers a fresh progress comment that is live on the PR
	// but whose tracking write failed, so later ticks adopt it (retry the write
	// with the known comment ID) instead of posting a duplicate.
	pendingRotation *pendingProgressRotation

	// freezesSettled is true once this observer knows the tracked progress row
	// owes no freeze. It starts false, so the first tick reads the durable
	// marker a prior drive may have left, and every failed freeze attempt sets
	// it false again, so later ticks keep retrying until the fold lands.
	freezesSettled bool

	// rotationDeferred is set during a tick when a rotation was due but is
	// waiting for an owed freeze. That tick skips the in-place progress edit:
	// the tracked comment is the one the rotation will fold, and editing it
	// would freeze it with the state the command produced instead of the
	// state its own period ended in. It is cleared at the start of each tick.
	rotationDeferred bool

	// progressCommentCreatedAt is when the tracked progress comment was
	// created: the age progressEditInterval decays the edit spacing by. It is
	// read off each confirmed edit's GitHub response, so a restarted or handed
	// over drive resumes at the spacing the comment's real age earns rather than
	// at the fastest one. Until an edit reports it, it holds an estimate: the
	// first progress tick, or the moment a rotation posted a fresh comment.
	progressCommentCreatedAt time.Time

	// progressEditRetryAt holds back the retry of a progress edit that failed,
	// so a pending state change is retried at the fastest cadence instead of on
	// every tick while GitHub keeps failing. Zero when the last edit succeeded.
	progressEditRetryAt time.Time

	// progressShownCadence is the spacing the progress comment's footer
	// currently promises ("changes show within ~X"). When the comment's age
	// earns a longer spacing, the next tick publishes the new footer before the
	// longer spacing applies, so the comment never promises a shorter wait than
	// a change will get. Zero until this observer has shown an edit.
	progressShownCadence time.Duration

	// authorityMu guards the per-callback memo of the durable progress-comment
	// authority decision below. It is separate from mu because OnProgress holds
	// mu for its entire tick while OnTerminal runs without it, and the gate is
	// reached from inside both.
	authorityMu sync.Mutex
	// authorityDecided marks that the authority decision was already made
	// during the current observer callback, so the gate's later invocations on
	// the same callback reuse authorityHeld instead of re-reading storage and
	// re-writing the claim row. Each callback starts with a fresh decision.
	authorityDecided bool
	authorityHeld    bool

	// lastWritten remembers, per GitHub comment ID, the content key
	// (templates.CommentContentKey) of the body this observer last wrote and
	// when it was confirmed written, so an edit whose visible content is
	// unchanged is skipped instead of PATCHing an identical comment — until
	// unchangedCommentHeartbeat elapses, when a refresh edit goes through so
	// the "Last updated" footer keeps proving liveness. Guarded by its own
	// mutex rather than o.mu: every caller already holds o.mu, and o.mu is not
	// re-entrant, so taking it again here would deadlock.
	lastWrittenMu sync.Mutex
	lastWritten   map[int64]writtenContent
}

// writtenContent records what an observer last wrote to a GitHub comment and
// when, so unchanged re-renders can be skipped until the liveness heartbeat
// elapses. firstWrittenAt is when this observer first wrote the comment, not
// when the comment was created; it anchors the grace window and carries
// forward across edits. A rotation to a fresh comment ID starts a new grace
// window, and so does a new observer taking over an existing comment after a
// restart or a lease handover.
type writtenContent struct {
	contentKey     string
	writtenAt      time.Time
	firstWrittenAt time.Time
}

// pendingProgressRotation identifies a rotation progress comment that was
// posted but not tracked: the comment exists on the PR while the stored row
// still points at its predecessor. Adoption retries only the tracking write —
// never another post — so duplicates stay bounded.
type pendingProgressRotation struct {
	// commentID is the posted comment's GitHub ID.
	commentID int64
	// phase is the control phase the comment was posted in (empty when none),
	// recorded on the tracked row at adoption so the durable rotation signal
	// survives the retried write.
	phase string
	// cutoverOperationID is the rollout member whose cutover the comment
	// tracks (0 when none), recorded on the tracked row at adoption alongside
	// the phase.
	cutoverOperationID int64
	// reason selects the frozen rendering the superseded comment is owed.
	reason supersededProgressReason
	// supersededCommentID is the prior tracked comment, still owed its freeze.
	supersededCommentID int64
}

const (
	// Adaptive polling intervals — same as watchApplyProgress.
	activeInterval   = 5 * time.Second
	stagnantInterval = 30 * time.Second
	stagnantThresh   = 3 // consecutive unchanged ticks before slowing down

	// unchangedCommentHeartbeat bounds how long an unchanged tracked comment
	// may go without a re-edit. Content-identical edits are normally skipped
	// to save GitHub write budget, but the "Last updated" footer doubles as a
	// liveness signal: a periodic refresh keeps a stalled apply's comment from
	// reading as abandoned. Content changes always edit immediately.
	unchangedCommentHeartbeat = 10 * time.Minute

	// unchangedCommentGraceWindow is how long a freshly written comment keeps
	// refreshing on every tick even when its content is unchanged. A young
	// comment is the one being actively watched — the requester just started
	// or resumed the apply — and an early stall (setup, throttling) must not
	// read as SchemaBot going silent, so unchanged-edit skipping only begins
	// once the comment ages past this window. The window is measured from
	// when this observer first wrote the comment, so its cost recurs once per
	// observer that drives the comment, including a new driver after a restart
	// or a lease handover.
	unchangedCommentGraceWindow = 10 * time.Minute

	// progressEditDecayMaxInterval is the edit spacing once the progress
	// comment is older than the last progressEditDecaySchedule step. It
	// matches unchangedCommentHeartbeat, so the oldest comments refresh at the
	// same pace whether or not their progress moves.
	progressEditDecayMaxInterval = unchangedCommentHeartbeat
)

// progressEditDecayStep is one rung of the age-decayed edit cadence: while the
// progress comment is younger than age, edits are spaced at least interval
// apart.
type progressEditDecayStep struct {
	age      time.Duration
	interval time.Duration
}

// progressEditDecaySchedule spaces progress comment edits further apart as the
// comment ages. A young comment is the one the requester is watching, so it
// updates every few seconds; a copy that has run for hours is checked now and
// then, and every edit spends the installation's shared GitHub request budget.
// The CLI stays the high-resolution view of progress. A change of apply,
// rollout member, or table state skips the spacing (progressChangeIsUrgent),
// so the decay never delays a state change reaching the PR.
var progressEditDecaySchedule = []progressEditDecayStep{
	{age: 10 * time.Minute, interval: activeInterval},
	{age: time.Hour, interval: 30 * time.Second},
	{age: 2 * time.Hour, interval: time.Minute},
	{age: 4 * time.Hour, interval: 2 * time.Minute},
	{age: 6 * time.Hour, interval: 5 * time.Minute},
}

// progressEditInterval returns the minimum spacing between edits of a progress
// comment of the given age.
func progressEditInterval(age time.Duration) time.Duration {
	for _, step := range progressEditDecaySchedule {
		if age < step.age {
			return step.interval
		}
	}
	return progressEditDecayMaxInterval
}

// freshProgressCommentCadence is the edit spacing a newly posted progress
// comment starts on: the first rung of the decay schedule.
func freshProgressCommentCadence() time.Duration {
	return progressEditDecaySchedule[0].interval
}

// CommentObserverConfig holds the parameters for creating a CommentObserver.
type CommentObserverConfig struct {
	GHClient       github.GitHubClientFactory
	Storage        storage.Storage
	Repo           string
	PR             int
	InstallationID int64
	ApplyID        int64
	ApplyLease     storage.ApplyLease
	DeferCutover   bool
	SupportChannel api.SupportChannelConfig

	// CLIName is the tool name the CLI command hints in the observer's
	// comments start with, the server's cli_name. Empty renders the CLI's own
	// default.
	CLIName string

	// Tenant is the deployment's tenant identity, carried into every pasteable
	// command hint the observer's comments render. Empty on single-tenant
	// deployments.
	Tenant string

	// EngineLogs reads the engine's own lines back from the data planes that
	// ran an apply, so a failed apply's summary comment carries the engine's
	// account of the failure alongside SchemaBot's. Optional — nil leaves the
	// engine-logs fold off the summary.
	EngineLogs EngineLogReader

	// OperationsAtOnce is how many of an apply's operations run at once: the
	// server's max_drivers_per_apply, lowered where a remote deployment runs
	// fewer of its operations at once. A running sharded or multi-target
	// comment states it beside its counts. Nil leaves it unstated.
	OperationsAtOnce OperationsAtOnceFunc

	// CutoverFreeze says whether a freeze holds an apply's deferred cutover,
	// so a footer offering the cutover command offers the one that gets
	// through it. Nil leaves the footer as it is with no freeze.
	CutoverFreeze CutoverFreezeFunc

	// shardedPlans is the sharded plan cache shared with every other
	// comment render in the process. Nil gives the observer a cache of its own.
	shardedPlans *shardedPlanCache

	Logger interface {
		Debug(msg string, args ...any)
		Info(msg string, args ...any)
		Warn(msg string, args ...any)
		Error(msg string, args ...any)
	}

	// OnTerminalHook is called after the summary comment is posted.
	// Used to update check runs on terminal state.
	OnTerminalHook func(apply *storage.Apply)

	// OnTargetsFinishedHook is called on a progress tick that edits the
	// comment of a rollout across several targets after one more of its targets
	// finished, so the Check Run can show the new count. It reports whether it
	// took the refresh; one it declines is offered again on a later tick.
	// Optional — nil means no hook.
	OnTargetsFinishedHook func(apply *storage.Apply) bool

	// Clock is the time source for adaptive rate-limit math. Optional —
	// nil or typed-nil defaults to clock.Real{} (via clock.Default). Tests
	// inject a *clock.Fake via clock.NewFake(start) to make the
	// stagnant / active transition observable without sleeping.
	Clock clock.Clock
}

// SetApplyID sets the apply ID after the apply record is created.
// Called before the observer is registered for progress notifications.
func (o *CommentObserver) SetApplyID(id int64) {
	o.applyID = id
}

// logError logs an observer error with the identifying fields operators need
// to correlate GitHub side effects with an apply: repo, PR, and the apply
// identifier. Without them, a log search scoped to one apply silently misses
// every GitHub-side failure for that apply.
// logFields builds the observer's triage attributes — repo, PR, and (when the
// apply is in hand) its identifiers — followed by the call-specific args.
func (o *CommentObserver) logFields(apply *storage.Apply, args ...any) []any {
	fields := []any{
		"repo", o.repo,
		"pr", o.pr,
	}
	if apply != nil {
		fields = append(fields,
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
		)
	}
	return append(fields, args...)
}

func (o *CommentObserver) logError(apply *storage.Apply, msg string, args ...any) {
	o.logger.Error(msg, o.logFields(apply, args...)...)
}

func (o *CommentObserver) logInfo(apply *storage.Apply, msg string, args ...any) {
	fields := []any{
		"repo", o.repo,
		"pr", o.pr,
	}
	if apply != nil {
		fields = append(fields,
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
		)
	}
	o.logger.Info(msg, append(fields, args...)...)
}

func (o *CommentObserver) logDebug(apply *storage.Apply, msg string, args ...any) {
	fields := []any{
		"repo", o.repo,
		"pr", o.pr,
	}
	if apply != nil {
		fields = append(fields,
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
		)
	}
	o.logger.Debug(msg, append(fields, args...)...)
}

// NewCommentObserver creates a new CommentObserver for posting PR comments.
func NewCommentObserver(cfg CommentObserverConfig) *CommentObserver {
	clk := clock.Default(cfg.Clock)
	shardedPlans := cfg.shardedPlans
	if shardedPlans == nil {
		shardedPlans = newShardedPlanCache()
	}
	return &CommentObserver{
		ghClient:          cfg.GHClient,
		stor:              cfg.Storage,
		repo:              cfg.Repo,
		pr:                cfg.PR,
		installationID:    cfg.InstallationID,
		applyID:           cfg.ApplyID,
		applyLease:        cfg.ApplyLease,
		deferCutover:      cfg.DeferCutover,
		supportChannel:    cfg.SupportChannel,
		cliName:           cfg.CLIName,
		tenant:            cfg.Tenant,
		engineLogs:        cfg.EngineLogs,
		operationsAtOnce:  cfg.OperationsAtOnce,
		cutoverFreeze:     cfg.CutoverFreeze,
		shardedPlans:      shardedPlans,
		logger:            cfg.Logger,
		OnTerminalHook:    cfg.OnTerminalHook,
		onTargetsFinished: cfg.OnTargetsFinishedHook,
		clock:             clk,
		authorityOwner:    storage.LeaseOwnerProcess() + "/comment-observer",
		lastWritten:       map[int64]writtenContent{},
	}
}

// NewAggregateTerminalCommentObserver builds a one-shot observer for the
// operator to publish an apply's single terminal summary after it won the
// aggregate projection compare-and-swap. The CAS win — not a parent apply
// lease — is the authority for the comment edits, so this observer bypasses
// the per-driver apply-lease checks; the separate summary post is additionally
// serialized by the summary-marker claim against any still-live per-driver
// observer. Only OnTerminal is meant to be called on it.
func NewAggregateTerminalCommentObserver(cfg CommentObserverConfig) *CommentObserver {
	o := NewCommentObserver(cfg)
	o.aggregateTerminalCASWinner = true
	return o
}

// OnProgress is called on each progress poller tick. Rate-limits updates
// to avoid excessive GitHub API calls. Handles the comment lifecycle:
// progress edits, cutover comment creation, and state-change notifications.
func (o *CommentObserver) OnProgress(apply *storage.Apply, tasks []*storage.Task) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !state.IsTerminalApplyState(apply.State) {
		o.terminalPublishedState = ""
	}
	o.resetProgressCommentAuthorityDecision()
	if !o.leaseStillOwnsObserver(apply, "progress") {
		return
	}

	now := o.clock.Now()
	currentState := apply.State

	// Check for a live cutover prompt comment, which an apply parked at the
	// gate behind a separate prompt still carries. A superseded row is an
	// already-rotated-away prompt from an earlier drive, not a live cutover
	// comment — treating it as live would re-mute the observer. The durable
	// row is what keeps every fresh observer on a restart or re-claimed drive
	// muted behind the prompt rather than editing the frozen progress comment.
	if !o.hasCutoverComment {
		checkCtx, checkCancel := context.WithTimeout(context.Background(), 2*time.Second)
		cutover, err := o.stor.ApplyComments().Get(checkCtx, o.applyID, state.Comment.Cutover)
		if err != nil {
			o.logError(apply, "observer: failed to check for cutover comment", "error", err)
		} else if cutover != nil && cutover.SupersededAt == nil {
			if o.cutoverRotated {
				// This observer already rotated away from the prompt, so the row
				// can only still read live because its supersede write failed.
				// Retry consuming it and keep editing the fresh comment instead
				// of re-muting on the spent prompt.
				o.logInfo(apply, "observer: cutover comment still live after rotation; retrying supersede")
				o.supersedeCutoverComment(checkCtx, apply)
			} else {
				o.hasCutoverComment = true
			}
		}
		checkCancel()
	}

	// A prior tick's rotation comment may be live on the PR but untracked.
	// Adopt it before considering any rotation — including the post-cutover
	// one below — so the tracking write is retried with the known comment ID
	// instead of a rotation reading the stale tracked row and posting a
	// duplicate, or a later adoption overwriting the row a rotation just
	// wrote. While adoption keeps failing, rotations stay blocked but the
	// tick's normal progress edit below still lands on the prior comment —
	// the tracked one.
	adopted := o.pendingRotation == nil || o.adoptPendingRotationComment(apply)

	// A freeze a rotation could not finish is retried on every tick until it
	// lands, not only when the next rotation is considered: the control-phase
	// and post-cutover rotations stop re-reading the tracked row once they
	// settle, so without this a failed fold would wait for another drive.
	if adopted && !o.freezesSettled {
		o.retryOwedFreezesFromStorage(apply)
	}

	// A deferred apply parked at the cutover gate is not a command taking
	// effect, so the progress comment moves to waiting for cutover in place,
	// with the cutover command in its footer; the operator's cutover is what
	// rotates a fresh comment in (rotateProgressCommentForControlPhase).
	//
	// A live cutover prompt row is an apply that parked behind a separate
	// prompt comment, which nothing posts anymore. While it is live, stop
	// editing — the prompt is the active comment and the progress comment
	// stays frozen. Rotate a fresh progress comment in only when the apply has
	// provably moved past the cutover gate into a post-cutover phase (revert
	// window, reverting, skipping revert): the prompt's call to action is
	// spent, and the operator looks at the bottom of the PR for the effect of
	// the cutover command.
	// Terminal states are left to OnTerminal, which completes the cutover
	// comment itself. Every other state keeps the observer muted — a restart
	// recovery re-copying a parked apply, a retryable failure at the gate, a
	// stop — because no cutover has happened, so a rotation would fold the
	// unanswered prompt under a false "Cutover complete" record.
	if o.hasCutoverComment {
		if !postCutoverPhase(controlPhase(apply.State)) {
			return
		}
		if adopted && o.rotateProgressCommentAfterCutover(apply, tasks) {
			o.lastRendered.state = currentState
			o.lastProgressPost = now
			o.stagnantTicks = 0
			o.restartProgressCommentAge(now)
		}
		return
	}

	o.rotationDeferred = false
	if adopted {
		// A summary comment present while the apply is active again means the apply
		// was stopped and has resumed — stopped is the only terminal state that
		// returns to active. Post a fresh progress comment to track the resumed row
		// copy and leave the prior comment frozen at "Stopped" as the record of where
		// the apply paused.
		if !state.IsTerminalApplyState(apply.State) && o.rotateProgressCommentForResume(apply, tasks) {
			o.lastRendered.state = currentState
			o.lastProgressPost = now
			o.stagnantTicks = 0
			o.restartProgressCommentAge(now)
			return
		}

		// A control operation taking effect (cutover, revert, skip-revert)
		// likewise gets a fresh progress comment: the user just issued the
		// command, so its effect belongs at the bottom of the PR timeline, with
		// the old comment frozen at its pre-operation state as the record.
		if o.rotateProgressCommentForControlPhase(apply, tasks) {
			o.lastRendered.state = currentState
			o.lastProgressPost = now
			o.stagnantTicks = 0
			o.restartProgressCommentAge(now)
			return
		}
	}
	if o.rotationDeferred {
		// owedFreezeDefersRotation logged the deferral. The comment keeps the
		// state it will be folded with until the rotation lands.
		return
	}

	// The operation rows are loaded ahead of the rate-limit decision because
	// the statement position they carry is part of what counts as movement;
	// the same rows then feed the render, so the comment shows the position
	// that made it due. A failed load leaves the position out of this tick's
	// signal and the render falls back to the single-deployment layout, which
	// logs the failure.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ops, opsErr := o.stor.ApplyOperations().ListByApply(ctx, o.applyID)
	if opsErr != nil {
		o.logger.Debug("observer: failed to load apply operations for the comment freshness check; the statement position will not count as movement this tick",
			"apply_id", o.applyID, "error", opsErr)
	}
	snapshot := progressSnapshotOf(currentState, tasks, ops)
	cadence, due := o.progressCommentDue(now, snapshot)
	if !due {
		return
	}

	// The footer says how soon a change reaches the comment, which is the
	// cadence: a stalled apply edits less often than that, but any change still
	// lands within it.
	body := o.statusCommentFromOps(apply, ops, opsErr, tasks, o.shardsByTable(ctx, apply, ops), cadence)
	edit := o.editTrackedComment(apply, state.Comment.Progress, body)
	o.recordProgressEdit(now, snapshot, cadence, edit)
	// The Check Run refresh does not depend on the comment edit landing: a
	// deleted or unreachable progress comment must not keep a finished target
	// off the Check Run.
	if opsErr == nil {
		o.reportFinishedTargets(apply, ops)
	}
}

// reportFinishedTargets hands the hook a rollout whose count of finished
// targets rose since the hook last took one. It runs only on a tick that is
// due a comment edit, so the Check Run is refreshed no more often than the
// comment. A single-target apply is left to the terminal refresh, which
// already reports its one target.
func (o *CommentObserver) reportFinishedTargets(apply *storage.Apply, ops []*storage.ApplyOperation) {
	if o.onTargetsFinished == nil {
		return
	}
	tally := tallyTargets(ops)
	if tally.Total <= 1 || tally.Complete <= o.finishedTargetsReported {
		return
	}
	if !o.leaseStillOwnsObserver(apply, "refresh Check Run for finished rollout targets") {
		return
	}
	if !o.onTargetsFinished(apply) {
		o.logger.Debug("observer: Check Run refresh for finished rollout targets declined; a later tick offers it again",
			append(apply.LogAttrs(), "complete_targets", tally.Complete, "total_targets", tally.Total)...)
		return
	}
	o.logger.Debug("observer: refreshing Check Run for finished rollout targets",
		append(apply.LogAttrs(), "complete_targets", tally.Complete, "total_targets", tally.Total)...)
	o.finishedTargetsReported = tally.Complete
}

// progressSnapshot is the freshness signal for the tracked progress comment:
// the figures whose movement between polls means the comment is out of date.
type progressSnapshot struct {
	state string
	// memberStates fingerprints the state of every rollout member and table.
	// A change there (a member failing and pausing the rest, a table finishing)
	// is news to whoever watches the PR, so like an apply state change it
	// skips the edit spacing.
	memberStates string
	rowsCopied   int64
	// steps fingerprints every operation's statement position and the server's
	// work on the running statement. It is what moves for an engine that
	// executes a statement sequence and reports no row counts, so without it
	// such an apply would read as stalled from its first poll and its position
	// would refresh only at the slow interval.
	steps string
}

func progressSnapshotOf(applyState string, tasks []*storage.Task, ops []*storage.ApplyOperation) progressSnapshot {
	snapshot := progressSnapshot{state: applyState, steps: progressFingerprint(ops)}
	var members strings.Builder
	for _, op := range ops {
		fmt.Fprintf(&members, "o%d=%s;", op.ID, op.State)
	}
	for _, t := range tasks {
		snapshot.rowsCopied += t.RowsCopied
		fmt.Fprintf(&members, "t%d=%s;", t.ID, t.State)
	}
	snapshot.memberStates = members.String()
	return snapshot
}

// progressChangeIsUrgent reports whether the change from the rendered snapshot
// to the current one is a change of state (the apply's, a rollout member's, or
// a table's) rather than of progress figures. A state change is rendered at
// once, whatever the edit spacing.
func progressChangeIsUrgent(rendered, current progressSnapshot) bool {
	return current.state != rendered.state || current.memberStates != rendered.memberStates
}

// progressCommentDue applies the adaptive rate limit and reports the edit
// spacing for the progress comment's age (progressEditInterval) and whether the
// comment is due an edit on this tick. Edits land at that spacing while the
// snapshot keeps moving and slow to at least stagnantInterval once it has held
// still for stagnantThresh consecutive ticks; a state change is rendered at
// once. Only a shown edit records the snapshot as rendered (recordProgressEdit),
// so a failed edit leaves the change pending for the next due tick.
//
// Movement is judged against the snapshot the comment last rendered, not the
// last one observed. A change that arrives inside the interval therefore stays
// pending — every tick until the interval elapses still reads as movement — and
// is rendered on the first due tick. Comparing against the last observed
// snapshot instead would count the ticks after the change as stagnant and, for
// a figure that moves rarely, defer rendering it to the slow interval.
func (o *CommentObserver) progressCommentDue(now time.Time, current progressSnapshot) (time.Duration, bool) {
	cadence := progressEditInterval(o.progressCommentAge(now))
	if now.Before(o.progressEditRetryAt) {
		return cadence, false // a failed edit is waiting out its retry spacing
	}
	if o.footerPromisesShorterWait(cadence) {
		return cadence, true // publish the longer spacing before enforcing it
	}
	sinceLastPost := now.Sub(o.lastProgressPost)

	if current == o.lastRendered {
		o.stagnantTicks++
		interval := cadence
		if o.stagnantTicks >= stagnantThresh {
			interval = max(cadence, stagnantInterval)
		}
		return cadence, sinceLastPost >= interval
	}
	o.stagnantTicks = 0
	if progressChangeIsUrgent(o.lastRendered, current) {
		return cadence, true
	}
	return cadence, sinceLastPost >= cadence
}

// footerPromisesShorterWait reports whether the comment's footer promises a
// change will show sooner than the spacing the comment's age now earns. That
// happens when the age crosses into a slower step, and after a restart once the
// first edit learns the comment's real age from GitHub.
func (o *CommentObserver) footerPromisesShorterWait(cadence time.Duration) bool {
	return o.progressShownCadence > 0 && cadence > o.progressShownCadence
}

// recordProgressEdit settles a due progress tick. A shown edit (written, or
// skipped because GitHub already shows that content) records the snapshot as
// rendered and, when GitHub reported it, the comment's creation time. A failed
// edit records nothing, so the change stays pending, and holds the retry back
// by the fastest cadence. A shown edit also records the cadence its footer
// promised.
func (o *CommentObserver) recordProgressEdit(now time.Time, current progressSnapshot, cadence time.Duration, edit trackedCommentEdit) {
	if !edit.shown {
		o.progressEditRetryAt = now.Add(freshProgressCommentCadence())
		return
	}
	o.progressEditRetryAt = time.Time{}
	o.lastRendered = current
	o.lastProgressPost = now
	o.progressShownCadence = cadence
	if !edit.commentCreatedAt.IsZero() {
		o.progressCommentCreatedAt = edit.commentCreatedAt
	}
}

// progressCommentAge returns how old the tracked progress comment is. Until an
// edit has reported the comment's creation time, the first call anchors an
// estimate at its own tick, so a drive with nothing confirmed yet starts at the
// fastest cadence and its first edit learns the real age.
func (o *CommentObserver) progressCommentAge(now time.Time) time.Duration {
	if o.progressCommentCreatedAt.IsZero() {
		o.progressCommentCreatedAt = now
	}
	return max(now.Sub(o.progressCommentCreatedAt), 0)
}

// restartProgressCommentAge marks the tracked progress comment as new: a
// rotation just posted it, because someone acted on the apply and is watching
// the PR again, so it starts back at the fastest cadence.
func (o *CommentObserver) restartProgressCommentAge(now time.Time) {
	o.progressCommentCreatedAt = now
	o.progressEditRetryAt = time.Time{}
	o.progressShownCadence = freshProgressCommentCadence()
}

// OnTerminal is called when the apply reaches a terminal state.
// Edits the active comment to final state, posts summary comment,
// and updates check runs.
func (o *CommentObserver) OnTerminal(apply *storage.Apply, tasks []*storage.Task) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.terminalPublishedState != "" && state.IsState(apply.State, o.terminalPublishedState) {
		o.logDebug(apply, "observer: this terminal state is already published; skipping the duplicate delivery",
			"state", apply.State)
		return
	}
	o.terminalPublishedState = apply.State
	o.resetProgressCommentAuthorityDecision()
	if !o.leaseStillOwnsObserver(apply, "terminal") {
		return
	}
	// A resume rotation whose marker write failed still owes it. Settling it
	// now, with the apply terminal, marks the marker rotated past, so the
	// summary claim below is not blocked by the summary the rotation already
	// rotated away. A failure here leaves the marker as it was: the claim then
	// loses to it, and summary reconciliation cannot tell that summary is owed.
	if o.resumeSupersedePending {
		o.supersedeResumeSummaryMarker(apply)
	}
	// A rotation's fresh comment may be live on the PR but still untracked —
	// the tracking write failed and no later progress tick landed the
	// adoption. This is the last chance to adopt it: on success the terminal
	// rendering below edits the fresh comment and its predecessor is frozen.
	// If the adoption still fails, the terminal rendering lands on the tracked
	// (prior) comment and the fresh comment stays at its last progress
	// rendering on the PR.
	if o.pendingRotation != nil && !o.adoptPendingRotationComment(apply) {
		o.logError(apply, "observer: posted-but-untracked rotation comment could not be adopted before the terminal publish; it stays at its last progress rendering",
			"github_comment_id", o.pendingRotation.commentID)
	}
	// Determine which comment to edit to final state.
	// If a cutover comment exists, edit that and leave the progress comment
	// frozen at its last state. Otherwise edit the progress comment.
	activeCommentState := state.Comment.Progress
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A superseded cutover row was already rotated away into a fold — the
	// tracked progress comment is the active one, not the spent prompt.
	cutover, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Cutover)
	if err != nil {
		o.logError(apply, "observer: failed to check for cutover comment on terminal", "error", err)
	} else if cutover != nil && cutover.SupersededAt == nil {
		activeCommentState = state.Comment.Cutover
		// A live row whose tracked progress comment records a post-cutover
		// phase is a spent prompt whose supersede write failed: the rotation
		// already happened and the fresh progress comment is the active one.
		// Consume the stale row and complete the fresh comment instead of
		// overwriting the folded prompt with the terminal summary — this
		// durable check covers a fresh observer whose only call is OnTerminal.
		// On a tracked-row read failure the prompt stays the active comment,
		// the same routing a genuinely died-at-the-gate apply gets.
		tracked, terr := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
		if terr != nil {
			o.logError(apply, "observer: failed to load tracked progress comment on terminal; completing the cutover comment", "error", terr)
		} else if tracked != nil && postCutoverPhase(trackedPhase(tracked)) {
			o.supersedeCutoverComment(ctx, apply)
			activeCommentState = state.Comment.Progress
		}
	}

	// Load the operation rows once and reuse them for the ownership decision and
	// both comment renders below, so the terminal path reads apply_operations a
	// single time per callback.
	ops, opsErr := o.stor.ApplyOperations().ListByApply(ctx, o.applyID)
	shardsByTable := o.shardsByTable(ctx, apply, ops)

	if activeCommentState == state.Comment.Cutover {
		// The cutover comment IS the completion comment, so editing it to the
		// summary format is the terminal publish — there is no separate summary
		// comment to duplicate. Always edit it to its terminal rendering so it
		// never stays frozen at "cutting over"; for a multi-operation apply the
		// aggregate CAS-winner observer re-edits it with the full task set. The
		// summary marker is always upserted so FindMissingSummaryComment (outbox
		// query) doesn't false-positive on restart for cutover applies.
		finalBody := o.summaryCommentFromOps(ctx, apply, ops, opsErr, tasks, shardsByTable)
		o.editTrackedComment(apply, activeCommentState, finalBody)
		o.markSummaryPosted(apply, activeCommentState)
		// The prompt is the completion comment, but the tracked progress
		// comment still gets its final per-operation status freeze — it last
		// rendered the cutover gate and its pasteable cutover command, and must
		// not keep advertising a spent gate as live.
		o.finalizeTrackedProgressCommentAtTerminal(apply, cutover.GitHubCommentID, ops, opsErr, tasks, shardsByTable)
		if state.IsState(apply.State, state.Apply.Stopped) {
			// Stopped is the only terminal state that returns to active. The
			// prompt now carries the stop record, so consume its row —
			// otherwise a resumed drive finds a live prompt row and mutes
			// behind the stop record instead of tracking the resumed copy in
			// the fresh comment the resume rotation posts.
			o.supersedeCutoverComment(ctx, apply)
		}
	} else {
		// Edit the progress comment to its final state (completed bars / error).
		// This is the per-operation status freeze, not the apply-level summary, so
		// it always runs; the aggregate publisher re-edits it with the full task
		// set for multi-operation applies.
		finalBody := o.statusCommentFromOps(apply, ops, opsErr, tasks, shardsByTable, 0)
		o.editTrackedComment(apply, activeCommentState, finalBody)

		// Post a separate summary comment. A new comment is more reliable than
		// an edit — GitHub renders edits with a delay, but new comments appear
		// immediately and trigger notifications for PR subscribers. A
		// multi-operation (fan-out) apply publishes its single apply-level
		// summary through the operator's aggregate CAS-winner observer instead
		// (see publishTerminalSummaryIfWon / NewAggregateTerminalCommentObserver),
		// so a per-driver observer holding one operation's task slice must defer
		// to it rather than post a duplicate, partial summary.
		if o.shouldPublishSeparateSummary(apply, ops, opsErr) {
			summaryBody := o.summaryCommentFromOps(ctx, apply, ops, opsErr, tasks, shardsByTable)
			o.publishClaimedSummary(apply, summaryBody)
		}
	}

	// Run terminal hook (e.g., update check runs)
	if !o.leaseStillOwnsObserver(apply, "terminal hook") {
		return
	}
	if o.OnTerminalHook != nil {
		o.OnTerminalHook(apply)
	}
}

// shouldPublishSeparateSummary reports whether this observer owns the separate
// apply-level terminal summary comment for a non-cutover apply, given the apply's
// already-loaded operation rows. The aggregate CAS-winner observer (built by
// NewAggregateTerminalCommentObserver after winning the non-terminal→terminal
// projection CAS) always owns it. A per-driver observer owns it only for a
// single-operation apply: a multi-operation apply has its summary published once
// by the aggregate observer, which re-derives the parent from every
// apply_operation and renders the full task set, so a per-driver observer here —
// holding one operation's task slice — must defer to it rather than post a
// duplicate, partial summary. On a load failure it returns false so no partial
// or duplicate summary is posted; startup reconciliation
// (FindMissingSummaryComment) repairs a genuinely missing one.
func (o *CommentObserver) shouldPublishSeparateSummary(apply *storage.Apply, ops []*storage.ApplyOperation, opsErr error) bool {
	if o.aggregateTerminalCASWinner {
		return true
	}
	if opsErr != nil {
		o.logError(apply, "observer: failed to load apply operations for terminal summary ownership; leaving summary to reconciliation",
			"error", opsErr)
		return false
	}
	if len(ops) > 1 {
		o.logInfo(apply, "observer: deferring terminal summary to aggregate publisher for multi-operation apply",
			"operation_count", len(ops))
		return false
	}
	return true
}

// finalizeTrackedProgressCommentAtTerminal edits the tracked progress comment
// to its final per-operation status rendering when the cutover prompt is the
// completion comment. The prompt carries the terminal summary, and the
// progress comment gets the same status freeze the non-cutover terminal path
// writes, so no comment on the timeline keeps rendering the cutover gate as
// live. It runs for every terminal state, including stopped — a stopped
// rendering is a correct record, and the resume rotation posts the fresh
// comment when the apply returns to active. A superseded row was already
// folded into a details block pointing at its successor and must not be
// unfolded by an edit; a row tracking the prompt's own GitHub comment already
// carries the terminal summary and must not be edited over it.
func (o *CommentObserver) finalizeTrackedProgressCommentAtTerminal(apply *storage.Apply, promptCommentID int64, ops []*storage.ApplyOperation, opsErr error, tasks []*storage.Task, shardsByTable map[string][]*storage.Task) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment for its terminal status freeze; it stays at its last progress rendering", "error", err)
		return
	}
	if tracked == nil {
		// Nothing renders the gate, so there is nothing to freeze.
		o.logInfo(apply, "observer: no tracked progress comment to freeze at terminal")
		return
	}
	if tracked.SupersededAt != nil {
		o.logInfo(apply, "observer: tracked progress comment already superseded; skipping its terminal status freeze")
		return
	}
	if tracked.GitHubCommentID == promptCommentID {
		o.logInfo(apply, "observer: tracked progress comment is the cutover prompt; the terminal summary already covers it")
		return
	}
	finalBody := o.statusCommentFromOps(apply, ops, opsErr, tasks, shardsByTable, 0)
	o.editTrackedComment(apply, state.Comment.Progress, finalBody)
}

// formatStatusComment renders the apply's progress/cutover status comment,
// choosing the single- or multi-deployment layout by the apply's operation-row
// count via formatApplyStatusComment. It loads the operation rows (as returned
// by ListByApply) so a multi-deployment apply renders the aggregated comment;
// a single operation (every apply today, until the fan-out lands) renders the
// single-deployment layout byte-for-byte. A load failure falls back to the
// single-deployment layout so a transient storage error never blocks a comment
// update.
func (o *CommentObserver) formatStatusComment(apply *storage.Apply, tasks []*storage.Task, updateCadence time.Duration) string {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ops, err := o.stor.ApplyOperations().ListByApply(ctx, o.applyID)
	return o.statusCommentFromOps(apply, ops, err, tasks, o.shardsByTable(ctx, apply, ops), updateCadence)
}

// shardsByTable loads an apply's per-shard detail rows and groups them by table
// for the compact per-shard summary in the PR comment. Only sharded engines
// write these rows; MySQL never does, so it is skipped and any other engine is
// queried, returning an empty map (and so no shard summary) when an apply has no
// shard rows. Best-effort: a failed load for one operation just omits its shards
// from this render rather than failing the comment.
func (o *CommentObserver) shardsByTable(ctx context.Context, apply *storage.Apply, ops []*storage.ApplyOperation) map[string][]*storage.Task {
	if apply == nil || apply.DatabaseType == storage.DatabaseTypeMySQL {
		return nil
	}
	byTable := map[string][]*storage.Task{}
	for _, op := range ops {
		if err := ctx.Err(); err != nil {
			o.logError(apply, "comment per-shard summary will omit remaining operations' shards: context done", "error", err)
			break
		}
		opID := op.ID
		shardTasks, err := o.stor.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
		if err != nil {
			o.logError(apply, "comment per-shard summary will omit an operation's shards: failed to load shard rows", "apply_operation_id", opID, "error", err)
			continue
		}
		for _, st := range shardTasks {
			key := shardCommentTableKey(&opID, st.Namespace, st.TableName)
			byTable[key] = append(byTable[key], st)
		}
	}
	return byTable
}

// statusCommentFromOps renders the status comment from already-loaded operation
// rows, applying the same single-deployment fallback as formatStatusComment when
// the load failed. Callers that already hold the operation set (e.g. OnTerminal)
// use this to avoid re-reading apply_operations. updateCadence is how soon a
// change reaches the comment, rendered beside the "Last updated" footer; zero
// renders no note (terminal and cutover renders, which no longer refresh).
func (o *CommentObserver) statusCommentFromOps(apply *storage.Apply, ops []*storage.ApplyOperation, opsErr error, tasks []*storage.Task, shardsByTable map[string][]*storage.Task, updateCadence time.Duration) string {
	var body string
	if opsErr != nil {
		o.logger.Error("observer: failed to load apply operations for comment dispatch; rendering single-deployment layout",
			"apply_id", o.applyID, "error", opsErr)
		body = formatProgressComment(apply, tasks, shardsByTable, o.tenant, updateCadence)
	} else {
		body = formatApplyStatusComment(apply, ops, o.resolveReleased(apply, ops), tasks, o.resolveDisplay(apply, ops), shardsByTable, o.resolveShardedPlan(apply, ops), o.tenant, o.cliName, o.resolveFreezes(apply, ops), o.resolveOperationsAtOnce(apply, ops), updateCadence)
	}
	return body + controlRejectionSection(context.Background(), o.stor, o.logger, apply, body)
}

// resolveDisplay projects the apply's per-operation engine display state (VSchema
// status + deploy-request URL) for comment rendering. It uses a short, independent
// deadline so a slow storage read degrades to a comment without these fields
// rather than blocking the update.
func (o *CommentObserver) resolveDisplay(apply *storage.Apply, ops []*storage.ApplyOperation) map[int64]operationDisplay {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return resolveDisplayByOperation(ctx, o.stor, apply, ops, &o.plans)
}

// resolveReleased reports whether the apply's paused rollout has been released
// open, for comment rendering. It uses a short, independent deadline so a slow
// storage read degrades to an unreleased (paused) render rather than blocking
// the update.
func (o *CommentObserver) resolveReleased(apply *storage.Apply, ops []*storage.ApplyOperation) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return releasedForApply(ctx, o.stor, apply, ops, o.logger)
}

// resolveFreezes reads what the freezes say about the progress comment: the
// freeze that stopped the apply, for the stopped comment, and whether a freeze
// holds the cutover an apply waiting for its cutover command offers. Each read
// has its own short deadline, so a slow storage read degrades only its own
// part of the comment rather than blocking the update or starving the other
// read.
func (o *CommentObserver) resolveFreezes(apply *storage.Apply, ops []*storage.ApplyOperation) *applyFreezeFacts {
	facts := &applyFreezeFacts{}
	func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		facts.StoppedBy = api.StoppedByFreeze(ctx, o.stor, o.logger, apply)
	}()
	if o.cutoverFreeze != nil && waitsForCutoverCommand(apply, ops) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		facts.Cutover = o.cutoverFreeze(ctx, apply)
	}
	return facts
}

// waitsForCutoverCommand reports whether the apply, or one of its operations,
// waits for a cutover command, so its footer may offer one.
func waitsForCutoverCommand(apply *storage.Apply, ops []*storage.ApplyOperation) bool {
	waiting := func(s string) bool {
		return state.IsState(s, state.Apply.WaitingForCutover) || state.IsState(s, state.Apply.WaitingForDeploy)
	}
	if waiting(apply.State) {
		return true
	}
	return slices.ContainsFunc(ops, func(op *storage.ApplyOperation) bool { return waiting(op.State) })
}

// resolveShardedPlan loads what the stored plan says about a sharded apply's
// finalizers and table sizes for its comment rendering, through the cache
// shared with every other render of the apply (see shardedPlanCache). It uses
// a short, independent deadline so a slow storage read degrades to a comment
// without VSchema diffs or table sizes rather than blocking the update.
func (o *CommentObserver) resolveShardedPlan(apply *storage.Apply, ops []*storage.ApplyOperation) *shardedPlanView {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return o.shardedPlans.resolve(ctx, o.stor, apply, ops)
}

// summaryCommentFromOps renders the terminal summary from already-loaded
// operation rows, choosing the single- or multi-deployment layout by their
// count. When the load failed it renders the single-deployment layout, so a
// transient storage error never blocks the terminal comment. A failed apply's summary carries the collapsed recent-logs
// section, appended after whichever layout rendered, so triage data lands on
// the PR without an extra operator step.
func (o *CommentObserver) summaryCommentFromOps(ctx context.Context, apply *storage.Apply, ops []*storage.ApplyOperation, opsErr error, tasks []*storage.Task, shardsByTable map[string][]*storage.Task) string {
	if opsErr != nil {
		o.logger.Error("observer: failed to load apply operations for summary comment dispatch; rendering single-deployment layout",
			"apply_id", o.applyID, "error", opsErr)
	}
	// Everything read from storage is resolved once, before the body is
	// rendered: summaryWithFailureLogs can render it twice, and a best-effort
	// read that failed on the second pass would silently drop a section from
	// the body actually posted.
	var released bool
	var display map[int64]operationDisplay
	var view *shardedPlanView
	if opsErr == nil {
		released = o.resolveReleased(apply, ops)
		display = o.resolveDisplay(apply, ops)
		view = o.resolveShardedPlan(apply, ops)
	}
	stoppedByFreeze := api.StoppedByFreeze(ctx, o.stor, o.logger, apply)
	rejections := loadControlRejections(ctx, o.stor, o.logger, apply)
	leftConstraints := templates.RenderLeftConstraints(api.LeftConstraints(ctx, o.stor, o.logger, apply), namesDeployments(ops, opsErr))
	renderBody := func(apply *storage.Apply) string {
		var body string
		if opsErr != nil {
			body = formatSummaryComment(apply, tasks, shardsByTable, o.tenant)
		} else {
			body = formatApplySummaryComment(apply, ops, released, tasks, display, shardsByTable, view, o.tenant, o.cliName, stoppedByFreeze)
		}
		body += leftConstraintsSection(leftConstraints, o.logger, apply, body)
		return body + renderControlRejections(rejections, o.logger, apply, body)
	}
	return summaryWithFailureLogs(ctx, o.stor, o.engineLogs, o.logger, apply, renderBody)
}

func (o *CommentObserver) shouldDeferCutover(apply *storage.Apply) bool {
	return o.deferCutover || apply.GetOptions().DeferCutover
}

func (o *CommentObserver) leaseStillOwnsObserver(apply *storage.Apply, operation string) bool {
	// The aggregate terminal observer is invoked by the operator that already won
	// the non-terminal→terminal projection CAS. That driver holds the operation
	// lease, not the parent apply lease, so the per-driver apply-lease authority
	// does not apply here — the won CAS is the authority for this one publish.
	if o.aggregateTerminalCASWinner {
		return true
	}
	// A superseded observer never regains the apply — its lease token is gone
	// for good — so skip the storage re-read and keep the log at debug; the
	// takeover already warned once when the latch was set.
	if o.superseded.Load() {
		o.logger.Debug("observer: apply lease superseded by a newer owner; skipping GitHub side effect",
			o.logFields(apply, "operation", operation)...)
		return false
	}

	// PR apply observers are created before the durable apply row is claimed, so
	// they may not have a lease at construction time. Once progress callbacks pass
	// the claimed apply, fall back to the apply's current lease and use it as the
	// authority for external GitHub writes.
	lease := o.applyLease
	holdsOwnLease := lease.Valid()
	if !holdsOwnLease && apply != nil {
		lease = apply.Lease()
	}
	if !lease.Valid() {
		// No parent apply lease exists anywhere — not on this observer and not
		// on the apply row. For an apply whose work runs under operation
		// leases, that is the normal shape between dispatch waves, so the
		// durable progress-comment authority decides instead of the lease.
		return o.progressCommentAuthorityOwnsObserver(apply, operation)
	}

	// GitHub comments and check updates are side effects outside MySQL's
	// transaction boundary. Re-check the apply lease immediately before each
	// side effect so a stale driver cannot publish progress, terminal comments,
	// or check updates after a newer operator owner has claimed the apply.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := o.stor.Applies().CheckLease(ctx, lease)
	if err == nil {
		return true
	}
	if apply != nil && !apply.Lease().Valid() {
		// This observer's construction-time lease no longer matches, and
		// the apply row records no parent lease at all — the lease was
		// released back (an operation-scoped drive holds the parent only
		// transiently per dispatch wave), not claimed by a newer owner.
		// The durable progress-comment authority decides instead.
		return o.progressCommentAuthorityOwnsObserver(apply, operation)
	}
	if holdsOwnLease && errors.Is(err, storage.ErrApplyLeaseLost) {
		return o.ownLeaseLostStillOwnsObserver(ctx, apply, operation, lease, err)
	}
	switch {
	case errors.Is(err, storage.ErrApplyLeaseLost):
		// The fallback lease was read from the apply row moments ago, so losing
		// it means a concurrent claim landed between the two reads. The next
		// tick reads the new lease from a fresh row and publishes normally.
		o.logger.Warn("observer: apply lease changed between reads; skipping GitHub side effect until the next tick",
			o.logFields(apply, "operation", operation, "lease_owner", lease.Owner, "error", err)...)
	default:
		// Storage failed, so ownership is unknown — fail closed for this side
		// effect without latching; the next check retries the read.
		o.logError(apply, "observer: apply lease check failed; skipping GitHub side effect",
			"operation", operation,
			"lease_owner", lease.Owner,
			"error", err)
	}
	return false
}

// ownLeaseLostStillOwnsObserver decides a failed check of the observer's own
// lease from a fresh read of the apply row, never from the callback's
// snapshot. The snapshot can predate a release of the parent lease, and a
// release is not a takeover: only a fresh row holding a different lease proves
// a newer driver claimed the apply (OW-4), so only that latches supersession.
// A row with no lease defers to the progress-comment authority, and anything
// else skips this side effect and retries on the next check.
func (o *CommentObserver) ownLeaseLostStillOwnsObserver(ctx context.Context, apply *storage.Apply, operation string, lease storage.ApplyLease, checkErr error) bool {
	fresh, err := o.stor.Applies().Get(ctx, lease.ApplyID)
	if err != nil {
		o.logError(apply, "observer: apply lease check failed and the apply row could not be re-read; skipping GitHub side effect",
			"operation", operation,
			"lease_owner", lease.Owner,
			"lease_error", checkErr,
			"error", err)
		return false
	}
	if fresh == nil {
		o.logger.Warn("observer: apply row not found after its lease check failed; skipping GitHub side effect",
			o.logFields(apply, "operation", operation, "lease_owner", lease.Owner, "error", checkErr)...)
		return false
	}
	current := fresh.Lease()
	if !current.Valid() {
		// The parent lease was released back since the snapshot, not claimed
		// by a newer driver, so the durable progress-comment authority decides.
		return o.progressCommentAuthorityOwnsObserver(fresh, operation)
	}
	if current.Token == lease.Token {
		// The fresh row still carries this observer's lease, so nothing proves
		// a takeover. Skip this side effect and check again on the next one.
		o.logger.Warn("observer: apply lease check failed but the apply row still carries this observer's lease; skipping GitHub side effect until the next check",
			o.logFields(apply, "operation", operation, "lease_owner", lease.Owner, "error", checkErr)...)
		return false
	}
	// A newer driver holds the apply. That is expected during a handover and
	// permanent for this observer, so warn once and latch; the new driver's
	// observer publishes from here on.
	o.superseded.Store(true)
	o.logger.Warn("observer: apply lease superseded by a newer owner; this observer stops publishing GitHub side effects",
		o.logFields(apply, "operation", operation, "lease_owner", lease.Owner, "new_lease_owner", current.Owner, "error", checkErr)...)
	return false
}

// Superseded reports whether this observer permanently lost its apply lease to
// a newer owner. Pollers use it to stop driving an observer that will never
// publish again.
func (o *CommentObserver) Superseded() bool {
	return o.superseded.Load()
}

// progressCommentAuthorityOwnsObserver reports whether this observer may
// perform a GitHub side effect for an apply whose parent apply lease is
// legitimately unheld. An apply whose operations are dispatched under
// operation leases holds the parent lease only transiently per dispatch wave,
// so the progress comment would otherwise go silent for the whole rollout and
// operators would read a live apply as dead. The authority granted here is
// durable and cross-pod safe: a compare-and-swap ownership recorded on the
// tracked progress comment row (see ClaimProgressCommentAuthority), so among
// authority-path observers at most one at a time edits the comment and a
// crashed holder hands over only after its heartbeat goes stale. A
// lease-admitted observer is governed by the lease checks instead and never
// touches the recorded authority. It is granted only while operation-scoped
// work is in flight — an apply that holds (or should hold) a parent lease
// stays governed by the lease checks.
//
// The decision is made once per observer callback against freshly read
// storage rows — including a re-read of the parent lease columns, so a
// dispatch wave that re-claimed the parent since the poller's snapshot denies
// the authority — then reused by the callback's remaining side-effect checks.
// Claiming once per callback also renews the holder's heartbeat well inside
// its staleness window.
func (o *CommentObserver) progressCommentAuthorityOwnsObserver(apply *storage.Apply, operation string) bool {
	if apply == nil {
		o.logError(apply, "observer: apply lease unavailable and no apply loaded to resolve progress-comment authority; skipping GitHub side effect",
			"operation", operation)
		return false
	}
	o.authorityMu.Lock()
	if o.authorityDecided {
		held := o.authorityHeld
		o.authorityMu.Unlock()
		if !held {
			o.logger.Debug("observer: progress-comment authority already denied this callback; skipping GitHub side effect",
				append(apply.LogAttrs(), "operation", operation, "authority_owner", o.authorityOwner)...)
		}
		return held
	}
	o.authorityMu.Unlock()

	held := o.decideProgressCommentAuthority(apply, operation)
	o.authorityMu.Lock()
	o.authorityDecided, o.authorityHeld = true, held
	o.authorityMu.Unlock()
	return held
}

// resetProgressCommentAuthorityDecision discards the previous callback's
// authority decision so the next gate invocation decides afresh.
func (o *CommentObserver) resetProgressCommentAuthorityDecision() {
	o.authorityMu.Lock()
	o.authorityDecided = false
	o.authorityHeld = false
	o.authorityMu.Unlock()
}

// decideProgressCommentAuthority performs the storage reads and the claim
// behind progressCommentAuthorityOwnsObserver, in fail-closed order: no
// operation-scoped work in flight denies, a fresh parent-lease re-read
// showing a holder or a terminal apply denies, and only then is the durable
// claim attempted.
func (o *CommentObserver) decideProgressCommentAuthority(apply *storage.Apply, operation string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	inFlight, err := o.operationScopedWorkInFlight(ctx, apply)
	if err != nil {
		o.logger.Error("observer: failed to determine whether operation-scoped work is in flight; skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "error", err)...)
		return false
	}
	if !inFlight {
		o.logger.Error("observer: apply lease unavailable and no operation-scoped work in flight; skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation)...)
		return false
	}

	// The apply passed in is the poller's snapshot, up to a tick old. Re-read
	// the row before claiming: a dispatch wave may have re-claimed the parent
	// lease since the snapshot — its holder is governed by the lease checks
	// and owns the comment while the lease lasts — or the projection may have
	// settled the apply terminal, handing the comment to the terminal publish.
	fresh, err := o.stor.Applies().Get(ctx, o.applyID)
	if err != nil {
		o.logger.Error("observer: failed to re-read the apply for the progress-comment authority; skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "error", err)...)
		return false
	}
	if fresh == nil {
		o.logger.Error("observer: apply row no longer exists for the progress-comment authority; skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation)...)
		return false
	}
	if fresh.Lease().Valid() {
		o.logger.Debug("observer: parent apply lease re-claimed since the poller snapshot; the lease holder owns the comment, skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "lease_owner", fresh.LeaseOwner)...)
		return false
	}
	if state.IsTerminalApplyState(fresh.State) {
		o.logger.Debug("observer: apply settled terminal since the poller snapshot; the terminal publish owns the comment, skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "fresh_state", fresh.State)...)
		return false
	}

	held, err := o.stor.ApplyComments().ClaimProgressCommentAuthority(ctx, o.applyID, o.authorityOwner)
	if err != nil {
		o.logger.Error("observer: failed to claim progress-comment authority; skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "authority_owner", o.authorityOwner, "error", err)...)
		return false
	}
	if !held {
		// The claim was not won: either another observer holds a fresh
		// authority (its edits carry the PR), or no tracked progress comment
		// row exists yet to claim (nothing to edit either way). Expected on
		// every peer pod polling the same apply, hence Debug.
		o.logger.Debug("observer: progress-comment authority not won (held by another observer, or no tracked comment row yet); skipping GitHub side effect",
			append(apply.LogAttrs(), "operation", operation, "authority_owner", o.authorityOwner)...)
		return false
	}
	return true
}

// operationScopedWorkInFlight reports whether the apply's schema change work
// is still in flight under operation-scoped dispatch — the one shape whose
// parent apply lease is legitimately unheld mid-apply. True when the apply is
// non-terminal and either its generation manifest still lists keys with no
// attached operation (the dispatcher owes more dispatch waves) or the apply
// has multiple attached operations with one not yet terminal. This matches the
// operator's drive-mode split (tern.DecideApplyDriveMode), which drives every
// apply with more than one operation under operation leases, whether its
// operations are keyed shards or whole targets on deployments of their own. A
// single attached operation is deliberately not counted: that shape drives
// under the parent apply lease, so an unheld lease there means no driver and
// the lease checks stay authoritative. (The one single-operation drive that
// runs under the operation lease — a task-less operation — fails closed here
// too; it has no task progress to report and its terminal comment is
// published by the aggregate projection winner.)
func (o *CommentObserver) operationScopedWorkInFlight(ctx context.Context, apply *storage.Apply) (bool, error) {
	if state.IsTerminalApplyState(apply.State) {
		return false, nil
	}
	ops, err := o.stor.ApplyOperations().ListByApply(ctx, o.applyID)
	if err != nil {
		return false, fmt.Errorf("load apply operations for progress-comment authority of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(apply.MissingExpectedOperationKeys(ops)) > 0 {
		return true, nil
	}
	if len(ops) <= 1 {
		return false, nil
	}
	for _, op := range ops {
		if !state.IsApplyOperationTerminal(op.State) {
			return true, nil
		}
	}
	return false, nil
}

func (o *CommentObserver) contextWithApplyLease(ctx context.Context, apply *storage.Apply) context.Context {
	// The aggregate terminal observer holds the operation lease, not the parent
	// apply lease. Attaching an apply lease it does not hold would make every
	// comment-recording write fail closed. Pass the context through unchanged so
	// these writes take storage's no-apply-lease path; the won projection CAS,
	// not an apply lease, authorizes this one terminal publish.
	if o.aggregateTerminalCASWinner {
		return ctx
	}
	// An apply row that records no parent lease has no lease to attach: the
	// side-effect gate admitted this write under the progress-comment
	// authority, so it takes storage's no-apply-lease path — the claim, not an
	// apply lease, authorizes it, mirroring the aggregate CAS winner above.
	if apply != nil && !apply.Lease().Valid() {
		return ctx
	}
	// Storage writes that record GitHub side effects must use the same lease as
	// the observer-side lease checks above. Attach the resolved lease even if it
	// is invalid so storage fails closed instead of performing an unleased write.
	lease := o.applyLease
	if !lease.Valid() && apply != nil {
		lease = apply.Lease()
	}
	return storage.WithApplyLease(ctx, lease)
}

// trackedCommentEdit is the outcome of editTrackedComment.
type trackedCommentEdit struct {
	// shown reports that the comment now shows the body: the edit went
	// through, or it was skipped because the comment already shows that
	// content. False when no comment is tracked or the edit failed.
	shown bool
	// commentCreatedAt is when GitHub created the comment, from the edit
	// response. Zero when no edit was sent or GitHub did not report it.
	commentCreatedAt time.Time
}

// editTrackedComment looks up a stored comment ID and edits it.
func (o *CommentObserver) editTrackedComment(apply *storage.Apply, commentState string, body string) trackedCommentEdit {
	if !o.leaseStillOwnsObserver(apply, "lookup comment before edit") {
		return trackedCommentEdit{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	comment, err := o.stor.ApplyComments().Get(ctx, o.applyID, commentState)
	if err != nil {
		o.logError(apply, "observer: failed to look up comment for edit", "error", err, "comment_state", commentState)
		return trackedCommentEdit{}
	}
	if comment == nil {
		// No tracked comment for this state — nothing to edit.
		// This is expected when the progress comment hasn't been posted yet
		// (e.g., first OnProgress tick before the handler posts it).
		return trackedCommentEdit{}
	}

	// Skip the edit when nothing the reader can see has changed. Renders of an
	// unchanged status differ only in their rendered timestamps ("Last updated"
	// footer, attribution line), so re-PATCHing spends GitHub write budget
	// without changing the comment — a stagnant long-running apply would
	// otherwise re-edit an identical comment forever. Young comments (inside
	// their grace window) always edit so an early stall never reads as
	// SchemaBot going silent, and skips lapse after unchangedCommentHeartbeat
	// so the footer still refreshes periodically as a liveness signal.
	// Expected and frequent, so no log; the edit count is not incremented
	// because no edit happens.
	rendered := o.renderPRComment(apply, body)
	contentKey := templates.CommentContentKey(rendered)
	if o.skipUnchangedEdit(comment.GitHubCommentID, contentKey) {
		return trackedCommentEdit{shown: true}
	}
	if !o.leaseStillOwnsObserver(apply, "create GitHub client before edit") {
		return trackedCommentEdit{}
	}

	client, err := o.ghClient.ForInstallation(o.installationID)
	if err != nil {
		o.logError(apply, "observer: failed to create GitHub client", "error", err)
		return trackedCommentEdit{}
	}
	if !o.leaseStillOwnsObserver(apply, "edit GitHub comment") {
		return trackedCommentEdit{}
	}

	createdAt, err := client.EditIssueComment(ctx, o.repo, comment.GitHubCommentID, rendered)
	if err != nil {
		o.logError(apply, "observer: failed to edit comment", "error", err, "comment_state", commentState)
		return trackedCommentEdit{}
	}
	o.recordLastWritten(comment.GitHubCommentID, contentKey)
	edited := trackedCommentEdit{shown: true, commentCreatedAt: createdAt}
	if !o.leaseStillOwnsObserver(apply, "record edited GitHub comment") {
		return edited
	}

	// Track the edit for audit/debugging
	if err := o.stor.ApplyComments().IncrementEditCount(o.contextWithApplyLease(ctx, apply), o.applyID, commentState); err != nil {
		o.logError(apply, "observer: failed to increment edit count", "error", err, "comment_state", commentState)
	}
	return edited
}

// skipUnchangedEdit reports whether an edit may be skipped because its visible
// content matches what this observer last wrote to the given GitHub comment
// and that write is recent enough that the "Last updated" footer still proves
// the observer is alive. A comment still inside its grace window always edits,
// unchanged or not — young comments are the actively watched ones. A cache
// miss — including a comment this observer never wrote, such as the
// handler-posted initial progress comment — means the edit must proceed; only
// a confirmed match may skip it, so uncertainty degrades to an extra edit.
// The cache records what this observer wrote, not what is on GitHub: if
// another writer edits the same comment between two ticks, a render that
// matches this observer's last write is skipped, and the comment keeps the
// other writer's body until the heartbeat refresh.
func (o *CommentObserver) skipUnchangedEdit(commentID int64, contentKey string) bool {
	o.lastWrittenMu.Lock()
	defer o.lastWrittenMu.Unlock()
	last, ok := o.lastWritten[commentID]
	if !ok {
		return false
	}
	now := o.clock.Now()
	if now.Sub(last.firstWrittenAt) < unchangedCommentGraceWindow {
		return false
	}
	return last.contentKey == contentKey &&
		now.Sub(last.writtenAt) < unchangedCommentHeartbeat
}

// recordLastWritten remembers the content key of a body confirmed written to a
// GitHub comment (posted or edited) and when, keyed by the GitHub comment ID
// so a rotation to a fresh comment never matches its predecessor's content.
// The first record for a comment ID anchors its grace window; later records
// carry the anchor forward.
func (o *CommentObserver) recordLastWritten(commentID int64, contentKey string) {
	o.lastWrittenMu.Lock()
	defer o.lastWrittenMu.Unlock()
	now := o.clock.Now()
	firstWrittenAt := now
	if prev, ok := o.lastWritten[commentID]; ok {
		firstWrittenAt = prev.firstWrittenAt
	}
	o.lastWritten[commentID] = writtenContent{contentKey: contentKey, writtenAt: now, firstWrittenAt: firstWrittenAt}
}

// rotateProgressCommentForResume posts a fresh progress comment when a resumed
// apply is detected, so the resumed row copy is tracked in a new comment instead
// of re-editing the comment frozen at "Stopped". The signal is durable and
// cross-pod safe: OnTerminal writes a summary comment when an apply stops, so an
// active apply with a summary comment present has resumed. On rotation it posts a
// new progress comment — postAndTrackComment overwrites the tracked progress
// comment id, so later progress edits land on the new comment while the prior
// one is folded into a details block pointing at its successor (with the freeze
// it owes recorded in the same tracking write) — and consumes the summary
// marker so it rotates exactly once and the eventual terminal summary is
// posted fresh. Returns true when it rotated.
func (o *CommentObserver) rotateProgressCommentForResume(apply *storage.Apply, tasks []*storage.Task) bool {
	if o.resumeRotated {
		// This observer already rotated for the current resume. Guard against
		// re-rotating (and posting duplicate fresh comments) on later ticks if the
		// summary-marker supersede failed to land — retry only the supersede so
		// the marker cannot sit active for the rest of the drive. A fresh
		// observer on a later drive claim starts with this unset and rotates once
		// more, bounding any duplicate to one per drive rather than one per tick.
		if o.resumeSupersedePending {
			o.supersedeResumeSummaryMarker(apply)
		}
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	summary, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Summary)
	if err != nil {
		o.logError(apply, "observer: failed to check for summary comment before resume rotation", "error", err)
		return false
	}
	if summary == nil || summary.SupersededAt != nil {
		// No active summary comment — either the apply has not been stopped, or a
		// prior resume already consumed the marker. Nothing to rotate. This is the
		// common path on every progress tick.
		return false
	}
	if summary.GitHubCommentID == 0 {
		// The marker is a claim sentinel: a terminal-summary publish is in
		// flight. Rotating now would supersede the sentinel mid-publish and
		// transfer the claim, so wait for the marker to record its posted
		// comment before rotating. A crashed publisher's abandoned sentinel is
		// recovered by the stale-claim machinery, not by this rotation.
		o.logInfo(apply, "observer: summary claim sentinel is live; deferring resume rotation until the summary posts")
		return false
	}
	o.resumeSummaryCommentID = summary.GitHubCommentID

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment before resume rotation", "error", err)
		return false
	}
	if o.owedFreezeDefersRotation(apply, "resume") {
		// The summary marker stays in place, so the next tick rotates once the
		// owed freeze lands.
		return false
	}
	var pendingFreeze *int64
	if tracked != nil {
		pendingFreeze = &tracked.GitHubCommentID
	}

	cutoverOperationID, err := o.cutoverOperationForPost(ctx, apply)
	if err != nil {
		// The fresh comment must record whose cutover it tracks, or a later
		// tick would rotate again for a cutover it already shows. The summary
		// marker stays in place, so the next tick retries.
		o.logError(apply, "observer: failed to load the cutover request before resume rotation", "error", err)
		return false
	}
	body := o.formatStatusComment(apply, tasks, freshProgressCommentCadence())
	newCommentID, posted, trackedNew := o.postAndTrackComment(apply, state.Comment.Progress, body, pendingFreeze, cutoverOperationID)
	if !posted {
		// postAndTrackComment logged the failure. The summary marker is left in
		// place — it is the durable signal that a resume rotation is owed — so
		// the next tick retries instead of consuming the marker for a comment
		// that never landed.
		return false
	}
	o.resumeRotated = true

	if trackedNew && tracked != nil {
		o.freezeSupersededProgressComment(apply, tracked.GitHubCommentID, newCommentID, supersededByResume, nil)
	}
	// When the fresh comment posted but its tracking write failed
	// (postAndTrackComment logged it), the prior comment is still the tracked
	// live one, so it must not be folded; no freeze marker was recorded either,
	// since the marker rides the tracking write.

	o.supersedeResumeSummaryMarker(apply)
	o.logger.Info("observer: posted fresh progress comment for resumed apply",
		"apply_id", o.applyID, "repo", o.repo, "pr", o.pr, "state", apply.State)
	return true
}

// supersedeResumeSummaryMarker consumes the summary marker a resume rotation
// rotated for, under its own deadline: the rotation's GitHub round-trips can
// spend most of the tick's context budget, and this write is the durable
// record that the rotation happened — left unconsumed, the marker keeps
// advertising a summary that was already rotated away, and the next terminal
// publish of the same state would lose its claim and never post its summary.
// On failure the pending flag keeps later ticks, and the terminal publish,
// retrying just this write until it lands.
//
// The write consumes only the summary the rotation saw, and only while the
// apply is still active. The apply can reach its next terminal state while the
// rotation posts its fresh comment, and that terminal publish then owns the
// marker: when it claimed the marker first, the marker records the summary it
// is posting, which the rotation leaves alone. When the marker still records
// the summary the rotation saw, consuming it would leave the apply's next
// resume nothing to rotate on, so the rotation instead marks it rotated past:
// it stays active for that resume, and no longer blocks the summary the
// terminal state is owed. Storage picks between the two in one write, under a
// lock on the apply row, so a stop and a start landing in quick succession
// cannot slip between a consume that saw the apply terminal and a mark that
// saw it active again.
func (o *CommentObserver) supersedeResumeSummaryMarker(apply *storage.Apply) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	settled, err := o.stor.ApplyComments().SettleSummaryForResume(o.contextWithApplyLease(ctx, apply), o.applyID, o.resumeSummaryCommentID)
	if err != nil {
		o.resumeSupersedePending = true
		o.logError(apply, "observer: failed to settle summary marker after resume rotation; retrying on the next tick or at the terminal publish",
			"error", err, "summary_comment_id", o.resumeSummaryCommentID)
		return
	}
	o.resumeSupersedePending = false
	switch settled {
	case storage.ResumeSummaryConsumed:
		o.logDebug(apply, "observer: consumed the summary marker the resume rotation rotated for",
			"summary_comment_id", o.resumeSummaryCommentID)
	case storage.ResumeSummaryRotatedPast:
		o.logInfo(apply, "observer: apply reached another terminal state during resume rotation; summary marker kept for the next resume and marked rotated past so that state's summary posts",
			"summary_comment_id", o.resumeSummaryCommentID)
	default:
		o.logInfo(apply, "observer: summary marker left in place after resume rotation; it records a later terminal summary, or the rotation already consumed it",
			"summary_comment_id", o.resumeSummaryCommentID)
	}
}

// Control-operation phases recorded on tracked progress comments
// (ApplyComment.PostedPhase) and used to decide comment rotation. The phase is
// derived from engine-agnostic apply state so every engine gets the same PR
// UX.
const (
	phaseNone              = ""
	phaseWaitingForCutover = "waiting_for_cutover"
	phaseCuttingOver       = "cutting_over"
	phaseRevertWindow      = "revert_window"
	phaseReverting         = "reverting"
	phaseSkippingRevert    = "skipping_revert"
)

// controlPhase maps an apply state to the control-operation phase recorded on
// progress comments posted in that state. States outside the cutover/revert
// lifecycle carry no phase.
func controlPhase(applyState string) string {
	switch state.NormalizeState(applyState) {
	case state.Apply.WaitingForCutover:
		return phaseWaitingForCutover
	case state.Apply.CuttingOver:
		return phaseCuttingOver
	case state.Apply.RevertWindow:
		return phaseRevertWindow
	case state.Apply.Reverting:
		return phaseReverting
	case state.Apply.SkippingRevert:
		return phaseSkippingRevert
	}
	return phaseNone
}

// phaseRotatesProgressComment reports whether an apply entering the phase can
// be the effect of an operator control command that warrants rotating the
// progress comment. Reverting always is — it has no non-operator entry path.
// Skipping-revert and the cutover phases only sometimes are, so they
// additionally require the durable operator-origin signal (see
// operatorControlRotations). The cutover phases are cutting over and the
// revert window the cutover opens: cutting over can pass between two ticks, so
// the first tick past the gate rotates from whichever it finds.
func phaseRotatesProgressComment(phase string) bool {
	return phase == phaseReverting || phase == phaseSkippingRevert || cutoverEffectPhase(phase)
}

// cutoverEffectPhase reports whether the phase follows a cutover: the cutover
// running, or the revert window it opened.
func cutoverEffectPhase(phase string) bool {
	return phase == phaseCuttingOver || phase == phaseRevertWindow
}

// controlRotationKey identifies a control-phase rotation an observer settled:
// the phase, and the rollout member whose cutover the tracked comment covers
// (0 when none). The member is part of the key because one apply-level cutover
// request is re-bound to each member of an ordered rollout in turn, so the
// same phase recurs once per member's cutover.
type controlRotationKey struct {
	phase              string
	cutoverOperationID int64
}

// controlPhaseRotations is what an apply's control phase can owe the progress
// comment: the operator commands the phase may be the effect of, in the order
// they are checked, and the key a comment posted for them records.
type controlPhaseRotations struct {
	key     controlRotationKey
	reasons []supersededProgressReason
}

// operatorControlRotations reports which operator commands the apply's
// control phase may be the effect of — the situation comment rotation exists
// for: an operator watching the bottom of the PR timeline for the effect of
// the command they just issued. No reasons means the apply entered the phase
// on its own and the progress comment transitions in place.
//
// Reverting is always operator-issued. Every phase at or past a deferred
// cutover owes the cutover command's rotation first, when the apply deferred
// its cutover and carries a durable cutover control request: any other apply
// cuts over on its own. That includes skipping-revert, because an apply
// submitted with skip-revert chosen upfront passes from the cutover straight
// into skipping revert, and a tick can first find it there. Skipping-revert
// then owes its own rotation only when a durable skip-revert control request
// exists: the phase is also entered when the revert window expires on its own
// or when skip-revert was chosen upfront, and neither involves a command whose
// effect an operator is waiting to see.
func (o *CommentObserver) operatorControlRotations(ctx context.Context, apply *storage.Apply, phase string) (controlPhaseRotations, error) {
	rotations := controlPhaseRotations{key: controlRotationKey{phase: phase}}
	if phase == phaseReverting {
		rotations.reasons = []supersededProgressReason{supersededByRevert}
		return rotations, nil
	}
	cutoverOperationID, cutoverRequested, err := o.deferredCutoverRequest(ctx, apply)
	if err != nil {
		return controlPhaseRotations{}, err
	}
	if cutoverRequested {
		rotations.key.cutoverOperationID = cutoverOperationID
		rotations.reasons = append(rotations.reasons, supersededByCutoverCommand)
	}
	if phase == phaseSkippingRevert {
		skipRevertRequested, err := o.controlRequestExists(ctx, storage.ControlOperationSkipRevert)
		if err != nil {
			return controlPhaseRotations{}, err
		}
		if skipRevertRequested {
			rotations.reasons = append(rotations.reasons, supersededBySkipRevert)
		}
	}
	return rotations, nil
}

// deferredCutoverRequest reports whether the apply deferred its cutover and
// carries a durable cutover control request, whatever its status, and the
// first rollout member that request is bound to (0 when it names none). A
// command bound to several members at once keys on its first, so it rotates
// the comment once.
func (o *CommentObserver) deferredCutoverRequest(ctx context.Context, apply *storage.Apply) (cutoverOperationID int64, requested bool, err error) {
	if !o.shouldDeferCutover(apply) {
		return 0, false, nil
	}
	req, err := o.stor.ControlRequests().GetByOperation(ctx, o.applyID, storage.ControlOperationCutover)
	if err != nil {
		return 0, false, fmt.Errorf("load %s control request: %w", storage.ControlOperationCutover, err)
	}
	if req == nil {
		return 0, false, nil
	}
	cutoverOperationID, err = req.CutoverOperationID()
	if err != nil {
		return 0, false, fmt.Errorf("read the rollout member the cutover request is bound to: %w", err)
	}
	return cutoverOperationID, true, nil
}

// controlRequestExists reports whether the apply carries a durable control
// request for the operation, whatever its status.
func (o *CommentObserver) controlRequestExists(ctx context.Context, operation storage.ControlOperation) (bool, error) {
	req, err := o.stor.ControlRequests().GetByOperation(ctx, o.applyID, operation)
	if err != nil {
		return false, fmt.Errorf("load %s control request: %w", operation, err)
	}
	return req != nil, nil
}

// cutoverMayRecurInPhase reports whether a later cutover can still owe a
// rotation while the apply stays in this phase: on an apply that deferred its
// cutover, each cutover command re-binds the one cutover request, to one
// member or to several at once, so the phases at and past a cutover recur once
// per command. The observer then
// re-reads the cutover request every tick instead of answering from memory by
// phase alone.
func (o *CommentObserver) cutoverMayRecurInPhase(apply *storage.Apply, phase string) bool {
	return o.shouldDeferCutover(apply) && (cutoverEffectPhase(phase) || phase == phaseSkippingRevert)
}

// cutoverOperationForPost returns the rollout member whose cutover a progress
// comment posted now tracks: the first member the apply's cutover request is
// bound to, while the apply is at or past a deferred cutover, and 0 otherwise.
func (o *CommentObserver) cutoverOperationForPost(ctx context.Context, apply *storage.Apply) (int64, error) {
	if !o.cutoverMayRecurInPhase(apply, controlPhase(apply.State)) {
		return 0, nil
	}
	cutoverOperationID, _, err := o.deferredCutoverRequest(ctx, apply)
	return cutoverOperationID, err
}

// postedCutoverOperationID converts a rollout member to the value recorded on
// a tracked progress comment: nil when the comment tracks no member's cutover.
func postedCutoverOperationID(cutoverOperationID int64) *int64 {
	if cutoverOperationID == 0 {
		return nil
	}
	return &cutoverOperationID
}

// trackedCommentCoversRotation reports whether the tracked progress comment
// already tracks the effect of the command, so no rotation is owed for it. A
// cutover rotation is owed once per rollout member, whichever phase at or past
// the cutover the tick finds the apply in: a comment posted at or past the
// cutover of the member the request is bound to already tracks its effect.
// A row recording no member covers only a cutover bound to none: the handler's
// own posts and older builds record no member, so a row without one cannot
// say which member's cutover it tracks, and treating it as covering would let
// the next member's cutover edit in place. The cost is at most one extra fold
// for a member such a row did track. Any other command rotates once, into a
// comment recording the phase.
func trackedCommentCoversRotation(tracked *storage.ApplyComment, key controlRotationKey, reason supersededProgressReason) bool {
	posted := trackedPhase(tracked)
	if reason == supersededByCutoverCommand {
		atOrPastCutover := posted == phaseCuttingOver || postCutoverPhase(posted)
		return atOrPastCutover && trackedCutoverOperationID(tracked) == key.cutoverOperationID
	}
	return posted == key.phase
}

// postCutoverPhase reports whether a recorded phase means the comment was
// posted after the apply moved past the cutover gate — the durable sign that a
// post-cutover rotation already happened.
func postCutoverPhase(phase string) bool {
	return phase == phaseRevertWindow || phase == phaseReverting || phase == phaseSkippingRevert
}

// trackedPhase returns the phase recorded on a tracked comment row, treating
// nil (a row predating phase tracking) as no phase — the comment predates
// whatever phase the apply is in now.
func trackedPhase(tracked *storage.ApplyComment) string {
	if tracked.PostedPhase == nil {
		return phaseNone
	}
	return *tracked.PostedPhase
}

// trackedCutoverOperationID returns the rollout member whose cutover a tracked
// comment row records, treating nil as none.
func trackedCutoverOperationID(tracked *storage.ApplyComment) int64 {
	if tracked.PostedCutoverOperationID == nil {
		return 0
	}
	return *tracked.PostedCutoverOperationID
}

// rotateProgressCommentForControlPhase posts a fresh progress comment when a
// control operation's phase (cutover, revert, skip-revert) has taken effect, so
// the operation is tracked in a new comment at the bottom of the PR timeline
// instead of re-editing the comment last rendered for the prior phase. The
// signal is durable and cross-pod safe: every tracked progress comment records
// the phase the apply was in when it was posted, and the rollout member whose
// cutover it tracks, so an apply in a control phase whose tracked comment
// records a different phase — or another member's cutover — still predates it.
// The fresh comment records both, so later ticks — and fresh observers on
// later drive claims — see the rotation already happened. Returns true when it
// rotated.
func (o *CommentObserver) rotateProgressCommentForControlPhase(apply *storage.Apply, tasks []*storage.Task) bool {
	phase := controlPhase(apply.State)
	if !phaseRotatesProgressComment(phase) {
		// Not in a phase that rotates — the common path on every progress tick.
		return false
	}
	if !o.cutoverMayRecurInPhase(apply, phase) && o.settledControlRotations[controlRotationKey{phase: phase}] {
		// This observer already settled the phase — answered from memory
		// instead of re-reading storage on every later tick. A fresh observer
		// on a later drive claim starts with this unset and re-checks the
		// durable record.
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rotations, err := o.operatorControlRotations(ctx, apply, phase)
	if err != nil {
		o.logError(apply, "observer: failed to determine whether the control phase was operator-issued; rotation will be re-checked on the next tick",
			"error", err, "phase", phase)
		return false
	}
	if len(rotations.reasons) == 0 {
		// The apply entered the phase on its own — no operator command whose
		// effect needs surfacing at the bottom of the PR. The progress comment
		// transitions in place; remembered so later ticks skip the re-check.
		o.markControlRotationSettled(rotations.key)
		o.logInfo(apply, "observer: control phase was not operator-issued; progress comment transitions in place", "phase", phase)
		return false
	}
	if o.settledControlRotations[rotations.key] {
		// This observer already settled this phase for the cutover the
		// request is bound to now; only a later member's cutover re-opens it.
		return false
	}

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment before control-phase rotation",
			"error", err, "phase", phase)
		return false
	}
	if tracked == nil {
		// No tracked progress comment to rotate away from — the handler may
		// still be posting the initial one. The next posted comment records the
		// phase itself.
		o.logInfo(apply, "observer: no tracked progress comment yet; skipping control-phase rotation check", "phase", phase)
		return false
	}
	reason, owed := firstOwedControlRotation(tracked, rotations)
	if !owed {
		// The tracked comment was posted after every command the phase may be
		// the effect of took effect — it already tracks them, across restarts
		// and drive re-claims.
		o.markControlRotationSettled(rotations.key)
		return false
	}
	if o.owedFreezeDefersRotation(apply, "control phase") {
		// The phase is not marked settled, so the next tick rotates once the
		// owed freeze lands.
		return false
	}

	body := o.formatStatusComment(apply, tasks, freshProgressCommentCadence())
	newCommentID, posted, trackedNew := o.postAndTrackComment(apply, state.Comment.Progress, body, &tracked.GitHubCommentID, rotations.key.cutoverOperationID)
	if !posted {
		// postAndTrackComment logged the failure. The tracked comment still
		// predates the phase, so the next tick retries the rotation.
		return false
	}
	if !trackedNew {
		// The fresh comment is on the PR, but the tracked row still points at
		// the prior comment, which therefore must not be folded. Remember the
		// fresh comment so later ticks retry only the tracking write —
		// adoption — instead of posting a duplicate; the rotation is settled
		// once the row tracks it.
		o.pendingRotation = &pendingProgressRotation{
			commentID:           newCommentID,
			phase:               phase,
			cutoverOperationID:  rotations.key.cutoverOperationID,
			reason:              reason,
			supersededCommentID: tracked.GitHubCommentID,
		}
		o.logError(apply, "observer: fresh progress comment posted for control phase but not tracked; progress edits continue on the prior comment until the next tick adopts it",
			"phase", phase, "cutover_operation_id", rotations.key.cutoverOperationID, "github_comment_id", newCommentID)
		return true
	}
	o.markControlRotationSettled(rotations.key)

	o.freezeSupersededProgressComment(apply, tracked.GitHubCommentID, newCommentID, reason, nil)

	o.logger.Info("observer: posted fresh progress comment for control phase",
		"apply_id", o.applyID, "repo", o.repo, "pr", o.pr, "state", apply.State, "phase", phase,
		"cutover_operation_id", rotations.key.cutoverOperationID)
	return true
}

// firstOwedControlRotation returns the first command, in check order, whose
// effect the tracked comment does not track yet. Its reason selects the
// frozen rendering of the comment the rotation supersedes.
func firstOwedControlRotation(tracked *storage.ApplyComment, rotations controlPhaseRotations) (supersededProgressReason, bool) {
	for _, reason := range rotations.reasons {
		if !trackedCommentCoversRotation(tracked, rotations.key, reason) {
			return reason, true
		}
	}
	return 0, false
}

// markControlRotationSettled records in-memory that this observer rotated (or
// confirmed the tracked comment already covers) the control-phase rotation, so
// later ticks skip the storage re-read.
func (o *CommentObserver) markControlRotationSettled(key controlRotationKey) {
	if o.settledControlRotations == nil {
		o.settledControlRotations = make(map[controlRotationKey]bool)
	}
	o.settledControlRotations[key] = true
}

// rotateProgressCommentAfterCutover posts a fresh progress comment when a
// deferred cutover has completed into a still-active apply (e.g. the revert
// window): the operator issued the cutover command, so the post-cutover phase
// belongs in a new comment at the bottom of the PR timeline, with the spent
// cutover prompt frozen into a fold pointing at it. The live cutover row is
// the durable marker that this rotation is owed — it is consumed (superseded)
// only after the fresh comment lands, so a crash retries on the next tick, and
// a fresh observer on a later drive claim finds either the superseded row or
// the tracked comment's recorded post-cutover phase and does not rotate again.
// Returns true when it posted the fresh comment.
func (o *CommentObserver) rotateProgressCommentAfterCutover(apply *storage.Apply, tasks []*storage.Task) bool {
	if o.cutoverRotated {
		// This observer already rotated after the cutover (or confirmed the
		// tracked comment postdates it). Guard against re-reading storage on
		// later ticks; a fresh observer on a later drive claim starts unset
		// and re-checks the durable record.
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cutover, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Cutover)
	if err != nil {
		o.logError(apply, "observer: failed to load cutover comment before post-cutover rotation", "error", err)
		return false
	}
	if cutover == nil {
		// The prompt posted but its tracking write failed, so its comment ID is
		// unknown and cannot be folded or superseded. Unmute so progress edits
		// resume in the existing tracked comment — degraded (the spent prompt
		// stays unfolded) but not silent.
		o.logError(apply, "observer: cutover comment untracked after cutover completed; resuming progress edits without rotation")
		o.cutoverRotated = true
		o.hasCutoverComment = false
		return false
	}

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment before post-cutover rotation", "error", err)
		return false
	}

	if cutover.SupersededAt != nil || (tracked != nil && postCutoverPhase(trackedPhase(tracked))) {
		// The rotation already happened — a prior drive (or an earlier tick
		// whose supersede write raced a crash) posted the post-cutover comment.
		// Resume normal editing; the tick's freeze retry finishes any fold
		// still owed.
		if cutover.SupersededAt == nil {
			o.supersedeCutoverComment(ctx, apply)
		}
		o.cutoverRotated = true
		o.hasCutoverComment = false
		return false
	}

	if o.owedFreezeDefersRotation(apply, "post-cutover") {
		// The live cutover row stays in place, so the next tick rotates once
		// the owed freeze lands.
		return false
	}

	cutoverOperationID, err := o.cutoverOperationForPost(ctx, apply)
	if err != nil {
		// The fresh comment must record whose cutover it tracks, or the
		// control-phase rotation would rotate again for the cutover it already
		// shows. The live cutover row stays in place, so the next tick retries.
		o.logError(apply, "observer: failed to load the cutover request before post-cutover rotation", "error", err)
		return false
	}
	body := o.formatStatusComment(apply, tasks, freshProgressCommentCadence())
	newCommentID, posted, trackedNew := o.postAndTrackComment(apply, state.Comment.Progress, body, &cutover.GitHubCommentID, cutoverOperationID)
	if !posted {
		// postAndTrackComment logged the failure. The live cutover row is left
		// in place — it is the durable signal that this rotation is owed — so
		// the next tick retries.
		return false
	}
	if !trackedNew {
		// The fresh comment is on the PR, but the tracked row still points at
		// the pre-cutover comment and the live cutover row remains the durable
		// marker that this rotation is owed. Remember the fresh comment so the
		// next tick adopts it — retrying only the tracking write, never
		// another post — after which the already-rotated branch above folds
		// the prompt and consumes the row. Consuming the row now would orphan
		// the fresh comment: nothing else adopts an untracked comment, and no
		// recorded phase would stop a later observer from rotating again. The
		// prompt is not folded either: the freeze marker rides the tracking
		// write, so a fold now could never be retried.
		o.pendingRotation = &pendingProgressRotation{
			commentID:           newCommentID,
			phase:               controlPhase(apply.State),
			cutoverOperationID:  cutoverOperationID,
			reason:              supersededByCutover,
			supersededCommentID: cutover.GitHubCommentID,
		}
		o.logError(apply, "observer: fresh post-cutover progress comment posted but not tracked; the cutover prompt stays live until the next tick adopts the fresh comment",
			"github_comment_id", newCommentID)
		return true
	}
	o.cutoverRotated = true
	o.hasCutoverComment = false

	o.freezeSupersededProgressComment(apply, cutover.GitHubCommentID, newCommentID, supersededByCutover, nil)
	o.supersedeCutoverComment(ctx, apply)

	o.logInfo(apply, "observer: posted fresh progress comment after deferred cutover", "state", apply.State)
	return true
}

// supersedeCutoverComment consumes the live cutover row after a post-cutover
// rotation. Failure is logged and left for the durable dedupe to absorb: the
// tracked comment's recorded post-cutover phase stops a later observer from
// rotating again even while the row still reads live.
func (o *CommentObserver) supersedeCutoverComment(ctx context.Context, apply *storage.Apply) {
	if err := o.stor.ApplyComments().Supersede(o.contextWithApplyLease(ctx, apply), o.applyID, state.Comment.Cutover); err != nil {
		o.logError(apply, "observer: failed to supersede cutover comment after post-cutover rotation", "error", err)
	}
}

// supersededProgressReason names why a tracked progress comment was rotated
// away from, selecting the frozen rendering written over it.
type supersededProgressReason int

const (
	// supersededByPriorRotation is the retry reason: the pending-freeze marker
	// records which comment is owed a fold but not which rotation superseded
	// it, so a retry renders the generic fold instead of guessing a headline.
	// It is the zero value, so an unset reason renders that generic fold
	// rather than an unearned headline.
	supersededByPriorRotation supersededProgressReason = iota
	supersededByResume
	supersededByRevert
	supersededBySkipRevert
	// supersededByCutover freezes the spent cutover prompt after a deferred
	// cutover completed into a still-active apply, pointing at the fresh
	// progress comment that tracks the post-cutover phase.
	supersededByCutover
	// supersededByCutoverCommand freezes the progress comment a deferred
	// apply waited for cutover in, once the operator's cutover takes effect,
	// pointing at the fresh progress comment that tracks the cutover.
	supersededByCutoverCommand
)

// frozenSupersededProgressBody renders the folded body written over a
// superseded progress comment, headlined by the reason it was rotated away
// from.
func (o *CommentObserver) frozenSupersededProgressBody(reason supersededProgressReason, newCommentID int64, previousBody string) string {
	data := templates.SupersededProgressData{
		Repo:         o.repo,
		PR:           o.pr,
		NewCommentID: newCommentID,
		PreviousBody: previousBody,
	}
	switch reason {
	case supersededByResume:
		return templates.RenderResumeSupersededProgressComment(data)
	case supersededByRevert:
		return templates.RenderRevertSupersededProgressComment(data)
	case supersededBySkipRevert:
		return templates.RenderSkipRevertSupersededProgressComment(data)
	case supersededByCutover:
		return templates.RenderCutoverSupersededComment(data)
	case supersededByCutoverCommand:
		return templates.RenderCutoverCommandSupersededProgressComment(data)
	}
	return templates.RenderSupersededProgressComment(data)
}

// adoptPendingRotationComment retries the tracking write for a fresh progress
// comment that was posted but never recorded, pointing the tracked row (and
// the freeze owed to its predecessor) at the already-live comment. Returns
// true when the row now tracks the pending comment; on failure the pending
// record is kept so the next tick retries — no path posts another comment.
//
// A tracking write can commit even though its caller saw an error, so the row
// is read first. When it already tracks the pending comment, the earlier write
// landed and is not repeated: repeating it would reset the stored frozen body,
// and a freeze that landed in between would then be folded a second time.
func (o *CommentObserver) adoptPendingRotationComment(apply *storage.Apply) bool {
	p := o.pendingRotation
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment before adopting a posted-but-untracked comment; progress edits continue on the prior comment until a retry lands",
			"github_comment_id", p.commentID, "error", err)
		return false
	}
	if tracked != nil && tracked.GitHubCommentID == p.commentID {
		o.settleAdoptedRotation(apply, p)
		// The earlier write recorded the freeze owed to the predecessor; the
		// tick's freeze retry reads that marker and finishes it if it is still
		// owed.
		o.freezesSettled = false
		o.logInfo(apply, "observer: posted-but-untracked progress comment was already tracked; the earlier tracking write had landed",
			"github_comment_id", p.commentID, "phase", p.phase)
		return true
	}

	comment := &storage.ApplyComment{
		ApplyID:                  o.applyID,
		CommentState:             state.Comment.Progress,
		GitHubCommentID:          p.commentID,
		PostedPhase:              &p.phase,
		PostedCutoverOperationID: postedCutoverOperationID(p.cutoverOperationID),
		FreezeCommentID:          &p.supersededCommentID,
	}
	if err := o.stor.ApplyComments().Upsert(o.contextWithApplyLease(ctx, apply), comment); err != nil {
		o.logError(apply, "observer: failed to adopt posted-but-untracked progress comment; progress edits continue on the prior comment until a retry lands",
			"github_comment_id", p.commentID, "phase", p.phase, "cutover_operation_id", p.cutoverOperationID, "error", err)
		return false
	}
	o.settleAdoptedRotation(apply, p)
	o.logInfo(apply, "observer: adopted posted-but-untracked progress comment; progress edits now land on it",
		"github_comment_id", p.commentID, "phase", p.phase)
	o.freezeSupersededProgressComment(apply, p.supersededCommentID, p.commentID, p.reason, nil)
	return true
}

// settleAdoptedRotation forgets the pending rotation once the tracked row
// points at its comment, and settles the control phase it rotated for.
func (o *CommentObserver) settleAdoptedRotation(apply *storage.Apply, p *pendingProgressRotation) {
	o.pendingRotation = nil
	if p.phase != phaseNone {
		o.markControlRotationSettled(controlRotationKey{phase: p.phase, cutoverOperationID: p.cutoverOperationID})
	}
	o.logDebug(apply, "observer: pending rotation settled", "github_comment_id", p.commentID)
}

// retryOwedFreezesFromStorage reads the tracked progress row and finishes any
// freeze it still owes, recording in freezesSettled whether one remains.
func (o *CommentObserver) retryOwedFreezesFromStorage(apply *storage.Apply) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to load tracked progress comment to retry an owed freeze; the next tick retries", "error", err)
		return
	}
	if tracked == nil {
		o.logDebug(apply, "observer: no tracked progress comment yet; no freeze can be owed")
		o.freezesSettled = true
		return
	}
	o.freezesSettled = o.retryOwedFreezes(apply, tracked)
}

// retryOwedFreezes finishes any freeze the tracked progress row still owes:
// one an earlier release recorded, and one this release recorded. A retry
// does not know which rotation superseded the comment, so a freeze whose body
// was never stored renders the generic fold; a stored body is sent as stored.
// Returns true when the row owes no freeze afterwards.
func (o *CommentObserver) retryOwedFreezes(apply *storage.Apply, tracked *storage.ApplyComment) bool {
	settled := true
	if tracked.PendingFreezeCommentID != nil {
		settled = o.finishEarlierReleaseFreeze(apply, *tracked.PendingFreezeCommentID, tracked.GitHubCommentID) && settled
	}
	if tracked.FreezeCommentID != nil {
		settled = o.freezeSupersededProgressComment(apply, *tracked.FreezeCommentID, tracked.GitHubCommentID,
			supersededByPriorRotation, tracked.FrozenBody) && settled
	}
	return settled
}

// owedFreezeDefersRotation reports whether a rotation must wait for an owed
// freeze to land. A rotation's tracking write records the comment it
// supersedes as the one owed a freeze, which would overwrite an unfinished
// freeze's marker and leave that older comment unfolded for good. The tick's
// freeze retry runs before any rotation, so a rotation waits only while that
// retry keeps failing for a reason a later attempt can fix: a freeze GitHub
// rejects outright, or whose comment is gone, is settled without folding.
// A deferral also records rotationDeferred, so the tick leaves the comment
// the rotation will fold unedited.
func (o *CommentObserver) owedFreezeDefersRotation(apply *storage.Apply, rotation string) bool {
	if o.freezesSettled {
		return false
	}
	o.rotationDeferred = true
	o.logInfo(apply, "observer: deferring rotation until the superseded comment's freeze lands; progress edits pause and the next tick retries both",
		"rotation", rotation)
	return true
}

// freezeSupersededProgressComment collapses a progress comment that is no
// longer tracked into a folded details block whose summary points readers at
// the comment that replaced it. Collapsing rather than deleting keeps the
// pre-change progress on the PR as a record while decluttering the timeline;
// without the fold a reader has no way to tell a frozen comment from a live
// one. reason selects the fold's headline.
//
// The frozen body is stored on the tracked row before the GitHub edit, and
// storedBody passes in a body an earlier attempt stored. Every attempt sends
// that same body, so a retry after an edit that landed (and a marker clear
// that did not) rewrites the comment with identical content instead of
// folding the frozen body a second time; no attempt reads the comment back to
// decide. A failure a retry can fix leaves the marker in place and marks this
// observer's freezes unsettled, so every later tick retries until the frozen
// rendering is on GitHub. A freeze GitHub rejects outright, or whose comment
// is gone, is given up instead. Returns true when the freeze is no longer
// owed.
func (o *CommentObserver) freezeSupersededProgressComment(apply *storage.Apply, oldCommentID, newCommentID int64, reason supersededProgressReason, storedBody *string) bool {
	if o.attemptFreeze(apply, oldCommentID, newCommentID, reason, storedBody) {
		return true
	}
	o.freezesSettled = false
	return false
}

// attemptFreeze makes one attempt at the freeze freezeSupersededProgressComment
// describes. Returns true when the freeze is no longer owed: it landed, another
// writer settled it, or the comment is gone from GitHub.
func (o *CommentObserver) attemptFreeze(apply *storage.Apply, oldCommentID, newCommentID int64, reason supersededProgressReason, storedBody *string) bool {
	if !o.leaseStillOwnsObserver(apply, "create GitHub client before freezing superseded comment") {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := o.ghClient.ForInstallation(o.installationID)
	if err != nil {
		o.logError(apply, "observer: failed to create GitHub client to freeze superseded progress comment", "error", err)
		return false
	}
	frozen, result := o.frozenBodyToSend(ctx, client, apply, oldCommentID, newCommentID, reason, storedBody)
	switch result {
	case frozenBodyFailed:
		return false
	case frozenBodyNotOwed:
		return true
	case frozenBodyCommentGone:
		return o.clearFreezeOfMissingComment(ctx, apply, oldCommentID)
	case frozenBodyRejected:
		return o.clearFreezeMarker(ctx, apply, oldCommentID)
	}
	if !o.leaseStillOwnsObserver(apply, "freeze superseded progress comment") {
		return false
	}
	if _, err := client.EditIssueComment(ctx, o.repo, oldCommentID, frozen); err != nil {
		if github.IsNotFoundError(err) {
			return o.clearFreezeOfMissingComment(ctx, apply, oldCommentID)
		}
		if github.IsRejectedRequestError(err) {
			o.logger.Warn("observer: GitHub rejected the freeze of a superseded progress comment; clearing its freeze marker and leaving the comment unfolded",
				o.logFields(apply, "github_comment_id", oldCommentID, "error", err)...)
			return o.clearFreezeMarker(ctx, apply, oldCommentID)
		}
		o.logError(apply, "observer: failed to freeze superseded progress comment; the freeze marker and stored body stay set and the next tick retries",
			"error", err, "github_comment_id", oldCommentID)
		return false
	}
	o.recordLastWritten(oldCommentID, templates.CommentContentKey(frozen))
	if err := o.stor.ApplyComments().ClearFreeze(o.contextWithApplyLease(ctx, apply), o.applyID, state.Comment.Progress, oldCommentID); err != nil {
		o.logError(apply, "observer: failed to clear freeze marker after freezing superseded progress comment; the next tick sends the stored body again and clears the marker",
			"error", err, "github_comment_id", oldCommentID)
		return false
	}
	return true
}

// clearFreezeOfMissingComment settles a freeze owed to a comment GitHub no
// longer has, typically one a person deleted. There is nothing left to fold.
func (o *CommentObserver) clearFreezeOfMissingComment(ctx context.Context, apply *storage.Apply, oldCommentID int64) bool {
	o.logger.Warn("observer: superseded progress comment is gone from GitHub; clearing its freeze marker without folding it",
		o.logFields(apply, "github_comment_id", oldCommentID)...)
	return o.clearFreezeMarker(ctx, apply, oldCommentID)
}

// clearFreezeMarker gives up on a freeze that retrying cannot finish: the
// comment is gone, or GitHub rejects the request outright. The fold is
// cosmetic, and leaving the marker set would hold back every later rotation,
// so the operator's next command would never surface at the bottom of the PR.
// The caller logs why the freeze is being given up.
func (o *CommentObserver) clearFreezeMarker(ctx context.Context, apply *storage.Apply, oldCommentID int64) bool {
	if err := o.stor.ApplyComments().ClearFreeze(o.contextWithApplyLease(ctx, apply), o.applyID, state.Comment.Progress, oldCommentID); err != nil {
		o.logError(apply, "observer: failed to clear the freeze marker of a progress comment that cannot be folded; the next tick retries",
			"error", err, "github_comment_id", oldCommentID)
		return false
	}
	return true
}

// frozenBodyResult is what frozenBodyToSend found the freeze to need.
type frozenBodyResult int

const (
	// frozenBodyReady means the returned body is stored and should be sent.
	frozenBodyReady frozenBodyResult = iota
	// frozenBodyNotOwed means another writer settled the freeze first.
	frozenBodyNotOwed
	// frozenBodyCommentGone means GitHub no longer has the comment.
	frozenBodyCommentGone
	// frozenBodyRejected means GitHub refused to return the comment in a way
	// a retry will not change.
	frozenBodyRejected
	// frozenBodyFailed means a read or write failed; the next tick retries.
	frozenBodyFailed
)

// frozenBodyToSend returns the frozen body owed to oldCommentID: storedBody
// when an earlier attempt stored one, otherwise a body rendered from the
// comment's current content and stored before it is returned. With no body
// stored, no edit for this freeze has been attempted, so the comment on GitHub
// is still the live rendering. When another writer stored a body first, that
// body wins. Every result other than frozenBodyReady is logged here.
func (o *CommentObserver) frozenBodyToSend(ctx context.Context, client *github.InstallationClient, apply *storage.Apply, oldCommentID, newCommentID int64, reason supersededProgressReason, storedBody *string) (string, frozenBodyResult) {
	if storedBody != nil {
		return *storedBody, frozenBodyReady
	}
	oldBody, err := client.GetIssueComment(ctx, o.repo, oldCommentID)
	if err != nil {
		if github.IsNotFoundError(err) {
			return "", frozenBodyCommentGone
		}
		if github.IsRejectedRequestError(err) {
			o.logger.Warn("observer: GitHub rejected reading a superseded progress comment; clearing its freeze marker and leaving the comment unfolded",
				o.logFields(apply, "github_comment_id", oldCommentID, "error", err)...)
			return "", frozenBodyRejected
		}
		o.logError(apply, "observer: failed to load superseded progress comment before freezing it",
			"error", err, "github_comment_id", oldCommentID)
		return "", frozenBodyFailed
	}
	frozen := o.frozenSupersededProgressBody(reason, newCommentID, oldBody)
	recorded, err := o.stor.ApplyComments().RecordFrozenBody(o.contextWithApplyLease(ctx, apply), o.applyID, state.Comment.Progress, oldCommentID, frozen)
	if err != nil {
		o.logError(apply, "observer: failed to store frozen body before freezing superseded progress comment; the comment is not edited and the next tick retries",
			"error", err, "github_comment_id", oldCommentID)
		return "", frozenBodyFailed
	}
	if recorded {
		return frozen, frozenBodyReady
	}
	tracked, err := o.stor.ApplyComments().Get(ctx, o.applyID, state.Comment.Progress)
	if err != nil {
		o.logError(apply, "observer: failed to reload tracked progress comment after another writer stored a frozen body; the next tick retries",
			"error", err, "github_comment_id", oldCommentID)
		return "", frozenBodyFailed
	}
	if tracked == nil || tracked.FreezeCommentID == nil || *tracked.FreezeCommentID != oldCommentID {
		o.logInfo(apply, "observer: superseded progress comment is no longer owed a freeze; skipping it",
			"github_comment_id", oldCommentID)
		return "", frozenBodyNotOwed
	}
	if tracked.FrozenBody == nil {
		o.logger.Warn("observer: frozen body was neither stored nor present on reload; the next tick retries",
			o.logFields(apply, "github_comment_id", oldCommentID)...)
		return "", frozenBodyFailed
	}
	return *tracked.FrozenBody, frozenBodyReady
}

// finishEarlierReleaseFreeze finishes a freeze an earlier release owed. That
// release recorded only the superseded comment's ID, not the frozen body, so
// the comment is read from GitHub: a body that release already froze is left
// as it is, and a live body is folded with the generic rendering. Either way
// the marker is cleared once the comment is frozen on GitHub, found gone, or
// GitHub rejects the request outright. Returns true when the marker is
// cleared.
func (o *CommentObserver) finishEarlierReleaseFreeze(apply *storage.Apply, oldCommentID, newCommentID int64) bool {
	if !o.leaseStillOwnsObserver(apply, "create GitHub client before finishing an earlier release's freeze") {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := o.ghClient.ForInstallation(o.installationID)
	if err != nil {
		o.logError(apply, "observer: failed to create GitHub client to finish an earlier release's freeze", "error", err)
		return false
	}
	oldBody, err := client.GetIssueComment(ctx, o.repo, oldCommentID)
	switch {
	case github.IsNotFoundError(err):
		o.logger.Warn("observer: superseded progress comment is gone from GitHub; clearing an earlier release's freeze marker without folding it",
			o.logFields(apply, "github_comment_id", oldCommentID)...)
	case github.IsRejectedRequestError(err):
		o.logger.Warn("observer: GitHub rejected reading a superseded progress comment; clearing an earlier release's freeze marker and leaving the comment unfolded",
			o.logFields(apply, "github_comment_id", oldCommentID, "error", err)...)
	case err != nil:
		o.logError(apply, "observer: failed to load superseded progress comment before finishing an earlier release's freeze",
			"error", err, "github_comment_id", oldCommentID)
		return false
	case templates.IsFrozenByEarlierRelease(oldBody):
		o.logInfo(apply, "observer: superseded progress comment was already frozen by an earlier release; clearing its marker",
			"github_comment_id", oldCommentID)
	default:
		if !o.leaseStillOwnsObserver(apply, "finish an earlier release's freeze") {
			return false
		}
		frozen := o.frozenSupersededProgressBody(supersededByPriorRotation, newCommentID, oldBody)
		_, err := client.EditIssueComment(ctx, o.repo, oldCommentID, frozen)
		switch {
		case github.IsNotFoundError(err):
			o.logger.Warn("observer: superseded progress comment is gone from GitHub; clearing an earlier release's freeze marker without folding it",
				o.logFields(apply, "github_comment_id", oldCommentID)...)
		case github.IsRejectedRequestError(err):
			o.logger.Warn("observer: GitHub rejected an earlier release's freeze; clearing its marker and leaving the comment unfolded",
				o.logFields(apply, "github_comment_id", oldCommentID, "error", err)...)
		case err != nil:
			o.logError(apply, "observer: failed to finish an earlier release's freeze; its marker stays set and the next tick retries",
				"error", err, "github_comment_id", oldCommentID)
			return false
		default:
			o.recordLastWritten(oldCommentID, templates.CommentContentKey(frozen))
		}
	}
	if err := o.stor.ApplyComments().ClearPendingFreeze(o.contextWithApplyLease(ctx, apply), o.applyID, state.Comment.Progress); err != nil {
		o.logError(apply, "observer: failed to clear an earlier release's freeze marker; the next tick finds the comment frozen and clears it",
			"error", err, "github_comment_id", oldCommentID)
		return false
	}
	return true
}

// postAndTrackComment creates a comment and stores its ID, recording on
// progress comments the apply's control phase and cutoverOperationID — the
// rollout member whose cutover the comment tracks, 0 for none — so a later
// control operation is detectable. pendingFreezeCommentID, when non-nil,
// records in the same tracking write that the named predecessor comment is
// still owed its frozen rendering; pass nil for posts that supersede nothing.
// Returns the GitHub comment ID, whether the post landed on the PR, and whether
// the tracking row was updated to point at it — a posted but untracked comment
// exists on the PR while later edits still target the prior comment.
func (o *CommentObserver) postAndTrackComment(apply *storage.Apply, commentState string, body string, pendingFreezeCommentID *int64, cutoverOperationID int64) (commentID int64, posted, tracked bool) {
	if !o.leaseStillOwnsObserver(apply, "create GitHub client before post") {
		return 0, false, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := o.ghClient.ForInstallation(o.installationID)
	if err != nil {
		o.logError(apply, "observer: failed to create GitHub client", "error", err)
		return 0, false, false
	}
	if !o.leaseStillOwnsObserver(apply, "post GitHub comment") {
		return 0, false, false
	}

	rendered := o.renderPRComment(apply, body)
	commentID, _, err = client.CreateIssueComment(ctx, o.repo, o.pr, rendered)
	if err != nil {
		o.logError(apply, "observer: failed to post comment", "error", err, "comment_state", commentState)
		return 0, false, false
	}
	o.recordLastWritten(commentID, templates.CommentContentKey(rendered))
	if !o.leaseStillOwnsObserver(apply, "record posted GitHub comment") {
		// The comment is live on the PR; only the tracking write is being
		// skipped. Report it posted-but-untracked — the contract callers use to
		// bound duplicates — rather than pretending the post never happened.
		return commentID, true, false
	}

	comment := &storage.ApplyComment{
		ApplyID:         o.applyID,
		CommentState:    commentState,
		GitHubCommentID: commentID,
		FreezeCommentID: pendingFreezeCommentID,
	}
	if commentState == state.Comment.Progress {
		phase := controlPhase(apply.State)
		comment.PostedPhase = &phase
		comment.PostedCutoverOperationID = postedCutoverOperationID(cutoverOperationID)
	}
	if err := o.stor.ApplyComments().Upsert(o.contextWithApplyLease(ctx, apply), comment); err != nil {
		o.logError(apply, "observer: failed to store comment ID", "error", err, "comment_state", commentState)
		return commentID, true, false
	}
	return commentID, true, true
}

// renderPRComment finishes a comment body about apply for posting on the
// observed PR: an oversized body is replaced with the notice that fits, its CLI
// hint scoped to the apply's environment, then the support footer is appended.
func (o *CommentObserver) renderPRComment(apply *storage.Apply, body string) string {
	environment := ""
	if apply != nil {
		environment = apply.Environment
	}
	return appendSupportChannelFooter(fitPRComment(o.logger, o.repo, o.pr, environment, body, o.cliName), o.supportChannel)
}

// publishClaimedSummary posts the separate apply-level terminal summary
// comment under the atomic summary-marker claim. Multiple writers can reach a
// terminal apply's summary step — the origin driver's observer, the aggregate
// CAS-winner observer, and stop reconciliation's publisher — so the claim, not
// the apply lease, is the exactly-once authority here: whichever writer wins
// the claim posts the one summary, and every loser skips. The storage writes
// are deliberately lease-free — a writer whose apply lease was re-claimed (for
// example by stop reconciliation) must still be able to lose the claim cleanly,
// and the winner must be able to record its post.
func (o *CommentObserver) publishClaimedSummary(apply *storage.Apply, body string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	won, err := o.stor.ApplyComments().ClaimSummaryComment(ctx, o.applyID, apply.State)
	if err != nil {
		o.logError(apply, "observer: failed to claim terminal summary; summary not posted, left for reconciliation",
			"error", err)
		return
	}
	if !won {
		o.logInfo(apply, "observer: terminal summary already claimed or posted by another writer; skipping")
		return
	}

	client, err := o.ghClient.ForInstallation(o.installationID)
	if err != nil {
		o.logError(apply, "observer: failed to create GitHub client for claimed terminal summary; releasing claim",
			"error", err)
		o.releaseSummaryClaim(ctx, apply)
		return
	}
	commentID, _, err := client.CreateIssueComment(ctx, o.repo, o.pr, o.renderPRComment(apply, body))
	if err != nil {
		o.logError(apply, "observer: failed to post claimed terminal summary; releasing claim",
			"error", err)
		o.releaseSummaryClaim(ctx, apply)
		return
	}

	summarized := apply.State
	marker := &storage.ApplyComment{
		ApplyID:         o.applyID,
		CommentState:    state.Comment.Summary,
		GitHubCommentID: commentID,
		SummarizedState: &summarized,
	}
	if err := o.stor.ApplyComments().Upsert(ctx, marker); err != nil {
		// The comment is live on the PR but the marker still looks like a claim
		// sentinel, so once it goes stale, reconciliation will reclaim it and may
		// post one duplicate — the bounded-duplicate contract for a lost tracking
		// write.
		o.logError(apply, "observer: posted terminal summary but failed to record its comment ID",
			"error", err, "comment_id", commentID)
	}
}

// releaseSummaryClaim returns a won-but-unused summary claim so another
// publisher or startup reconciliation can retry immediately instead of waiting
// out the stale-claim window.
func (o *CommentObserver) releaseSummaryClaim(ctx context.Context, apply *storage.Apply) {
	if err := o.stor.ApplyComments().ReleaseSummaryClaim(ctx, o.applyID); err != nil {
		o.logError(apply, "observer: failed to release terminal summary claim; reconciliation will reclaim it once stale",
			"error", err)
	}
}

// markSummaryPosted upserts a summary marker record in apply_comments.
// Used for cutover applies where the cutover comment serves as the summary —
// no separate summary is posted, but the marker satisfies the
// FindMissingSummaryComment outbox query.
func (o *CommentObserver) markSummaryPosted(apply *storage.Apply, editedCommentState string) {
	if !o.leaseStillOwnsObserver(apply, "lookup comment before summary marker") {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	edited, err := o.stor.ApplyComments().Get(ctx, o.applyID, editedCommentState)
	if err != nil {
		o.logError(apply, "observer: failed to look up comment for summary marker", "error", err, "comment_state", editedCommentState)
		return
	}
	if edited == nil {
		// The edited comment doesn't exist in storage — can't create a marker
		// without a GitHub comment ID to reference.
		o.logError(apply, "observer: no comment found to create summary marker from",
			"comment_state", editedCommentState)
		return
	}

	summarized := apply.State
	marker := &storage.ApplyComment{
		ApplyID:         o.applyID,
		CommentState:    state.Comment.Summary,
		GitHubCommentID: edited.GitHubCommentID,
		SummarizedState: &summarized,
	}
	if !o.leaseStillOwnsObserver(apply, "record summary marker") {
		return
	}
	if err := o.stor.ApplyComments().Upsert(o.contextWithApplyLease(ctx, apply), marker); err != nil {
		o.logError(apply, "observer: failed to upsert summary marker", "error", err, "comment_state", state.Comment.Summary)
	}
}

// CutoverFreezeFunc reports whether a freeze holds an apply's deferred
// cutover.
type CutoverFreezeFunc func(ctx context.Context, apply *storage.Apply) templates.CutoverFreeze

// OperationsAtOnceFunc reports how many of an apply's operations run at once,
// given its operation rows.
type OperationsAtOnceFunc func(apply *storage.Apply, ops []*storage.ApplyOperation) int

// resolveOperationsAtOnce is how many of the apply's operations run at once,
// or 0 when the observer was given no way to tell.
func (o *CommentObserver) resolveOperationsAtOnce(apply *storage.Apply, ops []*storage.ApplyOperation) int {
	if o.operationsAtOnce == nil {
		return 0
	}
	return o.operationsAtOnce(apply, ops)
}
