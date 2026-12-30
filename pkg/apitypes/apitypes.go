// Package apitypes defines the shared HTTP request and response types for SchemaBot's API.
// These types are used by both the server (pkg/api) and the CLI client (pkg/cmd/client).
// This package has zero dependencies — import it freely from any package.
package apitypes

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

type LogEntry struct {
	ID        int64           `json:"id"`
	ApplyID   string          `json:"apply_id"`
	TaskID    *int64          `json:"task_id,omitempty"`
	Level     string          `json:"level"`
	EventType string          `json:"event_type"`
	Source    string          `json:"source,omitempty"`
	Message   string          `json:"message"`
	OldState  string          `json:"old_state,omitempty"`
	NewState  string          `json:"new_state,omitempty"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// MaxLogWindow is the most entries one log read returns, from the server's own
// log and from each data-plane source alike. A larger limit is served as this
// many entries.
const MaxLogWindow = 999

type LogsResponse struct {
	ApplyID string `json:"apply_id,omitempty"`
	// Target echoes the target the read was narrowed to, empty for a read of
	// the whole apply. A server that predates scoped reads leaves it empty
	// whatever was asked, which is how a client detects that it was ignored.
	Target string `json:"target,omitempty"`
	// Shard echoes the shard the read was narrowed to, as Target.
	Shard string      `json:"shard,omitempty"`
	Logs  []*LogEntry `json:"logs"`
	// Truncated reports that entries older than Logs exist and were left
	// outside the requested window. A reader that shows a full window without
	// this signal reads as a complete lifecycle, which is the wrong conclusion
	// when the interesting part scrolled past the limit.
	Truncated bool `json:"truncated,omitempty"`
}

type DeploymentLogsResponse struct {
	ApplyID    string `json:"apply_id"`
	Deployment string `json:"deployment"`
	// Target and Shard echo the scope the read was narrowed to, as in
	// LogsResponse.
	Target  string                 `json:"target,omitempty"`
	Shard   string                 `json:"shard,omitempty"`
	Sources []*DeploymentLogSource `json:"sources"`
	Errors  []*DeploymentLogError  `json:"errors"`
}

type DeploymentLogSource struct {
	ExternalID string                    `json:"external_id"`
	Operations []*LogOperationProvenance `json:"operations"`
	Logs       []*LogEntry               `json:"logs"`
	// Truncated reports that this source has entries older than Logs. Each
	// source is windowed independently, so one source can be truncated while
	// another in the same response is complete.
	Truncated bool `json:"truncated,omitempty"`
}

type LogOperationProvenance struct {
	OperationKey  string `json:"operation_key,omitempty"`
	Target        string `json:"target,omitempty"`
	OperationKind string `json:"operation_kind,omitempty"`
}

type DeploymentLogError struct {
	ExternalID string                    `json:"external_id,omitempty"`
	Target     string                    `json:"target,omitempty"`
	Operations []*LogOperationProvenance `json:"operations"`
	Code       string                    `json:"code"`
	Reason     string                    `json:"reason"`
	Message    string                    `json:"message"`
}

// Code and Reason pairs a DeploymentLogError carries. The server sets them and
// the CLI matches on them to decide whether a source can ever be read, so both
// sides use these constants rather than their own copies of the strings.
const (
	DeploymentLogCodeReadFailed        = "RemoteLogReadFailed"
	DeploymentLogReasonReadFailed      = "remote_log_read_failed"
	DeploymentLogCodeUnsupported       = "UnsupportedCapability"
	DeploymentLogReasonUpgradeRequired = "upgrade_required"
	DeploymentLogCodeNotFound          = "RemoteLogNotFound"
	DeploymentLogReasonNotFound        = "remote_log_not_found"
	DeploymentLogCodeMalformed         = "MalformedRemoteLog"
	DeploymentLogReasonMalformed       = "malformed_remote_log"
)

// =============================================================================
// Error Codes
// =============================================================================

// Error codes returned in API responses. Clients should match on these
// constants rather than parsing error_message strings or HTTP status codes.
// Use IsRetryableErrorCode to determine whether a given code is retryable.
const (
	ErrCodeInvalidRequest          = "invalid_request"           // Malformed request (missing params, bad values)
	ErrCodeNotFound                = "not_found"                 // Resource doesn't exist (unknown apply ID, database)
	ErrCodeDeploymentNotFound      = "deployment_not_found"      // No tern deployment configured for database/environment
	ErrCodeEngineError             = "engine_error"              // Schema change engine failure during execution
	ErrCodeEngineErrorRetryable    = "engine_error_retryable"    // Schema change engine failure that may recover on retry
	ErrCodeStorageError            = "storage_error"             // Storage backend (MySQL) read/write failure
	ErrCodeEngineUnavailable       = "engine_unavailable"        // Schema change engine (Tern) unreachable or RPC error
	ErrCodeStateSyncFailed         = "state_sync_failed"         // Operation succeeded but local state sync failed
	ErrCodeActiveApplyExists       = "active_apply_exists"       // Another active apply already exists for the target
	ErrCodeSourcePolicyDenied      = "source_policy_denied"      // Source repo/path is not authorized for the database
	ErrCodeLockNotOwned            = "lock_not_owned"            // Lock release denied because the caller is not the owner
	ErrCodeLockInUse               = "lock_in_use"               // Lock release pinned to a lock row refused: an apply that can still change records that row as its lock; lock_holder names it
	ErrCodeLockReplaced            = "lock_replaced"             // Lock release pinned to a lock row refused: a different lock now holds the database; nothing was released
	ErrCodeDatabaseLocked          = "database_locked"           // Lock acquire refused: another owner holds the database lock; current_lock names it
	ErrCodeRateLimited             = "rate_limited"              // Caller or target exceeded its request budget; retry after the advertised delay
	ErrCodeUnsafeOptInRequired     = "unsafe_opt_in_required"    // Plan carries an unsafe change. Retry with allow_unsafe=true to consent to it
	ErrCodePlanBlocked             = "plan_blocked"              // Plan carries a change the engine refuses; no retry or option can apply it
	ErrCodeSchemaRefused           = "schema_refused"            // Plan refused for the declared schema as written; follow the remedy the error names, then plan again, since an immediate retry gets the same answer
	ErrCodeAlreadyStopped          = "already_stopped"           // Stop refused: the schema change is already stopped and no start is queued behind it
	ErrCodeAlreadyFinished         = "already_finished"          // Stop or cancel refused: the schema change already finished, so the command has nothing to act on
	ErrCodeStoppedAfterStart       = "stopped_after_start"       // Start refused: a stop sent after it keeps the schema change stopped; send a new start to resume it
	ErrCodeCheckpointExpired       = "checkpoint_expired"        // Start refused: the stopped schema change's checkpoint expired. Start a new apply, which begins the row copy over
	ErrCodeStopUnsupportedCancel   = "stop_unsupported_cancel"   // Stop refused: the engine can't pause this schema change; cancel ends it
	ErrCodeStopUnsupportedFinishes = "stop_unsupported_finishes" // Stop refused: the engine can't pause this schema change, which finishes on its own; follow its progress
	ErrCodeStopUnsupported         = "stop_unsupported"          // Stop refused: the engine can't pause this schema change; cancel ends it, and progress follows it if it finishes on its own
	ErrCodeDeferredCutoverCapacity = "deferred_cutover_capacity" // --defer-cutover refused: the apply would hold more drivers at its cutover than are left for deferred work; apply without the flag
	ErrCodeChangeGateRefused       = "change_gate_refused"       // Apply, start or cutover refused by a change gate, such as a freeze; the blockers say why
	ErrCodeChangeGateUnavailable   = "change_gate_unavailable"   // SchemaBot could not check the change gates, so nothing started; retry
	ErrCodeRouteNotConfigured      = "route_not_configured"      // Plan or pull names a database or environment this server does not configure; the message says where the configured ones are
	ErrCodePendingDropsUnsupported = "pending_drops_unsupported" // Pending drops request refused: the database's engine has no pending drops quarantine
	ErrCodeDataPlaneOutdated       = "data_plane_outdated"       // Refused: the data plane runs a SchemaBot version without the request's RPC; upgrade it and try again
	ErrCodeLockChanged             = "lock_changed"              // Apply refused: the database lock it would record, or the lock the caller named, was released, or released and taken again, before it was stored; nothing was stored
	ErrCodePendingDropRefused      = "pending_drop_refused"      // Pending drop restore refused: the target or the copy is in a state that makes the rename unsafe; nothing changed, and the message says what to fix
)

var retryableErrorCodes = map[string]bool{
	ErrCodeEngineErrorRetryable:  true,
	ErrCodeStorageError:          true,
	ErrCodeEngineUnavailable:     true,
	ErrCodeStateSyncFailed:       true,
	ErrCodeRateLimited:           true,
	ErrCodeChangeGateUnavailable: true,
}

// IsRetryableErrorCode reports whether the given API error code represents a
// transient failure that clients should retry with backoff.
//
// A code says whether to retry but never when. When the whole response is in
// hand, prefer ErrorResponse.RetryAfter, which answers both together: some
// refusals carry a delay the server expects a client to observe, and retrying
// on the code alone ignores it.
func IsRetryableErrorCode(code string) bool {
	return retryableErrorCodes[code]
}

// authoredErrorCodes are the error codes whose message the server writes as a
// refusal the operator can act on as it stands: complete sentences that end in
// the next action, with no "step: cause" prefix chain before the first sentence
// ends. The CLI prints such a message alone, since the code is what identifies
// the answer as SchemaBot's own: a gateway or identity provider in front of the
// server can answer with a JSON "error" field too, but never with one of these
// codes. The general codes stay out, since their messages can carry the step
// that failed and its cause, and so do the codes of a refusal built from a
// stored plan's findings or an engine's refusal text (unsafe_opt_in_required,
// plan_blocked, schema_refused). A new code joins only once every message sent
// under it reads as sentences that end in the next action.
var authoredErrorCodes = map[string]bool{
	ErrCodeNotFound:                true,
	ErrCodeActiveApplyExists:       true,
	ErrCodeSourcePolicyDenied:      true,
	ErrCodeLockNotOwned:            true,
	ErrCodeLockInUse:               true,
	ErrCodeLockReplaced:            true,
	ErrCodeLockChanged:             true,
	ErrCodeRateLimited:             true,
	ErrCodeAlreadyFinished:         true,
	ErrCodeStoppedAfterStart:       true,
	ErrCodeCheckpointExpired:       true,
	ErrCodeStopUnsupportedCancel:   true,
	ErrCodeStopUnsupportedFinishes: true,
	ErrCodeStopUnsupported:         true,
	ErrCodeDeferredCutoverCapacity: true,
	ErrCodeChangeGateRefused:       true,
	ErrCodeChangeGateUnavailable:   true,
	ErrCodeRouteNotConfigured:      true,
	ErrCodePendingDropsUnsupported: true,
	ErrCodeDataPlaneOutdated:       true,
}

// IsAuthoredErrorCode reports whether the server writes the message sent under
// code as sentences for the operator, which the CLI prints without the prefix
// it would add to any other error.
func IsAuthoredErrorCode(code string) bool {
	return authoredErrorCodes[code]
}

// AuthoredErrorCodes returns every code IsAuthoredErrorCode reports true for,
// in sorted order.
func AuthoredErrorCodes() []string {
	codes := make([]string, 0, len(authoredErrorCodes))
	for code := range authoredErrorCodes {
		codes = append(codes, code)
	}
	slices.Sort(codes)
	return codes
}

// ErrorResponse is the standard error response body for non-200 HTTP responses.
// All error endpoints return this shape.
type ErrorResponse struct {
	Error     string `json:"error"`
	ErrorCode string `json:"error_code"`

	// RetryAfterSeconds is how long the client should wait before retrying,
	// set only on responses that carry a Retry-After header. It repeats the
	// header in the body so a client that reads only the error body, such as
	// an older CLI, still sees the wait.
	RetryAfterSeconds int `json:"retry_after_seconds,omitempty"`

	// Blockers lists what refused a change_gate_refused apply, start or
	// cutover.
	Blockers []ChangeGateBlocker `json:"blockers,omitempty"`

	// OverrideRequest is the override request SchemaBot recorded when it
	// refused a change for a caller who gave an override reason. A freeze
	// approver other than the requester approves it, and the caller then
	// repeats the command.
	OverrideRequest *FreezeOverrideRequest `json:"override_request,omitempty"`

	// OverrideOnReason says the server's override policy lets a change
	// through on its requester's reason, with no approver: a
	// change_gate_refused command repeated with --override runs at once. A
	// server that predates the policy omits it, and always asks an approver.
	OverrideOnReason bool `json:"override_on_reason,omitempty"`

	// OverrideNotPermitted says the caller of a change_gate_refused start or
	// cutover may not give an override reason, so the command repeated with
	// --override is refused too: only the freeze ending lets it run. A server
	// that predates it omits it.
	OverrideNotPermitted bool `json:"override_not_permitted,omitempty"`

	// LockHolder is the apply that kept a lock_in_use lock release from
	// releasing the lock.
	LockHolder *LockHolder `json:"lock_holder,omitempty"`

	// Problems lists the statements in the schema files a schema_refused plan
	// names, each with its file, line and what to change, so a script can
	// point at every one. Absent when the refusal is about the target rather
	// than the files.
	Problems []PlanProblem `json:"problems,omitempty"`

	// ProblemsOmitted counts the statements the refusal names beyond those
	// in Problems, which a remote data plane leaves out to keep its answer
	// bounded. The error text still describes the refusal as a whole.
	ProblemsOmitted int `json:"problems_omitted,omitempty"`
}

// PlanProblem is one statement in the schema files that a plan refused.
type PlanProblem struct {
	// File is the schema file's path under the schema root, such as
	// "app/orders.sql".
	File string `json:"file"`
	// Line is the 1-based line the statement starts on, absent when the
	// refusal is of the file as a whole.
	Line int `json:"line,omitempty"`
	// Message says what is wrong with the statement and what to change.
	Message string `json:"message"`
	// Statement is the statement's SQL as the file declares it, possibly cut
	// short.
	Statement string `json:"statement,omitempty"`
}

// LockHolder is an apply that records a lock row as its lock and can still
// change, so a release pinned to that row keeps the lock.
type LockHolder struct {
	// ApplyID is the apply's identifier, such as "apply-a1b2c3d4".
	ApplyID string `json:"apply_id"`
	// State is the apply's state, such as "running" or "stopped".
	State string `json:"state"`
	// Environment is the environment the apply runs in.
	Environment string `json:"environment,omitempty"`
}

// ChangeGateBlocker is one reason a change gate refused an apply, start or
// cutover.
type ChangeGateBlocker struct {
	// Gate names the gate that refused, such as "freeze".
	Gate string `json:"gate"`
	// ID identifies what blocks, such as the freeze identifier.
	ID string `json:"id"`
	// Reason is the blocker's own explanation, such as the freeze reason.
	Reason string `json:"reason"`
	// EndsAt is when the blocker ends on its own. Empty when it ends only
	// when someone lifts it.
	EndsAt *time.Time `json:"ends_at,omitempty"`
	// Deployments and Databases narrow what the blocker covers in its
	// environment. Both empty means the whole environment, and so does a
	// server that predates them, which a refusal then words as before.
	Deployments []string `json:"deployments,omitempty"`
	Databases   []string `json:"databases,omitempty"`
}

// RetryAfter reports whether a client should retry this error and how long it
// must wait before doing so.
//
// The two answers belong together. A retryable code on its own invites a
// client to retry at whatever cadence it likes, which for a refusal that
// carries a delay turns one bounded rejection into sustained rejected traffic
// against the very thing the delay is protecting. A zero delay means the code
// is retryable with no wait the server can name, and the client picks its own
// backoff.
func (e ErrorResponse) RetryAfter() (retry bool, after time.Duration) {
	if !IsRetryableErrorCode(e.ErrorCode) {
		return false, 0
	}
	return true, time.Duration(e.RetryAfterSeconds) * time.Second
}

// The reasons a pull is refused for exceeding a request budget. Each names the
// budget that ran out, so a client reading only the message can tell whether it
// is being limited for its own request rate or for the load every client is
// putting on one database.
const (
	PullRateLimitCallerReason = "too many pull requests from this caller"
	PullRateLimitTargetReason = "too many pull requests for this database and environment"

	// PullRateLimitSharedReason replaces the per-caller reason on a server that
	// does not authenticate callers. There every request arrives as the same
	// anonymous subject, so the budget that ran out belongs to all clients at
	// once: a refused operator has not made the requests being counted, and a
	// message blaming "this caller" would send them looking for a fault in
	// their own tooling instead of at the server's auth configuration.
	PullRateLimitSharedReason = "too many pull requests. This server does not authenticate callers, so every client shares one request budget"
)

// The reasons a check inspection is refused for exceeding its request budget,
// split the same way as the pull reasons: the shared form replaces the
// per-caller one on a server that does not authenticate callers.
const (
	ChecksInspectRateLimitCallerReason = "too many check inspections from this caller"
	ChecksInspectRateLimitSharedReason = "too many check inspections. This server does not authenticate callers, so every client shares one request budget"
)

// NewRateLimitedResponse builds the body of a 429 refusal from the budget that
// ran out and how long the caller must wait.
//
// The wait is rounded up to whole seconds, the only unit Retry-After can
// express, and is never reported as less than one: "retry in 0s" reads as an
// invitation to retry immediately, which is exactly what the budget is
// refusing. The same rounded value goes in the message and in the field, so a
// client that reads either sees one delay.
func NewRateLimitedResponse(reason string, retryAfter time.Duration) ErrorResponse {
	seconds := max(int(math.Ceil(retryAfter.Seconds())), 1)
	return ErrorResponse{
		Error:             fmt.Sprintf("%s. Retry in %ds", reason, seconds),
		ErrorCode:         ErrCodeRateLimited,
		RetryAfterSeconds: seconds,
	}
}

type ChecksScanRequest struct {
	Repo        string `json:"repo"`
	Environment string `json:"environment,omitempty"`
	CheckName   string `json:"check_name,omitempty"`
	// Page selects one bounded page of open PRs (1-based; 0 means the first
	// page). Each request scans a single page so it finishes well within any
	// intermediary HTTP timeout; the caller loops until next_page is 0.
	Page int `json:"page,omitempty"`
	// UpdatedSince, when set (RFC3339), scans only PRs updated at or after
	// this instant. The open-PR listing is ordered newest-updated first, so
	// the scan stops paging as soon as it crosses the cutoff — bounding an
	// incident-window sweep by the window instead of the repo's PR count.
	UpdatedSince string `json:"updated_since,omitempty"`
	// StuckAfter, when set (a Go duration such as "1h"), limits the stored-row
	// annotation on uncompleted Check Runs to runs that have been sitting at
	// least this long. Every uncompleted run is still reported; a young one
	// simply comes back unannotated, since the annotation costs a storage read
	// per pull request and one per apply behind it, and a caller that drops
	// young runs before rendering never shows the result.
	//
	// A run whose start time is missing, unparseable, or in the future is
	// annotated: a start time that cannot prove a run is young must not be
	// read as deciding that it is.
	StuckAfter string `json:"stuck_after,omitempty"`
	// ReportAppNotInstalled declares that the caller understands
	// ChecksScanResponse.AppNotInstalled. Only then does a repository whose
	// GitHub App is not installed come back as that skip; any other caller
	// gets an error, so a client that predates the field never reads an unread
	// repository as one scanned clean.
	ReportAppNotInstalled bool `json:"report_app_not_installed,omitempty"`
	// PRs, when set, scans only these PR numbers instead of paging the
	// repository's open PRs. Each is read on its own, so the scan costs what
	// the named PRs cost rather than what the repository's open PRs cost. A
	// named PR that is not open is left out. Page and UpdatedSince must be
	// unset alongside it.
	PRs []int `json:"prs,omitempty"`
	// MergeQueue also scans the merge groups the repository's merge queues
	// are testing, on the first page only. A merge group missing SchemaBot's
	// required check blocks every PR queued behind it. It cannot be set
	// alongside PRs.
	MergeQueue bool `json:"merge_queue,omitempty"`
}

type ChecksScanResponse struct {
	Repo       string   `json:"repo"`
	CheckNames []string `json:"check_names"`
	Scanned    int      `json:"scanned"`
	NextPage   int      `json:"next_page,omitempty"`
	// ChecksDisabled reports that this repository has Check Run publishing
	// turned off (enable_checks: false), so the scan was skipped: every open
	// PR would trivially be missing a check the server refuses to create.
	// When set, no PRs were scanned and the other fields are zero.
	ChecksDisabled bool `json:"checks_disabled,omitempty"`
	// AppNotInstalled reports that GitHub has no installation of the
	// repository's configured GitHub App (the installation lookup answered
	// 404), so the scan was skipped: the App can neither read nor publish the
	// repository's Check Runs. GitHubApp names the configured App. When set, no
	// PRs were scanned and the other fields are zero. Any other lookup failure
	// is an error response, never this flag, and so is this one unless the
	// request set ReportAppNotInstalled.
	AppNotInstalled bool   `json:"app_not_installed,omitempty"`
	GitHubApp       string `json:"github_app,omitempty"`
	// EstimatedOpenPRs is the repository's total open-PR count as GitHub
	// reports it for this page's listing — an upper bound while more pages
	// remain, exact on the final page. Recomputed every page so the caller
	// can render a progress denominator that stays honest across a long scan.
	EstimatedOpenPRs int              `json:"estimated_open_prs,omitempty"`
	Missing          []MissingCheckPR `json:"missing"`
	// Stuck lists open PRs whose expected Check Run exists but has not
	// completed. The server reports the raw status and start time; the caller
	// decides how old is old enough to call stuck, because an uncompleted
	// check is legitimate while an apply or plan is genuinely in flight.
	Stuck []StuckCheckPR `json:"stuck,omitempty"`
	// ObservedAt is the clock this page's runs were aged against, RFC3339. The
	// stuck threshold is applied on both sides — here to decide which runs to
	// annotate with their stored rows, and by the caller to decide which to
	// render — and two clocks a round trip apart disagree at the boundary. A
	// caller that ages the runs against this instead of its own reaches the
	// same verdict the annotation was written for. Empty from a server that
	// does not annotate at all, where the caller's own clock is all there is.
	ObservedAt string `json:"observed_at,omitempty"`
	// RateLimit reports the GitHub budget left on the installation that
	// served this page, so the caller can pace itself instead of starving
	// the live webhook path that shares the same budget. Nil when the rate
	// state could not be read (advisory only; the scan itself succeeded).
	RateLimit *GitHubRateLimit `json:"rate_limit,omitempty"`
	// MergeQueueScanned counts the merge groups this page read, when the
	// request set MergeQueue.
	MergeQueueScanned int `json:"merge_queue_scanned,omitempty"`
	// MergeQueue lists the merge groups missing an expected SchemaBot check.
	MergeQueue []MissingMergeQueueCheck `json:"merge_queue,omitempty"`
	// MergeQueueError says why the merge queue could not be read. The PRs on
	// this page are still reported, and MergeQueue and MergeQueueScanned are
	// empty, so the caller can report the queue as unchecked rather than clear.
	MergeQueueError string `json:"merge_queue_error,omitempty"`
	// Supports names the backfill behaviors this server implements. A server
	// that predates one ignores the request field that asks for it, so the
	// CLI checks this before relying on a behavior rather than finding out
	// from what the server did.
	Supports ChecksBackfillSupport `json:"supports"`
}

// ChecksBackfillSupport lists the backfill behaviors a server confirms it
// implements. A field a server leaves unset is a behavior it lacks.
type ChecksBackfillSupport struct {
	// NamedPRs means a scan request with prs reads only those PRs, instead of
	// paging through the repository's open PRs.
	NamedPRs bool `json:"named_prs,omitempty"`
	// DeferSchemaPRs means a synthesize request without plan defers each PR
	// that changes managed schema before writing any Check Run or check state,
	// and checks rate_limit_floor_percent before every PR it starts.
	DeferSchemaPRs bool `json:"defer_schema_prs,omitempty"`
	// MergeQueue means a scan request with merge_queue reports the merge
	// groups missing a check, and a synthesize request with
	// merge_queue_heads posts their checks.
	MergeQueue bool `json:"merge_queue,omitempty"`
}

// MissingMergeQueueCheck is a merge group the merge queue is testing whose
// head commit lacks an expected SchemaBot check.
type MissingMergeQueueCheck struct {
	// Ref is the merge group's temporary branch.
	Ref     string `json:"ref"`
	BaseRef string `json:"base_ref"`
	// PR is the pull request whose queue entry built this merge group, and URL
	// its address; both are empty when the branch name does not carry it.
	PR           int      `json:"pr,omitempty"`
	URL          string   `json:"url,omitempty"`
	HeadSHA      string   `json:"head_sha"`
	MissingNames []string `json:"missing_check_names"`
	// UntrustedConflictNames mirrors MissingCheckPR.UntrustedConflictNames.
	UntrustedConflictNames []string `json:"untrusted_conflict_check_names,omitempty"`
}

// GitHubRateLimit is a point-in-time snapshot of a GitHub installation's
// core REST budget.
type GitHubRateLimit struct {
	Remaining int `json:"remaining"`
	Limit     int `json:"limit"`
	// ResetAt is RFC3339; when the budget replenishes.
	ResetAt string `json:"reset_at"`
}

// ChecksReposResponse lists the repositories declared in the server's repos
// config — the inventory a fleet-wide scan iterates.
type ChecksReposResponse struct {
	// Repos are the declared repositories with Check Run publishing enabled —
	// the ones a checks scan or backfill can act on.
	Repos []string `json:"repos"`
	// Disabled are declared repositories with Check Run publishing turned off
	// (enable_checks: false). A scan of these would report every open PR as
	// missing a check that the server refuses to create; callers skip them
	// and report the skip to the operator.
	Disabled []string `json:"disabled,omitempty"`
}

// ChecksSynthesizeRequest asks the server to recreate missing Check Runs for
// specific PRs by replaying the auto-plan flow, as if the check-creating
// webhook delivery had arrived. Used for PRs whose check-creating delivery
// never arrived or failed (for example PRs opened before check enablement).
type ChecksSynthesizeRequest struct {
	Repo string `json:"repo"`
	PRs  []int  `json:"prs"`
	// Plan runs the auto-plans of PRs that change managed schema. Without it
	// such a PR is deferred: the result names its databases, and nothing is
	// written for it, so its missing check keeps blocking the merge.
	Plan bool `json:"plan,omitempty"`
	// RateLimitFloorPercent stops the batch before a PR when the GitHub
	// budget left is below this percentage of its limit. The PRs not started
	// come back with RateLimited set. Zero turns the check off.
	RateLimitFloorPercent int `json:"rate_limit_floor_percent,omitempty"`
	// MergeQueueHeads are merge group head commits to post SchemaBot's
	// merge-queue check on. The check passes only when the queued pull
	// request's stored check state passes. The server lists the merge queue
	// again and posts only on heads it is still testing, so a commit that is
	// not a live merge group never gets a check. They are handled before PRs,
	// since each one blocks the PRs queued behind it.
	MergeQueueHeads []string `json:"merge_queue_heads,omitempty"`
	// Environment and CheckName are the run's scope, as on the scan request.
	// They limit the checks posted on MergeQueueHeads to the ones the scan
	// looked for. A head gets only the checks in scope it is still missing.
	Environment string `json:"environment,omitempty"`
	CheckName   string `json:"check_name,omitempty"`
}

type ChecksSynthesizeResponse struct {
	Repo       string                   `json:"repo"`
	Results    []ChecksSynthesizeResult `json:"results"`
	MergeQueue []ChecksMergeQueueResult `json:"merge_queue,omitempty"`
	// RateLimit mirrors ChecksScanResponse.RateLimit: the installation's
	// remaining GitHub budget after this batch, for caller-side pacing.
	RateLimit *GitHubRateLimit `json:"rate_limit,omitempty"`
}

type ChecksSynthesizeResult struct {
	PR      int    `json:"pr"`
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
	// Deferred is true when the PR changes managed schema and the request did
	// not ask for plans. Nothing was written for the PR.
	Deferred bool `json:"deferred,omitempty"`
	// Databases are the managed databases a deferred PR would plan.
	Databases []string `json:"databases,omitempty"`
	// ChangedFiles counts the files a deferred PR proposes, as a size hint
	// for its plan.
	ChangedFiles int `json:"changed_files,omitempty"`
	// RateLimited is true when the batch stopped before this PR because the
	// GitHub budget fell below the request's floor. Nothing was done for it.
	RateLimited bool `json:"rate_limited,omitempty"`
}

// ChecksMergeQueueResult is what a synthesize request did for one merge
// group head.
type ChecksMergeQueueResult struct {
	HeadSHA string `json:"head_sha"`
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
	// RateLimited mirrors ChecksSynthesizeResult.RateLimited.
	RateLimited bool `json:"rate_limited,omitempty"`
}

type MissingCheckPR struct {
	Number       int      `json:"number"`
	URL          string   `json:"url"`
	Title        string   `json:"title"`
	HeadSHA      string   `json:"head_sha"`
	HeadRef      string   `json:"head_ref"`
	MissingNames []string `json:"missing_check_names"`
	// UntrustedConflictNames are missing check names for which a same-named
	// Check Run already exists but was created by an untrusted app. Backfill
	// still recreates the trusted check, but the operator likely also needs to
	// remove/rename the conflicting check or adjust the trusted-app config.
	UntrustedConflictNames []string `json:"untrusted_conflict_check_names,omitempty"`
}

// StuckCheckPR is an open PR carrying at least one expected SchemaBot Check
// Run that exists but has not reached a conclusion.
type StuckCheckPR struct {
	Number  int                  `json:"number"`
	URL     string               `json:"url"`
	Title   string               `json:"title"`
	HeadSHA string               `json:"head_sha"`
	HeadRef string               `json:"head_ref"`
	Checks  []IncompleteCheckRun `json:"checks"`
}

// Values for IncompleteCheckRun.WaitingOn.
const (
	WaitingOnSchemaBot = "schemabot"
	WaitingOnOperator  = "operator"
)

// IncompleteCheckRun describes one Check Run that exists on the PR head but
// has not completed.
type IncompleteCheckRun struct {
	Name       string `json:"name"`
	CheckRunID int64  `json:"check_run_id"`
	Status     string `json:"status"`
	// StartedAt is RFC3339; empty when GitHub did not report a start time.
	StartedAt string `json:"started_at,omitempty"`
	// StoredRows is the stored check state behind this uncompleted run, read
	// against the PR's head and narrowed to the environment this run reports
	// on. An uncompleted Check Run says only that the gate is open; these
	// rows say what it is open on, and whether that is something SchemaBot
	// resolves or something a person has to.
	//
	// A PR carries one run per environment and each gates merge on its own,
	// so the rows are per run rather than per PR: attributing another
	// environment's rows to this run would name a cause that has nothing to
	// do with why it is sitting.
	//
	// Empty when the scan could not read stored state. That is reported as
	// absence rather than as a failed scan: the Check Run findings are the
	// part the backfill acts on, and they are already in hand.
	StoredRows []InspectedCheck `json:"stored_rows,omitempty"`
	// WaitingOn classifies the rows: "operator" when any of them needs a
	// person, "schemabot" when they all resolve on their own, and empty when
	// no row explains the run — whether because none was read, none blocks
	// once scoped to this run's environment, or the only blocking one is the
	// aggregate. It is the field that decides whether a stuck entry in a
	// fleet sweep is worth opening.
	WaitingOn string `json:"waiting_on,omitempty"`
}

// ChecksInspectRequest asks for the stored check state one pull request holds,
// read against the commit that pull request is currently gated on.
type ChecksInspectRequest struct {
	Repo        string `json:"repo"`
	PullRequest int    `json:"pull_request"`
	// Environment, when set, selects that environment's rows and unresolved
	// local prerequisites explaining its gate. Missing prerequisite results are
	// represented as pending evidence.
	Environment string `json:"environment,omitempty"`
}

// ChecksInspectResponse is the stored check state for one pull request beside
// the Check Run GitHub currently shows, so an operator can see where the two
// disagree without reading server logs or the database.
type ChecksInspectResponse struct {
	Repo        string `json:"repo"`
	PullRequest int    `json:"pull_request"`
	// HeadSHA is the commit the pull request is gated on, read uncached.
	HeadSHA string `json:"head_sha"`
	PRState string `json:"pr_state,omitempty"`
	// Environment echoes the environment the response was narrowed to, empty
	// when it covers every one. A narrowed response cannot speak for the
	// environments it left out, so anything reported over the whole response
	// has to say which environment it is reporting on.
	Environment string `json:"environment,omitempty"`
	// ChecksEnabled reports whether this deployment publishes Check Runs for
	// the repository at all. When it is false the absence of a Check Run is a
	// configuration choice, not a gap to backfill, and saying otherwise would
	// send an operator after an incident that is not happening.
	ChecksEnabled bool `json:"checks_enabled"`
	// CheckRunsOnHead is every Check Run this deployment publishes that was
	// found on the head, one per expected name.
	CheckRunsOnHead []InspectedCheckRun `json:"check_runs_on_head,omitempty"`
	// CoverageError explains why expected Check Run names could not be resolved.
	// Rows remain available, but empty run lists make no claim about GitHub.
	CoverageError string `json:"coverage_error,omitempty"`

	// MissingCheckRunNames is every expected Check Run name GitHub was read
	// for and reported no run on the head. Branch protection requires each
	// name on its own, so one present run never says the gate is clear while
	// another name is absent.
	//
	// Empty on a deployment that publishes no checks for the repository:
	// there the absence is the configuration, and naming it as a gap would
	// send an operator after an incident that is not happening.
	MissingCheckRunNames []string `json:"missing_check_run_names,omitempty"`
	// UnreadableCheckRunNames is every expected name whose lookup failed.
	// Such a name is neither present nor missing, and the difference decides
	// what an operator does: a missing run is recreated, an unreadable one is
	// read again. Reporting it as absent would recommend recreating a Check
	// Run that may be sitting on the head, and treating the empty result as
	// "no gap" would report a GitHub outage as a clear gate.
	UnreadableCheckRunNames []string `json:"unreadable_check_run_names,omitempty"`
	// UntrustedConflictNames is every expected name a same-named Check Run
	// from an app SchemaBot does not trust is also sitting under, whether or
	// not the trusted run exists. The operator has something to resolve either
	// way: the run branch protection reads may not be the one SchemaBot
	// writes, and no backfill touches the other app's. When the name is also
	// missing, reporting only the absence would send them to recreate a run
	// and leave them puzzled when the gate does not move; when the trusted run
	// is present, dropping the conflict would report a clear gate over a
	// duplicate holding it closed.
	//
	// Empty on a deployment that publishes no checks for the repository, for
	// the same reason MissingCheckRunNames is: a conflict is a claim that
	// another app's run competes with SchemaBot's, and there is no SchemaBot
	// run there to compete with. What sits under the name is simply another
	// app's. A consumer reading this field to find a squatting app should read
	// ChecksEnabled first, since an empty list there means the question was
	// not asked rather than answered no.
	UntrustedConflictNames []string `json:"untrusted_conflict_names,omitempty"`
	// Rows is the stored check state, one entry per environment and database.
	Rows []InspectedCheck `json:"rows"`
}

// InspectedCheckRun is the state of a Check Run on the pull request head.
type InspectedCheckRun struct {
	Name       string `json:"name"`
	CheckRunID int64  `json:"check_run_id"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion,omitempty"`
	// StartedAt is RFC3339; empty when GitHub did not report a start time.
	StartedAt string `json:"started_at,omitempty"`
}

// InspectedCheck is one stored check row and what it means for the commit the
// pull request is gated on.
type InspectedCheck struct {
	Environment  string `json:"environment"`
	DatabaseType string `json:"database_type"`
	Database     string `json:"database"`
	// Aggregate marks the rollup row rather than a database's own row. The
	// rollup restates the rows beside it, so it is never an independent
	// cause: a reader looking for what is holding the gate open reads the
	// database rows and lets this one alone.
	Aggregate bool `json:"aggregate,omitempty"`
	// RecordedSHA is the commit this row was recorded for, which is not always
	// the commit the pull request is gated on. It is deliberately not named
	// head_sha: the response carries that too, for the pull request's actual
	// head, and one name for the two would read as agreement wherever the row
	// is stale, which is the case worth seeing.
	RecordedSHA string `json:"recorded_sha"`
	// CoversHead reports whether this row speaks for the pull request's head.
	CoversHead     bool   `json:"covers_head"`
	Status         string `json:"status"`
	Conclusion     string `json:"conclusion,omitempty"`
	BlockingReason string `json:"blocking_reason,omitempty"`
	CheckRunID     int64  `json:"check_run_id,omitempty"`
	// ApplyIdentifier names the apply that owns this row, empty when none
	// does. Ownership is what keeps a plan for a newer commit from replacing
	// the row, so it is the first thing to look at on a row that will not move.
	ApplyIdentifier string `json:"apply_identifier,omitempty"`
	ApplyState      string `json:"apply_state,omitempty"`
	UpdatedAt       string `json:"updated_at,omitempty"`
	// Reason is the stable diagnosis code for this row; see pkg/checkstate.
	Reason  string `json:"reason"`
	Summary string `json:"summary"`
	Remedy  string `json:"remedy"`
	// Blocking reports whether this row keeps the aggregate from passing.
	Blocking bool `json:"blocking"`
	// SelfConverging reports whether SchemaBot reaches the resolved state on
	// its own. False means the row is waiting on a person.
	SelfConverging bool `json:"self_converging"`
}

// =============================================================================
// Request Types
// =============================================================================

// SchemaFiles contains the schema files for a namespace (schema name for MySQL,
// keyspace for Vitess). This is a lightweight equivalent of ternv1.SchemaFiles
// that avoids pulling in proto dependencies.
type SchemaFiles struct {
	Files map[string]string `json:"files,omitempty"`
}

// PulledNamespace contains live schema content for a namespace (schema name for
// MySQL, keyspace for Vitess). It intentionally describes database objects, not
// repository filenames; clients decide how to materialize tables and artifacts.
type PulledNamespace struct {
	Tables           map[string]string        `json:"tables,omitempty"`
	Artifacts        map[string]string        `json:"artifacts,omitempty"`
	NamespaceCatalog *NamespaceCatalog        `json:"namespace_catalog,omitempty"`
	TableCatalog     map[string]*TableCatalog `json:"table_catalog,omitempty"`
	// Lint holds the schema lint violations for this namespace's tables,
	// populated only when the pull request asked for linting. A namespace
	// with no violations serializes as an explicit empty list so a clean
	// audit is distinguishable from lint not being requested (omitted).
	Lint []*LintViolationResponse `json:"lint,omitzero"`
	// SkippedTables are the live tables the pull left out of Tables because
	// their schema file cannot describe them in full, in name order. Set only
	// when the request asked for SkipUnrepresentableTables.
	SkippedTables []SkippedTable `json:"skipped_tables,omitempty"`
	// EnumTypes maps each enum type the namespace declares as a standalone
	// schema object to the schema file that declares it. A pulled baseline
	// writes each as its own file, since the tables whose columns use a type
	// cannot be created without it. An engine whose enums live only in column
	// definitions leaves it empty.
	EnumTypes map[string]string `json:"enum_types,omitempty"`
	// LeftOutIndexes are the live indexes the pull left out of their tables'
	// files because the table does not deliver them, such as a concurrent
	// build that did not finish, in table and index order.
	LeftOutIndexes []LeftOutIndex `json:"left_out_indexes,omitempty"`
	// UnmanagedObjects are the namespace's schema objects that schema files do
	// not declare and SchemaBot does not change, such as views, functions,
	// triggers and partitions, in kind and name order. A database built from
	// the pulled files lacks them.
	UnmanagedObjects []UnmanagedObject `json:"unmanaged_objects,omitempty"`
}

// UnmanagedObject is a live schema object a pull reports but does not write,
// because schema files do not declare objects of its kind.
type UnmanagedObject struct {
	// Kind is the object's kind, such as "view", "function" or "partition".
	Kind string `json:"kind"`
	// Name is the object's name within its namespace. A name an engine can
	// overload, such as a function's, carries its argument types.
	Name string `json:"name"`
}

// LeftOutIndex is a live index a pull left out of its table's file because
// the table does not deliver it, and how the operator clears it.
type LeftOutIndex struct {
	Table string `json:"table"`
	Index string `json:"index"`
	// Reason says why the index is left out and gives the statements that
	// clear it.
	Reason string `json:"reason"`
}

// SkippedTable is a live table a pull, or a plan's rollback capture, left
// out, and why.
type SkippedTable struct {
	Table string `json:"table"`
	// Reason says what the table carries that its schema file cannot
	// describe.
	Reason string `json:"reason"`
}

// NamespaceCatalog contains structured metadata for a pulled namespace.
type NamespaceCatalog struct {
	Name       string `json:"name"`
	Engine     string `json:"engine"`
	TableCount int32  `json:"table_count"`
}

// TableCatalog contains structured metadata for a pulled table or view.
type TableCatalog struct {
	Name    string           `json:"name"`
	Kind    string           `json:"kind"`
	Comment string           `json:"comment,omitempty"`
	Columns []*ColumnCatalog `json:"columns,omitempty"`
	Indexes []*IndexCatalog  `json:"indexes,omitempty"`
	// EstimatedRowCount and DataSizeBytes are engine-maintained estimates
	// (from information_schema for MySQL) and may be stale until statistics
	// are refreshed; they are not exact counts.
	EstimatedRowCount int64                `json:"estimated_row_count,omitempty"`
	DataSizeBytes     int64                `json:"data_size_bytes,omitempty"`
	ForeignKeys       []*ForeignKeyCatalog `json:"foreign_keys,omitempty"`
}

// ColumnCatalog contains structured metadata for a pulled table column.
type ColumnCatalog struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	Nullable      bool   `json:"nullable"`
	DefaultValue  string `json:"default_value,omitempty"`
	Comment       string `json:"comment,omitempty"`
	AutoIncrement bool   `json:"auto_increment,omitempty"`
	Generated     bool   `json:"generated,omitempty"`
}

// IndexCatalog contains structured metadata for a pulled table index.
type IndexCatalog struct {
	Name    string   `json:"name"`
	Primary bool     `json:"primary,omitempty"`
	Unique  bool     `json:"unique,omitempty"`
	Parts   []string `json:"parts,omitempty"`
}

// ForeignKeyCatalog contains structured metadata for a foreign-key constraint.
type ForeignKeyCatalog struct {
	Name              string   `json:"name"`
	Columns           []string `json:"columns,omitempty"`
	ReferencedTable   string   `json:"referenced_table"`
	ReferencedColumns []string `json:"referenced_columns,omitempty"`
	OnUpdate          string   `json:"on_update,omitempty"`
	OnDelete          string   `json:"on_delete,omitempty"`
}

// PullBudget bounds how long POST /api/pull may spend reading a database's live
// schema. It sits below the 30-second request timeout both the server and the
// CLI hold every request to, so a pull that cannot finish stops reading and
// answers in time to be delivered, instead of having its connection cut under
// it. Members and namespaces are read concurrently, so a pull that needs longer
// than this is stuck on a slow target rather than wide.
const PullBudget = 28 * time.Second

// PullSchemaRequest is the HTTP request body for POST /api/pull.
type PullSchemaRequest struct {
	Database    string `json:"database"`
	Environment string `json:"environment"`
	Type        string `json:"type"`
	// App selects the database by its configured app identifier instead of
	// its name. Exactly one of Database or App must be set, and App must
	// resolve to exactly one configured database: a pull reads one database,
	// so an app declared by several databases is an error naming the
	// candidates, never an arbitrary pick. The pull endpoint enforces the
	// exactly-one rule and resolves App to a database before execution;
	// callers invoking the execution layer directly must set Database.
	App           string   `json:"app,omitempty"`
	Namespaces    []string `json:"namespaces,omitempty"`
	CatalogDetail string   `json:"catalog_detail,omitempty"`
	// Lint runs the schema linters over every pulled table and attaches the
	// violations to each namespace, so a caller can audit a database's lint
	// debt without planning a change. Off by default.
	Lint bool `json:"lint,omitempty"`
	// SkipUnrepresentableTables returns the rest of a namespace when some of
	// its tables cannot be described by a schema file, naming each one in the
	// namespace's SkippedTables, instead of refusing the whole pull. Off by
	// default. A caller that writes schema files from the response must keep
	// every skipped table out of the plan, such as with ignore_tables,
	// because a table with no schema file is planned as a drop.
	SkipUnrepresentableTables bool `json:"skip_unrepresentable_tables,omitempty"`
}

// PullSchemaResponse is the HTTP response body for POST /api/pull.
//
// Namespaces holds the live schema a caller materializes. Targets is populated
// only for an environment whose targets each hold their own schema. It names
// every target the environment addresses, including the primary, and describes
// how each differs from the schema in Namespaces. There, each namespace's schema
// is its baseline target's (see BaselineTarget): the primary's for every
// namespace it holds, and for a namespace placed on other targets only, the
// first of them.
type PullSchemaResponse struct {
	Database    string `json:"database"`
	Type        string `json:"type"`
	Environment string `json:"environment"`
	// App is the database's configured app identifier, echoed whether the
	// request selected the database by name or by app. Empty when the
	// database declares no app.
	App        string                      `json:"app,omitempty"`
	Namespaces map[string]*PulledNamespace `json:"namespaces"`
	TableCount int32                       `json:"table_count"`
	Targets    []*TargetDivergence         `json:"targets,omitempty"`
}

// Difference values for DivergedTable.
const (
	// DivergenceDiffers means both targets hold the table with different DDL.
	DivergenceDiffers = "differs"
	// DivergenceOnlyOnPrimary means only the namespace's baseline target holds
	// the table. The baseline is the primary for every namespace the primary
	// holds.
	DivergenceOnlyOnPrimary = "only_on_primary"
	// DivergenceOnlyOnTarget means only this target holds the table.
	DivergenceOnlyOnTarget = "only_on_target"
)

// TargetDivergence reports how one target's live schema differs from the
// schema in PullSchemaResponse.Namespaces, namespace by namespace: each
// namespace the target holds is compared with that namespace's baseline target.
// An empty DivergedTables means the target agrees with every baseline it is
// compared with; it never means the comparison was skipped, since a target that
// could not be pulled or compared fails the pull instead.
//
// Exactly one entry carries Primary. It is listed alongside the others so the
// response names the environment's whole member set: a caller reconciling
// shards against its own inventory can read the members off the payload instead
// of having to know which target was left out for being the baseline.
type TargetDivergence struct {
	Deployment string `json:"deployment"`
	Target     string `json:"target"`
	TableCount int32  `json:"table_count"`
	// Primary marks the first target in rollout order. It is the baseline for
	// every namespace it holds, so it never carries diverged tables.
	Primary bool `json:"primary,omitempty"`
	// Namespaces are the namespaces this target's entry selects. Empty when it
	// selects none, in which case the target holds every namespace.
	Namespaces     []string        `json:"namespaces,omitempty"`
	DivergedTables []DivergedTable `json:"diverged_tables,omitempty"`
}

// Holds reports whether the target holds a namespace: exactly the namespaces
// its entry selects, or every namespace when it selects none.
func (t *TargetDivergence) Holds(namespace string) bool {
	return len(t.Namespaces) == 0 || slices.Contains(t.Namespaces, namespace)
}

// BaselineTarget returns the index of a namespace's baseline target: the first
// target, in the order given, that holds it. The baseline's schema for the
// namespace is the one a pull returns, and every later target holding the
// namespace is compared with it. It returns -1 when no target holds the
// namespace.
func BaselineTarget(targets []*TargetDivergence, namespace string) int {
	return slices.IndexFunc(targets, func(target *TargetDivergence) bool {
		return target.Holds(namespace)
	})
}

// DivergedTable names one schema object two targets do not agree on, and how.
// Table is the object's name. Kind is empty for a table and DivergedEnumType
// for an enum type the namespace declares as a standalone schema object.
type DivergedTable struct {
	Namespace  string `json:"namespace"`
	Table      string `json:"table"`
	Kind       string `json:"kind,omitempty"`
	Difference string `json:"difference"`
}

// DivergedEnumType is the DivergedTable.Kind of an enum type.
const DivergedEnumType = "enum_type"

// DatabaseListResponse is the HTTP response body for GET /api/databases.
type DatabaseListResponse struct {
	Databases []*DatabaseResponse `json:"databases"`
}

// DatabaseResponse describes one server-side database without
// exposing connection strings, opaque execution targets, or endpoint addresses.
type DatabaseResponse struct {
	Database string `json:"database"`
	Type     string `json:"type"`
	// App is the database's configured app identifier, so callers can group
	// databases into applications and join this inventory against systems
	// that know only the app. Empty when the database declares no app.
	App          string                         `json:"app,omitempty"`
	Environments []*DatabaseEnvironmentResponse `json:"environments"`
}

// DatabaseEnvironmentResponse describes one configured database environment
// without exposing connection strings, opaque execution targets, or endpoints.
type DatabaseEnvironmentResponse struct {
	Environment string   `json:"environment"`
	Deployments []string `json:"deployments,omitempty"`
}

// PlanRequest is the HTTP request body for POST /api/plan.
type PlanRequest struct {
	Database    string                  `json:"database"`
	Environment string                  `json:"environment"`
	Type        string                  `json:"type"`
	SchemaFiles map[string]*SchemaFiles `json:"schema_files"`
	Repository  string                  `json:"repository,omitempty"`
	PullRequest *int32                  `json:"pull_request,omitempty"`
	// HeadSHA is the PR HEAD SHA at the time the schema files were discovered.
	// Persisted on the plan record and used at apply-confirm time to detect the
	// cross-delivery race where HEAD advances between plan and confirm.
	// Optional — absent for non-webhook callers (e.g. CLI plan invocations without a PR).
	HeadSHA *string `json:"head_sha,omitempty"`
	// IgnoredNamespaces lists the namespaces the caller removed from
	// SchemaFiles per the config's ignore_namespaces, resolved for the
	// environment. The data plane refuses engine shapes that diff the whole
	// target as one unit (a database-scoped MySQL DSN), where a withheld
	// namespace's live tables would otherwise be planned as drops.
	IgnoredNamespaces []string `json:"ignored_namespaces,omitempty"`
	// IgnoreNamespaces is the config's ignore_namespaces resolved for the
	// environment, whether or not a schema directory matched an entry.
	// IgnoredNamespaces names only the entries that removed a directory, so
	// an entry whose directory is gone appears here alone.
	IgnoreNamespaces []string `json:"ignore_namespaces,omitempty"`
	// IgnoreTables lists the live tables the config's ignore_tables withholds
	// from the planner, so a live table no schema file declares is not proposed
	// for DROP TABLE. Unlike ignored namespaces the exclusion cannot be
	// expressed by leaving files out of the request — the tables are on the
	// target, not in the repository — so the data plane applies it and reports
	// what it actually withheld through ExemptTables on the response.
	IgnoreTables []string `json:"ignore_tables,omitempty"`
	// DropTables lists live tables the config's drop_tables asks the planner
	// to drop although no schema file declares them, including tables the
	// engine otherwise skips by their names. Each entry is one exact table
	// name. The stored plan records the list, so every re-plan of the plan
	// proposes the same drops.
	DropTables []string `json:"drop_tables,omitempty"`
	// GroupedExecution reports whether an apply of this plan will hand the
	// engine every ALTER at once or one table at a time. Engines predicting what
	// an apply will do to unfinished work already on the target need the
	// grouping the apply will actually run under.
	GroupedExecution bool `json:"grouped_execution,omitempty"`
	// Target narrows the plan to one rollout member of the environment, named
	// by its target or by deployment/target. Empty plans the rollout primary.
	Target string `json:"target,omitempty"`
	// Shards narrows the plan of a sharded target to the shards it names, so
	// its apply runs on them before the rest. The engine must apply a plan to
	// some shards first, and the database must have one target.
	Shards []string `json:"shards,omitempty"`
	// RendersRollout is a client capability flag: it says this client reads
	// the plan's rollout block, shows the operator what applies on every
	// member, and refuses an apply for the members the rollout lists as
	// needing attention or as refused. It is not operator consent, since any
	// caller can set it. The server refuses a rollout-wide plan of an
	// environment with more than one member from a caller that does not set
	// it, since such a caller would present the primary's plan as the whole
	// rollout's.
	RendersRollout bool `json:"renders_rollout,omitempty"`
}

// ApplyRequest is the HTTP request body for POST /api/apply.
type ApplyRequest struct {
	PlanID      string            `json:"plan_id"`
	Environment string            `json:"environment"`
	Caller      string            `json:"caller,omitempty"`
	Options     map[string]string `json:"options,omitempty"`
	// Target narrows the apply to one rollout member, named by its target or
	// by deployment/target. Empty applies the whole rollout.
	Target string `json:"target,omitempty"`
	// RendersRollout is a client capability flag: it says this client shows
	// the plan every rollout member runs before applying, each member's plan
	// from the rollout block (see PlanRequest.RendersRollout), or for a
	// rollback its one rollback plan, which every member of a mirrored
	// environment runs and which the server refuses to run rollout-wide where
	// members are planned on their own. It is not operator consent: any
	// caller can set it, so it only keeps a client that shows the primary's
	// plan as the whole rollout's from applying one. The server refuses a
	// rollout-wide apply of an environment with more than one member from a
	// caller that does not set it.
	RendersRollout bool `json:"renders_rollout,omitempty"`
	// ShowsRestores is a client capability flag: it says this client showed
	// the tables a rollback plan restores from quarantine
	// (PlanResponse.RollbackRestores) before applying it. Like RendersRollout
	// it is not operator consent. The server refuses an apply of a plan that
	// restores tables from a caller that does not set it, and a client sets
	// it only when the plan listed restores, so a server that predates them
	// never receives it.
	ShowsRestores bool `json:"shows_restores,omitempty"`
	// Override is the reason to ask for a freeze override when a freeze
	// refuses the apply. At most 500 characters after trimming.
	Override string `json:"override,omitempty"`
	// LockID names the database lock row the caller holds for this apply, as
	// a lock acquire reported it. The server refuses the apply with
	// ErrCodeLockChanged, and stores nothing, when that row is no longer the
	// lock held on the plan's database. Without it the apply records whatever
	// lock is held, or none. A supplied ID below 1 is refused rather than read
	// as absent.
	LockID *int64 `json:"lock_id,omitempty"`
}

// RollbackPlanShowsRestoresParam is the query parameter a client sets on POST
// /api/rollback/plan to say it shows the tables a rollback plan restores from
// quarantine (PlanResponse.RollbackRestores). A server plans those restores
// only for a client that sets it. It travels in the query rather than the
// body because the body is decoded strictly, so a server that predates it
// would refuse the plan instead of ignoring the flag.
const RollbackPlanShowsRestoresParam = "shows_restores"

// ControlRequest is the HTTP request body for control operations
// (stop, start, cutover, revert, skip-revert).
type ControlRequest struct {
	Environment string `json:"environment"`
	ApplyID     string `json:"apply_id"`
	Caller      string `json:"caller,omitempty"`
	// Override is the reason to ask for a freeze override when a freeze
	// refuses a start or cutover. A caller outside the HTTP routes sets it
	// and validates it: the routes read the same field from their own
	// request types and validate it themselves.
	Override string `json:"override,omitempty"`
	// CommandID names the operator command this request carries
	// (storage.NewControlCommandID), for a caller that can send the same
	// command more than once, such as a redelivered PR comment. A send of a
	// command the schema change already settled answers with that outcome
	// (ControlStatusAlreadyHandled) and is not run again. Only in-process
	// callers set it: the HTTP routes never read it.
	CommandID string `json:"-"`
	// SentAt is when the operator sent the command, for a caller that can
	// deliver it late, such as a PR comment that waits in the event inbox. A
	// start sent before the apply's latest stop is refused, so a late start
	// never undoes a stop sent after it. Only in-process callers set it: the
	// HTTP routes never read it, and a zero SentAt skips the check.
	SentAt time.Time `json:"-"`
}

// =============================================================================
// Response Types
// =============================================================================

// PlanResponse is the HTTP response for POST /api/plan.
type PlanResponse struct {
	PlanID       string `json:"plan_id"`
	Database     string `json:"database,omitempty"`
	DatabaseType string `json:"database_type,omitempty"`
	Environment  string `json:"environment,omitempty"`
	// Deployment and Target together identify the rollout member this plan was
	// created against: the primary (rollout index 0 at plan time), or for a
	// narrowed plan the member it names. The review-time
	// drift rollup carries both forward so it can verify the plan's baseline
	// still maps to the primary at rollup time, rather than trusting that
	// current config re-resolves the same primary. The deployment alone is not
	// sufficient: one deployment can address several targets, so a member is
	// identified by the pair.
	Deployment string `json:"deployment,omitempty"`
	Target     string `json:"target,omitempty"`
	// SelectedNamespaces is the namespace selection of the targets entry this
	// plan was created under (the primary's, or for a narrowed plan the named
	// member's), empty when the entry selects every declared namespace. The
	// rollup checks it against the primary's selection at rollup time alongside
	// Deployment and Target, so a reloaded placement cannot pair this plan with
	// members resolved under a different one.
	SelectedNamespaces []string `json:"selected_namespaces,omitempty"`
	// NarrowedTo is the MemberID (deployment/target) of the one rollout member
	// a narrowed plan was made for. Empty for a plan of the whole rollout. A
	// narrowed plan says nothing about the environment's other members, so it
	// is applied to that member alone and never passes a check.
	NarrowedTo string `json:"narrowed_to,omitempty"`
	// NarrowedToShards names, sorted, the shards a plan narrowed to some of
	// its shards was made for. Empty for a plan of every shard. A plan
	// narrowed this way says nothing about the other shards, so it is applied
	// to those shards alone and never passes a check.
	NarrowedToShards []string                 `json:"narrowed_to_shards,omitempty"`
	Engine           string                   `json:"engine"`
	Changes          []*SchemaChangeResponse  `json:"changes"`
	LintResults      []*LintViolationResponse `json:"lint_violations"`
	Errors           []string                 `json:"errors"`
	// Shards carries the per-shard plan for a sharded engine: each changing shard
	// and the changes it needs. The namespace-level Changes above collapse a
	// keyspace to one entry, so a keyspace whose shards diverge is represented
	// faithfully only here. Empty for non-sharded plans.
	Shards []*ShardPlanResponse `json:"shards,omitempty"`
	// ExistingCopies carries the unfinished copies already on the target that
	// applying this plan will adopt or discard, one entry per namespace holding
	// any. Empty when the target is clean, which is the ordinary case.
	ExistingCopies []*ExistingCopyResponse `json:"existing_copies,omitempty"`
	// ExemptTables lists live tables that no schema file declares and the
	// planner left in place instead of dropping, one entry per namespace
	// holding any. Like
	// ExistingCopies it describes the target at planning time and is carried
	// on the response to the plan request only; a stored plan does not retain
	// it. Empty when nothing was exempted, which is the ordinary case.
	ExemptTables []*ExemptTablesResponse `json:"exempt_tables,omitempty"`
	// UnmatchedDropTables lists the drop_tables entries that name no live
	// table on the target, in the order the config lists them, so the plan
	// says the entry drops nothing instead of reading as if the table were
	// seen and kept. Like ExemptTables it describes the target at planning
	// time and a stored plan does not retain it. Empty when every entry
	// matched or the config lists none.
	UnmatchedDropTables []string `json:"unmatched_drop_tables,omitempty"`
	// IgnoredManagedNamespaces lists the namespaces SchemaBot managed on the
	// target, still holding a table the unmanaged namespace disclosure would
	// name, that the request's ignore_namespaces kept out of the plan, in
	// name order. Each would otherwise be disclosed as no longer managed, so
	// the entry naming it excludes something even when no schema directory
	// matches it. Like UnmatchedDropTables it describes the target at
	// planning time and a stored plan does not retain it. A data plane that
	// predates the field leaves it empty.
	IgnoredManagedNamespaces []string `json:"ignored_managed_namespaces,omitempty"`
	// Rollout describes the plan of every member of the rollout when the
	// environment fans out to more than one: the members grouped by the plan
	// each runs, and the members that need attention before an apply can run
	// on them. Nil when the environment has a single member. The top-level
	// Changes and Shards are the primary member's plan.
	Rollout *PlanRolloutResponse `json:"rollout,omitempty"`
	// Freezes are the freezes that cover a change to this database in this
	// environment when it was planned: those in effect, which would refuse
	// its apply now, then those scheduled, which will once they start. They
	// only inform: the apply checks the freezes again, and that check
	// decides. Like ExemptTables they are carried on the response to the plan
	// request only. Empty when no freeze covers the change, or when SchemaBot
	// could not read the freezes.
	Freezes []Freeze `json:"freezes,omitempty"`
	// RunningApply names the apply that already holds the database this plan
	// was made for, so a reader knows an apply of the plan is refused until
	// that apply finishes. Like Freezes it describes the target at planning
	// time and is carried on the response to the plan request only. Nil when
	// no apply holds the database, or when SchemaBot could not read the
	// applies.
	RunningApply *RunningApplyResponse `json:"running_apply,omitempty"`
	// RollbackKeeps lists, on a rollback plan only, the changes the apply
	// being rolled back made that the rollback leaves in place, in the order
	// the apply ran them. A rollback restores the namespace's tables, so a
	// type the apply created and a label it added stay. Empty on every other
	// plan, and on a rollback whose source apply changed no type.
	RollbackKeeps []*RollbackKeptChange `json:"rollback_keeps,omitempty"`
	// RollbackKeepsPlanID is the stored plan the rolled-back apply ran, which
	// holds every statement RollbackKeeps lists. Empty when RollbackKeeps is.
	RollbackKeepsPlanID string `json:"rollback_keeps_plan_id,omitempty"`
	// RollbackLeavesAlone lists, on a rollback plan only, the tables that
	// differ from the schema the rolled-back apply started from although the
	// apply did not change them, such as a table altered outside SchemaBot
	// since. A rollback runs only the inverse of its apply, so it leaves these
	// tables as they are and plans nothing for them. Empty on every other plan.
	RollbackLeavesAlone []*RollbackLeftTable `json:"rollback_leaves_alone,omitempty"`
	// RollbackRestores lists, on a rollback plan only, the tables the apply
	// being rolled back dropped that the rollback restores from quarantine,
	// rows included. The plan has no statement for them: an apply of the plan
	// renames each copy back before it runs anything else. Empty on every
	// other plan.
	RollbackRestores []*RollbackRestore `json:"rollback_restores,omitempty"`
	// RollbackEmptyTables lists, on a rollback plan only, the tables the apply
	// being rolled back dropped that the rollback creates again without their
	// rows, because no copy of them can be restored, each with the reason.
	// The plan's CREATE TABLE statements bring them back. Empty on every other
	// plan.
	RollbackEmptyTables []*RollbackEmptyTable `json:"rollback_empty_tables,omitempty"`
}

// RollbackEmptyTable is a dropped table a rollback creates again without its
// rows (PlanResponse.RollbackEmptyTables).
type RollbackEmptyTable struct {
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
	// Reason says why no copy can be restored: one of the RollbackEmpty
	// reasons.
	Reason string `json:"reason"`
}

// Reasons a rollback creates a dropped table again without its rows
// (RollbackEmptyTable.Reason).
const (
	// RollbackEmptyNoCopy means no copy of the table is recorded for the
	// apply, such as when it dropped the table while the quarantine was off.
	// A copy a release that does not record copies made may still sit in the
	// quarantine, unrecorded.
	RollbackEmptyNoCopy = "no_copy"
	// RollbackEmptyCopyDropped means the copy was dropped from the quarantine,
	// past its retention or otherwise.
	RollbackEmptyCopyDropped = "copy_dropped"
	// RollbackEmptyCopyMissing means the copy is no longer in the quarantine,
	// and neither a restore nor a drop of it is recorded.
	RollbackEmptyCopyMissing = "copy_missing"
	// RollbackEmptyCopyRestored means the copy was already restored.
	RollbackEmptyCopyRestored = "copy_restored"
	// RollbackEmptyCopyNeverMoved means the drop never moved the table into
	// quarantine, so no copy of it exists and none will.
	RollbackEmptyCopyNeverMoved = "copy_never_moved"
	// RollbackEmptyCopyUnconfirmed means the copy is not yet confirmed in
	// quarantine. Planning the rollback again once it is restores the rows. It
	// is given only when no other reason keeps the table out.
	RollbackEmptyCopyUnconfirmed = "copy_unconfirmed"
	// RollbackEmptyNameShared means the rollback also changes a table of the
	// same name in another namespace, and restoring this one would hold that
	// change back.
	RollbackEmptyNameShared = "name_shared"
)

// RollbackRestore is a table a rollback restores from quarantine
// (PlanResponse.RollbackRestores, ApplyResponse.Restored).
type RollbackRestore struct {
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
	DropID    string `json:"drop_id"`
	// EstimatedRows and EstimatedBytes are the table's size when the rolled
	// back apply planned its drop, when the engine reported one.
	EstimatedRows  *int64 `json:"estimated_rows,omitempty"`
	EstimatedBytes *int64 `json:"estimated_bytes,omitempty"`
	// ExpiresAt is the earliest time a copy is due to be dropped for good,
	// unset while a target has not reported its retention.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// RollbackLeftTable is a table a rollback leaves as it is
// (PlanResponse.RollbackLeavesAlone).
type RollbackLeftTable struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// PlanRolloutResponse is the plan of every member of a rollout.
type PlanRolloutResponse struct {
	// Members is how many members the rollout has.
	Members int `json:"members"`
	// Independent is true when each member was planned against its own live
	// schema, so members are expected to differ. False means every member is
	// expected to run the primary's plan.
	Independent bool `json:"independent,omitempty"`
	// MultiTarget is true when some deployment of the rollout addresses more
	// than one target. An apply of such a rollout refuses --defer-cutover.
	MultiTarget bool `json:"multi_target,omitempty"`
	// ShapeRefusal is why apply creation refuses an apply of the whole rollout
	// whatever options it carries, naming the apply to run instead. It is
	// empty when the rollout's shape admits one.
	ShapeRefusal string `json:"shape_refusal,omitempty"`
	// Groups holds one entry per distinct plan, naming the members that run
	// it, with the primary's group first.
	Groups []*PlanMemberGroupResponse `json:"groups,omitempty"`
	// Attention lists the members an apply cannot run on as planned: a member
	// that could not be planned, every member but the primary when the
	// primary's plan reported errors and so no other member was planned, or
	// one that diverged from the plan it is expected to mirror.
	Attention []*PlanMemberAttentionResponse `json:"attention,omitempty"`
	// Refused lists the members whose own plans apply creation refuses when
	// this plan is applied rollout-wide through the API, which refuses the
	// whole apply. Set only when no member needs attention.
	Refused []*PlanMemberRefusalResponse `json:"refused,omitempty"`
	// TableSizes is each member's size estimate for each existing table its
	// own plan copies, rebuilds, or scans, in rollout order, primary first.
	// A group's changes are its first member's plan, so sizes are listed per
	// member rather than read from a group: each member applies to its own
	// data. Members listed for attention are not included.
	TableSizes []*PlanMemberTableSizeResponse `json:"table_sizes,omitempty"`
	// UnmatchedDropTables lists the drop_tables entries that name no live
	// table on any member, in the order the config lists them. The top-level
	// UnmatchedDropTables describes the primary member alone, and an entry it
	// lists can still drop a table on another member. Empty when a member
	// could not be planned, since what its target holds is unknown.
	UnmatchedDropTables []string `json:"unmatched_drop_tables,omitempty"`
	// IgnoredManagedNamespaces lists, in name order, the namespaces
	// ignore_namespaces kept out of the plan that SchemaBot managed on any
	// member, primary included, and that still hold a table there. The
	// top-level IgnoredManagedNamespaces describes the primary member alone.
	IgnoredManagedNamespaces []string `json:"ignored_managed_namespaces,omitempty"`
	// LintResults are the advisory lint findings of every planned member, each
	// once, sorted by table, when each member was planned against its own live
	// schema. A finding names the members that raised it in Targets when only
	// some of the members with changes did. Empty for a mirrored rollout,
	// whose lint is the response's own.
	LintResults []*LintViolationResponse `json:"lint_results,omitempty"`
	// LintInSeveralNamespaces is set when one member raised LintResults
	// findings in more than one namespace, so each finding's line names the
	// namespaces it holds in. LintResults cannot say this on its own, since a
	// finding names its namespaces and its members without pairing them.
	LintInSeveralNamespaces bool `json:"lint_in_several_namespaces,omitempty"`
}

// PlanMemberTableSizeResponse is one rollout member's plan-time size estimate
// for one table its plan changes.
type PlanMemberTableSizeResponse struct {
	// Member is the member's operator-facing display name, as Groups and
	// Attention name it: the deployment alone for a single-target deployment,
	// deployment/target when a deployment addresses several targets.
	Member    string `json:"member"`
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
	// EstimatedBytes is the table's approximate on-disk footprint (data plus
	// indexes) on this member, summed across shards for a sharded member.
	// Nil when the engine reported no estimate.
	EstimatedBytes *int64 `json:"estimated_bytes,omitempty"`
}

// PlanMemberRefusalResponse is a rollout member whose own plan a rollout-wide
// apply through the API refuses, and how to run it instead.
type PlanMemberRefusalResponse struct {
	// Member is the member's operator-facing name, as in Groups.
	Member string `json:"member"`
	// Target is the selector that names the member in a plan or apply
	// request's target, and in the CLI's --target. It can differ from Member:
	// a deployment with one target is named by its deployment, and selected by
	// its target.
	Target string `json:"target"`
	// Reason is PlanMemberNeedsTarget or PlanMemberBlocked.
	Reason string `json:"reason"`
	// Detail is a short description of the refused change, naming only
	// tables and namespaces.
	Detail string `json:"detail"`
	// AllowUnsafe is true when the member's own plan carries an unsafe
	// change, so an apply narrowed to it needs the unsafe opt-in.
	AllowUnsafe bool `json:"allow_unsafe,omitempty"`
}

// Rollout member refusal reasons.
const (
	// PlanMemberNeedsTarget is a member whose own plan runs when the apply is
	// narrowed to it, where its own plan is the one the operator reviews and
	// consents to.
	PlanMemberNeedsTarget = "needs_target"
	// PlanMemberBlocked is a member whose own plan carries work no apply
	// runs, the one narrowed to it included: a change its engine refuses, or
	// work the apply has no operation to run from.
	PlanMemberBlocked = "blocked"
)

// PlanMemberGroupResponse is the rollout members that run one plan.
type PlanMemberGroupResponse struct {
	// Members are the members' operator-facing names, in rollout order.
	Members []string `json:"members"`
	// Primary is true for the group holding the rollout's primary member,
	// whose plan is the response's own.
	Primary bool                    `json:"primary,omitempty"`
	Changes []*SchemaChangeResponse `json:"changes"`
	Shards  []*ShardPlanResponse    `json:"shards,omitempty"`
	// MemberNamespaces names, parallel to Members, the schema each member
	// holds the database under, set when the members run the same DDL under
	// schemas that are not all the same. Changes and Shards then name the
	// first member's schema, so a reader names each member's own instead of
	// that one.
	MemberNamespaces []string `json:"member_namespaces,omitempty"`
}

// PlanMemberAttentionResponse is a rollout member an apply cannot run on as
// planned, and why.
type PlanMemberAttentionResponse struct {
	Member string `json:"member"`
	// Reason is PlanMemberDiverged or PlanMemberUnplanned.
	Reason string `json:"reason"`
	// Detail is a short, sanitized description of the reason.
	Detail string `json:"detail,omitempty"`
}

// Rollout member attention reasons.
const (
	PlanMemberDiverged  = "diverged"
	PlanMemberUnplanned = "unplanned"
)

// UnmarshalJSON refuses a rollout block that lists a null group, attention
// entry, refusal or table size. Each list is read as the members an apply
// runs on, needs attention for, or refuses, or as what each member's tables
// weigh, so a null entry is a malformed response rather than an empty one,
// and decoding it fails instead of handing a reader an entry it would have
// to guess the meaning of.
func (r *PlanRolloutResponse) UnmarshalJSON(data []byte) error {
	type plain PlanRolloutResponse
	var decoded plain
	if err := json.Unmarshal(data, &decoded); err != nil {
		return fmt.Errorf("decode rollout block: %w", err)
	}
	if i := slices.Index(decoded.Groups, nil); i >= 0 {
		return fmt.Errorf("decode rollout block: group %d is null", i)
	}
	if i := slices.Index(decoded.Attention, nil); i >= 0 {
		return fmt.Errorf("decode rollout block: attention entry %d is null", i)
	}
	if i := slices.Index(decoded.Refused, nil); i >= 0 {
		return fmt.Errorf("decode rollout block: refusal %d is null", i)
	}
	if i := slices.Index(decoded.TableSizes, nil); i >= 0 {
		return fmt.Errorf("decode rollout block: table size %d is null", i)
	}
	*r = PlanRolloutResponse(decoded)
	return nil
}

// WholeRollout returns the plan of every rollout member the response
// describes, or nil when it describes one member: an environment with a single
// member, or a plan narrowed to one member. A narrowed plan says nothing about
// the other members, so it is never read as the rollout's plan even if it
// carries a rollout block.
func (r *PlanResponse) WholeRollout() *PlanRolloutResponse {
	if r == nil || r.NarrowedTo != "" {
		return nil
	}
	return r.Rollout
}

// MemberPlans returns the plan of each group of rollout members, in the
// order of Rollout.Groups, or the response itself when it covers one member.
// Each group's plan carries the response's identity and engine with the
// group's own changes; lint results and errors describe the schema files and
// stay on the response.
func (r *PlanResponse) MemberPlans() []*PlanResponse {
	if r == nil {
		return nil
	}
	rollout := r.WholeRollout()
	if rollout == nil || len(rollout.Groups) == 0 {
		return []*PlanResponse{r}
	}
	plans := make([]*PlanResponse, 0, len(rollout.Groups))
	for _, g := range rollout.Groups {
		plans = append(plans, &PlanResponse{
			PlanID:       r.PlanID,
			Database:     r.Database,
			DatabaseType: r.DatabaseType,
			Environment:  r.Environment,
			Engine:       r.Engine,
			Changes:      g.Changes,
			Shards:       g.Shards,
		})
	}
	return plans
}

// ExcludedManagedNamespaces returns, in name order, the namespaces
// ignore_namespaces kept out of the plan that SchemaBot managed on the primary
// target or on any other rollout member and that still hold a table. An entry
// naming one excludes something even when no schema directory matches it.
func (r *PlanResponse) ExcludedManagedNamespaces() []string {
	if r == nil {
		return nil
	}
	namespaces := slices.Clone(r.IgnoredManagedNamespaces)
	if rollout := r.WholeRollout(); rollout != nil {
		namespaces = append(namespaces, rollout.IgnoredManagedNamespaces...)
	}
	slices.Sort(namespaces)
	return slices.Compact(namespaces)
}

// RolloutHasChanges reports whether an apply of the rollout would run work on
// any member, not only the primary.
func (r *PlanResponse) RolloutHasChanges() bool {
	return slices.ContainsFunc(r.MemberPlans(), (*PlanResponse).HasChanges)
}

// RolloutUnsafeChanges returns the unsafe changes of every plan in the
// rollout, each once however many groups of members run it. A change is the
// same when it is the same namespace's table, statement and reason, so one
// table dropped in two namespaces is two changes.
func (r *PlanResponse) RolloutUnsafeChanges() []UnsafeChange {
	var result []UnsafeChange
	seen := make(map[string]bool)
	// A change listed once across groups holds in namespaces of several
	// groups' plans, so it is counted against every namespace the rollout
	// changes a table in, not against one group's.
	namespaces := make(map[string]bool)
	rollout := r.WholeRollout()
	for i, plan := range r.MemberPlans() {
		var group *PlanMemberGroupResponse
		if rollout != nil && i < len(rollout.Groups) {
			group = rollout.Groups[i]
		}
		groupNamespaces := make(map[string]bool)
		plan.addNamespacesWithTableChanges(groupNamespaces)
		for namespace := range groupNamespaces {
			for _, own := range group.membersOwnNamespaces(namespace) {
				namespaces[own] = true
			}
		}
		plan.eachUnsafeChange((*TableChangeResponse).UnsafeChange, func(namespace string, c UnsafeChange) {
			if c.ChangeType == VSchemaChangeType {
				// A VSchema change's Table already names its keyspace, so it
				// carries no namespace of its own and no schema count.
				key := strings.Join([]string{c.Table, c.DDL, c.Reason}, "\x00")
				if !seen[key] {
					seen[key] = true
					result = append(result, c)
				}
				return
			}
			for _, own := range group.membersOwnNamespaces(namespace) {
				key := strings.Join([]string{own, c.Table, c.DDL, c.Reason}, "\x00")
				if seen[key] {
					continue
				}
				seen[key] = true
				c.Namespace = own
				result = append(result, c)
			}
		})
	}
	for i := range result {
		if result[i].ChangeType != VSchemaChangeType {
			result[i].PlanNamespaces = len(namespaces)
		}
	}
	return result
}

// membersOwnNamespaces is the namespaces a group's change in namespace holds
// in on its members. A group whose members hold its plan under schemas of
// their own names its changes in its first member's schema, so a change there
// holds in each member's own schema. Any other namespace, or a group without
// per-member schemas, is the namespace itself.
func (g *PlanMemberGroupResponse) membersOwnNamespaces(namespace string) []string {
	if g == nil || len(g.MemberNamespaces) != len(g.Members) || len(g.MemberNamespaces) == 0 || namespace != g.MemberNamespaces[0] {
		return []string{namespace}
	}
	return slices.Compact(slices.Sorted(slices.Values(g.MemberNamespaces)))
}

// RollbackKeptChange is one change of a rolled-back apply that the rollback
// leaves in place.
type RollbackKeptChange struct {
	Namespace string `json:"namespace"`
	// Name is the object the change made or altered, such as an enum type.
	Name string `json:"name"`
	// DDL is the statement the apply ran.
	DDL string `json:"ddl"`
	// Label is the enum label the change added, as the string constant SQL
	// writes it ('paid', or E'...' for a label holding a character that does
	// not print). Empty for a change that created a type.
	Label string `json:"label,omitempty"`
}

// ExemptTablesResponse describes live tables in one namespace that no schema
// file declares and the planner left in place, and why.
type ExemptTablesResponse struct {
	Namespace string   `json:"namespace"`
	Tables    []string `json:"tables"`
	Reason    string   `json:"reason"`
}

// ExemptReasonIgnoreTables is the exemption reason a plan carries for a live
// table the repository's ignore_tables config withheld from the planner. It
// mirrors the engine's own vocabulary on the wire; this package holds its own
// copy because it is dependency-free by design. A test pins the two together.
const ExemptReasonIgnoreTables = "ignore_tables"

// WithheldTables returns the live tables this plan reports it withheld on the
// repository's instruction, across every namespace and sorted. The planner
// exempts tables for reasons of its own as well — an engine's archive naming
// convention — and only the config's own exclusions answer whether a
// configured ignore_tables entry matched anything.
func (r *PlanResponse) WithheldTables() []string {
	if r == nil {
		return nil
	}
	var tables []string
	for _, group := range r.ExemptTables {
		if group == nil || group.Reason != ExemptReasonIgnoreTables {
			continue
		}
		tables = append(tables, group.Tables...)
	}
	sort.Strings(tables)
	return slices.Compact(tables)
}

// Dispositions an ExistingCopyResponse can carry. These mirror the engine's
// own vocabulary on the wire; this package holds its own copy because it is
// dependency-free by design. A test pins the two together.
const (
	ExistingCopyAdopt   = "adopt"
	ExistingCopyDiscard = "discard"
)

// ExistingCopyResponse is an unfinished copy sitting on the target and what
// applying the plan will do to it: adopt it and resume, or discard it and copy
// again from the start.
type ExistingCopyResponse struct {
	Namespace   string   `json:"namespace,omitempty"`
	Disposition string   `json:"disposition"`
	Reason      string   `json:"reason,omitempty"`
	Tables      []string `json:"tables,omitempty"`
	AgeSeconds  int64    `json:"age_seconds,omitempty"`
	Statement   string   `json:"statement,omitempty"`
	// Running reports that the copy is still being made right now rather than
	// left behind by an apply that is over. It changes both what applying does
	// — joins the copy instead of resuming it — and what AgeSeconds means, which
	// for a running copy is the interval between checkpoints rather than how
	// stale the work is.
	//
	// It reports stored state rather than a live probe, so a task row left in
	// flight by a crashed server reads as running until recovery clears it.
	// Treat it as how to describe the copy, never as proof that work is live:
	// what applying does to the copy is carried by Disposition.
	Running bool `json:"running,omitempty"`
}

// KeepNarrowedShards holds a plan narrowed to some of its shards to the work
// its apply runs, so every surface that renders or gates on the plan sees only
// that work: Shards keeps the named shards alone, and a sharded namespace's
// Changes keep only the tables a named shard changes, each carrying every
// statement that shard runs on it. A narrowed apply holds back each
// namespace's finalizer, its VSchema change included, for the apply that
// finishes every shard, so the narrowed plan carries no finalizer or VSchema
// work either. A plan of every shard is left as it is. The stored plan keeps
// every shard, so the checks that judge a narrowing still see the shards it
// leaves for later.
func (r *PlanResponse) KeepNarrowedShards() {
	if r == nil || len(r.NarrowedToShards) == 0 {
		return
	}
	named := make(map[string]bool, len(r.NarrowedToShards))
	for _, shard := range r.NarrowedToShards {
		named[shard] = true
	}
	sharded := make(map[string]bool)
	runs := make(map[string]map[string][]*TableChangeResponse)
	var kept []*ShardPlanResponse
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		sharded[sp.Namespace] = true
		if !named[sp.Shard] {
			continue
		}
		kept = append(kept, sp)
		if runs[sp.Namespace] == nil {
			runs[sp.Namespace] = make(map[string][]*TableChangeResponse)
		}
		for table, statements := range tableStatements(sp.Changes) {
			if _, seen := runs[sp.Namespace][table]; !seen {
				runs[sp.Namespace][table] = statements
			}
		}
	}
	r.Shards = kept
	changes := r.Changes[:0]
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		dropHeldBackNamespaceWork(sc)
		if sharded[sc.Namespace] {
			sc.TableChanges = narrowedTableChanges(sc.TableChanges, runs[sc.Namespace])
		}
		if len(sc.TableChanges) == 0 && len(sc.Metadata) == 0 && len(sc.RollbackBlockers) == 0 {
			continue
		}
		changes = append(changes, sc)
	}
	r.Changes = changes
}

// tableStatements groups a shard's changes by table, each table's statements
// in the order the shard runs them.
func tableStatements(changes []*TableChangeResponse) map[string][]*TableChangeResponse {
	byTable := make(map[string][]*TableChangeResponse)
	for _, tc := range changes {
		if tc == nil {
			continue
		}
		byTable[tc.TableName] = append(byTable[tc.TableName], tc)
	}
	return byTable
}

// dropHeldBackNamespaceWork removes the finalizer and VSchema work from a
// namespace of a narrowed plan, since its apply holds that work back.
func dropHeldBackNamespaceWork(sc *SchemaChangeResponse) {
	for _, key := range []string{NeedsFinalizerMetadataKey, VSchemaChangedMetadataKey, VSchemaDiffMetadataKey, VSchemaGeneratedOnlyMetadataKey} {
		delete(sc.Metadata, key)
	}
	if len(sc.Metadata) == 0 {
		sc.Metadata = nil
	}
}

// narrowedTableChanges is a sharded namespace's table list as a narrowed plan
// shows it: each table a named shard changes, in the namespace's order, with
// every statement that shard runs on it.
func narrowedTableChanges(entries []*TableChangeResponse, runs map[string][]*TableChangeResponse) []*TableChangeResponse {
	var tables []*TableChangeResponse
	listed := make(map[string]bool)
	for _, tc := range entries {
		if tc == nil || listed[tc.TableName] {
			continue
		}
		statements, ok := runs[tc.TableName]
		if !ok {
			continue
		}
		listed[tc.TableName] = true
		for _, run := range statements {
			tables = append(tables, narrowedTableChange(entries, tc, run))
		}
	}
	return tables
}

// narrowedTableChange is a namespace's entry for one statement a named shard
// runs: the namespace's own entry for that statement when it has one, and
// otherwise the shard's change, carrying the table's sizes from first, the
// namespace's first entry for the table.
func narrowedTableChange(entries []*TableChangeResponse, first, run *TableChangeResponse) *TableChangeResponse {
	for _, entry := range entries {
		if entry != nil && entry.TableName == run.TableName && entry.DDL == run.DDL {
			return entry
		}
	}
	change := *run
	change.Namespace = first.Namespace
	change.EstimatedRows = first.EstimatedRows
	change.ShardCount = first.ShardCount
	change.LargestShardRows = first.LargestShardRows
	change.EstimatedBytes = first.EstimatedBytes
	return &change
}

// ShardPlanResponse is one changing shard's plan: the keyspace it belongs to and
// the table changes that shard needs.
type ShardPlanResponse struct {
	Namespace string                 `json:"namespace,omitempty"`
	Shard     string                 `json:"shard"`
	Changes   []*TableChangeResponse `json:"changes,omitempty"`
}

// PlanSummaryResponse is one stored plan in the GET /api/plans listing: its
// provenance plus change counts derived from the stored plan data, without
// the plan content itself.
type PlanSummaryResponse struct {
	PlanID       string `json:"plan_id"`
	Database     string `json:"database"`
	DatabaseType string `json:"database_type"`
	Deployment   string `json:"deployment,omitempty"`
	Environment  string `json:"environment"`
	// Repository and PullRequest identify the PR the plan was generated for.
	// Both empty means an ad-hoc plan, such as a CLI plan invocation without
	// a PR.
	Repository  string    `json:"repository,omitempty"`
	PullRequest int       `json:"pull_request,omitempty"`
	HeadSHA     string    `json:"head_sha,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	// ChangeCounts maps a change operation ("create", "alter", "drop", ...) to
	// how many table changes of that operation the plan carries across every
	// namespace. Empty for a no-change plan.
	ChangeCounts map[string]int `json:"change_counts,omitempty"`
	// UnsafeCount is how many of those table changes the planner marked
	// unsafe.
	UnsafeCount int `json:"unsafe_count,omitempty"`
	// BlockedCount is how many of those table changes the engine will
	// deterministically refuse (execution mode "blocked").
	BlockedCount int `json:"blocked_count,omitempty"`
	// VSchemaChangeCount is how many namespaces show a VSchema change. A
	// VSchema change the engine generates entirely from the plan's DDL is
	// shown as that DDL, so it is not counted here.
	VSchemaChangeCount int `json:"vschema_change_count,omitempty"`
	// FinalizeCount is how many namespaces have nothing to run but the
	// finalize the engine asked for. A finalize beside a namespace's DDL or
	// VSchema change is part of that work and is not counted. A finalize is
	// work an apply runs, so a plan whose only work is a finalize is not a
	// no-change plan.
	FinalizeCount int `json:"finalize_count,omitempty"`
	// RestoreCount is how many tables a rollback plan restores from
	// quarantine (PlanResponse.RollbackRestores). A restore is work an apply
	// runs, so a plan whose only work is restoring is not a no-change plan.
	RestoreCount int `json:"restore_count,omitempty"`
}

// PlansResponse is the HTTP response for GET /api/plans.
type PlansResponse struct {
	Limit    int `json:"limit"`
	MaxLimit int `json:"max_limit"`
	// HasMore reports that more plans match than this page holds. Request the
	// next page with the same filters and starting_after set to the last
	// plan's ID.
	HasMore bool `json:"has_more"`
	// Last echoes the requested creation window, when one was given.
	Last string `json:"last,omitempty"`
	// StartingAfter echoes the starting_after plan the page continues from,
	// so a client can tell this page apart from a first page served by a
	// server that ignores the parameter.
	StartingAfter string                 `json:"starting_after,omitempty"`
	Plans         []*PlanSummaryResponse `json:"plans"`
}

// StoredPlanResponse is the HTTP response for GET /api/plans/{plan_identifier}:
// the summary plus the full stored plan content, reconstructed in the same
// shape POST /api/plan returns so plan rendering is shared. Lint results and
// errors are not persisted with a plan, so Plan carries changes only —
// their absence means "not stored", not "clean".
type StoredPlanResponse struct {
	PlanSummaryResponse
	SchemaPath string        `json:"schema_path,omitempty"`
	Target     string        `json:"target,omitempty"`
	Plan       *PlanResponse `json:"plan"`
}

// HasErrors returns true if any lint result has error severity.
func (r *PlanResponse) HasErrors() bool {
	for _, w := range r.LintResults {
		if w.Severity == "error" {
			return true
		}
	}
	return false
}

// UnsafeChange represents a table change that is potentially destructive.
type UnsafeChange struct {
	Table  string
	Reason string
	// Reasons is the change's findings, already separated. Renderers list and
	// count these when they are set.
	//
	// It exists because Reason carries the engine-reported form, which joins a
	// table's findings with "; ", so a renderer given only that has to split it
	// back apart to list them. A reason written for one change is one sentence,
	// and splitting it renders half of it as a finding of its own. Setting this
	// is how a producer that knows its own findings says what they are; leaving
	// it unset keeps the splitting, which is what an engine's plan needs.
	Reasons    []string `json:",omitempty"`
	DDL        string
	ChangeType string
	// Namespace is the namespace whose table the change alters, set when the
	// change was read from a plan. Empty for a VSchema change, whose Table
	// already names its namespace.
	Namespace string `json:",omitempty"`
	// PlanNamespaces is how many namespaces the plan the change was read from
	// changes a table in, so a renderer can say a change it lists once runs in
	// "all 8 schemas". Zero when the change was not read from a plan.
	PlanNamespaces int `json:",omitempty"`
	// PlanDatabaseType is the database type of the plan the change was read
	// from, which decides whether its namespaces are schemas or keyspaces.
	PlanDatabaseType string `json:",omitempty"`
}

// UnsafeChanges returns all changes marked as unsafe across all namespaces:
// unsafe table changes, VSchema removals, and in-place vindex mutations. DROP
// table changes are treated as unsafe even when an engine omits IsUnsafe, so
// destructive table deletion fails closed.
//
// Per-shard changes are walked too. The namespace-level Changes list each
// table once, taken from one shard, so a change only a divergent sibling shard
// needs lives in Shards alone; the server's unsafe gate judges those as well
// (`Plan.UnsafeDDLChanges`), and a consent gate on this type has to see the
// same set or it consents to a change it never showed. A shard change that
// repeats a namespace-level one, the uniform case, is reported once.
func (r *PlanResponse) UnsafeChanges() []UnsafeChange {
	if r == nil {
		return nil
	}
	var result []UnsafeChange
	r.eachUnsafeChange((*TableChangeResponse).UnsafeChange, func(_ string, c UnsafeChange) {
		result = append(result, c)
	})
	return result
}

// DisclosedUnsafeChanges returns the unsafe changes a plan lists for the
// operator's consent: UnsafeChanges without the changes the engine refuses.
// A refused change fails the apply whatever the operator consents to, so it
// is listed once, as refused, and never also as unsafe. Consent gates use
// UnsafeChanges, which keeps every unsafe change.
func (r *PlanResponse) DisclosedUnsafeChanges() []UnsafeChange {
	if r == nil {
		return nil
	}
	var result []UnsafeChange
	r.eachUnsafeChange((*TableChangeResponse).DisclosedUnsafeChange, func(_ string, c UnsafeChange) {
		result = append(result, c)
	})
	return result
}

// eachUnsafeChange calls fn with each unsafe change in the plan and the
// namespace it is in, in plan order: the namespace-level changes, then the
// per-shard changes that do not repeat one of them. view decides which table
// changes are unsafe and how each reads.
func (r *PlanResponse) eachUnsafeChange(view func(*TableChangeResponse) (UnsafeChange, bool), fn func(namespace string, c UnsafeChange)) {
	if r == nil {
		return
	}
	type statement struct{ namespace, table, ddl string }
	seen := make(map[statement]struct{})
	planNamespaces := r.NamespacesWithTableChanges()
	add := func(namespace string, t *TableChangeResponse) {
		unsafeChange, ok := view(t)
		if !ok {
			return
		}
		key := statement{namespace: namespace, table: unsafeChange.Table, ddl: unsafeChange.DDL}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		unsafeChange.Namespace = namespace
		unsafeChange.PlanNamespaces = planNamespaces
		unsafeChange.PlanDatabaseType = r.DatabaseType
		fn(namespace, unsafeChange)
	}
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		for _, t := range sc.TableChanges {
			add(sc.Namespace, t)
		}
		for _, c := range sc.VSchemaUnsafeChanges() {
			fn(sc.Namespace, c)
		}
	}
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			add(sp.Namespace, t)
		}
	}
}

// NamespacesWithTableChanges counts the namespaces the plan changes a table
// in, from either the namespace or the per-shard view.
func (r *PlanResponse) NamespacesWithTableChanges() int {
	namespaces := make(map[string]bool)
	r.addNamespacesWithTableChanges(namespaces)
	return len(namespaces)
}

// addNamespacesWithTableChanges adds to namespaces each namespace the plan
// changes a table in.
func (r *PlanResponse) addNamespacesWithTableChanges(namespaces map[string]bool) {
	for _, sc := range r.Changes {
		if sc != nil && len(sc.TableChanges) > 0 {
			namespaces[sc.Namespace] = true
		}
	}
	for _, sp := range r.Shards {
		if sp != nil && len(sp.Changes) > 0 {
			namespaces[sp.Namespace] = true
		}
	}
}

// HasBlockedChanges reports whether any planned change carries the blocked
// execution-mode verdict, across namespace-level and per-shard changes. A
// blocked change guarantees the apply fails, so gates use this to reject the
// apply before it starts.
func (r *PlanResponse) HasBlockedChanges() bool {
	return r.FirstBlockedChange() != nil
}

// BlockedChange is a planned change its engine refuses to run. Statements on
// one table refused for the same reason are named once, with how many there
// are, and a change refused on several shards is named once, with the shards
// it is refused on.
type BlockedChange struct {
	// Namespace is the change's namespace, or the plan's database for a change
	// that names none.
	Namespace string
	// Table is the table's name, qualified with its namespace when the plan's
	// blocked changes span more than one namespace, so two tables that share a
	// name read apart.
	Table string
	// TableName is the table's own name, never qualified, so a caller that
	// combines several plans keys a table the same way whichever form Table
	// takes in each.
	TableName string
	Reason    string
	// Steps is how many of the table's planned statements the reason refuses,
	// counted once per shard.
	Steps int
	// Shards lists the shards the change is refused on, in plan order. It is
	// empty for a change planned once for its namespace. TotalShards is the
	// number of shards the plan covers in the namespace, so a renderer can say
	// "all shards".
	Shards      []string
	TotalShards int
	// Statements are the statements the reason refuses, each once, set when
	// the table plans more than one statement, so the reader can tell which
	// of the table's statements are refused. A table whose only statement is
	// refused names none: the table says which statement it is.
	Statements []string
	// Unrefused is how many of the table's statements no engine refuses, set
	// on the last of the table's changes when the table's statements are
	// named.
	Unrefused int
	// WithoutStatement is how many of Steps carry no statement, such as a
	// schema file the engine could not plan as written. Each still counts as
	// one refused change, so a plan summary adds them to the refused
	// statements it counts. A change with no statement is planned once for
	// its namespace, so shard rows never carry one.
	WithoutStatement int
}

// BlockedChanges returns the plan's changes that carry the blocked verdict, in
// plan order. Every surface that says a plan cannot be applied lists these,
// so the CLI and the PR comment name the same changes for the same reasons.
// A namespace with shard rows is read per shard, so a change refused on one
// shard names it; a namespace without them is read from its namespace-level
// changes, as RenderedTables reads a mixed plan.
func (r *PlanResponse) BlockedChanges() []BlockedChange {
	if r == nil {
		return nil
	}
	shardsByNamespace := make(map[string][]*ShardPlanResponse)
	var shardNamespaces []string
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		if _, seen := shardsByNamespace[sp.Namespace]; !seen {
			shardNamespaces = append(shardNamespaces, sp.Namespace)
		}
		shardsByNamespace[sp.Namespace] = append(shardsByNamespace[sp.Namespace], sp)
	}

	var grouped blockedChangeGroups
	read := make(map[string]bool)
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		shards, sharded := shardsByNamespace[sc.Namespace]
		if sharded && !read[sc.Namespace] {
			read[sc.Namespace] = true
			grouped.addShards(cmp.Or(sc.Namespace, r.Database), shards)
		}
		// A refusal the shard rows do not carry is still the namespace's, and
		// the apply gate refuses it, so the list names it beside the shards'.
		// A namespace listed twice is read each time.
		for _, t := range sc.TableChanges {
			namespace := cmp.Or(sc.Namespace, t.Namespace, r.Database)
			if !t.EngineBlocked() {
				grouped.countUnrefused(namespace, t)
				continue
			}
			if sharded && grouped.carriedByShards(namespace, t) {
				continue
			}
			bc := grouped.add(namespace, t)
			bc.Steps++
			if !t.HasStatement() {
				bc.WithoutStatement++
			}
			grouped.statements[bc] = appendStatement(grouped.statements[bc], t.DDL)
		}
	}
	// Shard rows for a namespace the namespace-level changes do not list are
	// still the plan's work, so their refusals are listed too.
	for _, ns := range shardNamespaces {
		if !read[ns] {
			grouped.addShards(cmp.Or(ns, r.Database), shardsByNamespace[ns])
		}
	}
	return grouped.list()
}

// blockedChangeGroups collects blocked changes keyed by namespace, table and
// reason, in the order each key is first seen.
type blockedChangeGroups struct {
	order []*BlockedChange
	byKey map[[3]string]*BlockedChange
	// statements are the distinct statements each group refuses, and
	// unrefused the namespace-level statements no engine refuses on each
	// namespace and table, so a table that plans several statements can name
	// the refused ones.
	statements map[*BlockedChange][]string
	unrefused  map[[2]string][]string
}

// countUnrefused records a namespace-level statement no engine refuses on its
// table.
func (g *blockedChangeGroups) countUnrefused(namespace string, t *TableChangeResponse) {
	if g.unrefused == nil {
		g.unrefused = make(map[[2]string][]string)
	}
	key := [2]string{namespace, t.TableName}
	g.unrefused[key] = append(g.unrefused[key], t.DDL)
}

// add returns the group for the change's namespace, table and reason,
// creating it on first sight.
func (g *blockedChangeGroups) add(namespace string, t *TableChangeResponse) *BlockedChange {
	k := [3]string{namespace, t.TableName, t.ModeReason}
	if bc := g.byKey[k]; bc != nil {
		return bc
	}
	if g.byKey == nil {
		g.byKey = make(map[[3]string]*BlockedChange)
		g.statements = make(map[*BlockedChange][]string)
	}
	bc := &BlockedChange{Namespace: namespace, Table: t.TableName, Reason: withoutTableSubject(t.TableName, t.ModeReason)}
	g.byKey[k] = bc
	g.order = append(g.order, bc)
	return bc
}

// carriedByShards reports whether a shard row already lists the change's
// refusal, so the namespace-level copy of it is not counted twice.
func (g *blockedChangeGroups) carriedByShards(namespace string, t *TableChangeResponse) bool {
	bc := g.byKey[[3]string{namespace, t.TableName, t.ModeReason}]
	return bc != nil && len(bc.Shards) > 0
}

// withoutTableSubject drops the engine's "statement for table "t"" lead-in
// from each cause of a blocked reason. Every surface that lists blocked
// changes names the table beside its reason, so the lead-in would say it
// twice, and the list's heading already says the changes are refused, so a
// refusal reads from its verb: "adds NOT NULL column ...". A cause whose
// sentence continues from the lead-in, rather than after a colon, keeps "the
// statement" as its subject.
func withoutTableSubject(table, reason string) string {
	subject := fmt.Sprintf("statement for table %q", table)
	reason = strings.ReplaceAll(reason, subject+" is refused: it ", "")
	reason = strings.ReplaceAll(reason, subject+": ", "")
	return strings.ReplaceAll(reason, subject+" ", "the statement ")
}

// addShards groups one namespace's blocked per-shard changes by table and
// reason, so a change refused on several shards is listed once with them. Its
// step count is the most statements any one shard carries for it.
func (g *blockedChangeGroups) addShards(namespace string, shards []*ShardPlanResponse) {
	for _, sp := range shards {
		stepsOnShard := make(map[*BlockedChange]int)
		for _, t := range sp.Changes {
			if !t.EngineBlocked() {
				continue
			}
			bc := g.add(namespace, t)
			g.statements[bc] = appendStatement(g.statements[bc], t.DDL)
			bc.TotalShards = len(shards)
			if stepsOnShard[bc] == 0 {
				bc.Shards = append(bc.Shards, sp.Shard)
			}
			stepsOnShard[bc]++
			bc.Steps = max(bc.Steps, stepsOnShard[bc])
		}
	}
}

// list returns the groups in first-seen order, each table qualified with its
// namespace when the groups span more than one.
func (g *blockedChangeGroups) list() []BlockedChange {
	if len(g.order) == 0 {
		return nil
	}
	namespaces := make(map[string]bool)
	for _, bc := range g.order {
		namespaces[bc.Namespace] = true
	}
	refusedStatements := make(map[[2]string][]string)
	last := make(map[[2]string]*BlockedChange)
	for _, bc := range g.order {
		key := [2]string{bc.Namespace, bc.Table}
		for _, statement := range g.statements[bc] {
			refusedStatements[key] = appendStatement(refusedStatements[key], statement)
		}
		last[key] = bc
	}
	refused := make(map[[2]string]int)
	for key, statements := range refusedStatements {
		refused[key] = len(statements)
	}
	out := make([]BlockedChange, 0, len(g.order))
	for _, bc := range g.order {
		change := *bc
		key := [2]string{bc.Namespace, bc.Table}
		unrefused := g.unrefusedCount(key, refusedStatements[key])
		// A table that plans more than one statement names each one its
		// reasons refuse, and its last change says how many of the rest no
		// engine refuses.
		if refused[key]+unrefused > 1 {
			change.Statements = slices.Clone(g.statements[bc])
			if bc == last[key] {
				change.Unrefused = unrefused
			}
		}
		change.TableName = change.Table
		if len(namespaces) > 1 && change.Namespace != "" {
			change.Table = change.Namespace + "." + change.Table
		}
		out = append(out, change)
	}
	return out
}

// unrefusedCount is how many of a table's namespace-level statements no
// engine refuses, leaving out one a shard refuses: the namespace accepting it
// does not make it run.
func (g *blockedChangeGroups) unrefusedCount(key [2]string, refused []string) int {
	n := 0
	for _, ddl := range g.unrefused[key] {
		if ddl == "" || !slices.Contains(refused, ddl) {
			n++
		}
	}
	return n
}

// appendStatement adds a refused statement to a change's list, once: a
// statement refused on several shards is the same statement. A change with
// no statement of its own, such as a schema file the planner refused, adds
// nothing.
func appendStatement(statements []string, ddl string) []string {
	if ddl == "" || slices.Contains(statements, ddl) {
		return statements
	}
	return append(statements, ddl)
}

// FirstBlockedChange returns the first planned change carrying the blocked
// execution-mode verdict, namespace-level changes before per-shard ones, or
// nil when there is none. A refusal names this change and its engine's reason,
// which says what has to change before an apply can run it.
func (r *PlanResponse) FirstBlockedChange() *TableChangeResponse {
	if r == nil {
		return nil
	}
	for _, t := range r.FlatTables() {
		if t.EngineBlocked() {
			return t
		}
	}
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if t.EngineBlocked() {
				return t
			}
		}
	}
	return nil
}

// DiscardedCopies returns the unfinished copies on the target that applying
// this plan will throw away and re-copy from the start.
//
// A copy whose disposition this build does not recognize counts as discarded:
// the caller uses this to decide whether an operator must confirm before work
// already done is destroyed, and an unrecognized verdict is not a reason to
// skip that confirmation.
func (r *PlanResponse) DiscardedCopies() []*ExistingCopyResponse {
	if r == nil {
		return nil
	}
	var result []*ExistingCopyResponse
	for _, c := range r.ExistingCopies {
		if c == nil {
			continue
		}
		if c.Disposition == ExistingCopyAdopt {
			continue
		}
		result = append(result, c)
	}
	return result
}

// DirectChanges returns all table changes the planner routed to direct
// execution, across namespace-level and per-shard changes.
func (r *PlanResponse) DirectChanges() []*TableChangeResponse {
	if r == nil {
		return nil
	}
	var result []*TableChangeResponse
	for _, t := range r.FlatTables() {
		if t.DirectExecution() {
			result = append(result, t)
		}
	}
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if t.DirectExecution() {
				result = append(result, t)
			}
		}
	}
	return result
}

// AllChangesDirect reports whether every planned change is a direct-execution
// change (and at least one exists). Options that only affect engine-driven
// statements — like a deferred cutover — have nothing to act on in such a
// plan, so their commands are rejected rather than silently ignored. A
// namespace whose shards carry changes of their own runs as those shard
// changes, so its namespace-level table changes, a collapsed view of them, are
// not consulted.
func (r *PlanResponse) AllChangesDirect() bool {
	if r == nil {
		return false
	}
	carriedByShards := map[string]bool{}
	for _, sp := range r.Shards {
		if sp != nil && len(sp.Changes) > 0 {
			carriedByShards[sp.Namespace] = true
		}
	}
	total := 0
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		if sc.HasVSchemaChange() || sc.NeedsFinalizer() {
			return false
		}
		if carriedByShards[sc.Namespace] {
			continue
		}
		total += len(sc.TableChanges)
		for _, t := range sc.TableChanges {
			if !t.DirectExecution() {
				return false
			}
		}
	}
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		total += len(sp.Changes)
		for _, t := range sp.Changes {
			if !t.DirectExecution() {
				return false
			}
		}
	}
	return total > 0
}

// LintWarnings returns lint results with warning severity.
func (r *PlanResponse) LintWarnings() []LintViolationResponse {
	var result []LintViolationResponse
	for _, w := range r.LintResults {
		if w.Severity == "warning" {
			result = append(result, *w)
		}
	}
	return result
}

// LintInfos returns lint results with info severity.
func (r *PlanResponse) LintInfos() []LintViolationResponse {
	var result []LintViolationResponse
	for _, w := range r.LintResults {
		if w.Severity == "info" {
			result = append(result, *w)
		}
	}
	return result
}

// LintNonErrors returns lint results that don't block the apply (warning + info).
func (r *PlanResponse) LintNonErrors() []LintViolationResponse {
	return append(r.LintWarnings(), r.LintInfos()...)
}

// LintErrors returns lint results with error severity.
func (r *PlanResponse) LintErrors() []LintViolationResponse {
	var result []LintViolationResponse
	for _, w := range r.LintResults {
		if w.Severity == "error" {
			result = append(result, *w)
		}
	}
	return result
}

// FlatTables returns a flat list of all table changes across all namespaces.
func (r *PlanResponse) FlatTables() []*TableChangeResponse {
	var tables []*TableChangeResponse
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		tables = append(tables, sc.TableChanges...)
	}
	return tables
}

// RenderedTables returns the table changes an operator surface shows and
// counts. The namespace-level Changes keep one change per table so a keyspace
// reads as one entry, and that hides what a divergent shard adds: a shard that
// creates a table its siblings alter, or a second index on one table. So for a
// namespace with shard rows, those rows are the set, deduplicated by statement
// in first-seen order so a change uniform across shards appears once, as it
// renders once. A namespace without shard rows contributes its namespace-level
// changes as received. A shard-row change that omits its namespace is returned
// with the namespace filled in, so a shard's change is never attributed to the
// plan's default database. A change with no DDL, on a shard or in a namespace,
// is not rendered because both UX-6 selections must count only statements
// their surface can show.
// Results mix aliases and copies; callers must not mutate them.
//
// The PR plan comment walks the same set from its rendered data
// (keyspaceStatements in pkg/webhook/templates); the two selections must agree
// for the summaries to.
func (r *PlanResponse) RenderedTables() []*TableChangeResponse {
	if r == nil {
		return nil
	}
	shardsByNamespace := make(map[string][]*ShardPlanResponse)
	for _, sp := range r.Shards {
		if sp == nil {
			continue
		}
		shardsByNamespace[sp.Namespace] = append(shardsByNamespace[sp.Namespace], sp)
	}

	var tables []*TableChangeResponse
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		shards, sharded := shardsByNamespace[sc.Namespace]
		if !sharded {
			for _, t := range sc.TableChanges {
				if t.HasStatement() {
					tables = append(tables, t)
				}
			}
			continue
		}
		seen := make(map[string]struct{})
		for _, sp := range shards {
			for _, t := range sp.Changes {
				if t == nil || t.DDL == "" {
					continue
				}
				if _, dup := seen[t.DDL]; dup {
					continue
				}
				seen[t.DDL] = struct{}{}
				if t.Namespace != "" {
					tables = append(tables, t)
					continue
				}
				withNamespace := *t
				withNamespace.Namespace = sc.Namespace
				tables = append(tables, &withNamespace)
			}
		}
	}
	return tables
}

// FinalizesOnly reports whether a namespace's only work in the plan is the
// finalize its engine asked for: no VSchema change to show and no DDL, whether
// the namespace carries its DDL itself or on its shards. A namespace with DDL
// finalizes as part of that work, so surfaces name the finalize on its own line
// only when this holds.
func (r *PlanResponse) FinalizesOnly(sc *SchemaChangeResponse) bool {
	if sc == nil || !sc.NeedsFinalizer() || sc.ShowsVSchemaChange() || len(sc.TableChanges) > 0 {
		return false
	}
	return !slices.ContainsFunc(r.Shards, func(sp *ShardPlanResponse) bool {
		return sp != nil && sp.Namespace == sc.Namespace && len(sp.Changes) > 0
	})
}

// HasChanges reports whether the plan carries any work an apply would execute:
// table DDL in any namespace or on any shard, a VSchema update, a finalizer
// the engine asked for, or, on a rollback, a table to restore from quarantine.
// Gates that decide whether a plan is actionable must use
// this rather than counting table changes alone — a VSchema-only or
// finalizer-only plan has zero table changes but still requires an apply. A
// shard row's DDL is work even when the namespace view carries none, since the
// shard rows are the authoritative representation of a sharded namespace.
func (r *PlanResponse) HasChanges() bool {
	for _, sc := range r.Changes {
		if sc == nil {
			continue
		}
		if len(sc.TableChanges) > 0 || sc.HasVSchemaChange() || sc.NeedsFinalizer() {
			return true
		}
	}
	if len(r.RollbackRestores) > 0 {
		return true
	}
	return slices.ContainsFunc(r.Shards, func(sp *ShardPlanResponse) bool {
		return sp != nil && len(sp.Changes) > 0
	})
}

// SchemaChangeResponse groups changes for a single namespace.
type SchemaChangeResponse struct {
	Namespace    string                 `json:"namespace"`
	TableChanges []*TableChangeResponse `json:"table_changes,omitempty"`
	Metadata     map[string]string      `json:"metadata,omitempty"` // Engine-specific data (e.g., "vschema" → diff)
	// RollbackBlockers are the live tables that kept the plan from capturing
	// this namespace's original schema. An apply of the plan still runs, but
	// it cannot be rolled back.
	RollbackBlockers []SkippedTable `json:"rollback_blockers,omitempty"`
}

// RunningApplyResponse is the apply that holds a database while a plan is made
// for it: the one an apply of the plan is refused for.
type RunningApplyResponse struct {
	// ApplyID is the running apply's identifier, the one `status` takes.
	ApplyID string `json:"apply_id"`
	// State is the running apply's state, such as "running" or
	// "waiting_for_cutover".
	State string `json:"state"`
	// Repository and PullRequest are the pull request the apply came from,
	// as stored with it. Both are empty for an apply started from the CLI.
	Repository  string `json:"repository,omitempty"`
	PullRequest int    `json:"pull_request,omitempty"`
}

// TableChangeResponse represents a DDL change in the HTTP response.
type TableChangeResponse struct {
	TableName    string `json:"table_name"`
	Namespace    string `json:"namespace,omitempty"`
	DDL          string `json:"ddl"`
	ChangeType   string `json:"change_type"`
	IsUnsafe     bool   `json:"is_unsafe,omitempty"`
	UnsafeReason string `json:"unsafe_reason,omitempty"`
	// ExecutionMode is the planner's execution-mode verdict. Empty means the
	// engine's default path; "blocked" means the engine deterministically
	// refuses the statement and the apply will fail; "direct" means the
	// database's direct execution policy routes the refused statement to
	// native DDL on the target instead.
	ExecutionMode string `json:"execution_mode,omitempty"`
	// ModeReason is the engine's reason for any non-empty ExecutionMode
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
	// database's catalog, so its cost does not grow with the table.
	CatalogOnly bool `json:"catalog_only,omitempty"`

	// CollationChanges lists the existing columns whose collation this change
	// moves, with how each move changes the way values compare. Empty when
	// the change re-collates no column, or the engine does not report it.
	CollationChanges []CollationChange `json:"collation_changes,omitempty"`
	// Notes are facts about running this change that its DDL does not show,
	// for a reviewer to read beside it. Each note's first line is its
	// heading, and each later line, after a line feed, is a detail of it.
	// Display only.
	Notes []string `json:"notes,omitempty"`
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

// Execution-mode verdicts a planner records on a table change. These mirror
// the engine-side constants (pkg/engine); apitypes keeps its own copies so
// this package stays dependency-free.
const (
	executionModeBlocked = "blocked"
	executionModeDirect  = "direct"
)

// EngineBlocked reports whether the planner's execution-mode verdict says the
// engine deterministically refuses this change: an apply will fail on it.
func (t *TableChangeResponse) EngineBlocked() bool {
	return t != nil && strings.EqualFold(t.ExecutionMode, executionModeBlocked)
}

// HasStatement reports whether the change carries a statement to show and
// count. A blocked change for a schema file the engine could not plan as
// written carries none: it is listed under Cannot apply with its reason, not
// in the plan's SQL or its statement totals (UX-6).
func (t *TableChangeResponse) HasStatement() bool {
	return t != nil && strings.TrimSpace(t.DDL) != ""
}

// LabeledCatalogOnly reports whether the change is labelled catalog-only
// (LabelsCatalogOnly).
func (t *TableChangeResponse) LabeledCatalogOnly() bool {
	return t != nil && LabelsCatalogOnly(t.CatalogOnly, t.ExecutionMode)
}

// LabelsCatalogOnly reports whether a change is labelled catalog-only: the
// engine proved it touches only the catalog and it runs. A blocked change
// runs nowhere, so its cost is not the reviewer's question. The CLI and the
// PR comment both decide the label here, from the API response or from the
// data plane's plan.
func LabelsCatalogOnly(catalogOnly bool, executionMode string) bool {
	return catalogOnly && !strings.EqualFold(executionMode, executionModeBlocked)
}

// DirectExecution reports whether the planner's execution-mode verdict routes
// this change to direct execution: it runs synchronously as native MySQL DDL
// and blocks writes to the table while it runs.
func (t *TableChangeResponse) DirectExecution() bool {
	return t != nil && strings.EqualFold(t.ExecutionMode, executionModeDirect)
}

// DropsTable reports whether this change removes the table from the target.
func (t *TableChangeResponse) DropsTable() bool {
	return t != nil && strings.EqualFold(t.ChangeType, "drop")
}

// UnsafeChange returns the unsafe-change view for table changes that require
// explicit operator opt-in. Engines should mark unsafe table changes directly;
// the drop fallback keeps table deletion fail-closed if an engine omits that
// metadata.
func (t *TableChangeResponse) UnsafeChange() (UnsafeChange, bool) {
	if t == nil {
		return UnsafeChange{}, false
	}
	if !t.IsUnsafe && !t.DropsTable() {
		return UnsafeChange{}, false
	}
	reason := t.UnsafeReason
	if reason == "" && t.DropsTable() {
		reason = "DROP TABLE removes all data"
	}
	return UnsafeChange{
		Table:      t.TableName,
		Reason:     reason,
		DDL:        t.DDL,
		ChangeType: t.ChangeType,
	}, true
}

// DisclosedUnsafeChange returns the unsafe-change view of a table change a
// plan lists for the operator's consent. A change the engine refuses is left
// out: the apply fails on it whatever the operator consents to, so it is
// disclosed once, as refused.
func (t *TableChangeResponse) DisclosedUnsafeChange() (UnsafeChange, bool) {
	if t.EngineBlocked() {
		return UnsafeChange{}, false
	}
	return t.UnsafeChange()
}

// LintViolationResponse represents a lint violation in the HTTP response.
type LintViolationResponse struct {
	Message  string `json:"message"`
	Table    string `json:"table,omitempty"`
	Column   string `json:"column,omitempty"`
	Linter   string `json:"linter,omitempty"`
	Severity string `json:"severity,omitempty"` // "error", "warning", or "info"
	FixType  string `json:"fix_type,omitempty"`
	// Suggestion is what the linter advises changing, empty when it offers
	// none. The message says what is wrong; this says what to do about it.
	Suggestion string `json:"suggestion,omitempty"`
	// Context holds the linter's structured facts about the finding, keyed by
	// the linter's own names, such as the values a column takes across
	// tables. A list value is joined with commas.
	Context map[string]string `json:"context,omitempty"`
	// Namespace is the MySQL schema, Vitess keyspace, or Postgres schema the
	// finding was raised in, set when the plan covers more than one.
	Namespace string `json:"namespace,omitempty"`
	// Namespaces names every namespace that raised the finding, set only in a
	// rollout's lint results, which list a finding raised in several
	// namespaces once. Namespace is then the first of them.
	Namespaces []string `json:"namespaces,omitempty"`
	// Targets names the rollout members that raised the finding, set only in
	// a rollout's lint results when some members with changes did not.
	Targets []string `json:"targets,omitempty"`
}

// ApplyResponse is the HTTP response for POST /api/apply.
type ApplyResponse struct {
	Accepted     bool   `json:"accepted"`
	ApplyID      string `json:"apply_id,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	// FreezeOverride is the override request that let this apply through
	// the freezes holding its environment. Empty when no freeze held it.
	FreezeOverride string `json:"freeze_override,omitempty"`
	// Restored lists the tables a rollback restored from quarantine before its
	// apply was stored.
	Restored []*RollbackRestore `json:"restored,omitempty"`
	// RestoredOnly says restoring the tables was all the rollback had to do.
	// Its apply, ApplyID, is stored already completed, with nothing to watch.
	RestoredOnly bool `json:"restored_only,omitempty"`
}

// ControlResponse is the HTTP response for simple control operations
// (cutover, revert, skip-revert) that return accepted + optional error.
type ControlResponse struct {
	Accepted     bool   `json:"accepted"`
	ErrorMessage string `json:"error_message,omitempty"`
	Status       string `json:"status,omitempty"`
}

const (
	// ControlStatusAlreadyInProgress answers a cutover that arrived while the
	// apply was already cutting over.
	ControlStatusAlreadyInProgress = "already_in_progress"
	// ControlStatusAlreadyRequested answers a control command that joined an
	// earlier request for the same operation still pending, or that repeats a
	// revert-window control the engine already accepted, so nothing new was
	// recorded.
	ControlStatusAlreadyRequested = "already_requested"
	// ControlStatusStartWithdrawn answers a stop that arrived while the
	// schema change was stopped with a start queued that had not taken effect:
	// the stop withdrew the start, and the schema change stays stopped.
	ControlStatusStartWithdrawn = "start_withdrawn"
	// ControlStatusAlreadyHandled answers a re-send of an operator command
	// (ControlRequest.CommandID) the schema change already settled: nothing
	// new was recorded. Accepted is false exactly when the command failed, and
	// ErrorMessage then carries the failure. Only in-process callers that name
	// a command receive it.
	ControlStatusAlreadyHandled = "already_handled"
)

// StopResponse is the HTTP response for POST /api/stop.
type StopResponse struct {
	Accepted     bool   `json:"accepted"`
	ErrorMessage string `json:"error_message,omitempty"`
	// StoppedCount is the number of tables the stop acts on, and SkippedCount
	// the tables that had already finished. A table is one table on one
	// rollout member, however many tasks it carries.
	StoppedCount int64  `json:"stopped_count"`
	SkippedCount int64  `json:"skipped_count"`
	Status       string `json:"status,omitempty"`
}

// CancelResponse is the HTTP response for POST /api/cancel.
type CancelResponse struct {
	Accepted     bool   `json:"accepted"`
	ErrorMessage string `json:"error_message,omitempty"`
	// CancelledCount is the number of tables the cancel acts on, and
	// SkippedCount the tables that had already finished. A table is one table
	// on one rollout member, however many tasks it carries.
	CancelledCount int64  `json:"cancelled_count"`
	SkippedCount   int64  `json:"skipped_count"`
	Status         string `json:"status,omitempty"`
	// ControlRequestRevision is the revision of the cancel request this call
	// recorded or joined. The progress API's control_requests entry for
	// cancel carries the same revision until the request is re-armed by a
	// later cancel, so a caller waiting on this cancel's outcome matches on
	// it. Omitted when the cancel was not accepted.
	ControlRequestRevision *int64 `json:"control_request_revision,omitempty"`
}

// StartResponse is the HTTP response for POST /api/start.
type StartResponse struct {
	Accepted     bool   `json:"accepted"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	// SkippedCount is the number of tables that had already finished, and
	// StartedCount the tables the start resumes. A table is one table on one
	// rollout member, however many tasks it carries.
	SkippedCount int64  `json:"skipped_count"`
	Status       string `json:"status,omitempty"`
	StartedCount int64  `json:"started_count"`
}

// ReleaseResponse is the HTTP response for POST /api/release, which answers
// like the other control endpoints.
type ReleaseResponse = ControlResponse

// ProgressResponse is the HTTP response for GET /api/progress/apply/{apply_id}.
type ProgressResponse struct {
	State        string `json:"state"`
	Engine       string `json:"engine"`
	ApplyID      string `json:"apply_id,omitempty"`
	Database     string `json:"database,omitempty"`      // Included in apply-id lookups
	DatabaseType string `json:"database_type,omitempty"` // Included in apply-id lookups
	Environment  string `json:"environment,omitempty"`   // Included in apply-id lookups
	Caller       string `json:"caller,omitempty"`        // Included in apply-id lookups
	PullRequest  string `json:"pull_request,omitempty"`  // PR URL (blank for CLI context)
	StartedAt    string `json:"started_at,omitempty"`
	CompletedAt  string `json:"completed_at,omitempty"`
	// Operations carries per-deployment operation rows for multi-deployment applies.
	// Empty for single-deployment applies.
	Operations   []*ProgressOperationResponse `json:"operations,omitempty"`
	Tables       []*TableProgressResponse     `json:"tables,omitempty"`
	ErrorCode    string                       `json:"error_code,omitempty"`
	ErrorMessage string                       `json:"error_message,omitempty"`
	Summary      string                       `json:"summary,omitempty"`  // Combined status with ETA
	Options      map[string]string            `json:"options,omitempty"`  // Apply options (defer_cutover, skip_revert, etc.)
	Metadata     map[string]string            `json:"metadata,omitempty"` // Engine-specific data
	// Released is true when an operator has released a paused rollout open via a
	// release control request, so a deployment that failed under
	// on_failure=pause no longer holds later deployments — the rollout proceeds
	// like continue. Apply-level: it applies to every operation of the apply.
	Released bool `json:"released,omitempty"`
	// Sharded is true when the apply is one change fanned out across its
	// keyspaces' shards. Tables then carries one row per keyspace table with
	// its shards listed under it (a table on its keyspace's only shard keeps
	// its own row and names no shard), and Metadata carries each finalizer's
	// VSchema change. Operations still lists every shard and finalizer row,
	// but a client renders the apply as one change, the way its PR comments do.
	Sharded bool `json:"sharded,omitempty"`
	// MaxOperationsAtOnce is how many of the apply's operations the server's
	// drivers run at once (its max_drivers_per_apply), set when the apply runs
	// more than one operation. A client states it beside a running rollout's
	// counts, so the operations queued behind it read as waiting their turn.
	// Zero when the response does not say.
	MaxOperationsAtOnce int `json:"max_operations_at_once,omitempty"`
	// StoppedByFreeze names the freeze that stopped this apply, set only while
	// the apply is stopped and the stop that stopped it was a freeze's (one
	// with running "stop"), not an operator's.
	StoppedByFreeze *FreezeStopRef `json:"stopped_by_freeze,omitempty"`
	// ControlRequests is the latest request of each control operation made
	// against this apply, so a caller that issued one can tell whether it took
	// effect. Set only on apply-id lookups.
	ControlRequests []ControlRequestOutcome `json:"control_requests,omitempty"`
	// LeftConstraints names the constraints a cancelled or failed schema change added
	// and could not remove, which still check writes on the target. Empty
	// when nothing it added is left.
	LeftConstraints []LeftConstraint `json:"left_constraints,omitempty"`
}

// LeftConstraint is one constraint a cancelled or failed schema change left on a live
// table, and what SchemaBot is doing about it.
type LeftConstraint struct {
	// Deployment is the deployment whose target holds the constraint.
	Deployment string `json:"deployment"`
	// Table is the schema-qualified table the constraint is on.
	Table string `json:"table"`
	// Name is the constraint's name.
	Name string `json:"name"`
	// Effect is what the constraint does to writes, phrased to follow "it".
	Effect string `json:"effect"`
	// Removal is the statement that drops it.
	Removal string `json:"removal"`
	// Outcome is how the schema change that added it ended: "cancelled" or
	// "failed".
	Outcome string `json:"outcome"`
	// Retrying reports that SchemaBot still retries dropping it. It is false
	// once SchemaBot stopped retrying, which leaves the drop to the operator.
	Retrying bool `json:"retrying"`
	// NextAttemptAt is when the next retry runs (RFC 3339). Set only while
	// Retrying.
	NextAttemptAt string `json:"next_attempt_at,omitempty"`
	// StoppedBecause is why SchemaBot stopped retrying. Set only once it
	// stopped.
	StoppedBecause string `json:"stopped_because,omitempty"`
	// LaterApply is the first apply created after this one on the same
	// deployment, set only once SchemaBot stopped retrying. It was planned
	// with the constraint in place, so the constraint may be part of what it
	// expects.
	LaterApply string `json:"later_apply,omitempty"`
	// LaterApplyFinished reports that LaterApply reached a terminal state.
	LaterApplyFinished bool `json:"later_apply_finished,omitempty"`
	// LaterApplyUnchecked reports that SchemaBot stopped retrying and could
	// not read whether a later apply exists on the deployment.
	LaterApplyUnchecked bool `json:"later_apply_unchecked,omitempty"`
}

// ControlRequestOutcome is where one control request against an apply stands.
type ControlRequestOutcome struct {
	// Operation is the control operation: "stop", "start", "cutover",
	// "cancel", "revert", "skip_revert", or "release".
	Operation string `json:"operation"`
	// Status is "pending" until the schema change acts on the request, then
	// "completed" when it took effect or "failed" when it did not.
	Status string `json:"status"`
	// Revision tells a request apart from an earlier one for the same
	// operation: a new request after a settled one carries a higher revision.
	Revision int64 `json:"revision"`
	// ErrorMessage says why a failed request did not take effect.
	ErrorMessage string `json:"error_message,omitempty"`
	RequestedBy  string `json:"requested_by,omitempty"`
	// SettledAt is when the request completed or failed, RFC 3339.
	SettledAt string `json:"settled_at,omitempty"`
}

// ControlRequest returns the latest request of the named control operation,
// or nil when none was made.
func (r *ProgressResponse) ControlRequest(operation string) *ControlRequestOutcome {
	if r == nil {
		return nil
	}
	for i := range r.ControlRequests {
		if r.ControlRequests[i].Operation == operation {
			return &r.ControlRequests[i]
		}
	}
	return nil
}

// FreezeStopRef names the freeze that stopped an apply.
type FreezeStopRef struct {
	ID string `json:"id"`
	// Reason is the freeze's reason, empty when SchemaBot could not read the
	// freeze.
	Reason string `json:"reason,omitempty"`
	// Ended is true once the freeze has ended or been lifted, by the database
	// clock, so a plain start resumes the apply. It is false while the
	// freeze is in effect, and when SchemaBot could not read the freeze.
	Ended bool `json:"ended,omitempty"`
}

// ProgressOperationResponse represents progress for one deployment operation.
type ProgressOperationResponse struct {
	Deployment string `json:"deployment"`
	// OperationKey disambiguates multiple execution operations in the same
	// apply and deployment, correlating this row with the stored
	// apply_operation and its data-plane work. Empty is the legacy
	// single-operation key.
	OperationKey string `json:"operation_key,omitempty"`
	// ExternalID is the remote data plane's stable apply identifier.
	ExternalID string `json:"external_id,omitempty"`
	// ExternalOperationID is the remote data plane's numeric operation row ID.
	ExternalOperationID string `json:"external_operation_id,omitempty"`
	OperationKind       string `json:"operation_kind,omitempty"`
	Target              string `json:"target,omitempty"`
	State               string `json:"state"`
	// CutoverPolicy is the rollout boundary policy for this deployment operation.
	CutoverPolicy string `json:"cutover_policy,omitempty"`
	// OnFailure is the rollout failure policy for this deployment operation.
	OnFailure    string `json:"on_failure,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	// AlreadyConverged is true for an operation recorded completed when the
	// apply was created, because its target already held the change and
	// nothing ran there.
	AlreadyConverged bool `json:"already_converged,omitempty"`
	// EndedBy is set on a failed operation that did not fail on its own: it
	// waited at a deferred cutover that another operation's end meant could
	// never run, so SchemaBot stopped it, saved its copy, and failed it. It
	// names that other operation of the same apply.
	EndedBy *ProgressOperationRef `json:"ended_by,omitempty"`
	// RolloutStep is the table step this operation runs, numbered from 1, when
	// the rollout runs table by table: one operation per target and table.
	// Omitted for an operation that runs its member's whole change.
	RolloutStep int    `json:"rollout_step,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`
	// Metadata is the progress display metadata this operation's driver last
	// recorded, such as its statement position and the server's report of the
	// work in flight. The response's top-level metadata speaks for one
	// operation only, so a table in a rollout reads its work from here, on the
	// operation that runs it (TableProgressResponse.OperationKey).
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ProgressOperationRef names one operation of an apply by its deployment and
// operation key, which together identify it. An empty reference ({}) says the
// operation was failed for another whose row the apply no longer lists.
type ProgressOperationRef struct {
	Deployment   string `json:"deployment,omitempty"`
	OperationKey string `json:"operation_key,omitempty"`
}

// TableProgressResponse represents progress for a single table.
type TableProgressResponse struct {
	TableName string `json:"table_name"`
	DDL       string `json:"ddl"`
	// Deployment attributes this table/task to a deployment in a multi-deployment apply.
	// Empty for single-deployment applies.
	Deployment string `json:"deployment,omitempty"`
	// Target attributes this table/task to a target within that deployment. One
	// deployment can address several targets, each running its own copy of the
	// change, so the deployment alone does not say which member's progress this
	// row reports.
	Target string `json:"target,omitempty"`
	// OperationKey names, with Deployment, the operation that runs this table,
	// since one target can run several operations. Empty when the table
	// belongs to no listed operation, and on an operation with the legacy
	// single-operation key.
	OperationKey    string `json:"operation_key,omitempty"`
	Keyspace        string `json:"keyspace,omitempty"`
	ChangeType      string `json:"change_type,omitempty"` // create, alter, drop
	Status          string `json:"status"`
	RowsCopied      int64  `json:"rows_copied"`
	RowsTotal       int64  `json:"rows_total"`
	PercentComplete int32  `json:"percent_complete"`
	ETASeconds      int64  `json:"eta_seconds,omitempty"`
	// RowsTotalPlanned marks a sharded table's rows_total that also counts
	// the plan's estimate for each shard still to copy that has not reported
	// a total, so rows_total and percent_complete span the whole table. The
	// total is then approximate. False when rows_total covers only the
	// shards that reported one.
	RowsTotalPlanned bool `json:"rows_total_planned,omitempty"`
	// EstimatedBytes is the plan's approximate on-disk footprint of the table
	// (data plus indexes), for display beside the row counts. It is the
	// table's size when planned, not a measure of copy progress. Absent when
	// the plan had no estimate and for a task scoped to one shard, since the
	// estimate covers the whole table. A sharded table rolled up across its
	// shards carries it, covering every shard.
	EstimatedBytes *int64 `json:"estimated_bytes,omitempty"`
	// EstimatedRows is the plan's approximate row count for the table, so a
	// table that has not started copying can show how much it will copy.
	// rows_total replaces it once the engine reports. Absent under the same
	// rules as EstimatedBytes.
	EstimatedRows *int64 `json:"estimated_rows,omitempty"`
	// PlannedShards is how many shards a sharded table's change spans per its
	// plan, the shards EstimatedBytes covers. Zero when the plan recorded no
	// count and for a table not rolled up across shards.
	PlannedShards int32 `json:"planned_shards,omitempty"`
	// Checksum phase progress: rows verified so far and total to verify.
	// Non-zero only while the table is checksumming (verifying copied data).
	ChecksumRowsChecked int64 `json:"checksum_rows_checked,omitempty"`
	ChecksumRowsTotal   int64 `json:"checksum_rows_total,omitempty"`
	// The engine's throttler is pausing this table's active phase (row copy or
	// checksum verification). ThrottleReason names the signal for display and is
	// empty when Throttled is false.
	Throttled      bool   `json:"throttled,omitempty"`
	ThrottleReason string `json:"throttle_reason,omitempty"`
	IsInstant      bool   `json:"is_instant,omitempty"`
	// ConstraintsRemoved marks a completed table whose constraints SchemaBot
	// removed after the apply failed or was cancelled: the statement ran, but
	// what it added is no longer on the table.
	ConstraintsRemoved bool                     `json:"constraints_removed,omitempty"`
	ProgressDetail     string                   `json:"progress_detail,omitempty"`
	TaskID             string                   `json:"task_id,omitempty"`
	StartedAt          string                   `json:"started_at,omitempty"`
	CompletedAt        string                   `json:"completed_at,omitempty"`
	Shards             []*ShardProgressResponse `json:"shards,omitempty"`
}

// ShardProgressResponse contains per-shard progress for Vitess schema changes.
type ShardProgressResponse struct {
	Shard           string `json:"shard"`
	Status          string `json:"status"`
	RowsCopied      int64  `json:"rows_copied"`
	RowsTotal       int64  `json:"rows_total"`
	ETASeconds      int64  `json:"eta_seconds,omitempty"`
	PercentComplete int32  `json:"percent_complete"`
	CutoverAttempts int32  `json:"cutover_attempts,omitempty"`
	// Checksum phase progress: rows verified so far and total to verify.
	// Non-zero only while the shard is checksumming (verifying copied data).
	ChecksumRowsChecked int64 `json:"checksum_rows_checked,omitempty"`
	ChecksumRowsTotal   int64 `json:"checksum_rows_total,omitempty"`
	// CopiesNoRows is true when every change this shard runs on the table
	// copies no rows (a CREATE TABLE, a DROP TABLE, or an instant ALTER), so
	// a running shard reads as applying rather than running a table copy.
	CopiesNoRows bool `json:"copies_no_rows,omitempty"`
	// Throttled reports that the engine's throttler is pausing this shard's
	// work, and ThrottleReason names the signal. The table's own Throttled
	// and ThrottleReason name only its first throttled shard, so these say
	// which shards are held back.
	Throttled      bool   `json:"throttled,omitempty"`
	ThrottleReason string `json:"throttle_reason,omitempty"`
}

// ApplyHistoryResponse represents a single apply in the history.
type ApplyHistoryResponse struct {
	ApplyID     string `json:"apply_id"`
	Caller      string `json:"caller"`
	CompletedAt string `json:"completed_at,omitempty"`
	Engine      string `json:"engine"`
	Environment string `json:"environment"`
	Error       string `json:"error,omitempty"`
	ErrorCode   string `json:"error_code,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	State       string `json:"state"`
}

// DatabaseHistoryResponse is the response for GET /api/history/{database}:
// one page of the database's applies, newest first.
type DatabaseHistoryResponse struct {
	Database string `json:"database"`
	Limit    int    `json:"limit,omitempty"`
	MaxLimit int    `json:"max_limit,omitempty"`
	// HasMore reports that more applies match than this page holds. Request
	// the next page with the same environment and starting_after set to the
	// last apply's ID.
	HasMore bool `json:"has_more"`
	// StartingAfter echoes the starting_after apply the page continues from,
	// so a client can tell this page apart from a first page served by a
	// server that ignores the parameter.
	StartingAfter string                  `json:"starting_after,omitempty"`
	Applies       []*ApplyHistoryResponse `json:"applies"`
}

// ActiveApplyResponse represents a schema change in the status list.
type ActiveApplyResponse struct {
	ApplyID string `json:"apply_id"`
	// ExternalID is the remote data plane's stable apply identifier.
	ExternalID string `json:"external_id,omitempty"`
	// ExternalOperationID is the remote data plane's numeric operation row ID.
	ExternalOperationID string `json:"external_operation_id,omitempty"`
	Database            string `json:"database"`
	Environment         string `json:"environment"`
	Deployment          string `json:"deployment,omitempty"`
	// State is the apply's state, or the named deployment's operation state
	// when the status request filters by deployment.
	State string `json:"state"`
	// ApplyState is the parent apply's own state, set only when State reports
	// a deployment's operation. An apply holds every deployment it touches
	// until the apply itself is terminal, so a deployment whose operation has
	// finished stays reserved while ApplyState is not terminal.
	ApplyState   string `json:"apply_state,omitempty"`
	Engine       string `json:"engine"`
	Caller       string `json:"caller"`
	ErrorMessage string `json:"error_message,omitempty"`
	StartedAt    string `json:"started_at,omitempty"`
	CompletedAt  string `json:"completed_at,omitempty"`
	UpdatedAt    string `json:"updated_at"`
}

// StatusResponse is the HTTP response for GET /api/status.
type StatusResponse struct {
	ActiveCount int `json:"active_count"`
	Limit       int `json:"limit,omitempty"`
	MaxLimit    int `json:"max_limit,omitempty"`
	// HasMore reports that more applies match than this page holds. Request
	// the next page with the same filters and starting_after set to the last
	// apply's ID.
	HasMore      bool `json:"has_more,omitempty"`
	FailuresOnly bool `json:"failures_only,omitempty"`
	// Last echoes the window bounding the list to applies updated within it;
	// empty means the list is bounded by limit alone.
	Last string `json:"last,omitempty"`
	// State echoes the canonical form of the state filter restricting the
	// list; empty means no state filter.
	State string `json:"state,omitempty"`
	// StartingAfter echoes the starting_after apply the page continues from,
	// so a client can tell this page apart from a first page served by a
	// server that ignores the parameter.
	StartingAfter string `json:"starting_after,omitempty"`
	// Active echoes the active filter: true lists only applies that have not
	// reached a terminal state, false only the terminal ones, and absent means
	// no filter. A client that asked for active=false and finds it absent is
	// talking to a server that lists everything regardless.
	Active *bool `json:"active,omitempty"`
	// StateCounts tallies every apply matching the request's filters by state,
	// unbounded by limit — the applies list may be a truncated page, but these
	// counts never are.
	StateCounts map[string]int         `json:"state_counts,omitempty"`
	Applies     []*ActiveApplyResponse `json:"applies"`
}
