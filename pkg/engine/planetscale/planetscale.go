// Package planetscale implements the Engine interface for PlanetScale/Vitess databases
// using PlanetScale deploy requests.
//
// # How It Works
//
// Unlike Spirit (which runs schema changes inside the SchemaBot process), PlanetScale
// deploy requests run inside Vitess itself — SchemaBot only orchestrates them via API.
// This means:
//   - Schema changes survive SchemaBot crashes (they continue in Vitess)
//   - Cancel permanently cancels the deploy request (no resume/checkpoint)
//   - Stop is not supported because cancellation is not resumable
//   - Start is not supported — a cancelled deploy request cannot be restarted
//   - Progress polls the deploy request status from PlanetScale's API
//
// Apply creates a branch on demand, applies DDL and VSchema updates
// to it, then creates and starts a deploy request to merge the changes back.
//
// Deploy requests use Vitess online DDL under the hood:
//   - https://vitess.io/docs/23.0/user-guides/schema-changes/managed-online-schema-changes/
//   - https://vitess.io/docs/23.0/user-guides/schema-changes/
//
// # Engine Operation Mapping
//
// Each engine operation maps to a PlanetScale/Vitess concept:
//
//	Plan     → Diff schema files against PlanetScale main branch schema
//	Apply    → Create a deploy request and start it (tern client polls Progress to track to completion)
//	Progress → Poll deploy request status (GET /deploy-requests/{number}) and check shard progress at the vtgate
//	Stop     → Not supported (deploy request cancellation is permanent)
//	Cancel   → Cancel the deploy request (permanent, maps to vtctldclient OnlineDDL cancel)
//	Start    → Not supported (cancelled deploys cannot resume)
//	Cutover  → Complete the deploy request (maps to vtctldclient OnlineDDL complete)
//	Revert   → Revert the deploy request during the revert window
//	SkipRevert → Close the revert window, making changes permanent
//
// # Deploy Request States
//
// PlanetScale deploy requests have ~28 states. Key categories:
//
//	Pre-deploy:  pending, ready, no_changes
//	Active:      queued, submitting, in_progress, pending_cutover,
//	             in_progress_vschema, in_progress_cutover
//	Complete:    complete, complete_pending_revert
//	Error:       complete_error, error, failed
//	Cancelling:  in_progress_cancel
//	Cancelled:   complete_cancel, cancelled
//	Revert:      in_progress_revert, in_progress_revert_vschema,
//	             complete_revert, complete_revert_error
//
// The engine maps these to engine.State values:
//
//	Deploy State              → engine.State              Message
//	─────────────────────────────────────────────────────────────────────
//	pending                   → StatePending              Validating schema changes...
//	ready                     → StatePending              Schema validation complete
//	no_changes                → StateCompleted            No changes detected
//	queued                    → StateRunning              Deploy queued
//	submitting                → StateRunning              Submitting deploy...
//	in_progress               → StateRunning              Deployment in progress
//	in_progress_vschema       → StateRunning              Applying VSchema changes
//	pending_cutover           → StateWaitingForCutover    Waiting for cutover
//	in_progress_cutover       → StateCuttingOver          Cutover in progress...
//	complete                  → StateCompleted            Deployment complete
//	complete_pending_revert   → StateRevertWindow         Deployment complete (revert available)
//	complete_error, error     → StateFailed               Deployment failed
//	failed                    → StateFailed               Deployment failed
//	in_progress_cancel        → StateRunning              Cancelling deploy...
//	cancelled, complete_cancel→ StateCancelled            Deployment cancelled
//	in_progress_revert        → StateRunning              Revert in progress...
//	in_progress_revert_vschema→ StateRunning              Reverting VSchema changes
//	complete_revert           → StateReverted             Deployment reverted
//	complete_revert_error     → StateFailed               Revert failed
//
// Unknown states default to StateRunning to avoid blocking progress polling.
//
// See also: vitess.io/vitess/go/vt/schema.OnlineDDLStatus for the underlying
// Vitess migration statuses (queued, running, ready_to_complete, complete,
// failed, cancelled), which are distinct from PlanetScale deploy request states.
//
// # Progress Tracking
//
// Deploy request progress comes from two sources:
//
//  1. PlanetScale API: deploy request status, lint errors, instant DDL eligibility.
//     Coarser granularity — gives overall state but not per-table row counts.
//
//  2. Vitess migrations via SHOW VITESS_MIGRATIONS: per-table, per-shard row counts,
//     ETA, progress %, migration context, cutover attempts, throttle reasons.
//     Requires a direct DSN to the Vitess database (DSN in engine.Credentials).
//
// Progress is reported at two levels of granularity:
//
//   - Per-DDL (aggregated): rows_copied and table_rows summed across all shards
//     for a given migration_uuid. This is the task-level view — e.g. "orders:
//     33M/35M rows (94%)".
//   - Per-shard: individual shard progress within each DDL. This is the detail
//     view — e.g. "orders -80: 18M/18M (complete), orders 80-: 15M/17M (90%)".
//
// Both levels are surfaced in ProgressResult. The aggregated view drives task
// state and the progress bar. The per-shard view is available for debugging
// and for identifying lagging or failed shards.
//
// The migration_context groups all migrations from a single deploy request. On the
// first progress poll after Apply, the engine should discover the migration_context
// by comparing against a baseline captured before the deploy started, then filter
// subsequent SHOW VITESS_MIGRATIONS queries by that context.
//
// # Apply Workflow
//
// One apply = one deploy request. A deploy request contains one or more keyspace
// updates. Each keyspace update has one or more DDLs and an optional VSchema update.
//
// Schema files are organized by keyspace, with schemabot.yaml alongside:
//
//	schema/
//	├── schemabot.yaml
//	├── commerce/
//	│   ├── orders.sql
//	│   ├── items.sql
//	│   └── vschema.json
//	└── customers/
//	    ├── users.sql
//	    └── vschema.json
//
// Each .sql file contains a CREATE TABLE statement (declarative). The engine
// diffs these against the current branch schema to compute ALTER statements.
// Each vschema.json is a full Vitess VSchema definition (vindexes, table
// routing, sequences) applied declaratively to the branch.
//
// Apply performs these steps:
//  1. Create a branch from the main branch (on demand, no branch pool)
//  2. Get branch credentials via CreateBranchPassword
//  3. For each keyspace: apply DDLs via MySQL connection to the branch, plus
//     optional VSchema update via the PlanetScale API
//  4. Create a deploy request
//  5. Start the deploy request
//  6. Return — the tern layer polls Progress() to track to completion
//
// The deploy request is created with PlanetScale's own auto-cutover disabled —
// the drive is the sole cutover actor. The row copy runs inside Vitess, so it
// continues if SchemaBot crashes, but the deploy request parks at
// pending_cutover until a drive reclaims the apply and triggers cutover. On
// restart, the tern layer's driver calls Progress() and resumes driving — no
// special resume logic needed beyond polling.
//
// # Instant DDL
//
// PlanetScale auto-detects instant DDL eligibility. When eligible, instant DDL
// is used automatically — unless the cutover was deferred (instant DDL swaps
// the schema the moment the deploy runs, so there is no gate to hold) or the
// change destroys data in a way that must stay revertible (DROP TABLE, DROP
// PARTITION, DROP PRIMARY KEY, and the rest of Spirit's unsafe set apart from
// DROP COLUMN — instant DDL has no revert window, so such a change takes the
// row-copy path). A column drop runs as instant DDL when eligible, as it does
// on every other engine; the operator defers the cutover to keep a window for
// it. Instant DDL completes immediately without a row copy phase.
//
// # VSchema
//
// Vitess uses VSchema to define sharding rules, vindexes, and table routing.
// VSchema updates are declarative (like DDL schema files) and are part of the apply.
// They are applied to the branch alongside DDL changes before creating the deploy
// request. The deploy request handles both DDL and VSchema updates together.
//
// # Task Architecture
//
// SchemaBot models each DDL statement as a separate task within an apply. For
// PlanetScale, one apply maps to one deploy request, and each DDL in the deploy
// request becomes one task. This is true even though Vitess executes each DDL
// independently on every shard — task granularity stays at the DDL level, not
// the shard level.
//
//	┌─────────────────────────────────────────────────────────────┐
//	│ Apply (apply_id=42)                                         │
//	│                                                             │
//	│  Deploy Request (dr_number=7, migration_context=ctx:abc123) │
//	│                                                             │
//	│  ┌────────────────────────┐  ┌────────────────────────┐     │
//	│  │ Keyspace: commerce     │  │ Keyspace: customers    │     │
//	│  │                        │  │                        │     │
//	│  │ ┌────────────────────┐ │  │ ┌────────────────────┐ │     │
//	│  │ │ Task 1             │ │  │ │ Task 3             │ │     │
//	│  │ │ ALTER TABLE orders │ │  │ │ ALTER TABLE users  │ │     │
//	│  │ │ migration_uuid: A  │ │  │ │ migration_uuid: C  │ │     │
//	│  │ │                    │ │  │ │                    │ │     │
//	│  │ │  -80: running      │ │  │ │  -80: queued       │ │     │
//	│  │ │  80-: running      │ │  │ │  80-: queued       │ │     │
//	│  │ └────────────────────┘ │  │ └────────────────────┘ │     │
//	│  │ ┌────────────────────┐ │  │                        │     │
//	│  │ │ Task 2             │ │  │ VSchema: vschema.json  │     │
//	│  │ │ ALTER TABLE items  │ │  └────────────────────────┘     │
//	│  │ │ migration_uuid: B  │ │                                 │
//	│  │ │                    │ │                                 │
//	│  │ │  -80: queued       │ │                                 │
//	│  │ │  80-: queued       │ │                                 │
//	│  │ └────────────────────┘ │                                 │
//	│  └────────────────────────┘                                 │
//	└─────────────────────────────────────────────────────────────┘
//
// Why one task per DDL (not per shard or per keyspace):
//   - Users think in terms of tables, not shards. "ALTER TABLE users" is one
//     logical operation regardless of how many shards execute it.
//   - Vitess itself orchestrates per-shard execution. Whether using PlanetScale
//     deploy requests or native vtctldclient, the control boundary for cancel,
//     throttle, and complete is the DDL (migration UUID), not individual shards.
//   - The proto already models shards as sub-detail: TableProgress contains a
//     repeated Shard field for per-shard row counts, ETA, and status.
//   - DeriveApplyState() stays simple — it aggregates task states, not shard states.
//
// Per-shard detail is surfaced for visibility (via SHOW VITESS_MIGRATIONS) but
// does not create separate tasks. A shard-level failure within a DDL is surfaced
// in the task's progress detail. Remediation of shard-level failures is deferred
// to PlanetScale support — that's the platform abstraction boundary.
//
// The migration_context groups all shard-level migrations belonging to the same
// deploy request. It is shared across all keyspaces and all shards within a
// single deploy request, and maps to a single apply_id. On the first progress
// poll after Apply, the engine discovers the migration_context by comparing
// against a baseline snapshot captured before the deploy started.
//
// Each task's engine_migration_id stores the Vitess migration UUID for that DDL.
// Progress() uses migration_context to query all shard migrations, then maps
// each migration back to its task via the migration UUID.
//
// # SHOW VITESS_MIGRATIONS
//
// Vitess exposes per-shard migration progress via SHOW VITESS_MIGRATIONS. Each
// row represents one DDL executing on one shard. A 3-shard table ALTER produces
// 3 rows, all sharing the same migration_uuid but with different shard values.
// Rows from the same deploy request also share the same migration_context.
//
// Full field reference (from SHOW VITESS_MIGRATIONS output):
//
// Identity and grouping:
//
//	migration_uuid       Unique ID for this DDL. Shared across all shards executing
//	                     the same statement. Maps to task.engine_migration_id.
//	migration_context    Groups all migrations from a single deploy request.
//	                     Format: "<system>:<uuid>" (e.g. "singularity:17694ee9-...").
//	                     Shared across all keyspaces and shards in one deploy.
//	                     Reverts use "revert:<original_context>".
//	                     Filter with: SHOW VITESS_MIGRATIONS LIKE '<context>'.
//	keyspace             The Vitess keyspace (e.g. "commerce", "customers").
//	shard                The shard this row tracks (e.g. "-80", "80-c0", "c0-").
//	mysql_table          The target table name.
//
// Statement and strategy:
//
//	migration_statement  The full DDL or revert command.
//	                     Regular: "alter table `t` add column ..."
//	                     Revert:  "revert vitess_migration '<uuid>'"
//	strategy             "vitess" for regular DDL, "online" for reverts.
//	ddl_action           "alter", "create", "drop". Reverts of a DROP show "create".
//	options              Vitess migration flags, space-separated. Key flags:
//	                       --postpone-completion    Defer cutover (maps to defer_cutover)
//	                       --prefer-instant-ddl     Try instant DDL first
//	                       --force-cut-over-after   Force cutover after delay
//	                       --in-order-completion    Complete migrations in submission order
//
// Status and progress:
//
//	migration_status     Per-shard status: queued, running, ready_to_complete,
//	                     complete, failed, cancelled.
//	progress             Vitess-computed progress percentage (0-100) for this shard.
//	rows_copied          Rows copied so far on this shard. 0 for instant/drop DDL.
//	table_rows           Estimated total rows on this shard (from information_schema).
//	eta_seconds          Estimated seconds remaining. 0 when complete, -1 when cancelled.
//	vreplication_lag_seconds  Replication lag during the copy phase.
//	stage                Current execution phase (e.g. "re-enabling writes",
//	                     "graceful wait for buffering"). Empty when queued or done.
//
// Timestamps:
//
//	added_timestamp      When the migration was submitted.
//	requested_timestamp  When execution was requested.
//	started_timestamp    When copy/execution began on this shard.
//	completed_timestamp  When this shard finished. NULL if in progress.
//	ready_to_complete_timestamp  When copy finished and migration became cuttable.
//	liveness_timestamp   Last heartbeat from the executing tablet.
//	reviewed_timestamp   When Vitess reviewed/accepted the migration.
//
// Instant DDL:
//
//	is_immediate_operation  1 if instant (no copy phase). True for DROP TABLE,
//	                        and ALTERs that MySQL can execute instantly.
//	special_plan            JSON describing the execution plan. For instant DDL:
//	                        {"operation":"instant-ddl"}. Empty for regular online DDL.
//
// Cutover and completion:
//
//	ready_to_complete    1 if copy is done and migration is awaiting cutover.
//	postpone_completion  1 when --postpone-completion is set (deferred cutover).
//	cutover_attempts     Number of cutover attempts on this shard.
//	last_cutover_attempt_timestamp  When the last cutover was attempted.
//	force_cutover        1 if cutover was force-triggered.
//	cutover_threshold_seconds  Max acceptable cutover lock time.
//
// Throttling:
//
//	user_throttle_ratio       User-set throttle ratio (0.0-1.0).
//	                          0.85 means 85% throttled.
//	last_throttled_timestamp  When last throttled on this shard.
//	component_throttled       Which component caused throttling (e.g. "vplayer").
//	reason_throttled          Human-readable throttle reason. Example:
//	                          "vplayer:<uuid>:vreplication:online-ddl is explicitly denied access"
//
// Revert:
//
//	reverted_uuid        For revert migrations, the UUID of the migration being
//	                     reverted. Empty for regular migrations.
//	cancelled_timestamp  When a cancel was issued. Reverts that are cancelled show
//	                     message "CANCEL ALL issued by user".
//
// Tablet:
//
//	tablet               The tablet running this shard's migration (e.g.
//	                     "zone1-0000000101").
//	tablet_failure       1 if the tablet failed during execution.
//
// Example: a deploy request with 2 DDLs across 2 shards. The ALTER on
// orders is a row-copy migration (18M rows), while the ALTER on items
// is instant DDL:
//
//	uuid      shard  table   status    rows_copied  table_rows  instant  special_plan
//	──────────────────────────────────────────────────────────────────────────────────────
//	528f9479  -80    orders  running   17790507     18150430    0
//	528f9479  80-    orders  running   15230102     16890221    0
//	8bbc0560  -80    items   complete  0            0           1        {"operation":"instant-ddl"}
//	8bbc0560  80-    items   complete  0            0           1        {"operation":"instant-ddl"}
//
// All 4 rows share the same migration_context. Progress() aggregates per-shard
// rows into per-task totals: task 1 (528f9479, orders) has 33020609/35040651
// rows copied (~94%), task 2 (8bbc0560, items) completed instantly with no
// row copy.
//
// # VSchema Application
//
// VSchema application is not modeled as a task. Its status and diff ride in the
// apply's engine resume metadata and are projected onto the progress response's
// display metadata (vschema_status / vschema_diff), which the CLI and PR comment
// render as their own VSchema section. The status follows the deploy request:
// it becomes "applying" when the deploy reaches in_progress_vschema and
// "applied" when it passes. A VSchema-only deploy (zero DDLs) carries no task
// rows and is driven to completion by a task-less group finalizer.
//
// # Storage
//
// Per-apply deploy metadata (branch name, deploy request number/URL, migration
// context) is opaque engine state: it rides in the apply operation's engine
// resume metadata, which the tern layer persists and replays without
// interpreting it — there is no engine-specific side table.
//
// DDL tasks use the regular tasks table. Per-task Vitess data is minimal:
// just the engine_migration_id (Vitess migration UUID) on the task record.
//
// # Native Vitess DDL
//
// If SchemaBot ever supports native Vitess DDL (via vtctldclient directly, without
// PlanetScale), the one-task-per-DDL architecture still holds. Vitess itself
// orchestrates per-shard execution for online DDL — vtctldclient OnlineDDL cancel,
// throttle, and complete all operate at the migration UUID level, not per-shard.
// The only difference is that SchemaBot would call vtctldclient directly instead
// of the PlanetScale API.
//
// # Key Resources
//
// PlanetScale API:
//   - Go client: https://github.com/planetscale/planetscale-go
//   - Deploy requests: https://planetscale.com/docs/vitess/schema-changes/deploy-requests
//   - API reference: https://planetscale.com/docs/api/reference/get_deploy_request
//
// Vitess online DDL (underlying mechanism):
//   - vtctldclient OnlineDDL: https://vitess.io/docs/23.0/reference/programs/vtctldclient/vtctldclient_onlineddl/
//   - Cancel: https://vitess.io/docs/23.0/reference/programs/vtctldclient/vtctldclient_onlineddl/vtctldclient_onlineddl_cancel/
//   - Throttle: https://vitess.io/docs/23.0/reference/programs/vtctldclient/vtctldclient_onlineddl/vtctldclient_onlineddl_throttle/
//   - Complete: https://vitess.io/docs/23.0/reference/programs/vtctldclient/vtctldclient_onlineddl/vtctldclient_onlineddl_complete/
package planetscale

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	mysql "github.com/block/mysql"
	ps "github.com/planetscale/planetscale-go/planetscale"

	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
)

const (
	// maxConcurrentKeyspaces limits parallel DDL application during Apply.
	// Each keyspace gets its own MySQL connection to the branch.
	maxConcurrentKeyspaces = 3

	// maxRetries is the number of retry attempts per keyspace when applying DDL.
	maxRetries = 3

	// deployRequestPollInterval is how long to wait between polls while a deploy
	// request is pending PlanetScale's asynchronous schema diff computation.
	deployRequestPollInterval = 500 * time.Millisecond
)

// deployValidationWait bounds how long a deploy keeps retrying while
// PlanetScale is still validating the deploy request, and
// deployValidationPollInterval paces those retries. Validation runs
// asynchronously after the deploy request leaves the pending state, so the
// deploy endpoint can keep rejecting for a while after the request reports
// ready. Variables rather than constants so tests can compress the wait.
var (
	deployValidationWait         = 5 * time.Minute
	deployValidationPollInterval = 5 * time.Second
)

// deployRequestPendingWait bounds how long an apply waits for PlanetScale to
// finish computing a deploy request's schema diff. A variable so tests can
// compress the wait.
var deployRequestPendingWait = 30 * time.Minute

// snapshotRetryWait bounds how long a keyspace keeps retrying while PlanetScale
// rejects its changes because a schema snapshot of the branch is in progress,
// measured from the first such rejection. It is a variable so tests can
// shorten it.
var snapshotRetryWait = 10 * time.Minute

// branchPasswordHeadroom is the part of a branch password's lifetime that is
// not spent on the keyspaces' snapshot windows: the transient retries, the DDL
// and VSchema writes themselves, and the branch validation after them, which
// can itself wait out a snapshot for snapshotRetryWait.
const branchPasswordHeadroom = 30 * time.Minute

// branchPasswordTTL is how long, in seconds, the branch password an apply
// creates stays valid. One password carries every keyspace's changes and the
// branch validation after them, keyspaces run maxConcurrentKeyspaces at a
// time, and each can wait out a schema snapshot for snapshotRetryWait. A
// password that expired partway would fail a late keyspace with an
// authentication error on a branch that is otherwise fine, so the TTL covers
// every batch's snapshot window plus headroom, and never drops below an hour.
func branchPasswordTTL(keyspaces int) int {
	batches := max((keyspaces+maxConcurrentKeyspaces-1)/maxConcurrentKeyspaces, 1)
	ttl := max(time.Duration(batches)*snapshotRetryWait+branchPasswordHeadroom, time.Hour)
	return int(ttl / time.Second)
}

// deployState is a shorthand alias for PlanetScale deploy request state constants.
var deployState = state.DeployRequest

// formatDeployRequestError builds a detailed error message for a failed deploy request,
// including any lint errors from PlanetScale's validation. sadscan:disable kingfisher.planetscale.2
func formatDeployRequestError(dr *ps.DeployRequest) string {
	var b strings.Builder
	fmt.Fprintf(&b, "deploy request #%d failed during preparation (state: %s)", dr.Number, dr.DeploymentState)
	if dr.Deployment != nil && len(dr.Deployment.LintErrors) > 0 {
		for _, le := range dr.Deployment.LintErrors {
			fmt.Fprintf(&b, "\n  [%s] %s: %s (keyspace: %s, table: %s)",
				le.LintError, le.SubjectType, le.ErrorDescription, le.Keyspace, le.Table)
		}
	}
	return b.String()
}

// vschemaKeyspaceDiff is one keyspace's VSchema diff captured at deploy creation.
type vschemaKeyspaceDiff struct {
	Namespace string `json:"namespace"`
	Diff      string `json:"diff"`
}

// psMetadata holds PlanetScale-specific state stored as JSON in ResumeState.Metadata.
type psMetadata struct {
	BranchName       string `json:"branch_name"`
	DeployRequestID  uint64 `json:"deploy_request_id"`
	DeployRequestURL string `json:"deploy_request_url,omitempty"`
	// DeployRequestAdopted is set when the deploy request was found open on
	// the branch by a resume rather than created by this engine. An adopted
	// deploy request was created by someone else with settings this engine
	// did not choose, so its auto-cutover setting is read back before it is
	// deployed, and on an operator-supplied branch it is left open rather than
	// closed on the operator's behalf when the apply fails.
	DeployRequestAdopted bool       `json:"deploy_request_adopted,omitempty"`
	DeployedAt           *time.Time `json:"deployed_at,omitempty"`
	IsInstant            bool       `json:"is_instant,omitempty"`
	DeferredDeploy       bool       `json:"deferred_deploy,omitempty"`

	// RevertExpiresAt is the deadline when the revert window closes, stamped by
	// the data plane (deployed_at + the configured window). The engine does not
	// compute it, but models it here so it survives the metadata round-trip and
	// is surfaced through the display-metadata projection — the same path the
	// storage-served projection (PSDisplayMetadata) uses — so the PR comment and
	// CLI can show the time remaining during the revert window.
	RevertExpiresAt *time.Time `json:"revert_expires_at,omitempty"`

	// VSchemaStatus tracks the deploy's VSchema-application phase so it can be
	// surfaced from stored state without a synthetic task row. Empty when the
	// deploy carries no VSchema change; "applying" once the deploy reaches the
	// VSchema phase; "applied" once it completes after that phase. The renderer
	// reads it through the display-metadata projection (PSDisplayMetadata), the
	// same path branch/deploy-URL/instant use.
	VSchemaStatus string `json:"vschema_status,omitempty"`

	// VSchemaDiffs holds the per-keyspace VSchema diffs, captured at deploy
	// creation from the plan annotations and kept separate so each keyspace
	// renders and tracks independently. Surfaced through the display-metadata
	// projection alongside the deploy's VSchema status, without a synthetic task
	// row. Empty when the deploy carries no VSchema change.
	VSchemaDiffs []vschemaKeyspaceDiff `json:"vschema_diffs,omitempty"`

	// ExistingMigrationCtxs is the set of SHOW VITESS_MIGRATIONS contexts that
	// already existed just before this deploy started, keyed by context. It is
	// the durable baseline that lets a later process — a resume on another pod,
	// or an API progress poll — discover this deploy's own context by diffing
	// against it; the process that captured the baseline would otherwise be the
	// only one that knows it. Map membership drives the baseline diff; the stored
	// timestamp values are diagnostic only — the earliest-requested tie-break in
	// discovery reads requested_timestamp from the current rows, not from these.
	// The set is bounded at capture time: non-terminal contexts are always
	// included, terminal history only within baselineContextRetention. Old
	// terminal contexts absent from the baseline are still excluded from
	// discovery by the requested-at-or-after-deploy check, because Vitess
	// retries preserve the original requested_timestamp.
	ExistingMigrationCtxs map[string]MigrationContextTimestamps `json:"existing_migration_contexts,omitempty"`
}

// MigrationContextTimestamps records the Vitess timestamp fields seen on a
// migration_context in SHOW VITESS_MIGRATIONS before this deploy started. The
// keys of the enclosing map provide baseline membership; these values are
// diagnostic for operators inspecting recovery decisions.
type MigrationContextTimestamps struct {
	RequestedTimestamp string `json:"requested_timestamp,omitempty"`
	StartedTimestamp   string `json:"started_timestamp,omitempty"`
	CompletedTimestamp string `json:"completed_timestamp,omitempty"`
}

// ResumeData is PlanetScale deploy metadata persisted by the tern layer and
// encoded into engine.ResumeState.Metadata for engine control and progress calls.
type ResumeData struct {
	BranchName            string
	DeployRequestID       uint64
	DeployRequestURL      string
	MigrationContext      string
	ExistingMigrationCtxs map[string]MigrationContextTimestamps
	DeployedAt            *time.Time
	IsInstant             bool
	DeferredDeploy        bool
}

// BuildResumeState encodes PlanetScale resume metadata into the opaque
// engine.ResumeState contract. Partial metadata is allowed because setup states
// can persist branch information before the deploy request exists.
func BuildResumeState(data ResumeData) (*engine.ResumeState, error) {
	metadata, err := encodePSMetadata(&psMetadata{
		BranchName:            data.BranchName,
		DeployRequestID:       data.DeployRequestID,
		DeployRequestURL:      data.DeployRequestURL,
		DeployedAt:            data.DeployedAt,
		IsInstant:             data.IsInstant,
		DeferredDeploy:        data.DeferredDeploy,
		ExistingMigrationCtxs: data.ExistingMigrationCtxs,
	})
	if err != nil {
		return nil, err
	}
	return &engine.ResumeState{
		MigrationContext: data.MigrationContext,
		Metadata:         metadata,
	}, nil
}

// BuildControlResumeState encodes PlanetScale resume metadata for control
// operations that act on an existing deploy request.
func BuildControlResumeState(data ResumeData) (*engine.ResumeState, error) {
	resumeState, err := BuildResumeState(data)
	if err != nil {
		return nil, err
	}
	if err := validateControlResumeState("", resumeState); err != nil {
		return nil, err
	}
	return resumeState, nil
}

func encodePSMetadata(m *psMetadata) (string, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("encode ps metadata: %w", err)
	}
	return string(data), nil
}

func decodePSMetadata(s string) (*psMetadata, error) {
	if s == "" {
		return nil, fmt.Errorf("empty metadata")
	}
	var m psMetadata
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil, fmt.Errorf("decode ps metadata: %w", err)
	}
	return &m, nil
}

// Engine implements engine.Engine for PlanetScale databases.
type Engine struct {
	clientFunc func(tokenName, tokenValue string) (psclient.PSClient, error)
	linter     *lint.Linter
	logger     *slog.Logger

	vtgateDBsMu sync.Mutex
	vtgateDBs   map[string]*sql.DB // dsn -> cached *sql.DB

	// validationBranchSchema, when set, replaces the branch MySQL read that
	// post-apply validation compares against the desired schema. Tests set
	// it to drive validation without a branch to connect to.
	validationBranchSchema func(ctx context.Context, password *ps.DatabaseBranchPassword, keyspaces []string) (map[string][]table.TableSchema, error)

	// now, when set, replaces the wall clock for elapsed-time checks on
	// deploy request state. Tests set it to place a poll at a chosen time.
	now func() time.Time
}

// clock returns the engine's current time.
func (e *Engine) clock() time.Time {
	if e.now != nil {
		return e.now()
	}
	return time.Now()
}

// Compile-time check that Engine implements the interface.
var _ engine.Engine = (*Engine)(nil)
var _ engine.ExternallyAuthoritativeProgress = (*Engine)(nil)

// ProgressIsExternallyAuthoritative reports that PlanetScale progress is read
// from PlanetScale's deploy-request and VITESS_MIGRATIONS state rather than
// instance-local memory, so any instance returns the same correct result and
// the progress read path may query the engine directly regardless of which
// instance owns the schema change.
func (e *Engine) ProgressIsExternallyAuthoritative() bool {
	return true
}

// New creates a new PlanetScale engine with the given logger.
func New(logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		clientFunc: psclient.NewPSClient,
		linter:     lint.New(),
		logger:     logger,
		vtgateDBs:  make(map[string]*sql.DB),
	}
}

// NewWithClient creates a new PlanetScale engine with a custom client factory.
// Use this when the default PlanetScale SDK client needs to be replaced (e.g.,
// pointing at a different API base URL or using custom authentication).
func NewWithClient(logger *slog.Logger, clientFunc func(tokenName, tokenValue string) (psclient.PSClient, error)) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		clientFunc: clientFunc,
		linter:     lint.New(),
		logger:     logger,
		vtgateDBs:  make(map[string]*sql.DB),
	}
}

// Name returns the engine identifier.
func (e *Engine) Name() string {
	return "planetscale"
}

// getClient creates a PlanetScale client from the provided credentials.
func (e *Engine) getClient(creds *engine.Credentials) (psclient.PSClient, error) {
	if creds == nil {
		return nil, fmt.Errorf("credentials required")
	}
	if credTokenName(creds) == "" || credTokenValue(creds) == "" {
		return nil, fmt.Errorf("token credentials required")
	}
	return e.clientFunc(credTokenName(creds), credTokenValue(creds))
}

// getVtgateDB returns a cached *sql.DB for the given DSN, creating one if needed.
// If RegisterMTLS has been called, the mTLS config is applied automatically.
func (e *Engine) getVtgateDB(ctx context.Context, dsn string) (*sql.DB, error) {
	// Apply mTLS before cache lookup so the cache key matches the actual connection.
	if mtlsRegistered.Load() {
		mysqlCfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return nil, fmt.Errorf("parse vtgate DSN: %w", err)
		}
		mysqlCfg.TLSConfig = mtlsConfigName
		dsn = mysqlCfg.FormatDSN()
	}

	e.vtgateDBsMu.Lock()
	defer e.vtgateDBsMu.Unlock()
	if db, ok := e.vtgateDBs[dsn]; ok {
		return db, nil
	}

	db, err := sql.Open("block-mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open vtgate: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		utils.CloseAndLog(db)
		return nil, fmt.Errorf("vtgate connection failed (check DSN and network access): %w", err)
	}
	e.vtgateDBs[dsn] = db
	return db, nil
}

// openVtgateKeyspaceSchemaDB opens a pool for one schema load of one keyspace,
// capped at connections and closed by the caller when the load ends. It is
// deliberately not the cached pool getVtgateDB returns: loads run concurrently
// with different budgets, and the cached pool for a DSN whose default database
// is the keyspace also serves progress reads, so resizing it would move other
// readers' limits with this load's.
func openVtgateKeyspaceSchemaDB(ctx context.Context, dsn, keyspace string, connections int) (*sql.DB, error) {
	mysqlCfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse vtgate DSN for keyspace %s: %w", keyspace, err)
	}
	mysqlCfg.DBName = keyspace
	if mtlsRegistered.Load() {
		mysqlCfg.TLSConfig = mtlsConfigName
	}
	db, err := sql.Open("block-mysql", mysqlCfg.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("open vtgate for keyspace %s: %w", keyspace, err)
	}
	// The pool lives for this one load, so its connections stay open between
	// table reads rather than being redialled.
	db.SetMaxOpenConns(connections)
	db.SetMaxIdleConns(connections)
	if err := db.PingContext(ctx); err != nil {
		utils.CloseAndLog(db)
		return nil, fmt.Errorf("vtgate connection for keyspace %s failed (check DSN and network access): %w", keyspace, err)
	}
	return db, nil
}

// mainBranch returns the main branch name from credentials, defaulting to "main".
// Credential helpers — read PlanetScale-specific values from Metadata.

func credOrg(creds *engine.Credentials) string {
	if creds != nil {
		return creds.Metadata["organization"]
	}
	return ""
}

func credDatabase(creds *engine.Credentials) string {
	if creds != nil {
		return creds.Metadata["database"]
	}
	return ""
}

// resolveDatabase returns the PlanetScale database name for a request: the
// "database" credential metadata when set, otherwise the request's database
// identifier itself. The two differ when a database is registered under an
// arbitrary identifier while the PlanetScale database keeps its own name.
// Each exported engine method rewrites its request's Database with the
// resolved name, so every PlanetScale API call, error, and log line in the
// engine names the database as PlanetScale knows it; the debug log ties the
// resolved name back to the registered identifier when they differ.
func (e *Engine) resolveDatabase(creds *engine.Credentials, database string) string {
	resolved := credDatabase(creds)
	if resolved == "" || resolved == database {
		return database
	}
	e.logger.Debug("using PlanetScale database name from credential metadata",
		"database", database, "planetscale_database", resolved)
	return resolved
}

func credTokenName(creds *engine.Credentials) string {
	if creds != nil {
		return creds.Metadata["token_name"]
	}
	return ""
}

func credTokenValue(creds *engine.Credentials) string {
	if creds != nil {
		return creds.Metadata["token_value"]
	}
	return ""
}

func mainBranch(creds *engine.Credentials) string {
	if creds != nil && creds.Metadata["main_branch"] != "" {
		return creds.Metadata["main_branch"]
	}
	return "main"
}

// isRetryableEngineError returns true if the error is a transient condition
// that may succeed on a future attempt.
func isRetryableEngineError(err error) bool {
	return isRetryablePSError(err) || isRetryableMySQLConnectionError(err) || engine.IsTransientTransportError(err)
}

func isRetryableMySQLConnectionError(err error) bool {
	return errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn)
}

// isSnapshotInProgress returns true if the error indicates PlanetScale is
// running a schema snapshot (e.g., after RefreshSchema or DDL on a branch).
// VSchema updates are rejected while the snapshot completes ("schema snapshot
// is in progress"), and VSchema reads are answered with "schema refreshing;
// please try again in a few moments". Both clear on their own once the
// snapshot finishes.
func isSnapshotInProgress(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "schema snapshot is in progress") || strings.Contains(msg, "schema refreshing")
}

// isDeployStillValidatingError reports whether the PlanetScale API rejected a
// deploy because the deploy request is still running its pre-deploy safety
// validation ("We're currently validating that these changes are safe to
// deploy"). The rejection clears on its own once validation completes, so the
// deploy should be retried rather than failed. Message matching is required:
// the API returns this rejection with a non-retryable error code, so the
// SDK's typed codes cannot distinguish it from a permanent rejection.
func isDeployStillValidatingError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "validating that these changes are safe to deploy")
}

// isApprovalRequiredError reports whether a failed deploy call is PlanetScale
// answering that the deploy request must be approved before it can be
// deployed. Only a definitive refusal from the PlanetScale API counts: an
// answer the SDK types as not found, permission denied or an invalid request.
// A transport failure, or an internal, malformed or retry answer, never counts
// even when its text mentions approval, because the caller treats the match
// as proof that no deploy started.
//
// The planetscale-go client gives this rejection no error code of its own: it
// arrives as a permission refusal, so the message text is the only signal.
// This should become a typed check once the client exposes the error code.
func isApprovalRequiredError(err error) bool {
	var psErr *ps.Error
	if !errors.As(err, &psErr) {
		return false
	}
	switch psErr.Code {
	case ps.ErrNotFound, ps.ErrPermission, ps.ErrInvalid:
		return strings.Contains(psErr.Error(), "must be approved")
	default:
		return false
	}
}

// isBranchNameTakenError reports whether a failed branch create is PlanetScale
// answering that a branch with that name already exists. Only an error answer
// from the PlanetScale API counts, so its message is the API's own text. A
// transport failure, an answer whose body is not an API error, or a permission
// or not found answer never counts, even when its text contains the phrase.
// The caller reuses the branch on a match, and reads it first, so a wrong match
// fails on that read rather than reusing a branch that does not exist.
//
// PlanetScale answers a taken name as an unprocessable request, which the
// planetscale-go client maps to its retry code; an invalid request also counts.
// The unprocessable answer comes from PlanetScale's create branch API
// reference, which lists 422 as the only client error that can refuse a valid
// request (the others are 401, 403, 404 and 429); a live taken-name answer has
// not been recorded yet. If PlanetScale ever answers it another way, a retried
// create fails with the API's message instead of reusing the branch.
// An answer whose API code the client does not map, such as a server error or
// a conflict, never counts: the client leaves it without a code, so nothing
// but its text would say the name is taken. The client gives this refusal no
// code of its own and drops the HTTP status and the API's code, so the message
// is the only signal; this should become a check on the API's code once the
// client exposes it.
func isBranchNameTakenError(err error) bool {
	psErr, ok := errors.AsType[*ps.Error](err)
	if !ok {
		return false
	}
	switch psErr.Code {
	case ps.ErrRetry, ps.ErrInvalid:
		return strings.Contains(psErr.Error(), "Name has already been taken")
	default:
		return false
	}
}

// approvalRequiredError is PlanetScale's refusal to deploy a deploy request
// that needs approval. Its message is SchemaBot's own and tells the operator
// what to change; the API's answer stays on the chain for errors.Is and the
// logs, but out of the text an operator reads.
type approvalRequiredError struct {
	number uint64
	cause  error
}

func (e *approvalRequiredError) Error() string {
	return fmt.Sprintf("Deploy request #%d couldn't deploy, because SchemaBot doesn't support deploy request approvals. Turn off \"Require administrator approval for deploy requests\" in the PlanetScale database settings, then plan and apply again", e.number)
}

func (e *approvalRequiredError) Unwrap() error { return e.cause }

// isRetryablePSError returns true if the error is a transient PlanetScale
// condition that may succeed on retry. Uses the SDK's typed error codes
// (e.g., ps.ErrRetry for 422, ps.ErrInternal for 500) and falls back to
// message matching for errors outside the SDK.
func isRetryablePSError(err error) bool {
	if err == nil {
		return false
	}
	var psErr *ps.Error
	if errors.As(err, &psErr) {
		switch psErr.Code {
		case ps.ErrRetry, ps.ErrInternal, ps.ErrResponseMalformed:
			return true
		}
	}
	return isSnapshotInProgress(err)
}

// isProviderOutage reports whether err says PlanetScale could not be reached
// or answered as unavailable or throttled, rather than anything about the
// request. The SDK returns a *url.Error for every failed HTTP round trip (a
// DNS failure, a refused or reset connection, a TLS handshake timeout, a
// timeout), returns the body read's io.EOF or io.ErrUnexpectedEOF unwrapped,
// and reports an edge's HTML 502, 503 or 504 page as ErrResponseMalformed and
// a body that is not its error shape as ErrInternal. A not-found, permission
// or invalid-request answer is not an outage.
func isProviderOutage(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var psErr *ps.Error
	if errors.As(err, &psErr) {
		switch psErr.Code {
		case ps.ErrRetry, ps.ErrInternal, ps.ErrResponseMalformed:
			return true
		}
	}
	// The SDK drops the HTTP status from an error answered in its JSON shape,
	// so a JSON 429 "Too many requests" carries no code and only its text says
	// it was throttled.
	return engine.IsTransientTransportError(err)
}

// retryDelay returns the backoff duration for a retry attempt using
// exponential backoff with full jitter. When a schema snapshot is in
// progress the base delay is longer since snapshots can take 30-60s. A
// variable so tests can retry without waiting out the backoff.
var retryDelay = func(attempt int, lastErr error) time.Duration {
	if isSnapshotInProgress(lastErr) {
		// Snapshot: 10s, 20s, 40s, 60s, 60s + up to 5s jitter
		base := min(10*time.Second*(1<<min(attempt, 3)), 60*time.Second)
		return base + time.Duration(rand.IntN(5000))*time.Millisecond
	}
	// Normal: 2s, 4s, 8s capped at 10s + up to 2s jitter
	base := min(2*time.Second*(1<<min(attempt, 3)), 10*time.Second)
	return base + time.Duration(rand.IntN(2000))*time.Millisecond
}

// deployStateToEngineState maps a deploy request's deployment state to the
// engine state, and reports whether SchemaBot recognized it. An unrecognized
// state maps to running: the apply keeps polling and never settles on an
// outcome PlanetScale did not report, and the caller logs the state so it can
// be added here.
func deployStateToEngineState(drState string) (engine.State, bool) {
	switch drState {
	case deployState.Pending, deployState.Ready:
		return engine.StatePending, true
	case deployState.NoChanges, deployState.Complete:
		return engine.StateCompleted, true
	case deployState.CompletePendingRevert:
		return engine.StateRevertWindow, true
	case deployState.Queued, deployState.Submitting, deployState.InProgress, deployState.InProgressVSchema:
		return engine.StateRunning, true
	case deployState.PendingCutover:
		return engine.StateWaitingForCutover, true
	case deployState.InProgressCutover:
		return engine.StateCuttingOver, true
	case deployState.CompleteError, deployState.Error, deployState.Failed, deployState.CompleteRevertError:
		return engine.StateFailed, true
	case deployState.InProgressCancel:
		// PlanetScale has accepted the cancel but not confirmed it, and an
		// unconfirmed cancel can still end the deploy in complete_error. The
		// deploy request is still in motion, so it reads as running until it
		// settles on cancelled or failed.
		return engine.StateRunning, true
	case deployState.CompleteCancel, deployState.Cancelled:
		return engine.StateCancelled, true
	case deployState.InProgressRevert, deployState.InProgressRevertVSchema:
		return engine.StateReverting, true
	case deployState.CompleteRevert:
		return engine.StateReverted, true
	default:
		return engine.StateRunning, false
	}
}

func deployStateToMessage(drState string) string {
	switch drState {
	case deployState.Pending:
		return "Validating schema changes..."
	case deployState.Ready:
		return "Schema validation complete"
	case deployState.NoChanges:
		return "No changes detected"
	case deployState.Queued:
		return "Deploy queued"
	case deployState.Submitting:
		return "Submitting deploy..."
	case deployState.InProgress:
		return "Deployment in progress"
	case deployState.InProgressVSchema:
		return engine.MessageApplyingVSchema
	case deployState.PendingCutover:
		return "Waiting for cutover"
	case deployState.InProgressCutover:
		return "Cutover in progress..."
	case deployState.Complete:
		return "Deployment complete"
	case deployState.CompletePendingRevert:
		return "Deployment complete (revert available)"
	case deployState.CompleteError, deployState.Error, deployState.Failed:
		return "Deployment failed"
	case deployState.InProgressCancel:
		return "Cancelling deploy..."
	case deployState.CompleteCancel, deployState.Cancelled:
		return "Deployment cancelled"
	case deployState.InProgressRevert:
		return "Revert in progress..."
	case deployState.InProgressRevertVSchema:
		return "Reverting VSchema changes"
	case deployState.CompleteRevert:
		return "Deployment reverted"
	case deployState.CompleteRevertError:
		return "Revert failed"
	default:
		return fmt.Sprintf("Processing (%s)", drState)
	}
}

// VSchema-application status values surfaced on the progress projection. Empty
// means the deploy carries no VSchema change (or hasn't reached the phase yet).
const (
	vschemaStatusApplying = "applying"
	vschemaStatusApplied  = "applied"
)

// nextVSchemaStatus advances the stored VSchema status from the current deploy
// state. It becomes "applying" when the deploy enters the VSchema phase, and
// "applied" once a deploy that went through that phase completes. A deploy that
// never reaches the VSchema phase (instant DDL, no VSchema change) keeps an
// empty status, so no VSchema indicator is surfaced for it.
func nextVSchemaStatus(current, drState string) string {
	switch drState {
	case deployState.InProgressVSchema:
		return vschemaStatusApplying
	case deployState.Complete, deployState.CompletePendingRevert:
		// A completed deploy has applied its VSchema. Mark it applied even when no
		// poll observed the in-progress VSchema phase (a fast deploy can pass
		// between polls), so a completed VSchema change never renders as still
		// "Pending". Harmless when the deploy carries no VSchema change — the
		// status is only surfaced for keyspaces that have a diff.
		return vschemaStatusApplied
	}
	return current
}

// sortedKeyspaces returns keyspace names from SchemaFiles in sorted order.
func sortedKeyspaces(sf schema.SchemaFiles) []string {
	keys := make([]string, 0, len(sf))
	for k := range sf {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
