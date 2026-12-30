package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	gomysql "github.com/block/mysql"
	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/changeevents"
	"github.com/block/schemabot/pkg/changeevents/sqspublisher"
	"github.com/block/schemabot/pkg/cmd/cliname"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/engine/spirit"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/schemabot/pkg/ratelimit"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/secrets"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/spirit/pkg/dbconn"
	"go.yaml.in/yaml/v3"
)

// DefaultGitHubCheckName is the base GitHub Check Run name used when a
// deployment does not configure a custom name.
const DefaultGitHubCheckName = "SchemaBot"

var configIdentifierPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// ServerConfig holds the server-side SchemaBot configuration.
// It is loaded from the YAML in SCHEMABOT_CONFIG, or from the file named by
// SCHEMABOT_CONFIG_FILE.
type ServerConfig struct {
	// ChangeEvents asynchronously reports selected operation and apply lifecycle events.
	ChangeEvents    []changeevents.Destination `yaml:"change_events,omitempty"`
	SQSChangeEvents []sqspublisher.Destination `yaml:"sqs_change_events,omitempty"`

	liveDatabases *liveDatabaseRegistry

	// ExperimentalStrataEnabled permits experimental Strata registrations and
	// setup guidance. This server-only opt-in defaults to false.
	ExperimentalStrataEnabled bool `yaml:"experimental-strata-enabled,omitempty"`

	// Storage configures SchemaBot's internal storage database.
	// If not specified, falls back to the STORAGE_DSN environment variable,
	// then to MYSQL_DSN (legacy name, honored for every dialect).
	Storage StorageConfig `yaml:"storage"`

	// Auth configures API authentication. When Type is empty or "none" (the
	// default), authentication is disabled and all requests are allowed,
	// unchanged from deployments without this config.
	Auth AuthConfig `yaml:"auth"`

	// GitHub configures a single GitHub App for webhook-driven schema changes.
	// Mutually exclusive with Apps. If neither is set, the webhook endpoint
	// is not registered.
	GitHub GitHubConfig `yaml:"github"`

	// Apps configures multiple GitHub Apps for webhook-driven schema changes
	// in multi-tenant deployments (e.g. one App per GitHub org). The map key
	// is a stable logical name for the App; per-repo routing references this
	// name via RepoConfig.GitHubApp. Mutually exclusive with GitHub.
	//
	// Every entry in Repos MUST set GitHubApp to one of the keys in this map.
	Apps map[string]GitHubAppConfig `yaml:"apps,omitempty"`

	// TernDeployments maps lowercase deployment names to Tern gRPC endpoints
	// per lowercase environment name. These names are storage identity keys
	// compared byte-wise across storage dialects. Use "default" for
	// single-deployment setups.
	TernDeployments TernConfig `yaml:"tern_deployments"`

	// Databases contains registered database configurations per environment.
	// Map keys are lowercase database names used as storage identity keys and
	// schema-directory routing keys. Identity keys are compared byte-wise across
	// storage dialects and are validated rather than rewritten.
	Databases map[string]DatabaseConfig `yaml:"databases"`

	// TargetResolver configures how a data-plane server (one started with
	// GRPC_PORT set, so it exposes the gRPC listener) resolves an opaque
	// execution target to a connection. It is distinct from the
	// control-plane Databases routing table: the data plane receives a target
	// over gRPC and resolves it here, rather than routing logical database names.
	TargetResolver TargetResolverConfig `yaml:"target_resolver,omitempty"`

	// Repos holds per-repository configuration.
	Repos map[string]RepoConfig `yaml:"repos"`

	// PRCommandAuthorization controls which GitHub users may run SchemaBot
	// apply/apply-confirm PR comment commands. When disabled, existing OSS/local
	// behavior is preserved.
	PRCommandAuthorization PRCommandAuthorizationConfig `yaml:"pr_command_authorization,omitempty"`

	// Freeze configures environment freezes: who besides the deployment
	// write groups may set and lift them.
	Freeze FreezeConfig `yaml:"freeze,omitempty"`

	// ReviewPolicy controls whose PR approvals satisfy the review gate before
	// apply/apply-confirm proceeds.
	ReviewPolicy ReviewPolicyConfig `yaml:"review_policy,omitempty"`

	// SupportChannel adds an optional help link to GitHub PR comments posted by
	// SchemaBot so PR authors know where to ask operators for help.
	SupportChannel SupportChannelConfig `yaml:"support_channel,omitempty"`

	// AgentHint is optional free-form guidance appended to plan comments as an
	// HTML comment — invisible on the rendered PR, but delivered verbatim to
	// AI agents, which read comment bodies as raw markdown through the API.
	// Deployments use it to point agents at the preferred way to drive
	// SchemaBot (for example, a skill or internal tool to install).
	AgentHint string `yaml:"agent_hint,omitempty"`

	// CLIName is the tool name the CLI command hints in SchemaBot's PR
	// comments start with, such as "acme schemabot" when operators run the
	// CLI through a wrapper. It is the server-side counterpart of the CLI's
	// --cli-name flag and takes the same value. Commands a PR author comments
	// on the PR keep "schemabot", the bot's trigger word. Read it through
	// HintCLIName, which applies the default.
	CLIName string `yaml:"cli_name,omitempty"`

	// DefaultReviewers are GitHub teams/users required to review schema changes.
	DefaultReviewers []string `yaml:"default_reviewers"`

	// AllowedEnvironments restricts which environments this SchemaBot instance handles.
	// When set, the instance only processes commands for listed environments and uses
	// the GitHub Checks API to verify prior environments owned by other instances.
	// When empty or nil, all environments are allowed.
	AllowedEnvironments []string `yaml:"allowed_environments"`

	// Tenant optionally names this isolated SchemaBot instance for PR command
	// routing. When a PR comment includes `--tenant <name>`, only the instance
	// with the same configured tenant responds. The value is not persisted on
	// plans or applies; it only decides whether this webhook delivery is owned by
	// the current process.
	Tenant string `yaml:"tenant,omitempty"`

	// EnvironmentOrder defines the server-owned promotion order. Defaults to
	// staging before production.
	EnvironmentOrder []string `yaml:"environment_order"`

	// Drivers is the number of concurrent operator drivers that claim and drive
	// applies. Each driver independently polls for claimable work with FOR
	// UPDATE SKIP LOCKED queries to prevent races. Defaults to DefaultDrivers.
	Drivers int `yaml:"drivers"`

	// MaxDriversPerApply caps how many operation leases a single apply may hold
	// at once across the whole deployment. Without a cap, one wide fan-out
	// claims every driver on the plane and holds them for as long as its slowest
	// operation runs, so no other database's work — and no control request — can
	// be picked up until it finishes.
	//
	// Size it against this deployment's pods x Drivers: too high and it bounds
	// nothing, too low and a sharded fan-out drives only a few operations at a
	// time. The cap applies to starting new operations only; recovering a
	// crashed operation and consuming stop/cancel requests are never capped.
	// Defaults to storage.DefaultMaxDriversPerApply.
	MaxDriversPerApply int `yaml:"max_drivers_per_apply,omitempty"`

	// MetricsPort is the TCP port of the dedicated HTTP listener serving
	// Prometheus metrics at /metrics. Metrics are served on their own listener —
	// not on the main API port — so scrapers can reach them without traversing
	// the API port's transport security (for example a service mesh proxy
	// terminating mutual TLS on the API port). Defaults to DefaultMetricsPort.
	// Read via MetricsListenPort.
	MetricsPort int `yaml:"metrics_port,omitempty"`

	// RequirePassingChecks blocks apply when non-SchemaBot PR checks are not
	// passing. When enabled (default), SchemaBot verifies that all other checks
	// (CI, linters, security scans) have passed before executing a schema
	// change. Completed checks are ignored only when their conclusion is
	// "success", "neutral", or "skipped"; every other conclusion blocks apply.
	// SchemaBot's own checks are excluded from the evaluation.
	//
	// Defaults to true when not configured (nil = enabled).
	RequirePassingChecks *bool `yaml:"require_passing_checks"`

	// RequiredChecks narrows the PR checks gate to named checks when any of
	// those checks are present in the PR check statuses. When empty, all
	// non-SchemaBot checks are evaluated.
	RequiredChecks []string `yaml:"required_checks"`

	// RespondToUnscoped controls whether this instance responds to commands
	// that are not scoped to a specific environment. In multi-instance
	// deployments where each repo has multiple GitHub Apps installed, set
	// this to false on all but one instance to prevent duplicate responses.
	//
	// Unscoped commands (only respond when true):
	//   - help          (usage instructions)
	//   - invalid/unknown commands (e.g., "schemabot foobar")
	//
	// Scoped commands (always processed based on allowed_environments):
	//   - plan           (env-scoped, or plans only allowed environments)
	//   - apply          (env-scoped via -e flag)
	//   - apply-confirm  (env-scoped via -e flag)
	//   - rollback       (scoped to an apply ID)
	//   - stop/start     (scoped to an apply ID)
	//   - cutover        (scoped to an apply ID)
	//
	// Defaults to true (respond to all commands). On a repository with an
	// aggregate role, participants never answer these commands and the leader
	// serving the first environment in the promotion order always answers them,
	// whatever this says. Only a leader that does not serve that environment
	// follows it: setting it to false tells that leader another leader answers.
	RespondToUnscoped *bool `yaml:"respond_to_unscoped"`

	// SkipUnrequiredBranches skips plans, applies, and Check Runs on PRs whose
	// final target is neither the repository's default branch nor a branch
	// that requires a SchemaBot check. Off by default: SchemaBot serves PRs
	// into every branch. Turn it on after granting the GitHub App the
	// Administration: read permission and auditing which branches require
	// SchemaBot checks.
	SkipUnrequiredBranches bool `yaml:"skip_unrequired_branches,omitempty"`

	// PendingDrops configures the pending drops quarantine for MySQL and
	// PostgreSQL databases. When enabled, DROP TABLE statements move the table
	// into the _pending_drops database on MySQL, or into a quarantine schema of
	// its own on PostgreSQL, instead of dropping it. The control plane's pending
	// drops drivers drop a copy once the retention period expires. The
	// quarantine is off by default: enable it only on a deployment whose
	// control plane expires its copies, because a quarantine nothing empties
	// grows on the target server forever.
	PendingDrops PendingDropsConfig `yaml:"pending_drops,omitempty"`

	// BranchReconcile configures the reaper pass that finds PlanetScale
	// branches SchemaBot created and no apply will resume or delete, and
	// reclaims them. It is off by default.
	BranchReconcile BranchReconcileConfig `yaml:"branch_reconcile,omitempty"`

	// StorageRetention configures the background pass that deletes old rows
	// from SchemaBot's own storage tables. It is off by default, and when
	// enabled it only logs what it would delete until dry_run is set false.
	StorageRetention StorageRetentionConfig `yaml:"storage_retention,omitempty"`

	// Spirit overrides the Spirit engine's default run settings for every
	// MySQL database this server drives directly. Unset fields keep the
	// engine defaults (see pkg/engine/spirit), so the block is only needed
	// to deviate — for example to change how old a checkpoint may be and still
	// be resumed. A database's own metadata entry for the same key wins over
	// this server-level value.
	Spirit SpiritConfig `yaml:"spirit,omitempty"`

	// retiredServerKeys holds the top-level keys earlier releases accepted and
	// this one ignores with a startup warning.
	retiredServerKeys `yaml:",inline"`

	// DirectExecution is the server-wide direct execution policy. It applies
	// to every MySQL database this server plans and applies, including the
	// ones a data plane resolves through its target resolver, which carry no
	// per-database config at all. A database environment's own
	// direct_execution block replaces this policy whole rather than merging
	// field by field, so an override can never enable direct execution while
	// inheriting a size bound stated somewhere else, and an override that
	// disables it is a complete opt out. Unset, the default policy applies
	// (see defaultDirectExecution): enabled, bounded by the table's data and
	// index footprint. Set enabled: false to leave refused statements blocked
	// on the databases this server plans. A control plane forwards its policy
	// with every plan, and the server that runs the statement uses it in place
	// of its own, so an opt-out stated only on a server that executes plans
	// sent by a control plane is overridden.
	DirectExecution *DirectExecutionConfig `yaml:"direct_execution,omitempty"`

	// PlanetScale configures process-wide behavior for the Vitess engine's
	// connections to PlanetScale-compatible endpoints. It applies to every
	// Vitess database this server drives, unlike the per-database tls block,
	// which only covers statically registered databases.
	PlanetScale PlanetScaleConfig `yaml:"planetscale,omitempty"`

	// Postgres configures process-wide behavior for every PostgreSQL database
	// this server drives directly.
	Postgres PostgresConfig `yaml:"postgres,omitempty"`

	// RateLimits bounds how fast callers may spend the API's expensive read
	// endpoints. It is on by default with budgets well above what an
	// interactive operator or a well-behaved service reaches; see
	// RateLimitsConfig for the shape and defaults.
	RateLimits RateLimitsConfig `yaml:"rate_limits,omitempty"`

	// DeleteUnactionedPlanComments selects the plan comment retirement policy
	// for every repository this server manages. Unset or true uses the
	// delete-based policy: a superseded plan comment no apply ever acted on is
	// deleted from the PR timeline (its storage row survives for triage), and
	// a superseded comment an apply acted on is minimized so the record stays
	// expandable. False keeps the minimize-based policy: superseded unactioned
	// comments are minimized and comments an apply acted on stay fully
	// expanded.
	//
	// "Unactioned" means no apply ran from the comment's head, and none ran
	// at a later head while the comment was still the plan the PR showed for
	// the apply's environment — it says nothing about human engagement.
	// Deletion is irreversible where minimizing is not: the comment's
	// reactions are lost and any permalink to it (in chat, tickets, or other
	// PRs) breaks, and the surviving storage row keeps the comment's
	// identifiers, not its rendered body.
	DeleteUnactionedPlanComments *bool `yaml:"delete_unactioned_plan_comments,omitempty"`
}

// RateLimitsConfig groups the per-endpoint request budgets.
type RateLimitsConfig struct {
	// Pull bounds POST /api/pull, which reads a database's live schema. One
	// pull fans out to a catalog read per namespace on the target, so an
	// unbounded caller loads the control plane and the database together.
	Pull EndpointRateLimitConfig `yaml:"pull,omitempty"`

	// ChecksInspect bounds GET /api/checks/inspect. Every inspection reads the
	// pull request and each expected Check Run from GitHub uncached, on the
	// same App installation SchemaBot publishes Check Runs through, so an
	// unbounded caller spends the quota the merge gate's own writes need.
	ChecksInspect CallerRateLimitConfig `yaml:"checks_inspect,omitempty"`
}

// CallerRateLimitConfig is the budget of an endpoint bounded per caller only.
// It has no per-target lane because what it protects is shared by every
// target, not owned by one.
type CallerRateLimitConfig struct {
	// Enabled controls enforcement for this endpoint. Defaults to true when
	// not configured (nil = enabled); set false to admit every request.
	Enabled *bool `yaml:"enabled"`

	// PerCaller bounds a single caller, keyed the same way as the pull
	// endpoint's per-caller lane.
	PerCaller RateLimitBudgetConfig `yaml:"per_caller,omitempty"`
}

// EndpointRateLimitConfig is one endpoint's budget. Each lane is enforced
// independently: a request must have budget in both to be served.
type EndpointRateLimitConfig struct {
	// Enabled controls enforcement for this endpoint. Defaults to true when
	// not configured (nil = enabled); set false to admit every request, which
	// is the escape hatch for a deployment whose legitimate traffic does not
	// fit the budgets.
	Enabled *bool `yaml:"enabled"`

	// PerCaller bounds a single authenticated caller, keyed by its subject
	// (an operator's identity, or a service caller's SPIFFE ID). This is what
	// keeps one runaway client from consuming the control plane's capacity.
	PerCaller RateLimitBudgetConfig `yaml:"per_caller,omitempty"`

	// PerTarget bounds a single database and environment, across all callers.
	// This is what protects the target database itself, whose load does not
	// care how many distinct clients produced it.
	PerTarget RateLimitBudgetConfig `yaml:"per_target,omitempty"`
}

// RateLimitBudgetConfig is a single token bucket's budget. A zero field takes
// the endpoint's default; a negative field is a configuration error.
type RateLimitBudgetConfig struct {
	// RequestsPerMinute is the sustained rate one key may spend.
	RequestsPerMinute int `yaml:"requests_per_minute,omitempty"`

	// Burst is how many requests one key may spend at once before the
	// sustained rate takes over.
	Burst int `yaml:"burst,omitempty"`
}

// PendingDropsConfig configures the pending drops quarantine for MySQL and
// PostgreSQL databases.
type PendingDropsConfig struct {
	// Enabled controls the quarantine.
	// Defaults to false when not configured (nil = disabled), so a DROP TABLE
	// executes as written.
	Enabled *bool `yaml:"enabled"`

	// CleanupEnabled is retired. It once turned off a background cleaner that
	// no longer exists: the control plane's drivers expire every copy it
	// records. Set to true it is ignored with a warning. Set to false on a
	// deployment whose expiry drops, it fails startup, since ignoring it would
	// drop copies the operator chose to keep.
	CleanupEnabled *bool `yaml:"cleanup_enabled"`

	// Retention is how long quarantined tables are kept before the control
	// plane's drivers drop them permanently, as a Go duration string (e.g.
	// "168h"). Defaults to 7 days, and may not be shorter than
	// MinPendingDropsRetention.
	Retention string `yaml:"retention,omitempty"`

	// DryRun makes the drivers log the tables they would drop without dropping
	// them. The quarantine itself is unaffected.
	DryRun bool `yaml:"dry_run,omitempty"`
}

// BranchReconcileConfig configures the branch reconcile pass for the
// PlanetScale databases this process executes against.
type BranchReconcileConfig struct {
	// Enabled starts the pass with the operator. Defaults to false.
	Enabled bool `yaml:"enabled,omitempty"`

	// Delete deletes the orphaned branches the pass finds. Defaults to false,
	// so an enabled pass only logs the branches it would delete.
	Delete bool `yaml:"delete,omitempty"`

	// Grace is how old a branch must be before the pass judges it, as a Go
	// duration string (e.g. "24h"). Defaults to 24 hours.
	Grace string `yaml:"grace,omitempty"`
}

// DefaultBranchReconcileGrace is the branch age the reconcile pass waits for
// when branch_reconcile.grace is not set.
const DefaultBranchReconcileGrace = 24 * time.Hour

// BranchReconcileGrace returns the configured grace period for the branch
// reconcile pass, or DefaultBranchReconcileGrace when it is not set.
func (c *ServerConfig) BranchReconcileGrace() (time.Duration, error) {
	if c.BranchReconcile.Grace == "" {
		return DefaultBranchReconcileGrace, nil
	}
	d, err := time.ParseDuration(c.BranchReconcile.Grace)
	if err != nil {
		return 0, fmt.Errorf("parse branch_reconcile.grace %q: %w", c.BranchReconcile.Grace, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("branch_reconcile.grace must be positive, got %q", c.BranchReconcile.Grace)
	}
	return d, nil
}

// StorageRetentionConfig configures the pass that deletes old rows from
// SchemaBot's own storage tables. Each table has its own retention key so a
// table can be added later without renaming any key that exists today.
type StorageRetentionConfig struct {
	// Enabled starts the pass with the operator. Defaults to false, because a
	// deleted row cannot be recovered and existing deployments keep every row
	// today.
	Enabled bool `yaml:"enabled,omitempty"`

	// DryRun makes an enabled pass count the rows it would delete and log the
	// count without deleting any. Defaults to true (nil = dry run), so turning
	// the pass on never deletes anything until the operator has read what a
	// pass would remove and sets this to false.
	DryRun *bool `yaml:"dry_run,omitempty"`

	// Interval is how often the pass runs, as a Go duration string (e.g. "1h").
	// Defaults to one hour and may not be shorter than
	// MinStorageRetentionInterval.
	Interval string `yaml:"interval,omitempty"`

	// BatchSize is how many rows one delete statement removes. Defaults to 500
	// and may not exceed MaxStorageRetentionBatchSize.
	BatchSize int `yaml:"batch_size,omitempty"`

	// WebhookEvents is how long a finished row stays in the webhook inbox, as a
	// Go duration string (e.g. "168h"). Defaults to 7 days. It may not be
	// shorter than MinStorageRetentionWebhookEvents, the 3 days GitHub keeps a
	// delivery redeliverable, or than a raised webhook reconcile window; see
	// serve.Build.
	WebhookEvents string `yaml:"webhook_events,omitempty"`

	// ApplyLogs is how long the log entries of a settled apply stay after the
	// apply completed, as a Go duration string (e.g. "2160h"). There is no
	// default: when it is not set, apply logs are never deleted, even with the
	// pass enabled.
	ApplyLogs string `yaml:"apply_logs,omitempty"`
}

const (
	// DefaultStorageRetentionInterval is how often the storage retention pass
	// runs when storage_retention.interval is not set. Retention is not
	// latency-sensitive, so a slow cadence loses nothing.
	DefaultStorageRetentionInterval = 1 * time.Hour

	// MinStorageRetentionInterval bounds storage_retention.interval from below,
	// so a value such as 1s typed for 1h cannot run an election, a scan of the
	// inbox, and a log line every second on every operator.
	MinStorageRetentionInterval = 1 * time.Minute

	// DefaultStorageRetentionBatchSize is how many rows one delete removes when
	// storage_retention.batch_size is not set.
	DefaultStorageRetentionBatchSize = 500

	// MaxStorageRetentionBatchSize bounds storage_retention.batch_size. A
	// batch is deleted by primary key, so its size is the length of the IN
	// list in one statement.
	MaxStorageRetentionBatchSize = 5000

	// DefaultStorageRetentionWebhookEvents is how long a finished webhook inbox
	// row is kept when storage_retention.webhook_events is not set.
	DefaultStorageRetentionWebhookEvents = 7 * 24 * time.Hour

	// MinStorageRetentionWebhookEvents bounds storage_retention.webhook_events
	// from below. It is how far back GitHub lets an operator redeliver a
	// webhook delivery: the inbox row is what makes a redelivery's side effects
	// run at most once (AV-7), so a shorter window would let a redelivery of a
	// purged delivery run as a first delivery. It also clears what the webhook
	// reconciler reads with its default lookback; a raised lookback is checked
	// in serve.Build, which is where the lookback is resolved.
	//
	// Documented in docs/webhook-recovery.md (How a delivery moves through the inbox); update it in the same change.
	MinStorageRetentionWebhookEvents = 72 * time.Hour

	// MinStorageRetentionApplyLogs bounds storage_retention.apply_logs from
	// below. The missing-summary repair re-posts the summary of an apply that
	// settled within storage.MissingSummaryLookback, folding in its failure
	// log lines, so a shorter window would delete them before that reader is
	// done (AV-18).
	MinStorageRetentionApplyLogs = storage.MissingSummaryLookback
)

// StorageRetentionEnabled reports whether this process should run the storage
// retention pass. Defaults to false when not configured.
func (c *ServerConfig) StorageRetentionEnabled() bool {
	return c.StorageRetention.Enabled
}

// StorageRetentionDryRun reports whether the storage retention pass only counts
// what it would delete. Defaults to true when not configured.
func (c *ServerConfig) StorageRetentionDryRun() bool {
	return c.StorageRetention.DryRun == nil || *c.StorageRetention.DryRun
}

// StorageRetentionInterval returns how often the storage retention pass runs,
// falling back to the default when not configured.
func (c *ServerConfig) StorageRetentionInterval() (time.Duration, error) {
	interval, err := parsePositiveDuration("storage_retention.interval", c.StorageRetention.Interval, DefaultStorageRetentionInterval)
	if err != nil {
		return 0, err
	}
	if interval < MinStorageRetentionInterval {
		return 0, fmt.Errorf("storage_retention.interval must be at least %s, got %q", MinStorageRetentionInterval, c.StorageRetention.Interval)
	}
	return interval, nil
}

// StorageRetentionWebhookEvents returns how long a finished webhook inbox row
// is kept, falling back to the default when not configured, and refuses a
// window shorter than MinStorageRetentionWebhookEvents. The caller that knows
// a raised webhook reconcile lookback checks the window against it too.
func (c *ServerConfig) StorageRetentionWebhookEvents() (time.Duration, error) {
	window, err := parsePositiveDuration("storage_retention.webhook_events", c.StorageRetention.WebhookEvents, DefaultStorageRetentionWebhookEvents)
	if err != nil {
		return 0, err
	}
	if window < MinStorageRetentionWebhookEvents {
		return 0, fmt.Errorf("storage_retention.webhook_events is %s, shorter than the %s GitHub keeps a delivery redeliverable. "+
			"A redelivery of a purged delivery would run its side effects again. Set storage_retention.webhook_events to at least %s",
			window, MinStorageRetentionWebhookEvents, MinStorageRetentionWebhookEvents)
	}
	return window, nil
}

// StorageRetentionApplyLogs returns how long the log entries of a settled apply
// are kept, and whether a window is set. There is no default window: when
// storage_retention.apply_logs is not set it reports false and apply logs are
// never purged. A window shorter than MinStorageRetentionApplyLogs is refused.
func (c *ServerConfig) StorageRetentionApplyLogs() (time.Duration, bool, error) {
	if c.StorageRetention.ApplyLogs == "" {
		return 0, false, nil
	}
	window, err := parsePositiveDuration("storage_retention.apply_logs", c.StorageRetention.ApplyLogs, 0)
	if err != nil {
		return 0, false, err
	}
	if window < MinStorageRetentionApplyLogs {
		return 0, false, fmt.Errorf("storage_retention.apply_logs is %s, shorter than the %s the missing-summary repair still reads an apply's failure log lines for. "+
			"Set storage_retention.apply_logs to at least %s",
			window, MinStorageRetentionApplyLogs, MinStorageRetentionApplyLogs)
	}
	return window, true, nil
}

// StorageRetentionBatchSize returns how many rows one purge delete removes,
// falling back to the default when not configured.
func (c *ServerConfig) StorageRetentionBatchSize() (int, error) {
	size := c.StorageRetention.BatchSize
	switch {
	case size == 0:
		return DefaultStorageRetentionBatchSize, nil
	case size < 0:
		return 0, fmt.Errorf("storage_retention.batch_size must be positive, got %d", size)
	case size > MaxStorageRetentionBatchSize:
		return 0, fmt.Errorf("storage_retention.batch_size must be at most %d, got %d", MaxStorageRetentionBatchSize, size)
	}
	return size, nil
}

// validateStorageRetention checks every storage_retention value the pass reads.
// It does not check webhook_events against the webhook reconcile window,
// because that window depends on a process environment variable the config
// does not carry; serve.Build checks it where both are known.
func (c *ServerConfig) validateStorageRetention() error {
	if !c.StorageRetentionEnabled() {
		return nil
	}
	if _, err := c.StorageRetentionInterval(); err != nil {
		return err
	}
	if _, err := c.StorageRetentionBatchSize(); err != nil {
		return err
	}
	if _, err := c.StorageRetentionWebhookEvents(); err != nil {
		return err
	}
	if _, _, err := c.StorageRetentionApplyLogs(); err != nil {
		return err
	}
	return nil
}

// parsePositiveDuration parses a Go duration config value that must be
// positive, returning fallback when the value is empty.
func parsePositiveDuration(key, value string, fallback time.Duration) (time.Duration, error) {
	if value == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s %q: %w", key, value, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %q", key, value)
	}
	return d, nil
}

// SupportChannelConfig configures an optional support destination shown in
// GitHub PR comments posted by SchemaBot.
type SupportChannelConfig struct {
	Name string `yaml:"name,omitempty"`
	URL  string `yaml:"url,omitempty"`
}

// Enabled reports whether support channel footer rendering is configured.
func (c SupportChannelConfig) Enabled() bool {
	return c.Name != "" && c.URL != ""
}

// PendingDropsEnabled reports whether the pending drops quarantine is enabled.
// Defaults to false when not configured.
//
// Quarantine and expiry are one feature, and a deployment gets both or
// neither. Defaulting the quarantine on would make every deployment rename
// dropped tables into a schema on the target server, and an embedder that
// never runs the pending drops drivers would accumulate them with nothing
// scheduled to remove them. Off by default makes turning the quarantine on a
// deliberate statement that this deployment expires its own copies.
func (c *ServerConfig) PendingDropsEnabled() bool {
	return c.PendingDrops.Enabled != nil && *c.PendingDrops.Enabled
}

// PendingDropsExpiry reports what this deployment does with an expired copy a
// control plane recorded, on any target it executes against, as one of the
// tern.PendingDropsCleanup values: off when the quarantine is off, dry run when
// it is configured, and otherwise drops.
func (c *ServerConfig) PendingDropsExpiry() string {
	switch {
	case !c.PendingDropsEnabled():
		return tern.PendingDropsCleanupOff
	case c.PendingDrops.DryRun:
		return tern.PendingDropsCleanupDryRun
	default:
		return tern.PendingDropsCleanupDrops
	}
}

// retiredCleanupKeepsCopies reports whether the config still sets the retired
// pending_drops.cleanup_enabled to false on a deployment whose expiry drops.
// The key once kept that deployment from dropping any copy, so ignoring it
// would quietly turn the operator's choice to keep copies into drops.
func (c *ServerConfig) retiredCleanupKeepsCopies() bool {
	cleanup := c.PendingDrops.CleanupEnabled
	return cleanup != nil && !*cleanup && c.PendingDropsExpiry() == tern.PendingDropsCleanupDrops
}

// PendingDropsRetention returns the configured retention for quarantined
// tables, falling back to the default when not configured.
func (c *ServerConfig) PendingDropsRetention() (time.Duration, error) {
	if c.PendingDrops.Retention == "" {
		return pendingdrops.DefaultRetention, nil
	}
	d, err := time.ParseDuration(c.PendingDrops.Retention)
	if err != nil {
		return 0, fmt.Errorf("parse pending_drops.retention %q: %w", c.PendingDrops.Retention, err)
	}
	if d < MinPendingDropsRetention {
		return 0, fmt.Errorf("pending_drops.retention must be at least %s, got %q", MinPendingDropsRetention, c.PendingDrops.Retention)
	}
	return d, nil
}

// MinPendingDropsRetention bounds pending_drops.retention from below. Drivers
// look for expired copies once per PendingDropsClaimInterval, so the poll must
// not be longer than this minimum: a shorter retention would expire no copy
// sooner. The minimum is its own value, not the poll's, so changing the poll
// never rejects a retention that a deployment already runs with. A retention
// this short lets a test watch a copy expire; a deployment keeps a retention
// long enough for an operator to notice a wrong drop and restore it.
const MinPendingDropsRetention = time.Minute

// Default pull budgets, sized to what a pull actually costs.
//
// The two lanes bound very different amounts of work, so they are not sized
// alike. The control plane does little per pull: decode, resolve the route,
// forward one RPC per namespace, marshal the response. The target does the real
// work, and it scales with the schema rather than with the request: a
// connection opened and torn down per namespace, one SHOW CREATE TABLE per
// table, and at DETAILED detail a handful of information_schema scans that walk
// every table's metadata. A five-table database costs almost nothing; a
// thousand-table one costs a thousand round trips. So the per-caller lane is
// generous and the per-target lane is the conservative one.
//
// Both are set where no legitimate use reaches them while a loop still trips
// them by orders of magnitude: a client stuck retrying issues hundreds of
// requests a second, not two. The point is to stop a runaway, not to pace work.
//
// Because a request count is a proxy for a cost that varies by ~100x across the
// fleet, a deployment whose targets carry unusually large schemas should lower
// per_target rather than raise it: the same request rate buys far more
// introspection there.
const (
	defaultPullPerCallerRequestsPerMinute = 600
	defaultPullPerCallerBurst             = 120
	defaultPullPerTargetRequestsPerMinute = 120
	defaultPullPerTargetBurst             = 30
)

// OperationsAtOnce is how many operations of one apply this server's drivers
// run at once: max_drivers_per_apply, or storage.DefaultMaxDriversPerApply
// when it is unset. A nil config reads as the default.
func (c *ServerConfig) OperationsAtOnce() int {
	configured := 0
	if c != nil {
		configured = c.MaxDriversPerApply
	}
	return storage.BuildOptions(storage.WithMaxDriversPerApply(configured)).MaxDriversPerApply
}

// PullRateLimitEnabled reports whether the pull endpoint enforces its request
// budgets. Defaults to true when not configured.
func (c *ServerConfig) PullRateLimitEnabled() bool {
	return c.RateLimits.Pull.Enabled == nil || *c.RateLimits.Pull.Enabled
}

// PullPerCallerRateLimit returns the per-caller budget for the pull endpoint,
// with unset fields filled from the defaults.
func (c *ServerConfig) PullPerCallerRateLimit() ratelimit.Config {
	return c.RateLimits.Pull.PerCaller.resolve(defaultPullPerCallerRequestsPerMinute, defaultPullPerCallerBurst)
}

// PullPerTargetRateLimit returns the per-target budget for the pull endpoint,
// with unset fields filled from the defaults.
func (c *ServerConfig) PullPerTargetRateLimit() ratelimit.Config {
	return c.RateLimits.Pull.PerTarget.resolve(defaultPullPerTargetRequestsPerMinute, defaultPullPerTargetBurst)
}

// The check inspection's default budget is sized against the GitHub App
// installation's REST quota rather than against SchemaBot's own capacity: each
// inspection costs one pull request read plus at least one Check Run read per
// expected check name, all uncached, on the installation the merge gate writes
// Check Runs through.
//
// The budget bounds one caller on one server process, not the installation:
// every replica admits the configured rate on its own, and every admitted
// inspection draws on the same installation quota. The most one caller can
// spend per hour, when its requests spread across every replica, is therefore
// approximately
//
//	replicas × 60 × requests_per_minute × (1 + check names)
//
// installation-authenticated GitHub calls when each lookup fits on one page,
// where check names is the number the deployment publishes for the repository.
// That ceiling is what requests_per_minute is sized against. A caller's own
// cost is its request rate × (1 + check names) on any number of replicas, and
// a caller that stays on one replica is refused there once it outpaces
// requests_per_minute and has spent its burst. Pagination multiplies the Check
// Run reads, the initial burst adds inspections above the sustained rate, and
// every inspection resolves a fresh installation client, adding
// app-authenticated calls that count against the App rather than the
// installation. Deployments running more replicas, publishing more check
// names, or observing deep Check Run histories should lower
// requests_per_minute.
const (
	defaultChecksInspectPerCallerRequestsPerMinute = 6
	defaultChecksInspectPerCallerBurst             = 10
)

// ChecksInspectRateLimitEnabled reports whether the check inspection enforces
// its request budget. Defaults to true when not configured.
func (c *ServerConfig) ChecksInspectRateLimitEnabled() bool {
	return c.RateLimits.ChecksInspect.Enabled == nil || *c.RateLimits.ChecksInspect.Enabled
}

// ChecksInspectPerCallerRateLimit returns the per-caller budget for the check
// inspection, with unset fields filled from the defaults.
func (c *ServerConfig) ChecksInspectPerCallerRateLimit() ratelimit.Config {
	return c.RateLimits.ChecksInspect.PerCaller.resolve(defaultChecksInspectPerCallerRequestsPerMinute, defaultChecksInspectPerCallerBurst)
}

// resolve fills unset fields from the given defaults. Validate rejects
// negative values, so by the time a budget is resolved a zero means "unset".
func (b RateLimitBudgetConfig) resolve(defaultRPM, defaultBurst int) ratelimit.Config {
	cfg := ratelimit.Config{RequestsPerMinute: b.RequestsPerMinute, Burst: b.Burst}
	if cfg.RequestsPerMinute == 0 {
		cfg.RequestsPerMinute = defaultRPM
	}
	if cfg.Burst == 0 {
		cfg.Burst = defaultBurst
	}
	return cfg
}

// validateRateLimits rejects budgets that cannot be honored. A negative value
// is a typo, not a way to disable enforcement: the limiter would treat it as
// disabled and silently admit everything, which is the opposite of what
// someone editing a rate limit downward intends. Disable with
// rate_limits.<endpoint>.enabled: false instead.
func validateRateLimits(cfg RateLimitsConfig) error {
	lanes := []struct {
		name   string
		budget RateLimitBudgetConfig
	}{
		{"rate_limits.pull.per_caller", cfg.Pull.PerCaller},
		{"rate_limits.pull.per_target", cfg.Pull.PerTarget},
		{"rate_limits.checks_inspect.per_caller", cfg.ChecksInspect.PerCaller},
	}
	for _, lane := range lanes {
		if lane.budget.RequestsPerMinute < 0 {
			return fmt.Errorf("%s.requests_per_minute must not be negative, got %d (omit it for the default, or set enabled: false to disable)", lane.name, lane.budget.RequestsPerMinute)
		}
		if lane.budget.Burst < 0 {
			return fmt.Errorf("%s.burst must not be negative, got %d (omit it for the default, or set enabled: false to disable)", lane.name, lane.budget.Burst)
		}
	}
	return nil
}

// SpiritConfig overrides the Spirit engine's default run settings. Each field
// maps to an engine metadata key (see spirit.SettingsFromMetadata); values set
// here are merged into every locally driven MySQL database's metadata unless
// the database sets the same key itself.
type SpiritConfig struct {
	// CheckpointMaxAge bounds how old a Spirit checkpoint may be and still be
	// resumed, as a Go duration string (e.g. "72h"). Defaults to 3 days:
	// a copy stalled that long restarts cleanly instead of replaying days of
	// old binlogs.
	CheckpointMaxAge string `yaml:"checkpoint_max_age,omitempty"`
}

// SpiritMetadata validates the configured Spirit overrides and returns them as
// engine metadata entries, containing only the keys the config sets. Duration
// values must parse and be positive; a misconfigured override fails server
// construction instead of silently running applies with the defaults.
func (c *ServerConfig) SpiritMetadata() (map[string]string, error) {
	metadata := map[string]string{}
	if err := setSpiritDuration(metadata, spirit.MetadataCheckpointMaxAge, c.Spirit.CheckpointMaxAge); err != nil {
		return nil, err
	}
	return metadata, nil
}

// setSpiritDuration validates an optional spirit duration override and records
// it under the given metadata key. Empty values are skipped so the engine
// default applies.
func setSpiritDuration(metadata map[string]string, key, raw string) error {
	if raw == "" {
		return nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("parse spirit.%s %q: %w", key, raw, err)
	}
	if d <= 0 {
		return fmt.Errorf("spirit.%s must be positive, got %q", key, raw)
	}
	metadata[key] = raw
	return nil
}

// GitHubConfig configures the GitHub App used for webhook-driven schema changes.
type GitHubConfig struct {
	// AppID is the GitHub App's numeric ID.
	// Supports secret references: env:VAR, file:/path, secretsmanager:name#key.
	// Falls back to GITHUB_APP_ID environment variable.
	AppID string `yaml:"app-id"`

	// PrivateKey is the PEM-encoded private key for the GitHub App.
	// Supports secret references: env:VAR, file:/path, secretsmanager:name#key.
	PrivateKey string `yaml:"private-key"`

	// WebhookSecret is the HMAC secret for validating webhook signatures.
	// Supports secret references: env:VAR, file:/path, secretsmanager:name#key.
	WebhookSecret string `yaml:"webhook-secret"`

	// RetiredAppID, RetiredPrivateKey and RetiredWebhookSecret parse the
	// first release's underscore spellings of app-id, private-key and
	// webhook-secret. Ignoring them would start a server without the App
	// credentials they name, so a config that sets one fails startup and says
	// to rename it. Nothing reads their values.
	RetiredAppID         string `yaml:"app_id,omitempty"`
	RetiredPrivateKey    string `yaml:"private_key,omitempty"`
	RetiredWebhookSecret string `yaml:"webhook_secret,omitempty"`

	// PreviousWebhookSecret is the webhook secret being rotated out. While it
	// is set, a delivery signed with it is accepted as well as one signed with
	// WebhookSecret, so deliveries are not refused in the window between
	// deploying the new secret and changing it on GitHub. Remove it once
	// GitHub signs with the new secret. Requires WebhookSecret. Supports
	// secret references: env:VAR, file:/path, secretsmanager:name#key.
	PreviousWebhookSecret string `yaml:"previous-webhook-secret,omitempty"`

	// RepoWebhookSecret is the HMAC secret for validating repository-level
	// webhook deliveries (registered directly on a repo, as opposed to the
	// App's own webhook). When set, the handler additionally accepts
	// repository-targeted deliveries verified against this secret and resolves
	// the App's installation per repo, since such deliveries carry no
	// installation id in the payload. Leave empty to disable repo-webhook
	// dispatch (the default). Supports secret references: env:VAR, file:/path,
	// secretsmanager:name#key.
	RepoWebhookSecret string `yaml:"repo-webhook-secret,omitempty"`

	// PreviousRepoWebhookSecret is the repo-webhook secret being rotated out,
	// accepted alongside RepoWebhookSecret the same way PreviousWebhookSecret
	// is accepted alongside WebhookSecret. Requires RepoWebhookSecret.
	// Supports secret references: env:VAR, file:/path, secretsmanager:name#key.
	PreviousRepoWebhookSecret string `yaml:"previous-repo-webhook-secret,omitempty"`

	// CheckName is the base name for aggregate GitHub Check Runs published by
	// this App. Environment-scoped deployments append the environment in
	// parentheses, for example "SchemaBot (staging)".
	CheckName string `yaml:"check-name,omitempty"`

	// TrustedCheckAppSlugs lists the GitHub App slugs of sibling SchemaBot
	// deployments whose Check Runs this deployment trusts, in addition to its
	// own App. This is chain-level shared configuration: every deployment in
	// a promotion chain should carry the same complete list of the chain's
	// App slugs (its own included, which is harmless), like environment_order.
	//
	// The list feeds two gates. The promotion gate only accepts a prior
	// environment's aggregate Check Run from a trusted App, so a deployment
	// that verifies a prior environment owned by a different GitHub App must
	// trust that App or the gate fails closed and blocks applies. The
	// require_passing_checks gate classifies trusted Apps' checks as SchemaBot
	// checks rather than external CI, so a sibling's aggregate sitting at
	// action_required (expected before its environment applies) does not block
	// this deployment's applies. Check Runs from Apps not in this list (and
	// not this deployment's own App) never satisfy SchemaBot gates.
	TrustedCheckAppSlugs []string `yaml:"trusted-check-app-slugs,omitempty"`

	// PromotionCheckName overrides the aggregate Check Run base name the
	// promotion gate looks for when verifying a prior environment owned by
	// another deployment. By default the gate queries its own check-name base
	// scoped to the prior environment (for example "SchemaBot (staging)").
	// When several scoped deployments promote from one shared
	// prior-environment deployment that publishes under a different base name,
	// set this to that deployment's check-name so the gate queries the Check
	// Run that actually exists on the commit. The prior environment is still
	// appended in parentheses. The owning deployment's App slug must also be
	// listed in trusted-check-app-slugs, or the gate rejects its Check Run and
	// blocks every apply.
	PromotionCheckName string `yaml:"promotion-check-name,omitempty"`

	// QuotaReserve is the number of core REST API requests each App
	// installation holds back for check runs, pull request reads, comments,
	// and other merge-gating work. One installation's hourly quota is shared
	// by every pull request in every repository it serves, so once GitHub
	// reports this many or fewer requests remaining, SchemaBot stops reading
	// schema files and trees for plans until the quota resets, and keeps the
	// rest for Check Runs. Zero (the default) disables the reserve. Must not
	// be negative.
	QuotaReserve int64 `yaml:"quota-reserve,omitempty"`
}

// CheckRunNameBase returns the configured aggregate GitHub Check Run base name.
func (g GitHubConfig) CheckRunNameBase() string {
	name := strings.TrimSpace(g.CheckName)
	if name == "" {
		return DefaultGitHubCheckName
	}
	return name
}

// PromotionCheckRunNameBase returns the aggregate Check Run base name the
// promotion gate queries when a prior environment is owned by another
// deployment: promotion-check-name when configured, otherwise this
// deployment's own check-name base.
func (g GitHubConfig) PromotionCheckRunNameBase() string {
	name := strings.TrimSpace(g.PromotionCheckName)
	if name == "" {
		return g.CheckRunNameBase()
	}
	return name
}

// Configured reports whether the GitHub App's credentials resolve. It is the
// boolean form of ResolveCredentials for callers that only need to know whether
// GitHub is on; a caller that must tell an App that is not configured from one
// whose credentials are unavailable or malformed uses ResolveCredentials.
func (g *GitHubConfig) Configured() bool {
	_, err := g.ResolveCredentials()
	switch {
	case err == nil:
		return true
	case errors.Is(err, ErrGitHubAppNotConfigured):
		slog.Info("GitHub App not configured — skipping GitHub setup")
	default:
		slog.Warn("GitHub App credentials not usable — skipping GitHub setup", "error", err)
	}
	return false
}

// GitHubAppCredentials is what a GitHub App's config resolves to: the App ID
// and the private key material, read once from wherever the config points.
type GitHubAppCredentials struct {
	AppID      int64
	PrivateKey string
}

// ErrGitHubAppNotConfigured reports a GitHub App with neither an App ID nor a
// private key: the deployment runs without GitHub.
var ErrGitHubAppNotConfigured = errors.New("no GitHub App is configured")

// ErrGitHubAppCredentialsUnavailable reports a GitHub App whose credentials
// are declared but cannot be used yet: a secret reference that does not
// resolve, a private key without an App ID or the reverse, or a key that
// resolves to nothing. The credentials may arrive later, so the App is
// treated as off rather than as misconfigured.
var ErrGitHubAppCredentialsUnavailable = errors.New("GitHub App credentials are not available")

// ErrInvalidGitHubAppID marks an app ID that resolved to a value that cannot
// be an App ID: non-numeric, negative, or out of range. It is a configuration
// error, distinct from an app ID that is not configured at all (unset or the
// placeholder 0) or whose secret reference cannot be resolved yet.
var ErrInvalidGitHubAppID = errors.New("invalid GitHub App ID")

// ResolveCredentials resolves the App ID and private key together, each read
// once, and classifies the outcome so a caller can tell the three ways an App
// is not usable apart:
//   - ErrGitHubAppNotConfigured: no App ID and no private key are set.
//   - ErrGitHubAppCredentialsUnavailable (wrapped): credentials are declared
//     but do not resolve to a usable pair yet.
//   - ErrInvalidGitHubAppID (wrapped): the App ID resolved to a value that
//     cannot be an App ID (non-numeric, negative, or out of range).
func (g *GitHubConfig) ResolveCredentials() (GitHubAppCredentials, error) {
	appID, err := g.ResolveAppID()
	if err != nil {
		if errors.Is(err, ErrInvalidGitHubAppID) {
			return GitHubAppCredentials{}, err
		}
		return GitHubAppCredentials{}, fmt.Errorf("%w: %w", ErrGitHubAppCredentialsUnavailable, err)
	}
	switch {
	case appID == 0 && g.PrivateKey == "":
		return GitHubAppCredentials{}, ErrGitHubAppNotConfigured
	case appID == 0:
		return GitHubAppCredentials{}, fmt.Errorf("%w: private-key is set but app-id is empty", ErrGitHubAppCredentialsUnavailable)
	case g.PrivateKey == "":
		return GitHubAppCredentials{}, fmt.Errorf("%w: app-id is set but private-key is missing", ErrGitHubAppCredentialsUnavailable)
	}
	privateKey, err := g.ResolvePrivateKey()
	if err != nil {
		return GitHubAppCredentials{}, fmt.Errorf("%w: resolve private-key: %w", ErrGitHubAppCredentialsUnavailable, err)
	}
	if privateKey == "" {
		return GitHubAppCredentials{}, fmt.Errorf("%w: private-key resolved to empty", ErrGitHubAppCredentialsUnavailable)
	}
	return GitHubAppCredentials{AppID: appID, PrivateKey: privateKey}, nil
}

// ResolveAppID resolves the app ID from config (supports secret references),
// falling back to GITHUB_APP_ID env var. Surrounding whitespace is trimmed,
// since mounted secrets and env vars commonly carry a trailing newline.
//
// It returns 0 and a nil error when no app ID is configured: the value is
// unset, resolves to empty, or is 0, which GitHub never issues and which the
// deployment templates seed as the placeholder before an App exists. It
// returns an error when the secret reference cannot be resolved, and an error
// wrapping ErrInvalidGitHubAppID when the resolved value is not a non-negative
// integer. The error names the setting it was read from, never the value.
func (g *GitHubConfig) ResolveAppID() (int64, error) {
	const fallbackEnvVar = "GITHUB_APP_ID"
	setting := "app-id"
	if g.AppID == "" {
		setting = fallbackEnvVar
	}
	resolved, err := secrets.Resolve(g.AppID, fallbackEnvVar)
	if err != nil {
		return 0, fmt.Errorf("resolve %s: %w", setting, err)
	}
	resolved = strings.TrimSpace(resolved)
	if resolved == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(resolved, 10, 64)
	if err != nil {
		// strconv's error quotes the input; keep only its cause so the
		// resolved value never reaches a log line or startup error.
		cause := err
		if numErr, ok := errors.AsType[*strconv.NumError](err); ok {
			cause = numErr.Err
		}
		return 0, fmt.Errorf("%s must be a positive integer, or 0 for no App: %w (%w)", setting, ErrInvalidGitHubAppID, cause)
	}
	if n < 0 {
		return 0, fmt.Errorf("%s must be a positive integer, or 0 for no App: %w", setting, ErrInvalidGitHubAppID)
	}
	return n, nil
}

// ResolvePrivateKey resolves the private key value using the secrets resolver.
func (g *GitHubConfig) ResolvePrivateKey() (string, error) {
	return secrets.Resolve(g.PrivateKey, "")
}

// ResolveWebhookSecret resolves the webhook secret value using the secrets resolver.
func (g *GitHubConfig) ResolveWebhookSecret() (string, error) {
	return secrets.Resolve(g.WebhookSecret, "")
}

// ResolveRepoWebhookSecret resolves the repository-level webhook HMAC secret,
// supporting env:/file:/secretsmanager: references. Empty when repo-webhook
// dispatch is not configured.
func (g *GitHubConfig) ResolveRepoWebhookSecret() (string, error) {
	return secrets.Resolve(g.RepoWebhookSecret, "")
}

// ResolvePreviousWebhookSecret resolves the webhook secret being rotated out.
// Empty only when no rotation is configured; a configured reference that
// resolves to nothing, such as an unset environment variable, is an error, so
// a rotation deploy never starts without the old secret it promised to accept.
func (g *GitHubConfig) ResolvePreviousWebhookSecret() (string, error) {
	return resolveConfiguredPreviousSecret("previous-webhook-secret", g.PreviousWebhookSecret)
}

// ResolvePreviousRepoWebhookSecret resolves the repo-webhook secret being
// rotated out, with the same rule as ResolvePreviousWebhookSecret.
func (g *GitHubConfig) ResolvePreviousRepoWebhookSecret() (string, error) {
	return resolveConfiguredPreviousSecret("previous-repo-webhook-secret", g.PreviousRepoWebhookSecret)
}

func resolveConfiguredPreviousSecret(key, ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	secret, err := secrets.Resolve(ref, "")
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", key, err)
	}
	if secret == "" {
		return "", fmt.Errorf("%s is set but resolved to an empty value. Set it to the secret being rotated out, or remove it", key)
	}
	return secret, nil
}

// validatePreviousWebhookSecrets refuses a previous secret configured without
// the secret it is being rotated to, which would leave the old secret as the
// only one accepted.
func (g *GitHubConfig) validatePreviousWebhookSecrets(scope string) error {
	if g.PreviousWebhookSecret != "" && g.WebhookSecret == "" {
		return fmt.Errorf("%s: previous-webhook-secret is set but webhook-secret is not. Set webhook-secret to the new secret", scope)
	}
	if g.PreviousRepoWebhookSecret != "" && g.RepoWebhookSecret == "" {
		return fmt.Errorf("%s: previous-repo-webhook-secret is set but repo-webhook-secret is not. Set repo-webhook-secret to the new secret", scope)
	}
	return nil
}

// GitHubAppConfig is one entry in ServerConfig.Apps. It carries the same
// credentials as the single-App GitHubConfig and shares its resolution
// helpers. The enclosing map key is the App's stable logical name used by
// per-repo routing via RepoConfig.GitHubApp.
type GitHubAppConfig = GitHubConfig

// StorageConfig configures SchemaBot's internal storage database.
type StorageConfig struct {
	// Database selects a separate database while retaining the DSN secret reference.
	Database string `yaml:"database,omitempty"`

	// DSN is the MySQL connection string for SchemaBot's internal database.
	// Can be a direct DSN or a reference (e.g., "env:MYSQL_DSN" to read from env var).
	DSN string `yaml:"dsn"`

	// DSNFrom builds the MySQL connection string from separate database config
	// and password references. It is mutually exclusive with DSN.
	DSNFrom *DSNFromConfig `yaml:"dsn_from,omitempty"`

	// SchemaDSN is the connection string used only to converge the storage
	// schema at startup and by the storage CLI. Optional: when unset the
	// schema is converged over DSN. Set it to keep DDL privileges off the
	// long-lived pool, so DSN can name a user that only reads and writes
	// rows. It must name the same server and database as DSN. Accepts the
	// same env:/file: references as DSN; Database applies to it too.
	SchemaDSN string `yaml:"schema_dsn,omitempty"`

	// Dialect selects the database family of SchemaBot's internal storage
	// database: "mysql" (the default when unset) or "postgres". It routes
	// schema bootstrapping, connection handling, and the storage
	// implementation together, so the whole storage stack always agrees on
	// the dialect. Unknown values fail startup rather than falling back to
	// the MySQL flow.
	Dialect string `yaml:"dialect,omitempty"`

	// AllowDestructiveSchemaChanges permits EnsureSchema to execute destructive
	// DDL (DROP TABLE, or an ALTER TABLE containing DROP COLUMN) when converging
	// the storage schema at startup. Default false: destructive statements are
	// refused and skipped — a mixed ALTER TABLE is split so its additive
	// clauses still execute (clauses that cannot run without a refused clause,
	// such as the ADD PRIMARY KEY half of a primary-key change, are refused
	// with it) — while the remaining non-destructive statements still apply
	// and startup proceeds. This keeps an older binary — starting during a rolling
	// deploy or rollback — from destroying tables or columns a newer binary's
	// schema added. Set true only when intentionally removing storage tables or
	// columns, after every running pod is on a binary whose embedded schema no
	// longer declares them.
	AllowDestructiveSchemaChanges bool `yaml:"allow_destructive_schema_changes,omitempty"`

	// Pool tunes SchemaBot's internal storage connection pool. Every field is
	// optional; each falls back to a built-in default that preserves the prior
	// hardcoded behavior when left unset.
	Pool StoragePoolConfig `yaml:"pool,omitempty"`
}

// Storage connection-pool defaults. These reproduce the values that were
// previously hardcoded in the server build path, so an unset pool config
// behaves exactly as before.
const (
	// DefaultStorageMaxIdleConns sizes the idle pool to cover the per-pod
	// background concurrency so idle connections stay pooled instead of being
	// closed and reopened every poll tick. Go's driver default of 2 is smaller
	// than that concurrency, so idle connections returned by the durable
	// webhook drivers (4 × 1 s poll), operator drivers (4 × 10 s poll), and
	// background monitors were closed and reopened on nearly every tick,
	// producing constant CONNECT/DISCONNECT churn (visible as paired entries in
	// the MySQL audit log). 10 keeps those connections warm.
	DefaultStorageMaxIdleConns = 10

	// DefaultStorageConnMaxLifetime proactively retires connections before
	// MySQL's wait_timeout (default 28800s) to avoid "invalid connection"
	// errors when the pool hands out a stale connection.
	DefaultStorageConnMaxLifetime = 5 * time.Minute

	// DefaultStorageConnMaxIdleTime discards connections that have sat idle
	// this long, complementing the lifetime cap for connections that are
	// rarely reused.
	DefaultStorageConnMaxIdleTime = 3 * time.Minute
)

// StoragePoolConfig tunes the database/sql connection pool and driver dial
// timeout for SchemaBot's internal storage database. Durations are Go duration
// strings (e.g. "5m", "30s"). Zero/empty fields fall back to defaults; an
// unset MaxOpenConns leaves the pool unbounded (the database/sql default) and
// an unset ConnectTimeout leaves the driver's own dial behavior unchanged.
type StoragePoolConfig struct {
	// MaxIdleConns caps the number of idle connections kept in the pool.
	// Unset (0) uses DefaultStorageMaxIdleConns.
	MaxIdleConns int `yaml:"max_idle_conns,omitempty"`

	// MaxOpenConns caps the total number of open connections (the max pool
	// size). Unset (0) leaves the pool unbounded, matching database/sql's
	// default.
	MaxOpenConns int `yaml:"max_open_conns,omitempty"`

	// ConnMaxLifetime is the maximum age of a pooled connection before it is
	// retired. Unset uses DefaultStorageConnMaxLifetime.
	ConnMaxLifetime string `yaml:"conn_max_lifetime,omitempty"`

	// ConnMaxIdleTime is the maximum time a connection may sit idle before it
	// is retired. Unset uses DefaultStorageConnMaxIdleTime.
	ConnMaxIdleTime string `yaml:"conn_max_idle_time,omitempty"`

	// ConnectTimeout bounds how long a single connection attempt (the TCP dial
	// plus handshake) may take. It maps to the go-sql-driver `timeout` DSN
	// parameter and does not bound query execution. Unset leaves the driver
	// default (no explicit dial timeout).
	ConnectTimeout string `yaml:"connect_timeout,omitempty"`
}

// MaxIdleConnsOrDefault returns the configured idle-pool cap or the default
// when unset.
func (p StoragePoolConfig) MaxIdleConnsOrDefault() int {
	if p.MaxIdleConns > 0 {
		return p.MaxIdleConns
	}
	return DefaultStorageMaxIdleConns
}

// ConnMaxLifetimeOrDefault returns the configured connection lifetime or the
// default when unset. It assumes the value has already passed validation.
func (p StoragePoolConfig) ConnMaxLifetimeOrDefault() time.Duration {
	return parseDurationOrDefault(p.ConnMaxLifetime, DefaultStorageConnMaxLifetime)
}

// ConnMaxIdleTimeOrDefault returns the configured idle timeout or the default
// when unset. It assumes the value has already passed validation.
func (p StoragePoolConfig) ConnMaxIdleTimeOrDefault() time.Duration {
	return parseDurationOrDefault(p.ConnMaxIdleTime, DefaultStorageConnMaxIdleTime)
}

// ConnectTimeoutOrZero returns the configured dial timeout, or zero when unset,
// meaning "leave the driver default". It assumes the value has already passed
// validation.
func (p StoragePoolConfig) ConnectTimeoutOrZero() time.Duration {
	return parseDurationOrDefault(p.ConnectTimeout, 0)
}

// parseDurationOrDefault parses a Go duration string, returning def when the
// string is empty or unparseable. Callers validate values at config load, so a
// parse failure here only happens on an already-rejected config.
func parseDurationOrDefault(s string, def time.Duration) time.Duration {
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}

// Validate rejects out-of-range or malformed pool settings at config load so a
// typo fails fast instead of silently reverting to a default at runtime.
func (p StoragePoolConfig) Validate(context string) error {
	if p.MaxIdleConns < 0 {
		return fmt.Errorf("%s pool.max_idle_conns %d must not be negative", context, p.MaxIdleConns)
	}
	if p.MaxOpenConns < 0 {
		return fmt.Errorf("%s pool.max_open_conns %d must not be negative", context, p.MaxOpenConns)
	}
	if p.MaxOpenConns > 0 && p.MaxIdleConns > 0 && p.MaxIdleConns > p.MaxOpenConns {
		return fmt.Errorf("%s pool.max_idle_conns %d must not exceed pool.max_open_conns %d", context, p.MaxIdleConns, p.MaxOpenConns)
	}
	if err := validatePositiveDuration(context, "pool.conn_max_lifetime", p.ConnMaxLifetime); err != nil {
		return err
	}
	if err := validatePositiveDuration(context, "pool.conn_max_idle_time", p.ConnMaxIdleTime); err != nil {
		return err
	}
	if err := validatePositiveDuration(context, "pool.connect_timeout", p.ConnectTimeout); err != nil {
		return err
	}
	return nil
}

// validatePositiveDuration accepts an empty value (meaning "use the default")
// and otherwise requires a parseable, strictly positive Go duration.
func validatePositiveDuration(context, field, value string) error {
	if value == "" {
		return nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("%s %s %q is not a valid duration: %w", context, field, value, err)
	}
	if d <= 0 {
		return fmt.Errorf("%s %s %q must be positive (omit it to use the default)", context, field, value)
	}
	return nil
}

// DSNFromConfig configures a DSN assembled from separate secret values: a Go
// MySQL driver DSN for MySQL-family databases (and for storage), or a libpq URL
// for a PostgreSQL database.
type DSNFromConfig struct {
	// ConfigRef is a secret reference containing database connection metadata.
	ConfigRef string `yaml:"config_ref"`

	// ConfigPaths selects fields from the referenced config document. Paths are
	// dot-separated YAML map keys and default to host, port, and database (dbname
	// for a PostgreSQL database).
	ConfigPaths DSNFromConfigPaths `yaml:"config_paths,omitempty"`

	// Username is the database user to include in the generated DSN.
	Username string `yaml:"username"`

	// PasswordRef is a secret reference containing the database user's password.
	PasswordRef string `yaml:"password_ref"`

	// Params are appended as MySQL DSN query parameters. For a PostgreSQL
	// database they are validate-only under the assembler's allowlist: the
	// libpq URL always carries sslmode=verify-full and nothing else.
	Params map[string]string `yaml:"params,omitempty"`
}

// DSNFromConfigPaths configures where to find connection fields in ConfigRef.
type DSNFromConfigPaths struct {
	Host string `yaml:"host,omitempty"`
	Port string `yaml:"port,omitempty"`
	// Database is the database name path for MySQL-family DSNs.
	Database string `yaml:"database,omitempty"`
	// DBName is the database name path for a PostgreSQL database, named as on
	// a target_resolver target's dsn_from so the two blocks read the same.
	DBName string `yaml:"dbname,omitempty"`
}

// TargetResolverConfig configures the data-plane connection resolver. Targets
// is the static target -> connection inventory: the "no inventory service"
// fallback. Etre is the dynamic backend that discovers targets by key at request
// time. Each is one pluggable backend behind the same resolver interface.
type TargetResolverConfig struct {
	Targets map[string]inventory.StaticTarget `yaml:"targets,omitempty"`
	// Etre lists one or more Etre-backed resolvers. A single entry resolves every
	// request directly; multiple entries compose into a per-type router (keyed by
	// each entry's database_type) so one data plane can serve several engines at
	// once and the request's database type selects among them.
	Etre []EtreConfig `yaml:"etre,omitempty"`
	// Overrides decorates discovery; it is not itself a backend.
	Overrides []inventory.TargetOverride `yaml:"overrides,omitempty"`
}

// Configured reports whether the data plane has any static target inventory.
func (c TargetResolverConfig) Configured() bool {
	return len(c.Targets) > 0
}

// Enabled reports whether any target-resolver backend is configured (static
// inventory or Etre). New backends are added here so callers stay correct.
func (c TargetResolverConfig) Enabled() bool {
	return c.Configured() || len(c.Etre) > 0
}

// StaticInventory returns the static inventory config for NewStaticResolver.
func (c TargetResolverConfig) StaticInventory() inventory.StaticConfig {
	return inventory.StaticConfig{Targets: c.Targets}
}

// EtreConfig configures the data-plane resolver backed by Etre: the Etre lookup
// that maps an opaque target to a cluster endpoint, plus the credentials for the
// assembled connection. It is the common-path dynamic resolver; the engine is
// selected by DatabaseType, and engine-specific knobs live in a per-engine block
// so the shared config carries no engine semantics.
type EtreConfig struct {
	// Addr is the Etre server address (supports secret refs, e.g. env:ETRE_ADDR).
	Addr string `yaml:"addr"`
	// DatabaseType selects the engine the resolver assembles connections for and
	// is required (no implicit default): "mysql" and "strata" read the MySQL
	// block; "vitess" reads the Vitess block; "postgres" reads the Postgres
	// block.
	DatabaseType string `yaml:"database_type"`
	// EntityType is the Etre entity type recording the target clusters.
	EntityType string `yaml:"entity_type"`
	// HTTP configures how Etre requests are transported, for deployments that
	// reach Etre through a local egress proxy or header-routed service mesh.
	// Optional; the default transport is used when unset.
	HTTP EtreHTTPConfig `yaml:"http,omitempty"`
	// TargetLabel is the Etre label the request's opaque target matches.
	TargetLabel string `yaml:"target_label"`
	// EnvLabel, when set, scopes the lookup to the request environment.
	EnvLabel string `yaml:"env_label,omitempty"`
	// EnvironmentMapping changes only the inventory env_label predicate. The
	// logical environment remains on plans, applies, credentials and schemas.
	// Unmapped environments use their request name; values are not recursive.
	EnvironmentMapping map[string]string `yaml:"environment_mapping,omitempty"`
	// Labels are fixed selector predicates added to every lookup (e.g. a region).
	Labels map[string]string `yaml:"labels,omitempty"`
	// AttributeFields are entity fields surfaced to the credential resolver.
	AttributeFields []string `yaml:"attribute_fields,omitempty"`
	// MySQL holds the MySQL engine knobs, read when DatabaseType is "mysql" or
	// "strata" (Strata is Aurora-backed and assembles its connection the same way).
	MySQL EtreMySQLConfig `yaml:"mysql,omitempty"`
	// Vitess holds the Vitess engine knobs, read when DatabaseType is "vitess".
	Vitess EtreVitessConfig `yaml:"vitess,omitempty"`
	// Postgres holds the PostgreSQL engine knobs, read when DatabaseType is
	// "postgres".
	Postgres EtrePostgresConfig `yaml:"postgres,omitempty"`
	// Credentials configures the credentials for the connection.
	Credentials EtreCredentialsConfig `yaml:"credentials"`
}

// EtreHTTPConfig configures the transport for Etre requests. Both fields are
// generic HTTP-client concerns, so a deployment behind any egress proxy or
// header-routing mesh can be expressed in config without engine code.
type EtreHTTPConfig struct {
	// UnixSocket, when set, dials this unix domain socket for every Etre request
	// instead of TCP (supports secret refs, e.g. env:EGRESS_SOCKET). Use it to
	// reach Etre through a local egress proxy; the request Host (from Addr) is
	// still sent so the proxy can route by host and Headers.
	UnixSocket string `yaml:"unix_socket,omitempty"`
	// Headers are added to every Etre request, for proxies/meshes that route by
	// request header. No header is sent unless configured here.
	Headers map[string]string `yaml:"headers,omitempty"`
}

// EtreMySQLConfig holds the MySQL-specific knobs for an Etre resolver: how to
// turn a resolved entity into a connection host.
type EtreMySQLConfig struct {
	// HostField is the entity field holding the connection host.
	HostField string `yaml:"host_field"`
	// DefaultPort is appended to the host when it has no port.
	DefaultPort string `yaml:"default_port,omitempty"`
}

// EtreVitessConfig holds the Vitess (PlanetScale) knobs for an Etre resolver:
// how to find the organization and reach the PlanetScale-compatible API.
type EtreVitessConfig struct {
	// OrganizationAttribute is the entity field holding the PlanetScale
	// organization. Defaults to "organization".
	OrganizationAttribute string `yaml:"organization_attribute,omitempty"`
	// DatabaseAttribute is the entity field holding the PlanetScale database
	// name. Defaults to "name". The requested target identifier stays an
	// arbitrary routing key; PlanetScale API calls address this name.
	DatabaseAttribute string `yaml:"database_attribute,omitempty"`
	// APIURL is the PlanetScale-compatible API base URL; a per-target override in
	// the credential secret takes precedence.
	APIURL string `yaml:"api_url,omitempty"`
	// HostField is the entity field holding the vtgate host used for SHOW
	// VITESS_MIGRATIONS progress. Optional: when unset (or the credentials carry
	// no MySQL username) the target is API-only and progress falls back to the
	// deploy-request state.
	HostField string `yaml:"host_field,omitempty"`
	// DefaultPort is appended to the vtgate host when it carries no port.
	DefaultPort string `yaml:"default_port,omitempty"`
}

// EtrePostgresConfig holds the PostgreSQL knobs for an Etre resolver: how to
// find the host, how to verify the server, and which role owns the tables the
// engine creates. The database a connection is made to comes from the
// credential secret, read as JSON {username, password, dbname} (the format AWS
// uses for RDS database secrets).
type EtrePostgresConfig struct {
	// HostField is the entity field holding the connection host.
	HostField string `yaml:"host_field"`
	// DefaultPort is appended to the host when it has no port.
	DefaultPort string `yaml:"default_port,omitempty"`
	// CARef selects the CA bundle the server certificate is verified against:
	// "embedded:rds-global" or "file:<absolute-path>". Optional for RDS
	// endpoints, which default to the embedded RDS bundle; required otherwise.
	CARef string `yaml:"ca_ref,omitempty"`
	// TableOwner is the role new tables are created as. Optional: empty creates
	// them as the connected role.
	TableOwner string `yaml:"table_owner,omitempty"`
}

// EtreCredentialsConfig configures credentials for an Etre-resolved target.
// Credentials never come from Etre. Type selects the backend; each backend is
// one pluggable implementation behind the same resolver interface, so the data
// plane is not coupled to any single secret store.
type EtreCredentialsConfig struct {
	// Type selects the credential backend: "secret_ref" (default) or "awssm".
	Type string `yaml:"type,omitempty"`

	// Username is the database user. For secret_ref it is a literal username. For
	// awssm it is optional: when set, it is a template (over {target} and
	// {attribute} placeholders, e.g. "{app}_ddl") and the fetched secret is treated
	// as the plain-text password instead of a JSON payload. On both backends it
	// must be unset for engines that decode the secret themselves (vitess,
	// postgres), because the secret names the user; setting it fails resolver
	// construction rather than being ignored.
	// PasswordRef (secret_ref) is a password secret reference (env:, file:,
	// secretsmanager:, or a literal), optionally carrying a {target} placeholder.
	Username    string `yaml:"username,omitempty"`
	PasswordRef string `yaml:"password_ref,omitempty"`

	// awssm backend: read a secret from AWS Secrets Manager. By default it is parsed
	// as a JSON {username, password} payload (or, for engines like Vitess, a token
	// decoded by the assembler); set Username to instead derive the user from entity
	// attributes and treat the secret as a plain-text password. SecretName may carry
	// {target} and {attribute} placeholders to locate per-target or per-cluster
	// secrets. RoleARN is optional: when set, the backend assumes a per-target role
	// (carrying an {account} placeholder) so one data plane can read secrets across
	// accounts, and AccountAttribute names the entity attribute holding the target's
	// AWS account id (defaults to aws_account_id); when empty, secrets are read from
	// the caller's own account. ExternalID is an optional STS external id used only
	// with RoleARN.
	//
	// Region is the data plane's home region, and is required: roles are assumed
	// through STS there, and a target's secret is read there unless its cluster
	// is in one of ReachableRegions. RegionAttribute names the entity attribute
	// holding the region of each target's cluster (e.g. "aws_region"); with
	// ReachableRegions set, a target whose entity has no value for it, or one
	// that is not a region name, fails resolution. ReachableRegions lists the other regions whose Secrets Manager
	// this data plane can call, all in Region's AWS partition, and requires
	// RegionAttribute: a target whose cluster is in one of them has its secret
	// read there, and every other target's secret is read in Region, so it must
	// be replicated there.
	//
	// SecretsManagerEndpoints maps a region to the Secrets Manager endpoint URL
	// to call there, for a data plane that reaches Secrets Manager through a
	// private endpoint (such as an interface VPC endpoint) instead of the public
	// regional one. Each key must be Region or one of ReachableRegions, and each
	// value an https URL naming only a host. A region without an entry uses the
	// default endpoint.
	Region                  string            `yaml:"region,omitempty"`
	RegionAttribute         string            `yaml:"region_attribute,omitempty"`
	ReachableRegions        []string          `yaml:"reachable_regions,omitempty"`
	SecretsManagerEndpoints map[string]string `yaml:"secrets_manager_endpoints,omitempty"`
	RoleARN                 string            `yaml:"role_arn,omitempty"`
	ExternalID              string            `yaml:"external_id,omitempty"`
	SecretName              string            `yaml:"secret_name,omitempty"`
	AccountAttribute        string            `yaml:"account_attribute,omitempty"`
}

// DatabaseConfig holds configuration for a registered database.
type DatabaseConfig struct {
	// Type is "mysql", "postgres", "vitess", or "strata" (requires server opt-in).
	Type string `yaml:"type"`

	// App optionally names the application this database belongs to. Databases
	// sharing an app value form one application and can be targeted together by
	// app-scoped PR comment commands (`--app <name>`), which expand to every
	// database declaring that app. Values are lowercase alphanumeric with
	// interior hyphens (e.g. "billing-service").
	App string `yaml:"app,omitempty"`

	// Environments contains per-environment configuration. Map keys are
	// lowercase environment names used as storage identity keys and compared
	// byte-wise across storage dialects.
	Environments map[string]EnvironmentConfig `yaml:"environments"`

	// EnvironmentOrder optionally overrides the server-wide environment_order
	// for this database's promotion gating. Databases promote through different
	// environment sequences (one may run qa → sandbox → production while
	// another runs qa → staging → production), and a single server-wide order
	// cannot express both. When set it replaces the server order entirely for
	// this database: a PR apply to an environment in this list requires a
	// successful SchemaBot check for every earlier entry, and environments the
	// database does not promote through simply do not appear. When empty, the
	// server-wide environment_order applies.
	EnvironmentOrder []string `yaml:"environment_order,omitempty"`

	// AllowedRepos restricts which trusted GitHub PR repositories may manage
	// this database. Values are exact owner/repo names. A literal "*" allows
	// any trusted repo.
	AllowedRepos []string `yaml:"allowed_repos,omitempty"`

	// AllowedDirs restricts which trusted GitHub PR repo-relative schema
	// directories may manage this database. Values match the directory itself
	// and descendants. A literal "*" allows any trusted schema directory.
	AllowedDirs []string `yaml:"allowed_dirs,omitempty"`

	// OperatorTeams are GitHub teams whose members may run mutating PR comment
	// commands for this database when PR command authorization is enabled.
	OperatorTeams []string `yaml:"operator_teams,omitempty"`

	// OperatorUsers are GitHub users who may run mutating PR comment commands
	// for this database when PR command authorization is enabled.
	OperatorUsers []string `yaml:"operator_users,omitempty"`

	// CommandApps are GitHub App slugs whose comments may run PR commands for
	// this database, such as a deploy gate's test App. SchemaBot otherwise
	// ignores every comment from an App. A listed App runs commands only for
	// this database and only from repositories the database accepts, whether
	// or not PR command authorization is enabled, and its approval never
	// counts toward the review gate. A slug may not be one of this
	// deployment's trusted-check-app-slugs, whose comments are SchemaBot's own.
	CommandApps []string `yaml:"command_apps,omitempty"`

	// OperatorGroups are forwarded identity groups (see auth.forward_auth)
	// whose members may run mutating direct API/CLI operations against this
	// database only, in the instance-wide environments listed in
	// auth.forward_auth.operator_environments. This is the CLI/API-door
	// counterpart of OperatorTeams: GitHub teams and forwarded groups are
	// different identity domains with different verification, so they are
	// deliberately separate fields. Setting this is the per-database opt-in
	// for scoped write; a database without it stays admin-only
	// (auth.forward_auth.write_groups). Requires auth type "forward_auth" and
	// a non-empty auth.forward_auth.operator_environments.
	//
	// These are server-instance values owned by the platform operator — they
	// must never move into repo-editable configuration, where a database team
	// could grant themselves direct write with a self-merged PR.
	OperatorGroups []string `yaml:"operator_groups,omitempty"`

	// ControlGroups are forwarded identity groups (see auth.forward_auth)
	// whose members may run the control commands (stop, start, cutover,
	// cancel, release, revert and skip-revert) from the direct API/CLI
	// against this database only, in every environment the database has.
	// These commands act on an apply that was already reviewed and approved,
	// so the grant carries no plan or apply access and needs no
	// auth.forward_auth.operator_environments entry. Two of them still reach
	// further than a stop: release lets a rollout paused after a failed
	// deployment go on to its remaining deployments, and skip-revert gives up
	// the revert window for good. Members also get the read tier. The grant
	// needs a verified identity, so the loopback break-glass lane never uses
	// it. Requires auth type "forward_auth".
	//
	// Like OperatorGroups, these are server-instance values owned by the
	// platform operator, never repo-editable configuration.
	ControlGroups []string `yaml:"control_groups,omitempty"`

	// ReviewPolicy opts this database into the review gate on this server
	// instance when the instance-wide review_policy leaves it off. It can
	// only add the gate, never remove it.
	ReviewPolicy DatabaseReviewPolicyConfig `yaml:"review_policy,omitempty"`
}

// DatabaseReviewPolicyConfig configures the review gate for one database.
type DatabaseReviewPolicyConfig struct {
	// Enabled turns on the review gate for this database's applies on this
	// server instance, even when review_policy.enabled is false. Who can
	// approve still comes from the instance-wide review_policy: its admins,
	// repo admins, this database's operators, and CODEOWNERS when included.
	Enabled bool `yaml:"enabled,omitempty"`

	// RequireReapproval overrides review_policy.require_reapproval for this
	// database, in either direction. Unset, the database follows the
	// instance-wide value. Setting it needs the review gate on for the
	// database.
	RequireReapproval *bool `yaml:"require_reapproval,omitempty"`
}

// PRCommandAuthorizationConfig configures actor authorization for mutating
// SchemaBot GitHub PR comment commands (apply, stop, cutover, rollback,
// unlock, and their confirmation variants), and for user-issued plan
// commands that resolve to a configured database.
type PRCommandAuthorizationConfig struct {
	// Enabled turns on fail-closed actor authorization for mutating PR
	// commands.
	Enabled bool `yaml:"enabled,omitempty"`

	// AdminTeams are GitHub teams whose members may run mutating PR commands
	// for any configured database.
	AdminTeams []string `yaml:"admin_teams,omitempty"`

	// AdminUsers are GitHub users who may run mutating PR commands for any
	// configured database.
	AdminUsers []string `yaml:"admin_users,omitempty"`
}

// ReviewPolicyConfig configures the PR review gate.
type ReviewPolicyConfig struct {
	// Enabled turns on the review gate before apply/apply-confirm.
	Enabled bool `yaml:"enabled,omitempty"`

	// AdminTeams are GitHub teams whose approvals satisfy the review gate for
	// any configured database.
	AdminTeams []string `yaml:"admin_teams,omitempty"`

	// AdminUsers are GitHub users whose approvals satisfy the review gate for
	// any configured database.
	AdminUsers []string `yaml:"admin_users,omitempty"`

	// IncludeDatabaseOperators allows configured database operator_teams and
	// operator_users to satisfy the review gate. Defaults to true.
	IncludeDatabaseOperators *bool `yaml:"include_database_operators,omitempty"`

	// IncludeCodeowners allows matching CODEOWNERS approvals to satisfy the
	// review gate. Defaults to false.
	IncludeCodeowners bool `yaml:"include_codeowners,omitempty"`

	// RequireReapproval decides whether an approval on an earlier commit
	// still counts after the PR's schema change differs from the one it
	// reviewed. True makes SchemaBot compare the commits and require a new
	// approval when they differ. False or unset, the default, keeps every
	// authorized approval counting until the reviewer withdraws it or GitHub
	// dismisses it. A database's own review_policy.require_reapproval
	// overrides it.
	RequireReapproval *bool `yaml:"require_reapproval,omitempty"`
}

// EnvironmentConfig holds per-environment database configuration.
type EnvironmentConfig struct {
	resolvedLocalDSN string

	// DSN is the database connection string for local mode.
	// Can be a direct DSN or a reference to a secret (e.g., "env:MYSQL_DSN").
	DSN string `yaml:"dsn"`

	// DSNFrom builds the database connection string for local mode from separate
	// database config and password references, in the format the database's
	// type connects with. It is mutually exclusive with DSN.
	DSNFrom *DSNFromConfig `yaml:"dsn_from,omitempty"`

	// TableOwner is the role new tables are created as on a local DSN
	// environment. PostgreSQL only. Optional: empty creates them as the
	// connected role. An environment routed to a target sets it on the target
	// instead.
	TableOwner string `yaml:"table_owner,omitempty"`

	// Target is the opaque Tern-facing target identifier for gRPC mode.
	// Mutually exclusive with Targets and with Deployments.
	Target string `yaml:"target,omitempty"`

	// Targets lists the Tern-facing target identifiers this environment
	// addresses through a single deployment, for a database that lives on more
	// than one target. Rollout follows the listed order. Mutually exclusive with
	// Target and with Deployments.
	//
	// Targets and Deployments both fan an environment out across several
	// members, and a member is identified by its deployment and target together
	// either way. They differ in what the fan-out means: the deployments of one
	// environment are meant to hold the same schema, so a difference between
	// them is drift to surface; the targets of one environment are each planned
	// on their own, so a difference between them is ordinary and is converged.
	//
	// An entry is a bare target name, or a mapping that also selects which of
	// the schema files' declared namespaces live on that target (see
	// TargetEntry).
	//
	// Example:
	//   deployment: region-a
	//   targets:
	//     - orders-001
	//     - target: orders-002
	//       namespaces: [orders_1]
	Targets []TargetEntry `yaml:"targets,omitempty"`

	// Deployment is the lowercase Tern deployment key for gRPC mode. Deployment
	// names are storage identity keys compared byte-wise across storage dialects.
	// Mutually exclusive with Deployments.
	Deployment string `yaml:"deployment,omitempty"`

	// Deployments maps a lowercase Tern deployment key to its per-deployment target
	// for multi-deployment environments. Each key MUST also appear in the
	// top-level tern_deployments map. Mutually exclusive with the scalar
	// Target/Deployment fields above. Deployment names are storage identity keys
	// compared byte-wise across storage dialects.
	//
	// Example:
	//   deployments:
	//     payments-a: { target: payments }
	//     payments-b: { target: payments }
	Deployments map[string]DeploymentTarget `yaml:"deployments,omitempty"`

	// DeploymentOrder defines the rollout order of the deployments map for this
	// environment, analogous to the server-wide EnvironmentOrder. When set it
	// must list every key in Deployments exactly once; ResolveDatabaseTargets
	// then returns deployments in this order. When empty, deployments resolve in
	// alphabetical key order. Only meaningful alongside a Deployments map.
	DeploymentOrder []string `yaml:"deployment_order,omitempty"`

	// CutoverPolicy controls how a multi-member rollout sequences the copy and
	// cutover phases of its members: the deployments of a Deployments map, or
	// the targets of a Targets list, in resolved order. "rolling" keeps the
	// rollout fully serial: a later member does not start until every earlier
	// member has completed. "barrier" lets later members run their copy phase
	// once earlier members reach the cutover barrier, while cutover itself
	// stays ordered. "parallel" starts every member's copy without waiting on
	// earlier members, up to the server's max_drivers_per_apply at once. Under
	// "barrier" and "parallel", deployments cut over strictly in order, each
	// once every earlier deployment has completed. The targets of one
	// deployment each become eligible to cut over as soon as their own copy is
	// ready, bounded by the server's max_drivers_per_apply. An earlier target
	// holds a later one only while it has failed, is retrying, or was stopped,
	// cancelled or reverted. Left unset, an environment
	// whose every member comes from a Targets list uses "parallel", and any
	// other, including a Deployments map that mixes Targets lists with single
	// targets, uses "rolling". Only meaningful alongside a Deployments map or a
	// Targets list.
	CutoverPolicy string `yaml:"cutover_policy,omitempty"`

	// OnFailure controls multi-member rollout continuation when a member
	// terminally fails. "halt" (the default, also used when unset) stops the
	// rollout — later members are not started. "continue" drops a
	// terminal-failed member as a blocker so the rollout attempts every member
	// instead of stopping at the first failure. "pause" holds the rollout after
	// a failure until a human releases it (via the release control op) so the
	// remaining members proceed; to abort instead, use the separate stop/cancel
	// control op. It governs only rollout continuation; the apply's pass/fail
	// verdict and the merge gate stay fail-closed on any failed member. Only
	// meaningful alongside a Deployments map or a Targets list.
	OnFailure string `yaml:"on_failure,omitempty"`

	// DirectExecution configures direct execution of ALTER statements that the
	// MySQL schema change engine refuses (e.g. table reshapes it cannot copy).
	// When enabled, a refused statement whose table is within the policy's
	// size bound runs verbatim as native MySQL DDL: it runs synchronously and
	// blocks writes to the table while it runs. Only
	// valid for MySQL databases: setting this block on any other database
	// type fails config validation, even when disabled, so a policy that can
	// never take effect is never silently carried in config.
	//
	// This block overrides the server-wide policy whole for this environment.
	// Unset, the server-wide policy applies; set and disabled, this
	// environment opts out of it.
	DirectExecution *DirectExecutionConfig `yaml:"direct_execution,omitempty"`

	// For PlanetScale/Vitess:
	// Organization is the PlanetScale organization name.
	// sadscan:disable kingfisher.planetscale.2
	Organization string `yaml:"organization,omitempty"`

	// Database is the PlanetScale database name, for a database registered
	// under an identifier that differs from its PlanetScale name. Empty means
	// the registered identifier is also the PlanetScale database name.
	Database string `yaml:"database,omitempty"`

	// TokenSecretRef is the reference to the PlanetScale API token secret.
	TokenSecretRef string `yaml:"token_secret_ref,omitempty"`

	// RevertWindowDuration is how long to keep the revert window open after a
	// PlanetScale deploy completes (e.g., "30m", "1h"). Defaults to 30m if empty.
	RevertWindowDuration string `yaml:"revert_window_duration,omitempty"`

	// APIURL is the PlanetScale API base URL (e.g., "http://localscale:8080").
	// DSN is the vtgate MySQL endpoint for schema queries and SHOW VITESS_MIGRATIONS.
	APIURL string `yaml:"api_url,omitempty"`

	// TLS is retired and ignored with a warning. It registered a named TLS
	// config for the SQL driver that no PlanetScale connection ever used, so
	// ignoring it changes no connection. Client certificates for PlanetScale
	// come from planetscale.mtls. Nothing reads its contents.
	TLS map[string]any `yaml:"tls,omitempty"`

	// HaltOnFailure is retired: on_failure replaced it. Set to true it named
	// the default and is ignored with a warning. Set to false it chose to keep
	// rolling out after a failed deployment, so startup fails and names
	// on_failure: continue.
	HaltOnFailure *bool `yaml:"halt_on_failure,omitempty"`
}

// DirectExecutionConfig configures direct execution of engine-refused ALTER
// statements as native MySQL DDL for one database environment.
type DirectExecutionConfig struct {
	// Enabled turns on direct execution for this environment.
	Enabled bool `yaml:"enabled"`

	// MaxTableRows bounds direct execution by the target table's row count:
	// a table whose estimated row count, confirmed by an exact bounded count,
	// is at or below this bound qualifies. Zero sets no row bound.
	MaxTableRows int64 `yaml:"max_table_rows,omitempty"`

	// MaxTableBytes bounds direct execution by the target table's data plus
	// index footprint as information_schema reports it: a whole number
	// followed by a binary unit (e.g. "100MiB"). A table whose estimated
	// footprint is at or below this bound qualifies. The figure is a
	// statistics estimate with no exact corroboration, so this bound can
	// approve a table that grew since its statistics were last sampled.
	//
	// Enabled requires exactly one of the two bounds, and setting both is
	// rejected even on a disabled policy. The bounds differ in strength, so a
	// policy chooses one rather than combining them: a second limit reads as
	// a ceiling, and no combination rule makes both readings true. A table
	// whose size cannot be determined is blocked.
	MaxTableBytes string `yaml:"max_table_bytes,omitempty"`

	// LockAcquisitionTimeout bounds how long each attempt of a direct
	// statement waits to acquire its locks, instead of queueing on the table's
	// lock indefinitely while all new table traffic stalls behind the queued
	// DDL. Each engine maps it to its native session lock timeout. On MySQL,
	// once the statement has waited 90% of the bound for the table's metadata
	// lock, it kills the transactions blocking it and retries, as Spirit does
	// for its own DDL; it never kills while it holds the lock and runs. A
	// blocker it does not kill (an explicit LOCK TABLES, or a transaction too
	// large to roll back safely) fails the apply with a retryable busy-table
	// error. A whole number of seconds (e.g. "10s").
	// Optional; the engine applies its default when omitted.
	LockAcquisitionTimeout string `yaml:"lock_acquisition_timeout,omitempty"`
}

// Validate ensures a configured direct execution policy is well-formed.
// Enabling direct execution requires exactly one of max_table_rows and
// max_table_bytes, so the size gate can never be accidentally unbounded. Every
// bound and the lock timeout are checked even while the policy is disabled, so
// a malformed value fails at startup rather than the first time someone
// enables the policy.
func (c *DirectExecutionConfig) Validate(context string) error {
	if c == nil {
		return nil
	}
	if c.MaxTableRows < 0 {
		return fmt.Errorf("%s direct_execution: max_table_rows is %d (must be positive, or omitted to set no row bound)", context, c.MaxTableRows)
	}
	maxBytes, err := c.maxTableBytes()
	if err != nil {
		return fmt.Errorf("%s direct_execution: %w", context, err)
	}
	if c.MaxTableRows != 0 && maxBytes != 0 {
		return fmt.Errorf("%s direct_execution sets both max_table_rows and max_table_bytes (set exactly one: max_table_rows is checked with an exact row count, max_table_bytes approves on the statistics estimate)", context)
	}
	if c.Enabled && c.MaxTableRows == 0 && maxBytes == 0 {
		return fmt.Errorf("%s enables direct_execution without a size bound (set max_table_rows or max_table_bytes)", context)
	}
	if _, err := c.lockAcquisitionTimeoutSeconds(); err != nil {
		return fmt.Errorf("%s direct_execution: %w", context, err)
	}
	return nil
}

// EngineMetadata resolves the policy into the engine metadata keys a
// data-plane client forwards with request credentials. An absent policy
// renders nothing; a configured block that is disabled renders the enabled
// key as false, so a consumer can tell an opt-out from a configuration that
// said nothing and does not overlay a server-wide grant onto it. Every client
// assembly path must build its direct execution metadata here, so the
// forwarded keys and fields cannot drift between paths.
func (c *DirectExecutionConfig) EngineMetadata() (map[string]string, error) {
	policy, err := c.Policy()
	if err != nil {
		return nil, err
	}
	return policy.EngineMetadata(), nil
}

// Policy resolves the configured policy into the resolved form the rest of
// the system carries it in: forwarded to the server that will run the
// statement, and recorded on the apply that statement belongs to.
//
// Nil means this block states nothing and resolves to no policy: a request
// carrying none leaves the executing server's own policy in force, which
// ServerConfig.ResolveDirectExecution fills with the default when that server
// states none. A configured block that is disabled is not nothing: it is an
// opt-out, and it resolves to a disabled policy so that it travels and
// overrides a grant the server that runs the statement holds of its own.
func (c *DirectExecutionConfig) Policy() (*storage.DirectExecutionPolicy, error) {
	if c == nil {
		return nil, nil
	}
	if !c.Enabled {
		return &storage.DirectExecutionPolicy{Enabled: false}, nil
	}
	maxBytes, err := c.maxTableBytes()
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution max_table_bytes: %w", err)
	}
	lockWaitSeconds, err := c.lockAcquisitionTimeoutSeconds()
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution lock_acquisition_timeout: %w", err)
	}
	return &storage.DirectExecutionPolicy{
		Enabled:                       true,
		MaxTableRows:                  c.MaxTableRows,
		MaxTableBytes:                 maxBytes,
		LockAcquisitionTimeoutSeconds: lockWaitSeconds,
	}, nil
}

// maxTableBytes parses the configured byte bound. Returns (0, nil) when the
// field is unset, leaving the row bound as the only size gate.
func (c *DirectExecutionConfig) maxTableBytes() (int64, error) {
	if c.MaxTableBytes == "" {
		return 0, nil
	}
	n, err := parseBinaryByteSize(c.MaxTableBytes)
	if err != nil {
		return 0, fmt.Errorf("max_table_bytes %q: %w", c.MaxTableBytes, err)
	}
	return n, nil
}

// binaryByteUnits are the units a configured byte size may be written in.
// Only binary units are accepted: "MB" means 1000² bytes to some readers and
// 1024² to others, and a safety bound must not depend on which one the
// author had in mind.
var binaryByteUnits = map[string]int64{
	"B":   1,
	"KiB": 1 << 10,
	"MiB": 1 << 20,
	"GiB": 1 << 30,
	"TiB": 1 << 40,
}

// byteSizePattern matches a whole number followed by a unit, optionally
// separated by one space: "100MiB", "100 MiB".
var byteSizePattern = regexp.MustCompile(`^([0-9]+) ?([A-Za-z]+)$`)

// parseBinaryByteSize parses a positive byte size written as a whole number
// and a binary unit (B, KiB, MiB, GiB, TiB) into bytes.
func parseBinaryByteSize(raw string) (int64, error) {
	m := byteSizePattern.FindStringSubmatch(raw)
	if m == nil {
		return 0, errors.New("must be a whole number followed by a unit, e.g. 100MiB")
	}
	multiplier, ok := binaryByteUnits[m[2]]
	if !ok {
		return 0, fmt.Errorf("unit %q is not one of B, KiB, MiB, GiB, TiB (decimal units such as MB are ambiguous and not accepted)", m[2])
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse number: %w", err)
	}
	if n <= 0 {
		return 0, errors.New("must be positive")
	}
	if n > math.MaxInt64/multiplier {
		return 0, errors.New("overflows a 64-bit byte count")
	}
	return n * multiplier, nil
}

// lockAcquisitionTimeoutSeconds parses the configured lock acquisition
// timeout into whole seconds. Returns (0, nil) when the field is unset,
// leaving the engine default in effect.
func (c *DirectExecutionConfig) lockAcquisitionTimeoutSeconds() (int64, error) {
	if c.LockAcquisitionTimeout == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(c.LockAcquisitionTimeout)
	if err != nil {
		return 0, fmt.Errorf("lock_acquisition_timeout %q is not a valid duration: %w", c.LockAcquisitionTimeout, err)
	}
	if d < time.Second {
		return 0, fmt.Errorf("lock_acquisition_timeout %q must be at least 1s", c.LockAcquisitionTimeout)
	}
	if d%time.Second != 0 {
		return 0, fmt.Errorf("lock_acquisition_timeout %q must be a whole number of seconds (engines apply the bound with second granularity)", c.LockAcquisitionTimeout)
	}
	return int64(d / time.Second), nil
}

type externalDatabaseEndpoint struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Database string `yaml:"database"`
}

// PlanetScaleConfig holds process-wide settings for the Vitess engine's
// connections to PlanetScale-compatible endpoints.
type PlanetScaleConfig struct {
	// MTLS holds certificate paths for mutual TLS on every MySQL connection
	// the Vitess engine opens (branch hosts and vtgates). When set, the server
	// registers the certificates with the Go MySQL driver at startup and fails
	// to start if any file is missing or unparseable, so a worker never
	// silently drives Vitess applies without the client identity the endpoint
	// requires.
	MTLS *PlanetScaleMTLSConfig `yaml:"mtls,omitempty"`
}

// PlanetScaleMTLSConfig holds certificate paths for mutual TLS with
// PlanetScale-compatible endpoints. All three paths are required: the config
// always presents a client identity.
type PlanetScaleMTLSConfig struct {
	// CABundle is the path to the CA certificate bundle (PEM) that verifies
	// the endpoint's server certificate.
	CABundle string `yaml:"ca_bundle"`

	// ClientCert is the path to the client certificate (PEM) presented to the
	// endpoint.
	ClientCert string `yaml:"client_cert"`

	// ClientKey is the path to the client private key (PEM).
	ClientKey string `yaml:"client_key"`
}

// PostgresConfig holds process-wide settings for the PostgreSQL engine.
type PostgresConfig struct {
	// NativeSafeTableSizeLimitBytes is the largest table on which the engine
	// will execute native-safe DDL whose cost scales with the table's existing
	// data. A concurrent index build is bounded by ConcurrentIndexMaxDuration
	// instead. When unset, postgres.DefaultNativeSafeTableSizeLimitBytes
	// applies.
	NativeSafeTableSizeLimitBytes *int64 `yaml:"native_safe_table_size_limit_bytes,omitempty"`

	// ConcurrentIndexMaxDuration bounds one CREATE INDEX CONCURRENTLY build.
	// When unset, postgres.DefaultConcurrentIndexMaxDuration applies.
	ConcurrentIndexMaxDuration string `yaml:"concurrent_index_max_duration,omitempty"`

	// ValidateMaxDuration bounds one VALIDATE CONSTRAINT scan, the step that
	// checks existing rows against a constraint added NOT VALID. When unset,
	// postgres.DefaultValidateMaxDuration applies.
	ValidateMaxDuration string `yaml:"validate_max_duration,omitempty"`

	// StatementTimeout bounds a single ordinary storage query on the
	// connections SchemaBot opens to its own PostgreSQL storage database: the
	// long-lived storage pool and the startup bootstrap's catalog reads. It
	// does not bound bootstrap DDL, which raises the budget per transaction to
	// a value derived from the convergence's own budget, and it does not bound the
	// bootstrap advisory-lock wait, which must be free to block. When unset,
	// DefaultPostgresStatementTimeout applies. "0" disables the budget
	// explicitly, for a deployment whose storage queries legitimately run
	// longer than any value worth defaulting to.
	StatementTimeout string `yaml:"statement_timeout,omitempty"`
}

// DefaultPostgresStatementTimeout bounds an ordinary storage query. Point
// lookups, small scans, and lease claims against SchemaBot's own tables sit far
// under it. The webhook inbox claim walk is the exception worth knowing about:
// it reads across retained terminal rows, so it grows until something purges
// them. The value exists mostly to displace an ambient one:
// with no budget set, SchemaBot runs under whatever the platform imposed at the
// role or database level, which hosted providers tune for API queries rather
// than for SchemaBot's workload.
const DefaultPostgresStatementTimeout = 30 * time.Second

// postgresStatementTimeoutLockHeadroom is how far above the apply target lock
// wait a configured budget must sit. A budget just above the wait already comes
// out the right way round on its own: the lock acquisition sets its lock_timeout
// in a separate statement and statement_timeout restarts for each statement, so
// both clocks start together on the acquisition itself and the shorter
// lock_timeout is always reached first. That ordering is a property of how the
// acquisition happens to be written rather than something it guarantees, so
// requiring real headroom keeps a deployment's budget from resting on it, or on
// whatever work a later change puts inside the acquisition's own statement.
const postgresStatementTimeoutLockHeadroom = 5 * time.Second

// MinPostgresStatementTimeout is the smallest budget a deployment may configure
// without disabling it outright.
const MinPostgresStatementTimeout = storage.ApplyTargetLockWait + postgresStatementTimeoutLockHeadroom

// NativeSafeTableSizeLimit returns the configured limit or its default.
func (c PostgresConfig) NativeSafeTableSizeLimit() int64 {
	if c.NativeSafeTableSizeLimitBytes == nil {
		return postgresengine.DefaultNativeSafeTableSizeLimitBytes
	}
	return *c.NativeSafeTableSizeLimitBytes
}

// ConcurrentIndexMaxDurationOrDefault returns the configured concurrent index bound.
func (c PostgresConfig) ConcurrentIndexMaxDurationOrDefault() time.Duration {
	return parseDurationOrDefault(c.ConcurrentIndexMaxDuration, postgresengine.DefaultConcurrentIndexMaxDuration)
}

// ValidateMaxDurationOrDefault returns the configured constraint validation bound.
func (c PostgresConfig) ValidateMaxDurationOrDefault() time.Duration {
	return parseDurationOrDefault(c.ValidateMaxDuration, postgresengine.DefaultValidateMaxDuration)
}

// StatementTimeoutOrDefault returns the configured storage statement budget or
// its default. A configured "0" returns zero, meaning the budget is explicitly
// disabled — callers pass that through to postgresconn, which writes
// statement_timeout=0 rather than inheriting the platform's value. It assumes
// the value has already passed validation.
func (c PostgresConfig) StatementTimeoutOrDefault() time.Duration {
	return parseDurationOrDefault(c.StatementTimeout, DefaultPostgresStatementTimeout)
}

// validateEngineDuration checks a duration the engine hands the server as a
// statement_timeout: it must parse, be positive, and fit the server timer's
// range. Empty means the default and passes.
func validateEngineDuration(key, value string, minimum time.Duration) error {
	if value == "" {
		return nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("%s %q is not a valid duration: %w", key, value, err)
	}
	if d <= 0 {
		return fmt.Errorf("%s %q must be positive (omit it to use the default)", key, value)
	}
	if d < minimum {
		return fmt.Errorf("%s %q is below the smallest bound the engine can honor (%s)", key, value, minimum)
	}
	if d > postgresengine.MaxConcurrentIndexMaxDuration {
		return fmt.Errorf("%s %q exceeds the largest bound the engine can honor (%s)", key, value, postgresengine.MaxConcurrentIndexMaxDuration)
	}
	return nil
}

func (c PostgresConfig) validate() error {
	if c.NativeSafeTableSizeLimitBytes != nil && *c.NativeSafeTableSizeLimitBytes <= 0 {
		return fmt.Errorf("postgres.native_safe_table_size_limit_bytes must be positive, got %d", *c.NativeSafeTableSizeLimitBytes)
	}
	if err := validateEngineDuration("postgres.concurrent_index_max_duration", c.ConcurrentIndexMaxDuration, postgresengine.MinConcurrentIndexMaxDuration); err != nil {
		return err
	}
	if err := validateEngineDuration("postgres.validate_max_duration", c.ValidateMaxDuration, postgresengine.MinValidateMaxDuration); err != nil {
		return err
	}
	// Zero is a meaningful setting here, unlike the pool durations: it disables
	// the budget explicitly instead of selecting the default.
	if c.StatementTimeout != "" {
		d, err := time.ParseDuration(c.StatementTimeout)
		if err != nil {
			return fmt.Errorf("postgres.statement_timeout %q is not a valid duration: %w", c.StatementTimeout, err)
		}
		if d < 0 {
			return fmt.Errorf("postgres.statement_timeout %q must not be negative (omit it to use the default, or set \"0\" to disable the budget)", c.StatementTimeout)
		}
		// The storage pool blocks inside a lock acquisition for up to
		// ApplyTargetLockWait, and statement_timeout bounds a blocked
		// statement as readily as a computing one. A budget that does not clear
		// that wait fires first, so the acquisition reports 57014 instead of the
		// 55P03 the lock timeout would raise, and routine contention for an
		// apply target surfaces as a failure rather than as "someone else
		// holds it". Rejecting the value at startup is the only place that
		// stays visible; in production the symptom appears far from the knob.
		if d > 0 && d < MinPostgresStatementTimeout {
			return fmt.Errorf("postgres.statement_timeout %q must be at least %s, leaving headroom above the %s apply target lock wait, or lock contention is reported as a statement timeout instead of a lock conflict (set \"0\" to disable the budget)",
				c.StatementTimeout, MinPostgresStatementTimeout, storage.ApplyTargetLockWait)
		}
		// Above the server's own maximum the budget is not clamped: the server
		// rejects it when the new session arms it, so every connection fails
		// at dial and the server never starts. Refusing it here names the
		// setting instead, since the dial failure names only the parameter.
		if d > postgresconn.MaxStatementTimeout {
			return fmt.Errorf("postgres.statement_timeout %q exceeds the %s PostgreSQL accepts, which would fail every connection at dial (set \"0\" to disable the budget)",
				c.StatementTimeout, postgresconn.MaxStatementTimeout)
		}
	}
	return nil
}

// validate checks that an mtls block, when present, names all three
// certificate paths. File readability is checked at startup registration, not
// here, so config validation stays filesystem-independent.
func (c *PlanetScaleConfig) validate() error {
	if c.MTLS == nil {
		return nil
	}
	if c.MTLS.CABundle == "" {
		return fmt.Errorf("planetscale.mtls.ca_bundle is required when planetscale.mtls is set")
	}
	if c.MTLS.ClientCert == "" {
		return fmt.Errorf("planetscale.mtls.client_cert is required when planetscale.mtls is set")
	}
	if c.MTLS.ClientKey == "" {
		return fmt.Errorf("planetscale.mtls.client_key is required when planetscale.mtls is set")
	}
	return nil
}

// RepoConfig holds configuration for a specific repository.
type RepoConfig struct {
	// PRSchemaCap limits planning fan-out for pull requests in this repository.
	PRSchemaCap *PRSchemaCapConfig `yaml:"pr_schema_cap,omitempty"`

	// EnableChecks controls whether SchemaBot publishes GitHub Check Runs for
	// this repository. Stored check state is still maintained for SchemaBot's
	// own safety gates. Defaults to true when not configured.
	EnableChecks *bool `yaml:"enable_checks,omitempty"`

	// RequireUpToDateWithBase is retired. It once opted a repository in to
	// rejecting an apply whose branch lacks schema changes that landed on its
	// base branch. That check is now always on, so the key is ignored with a
	// warning.
	RequireUpToDateWithBase *bool `yaml:"require_up_to_date_with_base,omitempty"`

	// DefaultTernDeployment is retired: each database environment names its
	// deployment instead. Ignoring it could route the repository's schema
	// changes to a different deployment, so a config that sets it fails
	// startup.
	DefaultTernDeployment *string `yaml:"default_tern_deployment,omitempty"`

	// ListenOnly makes SchemaBot read from this repository without ever
	// writing to it: webhooks are processed and GitHub is read as for any
	// repository, but no comment, reaction, review request, or Check Run is
	// sent, and comment commands are ignored, so no apply ever starts from
	// it. It lets a deployment measure what a repository costs in GitHub
	// requests before that repository is onboarded. Listen-only implies
	// enable_checks: false, and cannot be combined with an aggregate role.
	ListenOnly bool `yaml:"listen_only,omitempty"`

	// GitHubApp names the App in ServerConfig.Apps that owns webhooks and
	// outbound GitHub API calls for this repository. Required when Apps is
	// configured and must match a key in ServerConfig.Apps. Setting it
	// while only the legacy single-App GitHub field is configured is
	// rejected at config load to fail closed on misconfiguration.
	GitHubApp string `yaml:"github_app,omitempty"`

	// Aggregate configures this deployment's role in a multi-tenant aggregate
	// check for the repository (leader vs participant, and — for a leader — the
	// set of tenants expected to report). Nil means the repository uses the
	// standard single-deployment check behavior.
	Aggregate *AggregateConfig `yaml:"aggregate,omitempty"`

	// AdminTeams are GitHub teams whose members may run mutating PR comment
	// commands and whose PR approvals satisfy the review gate for every
	// database managed through this repository. Scoped between the global
	// admin policy (every database) and per-database operators (one database).
	AdminTeams []string `yaml:"admin_teams,omitempty"`

	// AdminUsers are GitHub users with the same repository-scoped authority
	// as AdminTeams.
	AdminUsers []string `yaml:"admin_users,omitempty"`
}

// RepoAdmins returns the repository-scoped admin principals configured for
// repo. A repository with no config entry has no repo admins.
func (c *ServerConfig) RepoAdmins(repo string) (teams, users []string) {
	repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
	if !ok {
		return nil, nil
	}
	return repoConfig.AdminTeams, repoConfig.AdminUsers
}

// SchemaDirHintsForRepo returns the configured schema directories of every
// database that accepts changes from repo, sorted and deduplicated. Config
// discovery uses these as probe targets when GitHub truncates the repository
// tree (repos beyond the Trees API response cap), where a whole-repo scan is
// impossible. A database with no allowed_repos restriction accepts any
// trusted repo, so its directories are always included.
//
// exhaustive reports whether the returned directories cover every location a
// policy-valid config could live in. A database with no allowed_dirs
// restriction, or with a wildcard ("*") or repo-root (".") entry, accepts a
// config in directories no hint list can cover — for such a repo the
// truncated-tree fallback must keep failing closed, because a partial probe
// could return a confidently wrong result (a single config where a full scan
// would find several, or a "database not found" for a config that exists).
// SchemaDirHintsForDatabase returns the configured schema directories of the
// named database when it accepts changes from repo, sorted and deduplicated.
// A database-scoped truncated-tree probe only needs this database's
// directories, so a repo with hundreds of configured databases costs a few
// API calls instead of a scan of every configured directory.
//
// exhaustive reports whether the returned directories cover every location
// this database's policy-valid config could live in. It is false with no
// directories when the database is not configured on this server: the
// registry, not a probe of zero directories, is what answers for such a
// database, and a deployment whose registry is not authoritative for it (an
// aggregate leader, whose registry covers only its own slice of the fleet)
// cannot prove the config absent from a repository it could not enumerate. It
// is true with no directories when the database does not accept the repo — no
// policy-valid config location exists in it, so an empty probe result is
// authoritative. It is false when the database has no allowed_dirs
// restriction or a wildcard ("*") or repo-root (".") entry, where the config
// could live anywhere and the probe must keep failing closed.
func (c *ServerConfig) SchemaDirHintsForDatabase(repo, database string) (dirs []string, exhaustive bool) {
	db, ok := c.DatabaseConfigs()[database]
	if !ok {
		return nil, false
	}
	if len(db.AllowedRepos) > 0 && !repoAllowed(db.AllowedRepos, repo) {
		return nil, true
	}
	if len(db.AllowedDirs) == 0 {
		return nil, false
	}
	seen := make(map[string]struct{})
	exhaustive = true
	for _, dir := range db.AllowedDirs {
		normalized, err := normalizeSchemaPath(dir)
		if err != nil || normalized == "*" || normalized == "." {
			exhaustive = false
			continue
		}
		if _, dup := seen[normalized]; dup {
			continue
		}
		seen[normalized] = struct{}{}
		dirs = append(dirs, normalized)
	}
	slices.Sort(dirs)
	return dirs, exhaustive
}

func (c *ServerConfig) SchemaDirHintsForRepo(repo string) (dirs []string, exhaustive bool) {
	seen := make(map[string]struct{})
	exhaustive = true
	for _, db := range c.DatabaseConfigs() {
		if len(db.AllowedRepos) > 0 && !repoAllowed(db.AllowedRepos, repo) {
			continue
		}
		if len(db.AllowedDirs) == 0 {
			// The allowed_dirs policy only restricts databases that configure
			// it; this database accepts a config anywhere in the repo.
			exhaustive = false
			continue
		}
		for _, dir := range db.AllowedDirs {
			// Normalize exactly like the allowed_dirs policy checks so the
			// probed directories match what the policy would accept.
			normalized, err := normalizeSchemaPath(dir)
			if err != nil || normalized == "*" || normalized == "." {
				// Wildcard and repo-root entries accept configs that no
				// directory probe can cover. (Invalid entries are rejected at
				// config load; treating them as non-exhaustive here costs
				// nothing and stays fail-closed.)
				exhaustive = false
				continue
			}
			if _, ok := seen[normalized]; ok {
				continue
			}
			seen[normalized] = struct{}{}
			dirs = append(dirs, normalized)
		}
	}
	slices.Sort(dirs)
	return dirs, exhaustive
}

// DeploymentTarget is one entry in EnvironmentConfig.Deployments. It carries
// the per-deployment override values for a multi-deployment environment. The
// enclosing map key identifies the Tern deployment (and must also appear in
// the top-level tern_deployments map).
type DeploymentTarget struct {
	// Target is the opaque Tern-facing target identifier for this deployment.
	// Mutually exclusive with Targets.
	Target string `yaml:"target"`

	// Targets lists the Tern-facing target identifiers this deployment
	// addresses, for a deployment that reaches more than one. Rollout follows
	// the listed order. Mutually exclusive with Target.
	//
	// Example:
	//   deployments:
	//     region-a:
	//       targets: [orders-001, orders-002]
	Targets []TargetEntry `yaml:"targets,omitempty"`
}

// TargetEntry is one entry of a targets list: a target, and optionally which of
// the declared namespaces it holds.
//
// The schema files declare a database's namespaces; an entry can only select
// among them, never add one. Namespaces nil, from a bare-string entry or a
// mapping without the key, means the target holds every declared namespace.
// The target stays the rollout member either way, so a target listed twice is
// still refused.
//
// Example:
//
//	targets:
//	  - orders-001
//	  - target: orders-002
//	    namespaces: [orders_1, orders_2]
type TargetEntry struct {
	Target     string   `yaml:"target"`
	Namespaces []string `yaml:"namespaces,omitempty"`
}

// UnmarshalYAML accepts an entry as a bare target name or as a mapping. The
// decoder's strict field checking does not reach a custom unmarshaler, so the
// mapping's keys are checked here: a misspelled "namespaces" must fail the load
// rather than leave the target silently covering every namespace.
//
// For the same reason a "namespaces" key that is present but holds no list is
// refused. A key with no value, an explicit null, or a list whose items are all
// commented out decodes to the same nil slice as an absent key, which would
// read as "every declared namespace" when the author wrote a selection.
func (e *TargetEntry) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.ScalarNode:
		var target string
		if err := node.Decode(&target); err != nil {
			return fmt.Errorf("line %d: decode targets entry: %w", node.Line, err)
		}
		*e = TargetEntry{Target: target}
		return nil
	case yaml.MappingNode:
		var namespacesKey *yaml.Node
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i]
			if key.Value != "target" && key.Value != "namespaces" {
				return fmt.Errorf("line %d: field %s not found in targets entry (want target or namespaces)", key.Line, key.Value)
			}
			if key.Value == "namespaces" {
				namespacesKey = key
			}
		}
		type plain TargetEntry
		var entry plain
		if err := node.Decode(&entry); err != nil {
			return fmt.Errorf("line %d: decode targets entry: %w", node.Line, err)
		}
		if namespacesKey != nil && entry.Namespaces == nil {
			return fmt.Errorf("line %d: targets entry %q has a namespaces key with no list. List the namespaces the target holds, or omit the key to cover every namespace the schema files declare", namespacesKey.Line, entry.Target)
		}
		*e = TargetEntry(entry)
		return nil
	default:
		return fmt.Errorf("line %d: a targets entry must be a target name or a mapping with target and namespaces", node.Line)
	}
}

// UsesTargetsList reports whether an environment spells any of its routing as a
// targets list — at the environment level, or inside one entry of its
// deployments map. That spelling is what makes an environment multi-target:
// several distinct targets under one deployment, each holding its own schema.
//
// A deployments map whose entries each name a single target is not multi-target
// however many entries it has: those members are expected to hold the same
// schema as each other.
func (c EnvironmentConfig) UsesTargetsList() bool {
	if c.Targets != nil {
		return true
	}
	for _, dt := range c.Deployments {
		if dt.Targets != nil {
			return true
		}
	}
	return false
}

// routesOnlyThroughTargetsLists reports whether every member of an
// environment comes from a targets list: an environment-level targets list,
// or a deployments map whose every entry spells one. It is narrower than
// UsesTargetsList, which one such entry satisfies. A deployments map that
// mixes the two spellings also has single-target members, which are expected
// to hold the same schema as each other, so serializing them is what lets an
// operator watch one before the next starts.
func (c EnvironmentConfig) routesOnlyThroughTargetsLists() bool {
	if c.Targets != nil {
		return true
	}
	if len(c.Deployments) == 0 {
		return false
	}
	for _, dt := range c.Deployments {
		if dt.Targets == nil {
			return false
		}
	}
	return true
}

// validateMultiTargetSupport rejects a targets list on a database whose engine
// cannot drive several targets from one database entry. Multi-target work is
// planned and applied per target, which not every engine supports yet, and a
// config that looks like it addresses several targets must never be silently
// collapsed to one.
func (c EnvironmentConfig) validateMultiTargetSupport(context, databaseType string) error {
	if !c.UsesTargetsList() {
		return nil
	}
	if !schema.SupportsFeature(databaseType, schema.FeatureMultiTarget) {
		return fmt.Errorf("%s configures targets, which is only supported for %s databases (type is %q)", context, storage.DatabaseTypeMySQL, databaseType)
	}
	return nil
}

// resolveTargetList returns the ordered target list for one routing entry —
// either an environment's scalar routing or one entry of its deployments map.
// Validation and routing both call it, so a config that validates resolves to
// exactly the member list validation checked.
//
// An entry names either a single target or a targets list, never both: the two
// spellings would otherwise disagree about how many members the entry has. Both
// spellings being present is what conflicts, so an explicitly empty targets list
// alongside a target is reported as the conflict it is rather than as an empty
// list. An entry that names neither returns an empty list without an error,
// leaving the caller to report the missing target in its own terms.
//
// A listed target may not contain the operation key delimiter. A deployment
// addressing several targets names each one in its members' operation keys, and
// a target carrying the delimiter would write a key no reader can split back
// into the target it came from. Refusing the name is the only point at which
// that is still recoverable: once such a key is written, the ambiguity is in the
// data.
//
// An entry's namespaces are checked for the same reasons: each must be a
// non-empty name, listed once, without the delimiter. Whether each one is a
// namespace the schema files declare is only known once a plan carries them,
// so that is checked at plan time.
func resolveTargetList(what, target string, targets []TargetEntry) ([]TargetEntry, error) {
	if target != "" && targets != nil {
		return nil, fmt.Errorf("%s cannot configure both target and targets", what)
	}
	if targets == nil {
		if target == "" {
			return nil, nil
		}
		return []TargetEntry{{Target: target}}, nil
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("%s targets list is empty", what)
	}
	seen := make(map[string]bool, len(targets))
	for i, entry := range targets {
		t := entry.Target
		if err := validateTargetNamespaces(fmt.Sprintf("%s targets entry %d %q", what, i, t), entry.Namespaces); err != nil {
			return nil, err
		}
		if t == "" {
			return nil, fmt.Errorf("%s targets entry %d is empty", what, i)
		}
		if strings.Contains(t, storage.OperationKeyDelimiter) {
			return nil, fmt.Errorf("%s targets entry %d %q contains reserved delimiter %q. A target's name leads the operation keys of the members that address it, so it cannot contain the character that separates their components", what, i, t, storage.OperationKeyDelimiter)
		}
		if seen[t] {
			return nil, fmt.Errorf("%s lists target %q more than once. A rollout member is identified by its deployment and target together, so one deployment cannot address the same target twice", what, t)
		}
		seen[t] = true
	}
	return targets, nil
}

// validateTargetNamespaces checks one targets entry's namespace selection. Nil
// means the entry selects every declared namespace; an explicitly empty list
// selects none, which no target can usefully mean, so it is refused rather than
// read as either.
func validateTargetNamespaces(what string, namespaces []string) error {
	if namespaces == nil {
		return nil
	}
	if len(namespaces) == 0 {
		return fmt.Errorf("%s namespaces list is empty. Omit it to cover every namespace the schema files declare", what)
	}
	seen := make(map[string]bool, len(namespaces))
	for i, namespace := range namespaces {
		if strings.TrimSpace(namespace) == "" {
			return fmt.Errorf("%s namespaces entry %d is empty", what, i)
		}
		if strings.Contains(namespace, storage.OperationKeyDelimiter) {
			return fmt.Errorf("%s namespaces entry %d %q contains reserved delimiter %q. A namespace is a component of the operation keys of the work it holds, so it cannot contain the character that separates their components", what, i, namespace, storage.OperationKeyDelimiter)
		}
		if seen[namespace] {
			return fmt.Errorf("%s lists namespace %q more than once", what, namespace)
		}
		seen[namespace] = true
	}
	return nil
}

var defaultEnvironmentOrder = []string{"staging", "production"}

// Environment variables that hand the server its configuration.
const (
	// ConfigEnvVar holds the configuration YAML itself, for platforms that
	// can set environment variables but cannot mount a file.
	ConfigEnvVar = "SCHEMABOT_CONFIG"
	// ConfigFileEnvVar holds the path of a configuration file.
	ConfigFileEnvVar = "SCHEMABOT_CONFIG_FILE"
)

// LoadServerConfig loads the server configuration from SCHEMABOT_CONFIG, which
// holds the YAML itself, or from the file named by SCHEMABOT_CONFIG_FILE.
// Exactly one must be set: with both, which one is in force would be a guess.
func LoadServerConfig() (*ServerConfig, error) {
	inline, inlineSet := os.LookupEnv(ConfigEnvVar)
	path := os.Getenv(ConfigFileEnvVar)
	switch {
	case inlineSet && path != "":
		return nil, fmt.Errorf("both %s and %s are set. Set only one", ConfigEnvVar, ConfigFileEnvVar)
	case inlineSet:
		if strings.TrimSpace(inline) == "" {
			return nil, fmt.Errorf("%s is set but empty", ConfigEnvVar)
		}
		config, err := ParseServerConfig([]byte(inline))
		if err != nil {
			// The inline config is a secret as a whole, so its error leaves out
			// every value it quotes.
			message := "config from " + ConfigEnvVar + ": " + redactConfigValues(err.Error(), []byte(inline))
			return nil, &configError{message: message, err: err}
		}
		return config, nil
	case path != "":
		return LoadServerConfigFromFile(path)
	default:
		return nil, fmt.Errorf("no server config: set %s to a config file path, or %s to the config YAML", ConfigFileEnvVar, ConfigEnvVar)
	}
}

// LoadServerConfigFromFile loads the server configuration from the specified file path.
func LoadServerConfigFromFile(path string) (*ServerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	return ParseServerConfig(data)
}

// ParseServerConfig decodes one strict YAML document and applies the same
// normalization and validation for file-backed and privately loaded configs.
func ParseServerConfig(data []byte) (*ServerConfig, error) {
	var config ServerConfig
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&config); err != nil {
		if key, ok := removedSpiritKey(data); ok {
			return nil, fmt.Errorf("invalid config: spirit.%s was removed, because Spirit now chooses this itself (%w). Delete the key from the spirit block", key, err)
		}
		return nil, fmt.Errorf("parse config: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("config must contain one YAML document")
	}

	if err := config.canonicalizeRepositories(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &config, nil
}

// removedSpiritKey reports the first run setting a config's spirit block still
// sets that Spirit now chooses itself. The strict decode rejects such a key
// only as an unknown field; naming it as removed tells the operator that
// deleting it is the whole remedy. It runs only once the strict decode has
// failed, so YAML that does not parse here is already reported by that
// decode's error.
func removedSpiritKey(data []byte) (string, bool) {
	var doc struct {
		Spirit map[string]any `yaml:"spirit"`
	}
	if yaml.Unmarshal(data, &doc) != nil {
		return "", false
	}
	for _, key := range spirit.RemovedSettingKeys() {
		if _, ok := doc.Spirit[key]; ok {
			return key, true
		}
	}
	return "", false
}

func (c *ServerConfig) canonicalizeRepositories() error {
	repoNames := make([]string, 0, len(c.Repos))
	for repo := range c.Repos {
		repoNames = append(repoNames, repo)
	}
	slices.Sort(repoNames)

	canonicalRepos := make(map[string]RepoConfig, len(c.Repos))
	originalNames := make(map[string]string, len(c.Repos))
	for _, repo := range repoNames {
		canonical := storage.CanonicalKey(repo)
		if original, ok := originalNames[canonical]; ok {
			return fmt.Errorf("repos contains keys %q and %q that canonicalize to %q", original, repo, canonical)
		}
		canonicalRepos[canonical] = c.Repos[repo]
		originalNames[canonical] = repo
	}
	if c.Repos != nil {
		c.Repos = canonicalRepos
	}

	for database, dbConfig := range c.Databases {
		for i, repo := range dbConfig.AllowedRepos {
			dbConfig.AllowedRepos[i] = storage.CanonicalKey(repo)
		}
		c.Databases[database] = dbConfig
	}
	return nil
}

// ValidateExperimentalStrata requires server opt-in for every registration path.
func (c *ServerConfig) ValidateExperimentalStrata() error {
	if c.ExperimentalStrataEnabled {
		return nil
	}
	check := func(location, databaseType string) error {
		if strings.ToLower(strings.TrimSpace(databaseType)) == storage.DatabaseTypeStrata {
			return fmt.Errorf("%s: Strata is experimental. Set experimental-strata-enabled: true in the server configuration to enable it", location)
		}
		return nil
	}
	for name, db := range c.Databases {
		if err := check(fmt.Sprintf("database %q", name), db.Type); err != nil {
			return err
		}
	}
	for name, target := range c.TargetResolver.Targets {
		if err := check(fmt.Sprintf("target %q", name), target.DatabaseType); err != nil {
			return err
		}
	}
	for index, resolver := range c.TargetResolver.Etre {
		if err := check(fmt.Sprintf("target_resolver.etre[%d]", index), resolver.DatabaseType); err != nil {
			return err
		}
	}
	return nil
}

// validateTargetTableOwners rejects a table_owner on a static target whose
// engine has no such setting or whose value is not a well-formed role name.
// The same check runs when the static resolver is built; running it here
// too surfaces the fault at config load, as with every other static field.
func (c *ServerConfig) validateTargetTableOwners() error {
	for name, target := range c.TargetResolver.Targets {
		if err := inventory.ValidateTableOwner(strings.ToLower(strings.TrimSpace(target.DatabaseType)), target.TableOwner); err != nil {
			return fmt.Errorf("target %q: %w", name, err)
		}
	}
	return nil
}

// Validate checks the configuration for required fields and consistency.
func (c *ServerConfig) Validate() error {
	if err := c.ValidateExperimentalStrata(); err != nil {
		return err
	}
	if err := c.TargetResolver.validateTargetConfig(); err != nil {
		return err
	}
	if err := c.validateTargetTableOwners(); err != nil {
		return err
	}
	// The database registry is required for the control plane and for a
	// single-database data plane. A data plane configured with a target_resolver
	// resolves opaque targets dynamically and has no database registry, so it is
	// exempt.
	if len(c.Databases) == 0 && !c.TargetResolver.Enabled() {
		return fmt.Errorf("databases or target_resolver is required")
	}

	if err := validateIdentifiers("environment_order environment name", c.EnvironmentOrder); err != nil {
		return err
	}
	if err := validateIdentifiers("allowed_environments environment name", c.AllowedEnvironments); err != nil {
		return err
	}
	if err := validateUniqueNames("environment_order", c.EnvironmentOrder); err != nil {
		return err
	}
	if c.MetricsPort < 0 || c.MetricsPort > 65535 {
		return fmt.Errorf("metrics_port must be between 0 and 65535, got %d", c.MetricsPort)
	}
	if err := validateUniqueNames("required_checks", c.RequiredChecks); err != nil {
		return err
	}
	if err := validatePRCommandAuthorization(c.PRCommandAuthorization); err != nil {
		return err
	}
	if err := validateReviewPolicy(c.ReviewPolicy); err != nil {
		return err
	}
	if err := validateSupportChannel(c.SupportChannel); err != nil {
		return err
	}
	if err := validateAgentHint(c.AgentHint); err != nil {
		return err
	}
	if err := validateCLIName(c.CLIName); err != nil {
		return err
	}
	if err := c.validateGitHubAppsConfig(); err != nil {
		return err
	}
	if err := c.PlanetScale.validate(); err != nil {
		return err
	}
	if err := c.Postgres.validate(); err != nil {
		return err
	}
	if err := c.validateRequiredChecksNotAggregate(); err != nil {
		return err
	}
	if c.PendingDropsEnabled() {
		if _, err := c.PendingDropsRetention(); err != nil {
			return err
		}
	}
	if err := c.ValidateRetiredKeys(); err != nil {
		return err
	}
	if c.BranchReconcile.Enabled {
		if _, err := c.BranchReconcileGrace(); err != nil {
			return err
		}
	}
	if err := c.validateStorageRetention(); err != nil {
		return err
	}
	// The server-wide policy carries no database type, so unlike a
	// per-database block it is not rejected on a server that also registers
	// non-MySQL databases: it simply never reaches their engines.
	if err := c.DirectExecution.Validate("server config"); err != nil {
		return err
	}
	if err := c.validateServerDirectExecutionReachesAnEngine(); err != nil {
		return err
	}
	if err := validateRateLimits(c.RateLimits); err != nil {
		return err
	}

	// Validate Databases if present. An environment is either local mode
	// (direct DSN) or gRPC mode (server-side target + deployment).
	for name, dbConfig := range c.Databases {
		if err := validateIdentifier("database name", name); err != nil {
			return err
		}
		if err := validateIdentifiers(fmt.Sprintf("database %q environment_order environment name", name), dbConfig.EnvironmentOrder); err != nil {
			return err
		}
		for _, repo := range dbConfig.AllowedRepos {
			if repo != storage.CanonicalKey(repo) {
				return fmt.Errorf("database %q allowed_repos repository %q must be canonical", name, repo)
			}
		}
		if dbConfig.Type == "" {
			return fmt.Errorf("database %q missing type", name)
		}
		if err := validateDatabaseSourcePolicy(name, dbConfig); err != nil {
			return err
		}
		if err := validateDatabaseActorAuthorization(name, dbConfig); err != nil {
			return err
		}
		if err := c.validateDatabaseCommandApps(name, dbConfig); err != nil {
			return err
		}
		if err := c.validateDatabaseReviewPolicy(name, dbConfig); err != nil {
			return err
		}
		if err := validateDatabaseApp(name, dbConfig); err != nil {
			return err
		}
		switch dbConfig.Type {
		case storage.DatabaseTypeMySQL, storage.DatabaseTypeVitess, storage.DatabaseTypeStrata, storage.DatabaseTypePostgres:
		default:
			types := "mysql, postgres, or vitess"
			if c.ExperimentalStrataEnabled {
				types = "mysql, postgres, vitess, or strata (experimental)"
			}
			return fmt.Errorf("database %q has invalid type %q. Choose %s", name, dbConfig.Type, types)
		}
		if len(dbConfig.Environments) == 0 {
			return fmt.Errorf("database %q has no environments configured", name)
		}
		if err := c.validateDatabaseEnvironmentOrder(name, dbConfig); err != nil {
			return err
		}
		for env, envConfig := range dbConfig.Environments {
			if err := validateIdentifier(fmt.Sprintf("database %q environment name", name), env); err != nil {
				return err
			}
			if envConfig.Deployment != "" {
				if err := validateIdentifier(fmt.Sprintf("database %q environment %q deployment name", name, env), envConfig.Deployment); err != nil {
					return err
				}
			}
			if err := validateIdentifiers(fmt.Sprintf("database %q environment %q deployment_order deployment name", name, env), envConfig.DeploymentOrder); err != nil {
				return err
			}
			if err := envConfig.validateRevertWindowDuration(fmt.Sprintf("database %q environment %q", name, env)); err != nil {
				return err
			}
			if err := envConfig.validateDirectExecution(fmt.Sprintf("database %q environment %q", name, env), dbConfig.Type); err != nil {
				return err
			}
			if err := envConfig.validateMultiTargetSupport(fmt.Sprintf("database %q environment %q", name, env), dbConfig.Type); err != nil {
				return err
			}
			hasDSN := envConfig.HasLocalDSN()
			hasScalarRouting := envConfig.Target != "" || envConfig.Targets != nil || envConfig.Deployment != ""
			hasMapRouting := envConfig.Deployments != nil
			// A rollout policy sequences an environment's members, so it needs
			// more than one to sequence: a deployments map or a targets list.
			hasMemberRouting := hasMapRouting || envConfig.Targets != nil
			if len(envConfig.DeploymentOrder) > 0 && !hasMapRouting {
				return fmt.Errorf("database %q environment %q sets deployment_order without a deployments map", name, env)
			}
			if envConfig.CutoverPolicy != "" {
				if !hasMemberRouting {
					return fmt.Errorf("database %q environment %q sets cutover_policy without a deployments map or targets list", name, env)
				}
				switch envConfig.CutoverPolicy {
				case storage.CutoverPolicyRolling, storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel:
				default:
					return fmt.Errorf("database %q environment %q has invalid cutover_policy %q (want %q, %q, or %q)", name, env, envConfig.CutoverPolicy, storage.CutoverPolicyRolling, storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel)
				}
			}
			if envConfig.OnFailure != "" {
				if !hasMemberRouting {
					return fmt.Errorf("database %q environment %q sets on_failure without a deployments map or targets list", name, env)
				}
				switch envConfig.OnFailure {
				case storage.OnFailureHalt, storage.OnFailureContinue, storage.OnFailurePause:
				default:
					return fmt.Errorf("database %q environment %q has invalid on_failure %q (want %q, %q, or %q)", name, env, envConfig.OnFailure, storage.OnFailureHalt, storage.OnFailureContinue, storage.OnFailurePause)
				}
			}
			if envConfig.TableOwner != "" && !hasDSN {
				return fmt.Errorf("database %q environment %q sets table_owner without a local dsn. Set table_owner on the target instead", name, env)
			}
			switch {
			case hasDSN && (hasScalarRouting || hasMapRouting):
				return fmt.Errorf("database %q environment %q cannot configure both local DSN and target/deployment(s)", name, env)
			case hasScalarRouting && hasMapRouting:
				return fmt.Errorf("database %q environment %q cannot configure both scalar target/deployment and a deployments map", name, env)
			case hasDSN:
				if err := envConfig.validateLocalDSNConfig(fmt.Sprintf("database %q environment %q", name, env), dbConfig.Type); err != nil {
					return err
				}
				continue
			case hasMapRouting:
				if len(envConfig.Deployments) == 0 {
					return fmt.Errorf("database %q environment %q deployments map is empty", name, env)
				}
				if len(envConfig.DeploymentOrder) > 0 {
					if err := validateDeploymentOrder(envConfig.Deployments, envConfig.DeploymentOrder, fmt.Sprintf("database %q environment %q", name, env)); err != nil {
						return err
					}
				}
				for deployment, dt := range envConfig.Deployments {
					if err := validateIdentifier(fmt.Sprintf("database %q environment %q deployment name", name, env), deployment); err != nil {
						return err
					}
					targets, err := resolveTargetList(fmt.Sprintf("database %q environment %q deployment %q", name, env, deployment), dt.Target, dt.Targets)
					if err != nil {
						return err
					}
					if len(targets) == 0 {
						return fmt.Errorf("database %q environment %q deployment %q missing target", name, env, deployment)
					}
					endpoints, ok := c.TernDeployments[deployment]
					if !ok {
						return fmt.Errorf("database %q environment %q references unknown deployment %q", name, env, deployment)
					}
					if endpoints[env] == "" {
						return fmt.Errorf("database %q environment %q deployment %q has no endpoint", name, env, deployment)
					}
				}
				continue
			case !hasScalarRouting:
				return fmt.Errorf("database %q environment %q missing local DSN or target/deployment(s)", name, env)
			case envConfig.Deployment == "":
				return fmt.Errorf("database %q environment %q missing deployment", name, env)
			}
			scalarTargets, err := resolveTargetList(fmt.Sprintf("database %q environment %q", name, env), envConfig.Target, envConfig.Targets)
			if err != nil {
				return err
			}
			if len(scalarTargets) == 0 {
				return fmt.Errorf("database %q environment %q missing target", name, env)
			}
			endpoints, ok := c.TernDeployments[envConfig.Deployment]
			if !ok {
				return fmt.Errorf("database %q environment %q references unknown deployment %q", name, env, envConfig.Deployment)
			}
			if endpoints[env] == "" {
				return fmt.Errorf("database %q environment %q deployment %q has no endpoint", name, env, envConfig.Deployment)
			}
		}
	}

	if err := c.validateOperatorScoping(); err != nil {
		return err
	}
	if err := c.validateControlScoping(); err != nil {
		return err
	}
	if err := c.validateFreeze(); err != nil {
		return err
	}

	for repo, repoConfig := range c.Repos {
		if repo != storage.CanonicalKey(repo) {
			return fmt.Errorf("repos repository key %q must be canonical", repo)
		}
		if err := c.validatePRSchemaCap(repo, repoConfig); err != nil {
			return err
		}
		if err := validateAggregateConfig(repo, repoConfig.Aggregate); err != nil {
			return err
		}
		if err := validateListenOnlyRepo(repo, repoConfig); err != nil {
			return err
		}
		if err := validateRepoActorAuthorization(repo, repoConfig); err != nil {
			return err
		}
	}

	if err := c.validateNoLocalRemoteRouteCollision(); err != nil {
		return err
	}

	// Validate TernDeployments if present (gRPC mode)
	for name, endpoints := range c.TernDeployments {
		if err := validateIdentifier("tern_deployments deployment name", name); err != nil {
			return err
		}
		if len(endpoints) == 0 {
			return fmt.Errorf("deployment %q has no environments configured", name)
		}
		for env, addr := range endpoints {
			if err := validateIdentifier(fmt.Sprintf("deployment %q environment name", name), env); err != nil {
				return err
			}
			if addr == "" {
				return fmt.Errorf("deployment %q environment %q has empty address", name, env)
			}
		}
	}

	if err := c.Storage.validateLocalDSNConfig("storage"); err != nil {
		return err
	}
	if c.Tenant != "" && !isValidTenantName(c.Tenant) {
		return fmt.Errorf("tenant must start with a letter or number and contain only letters, numbers, underscores, or hyphens")
	}

	if err := c.Auth.Validate(); err != nil {
		return fmt.Errorf("auth config: %w", err)
	}

	return nil
}

func validateIdentifier(field, value string) error {
	// Restrict identity keys to portable ASCII. Case folding alone permits
	// accents that MySQL may fold but PostgreSQL preserves, as well as spaces
	// and other bytes that cannot be canonical identity keys.
	if !configIdentifierPattern.MatchString(value) {
		return fmt.Errorf("%s %q must match %s", field, value, configIdentifierPattern)
	}
	return nil
}

func validateIdentifiers(field string, values []string) error {
	for _, value := range values {
		if err := validateIdentifier(field, value); err != nil {
			return err
		}
	}
	return nil
}

// AuthConfig configures authentication for the SchemaBot HTTP API.
// When Type is empty or "none" (the default), authentication is disabled and
// all requests are allowed — unchanged from deployments without this config.
type AuthConfig struct {
	// Type selects the authenticator: "none" (or "", the default), "oidc",
	// "forward_auth", or "token".
	Type string `yaml:"type"`

	// Issuer is the OIDC provider's issuer URL. Required when Type is "oidc".
	Issuer string `yaml:"issuer"`

	// Audience is the expected token audience (aud) claim. Required when Type is
	// "oidc" — without it a token minted for another app sharing the issuer
	// would be accepted.
	Audience string `yaml:"audience"`

	// GroupsClaim is the JWT claim carrying group memberships. Defaults to
	// "groups" when empty.
	GroupsClaim string `yaml:"groups_claim"`

	// ForwardAuth configures the "forward_auth" authenticator, used when
	// SchemaBot runs behind an authenticating reverse proxy that forwards the
	// verified identity as HTTP headers.
	ForwardAuth ForwardAuthSettings `yaml:"forward_auth,omitempty"`

	// Tokens lists the named bearer tokens the "token" authenticator accepts.
	// Required, with at least one entry, when Type is "token".
	Tokens []APITokenConfig `yaml:"tokens,omitempty"`
}

// APITokenConfig is one named API token. Callers present the token as
// "Authorization: Bearer <token>" and act as "token:<name>", so removing an
// entry revokes exactly that holder.
type APITokenConfig struct {
	// Name identifies the token in logs and audit records. Never the value.
	Name string `yaml:"name"`

	// Token is a secret reference to the token's value: "env:VAR",
	// "file:/path", "secretsmanager:name#key", or a literal.
	Token string `yaml:"token"`

	// Access is "read" (the default) or "write". A read token is refused
	// planning, applies and every other write, so a write grant is always
	// stated explicitly.
	Access string `yaml:"access,omitempty"`
}

// API token access levels.
const (
	APITokenAccessRead  = "read"
	APITokenAccessWrite = "write"
)

// ReadOnly reports whether the token is limited to reads: every token except
// one configured with write access.
func (t APITokenConfig) ReadOnly() bool {
	return t.Access != APITokenAccessWrite
}

// ForwardAuthSettings configures the forward-auth authenticator. The proxy's
// identity is the trust anchor (a source CIDR, and optionally a SPIFFE ID from
// the Envoy X-Forwarded-Client-Cert header); only then are the forwarded user
// and group headers honored.
type ForwardAuthSettings struct {
	// UserHeader carries the authenticated user identity (default
	// "X-Forwarded-User").
	UserHeader string `yaml:"user_header,omitempty"`

	// GroupsHeader carries the caller's groups (default "X-Forwarded-Groups").
	GroupsHeader string `yaml:"groups_header,omitempty"`

	// GroupsDelimiter splits a single groups-header value (default ",").
	GroupsDelimiter string `yaml:"groups_delimiter,omitempty"`

	// TrustedProxySPIFFE lists SPIFFE IDs allowed to act as the proxy, read from
	// the XFCC header. SPIFFE-only (no TrustedProxyCIDRs) is safe only when the
	// proxy sanitizes inbound XFCC and the server is not directly reachable — a
	// service mesh; pair it with TrustedProxyCIDRs for defense in depth otherwise.
	TrustedProxySPIFFE []string `yaml:"trusted_proxy_spiffe,omitempty"`

	// TrustedProxyCIDRs lists source networks allowed to act as the proxy.
	TrustedProxyCIDRs []string `yaml:"trusted_proxy_cidrs,omitempty"`

	// ReadGroups are the groups granted the read tier. Empty means any
	// authenticated caller from the trusted proxy may read.
	ReadGroups []string `yaml:"read_groups,omitempty"`

	// WriteGroups are the groups granted the write tier. Empty means no caller
	// can perform write-tier operations.
	WriteGroups []string `yaml:"write_groups,omitempty"`

	// TrustedGatewaySPIFFE lists the SPIFFE IDs of caller-forwarding gateways —
	// proxies that verify a service caller's client certificate and forward the
	// caller's SPIFFE ID in CallerSPIFFEHeader. List a gateway only if it strips
	// inbound copies of that header before setting it. Must not overlap
	// TrustedProxySPIFFE.
	TrustedGatewaySPIFFE []string `yaml:"trusted_gateway_spiffe,omitempty"`

	// CallerSPIFFEHeader carries the gateway-verified caller SPIFFE ID (default
	// "X-Forwarded-Caller-Spiffe-Id").
	CallerSPIFFEHeader string `yaml:"caller_spiffe_header,omitempty"`

	// ReadServiceSPIFFE lists caller SPIFFE IDs granted read-tier access
	// through a trusted gateway. Service callers never get the write tier.
	ReadServiceSPIFFE []string `yaml:"read_service_spiffe,omitempty"`

	// TrustedMeshLoopbackSources lists loopback addresses a service-mesh
	// sidecar delivers requests from, such as Istio's 127.0.0.6. A
	// request from one that passed the SPIFFE check has its identity verified;
	// any other loopback source, such as a kubectl port-forward, stays
	// break-glass. Requires TrustedProxySPIFFE, and refuses 127.0.0.1 and ::1.
	TrustedMeshLoopbackSources []string `yaml:"trusted_mesh_loopback_sources,omitempty"`

	// OperatorEnvironments lists the environments in which per-database
	// operator grants (databases.*.operator_groups) may mutate. The policy is
	// instance-wide: which environments accept scoped direct writes is a
	// deployment decision, not a per-database one. It must be set exactly when
	// at least one database configures operator_groups — a half-configured
	// grant is rejected at startup so a grant that silently does nothing
	// cannot ship. On instances that serve multiple environments this list is
	// the code-enforced guard keeping scoped writes out of the environments
	// not named here.
	OperatorEnvironments []string `yaml:"operator_environments,omitempty"`
}

// Enabled reports whether the API authenticates its callers. With
// authentication off, every request arrives as the same anonymous subject, so
// any decision made per caller is really being made for all of them at once.
func (a *AuthConfig) Enabled() bool {
	switch a.Type {
	case "", "none":
		return false
	default:
		return true
	}
}

// Validate checks the auth configuration. Unknown types are rejected so a
// typo fails closed at startup rather than silently disabling auth.
func (a *AuthConfig) Validate() error {
	// Tokens under another type would be ignored, leaving the API to that
	// type's rules, which for "none" means open to every caller.
	if len(a.Tokens) > 0 && a.Type != "token" {
		return fmt.Errorf("auth.tokens is set but auth.type is %q. Set auth.type: token to use the tokens, or remove them", a.Type)
	}
	switch a.Type {
	case "", "none":
		return nil
	case "oidc":
		if strings.TrimSpace(a.Issuer) == "" {
			return fmt.Errorf("issuer is required when auth type is oidc")
		}
		if a.Issuer != strings.TrimSpace(a.Issuer) {
			return fmt.Errorf("issuer must not have leading or trailing whitespace")
		}
		if strings.TrimSpace(a.Audience) == "" {
			return fmt.Errorf("audience is required when auth type is oidc")
		}
		return nil
	case "forward_auth":
		return a.ForwardAuth.validate()
	case "token":
		return validateAPITokens(a.Tokens)
	default:
		return fmt.Errorf("unknown auth type %q (supported: none, oidc, forward_auth, token)", a.Type)
	}
}

// validateAPITokens checks the token list's shape at startup. The values are
// secret references resolved later, so their length and uniqueness are
// checked once resolved, by the authenticator.
func validateAPITokens(tokens []APITokenConfig) error {
	if len(tokens) == 0 {
		return fmt.Errorf("auth type token requires at least one entry in tokens")
	}
	names := make(map[string]bool, len(tokens))
	for i, token := range tokens {
		name := strings.TrimSpace(token.Name)
		if name == "" {
			return fmt.Errorf("tokens[%d] needs a name", i)
		}
		if name != token.Name {
			return fmt.Errorf("token name %q must not have leading or trailing whitespace", token.Name)
		}
		if names[name] {
			return fmt.Errorf("token name %q is used more than once", name)
		}
		names[name] = true
		if strings.TrimSpace(token.Token) == "" {
			return fmt.Errorf("token %q needs a token value or secret reference", name)
		}
		switch token.Access {
		case "", APITokenAccessWrite, APITokenAccessRead:
		default:
			return fmt.Errorf("token %q has access %q (supported: read, write)", name, token.Access)
		}
	}
	return nil
}

// validate checks the forward-auth settings so a misconfigured trust anchor
// fails closed at startup: it requires at least one anchor (a SPIFFE ID or a
// CIDR) and checks CIDR syntax so a typo is caught before serving. SPIFFE-only
// (no CIDR) is allowed for mesh deployments; the authorizer warns about the XFCC
// precondition at startup.
func (f *ForwardAuthSettings) validate() error {
	trimmedCIDRs := make([]string, 0, len(f.TrustedProxyCIDRs))
	for _, c := range f.TrustedProxyCIDRs {
		if c = strings.TrimSpace(c); c != "" {
			trimmedCIDRs = append(trimmedCIDRs, c)
		}
	}
	trimmedSPIFFE := make([]string, 0, len(f.TrustedProxySPIFFE))
	for _, s := range f.TrustedProxySPIFFE {
		if s = strings.TrimSpace(s); s != "" {
			trimmedSPIFFE = append(trimmedSPIFFE, s)
		}
	}

	if len(trimmedCIDRs) == 0 && len(trimmedSPIFFE) == 0 {
		return fmt.Errorf("forward_auth requires at least one trust anchor (trusted_proxy_spiffe or trusted_proxy_cidrs)")
	}
	for _, c := range trimmedCIDRs {
		if _, _, err := net.ParseCIDR(c); err != nil {
			return fmt.Errorf("forward_auth trusted_proxy_cidrs entry %q is not a valid CIDR: %w", c, err)
		}
	}

	trimmedGateways := make([]string, 0, len(f.TrustedGatewaySPIFFE))
	for _, g := range f.TrustedGatewaySPIFFE {
		if g = strings.TrimSpace(g); g != "" {
			trimmedGateways = append(trimmedGateways, g)
		}
	}
	trimmedServices := make([]string, 0, len(f.ReadServiceSPIFFE))
	for _, s := range f.ReadServiceSPIFFE {
		if s = strings.TrimSpace(s); s != "" {
			trimmedServices = append(trimmedServices, s)
		}
	}
	if f.CallerSPIFFEHeader != strings.TrimSpace(f.CallerSPIFFEHeader) {
		return fmt.Errorf("forward_auth caller_spiffe_header must not have leading or trailing whitespace")
	}
	// The service-caller lane fails closed: gateways without callers (or
	// callers without a vouching gateway) is a configuration mistake.
	if len(trimmedGateways) > 0 && len(trimmedServices) == 0 {
		return fmt.Errorf("forward_auth trusted_gateway_spiffe requires at least one read_service_spiffe caller")
	}
	if len(trimmedServices) > 0 && len(trimmedGateways) == 0 {
		return fmt.Errorf("forward_auth read_service_spiffe requires at least one trusted_gateway_spiffe gateway")
	}
	for _, g := range trimmedGateways {
		if slices.Contains(trimmedSPIFFE, g) {
			return fmt.Errorf("forward_auth SPIFFE ID %q is listed in both trusted_proxy_spiffe and trusted_gateway_spiffe: a peer either forwards user identity headers or a caller SPIFFE ID, never both", g)
		}
	}
	// Under CIDR-only proxy trust the service-caller lane is unreachable: an
	// in-CIDR gateway request is treated as the identity-header proxy and an
	// out-of-CIDR one is refused by the CIDR gate. Reject rather than ship a
	// lane that can never authenticate anyone.
	if len(trimmedGateways) > 0 && len(trimmedSPIFFE) == 0 {
		return fmt.Errorf("forward_auth trusted_gateway_spiffe requires SPIFFE-anchored proxy trust (trusted_proxy_spiffe): with CIDR-only trust the service-caller lane is unreachable")
	}
	meshSources, err := auth.ParseTrustedMeshLoopbackSources(f.TrustedMeshLoopbackSources)
	if err != nil {
		return err
	}
	if len(meshSources) > 0 && len(trimmedSPIFFE) == 0 {
		return auth.ErrMeshSourcesNeedSPIFFE
	}
	nets := make([]*net.IPNet, 0, len(trimmedCIDRs))
	for _, c := range trimmedCIDRs {
		_, network, _ := net.ParseCIDR(c) // validated above
		nets = append(nets, network)
	}
	return auth.CheckMeshSourcesInTrustedNetworks(meshSources, nets)
}

// Comment renderers reserve a fixed amount of headroom under GitHub's comment
// size cap for the support-channel footer, so its two free-text fields must be
// bounded — an unbounded footer could push an otherwise budget-fitting comment
// over the cap and GitHub would reject it outright.
const (
	maxSupportChannelNameChars = 100
	maxSupportChannelURLChars  = 500
)

func validateSupportChannel(c SupportChannelConfig) error {
	if c.Name == "" && c.URL == "" {
		return nil
	}
	if len(c.Name) > maxSupportChannelNameChars {
		return fmt.Errorf("support_channel.name must be at most %d characters (got %d)", maxSupportChannelNameChars, len(c.Name))
	}
	if len(c.URL) > maxSupportChannelURLChars {
		return fmt.Errorf("support_channel.url must be at most %d characters (got %d)", maxSupportChannelURLChars, len(c.URL))
	}
	if strings.TrimSpace(c.Name) != c.Name {
		return fmt.Errorf("support_channel.name contains leading or trailing whitespace")
	}
	if strings.TrimSpace(c.URL) != c.URL {
		return fmt.Errorf("support_channel.url contains leading or trailing whitespace")
	}
	if strings.ContainsAny(c.URL, "()\\") {
		return fmt.Errorf("support_channel.url contains characters that are unsafe in Markdown links")
	}
	for _, r := range c.URL {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("support_channel.url contains whitespace or control characters")
		}
	}
	if c.Name == "" {
		return fmt.Errorf("support_channel.name is required when support_channel.url is set")
	}
	if c.URL == "" {
		return fmt.Errorf("support_channel.url is required when support_channel.name is set")
	}
	parsed, err := url.Parse(c.URL)
	if err != nil {
		return fmt.Errorf("support_channel.url is invalid: %w", err)
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return fmt.Errorf("support_channel.url must use http or https")
	}
	if parsed.Host == "" {
		return fmt.Errorf("support_channel.url must include a host")
	}
	if parsed.User != nil {
		return fmt.Errorf("support_channel.url must not include credentials")
	}
	return nil
}

// The agent hint is appended to plan comments under GitHub's comment size
// cap, so the free-text hint must be bounded — an unbounded footer could push
// an otherwise budget-fitting plan comment over the cap and GitHub would
// reject it outright. The hint is delivered as a single HTML-comment line, so
// embedded newlines or a comment terminator would break out of it and render
// the hint on the PR page.
const maxAgentHintChars = 300

// htmlCommentTerminators end an HTML comment. A hint containing one would
// close the comment early and render its tail on the PR page: the HTML parsing
// spec ends a comment on the bang form as well as the plain one.
var htmlCommentTerminators = []string{"-->", "--!>"}

// maxCLINameChars bounds cli_name, which every CLI command hint in a PR
// comment repeats.
const maxCLINameChars = 100

// HintCLIName is the tool name CLI command hints in PR comments start with:
// the configured cli_name, or the CLI's own default when none is set.
func (c *ServerConfig) HintCLIName() string {
	if c == nil || c.CLIName == "" {
		return cliname.DefaultName
	}
	return c.CLIName
}

// validateCLIName rejects a cli_name that cannot render as the start of an
// inline-code command hint: one that is blank, padded, spans lines, carries a
// backtick that would close the code span, or carries a format character (a
// bidi override or zero-width character) that would make the hint an operator
// sees differ from the command they copy.
func validateCLIName(name string) error {
	if name == "" {
		return nil
	}
	if count := utf8.RuneCountInString(name); count > maxCLINameChars {
		return fmt.Errorf("cli_name must be at most %d characters (got %d)", maxCLINameChars, count)
	}
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("cli_name must not be blank")
	}
	if strings.TrimSpace(name) != name {
		return fmt.Errorf("cli_name contains leading or trailing whitespace")
	}
	if strings.Contains(name, "`") {
		return fmt.Errorf("cli_name must not contain a backtick: it would close the inline code a command hint renders in")
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.In(r, unicode.Zl, unicode.Zp) {
			return fmt.Errorf("cli_name must be a single line with no control characters")
		}
		if unicode.Is(unicode.Cf, r) {
			return fmt.Errorf("cli_name must not contain format character %U: it would render differently from the command an operator copies", r)
		}
	}
	return nil
}

func validateAgentHint(hint string) error {
	if hint == "" {
		return nil
	}
	if count := utf8.RuneCountInString(hint); count > maxAgentHintChars {
		return fmt.Errorf("agent_hint must be at most %d characters (got %d)", maxAgentHintChars, count)
	}
	if strings.ContainsAny(hint, "\r\n") {
		return fmt.Errorf("agent_hint must be a single line")
	}
	for _, terminator := range htmlCommentTerminators {
		if strings.Contains(hint, terminator) {
			return fmt.Errorf("agent_hint must not contain %q: it would terminate the HTML comment the hint is delivered in", terminator)
		}
	}
	if strings.TrimSpace(hint) != hint {
		return fmt.Errorf("agent_hint contains leading or trailing whitespace")
	}
	return nil
}

// TernClient uses the same deployment/environment key for remote deployments
// and local database clients. Reject ambiguous config before runtime routing can
// choose the wrong backend.
func (c *ServerConfig) validateNoLocalRemoteRouteCollision() error {
	for database, dbConfig := range c.Databases {
		remoteEnvironments, ok := c.TernDeployments[database]
		if !ok {
			continue
		}
		for environment, envConfig := range dbConfig.Environments {
			if !envConfig.HasLocalDSN() {
				continue
			}
			if remoteEnvironments[environment] == "" {
				continue
			}
			return fmt.Errorf("database %q environment %q uses a local dsn but tern_deployments also defines deployment %q for that environment. Rename the database or deployment to avoid ambiguous routing", database, environment, database)
		}
	}
	return nil
}

// validateGitHubAppsConfig validates the multi-App config shape and its
// interaction with the legacy single-App GitHub field and per-repo routing.
//
// Rules (mirroring the documented back-compat matrix):
//   - github: and apps: are mutually exclusive.
//   - If apps: is set, each entry must declare a non-empty app-id, private-key,
//     and webhook-secret, and the map key must be non-empty.
//   - If apps: is set, every entry in repos: MUST set github_app to one of
//     the configured app names.
//   - If apps: is NOT set, repos must not declare github_app (it would be a
//     silently ignored field, which we want to fail closed on).
func (c *ServerConfig) validateGitHubAppsConfig() error {
	hasGitHub := c.GitHub.AppID != "" || c.GitHub.PrivateKey != "" || c.GitHub.WebhookSecret != "" || c.GitHub.PreviousWebhookSecret != "" || c.GitHub.PreviousRepoWebhookSecret != "" || c.GitHub.CheckName != "" || len(c.GitHub.TrustedCheckAppSlugs) > 0 || c.GitHub.PromotionCheckName != "" || c.GitHub.QuotaReserve != 0
	hasApps := c.Apps != nil

	if hasGitHub && hasApps {
		return fmt.Errorf("github: and apps: are mutually exclusive. Configure one or the other")
	}

	if hasGitHub {
		if err := validateUniqueNames("github.trusted-check-app-slugs", c.GitHub.TrustedCheckAppSlugs); err != nil {
			return err
		}
		if err := c.GitHub.validatePromotionCheckName("github"); err != nil {
			return err
		}
		if err := c.GitHub.validateQuotaReserve("github"); err != nil {
			return err
		}
		if err := c.GitHub.validatePreviousWebhookSecrets("github"); err != nil {
			return err
		}
	}

	if hasApps {
		if len(c.Apps) == 0 {
			return fmt.Errorf("apps: is configured but contains no entries")
		}
		for name, app := range c.Apps {
			if name == "" {
				return fmt.Errorf("apps: contains an entry with an empty name")
			}
			if app.AppID == "" {
				return fmt.Errorf("app %q missing app-id", name)
			}
			if app.PrivateKey == "" {
				return fmt.Errorf("app %q missing private-key", name)
			}
			if app.WebhookSecret == "" {
				return fmt.Errorf("app %q missing webhook-secret", name)
			}
			if app.PreviousRepoWebhookSecret != "" {
				return fmt.Errorf("app %q sets previous-repo-webhook-secret, but repository webhooks are not served when apps: is configured. Remove it", name)
			}
			if err := validateUniqueNames(fmt.Sprintf("app %q trusted-check-app-slugs", name), app.TrustedCheckAppSlugs); err != nil {
				return err
			}
			if err := app.validatePromotionCheckName(fmt.Sprintf("app %q", name)); err != nil {
				return err
			}
			if err := app.validateQuotaReserve(fmt.Sprintf("app %q", name)); err != nil {
				return err
			}
		}
		for repo, repoConfig := range c.Repos {
			if repoConfig.GitHubApp == "" {
				return fmt.Errorf("repository %q is missing github_app (required when apps: is configured)", repo)
			}
			if _, ok := c.Apps[repoConfig.GitHubApp]; !ok {
				return fmt.Errorf("repository %q references unknown github_app %q", repo, repoConfig.GitHubApp)
			}
		}
		return nil
	}

	// Apps not configured — github_app on a repo would be silently ignored,
	// so reject it explicitly to avoid surprising operators.
	for repo, repoConfig := range c.Repos {
		if repoConfig.GitHubApp != "" {
			return fmt.Errorf("repository %q sets github_app %q but apps: is not configured", repo, repoConfig.GitHubApp)
		}
	}
	return nil
}

// validateQuotaReserve rejects a negative quota-reserve, which could only be a
// typo: a reserve below zero would hold nothing back.
func (g GitHubConfig) validateQuotaReserve(context string) error {
	if g.QuotaReserve < 0 {
		return fmt.Errorf("%s quota-reserve must not be negative, got %d. Set 0 to disable the reserve", context, g.QuotaReserve)
	}
	return nil
}

// validatePromotionCheckName rejects a promotion-check-name override that no
// deployment this App trusts could satisfy. A base name different from this
// App's own check-name can only be published by another deployment's App, so
// with trusted-check-app-slugs empty the promotion gate would reject every
// Check Run under that name and block every apply.
func (g GitHubConfig) validatePromotionCheckName(context string) error {
	name := strings.TrimSpace(g.PromotionCheckName)
	if name == "" || name == g.CheckRunNameBase() {
		return nil
	}
	if len(g.TrustedCheckAppSlugs) == 0 {
		return fmt.Errorf("%s sets promotion-check-name %q, which differs from its own check-name base %q, but trusted-check-app-slugs is empty. The promotion gate only accepts that Check Run from a trusted sibling App, so every apply would be blocked", context, name, g.CheckRunNameBase())
	}
	return nil
}

// validateDatabaseEnvironmentOrder checks a database's environment_order
// override against the database's configured environments and this instance's
// environment scope. Both directions fail fast at startup because each
// mismatch would silently block applies at runtime: a configured environment
// absent from the override is rejected as an unlisted apply target, and a
// locally-owned override entry with no configuration makes every later
// environment wait on a prior check that can never exist. Entries owned by a
// peer instance (outside allowed_environments) may legitimately be absent
// locally — the promotion gate resolves them through the GitHub Checks API.
func (c *ServerConfig) validateDatabaseEnvironmentOrder(name string, db DatabaseConfig) error {
	if len(db.EnvironmentOrder) == 0 {
		return nil
	}
	if err := validateUniqueNames(fmt.Sprintf("database %q environment_order", name), db.EnvironmentOrder); err != nil {
		return err
	}
	for env := range db.Environments {
		if !slices.Contains(db.EnvironmentOrder, env) {
			return fmt.Errorf("database %q environment %q is configured but missing from the database environment_order. Applies to it will be blocked as unlisted", name, env)
		}
	}
	for _, env := range db.EnvironmentOrder {
		if !c.IsEnvironmentAllowed(env) {
			continue
		}
		if _, ok := db.Environments[env]; !ok {
			return fmt.Errorf("database %q environment_order lists %q but the database does not configure it. Applies to later environments will wait on a prior check that can never exist", name, env)
		}
	}
	return nil
}

func validateUniqueNames(field string, names []string) error {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name == "" {
			return fmt.Errorf("%s contains an empty value", field)
		}
		if strings.TrimSpace(name) != name {
			return fmt.Errorf("%s contains value %q with leading or trailing whitespace", field, name)
		}
		if _, ok := seen[name]; ok {
			return fmt.Errorf("%s contains duplicate value %q", field, name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// aggregateCheckNameBases returns the distinct aggregate Check Run base names
// this deployment publishes: the legacy single-App base or every multi-App
// base. The default base applies even when check-name is unset, since SchemaBot
// publishes "SchemaBot" by default.
func (c *ServerConfig) aggregateCheckNameBases() []string {
	seen := make(map[string]struct{})
	var bases []string
	add := func(base string) {
		if base == "" {
			return
		}
		if _, ok := seen[base]; ok {
			return
		}
		seen[base] = struct{}{}
		bases = append(bases, base)
	}
	if len(c.Apps) > 0 {
		for _, app := range c.Apps {
			add(app.CheckRunNameBase())
		}
		return bases
	}
	add(c.GitHub.CheckRunNameBase())
	return bases
}

// isAggregateCheckName reports whether name is SchemaBot's own aggregate Check
// Run name for base: the base itself or its environment-scoped form
// "base (<env>)".
func isAggregateCheckName(name, base string) bool {
	if name == base {
		return true
	}
	return strings.HasPrefix(name, base+" (") && strings.HasSuffix(name, ")")
}

// validateRequiredChecksNotAggregate rejects a required_checks entry that names
// SchemaBot's own aggregate Check Run. SchemaBot's checks are excluded from the
// passing-checks gate to avoid self-deadlock, so an aggregate name listed in
// required_checks would be silently unenforced — the gate would treat it as
// always satisfied. Failing config load makes the misconfiguration visible
// instead of producing a gate that never blocks on the named check.
func (c *ServerConfig) validateRequiredChecksNotAggregate() error {
	if len(c.RequiredChecks) == 0 {
		return nil
	}
	bases := c.aggregateCheckNameBases()
	for _, name := range c.RequiredChecks {
		for _, base := range bases {
			if isAggregateCheckName(name, base) {
				return fmt.Errorf("required_checks entry %q names SchemaBot's own aggregate check (base %q). SchemaBot checks are excluded from the passing-checks gate, so this entry would never be enforced", name, base)
			}
		}
	}
	return nil
}

// Database returns the database configuration for the given name.
// Returns nil if not found.
func (c *ServerConfig) Database(name string) *DatabaseConfig {
	if db, ok := c.DatabaseConfigs()[name]; ok {
		return &db
	}
	return nil
}

// DatabaseApp returns the registered application for a logical database.
func (c *ServerConfig) DatabaseApp(database string) string {
	if db, ok := c.DatabaseConfigs()[database]; ok {
		return db.App
	}
	return ""
}

// DatabaseEnvironment returns the environment configuration for a database.
// Returns nil if not found.
func (c *ServerConfig) DatabaseEnvironment(database, environment string) *EnvironmentConfig {
	db := c.Database(database)
	if db == nil {
		return nil
	}
	if env, ok := db.Environments[environment]; ok {
		return &env
	}
	return nil
}

// CutoverPolicyFor returns the resolved cutover policy for a database+environment.
// An explicit cutover_policy always wins. Left unset, an environment whose
// every member comes from a targets list (routesOnlyThroughTargetsLists)
// defaults to CutoverPolicyParallel: those targets each hold their own schema,
// so their copies run side by side and each target becomes eligible to cut over
// as soon as its own copy is ready, bounded by the server's max_drivers_per_apply.
// An earlier target holds a later one's cutover only while it has failed, is
// retrying, or was stopped, cancelled or reverted. Every other environment, and
// an unconfigured one, defaults to CutoverPolicyRolling, the fully serial rollout.
func (c *ServerConfig) CutoverPolicyFor(database, environment string) string {
	env := c.DatabaseEnvironment(database, environment)
	if env == nil {
		return storage.CutoverPolicyRolling
	}
	if env.CutoverPolicy != "" {
		return env.CutoverPolicy
	}
	if env.routesOnlyThroughTargetsLists() {
		return storage.CutoverPolicyParallel
	}
	return storage.CutoverPolicyRolling
}

// OnFailure returns the resolved rollout-continuation policy for a
// database+environment. It defaults to OnFailureHalt when the environment is
// unconfigured or leaves on_failure unset, preserving stop-at-first-failure as
// the safe default.
func (c *ServerConfig) OnFailure(database, environment string) string {
	env := c.DatabaseEnvironment(database, environment)
	if env == nil || env.OnFailure == "" {
		return storage.OnFailureHalt
	}
	return env.OnFailure
}

// DatabaseNotConfiguredError reports that a database has no entry in this
// server's databases registry. Callers use it to distinguish "this server does
// not own the database" from other configuration failures — on repos where
// deployments share PR commands, a database missing from the registry means
// another deployment owns the work.
type DatabaseNotConfiguredError struct {
	Database string
}

func (e *DatabaseNotConfiguredError) Error() string {
	return fmt.Sprintf("database %q is not configured on this server", e.Database)
}

// EnvironmentNotConfiguredError reports that a configured database has no
// entry for the requested environment. Callers use it to distinguish a
// caller-supplied environment miss from server-side configuration failures
// such as an invalid deployments map.
type EnvironmentNotConfiguredError struct {
	Database    string
	Environment string
}

func (e *EnvironmentNotConfiguredError) Error() string {
	return fmt.Sprintf("database %q environment %q is not configured on this server", e.Database, e.Environment)
}

// DatabaseEnvironments returns the environments configured server-side for a
// database, ordered by the database's effective promotion order. Returns
// *DatabaseNotConfiguredError when the database has no registry entry.
func (c *ServerConfig) DatabaseEnvironments(database string) ([]string, error) {
	if c == nil {
		return nil, fmt.Errorf("server config is nil")
	}
	db := c.Database(database)
	if db == nil {
		return nil, &DatabaseNotConfiguredError{Database: database}
	}
	environments := make([]string, 0, len(db.Environments))
	for environment := range db.Environments {
		environments = append(environments, environment)
	}
	return c.OrderedEnvironmentsForDatabase(database, environments), nil
}

// ResolveDatabaseTarget returns the complete routing metadata for a configured
// database/environment. Local targets use the database name for deployment and
// target; remote targets use the configured Tern deployment and opaque target.
//
// For environments configured with a deployments map (multi-deployment), this
// returns the single deployment when exactly one is configured and otherwise
// errors. Callers that need the full set MUST use ResolveDatabaseTargets.
func (c *ServerConfig) ResolveDatabaseTarget(database, environment string) (routing.ExecutionTarget, error) {
	targets, err := c.ResolveDatabaseTargets(database, environment)
	if err != nil {
		return routing.ExecutionTarget{}, err
	}
	if len(targets) != 1 {
		return routing.ExecutionTarget{}, fmt.Errorf("database %q environment %q resolves to %d deployments. Use ResolveDatabaseTargets", database, environment, len(targets))
	}
	return targets[0], nil
}

// ResolvePrimaryDatabaseTarget returns the primary deployment for a configured
// database/environment: the first entry in rollout order (explicit
// deployment_order when set, otherwise alphabetical). For single-deployment
// environments this is the only target; for multi-deployment environments it is
// the lead deployment the rollout starts from.
//
// Use this where a single representative route is needed but a multi-deployment
// environment must not be rejected — planning a schema diff, routing a progress
// poll, or labelling a metric. The deployment chosen here matches the apply
// row's own stored deployment (createStoredApply uses the same primary), while
// the apply itself fans out across the full target set at create time.
// Callers that require exactly one configured deployment use
// ResolveDatabaseTarget; callers that act on every deployment use
// ResolveDatabaseTargets.
func (c *ServerConfig) ResolvePrimaryDatabaseTarget(database, environment string) (routing.ExecutionTarget, error) {
	targets, err := c.ResolveDatabaseTargets(database, environment)
	if err != nil {
		return routing.ExecutionTarget{}, err
	}
	if len(targets) == 0 {
		return routing.ExecutionTarget{}, fmt.Errorf("database %q environment %q resolved no deployments", database, environment)
	}
	return targets[0], nil
}

// orderedDeploymentKeys returns the keys of a deployments map in rollout order:
// the explicit deployment_order when set, otherwise alphabetical for
// deterministic resolution. When an order is given it is validated to be a
// permutation of the map keys.
func orderedDeploymentKeys(deployments map[string]DeploymentTarget, order []string, context string) ([]string, error) {
	for deployment := range deployments {
		if deployment == "" {
			return nil, fmt.Errorf("%s has a deployments map entry with an empty key", context)
		}
	}
	if len(order) == 0 {
		keys := make([]string, 0, len(deployments))
		for deployment := range deployments {
			keys = append(keys, deployment)
		}
		slices.Sort(keys)
		return keys, nil
	}
	if err := validateDeploymentOrder(deployments, order, context); err != nil {
		return nil, err
	}
	return slices.Clone(order), nil
}

// validateDeploymentOrder checks that deployment_order lists every key in the
// deployments map exactly once, with no empty, duplicate, or unknown entries.
func validateDeploymentOrder(deployments map[string]DeploymentTarget, order []string, context string) error {
	for deployment := range deployments {
		if deployment == "" {
			return fmt.Errorf("%s has a deployments map entry with an empty key", context)
		}
	}
	seen := make(map[string]bool, len(order))
	for _, deployment := range order {
		if deployment == "" {
			return fmt.Errorf("%s deployment_order has an empty entry", context)
		}
		if seen[deployment] {
			return fmt.Errorf("%s deployment_order has duplicate entry %q", context, deployment)
		}
		if _, ok := deployments[deployment]; !ok {
			return fmt.Errorf("%s deployment_order references unknown deployment %q", context, deployment)
		}
		seen[deployment] = true
	}
	for deployment := range deployments {
		if !seen[deployment] {
			return fmt.Errorf("%s deployment_order is missing deployment %q", context, deployment)
		}
	}
	return nil
}

// MemberPlanningFor reports how the rollout members of a database/environment
// relate to each other, which decides whether a difference between them is
// drift that blocks a review.
//
// An environment plans its members independently when it spells any of its
// routing as a targets list — at the environment level or inside a deployments
// map entry. Every other shape is mirrored, so an environment that predates the
// targets spelling, or does not use it, keeps blocking on drift.
//
// The choice is per environment rather than per member: an environment whose
// members are distinct targets has no pair of members that should be expected
// to match, so extending independent planning to the whole environment does not
// silence a comparison that would otherwise have been meaningful.
func (c *ServerConfig) MemberPlanningFor(database, environment string) (MemberPlanning, error) {
	if c == nil {
		return PlanMirrored, fmt.Errorf("server config is nil")
	}
	dbConfig := c.Database(database)
	if dbConfig == nil {
		return PlanMirrored, &DatabaseNotConfiguredError{Database: database}
	}
	envConfig, ok := dbConfig.Environments[environment]
	if !ok {
		return PlanMirrored, &EnvironmentNotConfiguredError{Database: database, Environment: environment}
	}
	if envConfig.UsesTargetsList() {
		return PlanIndependent, nil
	}
	return PlanMirrored, nil
}

// ResolveTargets implements routing.Resolver using this server's static
// configuration.
func (c *ServerConfig) ResolveTargets(_ context.Context, req routing.Request) ([]routing.ExecutionTarget, error) {
	return c.ResolveDatabaseTargets(req.Database, req.Environment)
}

// ResolveDatabaseTargets returns the complete routing metadata for a configured
// database/environment as one or more deployment slices. Single-deployment
// configurations (scalar target/deployment or local DSN) return a one-element
// slice; multi-deployment environments return one element per entry in the
// deployments map, ordered deterministically by deployment key.
func (c *ServerConfig) ResolveDatabaseTargets(database, environment string) ([]routing.ExecutionTarget, error) {
	if c == nil {
		return nil, fmt.Errorf("server config is nil")
	}
	dbConfig := c.Database(database)
	if dbConfig == nil {
		return nil, &DatabaseNotConfiguredError{Database: database}
	}
	envConfig, ok := dbConfig.Environments[environment]
	if !ok {
		return nil, &EnvironmentNotConfiguredError{Database: database, Environment: environment}
	}

	if envConfig.HasLocalDSN() {
		return []routing.ExecutionTarget{{
			DatabaseType: dbConfig.Type,
			Deployment:   database,
			Target:       database,
		}}, nil
	}

	// A non-nil deployments map is authoritative — fall through to scalar
	// routing only when the map was not configured at all. This mirrors the
	// validation in Validate() so an explicitly empty `deployments: {}` (or
	// one with an empty key) returns the same clear error here.
	if envConfig.Deployments != nil {
		if len(envConfig.Deployments) == 0 {
			return nil, fmt.Errorf("database %q environment %q deployments map is empty", database, environment)
		}
		deployments, err := orderedDeploymentKeys(envConfig.Deployments, envConfig.DeploymentOrder, fmt.Sprintf("database %q environment %q", database, environment))
		if err != nil {
			return nil, err
		}
		out := make([]routing.ExecutionTarget, 0, len(deployments))
		for _, deployment := range deployments {
			dt := envConfig.Deployments[deployment]
			targets, err := resolveTargetList(fmt.Sprintf("database %q environment %q deployment %q", database, environment, deployment), dt.Target, dt.Targets)
			if err != nil {
				return nil, err
			}
			if len(targets) == 0 {
				return nil, fmt.Errorf("database %q environment %q deployment %q missing target", database, environment, deployment)
			}
			for _, entry := range targets {
				out = append(out, routing.ExecutionTarget{
					DatabaseType: dbConfig.Type,
					Deployment:   deployment,
					Target:       entry.Target,
					Namespaces:   slices.Clone(entry.Namespaces),
				})
			}
		}
		return out, nil
	}

	targets, err := resolveTargetList(fmt.Sprintf("database %q environment %q", database, environment), envConfig.Target, envConfig.Targets)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("database %q environment %q missing server-side target", database, environment)
	}
	if envConfig.Deployment == "" {
		return nil, fmt.Errorf("database %q environment %q missing server-side deployment", database, environment)
	}
	out := make([]routing.ExecutionTarget, 0, len(targets))
	for _, entry := range targets {
		out = append(out, routing.ExecutionTarget{
			DatabaseType: dbConfig.Type,
			Deployment:   envConfig.Deployment,
			Target:       entry.Target,
			Namespaces:   slices.Clone(entry.Namespaces),
		})
	}
	return out, nil
}

// IsRepoAllowed returns whether the given repository is permitted to use SchemaBot.
// If the receiver is nil, Repos is empty, or Repos is nil, all repositories are
// allowed. If Repos is populated, only listed repositories are allowed.
func (c *ServerConfig) IsRepoAllowed(repo string) bool {
	if c == nil || len(c.Repos) == 0 {
		return true
	}
	_, ok := c.Repos[storage.CanonicalKey(repo)]
	return ok
}

// AreChecksEnabled returns whether SchemaBot should publish GitHub Check Runs
// for the given repository. Repositories not present in the server-side repo
// config use the default enabled behavior. A listen-only repository never
// publishes Check Runs.
func (c *ServerConfig) AreChecksEnabled(repo string) bool {
	if c == nil || len(c.Repos) == 0 {
		return true
	}
	repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
	if !ok {
		return true
	}
	if repoConfig.ListenOnly {
		return false
	}
	if repoConfig.EnableChecks == nil {
		return true
	}
	return *repoConfig.EnableChecks
}

// validateListenOnlyRepo rejects settings that ask a listen-only repository
// to write to GitHub. Check Runs are writes, and an aggregate leader or
// participant exists to publish or nudge a check other deployments rely on,
// so either combination would be a config that cannot do what it says.
func validateListenOnlyRepo(repo string, repoConfig RepoConfig) error {
	if !repoConfig.ListenOnly {
		return nil
	}
	if repoConfig.EnableChecks != nil && *repoConfig.EnableChecks {
		return fmt.Errorf("repos %q: listen_only cannot be combined with enable_checks: true, because a listen-only repository never publishes Check Runs", repo)
	}
	if repoConfig.Aggregate != nil {
		return fmt.Errorf("repos %q: listen_only cannot be combined with aggregate, because a listen-only repository never publishes or nudges a check", repo)
	}
	return nil
}

// HasListenOnlyRepos reports whether any configured repository is
// listen-only. A GitHub client installs its listen-only guard only when one
// is, so a deployment without listen-only repositories sends every request
// unchanged.
func (c *ServerConfig) HasListenOnlyRepos() bool {
	if c == nil {
		return false
	}
	for _, repoConfig := range c.Repos {
		if repoConfig.ListenOnly {
			return true
		}
	}
	return false
}

// IsRepoListenOnly returns whether SchemaBot reads from the repository without
// ever writing to it. Only a repository configured with listen_only: true is.
func (c *ServerConfig) IsRepoListenOnly(repo string) bool {
	if c == nil {
		return false
	}
	repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
	return ok && repoConfig.ListenOnly
}

// DeletesUnactionedPlanComments returns whether this server uses the
// delete-based plan comment retirement policy. It is the default: only an
// explicit delete_unactioned_plan_comments: false keeps the minimize-based
// policy.
func (c *ServerConfig) DeletesUnactionedPlanComments() bool {
	if c == nil || c.DeleteUnactionedPlanComments == nil {
		return true
	}
	return *c.DeleteUnactionedPlanComments
}

// ResolvedGitHubApp identifies which configured GitHub App owns a repository.
// Name is the logical key under ServerConfig.Apps ("default" for the legacy
// single-App shape). Config is a copy of the resolved credentials.
type ResolvedGitHubApp struct {
	Name   string
	Config GitHubAppConfig
}

// TrustedCheckAppSlugsForRepo returns the trusted sibling SchemaBot App slugs
// configured for the App that owns repo, or nil when the repo resolves to no
// App. Callers use this to recognize a sibling deployment by its bot identity
// (login "<slug>[bot]") with the same trust set that gates Check Run reads.
func (c *ServerConfig) TrustedCheckAppSlugsForRepo(repo string) []string {
	app, err := c.ResolveGitHubAppForRepo(repo)
	if err != nil {
		slog.Warn("no GitHub App resolves for repo; treating its trusted check App slugs as empty",
			"repo", repo, "error", err)
		return nil
	}
	return app.Config.TrustedCheckAppSlugs
}

// ErrRepoNotConfigured reports that a repository has no entry in the repos
// config at all — as opposed to a declared repo whose App mapping is broken.
// Callers use it to tell routine traffic from unmanaged repositories apart
// from a misconfigured managed repository.
var ErrRepoNotConfigured = errors.New("repository is not declared in the repos config")

// RepoGitHubAppNotConfiguredError reports a repository declared in the repos
// config whose github_app is empty (App is "") or names no entry in the apps
// config. It is the broken App mapping ErrRepoNotConfigured is told apart from,
// and like it, the operator fixes it in config; a retry cannot.
type RepoGitHubAppNotConfiguredError struct {
	Repo string
	App  string
}

func (e *RepoGitHubAppNotConfiguredError) Error() string {
	if e.App == "" {
		return fmt.Sprintf("repository %q is missing github_app", e.Repo)
	}
	return fmt.Sprintf("repository %q references unknown github_app %q", e.Repo, e.App)
}

// ResolveGitHubAppForRepo returns the GitHub App that owns webhooks and
// outbound GitHub API calls for the given repository.
//
// Resolution rules:
//   - If ServerConfig.Apps is configured, the repo MUST be declared in
//     ServerConfig.Repos with a non-empty GitHubApp that names an entry in
//     ServerConfig.Apps. Unknown repos return an error wrapping
//     ErrRepoNotConfigured; unknown app names return an error.
//   - Otherwise the legacy single-App ServerConfig.GitHub is returned under
//     the synthetic name "default" so callers can treat both shapes uniformly.
//   - If neither Apps nor a configured GitHub is present, an error is returned.
func (c *ServerConfig) ResolveGitHubAppForRepo(repo string) (ResolvedGitHubApp, error) {
	if c == nil {
		return ResolvedGitHubApp{}, fmt.Errorf("server config is nil")
	}
	if len(c.Apps) > 0 {
		repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
		if !ok {
			return ResolvedGitHubApp{}, fmt.Errorf("repository %q: %w", repo, ErrRepoNotConfigured)
		}
		if repoConfig.GitHubApp == "" {
			return ResolvedGitHubApp{}, &RepoGitHubAppNotConfiguredError{Repo: repo}
		}
		appCfg, ok := c.Apps[repoConfig.GitHubApp]
		if !ok {
			return ResolvedGitHubApp{}, &RepoGitHubAppNotConfiguredError{Repo: repo, App: repoConfig.GitHubApp}
		}
		return ResolvedGitHubApp{Name: repoConfig.GitHubApp, Config: appCfg}, nil
	}
	if _, err := c.GitHub.ResolveCredentials(); err != nil {
		return ResolvedGitHubApp{}, fmt.Errorf("default GitHub App: %w", err)
	}
	return ResolvedGitHubApp{Name: "default", Config: c.GitHub}, nil
}

// ReposServedByGitHubApp returns the configured repositories whose webhooks and
// API calls go through the named App, sorted. restricted is false when the
// config does not enumerate repositories at all (single-App, empty repos
// config), meaning the App may serve any repository it is installed on. With
// Apps configured, the list is the repos whose github_app names the App, so an
// App no repository points at serves none.
func (c *ServerConfig) ReposServedByGitHubApp(name string) (repos []string, restricted bool) {
	if c == nil {
		return nil, false
	}
	if len(c.Apps) == 0 && len(c.Repos) == 0 {
		return nil, false
	}
	for repo, repoConfig := range c.Repos {
		if len(c.Apps) > 0 && repoConfig.GitHubApp != name {
			continue
		}
		repos = append(repos, repo)
	}
	slices.Sort(repos)
	return repos, true
}

// ResolveGitHubAppsByID resolves every configured App's app-id and returns
// a map keyed by the resolved int64 ID. Used at startup by the webhook
// runtime to build the inbound-dispatch table that maps the App ID carried
// in the X-GitHub-Hook-Installation-Target-ID header to the configured App
// name.
//
// Returns an error if any App has an empty or unparseable app-id, or if two
// configured Apps resolve to the same ID — both are ambiguous misconfigurations
// that would make header-keyed dispatch undefined.
//
// Legacy single-App configs (ServerConfig.GitHub set, ServerConfig.Apps empty)
// are also resolved so callers can use a single uniform path; the resulting
// map will contain a single entry under name "default". The error for that
// shape wraps the ResolveCredentials classification, so a caller can tell an
// App that is not configured from one whose credentials are unavailable.
func (c *ServerConfig) ResolveGitHubAppsByID() (map[int64]ResolvedGitHubApp, error) {
	if c == nil {
		return nil, fmt.Errorf("server config is nil")
	}
	if len(c.Apps) == 0 {
		creds, err := c.GitHub.ResolveCredentials()
		if err != nil {
			return nil, fmt.Errorf("default GitHub App: %w", err)
		}
		return map[int64]ResolvedGitHubApp{creds.AppID: {Name: "default", Config: c.GitHub}}, nil
	}
	out := make(map[int64]ResolvedGitHubApp, len(c.Apps))
	for name, app := range c.Apps {
		id, err := app.ResolveAppID()
		if err != nil {
			return nil, fmt.Errorf("app %q: %w", name, err)
		}
		if id == 0 {
			return nil, fmt.Errorf("app %q has no app-id configured (empty or 0)", name)
		}
		if existing, ok := out[id]; ok {
			return nil, fmt.Errorf("apps %q and %q resolve to the same app-id %d", existing.Name, name, id)
		}
		out[id] = ResolvedGitHubApp{Name: name, Config: app}
	}
	return out, nil
}

// IsEnvironmentAllowed returns whether the given environment is handled by this
// SchemaBot instance. If the receiver is nil, AllowedEnvironments is empty, or
// AllowedEnvironments is nil, all environments are allowed.
func (c *ServerConfig) IsEnvironmentAllowed(env string) bool {
	if c == nil || len(c.AllowedEnvironments) == 0 {
		return true
	}
	return slices.Contains(c.AllowedEnvironments, env)
}

// ShouldRespondToTenant returns whether this instance should handle a PR
// command scoped with `--tenant`. Untargeted commands remain eligible for the
// normal environment and unscoped-command routing. Targeted commands are handled
// only by the instance whose configured tenant matches exactly.
func (c *ServerConfig) ShouldRespondToTenant(tenant string) bool {
	if tenant == "" {
		return true
	}
	return c != nil && c.Tenant == tenant
}

func isValidTenantName(tenant string) bool {
	for i, r := range tenant {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case i > 0 && (r == '_' || r == '-'):
		default:
			return false
		}
	}
	return true
}

// KnownEnvironments returns every environment name visible in this instance's
// configuration: its own allowed environments, the server-owned promotion
// order (which lists peer-owned environments in environment-isolated
// deployments), each database's environment_order override, and each
// database's routing environments. The result is sorted and deduplicated. A
// command environment outside this set belongs to no SchemaBot instance and
// can be rejected instead of deferred to a peer.
func (c *ServerConfig) KnownEnvironments() []string {
	if c == nil {
		return nil
	}
	seen := make(map[string]struct{})
	add := func(envs ...string) {
		for _, env := range envs {
			if env != "" {
				seen[env] = struct{}{}
			}
		}
	}
	add(c.AllowedEnvironments...)
	add(c.PromotionEnvironmentOrder()...)
	for _, db := range c.DatabaseConfigs() {
		add(db.EnvironmentOrder...)
		for env := range db.Environments {
			add(env)
		}
	}
	envs := make([]string, 0, len(seen))
	for env := range seen {
		envs = append(envs, env)
	}
	slices.Sort(envs)
	return envs
}

// IsEnvironmentKnown reports whether the environment appears anywhere in this
// instance's configuration — the same set KnownEnvironments returns — checked
// by direct membership so the webhook command path does not materialize and
// sort the full list on every lookup.
func (c *ServerConfig) IsEnvironmentKnown(env string) bool {
	if c == nil || env == "" {
		return false
	}
	order := c.EnvironmentOrder
	if len(order) == 0 {
		order = defaultEnvironmentOrder
	}
	if slices.Contains(c.AllowedEnvironments, env) || slices.Contains(order, env) {
		return true
	}
	for _, db := range c.DatabaseConfigs() {
		if _, ok := db.Environments[env]; ok {
			return true
		}
		if slices.Contains(db.EnvironmentOrder, env) {
			return true
		}
	}
	return false
}

// PromotionEnvironmentOrder returns the server-owned environment promotion
// order used by PR apply gating.
func (c *ServerConfig) PromotionEnvironmentOrder() []string {
	if c == nil || len(c.EnvironmentOrder) == 0 {
		return slices.Clone(defaultEnvironmentOrder)
	}
	return slices.Clone(c.EnvironmentOrder)
}

// ServesFirstPromotionEnvironment reports whether this instance serves the
// first environment in the server-owned promotion order, and names that
// environment. A deployment serving every environment serves the first one.
// Where several deployments split one repository's environments between them,
// exactly one serves the first, which makes it the one to answer an unscoped
// command (no -e) that only one of them should answer.
func (c *ServerConfig) ServesFirstPromotionEnvironment() (bool, string) {
	first := c.PromotionEnvironmentOrder()[0]
	return c.IsEnvironmentAllowed(first), first
}

// PromotionOrderForDatabase returns the environment promotion order used by PR
// apply gating for a database: the database's environment_order override when
// configured, otherwise the server-owned order. Databases without an override
// behave exactly as before the override existed.
func (c *ServerConfig) PromotionOrderForDatabase(database string) []string {
	if c == nil {
		return slices.Clone(defaultEnvironmentOrder)
	}
	if db := c.Database(database); db != nil && len(db.EnvironmentOrder) > 0 {
		return slices.Clone(db.EnvironmentOrder)
	}
	return c.PromotionEnvironmentOrder()
}

// OrderedEnvironments returns the enabled environments sorted by the server-owned
// promotion order. Unknown environments are appended alphabetically so callers
// get deterministic behavior even before a custom environment_order is added.
func (c *ServerConfig) OrderedEnvironments(enabled []string) []string {
	return orderEnvironments(c.PromotionEnvironmentOrder(), enabled)
}

// OrderedEnvironmentsForDatabase returns the enabled environments sorted by the
// database's effective promotion order: its environment_order override when
// configured, otherwise the server-owned order. Unknown environments are
// appended alphabetically so callers get deterministic behavior.
func (c *ServerConfig) OrderedEnvironmentsForDatabase(database string, enabled []string) []string {
	return orderEnvironments(c.PromotionOrderForDatabase(database), enabled)
}

// orderEnvironments sorts the enabled environments by the given promotion
// order, appending environments absent from the order alphabetically.
func orderEnvironments(order, enabled []string) []string {
	enabledSet := make(map[string]struct{}, len(enabled))
	for _, env := range enabled {
		if env == "" {
			continue
		}
		enabledSet[env] = struct{}{}
	}

	ordered := make([]string, 0, len(enabledSet))
	for _, env := range order {
		if _, ok := enabledSet[env]; ok {
			ordered = append(ordered, env)
			delete(enabledSet, env)
		}
	}

	if len(enabledSet) == 0 {
		return ordered
	}

	remaining := make([]string, 0, len(enabledSet))
	for env := range enabledSet {
		remaining = append(remaining, env)
	}
	slices.Sort(remaining)
	return append(ordered, remaining...)
}

// ShouldRespondToUnscoped returns whether this instance should respond to
// commands not scoped to a specific environment (help, invalid commands).
// Defaults to true when not configured.
func (c *ServerConfig) ShouldRespondToUnscoped() bool {
	if c == nil || c.RespondToUnscoped == nil {
		return true
	}
	return *c.RespondToUnscoped
}

// ShouldRequirePassingChecks returns whether apply should be blocked when
// non-SchemaBot PR checks are not passing. Defaults to true when not configured.
func (c *ServerConfig) ShouldRequirePassingChecks() bool {
	if c == nil || c.RequirePassingChecks == nil {
		return true
	}
	return *c.RequirePassingChecks
}

// DefaultMetricsPort is the port of the dedicated Prometheus metrics listener
// when metrics_port is not configured.
const DefaultMetricsPort = 9102

// MetricsListenPort returns the TCP port of the dedicated /metrics listener:
// metrics_port when configured, DefaultMetricsPort otherwise.
func (c *ServerConfig) MetricsListenPort() int {
	if c == nil || c.MetricsPort == 0 {
		return DefaultMetricsPort
	}
	return c.MetricsPort
}

// IsCheckRequired returns whether a PR check name is part of the configured
// checks gate. When no names are configured, every non-SchemaBot check remains
// in scope.
func (c *ServerConfig) IsCheckRequired(name string) bool {
	if c == nil || len(c.RequiredChecks) == 0 {
		return true
	}
	return slices.Contains(c.RequiredChecks, name)
}

// GitHubCheckNameBaseForRepo returns the aggregate GitHub Check Run base name
// for the App that owns repo.
func (c *ServerConfig) GitHubCheckNameBaseForRepo(repo string) string {
	if c == nil {
		return DefaultGitHubCheckName
	}
	if len(c.Apps) > 0 {
		repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
		if !ok {
			return DefaultGitHubCheckName
		}
		appConfig, ok := c.Apps[repoConfig.GitHubApp]
		if !ok {
			return DefaultGitHubCheckName
		}
		return appConfig.CheckRunNameBase()
	}
	return c.GitHub.CheckRunNameBase()
}

// SkipsUnrequiredBranches reports whether SchemaBot skips PRs whose final
// target neither is the default branch nor requires a SchemaBot check.
func (c *ServerConfig) SkipsUnrequiredBranches() bool {
	return c != nil && c.SkipUnrequiredBranches
}

// PromotionCheckNameBaseForRepo returns the aggregate Check Run base name the
// promotion gate queries when a prior environment of repo is owned by another
// deployment: the owning App's promotion-check-name when configured, otherwise
// that App's own check-name base.
func (c *ServerConfig) PromotionCheckNameBaseForRepo(repo string) string {
	if c == nil {
		return DefaultGitHubCheckName
	}
	if len(c.Apps) > 0 {
		repoConfig, ok := c.Repos[storage.CanonicalKey(repo)]
		if !ok {
			return DefaultGitHubCheckName
		}
		appConfig, ok := c.Apps[repoConfig.GitHubApp]
		if !ok {
			return DefaultGitHubCheckName
		}
		return appConfig.PromotionCheckRunNameBase()
	}
	return c.GitHub.PromotionCheckRunNameBase()
}

// StorageDSN returns the resolved storage DSN.
// It handles special prefixes (env:, file:) to read from various sources and
// can build a DSN from separate config/password references.
// When storage.dsn is not configured, it falls back to the dialect-neutral
// STORAGE_DSN environment variable, then to MYSQL_DSN, which is honored for
// every storage dialect as the legacy fallback name.
func (c *ServerConfig) StorageDSN() (string, error) {
	_, dsn, err := c.ResolveStorageDSN()
	return dsn, err
}

// ResolveStorageDSN resolves the storage connection once and returns both the
// value its reference resolved to and the DSN with storage.database applied.
// A caller that inspects the resolved value, for example to refuse an unset
// env: reference, parses the same value, and a remote resolver is asked once.
// When the reference resolves to nothing, both are empty.
func (c *ServerConfig) ResolveStorageDSN() (resolved, dsn string, err error) {
	resolved, err = c.resolveStorageDSN()
	if err != nil {
		return "", "", err
	}
	if resolved == "" || c.Storage.Database == "" {
		return resolved, resolved, nil
	}
	dsn, err = storageDatabaseDSN(c.Storage.Dialect, resolved, c.Storage.Database)
	if err != nil {
		return "", "", err
	}
	return resolved, dsn, nil
}

// StorageSchemaDSN returns the DSN that converges the storage schema:
// storage.schema_dsn when configured, otherwise StorageDSN.
//
// It resolves the storage DSN once and answers for that resolution. A caller
// that already holds the DSN its pool opens uses StorageSchemaDSNFor instead,
// so the pool and the schema it converges come from one resolution.
func (c *ServerConfig) StorageSchemaDSN() (string, error) {
	poolDSN, err := c.StorageDSN()
	if err != nil {
		return "", err
	}
	return c.StorageSchemaDSNFor(poolDSN)
}

// StorageSchemaDSNFor returns the DSN that converges the storage schema for a
// pool that opens poolDSN: poolDSN itself when storage.schema_dsn is not
// configured, otherwise the configured schema DSN.
//
// A configured schema DSN must name the same server and database as poolDSN,
// and every caller (startup, the storage schema API, and the storage CLI) gets
// that check here: otherwise the schema user would converge a database the
// pool never serves, under this config's destructive policy. The storage DSN
// is not resolved again, because a reference rewritten since the caller
// resolved it would name a database the caller's pool does not open.
func (c *ServerConfig) StorageSchemaDSNFor(poolDSN string) (string, error) {
	if c.Storage.SchemaDSN == "" {
		return poolDSN, nil
	}
	schemaDSN, err := secrets.Resolve(c.Storage.SchemaDSN, "")
	if err != nil {
		return "", fmt.Errorf("resolve storage schema_dsn: %w", err)
	}
	if c.Storage.Database != "" {
		if schemaDSN, err = storageDatabaseDSN(c.Storage.Dialect, schemaDSN, c.Storage.Database); err != nil {
			return "", fmt.Errorf("storage schema_dsn: %w", err)
		}
	}
	schemaTarget, err := mysqlStorageTarget(schemaDSN)
	if err != nil {
		return "", fmt.Errorf("storage schema_dsn: %w", err)
	}
	poolTarget, err := mysqlStorageTarget(poolDSN)
	if err != nil {
		return "", fmt.Errorf("storage dsn: %w", err)
	}
	if schemaTarget != poolTarget {
		return "", fmt.Errorf("storage.schema_dsn names %s but storage.dsn names %s. Both must name the same storage database", schemaTarget, poolTarget)
	}
	return schemaDSN, nil
}

// mysqlStorageTarget names the server and database a MySQL DSN connects to,
// without its credentials. Hostnames compare case-insensitively; database
// names do not, because MySQL database names can be case sensitive.
//
// pkg/serve has the same rule in storageTargetFor, which it uses to check a
// re-resolved DSN against the database the server booted on. The two must
// agree on which DSNs name one database, so change them together.
// TestSchemaDSNCheckAgreesWithBootTargetCheck in pkg/serve fails when they
// disagree.
func mysqlStorageTarget(dsn string) (string, error) {
	cfg, err := gomysql.ParseDSN(dsn)
	if err != nil {
		return "", fmt.Errorf("invalid MySQL storage connection")
	}
	return strings.ToLower(cfg.Addr) + "/" + cfg.DBName, nil
}

func (c *ServerConfig) resolveStorageDSN() (string, error) {
	if c.Storage.DSNFrom != nil {
		return c.Storage.DSNFrom.Resolve(storage.DatabaseTypeMySQL)
	}
	if c.Storage.DSN == "" {
		if dsn := os.Getenv("STORAGE_DSN"); dsn != "" {
			return dsn, nil
		}
	}
	return secrets.Resolve(c.Storage.DSN, "MYSQL_DSN")
}

func (c StorageConfig) validateLocalDSNConfig(context string) error {
	if c.DSN != "" && c.DSNFrom != nil {
		return fmt.Errorf("%s cannot configure both dsn and dsn_from", context)
	}
	if c.DSNFrom != nil {
		if err := c.DSNFrom.Validate(context, storage.DatabaseTypeMySQL); err != nil {
			return err
		}
	}
	dialect, err := c.ResolveDialect()
	if err != nil {
		return fmt.Errorf("%s: %w", context, err)
	}
	// dsn_from assembles a Go MySQL driver DSN, which no other dialect's
	// driver can parse, so the combination fails at validation instead of at
	// the first connection attempt.
	if dialect != schema.DialectMySQL && c.DSNFrom != nil {
		return fmt.Errorf("%s dsn_from builds a MySQL DSN and is not supported with dialect %q. Use dsn", context, dialect)
	}
	// On PostgreSQL the same host and database can still resolve to another
	// schema (search_path, role defaults), and the pool's session affinity is
	// only proven for the bootstrap connection, so a separate schema user is
	// MySQL-only until both are checked.
	if dialect != schema.DialectMySQL && c.SchemaDSN != "" {
		return fmt.Errorf("%s schema_dsn is only supported with dialect %q, not %q", context, schema.DialectMySQL, dialect)
	}
	// dsn_from reads the server and database from a secret, and schema_dsn
	// spells them out by hand. A secret rewritten with another host would
	// leave the two naming different databases and stop every instance at
	// startup, so the combination is refused at config load.
	if c.SchemaDSN != "" && c.DSNFrom != nil {
		return fmt.Errorf("%s cannot configure schema_dsn with dsn_from. Set dsn instead of dsn_from to use schema_dsn", context)
	}
	return c.Pool.Validate(context)
}

// ResolveDialect returns the storage database family selected by
// storage.dialect, defaulting to MySQL when unset. Matching is
// case-insensitive. An unknown value fails closed so a typo cannot silently
// run the MySQL storage flow against another database family.
func (c StorageConfig) ResolveDialect() (schema.Dialect, error) {
	switch schema.Dialect(strings.ToLower(strings.TrimSpace(c.Dialect))) {
	case "", schema.DialectMySQL:
		return schema.DialectMySQL, nil
	case schema.DialectPostgres:
		return schema.DialectPostgres, nil
	default:
		return "", fmt.Errorf("unsupported storage dialect %q (supported: %q, %q)", c.Dialect, schema.DialectMySQL, schema.DialectPostgres)
	}
}

// HasLocalDSN returns true when the environment should use a local database connection.
func (c EnvironmentConfig) HasLocalDSN() bool {
	return c.DSN != "" || c.DSNFrom != nil
}

func (c EnvironmentConfig) validateLocalDSNConfig(context, databaseType string) error {
	if c.DSN != "" && c.DSNFrom != nil {
		return fmt.Errorf("%s cannot configure both dsn and dsn_from", context)
	}
	if err := inventory.ValidateTableOwner(strings.ToLower(strings.TrimSpace(databaseType)), c.TableOwner); err != nil {
		return fmt.Errorf("%s: %w", context, err)
	}
	if c.DSNFrom != nil {
		return c.DSNFrom.Validate(context, databaseType)
	}
	return nil
}

// ResolveDSN returns the environment's local connection string for a database
// of the given type, which selects the DSN format dsn_from assembles.
func (c EnvironmentConfig) ResolveDSN(databaseType string) (string, error) {
	if c.resolvedLocalDSN != "" {
		return c.resolvedLocalDSN, nil
	}
	if c.DSNFrom != nil {
		return c.DSNFrom.Resolve(databaseType)
	}
	return secrets.Resolve(c.DSN, "")
}

// validateRevertWindowDuration ensures a configured revert window parses as a
// positive Go duration. An empty value means "use the engine default". A
// non-empty value that is unparseable or non-positive is rejected so a typo or
// a meaningless window fails closed at config load instead of silently reverting
// to the default window.
func (c EnvironmentConfig) validateRevertWindowDuration(context string) error {
	if c.RevertWindowDuration == "" {
		return nil
	}
	d, err := time.ParseDuration(c.RevertWindowDuration)
	if err != nil {
		return fmt.Errorf("%s revert_window_duration %q is not a valid duration: %w", context, c.RevertWindowDuration, err)
	}
	if d <= 0 {
		return fmt.Errorf("%s revert_window_duration %q must be positive (omit it to use the engine default)", context, c.RevertWindowDuration)
	}
	return nil
}

// validateDirectExecution ensures a configured direct execution policy is
// well-formed. Enabling direct execution requires exactly one of
// max_table_rows and max_table_bytes, so the size gate can never be
// accidentally unbounded, and the policy
// is rejected on non-MySQL databases where it has no effect — a config that
// looks like it grants direct execution must never be silently ignored.
func (c EnvironmentConfig) validateDirectExecution(context, databaseType string) error {
	if c.DirectExecution == nil {
		return nil
	}
	if !directExecutionSupported(databaseType) {
		return fmt.Errorf("%s sets direct_execution, which is only supported for %s databases (type is %q)", context, storage.DatabaseTypeMySQL, databaseType)
	}
	return c.DirectExecution.Validate(context)
}

// directExecutionSupported reports whether an engine for this database type
// routes the statements it refuses under the direct execution policy. A type
// is listed here only once its engine reads the policy and applies both of its
// bounds; anything else would turn a config that looks like a grant into a
// silent no-op, which is what the gate exists to prevent.
//
// The MySQL engine is the one that does. Vitess is excluded by design: raw DDL
// against vtgate bypasses Vitess online DDL, which is the reason that engine
// exists. PostgreSQL is excluded because its engine has no refusal detector,
// size estimator, or lock-bounded executor for the policy to drive. Strata is
// excluded for the same reason: it plans through its own sharded planner
// rather than through a refusal-detecting one, and the per-shard delegate it
// drives receives a target DSN rather than the caller's policy.
func directExecutionSupported(databaseType string) bool {
	switch databaseType {
	case storage.DatabaseTypeMySQL:
		return true
	case storage.DatabaseTypeVitess, storage.DatabaseTypePostgres, storage.DatabaseTypeStrata:
		return false
	default:
		// Reached through a target resolver rather than through `databases:`,
		// whose type allowlist admits only the cases above. A resolver names
		// the engine behind each target it returns, an embedder registers
		// that engine, and nothing pins the policy contract on either. Take
		// the conservative disposition — a statement the engine refuses stays
		// blocked — rather than granting native DDL to an engine that may
		// never read the bound.
		return false
	}
}

// validateServerDirectExecutionReachesAnEngine rejects a server-wide policy no
// engine on this server can honor. The policy is engine-agnostic by design and
// is expected to be partly inert on a mixed fleet — that is what lets one
// statement of it cover every database. Reaching nothing at all is different:
// it is a policy an operator believes is in force and that will never route a
// statement, which is the same failure a per-database block on the wrong
// engine is rejected for.
//
// A target resolver is the exemption. Its targets are resolved per request and
// their engines are not knowable from config, so a server holding one can
// state a policy for databases it has never seen.
func (c *ServerConfig) validateServerDirectExecutionReachesAnEngine() error {
	if c.DirectExecution == nil || !c.DirectExecution.Enabled {
		return nil
	}
	if c.TargetResolver.Enabled() {
		return nil
	}
	for _, db := range c.DatabaseConfigs() {
		if directExecutionSupported(db.Type) {
			return nil
		}
	}
	return fmt.Errorf("server config sets direct_execution, which no registered database can honor: it is only supported for %s databases", storage.DatabaseTypeMySQL)
}

// defaultDirectExecutionMaxTableBytes is the size bound of the server-wide
// direct execution policy a server config that states none runs under.
const defaultDirectExecutionMaxTableBytes = "100MiB"

// defaultDirectExecution returns the server-wide direct execution policy a
// server config that states none runs under: enabled, bounded by the table's
// data and index footprint. A fresh value each call, so no caller can change
// the default another resolves.
func defaultDirectExecution() *DirectExecutionConfig {
	return &DirectExecutionConfig{Enabled: true, MaxTableBytes: defaultDirectExecutionMaxTableBytes}
}

// ResolveDirectExecution returns the direct execution policy in force for one
// database environment: the environment's own block when it states one,
// otherwise the server-wide policy, which is the default policy when the
// server config states none. The override replaces the server policy whole,
// so an environment that states the policy disabled opts out of a global grant
// instead of inheriting its bound.
//
// The server-wide policy reaches only the engines that can honor it. An
// explicit per-database block is rejected at startup on every other database
// type, so this filter can only ever drop the global default, never a
// deliberate per-database grant — which is the silent-ignore that validation
// exists to prevent.
//
// envConfig is nil for a database this server holds no registration for,
// which is the ordinary shape on a data plane: it resolves an opaque target
// per request and has only the server-wide policy to go on.
func (c *ServerConfig) ResolveDirectExecution(envConfig *EnvironmentConfig, databaseType string) *DirectExecutionConfig {
	if envConfig != nil && envConfig.DirectExecution != nil {
		return envConfig.DirectExecution
	}
	if !directExecutionSupported(databaseType) {
		return nil
	}
	if c.DirectExecution == nil {
		return defaultDirectExecution()
	}
	return c.DirectExecution
}

// DirectExecutionMetadata resolves the policy in force for one database
// environment into engine metadata entries. It is the single entry point for
// every client assembly path, so no path can read the per-database block
// without also honoring the server-wide policy behind it.
func (c *ServerConfig) DirectExecutionMetadata(envConfig *EnvironmentConfig, databaseType string) (map[string]string, error) {
	return c.ResolveDirectExecution(envConfig, databaseType).EngineMetadata()
}

// DirectExecutionPolicy resolves the policy in force for one database
// environment into the form forwarded to a server that runs the statement
// elsewhere. A remote data plane resolves its targets from an opaque
// identifier and holds no registration for the database, so without the
// forwarded policy it has only its own server-wide configuration to judge a
// refused statement by.
func (c *ServerConfig) DirectExecutionPolicy(envConfig *EnvironmentConfig, databaseType string) (*storage.DirectExecutionPolicy, error) {
	return c.ResolveDirectExecution(envConfig, databaseType).Policy()
}

// DirectExecutionPolicyFor resolves the policy for a database and environment
// by name. A database this server does not register — every target it reaches
// through its target resolver — has no environment block to override with, so
// it carries the server-wide policy.
func (c *ServerConfig) DirectExecutionPolicyFor(database, environment, databaseType string) (*storage.DirectExecutionPolicy, error) {
	return c.DirectExecutionPolicy(c.DatabaseEnvironment(database, environment), databaseType)
}

// Validate checks a dsn_from block for a database of the given type. The type
// selects the DSN format: MySQL-family types assemble a Go MySQL driver DSN, a
// PostgreSQL database assembles a libpq URL, and any other type fails closed
// because no assembler builds its DSN.
func (c *DSNFromConfig) Validate(context, databaseType string) error {
	if c.ConfigRef == "" {
		return fmt.Errorf("%s dsn_from missing config_ref", context)
	}
	if c.Username == "" {
		return fmt.Errorf("%s dsn_from missing username", context)
	}
	if c.PasswordRef == "" {
		return fmt.Errorf("%s dsn_from missing password_ref", context)
	}
	switch schema.DialectForDatabaseType(databaseType) {
	case schema.DialectMySQL:
		if c.ConfigPaths.DBName != "" {
			return fmt.Errorf("%s dsn_from config_paths.dbname is only supported for postgres databases. Use config_paths.database", context)
		}
	case schema.DialectPostgres:
		if c.ConfigPaths.Database != "" {
			return fmt.Errorf("%s dsn_from config_paths.database is not supported for postgres databases. Use config_paths.dbname", context)
		}
		if err := inventory.ValidatePostgresDSNParams(c.Params); err != nil {
			return fmt.Errorf("%s dsn_from: %w", context, err)
		}
	default:
		return fmt.Errorf("%s dsn_from is not supported with database type %q. Use dsn", context, databaseType)
	}
	return nil
}

// Resolve assembles the DSN for a database of the given type from the
// referenced config document and password, both read fresh.
func (c *DSNFromConfig) Resolve(databaseType string) (string, error) {
	if err := c.Validate("database connection", databaseType); err != nil {
		return "", err
	}

	configYAML, err := secrets.Resolve(c.ConfigRef, "")
	if err != nil {
		return "", fmt.Errorf("resolve database config reference: %w", err)
	}

	var config any
	if err := yaml.Unmarshal([]byte(configYAML), &config); err != nil {
		return "", fmt.Errorf("parse database config: %w", err)
	}

	paths := c.configPaths(databaseType)
	host, err := stringAtPath(config, paths.Host)
	if err != nil {
		return "", fmt.Errorf("read database config host: %w", err)
	}
	isPostgres := schema.DialectForDatabaseType(databaseType) == schema.DialectPostgres
	databaseField, databasePath := "database", paths.Database
	if isPostgres {
		databaseField, databasePath = "dbname", paths.DBName
	}
	database, err := stringAtPath(config, databasePath)
	if err != nil {
		return "", fmt.Errorf("read database config %s: %w", databaseField, err)
	}
	port, err := optionalIntAtPath(config, paths.Port)
	if err != nil {
		return "", fmt.Errorf("read database config port: %w", err)
	}
	endpoint := externalDatabaseEndpoint{Host: host, Port: port, Database: database}
	if err := endpoint.validate(databaseField); err != nil {
		return "", err
	}

	password, err := secrets.Resolve(c.PasswordRef, "")
	if err != nil {
		return "", fmt.Errorf("resolve database password reference: %w", err)
	}

	if isPostgres {
		return c.assemblePostgres(endpoint, password)
	}

	mysqlConfig := gomysql.NewConfig()
	mysqlConfig.Net = "tcp"
	mysqlConfig.Addr = endpoint.address("3306")
	mysqlConfig.User = c.Username
	mysqlConfig.Passwd = password
	mysqlConfig.DBName = endpoint.Database
	mysqlConfig.Params = c.Params

	return mysqlConfig.FormatDSN(), nil
}

// assemblePostgres builds the libpq URL through the same assembler a
// target_resolver target's dsn_from uses, so both blocks escape, require a
// database name, and pin sslmode=verify-full identically. No CA reference is
// configured, so the assembler resolves one only for an RDS host, to the
// embedded RDS bundle; any other host fails here rather than falling back to
// ambient trust. The returned metadata is safe to drop because the connection
// layer makes the same choice for a verify-full RDS URL without sslrootcert:
// it verifies against the embedded bundle unless the process's libpq
// environment (PGSSLROOTCERT) names other roots, exactly as it does for a
// target_resolver target.
func (c *DSNFromConfig) assemblePostgres(endpoint externalDatabaseEndpoint, password string) (string, error) {
	address := endpoint.address("5432")
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("parse postgres address %q: %w", address, err)
	}
	if !dbconn.IsRDSHost(strings.ToLower(host)) {
		return "", fmt.Errorf("host %q is not an RDS endpoint: dsn_from on a postgres database verifies only RDS hosts, so set dsn for this host instead", host)
	}
	assembler := inventory.PostgresConnectionAssembler{Params: c.Params}
	attrs := map[string]string{inventory.PostgresDBNameAttribute: endpoint.Database}
	dsn, _, err := assembler.Assemble(address, attrs, &inventory.Credentials{Username: c.Username, Password: password})
	if err != nil {
		return "", fmt.Errorf("assemble postgres DSN: %w", err)
	}
	return dsn, nil
}

func (c *DSNFromConfig) configPaths(databaseType string) DSNFromConfigPaths {
	paths := c.ConfigPaths
	if paths.Host == "" {
		paths.Host = "host"
	}
	if paths.Port == "" {
		paths.Port = "port"
	}
	if schema.DialectForDatabaseType(databaseType) == schema.DialectPostgres {
		if paths.DBName == "" {
			paths.DBName = inventory.PostgresDBNameAttribute
		}
		return paths
	}
	if paths.Database == "" {
		paths.Database = "database"
	}
	return paths
}

func stringAtPath(document any, path string) (string, error) {
	value, err := valueAtPath(document, path)
	if err != nil {
		return "", err
	}
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("path %q must contain a string", path)
	}
	return text, nil
}

func optionalIntAtPath(document any, path string) (int, error) {
	if path == "" {
		return 0, nil
	}
	value, err := valueAtPath(document, path)
	if err != nil {
		if errors.Is(err, errPathNotFound) {
			return 0, nil
		}
		return 0, err
	}
	switch v := value.(type) {
	case int:
		return v, nil
	case int64:
		return int(v), nil
	case float64:
		if v != float64(int(v)) {
			return 0, fmt.Errorf("path %q must contain an integer", path)
		}
		return int(v), nil
	case string:
		if v == "" {
			return 0, nil
		}
		port, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("path %q must contain an integer: %w", path, err)
		}
		return port, nil
	default:
		return 0, fmt.Errorf("path %q must contain an integer", path)
	}
}

var errPathNotFound = errors.New("path not found")

func valueAtPath(document any, path string) (any, error) {
	current := document
	for segment := range strings.SplitSeq(path, ".") {
		if segment == "" {
			return nil, fmt.Errorf("path %q contains an empty segment", path)
		}
		m, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("path %q segment %q does not select a map", path, segment)
		}
		next, ok := m[segment]
		if !ok {
			return nil, fmt.Errorf("%w: %s", errPathNotFound, path)
		}
		current = next
	}
	return current, nil
}

// validate reports a missing host or database name. databaseField is the
// key the database name was read from (database or dbname), so the error
// names the key the operator has to set.
func (e externalDatabaseEndpoint) validate(databaseField string) error {
	if e.Host == "" {
		return fmt.Errorf("database config missing host")
	}
	if e.Database == "" {
		return fmt.Errorf("database config missing %s", databaseField)
	}
	return nil
}

func (e externalDatabaseEndpoint) address(defaultPort string) string {
	if _, _, err := net.SplitHostPort(e.Host); err == nil {
		return e.Host
	}
	if e.Port == 0 {
		return net.JoinHostPort(e.Host, defaultPort)
	}
	return net.JoinHostPort(e.Host, strconv.Itoa(e.Port))
}
