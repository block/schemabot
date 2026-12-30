package webhook

import (
	"context"
	"fmt"
	"slices"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// assertSchemaStillCurrent enforces the invariant that the schema files loaded
// at discovery still match the current PR HEAD on GitHub before any mutating
// (apply) or comment-rendering (plan) work runs.
//
// Discovery (CreateSchemaRequestFromPR) reads the PR HEAD once via the
// request-scoped cached FetchPullRequest and loads schema files at that SHA.
// Callers must pass freshHeadSHA from a separate FetchPullRequestNoCache call
// taken close to the point of use — that fresh SHA is the only TOCTOU-safe
// reference for "what is on the branch right now".
//
// If the two SHAs disagree, the discovery snapshot is stale: any plan rendered
// or apply executed against schema.SchemaFiles would be derived from a commit
// the branch is no longer on. The helper logs with operator-triage fields,
// increments schemabot.schema_freshness.rejected.total, posts a rejection
// comment, and returns true so the caller can release any locks and stop.
//
// Returns true to mean "rejected — caller must stop". Returns false when the
// snapshot is still current and execution may proceed.
//
// The comment is posted best effort, which is right for a plan, since a plan is
// never queued for the durable driver. A command a durable driver runs answers
// through checkSchemaStillCurrent instead, so a post GitHub fails to take
// keeps the delivery retryable.
func (h *Handler) assertSchemaStillCurrent(
	ctx context.Context,
	repo string,
	pr int,
	installationID int64,
	schema *ghclient.SchemaRequestResult,
	freshHeadSHA string,
	environment string,
	requestedBy string,
	action string,
) bool {
	refusal := h.checkSchemaStillCurrent(ctx, schema, freshHeadSHA, schemaCurrencyCommand{
		repo: repo, pr: pr, environment: environment, requestedBy: requestedBy, action: action,
	})
	if refusal == "" {
		return false
	}
	h.postComment(repo, pr, installationID, refusal)
	return true
}

// schemaCurrencyCommand names the command whose schema snapshot is being
// checked, for the log line, the metric and the rejection comment.
type schemaCurrencyCommand struct {
	repo        string
	pr          int
	environment string
	requestedBy string
	action      string
}

// checkSchemaStillCurrent is the check behind assertSchemaStillCurrent. It logs
// and counts a stale snapshot like it does, and returns the rejection comment
// for the caller to post, or "" when the snapshot is still current. It posts
// nothing, so a durable command can record the answer before posting it.
func (h *Handler) checkSchemaStillCurrent(
	ctx context.Context,
	schema *ghclient.SchemaRequestResult,
	freshHeadSHA string,
	cmd schemaCurrencyCommand,
) (refusal string) {
	if schema.HeadSHA == freshHeadSHA {
		return ""
	}

	h.logger.Warn("rejected: schema discovery stale, PR HEAD advanced",
		"repo", cmd.repo,
		"pr", cmd.pr,
		"environment", cmd.environment,
		"database", schema.Database,
		"database_type", schema.Type,
		"discovery_sha", schema.HeadSHA,
		"current_sha", freshHeadSHA,
		"action", cmd.action,
		"requested_by", cmd.requestedBy,
	)

	metrics.RecordSchemaFreshnessRejected(ctx, metricActionKey(cmd.action), cmd.environment)

	return templates.RenderStaleSchemaRejection(templates.StaleSchemaRejectionData{
		RequestedBy:  cmd.requestedBy,
		Database:     schema.Database,
		Environment:  cmd.environment,
		DiscoverySHA: schema.HeadSHA,
		CurrentSHA:   freshHeadSHA,
		Action:       cmd.action,
	})
}

// metricActionKey converts a command-line action ("apply-confirm") to the
// underscore form expected by the metric's cardinality allowlist ("apply_confirm").
func metricActionKey(action string) string {
	return strings.ReplaceAll(action, "-", "_")
}

// assertBaseSchemaStillCurrent enforces the invariant that a PR must include
// every base-branch change under its managed schema directory before it can
// apply — a stale branch's plan would otherwise revert schema that already
// landed. It compares Git tree object IDs at the PR merge base and the
// current tip of the base branch (resolved from prInfo.BaseRef — the PR
// object's base SHA is a creation-time snapshot that never observes later
// base commits), so unrelated commits elsewhere in a monorepo never block an
// apply.
//
// sharedSchemaPeers are the inputs of the databases this one's ignore_tables
// were compared with (verifySharedSchemaIgnoreLists). That comparison read
// them at the PR head, so a base change to them that the branch lacks makes
// the comparison stale as surely as a change to this database's own schema
// makes its plan stale, and the apply is refused the same way.
//
// Returns the rejection comment for the caller to answer with, only for a
// verified stale branch, and "" otherwise. GitHub read uncertainty stops the
// apply rather than silently bypassing the guard, and is returned as an error,
// not a rejection: freshness could not be verified, so the outcome is not the
// command's answer and a durable driver may re-drive it. The comment saying so
// is posted here, best effort, because the error already keeps a durable
// delivery retryable.
func (h *Handler) assertBaseSchemaStillCurrent(
	ctx context.Context,
	client *ghclient.InstallationClient,
	repo string,
	pr int,
	installationID int64,
	schema *ghclient.SchemaRequestResult,
	sharedSchemaPeers []sharedSchemaPeerInputs,
	prInfo *ghclient.PullRequestInfo,
	environment string,
	requestedBy string,
	action string,
) (refusal string, err error) {
	paths, peerOfPath := baseFreshnessPaths(schema, sharedSchemaPeers)
	changed, changedLinkTargets, baseTipSHA, err := client.SchemaPathsChangedSinceMergeBase(ctx, repo, prInfo.BaseRef, prInfo.HeadSHA, paths)
	if err != nil && len(changed) == 0 {
		if run, cancelled := runCancelled(ctx); cancelled {
			// Every caller retries a gate error, and the durable driver
			// re-drives a cancelled run, whose answer is the command's. A
			// rejection posted here would precede that answer.
			h.logger.Warn("base schema freshness check stopped because the command's run was cancelled; posting no rejection, because the durable driver re-drives the command",
				"repo", repo, "pr", pr, "environment", environment, "database", schema.Database, "database_type", schema.Type,
				"action", action, "cause", context.Cause(run), "error", err)
			return "", fmt.Errorf("base schema freshness gate compare %s against %s tip for %s#%d: run cancelled: %w", schema.SchemaPath, prInfo.BaseRef, repo, pr, err)
		}
		h.logger.Error("apply stopped: could not verify base schema freshness",
			"repo", repo,
			"pr", pr,
			"environment", environment,
			"database", schema.Database,
			"database_type", schema.Type,
			"schema_path", schema.SchemaPath,
			"compared_paths", paths,
			"base_ref", prInfo.BaseRef,
			"head_sha", prInfo.HeadSHA,
			"action", action,
			"requested_by", requestedBy,
			"error", err,
		)
		metrics.RecordBaseSchemaFreshnessRejected(ctx, metricActionKey(action), environment, "verification_failed")
		h.postComment(repo, pr, installationID, templates.RenderBaseSchemaFreshnessRejection(templates.BaseSchemaFreshnessRejectionData{
			RequestedBy:       requestedBy,
			Database:          schema.Database,
			Environment:       environment,
			SchemaPath:        schema.SchemaPath,
			VerificationError: true,
		}))
		return "", fmt.Errorf("base schema freshness gate compare %s against %s tip for %s#%d: %w", schema.SchemaPath, prInfo.BaseRef, repo, pr, err)
	}
	if len(changed) == 0 {
		return "", nil
	}
	if err != nil {
		// A path already proven changed makes the branch stale, so the stale
		// rejection is the answer even though a later path could not be read.
		h.logger.Warn("base schema freshness gate found a changed schema path before a later path failed to read; rejecting the apply as stale",
			"repo", repo, "pr", pr, "environment", environment,
			"database", schema.Database, "database_type", schema.Type,
			"changed_paths", changed, "action", action, "error", err)
	}

	shownPath, shownPeer, shownLinkTarget := stalePathToShow(schema, changed, peerOfPath, changedLinkTargets)
	h.logger.Warn("apply rejected: schema path changed on base branch after PR divergence",
		"repo", repo,
		"pr", pr,
		"environment", environment,
		"database", schema.Database,
		"database_type", schema.Type,
		"schema_path", schema.SchemaPath,
		"changed_paths", changed,
		"shared_schema_peer", shownPeer,
		"changed_link_target", shownLinkTarget,
		"base_ref", prInfo.BaseRef,
		"base_tip_sha", baseTipSHA,
		"head_sha", prInfo.HeadSHA,
		"action", action,
		"requested_by", requestedBy,
	)
	metrics.RecordBaseSchemaFreshnessRejected(ctx, metricActionKey(action), environment, "stale")
	return templates.RenderBaseSchemaFreshnessRejection(templates.BaseSchemaFreshnessRejectionData{
		RequestedBy:      requestedBy,
		Database:         schema.Database,
		Environment:      environment,
		SchemaPath:       shownPath,
		LinkTarget:       shownLinkTarget,
		SharedSchemaPeer: shownPeer,
	}), nil
}

// baseFreshnessPaths lists the paths an apply's base freshness check compares:
// the database's own environment schema paths, then each shared schema peer's
// inputs. peerOfPath names the peer for each path that is only a peer's, so a
// rejection can say whose files changed.
func baseFreshnessPaths(schema *ghclient.SchemaRequestResult, sharedSchemaPeers []sharedSchemaPeerInputs) (paths []string, peerOfPath map[string]string) {
	paths = environmentSchemaPaths(schema)
	own := map[string]bool{}
	for _, p := range paths {
		own[p] = true
	}
	peerOfPath = map[string]string{}
	for _, peer := range sharedSchemaPeers {
		for _, p := range peer.Paths {
			if own[p] {
				continue
			}
			if _, seen := peerOfPath[p]; seen {
				continue
			}
			peerOfPath[p] = peer.Database
			paths = append(paths, p)
		}
	}
	return paths, peerOfPath
}

// stalePathToShow picks the changed path a stale rejection names. A change to
// the database's own schema leads, since that is what its plan would revert;
// otherwise the rejection names the first changed peer path and its database.
//
// linkTarget is the changed target of a symlink the named path reads through,
// and is empty when the path itself changed. The database's own change is
// named by the first of its paths that changed, so a direct change to the
// schema directory is never described as a link target change. A link target
// change is named against the path whose symlink reads it: the environment's
// link may point somewhere else at the head, so the resolved schema directory
// would name a directory that never read the target.
func stalePathToShow(schema *ghclient.SchemaRequestResult, changed []string, peerOfPath, changedLinkTargets map[string]string) (path, peer, linkTarget string) {
	for _, p := range environmentSchemaPaths(schema) {
		if slices.Contains(changed, p) {
			if target := changedLinkTargets[p]; target != "" {
				return p, "", target
			}
			return schema.SchemaPath, "", ""
		}
	}
	return changed[0], peerOfPath[changed[0]], changedLinkTargets[changed[0]]
}

// environmentSchemaPaths are the paths whose content decides an environment's
// schema: its schema root and, when one names it, the environment's symlink.
// Retargeting the symlink changes the schema as surely as editing a file.
func environmentSchemaPaths(schema *ghclient.SchemaRequestResult) []string {
	paths := []string{schema.SchemaPath}
	if schema.SchemaLinkPath != "" {
		paths = append(paths, schema.SchemaLinkPath)
	}
	return paths
}

// planBaseSchema reports, for a single-environment plan comment, whether the
// PR's base branch changed the environment's schema after the PR branched off
// it. See planBaseSchemas.
func (h *Handler) planBaseSchema(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, environment string) *templates.BaseSchemaData {
	return h.planBaseSchemas(ctx, client, repo, pr, map[string]*ghclient.SchemaRequestResult{environment: schema})[environment]
}

// planBaseSchemas reports, for each environment of a plan comment, whether the
// PR's base branch changed that environment's schema after the PR branched
// off it. The plan diffs the branch's schema, so a branch missing a newer base
// change gets a plan that could undo it; the comment says so, and the apply
// gate (assertBaseSchemaStillCurrent) refuses to run until the branch has the
// change. A check GitHub cannot answer is shown as unverified rather than left
// out, and the apply gate checks again and fails closed.
//
// Environments planned from the same head share one comparison: the base
// branch tip and merge base are resolved once and every environment's schema
// paths are compared in it, so a plan comment's GitHub cost does not grow with
// the number of environments beyond the tree levels their paths add (AV-15).
func (h *Handler) planBaseSchemas(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemas map[string]*ghclient.SchemaRequestResult) map[string]*templates.BaseSchemaData {
	return h.compareBaseSchemas(ctx, client, repo, pr, schemas, h.logger.Warn)
}

// compareBaseSchemas is planBaseSchemas with the caller choosing how its
// findings are logged. A plan logs them as warnings, because each one changes
// the plan comment or blocks apply. A caller that posts no comment and gates
// no apply logs them some other way, since the warnings would describe a
// comment and a block that do not exist.
func (h *Handler) compareBaseSchemas(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemas map[string]*ghclient.SchemaRequestResult, report func(msg string, args ...any)) map[string]*templates.BaseSchemaData {
	results := make(map[string]*templates.BaseSchemaData, len(schemas))
	envsByHead := map[string][]string{}
	for env, schema := range schemas {
		envsByHead[schema.HeadSHA] = append(envsByHead[schema.HeadSHA], env)
	}
	unverified := func(baseBranch string, envs []string) {
		for _, env := range envs {
			results[env] = &templates.BaseSchemaData{BaseBranch: baseBranch, Unverified: true}
		}
	}

	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		for headSHA, envs := range envsByHead {
			report("plan comment will say the base branch could not be checked for newer schema changes: fetch PR failed. Apply checks again before it runs",
				append(baseSchemaLogAttrs(repo, pr, headSHA, envs, schemas), "error", err)...)
			unverified("", envs)
		}
		return results
	}
	for headSHA, envs := range envsByHead {
		slices.Sort(envs)
		logAttrs := append(baseSchemaLogAttrs(repo, pr, headSHA, envs, schemas), "base_ref", prInfo.BaseRef)
		var paths []string
		for _, env := range envs {
			for _, path := range environmentSchemaPaths(schemas[env]) {
				if !slices.Contains(paths, path) {
					paths = append(paths, path)
				}
			}
		}
		// The plan comment names only the changed schema path. The changed
		// link target is for the apply rejection, which has to say where the
		// files to merge are.
		changed, _, baseTipSHA, err := client.SchemaPathsChangedSinceMergeBase(ctx, repo, prInfo.BaseRef, headSHA, paths)
		if err != nil && len(changed) == 0 {
			report("plan comment will say the base branch could not be checked for newer schema changes. Apply checks again before it runs",
				append(logAttrs, "error", err)...)
			unverified(prInfo.BaseRef, envs)
			continue
		}
		for _, env := range envs {
			var envChanged []string
			for _, path := range environmentSchemaPaths(schemas[env]) {
				if slices.Contains(changed, path) {
					envChanged = append(envChanged, path)
				}
			}
			if err != nil && len(envChanged) == 0 {
				// A later path failed to read before this environment's paths
				// were all checked, so nothing proves it current.
				report("plan comment will say the base branch could not be checked for newer schema changes: a schema path failed to read. Apply checks again before it runs",
					append(logAttrs, "environment", env, "error", err)...)
				unverified(prInfo.BaseRef, []string{env})
				continue
			}
			if len(envChanged) > 0 {
				attrs := append(slices.Clone(logAttrs), "environment", env, "base_tip_sha", baseTipSHA, "changed_paths", envChanged)
				if err != nil {
					// The paths named may not be all of them, since a later one
					// failed to read; the branch is stale either way.
					attrs = append(attrs, "unchecked_paths_error", err)
				}
				report("plan is of a branch missing newer schema changes from its base branch. The plan comment says so and apply is blocked until the branch has them", attrs...)
			}
			results[env] = &templates.BaseSchemaData{BaseBranch: prInfo.BaseRef, ChangedPaths: envChanged}
		}
	}
	return results
}

// baseSchemaLogAttrs identifies the plan a base-schema check ran for.
func baseSchemaLogAttrs(repo string, pr int, headSHA string, envs []string, schemas map[string]*ghclient.SchemaRequestResult) []any {
	first := schemas[envs[0]]
	return []any{
		"repo", repo, "pr", pr, "environments", envs,
		"database", first.Database, "database_type", first.Type, "head_sha", headSHA,
	}
}
