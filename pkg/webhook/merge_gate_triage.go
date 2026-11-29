package webhook

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

// maxCachedPRHeads bounds the PR heads a prChangesCache remembers. A cache that
// would grow past it starts over empty, which costs one discovery per PR head
// and never a wrong answer.
const maxCachedPRHeads = 4096

// prSchemaReach is what discovery learned about the schema one PR head can
// change: the managed databases whose schema or config its files reach, and
// the changed schema paths that no discovered config claims.
type prSchemaReach struct {
	databases      map[checkDatabaseKey]bool
	outsideConfigs []string
	// defaultTip is the default branch commit that discovery compared the
	// PR's schema and config files against, keeping only the ones that differ
	// from it. It is empty when the PR changes no schema or config file, and
	// then the answer depends on the PR's commits alone.
	defaultTip string
}

// prChangesCache remembers each PR head's schema reach, so the merge gate reads
// a sibling's files once per head rather than once per apply. Every apply on a
// database fans out to the same open PRs, and a PR's head rarely moves between
// two applies, so most siblings are answered from here. The key is the one
// auto-plan discovery uses: a push, a retarget, or a change to the registered
// databases is a new key and is discovered again. A nil cache remembers
// nothing.
type prChangesCache struct {
	mu    sync.Mutex
	byKey map[prPlanDiscoveryKey]prSchemaReach
}

func newPRChangesCache() *prChangesCache {
	return &prChangesCache{byKey: make(map[prPlanDiscoveryKey]prSchemaReach)}
}

func (c *prChangesCache) get(key prPlanDiscoveryKey) (prSchemaReach, bool) {
	if c == nil {
		return prSchemaReach{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	reach, ok := c.byKey[key]
	return reach, ok
}

func (c *prChangesCache) put(key prPlanDiscoveryKey, reach prSchemaReach) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byKey) >= maxCachedPRHeads {
		c.byKey = make(map[prPlanDiscoveryKey]prSchemaReach)
	}
	c.byKey[key] = reach
}

// defaultTipMemo pins each repository's default branch tip once per fan-out,
// so every remembered schema reach in that fan-out is checked against the same
// commit for one GitHub request per repository. Only a resolved tip is pinned:
// a failed lookup is returned to the sibling that made it and retried by the
// next. A nil memo resolves the tip on every call.
type defaultTipMemo struct {
	mu     sync.Mutex
	byRepo map[string]string
}

func newDefaultTipMemo() *defaultTipMemo {
	return &defaultTipMemo{byRepo: make(map[string]string)}
}

func (m *defaultTipMemo) resolve(ctx context.Context, client *ghclient.InstallationClient, repo string) (string, error) {
	if m == nil {
		return client.ResolveDefaultBranchTip(ctx, repo)
	}
	m.mu.Lock()
	tip, ok := m.byRepo[repo]
	m.mu.Unlock()
	if ok {
		return tip, nil
	}
	tip, err := client.ResolveDefaultBranchTip(ctx, repo)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if pinned, ok := m.byRepo[repo]; ok {
		return pinned, nil
	}
	m.byRepo[repo] = tip
	return tip, nil
}

// triageMergeGateSiblings narrows the siblings that could pass or that already
// block to those whose PR is open and changes the target, before any re-plan
// slot is assigned or any new deferral is written. Only those can merge
// through a stale plan, so only those are re-planned or blocked, and a PR that
// leaves the database alone keeps its state and reason. A sibling an earlier
// request deferred is not triaged: its block stands until the PR is planned
// again. Triage reads the PR, which is a conditional
// request and costs no rate limit while the PR is unchanged, and the PR's
// files only when no earlier fan-out discovered that head. A triage failure is
// returned, after failing the sibling closed on the final attempt, so the
// request is retried.
func (h *Handler) triageMergeGateSiblings(ctx context.Context, req *storage.MergeGateRequest, siblings []*storage.Check, tips *defaultTipMemo, finalAttempt bool) ([]*storage.Check, error) {
	gated := make([]bool, len(siblings))
	sem := make(chan struct{}, mergeGatePRConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for i, check := range siblings {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			stillGated, err := h.safeTriageSibling(ctx, req, check, tips)
			if err != nil && finalAttempt {
				err = h.failClosedOnFinalAttempt(ctx, req, check, err)
			}
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
				return
			}
			gated[i] = stillGated
		})
	}
	wg.Wait()

	var kept []*storage.Check
	for i, check := range siblings {
		if gated[i] {
			kept = append(kept, check)
		}
	}
	return kept, errors.Join(errs...)
}

// safeTriageSibling runs one sibling's triage with panic recovery, for the same
// reason as safeRefreshPRPlanForTarget: it runs on its own goroutine.
func (h *Handler) safeTriageSibling(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, tips *defaultTipMemo) (gated bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("merge gate driver recovered from panic while triaging a sibling PR",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic triaging %s#%d for merge gate of apply %s: %v",
				check.Repository, check.PullRequest, req.ApplyIdentifier, r)
		}
	}()
	prCtx, cancel, client, err := h.bootstrapMergeGateSibling(ctx, req, check)
	defer cancel()
	if err != nil {
		return false, err
	}
	return h.siblingStillGated(prCtx, client, req, check, tips)
}

// bootstrapMergeGateSibling resolves the App installation for a sibling's
// repository and builds its GitHub client. Driver work runs outside any HTTP
// request, so the installation comes from config the same way repo-level
// webhook dispatch resolves it. Neither step makes a GitHub request.
func (h *Handler) bootstrapMergeGateSibling(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check) (context.Context, context.CancelFunc, *ghclient.InstallationClient, error) {
	repo, pr := check.Repository, check.PullRequest
	installationID, err := h.resolveRepoWebhookInstallation(ctx, repo)
	if err != nil {
		return ctx, func() {}, nil, fmt.Errorf("resolve installation for merge gate of %s#%d (target %s/%s in %s, apply %s): %w",
			repo, pr, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
	}
	prCtx, cancel, client, err := h.commandBootstrap(ctx, repo, installationID)
	if err != nil {
		return prCtx, cancel, nil, fmt.Errorf("bootstrap merge gate of %s#%d (target %s/%s in %s, apply %s): %w",
			repo, pr, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
	}
	return prCtx, cancel, client, nil
}

// siblingStillGated reports whether this schema change still gates a sibling
// PR: the PR is open, and the files it proposes against the default branch
// reach the target's schema or config. A re-plan reads the database's schema
// from the PR's branch whether or not the PR changes it, so a PR that leaves
// the database alone would plan as reverting the apply that triggered this
// fan-out. Merging such a PR cannot change the database's schema, so it is
// left untouched. It logs and counts each PR it leaves alone.
func (h *Handler) siblingStillGated(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check, tips *defaultTipMemo) (bool, error) {
	repo, pr := check.Repository, check.PullRequest

	// A GitHub failure here is uncertainty, not staleness: keep the request
	// retryable rather than guessing at the PR's state.
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		return false, fmt.Errorf("verify PR state for merge gate of %s#%d (target %s/%s in %s, apply %s): %w",
			repo, pr, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
	}
	if prInfo.IsClosed() {
		h.logger.Info("merge gate skipping closed PR; its stored checks no longer gate a merge",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "merged", prInfo.Merged)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedPRClosed)
		return false, nil
	}

	changes, err := h.prChangesTarget(ctx, client, req, repo, pr, prInfo, tips)
	if err != nil {
		return false, fmt.Errorf("discover which databases %s#%d changes for merge gate (target %s/%s in %s, apply %s): %w",
			repo, pr, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
	}
	if !changes {
		h.logger.Info("merge gate skipping PR that changes no schema for the target; merging it cannot change the database's schema",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr, "head_sha", prInfo.HeadSHA,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_id", check.ID,
			"check_conclusion", check.Conclusion)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedNoChange)
		return false, nil
	}
	return true, nil
}

// prChangesTarget reports whether the PR could change the merge gate request's
// database: whether the files the PR proposes against the default branch touch
// that database's schema or config. It uses the same discovery an auto-plan
// uses to pick the databases it plans, and remembers the answer for the PR's
// head. A changed schema file or symlink that no discovered config covers
// proves nothing either way, because a namespace of the target can be a
// symlink to a directory outside every config, so such a PR still counts as
// changing the target.
func (h *Handler) prChangesTarget(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, repo string, pr int, prInfo *ghclient.PullRequestInfo, tips *defaultTipMemo) (bool, error) {
	key := h.prPlanDiscoveryKey(repo, pr, prInfo)
	reach, ok, err := h.rememberedPRSchemaReach(ctx, client, req, key, prInfo, tips)
	if err != nil {
		return false, err
	}
	if !ok {
		// The fan-out has no webhook delivery, so the discovery logs carry none.
		discovery, err := h.readPRPlanDiscovery(ctx, client, repo, pr, prInfo, "merge_gate", "")
		if err != nil {
			return false, err
		}
		reach = prSchemaReach{
			databases:      checkDatabaseKeysForConfigs(discovery.managed),
			outsideConfigs: schemaPathsOutsideConfigs(discovery.files, discovery.discovered),
			defaultTip:     discovery.defaultTip,
		}
		h.mergeGatePRChanges.put(key, reach)
	}
	if reach.databases[newCheckDatabaseKey(req.DatabaseName, req.DatabaseType)] {
		return true, nil
	}
	if len(reach.outsideConfigs) > 0 {
		h.logger.Info("merge gate re-planning PR that changes schema files outside every config; a symlinked namespace of the target can read them",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr, "head_sha", prInfo.HeadSHA,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "files", strings.Join(reach.outsideConfigs, ","))
		return true, nil
	}
	return false, nil
}

// rememberedPRSchemaReach returns the schema reach remembered for a PR head
// while it still holds. Discovery keeps a schema or config file only when it
// differs from the default branch tip, so an answer compared against a tip that
// has since moved is not reused: the PR can now differ from the new tip in a
// file the old answer left out. A GitHub failure while resolving the tip is
// returned, so the request retries rather than trusting the old answer.
func (h *Handler) rememberedPRSchemaReach(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, key prPlanDiscoveryKey, prInfo *ghclient.PullRequestInfo, tips *defaultTipMemo) (prSchemaReach, bool, error) {
	reach, ok := h.mergeGatePRChanges.get(key)
	if !ok {
		return prSchemaReach{}, false, nil
	}
	if reach.defaultTip == "" {
		return reach, true, nil
	}
	tip, err := tips.resolve(ctx, client, key.repo)
	if err != nil {
		return prSchemaReach{}, false, fmt.Errorf("resolve the default branch tip to check the remembered discovery of %s#%d: %w", key.repo, key.pr, err)
	}
	if tip != reach.defaultTip {
		h.logger.Info("merge gate discovering PR again; the default branch moved since its last discovery",
			"apply_id", req.ApplyIdentifier, "repo", key.repo, "pr", key.pr, "head_sha", prInfo.HeadSHA,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "discovered_against", reach.defaultTip, "default_tip_sha", tip)
		return prSchemaReach{}, false, nil
	}
	return reach, true, nil
}

// schemaPathsOutsideConfigs returns the changed schema paths, including changed
// symlinks and the paths renames vacated, that no discovered config covers.
func schemaPathsOutsideConfigs(files []ghclient.PRFile, configs []ghclient.DiscoveredConfig) []string {
	var outside []string
	for _, schemaPath := range ghclient.DiscoverySchemaPaths(files) {
		if !schemaFileCoveredByConfig(schemaPath, configs) {
			outside = append(outside, schemaPath)
		}
	}
	return outside
}
