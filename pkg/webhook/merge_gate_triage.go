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
	// inputPaths are the paths discovery compared against defaultTip: every
	// schema, config, and schema symlink path the PR changes, renames'
	// previous paths included. A default branch move that changes none of
	// them, nor a path above or below one, leaves every comparison as it was.
	inputPaths []string
	// carryable is set when the default branch tip read before discovery
	// listed the PR's files is defaultTip, so the listing and the comparisons
	// saw the same tip. A reach whose tip moved during discovery is never
	// carried, because its file list may come from an older merge base.
	carryable bool
	// mergeBase is the merge base of the PR's head and defaultTip. GitHub
	// lists a PR's changed files from that commit, so the PR changes the same
	// files at a newer tip only while it stays the same. It is empty until the
	// reach is first carried to a newer tip.
	mergeBase string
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
// next. It also remembers what each move of a default branch to its pinned tip
// changed, so the siblings discovered against the same older tip share one
// comparison. A nil memo resolves the tip and reads each move on every call.
type defaultTipMemo struct {
	mu     sync.Mutex
	byRepo map[string]string
	moves  map[defaultBranchMoveKey]*memoizedMove
}

func newDefaultTipMemo() *defaultTipMemo {
	return &defaultTipMemo{byRepo: make(map[string]string), moves: make(map[defaultBranchMoveKey]*memoizedMove)}
}

// memoizedMove reads one move once, however many siblings ask for it at the
// same time.
type memoizedMove struct {
	once sync.Once
	move defaultBranchMove
}

type defaultBranchMoveKey struct {
	repo, from, to string
}

// defaultBranchMove is what changed on a repository's default branch between
// two of its tips.
type defaultBranchMove struct {
	// paths is every path the move changed, renames' previous paths included.
	paths []string
	// symlinks reports whether the move added, repointed, or removed a schema
	// symlink, which can change what a path resolves to without changing the
	// path itself.
	symlinks bool
	// err is why the move could not be read, such as a history that is not
	// linear or more changed files than GitHub lists. No remembered answer is
	// carried across a move that could not be read.
	err error
}

// move reads what the default branch changed between from and to, once per
// fan-out for each pair. A failed read is remembered for the fan-out too: the
// siblings it affects are discovered again, which is always correct.
func (m *defaultTipMemo) move(ctx context.Context, client *ghclient.InstallationClient, repo, from, to string) defaultBranchMove {
	if m == nil {
		return readDefaultBranchMove(ctx, client, repo, from, to)
	}
	key := defaultBranchMoveKey{repo: repo, from: from, to: to}
	m.mu.Lock()
	entry, ok := m.moves[key]
	if !ok {
		entry = &memoizedMove{}
		m.moves[key] = entry
	}
	m.mu.Unlock()
	entry.once.Do(func() {
		entry.move = readDefaultBranchMove(ctx, client, repo, from, to)
	})
	return entry.move
}

func readDefaultBranchMove(ctx context.Context, client *ghclient.InstallationClient, repo, from, to string) defaultBranchMove {
	files, err := client.FetchChangedFilesBetween(ctx, repo, from, to)
	if err != nil {
		return defaultBranchMove{err: fmt.Errorf("compare default branch tips %s...%s: %w", from, to, err)}
	}
	var move defaultBranchMove
	for _, file := range files {
		move.paths = append(move.paths, file.Filename)
		if file.PreviousFilename != "" {
			move.paths = append(move.paths, file.PreviousFilename)
		}
		if file.Symlink || file.PreviousSymlink || file.VacatedDirectoryLink {
			move.symlinks = true
		}
	}
	return move
}

// changesAnyPath reports whether the move changed one of paths, a path above
// one of them, or a path below one. A change above a path, such as a directory
// replaced by a symlink, changes what the path resolves to. A change below one
// changes it too when the path is a directory, whose tree discovery compared.
func (move defaultBranchMove) changesAnyPath(paths []string) (string, bool) {
	for _, changed := range move.paths {
		for _, p := range paths {
			if p == changed || strings.HasPrefix(p, changed+"/") || strings.HasPrefix(changed, p+"/") {
				return changed, true
			}
		}
	}
	return "", false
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
		// The tip is read before discovery lists the PR's files, so a reach
		// whose discovery compared against the same tip is known to have
		// listed them at that tip too.
		listedAt, err := tips.resolve(ctx, client, repo)
		if err != nil {
			return false, fmt.Errorf("resolve the default branch tip before discovering %s#%d: %w", repo, pr, err)
		}
		// The fan-out has no webhook delivery, so the discovery logs carry none.
		discovery, err := h.readPRPlanDiscovery(ctx, client, repo, pr, prInfo, "merge_gate", "")
		if err != nil {
			return false, err
		}
		reach = prSchemaReach{
			databases:      checkDatabaseKeysForConfigs(discovery.managed),
			outsideConfigs: schemaPathsOutsideConfigs(discovery.files, discovery.discovered),
			defaultTip:     discovery.defaultTip,
			inputPaths:     ghclient.DiscoveryInputPaths(discovery.changedFiles),
			carryable:      discovery.defaultTip == listedAt,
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
// has since moved is reused only when carryPRSchemaReach proves the move left
// every comparison as it was. A GitHub failure while resolving the tip is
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
	if tip == reach.defaultTip {
		return reach, true, nil
	}
	carried, ok := h.carryPRSchemaReach(ctx, client, req, key, prInfo, reach, tip, tips)
	if !ok {
		return prSchemaReach{}, false, nil
	}
	h.mergeGatePRChanges.put(key, carried)
	return carried, true, nil
}

// carryPRSchemaReach carries a PR head's remembered schema reach to a newer
// default branch tip when the move cannot have changed it, so a default branch
// that moves between applies costs a monorepo one comparison per fan-out and
// one merge base read per sibling instead of every sibling's discovery. The
// reach holds at the new tip when all of these hold:
//
//   - The PR targets the default branch, so GitHub lists its files from its
//     merge base with that branch.
//   - Discovery listed the PR's files at the tip it compared against.
//   - The move changed none of the paths discovery compared, no path above
//     or below one, and no schema symlink, so each of those paths reads the same
//     at both tips.
//   - The PR's merge base with the new tip is its merge base with the old one,
//     so the PR still changes the same files.
//
// Anything else, a GitHub failure included, discovers the PR again, which is
// always correct, and logs why.
func (h *Handler) carryPRSchemaReach(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, key prPlanDiscoveryKey, prInfo *ghclient.PullRequestInfo, reach prSchemaReach, tip string, tips *defaultTipMemo) (prSchemaReach, bool) {
	rediscover := func(reason string, attrs ...any) (prSchemaReach, bool) {
		h.logger.Info("merge gate discovering PR again; the default branch moved since its last discovery",
			append([]any{"apply_id", req.ApplyIdentifier, "repo", key.repo, "pr", key.pr, "head_sha", prInfo.HeadSHA,
				"environment", req.Environment, "database_type", req.DatabaseType, "database", req.DatabaseName,
				"discovered_against", reach.defaultTip, "default_tip_sha", tip, "reason", reason}, attrs...)...)
		return prSchemaReach{}, false
	}
	if !prTargetsDefaultBranch(prInfo) {
		return rediscover("the PR targets a branch other than the default branch", "base_ref", prInfo.BaseRef)
	}
	if !reach.carryable {
		return rediscover("the default branch moved while the PR was being discovered")
	}
	move := tips.move(ctx, client, key.repo, reach.defaultTip, tip)
	if move.err != nil {
		return rediscover("what the default branch changed could not be read", "error", move.err)
	}
	if move.symlinks {
		return rediscover("the default branch changed a schema symlink")
	}
	if changed, ok := move.changesAnyPath(reach.inputPaths); ok {
		return rediscover("the default branch changed a path the PR's discovery compared", "changed_path", changed)
	}
	before := reach.mergeBase
	if before == "" {
		mergeBase, err := client.MergeBaseSHA(ctx, key.repo, reach.defaultTip, prInfo.HeadSHA)
		if err != nil {
			return rediscover("the PR's merge base with the earlier tip could not be read", "error", err)
		}
		before = mergeBase
	}
	after, err := client.MergeBaseSHA(ctx, key.repo, tip, prInfo.HeadSHA)
	if err != nil {
		return rediscover("the PR's merge base with the new tip could not be read", "error", err)
	}
	if after != before {
		return rediscover("the PR's merge base moved, so it can change different files", "merge_base_before", before, "merge_base_after", after)
	}
	h.logger.Debug("merge gate carried PR's remembered discovery to the new default branch tip; the move changed nothing it compared",
		"apply_id", req.ApplyIdentifier, "repo", key.repo, "pr", key.pr, "head_sha", prInfo.HeadSHA,
		"environment", req.Environment, "database_type", req.DatabaseType, "database", req.DatabaseName,
		"discovered_against", reach.defaultTip, "default_tip_sha", tip, "merge_base", after)
	reach.defaultTip = tip
	reach.mergeBase = after
	return reach, true
}

// prTargetsDefaultBranch reports whether the PR merges into the default branch
// and belongs to no stack, so the default branch is the base GitHub lists its
// files against.
func prTargetsDefaultBranch(prInfo *ghclient.PullRequestInfo) bool {
	return prInfo.BaseRef != "" && prInfo.BaseRef == prInfo.DefaultBranch &&
		prInfo.StackBaseRef == "" && !prInfo.NativeStack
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
