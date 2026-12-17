package webhook

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// errAggregateHeadMoved marks aggregate discovery that a push overtook. The
// discovered head no longer gates the merge, and the push folds the new head.
var errAggregateHeadMoved = errors.New("PR head moved during aggregate discovery")

// aggregatePRScope is evidence from successful discovery at one PR head, rather
// than an inference from stored rows. Missing results for its local targets
// remain blocking even before a planner has stored its first row.
type aggregatePRScope struct {
	// files is what the PR proposes against the default branch, and listed is
	// the PR's raw changed-file listing before that narrowing.
	files               []ghclient.PRFile
	listed              []ghclient.PRFile
	configs             []ghclient.DiscoveredConfig
	local               []*storage.Check
	participantSelected bool
	environments        []string
}

// aggregatePRFiles is a PR's changed files read on the fold's head: the raw
// listing, and what the PR proposes against the default branch.
type aggregatePRFiles struct {
	listed   []ghclient.PRFile
	proposed []ghclient.PRFile
}

// discoverAggregatePRScope verifies which local databases the PR's head
// expects a result from. read is the PR's files when the fold already read
// them on headSHA, so discovery does not read them again; nil reads them here.
func (h *Handler) discoverAggregatePRScope(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, read *aggregatePRFiles) (*aggregatePRScope, error) {
	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("read PR before aggregate scope %s#%d: %w", repo, pr, err)
	}
	decision, err := h.evaluatePRTarget(ctx, client, repo, prInfo)
	if err != nil {
		return nil, err
	}
	if !decision.Eligible {
		return nil, errPRTargetExcluded
	}
	if read == nil {
		listed, err := client.FetchPRFiles(ctx, repo, pr)
		if err != nil {
			return nil, fmt.Errorf("list files for aggregate scope %s#%d: %w", repo, pr, err)
		}
		proposed, _, err := client.PRFilesProposedAgainstDefaultBranch(ctx, repo, headSHA, listed)
		if err != nil {
			return nil, fmt.Errorf("scope aggregate files to proposed changes %s#%d: %w", repo, pr, err)
		}
		read = &aggregatePRFiles{listed: listed, proposed: proposed}
	}
	listed, files := read.listed, read.proposed
	configs, err := client.FindConfigsForPRFiles(ctx, repo, headSHA, files)
	if err != nil {
		return nil, fmt.Errorf("discover aggregate configs %s#%d: %w", repo, pr, err)
	}
	if unmanaged := h.unmanagedServerManagedSchemaChanges(repo, files, configs); len(unmanaged) > 0 {
		return nil, fmt.Errorf("aggregate scope %s#%d has managed schema paths without configs: %v", repo, pr, unmanaged)
	}
	environments, err := h.service.Config().CheckEnvironmentsForRepo(ctx, client, repo, headSHA)
	if err != nil {
		return nil, err
	}
	scope := &aggregatePRScope{files: files, listed: listed, configs: configs, environments: environments}
	config := h.service.Config()
	// Participants use their configured managed paths for the same conservative
	// selection as leaders. A touched README within those paths still needs a
	// no-work report; a PR outside them stays silent.
	scope.participantSelected = h.participantPathsTouched(repo, files)
	for _, tenant := range config.ExpectedParticipantChecksForPR(repo, prFilePaths(files)) {
		if err := validateParticipantEnvironmentOrder(config, environments, tenant); err != nil {
			return nil, err
		}
	}

	for _, cfg := range configs {
		if cfg.Config == nil {
			return nil, fmt.Errorf("aggregate scope %s#%d has no parsed config at %s", repo, pr, cfg.SchemaDir)
		}
		if !h.configPathManagedByRepo(ctx, repo, pr, headSHA, cfg.Config, cfg.SchemaDir, "aggregate_scope") {
			// A leader may defer only to a declared participant or an explicit
			// directory policy. An unknown database in its own managed paths is
			// unresolved ownership, never proof that an environment has no work.
			if config.IsAggregateLeaderForRepo(repo) && !config.ExpectedTenantManagesSchemaPath(repo, cfg.SchemaDir) && !config.RepoHasSchemaDirAllowlist(repo) {
				return nil, fmt.Errorf("aggregate scope %s#%d cannot resolve ownership for database %q at %s", repo, pr, cfg.Config.Database, cfg.SchemaDir)
			}
			continue
		}
		environments, err := h.configuredDatabaseEnvironments(cfg.Config.Database)
		if err != nil {
			return nil, fmt.Errorf("resolve aggregate environments %s#%d: %w", repo, pr, err)
		}
		if len(environments) == 0 {
			return nil, fmt.Errorf("aggregate scope %s#%d database %q has no configured environments", repo, pr, cfg.Config.Database)
		}
		if err := config.ValidateCheckEnvironmentOrder(cfg.Config.Database, environments); err != nil {
			return nil, err
		}
		scope.participantSelected = true
		for _, environment := range environments {
			if config.IsEnvironmentAllowed(environment) {
				scope.local = append(scope.local, &storage.Check{
					Environment: environment, DatabaseType: string(cfg.Config.GetType()), DatabaseName: cfg.Config.Database,
				})
			}
		}
	}
	moved, err := h.autoPlanInputsMoved(ctx, client, repo, pr, headSHA, prInfo)
	if err != nil {
		return nil, fmt.Errorf("re-verify aggregate scope %s#%d: %w", repo, pr, err)
	}
	switch moved {
	case autoPlanInputsUnchanged:
	case autoPlanHeadMoved:
		return nil, fmt.Errorf("aggregate scope %s#%d: %w", repo, pr, errAggregateHeadMoved)
	case autoPlanBaseMoved:
		return nil, fmt.Errorf("PR %s#%d base branch moved during aggregate discovery", repo, pr)
	default:
		return nil, fmt.Errorf("PR %s#%d aggregate discovery got unknown input move %d", repo, pr, moved)
	}
	return scope, nil
}

// verifiedAggregateScope discovers the PR's aggregate scope on headSHA. When
// discovery cannot verify it, the scope is nil and the fold returns the
// follow-up and error given: a head that moved re-folds the new head, and any
// other failure fails every aggregate closed and re-folds.
func (h *Handler) verifiedAggregateScope(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, read *aggregatePRFiles) (*aggregatePRScope, aggregateFoldFollowUp, error) {
	scope, err := h.discoverAggregatePRScope(ctx, client, repo, pr, headSHA, read)
	if errors.Is(err, errAggregateHeadMoved) {
		// The same disposition as a head that was already superseded when
		// the fold began: a failing aggregate on the old head would gate
		// nothing, and a leader's bounded re-fold reads the new head.
		h.logger.Info("aggregate fold stopped because the PR head moved during discovery; the new head's own fold publishes its aggregate",
			"repo", repo, "pr", pr, "head_sha", headSHA)
		return nil, aggregateFoldScheduleRefold, nil
	}
	if errors.Is(err, errPRTargetExcluded) {
		// The same disposition as a target that was already excluded when the
		// fold began: SchemaBot does not gate this PR, so it publishes nothing.
		h.logger.Info("aggregate fold stopped because the PR's target is excluded from SchemaBot",
			"repo", repo, "pr", pr, "head_sha", headSHA)
		return nil, aggregateFoldNoFollowUp, nil
	}
	if err != nil {
		followUp, err := h.failAggregatesForUnverifiedScope(ctx, client, repo, pr, headSHA, err)
		return nil, followUp, err
	}
	return scope, aggregateFoldNoFollowUp, nil
}

// expectedParticipantsByEnvironment returns, for every allowed environment, the
// participants an environment-scoped leader folds into that environment's
// aggregate on headSHA. It asks the unscoped leader's question once per
// environment (participantsExpectedOnHead), because each environment's
// aggregate folds the participant's run for that environment: a participant
// only the listed files select stays expected for an environment while its run
// for it on the head is not passing. Only those participants are read, so a PR
// that narrowing drops nothing from makes no request here. Every environment is
// resolved before anything is published, so a failed read publishes nothing.
func (h *Handler) expectedParticipantsByEnvironment(
	ctx context.Context, client checkRunFinder,
	repo string, pr int, headSHA string, scope *aggregatePRScope,
) (map[string][]api.ExpectedTenant, error) {
	config := h.service.Config()
	listed := config.ExpectedParticipantChecksForPR(repo, prFilePaths(scope.listed))
	proposed := config.ExpectedParticipantChecksForPR(repo, prFilePaths(scope.files))
	byEnvironment := make(map[string][]api.ExpectedTenant, len(config.AllowedEnvironments))
	for _, env := range config.AllowedEnvironments {
		expected, err := h.participantsExpectedOnHead(ctx, client, repo, pr, env, headSHA, listed, proposed)
		if err != nil {
			return nil, fmt.Errorf("resolve participants for %s aggregate: %w", env, err)
		}
		byEnvironment[env] = expected
	}
	return byEnvironment, nil
}

// validateParticipantEnvironmentOrder refuses a participant that publishes a
// check for one of environments the global environment_order omits: the leader
// could not tell which of the participant's runs must pass before which. A
// leader cannot infer per-database overrides in another deployment, so only a
// participant's coverage uses the global order; local databases are validated
// against their own effective orders.
func validateParticipantEnvironmentOrder(config *api.ServerConfig, environments []string, tenant api.ExpectedTenant) error {
	var covered []string
	for _, env := range environments {
		if tenant.PublishesEnvironment(env) {
			covered = append(covered, env)
		}
	}
	if err := config.ValidateCheckEnvironmentOrder("", covered); err != nil {
		return fmt.Errorf("validate environment order for participant %q: %w", tenant.Tenant, err)
	}
	return nil
}

// validateExpectedParticipantOrder applies the environment order check to
// every participant an environment's aggregate folds. Discovery already ran it
// on the participants the proposed files select; this reaches the ones only
// the listed files select that stay expected because their run on the head is
// not passing. A failed run in an environment the order omits is no
// prerequisite of a later environment, so the later environment's aggregate
// cannot be trusted to block on it (MG-1, MG-6). Each participant is checked
// over all the environments it covers, as discovery does, not only the ones it
// stays expected for.
func (s *aggregatePRScope) validateExpectedParticipantOrder(config *api.ServerConfig, expectedByEnvironment map[string][]api.ExpectedTenant) error {
	for _, env := range config.AllowedEnvironments {
		for _, tenant := range expectedByEnvironment[env] {
			if err := validateParticipantEnvironmentOrder(config, s.environments, tenant); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *aggregatePRScope) withPendingChecks(checks []*storage.Check, repo string, pr int, headSHA string) []*storage.Check {
	for _, target := range s.local {
		found := false
		for _, check := range checks {
			if check.Environment == target.Environment && check.DatabaseType == target.DatabaseType && check.DatabaseName == target.DatabaseName {
				found = true
				break
			}
		}
		if !found {
			pending := *target
			pending.Repository = repo
			pending.PullRequest = pr
			pending.HeadSHA = headSHA
			pending.Status = checkStatusInProgress
			checks = append(checks, &pending)
		}
	}
	return checks
}
