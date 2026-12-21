package webhook

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// removedSchemaPlanSource names the plan SchemaBot runs on its own for a row
// whose schema change the pull request removed after the change's apply
// completed, in source-policy logs and metrics.
const removedSchemaPlanSource = "removed_schema_plan"

// removedSchemaRow is one row stale cleanup blocked because pull request pr
// stopped changing its database after the database's apply completed, with
// the head the block was written on.
type removedSchemaRow struct {
	repo    string
	pr      int
	headSHA string
	check   *storage.Check
}

func (r removedSchemaRow) logAttrs() []any {
	return []any{"repo", r.repo, "pr", r.pr, "head_sha", r.headSHA, "environment", r.check.Environment,
		"database_type", r.check.DatabaseType, "database", r.check.DatabaseName, "check_id", r.check.ID}
}

// removedSchemaRowsAmong picks, from the rows stale cleanup just wrote on
// headSHA, those it blocked because the pull request removed a schema change
// whose apply had completed.
func removedSchemaRowsAmong(repo string, pr int, headSHA string, written []*storage.Check) []removedSchemaRow {
	var rows []removedSchemaRow
	for _, check := range written {
		if awaitsReconciliationAfterRemoval(check) {
			rows = append(rows, removedSchemaRow{repo: repo, pr: pr, headSHA: headSHA, check: check})
		}
	}
	return rows
}

// settleRemovedSchemaRows plans each row and settles the ones whose plan
// finds the target matching what the pull request declares. Anything else
// leaves the block in place for a person to reconcile (MG-6). Each plan is of
// one database in one environment of this pull request, so it never reads or
// writes another pull request's rows. It reports whether any row settled; the
// caller folds the aggregate.
func (h *Handler) settleRemovedSchemaRows(installationID int64, rows []removedSchemaRow) bool {
	settledAny := false
	for _, row := range rows {
		ctx, cancel := autoPlanContext(context.Background())
		if h.settleRemovedSchemaRowIfTargetMatches(ctx, installationID, row) {
			settledAny = true
		}
		cancel()
	}
	return settledAny
}

// planRemovedSchemaRows runs settleRemovedSchemaRows in the background and
// folds the aggregate when a row settled, for a caller that has no fold of its
// own to run afterwards.
func (h *Handler) planRemovedSchemaRows(installationID int64, rows []removedSchemaRow) {
	if len(rows) == 0 {
		return
	}
	first := rows[0]
	h.goSafe(first.repo, first.pr, installationID, "", func() {
		if !h.settleRemovedSchemaRows(installationID, rows) {
			return
		}
		ctx, cancel := aggregateFoldContext()
		defer cancel()
		h.foldAggregatesForRemovedSchemaRows(ctx, installationID, rows)
	})
}

// foldAggregatesForRemovedSchemaRows folds the aggregate once for each head the
// rows were blocked on, so a row a plan settled shows on its Check Run.
func (h *Handler) foldAggregatesForRemovedSchemaRows(ctx context.Context, installationID int64, rows []removedSchemaRow) {
	first := rows[0]
	client, err := h.clientForRepo(first.repo, installationID)
	if err != nil {
		h.logger.Error("cannot create a GitHub client to fold the aggregate after settling a removed-schema check, so the Check Run keeps its last state",
			append(first.logAttrs(), "error", err)...)
		return
	}
	for _, headSHA := range removedSchemaHeads(rows) {
		h.updateAggregateCheck(ctx, client, first.repo, first.pr, headSHA)
	}
}

// removedSchemaHeads lists, once each, the heads the rows were blocked on.
func removedSchemaHeads(rows []removedSchemaRow) []string {
	var heads []string
	for _, row := range rows {
		if !slices.Contains(heads, row.headSHA) {
			heads = append(heads, row.headSHA)
		}
	}
	return heads
}

// settleRemovedSchemaRowIfTargetMatches plans row's database at its head and
// settles row when the plan proves the target matches the pull request, and
// reports whether it settled. Every
// failure keeps the row blocking: the block stands for a target that may not
// match, and only a plan that ran clean shows otherwise.
func (h *Handler) settleRemovedSchemaRowIfTargetMatches(ctx context.Context, installationID int64, row removedSchemaRow) bool {
	attrs := row.logAttrs()
	apply, err := h.removedSchemaApplyFromThisPR(ctx, row)
	if err != nil {
		h.logger.Warn("cannot read the apply that owns a removed-schema check, so the check keeps blocking", append(attrs, "error", err)...)
		return false
	}
	if apply == nil {
		return false
	}
	attrs = append(attrs, "apply_id", apply.ApplyIdentifier)

	client, err := h.clientForRepo(row.repo, installationID)
	if err != nil {
		h.logger.Warn("cannot create a GitHub client to plan a removed-schema check, so the check keeps blocking", append(attrs, "error", err)...)
		return false
	}
	matches, order, err := h.planRemovedSchemaTarget(ctx, client, row, apply)
	if err != nil {
		api.PlanFailureLog(h.logger, err)("plan of a removed-schema check failed, so the check keeps blocking", append(attrs, "error", err)...)
		return false
	}
	if !matches {
		h.logger.Info("plan of a removed-schema check found the target differs from the pull request, so the check keeps blocking until it is reconciled", attrs...)
		return false
	}

	settled, err := h.service.Storage().Checks().SettleRemovedSchemaWithNoOpPlan(ctx, &storage.Check{
		Repository:   row.repo,
		PullRequest:  row.pr,
		HeadSHA:      row.headSHA,
		Environment:  row.check.Environment,
		DatabaseType: row.check.DatabaseType,
		DatabaseName: row.check.DatabaseName,
	}, row.check.ApplyID, order)
	if err != nil {
		h.logger.Error("failed to settle a removed-schema check after a plan found the target matches, so the check keeps blocking", append(attrs, "error", err)...)
		return false
	}
	if !settled {
		h.logger.Info("removed-schema check left to the write that changed it while its plan ran", attrs...)
		return false
	}
	h.logger.Info("settled a removed-schema check: a plan found the target matches the pull request", attrs...)
	return true
}

// removedSchemaApplyFromThisPR returns the apply that owns row when SchemaBot
// may plan row's database on its own, and nil otherwise. Every fact comes from
// the stored apply, never from the pull request's current files: the apply
// completed, so nothing it runs can still reach the target; it ran for this
// pull request, so the plan answers for this pull request's own change; and it
// recorded work, so it is a real apply and not an empty record.
func (h *Handler) removedSchemaApplyFromThisPR(ctx context.Context, row removedSchemaRow) (*storage.Apply, error) {
	apply, err := h.service.Storage().Applies().Get(ctx, row.check.ApplyID)
	if err != nil {
		return nil, fmt.Errorf("read apply owning check %d: %w", row.check.ID, err)
	}
	if apply == nil {
		h.logger.Warn("the apply that owns a removed-schema check is not stored, so the check keeps blocking", row.logAttrs()...)
		return nil, nil
	}
	attrs := append(row.logAttrs(), "apply_id", apply.ApplyIdentifier, "apply_state", apply.State)
	if !state.IsState(apply.State, state.Apply.Completed) {
		h.logger.Info("removed-schema check is not planned because its apply did not complete", attrs...)
		return nil, nil
	}
	if !applyRanForPullRequest(apply, row.repo, row.pr) {
		h.logger.Info("removed-schema check is not planned because its apply ran for another pull request",
			append(attrs, "apply_repo", apply.Repository, "apply_pr", apply.PullRequest)...)
		return nil, nil
	}
	tasks, err := h.service.Storage().Tasks().CountByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("count tasks of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if tasks == 0 {
		h.logger.Info("removed-schema check is not planned because its apply recorded no work", attrs...)
		return nil, nil
	}
	return apply, nil
}

// applyRanForPullRequest reports whether apply was started from repo's pull
// request pr.
func applyRanForPullRequest(apply *storage.Apply, repo string, pr int) bool {
	return storage.CanonicalKey(apply.Repository) == storage.CanonicalKey(repo) && apply.PullRequest == pr
}

// planRemovedSchemaTarget plans row's database in row's environment against
// what the pull request declares at its head, and reports whether the plan
// proves the target matches, with the plan's position among the target's merge
// gate requests.
func (h *Handler) planRemovedSchemaTarget(ctx context.Context, client *ghclient.InstallationClient, row removedSchemaRow, apply *storage.Apply) (bool, storage.PlanOrder, error) {
	schemaResult, err := h.removedSchemaRequest(ctx, client, row, apply)
	if err != nil {
		return false, storage.UnorderedPlan, err
	}
	env := row.check.Environment
	if _, err := h.verifySharedSchemaIgnoreLists(ctx, client, row.repo, row.pr, env, removedSchemaPlanSource, schemaResult, nil); err != nil {
		return false, storage.UnorderedPlan, fmt.Errorf("verify the ignore_tables of databases sharing %s's schema: %w", schemaResult.Database, err)
	}
	planReq := prPlanRequest(row.repo, row.pr, env, schemaResult)
	planProto, planResp, order, err := h.executePlanProtoWithTransientRetry(ctx, planReq, row.repo, row.pr)
	if err != nil {
		return false, storage.UnorderedPlan, fmt.Errorf("plan %s in %s: %w", schemaResult.Database, env, err)
	}
	drift, _ := h.reviewTimeDrift(ctx, planReq, planProto, planResp, row.repo, row.pr)
	if drift.admissionErr != nil {
		return false, storage.UnorderedPlan, fmt.Errorf("roll up deployment drift for %s in %s: %w", schemaResult.Database, env, drift.admissionErr)
	}
	return planProvesTargetMatches(schemaResult.Type, planResp, drift), order, nil
}

// planProvesTargetMatches reports whether a plan of a whole environment shows
// the target matching what the pull request declares: the plan ran without
// errors or a refusal, and no rollout member has work, or drift from it.
func planProvesTargetMatches(databaseType string, planResp *apitypes.PlanResponse, drift reviewDriftOutcome) bool {
	ranClean := !planNarrowed(planResp) && len(planResp.Errors) == 0 && !planRefusalFailsCheck(databaseType, planResp)
	return ranClean && !drift.blocks() && !planResp.HasChanges() && drift.work.pending == 0
}

// removedSchemaRequest reads row's database's schema files at its head. The
// config is read from where the apply's own plan read the schema, so the
// GitHub requests stay with this database's own schema inputs however large
// the repository is (AV-15). The result must resolve to that same schema path,
// and pass the same source policy a plan of the database passes.
func (h *Handler) removedSchemaRequest(ctx context.Context, client *ghclient.InstallationClient, row removedSchemaRow, apply *storage.Apply) (*ghclient.SchemaRequestResult, error) {
	plan, err := h.service.Storage().Plans().GetByID(ctx, apply.PlanID)
	if err != nil {
		return nil, fmt.Errorf("read plan of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if plan == nil || plan.SchemaPath == "" {
		return nil, fmt.Errorf("apply %s records no plan with a schema path to read %s's schema from", apply.ApplyIdentifier, row.check.DatabaseName)
	}
	config, configDir, err := row.configAtSchemaPath(ctx, client, plan.SchemaPath)
	if err != nil {
		return nil, err
	}
	result, err := client.CreateSchemaRequestForConfig(ctx, row.repo, row.pr, row.check.Environment, config, configDir, h.validateRequestedDatabaseEnvironment)
	if err != nil {
		return nil, fmt.Errorf("read the schema files of %s at %s: %w", row.check.DatabaseName, row.headSHA, err)
	}
	if err := row.requireSameSchemaInputs(result, plan.SchemaPath); err != nil {
		return nil, err
	}
	return result, h.authorizeRemovedSchemaSource(ctx, row, result)
}

// requireSameSchemaInputs refuses a schema read that is not of row's head, or
// that resolved to another directory than the one the apply's plan read.
func (r removedSchemaRow) requireSameSchemaInputs(result *ghclient.SchemaRequestResult, schemaPath string) error {
	if result.HeadSHA != r.headSHA {
		return fmt.Errorf("the pull request head moved from %s to %s while the schema files of %s were read", r.headSHA, result.HeadSHA, r.check.DatabaseName)
	}
	if result.SchemaPath != schemaPath {
		return fmt.Errorf("the schema of %s in %s resolves to %s at %s, not to %s where its apply's plan read it",
			r.check.DatabaseName, r.check.Environment, result.SchemaPath, r.headSHA, schemaPath)
	}
	return nil
}

// authorizeRemovedSchemaSource applies the source policy every plan of a
// pull request's schema passes.
func (h *Handler) authorizeRemovedSchemaSource(ctx context.Context, row removedSchemaRow, result *ghclient.SchemaRequestResult) error {
	if !h.shouldProcessSchemaConfig(ctx, row.repo, row.pr, result.HeadSHA, result.Database, result.Type, result.SchemaPath, removedSchemaPlanSource) {
		return h.unownedSchemaConfigError(row.repo, result.Database, result.Type, result.SchemaPath)
	}
	if err := h.service.Config().AuthorizePlanSource(api.PlanSourcePolicyRequest{
		Database:    result.Database,
		Repository:  row.repo,
		PullRequest: row.pr,
		SchemaPath:  result.SchemaPath,
	}); err != nil {
		return fmt.Errorf("authorize schema path %s for database %q: %w", result.SchemaPath, result.Database, err)
	}
	return nil
}

// configAtSchemaPath reads the schemabot.yaml of r's database at its head from
// schemaPath, the schema root its apply's plan read, or from the directory
// above it when that root was the environment's own subdirectory. A config
// there for another database, or none at all, is an error: the lookup never
// searches further, so its cost stays fixed.
func (r removedSchemaRow) configAtSchemaPath(ctx context.Context, client *ghclient.InstallationClient, schemaPath string) (*ghclient.SchemabotConfig, string, error) {
	dirs := []string{schemaPath}
	if path.Base(schemaPath) == r.check.Environment {
		dirs = append(dirs, path.Dir(schemaPath))
	}
	for _, dir := range dirs {
		configPath := path.Join(dir, ghclient.ConfigFileName)
		config, err := client.FetchConfig(ctx, r.repo, configPath, r.headSHA)
		if errors.Is(err, ghclient.ErrNoConfig) {
			continue
		}
		if err != nil {
			return nil, "", fmt.Errorf("read %s at %s: %w", configPath, r.headSHA, err)
		}
		if !r.configuredBy(config) {
			return nil, "", fmt.Errorf("%s at %s configures %s database %s, not %s database %s",
				configPath, r.headSHA, config.GetType(), config.Database, r.check.DatabaseType, r.check.DatabaseName)
		}
		return config, dir, nil
	}
	return nil, "", fmt.Errorf("no schemabot.yaml for %s at %s in %v: %w", r.check.DatabaseName, r.headSHA, dirs, ghclient.ErrNoConfig)
}

func (r removedSchemaRow) configuredBy(config *ghclient.SchemabotConfig) bool {
	return storage.CanonicalKey(config.Database) == storage.CanonicalKey(r.check.DatabaseName) &&
		storage.CanonicalKey(string(config.GetType())) == storage.CanonicalKey(r.check.DatabaseType)
}
