// plans_handlers.go implements the stored-plan read API: listing recent plans
// and fetching one stored plan's full content. Plans are durable history —
// nothing deletes them after creation — so these endpoints are how operators
// audit what was planned against a database without digging through PRs.
package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

const (
	defaultPlansLimit = 20
	// maxPlansLimit is far below the status cap because every listed plan row
	// carries its full stored plan data (each namespace's table DDL and
	// captured original files), so a page of plans is orders of magnitude
	// heavier than a page of applies.
	maxPlansLimit = 200
)

// handlePlansList handles GET /api/plans requests: recent stored plans as
// summaries, newest first.
func (s *Service) handlePlansList(w http.ResponseWriter, r *http.Request) {
	limit, err := parsePlansLimit(r)
	if err != nil {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
		return
	}
	last, err := parsePlansLast(r)
	if err != nil {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
		return
	}
	pullRequest, err := parsePlansPullRequest(r)
	if err != nil {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, err.Error())
		return
	}

	opts := storage.ListPlansOptions{
		Limit:       limit + 1,
		Database:    storage.CanonicalKey(r.URL.Query().Get("database")),
		Environment: storage.CanonicalKey(r.URL.Query().Get("environment")),
		Repository:  storage.CanonicalKey(r.URL.Query().Get("repository")),
		PullRequest: pullRequest,
	}
	if last > 0 {
		opts.Since = time.Now().Add(-last)
	}
	startingAfter := r.URL.Query().Get("starting_after")
	if startingAfter != "" {
		position, status, err := s.plansListAnchor(r.Context(), startingAfter, opts)
		if err != nil {
			code := apitypes.ErrCodeInvalidRequest
			if status == http.StatusInternalServerError {
				code = apitypes.ErrCodeStorageError
			}
			s.writeErrorCode(w, status, code, err.Error())
			return
		}
		opts.StartAfter = position
	}

	plans, err := s.storage.Plans().List(r.Context(), opts)
	if err != nil {
		s.logger.Error("list plans failed",
			"database", opts.Database,
			"environment", opts.Environment,
			"repository", opts.Repository,
			"pull_request", opts.PullRequest,
			"starting_after", startingAfter,
			"error", err)
		s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, "failed to list plans. See server logs")
		return
	}
	hasMore := len(plans) > limit
	if hasMore {
		plans = plans[:limit]
	}

	resp := &apitypes.PlansResponse{
		Limit:         limit,
		MaxLimit:      maxPlansLimit,
		HasMore:       hasMore,
		StartingAfter: startingAfter,
		Plans:         make([]*apitypes.PlanSummaryResponse, 0, len(plans)),
	}
	if last > 0 {
		resp.Last = last.String()
	}
	for _, plan := range plans {
		resp.Plans = append(resp.Plans, planSummaryFromStorage(plan))
	}
	s.writeJSON(w, http.StatusOK, resp)
}

// plansListAnchor resolves the starting_after plan of a plans page to its
// place in the newest-first listing. The plan must exist and match the
// request's database, environment, repository, and pull request, which never
// change for a plan, so a page continues the listing the anchor came from
// rather than one with different filters. It returns the HTTP status to
// answer with alongside any error.
func (s *Service) plansListAnchor(ctx context.Context, planIdentifier string, opts storage.ListPlansOptions) (*storage.PlanListPosition, int, error) {
	anchor, err := s.storage.Plans().GetListAnchor(ctx, planIdentifier)
	if err != nil {
		s.logger.Error("look up plans page anchor failed",
			"plan_id", planIdentifier,
			"database", opts.Database,
			"environment", opts.Environment,
			"repository", opts.Repository,
			"pull_request", opts.PullRequest,
			"error", err)
		return nil, http.StatusInternalServerError, fmt.Errorf("failed to look up starting_after plan %s", planIdentifier)
	}
	if anchor == nil {
		return nil, http.StatusBadRequest, fmt.Errorf("starting_after plan %s does not exist. Pass the last plan ID from the previous page", planIdentifier)
	}
	if opts.Database != "" && storage.CanonicalKey(anchor.Database) != opts.Database {
		return nil, http.StatusBadRequest, fmt.Errorf("starting_after plan %s is for database %s, not %s. Repeat the previous page's filters",
			planIdentifier, anchor.Database, opts.Database)
	}
	if opts.Environment != "" && storage.CanonicalKey(anchor.Environment) != opts.Environment {
		return nil, http.StatusBadRequest, fmt.Errorf("starting_after plan %s is in environment %s, not %s. Repeat the previous page's filters",
			planIdentifier, anchor.Environment, opts.Environment)
	}
	if opts.Repository != "" && storage.CanonicalKey(anchor.Repository) != opts.Repository {
		return nil, http.StatusBadRequest, fmt.Errorf("starting_after plan %s is from repository %s, not %s. Repeat the previous page's filters",
			planIdentifier, anchor.Repository, opts.Repository)
	}
	if opts.PullRequest > 0 && anchor.PullRequest != opts.PullRequest {
		return nil, http.StatusBadRequest, fmt.Errorf("starting_after plan %s is from pull request %d, not %d. Repeat the previous page's filters",
			planIdentifier, anchor.PullRequest, opts.PullRequest)
	}
	return &anchor.Position, http.StatusOK, nil
}

// handlePlanGet handles GET /api/plans/{plan_identifier} requests: one stored
// plan with its full content.
func (s *Service) handlePlanGet(w http.ResponseWriter, r *http.Request) {
	planIdentifier := r.PathValue("plan_identifier")
	if planIdentifier == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "plan_identifier is required")
		return
	}
	plan, err := s.storage.Plans().Get(r.Context(), planIdentifier)
	if err != nil {
		s.logger.Error("get stored plan failed", "plan_id", planIdentifier, "error", err)
		s.writeErrorCode(w, http.StatusInternalServerError, apitypes.ErrCodeStorageError, "failed to get plan")
		return
	}
	if plan == nil {
		s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, storedPlanNotFoundMessage(planIdentifier))
		return
	}
	s.writeJSON(w, http.StatusOK, storedPlanResponseFromStorage(plan))
}

func parsePlansLimit(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return defaultPlansLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 {
		return 0, fmt.Errorf("limit must be a positive integer")
	}
	if limit > maxPlansLimit {
		return maxPlansLimit, nil
	}
	return limit, nil
}

// parsePlansLast parses the optional `last` query parameter bounding the
// listing to plans created within the window. Zero means unbounded.
func parsePlansLast(r *http.Request) (time.Duration, error) {
	raw := r.URL.Query().Get("last")
	if raw == "" {
		return 0, nil
	}
	last, err := time.ParseDuration(raw)
	if err != nil || last <= 0 {
		return 0, fmt.Errorf("last must be a positive duration such as 30m or 24h")
	}
	return last, nil
}

// parsePlansPullRequest parses the optional `pull_request` query parameter.
// A PR number is only meaningful within one repository, so it requires the
// `repository` parameter rather than silently matching the same number across
// every repo.
func parsePlansPullRequest(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("pull_request")
	if raw == "" {
		return 0, nil
	}
	if r.URL.Query().Get("repository") == "" {
		return 0, fmt.Errorf("pull_request requires repository")
	}
	pullRequest, err := strconv.Atoi(raw)
	if err != nil || pullRequest <= 0 {
		return 0, fmt.Errorf("pull_request must be a positive integer")
	}
	return pullRequest, nil
}

// planSummaryFromStorage derives the list-row view of a stored plan: its
// provenance plus change counts, without the plan content. A plan narrowed to
// some shards is counted from the work its apply runs, the same narrowed
// content PlanContentFromStorage returns, so the counts never name a change
// the plan beside them leaves out.
func planSummaryFromStorage(plan *storage.Plan) *apitypes.PlanSummaryResponse {
	summary := &apitypes.PlanSummaryResponse{
		PlanID:       plan.PlanIdentifier,
		Database:     plan.Database,
		DatabaseType: plan.DatabaseType,
		Deployment:   plan.Deployment,
		Environment:  plan.Environment,
		Repository:   plan.Repository,
		PullRequest:  plan.PullRequest,
		HeadSHA:      plan.HeadSHA,
		CreatedAt:    plan.CreatedAt,
		RestoreCount: len(plan.Restores()),
	}
	if len(plan.NarrowedToShards) > 0 {
		countNarrowedPlanChanges(summary, PlanContentFromStorage(plan))
		return summary
	}
	for _, namespace := range sortedPlanNamespaces(plan.Namespaces) {
		nsData := plan.Namespaces[namespace]
		if nsData == nil {
			continue
		}
		if nsData.ShowsVSchemaChange() {
			summary.VSchemaChangeCount++
		}
		// A finalize beside a namespace's DDL or VSchema change is part of that
		// work, so only a namespace whose only work is the finalize counts.
		if nsData.Finalize && !nsData.ShowsVSchemaChange() && len(nsData.Tables) == 0 {
			summary.FinalizeCount++
		}
		for _, change := range nsData.Tables {
			if summary.ChangeCounts == nil {
				summary.ChangeCounts = map[string]int{}
			}
			operation := change.Operation
			if operation == "" {
				operation = "other"
			}
			summary.ChangeCounts[operation]++
			if change.IsUnsafe {
				summary.UnsafeCount++
			}
			if change.EngineBlocked() {
				summary.BlockedCount++
			}
		}
	}
	return summary
}

// countNarrowedPlanChanges counts a shard-narrowed plan's changes from its
// narrowed content. That content carries no VSchema or finalize work, since a
// narrowed apply holds it back, so neither count is set.
func countNarrowedPlanChanges(summary *apitypes.PlanSummaryResponse, content *apitypes.PlanResponse) {
	for _, change := range content.Changes {
		for _, table := range change.TableChanges {
			if summary.ChangeCounts == nil {
				summary.ChangeCounts = map[string]int{}
			}
			operation := table.ChangeType
			if operation == "" {
				operation = "other"
			}
			summary.ChangeCounts[operation]++
			if table.IsUnsafe {
				summary.UnsafeCount++
			}
			if table.EngineBlocked() {
				summary.BlockedCount++
			}
		}
	}
}

// storedPlanResponseFromStorage builds the full single-plan response: the
// summary plus the stored plan content.
func storedPlanResponseFromStorage(plan *storage.Plan) *apitypes.StoredPlanResponse {
	return &apitypes.StoredPlanResponse{
		PlanSummaryResponse: *planSummaryFromStorage(plan),
		SchemaPath:          plan.SchemaPath,
		Target:              plan.Target,
		Plan:                PlanContentFromStorage(plan),
	}
}

// PlanContentFromStorage reconstructs the POST /api/plan response shape from a
// stored plan so both render through the same code paths. It is exported so a
// PR command that acts on a stored plan, such as rollback confirmation, can
// render that plan without re-planning. Lint results and errors are not
// persisted with a plan, so they are always empty here.
//
// The member the plan was created against is carried as both halves of its
// identity. Reporting the deployment alone would read as the member addressing
// the unnamed target, which is a different member than the one the row records
// whenever that deployment addresses a named one.
func PlanContentFromStorage(plan *storage.Plan) *apitypes.PlanResponse {
	resp := &apitypes.PlanResponse{
		PlanID:           plan.PlanIdentifier,
		Database:         plan.Database,
		DatabaseType:     plan.DatabaseType,
		Environment:      plan.Environment,
		Deployment:       plan.Deployment,
		Target:           plan.Target,
		NarrowedTo:       plan.NarrowedTo,
		NarrowedToShards: plan.NarrowedToShards,
		Engine:           storage.EngineForType(plan.DatabaseType),
		Changes:          []*apitypes.SchemaChangeResponse{},
		LintResults:      []*apitypes.LintViolationResponse{},
		Errors:           []string{},
	}
	for _, namespace := range sortedPlanNamespaces(plan.Namespaces) {
		nsData := plan.Namespaces[namespace]
		if nsData == nil {
			continue
		}
		change := &apitypes.SchemaChangeResponse{Namespace: namespace}
		for _, b := range nsData.RollbackBlockers {
			change.RollbackBlockers = append(change.RollbackBlockers, apitypes.SkippedTable{Table: b.Table, Reason: b.Reason})
		}
		if nsData.ChangesVSchema() {
			change.Metadata = map[string]string{apitypes.VSchemaChangedMetadataKey: "true"}
			// The diff recorded at plan time is the one the plan was reviewed
			// with, so a stored plan shows it rather than only flagging the
			// namespace. A plan recorded without one still reads as carrying
			// VSchema work.
			if diff := nsData.Metadata[storage.PlanMetadataVSchemaDiff]; diff != "" {
				change.Metadata[apitypes.VSchemaDiffMetadataKey] = diff
			}
			if !nsData.ShowsVSchemaChange() {
				// Carried so the stored plan renders the namespace the way
				// the live plan did: by its DDL and finalize, with no VSchema
				// change of its own.
				change.Metadata[apitypes.VSchemaGeneratedOnlyMetadataKey] = "true"
			}
		}
		if nsData.Finalize {
			// The stored finalize request is reported under the key the
			// engine planned it with, so a stored finalize-only plan still
			// reads as having changes.
			if change.Metadata == nil {
				change.Metadata = map[string]string{}
			}
			change.Metadata[apitypes.NeedsFinalizerMetadataKey] = "true"
		}
		for _, table := range nsData.Tables {
			tc := tableChangeResponseFromStorage(table)
			if tc.Namespace == "" {
				tc.Namespace = namespace
			}
			change.TableChanges = append(change.TableChanges, tc)
		}
		resp.Changes = append(resp.Changes, change)
	}
	for _, shard := range plan.Shards {
		apiShard := &apitypes.ShardPlanResponse{Namespace: shard.Namespace, Shard: shard.Shard}
		for _, table := range shard.Changes {
			apiShard.Changes = append(apiShard.Changes, tableChangeResponseFromStorage(table))
		}
		resp.Shards = append(resp.Shards, apiShard)
	}
	// A rollback plan's restores are work its apply runs, so the stored plan
	// shows them as the fresh rollback plan did.
	resp.RollbackRestores = rollbackRestores(plan.Restores()).response()
	// So are the tables it creates again without their rows, which a stored
	// plan has to keep disclosing: its CREATE TABLE statements alone do not
	// say the rows are lost.
	resp.RollbackEmptyTables = storedRollbackEmptyTables(plan.EmptyTables())
	resp.KeepNarrowedShards()
	return resp
}

func tableChangeResponseFromStorage(change storage.TableChange) *apitypes.TableChangeResponse {
	return &apitypes.TableChangeResponse{
		TableName:     change.Table,
		Namespace:     change.Namespace,
		DDL:           change.DDL,
		ChangeType:    change.Operation,
		IsUnsafe:      change.IsUnsafe,
		UnsafeReason:  change.UnsafeReason,
		ExecutionMode: change.ExecutionMode,
		ModeReason:    change.ModeReason,
		// The size estimates persist with the plan, so the stored-plan view
		// reports the same sizes a freshly planned response does.
		EstimatedRows:    change.EstimatedRows,
		ShardCount:       change.ShardCount,
		LargestShardRows: change.LargestShardRows,
		EstimatedBytes:   change.EstimatedBytes,
		CatalogOnly:      change.CatalogOnly,
		CollationChanges: collationChangesFromStorage(change.CollationChanges),
		Notes:            slices.Clone(change.Notes),
	}
}

func collationChangesFromStorage(changes []storage.CollationChange) []apitypes.CollationChange {
	if len(changes) == 0 {
		return nil
	}
	out := make([]apitypes.CollationChange, len(changes))
	for i, c := range changes {
		out[i] = apitypes.CollationChange(c)
	}
	return out
}

// sortedPlanNamespaces returns the plan's namespace keys in sorted order so
// responses are stable across requests.
func sortedPlanNamespaces(namespaces map[string]*storage.NamespacePlanData) []string {
	keys := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		keys = append(keys, namespace)
	}
	sort.Strings(keys)
	return keys
}
