// Package client provides HTTP client utilities for the SchemaBot CLI.
package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// ResolveEndpoint returns the endpoint to use, checking in order:
// 1. Explicit flag value
// 2. SCHEMABOT_ENDPOINT environment variable
// 3. Config file value (if provided)
func ResolveEndpoint(flag string, configEndpoint ...string) string {
	if flag != "" {
		return strings.TrimSuffix(flag, "/")
	}
	if env := os.Getenv("SCHEMABOT_ENDPOINT"); env != "" {
		return strings.TrimSuffix(env, "/")
	}
	if len(configEndpoint) > 0 && configEndpoint[0] != "" {
		return strings.TrimSuffix(configEndpoint[0], "/")
	}
	return ""
}

// GetEnvironments fetches the list of environments for a database from the API.
func GetEnvironments(endpoint, database string) ([]string, error) {
	var result struct {
		Environments []string `json:"environments"`
	}
	path := fmt.Sprintf("/api/databases/%s/environments", url.PathEscape(database))
	if err := doGetInto(endpoint, path, &result); err != nil {
		return nil, err
	}
	return result.Environments, nil
}

// ListDatabasesOptions controls database list request fields.
type ListDatabasesOptions struct {
	Type string
	// Name keeps only databases whose name contains it, case-insensitively.
	Name string
}

// ListDatabases fetches the configured databases known to the server.
func ListDatabases(endpoint string, opts ListDatabasesOptions) (*apitypes.DatabaseListResponse, error) {
	requestPath := "/api/databases"
	values := url.Values{}
	if opts.Type != "" {
		values.Set("type", opts.Type)
	}
	if opts.Name != "" {
		values.Set("name", opts.Name)
	}
	if encoded := values.Encode(); encoded != "" {
		requestPath += "?" + encoded
	}
	var result apitypes.DatabaseListResponse
	if err := doGetInto(endpoint, requestPath, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func ChecksScan(ctx context.Context, endpoint string, req apitypes.ChecksScanRequest) (*apitypes.ChecksScanResponse, error) {
	var result apitypes.ChecksScanResponse
	if err := doSlowPostIntoCtx(ctx, endpoint, "/api/checks/scan", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func ChecksSynthesize(ctx context.Context, endpoint string, req apitypes.ChecksSynthesizeRequest) (*apitypes.ChecksSynthesizeResponse, error) {
	var result apitypes.ChecksSynthesizeResponse
	if err := doSlowPostIntoCtx(ctx, endpoint, "/api/checks/synthesize", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// ChecksInspect reads one pull request's stored check state beside the Check
// Run on its head commit, with the disposition of each row.
func ChecksInspect(ctx context.Context, endpoint string, req apitypes.ChecksInspectRequest) (*apitypes.ChecksInspectResponse, error) {
	values := url.Values{}
	values.Set("repo", req.Repo)
	values.Set("pull_request", strconv.Itoa(req.PullRequest))
	if req.Environment != "" {
		values.Set("environment", req.Environment)
	}
	var result apitypes.ChecksInspectResponse
	if err := doSlowGetIntoCtx(ctx, endpoint, "/api/checks/inspect?"+values.Encode(), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// ChecksRepos lists the repositories declared in the server's repos config —
// the inventory a fleet-wide checks scan iterates.
func ChecksRepos(ctx context.Context, endpoint string) (*apitypes.ChecksReposResponse, error) {
	var result apitypes.ChecksReposResponse
	if err := doSlowPostIntoCtx(ctx, endpoint, "/api/checks/repos", struct{}{}, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// StorageSchemaPlan reads which storage DDL is outstanding on a SchemaBot
// instance's own storage database — the server addressed by endpoint, or a data
// plane reached through it when deployment is set.
//
// The server reads the live catalog and compares it against schema files:
// its own embedded ones, or the ones in req.SchemaFiles when the caller is
// asking about a release the server is not running. No version is sent, because
// a version is the wrong input: it says what a release would converge to, not
// what the storage actually converged to, and the two differ exactly when a
// deploy has failed to converge.
func StorageSchemaPlan(ctx context.Context, endpoint string, req apitypes.StorageSchemaPlanRequest) (*apitypes.StorageSchemaPlanResponse, error) {
	var result apitypes.StorageSchemaPlanResponse
	if err := doSlowPostIntoCtx(ctx, endpoint, "/api/storage/schema/plan", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// StorageSchemaApply converges a SchemaBot instance's own storage database by
// running the startup bootstrap that instance would run on its next boot,
// under the same advisory lock.
//
// The client waits out the budget the request named rather than the shared
// operator timeout: a convergence is the one operator call whose duration the
// caller chooses, so a fixed client deadline would abandon exactly the runs
// that asked for longer.
//
// A request naming no budget is given the operator default here and sent with
// it named, the way an empty Caller is filled in: the wire then always carries
// the budget this client is about to wait for, and the server never has to
// guess it. A server that receives no budget runs the boot's instead, which is
// far shorter than the wait below — so leaving the field empty would have the
// server stop at a ceiling this client never reported.
func StorageSchemaApply(ctx context.Context, endpoint string, req apitypes.StorageSchemaApplyRequest) (*apitypes.StorageSchemaApplyResponse, error) {
	if req.Caller == "" {
		req.Caller = GenerateCLIOwner()
	}
	budget, err := apitypes.ResolveStorageApplyTimeout(req.TimeoutSeconds, apitypes.DefaultStorageApplyTimeout)
	if err != nil {
		return nil, err
	}
	req.TimeoutSeconds = int64(budget / time.Second)
	var result apitypes.StorageSchemaApplyResponse
	if err := doPostIntoWithClient(ctx, clientForBudget(budget), endpoint, "/api/storage/schema/apply", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// PullSchemaOptions controls optional live schema pull request fields.
type PullSchemaOptions struct {
	Namespaces    []string
	CatalogDetail string
	Lint          bool
	// SkipUnrepresentableTables asks for every table schema files can describe
	// and a list of the rest, instead of a refusal. A caller that writes the
	// files must add every skipped table to ignore_tables.
	SkipUnrepresentableTables bool
}

// CallPullSchemaAPI fetches live schema files for a database/environment pair.
func CallPullSchemaAPI(endpoint, database, dbType, environment string, namespaces ...string) (*apitypes.PullSchemaResponse, error) {
	return CallPullSchemaAPIWithOptions(endpoint, database, dbType, environment, PullSchemaOptions{Namespaces: namespaces})
}

// CallPullSchemaAPIWithOptions fetches live schema with optional namespace and catalog controls.
func CallPullSchemaAPIWithOptions(endpoint, database, dbType, environment string, opts PullSchemaOptions) (*apitypes.PullSchemaResponse, error) {
	return CallPullSchemaAPIWithContext(context.Background(), endpoint, database, dbType, environment, opts)
}

// CallPullSchemaAPIWithContext cancels the live-schema request with its caller.
func CallPullSchemaAPIWithContext(ctx context.Context, endpoint, database, dbType, environment string, opts PullSchemaOptions) (*apitypes.PullSchemaResponse, error) {
	req := apitypes.PullSchemaRequest{
		Database:      database,
		Type:          dbType,
		Environment:   environment,
		Namespaces:    opts.Namespaces,
		CatalogDetail: opts.CatalogDetail,
		Lint:          opts.Lint,

		SkipUnrepresentableTables: opts.SkipUnrepresentableTables,
	}
	var result apitypes.PullSchemaResponse
	if err := doPostIntoWithClient(ctx, httpClient, endpoint, "/api/pull", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// PlanExclusions carries the exclusions a repository's schemabot.yaml declares:
// namespace directories the plan must not reconcile (ignore_namespaces) and
// live tables it must not see (ignore_tables). They travel as one value so a
// caller cannot hand the plan its tables as its namespaces.
type PlanExclusions struct {
	Namespaces []string
	Tables     []string
	// DropTables is not an exclusion: it is the config's drop_tables, the
	// live tables the plan should drop although no schema file declares them.
	// It travels here because it comes from the same file and rides on the
	// same request.
	DropTables []string
}

// WithoutDropTables returns the exclusions alone, for a plan that verifies
// schema files mirror the target and must not propose the drops the config
// asks for.
func (e PlanExclusions) WithoutDropTables() PlanExclusions {
	e.DropTables = nil
	return e
}

// CallPlanAPI calls the plan API by reading .sql files from schemaDir.
// Files are grouped by namespace: subdirectories become namespace keys,
// flat files use the directory name as the namespace. Namespaces listed in
// exclusions.Namespaces are excluded from the plan request. The second return
// value lists the namespaces actually removed by them, so callers can disclose
// the exclusion alongside the plan.
//
// exclusions.Tables cannot be resolved here: it names live tables on the
// target, so the entries travel with the request and the response reports which
// of them withheld anything (PlanResponse.WithheldTables).
//
// groupedExecution says whether the apply this plan is for hands the engine
// every ALTER at once or one table at a time. It only affects what the plan
// predicts about work already on the target; a caller that has not chosen yet
// passes false, the shape an apply runs without asking for anything else.
//
// CallPlanAPI does not say it renders the rollout, so the server refuses it a
// rollout-wide plan of an environment with more than one member. A caller that
// reads the rollout block uses CallPlanAPIForTarget and says so.
func CallPlanAPI(endpoint, database, dbType, environment, schemaDir, repo string, pr int, exclusions PlanExclusions, groupedExecution bool) (*apitypes.PlanResponse, []string, error) {
	return callPlanAPI(context.Background(), endpoint, database, dbType, environment, schemaDir, repo, pr, exclusions, groupedExecution, PlanNarrowing{}, false)
}

// PlanNarrowing is what a plan is narrowed to: one rollout member, named by
// its target or by deployment/target, or some shards of a sharded target. The
// zero value plans the whole rollout and every shard.
type PlanNarrowing struct {
	Target string
	Shards []string
	// DropHiddenTables adds the one-time list to this plan request.
	DropHiddenTables []string
}

// CallPlanAPIForTarget is CallPlanAPI narrowed as narrowing says.
// rendersRollout says the caller reads the response's rollout block and acts
// on every member's plan; see apitypes.PlanRequest.RendersRollout.
func CallPlanAPIForTarget(endpoint, database, dbType, environment, schemaDir, repo string, pr int, exclusions PlanExclusions, groupedExecution bool, narrowing PlanNarrowing, rendersRollout bool) (*apitypes.PlanResponse, []string, error) {
	return callPlanAPI(context.Background(), endpoint, database, dbType, environment, schemaDir, repo, pr, exclusions, groupedExecution, narrowing, rendersRollout)
}

// CallPlanAPIWithContext cancels baseline planning with its caller.
// rendersRollout is as for CallPlanAPIForTarget.
func CallPlanAPIWithContext(ctx context.Context, endpoint, database, dbType, environment, schemaDir, repo string, pr int, exclusions PlanExclusions, groupedExecution, rendersRollout bool) (*apitypes.PlanResponse, []string, error) {
	return callPlanAPI(ctx, endpoint, database, dbType, environment, schemaDir, repo, pr, exclusions, groupedExecution, PlanNarrowing{}, rendersRollout)
}

func callPlanAPI(ctx context.Context, endpoint, database, dbType, environment, schemaDir, repo string, pr int, exclusions PlanExclusions, groupedExecution bool, narrowing PlanNarrowing, rendersRollout bool) (*apitypes.PlanResponse, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	schemaRoot, err := ResolveEnvironmentSchemaRoot(schemaDir, environment)
	if err != nil {
		return nil, nil, err
	}
	schemaFiles, ignored, err := ReadSchemaFiles(schemaRoot, environment, exclusions.Namespaces)
	if err != nil {
		return nil, nil, fmt.Errorf("read schema files: %w", err)
	}
	if len(schemaFiles) == 0 {
		if len(ignored) > 0 {
			return nil, ignored, fmt.Errorf("no .sql files found in %s after excluding ignored namespaces %v", schemaRoot, ignored)
		}
		return nil, nil, fmt.Errorf("no .sql files found in %s", schemaRoot)
	}
	resp, err := postPlanRequestWithContext(ctx, endpoint, database, dbType, environment, schemaFiles, repo, pr, ignored, schema.ResolveIgnoreNamespaces(exclusions.Namespaces, environment), exclusions.Tables, exclusions.DropTables, groupedExecution, narrowing, rendersRollout)
	if err != nil {
		return nil, ignored, err
	}
	return resp, ignored, nil
}

// CallPlanAPIWithFiles calls the plan API with pre-loaded, namespace-grouped
// schema files. It does not say it renders the rollout, so the server refuses
// it a rollout-wide plan of an environment with more than one member.
func CallPlanAPIWithFiles(endpoint, database, dbType, environment string, schemaFiles map[string]*apitypes.SchemaFiles, repo string, pr int) (*apitypes.PlanResponse, error) {
	return postPlanRequestWithContext(context.Background(), endpoint, database, dbType, environment, schemaFiles, repo, pr, nil, nil, nil, nil, false, PlanNarrowing{}, false)
}

// postPlanRequestWithContext posts a plan request. ignoredNamespaces names the
// namespaces removed from schemaFiles before the call — the server needs
// them to refuse engine shapes that cannot honor the exclusion.
// ignoreNamespaces is the config's resolved list, which also names an entry
// whose directory is gone.
// rendersRollout is the caller's own statement, never a default: a caller
// that does not read the rollout block would present the primary's plan as
// every member's.
func postPlanRequestWithContext(ctx context.Context, endpoint, database, dbType, environment string, schemaFiles map[string]*apitypes.SchemaFiles, repo string, pr int, ignoredNamespaces, ignoreNamespaces, ignoreTables, dropTables []string, groupedExecution bool, narrowing PlanNarrowing, rendersRollout bool) (*apitypes.PlanResponse, error) {
	req := apitypes.PlanRequest{
		Database:          database,
		Type:              dbType,
		Environment:       environment,
		SchemaFiles:       schemaFiles,
		Repository:        repo,
		IgnoredNamespaces: ignoredNamespaces,
		IgnoreNamespaces:  ignoreNamespaces,
		IgnoreTables:      ignoreTables,
		DropTables:        dropTables,
		DropHiddenTables:  narrowing.DropHiddenTables,
		GroupedExecution:  groupedExecution,
		Target:            narrowing.Target,
		Shards:            narrowing.Shards,
		RendersRollout:    rendersRollout,
	}
	if pr != 0 {
		prVal := int32(pr)
		req.PullRequest = &prVal
	}
	var result apitypes.PlanResponse
	if err := doPostIntoWithClient(ctx, planHTTPClient, endpoint, "/api/plan", req, &result); err != nil {
		return nil, err
	}
	// A server from before plans named their database and its type leaves
	// both out. The request's own stand in: the server refuses a type that
	// differs from its config, so a stated type is the plan's. Without a type
	// the CLI has no dialect to format the plan's statements in.
	result.Database = cmp.Or(result.Database, database)
	result.DatabaseType = cmp.Or(result.DatabaseType, dbType)
	if len(narrowing.DropHiddenTables) > 0 {
		if !slices.Equal(apitypes.HiddenTableDropNames(result.HiddenTableDrops), narrowing.DropHiddenTables) {
			return nil, fmt.Errorf("control plane did not verify --drop-hidden-tables")
		}
	}
	return &result, nil
}

// CallRollbackPlanAPI calls the rollback API to generate a plan that reverts
// the specified apply. The response includes database/environment metadata.
// It says this client shows the tables the plan restores from quarantine, so
// the server restores a dropped table whose copy is still there instead of
// creating it empty.
func CallRollbackPlanAPI(endpoint, applyID, environment string) (*apitypes.PlanResponse, error) {
	body := map[string]any{
		"apply_id":    applyID,
		"environment": environment,
	}
	var result apitypes.PlanResponse
	if err := doPostIntoWithClient(context.Background(), planHTTPClient, endpoint, "/api/rollback/plan?"+apitypes.RollbackPlanShowsRestoresParam+"=true", body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// CallApplyAPI calls the apply API for the whole rollout and returns the typed
// result. It does not declare that the client shows every rollout member's
// plan, so the server refuses it a rollout-wide apply of an environment with more
// than one member; see apitypes.ApplyRequest.RendersRollout. A caller that
// showed every member's plan uses CallApplyAPIForTarget and says so.
func CallApplyAPI(endpoint, planID, environment, caller string, options map[string]string) (*apitypes.ApplyResponse, error) {
	return CallApplyAPIForTarget(endpoint, planID, environment, caller, "", false, options)
}

// CallApplyAPIForTarget is CallApplyAPI narrowed to the one rollout member
// target names. An empty target applies the whole rollout. rendersRollout
// declares that the caller shows the operator the plan every rollout member
// runs, a client capability rather than consent; see
// apitypes.ApplyRequest.RendersRollout.
func CallApplyAPIForTarget(endpoint, planID, environment, caller, target string, rendersRollout bool, options map[string]string) (*apitypes.ApplyResponse, error) {
	return CallApplyAPIWithOverride(endpoint, planID, environment, caller, target, rendersRollout, "", 0, options)
}

// CallApplyAPIWithOverride is CallApplyAPIForTarget that also asks a freeze
// approver to let the apply through when a freeze refuses it. An empty override
// asks for nothing. lockID is the lock row the caller holds for the apply, as
// its acquire reported it; the server refuses the apply when that row is no
// longer held (apitypes.ApplyRequest.LockID). Zero names no lock, for a caller
// that holds none or a server that did not report the row.
func CallApplyAPIWithOverride(endpoint, planID, environment, caller, target string, rendersRollout bool, override string, lockID int64, options map[string]string) (*apitypes.ApplyResponse, error) {
	req := apitypes.ApplyRequest{
		PlanID:         planID,
		Environment:    environment,
		Caller:         caller,
		Options:        options,
		Target:         target,
		RendersRollout: rendersRollout,
		Override:       strings.TrimSpace(override),
	}
	if lockID != 0 {
		req.LockID = &lockID
	}
	return CallApply(endpoint, req)
}

// CallApply posts an apply request as the caller built it and returns the
// typed result.
func CallApply(endpoint string, req apitypes.ApplyRequest) (*apitypes.ApplyResponse, error) {
	var result apitypes.ApplyResponse
	if err := doPostIntoWithClient(context.Background(), planHTTPClient, endpoint, "/api/apply", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// callControlAPI posts an apply-scoped control request to path and decodes the
// typed response. Control operations share the same ControlRequest body and
// differ only by endpoint path and response type.
func callControlAPI[Resp any](endpoint, path, environment, applyID, override string) (*Resp, error) {
	req := apitypes.ControlRequest{Environment: environment, ApplyID: applyID, Caller: GenerateCLIOwner(), Override: strings.TrimSpace(override)}
	var result Resp
	if err := doPostInto(endpoint, path, req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// CallCutoverAPI calls the cutover API and returns the typed result.
func CallCutoverAPI(endpoint, environment, applyID string) (*apitypes.ControlResponse, error) {
	return CallCutoverAPIWithOverride(endpoint, environment, applyID, "")
}

// CallCutoverAPIWithOverride is CallCutoverAPI that also gives an override reason
// to let the cutover through when a freeze refuses it.
func CallCutoverAPIWithOverride(endpoint, environment, applyID, override string) (*apitypes.ControlResponse, error) {
	return callControlAPI[apitypes.ControlResponse](endpoint, "/api/cutover", environment, applyID, override)
}

// GetProgress fetches progress for a schema change by apply ID.
func GetProgress(endpoint, applyID string) (*apitypes.ProgressResponse, error) {
	return GetProgressCtx(context.Background(), endpoint, applyID)
}

// GetProgressCtx is like GetProgress but accepts a context for timeout/cancellation control.
func GetProgressCtx(ctx context.Context, endpoint, applyID string) (*apitypes.ProgressResponse, error) {
	var result apitypes.ProgressResponse
	if err := doGetIntoCtx(ctx, endpoint, fmt.Sprintf("/api/progress/apply/%s", applyID), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// GetDatabaseHistory fetches one page of a database's apply history, newest
// first. after names the last apply of the previous page; empty fetches the
// first page.
func GetDatabaseHistory(endpoint, database, environment, after string) (*apitypes.DatabaseHistoryResponse, error) {
	path := fmt.Sprintf("/api/history/%s", database)
	values := url.Values{}
	if environment != "" {
		values.Set("environment", environment)
	}
	if after != "" {
		values.Set("starting_after", after)
	}
	if encoded := values.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var result apitypes.DatabaseHistoryResponse
	if err := doGetInto(endpoint, path, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// CheckActiveSchemaChange checks status for an active schema change on the
// database/environment pair. Returns nil if no active schema change is listed.
type ActiveSchemaChange struct {
	State   string
	ApplyID string
}

func CheckActiveSchemaChange(endpoint, database, environment string) (*ActiveSchemaChange, error) {
	return findActiveSchemaChange(endpoint, database, environment, "", func(*apitypes.ActiveApplyResponse) bool { return true })
}

// CheckActiveSchemaChangeOnDeployment is CheckActiveSchemaChange limited to
// the active schema changes that hold the given deployment, for an apply that
// reserves only that deployment. The server is asked for that deployment's
// applies, since it reports an apply's deployment only when a status request
// names one. An active apply whose deployment is still not reported is counted
// as holding it, since nothing shows it does not. So is an apply whose
// operation on the deployment has finished while the apply itself is still
// running elsewhere: the apply keeps the deployment until it is terminal.
func CheckActiveSchemaChangeOnDeployment(endpoint, database, environment, deployment string) (*ActiveSchemaChange, error) {
	deployment = storage.CanonicalKey(deployment)
	return findActiveSchemaChange(endpoint, database, environment, deployment, func(apply *apitypes.ActiveApplyResponse) bool {
		return apply.Deployment == "" || storage.CanonicalKey(apply.Deployment) == deployment
	})
}

// activeSchemaChangePageSize is how many active applies one preflight request
// asks for.
const activeSchemaChangePageSize = 1000

// maxActiveSchemaChangePages bounds how many pages the preflight reads. The list
// holds every active apply in the environment, across databases, so one page is
// already far more than any deployment has; reaching the bound means something
// is wrong, and the preflight says so rather than reporting the database idle.
const maxActiveSchemaChangePages = 20

// findActiveSchemaChange reads the environment's active applies a page at a
// time and returns the first that holds the database. It returns nil only when
// it has read every active apply; when it cannot, it returns an error, since
// "no active schema change" must never mean "not all of them were seen".
func findActiveSchemaChange(endpoint, database, environment, deployment string, holds func(*apitypes.ActiveApplyResponse) bool) (*ActiveSchemaChange, error) {
	// The operator's flags arrive in whatever case they were typed, and on
	// MySQL a stored row written before storage folded its keys is still
	// matched by the case-insensitive collation and returned in its original
	// spelling, so fold both sides before comparing or a busy database slips
	// past the preflight on a case mismatch. PostgreSQL compares bytes: the
	// server filters by the folded environment, so such a row never reaches
	// this client and only the one-time storage canonicalization brings it
	// back into the preflight.
	database = storage.CanonicalKey(database)
	environment = storage.CanonicalKey(environment)

	after := ""
	for range maxActiveSchemaChangePages {
		var result apitypes.StatusResponse
		query := url.Values{}
		query.Set("environment", environment)
		// The server canonicalizes the database filter the same way, so this
		// narrows every page to the one database; the comparison below stays
		// for a server that ignores the filter.
		query.Set("database", database)
		if deployment != "" {
			query.Set("deployment", deployment)
		}
		query.Set("limit", strconv.Itoa(activeSchemaChangePageSize))
		// Ask only for applies still holding a target. This runs on every apply and
		// rollback preflight, and the answer never depends on settled history, so
		// scanning it would make every schema change pay for the environment's whole
		// past to learn whether one database is busy.
		query.Set("active", "true")
		if after != "" {
			query.Set("starting_after", after)
		}
		if err := doGetInto(endpoint, "/api/status?"+query.Encode(), &result); err != nil {
			if after != "" {
				return nil, fmt.Errorf("fetch the active schema changes after apply %s: %w", after, err)
			}
			return nil, err
		}
		// A server that predates paging ignores starting_after and serves its
		// first page again, so a page that does not echo the anchor is not the
		// page after it.
		if after != "" && result.StartingAfter != after {
			return nil, fmt.Errorf("the server did not continue after apply %s. It predates paging, so it cannot list every active schema change", after)
		}

		for _, apply := range result.Applies {
			if storage.CanonicalKey(apply.Database) != database || storage.CanonicalKey(apply.Environment) != environment {
				continue
			}
			// The server already excluded terminal states; re-checking here keeps the
			// answer correct if this ever reads a response that was not filtered.
			activeState, active := activeStateOf(apply)
			if !active {
				continue
			}
			if !holds(apply) {
				continue
			}
			return &ActiveSchemaChange{State: activeState, ApplyID: apply.ApplyID}, nil
		}

		if !result.HasMore {
			return nil, nil
		}
		if len(result.Applies) == 0 {
			return nil, fmt.Errorf("the server reports more active schema changes in %s but listed none to continue from", environment)
		}
		next := result.Applies[len(result.Applies)-1].ApplyID
		if next == after {
			return nil, fmt.Errorf("the server reports more active schema changes in %s but served the page ending at apply %s again", environment, after)
		}
		after = next
	}
	return nil, fmt.Errorf("there are more than %d active schema changes in %s, so the check for one on %s stopped without reading them all", maxActiveSchemaChangePages*activeSchemaChangePageSize, environment, database)
}

// activeStateOf reports whether a listed apply still holds its targets, and
// the state to show for it. A deployment-filtered status row reports the
// deployment's operation state, but the apply keeps every deployment it
// touches reserved until the apply itself is terminal, so a finished
// operation under an apply still running elsewhere counts as active, under
// the apply's state.
func activeStateOf(apply *apitypes.ActiveApplyResponse) (string, bool) {
	if !state.IsTerminalApplyState(apply.State) {
		return apply.State, true
	}
	if apply.ApplyState != "" && !state.IsTerminalApplyState(apply.ApplyState) {
		return apply.ApplyState, true
	}
	return "", false
}

// ReadSchemaFiles reads .sql files from a directory and groups them by namespace.
// Subdirectories become namespace keys; flat files use the directory name as the
// namespace (the MySQL database name). Only one level of subdirectories is
// supported (matching the webhook path behavior).
//
// The environment parameter enables {env} and legacy $ENV substitution in
// namespace names. If non-empty, either token in directory names or the
// default namespace is replaced with the environment value.
//
// Namespaces listed in ignoreNamespaces (schemabot.yaml ignore_namespaces) are
// excluded from the result. The second return value lists the namespace keys
// actually removed by ignoreNamespaces, sorted.
func ReadSchemaFiles(dir string, environment string, ignoreNamespaces []string) (map[string]*apitypes.SchemaFiles, []string, error) {
	rawFiles, err := ReadSchemaFilesByPath(dir)
	if err != nil {
		return nil, nil, err
	}

	// Group by namespace using the shared helper.
	// For flat files, the directory name is the database name.
	grouped, ignored, err := schema.GroupFilesByNamespace(rawFiles, filepath.Base(dir), environment, ignoreNamespaces)
	if err != nil {
		return nil, nil, err
	}

	// Convert schema.SchemaFiles → apitypes.SchemaFiles
	result := make(map[string]*apitypes.SchemaFiles, len(grouped))
	for ns, nsFiles := range grouped {
		result[ns] = &apitypes.SchemaFiles{Files: nsFiles.Files}
	}
	return result, ignored, nil
}

// ResolveEnvironmentSchemaRoot returns the directory on the local filesystem
// holding environment's schema files for the schemabot.yaml in configDir: the
// configDir/<environment> directory, or the directory inside configDir that a
// configDir/<environment> symlink points to, or configDir itself when it has
// no entry for the environment. These are the rules a pull request's plan
// resolves the same tree by (schema.ResolveEnvironmentSchemaRoot), so a local
// plan reads the schema the pull request plans.
func ResolveEnvironmentSchemaRoot(configDir, environment string) (string, error) {
	schemaRoot, _, err := schema.ResolveEnvironmentSchemaRoot(filepath.ToSlash(configDir), environment, localSchemaEntry)
	if err != nil {
		return "", err
	}
	return filepath.FromSlash(schemaRoot), nil
}

// localSchemaEntry reports what the local filesystem holds at a
// slash-separated path, without following a symlink there.
func localSchemaEntry(entryPath string) (schema.Entry, error) {
	localPath := filepath.FromSlash(entryPath)
	info, err := os.Lstat(localPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return schema.Entry{Kind: schema.EntryMissing}, nil
		}
		return schema.Entry{}, fmt.Errorf("inspect %s: %w", localPath, err)
	}
	switch {
	case info.Mode()&fs.ModeSymlink != 0:
		target, err := os.Readlink(localPath)
		if err != nil {
			return schema.Entry{}, fmt.Errorf("read symlink %s: %w", localPath, err)
		}
		return schema.Entry{Kind: schema.EntrySymlink, SymlinkTarget: filepath.ToSlash(target)}, nil
	case info.IsDir():
		return schema.Entry{Kind: schema.EntryDirectory}, nil
	default:
		return schema.Entry{Kind: schema.EntryOther}, nil
	}
}

// ReadSchemaFilesByPath collects schema files from dir and one level of
// subdirectories (symlinked directories included), returning them keyed by
// their slash-separated path relative to dir, e.g. "users.sql" or
// "orders/users.sql". It does not validate whether the collected paths form a
// supported layout; GroupFilesByNamespace performs that validation. Callers
// that must write a file back join the key onto dir.
func ReadSchemaFilesByPath(dir string) (map[string]string, error) {
	rawFiles := make(map[string]string)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		// Follow symlinks: DirEntry.IsDir() returns false for symlinks even
		// if they point to directories. Use os.Stat to resolve.
		isDir := entry.IsDir()
		if !isDir {
			if info, err := os.Stat(filepath.Join(dir, entry.Name())); err == nil {
				isDir = info.IsDir()
			}
		}
		if isDir {
			// Read schema files inside the subdirectory
			subEntries, err := os.ReadDir(filepath.Join(dir, entry.Name()))
			if err != nil {
				return nil, fmt.Errorf("read subdirectory %s: %w", entry.Name(), err)
			}
			for _, sub := range subEntries {
				if sub.IsDir() {
					continue
				}
				if !isSchemaFile(sub.Name()) {
					continue
				}
				// Use path.Join (forward slashes) for map keys so
				// GroupFilesByNamespace can parse them consistently.
				relPath := path.Join(entry.Name(), sub.Name())
				content, err := os.ReadFile(filepath.Join(dir, entry.Name(), sub.Name()))
				if err != nil {
					return nil, fmt.Errorf("read %s: %w", relPath, err)
				}
				rawFiles[relPath] = string(content)
			}
			continue
		}
		if !isSchemaFile(entry.Name()) {
			continue
		}
		content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", entry.Name(), err)
		}
		rawFiles[entry.Name()] = string(content)
	}

	return rawFiles, nil
}

func isSchemaFile(name string) bool {
	return strings.HasSuffix(name, ".sql") || name == "vschema.json"
}

// CallStopAPI calls the stop API and returns the typed result.
func CallStopAPI(endpoint, environment, applyID string) (*apitypes.StopResponse, error) {
	return callControlAPI[apitypes.StopResponse](endpoint, "/api/stop", environment, applyID, "")
}

// CallCancelAPI calls the cancel API and returns the typed result.
func CallCancelAPI(endpoint, environment, applyID string) (*apitypes.CancelResponse, error) {
	return callControlAPI[apitypes.CancelResponse](endpoint, "/api/cancel", environment, applyID, "")
}

// CallStartAPI calls the start API and returns the typed result.
func CallStartAPI(endpoint, environment, applyID string) (*apitypes.StartResponse, error) {
	return CallStartAPIWithOverride(endpoint, environment, applyID, "")
}

// CallStartAPIWithOverride is CallStartAPI that also gives an override reason to
// let the start through when a freeze refuses it.
func CallStartAPIWithOverride(endpoint, environment, applyID, override string) (*apitypes.StartResponse, error) {
	return callControlAPI[apitypes.StartResponse](endpoint, "/api/start", environment, applyID, override)
}

// CallReleaseAPI calls the release API and returns the typed result.
func CallReleaseAPI(endpoint, environment, applyID string) (*apitypes.ReleaseResponse, error) {
	return callControlAPI[apitypes.ReleaseResponse](endpoint, "/api/release", environment, applyID, "")
}

// CallRevertAPI calls the revert API and returns the typed result.
func CallRevertAPI(endpoint, environment, applyID string) (*apitypes.ControlResponse, error) {
	return callControlAPI[apitypes.ControlResponse](endpoint, "/api/revert", environment, applyID, "")
}

// CallSkipRevertAPI calls the skip-revert API and returns the typed result.
func CallSkipRevertAPI(endpoint, environment, applyID string) (*apitypes.ControlResponse, error) {
	return callControlAPI[apitypes.ControlResponse](endpoint, "/api/skip-revert", environment, applyID, "")
}

// ExitWithJSON outputs a JSON error response and exits with code 1.
// Returns nil so callers can use: return ExitWithJSON(...)
func ExitWithJSON(code, message string) error {
	return exitWithJSONError(map[string]any{"code": code, "message": message})
}

// ExitWithPlanRefusalJSON is ExitWithJSON for a failed plan request. A
// schema_refused answer also lists, under "problems", each statement the
// refusal names, with its file, line and what to change, and under
// "problems_omitted" how many more it names without listing them.
func ExitWithPlanRefusalJSON(code string, err error) error {
	detail := map[string]any{"code": code, "message": err.Error()}
	if apiErr, ok := errors.AsType[*APIError](err); ok && len(apiErr.Problems) > 0 {
		detail["problems"] = apiErr.Problems
		if apiErr.ProblemsOmitted > 0 {
			detail["problems_omitted"] = apiErr.ProblemsOmitted
		}
	}
	return exitWithJSONError(detail)
}

// exitWithJSONError writes {"error": detail} to stdout and exits with code 1.
func exitWithJSONError(detail map[string]any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(map[string]any{"error": detail})
	os.Exit(1)
	return nil // unreachable, but satisfies return type
}

// LockInfo represents lock information returned from the API.
type LockInfo struct {
	// ID identifies the lock row. It is zero from a server that does not
	// report it.
	ID           int64     `json:"id,omitempty"`
	Database     string    `json:"database"`
	DatabaseType string    `json:"database_type"`
	Owner        string    `json:"owner"`
	Repository   string    `json:"repository,omitempty"`
	PullRequest  int       `json:"pull_request,omitempty"`
	CreatedAt    time.Time `json:"created_at,omitzero"`
	UpdatedAt    time.Time `json:"updated_at,omitzero"`
}

// GenerateCLIOwner generates an owner identifier for CLI-based locks and the
// caller attribution on CLI-driven requests: "cli:<user>@<host>".
func GenerateCLIOwner() string {
	username := "unknown"
	if u, err := user.Current(); err == nil {
		username = u.Username
	}

	hostname := "unknown"
	if h, err := os.Hostname(); err == nil {
		hostname = h
	}

	return cliOwner(username, hostname)
}

// cliOwner renders a CLI owner in the canonical spelling the lock API stores.
// The lock API folds every caller-supplied owner before persisting or matching
// it, so the CLI must fold the same value: an operator whose hostname or
// username carries uppercase characters would otherwise compare unequal to
// their own stored lock, and the pre-apply lock check would report the
// database as locked by someone else.
//
// The same string is also the caller attribution on CLI-driven requests, which
// the server does not fold. The hostname half is free — hostnames are
// case-insensitive — and an authenticated server records the verified subject
// in place of the claimed username, so nothing of the identity is lost there.
// A server running without API auth records the claimed username lowercased:
// a cosmetic loss on a display-only field, in exchange for an ownership
// predicate that agrees with the one the lock is stored under.
//
// The fold belongs here rather than in caller.FormatCLI because the server
// renders verified subjects through that same formatter, and a verified
// identity must reach storage in the spelling its provider issued.
func cliOwner(username, hostname string) string {
	return storage.CanonicalKey(caller.FormatCLI(username, hostname))
}

// AcquireLock attempts to acquire a lock on a database.
// Returns the lock info on success, or an error with ErrLockHeld if already locked.
// created reports whether this acquire took the lock rather than finding it
// already held under owner; a server that does not report it reads as false.
func AcquireLock(endpoint, database, dbType, owner, repo string, pr int) (*LockInfo, bool, error) {
	reqBody := map[string]any{
		"database":      database,
		"database_type": dbType,
		"owner":         owner,
	}
	if repo != "" {
		reqBody["repository"] = repo
	}
	if pr != 0 {
		reqBody["pull_request"] = pr
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, false, fmt.Errorf("marshal request body: %w", err)
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint+"/api/locks/acquire", bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, false, FormatConnectionError(endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, &ResponseReadError{Method: http.MethodPost, Path: "/api/locks/acquire", Err: err}
	}

	// Check for lock conflict (HTTP 409)
	if resp.StatusCode == http.StatusConflict {
		var result struct {
			Error       string    `json:"error"`
			CurrentLock *LockInfo `json:"current_lock"`
		}
		if err := json.Unmarshal(respBody, &result); err == nil && result.CurrentLock != nil {
			return result.CurrentLock, false, ErrLockHeld
		}
		return nil, false, ErrLockHeld
	}

	// A server error does not say whether the lock was taken before it failed,
	// so it is reported like an answer the client could not read. A refusal
	// means nothing was taken.
	if resp.StatusCode >= http.StatusInternalServerError {
		failure := &ServerFailureError{Method: http.MethodPost, Path: "/api/locks/acquire", Err: parseAPIError(resp, respBody)}
		return nil, false, fmt.Errorf("acquire lock failed: %w", failure)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("acquire lock failed: %s", FormatAPIError(resp.StatusCode, respBody))
	}

	var result struct {
		Lock    *LockInfo `json:"lock"`
		Created bool      `json:"created"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, false, &UnreadableAnswerError{Method: http.MethodPost, Path: "/api/locks/acquire", Err: err}
	}
	if result.Lock == nil {
		// A success that names no lock says nothing about what the server
		// did, so it is no more readable than a body that does not decode.
		return nil, false, &UnreadableAnswerError{Method: http.MethodPost, Path: "/api/locks/acquire", Err: errors.New("the answer names no lock")}
	}

	return result.Lock, result.Created, nil
}

// ReleaseLock releases a lock. Returns ErrLockNotOwned if not the owner.
func ReleaseLock(endpoint, database, dbType, owner string) error {
	err := doSendBody(endpoint, http.MethodDelete, "/api/locks", map[string]any{
		"database":      database,
		"database_type": dbType,
		"owner":         owner,
	})
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			// A 403 can also be an authorization denial naming the groups
			// that would grant access, so only the ownership error code maps
			// to ErrLockNotOwned; other denials surface the server's message.
			if apiErr.Status == http.StatusForbidden && apiErr.ErrorCode == apitypes.ErrCodeLockNotOwned {
				return &lockRefusalError{sentinel: ErrLockNotOwned, response: apiErr}
			}
			if apiErr.Status == http.StatusNotFound {
				return ErrLockNotFound
			}
		}
	}
	return err
}

// ReleaseLockIfUnused releases the lock row id, the row a lock acquire
// reported, under owner, only while no apply that can still change runs under
// it. It returns ErrLockNotFound when no lock is held, ErrLockReplaced when a
// different lock now holds the database, ErrLockNotOwned when the row is held
// under another owner, and a *LockInUseError naming the apply that kept the
// lock. Every refusal leaves the lock held now as it is.
func ReleaseLockIfUnused(endpoint, database, dbType, owner string, id int64) error {
	err := doSendBody(endpoint, http.MethodDelete, "/api/locks", map[string]any{
		"database":      database,
		"database_type": dbType,
		"owner":         owner,
		"id":            id,
	})
	apiErr, ok := errors.AsType[*APIError](err)
	if !ok {
		return err
	}
	switch {
	case apiErr.Status == http.StatusForbidden && apiErr.ErrorCode == apitypes.ErrCodeLockNotOwned:
		return &lockRefusalError{sentinel: ErrLockNotOwned, response: apiErr}
	case apiErr.Status == http.StatusNotFound:
		return ErrLockNotFound
	case apiErr.Status == http.StatusConflict && apiErr.ErrorCode == apitypes.ErrCodeLockReplaced:
		return ErrLockReplaced
	case apiErr.Status == http.StatusConflict && apiErr.ErrorCode == apitypes.ErrCodeLockInUse:
		inUse := &LockInUseError{}
		if apiErr.LockHolder != nil {
			inUse.Holder = *apiErr.LockHolder
		}
		return inUse
	default:
		return err
	}
}

// LockInUseError is a release that kept the lock because an apply that can
// still change runs under it. Holder names that apply; it is empty when the
// server did not name it.
type LockInUseError struct {
	Holder apitypes.LockHolder
}

func (e *LockInUseError) Error() string {
	if e.Holder.ApplyID == "" {
		return "lock is in use by an apply"
	}
	return fmt.Sprintf("lock is in use by apply %s (%s)", e.Holder.ApplyID, e.Holder.State)
}

// ForceReleaseLock releases the lock row id regardless of owner (admin
// override), and only while that row still holds the lock. The caller showed
// or checked that lock before releasing it, so a lock released and taken
// again in between is left held and ErrLockReplaced is returned. An id below
// 1, from a server that does not report lock ids, releases whatever lock is
// held, as such a server does with every force release. So does a server that
// reports lock ids but refuses one on a forced release: it has no release
// pinned to a row, and releases whatever lock is held for every caller.
func ForceReleaseLock(endpoint, database, dbType string, id int64) error {
	body := map[string]any{
		"database":      database,
		"database_type": dbType,
		"force":         true,
	}
	if id >= 1 {
		body["id"] = id
	}
	err := doSendBody(endpoint, http.MethodDelete, "/api/locks", body)
	if id >= 1 && refusesPinnedForceRelease(err) {
		delete(body, "id")
		err = doSendBody(endpoint, http.MethodDelete, "/api/locks", body)
	}
	if IsNotFound(err) {
		return ErrLockNotFound
	}
	if apiErr, ok := errors.AsType[*APIError](err); ok && apiErr.Status == http.StatusConflict && apiErr.ErrorCode == apitypes.ErrCodeLockReplaced {
		return &lockRefusalError{sentinel: ErrLockReplaced, response: apiErr}
	}
	return err
}

// pinnedForceRefusal is the refusal a server that predates the pinned forced
// release answers a forced release naming a lock id with. It carries no error
// code, so its text is the only way to tell it from any other bad request.
const pinnedForceRefusal = "id cannot be combined with force"

// refusesPinnedForceRelease reports whether err is a server refusing a forced
// release because it names a lock id, which that server cannot pin a forced
// release to.
func refusesPinnedForceRelease(err error) bool {
	apiErr, ok := errors.AsType[*APIError](err)
	return ok && apiErr.Status == http.StatusBadRequest && apiErr.ErrorCode == "" && strings.HasPrefix(apiErr.Message, pinnedForceRefusal)
}

// GetLock retrieves lock information for a database.
// Returns nil if no lock exists.
func GetLock(endpoint, database, dbType string) (*LockInfo, error) {
	var result struct {
		Lock *LockInfo `json:"lock"`
	}
	err := doGetInto(endpoint, fmt.Sprintf("/api/locks/%s/%s", database, dbType), &result)
	if IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return result.Lock, nil
}

// ListLocks retrieves all active locks.
func ListLocks(endpoint string) ([]*LockInfo, error) {
	var result struct {
		Locks []*LockInfo `json:"locks"`
	}
	if err := doGetInto(endpoint, "/api/locks", &result); err != nil {
		return nil, err
	}
	return result.Locks, nil
}

// Lock error sentinels
var (
	ErrLockHeld     = fmt.Errorf("lock is already held by another owner")
	ErrLockNotOwned = fmt.Errorf("lock is not owned by you")
	ErrLockNotFound = fmt.Errorf("lock not found")
	ErrLockReplaced = fmt.Errorf("lock was released and taken again since")
)

// lockRefusalError is a lock sentinel error, such as ErrLockNotOwned, with
// the server's response kept reachable through Unwrap, so a --json failure
// still carries the server's error code. It matches its sentinel with
// errors.Is and prints the sentinel's text.
type lockRefusalError struct {
	sentinel error
	response *APIError
}

func (e *lockRefusalError) Error() string        { return e.sentinel.Error() }
func (e *lockRefusalError) Is(target error) bool { return target == e.sentinel }
func (e *lockRefusalError) Unwrap() error        { return e.response }

// StatusOptions controls the status list request.
type StatusOptions struct {
	Limit       int
	Environment string
	Deployment  string
	// State restricts the list to one apply state; empty means all states.
	State  string
	Failed bool
	// Last bounds the list to applies whose latest activity — on the apply or any
	// of its operations — falls within this window; zero means unbounded.
	Last time.Duration
	// Active restricts the list to applies that have not reached a terminal
	// state, so a caller asking whether a target is busy does not page through
	// settled history.
	Active bool
	// Finished restricts the list to applies in a terminal state, the
	// complement of Active. It is ignored when Active is set.
	Finished bool
	// After fetches the page that follows this apply ID, the last one an
	// earlier page listed. The other options must repeat that page's filters.
	After string
}

// GetStatus fetches recent schema changes.
func GetStatus(endpoint string, opts ...StatusOptions) (*apitypes.StatusResponse, error) {
	var result apitypes.StatusResponse
	requestPath := "/api/status"
	if len(opts) > 0 {
		values := url.Values{}
		if opts[0].Limit > 0 {
			values.Set("limit", strconv.Itoa(opts[0].Limit))
		}
		if opts[0].Environment != "" {
			values.Set("environment", opts[0].Environment)
		}
		if opts[0].Deployment != "" {
			values.Set("deployment", opts[0].Deployment)
		}
		if opts[0].State != "" {
			values.Set("state", opts[0].State)
		}
		if opts[0].Failed {
			values.Set("failed", "true")
		}
		if opts[0].Last > 0 {
			values.Set("last", opts[0].Last.String())
		}
		if opts[0].Active {
			values.Set("active", "true")
		} else if opts[0].Finished {
			values.Set("active", "false")
		}
		if opts[0].After != "" {
			values.Set("starting_after", opts[0].After)
		}
		if encoded := values.Encode(); encoded != "" {
			requestPath += "?" + encoded
		}
	}
	if err := doGetInto(endpoint, requestPath, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// PlansOptions filters the stored-plan listing.
type PlansOptions struct {
	Limit       int
	Database    string
	Environment string
	// Repository restricts the listing to plans generated for PRs in that
	// repository (owner/name).
	Repository string
	// PullRequest restricts the listing to plans generated for that PR
	// number; the server requires Repository alongside it.
	PullRequest int
	// Last bounds the listing to plans created within this window; zero means
	// unbounded.
	Last time.Duration
	// After requests the page that follows this plan ID, the last plan of the
	// previous page. The other options must repeat that page's filters.
	After string
}

// GetPlans retrieves recent stored plans as summaries, newest first.
func GetPlans(endpoint string, opts PlansOptions) (*apitypes.PlansResponse, error) {
	var result apitypes.PlansResponse
	values := url.Values{}
	if opts.Limit > 0 {
		values.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Database != "" {
		values.Set("database", opts.Database)
	}
	if opts.Environment != "" {
		values.Set("environment", opts.Environment)
	}
	if opts.Repository != "" {
		values.Set("repository", opts.Repository)
	}
	if opts.PullRequest > 0 {
		values.Set("pull_request", strconv.Itoa(opts.PullRequest))
	}
	if opts.Last > 0 {
		values.Set("last", opts.Last.String())
	}
	if opts.After != "" {
		values.Set("starting_after", opts.After)
	}
	requestPath := "/api/plans"
	if encoded := values.Encode(); encoded != "" {
		requestPath += "?" + encoded
	}
	if err := doGetInto(endpoint, requestPath, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// GetStoredPlan retrieves one stored plan with its full content.
func GetStoredPlan(endpoint, planID string) (*apitypes.StoredPlanResponse, error) {
	var result apitypes.StoredPlanResponse
	if err := doGetInto(endpoint, "/api/plans/"+url.PathEscape(planID), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

type LogEntry = apitypes.LogEntry

// LogScope narrows a log read to one target, one shard of a sharded apply, or
// one shard of one target (shard names repeat across targets). A narrowed read
// still includes the entries about the apply as a whole. The zero scope reads
// the whole apply.
type LogScope struct {
	Target string
	Shard  string
}

func (scope LogScope) setQuery(values url.Values) {
	if scope.Target != "" {
		values.Set("target", scope.Target)
	}
	if scope.Shard != "" {
		values.Set("shard", scope.Shard)
	}
}

// GetLogs retrieves apply logs for a database.
// If applyID is provided, it fetches logs for that specific apply.
// Otherwise, it fetches logs for the most recent apply in the environment.
// scope narrows the read to one target or shard. The response carries the
// newest limit entries plus whether older ones exist beyond the window.
func GetLogs(endpoint, database, environment, applyID string, scope LogScope, limit int) (*apitypes.LogsResponse, error) {
	return GetLogsCtx(context.Background(), endpoint, database, environment, applyID, scope, limit)
}

// GetLogsCtx is like GetLogs but accepts a context for timeout/cancellation control.
func GetLogsCtx(ctx context.Context, endpoint, database, environment, applyID string, scope LogScope, limit int) (*apitypes.LogsResponse, error) {
	if database == "" && applyID == "" {
		return nil, fmt.Errorf("database or apply_id is required")
	}

	values := url.Values{}
	if applyID != "" {
		values.Set("apply_id", applyID)
	} else if environment != "" {
		values.Set("environment", environment)
	}
	scope.setQuery(values)
	if limit > 0 {
		values.Set("limit", strconv.Itoa(limit))
	}
	var path string
	if database == "" && applyID != "" {
		path = "/api/logs"
	} else {
		path = "/api/logs/" + url.PathEscape(database)
	}
	if encoded := values.Encode(); encoded != "" {
		path += "?" + encoded
	}

	var result apitypes.LogsResponse
	if err := doGetIntoCtx(ctx, endpoint, path, &result); err != nil {
		return nil, err
	}
	if err := scope.requireEchoed(result.Target, result.Shard); err != nil {
		return nil, err
	}
	return &result, nil
}

// requireEchoed refuses a scoped read the server answered unscoped. A server
// that predates scoped reads ignores the target or shard and serves the whole
// apply's entries interleaved, which would read as the one target's or shard's
// history.
func (scope LogScope) requireEchoed(target, shard string) error {
	if err := requireEchoedScope("target", "--target", scope.Target, target); err != nil {
		return err
	}
	return requireEchoedScope("shard", "--shard", scope.Shard, shard)
}

func requireEchoedScope(kind, flag, requested, echoed string) error {
	if requested == "" || echoed == requested {
		return nil
	}
	if echoed == "" {
		return fmt.Errorf("the server does not support reading one %s's logs and returned the whole apply's. Upgrade the server, or omit %s", kind, flag)
	}
	return fmt.Errorf("the server answered a read of %s %q with %s %q's logs", kind, requested, kind, echoed)
}

// GetDeploymentLogs retrieves an apply's logs from one data-plane deployment,
// one source per remote read. scope keeps only the sources of one target or
// shard, and each source's entries for it.
func GetDeploymentLogs(endpoint, applyID, deployment string, scope LogScope, limit int) (*apitypes.DeploymentLogsResponse, error) {
	return GetDeploymentLogsCtx(context.Background(), endpoint, applyID, deployment, scope, limit)
}

// GetDeploymentLogsCtx is like GetDeploymentLogs but accepts a context for timeout/cancellation control.
func GetDeploymentLogsCtx(ctx context.Context, endpoint, applyID, deployment string, scope LogScope, limit int) (*apitypes.DeploymentLogsResponse, error) {
	values := url.Values{}
	values.Set("apply_id", applyID)
	values.Set("deployment", deployment)
	scope.setQuery(values)
	if limit > 0 {
		values.Set("limit", strconv.Itoa(limit))
	}
	var result apitypes.DeploymentLogsResponse
	if err := doGetIntoCtx(ctx, endpoint, "/api/logs?"+values.Encode(), &result); err != nil {
		return nil, err
	}
	if err := scope.requireEchoed(result.Target, result.Shard); err != nil {
		return nil, err
	}
	return &result, nil
}

// Setting represents a key-value setting.
type Setting struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ListSettings retrieves all settings.
func ListSettings(endpoint string) ([]*Setting, error) {
	var result struct {
		Settings []*Setting `json:"settings"`
	}
	if err := doGetInto(endpoint, "/api/settings", &result); err != nil {
		return nil, err
	}
	return result.Settings, nil
}

// GetSetting retrieves the value of a specific setting.
func GetSetting(endpoint, key string) (string, error) {
	var result struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	err := doGetInto(endpoint, "/api/settings/"+url.PathEscape(key), &result)
	if IsNotFound(err) {
		return "", nil // Setting not found, return empty
	}
	if err != nil {
		return "", err
	}
	return result.Value, nil
}

// SetSetting sets the value of a setting.
func SetSetting(endpoint, key, value string) error {
	return doSendBody(endpoint, http.MethodPost, "/api/settings", map[string]string{
		"key":   key,
		"value": value,
	})
}
