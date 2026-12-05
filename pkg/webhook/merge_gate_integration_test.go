//go:build integration

// Merge gate guardrail integration tests. When an apply reaches terminal
// success on a (environment, database type, database) target, every other open
// PR with stored check state against that target planned against a schema that
// no longer exists. These tests exercise the durable merge gate request lifecycle
// end to end against the real webhook harness: recording at the operator drive
// tail, the backstop sweep, the paged read of the target's stored check
// state, the sibling PR fan-out with attribution, the fail-closed flip when a re-plan fails, the in-flight apply guard,
// same-target request coalescing, and the recorded-request kick that drains
// without waiting for a poll tick.

package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const mergeGateTestLeaseOwner = "merge-gate-test-driver"

// clearMergeGateRequests empties the shared merge_gate_requests table.
// The table is shared by every test in the package, so a row another test
// left behind would otherwise be read as this test's.
func clearMergeGateRequests(t *testing.T) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	_, err = db.ExecContext(t.Context(), "DELETE FROM merge_gate_requests")
	require.NoError(t, err)
}

// clearMergeGateSweepFloor removes the stored sweep floor, so the next sweep
// behaves as the first one after the merge gate is deployed.
func clearMergeGateSweepFloor(t *testing.T, svc *api.Service) {
	t.Helper()
	err := svc.Storage().Settings().Delete(t.Context(), storage.MergeGateSweepFloorSettingKey)
	if !errors.Is(err, storage.ErrSettingNotFound) {
		require.NoError(t, err)
	}
}

// completedApplyAt stores a completed apply on dbName that finished at
// completedAt and has no merge gate request, as if no drive tail recorded one.
func completedApplyAt(t *testing.T, svc *api.Service, dbName, identifier string, completedAt time.Time) *storage.Apply {
	t.Helper()
	ctx := t.Context()
	lock := &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	}
	require.NoError(t, svc.Storage().Locks().Acquire(ctx, lock))
	lock, err := svc.Storage().Locks().Get(ctx, dbName, "mysql")
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	apply := &storage.Apply{
		ApplyIdentifier: identifier,
		LockID:          lock.ID,
		PlanID:          1,
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Caller:          "cli:sweeper@host",
		InstallationID:  12345,
		Engine:          "spirit",
		State:           state.Apply.Completed,
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID
	apply.CompletedAt = &completedAt
	require.NoError(t, svc.Storage().Applies().Update(ctx, apply))
	return apply
}

// recordRefreshRequest records a pending refresh request directly, standing in
// for the operator drive tail so the processor side can be exercised in
// isolation.
func recordRefreshRequest(t *testing.T, svc *api.Service, req *storage.MergeGateRequest) *storage.MergeGateRequest {
	t.Helper()
	recorded, err := svc.Storage().MergeGateRequests().Record(t.Context(), req)
	require.NoError(t, err)
	require.True(t, recorded)
	return req
}

// seedRefreshTargetCheck stores per-database plan check state for a PR against
// the given target, as an earlier plan would have recorded it.
func seedRefreshTargetCheck(t *testing.T, svc *api.Service, pr int, env, dbName, status, conclusion, changeSummary string) *storage.Check {
	t.Helper()
	check := &storage.Check{
		Repository:    "octocat/hello-world",
		PullRequest:   pr,
		HeadSHA:       "abc123",
		Environment:   env,
		DatabaseType:  "mysql",
		DatabaseName:  dbName,
		HasChanges:    true,
		Status:        status,
		Conclusion:    conclusion,
		ChangeSummary: changeSummary,
	}
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), check))
	return check
}

// TestE2EMergeGateRecordedOnApplyTerminalSuccess drives a real apply
// through the webhook command path to terminal success and verifies the
// operator drive tail durably records a merge gate request for the apply's
// target before the apply is considered done — the request other pods' sibling
// PR checks are refreshed from.
func TestE2EMergeGateRecordedOnApplyTerminalSuccess(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_drivetail"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)

	// The drive tail must invoke the registered recorded-notifier so a
	// co-located processor drains the request immediately instead of waiting
	// for its next poll tick. Installed after the handler so this probe is
	// the active registration.
	kicked := make(chan struct{}, 1)
	svc.OnMergeGateRecorded = func() {
		select {
		case kicked <- struct{}{}:
		default:
		}
	}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply started")

	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Apply")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for apply plan comment")
	}

	// The operator drives the apply to terminal success in the background.
	var apply *storage.Apply
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
		if !assert.NoError(collect, err) {
			return
		}
		for _, a := range applies {
			if a.Database == dbName && state.IsState(a.State, state.Apply.Completed) {
				apply = a
				return
			}
		}
		assert.Fail(collect, "no completed apply for the target database yet")
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)

	// The drive tail records the merge gate request as part of the terminal
	// transition, so it must be visible as soon as the apply is completed.
	var gateReq *storage.MergeGateRequest
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		req, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, req) {
			return
		}
		gateReq = req
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)

	assert.Equal(t, apply.ApplyIdentifier, gateReq.ApplyIdentifier)
	assert.Equal(t, "staging", gateReq.Environment)
	assert.Equal(t, "mysql", gateReq.DatabaseType)
	assert.Equal(t, dbName, gateReq.DatabaseName)
	assert.Equal(t, "octocat/hello-world", gateReq.Repository)
	assert.Equal(t, "1", gateReq.ChangeKey)
	assert.Equal(t, apply.Caller, gateReq.RequestedBy)
	assert.Equal(t, storage.MergeGatePending, gateReq.State)

	select {
	case <-kicked:
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the drive tail to invoke the merge gate recorded-notifier")
	}
}

// TestE2EMergeGateSweepBackfillsMissedApply verifies the outbox backstop: a
// completed apply with no refresh request (a pod crash between the terminal
// write and the drive-tail recording) is found by the processor's sweep and
// its request backfilled with full attribution, so the fan-out is never lost.
// The merge gate is already running when the apply completes, so the apply is
// past the sweep floor.
func TestE2EMergeGateSweepBackfillsMissedApply(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_sweep"
	// The sweep reads and writes storage only, so the lighter storage-backed
	// service is enough — no target database, tern client, or operator.
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})
	ctx := t.Context()
	clearMergeGateSweepFloor(t, svc)

	h := newE2EHandler(t, svc, gh.NewClient(nil))
	h.sweepMergeGateRequests(ctx)
	floor, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, floor, "the first sweep sets the floor")

	apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_mergegate_sweep_%d", time.Now().UnixNano()), time.Now())
	h.sweepMergeGateRequests(ctx)

	gateReq, err := svc.Storage().MergeGateRequests().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, gateReq, "the sweep must backfill a refresh request for a completed apply that has none")
	assert.Equal(t, apply.ApplyIdentifier, gateReq.ApplyIdentifier)
	assert.Equal(t, "staging", gateReq.Environment)
	assert.Equal(t, dbName, gateReq.DatabaseName)
	assert.Equal(t, "cli:sweeper@host", gateReq.RequestedBy)
	assert.Equal(t, storage.MergeGatePending, gateReq.State)

	// Recording is idempotent per apply: a second sweep pass over the same
	// window must not duplicate or reset the request.
	h.sweepMergeGateRequests(ctx)
	again, err := svc.Storage().MergeGateRequests().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, again)
	assert.Equal(t, gateReq.ID, again.ID)

	// The floor never moves once set, so a later pod cannot skip an apply an
	// earlier pod missed.
	still, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, still)
	assert.Equal(t, floor.Value, still.Value)
}

// TestE2EMergeGateFirstSweepSkipsAppliesBeforeTheFloor verifies the first
// boot after the merge gate is deployed. Applies that completed earlier, inside
// the sweep's lookback window, never had a drive tail to record a request, and
// every sibling PR planned since then already read the schema they left. The
// first sweep sets the floor and backfills none of them, so no request exists
// and no sibling PR is re-planned.
func TestE2EMergeGateFirstSweepSkipsAppliesBeforeTheFloor(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_first_sweep"
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})
	ctx := t.Context()
	clearMergeGateSweepFloor(t, svc)

	before := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_mergegate_before_floor_%d", time.Now().UnixNano()), time.Now().Add(-time.Hour))

	h := newE2EHandler(t, svc, gh.NewClient(nil))
	h.sweepMergeGateRequests(ctx)

	gateReq, err := svc.Storage().MergeGateRequests().GetByApplyID(ctx, before.ID)
	require.NoError(t, err)
	assert.Nil(t, gateReq, "an apply that completed before the merge gate first ran is never backfilled")
	floor, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, floor, "the first sweep sets the floor")
}

// TestE2EMergeGateSweepFloorIsTheServerStartTime verifies that the floor is
// the time this server started, not the time its first sweep stored it. A
// server whose settings write keeps failing for its first passes still
// completes applies meanwhile, and one whose drive tail missed its request must
// still be backfilled once the floor is stored.
func TestE2EMergeGateSweepFloorIsTheServerStartTime(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_floor_start"
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})
	ctx := t.Context()
	clearMergeGateSweepFloor(t, svc)

	h := newE2EHandler(t, svc, gh.NewClient(nil))
	h.mergeGateSweepFloorCandidate = time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	missed := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_mergegate_floor_start_%d", time.Now().UnixNano()), time.Now().Add(-5*time.Minute))

	h.sweepMergeGateRequests(ctx)

	floor, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, floor, "the sweep stores the floor")
	assert.Equal(t, h.mergeGateSweepFloorCandidate.Format(time.RFC3339), floor.Value)
	gateReq, err := svc.Storage().MergeGateRequests().GetByApplyID(ctx, missed.ID)
	require.NoError(t, err)
	require.NotNil(t, gateReq, "an apply that completed after the server started is backfilled even though the floor was stored later")
	assert.Equal(t, missed.ApplyIdentifier, gateReq.ApplyIdentifier)
}

// TestE2EMergeGateSweepFloorLowersToAnEarlierServerStart verifies servers
// whose startup writes failed. Server B started first, but its write failed,
// so server A, which started later, stored its own start time. An apply B
// completed before A started, whose drive tail lost its request, must still be
// backfilled: B's next sweep lowers the floor to its own start time. A server
// that started later than the stored floor never raises it.
func TestE2EMergeGateSweepFloorLowersToAnEarlierServerStart(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_floor_lower"
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})
	ctx := t.Context()
	clearMergeGateSweepFloor(t, svc)
	now := time.Now().UTC().Truncate(time.Second)

	serverA := newE2EHandler(t, svc, gh.NewClient(nil))
	serverA.mergeGateSweepFloorCandidate = now.Add(-5 * time.Minute)
	serverA.sweepMergeGateRequests(ctx)

	missed := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_mergegate_floor_lower_%d", time.Now().UnixNano()), now.Add(-7*time.Minute))
	serverB := newE2EHandler(t, svc, gh.NewClient(nil))
	serverB.mergeGateSweepFloorCandidate = now.Add(-10 * time.Minute)
	serverB.sweepMergeGateRequests(ctx)

	floor, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, floor)
	assert.Equal(t, serverB.mergeGateSweepFloorCandidate.Format(time.RFC3339), floor.Value, "the floor is the earliest server start")
	gateReq, err := svc.Storage().MergeGateRequests().GetByApplyID(ctx, missed.ID)
	require.NoError(t, err)
	require.NotNil(t, gateReq, "an apply the earlier server completed before the later server started is backfilled")
	assert.Equal(t, missed.ApplyIdentifier, gateReq.ApplyIdentifier)

	serverC := newE2EHandler(t, svc, gh.NewClient(nil))
	serverC.mergeGateSweepFloorCandidate = now.Add(-time.Minute)
	serverC.sweepMergeGateRequests(ctx)
	still, err := svc.Storage().Settings().Get(ctx, storage.MergeGateSweepFloorSettingKey)
	require.NoError(t, err)
	require.NotNil(t, still)
	assert.Equal(t, floor.Value, still.Value, "a server that started later never raises the floor")
}

// TestE2EMergeGateReplansSiblingPRAndSkipsOriginator verifies the fan-out:
// after an apply on another PR changes a target's live schema, a sibling PR
// with stored plan check state on that target is re-planned against the live
// schema at its current head, and the refreshed check's change summary carries
// the attribution (which apply, by whom) so a reviewer knows why an unchanged
// PR was re-planned. The originating PR's own check state is left to its apply
// lifecycle and never re-planned.
func TestE2EMergeGateReplansSiblingPRAndSkipsOriginator(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_fanout"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	// The sibling PR (#1) holds plan check state from before the schema
	// change. The originating PR (#2) has check state on the same target; the
	// fake GitHub serves no fixtures for it, so any attempt to re-plan it
	// would fail the drain loudly instead of passing silently.
	seedRefreshTargetCheck(t, svc, 1, "staging", dbName,
		checkStatusCompleted, checkConclusionActionRequired, "1 table created")
	originator := seedRefreshTargetCheck(t, svc, 2, "staging", dbName,
		checkStatusCompleted, checkConclusionActionRequired, "originator summary")

	h := newE2EHandler(t, svc, client)

	applyIdentifier := fmt.Sprintf("apply_mergegate_fanout_%d", time.Now().UnixNano())
	gateReq := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000001,
		ApplyIdentifier: applyIdentifier,
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       "2",
		RequestedBy:     "cli:tester@host",
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	// The sibling PR's stored check state was re-planned against the live
	// schema at its current head, with the attribution note appended.
	refreshed, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, refreshed)
	assert.Equal(t, "abc123", refreshed.HeadSHA)
	assert.True(t, refreshed.HasChanges)
	assert.Contains(t, refreshed.ChangeSummary, "re-planned: schema for "+dbName+" in staging changed")
	assert.Contains(t, refreshed.ChangeSummary, applyIdentifier)
	assert.Contains(t, refreshed.ChangeSummary, "by `tester` from the CLI")
	assert.NotContains(t, refreshed.ChangeSummary, "@host", "the requester's machine stays out of the Change column")
	assert.Empty(t, refreshed.BlockingReason)

	// The originating PR's stored check state is untouched.
	originatorAfter, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 2, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, originatorAfter)
	assert.Equal(t, originator.ChangeSummary, originatorAfter.ChangeSummary)
	assert.Equal(t, originator.Status, originatorAfter.Status)
	assert.Equal(t, originator.Conclusion, originatorAfter.Conclusion)
	assert.Empty(t, originatorAfter.BlockingReason)

	// The request itself is terminal-successful.
	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), gateReq.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// TestE2EMergeGateReplanFailureFailsCheckClosed verifies the fail-closed
// guarantee: when a sibling PR's re-plan fails (here: its schema files no
// longer parse), its stored check state is durably flipped to a blocking
// conclusion with a fixed sanitized message — a plan computed against a schema
// that no longer exists must not keep passing — and the request still
// completes because the block is a durable outcome, not a retry.
func TestE2EMergeGateReplanFailureFailsCheckClosed(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_failclosed"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (broken",
	}
	setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	seedRefreshTargetCheck(t, svc, 1, "staging", dbName,
		checkStatusCompleted, checkConclusionSuccess, "no changes")

	h := newE2EHandler(t, svc, client)

	applyIdentifier := fmt.Sprintf("apply_mergegate_failclosed_%d", time.Now().UnixNano())
	gateReq := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000002,
		ApplyIdentifier: applyIdentifier,
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	blocked, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, blocked)
	assert.Equal(t, checkStatusCompleted, blocked.Status)
	assert.Equal(t, checkConclusionActionRequired, blocked.Conclusion)
	assert.True(t, blocked.HasChanges)
	assert.Equal(t, schemaChangedReplanFailedBlock.blockingReason, blocked.BlockingReason)
	assert.Equal(t, schemaChangedReplanFailedBlock.message, blocked.ErrorMessage)
	assert.Contains(t, blocked.ChangeSummary, "re-plan failed — see server logs")
	assert.Contains(t, blocked.ChangeSummary, applyIdentifier)

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), gateReq.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// TestE2EMergeGateLeavesInFlightApplyCheckUntouched verifies that a started
// apply remains authoritative: a sibling PR whose stored check state is owned
// by an in-flight apply (status in_progress with an apply id) is never
// re-planned or flipped — the apply's own terminal update refreshes it — and
// the request completes without touching GitHub for that PR.
func TestE2EMergeGateLeavesInFlightApplyCheckUntouched(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_inflight"
	// The in-flight guard fires on stored check state alone, so the lighter
	// storage-backed service is enough — no target database or operator.
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})

	// No GitHub fixtures at all: the in-flight guard fires before any GitHub
	// call, so a fetch attempt for this PR fails the drain loudly.
	client := gh.NewClient(nil)
	server := httptest.NewServer(http.NewServeMux())
	t.Cleanup(server.Close)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	inFlight := seedRefreshTargetCheck(t, svc, 1, "staging", dbName,
		checkStatusInProgress, "", "apply in flight")
	inFlight.ApplyID = 424242
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), inFlight))

	h := newE2EHandler(t, svc, client)

	gateReq := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000003,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_inflight_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	untouched, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, untouched)
	assert.Equal(t, checkStatusInProgress, untouched.Status)
	assert.Equal(t, int64(424242), untouched.ApplyID)
	assert.Equal(t, "apply in flight", untouched.ChangeSummary)
	assert.Empty(t, untouched.BlockingReason)

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), gateReq.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// TestE2EMergeGateCoalescesPendingSiblingRequests verifies coalescing: two
// applies completing on the same target need only one fan-out, because a
// re-plan against the live schema covers every schema change recorded before
// it started. The drain drives the older request and completes the younger one
// without ever claiming it.
func TestE2EMergeGateCoalescesPendingSiblingRequests(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_coalesce"
	// Coalescing is pure request-lifecycle behavior in storage, so the lighter
	// storage-backed service is enough — no target database or operator.
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})

	client := gh.NewClient(nil)
	server := httptest.NewServer(http.NewServeMux())
	t.Cleanup(server.Close)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	h := newE2EHandler(t, svc, client)

	first := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000004,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_coalesce_a_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})
	second := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000005,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_coalesce_b_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	driven, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), first.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, driven)
	assert.Equal(t, storage.MergeGateCompleted, driven.State)
	assert.Equal(t, 1, driven.Attempts, "the older request runs the fan-out")

	coalesced, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), second.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, coalesced)
	assert.Equal(t, storage.MergeGateCompleted, coalesced.State)
	assert.Equal(t, 0, coalesced.Attempts, "the younger request is coalesced, never claimed")
}

// TestE2EMergeGateKickDrainsWithoutTick verifies the recorded-request kick:
// a request recorded while the processor sleeps between polls is drained as
// soon as the drive tail's notifier fires, so sibling PR checks re-plan
// without waiting out the poll interval. The poll interval is set far beyond
// the test deadline, so only the kick can explain the drain.
func TestE2EMergeGateKickDrainsWithoutTick(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_kick"
	// The request lifecycle is storage-only when no sibling checks exist, so
	// the lighter storage-backed service is enough — no target database or
	// operator.
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})

	client := gh.NewClient(nil)
	server := httptest.NewServer(http.NewServeMux())
	t.Cleanup(server.Close)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	h := newE2EHandler(t, svc, client)
	require.NotNil(t, svc.OnMergeGateRecorded,
		"the handler registers the drive-tail kick on the service at construction")

	// A sentinel recorded before start is drained by the driver's startup
	// pass; its completion means the driver is parked on the (hour-long)
	// ticker, so nothing but a kick can drain the next request.
	sentinel := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000006,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_kick_sentinel_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})

	h.mergeGatePollInterval = time.Hour
	h.StartMergeGateProcessor(t.Context())
	t.Cleanup(h.StopMergeGateProcessor)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), sentinel.ApplyID)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, got) {
			return
		}
		assert.Equal(collect, storage.MergeGateCompleted, got.State)
	}, webhookIntegrationPollDeadline, 100*time.Millisecond,
		"the startup pass drains the sentinel request")

	kicked := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000007,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_kick_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		RequestedBy:     "cli:tester@host",
	})
	// Wake the driver through the same registration the drive tail uses.
	svc.OnMergeGateRecorded()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), kicked.ApplyID)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, got) {
			return
		}
		assert.Equal(collect, storage.MergeGateCompleted, got.State)
	}, webhookIntegrationPollDeadline, 100*time.Millisecond,
		"the kick drains the request without a poll tick")
}

// TestE2EMergeGateKeepsSiblingFromDifferentChangePending verifies that
// coalescing never drops a re-plan. The older request comes from PR #2, so its
// fan-out skips PR #2. The younger request comes from PR #3, whose fan-out
// re-plans PR #2 against PR #3's schema change, so the older fan-out does not
// cover it. The younger request is not coalesced: the drain claims and drives
// it on its own.
func TestE2EMergeGateKeepsSiblingFromDifferentChangePending(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_two_changes"
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})

	client := gh.NewClient(nil)
	server := httptest.NewServer(http.NewServeMux())
	t.Cleanup(server.Close)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	h := newE2EHandler(t, svc, client)

	fromPR2 := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000006,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_two_changes_a_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       storage.ChangeKeyForPullRequest(2),
		RequestedBy:     "github:mona",
	})
	fromPR3 := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000007,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_two_changes_b_%d", time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       storage.ChangeKeyForPullRequest(3),
		RequestedBy:     "github:octocat",
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	for _, req := range []*storage.MergeGateRequest{fromPR2, fromPR3} {
		finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), req.ApplyID)
		require.NoError(t, err)
		require.NotNil(t, finished)
		assert.Equal(t, storage.MergeGateCompleted, finished.State, req.ApplyIdentifier)
		assert.Equal(t, 1, finished.Attempts, "%s runs its own fan-out", req.ApplyIdentifier)
	}
}

// TestE2EMergeGateListsEveryTargetCheckAcrossPages seeds one more stored
// check row than a page holds on one target and verifies the fan-out's read
// returns every row exactly once, in id order. A read that stopped after the
// first page would leave the last sibling PR's stale plan in place.
func TestE2EMergeGateListsEveryTargetCheckAcrossPages(t *testing.T) {
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{})
	h := newE2EHandler(t, svc, gh.NewClient(nil))
	dbName := fmt.Sprintf("paged_target_%d", time.Now().UnixNano())

	seeded := mergeGateCheckPageSize + 1
	for pr := 1; pr <= seeded; pr++ {
		seedRefreshTargetCheck(t, svc, pr, "staging", dbName, "completed", "success", "")
	}
	seedRefreshTargetCheck(t, svc, 1, "production", dbName, "completed", "success", "")

	checks, err := h.listTargetChecks(t.Context(), &storage.MergeGateRequest{
		ApplyIdentifier: "apply-paged-target",
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
	})
	require.NoError(t, err)
	require.Len(t, checks, seeded)
	seenPRs := make(map[int]bool, seeded)
	for i, check := range checks {
		assert.Equal(t, "staging", check.Environment)
		assert.Equal(t, dbName, check.DatabaseName)
		assert.False(t, seenPRs[check.PullRequest], "PR %d listed twice", check.PullRequest)
		seenPRs[check.PullRequest] = true
		if i > 0 {
			assert.Greater(t, check.ID, checks[i-1].ID)
		}
	}
	assert.Len(t, seenPRs, seeded)
}
