package commands

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

func TestFetchProgress_ServerReturns500_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, "internal server error")
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	pmsg, ok := msg.(progressMsg)
	require.True(t, ok, "expected progressMsg, got %T", msg)
	assert.Empty(t, pmsg.state, "fetchProgress should not set state on error")
	assert.True(t, pmsg.failed, "should be a fetch error")
	assert.True(t, pmsg.retryable, "5xx without error code should be retryable")
	assert.Contains(t, pmsg.errorMsg, "500")
}

func TestFetchProgress_ServerReturnsNoActiveChange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"state":"no_active_change","tables":[]}`)
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	pmsg, ok := msg.(progressMsg)
	require.True(t, ok, "expected progressMsg, got %T", msg)
	assert.Equal(t, state.NoActiveChange, pmsg.state)
	assert.False(t, pmsg.retryable, "successful response should not be marked retryable")
	assert.Empty(t, pmsg.errorMsg)
}

func TestWatchModel_FirstPollRetryableError_ShowsLoadingWithError(t *testing.T) {
	// First poll fails with a retryable error (engine unavailable).
	// TUI should stay in loading state with the error visible.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, `{"error":"progress failed: rpc timeout","error_code":"engine_unavailable"}`)
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	updated, retCmd := m.Update(msg)
	model := updated.(WatchModel)

	assert.False(t, model.initialized,
		"should not be initialized — we haven't gotten a real response yet")
	assert.Contains(t, model.errorMsg, "rpc timeout")

	view := model.View().Content
	assert.NotContains(t, view, "No active schema change")
	assert.Contains(t, view, "Loading",
		"should still show loading spinner")
	assert.Contains(t, view, "rpc timeout",
		"should show the error")

	assert.Nil(t, retCmd, "retryable error should return nil cmd (tick loop handles retry)")
}

// An operator watching interactively while the server stays unreachable sees
// the last known progress with the error for a bounded stretch, then the watch
// quits with the same give-up message the non-interactive watches return,
// rather than polling stale state forever.
func TestWatchModel_GivesUpAfterConsecutiveRetryableFailures(t *testing.T) {
	m := NewWatchModel("http://schemabot.test", "", "staging", false)
	m.applyID = scriptedApplyID
	updated, _ := m.Update(progressMsg{state: state.Apply.Running, tables: []templates.TableProgress{{TableName: "orders", Status: state.Apply.Running}}})
	model := updated.(WatchModel)
	failure := progressMsg{failed: true, retryable: true, errorMsg: "cannot connect to http://schemabot.test (is the server running?)"}

	for attempt := 1; attempt < maxConsecutiveProgressFailures; attempt++ {
		var cmd tea.Cmd
		updated, cmd = model.Update(failure)
		model = updated.(WatchModel)
		require.Nil(t, cmd, "attempt %d is below the limit and must keep polling", attempt)
		assert.Equal(t, failure.errorMsg, model.errorMsg)
	}

	updated, cmd := model.Update(failure)
	model = updated.(WatchModel)

	require.NotNil(t, cmd, "the attempt that reaches the limit ends the watch")
	assert.IsType(t, tea.QuitMsg{}, cmd())
	assert.Equal(t, maxConsecutiveProgressFailures, model.consecutiveErrors)
	assert.Equal(t, progressGiveUpMessage(scriptedApplyID, "staging", maxConsecutiveProgressFailures)+": "+failure.errorMsg, model.errorMsg)
	assert.Contains(t, model.errorMsg, "could not fetch progress for apply "+scriptedApplyID+" after 10 consecutive attempts; this watch does not affect the apply")
	assert.Equal(t, state.Apply.Running, model.state, "the last known state is kept on screen")
}

// The interactive watch follows the same rule as the log and JSON watches: a
// refused poll whose response names a delay is retried no sooner than that
// delay, a refusal without one uses the fetch-error backoff, and a successful
// poll returns to the base interval.
func TestWatchModel_HonorsRetryAfterHeader(t *testing.T) {
	retryAfter := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(proxyRateLimitPage))
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "", "staging", false)
	m.applyID = scriptedApplyID
	require.Equal(t, pollInterval, m.nextPollDelay())

	retryAfter = "45"
	updated, _ := m.Update(m.fetchProgress()())
	model := updated.(WatchModel)
	assert.Equal(t, 45*time.Second, model.nextPollDelay())

	updated, _ = model.Update(progressMsg{state: state.Apply.Running})
	model = updated.(WatchModel)
	assert.Equal(t, pollInterval, model.nextPollDelay())

	retryAfter = ""
	updated, _ = model.Update(model.fetchProgress()())
	model = updated.(WatchModel)
	assert.Equal(t, fetchErrorBackoff(1), model.nextPollDelay())
}

func TestWatchModel_CompletedViewShowsCompactSummary(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)
	m.applyID = "apply-abc123"
	m.state = state.Apply.Completed
	m.initialized = true
	m.tables = []templates.TableProgress{
		{TableName: "users", ChangeType: "CREATE"},
		{TableName: "orders", ChangeType: "CREATE"},
		{TableName: "products", ChangeType: "CREATE"},
		{TableName: "audit_events", ChangeType: "CREATE"},
		{TableName: "legacy_orders", ChangeType: "DROP"},
		{TableName: "VSchema: commerce", ChangeType: "vschema_update"},
	}

	view := m.View().Content
	assert.Contains(t, view, "✓ Apply complete!")
	assert.Contains(t, view, "Changes: 4 created, 1 dropped, 1 VSchema update. Apply ID: apply-abc123")
	assert.NotContains(t, view, "Resume:")
}

func TestWatchModel_FirstPollPermanentError_QuitsWithError(t *testing.T) {
	// First poll fails with a permanent error (not found).
	// TUI should show the error and quit.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `{"error":"apply not found: abc123","error_code":"not_found"}`)
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	updated, retCmd := m.Update(msg)
	model := updated.(WatchModel)

	assert.True(t, model.initialized, "permanent error should mark initialized for view rendering")
	assert.Contains(t, model.errorMsg, "no schema change found for apply")
	assert.NotNil(t, retCmd, "permanent error should return tea.Quit")
}

func TestWatchModel_MidFlightError_PreservesLastState(t *testing.T) {
	// Apply is running, then server crashes (returns 500).
	// TUI should preserve the running state and show the error, not quit.
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	// First: a successful poll with running state.
	successMsg := progressMsg{
		state: state.Apply.Running,
		tables: []templates.TableProgress{
			{TableName: "users", Status: state.Apply.Running, RowsCopied: 500, RowsTotal: 1000, PercentComplete: 50},
		},
	}
	updated, _ := m.Update(successMsg)
	m = updated.(WatchModel)
	assert.True(t, m.initialized)
	assert.Equal(t, state.Apply.Running, m.state)

	// Second: server crashes — API call fails (retryable flag distinguishes this
	// from a server response that happens to have an empty state).
	errorMsg := progressMsg{
		errorMsg:  "500: connection refused",
		failed:    true,
		retryable: true,
	}
	updated, cmd := m.Update(errorMsg)
	m = updated.(WatchModel)

	// State should be preserved from last successful poll.
	assert.Equal(t, state.Apply.Running, m.state,
		"mid-flight error should preserve last known state")
	assert.Contains(t, m.errorMsg, "500")
	assert.Len(t, m.tables, 1, "tables should be preserved from last successful poll")

	// TUI should not quit — keep polling.
	assert.Nil(t, cmd, "should return nil cmd to continue polling")
}

func TestWatchModel_NoActiveChange_WithoutError(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	msg := progressMsg{
		state: state.NoActiveChange,
	}

	updated, _ := m.Update(msg)
	model := updated.(WatchModel)

	view := model.View().Content
	assert.Contains(t, view, "No active schema change")
}

func TestWatchModel_StoppedWithErrorShowsReason(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)
	m.applyID = "apply-stopped-start-timeout"

	updated, _ := m.Update(progressMsg{
		state:    state.Apply.Stopped,
		errorMsg: "remote apply remote-123 remained stopped after start grace period 30s",
		tables: []templates.TableProgress{{
			TableName:       "users",
			Status:          state.Task.Stopped,
			PercentComplete: 40,
		}},
	})
	model := updated.(WatchModel)

	view := model.View().Content
	assert.Contains(t, view, "remote apply remote-123 remained stopped after start grace period 30s")
	assert.Contains(t, view, "Apply stopped")
	assert.Contains(t, view, "schemabot start")
}

func TestWatchModel_RecoveringShowsBlockedCutoverMessage(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)
	m.applyID = "apply-recovering-cutover"

	updated, _ := m.Update(progressMsg{
		state: state.Apply.Recovering,
		tables: []templates.TableProgress{{
			TableName:       "users",
			Status:          state.Task.Recovering,
			PercentComplete: 100,
		}},
	})
	model := updated.(WatchModel)

	view := model.View().Content
	assert.Contains(t, view, "Recovering state")
	assert.Contains(t, view, "Cutover will be available once recovery completes")
	assert.NotContains(t, view, "Press Enter to proceed with cutover")
}

// A checksumming table's verify progress reaches the live watch view: the
// fetch parse carries the checksum counters through to the shared renderer, so
// watching an apply shows the same verify percent and rows-verified line as
// the status view.
func TestWatchModel_ChecksummingShowsVerifyProgress(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)
	m.applyID = "apply-checksumming"

	updated, _ := m.Update(parseProgressResult(&apitypes.ProgressResponse{
		State: state.Apply.Checksumming,
		Tables: []*apitypes.TableProgressResponse{{
			TableName:           "sessions",
			DDL:                 "ALTER TABLE `sessions` ADD INDEX `idx_app` (`app_id`)",
			ChangeType:          "ALTER",
			Status:              state.Task.Checksumming,
			RowsCopied:          832771089,
			RowsTotal:           832771089,
			PercentComplete:     100,
			ChecksumRowsChecked: 73075845,
			ChecksumRowsTotal:   832771089,
			Throttled:           true,
			ThrottleReason:      "replication lag",
		}},
	}))
	model := updated.(WatchModel)

	view := model.View().Content
	assert.Contains(t, view, "Checksumming to verify data (8.78%)")
	assert.Contains(t, view, "Rows verified: 73,075,845 / 832,771,089")
	assert.Contains(t, view, "(throttled)")
}

func TestWatchModel_RecoveringShowsCopyingRows(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)
	m.applyID = "apply-recovering-cutover"

	updated, _ := m.Update(progressMsg{
		state: state.Apply.Recovering,
		tables: []templates.TableProgress{{
			TableName:       "users",
			Status:          state.Task.Recovering,
			RowsCopied:      420,
			RowsTotal:       1000,
			PercentComplete: 42,
		}},
	})
	model := updated.(WatchModel)

	view := model.View().Content
	assert.Contains(t, view, "Row copy in progress (42.00%)")
	assert.Contains(t, view, "Rows: 420 / 1,000")
	assert.Contains(t, view, "Row copy is in progress (42.00%)")
	assert.Contains(t, view, "progress returns to the normal row-copy view")
	assert.Contains(t, view, "SchemaBot is recovering after restart")
	assert.NotContains(t, view, "Cutover will be available once recovery completes")
	assert.NotContains(t, view, "Press Enter to proceed with cutover")
}

func TestWatchModel_EstimateExceededUsesActivityLabel(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)
	m.initialized = true
	m.state = state.Apply.Running
	m.activityLabelFrame = 2
	m.tables = []templates.TableProgress{{
		TableName:       "users",
		Status:          state.Task.Running,
		RowsCopied:      145000,
		RowsTotal:       100000,
		PercentComplete: 145,
	}}

	view := stripAnsi(m.View().Content)

	assert.Contains(t, view, ui.ProgressBarActivity()+" Finalizing copy ⠹")
	assert.Contains(t, view, "Rows copied: 145,000 so far")
	assert.Contains(t, view, "More rows than initially estimated, copying is still active and will continue")
	assert.NotContains(t, view, "145%")
}

func TestWatchModel_MultiDeploymentView(t *testing.T) {
	setColors(t, true)
	progress := multiDeploymentTUITestProgress()
	msg := parseProgressResult(&progress)

	m := NewWatchModel("http://localhost:8080", msg.database, msg.environment, false)
	m.applyID = msg.applyID
	m.state = msg.state
	m.tables = msg.tables
	m.operations = msg.operations
	m.errorMsg = msg.errorMsg
	m.initialized = true
	m.activityLabelFrame = 2

	view := m.View().Content

	assert.Contains(t, view, "1 completed · 1 halted · 1 failed")
	assert.Contains(t, view, "❌ First failure: eu-west — duplicate key name 'idx_orders_source'")
	assert.NotContains(t, view, "Apply ID:", "the rollout names its apply where the command that needs it does")
	assert.Contains(t, view, "✗ Apply failed"+templates.ANSIReset()+": 1 completed · 1 halted · 1 failed (3 deployments)")
	assertContainsInOrder(t, view,
		"✅ us-east — completed (orders-us-east)",
		"External operation ID: remote-op-us-east-test",
		"External apply ID: remote-apply-us-east-test",
		"❌ eu-west — failed (orders-eu-west)",
		"⏸️ ap-south — halted — eu-west failed (orders-ap-south)",
	)
	assert.Contains(t, view, "duplicate key name 'idx_orders_source'")
	assert.Contains(t, view, "orders")
	assert.Contains(t, view, "✓ Complete")
	assert.Contains(t, view, "Failed")
}

// Under on_failure continue a failed deployment with a still-running sibling
// holds the rollout running_degraded: the multi-deployment TUI header shows
// "running (degraded)" with a spinner, the running-sibling count, and the first
// failure, rather than a premature terminal "failed" header.
func TestWatchModel_MultiDeploymentViewRunningDegraded(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "orders", "production", false)
	m.applyID = "apply-degraded"
	m.state = state.Apply.RunningDegraded
	m.initialized = true
	m.operations = []templates.ProgressOperation{
		{Deployment: "eu", Target: "orders-eu", State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue, ErrorMessage: "duplicate column"},
		{Deployment: "us", Target: "orders-us", State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
	}

	view := m.View().Content

	assert.Contains(t, view, "Running (degraded)... 1 running · 1 failed (2 deployments)")
	assert.Contains(t, view, "1 running · 1 failed")
	assert.Contains(t, view, "❌ First failure: eu — duplicate column")
	assert.Contains(t, view, "🔄 us — running table copy")
}

// The watch view offers the cutover command only for an apply that defers
// cutover, read from the apply's own options on each progress poll; otherwise
// it says SchemaBot cuts the ready member over itself, as the PR comment does.
func TestWatchModel_MultiDeploymentCutoverFollowsDeferCutover(t *testing.T) {
	render := func(options map[string]string) string {
		progress := apitypes.ProgressResponse{
			State:       state.Apply.Running,
			ApplyID:     "apply-cutover-test",
			Database:    "orders",
			Environment: "production",
			Options:     options,
			Operations: []*apitypes.ProgressOperationResponse{
				{Deployment: "us-east", Target: "orders-us-east", State: state.ApplyOperation.WaitingForCutover, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
				{Deployment: "eu-west", Target: "orders-eu-west", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
			},
		}
		updated, _ := NewWatchModel("http://localhost:8080", "", "", false).Update(parseProgressResult(&progress))
		return updated.(WatchModel).View().Content
	}

	automatic := render(nil)
	assert.Contains(t, automatic, "SchemaBot will run the cutover for us-east next — no action needed.")
	assert.NotContains(t, automatic, "schemabot cutover")

	deferred := render(map[string]string{"defer_cutover": "true"})
	assert.Contains(t, deferred, "To run the cutover for us-east:")
	assert.Contains(t, deferred, "schemabot cutover apply-cutover-test -e production")
}

// A failed or stopped multi-target rollout ends the watch view on the one
// command that recovers it, as the progress output does, with the recovery
// guidance said once rather than repeated in a banner beneath the command.
// The retry's label carries the fact that decides whether to retry: a new
// apply plans again from the live schema and runs only what is not applied yet.
func TestWatchModel_MultiTargetRolloutEndsOnItsRecoveryCommand(t *testing.T) {
	setColors(t, true)
	render := func(applyState, failedOpState string) string {
		m := NewWatchModel("http://localhost:8080", "orders", "production", false)
		m.applyID = "apply-rollout-end"
		m.state = applyState
		m.initialized = true
		m.operations = []templates.ProgressOperation{
			{Deployment: "prod", Target: "payments-001", State: state.ApplyOperation.Completed, StartedAt: "2026-09-30T12:00:00Z", CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt},
			{Deployment: "prod", Target: "payments-002", State: failedOpState, StartedAt: "2026-09-30T12:00:00Z", CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt, ErrorMessage: "duplicate column"},
		}
		m.tables = []templates.TableProgress{
			{Deployment: "prod", Target: "payments-001", TableName: "orders", ChangeType: "alter", Status: state.Task.Completed},
			{Deployment: "prod", Target: "payments-002", TableName: "orders", ChangeType: "alter", Status: state.Task.Stopped},
		}
		return m.View().Content
	}

	failed := render(state.Apply.Failed, state.ApplyOperation.Failed)
	assert.True(t, strings.HasSuffix(failed, "schemabot apply -s <schema_dir> -e production"+templates.ANSIReset()+"\n\n"),
		"the retry command closes the view:\n%s", failed)
	assert.Contains(t, failed, "To retry once the failure above is resolved — a new apply plans again from the live schema and runs only what is not applied yet:\n")
	assert.Equal(t, 1, strings.Count(failed, "plans again from the live schema and runs only what is not applied yet"), "the retry guidance is said once:\n%s", failed)

	stopped := render(state.Apply.Stopped, state.ApplyOperation.Stopped)
	assert.True(t, strings.HasSuffix(stopped, "schemabot start apply-rollout-end -e production"+templates.ANSIReset()+"\n\n"),
		"the resume command closes the view:\n%s", stopped)
	assert.Contains(t, stopped, "⏹️ Apply stopped"+templates.ANSIReset()+": 1 completed · 1 stopped (2 targets)\nTo resume from where it stopped:\n",
		"the outcome states how the targets ended above the command:\n%s", stopped)
	assert.Equal(t, 1, strings.Count(stopped, "Apply stopped"), "the outcome is said once:\n%s", stopped)
}

// A start moves a stopped rollout to resuming before its targets report
// leaving stopped. Through that window the watcher keeps following the start
// the operator sent: a spinner on the resuming state, each table resuming
// without its pre-stop percent, and the detach key, never the stopped outcome
// and the start command that would ask for the start again.
func TestWatchModel_MultiTargetRolloutResumingAwaitsItsTargets(t *testing.T) {
	setColors(t, true)
	m := NewWatchModel("http://localhost:8080", "orders", "staging", true)
	m.applyID = "apply-rollout-resuming"
	m.state = state.Apply.Resuming
	m.initialized = true
	m.operations = []templates.ProgressOperation{
		{Deployment: "staging", Target: "payments-001", State: state.ApplyOperation.Stopped, StartedAt: "2026-09-30T12:00:00Z", CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt},
		{Deployment: "staging", Target: "payments-002", State: state.ApplyOperation.Stopped, StartedAt: "2026-09-30T12:00:00Z", CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt},
	}
	m.tables = []templates.TableProgress{
		{Deployment: "staging", Target: "payments-001", TableName: "orders", ChangeType: "alter", Status: state.Task.Stopped, PercentComplete: 57, RowsCopied: 57, RowsTotal: 100},
		{Deployment: "staging", Target: "payments-002", TableName: "orders", ChangeType: "alter", Status: state.Task.Stopped, PercentComplete: 40, RowsCopied: 40, RowsTotal: 100},
	}

	view := m.View().Content
	assert.True(t, strings.HasPrefix(view, m.spinner.View()+"Resuming on all 2 targets...\n"), "the state line spins while the start lands:\n%s", view)
	assert.Contains(t, view, "~ orders: "+templates.ANSICyan()+"🔄 Resuming..."+templates.ANSIReset()+"\n")
	assert.Contains(t, view, "ESC to detach")
	assert.NotContains(t, view, "Apply stopped")
	assert.NotContains(t, view, "schemabot start")
	assert.NotContains(t, view, "57", "the pre-stop percent is not shown while the copy's continuation is unknown")
	assert.False(t, m.watchHasEnded(), "the watch keeps following a resuming apply")
}

func TestWatchModel_SingleDeploymentOutputDoesNotUseMultiView(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "orders", "production", false)
	m.applyID = "apply-single-test"
	m.state = state.Apply.Running
	m.initialized = true
	m.tables = []templates.TableProgress{{
		TableName:       "orders",
		Status:          state.Task.Running,
		RowsCopied:      420,
		RowsTotal:       1000,
		PercentComplete: 42,
	}}

	withoutOperations := m.View().Content
	m.operations = []templates.ProgressOperation{{Deployment: "us-east", Target: "orders-us-east", State: state.ApplyOperation.Running}}
	withSingleOperation := m.View().Content

	assert.Equal(t, withoutOperations, withSingleOperation)
	assert.NotContains(t, withSingleOperation, "1 running")
	assert.NotContains(t, withSingleOperation, "us-east — running table copy")
}

// A sharded apply watches as one change, as its PR comments render it: the
// shards counted by status, each table once under its keyspace with its
// shards listed beneath it, and no section for a shard or the finalizer.
func TestWatchModel_ShardedApplyDoesNotUseMultiView(t *testing.T) {
	progress := apitypes.ProgressResponse{
		State:       state.Apply.Running,
		ApplyID:     "apply-sharded",
		Database:    "shop",
		Environment: "staging",
		Sharded:     true,
		Operations: []*apitypes.ProgressOperationResponse{
			{Deployment: "data-plane", OperationKey: "shop_001/-80/orders", OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Running},
			{Deployment: "data-plane", OperationKey: "shop_001/80-/orders", OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Running},
			{Deployment: "data-plane", OperationKey: "shop_001/group_finalizer", OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.Pending},
		},
		Tables: []*apitypes.TableProgressResponse{{
			Deployment: "data-plane", Keyspace: "shop_001", TableName: "orders", ChangeType: "alter",
			DDL: "ALTER TABLE `orders` ADD COLUMN `note` text", Status: state.Task.Running, RowsCopied: 840, RowsTotal: 2000, PercentComplete: 42,
			Shards: []*apitypes.ShardProgressResponse{
				{Shard: "-80", Status: state.Task.Running, RowsCopied: 420, RowsTotal: 1000, PercentComplete: 42},
				{Shard: "80-", Status: state.Task.Running, RowsCopied: 420, RowsTotal: 1000, PercentComplete: 42},
			},
		}},
	}
	m := NewWatchModel("http://localhost:8080", "shop", "staging", false)
	m.initialized = true
	updated, _ := m.Update(parseProgressResult(&progress))

	view := updated.(WatchModel).View().Content

	assert.Equal(t, 1, strings.Count(view, "orders:"), "the table renders once:\n%s", view)
	assert.Contains(t, view, "Shards:  2 running table copy")
	assert.Contains(t, view, "Shards: 2 (2 copying)")
	assert.NotContains(t, view, "group_finalizer")
	assert.NotContains(t, view, "Deployments:")
}

func multiDeploymentTUITestProgress() apitypes.ProgressResponse {
	return apitypes.ProgressResponse{
		State:       state.Apply.Failed,
		ApplyID:     "apply-multi-test",
		Database:    "orders",
		Environment: "production",
		Operations: []*apitypes.ProgressOperationResponse{
			{Deployment: "us-east", ExternalID: "remote-apply-us-east-test", ExternalOperationID: "remote-op-us-east-test", Target: "orders-us-east", State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
			{Deployment: "eu-west", Target: "orders-eu-west", State: state.ApplyOperation.Failed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt, ErrorMessage: "duplicate key name 'idx_orders_source'"},
			{Deployment: "ap-south", Target: "orders-ap-south", State: state.ApplyOperation.Pending, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		},
		Tables: []*apitypes.TableProgressResponse{
			{Deployment: "us-east", Target: "orders-us-east", TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD COLUMN `source` varchar(32) DEFAULT NULL", Status: state.Task.Completed, RowsCopied: 80000, RowsTotal: 80000, PercentComplete: 100},
			{Deployment: "eu-west", Target: "orders-eu-west", TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_orders_source` (`source`)", Status: state.Task.Failed},
			{Deployment: "ap-south", Target: "orders-ap-south", TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD COLUMN `source` varchar(32) DEFAULT NULL", Status: state.Task.Pending},
		},
	}
}

func assertContainsInOrder(t *testing.T, text string, values ...string) {
	t.Helper()
	start := 0
	for _, value := range values {
		idx := strings.Index(text[start:], value)
		require.NotEqual(t, -1, idx, "expected %q after offset %d", value, start)
		start += idx + len(value)
	}
}

func TestWatchModel_SpinnerTickAdvancesActivityLabel(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)

	updated, cmd := m.Update(m.spinner.Tick())
	m = updated.(WatchModel)

	assert.Equal(t, 1, m.activityLabelFrame)
	assert.NotNil(t, cmd)
}

func TestWatchModel_ConnectionError_CanEscape(t *testing.T) {
	// User should be able to ESC out of the loading+error state.
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	// Simulate transient fetch error (API call failed).
	updated, _ := m.Update(progressMsg{errorMsg: "connection refused", failed: true, retryable: true})
	m = updated.(WatchModel)
	assert.False(t, m.initialized)

	// ESC should quit.
	updated, cmd := m.Update(keyEsc)
	m = updated.(WatchModel)
	assert.True(t, m.detached)
	assert.NotNil(t, cmd, "ESC should return tea.Quit")
}

func TestWatchModel_ServerErrorWithState_TreatedAsRealResponse(t *testing.T) {
	// Server returns a real response with state=failed and an error message.
	// This is NOT a fetch error — it's a valid API response indicating the
	// apply failed. The TUI should update state normally (and quit on terminal state).
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	msg := progressMsg{
		state:    state.Apply.Failed,
		errorMsg: "engine error: checksum mismatch",
	}
	updated, cmd := m.Update(msg)
	model := updated.(WatchModel)

	assert.True(t, model.initialized, "should be initialized from real response")
	assert.Equal(t, state.Apply.Failed, model.state)
	assert.Contains(t, model.errorMsg, "checksum mismatch")
	assert.NotNil(t, cmd, "terminal state should return tea.Quit")
}

func TestFetchProgress_ServerReturns404_PermanentError(t *testing.T) {
	// 404 without error_code — falls back to status code classification.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `{"error":"apply not found"}`)
	}))
	t.Cleanup(srv.Close)

	m := NewWatchModel(srv.URL, "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	pmsg, ok := msg.(progressMsg)
	require.True(t, ok, "expected progressMsg, got %T", msg)
	assert.False(t, pmsg.retryable, "4xx should not be retryable")
	assert.Contains(t, pmsg.errorMsg, "apply not found")
}

func TestFetchProgress_ErrorCodeClassification(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		retryable bool
	}{
		{
			name:      "engine_unavailable is retryable",
			status:    http.StatusInternalServerError,
			body:      `{"error":"progress failed: rpc timeout","error_code":"engine_unavailable"}`,
			retryable: true,
		},
		{
			name:      "storage_error is retryable",
			status:    http.StatusInternalServerError,
			body:      `{"error":"failed to get apply: connection lost","error_code":"storage_error"}`,
			retryable: true,
		},
		{
			name:      "not_found is permanent",
			status:    http.StatusNotFound,
			body:      `{"error":"apply not found: abc123","error_code":"not_found"}`,
			retryable: false,
		},
		{
			name:      "deployment_not_found is permanent",
			status:    http.StatusNotFound,
			body:      `{"error":"no deployment configured","error_code":"deployment_not_found"}`,
			retryable: false,
		},
		{
			name:      "invalid_request is permanent",
			status:    http.StatusBadRequest,
			body:      `{"error":"apply_id is required","error_code":"invalid_request"}`,
			retryable: false,
		},
		{
			name:      "server error without error_code is retryable",
			status:    http.StatusInternalServerError,
			body:      `{"error":"internal server error"}`,
			retryable: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = fmt.Fprint(w, tt.body)
			}))
			t.Cleanup(srv.Close)

			m := NewWatchModel(srv.URL, "testdb", "staging", false)
			cmd := m.fetchProgress()
			msg := cmd()

			pmsg, ok := msg.(progressMsg)
			require.True(t, ok, "expected progressMsg, got %T", msg)
			assert.Equal(t, tt.retryable, pmsg.retryable)
		})
	}
}

func TestWatchModel_PermanentError_QuitsImmediately(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	msg := progressMsg{
		errorMsg: "apply not found",
		failed:   true,
	}
	updated, cmd := m.Update(msg)
	model := updated.(WatchModel)

	assert.True(t, model.initialized, "permanent error should mark as initialized so view renders")
	assert.Contains(t, model.errorMsg, "apply not found")
	assert.NotNil(t, cmd, "permanent error should return tea.Quit")

	view := model.View().Content
	assert.Contains(t, view, "apply not found")
	assert.NotContains(t, view, "Loading")
}

func TestWatchModel_ConsecutiveErrors_IncrementCounter(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)

	// Three consecutive transient errors.
	for i := 1; i <= 3; i++ {
		updated, cmd := m.Update(progressMsg{
			errorMsg:  "connection refused",
			failed:    true,
			retryable: true,
		})
		m = updated.(WatchModel)
		assert.Equal(t, i, m.consecutiveErrors)
		assert.Nil(t, cmd)
	}

	// Successful poll resets the counter.
	updated, _ := m.Update(progressMsg{state: state.Apply.Running})
	m = updated.(WatchModel)
	assert.Equal(t, 0, m.consecutiveErrors)
	assert.Empty(t, m.errorMsg, "error should be cleared on success")
}

func TestWatchModel_EnterTriggersDeferredDeploy(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{name: "carriage return", key: keyEnter},
		{name: "line feed", key: keyCtrlJ},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			originalCallStartAPI := callStartAPI
			t.Cleanup(func() { callStartAPI = originalCallStartAPI })

			var gotEndpoint string
			var gotEnvironment string
			var gotApplyID string
			callStartAPI = func(endpoint, environment, applyID string) (*apitypes.StartResponse, error) {
				gotEndpoint = endpoint
				gotEnvironment = environment
				gotApplyID = applyID
				return &apitypes.StartResponse{Accepted: true, StartedCount: 1}, nil
			}

			m := NewWatchModel("https://schemabot.example", "inventory2", "staging", true)
			m.applyID = "apply-abc123"
			m.state = state.Apply.WaitingForDeploy
			m.initialized = true

			updated, cmd := m.Update(tt.key)
			model := updated.(WatchModel)
			require.NotNil(t, cmd)
			assert.True(t, model.deployTriggered)

			msg := cmd()
			result, ok := msg.(deployResultMsg)
			require.True(t, ok, "expected deployResultMsg, got %T", msg)
			require.NoError(t, result.err)
			assert.True(t, result.success)

			assert.Equal(t, "https://schemabot.example", gotEndpoint)
			assert.Equal(t, "apply-abc123", gotApplyID)
			assert.Equal(t, "staging", gotEnvironment)
		})
	}
}

func TestWatchModel_EnterTriggersCutover(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{name: "carriage return", key: keyEnter},
		{name: "line feed", key: keyCtrlJ},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewWatchModel("https://schemabot.example", "inventory2", "staging", true)
			m.applyID = "apply-abc123"
			m.state = state.Apply.WaitingForCutover
			m.initialized = true

			updated, cmd := m.Update(tt.key)
			model := updated.(WatchModel)
			require.NotNil(t, cmd)
			assert.True(t, model.cutoverTriggered)
		})
	}
}

func TestWatchModel_EnterTriggersSkipRevert(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{name: "carriage return", key: keyEnter},
		{name: "line feed", key: keyCtrlJ},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewWatchModel("https://schemabot.example", "inventory2", "staging", true)
			m.applyID = "apply-abc123"
			m.state = state.Apply.RevertWindow
			m.initialized = true

			updated, cmd := m.Update(tt.key)
			model := updated.(WatchModel)
			require.NotNil(t, cmd)
			assert.True(t, model.skipRevertTriggered)
			assert.False(t, model.skipRevertAt.IsZero())
		})
	}
}

// hostileRefusalText is a server message carrying the control runes a terminal
// acts on: a hyperlink, a clear screen, a carriage return, a line break, a C1
// CSI and a right-to-left override.
const hostileRefusalText = "refused\x1b]8;;evil\x07 by\r the\nserver\u009b\u202e today\x1b[2J"

// hostileRefusalRunes are the runes of hostileRefusalText a terminal would act on.
var hostileRefusalRunes = []string{"\x1b", "\x07", "\r", "\u009b", "\u202e"}

// A start, cutover, stop or skip-revert the server refuses shows the server's
// message in the watch as plain text on one line, so the message cannot
// redraw, clear or break the watch's frame.
func TestWatchModel_RefusedControlShowsServerMessageAsPlainLine(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ControlResponse{ErrorMessage: hostileRefusalText}))
	}))
	t.Cleanup(server.Close)

	originalStart, originalCutover := callStartAPI, callCutoverAPI
	t.Cleanup(func() { callStartAPI, callCutoverAPI = originalStart, originalCutover })
	callStartAPI, callCutoverAPI = client.CallStartAPI, client.CallCutoverAPI

	tests := []struct {
		name    string
		trigger func(WatchModel) tea.Cmd
	}{
		{name: "start", trigger: WatchModel.triggerDeploy},
		{name: "cutover", trigger: func(m WatchModel) tea.Cmd { return m.triggerCutover(0) }},
		{name: "stop", trigger: WatchModel.triggerStop},
		{name: "skip-revert", trigger: WatchModel.triggerSkipRevert},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A stopped apply's view prints the error it holds.
			m := NewWatchModel(server.URL, "inventory2", "staging", true)
			m.applyID = "apply-abc123"
			m.state = state.Apply.Stopped
			m.initialized = true

			updated, _ := m.Update(tt.trigger(m)())
			view := updated.(WatchModel).View().Content

			// The view colors its own lines, so ESC is checked only where it
			// would start the server's hyperlink or clear.
			for _, r := range []string{"\x1b]", "\x1b[2J", "\x07", "\r", "\u009b", "\u202e"} {
				assert.NotContains(t, view, r)
			}
			assert.Contains(t, stripAnsi(view), "\nError: refused]8;;evil by the server today[2J\n")
		})
	}
}

// The watch view's running timers read the way every other SchemaBot
// duration reads, so two minutes is "2m" in the status line and in the
// finalizing line, never "2m0s" or "120s".
func TestWatchModel_TimersReadAsHumanDurations(t *testing.T) {
	t.Run("status line", func(t *testing.T) {
		m := waitingWatchModel(state.Apply.PreparingBranch)
		m.startedAt = time.Now().Add(-2*time.Minute - 200*time.Millisecond)

		assert.Contains(t, m.View().Content, "Preparing branch... (2m)\n")
	})
	t.Run("status line hides the first seconds", func(t *testing.T) {
		m := waitingWatchModel(state.Apply.PreparingBranch)
		m.startedAt = time.Now().Add(-time.Second)

		assert.Contains(t, m.View().Content, "Preparing branch...\n")
	})
	t.Run("finalizing line", func(t *testing.T) {
		m := waitingWatchModel(state.Apply.SkippingRevert)
		m.skipRevertAt = time.Now().Add(-2 * time.Minute)

		assert.Contains(t, m.View().Content, "Finalizing — closing revert window... (2m)\n")
	})
}

func TestFormatExitContext(t *testing.T) {
	t.Run("includes apply ID and resume command", func(t *testing.T) {
		result := formatExitContext("apply-abc123", "", "production")
		assert.Contains(t, result, "apply-abc123")
		assert.Contains(t, result, "schemabot progress apply-abc123 -e production")
	})

	t.Run("includes deploy request URL when present", func(t *testing.T) {
		result := formatExitContext("apply-abc123", "https://app.planetscale.com/org/db/deploy-requests/42", "production")
		assert.Contains(t, result, "apply-abc123")
		assert.Contains(t, result, "https://app.planetscale.com/org/db/deploy-requests/42")
		assert.Contains(t, result, "schemabot progress apply-abc123 -e production")
	})

	t.Run("omits deploy URL when empty", func(t *testing.T) {
		result := formatExitContext("apply-abc123", "", "staging")
		assert.NotContains(t, result, "Deploy Request:")
	})

	t.Run("empty apply ID returns empty string", func(t *testing.T) {
		result := formatExitContext("", "https://example.com", "staging")
		assert.Empty(t, result)
	})

	t.Run("omits environment flag when empty", func(t *testing.T) {
		result := formatExitContext("apply-abc123", "", "")
		assert.Contains(t, result, "schemabot progress apply-abc123")
		assert.NotContains(t, result, "-e ")
	})
}

func TestFetchProgress_ConnectionRefused_RetryableConnectionError(t *testing.T) {
	// Server is not listening — connection refused.
	m := NewWatchModel("http://127.0.0.1:1", "testdb", "staging", false)
	cmd := m.fetchProgress()
	msg := cmd()

	pmsg, ok := msg.(progressMsg)
	require.True(t, ok, "expected progressMsg, got %T", msg)
	assert.True(t, pmsg.retryable, "connection errors should be retryable")
	assert.Contains(t, pmsg.errorMsg, "cannot connect")
}

func TestGetProgress_ServerReturns500_CLIReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, "internal server error")
	}))
	t.Cleanup(srv.Close)

	_, err := client.GetProgress(srv.URL, "test-apply-id")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

// Two targets of one deployment each copy their own tables against their own
// schema. The watch view rolls the deployment up the way the progress output
// does, listing each table once and naming the targets that copied it, so a
// deployment addressing several targets does not show every copy twice.
func TestWatchModel_MultiTargetRollupScopesTablesToTheirMember(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testapp", "production", false)
	m.applyID = "apply-multi-target"
	m.state = state.Apply.Running
	m.initialized = true
	m.operations = []templates.ProgressOperation{
		{Deployment: "primary", Target: "testapp-001", State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{Deployment: "primary", Target: "testapp-002", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	m.tables = []templates.TableProgress{
		{Deployment: "primary", Target: "testapp-001", TableName: "users_001", ChangeType: "alter", DDL: "ALTER TABLE `users_001` ADD COLUMN `region` varchar(20)", Status: state.Task.Completed},
		{Deployment: "primary", Target: "testapp-002", TableName: "users_002", ChangeType: "alter", DDL: "ALTER TABLE `users_002` ADD COLUMN `region` varchar(20)", Status: state.Task.Running},
	}

	view := m.View().Content

	assertContainsInOrder(t, view,
		"Running... 1 completed · 1 running (2 targets)",
		"users_002",
		"target testapp-002",
		"users_001",
		"target testapp-001",
		"ESC detach • s stop",
	)
	assert.NotContains(t, view, "primary —", "a sole deployment is not named")
	assert.Equal(t, 1, strings.Count(view, "users_001:"))
	assert.Equal(t, 1, strings.Count(view, "users_002:"))
}

// A rollout of several targets is stopped from the watcher with the same key as
// a single target, and the footer says so the same way: "ESC detach • s stop",
// or "c cancel" on PlanetScale. The key stays offered while the stop lands, and
// gives way to a wait message during cutover, when the watcher ignores keys.
// Where the key does nothing the footer keeps the stop command instead.
func TestWatchModel_MultiTargetFooterOffersTheStopKey(t *testing.T) {
	rollout := func(applyState string) WatchModel {
		m := NewWatchModel("http://localhost:8080", "testapp", "production", true)
		m.applyID = "apply-multi-target"
		m.state = applyState
		m.initialized = true
		m.operations = []templates.ProgressOperation{
			{Deployment: "primary", Target: "testapp-001", State: state.ApplyOperation.Running},
			{Deployment: "primary", Target: "testapp-002", State: state.ApplyOperation.Running},
		}
		m.tables = []templates.TableProgress{
			{Deployment: "primary", Target: "testapp-001", TableName: "users", ChangeType: "alter", Status: state.Task.Running, PercentComplete: 40},
			{Deployment: "primary", Target: "testapp-002", TableName: "users", ChangeType: "alter", Status: state.Task.Running, PercentComplete: 20},
		}
		return m
	}
	footer := func(m WatchModel) string {
		_, f := m.multiDeploymentProgressSections()
		return stripANSI(f)
	}

	running := footer(rollout(state.Apply.Running))
	assert.Contains(t, running, "ESC detach • s stop")
	assert.NotContains(t, running, "schemabot stop", "the key replaces the typed command")

	stopping := rollout(state.Apply.Running)
	updated, cmd := stopping.Update(typed("s"))
	require.NotNil(t, cmd, "s requests a stop of the rollout")
	assert.Contains(t, footer(updated.(WatchModel)), "ESC detach • s stop", "the key stays offered while the stop lands")

	planetScale := rollout(state.Apply.Running)
	planetScale.engine = "PlanetScale"
	assert.Contains(t, footer(planetScale), "ESC detach • c cancel")

	cuttingOver := footer(rollout(state.Apply.CuttingOver))
	assert.Contains(t, cuttingOver, "Cutover in progress - please wait...")
	assert.NotContains(t, cuttingOver, "ESC", "the watcher ignores ESC during cutover")
	assert.NotContains(t, cuttingOver, "s stop")

	queued := footer(rollout(state.Apply.Pending))
	assert.NotContains(t, queued, "s stop", "s does nothing before the apply runs")
	assert.Contains(t, queued, "schemabot stop apply-multi-target -e production")
	assert.Contains(t, queued, "ESC to detach")
}

// An apply SchemaBot has accepted but not yet started reads as queued in the
// watch view, matching the PR comment, so a wait for capacity never looks like
// an apply that hung on startup.
func TestWatchModel_PendingApplyReadsAsQueued(t *testing.T) {
	m := NewWatchModel("http://localhost:8080", "testdb", "staging", true)
	m.initialized = true
	m.state = state.Apply.Pending

	view := m.View().Content

	assert.Contains(t, view, "Queued, starts automatically")
	assert.NotContains(t, view, "Starting")
}

// A rollout reads the way a single target does: a spinner and its state while
// it runs, with the targets' counts on the same line, and no state line once it
// finishes, where the outcome counts the change once however many targets ran
// it. Targets that agree are named together rather than counted twice.
func TestWatchModel_MultiTargetStateLineMatchesTheSingleTarget(t *testing.T) {
	render := func(opStates []string, taskStatus string, applyState string) string {
		m := NewWatchModel("http://localhost:8080", "shop", "production", false)
		m.applyID = "apply-rollout-line"
		m.state = applyState
		m.initialized = true
		for i, opState := range opStates {
			target := fmt.Sprintf("shop-%03d", i+1)
			m.operations = append(m.operations, templates.ProgressOperation{Deployment: "prod", Target: target, State: opState, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt})
			m.tables = append(m.tables, templates.TableProgress{Deployment: "prod", Target: target, TableName: "orders", ChangeType: "alter", Status: taskStatus, RowsCopied: 500, RowsTotal: 1000, PercentComplete: 50})
		}
		return stripANSI(m.View().Content)
	}

	running := render([]string{state.ApplyOperation.Running, state.ApplyOperation.Running, state.ApplyOperation.Running}, state.Task.Running, state.Apply.Running)
	assert.Contains(t, running, "Running on all 3 targets...\n", running)
	assert.NotContains(t, running, "Apply ID:", running)
	assert.Contains(t, running, "50.00%", "the percent across targets has a single target's precision:\n%s", running)

	mixed := render([]string{state.ApplyOperation.Completed, state.ApplyOperation.Running, state.ApplyOperation.Running}, state.Task.Running, state.Apply.Running)
	assert.Contains(t, mixed, "Running... 1 completed · 2 running (3 targets)\n", mixed)

	completed := render([]string{state.ApplyOperation.Completed, state.ApplyOperation.Completed, state.ApplyOperation.Completed}, state.Task.Completed, state.Apply.Completed)
	assert.NotContains(t, completed, "Completed on", "a finished rollout has no state line:\n%s", completed)
	assert.Contains(t, completed, "✓ Apply complete! Changes: 1 altered on all 3 targets. Apply ID: apply-rollout-line\n", completed)
}

// A finished rollout's outcome line reports what actually ran. Each distinct
// statement counts once however many targets ran it, the changes are said to
// run "on all" targets only when every target ran the same ones, and a reverted
// rollout states its outcome like every other finished one.
func TestWatchModel_MultiTargetOutcomeReportsWhatRan(t *testing.T) {
	type member struct {
		target, opState string
		tables          []templates.TableProgress
	}
	render := func(applyState string, members ...member) string {
		m := NewWatchModel("http://localhost:8080", "shop", "production", false)
		m.applyID = "apply-rollout-outcome"
		m.state = applyState
		m.initialized = true
		for _, mem := range members {
			m.operations = append(m.operations, templates.ProgressOperation{Deployment: "prod", Target: mem.target, State: mem.opState, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt})
			for _, table := range mem.tables {
				table.Deployment, table.Target = "prod", mem.target
				m.tables = append(m.tables, table)
			}
		}
		return stripANSI(m.View().Content)
	}
	table := func(name, ddl, status string) templates.TableProgress {
		return templates.TableProgress{Namespace: "shop", TableName: name, ChangeType: "alter", DDL: ddl, Status: status, RowsCopied: 1000, RowsTotal: 1000, PercentComplete: 100}
	}
	byEmail := "ALTER TABLE `orders` ADD INDEX `idx_email` (`email`)"
	byStatus := "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"
	done := state.ApplyOperation.Completed

	twoIndexes := []templates.TableProgress{table("orders", byEmail, state.Task.Completed), table("orders", byStatus, state.Task.Completed)}
	sameStatements := render(state.Apply.Completed, member{"shop-001", done, twoIndexes}, member{"shop-002", done, twoIndexes})
	assert.Contains(t, sameStatements, "✓ Apply complete! Changes: 2 altered on all 2 targets.", "two statements on one table count as two:\n%s", sameStatements)

	differentTables := render(state.Apply.Completed,
		member{"shop-001", done, []templates.TableProgress{table("users_001", "ALTER TABLE `users_001` ADD COLUMN `note` text", state.Task.Completed)}},
		member{"shop-002", done, []templates.TableProgress{table("users_002", "ALTER TABLE `users_002` ADD COLUMN `note` text", state.Task.Completed)}},
	)
	assert.Contains(t, differentTables, "✓ Apply complete! Changes: 2 altered across 2 targets.", "targets that ran different changes are not said to run all of them:\n%s", differentTables)

	sameTableDifferentStatements := render(state.Apply.Completed,
		member{"shop-001", done, []templates.TableProgress{table("orders", byEmail, state.Task.Completed)}},
		member{"shop-002", done, []templates.TableProgress{table("orders", byStatus, state.Task.Completed)}},
	)
	assert.Contains(t, sameTableDifferentStatements, "✓ Apply complete! Changes: 2 altered across 2 targets.", "one table changed by a different statement on each target counts both statements, on neither target in full:\n%s", sameTableDifferentStatements)

	reverted := state.ApplyOperation.Reverted
	revertedTables := []templates.TableProgress{table("orders", byEmail, state.Task.Reverted)}
	rolledBack := render(state.Apply.Reverted, member{"shop-001", reverted, revertedTables}, member{"shop-002", reverted, revertedTables})
	assert.Contains(t, rolledBack, "↩️ Schema change reverted on all 2 targets\n", rolledBack)
}

// The interactive watch ends on every terminal apply state and on no active
// schema change, and exits the way the non-interactive watch does: 0 only
// when the apply completed, and 1 for every other end, because the schema
// change is not on the target.
func TestWatchModel_EndsOnEveryTerminalState(t *testing.T) {
	for _, tc := range []struct {
		end      string
		terminal bool
		wantErr  bool
	}{
		{state.Apply.Completed, true, false},
		{state.Apply.Failed, true, true},
		{state.Apply.Stopped, true, true},
		{state.Apply.Cancelled, true, true},
		{state.Apply.Reverted, true, true},
		{state.NoActiveChange, false, true},
	} {
		t.Run(tc.end, func(t *testing.T) {
			require.Equal(t, tc.terminal, state.IsTerminalApplyState(tc.end))
			m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)
			updated, cmd := m.Update(progressMsg{
				state:  tc.end,
				tables: []templates.TableProgress{{TableName: "users", Status: state.Task.Completed}},
			})
			require.NotNil(t, cmd, "the watch ends")
			assert.IsType(t, tea.QuitMsg{}, cmd())
			model := updated.(WatchModel)
			assert.Equal(t, tc.end, model.state)
			if tc.wantErr {
				assert.ErrorIs(t, model.exitError(), ErrSilent)
			} else {
				assert.NoError(t, model.exitError())
			}
		})
	}

	t.Run("reverted says the change was undone and exits non-zero", func(t *testing.T) {
		m := NewWatchModel("http://localhost:8080", "testdb", "staging", false)
		m.applyID = "apply-reverted"
		updated, _ := m.Update(progressMsg{
			state:  state.Apply.Reverted,
			tables: []templates.TableProgress{{TableName: "users", Status: state.Task.Reverted}},
		})
		model := updated.(WatchModel)
		view := model.View().Content
		assert.Contains(t, view, "Schema change reverted.")
		assert.Contains(t, view, "Start a new apply to make it again.")
		assert.NotContains(t, view, "Apply complete")
		assert.ErrorIs(t, model.exitError(), ErrSilent)
	})
}

// shardedFailureProgress is a sharded apply adding a column to `orders` on
// shop_001's four shards, with each shard's operation in the state ops gives.
func shardedFailureProgress(applyState string, ops ...*apitypes.ProgressOperationResponse) *apitypes.ProgressResponse {
	names := []string{"-40", "40-80", "80-c0", "c0-"}
	progress := &apitypes.ProgressResponse{
		State: applyState, ApplyID: "apply-sharded", Database: "shop", Environment: "staging", Sharded: true,
		Tables: []*apitypes.TableProgressResponse{{
			Deployment: "data-plane", Keyspace: "shop_001", TableName: "orders", ChangeType: "alter",
			DDL: "ALTER TABLE `orders` ADD COLUMN `note` text", Status: state.Task.Running,
		}},
	}
	for i, name := range names {
		op := &apitypes.ProgressOperationResponse{State: state.ApplyOperation.Running}
		if i < len(ops) {
			op = ops[i]
		}
		op.Deployment, op.OperationKey, op.OperationKind = "data-plane", "shop_001/"+name+"/orders", storage.ApplyOperationKindWork
		progress.Operations = append(progress.Operations, op)
		status := state.Task.Running
		if state.IsState(op.State, state.ApplyOperation.Failed) {
			status = state.Task.Failed
		}
		progress.Tables[0].Shards = append(progress.Tables[0].Shards, &apitypes.ShardProgressResponse{Shard: name, Status: status})
	}
	return progress
}

func watchView(t *testing.T, progress *apitypes.ProgressResponse) string {
	t.Helper()
	m := NewWatchModel("http://localhost:8080", "shop", "staging", false)
	m.initialized = true
	updated, _ := m.Update(parseProgressResult(progress))
	return updated.(WatchModel).View().Content
}

// Watching a sharded apply groups its failed shards by reason under the shard
// counts, as `progress --no-watch` and the PR comment do (UX-9). While other
// shards still run, the footer says a new apply can retry the failure once
// this one settles.
func TestWatchModel_ShardedApplyGroupsFailedShards(t *testing.T) {
	failed := func(reason string) *apitypes.ProgressOperationResponse {
		return &apitypes.ProgressOperationResponse{State: state.ApplyOperation.Failed, ErrorMessage: reason}
	}

	running := watchView(t, shardedFailureProgress(state.Apply.Running, failed("duplicate entry"), failed("lock wait timeout")))
	assert.Contains(t, running, "    - shard -40: duplicate entry\n")
	assert.Contains(t, running, "    - shard 40-80: lock wait timeout\n")
	assert.Contains(t, running, presentation.RetryOnceSettledNote)

	done := watchView(t, shardedFailureProgress(state.Apply.Failed, failed("duplicate entry"), failed("lock wait timeout")))
	assert.Contains(t, done, "    - shard -40: duplicate entry\n")
	assert.NotContains(t, done, "Error: ", "the grouped reasons stand in for the apply's error")
	assert.NotContains(t, done, presentation.RetryOnceSettledNote, "a failed apply can be retried now")
}

// A shard SchemaBot is still retrying needs no new apply, so the watch footer
// does not offer one.
func TestWatchModel_ShardedApplyRetryingShardOffersNoRetry(t *testing.T) {
	retrying := &apitypes.ProgressOperationResponse{State: state.ApplyOperation.FailedRetryable, ErrorMessage: "lost connection"}
	view := watchView(t, shardedFailureProgress(state.Apply.Running, retrying))
	assert.NotContains(t, view, presentation.RetryOnceSettledNote)
}

// A PostgreSQL step waited out its lock budget and SchemaBot will retry it.
// Between attempts the watch shows why the last attempt failed under the
// tables, as `progress --no-watch` does, and offers only detach, since no stop
// or cancel acts until the retry starts.
func TestWatchModel_RetryingApplyShowsTheReason(t *testing.T) {
	const reason = "another session held a conflicting lock on public.orders for the whole wait; the step ran no DDL and runs again once that session finishes"
	view := watchView(t, &apitypes.ProgressResponse{
		State: state.Apply.FailedRetryable, ApplyID: "apply-retry", Database: "shop", Environment: "staging", Engine: "postgres",
		ErrorMessage: reason,
		Tables: []*apitypes.TableProgressResponse{{
			Deployment: "data-plane", Keyspace: "public", TableName: "orders", ChangeType: "alter",
			DDL: "ALTER TABLE public.orders ADD COLUMN note text", Status: state.Task.FailedRetryable,
		}},
	})
	assert.Contains(t, view, "Retrying: another session held a conflicting lock on public.orders", view)
	assert.Contains(t, view, "ESC to detach", view)
	assert.NotContains(t, view, "c cancel", "no cancel acts while the apply waits to retry")

	running := watchView(t, &apitypes.ProgressResponse{
		State: state.Apply.Running, ApplyID: "apply-retry", Database: "shop", Environment: "staging", Engine: "postgres",
		ErrorMessage: presentation.TableFailedReason("orders", reason),
		Tables: []*apitypes.TableProgressResponse{{
			Deployment: "data-plane", Keyspace: "public", TableName: "orders", ChangeType: "alter",
			DDL: "ALTER TABLE public.orders ADD COLUMN note text", Status: state.Task.FailedRetryable,
		}},
	})
	assert.Contains(t, running, "Retrying: another session held a conflicting lock on public.orders", "a table waiting to retry names why while the apply runs:\n%s", running)
	assert.NotContains(t, running, "table orders failed", "the reason reads the same whether or not the server put the table's name in front")
}

// The server records one attempt's error behind the failed table's name and
// then bare. With two tables retrying, the watcher keeps the name, since only
// it says which table failed, and holds that line while the error is the
// same, rather than flipping between the two forms. A failed table with no
// error of its own shows no Retrying line at all.
func TestWatchModel_RetryReasonWithSeveralTablesRetrying(t *testing.T) {
	const taskError = "lock timeout"
	progress := func(errorMessage string) *apitypes.ProgressResponse {
		table := func(name string) *apitypes.TableProgressResponse {
			return &apitypes.TableProgressResponse{
				Deployment: "data-plane", Keyspace: "public", TableName: name, ChangeType: "alter",
				DDL: "ALTER TABLE public." + name + " ADD COLUMN note text", Status: state.Task.FailedRetryable,
			}
		}
		return &apitypes.ProgressResponse{
			State: state.Apply.FailedRetryable, ApplyID: "apply-retry", Database: "shop", Environment: "staging", Engine: "postgres",
			ErrorMessage: errorMessage, Tables: []*apitypes.TableProgressResponse{table("orders"), table("users")},
		}
	}
	m := NewWatchModel("http://localhost:8080", "shop", "staging", false)
	m.initialized = true
	updated, _ := m.Update(parseProgressResult(progress(presentation.TableFailedReason("orders", taskError))))
	assert.Contains(t, updated.(WatchModel).View().Content, "Retrying: table orders failed: lock timeout")
	updated, _ = updated.(WatchModel).Update(parseProgressResult(progress(taskError)))
	assert.Contains(t, updated.(WatchModel).View().Content, "Retrying: table orders failed: lock timeout", "the same error keeps its line")

	empty := watchView(t, progress(presentation.TableFailedReason("orders", "")))
	assert.NotContains(t, empty, "Retrying:", "no reason, no line:\n%s", empty)
}

// The retry reason is the apply's own error. A refused stop, or a poll that
// failed, while a table waits to retry is never shown as why the attempt
// failed.
func TestWatchModel_RetryReasonIsOnlyTheAppliesError(t *testing.T) {
	progress := &apitypes.ProgressResponse{
		State: state.Apply.Running, ApplyID: "apply-retry", Database: "shop", Environment: "staging", Engine: "postgres",
		Tables: []*apitypes.TableProgressResponse{{
			Deployment: "data-plane", Keyspace: "public", TableName: "orders", ChangeType: "alter",
			DDL: "ALTER TABLE public.orders ADD COLUMN note text", Status: state.Task.FailedRetryable,
		}},
	}
	m := NewWatchModel("http://localhost:8080", "shop", "staging", false)
	m.initialized = true
	updated, _ := m.Update(parseProgressResult(progress))
	updated, _ = updated.(WatchModel).Update(stopResultMsg{err: errors.New("stop refused: the apply is waiting to retry")})
	assert.NotContains(t, updated.(WatchModel).View().Content, "Retrying: stop refused", "a refused control request is not a retry reason")

	updated, _ = updated.(WatchModel).Update(progressMsg{failed: true, errorMsg: "apply not found"})
	assert.NotContains(t, updated.(WatchModel).View().Content, "Retrying: apply not found", "a permanent poll failure is not a retry reason")
}

// Watching a retrying sharded apply whose other shards still copy reads as
// running, counting the shard waiting to retry, as `progress --no-watch` and
// the PR comment read it.
func TestWatchModel_PartlyRetryingShardedApplyReadsAsRunning(t *testing.T) {
	retrying := &apitypes.ProgressOperationResponse{State: state.ApplyOperation.FailedRetryable, ErrorMessage: "lost connection"}
	view := watchView(t, shardedFailureProgress(state.Apply.FailedRetryable, retrying))
	assert.Contains(t, view, "Running · 1 shard waiting to retry\n")
}
