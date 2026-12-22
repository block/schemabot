package planetscale

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	ps "github.com/planetscale/planetscale-go/planetscale"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/state"
)

// An eligible change whose cutover the operator deferred is deployed with a row
// copy, so it is still copying and waiting at the gate while the deploy request
// keeps reporting it as eligible. Progress must report what the deployment ran
// as, not what it could have run as — reading eligibility here tells the
// operator their change already swapped instantly while it is holding for them.
func TestProgress_InstantIsReportedFromTheDeploymentNotItsEligibility(t *testing.T) {
	tests := []struct {
		name        string
		instantDDL  bool
		wantInstant bool
	}{
		{name: "eligible but deployed with a row copy", instantDDL: false, wantInstant: false},
		{name: "deployed instantly", instantDDL: true, wantInstant: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{
				recovered: &ps.DeployRequest{
					DeploymentState: deployState.InProgress,
					Deployment: &ps.Deployment{
						InstantDDLEligible: true,
						InstantDDL:         tt.instantDDL,
					},
				},
			}
			e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })

			meta := &psMetadata{BranchName: "schemabot-testdb-prog", DeployRequestID: 71}
			encoded, err := encodePSMetadata(meta)
			require.NoError(t, err)

			result, err := e.Progress(t.Context(), &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: &engine.ResumeState{Metadata: encoded},
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org",
					"token_name":   "token",
					"token_value":  "secret",
				}},
			})

			require.NoError(t, err)
			require.NotNil(t, result)
			if tt.wantInstant {
				assert.Equal(t, "true", result.Metadata["is_instant"])
			} else {
				assert.NotContains(t, result.Metadata, "is_instant")
			}
		})
	}
}

// A deploy request closed before it was deployed keeps the deployment state it
// had, so read from the deployment state alone a deferred one still looks like
// a deploy waiting to start. That is how the waiting-for-deploy timeout would
// loop: its stop closes the deploy request, the next poll reads waiting again,
// and the stop is re-sent for ever while the apply never settles. Progress
// must report the closed, undeployed deploy request as cancelled — for a
// deferred and a non-deferred apply alike — while an open ready request, a
// closed request that completed, and a closed request that reports a deploy
// keep their existing states.
func TestProgress_ClosedUndeployedDeployRequestIsCancelled(t *testing.T) {
	deployedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name        string
		deferred    bool
		dr          ps.DeployRequest
		wantState   engine.State
		wantMessage string
	}{
		{
			name:        "deferred deploy request closed while ready",
			deferred:    true,
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Ready},
			wantState:   engine.StateCancelled,
			wantMessage: "Deploy request #71 closed before it was deployed",
		},
		{
			name:        "non-deferred deploy request closed while ready",
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Ready},
			wantState:   engine.StateCancelled,
			wantMessage: "Deploy request #71 closed before it was deployed",
		},
		{
			name:        "deploy request closed while still pending",
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Pending},
			wantState:   engine.StateCancelled,
			wantMessage: "Deploy request #71 closed before it was deployed",
		},
		{
			name:        "open deferred deploy request is still waiting for its deploy",
			deferred:    true,
			dr:          ps.DeployRequest{State: "open", DeploymentState: deployState.Ready},
			wantState:   engine.StateWaitingForDeploy,
			wantMessage: "Schema validation complete",
		},
		{
			name:        "deploy request closed by completing",
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Complete, DeployedAt: &deployedAt},
			wantState:   engine.StateCompleted,
			wantMessage: "Deployment complete",
		},
		{
			name:        "deploy request closed with no changes",
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.NoChanges},
			wantState:   engine.StateCompleted,
			wantMessage: "No changes detected",
		},
		{
			name:        "closed ready deploy request that reports a deploy is not called cancelled",
			deferred:    true,
			dr:          ps.DeployRequest{State: deployRequestClosed, DeploymentState: deployState.Ready, DeployedAt: &deployedAt},
			wantState:   engine.StateWaitingForDeploy,
			wantMessage: "Schema validation complete",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dr := tt.dr
			client := &resumeDeployClient{recovered: &dr}
			e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })

			encoded, err := encodePSMetadata(&psMetadata{BranchName: "schemabot-testdb-closed", DeployRequestID: 71, DeferredDeploy: tt.deferred})
			require.NoError(t, err)

			result, err := e.Progress(t.Context(), &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: &engine.ResumeState{Metadata: encoded},
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org",
					"token_name":   "token",
					"token_value":  "secret",
				}},
			})

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tt.wantState, result.State)
			assert.Equal(t, tt.wantMessage, result.Message)
		})
	}
}

// PlanetScale accepts a cancel by moving the deploy request to
// in_progress_cancel, and the cancel can still fail to land: the deploy then
// ends in complete_error rather than complete_cancel. Progress must keep the
// in-flight cancel non-terminal so the drive keeps polling, and report only the
// outcome the deploy request settles on — failed for an unconfirmed cancel,
// cancelled for a confirmed one.
func TestProgress_InFlightCancelReportsTheSettledOutcome(t *testing.T) {
	tests := []struct {
		name         string
		settledState string
		wantState    engine.State
		wantMessage  string
	}{
		{name: "cancel the engine never confirmed", settledState: deployState.CompleteError, wantState: engine.StateFailed, wantMessage: "Deployment failed"},
		{name: "cancel the engine confirmed", settledState: deployState.CompleteCancel, wantState: engine.StateCancelled, wantMessage: "Deployment cancelled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deployedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			client := &resumeDeployClient{recovered: &ps.DeployRequest{
				State:           "open",
				DeploymentState: deployState.InProgressCancel,
				DeployedAt:      &deployedAt,
			}}
			e := NewWithClient(slog.New(slog.NewTextHandler(os.Stdout, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })

			encoded, err := encodePSMetadata(&psMetadata{BranchName: "schemabot-testdb-cancel", DeployRequestID: 72})
			require.NoError(t, err)
			req := &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: &engine.ResumeState{Metadata: encoded},
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org",
					"token_name":   "token",
					"token_value":  "secret",
				}},
			}

			inFlight, err := e.Progress(t.Context(), req)
			require.NoError(t, err)
			require.NotNil(t, inFlight)
			assert.False(t, inFlight.State.IsTerminal(), "an unconfirmed cancel must not settle the apply; got %s", inFlight.State)
			assert.Equal(t, engine.StateRunning, inFlight.State,
				"a deploy request in motion reads as running, not pending: an externally authoritative pending is an open change waiting to start")
			assert.Equal(t, "Cancelling deploy...", inFlight.Message)

			client.recovered.DeploymentState = tt.settledState
			client.recovered.State = deployRequestClosed

			settled, err := e.Progress(t.Context(), req)
			require.NoError(t, err)
			require.NotNil(t, settled)
			assert.Equal(t, tt.wantState, settled.State)
			assert.Equal(t, tt.wantMessage, settled.Message)
		})
	}
}

// A deploy request can stay in in_progress_cancel indefinitely if PlanetScale
// never settles the cancel, and the apply stays active the whole time. Once
// the cancel has been in flight past the warning threshold, each progress poll
// warns with the deploy request, its state, and how long it has been in
// flight, so a stuck cancel is triageable from the logs. The poll's outcome
// does not change: the deploy request still reads as running.
func TestProgress_CancelInFlightTooLongWarns(t *testing.T) {
	updatedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name     string
		elapsed  time.Duration
		wantWarn bool
	}{
		{name: "within the threshold", elapsed: cancelInFlightWarnAfter, wantWarn: false},
		{name: "past the threshold", elapsed: cancelInFlightWarnAfter + 5*time.Minute, wantWarn: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			client := &resumeDeployClient{recovered: &ps.DeployRequest{
				State:           "open",
				DeploymentState: deployState.InProgressCancel,
				UpdatedAt:       updatedAt,
			}}
			e := NewWithClient(slog.New(slog.NewJSONHandler(&logs, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })
			e.now = func() time.Time { return updatedAt.Add(tt.elapsed) }

			encoded, err := encodePSMetadata(&psMetadata{BranchName: "schemabot-testdb-cancel", DeployRequestID: 72})
			require.NoError(t, err)
			result, err := e.Progress(t.Context(), &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: &engine.ResumeState{Metadata: encoded},
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org",
					"token_name":   "token",
					"token_value":  "secret",
				}},
			})
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, engine.StateRunning, result.State, "the warning never changes the fail-closed outcome")

			var warnings []map[string]any
			for line := range bytes.Lines(logs.Bytes()) {
				var record map[string]any
				require.NoError(t, json.Unmarshal(line, &record), "log line: %s", line)
				if record["level"] == "WARN" {
					warnings = append(warnings, record)
				}
			}
			if !tt.wantWarn {
				assert.Empty(t, warnings, "a cancel inside the threshold is routine and must not warn")
				return
			}
			require.Len(t, warnings, 1, "logs: %s", logs.String())
			warning := warnings[0]
			assert.Equal(t, cancelInFlightTooLongLog, warning["msg"])
			assert.Equal(t, "testdb", warning["database"])
			assert.InDelta(t, 72, warning["deploy_request"], 0)
			assert.Equal(t, deployState.InProgressCancel, warning["deployment_state"])
			assert.Equal(t, tt.elapsed.String(), warning["elapsed"])
			assert.Equal(t, cancelInFlightWarnAfter.String(), warning["warn_after"])
		})
	}
}

// A progress poll that cannot read the deploy request because PlanetScale is
// unreachable, or answers through its edge as unavailable, reports a provider
// outage by type, so a caller keeps polling a deploy that is still running
// whatever the failure's text says. A failure that says something about the
// request itself is not an outage, and a deploy request that is gone stays
// permanent.
func TestProgress_UnreachableAPIIsReportedAsAnOutage(t *testing.T) {
	tests := []struct {
		name          string
		getErr        error
		wantOutage    bool
		wantPermanent bool
	}{
		{
			name: "DNS lookup fails",
			getErr: &url.Error{Op: "Get", URL: "https://api.planetscale.com/x", Err: &net.DNSError{
				Err: "no such host", Name: "api.planetscale.com", IsNotFound: true,
			}},
			wantOutage: true,
		},
		{
			name: "edge answers with a 502 page",
			getErr: &ps.Error{Code: ps.ErrResponseMalformed, Meta: map[string]string{
				"body": "<html><body>502 Bad Gateway</body></html>", "http_status": "Bad Gateway",
			}},
			wantOutage: true,
		},
		{name: "provider asks for a retry", getErr: &ps.Error{Code: ps.ErrRetry}, wantOutage: true},
		{name: "error body not in the API's error shape", getErr: &ps.Error{Code: ps.ErrInternal}, wantOutage: true},
		{
			name:       "provider throttles with a JSON 429",
			getErr:     createBranchErrorFromAPI(t, http.StatusTooManyRequests, `{"code":"too_many_requests","message":"Too many requests"}`),
			wantOutage: true,
		},
		{name: "response body cut short", getErr: io.ErrUnexpectedEOF, wantOutage: true},
		{name: "unknown failure", getErr: errors.New("boom")},
		{name: "permission denied", getErr: &ps.Error{Code: ps.ErrPermission}},
		{name: "deploy request not found", getErr: &ps.Error{Code: ps.ErrNotFound}, wantPermanent: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &resumeDeployClient{getErr: tt.getErr}
			e := NewWithClient(slog.New(slog.NewTextHandler(io.Discard, nil)),
				func(_, _ string) (psclient.PSClient, error) { return client, nil })
			encoded, err := encodePSMetadata(&psMetadata{BranchName: "schemabot-testdb-prog", DeployRequestID: 73})
			require.NoError(t, err)

			_, err = e.Progress(t.Context(), &engine.ProgressRequest{
				Database:    "testdb",
				ResumeState: &engine.ResumeState{Metadata: encoded},
				Credentials: &engine.Credentials{Metadata: map[string]string{
					"organization": "org",
					"token_name":   "token",
					"token_value":  "secret",
				}},
			})

			require.ErrorIs(t, err, tt.getErr)
			assert.Equal(t, tt.wantOutage, engine.IsOutage(err))
			assert.Equal(t, tt.wantPermanent, !engine.IsRetryable(err))
		})
	}
}

func TestAggregateShardProgress(t *testing.T) {
	t.Run("two shards one table", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running", RowsCopied: 5000, TableRows: 10000, Progress: 50},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "running", RowsCopied: 3000, TableRows: 10000, Progress: 30},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, "orders", tables[0].Table)
		assert.Equal(t, state.Vitess.Running, tables[0].State)
		assert.Equal(t, int64(8000), tables[0].RowsCopied)
		assert.Equal(t, int64(20000), tables[0].RowsTotal)
		assert.Equal(t, 40, tables[0].Progress) // 8000/20000
		assert.Equal(t, 40, overall)
		require.Len(t, tables[0].Shards, 2)
		// Shards sorted by key range
		assert.Equal(t, "-80", tables[0].Shards[0].Shard)
		assert.Equal(t, "80-", tables[0].Shards[1].Shard)
	})

	t.Run("instant DDL", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-2", Keyspace: "commerce", Shard: "-80", Table: "items", Status: "complete", IsImmediate: true},
			{MigrationUUID: "uuid-2", Keyspace: "commerce", Shard: "80-", Table: "items", Status: "complete", IsImmediate: true},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Complete, tables[0].State)
		assert.Equal(t, 100, tables[0].Progress)
		assert.True(t, tables[0].IsInstant)
		assert.Equal(t, 100, overall)
	})

	t.Run("mixed running and complete", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running", RowsCopied: 9000, TableRows: 10000},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "complete", RowsCopied: 10000, TableRows: 10000},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		// One shard running means table is running
		assert.Equal(t, state.Vitess.Running, tables[0].State)
	})

	t.Run("failed shard overrides", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running"},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "failed"},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Failed, tables[0].State)
	})

	t.Run("uppercase status canonicalized before table state resolution", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "RUNNING"},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "FAILED"},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Failed, tables[0].State)
		require.Len(t, tables[0].Shards, 2)
		assert.Equal(t, state.Vitess.Running, tables[0].Shards[0].State)
		assert.Equal(t, state.Vitess.Failed, tables[0].Shards[1].State)
	})

	t.Run("ready_to_complete derived state", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running", ReadyToComplete: true},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "running", ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].State)
		// Shards should show derived state
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].Shards[0].State)
	})

	t.Run("queued shard ready to complete", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Queued, ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		require.Len(t, tables[0].Shards, 1)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].Shards[0].State)
	})

	t.Run("queued and running shards all ready to complete", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Queued, ReadyToComplete: true},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Running, ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].State)
	})

	t.Run("not-ready queued shard keeps table queued", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Queued, ReadyToComplete: true},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Queued},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Queued, tables[0].State)
	})

	t.Run("requested and ready shards ready to complete", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Requested, ReadyToComplete: true},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Ready, ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		require.Len(t, tables[0].Shards, 2)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].Shards[0].State)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].Shards[1].State)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].State)
	})

	t.Run("terminal shard ignores stale ready flag", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Failed, ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		require.Len(t, tables[0].Shards, 1)
		assert.Equal(t, state.Vitess.Failed, tables[0].Shards[0].State)
		assert.Equal(t, state.Vitess.Failed, tables[0].State)
	})

	t.Run("cancelled shard ignores stale ready flag", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Cancelled, ReadyToComplete: true},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		require.Len(t, tables[0].Shards, 1)
		assert.Equal(t, state.Vitess.Cancelled, tables[0].Shards[0].State)
		// Worst-state table aggregation folds cancelled into failed.
		assert.Equal(t, state.Vitess.Failed, tables[0].State)
	})

	t.Run("multiple tables", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "0", Table: "orders", Status: "complete", RowsCopied: 100, TableRows: 100},
			{MigrationUUID: "uuid-2", Keyspace: "commerce", Shard: "0", Table: "items", Status: "running", RowsCopied: 50, TableRows: 200},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 2)
		assert.Equal(t, "orders", tables[0].Table)
		assert.Equal(t, "items", tables[1].Table)
		assert.Equal(t, 50, overall) // 150/300
	})

	t.Run("ready_to_complete clamps progress to 100%", func(t *testing.T) {
		// Vitess row counts can lag behind (concurrent inserts during copy).
		// When a shard reaches ready_to_complete, the copy is done — show 100%.
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running", ReadyToComplete: true, Progress: 98, RowsCopied: 9800, TableRows: 10000},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "running", ReadyToComplete: true, Progress: 97, RowsCopied: 9700, TableRows: 10000},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.ReadyToComplete, tables[0].State)
		assert.Equal(t, 100, tables[0].Progress)
		// Each shard should show 100% and clamped rows
		for _, sh := range tables[0].Shards {
			assert.Equal(t, 100, sh.Progress, "shard %s should be 100%%", sh.Shard)
			assert.Equal(t, int64(10000), sh.RowsCopied, "shard %s rows should be clamped", sh.Shard)
			assert.Equal(t, int64(10000), sh.RowsTotal, "shard %s total", sh.Shard)
		}
	})

	t.Run("complete shard clamps progress to 100%", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-", Table: "users", Status: "complete", RowsCopied: 284953, TableRows: 284953},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, 100, tables[0].Progress)
		assert.Equal(t, 100, tables[0].Shards[0].Progress)
		assert.Equal(t, 100, overall)
	})

	t.Run("mixed ready_to_complete and running", func(t *testing.T) {
		// One shard done, one still copying — table should be running, not ready_to_complete
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "running", ReadyToComplete: true, Progress: 99, RowsCopied: 10000, TableRows: 10000},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "running", ReadyToComplete: false, Progress: 50, RowsCopied: 5000, TableRows: 10000},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Running, tables[0].State)
		// First shard (ready_to_complete) should be clamped to 100%
		assert.Equal(t, 100, tables[0].Shards[0].Progress)
		assert.Equal(t, int64(10000), tables[0].Shards[0].RowsCopied)
		// Second shard (still running) should show actual progress
		assert.Equal(t, 50, tables[0].Shards[1].Progress)
		assert.Equal(t, int64(5000), tables[0].Shards[1].RowsCopied)
	})

	t.Run("rows_copied exceeding table_rows clamps to 100%", func(t *testing.T) {
		// While a shard is still copying, rows_copied can momentarily exceed the
		// estimated table_rows because of concurrent inserts. Table and overall
		// progress must never exceed 100%.
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-", Table: "orders", Status: "running", Progress: 99, RowsCopied: 12000, TableRows: 10000},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Running, tables[0].State)
		assert.Equal(t, 100, tables[0].Progress)
		assert.Equal(t, 100, overall)
	})

	// Nothing says a shard in a status SchemaBot does not recognize has
	// finished, so its table reads as running, never complete, and the shard
	// keeps the status Vitess reported so an operator can see it.
	t.Run("unknown shard status is not complete", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "complete"},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "postponed"},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Running, tables[0].State)
		assert.Equal(t, "postponed", tables[0].Shards[1].State)
		assert.Equal(t, 0, overall)
	})

	// ready_to_complete says a copy has finished, not what an unrecognized
	// status means. A shard in such a status keeps it even with the flag set,
	// so the table reads as running and never as ready for its cutover.
	t.Run("unknown shard status with ready_to_complete set is not ready for cutover", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "complete"},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "POSTPONED", ReadyToComplete: true, Progress: 40},
		}

		tables, overall := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Running, tables[0].State)
		assert.Equal(t, 0, tables[0].Progress)
		assert.Equal(t, "postponed", tables[0].Shards[1].State)
		assert.Equal(t, 40, tables[0].Shards[1].Progress)
		assert.Equal(t, 0, overall)
	})

	t.Run("unknown shard status does not hide a failed shard", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "failed"},
			{MigrationUUID: "uuid-1", Keyspace: "commerce", Shard: "80-", Table: "orders", Status: "postponed"},
		}

		tables, _ := aggregateShardProgress(rows)
		require.Len(t, tables, 1)
		assert.Equal(t, state.Vitess.Failed, tables[0].State)
	})
}

func TestParseProgressPercent(t *testing.T) {
	t.Run("fractional value rounds to nearest int", func(t *testing.T) {
		pct, err := parseProgressPercent("54.35")
		require.NoError(t, err)
		assert.Equal(t, 54, pct)
	})

	t.Run("rounds half up", func(t *testing.T) {
		pct, err := parseProgressPercent("54.5")
		require.NoError(t, err)
		assert.Equal(t, 55, pct)
	})

	t.Run("empty value is zero", func(t *testing.T) {
		pct, err := parseProgressPercent("")
		require.NoError(t, err)
		assert.Equal(t, 0, pct)
	})

	t.Run("clamps above 100", func(t *testing.T) {
		pct, err := parseProgressPercent("101.7")
		require.NoError(t, err)
		assert.Equal(t, 100, pct)
	})

	t.Run("clamps below 0", func(t *testing.T) {
		pct, err := parseProgressPercent("-3.2")
		require.NoError(t, err)
		assert.Equal(t, 0, pct)
	})

	t.Run("non-numeric value errors", func(t *testing.T) {
		_, err := parseProgressPercent("notanumber")
		require.Error(t, err)
	})
}

func TestValidateMigrationContext(t *testing.T) {
	assert.NoError(t, validateMigrationContext("singularity:abc-123"))
	assert.NoError(t, validateMigrationContext("localscale:42"))
	assert.Error(t, validateMigrationContext("has'quote"))
	assert.Error(t, validateMigrationContext(`has"double`))
	assert.Error(t, validateMigrationContext("has`backtick"))
	assert.Error(t, validateMigrationContext(`has\backslash`))
}

// Per-keyspace progress reads a shared vtgate pool, so the keyspace is named in
// the statement itself instead of being selected with USE, which would leave the
// pooled connection switched to that keyspace for whichever reader takes it next.
func TestShowVitessMigrationsQuery(t *testing.T) {
	t.Run("names the keyspace and filters by context", func(t *testing.T) {
		assert.Equal(t,
			"SHOW VITESS_MIGRATIONS FROM `commerce` LIKE 'singularity:abc-123'",
			showVitessMigrationsQuery("commerce", "singularity:abc-123"))
	})

	t.Run("names the keyspace without a filter when no context is known", func(t *testing.T) {
		assert.Equal(t,
			"SHOW VITESS_MIGRATIONS FROM `commerce`",
			showVitessMigrationsQuery("commerce", ""))
	})

	t.Run("quotes keyspace names that need it", func(t *testing.T) {
		assert.Equal(t,
			"SHOW VITESS_MIGRATIONS FROM `my-ks` LIKE 'localscale:42'",
			showVitessMigrationsQuery("my-ks", "localscale:42"))
		assert.Equal(t,
			"SHOW VITESS_MIGRATIONS FROM `odd``ks`",
			showVitessMigrationsQuery("odd`ks", ""))
	})
}

func TestShardLess(t *testing.T) {
	assert.True(t, shardLess("-80", "80-"))
	assert.False(t, shardLess("80-", "-80"))
	assert.True(t, shardLess("-40", "40-80"))
	assert.True(t, shardLess("40-80", "80-c0"))
	assert.False(t, shardLess("80-c0", "40-80"))
}

// SHOW VITESS_MIGRATIONS retains completed historical rows, so an empty-baseline
// rediscovery on resume sees both this apply's in-flight change and unrelated
// finished changes. Selection must attach only to a non-terminal context whose
// requested_timestamp is at or after the deploy: a freshly deployed change is
// queued or running and requested after the deploy was created, while old
// history — terminal, or resurrected as non-terminal by a Vitess retry that
// preserves its original requested_timestamp — must be ignored so progress
// never renders the wrong change's state while the real deploy is mid-flight.
func TestSelectSchemaChangeContext(t *testing.T) {
	deployCreatedAt := time.Date(2026, 6, 23, 10, 0, 5, 0, time.UTC)
	afterDeploy := time.Date(2026, 6, 23, 10, 0, 7, 0, time.UTC)

	t.Run("attaches to the in-flight context, ignoring completed history", func(t *testing.T) {
		rows := []vitessMigrationRow{
			// Completed history from prior, unrelated schema changes.
			{MigrationContext: "singularity:old-add-email", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Complete},
			{MigrationContext: "singularity:old-add-email", Keyspace: "commerce", Shard: "80-", Status: state.Vitess.Complete},
			{MigrationContext: "singularity:old-drop-index", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Cancelled},
			// This apply's in-flight change.
			{MigrationContext: "singularity:new-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running, RequestedAt: &afterDeploy},
			{MigrationContext: "singularity:new-change", Keyspace: "commerce", Shard: "80-", Status: state.Vitess.Queued, RequestedAt: &afterDeploy},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Equal(t, "singularity:new-change", got)
		assert.Equal(t, []string{"singularity:new-change"}, candidates)
	})

	t.Run("only completed history yields no candidate", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:old-add-email", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Complete},
			{MigrationContext: "singularity:old-add-email", Keyspace: "commerce", Shard: "80-", Status: state.Vitess.Complete},
			{MigrationContext: "singularity:old-drop-index", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Failed},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, time.Time{})

		assert.Empty(t, got)
		assert.Empty(t, candidates)
	})

	t.Run("a context with one running shard is in flight even if others completed", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:new-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Complete, RequestedAt: &afterDeploy},
			{MigrationContext: "singularity:new-change", Keyspace: "commerce", Shard: "80-", Status: state.Vitess.Running, RequestedAt: &afterDeploy},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Equal(t, "singularity:new-change", got)
		assert.Equal(t, []string{"singularity:new-change"}, candidates)
	})

	t.Run("a sole in-flight candidate requested before the deploy stays ambiguous", func(t *testing.T) {
		// A pre-deploy change resurrected by a Vitess retry re-enters SHOW
		// VITESS_MIGRATIONS as non-terminal with its original requested
		// timestamp preserved. It must not be claimed as this deploy's work.
		beforeDeploy := time.Date(2026, 6, 22, 15, 0, 0, 0, time.UTC)
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:resurrected-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Queued, RequestedAt: &beforeDeploy},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Empty(t, got, "a candidate requested before the deploy cannot be this apply's change")
		assert.Equal(t, []string{"singularity:resurrected-change"}, candidates)
	})

	t.Run("a sole in-flight candidate without a requested timestamp stays ambiguous", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:untimed-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Empty(t, got, "a candidate with no requested timestamp cannot prove it is this apply's change")
		assert.Equal(t, []string{"singularity:untimed-change"}, candidates)
	})

	t.Run("a zero deploy creation time anchors nothing and stays ambiguous", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:some-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running, RequestedAt: &afterDeploy},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, time.Time{})

		assert.Empty(t, got, "without the deploy's creation time no candidate can be proven to be this apply's change")
		assert.Equal(t, []string{"singularity:some-change"}, candidates)
	})

	t.Run("multiple in-flight candidates are ambiguous", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:change-a", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running},
			{MigrationContext: "singularity:change-b", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Queued},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, time.Time{})

		assert.Empty(t, got)
		assert.Equal(t, []string{"singularity:change-a", "singularity:change-b"}, candidates)
	})

	t.Run("baseline contexts are never candidates", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:pre-existing", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running},
			{MigrationContext: "singularity:new-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running, RequestedAt: &afterDeploy},
		}
		baseline := map[string]MigrationContextTimestamps{"singularity:pre-existing": {}}

		got, candidates := selectSchemaChangeContext(rows, baseline, deployCreatedAt)

		assert.Equal(t, "singularity:new-change", got)
		assert.Equal(t, []string{"singularity:new-change"}, candidates)
	})

	t.Run("multiple in-flight candidates disambiguate by earliest requested at/after deploy", func(t *testing.T) {
		deployCreatedAt := time.Date(2026, 6, 23, 10, 0, 5, 0, time.UTC)
		beforeDeploy := time.Date(2026, 6, 23, 9, 58, 0, 0, time.UTC)
		atDeploy := time.Date(2026, 6, 23, 10, 0, 6, 0, time.UTC)
		laterDeploy := time.Date(2026, 6, 23, 10, 0, 9, 0, time.UTC)
		rows := []vitessMigrationRow{
			// A concurrent change requested before this deploy — must be excluded.
			{MigrationContext: "singularity:other-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running, RequestedAt: &beforeDeploy},
			// This deploy's context — earliest requested at/after the deploy.
			{MigrationContext: "singularity:this-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Queued, RequestedAt: &atDeploy},
			// Another change started just after — later requested timestamp.
			{MigrationContext: "singularity:newer-change", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Queued, RequestedAt: &laterDeploy},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Equal(t, "singularity:this-change", got, "the earliest context requested at/after the deploy is this apply's")
		assert.Len(t, candidates, 3, "all three in-flight contexts are candidates before the tie-break")
	})

	t.Run("multiple in-flight candidates stay ambiguous when none is requested at/after deploy", func(t *testing.T) {
		deployCreatedAt := time.Date(2026, 6, 23, 10, 0, 5, 0, time.UTC)
		beforeA := time.Date(2026, 6, 23, 9, 0, 0, 0, time.UTC)
		beforeB := time.Date(2026, 6, 23, 9, 30, 0, 0, time.UTC)
		rows := []vitessMigrationRow{
			{MigrationContext: "singularity:change-a", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Running, RequestedAt: &beforeA},
			{MigrationContext: "singularity:change-b", Keyspace: "commerce", Shard: "-80", Status: state.Vitess.Queued, RequestedAt: &beforeB},
		}

		got, candidates := selectSchemaChangeContext(rows, map[string]MigrationContextTimestamps{}, deployCreatedAt)

		assert.Empty(t, got, "no candidate requested at/after the deploy means none can be claimed as this apply's")
		assert.Len(t, candidates, 2)
	})
}

// The pre-deploy context baseline is persisted into durable engine resume
// state on every apply, while SHOW VITESS_MIGRATIONS retains every schema
// change ever run against the target. Baseline membership must therefore stay
// bounded: live (non-terminal) work is always remembered, but terminal history
// is kept only while recent — an aged-out terminal context that a Vitess retry
// later resurrects is excluded from discovery by its preserved
// requested_timestamp instead.
func TestBaselineContextRow(t *testing.T) {
	cutoff := time.Date(2026, 6, 22, 10, 0, 0, 0, time.UTC)
	oldTime := time.Date(2024, 3, 1, 8, 0, 0, 0, time.UTC)
	recentTime := time.Date(2026, 6, 23, 9, 0, 0, 0, time.UTC)

	t.Run("non-terminal rows always qualify regardless of age", func(t *testing.T) {
		row := vitessMigrationRow{MigrationContext: "singularity:stalled", Status: state.Vitess.Running, RequestedAt: &oldTime}
		assert.True(t, baselineContextRow(row, cutoff))
	})

	t.Run("recently completed terminal rows qualify", func(t *testing.T) {
		row := vitessMigrationRow{MigrationContext: "singularity:just-finished", Status: state.Vitess.Complete, RequestedAt: &oldTime, CompletedAt: &recentTime}
		assert.True(t, baselineContextRow(row, cutoff), "the most recent timestamp decides recency, not the oldest")
	})

	t.Run("old terminal rows are dropped", func(t *testing.T) {
		row := vitessMigrationRow{MigrationContext: "singularity:ancient", Status: state.Vitess.Complete, RequestedAt: &oldTime, StartedAt: &oldTime, CompletedAt: &oldTime}
		assert.False(t, baselineContextRow(row, cutoff))
	})

	t.Run("terminal rows without timestamps are kept because their age cannot be proven", func(t *testing.T) {
		row := vitessMigrationRow{MigrationContext: "singularity:untimed", Status: state.Vitess.Cancelled}
		assert.True(t, baselineContextRow(row, cutoff))
	})
}

// The engine surfaces its deploy display fields on the progress result so the
// renderer reads them from the progress projection rather than a side table.
func TestPSDisplayMetadata(t *testing.T) {
	t.Run("populates the set fields", func(t *testing.T) {
		m := psDisplayMetadata(&psMetadata{
			BranchName:       "branch-x",
			DeployRequestURL: "https://app.example/deploy/7",
			IsInstant:        true,
			DeferredDeploy:   true,
		})
		assert.Equal(t, "branch-x", m["branch_name"])
		assert.Equal(t, "https://app.example/deploy/7", m["deploy_request_url"])
		assert.Equal(t, "true", m["is_instant"])
		assert.Equal(t, "true", m["deferred_deploy"])
	})
	t.Run("omits empty and false fields", func(t *testing.T) {
		m := psDisplayMetadata(&psMetadata{BranchName: "b"})
		assert.Equal(t, "b", m["branch_name"])
		_, hasURL := m["deploy_request_url"]
		assert.False(t, hasURL)
		_, hasInstant := m["is_instant"]
		assert.False(t, hasInstant)
	})
	t.Run("nil when nothing is set", func(t *testing.T) {
		assert.Nil(t, psDisplayMetadata(&psMetadata{}))
		assert.Nil(t, psDisplayMetadata(nil))
	})
	t.Run("projects the revert window deadline so the comment and CLI can show time remaining", func(t *testing.T) {
		expires := time.Date(2026, 6, 30, 17, 22, 28, 0, time.UTC)
		m := psDisplayMetadata(&psMetadata{BranchName: "b", RevertExpiresAt: &expires})
		assert.Equal(t, "2026-06-30T17:22:28Z", m["revert_expires_at"])
	})
}
