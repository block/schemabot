package commands

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/state"
)

const controlAckTestApplyID = "apply-c3d4e5f6a7b89012"

// controlAckServer serves an apply in applyState and answers POST
// /api/<operation> with status and body. It counts the control requests, so a
// test can tell a command that sent nothing from one that did.
func controlAckServer(t *testing.T, applyState, operation string, status int, body any) (*httptest.Server, *int) {
	t.Helper()
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /api/progress/apply/" + controlAckTestApplyID:
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.ProgressResponse{
				State:    applyState,
				Database: "orders",
				ApplyID:  controlAckTestApplyID,
			}))
		case "POST /api/" + operation:
			requests++
			w.WriteHeader(status)
			assert.NoError(t, json.NewEncoder(w).Encode(body))
		default:
			http.Error(w, "unexpected request "+r.Method+" "+r.URL.Path, http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

// runControlJSON runs one control command with --json against endpoint and
// returns what it printed to stdout. The watching commands keep their default
// Watch=true, so a test also proves --json never opens the watcher.
func runControlJSON(t *testing.T, operation, endpoint string) (string, error) {
	t.Helper()
	flags := ControlFlags{ApplyID: controlAckTestApplyID, Environment: "staging"}
	g := &Globals{Endpoint: endpoint}
	var runErr error
	out := captureOutput(t, func() {
		switch operation {
		case "cutover":
			cmd := CutoverCmd{ControlFlags: flags, Watch: true, JSON: true}
			runErr = cmd.Run(t.Context(), g)
		case "start":
			cmd := StartCmd{ControlFlags: flags, Watch: true, JSON: true}
			runErr = cmd.Run(t.Context(), g)
		case "stop":
			cmd := StopCmd{ControlFlags: flags, JSON: true}
			runErr = cmd.Run(g)
		case "release":
			cmd := ReleaseCmd{ControlFlags: flags, Watch: true, JSON: true}
			runErr = cmd.Run(t.Context(), g)
		case "revert":
			cmd := RevertCmd{ControlFlags: flags, JSON: true}
			runErr = cmd.Run(g)
		case "skip-revert":
			cmd := SkipRevertCmd{ControlFlags: flags, JSON: true}
			runErr = cmd.Run(g)
		default:
			t.Fatalf("unknown control operation %q", operation)
		}
	})
	return out, runErr
}

// With --json, a control command prints one acknowledgement saying what it
// did — recorded a request, found one already pending, withdrew a queued
// start, or found nothing to do — and the apply state it acted on. It sends no
// request when there is nothing to do, and returns without watching, so an
// agent gets one document it can parse and decide on.
func TestControlCommandsAcknowledgeInJSON(t *testing.T) {
	accepted := apitypes.ControlResponse{Accepted: true}
	for _, tc := range []struct {
		name         string
		operation    string
		applyState   string
		status       int
		body         any
		wantOutcome  string
		wantRequests int
	}{
		{"cutover requested", "cutover", state.Apply.WaitingForCutover, http.StatusOK, accepted, controlOutcomeRequested, 1},
		{"cutover already in progress", "cutover", state.Apply.CuttingOver, http.StatusOK,
			apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyInProgress}, controlOutcomeAlreadyRequested, 1},
		{"cutover already requested", "cutover", state.Apply.WaitingForCutover, http.StatusAccepted,
			apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
		{"cutover after completion", "cutover", state.Apply.Completed, http.StatusOK, accepted, controlOutcomeNoChange, 0},
		{"start requested", "start", state.Apply.Stopped, http.StatusOK,
			apitypes.StartResponse{Accepted: true, StartedCount: 1}, controlOutcomeRequested, 1},
		{"start already requested", "start", state.Apply.Stopped, http.StatusAccepted,
			apitypes.StartResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
		{"start while running", "start", state.Apply.Running, http.StatusOK, apitypes.StartResponse{Accepted: true}, controlOutcomeNoChange, 0},
		{"start after completion", "start", state.Apply.Completed, http.StatusOK, apitypes.StartResponse{Accepted: true}, controlOutcomeNoChange, 0},
		{"stop requested", "stop", state.Apply.Running, http.StatusOK,
			apitypes.StopResponse{Accepted: true, StoppedCount: 1}, controlOutcomeRequested, 1},
		{"stop already requested", "stop", state.Apply.Running, http.StatusAccepted,
			apitypes.StopResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
		{"stop withdraws a queued start", "stop", state.Apply.Stopped, http.StatusOK,
			apitypes.StopResponse{Accepted: true, Status: apitypes.ControlStatusStartWithdrawn}, controlOutcomeStartWithdrawn, 1},
		{"stop when already stopped", "stop", state.Apply.Stopped, http.StatusConflict,
			apitypes.ErrorResponse{Error: "already stopped", ErrorCode: apitypes.ErrCodeAlreadyStopped}, controlOutcomeNoChange, 1},
		{"stop after completion", "stop", state.Apply.Completed, http.StatusOK, apitypes.StopResponse{Accepted: true}, controlOutcomeNoChange, 0},
		{"release requested", "release", state.Apply.Paused, http.StatusOK, apitypes.ReleaseResponse{Accepted: true}, controlOutcomeRequested, 1},
		{"release already requested", "release", state.Apply.Paused, http.StatusAccepted,
			apitypes.ReleaseResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
		{"revert requested", "revert", state.Apply.RevertWindow, http.StatusOK, accepted, controlOutcomeRequested, 1},
		{"revert already requested", "revert", state.Apply.RevertWindow, http.StatusOK,
			apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
		{"skip-revert requested", "skip-revert", state.Apply.RevertWindow, http.StatusOK, accepted, controlOutcomeRequested, 1},
		{"skip-revert already requested", "skip-revert", state.Apply.RevertWindow, http.StatusOK,
			apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, controlOutcomeAlreadyRequested, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, requests := controlAckServer(t, tc.applyState, tc.operation, tc.status, tc.body)

			out, err := runControlJSON(t, tc.operation, server.URL)

			require.NoError(t, err)
			var ack controlAck
			require.NoError(t, json.Unmarshal([]byte(out), &ack), "stdout is one JSON document: %q", out)
			assert.Equal(t, controlAck{
				Operation:   tc.operation,
				ApplyID:     controlAckTestApplyID,
				Database:    "orders",
				Environment: "staging",
				Outcome:     tc.wantOutcome,
				State:       tc.applyState,
			}, ack)
			assert.Equal(t, tc.wantRequests, *requests)
		})
	}
}

// A refusal under --json writes no acknowledgement and fails the command, so
// the only document on stdout is the JSON error main writes from it. A freeze
// refusal travels in the error rather than as the text template.
func TestControlCommandsAcknowledgeNothingOnARefusalInJSON(t *testing.T) {
	for _, tc := range []struct {
		name       string
		operation  string
		applyState string
		status     int
		body       any
		wantErr    string
	}{
		{"revert refused", "revert", state.Apply.RevertWindow, http.StatusOK,
			apitypes.ControlResponse{ErrorMessage: "the revert window has closed"}, "revert not accepted: the revert window has closed"},
		{"release outside a pause", "release", state.Apply.Running, http.StatusOK,
			apitypes.ReleaseResponse{Accepted: true}, "cannot release schema change in state: running (release only applies to a paused rollout)"},
		{"cutover in a freeze", "cutover", state.Apply.WaitingForCutover, http.StatusConflict, freezeRefusal(false), "staging is frozen. This cutover did not start."},
		{"stop of a step that cannot pause", "stop", state.Apply.Running, http.StatusBadRequest,
			apitypes.ErrorResponse{Error: "stop rejected: PostgreSQL can't pause this schema change", ErrorCode: apitypes.ErrCodeStopUnsupportedFinishes},
			"This schema change can't be paused, and it finishes on its own."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := controlAckServer(t, tc.applyState, tc.operation, tc.status, tc.body)

			out, err := runControlJSON(t, tc.operation, server.URL)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
			assert.NotErrorIs(t, err, ErrSilent, "the refusal is printed by main, not swallowed")
			assert.Empty(t, out)
		})
	}
}

// cancel --json waits for the cancel to settle, as the text output does, and
// reports how it settled: cancelled, took effect on a rollout a failed part
// already ended, overtaken by the schema change ending on its own, declined
// with the engine's reason, or still requested when the wait ran out first,
// including on a rollout a failed part ended while the cancel was pending.
func TestCancelAcknowledgesHowTheCancelSettledInJSON(t *testing.T) {
	revision := int64(3)
	const reason = "cancel is supported for index builds only"
	for _, tc := range []struct {
		name string
		stub controlTestStub
		want controlAck
	}{
		{"cancelled", controlTestStub{
			stateAfterControl: state.Apply.Cancelled,
		}, controlAck{Outcome: controlOutcomeCancelled, EndState: state.Apply.Cancelled}},
		{"took effect on a failed rollout", controlTestStub{
			controlBody:       apitypes.CancelResponse{Accepted: true, ControlRequestRevision: &revision},
			stateAfterControl: state.Apply.Failed,
			controlRequestsAfterControl: []apitypes.ControlRequestOutcome{
				{Operation: "cancel", Status: "completed", Revision: revision},
			},
		}, controlAck{Outcome: controlOutcomeTookEffect, EndState: state.Apply.Failed}},
		{"overtaken", controlTestStub{
			stateAfterControl: state.Apply.Completed,
		}, controlAck{Outcome: controlOutcomeOvertaken, EndState: state.Apply.Completed}},
		{"declined", controlTestStub{
			controlRequestsAfterControl: []apitypes.ControlRequestOutcome{
				{Operation: "cancel", Status: "failed", ErrorMessage: reason},
			},
		}, controlAck{Outcome: controlOutcomeDeclined, Reason: reason}},
		{"still requested", controlTestStub{}, controlAck{Outcome: controlOutcomeRequested}},
		{"still requested on a failed rollout", controlTestStub{
			controlBody:       apitypes.CancelResponse{Accepted: true, ControlRequestRevision: &revision},
			stateAfterControl: state.Apply.Failed,
			controlRequestsAfterControl: []apitypes.ControlRequestOutcome{
				{Operation: "cancel", Status: "pending", Revision: revision},
			},
		}, controlAck{Outcome: controlOutcomeRequested, EndState: state.Apply.Failed}},
		{"overtaken with the request still pending", controlTestStub{
			controlBody:       apitypes.CancelResponse{Accepted: true, ControlRequestRevision: &revision},
			stateAfterControl: state.Apply.Completed,
			controlRequestsAfterControl: []apitypes.ControlRequestOutcome{
				{Operation: "cancel", Status: "pending", Revision: revision},
			},
		}, controlAck{Outcome: controlOutcomeOvertaken, EndState: state.Apply.Completed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := tc.stub
			stub.applyState = state.Apply.Running
			stub.controlPath = "/api/cancel"
			if stub.controlBody == nil {
				stub.controlBody = apitypes.CancelResponse{Accepted: true, CancelledCount: 1}
			}
			server, requests := serveControlTestStub(t, stub)

			cmd := CancelCmd{ControlFlags: controlTestFlags(), AutoApprove: true, JSON: true,
				settleTimeout: 200 * time.Millisecond, settlePollInterval: 10 * time.Millisecond}
			var runErr error
			out := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })

			if tc.want.Outcome == controlOutcomeDeclined {
				require.ErrorIs(t, runErr, ErrSilent, "the acknowledgement already says the cancel was declined")
				assert.Equal(t, 1, ExitCodeFor(runErr), "a declined cancel leaves the schema change running, so the command fails")
			} else {
				require.NoError(t, runErr)
			}
			assertSentOnce(t, *requests)
			want := tc.want
			want.Operation = "cancel"
			want.ApplyID = controlTestApplyID
			want.Database = "orders"
			want.Environment = "staging"
			want.State = state.Apply.Running
			var ack controlAck
			require.NoError(t, json.Unmarshal([]byte(out), &ack), "stdout is one JSON document: %q", out)
			assert.Equal(t, want, ack)
		})
	}
}

// cancel --json cannot prompt, and a cancel cannot be undone, so without
// --auto-approve it is refused before it sends anything.
func TestCancelRequiresAutoApproveInJSON(t *testing.T) {
	server, requests := controlTestServer(t, state.Apply.Running, "/api/cancel", apitypes.CancelResponse{Accepted: true})

	cmd := CancelCmd{ControlFlags: controlTestFlags(), JSON: true}
	var runErr error
	out := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })

	require.EqualError(t, runErr, "cancel --json cannot ask for confirmation. Pass --auto-approve to cancel apply "+controlTestApplyID+" permanently")
	assert.Empty(t, out)
	assert.Empty(t, *requests)
}

// While the running step declines a cancel, cancel --json without
// --auto-approve says so in its acknowledgement instead of asking for the
// flag, so an agent is never steered into sending a cancel the step would
// decline. Nothing is sent, and the command fails as a declined cancel does.
func TestCancelReportsADeclineBeforeAskingForAutoApproveInJSON(t *testing.T) {
	const reason = "A running constraint validation cannot be interrupted: it runs until its scan finishes, at most 1h, and leaves the constraint `NOT VALID` if the scan runs out of time"
	server, requests := serveControlTestStub(t, controlTestStub{
		applyState: state.Apply.Running, controlPath: "/api/cancel",
		controlBody: apitypes.CancelResponse{Accepted: true},
		metadata:    map[string]string{apitypes.CancelDeclineMetadataKey: reason},
		tables:      []*apitypes.TableProgressResponse{{TableName: "accounts", Status: state.Task.Running}},
	})

	cmd := CancelCmd{ControlFlags: controlTestFlags(), JSON: true}
	var runErr error
	out := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })

	require.ErrorIs(t, runErr, ErrSilent, "the acknowledgement already says the cancel was declined")
	assert.Equal(t, 1, ExitCodeFor(runErr), "the schema change keeps running, so the command fails")
	assert.Empty(t, *requests, "a cancel the running step would decline is not sent")
	var ack controlAck
	require.NoError(t, json.Unmarshal([]byte(out), &ack), "stdout is one JSON document: %q", out)
	assert.Equal(t, controlAck{
		Operation:   "cancel",
		ApplyID:     controlTestApplyID,
		Database:    "orders",
		Environment: "staging",
		Outcome:     controlOutcomeDeclined,
		State:       state.Apply.Running,
		Reason:      reason,
	}, ack)
}

// unlockJSONServer holds one lock on games under heldType, owned by owner,
// and answers a release as the server does: a forced release always goes
// through, and an owned one only for the lock's owner.
func unlockJSONServer(t *testing.T, heldType, owner string) *httptest.Server {
	t.Helper()
	lock := `{"id":7,"database":"games","database_type":"` + heldType + `","owner":"` + owner + `"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /api/locks/games/" + heldType:
			_, _ = w.Write([]byte(`{"lock":` + lock + `}`))
		case "GET /api/locks":
			_, _ = w.Write([]byte(`{"locks":[` + lock + `]}`))
		case "DELETE /api/locks":
			var body struct {
				DatabaseType string `json:"database_type"`
				Owner        string `json:"owner"`
				Force        bool   `json:"force"`
			}
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			switch {
			case body.DatabaseType != heldType:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"lock not found"}`))
			case !body.Force && body.Owner != owner:
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"lock not owned","error_code":"` + apitypes.ErrCodeLockNotOwned + `"}`))
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"lock not found"}`))
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// unlock --json prints one acknowledgement naming the database and type: the
// lock was released (with the previous owner when --force took another
// owner's lock), or no lock was held under that type (naming the type one is
// held under).
func TestUnlockAcknowledgesInJSON(t *testing.T) {
	const otherOwner = "acme/store#42"
	for _, tc := range []struct {
		name     string
		heldType string
		owner    string
		cmd      UnlockCmd
		want     unlockAck
	}{
		{"owned release", "mysql", client.GenerateCLIOwner(), UnlockCmd{Database: "games", Type: "mysql"},
			unlockAck{Outcome: unlockOutcomeReleased}},
		{"forced release", "mysql", otherOwner, UnlockCmd{Database: "games", Type: "mysql", Force: true, AutoApprove: true},
			unlockAck{Outcome: unlockOutcomeReleased, PreviousOwner: otherOwner}},
		{"forced release of the caller's own lock", "mysql", client.GenerateCLIOwner(), UnlockCmd{Database: "games", Type: "mysql", Force: true},
			unlockAck{Outcome: unlockOutcomeReleased}},
		{"no lock under the type", "vitess", otherOwner, UnlockCmd{Database: "games", Type: "mysql"},
			unlockAck{Outcome: unlockOutcomeNoLock, LockedAsType: "vitess"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := unlockJSONServer(t, tc.heldType, tc.owner)

			cmd := tc.cmd
			cmd.JSON = true
			var runErr error
			out := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })

			require.NoError(t, runErr)
			want := tc.want
			want.Operation = "unlock"
			want.Database = "games"
			want.DatabaseType = "mysql"
			var ack unlockAck
			require.NoError(t, json.Unmarshal([]byte(out), &ack), "stdout is one JSON document: %q", out)
			assert.Equal(t, want, ack)
		})
	}
}

// unlock --json writes no acknowledgement and fails, leaving main to write
// the refusal as the JSON error, when it would release nothing it was allowed
// to: another owner's lock without --force, or with --force
// but without --auto-approve, since --json cannot ask.
func TestUnlockRefusesAnotherOwnersLockInJSON(t *testing.T) {
	const otherOwner = "acme/store#42"
	for _, tc := range []struct {
		name     string
		cmd      UnlockCmd
		wantErr  string
		wantCode string
	}{
		{"without --force", UnlockCmd{Database: "games", Type: "mysql"},
			"the lock on games (mysql) is held by " + otherOwner + ", so it was not released. Only its owner can release it, unless you pass --force",
			apitypes.ErrCodeLockNotOwned},
		{"--force without --auto-approve", UnlockCmd{Database: "games", Type: "mysql", Force: true},
			"the lock on games (mysql) is held by " + otherOwner + " and --json cannot ask for confirmation, so it was not released. Add -y to release it without asking", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := unlockJSONServer(t, "mysql", otherOwner)

			cmd := tc.cmd
			cmd.JSON = true
			var runErr error
			out := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })

			require.EqualError(t, runErr, tc.wantErr)
			assert.Empty(t, out)
			apiErr, ok := errors.AsType[*client.APIError](runErr)
			if tc.wantCode == "" {
				assert.False(t, ok, "a refusal the CLI makes on its own carries no server error")
			} else {
				require.True(t, ok, "the refusal keeps the server's error for --json")
				assert.Equal(t, tc.wantCode, apiErr.ErrorCode)
			}
		})
	}
}
