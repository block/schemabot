package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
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
			runErr = cmd.Run(g)
		case "stop":
			cmd := StopCmd{ControlFlags: flags, JSON: true}
			runErr = cmd.Run(g)
		case "release":
			cmd := ReleaseCmd{ControlFlags: flags, Watch: true, JSON: true}
			runErr = cmd.Run(g)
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

// A refusal under --json leaves stdout empty and fails the command, so a
// script reading stdout never mistakes a refused command for an acknowledged
// one. A freeze refusal travels in the error rather than as the text template.
func TestControlCommandsPrintNothingOnARefusalInJSON(t *testing.T) {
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
