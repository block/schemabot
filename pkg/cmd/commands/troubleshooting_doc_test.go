package commands

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// Render the examples through the same templates as the commands. The status
// excerpt ends before the changing duration.
func TestTroubleshootingDocCLI(t *testing.T) {
	raw, err := os.ReadFile("../../../docs/troubleshooting.md")
	require.NoError(t, err)
	doc := string(raw)
	setColors(t, false)
	const id, db, env = "apply-example-81", "shipments", "staging"

	status := captureOutput(t, func() {
		templates.WriteProgress(templates.ProgressData{
			ApplyID: id, Database: db, Environment: env, State: state.Apply.Running, StartedAt: "2026-09-10T05:16:44Z",
		})
	})
	lines := strings.Split(status, "\n")
	require.GreaterOrEqual(t, len(lines), 5)

	stop := captureOutput(t, func() {
		templates.WriteStopSuccess(templates.StopData{ApplyID: id, Database: db, Environment: env, StoppedCount: 1})
	})
	// A stop acknowledges the request. Only the stopped status has the
	// engine's deadline. Freeze the clock and time zone for its countdown.
	t.Cleanup(templates.SetPreviewMode())
	setHyperlinks(t, false)
	window := apitypes.ResumeWindow{
		State: apitypes.ResumeWindowOpenAtMost, ResumeBy: ui.NowFunc().Add(26 * time.Hour),
	}
	resume := templates.FormatStoppedStart(window, id, env)
	start := captureOutput(t, func() {
		templates.WriteStartSuccess(templates.StartData{ApplyID: id, Database: db, Environment: env, StartedCount: 1})
	})
	cancel := captureOutput(t, func() {
		templates.WriteCancelPending(templates.CancelPendingData{ApplyID: id, Database: db, Environment: env, CancelledCount: 1})
	})
	refusal, ok := stopUnsupportedRefusal(&client.APIError{ErrorCode: apitypes.ErrCodeStopUnsupportedCancel}, id, env)
	require.True(t, ok)
	firstSentence, _, found := strings.Cut(refusal, ". ")
	require.True(t, found)

	var clear strings.Builder
	require.NoError(t, writeChecksNothingBlockingLine(&clear, &apitypes.ChecksInspectResponse{Environment: env}))
	for _, want := range []string{
		"$ schemabot status " + id + " -e " + env + "\n" + strings.Join(lines[:5], "\n"),
		"$ schemabot stop " + id + " -e " + env + "\n" + strings.TrimSpace(stop),
		"$ schemabot status " + id + " -e " + env + "\n...\n  " + strings.TrimSpace(resume),
		"$ schemabot start " + id + " -e " + env + "\n" + strings.TrimSpace(start),
		strings.TrimSpace(cancel),
		firstSentence + ".",
		strings.TrimSpace(clear.String()),
		troubleshootingChecksExample(t),
	} {
		assert.Truef(t, strings.Contains(doc, want), "docs/troubleshooting.md must include the CLI output:\n%s", want)
	}
}

// The stopped apply's remedy comes from the server. Render it alongside the
// aggregate so a change in which rows need attention also changes the example.
func troubleshootingChecksExample(t *testing.T) string {
	t.Helper()
	const sha = "43da12bb"
	response := &apitypes.ChecksInspectResponse{
		Repo: "acme/store", PullRequest: 412, PRState: "open", HeadSHA: sha, Environment: "staging", ChecksEnabled: true,
		CheckRunsOnHead: []apitypes.InspectedCheckRun{{
			Name: "SchemaBot (staging)", Status: checkstate.StatusInProgress, StartedAt: "2026-09-10T05:16:44Z",
		}},
	}
	for _, check := range []*storage.Check{
		{DatabaseName: checkstate.AggregateSentinel, DatabaseType: checkstate.AggregateSentinel},
		{DatabaseName: "shipments", ApplyID: 81},
	} {
		check.Environment, check.HeadSHA, check.Status = response.Environment, sha, checkstate.StatusInProgress
		var apply *storage.Apply
		if check.ApplyID != 0 {
			apply = &storage.Apply{ApplyIdentifier: "apply-example-81", State: state.Apply.Stopped}
		}
		d := checkstate.Diagnose(check, sha, apply, "", "")
		row := apitypes.InspectedCheck{
			Environment: check.Environment, Database: check.DatabaseName, RecordedSHA: sha, CoversHead: true, Status: check.Status,
			Reason: d.Reason, Blocking: d.Blocking, SelfConverging: d.SelfConverging, Summary: d.Summary, Remedy: d.Remedy,
		}
		if apply != nil {
			row.ApplyIdentifier, row.ApplyState = apply.ApplyIdentifier, apply.State
		}
		response.Rows = append(response.Rows, row)
	}
	var out strings.Builder
	require.NoError(t, renderChecksInspection(&out, response))
	return "$ schemabot checks show acme/store 412 -e staging\n" + strings.TrimSpace(out.String())
}
