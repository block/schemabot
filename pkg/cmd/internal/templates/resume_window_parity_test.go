package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// An operator who stopped a schema change reads the same deadline to resume it
// on the PR comment and in the terminal. The terminal gives it in the reader's
// time zone with UTC and the time left beside it, because it runs where its
// reader is and is drawn again while the change waits. The PR comment gives
// UTC alone. A comment drawn after the deadline says the checkpoint expired. A
// window an earlier stop recorded is shown on neither surface once the change
// runs again.
func TestResumeWindowReadsTheSameOnEverySurface(t *testing.T) {
	now := time.Date(2026, 6, 19, 9, 30, 0, 0, time.UTC)
	prevNow, prevPRNow, prevZone := nowFunc, webhooktemplates.NowFunc, ui.LocalZone
	nowFunc = func() time.Time { return now }
	webhooktemplates.NowFunc = func() time.Time { return now }
	ui.LocalZone = func() *time.Location { return time.FixedZone("UTC+8", 8*60*60) }
	t.Cleanup(func() { nowFunc, webhooktemplates.NowFunc, ui.LocalZone = prevNow, prevPRNow, prevZone })

	window := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)}
	progress := func(applyState string) apitypes.ProgressResponse {
		return apitypes.ProgressResponse{
			ApplyID: "apply-a1b2c3d4e5f6", Database: "testapp", Environment: "staging", Engine: "Spirit",
			State: applyState, Metadata: window.Metadata(),
		}
	}
	render := func(resp apitypes.ProgressResponse) (pr, cli string) {
		pr = webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(&resp, "octocat"))
		cli = ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(ParseProgressResponse(&resp)) }), "")
		return pr, cli
	}

	pr, cli := render(progress(state.Apply.Stopped))
	assert.Contains(t, pr, "**Resume by Sat, Jun 20, 12:00 UTC at the latest** to pick up where it stopped. After that, [its checkpoint expires]("+ui.ResumeWindowDocURL+") and the row copy starts over.\n```\nschemabot start apply-a1b2c3d4e5f6 -e staging\n```")
	assert.Contains(t, cli, "Resume by Sat, Jun 20, 20:00 local time at the latest (12:00 UTC, 1d 2h left) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.\n  📖 Docs: "+ui.ResumeWindowDocURL+"\n  schemabot start apply-a1b2c3d4e5f6 -e staging")

	pr, cli = render(progress(state.Apply.Running))
	assert.False(t, strings.Contains(pr, "Resume by"), "a running apply shows no window on the PR comment")
	assert.False(t, strings.Contains(cli, "Resume by"), "a running apply shows no window in the terminal")

	closed := progress(state.Apply.Stopped)
	closed.Metadata = apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}.Metadata()
	pr, cli = render(closed)
	assert.Contains(t, pr, "**It can no longer resume.** [Its checkpoint expired]("+ui.ResumeWindowDocURL+"). Start a new apply to begin the row copy over.\n```\nschemabot apply -e staging\n```")
	assert.Contains(t, cli, "It can no longer resume. Its checkpoint expired. Start a new apply to begin the row copy over.\n  📖 Docs: "+ui.ResumeWindowDocURL)
	assert.NotContains(t, cli, "start apply-a1b2c3d4e5f6", "the terminal offers no start once the checkpoint expired")

	webhooktemplates.NowFunc = func() time.Time { return window.ResumeBy.Add(time.Minute) }
	pr, _ = render(progress(state.Apply.Stopped))
	assert.Contains(t, pr, "**It can no longer resume.** [Its checkpoint expired]("+ui.ResumeWindowDocURL+") at Sat, Jun 20, 12:00 UTC. Start a new apply to begin the row copy over.")
}

// A rollout stopped on two targets starts again with one command, so both
// surfaces give the earlier of the two targets' deadlines above it.
func TestRolloutResumeWindowReadsTheSameOnEverySurface(t *testing.T) {
	now := time.Date(2026, 6, 19, 9, 30, 0, 0, time.UTC)
	prevNow, prevPRNow, prevZone := nowFunc, webhooktemplates.NowFunc, ui.LocalZone
	nowFunc = func() time.Time { return now }
	webhooktemplates.NowFunc = func() time.Time { return now }
	ui.LocalZone = func() *time.Location { return time.UTC }
	t.Cleanup(func() { nowFunc, webhooktemplates.NowFunc, ui.LocalZone = prevNow, prevPRNow, prevZone })

	earlier := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)}
	later := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: time.Date(2026, 6, 22, 12, 0, 0, 0, time.UTC)}
	targets := []struct {
		name   string
		window apitypes.ResumeWindow
	}{{"payments-001", later}, {"payments-002", earlier}}

	resp := apitypes.ProgressResponse{ApplyID: "apply-a1b2c3d4e5f6", Database: "testapp", Environment: "staging", Engine: "Spirit", State: state.Apply.Stopped}
	var ops []presentation.Operation
	var details []*webhooktemplates.ApplyStatusCommentData
	for _, target := range targets {
		resp.Operations = append(resp.Operations, &apitypes.ProgressOperationResponse{
			Deployment: "prod", Target: target.name, State: state.ApplyOperation.Stopped, Metadata: target.window.Metadata(),
			CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt,
		})
		resp.Tables = append(resp.Tables, &apitypes.TableProgressResponse{
			Deployment: "prod", Target: target.name, TableName: "orders", Status: state.Task.Stopped,
		})
		ops = append(ops, presentation.Operation{Deployment: "prod", Target: target.name, State: state.ApplyOperation.Stopped, Parallel: true})
		details = append(details, &webhooktemplates.ApplyStatusCommentData{
			Database: target.name, Environment: "staging", State: state.ApplyOperation.Stopped, ResumeWindow: target.window,
		})
	}

	pr := webhooktemplates.RenderMultiDeploymentApplyComment(webhooktemplates.MultiDeploymentApplyData{
		Model: presentation.Derive(ops), ApplyID: resp.ApplyID, Environment: "staging", Details: details,
	})
	cli := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(ParseProgressResponse(&resp)) }), "")

	assert.Contains(t, pr, "**Resume by Sat, Jun 20, 12:00 UTC** to pick up where it stopped. After that, [its checkpoint expires]("+ui.ResumeWindowDocURL+") and the row copy starts over.\n```\nschemabot start apply-a1b2c3d4e5f6 -e staging\n```")
	assert.Contains(t, cli, "Resume by Sat, Jun 20, 12:00 UTC (1d 2h left) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.\n  📖 Docs: "+ui.ResumeWindowDocURL+"\n  schemabot start apply-a1b2c3d4e5f6 -e staging")
}

// A terminal that takes hyperlinks gets the checkpoint linked in the sentence
// itself, so no docs line follows it.
func TestResumeWindowLinksTheCheckpointWhereTheTerminalTakesHyperlinks(t *testing.T) {
	enableHyperlinks(t)
	link := "\x1b]8;;" + ui.ResumeWindowDocURL + "\x1b\\"

	note := FormatResumeWindow(apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed})
	assert.Contains(t, note, link+"Its checkpoint expired\x1b]8;;\x1b\\")
	assert.NotContains(t, note, "Docs:")
	assert.NotContains(t, note, "\n")
}
