package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// An operator who stopped a schema change reads the same deadline to resume it
// on the PR comment and in the terminal. The terminal adds the time left,
// because it is drawn again while the change waits; the PR comment is not, so
// it gives the deadline alone. A window an earlier stop recorded is shown on
// neither surface once the change runs again.
func TestResumeWindowReadsTheSameOnEverySurface(t *testing.T) {
	now := time.Date(2026, 6, 19, 9, 30, 0, 0, time.UTC)
	prevNow := nowFunc
	nowFunc = func() time.Time { return now }
	t.Cleanup(func() { nowFunc = prevNow })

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
	assert.Contains(t, cli, "Resume by Sat, Jun 20, 12:00 UTC at the latest (1d 2h left) to pick up where it stopped. After that, its checkpoint expires ("+ui.ResumeWindowDocURL+") and the row copy starts over.")

	pr, cli = render(progress(state.Apply.Running))
	assert.False(t, strings.Contains(pr, "Resume by"), "a running apply shows no window on the PR comment")
	assert.False(t, strings.Contains(cli, "Resume by"), "a running apply shows no window in the terminal")

	closed := progress(state.Apply.Stopped)
	closed.Metadata = apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}.Metadata()
	pr, cli = render(closed)
	assert.Contains(t, pr, "**It can no longer resume.** [Its checkpoint expired]("+ui.ResumeWindowDocURL+"), so starting it again begins the row copy over.\n```\nschemabot start apply-a1b2c3d4e5f6 -e staging\n```")
	assert.Contains(t, cli, "It can no longer resume. Its checkpoint expired ("+ui.ResumeWindowDocURL+"), so starting it again begins the row copy over.")
}
