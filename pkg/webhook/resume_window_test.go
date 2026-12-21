package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// A stop records on the operation how long the stopped schema change can wait
// and still resume. The PR comment, built from storage, states that deadline
// above the start command, so the operator knows how long the copied rows are
// kept without asking anyone. The deadline is far ahead of the real clock the
// comment is drawn with, so it reads as still open.
func TestFormatApplyStatusComment_RendersStoredResumeWindow(t *testing.T) {
	ops := []*storage.ApplyOperation{{
		ID:               1,
		Deployment:       "eu",
		State:            state.ApplyOperation.Stopped,
		ProgressMetadata: `{"resume_window":"open","resume_by":"2099-06-20T12:00:00Z"}`,
	}}
	stopped := runningApply()
	stopped.State = state.Apply.Stopped

	displayByOp := resolveDisplayByOperation(t.Context(), nil, stopped, ops, nil)
	require.Len(t, displayByOp, 1)
	assert.Equal(t, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: time.Date(2099, 6, 20, 12, 0, 0, 0, time.UTC)}, displayByOp[1].ResumeWindow)

	out := formatApplyStatusComment(stopped, ops, false, nil, displayByOp, nil, nil, "", "", nil, 0, 0)
	assert.Contains(t, out, "**Resume by Sat, Jun 20, 12:00 UTC** to pick up where it stopped. After that, [its checkpoint expires]("+ui.ResumeWindowDocURL+") and the row copy starts over.\n")
}
