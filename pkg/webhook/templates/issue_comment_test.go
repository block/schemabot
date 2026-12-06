package templates

import (
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
)

func TestRenderRollbackMissingArguments(t *testing.T) {
	rendered := RenderRollbackMissingArguments()
	assert.Contains(t, rendered, "## Missing Arguments")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e <environment> [-t <tenant>]`")
	assert.Contains(t, rendered, "both an apply ID and the `-e` flag")
}

func TestRenderRollbackMissingEnv(t *testing.T) {
	rendered := RenderRollbackMissingEnv()
	assert.Contains(t, rendered, "## Missing Environment")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e <environment> [-t <tenant>]`")
	assert.Contains(t, rendered, "The `-e` flag is required")
	assert.NotContains(t, rendered, "both an apply ID",
		"missing-env variant should not say both args are missing")
}

func TestRenderUnsupportedAutoConfirm(t *testing.T) {
	rendered := RenderUnsupportedAutoConfirm("apply")
	assert.Contains(t, rendered, "The `-y` flag is not supported for `apply`.")
	assert.Contains(t, rendered, "`-y` belongs to the CLI",
		"an operator who copied the flag from a CLI example is told where it works")
	assert.Contains(t, rendered, "reply with the confirm command it posts",
		"the reply points at the two-step confirm rather than a way around it")
}

func TestRenderUnsupportedDatabaseFlag(t *testing.T) {
	rendered := RenderUnsupportedDatabaseFlag("rollback")
	assert.Equal(t, "The `-d` flag is not supported for `rollback`.", rendered)
}

func TestRenderUnsupportedDatabaseFlagRollbackConfirm(t *testing.T) {
	rendered := RenderUnsupportedDatabaseFlag("rollback-confirm")
	assert.Equal(t, "The `-d` flag is not supported for `rollback-confirm`.", rendered)
}

func TestRenderControlMissingApplyID(t *testing.T) {
	rendered := RenderControlMissingApplyID("", "stop", "")
	assert.Contains(t, rendered, "Missing Apply ID")
	assert.Contains(t, rendered, "Usage: `schemabot stop <apply-id> -e <environment>`")
	assert.Contains(t, rendered, "Use `schemabot status -e ENVIRONMENT` to find the apply ID.")

	// The status lookup is a CLI command, so it starts with the cli name and
	// names the environment the command did; the usage line is the PR-comment
	// command and keeps the bot's trigger word.
	t.Run("cli name and environment", func(t *testing.T) {
		rendered := RenderControlMissingApplyID("acme schemabot", "stop", "staging")
		assert.Contains(t, rendered, "Usage: `schemabot stop <apply-id> -e <environment>`")
		assert.Contains(t, rendered, "Use `acme schemabot status -e staging` to find the apply ID.")
	})
}

func TestRenderStopCommandAccepted(t *testing.T) {
	rendered := RenderStopCommandAccepted(StopCommandAcceptedData{
		ApplyID:      "apply_abc123",
		Environment:  "staging",
		RequestedBy:  "alice",
		StoppedCount: 1,
		SkippedCount: 2,
	})
	assert.Contains(t, rendered, "Stop Request Accepted")
	assert.Contains(t, rendered, "`apply_abc123`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "1 stopped, 2 skipped")
}

func TestRenderStopCommandAcceptedAlreadyRequested(t *testing.T) {
	rendered := RenderStopCommandAccepted(StopCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		Status:      apitypes.ControlStatusAlreadyRequested,
	})
	assert.Contains(t, rendered, "Stop was already requested")
}

// A stop that withdraws a start which had not taken effect says the schema
// change stays stopped and how to resume it, and lists no tasks as stopped,
// since none were.
func TestRenderStopCommandAcceptedStartWithdrawn(t *testing.T) {
	rendered := RenderStopCommandAccepted(StopCommandAcceptedData{
		ApplyID:      "apply_abc123",
		Environment:  "staging",
		RequestedBy:  "alice",
		Status:       apitypes.ControlStatusStartWithdrawn,
		StoppedCount: 2,
	})
	assert.Contains(t, rendered, "Stop Request Accepted")
	assert.Contains(t, rendered, "this stop withdrew it. The schema change stays stopped; start it again to resume.")
	assert.NotContains(t, rendered, "Tables selected for stop")
	assert.NotContains(t, rendered, "SchemaBot will stop this schema change")
}

func TestRenderStartWithdrawn(t *testing.T) {
	assert.Equal(t, "## Start Withdrawn\n\n"+
		"**Apply**: `apply_abc123`\n"+
		"**Environment**: `staging`\n"+
		"**Stopped by**: @alice\n"+
		"\nA stop arrived before the start requested earlier took effect, so the start was withdrawn. The schema change stays stopped; start it again to resume.\n",
		RenderStartWithdrawn(StartWithdrawnData{ApplyID: "apply_abc123", Environment: "staging", StoppedBy: "alice"}))

	anonymous := RenderStartWithdrawn(StartWithdrawnData{ApplyID: "apply_abc123", Environment: "staging"})
	assert.NotContains(t, anonymous, "Stopped by", "a stop whose caller is not a GitHub user names no one")
	assert.Contains(t, anonymous, "so the start was withdrawn")
}

func TestRenderCancelCommandAccepted(t *testing.T) {
	render := func(databaseType string) string {
		return RenderCancelCommandAccepted(CancelCommandAcceptedData{
			ApplyID:        "apply_abc123",
			Environment:    "staging",
			DatabaseType:   databaseType,
			RequestedBy:    "alice",
			CancelledCount: 1,
			SkippedCount:   2,
		})
	}
	rendered := render(storage.DatabaseTypeMySQL)
	assert.Contains(t, rendered, "Cancel Request Accepted")
	assert.Contains(t, rendered, "`apply_abc123`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "1 cancelled, 2 skipped")
	assert.Contains(t, rendered, "SchemaBot will permanently cancel this schema change; status remains available from the PR progress comment or CLI.")
	assert.NotContains(t, rendered, "cannot be interrupted")

	// On PostgreSQL a running step that cannot be interrupted finishes
	// before the cancel lands, and the acknowledgement says so.
	assert.Contains(t, render(storage.DatabaseTypePostgres), "A step that cannot be interrupted finishes first, and no step after it starts")
}

func TestRenderCancelCommandAcceptedAlreadyRequested(t *testing.T) {
	rendered := RenderCancelCommandAccepted(CancelCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		Status:      apitypes.ControlStatusAlreadyRequested,
	})
	assert.Contains(t, rendered, "Cancel was already requested")
}

func TestRenderStartCommandAccepted(t *testing.T) {
	rendered := RenderStartCommandAccepted(StartCommandAcceptedData{
		ApplyID:      "apply_abc123",
		Environment:  "staging",
		RequestedBy:  "alice",
		StartedCount: 1,
		SkippedCount: 2,
	})
	assert.Contains(t, rendered, "Start Request Accepted")
	assert.Contains(t, rendered, "`apply_abc123`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "1 started, 2 skipped")
}

func TestRenderStartCommandAcceptedAlreadyRequested(t *testing.T) {
	rendered := RenderStartCommandAccepted(StartCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		Status:      apitypes.ControlStatusAlreadyRequested,
	})
	assert.Contains(t, rendered, "Start was already requested")
}

// The answer to a start command SchemaBot already handled says where the
// schema change is now and renders only the case that applies. It never
// claims the schema change resumed, since a stop may have withdrawn the start,
// and it offers the start command, carrying the tenant, only when a new start
// would be admitted.
func TestRenderStartCommandAlreadyHandled(t *testing.T) {
	base := StartCommandAlreadyHandledData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		RequestedBy: "alice",
	}
	tests := []struct {
		name   string
		modify func(*StartCommandAlreadyHandledData)
		want   string
	}{
		{
			name: "handled, schema change running",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.ApplyState = "running"
			},
			want: "SchemaBot already handled this start command. The schema change is now `running`; the PR progress comment shows where it is.\n",
		},
		{
			name: "handled, schema change settled",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.ApplyState = "completed"
				d.Settled = true
			},
			want: "SchemaBot already handled this start command. The schema change is now `completed`; the PR progress comment shows how it ended.\n",
		},
		{
			name: "handled, schema change stopped again on a tenanted deployment",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.ApplyState = "stopped"
				d.Startable = true
				d.Tenant = "alpha"
			},
			want: "SchemaBot already handled this start command. The schema change is `stopped`. To start it, comment `schemabot start apply_abc123 -e staging --tenant alpha`.\n",
		},
		{
			name: "failed, schema change still stopped",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.ApplyState = "stopped"
				d.Startable = true
				d.Failed = true
			},
			want: "SchemaBot already handled this start command, and it did not finish successfully. The schema change is `stopped`. To start it, comment `schemabot start apply_abc123 -e staging`.\n",
		},
		{
			name: "failed, schema change settled",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.ApplyState = "failed"
				d.Settled = true
				d.Failed = true
			},
			want: "SchemaBot already handled this start command, and it did not finish successfully. The schema change is now `failed`; the PR progress comment shows how it ended.\n",
		},
		{
			name: "apply could not be read",
			modify: func(d *StartCommandAlreadyHandledData) {
				d.Startable = true
			},
			want: "SchemaBot already handled this start command. The PR progress comment shows where the schema change is.\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := base
			tt.modify(&data)
			rendered := RenderStartCommandAlreadyHandled(data)
			assert.Equal(t, "## Start Already Handled\n\n"+
				"**Apply**: `apply_abc123`\n"+
				"**Environment**: `staging`\n"+
				"**Requested by**: @alice\n\n"+tt.want, rendered)
		})
	}
}

func TestRenderReleaseCommandAccepted(t *testing.T) {
	rendered := RenderReleaseCommandAccepted(ReleaseCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		RequestedBy: "alice",
	})
	assert.Contains(t, rendered, "Release Request Accepted")
	assert.Contains(t, rendered, "`apply_abc123`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "Release request accepted")
}

func TestRenderReleaseCommandAcceptedAlreadyRequested(t *testing.T) {
	rendered := RenderReleaseCommandAccepted(ReleaseCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		Status:      apitypes.ControlStatusAlreadyRequested,
	})
	assert.Contains(t, rendered, "Release was already requested")
}

// The answer to a release command SchemaBot already handled says what is true
// of the rollout now and renders only the case that applies: a released
// rollout that is still running, one that has since ended, a release that did
// not take effect while the rollout is still paused (with the retry, carrying
// the tenant), and one whose rollout is no longer paused (with no retry).
func TestRenderReleaseCommandAlreadyHandled(t *testing.T) {
	t.Run("released, rollout still running", func(t *testing.T) {
		rendered := RenderReleaseCommandAlreadyHandled(ReleaseCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			RequestedBy: "alice",
			Released:    true,
			ApplyState:  "running",
		})
		assert.Contains(t, rendered, "## Release Already Handled")
		assert.Contains(t, rendered, "`apply_abc123`")
		assert.Contains(t, rendered, "`staging`")
		assert.Contains(t, rendered, "@alice")
		assert.Contains(t, rendered, "SchemaBot already handled this release command, and the rollout is released. Its held deployments continue on their own")
		assert.NotContains(t, rendered, "schemabot release", "a release in effect needs no retry")
	})

	t.Run("released, schema change since ended", func(t *testing.T) {
		rendered := RenderReleaseCommandAlreadyHandled(ReleaseCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			Released:    true,
			ApplyState:  "cancelled",
			Terminal:    true,
		})
		assert.Contains(t, rendered, "the rollout was released. The schema change is now `cancelled`; the PR progress comment shows how it ended.")
		assert.NotContains(t, rendered, "continue on their own", "nothing runs on after the schema change ended")
		assert.NotContains(t, rendered, "schemabot release")
	})

	t.Run("did not take effect, rollout still paused", func(t *testing.T) {
		rendered := RenderReleaseCommandAlreadyHandled(ReleaseCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			ApplyState:  "paused",
			Paused:      true,
		})
		assert.Contains(t, rendered, "it did not take effect. The rollout is still paused. To try again, comment `schemabot release apply_abc123 -e staging`.")
		assert.NotContains(t, rendered, "Requested by")
	})

	t.Run("did not take effect, rollout still paused, tenanted deployment", func(t *testing.T) {
		rendered := RenderReleaseCommandAlreadyHandled(ReleaseCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			Tenant:      "alpha",
			ApplyState:  "paused",
			Paused:      true,
		})
		assert.Contains(t, rendered, "comment `schemabot release apply_abc123 -e staging --tenant alpha`", "the retry carries the tenant flag the deployment requires")
	})

	t.Run("did not take effect, rollout no longer paused", func(t *testing.T) {
		rendered := RenderReleaseCommandAlreadyHandled(ReleaseCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			ApplyState:  "stopped",
			Terminal:    true,
		})
		assert.Contains(t, rendered, "it did not take effect. The schema change is now `stopped`, so release no longer applies to it")
		assert.NotContains(t, rendered, "schemabot release", "a retry would be refused for a rollout that is not paused")
	})
}

// A handled cutover command offers a retry only while the schema change still
// waits for its cutover, and the retry carries the deployment's tenant.
func TestRenderCutoverCommandAlreadyHandled(t *testing.T) {
	t.Run("request failed, still waiting for cutover, tenanted deployment", func(t *testing.T) {
		rendered := RenderCutoverCommandAlreadyHandled(CutoverCommandAlreadyHandledData{
			ApplyID:           "apply_abc123",
			Environment:       "staging",
			RequestedBy:       "alice",
			Tenant:            "alpha",
			ApplyState:        "waiting_for_cutover",
			WaitingForCutover: true,
		})
		assert.Contains(t, rendered, "## Cutover Already Handled")
		assert.Contains(t, rendered, "@alice")
		assert.Contains(t, rendered, "comment `schemabot cutover apply_abc123 -e staging --tenant alpha`", "the retry carries the tenant flag the deployment requires")
	})

	t.Run("ran, schema change still running", func(t *testing.T) {
		rendered := RenderCutoverCommandAlreadyHandled(CutoverCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			CutoverRan:  true,
			ApplyState:  "cutting_over",
		})
		assert.Contains(t, rendered, "the cutover ran. The PR progress comment shows where the schema change is now.")
		assert.NotContains(t, rendered, "schemabot cutover", "a cutover that ran needs no retry")
		assert.NotContains(t, rendered, "Requested by")
	})
}

func TestRenderCutoverCommandAccepted(t *testing.T) {
	rendered := RenderCutoverCommandAccepted(CutoverCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		RequestedBy: "alice",
	})
	assert.Contains(t, rendered, "Cutover Request Accepted")
	assert.Contains(t, rendered, "`apply_abc123`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "Cutover request accepted")
}

func TestRenderCutoverCommandAcceptedAlreadyInProgress(t *testing.T) {
	rendered := RenderCutoverCommandAccepted(CutoverCommandAcceptedData{
		ApplyID:     "apply_abc123",
		Environment: "staging",
		Status:      apitypes.ControlStatusAlreadyInProgress,
	})
	assert.Contains(t, rendered, "Cutover is already in progress")
}

// TestRenderResumeSupersededProgressComment verifies the frozen body written
// over an old progress comment after a resume: it links the successor comment
// and folds the final pre-stop progress into a details block so the record
// stays on the PR without looking live.
func TestRenderResumeSupersededProgressComment(t *testing.T) {
	rendered := RenderResumeSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: "## Schema Change Progress\n\nStopped at 21%",
	})
	assert.True(t, strings.HasPrefix(rendered,
		"Progress before the stop — the schema change resumed in [a new progress comment](https://github.com/acme/testapp/pull/42#issuecomment-2222222222).\n\n"),
		"the headline names the period the comment covered before the resume that ended it: %s", rendered)
	assert.Contains(t, rendered, "<details>")
	assert.Contains(t, rendered, "<summary>Progress before the stop</summary>")
	assert.Contains(t, rendered, "Stopped at 21%",
		"the superseded body is preserved inside the fold")
}

// TestRenderCutoverCommandSupersededProgressComment verifies the frozen body
// written over a deferred apply's progress comment once the operator's cutover
// takes effect: it links the successor comment and folds the
// waiting-for-cutover rendering, cutover command and all, into a details block
// so it stays on the PR as a record without reading as a live prompt.
func TestRenderCutoverCommandSupersededProgressComment(t *testing.T) {
	rendered := RenderCutoverCommandSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: "## Schema Change Status — Production\n\n**Status**: Waiting for Cutover",
	})
	assert.True(t, strings.HasPrefix(rendered,
		"Progress before the cutover — the cutover is tracked in [a new progress comment](https://github.com/acme/testapp/pull/42#issuecomment-2222222222).\n\n"), rendered)
	assert.Contains(t, rendered, "<details>\n<summary>Progress before the cutover</summary>\n\n## Schema Change Status — Production\n\n**Status**: Waiting for Cutover\n\n</details>\n")
}

// TestRenderSupersededProgressComment verifies the frozen body written over a
// progress comment when the superseding rotation is no longer known: it links
// the successor comment and folds the final progress into a details block
// without claiming a specific rotation caused it.
func TestRenderSupersededProgressComment(t *testing.T) {
	rendered := RenderSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: "## Schema Change Progress\n\nStopped at 21%",
	})
	assert.Contains(t, rendered, "Progress comment superseded")
	assert.Contains(t, rendered, "https://github.com/acme/testapp/pull/42#issuecomment-2222222222")
	assert.Contains(t, rendered, "<details>")
	assert.Contains(t, rendered, "<summary>Earlier progress</summary>")
	assert.Contains(t, rendered, "Stopped at 21%",
		"the superseded body is preserved inside the fold")
	assert.NotContains(t, rendered, "resumed",
		"the generic fold does not claim a resume caused it")
}

// TestIsFrozenByEarlierRelease verifies the check that finishes a freeze an
// earlier release owed: it accepts every frozen body those releases wrote — so
// finishing the freeze never folds a frozen body inside a second fold — and
// rejects live bodies, including ones that open with the same words as a
// prefix, so a comment that still needs folding is never skipped.
func TestIsFrozenByEarlierRelease(t *testing.T) {
	for _, prefix := range earlierReleaseFrozenPrefixes {
		body := renderSupersededFold(prefix+" — progress continues in", "Earlier progress",
			"acme/testapp", 42, 1, "old")
		assert.Truef(t, IsFrozenByEarlierRelease(body),
			"a body an earlier release froze under %q is recognized as frozen", prefix)
	}

	generic := RenderSupersededProgressComment(SupersededProgressData{
		Repo: "acme/testapp", PR: 42, NewCommentID: 1, PreviousBody: "old",
	})
	assert.True(t, IsFrozenByEarlierRelease(generic),
		"the generic fold the current release still writes is recognized as frozen")

	live := map[string]string{
		"progress body":            "## Schema Change Status — Staging",
		"cutover-complete wording": "Cutover complete — the schema change is finalizing.",
		"cutover-started wording":  "Cutover started by the operator.",
		"reverting wording":        "Schema change reverting — see the table below.",
		"skip-revert wording":      "Revert skipped by the operator.",
	}
	for name, body := range live {
		assert.Falsef(t, IsFrozenByEarlierRelease(body),
			"a live %s is not frozen", name)
	}
}

func TestRenderRevertCommandAccepted(t *testing.T) {
	rendered := RenderRevertCommandAccepted(RevertCommandAcceptedData{
		ApplyID:     "apply-957642f96d634694",
		Environment: "staging",
		RequestedBy: "alice",
	})
	assert.Contains(t, rendered, "Revert Request Accepted")
	assert.Contains(t, rendered, "`apply-957642f96d634694`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "@alice")
	assert.Contains(t, rendered, "SchemaBot will undo this schema change")
}

// A handled revert or skip-revert command offers a retry only while the
// schema change is still in its revert window, and the retry carries the
// deployment's tenant.
func TestRenderRevertWindowCommandAlreadyHandled(t *testing.T) {
	t.Run("revert did not take effect, still in the revert window, tenanted deployment", func(t *testing.T) {
		rendered := RenderRevertCommandAlreadyHandled(RevertWindowCommandAlreadyHandledData{
			ApplyID:        "apply_abc123",
			Environment:    "staging",
			RequestedBy:    "alice",
			Tenant:         "alpha",
			ApplyState:     "revert_window",
			InRevertWindow: true,
		})
		assert.Contains(t, rendered, "## Revert Already Handled")
		assert.Contains(t, rendered, "@alice")
		assert.Contains(t, rendered, "comment `schemabot revert apply_abc123 -e staging --tenant alpha`", "the retry carries the tenant flag the deployment requires")
	})

	t.Run("skip-revert ran, schema change ended", func(t *testing.T) {
		rendered := RenderSkipRevertCommandAlreadyHandled(RevertWindowCommandAlreadyHandledData{
			ApplyID:     "apply_abc123",
			Environment: "staging",
			Ran:         true,
			ApplyState:  "completed",
			Terminal:    true,
		})
		assert.Contains(t, rendered, "## Skip-Revert Already Handled")
		assert.Contains(t, rendered, "SchemaBot already handled this skip-revert command, and the skip-revert ran. The schema change is now `completed`; the PR progress comment shows how it ended.")
		assert.NotContains(t, rendered, "schemabot skip-revert", "a skip-revert that ran needs no retry")
		assert.NotContains(t, rendered, "Requested by")
	})
}
