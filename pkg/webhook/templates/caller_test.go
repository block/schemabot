package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCallerMarkdown(t *testing.T) {
	tests := []struct {
		name   string
		caller string
		want   string
	}{
		{"CLI caller names the person and the channel", "cli:armand@laptop.example.local", "`armand` from the CLI"},
		{"CLI email-shaped user shows the local part", "cli:armand@example.com@laptop.local", "`armand` from the CLI"},
		{"CLI caller with no user names the channel", "cli:@laptop.local", "the CLI"},
		{"webhook caller is the GitHub login", "github:octocat@acme/repo#42", "`octocat`"},
		{"GitHub identity is the login", "github:octocat", "`octocat`"},
		{"bare subject is the subject", "operator-a", "`operator-a`"},
		{"email subject drops the domain", "armand@example.com", "`armand`"},
		{"PR lock owner is shown as written", "acme/shop#42", "`acme/shop#42`"},
		{"empty caller renders nothing", "", ""},
		{"a name with a backtick cannot break out of its span", "cli:a`b@host", "`` a`b `` from the CLI"},
		{"a name with line breaks stays on one line", "cli:a\n## heading@host", "`a ## heading` from the CLI"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, CallerMarkdown(tt.caller))
		})
	}

	t.Run("a long name is clamped", func(t *testing.T) {
		got := CallerMarkdown("cli:" + strings.Repeat("x", 500) + "@host")
		assert.Equal(t, "`"+strings.Repeat("x", maxCallerNameRunes-1)+"…` from the CLI", got)
	})
}

// A command run from the CLI is stored as cli:<user>@<host>. Every PR-facing
// template that names the stored caller must name the person and keep the
// workstation out of the comment, which is public on an open source repository.
func TestCallerFacingTemplatesNameThePersonNotTheMachine(t *testing.T) {
	const stored = "cli:armand@workstation-7.example.local"
	renderers := map[string]func(string) string{
		"control rejection": func(c string) string {
			return RenderControlRejections([]ControlRejectionData{{Operation: "stop", Message: "no running schema change", RequestedBy: c}})
		},
		"apply blocked by a CLI lock": func(c string) string {
			return RenderApplyBlockedByOtherPR(ApplyLockConflictData{
				Database: "testapp", DatabaseType: "mysql", Environment: "staging",
				LockOwner: c, LockCreated: time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
			})
		},
		"apply plan lock": func(c string) string {
			return RenderPlanComment(PlanCommentData{Database: "testapp", Environment: "staging", IsLocked: true, LockOwner: c, LockAcquired: "2026-06-04 12:00:00"})
		},
		"rollback blocked by lock": func(c string) string {
			return RenderRollbackBlockedByLock("testapp", "staging", c, "", 0, "", LockedDatabaseApply{})
		},
		"rollback lock not owned": func(c string) string {
			return RenderRollbackLockNotOwned("testapp", "staging", c)
		},
		"rollback lock held after rollback": func(c string) string {
			return RenderRollbackAlreadyRolledBackLockHeld("testapp", "staging", c, "")
		},
	}
	for name, render := range renderers {
		t.Run(name, func(t *testing.T) {
			out := render(stored)
			assert.Contains(t, out, "`armand` from the CLI")
			assert.NotContains(t, out, "workstation")
			assert.NotContains(t, out, "example.local")
			assert.NotContains(t, out, "cli:")
			assert.NotContains(t, out, "armand@")
		})
	}
}
