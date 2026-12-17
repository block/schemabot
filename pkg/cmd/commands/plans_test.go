package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// The list-plans command lists stored plans by default and shows one plan's
// full content when a plan ID is given, mirroring how status takes an
// optional apply ID.
func TestPlansCmdParsesListFiltersAndPlanID(t *testing.T) {
	var cli struct {
		Plans PlansCmd `cmd:"" name:"list-plans"`
	}
	parser, err := kong.New(&cli)
	require.NoError(t, err)

	_, err = parser.Parse([]string{"list-plans", "-e", "staging", "-d", "orders", "--repository", "org/repo", "--pr", "42", "--last", "24h", "-n", "50"})
	require.NoError(t, err)
	assert.Empty(t, cli.Plans.PlanIDArg)
	assert.Equal(t, "staging", cli.Plans.Environment)
	assert.Equal(t, "orders", cli.Plans.Database)
	assert.Equal(t, "org/repo", cli.Plans.Repository)
	assert.Equal(t, 42, cli.Plans.PR)
	assert.Equal(t, "24h", cli.Plans.Last)
	assert.Equal(t, 50, cli.Plans.Limit)

	_, err = parser.Parse([]string{"list-plans", "plan-1784327902264169990"})
	require.NoError(t, err)
	assert.Equal(t, "plan-1784327902264169990", cli.Plans.PlanIDArg)

	// The hint a PR comment prints names the plan's environment ahead of the
	// plan ID, so the two parse together.
	cli.Plans = PlansCmd{}
	_, err = parser.Parse([]string{"list-plans", "-e", "staging", "plan_abc"})
	require.NoError(t, err)
	assert.Equal(t, "plan_abc", cli.Plans.PlanIDArg)
	assert.Equal(t, "staging", cli.Plans.Environment)
}

// A stored plan shown with -e must belong to that environment: a hint pasted
// against the wrong environment is refused, naming the plan's own, rather
// than showing another environment's plan as if it were the requested one.
func TestCheckStoredPlanEnvironment(t *testing.T) {
	plan := &apitypes.StoredPlanResponse{PlanSummaryResponse: apitypes.PlanSummaryResponse{PlanID: "plan_abc", Environment: "staging"}}

	require.NoError(t, checkStoredPlanEnvironment(plan, "staging"))
	require.NoError(t, checkStoredPlanEnvironment(plan, ""), "no -e accepts the plan whatever its environment")
	require.NoError(t, checkStoredPlanEnvironment(plan, "Staging"), "-e matches the stored environment in any case, as the list filter does")
	require.NoError(t, checkStoredPlanEnvironment(plan, "STAGING"), "-e is folded the way storage folds the environment on write")

	err := checkStoredPlanEnvironment(plan, "production")
	require.Error(t, err)
	assert.Equal(t, `plan plan_abc was made for environment "staging", not "production"; rerun with -e staging`, err.Error())
}

// setHyperlinks pins the terminal hyperlink detection for the test, so
// assertions on linked or plain sources don't depend on where the test runs.
func setHyperlinks(t *testing.T, on bool) {
	t.Helper()
	prev := ui.Hyperlinks
	ui.Hyperlinks = on
	t.Cleanup(func() { ui.Hyperlinks = prev })
}

// A plan's source renders like the status list's: the full PR URL off a
// terminal, the repository alone without a PR, and "ad-hoc" without either.
func TestPlanSource(t *testing.T) {
	setHyperlinks(t, false)
	assert.Equal(t, "https://github.com/org/repo/pull/42", planSource(&apitypes.PlanSummaryResponse{Repository: "org/repo", PullRequest: 42}))
	assert.Equal(t, "org/repo", planSource(&apitypes.PlanSummaryResponse{Repository: "org/repo"}))
	assert.Equal(t, "ad-hoc", planSource(&apitypes.PlanSummaryResponse{}))
}

// A stored plan's repository and head SHA are whatever the caller that asked
// for the plan sent, and another operator reads them when listing plans or
// showing one. Neither reaches the terminal with its escape sequences, and
// neither can add a line under the one it is printed on.
func TestStoredPlanProvenanceDropsTerminalEscapes(t *testing.T) {
	setHyperlinks(t, false)

	t.Run("the source of a plan with no PR", func(t *testing.T) {
		assert.Equal(t, "acme/shop"+terminalAttackCleaned,
			planSource(&apitypes.PlanSummaryResponse{Repository: "acme/shop" + lineBreakAttack}))
	})

	t.Run("the source of a plan with a PR", func(t *testing.T) {
		assert.Equal(t, "https://github.com/acme/shop"+terminalAttackCleaned+"/pull/42",
			planSource(&apitypes.PlanSummaryResponse{Repository: "acme/shop" + lineBreakAttack, PullRequest: 42}))
	})

	t.Run("the header of a shown plan", func(t *testing.T) {
		response := apitypes.StoredPlanResponse{
			PlanSummaryResponse: apitypes.PlanSummaryResponse{
				PlanID: "plan-1", Database: "orders", DatabaseType: "mysql", Environment: "staging",
				Repository: "acme/shop" + lineBreakAttack, HeadSHA: "abc123" + lineBreakAttack,
				CreatedAt: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC),
			},
			Plan: &apitypes.PlanResponse{},
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(response))
		}))
		t.Cleanup(server.Close)

		var err error
		output := captureOutput(t, func() {
			err = showStoredPlan(server.URL, "plan-1", "", false)
		})
		require.NoError(t, err)

		assert.Contains(t, output, "plan-1\n"+
			"  Database:    orders (mysql)\n"+
			"  Environment: staging\n"+
			"  Source:      acme/shop"+terminalAttackCleaned+"\n"+
			"  Head SHA:    abc123"+terminalAttackCleaned+"\n"+
			"  Created:     2026-03-04T05:06:07Z\n"+
			"\n")
		assert.NotContains(t, output, "\x1b", "the plan has no changes, so nothing in the output is colored")
	})
}

// On an interactive terminal the plan's PR provenance renders as the short
// "owner/repo#pr" hyperlinked to the PR, matching the status list's source
// column; sources without a PR are unaffected.
func TestPlanSourceHyperlinked(t *testing.T) {
	setHyperlinks(t, true)

	assert.Equal(t,
		"\x1b]8;;https://github.com/org/repo/pull/42\x1b\\org/repo#42\x1b]8;;\x1b\\",
		planSource(&apitypes.PlanSummaryResponse{Repository: "org/repo", PullRequest: 42}))
	assert.Equal(t, "org/repo", planSource(&apitypes.PlanSummaryResponse{Repository: "org/repo"}))
	assert.Equal(t, "ad-hoc", planSource(&apitypes.PlanSummaryResponse{}))
}

func TestPlanChangeSummary(t *testing.T) {
	tests := []struct {
		name    string
		summary *apitypes.PlanSummaryResponse
		want    string
	}{
		{
			name:    "no changes",
			summary: &apitypes.PlanSummaryResponse{},
			want:    "no changes",
		},
		{
			name:    "single change",
			summary: &apitypes.PlanSummaryResponse{ChangeCounts: map[string]int{"alter": 1}},
			want:    "1 alter",
		},
		{
			name:    "rollback that only restores tables",
			summary: &apitypes.PlanSummaryResponse{RestoreCount: 2},
			want:    "2 restore",
		},
		{
			name: "mixed operations in lifecycle order",
			summary: &apitypes.PlanSummaryResponse{
				ChangeCounts: map[string]int{"drop": 1, "create": 1, "alter": 2, "create_index": 1},
			},
			want: "1 create, 2 alter, 1 drop, 1 create_index",
		},
		{
			name: "unsafe and blocked flagged",
			summary: &apitypes.PlanSummaryResponse{
				ChangeCounts: map[string]int{"alter": 3},
				UnsafeCount:  1,
				BlockedCount: 2,
			},
			want: "3 alter · ⚠️ · ⛔ 2",
		},
		{
			name:    "vschema-only plan is not a no-change plan",
			summary: &apitypes.PlanSummaryResponse{VSchemaChangeCount: 1},
			want:    "1 vschema",
		},
		{
			name:    "finalize-only plan is not a no-change plan",
			summary: &apitypes.PlanSummaryResponse{FinalizeCount: 2},
			want:    "2 finalize",
		},
		{
			name:    "finalize-only namespace beside another namespace's table change",
			summary: &apitypes.PlanSummaryResponse{ChangeCounts: map[string]int{"create": 1}, FinalizeCount: 1},
			want:    "1 create · 1 finalize",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, planChangeSummary(tc.summary))
		})
	}
}
