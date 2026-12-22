package webhook

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/storage"
)

func TestComputeAggregate(t *testing.T) {
	tests := []struct {
		name           string
		checks         []*storage.Check
		wantConclusion string
		wantStatus     string
	}{
		{
			name: "all success",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
			},
			wantConclusion: checkConclusionSuccess,
			wantStatus:     checkStatusCompleted,
		},
		{
			name: "any failure dominates",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
				{Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
				{Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired},
			},
			wantConclusion: checkConclusionFailure,
			wantStatus:     checkStatusCompleted,
		},
		{
			name: "action_required when no failure",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
				{Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired},
			},
			wantConclusion: checkConclusionActionRequired,
			wantStatus:     checkStatusCompleted,
		},
		{
			name: "in_progress takes priority over conclusions",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
				{Status: checkStatusInProgress, Conclusion: ""},
				{Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
			},
			wantConclusion: "", // in_progress has no conclusion
			wantStatus:     checkStatusInProgress,
		},
		{
			name: "single check success",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
			},
			wantConclusion: checkConclusionSuccess,
			wantStatus:     checkStatusCompleted,
		},
		{
			name: "single check action_required",
			checks: []*storage.Check{
				{Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired},
			},
			wantConclusion: checkConclusionActionRequired,
			wantStatus:     checkStatusCompleted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conclusion, status := computeAggregate(tt.checks, nil)
			assert.Equal(t, tt.wantConclusion, conclusion)
			assert.Equal(t, tt.wantStatus, status)
		})
	}
}

func TestValidateRequestedDatabaseEnvironmentUsesServerConfig(t *testing.T) {
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		Databases: map[string]api.DatabaseConfig{
			"orders": {
				Environments: map[string]api.EnvironmentConfig{
					"production": {Deployment: "default", Target: "orders"},
				},
			},
		},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })
	h := &Handler{service: service}

	assert.NoError(t, h.validateRequestedDatabaseEnvironment("orders", "production"))
	assert.NoError(t, h.validateRequestedDatabaseEnvironment("orders", ""))

	err := h.validateRequestedDatabaseEnvironment("orders", "staging")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `database "orders" environment "staging" is not configured on this server`)

	err = h.validateRequestedDatabaseEnvironment("payments", "production")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `database "payments" is not configured on this server`)
}

func TestIsAggregateCheck(t *testing.T) {
	t.Run("global aggregate", func(t *testing.T) {
		aggregate := &storage.Check{
			Environment:  aggregateSentinel,
			DatabaseType: aggregateSentinel,
			DatabaseName: aggregateSentinel,
		}
		require.True(t, isAggregateCheck(aggregate))
	})

	t.Run("per-environment aggregate", func(t *testing.T) {
		aggregate := &storage.Check{
			Environment:  "staging",
			DatabaseType: aggregateSentinel,
			DatabaseName: aggregateSentinel,
		}
		require.True(t, isAggregateCheck(aggregate))
	})

	t.Run("per-database check", func(t *testing.T) {
		perDB := &storage.Check{
			Environment:  "staging",
			DatabaseType: "mysql",
			DatabaseName: "orders",
		}
		require.False(t, isAggregateCheck(perDB))
	})
}

func TestAggregateSummary(t *testing.T) {
	checks := []*storage.Check{
		{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true, ChangeSummary: "5 creates, 3 alters"},
		{DatabaseName: "users", DatabaseType: "vitess", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, ChangeSummary: "1 drop · 2 vschema updates"},
	}

	title, summary := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")

	assert.Contains(t, title, "1 apply pending")
	// The rows span staging and production, so the global aggregate table adds an
	// Environment column and renders both environment names.
	assert.Contains(t, summary, "| Database | Environment | Type | Change | Status |")
	assert.Contains(t, summary, "staging")
	assert.Contains(t, summary, "production")
	assert.Contains(t, summary, "`orders`")
	assert.Contains(t, summary, "`users`")
	assert.Contains(t, summary, "mysql")
	assert.Contains(t, summary, "vitess")
	assert.Contains(t, summary, "5 creates, 3 alters")
	assert.Contains(t, summary, "1 drop · 2 vschema updates")
	assert.Contains(t, summary, "Applied")
	assert.Contains(t, summary, "Pending")
}

// A per-environment aggregate contains a single environment, so the Database
// table omits the Environment column. The global aggregate that folds multiple
// environments adds the column so same-named databases are unambiguous.
func TestRenderDatabaseSection_EnvironmentColumn(t *testing.T) {
	t.Run("single environment omits the column", func(t *testing.T) {
		checks := []*storage.Check{
			{DatabaseName: "orders", DatabaseType: "mysql", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true, ChangeSummary: "2 creates"},
			{DatabaseName: "users", DatabaseType: "vitess", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true, ChangeSummary: "1 alter"},
		}
		section := renderDatabaseSection(checks, maxCheckRunTextLength, nil, nil)
		assert.Contains(t, section, "| Database | Type | Change | Status |")
		assert.NotContains(t, section, "Environment")
	})

	t.Run("multiple environments add the column", func(t *testing.T) {
		checks := []*storage.Check{
			{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true, ChangeSummary: "2 creates"},
			{DatabaseName: "orders", DatabaseType: "mysql", Environment: "production", Status: checkStatusInProgress, ChangeSummary: "2 creates"},
		}
		section := renderDatabaseSection(checks, maxCheckRunTextLength, nil, nil)
		assert.Contains(t, section, "| Database | Environment | Type | Change | Status |")
		assert.Contains(t, section, "| `orders` | staging | mysql |")
		assert.Contains(t, section, "| `orders` | production | mysql |")
	})
}

// When the leader gates on participant deployments, their folded outcomes render
// in a separate "Tenant deployments" section, keyed by tenant, distinct from the
// leader's own per-database rows.
func TestAggregateSummary_WithParticipants(t *testing.T) {
	checks := []*storage.Check{
		{DatabaseType: "mysql", DatabaseName: "orders", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true, ChangeSummary: "2 creates"},
		{DatabaseType: aggregateSentinel, DatabaseName: "tenant-b", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired},
		{DatabaseType: aggregateSentinel, DatabaseName: "tenant-c", Environment: "production", Status: checkStatusInProgress},
	}

	_, summary := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")

	dbSection, tenantSection, found := strings.Cut(summary, "**Tenant deployments**")
	require.True(t, found, "summary has a Tenant deployments section")

	// The leader's own database renders in the Database section with its type and
	// change summary; participants do not.
	assert.Contains(t, dbSection, "| Database | Type | Change | Status |")
	assert.Contains(t, dbSection, "`orders`")
	assert.Contains(t, dbSection, "mysql")
	assert.Contains(t, dbSection, "2 creates")
	assert.NotContains(t, dbSection, "tenant-b", "participants must not appear in the Database section")
	assert.NotContains(t, dbSection, "tenant-c")

	// Participants render in their own tenant-keyed section.
	assert.Contains(t, tenantSection, "| Tenant | Status |")
	assert.Contains(t, tenantSection, "`tenant-b`")
	assert.Contains(t, tenantSection, "`tenant-c`")
}

// When the blocking rows are tenant deployments' folded checks, the leader's
// title says "tenant applies" — a bare "apply pending" reads as the leader's
// own work when the pending applies actually belong to the tenants.
func TestAggregateSummary_TenantApplyTitles(t *testing.T) {
	tenantPending := func(tenant string) *storage.Check {
		return &storage.Check{
			DatabaseType: aggregateSentinel,
			DatabaseName: tenant,
			Environment:  "production",
			Status:       checkStatusCompleted,
			Conclusion:   checkConclusionActionRequired,
		}
	}

	t.Run("all pending rows are tenant folds", func(t *testing.T) {
		checks := []*storage.Check{
			tenantPending("tenant-a"),
			tenantPending("tenant-b"),
			tenantPending("tenant-c"),
		}
		title, _ := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")
		assert.Equal(t, "3 tenant applies pending", title)
	})

	t.Run("single tenant fold pending", func(t *testing.T) {
		checks := []*storage.Check{
			tenantPending("tenant-a"),
			{DatabaseType: aggregateSentinel, DatabaseName: "tenant-b", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
		}
		title, _ := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")
		assert.Equal(t, "1 tenant apply pending", title)
	})

	t.Run("own and tenant applies pending", func(t *testing.T) {
		checks := []*storage.Check{
			{DatabaseName: "orders", DatabaseType: "mysql", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, ChangeSummary: "1 alter"},
			tenantPending("tenant-a"),
		}
		title, _ := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")
		assert.Equal(t, "2 applies pending (1 tenant)", title)
	})

	// A participant whose Check Run could not be read blocks the aggregate,
	// but it is a reporting gap, not a pending apply — the title must surface
	// it separately instead of folding it into the tenant-apply count.
	t.Run("unresolved participant is not counted as a pending apply", func(t *testing.T) {
		unresolvedRow := tenantPending("tenant-b")
		unresolvedRow.BlockingReason = participantUnresolvedBlockingReason
		checks := []*storage.Check{
			tenantPending("tenant-a"),
			unresolvedRow,
		}
		title, _ := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")
		assert.Equal(t, "1 apply pending, 1 participant has not reported", title)
	})

	t.Run("own applies and unresolved participants surface both counts", func(t *testing.T) {
		unresolvedB := tenantPending("tenant-b")
		unresolvedB.BlockingReason = participantUnresolvedBlockingReason
		unresolvedC := tenantPending("tenant-c")
		unresolvedC.BlockingReason = participantUnresolvedBlockingReason
		checks := []*storage.Check{
			{DatabaseName: "orders", DatabaseType: "mysql", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, ChangeSummary: "1 alter"},
			tenantPending("tenant-a"),
			unresolvedB,
			unresolvedC,
		}
		title, _ := aggregateSummary(checks, checkConclusionActionRequired, nil, nil, "")
		assert.Equal(t, "2 applies pending, 2 participants have not reported", title)
	})
}

// A stopped apply keeps its stored check in progress, but the PR is waiting on
// an operator to start or cancel it — not on work. When only stopped applies
// hold the aggregate, it concludes action_required, still blocking merge, and
// the title says the applies are stopped; a reader shown a running check would
// watch for progress that will never arrive. A stopped apply alongside running
// work keeps the aggregate in progress.
func TestAggregateFold_StoppedApplies(t *testing.T) {
	running := &storage.Check{
		DatabaseName: "orders", DatabaseType: "mysql", Environment: "production",
		ApplyID: 11, Status: checkStatusInProgress, HasChanges: true,
	}
	stoppedOrders := &storage.Check{
		DatabaseName: "orders", DatabaseType: "mysql", Environment: "production",
		ApplyID: 22, Status: checkStatusInProgress, HasChanges: true,
	}
	stoppedLedger := &storage.Check{
		DatabaseName: "ledger", DatabaseType: "mysql", Environment: "production",
		ApplyID: 33, Status: checkStatusInProgress, HasChanges: true,
	}
	pendingUsers := &storage.Check{
		DatabaseName: "users", DatabaseType: "mysql", Environment: "production",
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true,
	}
	failedUsers := &storage.Check{
		DatabaseName: "users", DatabaseType: "mysql", Environment: "production",
		ApplyID: 34, Status: checkStatusCompleted, Conclusion: checkConclusionFailure, HasChanges: true,
	}
	stopped := stoppedApplyIDs{22: true, 33: true}

	fold := func(checks ...*storage.Check) (conclusion, status, title, summary string) {
		conclusion, status = computeAggregate(checks, stopped)
		title, summary = aggregateSummary(checks, conclusion, stopped, nil, "")
		return conclusion, status, title, summary
	}

	t.Run("the only in-flight apply is stopped", func(t *testing.T) {
		conclusion, status, title, _ := fold(stoppedOrders)
		assert.Equal(t, checkStatusCompleted, status)
		assert.Equal(t, checkConclusionActionRequired, conclusion)
		assert.Equal(t, "1 apply stopped", title)
	})

	t.Run("every in-flight apply is stopped", func(t *testing.T) {
		conclusion, status, title, _ := fold(stoppedOrders, stoppedLedger)
		assert.Equal(t, checkStatusCompleted, status)
		assert.Equal(t, checkConclusionActionRequired, conclusion)
		assert.Equal(t, "2 applies stopped", title)
	})

	t.Run("a stopped apply alongside a pending one", func(t *testing.T) {
		conclusion, status, title, _ := fold(stoppedLedger, pendingUsers)
		assert.Equal(t, checkStatusCompleted, status)
		assert.Equal(t, checkConclusionActionRequired, conclusion)
		assert.Equal(t, "1 apply pending (1 stopped)", title)
	})

	t.Run("a failed apply outranks a stopped one", func(t *testing.T) {
		conclusion, status, title, _ := fold(stoppedLedger, failedUsers)
		assert.Equal(t, checkStatusCompleted, status)
		assert.Equal(t, checkConclusionFailure, conclusion)
		assert.Equal(t, "Apply failed", title)
	})

	// The stopped row is waiting on an operator, not failed, so the only
	// failure is the plan: the title names it and the table still lists the
	// stopped apply.
	t.Run("a failed plan beside a stopped apply", func(t *testing.T) {
		failedPlan := &storage.Check{
			DatabaseName: "users", DatabaseType: "mysql", Environment: "production",
			Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
		}
		conclusion, status, title, summary := fold(stoppedLedger, failedPlan)
		assert.Equal(t, checkStatusCompleted, status)
		assert.Equal(t, checkConclusionFailure, conclusion)
		assert.Equal(t, "Plan failed", title)
		assert.Contains(t, summary, "ledger", "the table still lists the stopped apply")
	})

	t.Run("a stopped apply alongside one still running", func(t *testing.T) {
		conclusion, status, title, _ := fold(running, stoppedLedger)
		assert.Equal(t, checkStatusInProgress, status)
		assert.Empty(t, conclusion)
		assert.Equal(t, "Apply in progress (1 stopped)", title)
	})

	t.Run("the table row agrees with the title", func(t *testing.T) {
		_, _, _, summary := fold(running, stoppedLedger)
		assert.Contains(t, summary, "| `ledger` | mysql | — | Stopped |")
		assert.Contains(t, summary, "| `orders` | mysql | — | In progress |")
	})

	t.Run("nothing stopped keeps the state-agnostic title", func(t *testing.T) {
		conclusion, status, title, _ := fold(running)
		assert.Equal(t, checkStatusInProgress, status)
		assert.Empty(t, conclusion)
		assert.Equal(t, "Apply in progress", title)
	})

	// An unresolvable set (a storage read failed) keeps the aggregate in
	// progress: it still blocks merge, and nothing claims the apply is stopped.
	t.Run("unknown apply states keep the aggregate in progress", func(t *testing.T) {
		checks := []*storage.Check{stoppedOrders, stoppedLedger}
		conclusion, status := computeAggregate(checks, nil)
		title, _ := aggregateSummary(checks, conclusion, nil, nil, "")
		assert.Equal(t, checkStatusInProgress, status)
		assert.Empty(t, conclusion)
		assert.Equal(t, "Apply in progress", title)
	})
}

// Resolving stopped applies costs a storage read, and only an in-progress
// apply-owned row can be held open by one. Folds run on every webhook event, so
// a fold with no such row must not pay for a set it would never consult.
func TestAnyApplyOwnedInProgress(t *testing.T) {
	t.Run("in-progress row owned by an apply", func(t *testing.T) {
		assert.True(t, anyApplyOwnedInProgress([]*storage.Check{
			{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
			{Status: checkStatusInProgress, ApplyID: 7},
		}))
	})

	// A plan-only row waiting on results has no apply to be stopped.
	t.Run("in-progress row no apply owns", func(t *testing.T) {
		assert.False(t, anyApplyOwnedInProgress([]*storage.Check{
			{Status: checkStatusInProgress},
		}))
	})

	// An apply that has finished cannot be stopped, whatever the row remembers.
	t.Run("completed row that still names an apply", func(t *testing.T) {
		assert.False(t, anyApplyOwnedInProgress([]*storage.Check{
			{Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, ApplyID: 7},
		}))
	})

	t.Run("no contributions", func(t *testing.T) {
		assert.False(t, anyApplyOwnedInProgress(nil))
	})
}

// Participant gating is the key information, so the Tenant deployments section
// must survive even when the leader has so many per-database checks that the
// Database section truncates.
func TestAggregateSummary_TenantSectionSurvivesDatabaseTruncation(t *testing.T) {
	var checks []*storage.Check
	for range 6000 {
		checks = append(checks, &storage.Check{
			DatabaseType: "mysql", DatabaseName: "orders", Environment: "production",
			Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired,
		})
	}
	checks = append(checks, &storage.Check{
		DatabaseType: aggregateSentinel, DatabaseName: "tenant-b", Environment: "production",
		Status: checkStatusInProgress,
	})

	_, summary := aggregateSummary(checks, checkStatusInProgress, nil, nil, "")

	assert.Less(t, len(summary), maxCheckRunTextLength, "summary stays under the Check Run limit")
	assert.Contains(t, summary, "more check(s)", "the Database section truncates")
	assert.Contains(t, summary, "**Tenant deployments**", "the tenant section is not dropped")
	assert.Contains(t, summary, "`tenant-b`", "the participant still appears despite database truncation")
}

// A failed rollout across thousands of databases still fits the Check Run:
// the remedy is bounded and the table makes room for it, so GitHub accepts the
// publish and the failure is shown rather than the older blocking run.
func TestAggregateSummary_FailedApplyRemedySurvivesDatabaseTruncation(t *testing.T) {
	var checks []*storage.Check
	for i := range 6000 {
		checks = append(checks, &storage.Check{
			DatabaseType: "mysql", DatabaseName: fmt.Sprintf("orders_%04d", i), Environment: "production",
			ApplyID: int64(i + 1), Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
		})
	}

	_, summary := aggregateSummary(checks, checkConclusionFailure, nil, nil, "payments")

	assert.Less(t, len(summary), maxCheckRunTextLength, "summary stays under the Check Run limit")
	assert.Contains(t, summary, "more check(s)", "the Database section truncates")
	assert.Contains(t, summary, "**To clear this:** Once the apply has settled", "the remedy is not dropped")
	assert.Contains(t, summary, "`schemabot plan -e production -d orders_0000 --tenant payments`")
	assert.Regexp(t, `Plan the other \d+ failed databases in the table the same way\.\n$`, summary)
}

func TestOtherFailedDatabasesCountsWhatTheRemedyLeftOut(t *testing.T) {
	assert.Empty(t, otherFailedDatabases(0))
	assert.Equal(t, " Plan the other failed database in the table the same way.", otherFailedDatabases(1))
	assert.Equal(t, " Plan the other 2 failed databases in the table the same way.", otherFailedDatabases(2))
}

func TestAggregateSummary_AllSuccess(t *testing.T) {
	checks := []*storage.Check{
		{DatabaseName: "orders", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true},
		{DatabaseName: "orders", Environment: "production", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, HasChanges: true},
	}

	title, _ := aggregateSummary(checks, checkConclusionSuccess, nil, nil, "")
	assert.Equal(t, "All applies complete", title)
}

func TestAggregateSummary_AllUpToDate(t *testing.T) {
	checks := []*storage.Check{
		{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
		{DatabaseName: "users", DatabaseType: "mysql", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
	}

	title, summary := aggregateSummary(checks, checkConclusionSuccess, nil, nil, "")

	assert.Equal(t, "Schema up to date", title)
	assert.Contains(t, summary, "| Database | Type | Change | Status |")
	assert.Contains(t, summary, "Up to date")
	assert.Contains(t, summary, "—", "an up-to-date database has no change summary and renders an em dash")
	assert.NotContains(t, summary, "Applied")
}

func TestConclusionEmoji(t *testing.T) {
	assert.Equal(t, "Applied", conclusionEmoji(checkStatusCompleted, checkConclusionSuccess))
	assert.Equal(t, "Failed", conclusionEmoji(checkStatusCompleted, checkConclusionFailure))
	assert.Equal(t, "Pending", conclusionEmoji(checkStatusCompleted, checkConclusionActionRequired))
	assert.Equal(t, "In progress", conclusionEmoji(checkStatusInProgress, ""))
	assert.Equal(t, "Cancelled", conclusionEmoji(checkStatusCompleted, checkConclusionNeutral))
}

func TestAggregateCheckNameForEnv(t *testing.T) {
	assert.Equal(t, "SchemaBot (staging)", aggregateCheckNameForEnv(aggregateCheckName, "staging"))
	assert.Equal(t, "SchemaBot (production)", aggregateCheckNameForEnv(aggregateCheckName, "production"))
	assert.Equal(t, "SchemaBot X (sandbox)", aggregateCheckNameForEnv("SchemaBot X", "sandbox"))
}

func TestAggregateCheckNameForRepo(t *testing.T) {
	t.Run("defaults without service config", func(t *testing.T) {
		h := &Handler{}
		assert.Equal(t, aggregateCheckName, h.aggregateCheckNameForRepo("octocat/hello-world"))
	})

	t.Run("uses single app custom name", func(t *testing.T) {
		service := api.New(&emptyStorage{}, &api.ServerConfig{GitHub: api.GitHubConfig{CheckName: "SchemaBot X"}}, nil, testLogger())
		t.Cleanup(func() { utils.CloseAndLog(service) })
		h := &Handler{service: service}
		assert.Equal(t, "SchemaBot X", h.aggregateCheckNameForRepo("octocat/hello-world"))
	})
}

func TestFilterChecksByEnvironment(t *testing.T) {
	checks := []*storage.Check{
		{Environment: "staging", DatabaseName: "orders", DatabaseType: "mysql"},
		{Environment: "production", DatabaseName: "orders", DatabaseType: "mysql"},
		{Environment: "staging", DatabaseName: "users", DatabaseType: "mysql"},
		// Global aggregate (no allowed_environments)
		{Environment: aggregateSentinel, DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel},
		// Per-environment aggregate (with allowed_environments)
		{Environment: "staging", DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel},
	}

	t.Run("filters to staging only and excludes per-env aggregate", func(t *testing.T) {
		result := filterChecksByEnvironment(checks, "staging")
		require.Len(t, result, 2)
		assert.Equal(t, "orders", result[0].DatabaseName)
		assert.Equal(t, "users", result[1].DatabaseName)
	})

	t.Run("filters to production only", func(t *testing.T) {
		result := filterChecksByEnvironment(checks, "production")
		require.Len(t, result, 1)
		assert.Equal(t, "orders", result[0].DatabaseName)
	})

	t.Run("returns empty for unknown environment", func(t *testing.T) {
		result := filterChecksByEnvironment(checks, "sandbox")
		assert.Empty(t, result)
	})

	t.Run("excludes global aggregate checks", func(t *testing.T) {
		result := filterChecksByEnvironment(checks, aggregateSentinel)
		assert.Empty(t, result)
	})
}

func TestNormalizeStaleContributions(t *testing.T) {
	t.Run("rows for the current commit pass through unchanged", func(t *testing.T) {
		checks := []*storage.Check{
			{HeadSHA: "current", DatabaseName: "orders", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
			{HeadSHA: "current", DatabaseName: "users", Status: checkStatusInProgress},
		}
		contributions, staleCount := normalizeStaleContributions(checks, "current")
		require.Len(t, contributions, 2)
		assert.Zero(t, staleCount)
		assert.Equal(t, checkConclusionSuccess, contributions[0].Conclusion)
		assert.Equal(t, checkStatusInProgress, contributions[1].Status)
	})

	t.Run("rows for another commit become blocking in-progress placeholders", func(t *testing.T) {
		checks := []*storage.Check{
			{HeadSHA: "previous", DatabaseName: "orders", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
			{HeadSHA: "previous", DatabaseName: "users", Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		}
		contributions, staleCount := normalizeStaleContributions(checks, "current")
		require.Len(t, contributions, 2)
		assert.Equal(t, 2, staleCount)
		for _, c := range contributions {
			assert.Equal(t, checkStatusInProgress, c.Status)
			assert.Empty(t, c.Conclusion)
		}
		conclusion, status := computeAggregate(contributions, nil)
		assert.Empty(t, conclusion)
		assert.Equal(t, checkStatusInProgress, status)
	})

	t.Run("a failed apply's row on another commit folds as the failure", func(t *testing.T) {
		checks := []*storage.Check{
			{HeadSHA: "previous", Environment: "staging", DatabaseName: "orders", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		}
		contributions, staleCount := normalizeStaleContributions(checks, "current")
		require.Len(t, contributions, 1)
		assert.Zero(t, staleCount)
		assert.Equal(t, checkStatusCompleted, contributions[0].Status)
		assert.Equal(t, checkConclusionFailure, contributions[0].Conclusion)
		conclusion, status := computeAggregate(contributions, nil)
		assert.Equal(t, checkConclusionFailure, conclusion)
		assert.Equal(t, checkStatusCompleted, status)
	})

	t.Run("a successful apply's row on another commit stays a placeholder", func(t *testing.T) {
		checks := []*storage.Check{
			{HeadSHA: "previous", Environment: "staging", DatabaseName: "orders", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
		}
		contributions, staleCount := normalizeStaleContributions(checks, "current")
		require.Len(t, contributions, 1)
		assert.Equal(t, 1, staleCount)
		assert.Equal(t, checkStatusInProgress, contributions[0].Status)
		assert.Empty(t, contributions[0].Conclusion)
	})

	t.Run("normalization copies rows so stored state is untouched", func(t *testing.T) {
		original := &storage.Check{HeadSHA: "previous", DatabaseName: "orders", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}
		contributions, staleCount := normalizeStaleContributions([]*storage.Check{original}, "current")
		require.Len(t, contributions, 1)
		assert.Equal(t, 1, staleCount)
		assert.Equal(t, checkStatusCompleted, original.Status)
		assert.Equal(t, checkConclusionSuccess, original.Conclusion)
	})
}

func TestAggregateSummary_FailedApplyNamesThePlanThatClearsIt(t *testing.T) {
	checks := []*storage.Check{
		{Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		{Environment: "production", DatabaseType: "mysql", DatabaseName: "orders", ApplyID: 8, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		{Environment: "staging", DatabaseType: "mysql", DatabaseName: "users", ApplyID: 9, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
	}
	title, summary := aggregateSummary(checks, checkConclusionFailure, nil, nil, "")
	assert.Equal(t, "Apply failed", title)
	assert.True(t, strings.HasSuffix(summary, "\n**To clear this:** Once the apply has settled, make the pull request and the target agree: "+
		"apply the change again, or change the pull request to match the target. "+
		"Then comment `schemabot plan -e production -d orders` and `schemabot plan -e staging -d orders` and `schemabot plan -e staging -d users` on the pull request. "+
		"The plan clears this block once the two match, and otherwise lists what still differs.\n"), summary)

	t.Run("each database's plan is named once", func(t *testing.T) {
		repeated := []*storage.Check{
			{Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
			{Environment: "staging", DatabaseType: "vitess", DatabaseName: "orders", ApplyID: 8, Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		}
		_, summary := aggregateSummary(repeated, checkConclusionFailure, nil, nil, "")
		assert.Contains(t, summary, "Then comment `schemabot plan -e staging -d orders` on the pull request.")
	})

	t.Run("a tenanted deployment's plan carries its tenant", func(t *testing.T) {
		_, summary := aggregateSummary(checks[:1], checkConclusionFailure, nil, nil, "payments")
		assert.Contains(t, summary, "Then comment `schemabot plan -e staging -d orders --tenant payments` on the pull request.")
	})

	t.Run("the Check Run and checks show name the same plan", func(t *testing.T) {
		row := checks[0]
		_, summary := aggregateSummary([]*storage.Check{row}, checkConclusionFailure, nil, nil, "payments")
		shown := checkstate.Diagnose(row, "", nil, "", "payments")
		assert.Contains(t, summary, "**To clear this:** "+shown.Remedy+"\n")
	})

	t.Run("a database the pull request no longer changes is not offered a reapply", func(t *testing.T) {
		removed := []*storage.Check{
			{Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
				BlockingReason: storage.SchemaRemovedAfterApplyStartedBlockingReason},
		}
		_, summary := aggregateSummary(removed, checkConclusionFailure, nil, nil, "")
		assert.Contains(t, summary, "**To clear this:** "+checkstate.MatchTargetRemedy("schemabot plan -e staging")+"\n")
		assert.NotContains(t, summary, "apply the change again")
		assert.NotContains(t, summary, "rollback")
	})

	t.Run("one rolled-back database turns the rollup to matching the target", func(t *testing.T) {
		mixed := []*storage.Check{
			checks[0],
			{Environment: "staging", DatabaseType: "mysql", DatabaseName: "users", ApplyID: 9, Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
				BlockingReason: checkstate.BlockRollbackCompleted},
		}
		_, summary := aggregateSummary(mixed, checkConclusionFailure, nil, nil, "")
		assert.Contains(t, summary, "**To clear this:** "+checkstate.MatchTargetRemedy("schemabot plan -e staging")+
			" A failed apply whose change is still in the pull request can be planned and applied again instead.\n")
		assert.NotContains(t, summary, "apply the change again")
	})

	t.Run("a failed plan names no remedy", func(t *testing.T) {
		planFailed := []*storage.Check{
			{Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders", Status: checkStatusCompleted, Conclusion: checkConclusionFailure},
		}
		_, summary := aggregateSummary(planFailed, checkConclusionFailure, nil, nil, "")
		assert.NotContains(t, summary, "To clear this")
	})
}

func TestAnyInProgressOnCommit(t *testing.T) {
	checks := []*storage.Check{
		{HeadSHA: "previous", DatabaseName: "orders", Status: checkStatusInProgress},
		{HeadSHA: "current", DatabaseName: "users", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
	}
	assert.False(t, anyInProgressOnCommit(checks, "current"), "an in-progress row from another commit is a placeholder, not current work")

	checks = append(checks, &storage.Check{HeadSHA: "current", DatabaseName: "billing", Status: checkStatusInProgress})
	assert.True(t, anyInProgressOnCommit(checks, "current"))
}

func TestAggregateRequiresRecognizedTerminalSuccess(t *testing.T) {
	for _, check := range []*storage.Check{
		{Status: checkStatusCompleted, Conclusion: "neutral"},
		{Status: checkStatusCompleted, Conclusion: "timed_out"},
		{Status: checkStatusCompleted},
		{Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, BlockingReason: "reconciliation_required"},
		{Status: "queued", Conclusion: checkConclusionSuccess},
	} {
		conclusion, _ := computeAggregate([]*storage.Check{check}, nil)
		assert.NotEqual(t, checkConclusionSuccess, conclusion)
	}
}

// A failing aggregate names what failed. A plan that failed before any apply
// ran must not read "Apply failed": the reader would take it to mean their
// database was changed and broken, when nothing ran against it. Whenever a
// failed apply is present it names the Check Run, since that is the outcome
// that touched a database.
func TestAggregateSummary_FailureTitleNamesWhatFailed(t *testing.T) {
	failedPlanRow := func(db string) *storage.Check {
		return &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: db, Status: checkStatusCompleted, Conclusion: checkConclusionFailure}
	}
	failedApplyRow := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "ledger", ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure}
	pendingRow := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "users", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true}
	gatedRow := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "users", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, BlockingReason: "prerequisite"}
	failedParticipant := &storage.Check{Environment: "staging", DatabaseType: aggregateSentinel, DatabaseName: "tenant-b", Status: checkStatusCompleted, Conclusion: checkConclusionFailure}
	blockedPlanRow := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "orders", Status: checkStatusCompleted, Conclusion: checkConclusionFailure, HasChanges: true, ChangeSummary: "1 index drop", PlanRefused: true}
	unmarkedPlanWithChanges := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "billing", Status: checkStatusCompleted, Conclusion: checkConclusionFailure, HasChanges: true, ChangeSummary: "1 column add"}
	erroredPlanWithChanges := &storage.Check{Environment: "staging", DatabaseType: "postgres", DatabaseName: "payments", Status: checkStatusCompleted, Conclusion: checkConclusionFailure, HasChanges: true, ChangeSummary: planFailedCheckSummary}

	cases := []struct {
		name   string
		checks []*storage.Check
		want   string
	}{
		{"one failed plan", []*storage.Check{failedPlanRow("orders")}, "Plan failed"},
		{"failed plans beside a pending change", []*storage.Check{failedPlanRow("orders"), failedPlanRow("payments"), pendingRow}, "Plan failed"},
		{"a failed apply", []*storage.Check{failedApplyRow}, "Apply failed"},
		{"a failed apply outranks a failed plan", []*storage.Check{failedPlanRow("orders"), failedApplyRow}, "Apply failed"},
		{"a gated change beside a failed plan", []*storage.Check{failedPlanRow("orders"), gatedRow}, "Apply failed"},
		{"a failed participant beside a failed plan", []*storage.Check{failedPlanRow("orders"), failedParticipant}, "Apply failed"},
		{"a plan that names a change it refuses to run", []*storage.Check{blockedPlanRow}, "Plan blocked"},
		{"a blocked plan beside a pending change", []*storage.Check{blockedPlanRow, pendingRow}, "Plan blocked"},
		{"a plan error outranks a blocked plan", []*storage.Check{blockedPlanRow, failedPlanRow("payments")}, "Plan failed"},
		{"a plan with errors and changes is a failed plan", []*storage.Check{erroredPlanWithChanges}, "Plan failed"},
		{"a failing plan not stored as refused is a failed plan", []*storage.Check{unmarkedPlanWithChanges}, "Plan failed"},
		{"a failed apply outranks a blocked plan", []*storage.Check{blockedPlanRow, failedApplyRow}, "Apply failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conclusion, status := computeAggregate(tc.checks, nil)
			require.Equal(t, checkStatusCompleted, status)
			require.Equal(t, checkConclusionFailure, conclusion)
			title, summary := aggregateSummary(tc.checks, conclusion, nil, nil, "")
			assert.Equal(t, tc.want, title)
			if tc.want == "Plan failed" || tc.want == "Plan blocked" {
				assert.NotContains(t, summary, "To clear this", "a plan that did not run names no apply remedy")
			}
			if slices.Contains(tc.checks, blockedPlanRow) {
				assert.Contains(t, summary, "| `orders` | postgres | 1 index drop | Blocked |", "the row says the plan is blocked, as the title does")
				assert.Contains(t, summary, blockedPlanRemedyText, "a blocked plan says how to clear it")
			} else {
				assert.NotContains(t, summary, blockedPlanRemedyText)
			}
		})
	}
}

// An apply cancelled after part of its schema change ran keeps the aggregate
// failing, and the title names the cancel instead of calling it a failure. A
// real apply failure on another database still names the failure.
func TestFailedAggregateTitleNamesACancelAfterPartRan(t *testing.T) {
	partlyCancelled := &storage.Check{
		ApplyID: 7, Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
		BlockingReason: checkstate.BlockApplyCancelledAfterTaskCompleted,
	}
	failed := &storage.Check{ApplyID: 8, Status: checkStatusCompleted, Conclusion: checkConclusionFailure}
	failedPlanRow := &storage.Check{Status: checkStatusCompleted, Conclusion: checkConclusionFailure}

	assert.Equal(t, "Apply cancelled after part of it ran", failedAggregateTitle([]*storage.Check{partlyCancelled}))
	assert.Equal(t, "Apply cancelled after part of it ran", failedAggregateTitle([]*storage.Check{failedPlanRow, partlyCancelled}),
		"a cancel that changed the database outranks a plan that changed nothing")
	assert.Equal(t, "Apply failed", failedAggregateTitle([]*storage.Check{partlyCancelled, failed}))
	assert.Equal(t, "Cancelled after part ran", checkStatusLabel(partlyCancelled, stoppedApplyIDs{}, rolloutProgress{}),
		"the database's row names the cancel too")
}

// A sibling PR whose plan the live schema outgrew is blocked by the merge gate
// until it is re-planned. The aggregate names that re-plan rather than counting
// the row as a pending apply, alone and beside a real pending apply.
func TestAggregateSummaryNamesAReplanForAChangedSchema(t *testing.T) {
	replan := func(block checkBlockReason) *storage.Check {
		return &storage.Check{DatabaseName: "orders", DatabaseType: "postgres", Environment: "staging",
			Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, BlockingReason: block.blockingReason,
			ChangeSummary: "schema for orders in staging changed (apply apply-1). Re-run this check to re-plan"}
	}
	pendingApply := &storage.Check{DatabaseName: "users", DatabaseType: "postgres", Environment: "staging",
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true, ChangeSummary: "1 alter"}

	stoppedApply := &storage.Check{DatabaseName: "ledger", DatabaseType: "postgres", Environment: "staging",
		ApplyID: 7, Status: checkStatusInProgress, HasChanges: true}
	stopped := stoppedApplyIDs{7: true}
	fold := func(checks ...*storage.Check) (conclusion, status, title string) {
		conclusion, status = computeAggregate(checks, stopped)
		title, _ = aggregateSummary(checks, conclusion, stopped, nil, "")
		return conclusion, status, title
	}

	for _, block := range []checkBlockReason{schemaChangedReplanDeferredBlock, schemaChangedReplanFailedBlock} {
		for _, tc := range []struct {
			name   string
			checks []*storage.Check
			want   string
		}{
			{name: "alone", checks: []*storage.Check{replan(block)}, want: "Re-plan needed: the live schema changed"},
			{name: "beside a pending apply", checks: []*storage.Check{replan(block), pendingApply}, want: "1 apply pending, re-plan needed"},
			{name: "beside a stopped apply", checks: []*storage.Check{replan(block), stoppedApply}, want: "1 apply stopped, re-plan needed"},
			{name: "beside a pending and a stopped apply", checks: []*storage.Check{replan(block), pendingApply, stoppedApply}, want: "1 apply pending (1 stopped), re-plan needed"},
		} {
			t.Run(block.blockingReason+" "+tc.name, func(t *testing.T) {
				conclusion, status, title := fold(tc.checks...)
				assert.Equal(t, checkStatusCompleted, status, "the check stays completed")
				assert.Equal(t, checkConclusionActionRequired, conclusion, "the check keeps blocking merge")
				assert.Equal(t, tc.want, title)
				assert.Equal(t, "Re-plan needed", checkStatusLabel(tc.checks[0], stopped, rolloutProgress{}),
					"the database's row names the re-plan too")
			})
		}
	}
}

// A PR's apply created four tables in staging, then a push removed the change
// from the PR. Stale cleanup kept the apply's row blocking. The aggregate says
// the database needs reconciliation and ends with the remedy `checks show`
// gives the row, instead of calling the settled apply pending and leaving its
// four creates in the Change column.
func TestAggregateSummaryNamesTheReconciliationARemovedSchemaChangeOwes(t *testing.T) {
	removed := &storage.Check{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", ApplyID: 9,
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true,
		BlockingReason: schemaRemovedAfterApplyBlock.blockingReason, ErrorMessage: schemaRemovedAfterApplyBlock.message,
		ChangeSummary: "4 creates"}
	pendingApply := &storage.Check{DatabaseName: "users", DatabaseType: "mysql", Environment: "staging",
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true, ChangeSummary: "1 alter"}
	remedy := "**To clear this:** " + checkstate.MatchTargetRemedy(checkstate.PlanEnvironmentCommand("staging", ""))

	conclusion, status := computeAggregate([]*storage.Check{removed}, nil)
	require.Equal(t, checkStatusCompleted, status)
	require.Equal(t, checkConclusionActionRequired, conclusion, "the check keeps blocking merge")
	title, summary := aggregateSummary([]*storage.Check{removed}, conclusion, nil, nil, "")
	assert.Equal(t, "1 database needs reconciliation", title)
	assert.Contains(t, summary, "Needs reconciliation")
	assert.NotContains(t, summary, "4 creates", "the settled apply's summary is not work the PR still asks for")
	assert.NotContains(t, summary, "Pending")
	assert.Contains(t, summary, remedy)
	assert.Equal(t, remedy, "**To clear this:** "+checkstate.Diagnose(removed, removed.HeadSHA, nil, "", "").Remedy,
		"the Check Run and checks show give the same remedy")

	title, summary = aggregateSummary([]*storage.Check{removed, pendingApply}, conclusion, nil, nil, "")
	assert.Equal(t, "1 apply pending, reconciliation needed", title)
	assert.Contains(t, summary, "1 alter")
	assert.Contains(t, summary, remedy)
}

// A PR's apply created a table in staging, then a push removed the change from
// the PR, and another database's row keeps the aggregate from settling on
// reconciliation alone: its plan failed, its apply failed in production, or
// its apply is still running. The summary still ends with the plan that clears
// the removed change, named once, and covers the failed apply with it.
func TestAggregateSummaryNamesTheReconciliationBesideOtherBlockers(t *testing.T) {
	removed := &storage.Check{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", ApplyID: 9,
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true,
		BlockingReason: schemaRemovedAfterApplyBlock.blockingReason, ErrorMessage: schemaRemovedAfterApplyBlock.message}
	failedPlan := &storage.Check{DatabaseName: "users", DatabaseType: "mysql", Environment: "staging",
		Status: checkStatusCompleted, Conclusion: checkConclusionFailure, ErrorMessage: "plan failed"}
	failedApply := &storage.Check{DatabaseName: "users", DatabaseType: "mysql", Environment: "production", ApplyID: 10,
		Status: checkStatusCompleted, Conclusion: checkConclusionFailure, HasChanges: true, ErrorMessage: "apply failed"}
	running := &storage.Check{DatabaseName: "users", DatabaseType: "mysql", Environment: "staging", ApplyID: 11,
		Status: checkStatusInProgress, HasChanges: true}
	removedWhileRunning := &storage.Check{DatabaseName: "orders", DatabaseType: "mysql", Environment: "staging", ApplyID: 12,
		Status: checkStatusInProgress, HasChanges: true,
		BlockingReason: schemaRemovedAfterApplyBlock.blockingReason, ErrorMessage: schemaRemovedAfterApplyBlock.message}
	stagingOnly := "**To clear this:** " + checkstate.MatchTargetRemedy(checkstate.PlanEnvironmentCommand("staging", ""))
	bothEnvironments := "**To clear this:** " + checkstate.MatchTargetRemedy(
		checkstate.PlanEnvironmentCommand("production", ""), checkstate.PlanEnvironmentCommand("staging", "")) +
		" A failed apply whose change is still in the pull request can be planned and applied again instead."
	failedApplyOnly := "**To clear this:** " + checkstate.ReconciliationRemedy(checkstate.PlanCommand("production", "users", ""))

	for _, tc := range []struct {
		name       string
		checks     []*storage.Check
		conclusion string
		remedy     string
	}{
		{name: "failed plan", checks: []*storage.Check{removed, failedPlan}, conclusion: checkConclusionFailure, remedy: stagingOnly},
		{name: "failed apply", checks: []*storage.Check{removed, failedApply}, conclusion: checkConclusionFailure, remedy: bothEnvironments},
		{name: "running apply", checks: []*storage.Check{removed, running}, conclusion: "", remedy: stagingOnly},
		{name: "failed apply beside a running apply", checks: []*storage.Check{failedApply, running}, conclusion: "", remedy: failedApplyOnly},
		{name: "removed change whose apply still runs", checks: []*storage.Check{removedWhileRunning}, conclusion: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conclusion, _ := computeAggregate(tc.checks, nil)
			require.Equal(t, tc.conclusion, conclusion)
			_, summary := aggregateSummary(tc.checks, conclusion, nil, nil, "")
			if tc.remedy == "" {
				assert.NotContains(t, summary, "**To clear this:**", "nothing is reconciled until the apply settles")
				assert.NotContains(t, summary, "Needs reconciliation")
				return
			}
			assert.Contains(t, summary, tc.remedy)
			assert.Equal(t, 1, strings.Count(summary, "**To clear this:**"), "one remedy covers every blocked row")
		})
	}
}
