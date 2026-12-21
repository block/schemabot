package prdemo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	fixedSHA      = "1234567890abcdef1234567890abcdef12345678"
	sourceApplyID = "apply-example-73"
	rollbackID    = "apply-example-74"
	dropIndex     = "ALTER TABLE `orders` DROP INDEX `idx_status`"
)

// rollbackScenario is an index tried out in staging and then taken back: the
// apply already ran, the author rolls it back, and a later commit drops the
// index from the pull request, so an environment plan can pass the check
// again.
type rollbackScenario struct {
	Applied       string   `json:"applied"`
	Rollback      string   `json:"rollback"`
	RollbackPlan  string   `json:"rollbackPlan"`
	Confirm       string   `json:"confirm"`
	Progress      []string `json:"progress"`
	Summary       string   `json:"summary"`
	CommitMessage string   `json:"commitMessage"`
	Plan          string   `json:"plan"`
	PlanNoChanges string   `json:"planNoChanges"`
}

// TestRollbackComments renders the comments of an index applied in staging,
// rolled back, and then dropped from the pull request.
func TestRollbackComments(t *testing.T) {
	pinClock(t)
	demo := rollbackDemo()
	writeComments(t, "rollback", map[string]any{"rollback": demo})

	assert.Contains(t, demo.RollbackPlan, "DROP INDEX `idx_status`")
	assert.Contains(t, demo.Summary, rollbackID)
}

func rollbackDemo() rollbackScenario {
	const reason = `Index "idx_status" should be made invisible before dropping to ensure it's not needed`
	demo := rollbackScenario{
		Applied:  statusComment(sourceApplyID, addIndex, state.Apply.Completed, false, true),
		Rollback: "schemabot rollback " + sourceApplyID + " -e " + staging,
		RollbackPlan: templates.RenderRollbackPlanComment(templates.PlanCommentData{
			Database:     database,
			Environment:  staging,
			RequestedBy:  requestedBy,
			IsMySQL:      true,
			DatabaseType: "mysql",
			ApplyID:      sourceApplyID,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   database,
				Statements: []string{dropIndex + ";"},
			}},
			HasUnsafeChanges: true,
			UnsafeChanges: []templates.UnsafeChangeData{
				{Table: "orders", Reason: reason, DDL: dropIndex},
			},
		}),
		Confirm:       "schemabot rollback-confirm -e " + staging + " --allow-unsafe",
		Summary:       statusComment(rollbackID, dropIndex, state.Apply.Completed, true, true),
		CommitMessage: "Drop idx_status from orders",
		Plan:          "schemabot plan -e " + staging,
		PlanNoChanges: templates.RenderNoManagedSchemaChangesChecksRefreshed(templates.NoManagedSchemaChangesChecksRefreshedData{
			RequestedBy: requestedBy, Repository: repository, HeadSHA: fixedSHA,
		}),
	}
	demo.Progress = append(demo.Progress, statusComment(rollbackID, dropIndex, state.Apply.Completed, true, false))
	return demo
}

// statusComment renders one completed apply of the recording: its progress
// comment, or with summary set the terminal summary posted when it completes.
// The recording skips the progress in between, since how an index change runs
// depends on the table and the server.
func statusComment(applyID, ddl, applyState string, rollback, summary bool) string {
	data := templates.ApplyStatusCommentData{
		Database:    database,
		Environment: staging,
		State:       applyState,
		Engine:      "Spirit",
		ApplyID:     applyID,
		Rollback:    rollback,
		StartedAt:   startedAt.Format(time.RFC3339),
		Tables: []templates.TableProgressData{{
			TableName:       "orders",
			DDL:             ddl,
			Status:          state.Task.Completed,
			PercentComplete: 100,
			Started:         true,
		}},
		CompletedAt: startedAt.Add(4 * time.Minute).Format(time.RFC3339),
	}
	if summary {
		return templates.RenderApplySummaryComment(data)
	}
	return templates.RenderApplyStatusComment(data)
}
