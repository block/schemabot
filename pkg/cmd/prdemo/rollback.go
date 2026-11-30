//go:build ignore

// Generate fictional rollback PR comments through the production webhook
// templates, for the rollback PR workflow recording.
// scripts/prepare-pr-rollback-demo.py runs it from the repository root:
// go run ./pkg/cmd/prdemo/rollback.go
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	database      = "shop"
	environment   = "staging"
	requestedBy   = "octocat"
	repository    = "example/shop"
	headSHA       = "abcdef1234567890abcdef1234567890abcdef12"
	fixedSHA      = "1234567890abcdef1234567890abcdef12345678"
	sourceApplyID = "apply-example-73"
	rollbackID    = "apply-example-74"
	addIndex      = "ALTER TABLE `orders` ADD INDEX `idx_status`(`status`)"
	dropIndex     = "ALTER TABLE `orders` DROP INDEX `idx_status`"
)

var startedAt = time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)

// rollbackScenario is an index tried out in staging and then taken back: the
// apply already ran, the author rolls it back, and a later commit drops the
// index from the pull request, with a nonce edit so the directory is still
// planned, so the check can pass again.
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

func main() {
	out := map[string]any{"rollback": rollbackDemo()}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, "encode rollback PR demo comments:", err)
		os.Exit(1)
	}
}

func rollbackDemo() rollbackScenario {
	const reason = `Index "idx_status" should be made invisible before dropping to ensure it's not needed`
	demo := rollbackScenario{
		Applied:  statusComment(sourceApplyID, addIndex, state.Apply.Completed, false, true),
		Rollback: "schemabot rollback " + sourceApplyID + " -e " + environment,
		RollbackPlan: templates.RenderRollbackPlanComment(templates.PlanCommentData{
			Database:     database,
			Environment:  environment,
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
		Confirm:       "schemabot rollback-confirm -e " + environment + " --allow-unsafe",
		Summary:       statusComment(rollbackID, dropIndex, state.Apply.Completed, true, true),
		CommitMessage: "Drop idx_status and add a nonce to schemabot.yaml",
		Plan:          "schemabot plan -e " + environment + " -d " + database,
		PlanNoChanges: templates.RenderPlanComment(templates.PlanCommentData{
			Database: database, SchemaName: database, Environment: environment, HeadSHA: fixedSHA,
			Repository: repository, RequestedBy: requestedBy, IsMySQL: true, DatabaseType: "mysql",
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
		Environment: environment,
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
