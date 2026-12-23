package webhook

import (
	"fmt"
	"maps"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
)

// PlanShape is a plan of a database split across many schemas, built the way
// the server plans it: per-target diffs rolled up by the server's own code.
// The previews render each shape's PR comment through the replay, which tests
// hold to the webhook's comment, so a preview shows what a PR would see for
// that shape rather than a comment built by hand. The CLI's tests read the
// same plans, so both surfaces are checked against one input.
type PlanShape struct {
	// Title names the shape in TEMPLATES.md.
	Title string
	// Database is the database the plan is for.
	Database string
	// Plan is the plan the server returns for the shape.
	Plan *apitypes.PlanResponse
	// diffs are the per-target diffs the plan was rolled up from.
	diffs []api.DeploymentPlanDiff
}

// PlanShapes is every shape of a database split across many schemas that the
// previews cover. Each finding a shape carries is one its DDL raises, so a
// preview never shows a warning the statements above it could not cause.
//
// A preview's plan summary counts each rollout group's listed statements once,
// not once per target: summarizeRollout counts combinedTargetPlanChanges, the
// way a sharded keyspace's summary counts a statement once however many shards
// run it.
func PlanShapes() []PlanShape {
	return []PlanShape{
		shapePlan("ROLLOUT PLANS (SEVERAL SCHEMAS ON ONE TARGET)", "ledger", severalSchemasOnOneTarget()),
		shapePlan("ROLLOUT PLANS (ONE SCHEMA PER TARGET)", "storefront", oneSchemaPerTarget()),
		shapePlan("ROLLOUT PLANS (SHARDED SCHEMAS, FINDINGS ON SOME TARGETS)", "quotes", shardedSchemasWithSomeFindings()),
		shapePlan("ROLLOUT PLANS (GROUPS THAT SHARE MOST STATEMENTS)", "rewards", groupsThatShareMostStatements()),
	}
}

// PreviewPlanShape renders the production plan comment for a shape.
func PreviewPlanShape(shape PlanShape) string {
	body, err := ReplayPlanComment(shape.Plan, "production", PlanReplayOptions{
		Database:     shape.Database,
		DatabaseType: "mysql",
		Repository:   "block/schemabot",
		PullRequest:  1,
		HeadSHA:      shapePreviewSHA,
		RequestedBy:  "jackjackbits",
	})
	if err != nil {
		return fmt.Sprintf("render the %s preview: %v\n", shape.Database, err)
	}
	return body
}

const (
	shapePreviewDeployment = "us"
	shapePreviewSHA        = "abcdef1234567890abcdef1234567890abcdef12"
)

// severalSchemasOnOneTarget is a database whose first target holds four of its
// schemas and whose other four targets hold one schema each. Every schema
// creates the same two tables, and each table raises the same lint finding.
func severalSchemasOnOneTarget() []api.DeploymentPlanDiff {
	tableNames := []string{"audit_events", "write_audit_events"}
	tables := func(ns string) *ternv1.SchemaChange {
		return shapeCreate(ns, tableNames...)
	}
	charset := func(ns string) []*ternv1.LintViolation {
		var findings []*ternv1.LintViolation
		for _, table := range tableNames {
			findings = append(findings, charsetFinding{table: table, column: "user_agent"}.in(ns))
		}
		return findings
	}
	first := shapeMember("ledger-001")
	for n := range 4 {
		ns := fmt.Sprintf("ledger_%d", n)
		first.Changes = append(first.Changes, tables(ns))
		first.LintViolations = append(first.LintViolations, charset(ns)...)
	}
	diffs := []api.DeploymentPlanDiff{first}
	for n := 4; n < 8; n++ {
		ns := fmt.Sprintf("ledger_%d", n)
		m := shapeMember(fmt.Sprintf("ledger-%03d", n-2))
		m.Changes = []*ternv1.SchemaChange{tables(ns)}
		m.LintViolations = charset(ns)
		diffs = append(diffs, m)
	}
	return diffs
}

// oneSchemaPerTarget is a database whose six targets each hold it under a
// schema of their own. Every target adds a utf8mb3 column, which raises a lint
// finding, and two also create a table.
func oneSchemaPerTarget() []api.DeploymentPlanDiff {
	const addNote = "ALTER TABLE `carts` ADD COLUMN `gift_note` varchar(255) CHARACTER SET utf8mb3 NULL"
	var diffs []api.DeploymentPlanDiff
	for n := 1; n <= 6; n++ {
		ns := fmt.Sprintf("storefront_%d", n)
		m := shapeMember(fmt.Sprintf("storefront-%03d", n))
		sc := shapeAlter(ns, "carts", addNote)
		if n > 4 {
			sc.TableChanges = append(sc.TableChanges, shapeCreate(ns, "cart_notes").TableChanges...)
		}
		m.Changes = []*ternv1.SchemaChange{sc}
		m.LintViolations = []*ternv1.LintViolation{
			charsetFinding{table: "carts", column: "gift_note"}.in(ns),
		}
		diffs = append(diffs, m)
	}
	return diffs
}

// shardedSchemasWithSomeFindings is a database sharded into twelve schemas,
// four on each of three targets. Every schema drops an index and a column, and
// dropping the column is unsafe. The first target already made the index
// invisible, so only the other two raise the finding that asks for it.
func shardedSchemasWithSomeFindings() []api.DeploymentPlanDiff {
	const ddl = "ALTER TABLE `estimates` DROP INDEX `estimates_series`, DROP COLUMN `held_version`, ADD COLUMN `series_id` varchar(64) NULL"
	var diffs []api.DeploymentPlanDiff
	for t := range 3 {
		m := shapeMember(fmt.Sprintf("quotes-%03d", t+1))
		for s := range 4 {
			ns := fmt.Sprintf("quotes_%d", t*4+s+1)
			sc := shapeAlter(ns, "estimates", ddl)
			sc.TableChanges[0].IsUnsafe = true
			sc.TableChanges[0].UnsafeReason = "Unsafe operation detected: `` DROP COLUMN `held_version` ``"
			m.Changes = append(m.Changes, sc)
			if t > 0 {
				m.LintViolations = append(m.LintViolations, &ternv1.LintViolation{
					Namespace: ns, Table: "estimates", Linter: "invisible_index_before_drop", Severity: "warning",
					Message: "Index `estimates_series` on columns (`quote_id`) should be made invisible before dropping to ensure it is not in use",
				})
			}
		}
		diffs = append(diffs, m)
	}
	return diffs
}

// groupsThatShareMostStatements is a database on five targets, each holding
// it under the same schema name. Every target adds a column and creates a
// table, and two targets also add an index the other three already have, so
// the targets plan in two groups that share most of their statements. The
// new table raises a lint finding on every target.
func groupsThatShareMostStatements() []api.DeploymentPlanDiff {
	const addTier = "ALTER TABLE `members` ADD COLUMN `tier` varchar(32) NULL"
	const addIndex = "ALTER TABLE `ledger_entries` ADD INDEX `idx_member_id`(`member_id`)"
	var diffs []api.DeploymentPlanDiff
	for n := 1; n <= 5; n++ {
		m := shapeMember(fmt.Sprintf("rewards-%03d", n))
		sc := shapeAlter("rewards", "members", addTier)
		sc.TableChanges = append(sc.TableChanges, shapeCreate("rewards", "reward_tiers").TableChanges...)
		if n > 3 {
			sc.TableChanges = append(sc.TableChanges, shapeAlter("rewards", "ledger_entries", addIndex).TableChanges...)
		}
		m.Changes = []*ternv1.SchemaChange{sc}
		m.LintViolations = []*ternv1.LintViolation{charsetFinding{table: "reward_tiers", column: "user_agent"}.in("rewards")}
		diffs = append(diffs, m)
	}
	return diffs
}

// shapePlan rolls diffs up the way the server plans a rollout and returns the
// plan it reports, with the primary member's changes and findings at the top.
// Only the previews and tests call it, on the fixed shapes above, so a rollup
// error is a broken fixture and panics rather than returning.
func shapePlan(title, database string, diffs []api.DeploymentPlanDiff) PlanShape {
	members := make([]routing.ExecutionTarget, len(diffs))
	for i, d := range diffs {
		members[i] = routing.ExecutionTarget{Deployment: d.Deployment, Target: d.Target}
	}
	rollup, err := api.RollupDeploymentDiffs(diffs, members, api.PlanIndependent)
	if err != nil {
		panic(fmt.Sprintf("roll up the %s shape: %v", database, err))
	}
	rollout := api.PlanRolloutResponse(rollup)
	return PlanShape{Title: title, Database: database, diffs: diffs, Plan: &apitypes.PlanResponse{
		PlanID:       "plan-" + database,
		Database:     database,
		DatabaseType: "mysql",
		Engine:       "mysql",
		Changes:      rollout.Groups[0].Changes,
		Shards:       rollout.Groups[0].Shards,
		LintResults:  lintResponses(diffs[0].LintViolations),
		Rollout:      rollout,
	}}
}

func shapeMember(target string) api.DeploymentPlanDiff {
	return api.DeploymentPlanDiff{DatabaseType: "mysql", Deployment: shapePreviewDeployment, Target: target}
}

func shapeAlter(namespace, table, ddl string) *ternv1.SchemaChange {
	return &ternv1.SchemaChange{Namespace: namespace, TableChanges: []*ternv1.TableChange{{
		TableName: table, Namespace: namespace, Ddl: ddl, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
	}}}
}

// shapeCreate creates each table with the same columns.
func shapeCreate(namespace string, tables ...string) *ternv1.SchemaChange {
	sc := &ternv1.SchemaChange{Namespace: namespace}
	for _, table := range tables {
		sc.TableChanges = append(sc.TableChanges, &ternv1.TableChange{
			TableName: table, Namespace: namespace, ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE,
			Ddl: "CREATE TABLE `" + table + "` (`id` bigint NOT NULL AUTO_INCREMENT, `user_agent` varchar(255) CHARACTER SET utf8mb3 DEFAULT NULL, " +
				"`created_at` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		})
	}
	return sc
}

// charsetFinding is the warning a column given the utf8mb3 character set
// raises.
type charsetFinding struct{ table, column string }

// in is the finding as raised in one schema.
func (c charsetFinding) in(namespace string) *ternv1.LintViolation {
	return &ternv1.LintViolation{
		Namespace: namespace, Table: c.table, Column: c.column, Linter: "allow_charset", Severity: "warning",
		Message: "Character set `utf8mb3` given for column `" + c.column + "` is not allowed",
	}
}

// lintResponses is a member's findings as its plan reports them, the inverse
// of lintViolationsToProto.
func lintResponses(findings []*ternv1.LintViolation) []*apitypes.LintViolationResponse {
	out := make([]*apitypes.LintViolationResponse, 0, len(findings))
	for _, v := range findings {
		out = append(out, &apitypes.LintViolationResponse{
			Message:    v.GetMessage(),
			Table:      v.GetTable(),
			Column:     v.GetColumn(),
			Linter:     v.GetLinter(),
			Severity:   v.GetSeverity(),
			FixType:    v.GetFixType(),
			Suggestion: v.GetSuggestion(),
			Context:    maps.Clone(v.GetContext()),
			Namespace:  v.GetNamespace(),
		})
	}
	return out
}
