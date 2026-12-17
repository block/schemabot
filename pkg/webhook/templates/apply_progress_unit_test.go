package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/stretchr/testify/assert"
)

func TestProgressUnit(t *testing.T) {
	tests := []struct {
		name   string
		tables []TableProgressData
		want   string
	}{
		{"no rows", nil, "table"},
		{"one row per table", []TableProgressData{
			{Namespace: "public", TableName: "users"},
			{Namespace: "public", TableName: "orders"},
		}, "table"},
		{"same table name in two namespaces is two tables", []TableProgressData{
			{Namespace: "billing", TableName: "users"},
			{Namespace: "public", TableName: "users"},
		}, "table"},
		{"names that concatenate alike are still two tables", []TableProgressData{
			{Namespace: "ab", TableName: "c"},
			{Namespace: "a", TableName: "bc"},
		}, "table"},
		{"several rows on one table", []TableProgressData{
			{Namespace: "public", TableName: "users"},
			{Namespace: "public", TableName: "users"},
			{Namespace: "public", TableName: "orders"},
		}, "statement"},
		{"a row that changes a type is a statement", []TableProgressData{
			{Namespace: "public", TableName: "order_kind", ChangeType: "create_type"},
			{Namespace: "public", TableName: "order_status", ChangeType: "alter_type"},
			{Namespace: "public", TableName: "orders", ChangeType: "alter"},
		}, "statement"},
		{"a row that builds an index is a statement", []TableProgressData{
			{Namespace: "public", TableName: "orders", ChangeType: "create_index"},
		}, "statement"},
		{"table changes of every kind are tables", []TableProgressData{
			{Namespace: "public", TableName: "users", ChangeType: "create"},
			{Namespace: "public", TableName: "orders", ChangeType: "alter"},
			{Namespace: "public", TableName: "carts", ChangeType: "drop"},
		}, "table"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, progressUnit(tc.tables))
		})
	}
}

// multiStatementTableRows is a PostgreSQL apply where the plan split one
// table's change into two statements next to a single-statement table: three
// rows, two tables.
func multiStatementTableRows(users1, users2, sessions string) []TableProgressData {
	return []TableProgressData{
		{Namespace: "public", TableName: "users", DDL: "ALTER TABLE users ADD COLUMN last_seen_at timestamptz", Status: users1},
		{Namespace: "public", TableName: "users", DDL: "CREATE INDEX CONCURRENTLY idx_users_last_seen_at ON users (last_seen_at)", Status: users2},
		{Namespace: "public", TableName: "sessions", DDL: "ALTER TABLE sessions ADD COLUMN payload jsonb", Status: sessions},
	}
}

func multiStatementApplyData(applyState string, tables []TableProgressData) ApplyStatusCommentData {
	return ApplyStatusCommentData{
		ApplyID:     "apply-1",
		Database:    "testapp",
		Environment: "staging",
		Engine:      "postgres",
		State:       applyState,
		Tables:      tables,
	}
}

func TestRenderApplySummaryComment_MultiStatementTableCountsStatements(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		data := multiStatementApplyData(state.Apply.Failed, multiStatementTableRows(state.Task.Completed, state.Task.Failed, state.Task.Cancelled))
		out := RenderApplySummaryComment(data)

		assert.Contains(t, out, "1 of 3 statements completed before failure.")
		assert.NotContains(t, out, "3 tables")
		assert.Contains(t, out, "ALTER TABLE users\n    ADD COLUMN last_seen_at timestamptz")
		assert.Contains(t, out, "CREATE INDEX CONCURRENTLY idx_users_last_seen_at\n    ON users USING btree (last_seen_at);")
		assert.Contains(t, out, "ALTER TABLE sessions\n    ADD COLUMN payload jsonb")
	})

	t.Run("stopped", func(t *testing.T) {
		data := multiStatementApplyData(state.Apply.Stopped, multiStatementTableRows(state.Task.Completed, state.Task.Stopped, state.Task.Pending))
		out := RenderApplySummaryComment(data)

		assert.Contains(t, out, "1 of 3 statements completed before stop.")
		assert.NotContains(t, out, "3 tables")
	})

	t.Run("cancelled", func(t *testing.T) {
		data := multiStatementApplyData(state.Apply.Cancelled, multiStatementTableRows(state.Task.Completed, state.Task.Cancelled, state.Task.Cancelled))
		out := RenderApplySummaryComment(data)

		assert.Contains(t, out, "1 of 3 statements completed before cancellation.")
		assert.NotContains(t, out, "3 tables")
	})

	t.Run("completed", func(t *testing.T) {
		data := multiStatementApplyData(state.Apply.Completed, multiStatementTableRows(state.Task.Completed, state.Task.Completed, state.Task.Completed))
		out := RenderApplySummaryComment(data)

		assert.Contains(t, out, "<details><summary>Apply details (3 statements)</summary>")
		assert.NotContains(t, out, "3 tables")
	})
}

func TestRenderApplySummaryComment_MultiStatementNamespaceSummaryUsesOneUnit(t *testing.T) {
	tables := multiStatementTableRows(state.Task.Completed, state.Task.Completed, state.Task.Completed)
	tables[2].Namespace = "billing"
	out := RenderApplySummaryComment(multiStatementApplyData(state.Apply.Completed, tables))

	assert.Contains(t, out, "- `public`: 2 statements")
	assert.Contains(t, out, "- `billing`: 1 statement")
	assert.NotContains(t, out, " table")
}

func TestRenderApplySummaryComment_OneStatementPerTableCountsTables(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-1",
		Database:    "testapp",
		Environment: "staging",
		Engine:      "spirit",
		State:       state.Apply.Failed,
		// The error text is rendered verbatim and may itself say "statement";
		// the assertions below pin the count line, not the whole comment.
		ErrorMessage: "table users failed: statement exceeded lock wait timeout",
		Tables: []TableProgressData{
			{Namespace: "testapp", TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN note varchar(255)", Status: state.Task.Completed},
			{Namespace: "testapp", TableName: "users", DDL: "ALTER TABLE users ADD COLUMN note varchar(255)", Status: state.Task.Failed},
		},
	}
	out := RenderApplySummaryComment(data)

	assert.Contains(t, out, "1 of 2 tables completed before failure.")
	assert.NotContains(t, out, "2 statements")
}

// A step that creates several objects in one transaction waits on another
// session's lock once, so the wait renders under its first statement only,
// not again under every statement after it.
func TestRenderApplyStatusComment_StepLockWaitRendersOnce(t *testing.T) {
	body := RenderApplyStatusComment(ApplyStatusCommentData{
		ApplyID:  "apply-example-1",
		Database: "app",
		State:    state.Apply.Running,
		Engine:   "postgres",
		BuildWork: apitypes.BuildWork{HolderWait: apitypes.LockHolderWait{
			PID: 9433, Table: "app.customers", Waited: 7944 * time.Millisecond, Limit: 30 * time.Second,
		}},
		Tables: []TableProgressData{
			{Namespace: "app", TableName: "order_kind", DDL: "CREATE TYPE app.order_kind AS ENUM ('x')", Status: state.Task.Running, ChangeType: "create_type", Started: true},
			{Namespace: "app", TableName: "orders", DDL: "CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind)", Status: state.Task.Running, ChangeType: "create", Started: true, ContinuesStep: true},
		},
	})

	assert.Equal(t, 1, strings.Count(body, "Waiting for session 9433"), body)
	assert.Contains(t, body, "**`order_kind`**: ⏳ Waiting for session 9433")
}

// A SET NOT NULL fails at its validation, and SchemaBot removes the helper
// check the first step added. That step reads as added then removed rather
// than completed, and the count of steps completed before the failure leaves
// it out, since nothing it did is still on the table.
func TestRenderApplySummaryComment_RemovedConstraintStepIsNotCompleted(t *testing.T) {
	for _, tc := range []struct {
		applyState string
		count      string
	}{
		{state.Apply.Failed, "1 of 3 statements completed before failure."},
		{state.Apply.Cancelled, "1 of 3 statements completed before cancellation."},
	} {
		t.Run(tc.applyState, func(t *testing.T) {
			data := multiStatementApplyData(tc.applyState, []TableProgressData{
				{Namespace: "public", TableName: "users", DDL: "ALTER TABLE users ADD CONSTRAINT users_name_not_null_check CHECK (name IS NOT NULL) NOT VALID",
					Status: state.Task.Completed, ConstraintsRemoved: true},
				{Namespace: "public", TableName: "users", DDL: "ALTER TABLE users VALIDATE CONSTRAINT users_name_not_null_check", Status: state.Task.Failed},
				{Namespace: "public", TableName: "sessions", DDL: "ALTER TABLE sessions ADD COLUMN payload jsonb", Status: state.Task.Completed},
			})
			out := RenderApplySummaryComment(data)

			assert.Contains(t, out, tc.count)
			assert.Contains(t, out, "**`users`** — Constraint added, then removed\n")
			assert.Contains(t, out, "**`sessions`** — Completed\n")
			assert.Equal(t, 1, strings.Count(out, "— Completed"), "only the step still on the table reads as completed")
		})
	}
}

// A progress comment rendered before the outcome lands shows a step whose
// constraint SchemaBot removed as removed, both on its row and in the summary
// line, never as complete.
func TestRenderTableProgress_RemovedConstraintStep(t *testing.T) {
	var sb strings.Builder
	renderTableProgress(&sb, schema.DialectPostgres, TableProgressData{
		Namespace: "public", TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: true,
		DDL: "ALTER TABLE users ADD CONSTRAINT users_name_not_null_check CHECK (name IS NOT NULL) NOT VALID",
	}, state.Apply.Running, 1, "", apitypes.BuildWork{}, newDDLBlockBudget(1, commentBodyLimit))
	assert.Contains(t, sb.String(), "**`users`**: ↩ Constraint added, then removed\n")
	assert.NotContains(t, sb.String(), "Complete")

	var summary strings.Builder
	writeProgressSummary(&summary, []TableProgressData{
		{TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: true},
		{TableName: "sessions", Status: state.Task.Completed},
	}, apitypes.BuildWork{})
	assert.Contains(t, summary.String(), "1/2 complete")
	assert.Contains(t, summary.String(), "1 constraint added, then removed")

	var plural strings.Builder
	writeProgressSummary(&plural, []TableProgressData{
		{TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: true},
		{TableName: "sessions", Status: state.Task.Completed, ConstraintsRemoved: true},
	}, apitypes.BuildWork{})
	assert.Contains(t, plural.String(), "2 constraints added, then removed")
}

// A step rolled up across targets never reads as complete on a target where
// SchemaBot removed the constraint it added.
func TestWriteTargetTableLine_RemovedConstraint(t *testing.T) {
	cell := func(removed bool) TableProgressData {
		return TableProgressData{TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: removed}
	}
	for name, tc := range map[string]struct {
		cells []TableProgressData
		want  string
	}{
		"every target": {[]TableProgressData{cell(true), cell(true)}, "**`users`**: ↩ Constraint added, then removed (2 targets)\n"},
		"some targets": {[]TableProgressData{cell(true), cell(false), cell(false)}, "**`users`**: ✅ Complete on 2 of 3 targets · ↩ Constraint added, then removed on 1 of 3 targets\n"},
		// A cancel after the first target completed the step and SchemaBot
		// removed its constraint, before the second target started it.
		"cancelled before the next target started": {[]TableProgressData{cell(true), {TableName: "users", Status: state.Task.Cancelled}}, "**`users`**: 🚫 Cancelled · 1 not started · ↩ Constraint added, then removed on 1 of 2 targets\n"},
		"failed on the next target":                {[]TableProgressData{cell(true), {TableName: "users", Status: state.Task.Failed}}, "**`users`**: ❌ Failed · 1 failed · ↩ Constraint added, then removed on 1 of 2 targets\n"},
	} {
		t.Run(name, func(t *testing.T) {
			var sb strings.Builder
			writeTargetTableLine(&sb, "users", tc.cells, nil, true, false, nil, func() {})
			assert.Equal(t, tc.want, sb.String())
		})
	}
}

// A table reads as complete on some targets only while every other target is
// still queued for it. A target that reverted, or one where SchemaBot removed
// what the step added, is neither, so the line does not count it as complete.
func TestWriteTargetTableLine_PartlyCompleted(t *testing.T) {
	cell := func(status string) TableProgressData {
		return TableProgressData{TableName: "users", Status: status}
	}
	removed := TableProgressData{TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: true}
	for name, tc := range map[string]struct {
		cells []TableProgressData
		want  string
	}{
		"complete on one target and queued on another":           {[]TableProgressData{cell(state.Task.Completed), cell(state.Task.Pending)}, "**`users`**: ✅ Complete on 1 of 2 targets · 1 not started\n"},
		"reverted on one target beside complete and queued":      {[]TableProgressData{cell(state.Task.RevertWindow), cell(state.Task.Reverted), cell(state.Task.Pending)}, "**`users`**: Complete (revert window open) · 1 complete, 1 not started\n"},
		"constraint removed on one target and queued on another": {[]TableProgressData{removed, cell(state.Task.Pending)}, "**`users`**: ⊘ Not started · ↩ Constraint added, then removed on 1 of 2 targets\n"},
	} {
		t.Run(name, func(t *testing.T) {
			var sb strings.Builder
			writeTargetTableLine(&sb, "users", tc.cells, nil, true, false, nil, func() {})
			assert.Equal(t, tc.want, sb.String())
		})
	}
}
