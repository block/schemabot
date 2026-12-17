package templates

import (
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runningTable(name string, copied, total int64, percent int) TableProgressData {
	return TableProgressData{
		Namespace:       "orders",
		TableName:       name,
		DDL:             "ALTER TABLE " + name + " ADD COLUMN c int",
		Status:          state.Task.Running,
		RowsCopied:      copied,
		RowsTotal:       total,
		PercentComplete: percent,
	}
}

// progressSummaryLine returns the one-line "📊 ..." summary of a rendered
// apply comment.
func progressSummaryLine(t *testing.T, out string) string {
	t.Helper()
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(line, "📊") {
			return line
		}
	}
	require.FailNow(t, "no progress summary line in rendered comment", out)
	return ""
}

// With several tables copying, the summary reports the rows copied over the
// rows to copy across all of them, so the figure is the same whichever order
// the tables are listed in.
func TestRenderApplyStatusComment_RunningSummaryWeighsRowsAcrossTables(t *testing.T) {
	completed := TableProgressData{
		Namespace: "orders", TableName: "audit_log", DDL: "CREATE TABLE audit_log (id bigint)", Status: state.Task.Completed,
	}
	large := runningTable("events", 400000, 1000000, 40)
	small := runningTable("users", 9000, 10000, 90)

	t.Run("large table listed first", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{completed, large, small}))

		assert.Equal(t, "📊 1/3 complete · 2 running (40.50%)", progressSummaryLine(t, out))
	})

	t.Run("small table listed first", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{completed, small, large}))

		assert.Equal(t, "📊 1/3 complete · 2 running (40.50%)", progressSummaryLine(t, out))
	})
}

// A lone running table shows the percent its own line shows, read from its rows
// when it has a row total. Several running tables show no percent when it cannot
// be computed from rows.
func TestRenderApplyStatusComment_RunningSummaryOmitsPercentItCannotWeigh(t *testing.T) {
	queued := TableProgressData{
		Namespace: "orders", TableName: "refunds", DDL: "ALTER TABLE refunds ADD COLUMN c int", Status: state.Task.Pending,
	}

	t.Run("one running table shows the percent its rows give", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("users", 9000, 10000, 90), queued,
		}))

		assert.Equal(t, "📊 1 running (90.00%) · 1 queued", progressSummaryLine(t, out))
	})

	t.Run("one running table that has copied no rows shows no percent", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("users", 0, 10000, 0), queued,
		}))

		assert.Equal(t, "📊 1 running · 1 queued", progressSummaryLine(t, out))
	})

	// The engine can report a percent before its first rows move. The table's
	// row reads as starting its copy, so the summary shows no percent above it.
	t.Run("one running table the engine puts at a percent before any rows move", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("users", 0, 1000, 5), queued,
		}))

		assert.Equal(t, "📊 1 running · 1 queued", progressSummaryLine(t, out))
		assert.Contains(t, out, "Starting copy...")
		assert.NotContains(t, out, "5%")
	})

	// The engine reports the copy done although it moved fewer rows than its
	// estimate, so the table reads as fully copied and the summary agrees.
	t.Run("one running table finished short of its estimate", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("users", 0, 1000, 100), queued,
		}))

		assert.Equal(t, "📊 1 running (100.00%) · 1 queued", progressSummaryLine(t, out))
	})

	// A lone table with no row total shows a percent only when its line does. An
	// index build's line shows the build's percent, so the summary shows the
	// same figure. Any other such table reads as running with no figure, so the
	// summary shows none either, whatever percent the engine reports.
	t.Run("one running table with no row total that is not an index build", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("users", 500, 0, 5), queued,
		}))

		assert.Equal(t, "📊 1 running · 1 queued", progressSummaryLine(t, out))
		assert.Contains(t, out, "Running...")
		assert.NotContains(t, out, "5%")
	})

	t.Run("one running index build", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			work      apitypes.BuildWork
			continues bool
			want      string
		}{
			{"with a precise percent", apitypes.BuildWork{Operation: "concurrent-index-build", HasPercent: true, Percent: 40.5}, false, "📊 1 running (40.50%) · 1 queued"},
			{"with a whole percent", apitypes.BuildWork{Operation: "concurrent-index-build"}, false, "📊 1 running (40%) · 1 queued"},
			{"waiting on a lock holder", apitypes.BuildWork{Operation: "concurrent-index-build", HolderWait: apitypes.LockHolderWait{PID: 4242}}, false, "📊 1 running · 1 queued"},
			{"continuing an earlier step", apitypes.BuildWork{Operation: "concurrent-index-build", HasPercent: true, Percent: 40.5}, true, "📊 1 running · 1 queued"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				build := runningTable("users", 0, 0, 40)
				build.ContinuesStep = tc.continues
				data := multiStatementApplyData(state.Apply.Running, []TableProgressData{build, queued})
				data.BuildWork = tc.work

				out := RenderApplyStatusComment(data)

				assert.Equal(t, tc.want, progressSummaryLine(t, out))
			})
		}
	})

	t.Run("a running table with no row total yet", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("events", 0, 0, 0), runningTable("users", 9000, 10000, 90),
		}))

		assert.Equal(t, "📊 2 running", progressSummaryLine(t, out))
	})

	t.Run("no running table has copied a row yet", func(t *testing.T) {
		out := RenderApplyStatusComment(multiStatementApplyData(state.Apply.Running, []TableProgressData{
			runningTable("events", 0, 1000000, 0), runningTable("users", 0, 10000, 0),
		}))

		assert.Equal(t, "📊 2 running", progressSummaryLine(t, out))
	})
}

// A table that reports more rows copied than its total counts as fully copied,
// so it cannot inflate the figure for the others. The summary never reaches
// this, because such a table switches the label to "(finalizing copy)" first,
// so it is checked on the function.
func TestRunningPercentTextCountsAnOvershootAsFullyCopied(t *testing.T) {
	got := runningPercentText([]TableProgressData{
		runningTable("events", 1500, 1000, 100), runningTable("users", 0, 1000, 0),
	}, apitypes.BuildWork{})

	assert.Equal(t, "50.00%", got)
}
