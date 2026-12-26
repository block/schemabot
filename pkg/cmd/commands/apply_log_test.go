package commands

import (
	"bytes"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// setColors pins whether stdout takes color for the test, so assertions on
// styled or plain output don't depend on where the test runs.
func setColors(t *testing.T, on bool) {
	t.Helper()
	prev := ui.Colors
	ui.Colors = on
	t.Cleanup(func() { ui.Colors = prev })
}

// captureOutput captures stdout during fn execution.
func captureOutput(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer utils.CloseAndLog(r)
	defer func() { os.Stdout = old }()

	os.Stdout = w
	fn()
	utils.CloseAndLog(w)

	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)
	return buf.String()
}

// captureStderr captures stderr during fn execution. Warnings go there rather
// than to stdout so that a report piped to a consumer stays machine-readable.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stderr
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer utils.CloseAndLog(r)
	defer func() { os.Stderr = old }()

	os.Stderr = w
	fn()
	utils.CloseAndLog(w)

	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)
	return buf.String()
}

// ansiPattern matches ANSI escape sequences.
var ansiPattern = regexp.MustCompile(`\x1b\[[0-9;]*m`)

// stripANSI removes all ANSI escape sequences from a string.
func stripANSI(s string) string {
	return ansiPattern.ReplaceAllString(s, "")
}

func TestLogfmtNeedsQuoting(t *testing.T) {
	assert.True(t, logfmtNeedsQuoting(""), "empty string needs quoting")
	assert.True(t, logfmtNeedsQuoting("hello world"), "spaces need quoting")
	assert.True(t, logfmtNeedsQuoting("key=val"), "equals needs quoting")
	assert.True(t, logfmtNeedsQuoting(`say "hi"`), "quotes need quoting")
	assert.True(t, logfmtNeedsQuoting("has\\backslash"), "backslash needs quoting")
	assert.True(t, logfmtNeedsQuoting("line\nbreak"), "newline needs quoting")
	assert.False(t, logfmtNeedsQuoting("simple"), "simple string doesn't need quoting")
	assert.False(t, logfmtNeedsQuoting("42%"), "percentage doesn't need quoting")
}

func TestLogfmtEscape(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"no escaping needed", "simple", "simple"},
		{"backslash", `a\b`, `a\\b`},
		{"quote", `say "hi"`, `say \"hi\"`},
		{"newline", "line\nbreak", `line\nbreak`},
		{"carriage return", "line\rbreak", `line\rbreak`},
		{"tab", "col\tcol", `col\tcol`},
		{"mixed", "err: \"bad\"\ndetail\\end", `err: \"bad\"\ndetail\\end`},
		{"terminal controls", hostileRefusalText, `refused]8;;evil by\r the\nserver today[2J`},
		{"non-ASCII text", "tábla ✓", "tábla ✓"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := string(logfmtEscape(nil, tt.in))
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestLogEmitter_Emit(t *testing.T) {
	t.Run("message rendered without key prefix", func(t *testing.T) {
		e := &logEmitter{applyID: "apply-abc123"}
		output := captureOutput(t, func() {
			e.emit("msg", "Test message", "key", "value")
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "Test message")
		assert.Contains(t, plain, "key=value")
		// apply_id is filtered from colored output
		assert.NotContains(t, plain, "apply_id=")
		// msg is not emitted as a key=value pair
		assert.NotContains(t, plain, "msg=")
	})

	t.Run("values with spaces are quoted", func(t *testing.T) {
		e := &logEmitter{}
		output := captureOutput(t, func() {
			e.emit("msg", "Table started", "ddl", "ALTER TABLE `users` ADD COLUMN name VARCHAR(255)")
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, `ddl="ALTER TABLE`)
	})

	t.Run("timestamp prefix is HH:MM:SS", func(t *testing.T) {
		e := &logEmitter{}
		output := captureOutput(t, func() {
			e.emit("msg", "test")
		})
		plain := stripANSI(output)

		// Should start with an HH:MM:SS timestamp
		require.Regexp(t, `^\d{2}:\d{2}:\d{2} `, plain)
	})

	t.Run("contains ANSI color codes when stdout takes color", func(t *testing.T) {
		setColors(t, true)
		e := &logEmitter{}
		output := captureOutput(t, func() {
			e.emit("msg", "Table complete", "table", "users")
		})

		// Raw output should contain ANSI escape sequences
		assert.Contains(t, output, "\033[")
	})
}

func TestLogEmitter_EmitTableStateChange(t *testing.T) {
	tests := []struct {
		name       string
		status     string
		pct        int32
		wantMsg    string
		wantFields []string
		skipFields []string
	}{
		{
			name:       "completed",
			status:     state.Apply.Completed,
			wantMsg:    "Table complete",
			wantFields: []string{"table=users", "duration="},
		},
		{
			name:       "failed",
			status:     state.Apply.Failed,
			wantMsg:    "Table failed",
			wantFields: []string{"table=users", "duration="},
		},
		{
			name:       "waiting for cutover",
			status:     state.Apply.WaitingForCutover,
			wantMsg:    "Waiting for cutover",
			wantFields: []string{"table=users"},
		},
		{
			name:       "recovering",
			status:     state.Apply.Recovering,
			wantMsg:    "Recovering state",
			wantFields: []string{"table=users"},
		},
		{
			name:       "recovering copying rows",
			status:     state.Apply.Recovering,
			pct:        42,
			wantMsg:    "Row copy in progress during restart recovery",
			wantFields: []string{"table=users", "progress=42.00%", "rows=420/1,000", "eta=2m"},
		},
		{
			name:       "cutting over",
			status:     state.Apply.CuttingOver,
			wantMsg:    "Cutting over",
			wantFields: []string{"table=users"},
		},
		{
			name:       "retrying",
			status:     state.Apply.FailedRetryable,
			wantMsg:    "Table retrying",
			wantFields: []string{"table=users"},
			skipFields: []string{"reason=", "status="},
		},
		{
			name:       "stopped with progress",
			status:     state.Apply.Stopped,
			pct:        45,
			wantMsg:    "Table stopped",
			wantFields: []string{"table=users", "progress=45%"},
		},
		{
			name:       "stopped without progress",
			status:     state.Apply.Stopped,
			pct:        0,
			wantMsg:    "Table stopped",
			wantFields: []string{"table=users"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &logEmitter{applyID: "apply-test"}
			ts := &tableLogState{startedAt: time.Now().Add(-10 * time.Second), taskID: "task-abc"}
			tbl := &apitypes.TableProgressResponse{
				TableName:       "users",
				PercentComplete: tt.pct,
			}
			if tt.name == "recovering copying rows" {
				tbl.RowsCopied = 420
				tbl.RowsTotal = 1000
				tbl.ETASeconds = 120
			}

			output := captureOutput(t, func() {
				e.emitTableStateChange(tbl, tt.status, ts, time.Time{})
			})
			plain := stripANSI(output)

			assert.Contains(t, plain, tt.wantMsg)
			for _, field := range tt.wantFields {
				assert.Contains(t, plain, field)
			}
			for _, field := range tt.skipFields {
				assert.NotContains(t, plain, field)
			}
			// task_id is filtered from output
			assert.NotContains(t, plain, "task_id=")
		})
	}
}

func TestLogEmitter_EmitProgressHeartbeat(t *testing.T) {
	t.Run("structured ETA renders alongside the row counts", func(t *testing.T) {
		e := &logEmitter{applyID: "apply-test"}
		ts := &tableLogState{taskID: "task-orders-1"}
		tbl := &apitypes.TableProgressResponse{
			TableName:       "orders",
			PercentComplete: 45,
			RowsCopied:      99450,
			RowsTotal:       221000,
			ETASeconds:      330,
		}

		output := captureOutput(t, func() {
			e.emitProgressHeartbeat(tbl, ts)
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "Copying rows")
		assert.Contains(t, plain, "table=orders")
		assert.Contains(t, plain, "progress=45.00%")
		assert.Contains(t, plain, "rows=99,450/221,000")
		assert.Contains(t, plain, "5m 30s")
	})

	t.Run("with ETA from ETASeconds", func(t *testing.T) {
		e := &logEmitter{}
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{
			TableName:       "products",
			TaskID:          "task-products-1",
			PercentComplete: 20,
			RowsCopied:      10000,
			RowsTotal:       50000,
			ETASeconds:      120,
		}

		output := captureOutput(t, func() {
			e.emitProgressHeartbeat(tbl, ts)
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "table=products")
		assert.Contains(t, plain, "progress=20.00%")
		assert.Contains(t, plain, "rows=10,000/50,000")
		assert.Contains(t, plain, "eta=")
	})

	t.Run("rows set the percent below the engine's whole-number percent", func(t *testing.T) {
		e := &logEmitter{}
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{
			TableName:       "orders",
			PercentComplete: 96,
			RowsCopied:      221000,
			RowsTotal:       230000,
		}

		output := captureOutput(t, func() {
			e.emitProgressHeartbeat(tbl, ts)
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "progress=96.09%")
	})

	t.Run("estimate exceeded shows finalizing copy progress", func(t *testing.T) {
		e := &logEmitter{}
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{
			TableName:       "orders",
			PercentComplete: 145,
			RowsCopied:      145000,
			RowsTotal:       100000,
		}

		output := captureOutput(t, func() {
			e.emitProgressHeartbeat(tbl, ts)
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "progress=\"Finalizing copy\"")
		assert.Contains(t, plain, "rows_copied=\"145,000 so far\"")
		assert.NotContains(t, plain, "145%")
		assert.NotContains(t, plain, "100%")
		assert.NotContains(t, plain, "rows=100,000/100,000")
	})

	t.Run("no task_id in output", func(t *testing.T) {
		e := &logEmitter{}
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{
			TableName:       "config",
			PercentComplete: 50,
			RowsCopied:      500,
			RowsTotal:       1000,
		}

		output := captureOutput(t, func() {
			e.emitProgressHeartbeat(tbl, ts)
		})
		plain := stripANSI(output)

		assert.NotContains(t, plain, "task_id=")
	})
}

func TestLogEmitter_EmitApplySummary(t *testing.T) {
	t.Run("all succeeded", func(t *testing.T) {
		e := &logEmitter{applyID: "apply-test"}
		tableStates := map[string]*tableLogState{
			"users":    {status: state.Apply.Completed},
			"orders":   {status: state.Apply.Completed},
			"products": {status: state.Apply.Completed},
		}

		output := captureOutput(t, func() {
			e.emitApplySummary("completed", tableStates, time.Now().Add(-2*time.Minute), time.Time{}, time.Time{}, "")
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "Apply completed")
		assert.Contains(t, plain, `tables="3/3 succeeded"`)
		assert.NotContains(t, plain, "failed=")
		assert.NotContains(t, plain, "stopped=")
		assert.NotContains(t, plain, "error=")
	})

	t.Run("mixed results", func(t *testing.T) {
		e := &logEmitter{applyID: "apply-test"}
		tableStates := map[string]*tableLogState{
			"users":  {status: state.Apply.Completed},
			"orders": {status: state.Apply.Failed},
		}

		output := captureOutput(t, func() {
			e.emitApplySummary("failed", tableStates, time.Now().Add(-30*time.Second), time.Time{}, time.Time{}, "schema change failed: syntax error")
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "Apply failed")
		assert.Contains(t, plain, `tables="1/2 succeeded"`)
		assert.Contains(t, plain, "failed=1")
		assert.Contains(t, plain, `error="schema change failed: syntax error"`)
	})

	t.Run("with stopped tables", func(t *testing.T) {
		e := &logEmitter{}
		tableStates := map[string]*tableLogState{
			"users":    {status: state.Apply.Completed},
			"orders":   {status: state.Apply.Stopped},
			"products": {status: state.Apply.Stopped},
		}

		output := captureOutput(t, func() {
			e.emitApplySummary("stopped", tableStates, time.Now(), time.Time{}, time.Time{}, "")
		})
		plain := stripANSI(output)

		assert.Contains(t, plain, "Apply stopped")
		assert.Contains(t, plain, `tables="1/3 succeeded"`)
		assert.Contains(t, plain, "stopped=2")
	})
}

func TestIsActiveStatus(t *testing.T) {
	assert.False(t, isActiveStatus(state.Apply.Completed))
	assert.False(t, isActiveStatus(state.Apply.Failed))
	assert.False(t, isActiveStatus(state.Apply.Stopped))
	assert.True(t, isActiveStatus(state.Apply.Running))
	assert.True(t, isActiveStatus(state.Apply.Pending))
	assert.True(t, isActiveStatus(state.Apply.WaitingForCutover))
	assert.True(t, isActiveStatus(state.Apply.Recovering))
	assert.True(t, isActiveStatus(state.Apply.CuttingOver))
}

func TestTableKVs(t *testing.T) {
	t.Run("includes task_id from tableLogState", func(t *testing.T) {
		ts := &tableLogState{taskID: "task-123"}
		tbl := &apitypes.TableProgressResponse{TableName: "users"}
		kvs := tableKVs("Test", tbl, ts)
		assert.Equal(t, []string{"msg", "Test", "table", "users", "task_id", "task-123"}, kvs)
	})

	t.Run("falls back to TaskID from response", func(t *testing.T) {
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{TableName: "users", TaskID: "task-456"}
		kvs := tableKVs("Test", tbl, ts)
		assert.Equal(t, []string{"msg", "Test", "table", "users", "task_id", "task-456"}, kvs)
	})

	t.Run("no task_id when absent everywhere", func(t *testing.T) {
		ts := &tableLogState{}
		tbl := &apitypes.TableProgressResponse{TableName: "users"}
		kvs := tableKVs("Test", tbl, ts)
		assert.Equal(t, []string{"msg", "Test", "table", "users"}, kvs)
	})

	t.Run("rollout provenance stays paired with each task ID", func(t *testing.T) {
		for _, target := range []string{"shop-001", "shop-002"} {
			tbl := &apitypes.TableProgressResponse{
				TableName: "orders", Keyspace: "public", Deployment: "commerce-a", Target: target, TaskID: "task-" + target,
			}
			ts := &tableLogState{taskID: tbl.TaskID}
			assert.Equal(t, []string{
				"msg", "Test", "table", "orders", "task_id", tbl.TaskID,
				"keyspace", "public", "deployment", "commerce-a", "target", target,
			}, tableKVs("Test", tbl, ts))
		}
	})
}

// runLogProgress polls a fixed sequence without HTTP or wall-clock waits.
func runLogProgress(t *testing.T, frames ...*apitypes.ProgressResponse) string {
	t.Helper()
	polls := 0
	var watchErr error
	poller := &progressPoller{
		ctx:         t.Context(),
		applyID:     "apply-log-test",
		environment: "staging",
		fetch: func() (*apitypes.ProgressResponse, error) {
			require.Less(t, polls, len(frames), "watcher must exit on the final frame")
			frame := frames[polls]
			polls++
			return frame, nil
		},
		sleep: func(time.Duration) {},
	}
	output := captureOutput(t, func() {
		watchErr = watchApplyProgressLog(poller, logHeartbeatDefault)
	})
	require.NoError(t, watchErr)
	require.Equal(t, len(frames), polls)
	return stripANSI(output)
}

// The watch attaches while two PostgreSQL steps wait to retry, after one of
// them waited out its lock budget. Each table says it is retrying from the
// first poll, and the apply's reason prints once, as an apply line, since the
// apply carries one error for the whole attempt rather than one per table.
// The server records that error first behind the failed table's name and then
// bare, and the two still print as one reason: the table's own error when one
// table is retrying, and the reason with the table's name when several are,
// since only it says which of them failed.
// The next attempt then completes.
func TestWatchApplyProgressLogNamesTheRetryReasonOnce(t *testing.T) {
	const reason = "the step did not run: another session held a conflicting lock"
	retrying := func(name string) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{TableName: name, Keyspace: "public", TaskID: "task-" + name, Status: state.Task.FailedRetryable}
	}
	completed := func(name string) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{TableName: name, Keyspace: "public", TaskID: "task-" + name, Status: state.Task.Completed}
	}
	waiting := func(errorMessage string, tables ...*apitypes.TableProgressResponse) *apitypes.ProgressResponse {
		return &apitypes.ProgressResponse{ApplyID: "apply-retry", State: state.Apply.FailedRetryable, ErrorMessage: errorMessage, Tables: tables}
	}
	done := func(tables ...*apitypes.TableProgressResponse) *apitypes.ProgressResponse {
		return &apitypes.ProgressResponse{ApplyID: "apply-retry", State: state.Apply.Completed, Tables: tables}
	}

	t.Run("one table retrying", func(t *testing.T) {
		output := runLogProgress(t,
			waiting(presentation.TableFailedReason("orders", reason), retrying("orders"), completed("users")),
			waiting(reason, retrying("orders"), completed("users")),
			done(completed("orders"), completed("users")))
		assert.Contains(t, output, "Table retrying table=orders")
		assert.Equal(t, 1, strings.Count(output, "Retrying reason="), output)
		assert.Contains(t, output, `Retrying reason="`+reason+`"`, "the retrying table is named on its own line")
		assert.NotContains(t, output, "failed:")
		assert.NotRegexp(t, `Table retrying[^\n]*reason=`, output, "no table is given the apply's reason")
	})

	t.Run("a reason naming the table by its schema", func(t *testing.T) {
		inSchema := func(schema string, status string) *apitypes.TableProgressResponse {
			return &apitypes.TableProgressResponse{TableName: "dup", Keyspace: schema, TaskID: "task-" + schema, Status: status}
		}
		frames := []*apitypes.ProgressResponse{
			waiting(presentation.TableFailedReason("bulk.dup", reason), inSchema("public", state.Task.Completed), inSchema("bulk", state.Task.FailedRetryable)),
			waiting(reason, inSchema("public", state.Task.Completed), inSchema("bulk", state.Task.FailedRetryable)),
			done(inSchema("public", state.Task.Completed), inSchema("bulk", state.Task.Completed)),
		}
		for _, frame := range frames {
			frame.Engine = "PostgreSQL" // the name the progress API reports
		}
		output := runLogProgress(t, frames...)
		assert.Equal(t, 1, strings.Count(output, "Retrying reason="), output)
		assert.Contains(t, output, `Retrying reason="`+reason+`"`)
		assert.NotContains(t, output, "bulk.dup failed", "the qualified form reads the same as the bare error")
	})

	t.Run("several tables retrying", func(t *testing.T) {
		output := runLogProgress(t,
			waiting(presentation.TableFailedReason("orders", reason), retrying("orders"), retrying("users")),
			waiting(reason, retrying("orders"), retrying("users")),
			done(completed("orders"), completed("users")))
		assert.Contains(t, output, "Table retrying table=orders")
		assert.Contains(t, output, "Table retrying table=users")
		assert.Equal(t, 1, strings.Count(output, "Retrying reason="), output)
		assert.Contains(t, output, `Retrying reason="table orders failed: `+reason+`"`, "only the reason says which of the retrying tables failed")
		assert.Contains(t, output, "Table complete table=users")
	})
}

// The log-line watcher prints what the server sends: the apply ID, the deploy
// request URL, the table, keyspace, deployment and target names, the DDL and
// the apply's error. Each reaches the line without its control runes, so the
// only escapes in the output are the watcher's own colors, and an agent or CI
// job reading the log sees the text without a terminal acting on it.
func TestWatchApplyProgressLogDropsTerminalEscapesFromServerText(t *testing.T) {
	table := func(status string) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{
			TableName:  "orders" + terminalAttack,
			Keyspace:   "commerce" + terminalAttack,
			Deployment: "eu" + terminalAttack,
			Target:     "shop-001" + terminalAttack,
			DDL:        "ALTER TABLE `orders` ADD COLUMN `note` text" + terminalAttack,
			Status:     status,
		}
	}
	frames := []*apitypes.ProgressResponse{
		{
			ApplyID:  "apply-7f3a" + terminalAttack,
			State:    state.Apply.Running,
			Metadata: map[string]string{"deploy_request_url": "https://example.test/dr/1" + terminalAttack},
			Tables:   []*apitypes.TableProgressResponse{table(state.Apply.Running)},
		},
		{
			ApplyID:      "apply-7f3a" + terminalAttack,
			State:        state.Apply.Failed,
			ErrorMessage: "copy failed" + terminalAttack,
			Tables:       []*apitypes.TableProgressResponse{table(state.Apply.Failed)},
		},
	}
	polls := 0
	poller := &progressPoller{
		ctx:         t.Context(),
		applyID:     "apply-log-test",
		environment: "staging",
		fetch: func() (*apitypes.ProgressResponse, error) {
			require.Less(t, polls, len(frames), "watcher must exit on the final frame")
			frame := frames[polls]
			polls++
			return frame, nil
		},
		sleep: func(time.Duration) {},
	}
	var watchErr error
	output := stripANSI(captureOutput(t, func() {
		watchErr = watchApplyProgressLog(poller, logHeartbeatDefault)
	}))

	require.ErrorIs(t, watchErr, ErrSilent, "a failed apply ends the watch after printing its failure")
	// A value holding control runes is quoted, so logfmtEscape drops the runes
	// a terminal acts on and writes its carriage return as the text \r.
	const quotedCleaned = `]0;owned[2J\r31m"`
	for _, want := range []string{
		`apply_id="apply-7f3a` + quotedCleaned,
		"url=https://example.test/dr/1" + terminalAttackCleaned,
		`table="orders` + quotedCleaned,
		`keyspace="commerce` + quotedCleaned,
		`deployment="eu` + quotedCleaned,
		`target="shop-001` + quotedCleaned,
		// The DDL is collapsed to one line first, so its carriage return
		// becomes a space rather than disappearing.
		"text]0;owned[2J 31m;\"",
		`error="copy failed` + quotedCleaned,
	} {
		assert.Contains(t, output, want)
	}
	for _, control := range []string{"\x1b", "\x07", "\r", "\u009b", "\u202e"} {
		assert.NotContains(t, output, control)
	}
}

// The msg value is the engine's summary and is written unquoted, so its line
// breaks and tabs become single spaces: a summary cannot start a log line of
// its own that a reader would take for a real event.
func TestLogfmtLineKeepsAServerSummaryOnOneLine(t *testing.T) {
	line := logfmtLine(time.Unix(0, 0).UTC(), false, "msg", "Preparing branch\n12:00:05 msg=Apply completed\tdone"+terminalAttack)

	assert.Equal(t, "00:00:00 Preparing branch 12:00:05 msg=Apply completed done"+terminalAttackCleaned, line)
}

func TestWatchApplyProgressLog_SeparateTasks(t *testing.T) {
	tests := []struct {
		name   string
		first  apitypes.TableProgressResponse
		second apitypes.TableProgressResponse
	}{
		{
			name:   "same table on two targets with task IDs",
			first:  apitypes.TableProgressResponse{TaskID: "task-001", Deployment: "commerce-a", Target: "shop-001"},
			second: apitypes.TableProgressResponse{TaskID: "task-002", Deployment: "commerce-a", Target: "shop-002"},
		},
		{
			name:   "repeated statement on the same member and table",
			first:  apitypes.TableProgressResponse{TaskID: "task-001", Deployment: "commerce-a", Target: "shop-001"},
			second: apitypes.TableProgressResponse{TaskID: "task-002", Deployment: "commerce-a", Target: "shop-001"},
		},
		{
			name:   "legacy namespace fallback",
			first:  apitypes.TableProgressResponse{Keyspace: "public"},
			second: apitypes.TableProgressResponse{Keyspace: "audit"},
		},
		{
			name:   "legacy deployment fallback",
			first:  apitypes.TableProgressResponse{Deployment: "commerce-a", Target: "shop-001"},
			second: apitypes.TableProgressResponse{Deployment: "commerce-b", Target: "shop-001"},
		},
		{
			name:   "legacy target fallback",
			first:  apitypes.TableProgressResponse{Deployment: "commerce-a", Target: "shop-001"},
			second: apitypes.TableProgressResponse{Deployment: "commerce-a", Target: "shop-002"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.first.TableName, tt.second.TableName = "orders", "orders"
			tt.first.DDL, tt.second.DDL = "ALTER TABLE orders ADD COLUMN status INT", "ALTER TABLE orders ADD COLUMN status INT"
			tt.first.Status, tt.second.Status = state.Apply.Completed, state.Apply.Completed
			output := runLogProgress(t, &apitypes.ProgressResponse{
				ApplyID: "apply-test", State: state.Apply.Completed,
				Tables: []*apitypes.TableProgressResponse{&tt.first, &tt.second},
			})

			assert.Equal(t, 2, strings.Count(output, "Table started table=orders"), output)
			assert.Equal(t, 2, strings.Count(output, "Table complete table=orders"), output)
			// Two steps on the same member's table are one table to the
			// summary; the same table on two members or namespaces is two.
			wantSummary := `tables="2/2 succeeded"`
			if tt.first.Keyspace == tt.second.Keyspace && tt.first.Deployment == tt.second.Deployment && tt.first.Target == tt.second.Target {
				wantSummary = `tables="1/1 succeeded"`
			}
			assert.Contains(t, output, wantSummary)
			assert.NotContains(t, output, "Table status changed")
			for _, tbl := range []*apitypes.TableProgressResponse{&tt.first, &tt.second} {
				if tbl.Deployment != "" {
					assert.Contains(t, output, "deployment="+tbl.Deployment)
				}
				if tbl.Target != "" {
					assert.Contains(t, output, "target="+tbl.Target)
				}
				if tbl.Keyspace != "" {
					assert.Contains(t, output, "keyspace="+tbl.Keyspace)
				}
			}
		})
	}
}

// Mixed task states stay attached to their member across repeated polls; a
// completed sibling is not reported again while the other member is running.
func TestWatchApplyProgressLog_MixedTaskStates(t *testing.T) {
	running := &apitypes.TableProgressResponse{
		TableName: "orders", TaskID: "task-002", Deployment: "commerce-a", Target: "shop-002", Status: state.Apply.Running,
	}
	completed := &apitypes.TableProgressResponse{
		TableName: "orders", TaskID: "task-001", Deployment: "commerce-a", Target: "shop-001", Status: state.Apply.Completed,
	}
	finished := *running
	finished.Status = state.Apply.Completed
	output := runLogProgress(t,
		&apitypes.ProgressResponse{State: state.Apply.Running, Tables: []*apitypes.TableProgressResponse{running, completed}},
		&apitypes.ProgressResponse{State: state.Apply.Running, Tables: []*apitypes.TableProgressResponse{completed, running}},
		&apitypes.ProgressResponse{State: state.Apply.Completed, Tables: []*apitypes.TableProgressResponse{completed, &finished}},
	)

	assert.Equal(t, 2, strings.Count(output, "Table started table=orders"), output)
	assert.Equal(t, 1, strings.Count(output, "Table complete table=orders deployment=commerce-a target=shop-001"), output)
	assert.Equal(t, 1, strings.Count(output, "Table complete table=orders deployment=commerce-a target=shop-002"), output)
	assert.NotContains(t, output, "Table status changed")
	assert.Contains(t, output, `tables="2/2 succeeded"`)
}

// A PlanetScale apply followed as log lines holds at its deploy request for
// review, so the log says the request is ready and names the command that
// deploys it, even when waiting is the first state the watch sees.
func TestWatchApplyProgressLog_NamesTheDeployCommand(t *testing.T) {
	output := runLogProgress(t,
		&apitypes.ProgressResponse{State: state.Apply.WaitingForDeploy},
		&apitypes.ProgressResponse{State: state.Apply.Completed},
	)

	assert.Contains(t, output, "Deploy request ready — review it, then run 'schemabot start apply-log-test -e staging' to deploy", output)
}

// A drop_tables entry plans the drop of a leftover `_` table, and the operator
// who consented to it sees that drop in the apply log and in the output after
// cutover, like any other table, rather than an apply that seems to have done
// nothing.
func TestWatchShowsTheDropOfAnUnderscoreTable(t *testing.T) {
	dropped := func() *apitypes.ProgressResponse {
		return &apitypes.ProgressResponse{
			ApplyID: "apply-drop", State: state.Apply.Completed,
			Tables: []*apitypes.TableProgressResponse{{
				TableName: "_orders_old", DDL: "DROP TABLE `_orders_old`", Status: state.Apply.Completed,
			}},
		}
	}

	t.Run("apply log", func(t *testing.T) {
		output := runLogProgress(t, dropped())
		assert.Contains(t, output, "Table started table=_orders_old", output)
		assert.Contains(t, output, "Table complete table=_orders_old", output)
	})

	t.Run("after cutover", func(t *testing.T) {
		poller := &progressPoller{
			ctx:     t.Context(),
			applyID: "apply-drop",
			fetch:   func() (*apitypes.ProgressResponse, error) { return dropped(), nil },
			sleep:   func(time.Duration) {},
		}
		var err error
		output := captureOutput(t, func() {
			err = watchAfterCutover(poller, nil)
		})
		require.NoError(t, err)
		assert.Contains(t, stripANSI(output), "_orders_old: ", output)
	})
}

func TestTableLogKey(t *testing.T) {
	t.Run("durable task ID wins over table and member names", func(t *testing.T) {
		first := &apitypes.TableProgressResponse{TaskID: "task-001", TableName: "orders", Target: "shop-001"}
		second := &apitypes.TableProgressResponse{TaskID: "task-001", TableName: "renamed", Target: "shop-002"}
		assert.Equal(t, "task:task-001", tableLogKey(first))
		assert.Equal(t, tableLogKey(first), tableLogKey(second))
	})
	t.Run("fallback tuple cannot collide at field boundaries", func(t *testing.T) {
		first := &apitypes.TableProgressResponse{Keyspace: "a/b", Deployment: "c", TableName: "orders"}
		second := &apitypes.TableProgressResponse{Keyspace: "a", Deployment: "b/c", TableName: "orders"}
		assert.NotEqual(t, tableLogKey(first), tableLogKey(second))
	})
	t.Run("legacy row cannot collide with a durable task ID", func(t *testing.T) {
		legacy := &apitypes.TableProgressResponse{TableName: "orders"}
		task := &apitypes.TableProgressResponse{TaskID: tableLogKey(legacy)}
		assert.NotEqual(t, tableLogKey(legacy), tableLogKey(task))
	})
}

// A statement in a log line reads as the shared formatter renders it,
// collapsed onto the one line the log has room for.
func TestCollapseDDL(t *testing.T) {
	t.Run("collapses a formatted CREATE TABLE", func(t *testing.T) {
		stmt := "CREATE TABLE orders_seq (id int unsigned NOT NULL DEFAULT '0', next_id bigint unsigned, PRIMARY KEY (id)) ENGINE=InnoDB"
		assert.Equal(t, "CREATE TABLE `orders_seq` ( `id` int unsigned NOT NULL DEFAULT '0', `next_id` bigint unsigned, PRIMARY KEY (`id`) ) ENGINE=InnoDB;",
			collapseDDL(schema.DialectMySQL, stmt))
	})

	t.Run("collapses a formatted ALTER TABLE", func(t *testing.T) {
		assert.Equal(t, "ALTER TABLE `users` ADD INDEX `idx_email` (`email`);",
			collapseDDL(schema.DialectMySQL, "alter table users add index idx_email(email)"))
	})
}

func TestMsgColor(t *testing.T) {
	assert.Equal(t, templates.SGRGreen, msgColor("Table complete"))
	assert.Equal(t, templates.SGRGreen, msgColor("Apply completed"))
	assert.Equal(t, templates.SGRRed, msgColor("Table failed"))
	assert.Equal(t, templates.SGRRed, msgColor("Table stopped"))
	assert.Equal(t, templates.SGRYellow, msgColor("Table started"))
	assert.Equal(t, templates.SGRYellow, msgColor("Cutting over"))
	assert.Equal(t, "", msgColor("Copying rows"))
}

// An apply that created an enum type, a table that uses it and an index in
// one transaction finished two seconds after it started. Replaying its log
// prints one row per statement, as the terminal view and the PR comment do,
// names the type as a type, stamps each line with the time the apply
// recorded, prints the lines in time order (every start, then every end, since
// the statements share the step's times), counts the set as the one table it
// is stored under, and reports the two seconds it ran rather than the time
// since it started.
func TestWatchApplyProgressLog_ReplaysAFinishedSetPerStatementAtItsRecordedTimes(t *testing.T) {
	const started, finished = "2026-12-04T10:00:00Z", "2026-12-04T10:00:02Z"
	output := runLogProgress(t, &apitypes.ProgressResponse{
		ApplyID: "apply-set", State: state.Apply.Completed, DatabaseType: storage.DatabaseTypePostgres,
		StartedAt: started, CompletedAt: finished,
		Tables: []*apitypes.TableProgressResponse{{
			TaskID: "task-001", TableName: "orders", Status: state.Apply.Completed, ChangeType: "create",
			StartedAt: started, CompletedAt: finished,
			DDL: "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);",
		}},
	})

	for _, row := range []string{"Type started type=order_kind ", "Table started table=orders ", "Table started table=orders_kind_idx ",
		"Type complete type=order_kind ", "Table complete table=orders ", "Table complete table=orders_kind_idx "} {
		assert.Equal(t, 1, strings.Count(output, row), "one line per statement and event: %s", output)
	}
	assert.NotContains(t, output, "table=order_kind", "the type is not named as a table")
	assert.Contains(t, output, `tables="1/1 succeeded"`, "the type, table and index are one step on orders")
	assert.Contains(t, output, "10:00:00 Type started type=order_kind")
	assert.Contains(t, output, "10:00:02 Table complete table=orders_kind_idx duration=2s")
	var stamps []string
	for line := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		stamps = append(stamps, strings.Fields(line)[0])
	}
	assert.IsNonDecreasing(t, stamps, "the replayed lines are in time order: %s", output)
	assert.Regexp(t, `10:00:02 Apply completed duration=2s`, output, "the summary reports how long the apply ran")
}

// An apply created an enum type, a table that uses it and an index as one
// set, and made a column NOT NULL on another table in two steps. The plan
// called that one table to create and one to alter, and the apply summary
// counts the same two tables, not one per statement or per step.
func TestWatchApplyProgressLog_CountsASetAndAMultiStepTableAsTheirTables(t *testing.T) {
	const started, finished = "2026-12-04T10:00:00Z", "2026-12-04T10:00:02Z"
	done := func(task, table, change, ddl string) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{
			TaskID: task, TableName: table, Status: state.Apply.Completed, ChangeType: change,
			StartedAt: started, CompletedAt: finished, DDL: ddl,
		}
	}
	output := runLogProgress(t, &apitypes.ProgressResponse{
		ApplyID: "apply-mixed", State: state.Apply.Completed, DatabaseType: storage.DatabaseTypePostgres,
		StartedAt: started, CompletedAt: finished,
		Tables: []*apitypes.TableProgressResponse{
			done("task-001", "orders", "create", "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);"),
			done("task-002", "users", "alter", "ALTER TABLE app.users ADD CONSTRAINT users_email_not_null CHECK (email IS NOT NULL) NOT VALID"),
			done("task-003", "users", "alter", "ALTER TABLE app.users VALIDATE CONSTRAINT users_email_not_null"),
		},
	})

	assert.Contains(t, output, `tables="2/2 succeeded"`, output)
}

// Replaying a finished PlanetScale apply keeps its deploy request URL, stamped
// with the apply's recorded start rather than the time of the replay, so every
// line of the replay carries a time from the apply itself.
func TestWatchApplyProgressLog_ReplaysTheDeployRequestAtTheRecordedStart(t *testing.T) {
	const started, finished = "2026-12-04T10:00:00Z", "2026-12-04T10:05:00Z"
	output := runLogProgress(t, &apitypes.ProgressResponse{
		ApplyID: "apply-ps", State: state.Apply.Completed, DatabaseType: storage.DatabaseTypeVitess,
		StartedAt: started, CompletedAt: finished,
		Metadata: map[string]string{"deploy_request_url": "https://app.planetscale.com/org/db/deploy-requests/7"},
		Tables: []*apitypes.TableProgressResponse{{
			TaskID: "task-001", TableName: "orders", Status: state.Apply.Completed, ChangeType: "alter",
			StartedAt: started, CompletedAt: finished, DDL: "ALTER TABLE orders ADD COLUMN note text",
		}},
	})

	assert.Contains(t, output, "10:00:00 Deploy request url=https://app.planetscale.com/org/db/deploy-requests/7", output)
	for line := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		assert.Regexp(t, `^10:0[05]:00 `, line, "every replayed line carries a time the apply recorded")
	}
}

// A replayed apply that recorded when it and its step started, but not when
// they ended, reports no duration for either, rather than one measured to the
// time of the replay.
func TestWatchApplyProgressLog_ReplayLeavesOutADurationWithoutARecordedEnd(t *testing.T) {
	const started = "2026-12-04T10:00:00Z"
	output := runLogProgress(t, &apitypes.ProgressResponse{
		ApplyID: "apply-no-end", State: state.Apply.Completed, DatabaseType: storage.DatabaseTypePostgres,
		StartedAt: started,
		Tables: []*apitypes.TableProgressResponse{{
			TaskID: "task-001", TableName: "orders", Status: state.Apply.Completed, ChangeType: "alter",
			StartedAt: started, DDL: "ALTER TABLE app.orders ADD COLUMN note text",
		}},
	})

	assert.Contains(t, output, "Table complete table=orders", output)
	assert.Contains(t, output, "Apply completed", output)
	assert.NotContains(t, output, "duration=", "neither the step nor the apply recorded an end")
}

// A replayed apply that recorded no start reports no apply duration, and a
// step that recorded only its end prints its start at that end, ahead of its
// completion.
func TestWatchApplyProgressLog_ReplayLeavesOutADurationWithoutARecordedStart(t *testing.T) {
	output := runLogProgress(t, &apitypes.ProgressResponse{
		ApplyID: "apply-no-start", State: state.Apply.Completed, DatabaseType: storage.DatabaseTypePostgres,
		CompletedAt: "2026-12-04T10:00:02Z",
		Tables: []*apitypes.TableProgressResponse{{
			TaskID: "task-001", TableName: "orders", Status: state.Apply.Completed, ChangeType: "alter",
			CompletedAt: "2026-12-04T10:00:02Z", DDL: "ALTER TABLE app.orders ADD COLUMN note text",
		}},
	})

	assert.Contains(t, output, "Apply completed", output)
	assert.NotContains(t, output, "duration=", "neither the step nor the apply recorded a start")
	started := strings.Index(output, "10:00:02 Table started table=orders")
	completed := strings.Index(output, "10:00:02 Table complete table=orders")
	require.NotEqual(t, -1, started, "the start is stamped with the recorded end: %s", output)
	require.NotEqual(t, -1, completed, output)
	assert.Less(t, started, completed, "the start prints before the completion")
}

// A staged table shows a row per step, and the summary counts it once: t1's
// two steps both completed, t2's one step and t3's two steps were cancelled,
// and a table whose first step completed before a later one was cancelled
// counts as cancelled, not as a success.
func TestLogEmitter_EmitApplySummaryCountsTablesNotSteps(t *testing.T) {
	t1, t2, t3 := `"public"/""/""/"t1"`, `"public"/""/""/"t2"`, `"public"/""/""/"t3"`
	cases := map[string]struct {
		states map[string]*tableLogState
		want   []string
	}{
		"cancelled while t1 validates": {
			states: map[string]*tableLogState{
				"task:1": {table: t1, status: state.Apply.Completed},
				"task:2": {table: t1, status: state.Apply.Completed},
				"task:3": {table: t2, status: state.Apply.Cancelled},
				"task:4": {table: t3, status: state.Apply.Cancelled},
				"task:5": {table: t3, status: state.Apply.Cancelled},
			},
			want: []string{`tables="1/3 succeeded"`, "cancelled=2"},
		},
		"cancelled after t1's first step": {
			states: map[string]*tableLogState{
				"task:1": {table: t1, status: state.Apply.Completed},
				"task:2": {table: t1, status: state.Apply.Cancelled},
				"task:3": {table: t2, status: state.Apply.Cancelled},
				"task:4": {table: t3, status: state.Apply.Cancelled},
				"task:5": {table: t3, status: state.Apply.Cancelled},
			},
			want: []string{`tables="0/3 succeeded"`, "cancelled=3"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := &logEmitter{applyID: "apply-test"}
			plain := stripANSI(captureOutput(t, func() {
				e.emitApplySummary("cancelled", tc.states, time.Now().Add(-time.Minute), time.Time{}, time.Time{}, "")
			}))
			for _, want := range tc.want {
				assert.Contains(t, plain, want)
			}
		})
	}
}

// A stop and the apply log count the same tables. The apply alters orders on
// two targets, with a staged change of two steps on the first: the stop counts
// two tables, and the apply log of that stopped apply ends with the same two.
func TestStopAndApplyLogCountTheSameTables(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 10, Deployment: "commerce-a", Target: "shop-001"},
		{ID: 11, Deployment: "commerce-a", Target: "shop-002"},
	}
	task := func(id, operationID int64) *storage.Task {
		return &storage.Task{ID: id, ApplyOperationID: &operationID, Namespace: "app", TableName: "orders", State: state.Task.Running}
	}
	stopped, skipped := storage.ControlTableCounts([]*storage.Task{task(1, 10), task(2, 10), task(3, 11)}, ops)
	assert.Equal(t, int64(2), stopped)
	assert.Equal(t, int64(0), skipped)

	row := func(taskID, target string) *apitypes.TableProgressResponse {
		return &apitypes.TableProgressResponse{
			TaskID: taskID, Keyspace: "app", Deployment: "commerce-a", Target: target,
			TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN status INT", Status: state.Apply.Stopped,
		}
	}
	frame := &apitypes.ProgressResponse{
		ApplyID: "apply-test", State: state.Apply.Stopped,
		Tables: []*apitypes.TableProgressResponse{row("1", "shop-001"), row("2", "shop-001"), row("3", "shop-002")},
	}
	poller := &progressPoller{
		ctx: t.Context(), applyID: "apply-test", environment: "staging",
		fetch: func() (*apitypes.ProgressResponse, error) { return frame, nil },
		sleep: func(time.Duration) {},
	}
	var watchErr error
	output := stripANSI(captureOutput(t, func() {
		watchErr = watchApplyProgressLog(poller, logHeartbeatDefault)
	}))
	require.ErrorContains(t, watchErr, "was stopped", "a stopped apply ends the watch with the resume command")
	assert.Contains(t, output, `tables="0/2 succeeded"`, output)
	assert.Contains(t, output, "stopped=2", output)
}
