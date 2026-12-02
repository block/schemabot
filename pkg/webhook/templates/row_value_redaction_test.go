package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

// keyRangeError is an engine error that names the key range it was repairing,
// with the range's bounds quoted from the table's rows.
const keyRangeError = "lockless checksum failed: recopy chunk `account_token` >= \"tok_a3rb\" AND `account_token` < \"tok_a4bj\": failed to delete existing rows on target 0: context deadline exceeded"

// redactedKeyRangeError is keyRangeError as a PR comment shows it: the same
// sentence with the bounds replaced.
const redactedKeyRangeError = "lockless checksum failed: recopy chunk `account_token` &gt;= [value redacted] AND `account_token` &lt; [value redacted]: failed to delete existing rows on target 0: context deadline exceeded"

// An apply whose engine fails while repairing a key range reports that range
// with its bounds, which are values from the table's rows. The PR comment is
// readable by everyone with access to the repository, not the database, so
// every place it shows the error keeps the sentence and drops the values:
// the failed apply's error block, a failed table's last error, a table the
// engine is retrying, a stopped apply, and the engine log lines folded into
// the failure summary.
func TestApplyCommentNeverQuotesRowValues(t *testing.T) {
	base := func(applyState, taskState, applyError, taskError string) string {
		return RenderApplyStatusComment(ApplyStatusCommentData{
			Database:     "testapp",
			Environment:  "staging",
			State:        applyState,
			Engine:       "Spirit",
			ApplyID:      "apply-abc123",
			ErrorMessage: applyError,
			Tables: []TableProgressData{{
				TableName:       "accounts",
				DDL:             "ALTER TABLE `accounts` ADD INDEX `idx_state` (`state`)",
				Status:          taskState,
				PercentComplete: 100,
				ErrorMessage:    taskError,
			}},
		})
	}
	assertRedacted := func(t *testing.T, rendered string) {
		t.Helper()
		assert.NotContains(t, rendered, "tok_a3rb")
		assert.NotContains(t, rendered, "tok_a4bj")
		assert.Contains(t, rendered, redactedKeyRangeError)
	}

	t.Run("failed apply error block", func(t *testing.T) {
		rendered := base(state.Apply.Failed, state.Task.Failed, keyRangeError, keyRangeError)
		assert.Contains(t, rendered, "> ❌ **Error:** "+redactedKeyRangeError)
		assertRedacted(t, rendered)
	})

	t.Run("failed table's last error", func(t *testing.T) {
		rendered := base(state.Apply.Failed, state.Task.Failed, "1 of 2 tables failed", keyRangeError)
		assert.Contains(t, rendered, "> ❌ Last error: "+redactedKeyRangeError)
		assertRedacted(t, rendered)
	})

	t.Run("table the engine is retrying", func(t *testing.T) {
		rendered := base(state.Apply.FailedRetryable, state.Task.FailedRetryable, "", keyRangeError)
		assert.Contains(t, rendered, "> ⚠️ Last error: "+redactedKeyRangeError)
		assertRedacted(t, rendered)
	})

	t.Run("stopped apply error block", func(t *testing.T) {
		rendered := base(state.Apply.Stopped, state.Task.Stopped, keyRangeError, "")
		assert.Contains(t, rendered, "> ⚠️ **Error:** "+redactedKeyRangeError)
		assertRedacted(t, rendered)
	})

	t.Run("engine log lines in the failure summary", func(t *testing.T) {
		at := time.Date(2026, 7, 12, 16, 32, 1, 0, time.UTC)
		rendered := RenderFailureLogs([]LogGroupData{{Entries: []LogEntryData{
			{CreatedAt: at, Level: "error", Message: "[accounts] " + keyRangeError},
		}}}, GitHubIssueCommentMaxChars)
		assert.NotContains(t, rendered, "tok_a3rb")
		assert.NotContains(t, rendered, "tok_a4bj")
		assert.Contains(t, rendered, "recopy chunk `account_token` >= [value redacted] AND `account_token` < [value redacted]: failed to delete")
	})
}

// A sharded or multi-target apply lists each failed member's error in a table
// cell, which is clamped tighter than a comment's error block. The cell drops
// the row values, and a clamp that lands inside a marker never leaves part of
// one behind.
func TestCellErrorNeverQuotesRowValues(t *testing.T) {
	assert.Equal(t,
		"lockless checksum failed: recopy chunk `account_token` >= [value redacted] AND `account_token` < [value redacted]: failed to delete existing rows on target 0: context deadline exceeded",
		sanitizeCellError(keyRangeError))

	long := strings.Repeat("x", maxCellErrorLen-10) + " `id` = \"secret-value\""
	got := sanitizeCellError(long)
	assert.NotContains(t, got, "secret-value")
	assert.NotContains(t, got, "[val")
	assert.True(t, strings.HasSuffix(got, "…"))
}
