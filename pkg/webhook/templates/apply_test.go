package templates

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

func withTemplateTimestamp(t *testing.T, timestamp string) {
	t.Helper()
	original := TimestampFunc
	TimestampFunc = func() string { return timestamp }
	t.Cleanup(func() { TimestampFunc = original })
}

func TestRenderApplyBlockedByCLILockUsesValidUnlockCommand(t *testing.T) {
	rendered := RenderApplyBlockedByOtherPR(ApplyLockConflictData{
		Database:    "example-db",
		Environment: "staging",
		LockOwner:   "cli:testuser@example.local",
		LockCreated: time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
	})

	assert.Contains(t, rendered, "schemabot unlock -d example-db --force")
	assert.NotContains(t, rendered, "schemabot unlock -d example-db -e staging --force")
	assert.Contains(t, rendered, "Ask the lock holder to run `schemabot unlock -d example-db` from their CLI")

	// The lock holder's unlock runs in their terminal, so it starts with the
	// cli name; the force-unlock is a PR-comment command and keeps the bot's
	// trigger word.
	t.Run("cli name", func(t *testing.T) {
		rendered := RenderApplyBlockedByOtherPR(ApplyLockConflictData{
			Database:    "example-db",
			Environment: "staging",
			LockOwner:   "cli:testuser@example.local",
			LockCreated: time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
			CLIName:     "acme schemabot",
		})
		assert.Contains(t, rendered, "Ask the lock holder to run `acme schemabot unlock -d example-db` from their CLI")
		assert.Contains(t, rendered, "```\nschemabot unlock -d example-db --force\n```")
	})

	// Locks are keyed by database and type and the CLI's unlock defaults to
	// mysql, so the lock holder's unlock names the lock's type.
	t.Run("database type", func(t *testing.T) {
		rendered := RenderApplyBlockedByOtherPR(ApplyLockConflictData{
			Database:     "example-db",
			DatabaseType: "postgres",
			Environment:  "staging",
			LockOwner:    "cli:testuser@example.local",
			LockCreated:  time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
		})
		assert.Contains(t, rendered, "Ask the lock holder to run `schemabot unlock -d example-db -t postgres` from their CLI")
		assert.Contains(t, rendered, "```\nschemabot unlock -d example-db --force\n```")
	})

	// The force-unlock is a PR comment, so on a tenant deployment it carries
	// the tenant or the deployment ignores it.
	t.Run("tenant deployment", func(t *testing.T) {
		rendered := RenderApplyBlockedByOtherPR(ApplyLockConflictData{
			Database:    "example-db",
			Environment: "staging",
			LockOwner:   "cli:testuser@example.local",
			LockCreated: time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
			Tenant:      "acme",
		})
		assert.Contains(t, rendered, "```\nschemabot unlock -d example-db --force --tenant acme\n```")
		assert.Contains(t, rendered, "Ask the lock holder to run `schemabot unlock -d example-db` from their CLI",
			"the holder's own CLI unlock addresses its server directly and takes no tenant")
	})
	assert.Contains(t, rendered, "**Locked by**: `testuser` from the CLI")
	assert.NotContains(t, rendered, "example.local",
		"the lock owner's machine is internal detail and stays out of PR markdown")
}

// A PR's lock outlives its apply, so the blocked requester is told the events
// that actually release it. While an apply is still running neither works, so
// the comment names that apply instead of sending the requester to try; when
// the lookup failed, it says only what holds without it.
func TestRenderApplyBlockedByOtherPRNamesWhenTheLockIsReleased(t *testing.T) {
	data := ApplyLockConflictData{
		Database:    "example-db",
		Environment: "staging",
		LockOwner:   "acme/storefront#42",
		LockRepo:    "acme/storefront",
		LockPR:      42,
		LockCreated: time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC),
		LockedApply: LockedDatabaseApply{Checked: true},
	}
	rendered := RenderApplyBlockedByOtherPR(data)
	assert.Contains(t, rendered, "**Locked by**: [acme/storefront#42](https://github.com/acme/storefront/pull/42)")
	assert.Contains(t, rendered, "\nThe lock is released when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n")
	assert.NotContains(t, rendered, "still running")

	t.Run("lock holder's apply running", func(t *testing.T) {
		data := data
		data.LockedApply = LockedDatabaseApply{Checked: true, RunningApplyID: "apply-a1b2", RunningIsLockHolders: true}
		rendered := RenderApplyBlockedByOtherPR(data)
		assert.Contains(t, rendered, "\nThat PR's apply `apply-a1b2` is still running. Once it finishes, the lock is released "+
			"when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n")
	})

	// An apply from another PR still running on the database is named without
	// being attributed to the lock holder.
	t.Run("other apply running", func(t *testing.T) {
		data := data
		data.LockedApply = LockedDatabaseApply{Checked: true, RunningApplyID: "apply-c3d4"}
		rendered := RenderApplyBlockedByOtherPR(data)
		assert.Contains(t, rendered, "\nApply `apply-c3d4` is still running on this database. Once it finishes, the lock is released "+
			"when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n")
		assert.NotContains(t, rendered, "That PR's apply")
	})

	t.Run("lookup failed", func(t *testing.T) {
		data := data
		data.LockedApply = LockedDatabaseApply{}
		rendered := RenderApplyBlockedByOtherPR(data)
		assert.Contains(t, rendered, "\nThe lock is held until that PR is merged or closed.\n")
		assert.NotContains(t, rendered, "`schemabot unlock`",
			"without the lookup an unlock may be refused, so it is not suggested")
	})

	t.Run("tenant deployment", func(t *testing.T) {
		data := data
		data.Tenant = "acme"
		rendered := RenderApplyBlockedByOtherPR(data)
		assert.Contains(t, rendered, "or when `schemabot unlock --tenant acme` is commented on it.")
	})
}

func TestRenderApplyCommentsIncludeEnvironmentInTitle(t *testing.T) {
	t.Run("status title", func(t *testing.T) {
		rendered := RenderApplyStatusComment(ApplyStatusCommentData{
			Database:    "testapp",
			Environment: "production",
			State:       state.Apply.Running,
		})
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Status — Production", firstLine)
		assert.NotContains(t, rendered, "**Elapsed**")
	})

	t.Run("blocked title", func(t *testing.T) {
		rendered := RenderApplyBlockedByPriorEnv("testapp", "production", "staging", "has pending changes", "Apply staging first")
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## ⛔ Apply Blocked — Production", firstLine)
	})
}

func TestUnsafeDropUsageTarget(t *testing.T) {
	tests := []struct {
		name         string
		databaseType string
		changes      []UnsafeChangeData
		want         string
		wantOK       bool
	}{
		{
			name: "drop column",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\""},
			},
			want:   "the dropped column",
			wantOK: true,
		},
		{
			name:         "PostgreSQL drop column classified from DDL",
			databaseType: "postgres",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: `statement removes live structure from table "customers"`, DDL: `ALTER TABLE "customers" DROP COLUMN IF EXISTS "nickname"`},
			},
			want:   "the dropped column",
			wantOK: true,
		},
		{
			name: "MySQL drop column without column keyword",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "destructive change", DDL: "ALTER TABLE `customers` DROP `nickname`"},
			},
			want:   "the dropped column",
			wantOK: true,
		},
		{
			name: "multiple drop columns",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\"; Unsafe operation detected: \"DROP COLUMN `legacy_code`\""},
			},
			want:   "any dropped columns",
			wantOK: true,
		},
		{
			name: "drop table",
			changes: []UnsafeChangeData{
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "the dropped table",
			wantOK: true,
		},
		{
			// The statement already counts the table, so the change type
			// must not count it a second time.
			name:         "undeclared PostgreSQL table drop counts once",
			databaseType: "postgres",
			changes: []UnsafeChangeData{
				{Table: "archived_orders", Reason: `DROP TABLE removes all data from table "archived_orders"`, DDL: `DROP TABLE "public"."archived_orders"`, ChangeType: "drop"},
			},
			want:   "the dropped table",
			wantOK: true,
		},
		{
			// Neither a statement nor a reason names the drop; the change
			// type alone, in whatever case the producer wrote it, supplies it.
			name:         "table drop without statement or reason words falls back to change type",
			databaseType: "postgres",
			changes: []UnsafeChangeData{
				{Table: "archived_orders", Reason: "the table is not declared in the schema files", ChangeType: "DrOp"},
			},
			want:   "the dropped table",
			wantOK: true,
		},
		{
			// A standalone index drop is its own change type, so it never
			// counts as a table drop and yields no application usage target.
			name:         "PostgreSQL drop index is not a table drop",
			databaseType: "postgres",
			changes: []UnsafeChangeData{
				{Table: "orders", Reason: `statement removes live structure from table "orders"`, DDL: `DROP INDEX "orders_status_idx"`, ChangeType: "drop_index"},
			},
			wantOK: false,
		},
		{
			name: "multiple drop tables",
			changes: []UnsafeChangeData{
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
				{Table: "legacy_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "any dropped tables",
			wantOK: true,
		},
		{
			name: "drop column and table",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\""},
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "the dropped table and column",
			wantOK: true,
		},
		{
			name: "multiple drop columns and one drop table",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\"; Unsafe operation detected: \"DROP COLUMN `legacy_code`\""},
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "the dropped table and any dropped columns",
			wantOK: true,
		},
		{
			name: "multiple drop tables and one drop column",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\""},
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
				{Table: "legacy_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "any dropped tables and the dropped column",
			wantOK: true,
		},
		{
			name: "multiple drop columns and tables",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\"; Unsafe operation detected: \"DROP COLUMN `legacy_code`\""},
				{Table: "archived_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
				{Table: "legacy_orders", Reason: "Unsafe operation detected: \"DROP TABLE\""},
			},
			want:   "any dropped tables or columns",
			wantOK: true,
		},
		{
			name: "other unsafe change",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"MODIFY COLUMN\""},
			},
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			databaseType := tt.databaseType
			if databaseType == "" {
				databaseType = "mysql"
			}
			got, ok := unsafeDropApplicationUsageTarget(countUnsafeDrops(tt.changes, databaseType))

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

// A table that has finished copying drains the changes that accumulated on the
// source during the copy. It is a table-level state: the apply header stays
// "In Progress" while the per-table line and summary name the catch-up phase,
// since on a busy table it can run for hours — a plain full bar would read as
// a copy that is quietly done.
func TestRenderApplyStatusComment_CatchingUp(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "catching_up", RowsCopied: 1466232, RowsTotal: 1466232, PercentComplete: 100},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "pending"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status", "apply stays in progress; catching up is table-level")
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "⏩ Catching up on accumulated changes...")
	assert.Contains(t, result, "Rows copied: 1,466,232")
	assert.Contains(t, result, "1 catching up")
}

// The raw Spirit phase names reach the renderer when a stored task predates
// normalization; each drain renders its own named phase, not an unknown
// state.
func TestRenderApplyStatusComment_DrainPhasesFromRawSpiritState(t *testing.T) {
	for raw, wantLine := range map[string]string{
		"applyChangeset": "⏩ Catching up on accumulated changes...",
		"postChecksum":   "⏩ Data verified, applying final changes...",
	} {
		data := ApplyStatusCommentData{
			Database:    "testapp",
			Environment: "staging",
			RequestedBy: "aparajon",
			State:       "running",
			Engine:      "Spirit",
			Tables: []TableProgressData{
				{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: raw, RowsCopied: 1466232, RowsTotal: 1466232, PercentComplete: 100},
			},
		}

		result := RenderApplyStatusComment(data)

		assert.Contains(t, result, wantLine, "raw state %q should render its drain phase", raw)
	}
}

// After the checksum passes, the engine drains the changes that accumulated
// during the verification. It is a table-level state: the apply header stays
// "In Progress" while the per-table line names the post-checksum drain — and
// never rewinds to an indeterminate checksum that already finished.
func TestRenderApplyStatusComment_PostChecksum(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "post_checksum", RowsCopied: 1466232, RowsTotal: 1466232, PercentComplete: 100},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "pending"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status", "apply stays in progress; the post-checksum drain is table-level")
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "⏩ Data verified, applying final changes...")
	assert.Contains(t, result, "Rows copied: 1,466,232")
	assert.Contains(t, result, "1 catching up")
	assert.NotContains(t, result, "Checksumming to verify data")
}

// A table that has finished copying enters the checksum phase, where the engine
// verifies the copied data before cutover. It is a table-level state: the apply
// header stays "In Progress" while the per-table line and summary report
// checksumming, since on a large table the verification can run for hours.
func TestRenderApplyStatusComment_Checksumming(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "checksumming", ChecksumRowsChecked: 321450, ChecksumRowsTotal: 1466232},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "pending"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status", "apply stays in progress; checksumming is table-level")
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "🔍 Checksumming to verify data (21.92%)")
	assert.Contains(t, result, "Rows verified: 321,450 / 1,466,232")
	assert.Contains(t, result, "1 checksumming")
}

// A table slowed by the engine's throttler carries a "(throttled)" annotation
// on its header line — right where the eye checks progress — with the trigger
// explained in a tooltip bullet, so a slow bar reads as deliberate backpressure
// (e.g. thread pressure) rather than a hang. The reason is sanitized at the
// engine boundary, and the annotation renders only on active tables — a
// throttled flag on a terminal table would be stale. Composite reasons join
// their tips, and a reason with an unrecognized signal renders raw with no tip.
func TestRenderApplyStatusComment_Throttled(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "running",
				RowsCopied: 45000, RowsTotal: 100000, PercentComplete: 45,
				Throttled: true, ThrottleReason: "redo-aware 4 > 3"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "pending"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "45.00% (throttled)",
		"the annotation lands on the header line next to the percent")
	assert.Contains(t, result, "- ℹ️ _Throttled: redo-aware 4 > 3 · backing off while the database's active threads exceed its budget ([docs](https://github.com/block/schemabot/blob/main/docs/mysql.md#throttling))_",
		"the reason renders as a tooltip bullet with its tip and the doc link")

	data.Tables[0].ThrottleReason = "redo-aware 4 > 3; commit-latency 112.4ms >= 100ms"
	composite := RenderApplyStatusComment(data)
	assert.Contains(t, composite, "- ℹ️ _Throttled: redo-aware 4 > 3; commit-latency 112.4ms >= 100ms · backing off while the database's active threads exceed its budget; backing off while database writes commit slowly ([docs](https://github.com/block/schemabot/blob/main/docs/mysql.md#throttling))_",
		"concurrently-throttling signals join their tips in reason order")

	data.Tables[0].ThrottleReason = "commit-latency 112.4ms >= `100ms` [gradual]"
	escapedWithTip := RenderApplyStatusComment(data)
	assert.Contains(t, escapedWithTip, "- ℹ️ _Throttled: commit-latency 112.4ms >= `100ms` \\[gradual\\] · backing off while database writes commit slowly ([docs](https://github.com/block/schemabot/blob/main/docs/mysql.md#throttling))_",
		"a recognized reason keeps its code span and escapes the prose around it before its tip is appended")

	data.Tables[0].ThrottleReason = ""
	noReason := RenderApplyStatusComment(data)
	assert.Contains(t, noReason, "45.00% (throttled)")
	assert.NotContains(t, noReason, "ℹ️ Throttled", "no tooltip without a reason")

	data.Tables[0].Throttled = false
	notThrottled := RenderApplyStatusComment(data)
	assert.NotContains(t, notThrottled, "(throttled)")
	assert.NotContains(t, notThrottled, "Throttled")

	data.Tables[0].Throttled = true
	data.Tables[0].ThrottleReason = "signal_a 1_000ms >= `500ms` [gradual]"
	escaped := RenderApplyStatusComment(data)
	assert.Contains(t, escaped, "- ℹ️ _Throttled: signal_a 1_000ms >= `500ms` \\[gradual\\]_",
		"markdown delimiters outside the code span in an unrecognized reason are escaped and render with no tip; an underscore inside a word cannot end the italic span, so it is left as written")

	data.Tables[0].ThrottleReason = "lag on `users`\n# heading `x"
	folded := RenderApplyStatusComment(data)
	assert.Contains(t, folded, "- ℹ️ _Throttled: lag on `users` # heading \\`x_",
		"a reason is folded onto one line, so its # is mid-line text that opens no heading, and a backtick that closes no span is escaped as prose")

	data.Tables[0].ThrottleReason = "lag_ held by @octocat and &#64;hubot"
	mention := RenderApplyStatusComment(data)
	assert.Contains(t, mention, "- ℹ️ _Throttled: lag\\_ held by `@octocat` and \\&#64;hubot_",
		"a mention in the reason reads as code and a character reference as text, so neither notifies anyone; an underscore that ends a word is escaped so it cannot close the italic span")
}

// A throttled checksum verification carries the same header annotation and tooltip
// alongside the verification progress, since the checksum is the other phase the
// engine's throttler paces.
func TestRenderApplyStatusComment_ThrottledChecksumming(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "checksumming",
				ChecksumRowsChecked: 321450, ChecksumRowsTotal: 1466232,
				Throttled: true, ThrottleReason: "threads-running 21 > 18"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "🔍 Checksumming to verify data (21.92%) (throttled)")
	assert.Contains(t, result, "- ℹ️ _Throttled: threads-running 21 > 18 · backing off while the database's active threads exceed its budget ([docs](https://github.com/block/schemabot/blob/main/docs/mysql.md#throttling))_")
}

// Every phase the engine's throttler paces carries "(throttled)" at the end of
// its header, so a throttled table never reads as stalled in any of them, and
// the annotation goes away once the flag clears.
func TestThrottledHeaderEveryPhase(t *testing.T) {
	mk := func(mod func(*TableProgressData)) TableProgressData {
		tb := TableProgressData{TableName: "orders", Status: state.Task.Running, Throttled: true}
		mod(&tb)
		return tb
	}
	cases := map[string]TableProgressData{
		"checksum with a total": mk(func(tb *TableProgressData) {
			tb.Status = state.Task.Checksumming
			tb.ChecksumRowsChecked, tb.ChecksumRowsTotal = 500, 1000
		}),
		"checksum without a total": mk(func(tb *TableProgressData) { tb.Status = state.Task.Checksumming }),
		"starting copy":            mk(func(tb *TableProgressData) { tb.RowsTotal = 1000 }),
		"copying":                  mk(func(tb *TableProgressData) { tb.RowsTotal, tb.RowsCopied, tb.PercentComplete = 1000, 450, 45 }),
		"running without rows":     mk(func(tb *TableProgressData) {}),
		"finalizing copy":          mk(func(tb *TableProgressData) { tb.RowsTotal = 1000; tb.RowsCopied = 1500; tb.PercentComplete = 100 }),
	}
	for name, tb := range cases {
		t.Run(name, func(t *testing.T) {
			var sb strings.Builder
			renderTableProgress(&sb, "", tb, state.Apply.Running, 0, "", apitypes.BuildWork{}, nil)
			header, _, _ := strings.Cut(sb.String(), "\n")
			assert.True(t, strings.HasSuffix(header, " (throttled)"), "header %q", header)
			tb.Throttled = false
			sb.Reset()
			renderTableProgress(&sb, "", tb, state.Apply.Running, 0, "", apitypes.BuildWork{}, nil)
			assert.NotContains(t, sb.String(), "(throttled)")
		})
	}
}

func TestUnsafeDropIndexUsageTargets(t *testing.T) {
	tests := []struct {
		name                string
		databaseType        string
		changes             []UnsafeChangeData
		wantInvisibleTarget string
		wantQueryTarget     string
		wantOK              bool
	}{
		{
			name: "drop index",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP INDEX `idx_customers_email`\""},
			},
			wantInvisibleTarget: "the dropped index",
			wantQueryTarget:     "it",
			wantOK:              true,
		},
		{
			name:         "PostgreSQL drop index classified from DDL",
			databaseType: "postgres",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: `statement removes live structure from table "customers"`, DDL: `DROP INDEX "idx_customers_email"`},
			},
			wantInvisibleTarget: "the dropped index",
			wantQueryTarget:     "it",
			wantOK:              true,
		},
		{
			name: "multiple drop indexes",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP INDEX `idx_customers_email`\"; Unsafe operation detected: \"DROP INDEX `idx_customers_phone`\""},
			},
			wantInvisibleTarget: "any dropped indexes",
			wantQueryTarget:     "them",
			wantOK:              true,
		},
		{
			name: "drop index with drop column",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\"; Unsafe operation detected: \"DROP INDEX `idx_customers_email`\""},
			},
			wantInvisibleTarget: "the dropped index",
			wantQueryTarget:     "it",
			wantOK:              true,
		},
		{
			name: "other unsafe change",
			changes: []UnsafeChangeData{
				{Table: "customers", Reason: "Unsafe operation detected: \"MODIFY COLUMN\""},
			},
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			databaseType := tt.databaseType
			if databaseType == "" {
				databaseType = "mysql"
			}
			gotInvisibleTarget, gotQueryTarget, ok := unsafeDropIndexUsageTargets(countUnsafeDrops(tt.changes, databaseType))

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantInvisibleTarget, gotInvisibleTarget)
			assert.Equal(t, tt.wantQueryTarget, gotQueryTarget)
		})
	}
}

func TestRenderUnsafeChangesBlockedIncludesDropIndexGuidance(t *testing.T) {
	rendered := RenderUnsafeChangesBlocked(PlanCommentData{
		Database:    "testapp",
		SchemaName:  "testapp",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `customers` DROP COLUMN `nickname`, DROP INDEX `idx_customers_email`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "customers", Reason: "Unsafe operation detected: \"DROP COLUMN `nickname`\"; Unsafe operation detected: \"DROP INDEX `idx_customers_email`\""},
		},
	})

	assert.Contains(t, rendered, "**"+glyph.Escalation+" To proceed with these destructive changes**:\n"+
		"1. Deploy application code that no longer reads from or writes to the dropped column.\n"+
		"2. Make the dropped index invisible, then verify application queries no longer rely on it for safe performance.\n"+
		"3. Post this command to confirm 2 unsafe changes on `customers`:\n"+
		"   ```\n   schemabot apply -e staging --allow-unsafe\n   ```\n")
	assert.NotContains(t, rendered, glyph.Tip+" Before allowing", "the steps lead into the command, not a tip of their own")
	assert.NotContains(t, rendered, "reads from or writes to the dropped index")
}

// An apply blocked for unsafe changes is where the operator decides whether to
// pass --allow-unsafe, so the comment carries the same reading the plan comment
// carried: the lint fold, and the guides for the rules its findings name. An
// error-severity finding reaches the comment as an unsafe change carrying the
// lint message, so its guide has text above it explaining the link.
func TestRenderUnsafeChangesBlockedCarriesLintFindingsAndTheirGuides(t *testing.T) {
	rendered := RenderUnsafeChangesBlocked(PlanCommentData{
		Database:    "testapp",
		SchemaName:  "testapp",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []KeyspaceChangeData{
			{Keyspace: "testapp", Statements: []string{"CREATE TABLE `orders` (`id` varchar(36) NOT NULL, PRIMARY KEY (`id`));"}},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "orders", Reason: `Primary key column "id" has type "varchar"`},
		},
		LintRuleNames:  []string{"primary_key", "rename_column"},
		LintViolations: []LintViolationData{{Table: "customers", LinterName: "rename_column", Message: "Column rename detected"}},
	})

	assert.Contains(t, rendered, "Column rename detected", "the lint fold reaches the decision point")
	assert.Contains(t, rendered, ui.PrimaryKeyDocURL, "the blocking finding links its guide")
	assert.Contains(t, rendered, "#renaming-a-column-or-table")
	assert.Less(t, strings.Index(rendered, "📖 **Related guidance:**"), strings.Index(rendered, "To proceed with these destructive changes**"),
		"the reading comes before the command it informs")
}

// The apply-blocked comment classifies drops with the target's parser: a
// PostgreSQL statement whose reason never says DROP still gets the guidance.
// Passing an empty database type here would fall back to the reason and
// render no guidance at all.
func TestRenderUnsafeChangesBlockedClassifiesPostgresDropsFromDDL(t *testing.T) {
	rendered := RenderUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		IsMySQL:      false,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					`ALTER TABLE "customers" DROP COLUMN "nickname", DROP COLUMN "legacy_code";`,
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "customers", Reason: `statement removes live structure from table "customers"`, DDL: `ALTER TABLE "customers" DROP COLUMN "nickname", DROP COLUMN "legacy_code"`},
		},
	})

	assert.Contains(t, rendered, "1. Deploy application code that no longer reads from or writes to any dropped columns.\n")
	assert.NotContains(t, rendered, "the dropped column.")
}

func TestRenderUnsafeChangesBlockedUsesPluralMySQLDropIndexGuidance(t *testing.T) {
	rendered := RenderUnsafeChangesBlocked(PlanCommentData{
		Database:    "testapp",
		SchemaName:  "testapp",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `customers` DROP INDEX `idx_customers_email`, DROP INDEX `idx_customers_phone`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "customers", Reason: "Unsafe operation detected: \"DROP INDEX `idx_customers_email`\"; Unsafe operation detected: \"DROP INDEX `idx_customers_phone`\""},
		},
	})

	assert.Contains(t, rendered, "1. Make any dropped indexes invisible, then verify application queries no longer rely on them for safe performance.\n")
}

func TestRenderUnsafeChangesBlockedDoesNotMentionInvisibleIndexesForVitess(t *testing.T) {
	rendered := RenderUnsafeChangesBlocked(PlanCommentData{
		Database:    "testapp",
		Environment: "staging",
		IsMySQL:     false,
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `customers` DROP INDEX `idx_customers_email`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "customers", Reason: "Unsafe operation detected: \"DROP INDEX `idx_customers_email`\""},
		},
	})

	assert.Contains(t, rendered, "1. Verify application queries no longer rely on the dropped index for safe performance.\n")
	assert.NotContains(t, rendered, "invisible")
}

func TestRenderApplyStatusComment_Running(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 19:42:00 UTC")
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "completed"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "running", RowsCopied: 45000, RowsTotal: 100000, PercentComplete: 45, ETASeconds: 195},
			{TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)", Status: "pending"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.Contains(t, result, "**Status**: In Progress", "the constant title carries no state, so a running apply shows its state in the Status line")
	assert.Contains(t, result, "@aparajon")
	assert.Contains(t, result, "`testapp`")
	assert.Contains(t, result, "— Staging")
	assert.NotContains(t, result, "**Environment**")
	assert.Contains(t, result, "_Last updated: <relative-time datetime=\"2026-06-16T19:42:00Z\">2026-06-16 19:42:00 UTC</relative-time> (2026-06-16 19:42:00 UTC)_")
	assert.NotContains(t, result, "**Last updated**")
	// Progress summary
	assert.Contains(t, result, "📊 1/3 complete")
	assert.Contains(t, result, "1 running (45.00%)")
	assert.Contains(t, result, "1 queued")
	assert.Contains(t, result, "**`users`**")

	// Per-table checks
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "✅ Complete")
	assert.Contains(t, result, "🟩") // green bar for completed

	assert.Contains(t, result, "**`users`**")
	assert.Contains(t, result, "45.00%")
	assert.Contains(t, result, "🟦") // blue bar for running
	assert.Contains(t, result, "45,000 / 100,000")
	assert.Contains(t, result, "ETA: 3m 15s")

	assert.Contains(t, result, "**`products`**")
	assert.Contains(t, result, "Queued")
}

// A Vitess/PlanetScale apply labels its namespace group "Keyspace" (not "Schema"),
// so the engine-aware label selection is exercised distinctly from the MySQL case.
func TestRenderApplyStatusComment_VitessUsesKeyspaceLabel(t *testing.T) {
	result := RenderApplyStatusComment(ApplyStatusCommentData{
		Database:    "boardgames",
		Environment: "staging",
		Engine:      "PlanetScale",
		ApplyID:     "apply-abc",
		State:       state.Apply.Running,
		Tables: []TableProgressData{
			{TableName: "customers", Namespace: "boardgames_sharded", Status: state.Task.Running},
		},
	})
	assert.Contains(t, result, "**Keyspace `boardgames_sharded`**")
}

// The "default" namespace placeholder and the empty namespace both mean "no
// specific namespace": they fold into a single group with no namespace string,
// so the comment renders no meaningless "default" header and never splits the
// same logical no-namespace tables apart.
func TestGroupTablesByNamespaceFoldsDefaultPlaceholder(t *testing.T) {
	groups := groupTablesByNamespace([]TableProgressData{
		{TableName: "a", Namespace: ""},
		{TableName: "b", Namespace: "default"},
	})
	require.Len(t, groups, 1)
	assert.Equal(t, "", groups[0].namespace)
	assert.Len(t, groups[0].tables, 2)
}

// A Vitess apply surfaces each keyspace's VSchema application status (and diff)
// from engine display metadata as a dedicated section, so the PR comment shows
// VSchema progress the same way the CLI does — including a multi-keyspace apply
// where each keyspace tracks independently, and a VSchema-only apply with no
// per-table tasks at all.
func TestRenderApplyStatusComment_VSchema(t *testing.T) {
	t.Run("populated from progress metadata", func(t *testing.T) {
		changesJSON, err := apitypes.EncodeVSchemaChanges([]apitypes.VSchemaChange{
			{Namespace: "commerce", Status: "applied", Diff: `+ "lookup": {}`},
			{Namespace: "commerce_sharded", Status: "applying", Diff: `+ "xxhash": {}`},
		})
		require.NoError(t, err)

		data := ApplyStatusFromProgress(&apitypes.ProgressResponse{
			Database:    "testapp",
			Environment: "staging",
			State:       "running",
			Engine:      "PlanetScale",
			Metadata:    map[string]string{apitypes.VSchemaChangesMetadataKey: changesJSON},
		}, "aparajon")

		require.Len(t, data.VSchemaChanges, 2)
		assert.Equal(t, "commerce", data.VSchemaChanges[0].Namespace)
		assert.Equal(t, "applied", data.VSchemaChanges[0].Status)
		assert.Equal(t, "commerce_sharded", data.VSchemaChanges[1].Namespace)
		assert.Equal(t, "applying", data.VSchemaChanges[1].Status)
	})

	t.Run("renders a VSchema section per keyspace with status and diff", func(t *testing.T) {
		data := ApplyStatusCommentData{
			Database: "testapp", Environment: "staging", RequestedBy: "aparajon",
			State: "running", Engine: "PlanetScale",
			VSchemaChanges: []apitypes.VSchemaChange{
				{Namespace: "commerce", Status: "applied", Diff: `+ "lookup": {}`},
				{Namespace: "commerce_sharded", Status: "applying", Diff: `+ "xxhash": {"type": "xxhash"}`},
			},
		}

		result := RenderApplyStatusComment(data)

		assert.Contains(t, result, "### VSchema")
		assert.Contains(t, result, "**`commerce`**: Applied")
		assert.Contains(t, result, "**`commerce_sharded`**: Applying...")
		assert.Contains(t, result, "```diff")
		assert.Contains(t, result, `+ "xxhash": {"type": "xxhash"}`)
	})

	t.Run("no VSchema change renders no section", func(t *testing.T) {
		data := ApplyStatusCommentData{
			Database: "testapp", Environment: "staging", State: "running", Engine: "Spirit",
			Tables: []TableProgressData{{TableName: "users", Status: "running"}},
		}

		assert.NotContains(t, RenderApplyStatusComment(data), "### VSchema")
	})
}

// A sharded table lists its shards while in flight: a line counting them by
// state, then one line per shard with its state in words, with failures first
// and complete shards last. Past the inline limit the list names only the
// failures and the slowest copiers. A completed table, or one with
// a single shard, lists nothing.
func TestRenderApplyStatusComment_ShardSummary(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 19:42:00 UTC")

	inline := RenderApplyStatusComment(ApplyStatusCommentData{
		Database: "shop", Environment: "staging", State: "running", Engine: "Vitess",
		Tables: []TableProgressData{{
			TableName: "users", Status: "running", PercentComplete: 50,
			Shards: []ShardProgressData{
				{Shard: "-40", Status: "completed", PercentComplete: 100},
				{Shard: "40-80", Status: "running"},
				{Shard: "80-c0", Status: "running", PercentComplete: 45},
				{Shard: "c0-e0", Status: "failed"},
				{Shard: "e0-", Status: "waiting_for_cutover", PercentComplete: 100},
			},
		}},
	})
	assert.Contains(t, inline, "- Shards: 5 (1 failed, 2 copying, 1 waiting for cutover, 1 complete)\n"+
		// Shards are listed in their own order whatever their phase, and one
		// that has not reported progress reads as copying, not 0%.
		"  - ✓ `-40`: complete\n"+
		"  - ◉ `40-80`: copying\n"+
		"  - ◉ `80-c0`: 45%\n"+
		"  - ✗ `c0-e0`: failed\n"+
		"  - ● `e0-`: waiting for cutover\n")

	many := make([]ShardProgressData, 0, 13)
	for i := range 9 {
		many = append(many, ShardProgressData{Shard: fmt.Sprintf("c%d", i), Status: "completed", PercentComplete: 100})
	}
	many = append(many,
		ShardProgressData{Shard: "slow1", Status: "running", PercentComplete: 12},
		ShardProgressData{Shard: "fast1", Status: "running", PercentComplete: 80},
		ShardProgressData{Shard: "ready1", Status: "waiting_for_cutover", PercentComplete: 100},
		ShardProgressData{Shard: "q1", Status: "pending"},
	)
	collapsed := RenderApplyStatusComment(ApplyStatusCommentData{
		Database: "shop", Environment: "staging", State: "running", Engine: "Vitess",
		Tables: []TableProgressData{{TableName: "orders", Status: "running", PercentComplete: 70, Shards: many}},
	})
	// Past the inline limit only failures, the slowest copiers and the shards
	// working past the copy are named; the heading counts the rest, the shard
	// waiting for the cutover among them.
	assert.Contains(t, collapsed, "- Shards: 13 (2 copying, 1 waiting for cutover, 1 queued, 9 complete)\n"+
		"  - ◉ `slow1`: 12%\n"+
		"  - ◉ `fast1`: 80%\n\n")

	// A table waiting on its deploy request, or reverting, is still in flight,
	// so it lists its shards too.
	for _, status := range []string{state.Task.WaitingForDeploy, state.Task.Reverting} {
		phase := RenderApplyStatusComment(ApplyStatusCommentData{
			Database: "shop", Environment: "staging", State: "running", Engine: "Vitess",
			Tables: []TableProgressData{{TableName: "users", Status: status,
				Shards: []ShardProgressData{{Shard: "-80", Status: status}, {Shard: "80-", Status: "completed"}}}},
		})
		assert.Containsf(t, phase, "- Shards: 2 (", "a table %s lists its shards:\n%s", status, phase)
		assert.Containsf(t, phase, "  - ✓ `80-`: complete\n", "a table %s lists its shards:\n%s", status, phase)
	}

	// Suppressed once the table completes — no shard line even with shard rows.
	done := RenderApplyStatusComment(ApplyStatusCommentData{
		Database: "shop", Environment: "staging", State: "completed", Engine: "Vitess",
		Tables: []TableProgressData{{TableName: "users", Status: "completed",
			Shards: []ShardProgressData{{Shard: "-80", Status: "completed"}, {Shard: "80-", Status: "completed"}}}},
	})
	assert.NotContains(t, done, "- Shards:")

	// A single shard adds no signal — no breakdown.
	single := RenderApplyStatusComment(ApplyStatusCommentData{
		Database: "shop", Environment: "staging", State: "running", Engine: "Vitess",
		Tables: []TableProgressData{{TableName: "users", Status: "running", PercentComplete: 30,
			Shards: []ShardProgressData{{Shard: "0", Status: "running", PercentComplete: 30}}}},
	})
	assert.NotContains(t, single, "- Shards:")
}

// A PlanetScale apply in a deploy-request phase renders its first-class phase
// header (not a generic "In Progress") and offers the operator a cancel action —
// PlanetScale changes are externally authoritative, so before cutover they can
// only be permanently cancelled, not paused and resumed.
func TestRenderApplyStatusComment_ValidatingDeployRequest(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "boardgames",
		Environment: "staging",
		RequestedBy: "aparajon",
		ApplyID:     "apply-7aa13cf03496454b",
		State:       state.Apply.ValidatingDeployRequest,
		Engine:      "PlanetScale",
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.Contains(t, result, "**Status**: Validating Deploy Request")
	assert.Contains(t, result, "To cancel this schema change:")
	assert.Contains(t, result, "schemabot cancel apply-7aa13cf03496454b -e staging")
}

// The in-progress footer offers the right terminal action per engine across the
// active states that share the stop/cancel footer: resumable engines (Spirit)
// can be stopped and later resumed, while PlanetScale changes are externally
// authoritative and can only be permanently cancelled.
func TestRenderApplyStatusComment_StopOrCancelFooterByEngine(t *testing.T) {
	for _, tc := range []struct {
		name        string
		engine      string
		state       string
		wantAction  string
		otherAction string
	}{
		{"planetscale running cancels", "PlanetScale", state.Apply.Running, "schemabot cancel apply-abc123 -e staging", "schemabot stop apply-abc123 -e staging"},
		{"planetscale failed-retryable cancels", "PlanetScale", state.Apply.FailedRetryable, "schemabot cancel apply-abc123 -e staging", "schemabot stop apply-abc123 -e staging"},
		{"spirit running stops", "Spirit", state.Apply.Running, "schemabot stop apply-abc123 -e staging", "schemabot cancel apply-abc123 -e staging"},
		{"spirit failed-retryable stops", "Spirit", state.Apply.FailedRetryable, "schemabot stop apply-abc123 -e staging", "schemabot cancel apply-abc123 -e staging"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := ApplyStatusCommentData{
				Database:    "testapp",
				Environment: "staging",
				RequestedBy: "aparajon",
				ApplyID:     "apply-abc123",
				State:       tc.state,
				Engine:      tc.engine,
				Tables: []TableProgressData{
					{TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", Status: state.Task.Running, PercentComplete: 40},
				},
			}

			result := RenderApplyStatusComment(data)

			assert.Contains(t, result, tc.wantAction)
			assert.NotContains(t, result, tc.otherAction)
		})
	}
}

// A PlanetScale apply links its deploy request so the operator can follow the
// deploy's own progress (the comment does not otherwise surface it). The link is
// omitted when no deploy request exists yet.
func TestRenderApplyStatusComment_DeployRequestLink(t *testing.T) {
	base := ApplyStatusCommentData{
		Database: "boardgames", Environment: "staging", RequestedBy: "aparajon",
		ApplyID: "apply-7aa13cf03496454b", State: state.Apply.Running, Engine: "PlanetScale",
		Tables: []TableProgressData{{TableName: "customers", Status: state.Task.Running}},
	}

	withURL := base
	withURL.DeployRequestURL = "https://app.planetscale.com/block-staging/boardgames/deploy-requests/103"
	result := RenderApplyStatusComment(withURL)
	assert.Contains(t, result, "Deploy request: https://app.planetscale.com/block-staging/boardgames/deploy-requests/103")

	// No deploy request yet — no link line.
	assert.NotContains(t, RenderApplyStatusComment(base), "Deploy request:")
}

// A copy that has begun but not yet reached 1% shows the true fraction
// computed from the row counts — in the running summary and on the table's
// progress line — so early progress on a huge table reads as the small
// fraction it is instead of a rounded-up 1%. The bar still lights its first
// segment so the copy reads as started.
func TestRenderApplyStatusComment_SubPercentRowCopyShowsFraction(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Running,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.Completed},
			{TableName: "orders", Status: state.Task.Running, RowsCopied: 3_000, RowsTotal: 1_604_159, PercentComplete: 0},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "1 running (0.19%)")
	assert.Contains(t, result, "**`orders`**: "+ui.ProgressBarRowCopy(1)+" 0.19%")
	assert.Contains(t, result, "Rows: 3,000 / 1,604,159")
	assert.NotContains(t, result, " 0%")
}

func TestRenderApplyStatusComment_StartingCopyBeforeRowsReported(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Running,
		Engine:      "PlanetScale",
		Tables: []TableProgressData{
			{TableName: "customers", DDL: "ALTER TABLE `customers` ADD INDEX `idx_updated_at`(`updated_at`)", Status: state.Task.Running, RowsCopied: 0, RowsTotal: 144_484_274, PercentComplete: 0},
		},
	}

	result := RenderApplyStatusComment(data)

	// Row total is known but nothing has copied yet (VReplication ramp-up).
	// Show a starting indicator and the row total, never a bare 0% bar that
	// reads as stuck.
	assert.Contains(t, result, "**`customers`**: ⏳ Starting copy...")
	assert.Contains(t, result, "Rows: 0 / 144,484,274")
	assert.NotContains(t, result, " 0%")
}

func TestRenderApplyStatusComment_EstimateExceeded(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Running,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", Status: state.Task.Completed},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: state.Task.Running, RowsCopied: 145000, RowsTotal: 100000, PercentComplete: 145},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "1 running (finalizing copy)")
	assert.Contains(t, result, ui.ProgressBarActivity()+" Finalizing copy")
	assert.Contains(t, result, "- Rows copied: 145,000 so far\n- ℹ️ _"+ui.EstimateExceededTooltip+"_")
	assert.NotContains(t, result, "[ℹ️](##")
	assert.NotContains(t, result, "<br>")
	assert.NotContains(t, result, "145%")
	assert.NotContains(t, result, "100%")
	assert.NotContains(t, result, "100,000 / 100,000")
}

func TestRenderApplyStatusComment_UsesOneRenderTimestamp(t *testing.T) {
	original := TimestampFunc
	timestamps := []string{"2026-06-16 19:42:00 UTC", "2026-06-16 19:42:01 UTC"}
	TimestampFunc = func() string {
		ts := timestamps[0]
		timestamps = timestamps[1:]
		return ts
	}
	t.Cleanup(func() { TimestampFunc = original })

	result := RenderApplyStatusComment(ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Running,
		ApplyID:     "apply-abc123",
	})

	assert.Contains(t, result, "*Applied by @aparajon at 2026-06-16 19:42:00 UTC*")
	assert.Contains(t, result, "<relative-time datetime=\"2026-06-16T19:42:00Z\">2026-06-16 19:42:00 UTC</relative-time>")
	assert.NotContains(t, result, "2026-06-16 19:42:01 UTC")
}

func TestRenderApplyStatusComment_Completed(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "completed",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "completed"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "completed"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status — Staging")
	assert.Contains(t, result, "**Status**: Applied")
	assert.Contains(t, result, "**`orders`**")
	// Progress summary line
	assert.Contains(t, result, "📊 2/2 complete")
	// Each table has "✅ Complete" = 2 total
	assert.Equal(t, 2, strings.Count(result, "Complete"))
	assert.NotContains(t, result, "Last updated")
}

func TestRenderApplyStatusComment_SQLFencesAreTopLevel(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Completed,
		Tables: []TableProgressData{
			{
				TableName: "example_cursor",
				DDL: "CREATE TABLE `example_cursor` (" +
					"`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, " +
					"`source` VARCHAR(64) NOT NULL, " +
					"PRIMARY KEY (`id`)" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
				Status: state.Task.Completed,
			},
			{
				TableName: "example_state",
				DDL:       "ALTER TABLE `example_state` MODIFY COLUMN `version` VARCHAR(100) NOT NULL",
				Status:    state.Task.Completed,
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "**`example_cursor`**")
	assert.NotContains(t, result, "\n- **`")
	assert.NotContains(t, result, "\n  ```sql")
	assert.NotContains(t, result, "\n  CREATE TABLE")
	assert.Contains(t, result, "**`example_cursor`**:")
	assert.Contains(t, result, "\n```sql\nCREATE TABLE `example_cursor`")
	assert.Contains(t, result, "\n```\n\n**`example_state`**:")
	assert.Contains(t, result, "\n```sql\nALTER TABLE `example_state`")
}

func TestRenderApplyStatusComment_Failed(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  "aparajon",
		State:        "failed",
		Engine:       "Spirit",
		ErrorMessage: "lock wait timeout exceeded",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "completed"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "failed", PercentComplete: 30},
			{TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)", Status: state.Task.Cancelled},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status — Staging")
	assert.Contains(t, result, "**Status**: Failed")
	assert.Contains(t, result, "❌ **Error:**")
	assert.Contains(t, result, "lock wait timeout exceeded")
	assert.Contains(t, result, "🟥") // red bar for failed table
	assert.Contains(t, result, "❌ Failed")
	assert.Contains(t, result, "🚫 Cancelled (not started)")
	// Progress summary
	assert.Contains(t, result, "📊 1/3 complete")
	assert.Contains(t, result, "1 failed")
	assert.Contains(t, result, "1 cancelled")
	assert.Contains(t, result, presentation.RetryLabel+":")
	assert.Contains(t, result, "schemabot apply -e staging")
}

// A schema change the engine rejected before copying a single row (e.g. a
// failed preflight check) must not render a progress bar: a red 0% bar reads
// as a copy that started and stalled, when in fact nothing ran. The row reads
// as a failed check instead.
func TestRenderApplyStatusComment_FailedBeforeRowCopyHasNoProgressBar(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "qa",
		State:       state.Apply.Failed,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{
				TableName: "profiles",
				DDL:       "ALTER TABLE `profiles` MODIFY COLUMN `consent_version` enum('V1','V2') NULL",
				Status:    state.Task.Failed,
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "**`profiles`**: ❌ Failed\n")
	assert.NotContains(t, result, "🟥", "no red bar segments for a copy that never started")
	assert.NotContains(t, result, "⬜", "no empty bar segments for a copy that never started")
}

// A failure after row copy made progress keeps the red progress bar: the bar
// truthfully shows how far the copy got before the engine gave up.
func TestRenderApplyStatusComment_FailedAfterCopyProgressKeepsBar(t *testing.T) {
	tests := []struct {
		name  string
		table TableProgressData
	}{
		{
			name: "percent reported",
			table: TableProgressData{
				TableName:       "users",
				Status:          state.Task.Failed,
				PercentComplete: 30,
				RowsCopied:      300,
				RowsTotal:       1000,
			},
		},
		{
			name: "rows copied but percent still zero",
			table: TableProgressData{
				TableName:  "users",
				Status:     state.Task.Failed,
				RowsCopied: 42,
				RowsTotal:  1000000,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := ApplyStatusCommentData{
				Database:    "testapp",
				Environment: "staging",
				State:       state.Apply.Failed,
				Tables:      []TableProgressData{tt.table},
			}

			result := RenderApplyStatusComment(data)

			assert.Contains(t, result, "❌ Failed")
			assert.Contains(t, result, "🟥", "failed bar shows the progress the copy actually made")
		})
	}
}

func TestTerminalStatusAndSummaryCommentTitlesAreDistinct(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:     "testapp",
		Environment:  "staging",
		State:        state.Apply.Failed,
		ErrorMessage: "lock wait timeout exceeded",
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.Failed},
		},
	}

	statusTitle := strings.SplitN(RenderApplyStatusComment(data), "\n", 2)[0]
	summaryTitle := strings.SplitN(RenderApplySummaryComment(data), "\n", 2)[0]

	assert.Equal(t, "## Schema Change Status — Staging", statusTitle)
	assert.Equal(t, "## ❌ Schema Change Failed — Staging", summaryTitle)
}

// A failed table surfaces its own error below its row when that error adds
// detail beyond the apply-level error block, so an operator reading a
// multi-table failure can attribute each failure to its table. A table whose
// error is identical to the apply-level message is not repeated below the row
// — the block above the table list already carries it.
func TestRenderApplyStatusComment_FailedTableErrorLine(t *testing.T) {
	render := func(applyError, tableError string, percentComplete int) string {
		return RenderApplyStatusComment(ApplyStatusCommentData{
			Database:     "testapp",
			Environment:  "staging",
			State:        state.Apply.Failed,
			Engine:       "Spirit",
			ApplyID:      "apply-abc123",
			ErrorMessage: applyError,
			Tables: []TableProgressData{{
				TableName:       "users",
				DDL:             "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Status:          state.Task.Failed,
				PercentComplete: percentComplete,
				ErrorMessage:    tableError,
			}},
		})
	}

	t.Run("table error distinct from apply error renders below the row", func(t *testing.T) {
		result := render("1 of 2 tables failed", "preflight enumReorder check failed", 35)
		assert.Contains(t, result, "> ❌ **Error:** 1 of 2 tables failed")
		assert.Contains(t, result, "> ❌ Last error: preflight enumReorder check failed")
	})

	t.Run("table error identical to apply error is not repeated", func(t *testing.T) {
		result := render("preflight enumReorder check failed", "preflight enumReorder check failed", 35)
		assert.Contains(t, result, "> ❌ **Error:** preflight enumReorder check failed")
		assert.NotContains(t, result, "> ❌ Last error:")
		assert.Equal(t, 1, strings.Count(result, "preflight enumReorder check failed"))
	})

	t.Run("apply error naming the table is not repeated below the row", func(t *testing.T) {
		result := render("table users failed: preflight enumReorder check failed", "preflight enumReorder check failed", 0)
		assert.Contains(t, result, "> ❌ **Error:** table users failed: preflight enumReorder check failed")
		assert.NotContains(t, result, "> ❌ Last error:")
		assert.Equal(t, 1, strings.Count(result, "preflight enumReorder check failed"))
	})

	t.Run("table without an error renders no error line", func(t *testing.T) {
		result := render("apply-level failure", "", 35)
		assert.NotContains(t, result, "> ❌ Last error:")
	})

	t.Run("table error differing only by whitespace is not repeated", func(t *testing.T) {
		result := render("preflight enumReorder check failed", "preflight enumReorder check failed\n", 35)
		assert.NotContains(t, result, "> ❌ Last error:")
	})

	t.Run("all-whitespace table error renders no error line", func(t *testing.T) {
		result := render("apply-level failure", "  \n", 35)
		assert.NotContains(t, result, "> ❌ Last error:")
	})

	t.Run("pre-copy failure renders error line without a progress bar", func(t *testing.T) {
		result := render("1 of 2 tables failed", "preflight enumReorder check failed", 0)
		assert.Contains(t, result, "**`users`**: ❌ Failed\n")
		assert.Contains(t, result, "> ❌ Last error: preflight enumReorder check failed")
		assert.NotContains(t, result, "0%")
	})
}

// A retryable failure is operator-recovery state, not a user-facing outcome:
// the comment keeps the in-progress headline, surfaces the retry and its last
// error on the affected table, and tells the user SchemaBot retries
// automatically.
func TestRenderApplyStatusComment_FailedRetryable(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.FailedRetryable,
		Engine:      "Spirit",
		ApplyID:     "apply-abc123",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
			{
				TableName:       "users",
				DDL:             "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Status:          state.Task.FailedRetryable,
				PercentComplete: 35,
				ErrorMessage:    "remote deployment unavailable",
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.NotContains(t, result, "Failed_retryable")
	assert.NotContains(t, result, "failed_retryable")
	// The retryable state is communicated on the always-present Status line.
	assert.Contains(t, result, "**Status**: Retrying")
	// The retry detail lives on the affected table, not in the headline, and
	// counts the upcoming retry against the operator redispatch budget.
	assert.Contains(t, result, "🔄 Interrupted — retrying automatically (attempt 1/10)")
	assert.Contains(t, result, "> ⚠️ Last error: remote deployment unavailable")
	assert.Contains(t, result, "🟧") // orange bar for the interrupted table
	// Progress summary counts the retrying table.
	assert.Contains(t, result, "1/2 complete")
	assert.Contains(t, result, "1 retrying")
	// Footer explains automatic retry — including the failure outcome when
	// retries are exhausted — and offers stop, not a manual re-apply.
	assert.Contains(t, result, "SchemaBot retries automatically and marks it failed if retries are exhausted")
	assert.Contains(t, result, "schemabot stop apply-abc123 -e staging")
	assert.NotContains(t, result, "transient")
	assert.NotContains(t, result, "schemabot apply -e staging")
}

// A remote data plane retries its failures on its own: the stored apply stays
// active through the pause, so only the task rows carry it. The comment must
// still read as Retrying — status line, table detail, and retry footer — but
// without an attempt count, because the data plane's attempt number does not
// cross the wire and the stored redispatch count is not it.
func TestRenderApplyStatusComment_RemoteRetryablePauseDerivesRetryingFromTasks(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Running,
		Engine:      "Spirit",
		ApplyID:     "apply-abc123",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
			{
				TableName:       "users",
				DDL:             "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Status:          state.Task.FailedRetryable,
				PercentComplete: 35,
				ErrorMessage:    "failed to execute chunklet insert: Error 1041 (HY000): Out of memory",
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "**Status**: Retrying")
	assert.NotContains(t, result, "**Status**: In Progress")
	assert.Contains(t, result, "🔄 Interrupted — retrying automatically\n")
	assert.NotContains(t, result, "(attempt")
	assert.Contains(t, result, "> ⚠️ Last error: failed to execute chunklet insert: Error 1041 (HY000): Out of memory")
	assert.Contains(t, result, "1 retrying")
	assert.Contains(t, result, "SchemaBot retries automatically and marks it failed if retries are exhausted")
	assert.Contains(t, result, "schemabot stop apply-abc123 -e staging")
	assert.NotContains(t, result, "To stop this schema change:")
}

// A retryable apply that has already been redispatched shows how much of the
// operator retry budget the next attempt consumes, so a watcher can tell a
// transient blip (attempt 2/10) from an apply that is about to exhaust its
// retries (attempt 9/10).
func TestRenderApplyStatusComment_FailedRetryableCountsAttempts(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.FailedRetryable,
		Engine:      "Spirit",
		ApplyID:     "apply-abc123",
		Attempt:     4,
		Tables: []TableProgressData{
			{
				TableName: "users",
				DDL:       "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Status:    state.Task.FailedRetryable,
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "🔄 Interrupted — retrying automatically (attempt 5/10)")
}

// Every apply state must render a human-readable headline. Raw snake_case
// state constants are internal vocabulary and must never appear in a PR
// comment title, including for states added after this test.
func TestApplyHeaderNeverLeaksRawStateConstants(t *testing.T) {
	applyStates := reflect.ValueOf(state.Apply)
	for _, field := range applyStates.Fields() {
		stateValue := field.String()
		t.Run(stateValue, func(t *testing.T) {
			var sb strings.Builder
			writeApplyHeader(&sb, ApplyStatusCommentData{State: stateValue})
			header := sb.String()
			require.NotEmpty(t, header)
			assert.NotContains(t, header, "_", "header for state %q leaks a raw state constant", stateValue)
		})
	}
}

// Storage task states arrive uppercase; the renderer must normalize them so a
// retrying task never falls through to the running renderer.
func TestRenderApplyStatusComment_FailedRetryableUppercaseStatus(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.FailedRetryable,
		Tables: []TableProgressData{
			{TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", Status: "FAILED_RETRYABLE"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "🔄 Interrupted — retrying automatically")
	assert.NotContains(t, result, "Running...")
}

// Engine errors can span multiple lines; every line must stay inside the
// blockquote so the error cannot break the structure of the rest of the
// comment.
func TestRenderApplyStatusComment_FailedRetryableMultilineError(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.FailedRetryable,
		Tables: []TableProgressData{
			{
				TableName:    "users",
				DDL:          "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Status:       state.Task.FailedRetryable,
				ErrorMessage: "rpc error: code = Unavailable\ndesc = upstream connect error",
			},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "> ⚠️ Last error: rpc error: code = Unavailable\n> desc = upstream connect error")
}

func TestRenderApplyStatusComment_Stopped(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  "aparajon",
		State:        "stopped",
		Engine:       "Spirit",
		ErrorMessage: "remote apply remote-123 remained stopped after start grace period 30s",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "completed"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "stopped", RowsCopied: 72000, RowsTotal: 100000, PercentComplete: 72},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status — Staging")
	assert.Contains(t, result, "**Status**: Stopped")
	assert.Contains(t, result, "🟧") // orange bar for stopped
	assert.Contains(t, result, "⏹️ Stopped at 72.00%")
	assert.Contains(t, result, "72,000 / 100,000")
	// Progress summary
	assert.Contains(t, result, "📊 1/2 complete")
	assert.Contains(t, result, "1 stopped")
	// The heading already says the apply is stopped, so the error is context
	// with the attention glyph, not a fresh failure.
	assert.Contains(t, result, "> ⚠️ **Error:** remote apply remote-123 remained stopped after start grace period 30s")
	assert.NotContains(t, result, "❌")
	assert.Contains(t, result, "schemabot start")
}

func TestRenderApplyStatusComment_Resuming(t *testing.T) {
	// While an apply is resuming, the data plane has not yet reported whether the
	// change continues from its checkpoint or restarts from scratch, so the row-copy
	// percent is indeterminate. Non-terminal tables render state-only ("Resuming…")
	// even though they still carry the pre-stop counters; already-terminal tables
	// keep their final state.
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Resuming,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "completed"},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: "running", RowsCopied: 21000, RowsTotal: 100000, PercentComplete: 21},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.Contains(t, result, "🔄 Resuming…")
	assert.NotContains(t, result, "21%", "the indeterminate resume window must not show the stale pre-stop percent")
	assert.NotContains(t, result, "21,000 / 100,000", "the indeterminate resume window must not show stale row counts")
	// An already-terminal table keeps its final state during resume.
	assert.Contains(t, result, "✅ Complete")
}

// A cancelled schema change (e.g. a PlanetScale deploy request that was stopped,
// which is permanent) is terminal: the comment must not offer resume and must
// tell the operator a new schema change is required.
func TestRenderApplyStatusComment_Cancelled(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Cancelled,
		Engine:      "PlanetScale",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "cancelled"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status — Staging")
	assert.Contains(t, result, "**Status**: Cancelled")
	assert.Contains(t, result, "cannot be resumed")
	assert.Contains(t, result, "Open a new schema change")
	assert.NotContains(t, result, "schemabot start", "a cancelled change is permanent — no resume affordance")
}

func TestRenderApplyStatusComment_WaitingForCutover(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  "aparajon",
		State:        "waiting_for_cutover",
		Engine:       "Spirit",
		DeferCutover: true,
		Tables: []TableProgressData{
			{TableName: "orders", Status: "waiting_for_cutover"},
			{TableName: "users", Status: "waiting_for_cutover"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "Waiting for Cutover")
	assert.Contains(t, result, "🟨") // yellow bar
	assert.Contains(t, result, "schemabot cutover")
}

// A non-deferred apply parked at waiting_for_cutover cuts over on its own —
// the drive is the cutover actor — so the footer must tell the operator no
// action is needed instead of offering the manual cutover command.
func TestRenderApplyStatusComment_WaitingForCutoverAutomatic(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.WaitingForCutover,
		Engine:      "PlanetScale",
		Tables: []TableProgressData{
			{TableName: "orders", Status: state.Task.WaitingForCutover},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "Waiting for Cutover")
	assert.Contains(t, result, "SchemaBot triggers cutover automatically — no action needed.")
	assert.NotContains(t, result, "schemabot cutover", "offering the manual command tells the operator to act when no action is needed")
}

func TestRenderApplyStatusComment_Recovering(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Recovering,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", Status: state.Task.Completed},
			{TableName: "users", Status: state.Task.Recovering},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "Recovering")
	assert.Contains(t, result, "1 recovering")
	// Recovery runs on its own — blue in-progress bar, not the yellow
	// operator-attention bar.
	assert.Contains(t, result, ui.ProgressBarActivity()+" Recovering state...")
	assert.Contains(t, result, "Cutover will be available once recovery completes")
	assert.NotContains(t, result, "schemabot cutover")
}

func TestRenderApplyStatusComment_RecoveringCopyingRows(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Recovering,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.Recovering, RowsCopied: 420, RowsTotal: 1000, PercentComplete: 42, ETASeconds: 120},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "Row copy in progress (42.00%)")
	assert.Contains(t, result, "Rows: 420 / 1,000 · ETA: 2m")
	assert.Contains(t, result, "Row copy is in progress (42.00%)")
	assert.Contains(t, result, "progress returns to the normal row-copy view")
	assert.Contains(t, result, "Recovering after restart")
	assert.NotContains(t, result, "Cutover will be available once recovery completes")
	assert.NotContains(t, result, "schemabot cutover")
}

// A copying table shows its planned size beside the row counts, before the
// ETA, and a stopped one keeps it. A table the plan had no estimate for shows
// the row counts alone, and a queued table shows the plan's row estimate.
func TestRenderApplyStatusComment_TableSizeBesideRows(t *testing.T) {
	bytes := int64(23_400_000_000)
	for _, tt := range []struct {
		name  string
		table TableProgressData
		state string
		want  string
	}{
		{
			name:  "running with ETA",
			state: state.Apply.Running,
			table: TableProgressData{TableName: "orders", Status: state.Task.Running, RowsCopied: 1_234_567, RowsTotal: 48_200_000, PercentComplete: 2, ETASeconds: 720, EstimatedBytes: &bytes},
			want:  "- Rows: 1,234,567 / 48,200,000 · ~23.4 GB · ETA: 12m\n",
		},
		{
			name:  "running without ETA",
			state: state.Apply.Running,
			table: TableProgressData{TableName: "orders", Status: state.Task.Running, RowsCopied: 1_234_567, RowsTotal: 48_200_000, PercentComplete: 2, EstimatedBytes: &bytes},
			want:  "- Rows: 1,234,567 / 48,200,000 · ~23.4 GB\n",
		},
		{
			name:  "stopped",
			state: state.Apply.Stopped,
			table: TableProgressData{TableName: "orders", Status: state.Task.Stopped, RowsCopied: 1_234_567, RowsTotal: 48_200_000, PercentComplete: 2, EstimatedBytes: &bytes},
			want:  "- Rows: 1,234,567 / 48,200,000 · ~23.4 GB\n",
		},
		{
			name:  "no estimate",
			state: state.Apply.Running,
			table: TableProgressData{TableName: "orders", Status: state.Task.Running, RowsCopied: 1_234_567, RowsTotal: 48_200_000, PercentComplete: 2, ETASeconds: 720},
			want:  "- Rows: 1,234,567 / 48,200,000 · ETA: 12m\n",
		},
		{
			// A queued table has reported nothing yet, so it shows the
			// plan's estimates, both approximate.
			name:  "queued",
			state: state.Apply.Running,
			table: TableProgressData{TableName: "orders", Status: state.Task.Pending, EstimatedRows: new(int64(48_200_000)), EstimatedBytes: &bytes},
			want:  "```\n- Rows: ~48.2M · ~23.4 GB\n",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.table.DDL = "ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`)"
			result := RenderApplyStatusComment(ApplyStatusCommentData{
				Database: "testapp", Environment: "staging", State: tt.state, Engine: "Spirit",
				Tables: []TableProgressData{tt.table},
			})
			assert.Contains(t, result, tt.want)
		})
	}
}

// A queued table the plan had no row estimate for shows no rows line at all,
// rather than an empty or zero estimate.
func TestQueuedTableWithoutAnEstimateHasNoRowsLine(t *testing.T) {
	out := RenderApplyStatusComment(ApplyStatusCommentData{ApplyID: "a1", Database: "app", Environment: "staging", State: state.Apply.Pending, Engine: "Spirit",
		Tables: []TableProgressData{{TableName: "orders", Status: state.Task.Pending, DDL: "ALTER TABLE `orders` ADD COLUMN `note` text"}}})
	assert.NotContains(t, out, "Rows:")
}

func TestRenderApplyStatusComment_CuttingOver(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "cutting_over",
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", Status: "cutting_over"},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "Cutting Over")
	// Cutover is automatic work: it renders the blue in-progress bar. Yellow
	// is reserved for states where the operator holds the next move.
	assert.Contains(t, result, ui.ProgressBarActivity()+" 🔄 Cutting over...")
	assert.NotContains(t, result, ui.ProgressBarWaitingCutover()+" 🔄 Cutting over...")
}

func TestRenderApplyStatusComment_NoTables(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       "running",
		Engine:      "Spirit",
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
}

func TestRenderApplyStatusComment_NoRequestedBy(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       "running",
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "*Started at")
	assert.NotContains(t, result, "@")
}

// A status comment rendered after the apply starts keeps the timeline anchored
// to the apply's actual start time.
func TestRenderApplyStatusComment_StartedAtUsesApplyStart(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 20:00:00 UTC") // render time, ~18m after start
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Running,
		StartedAt:   "2026-06-16T19:42:00Z",
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "*Started at 2026-06-16 19:42:00 UTC*")
	assert.NotContains(t, result, "*Started at 2026-06-16 20:00:00 UTC*")
}

// A terminal summary comment keeps the same start time as the in-place status
// comment, even when the final summary is rendered after completion.
func TestRenderApplySummaryComment_StartedAtUsesApplyStart(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 20:00:00 UTC")
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Failed,
		StartedAt:   "2026-06-16T19:42:00Z",
		CompletedAt: "2026-06-16T19:59:00Z",
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "*Started at 2026-06-16 19:42:00 UTC*")
	assert.NotContains(t, result, "*Started at 2026-06-16 20:00:00 UTC*")
}

// Every apply comment edits itself in place as the apply runs, so the line
// naming who applied it carries the apply's start time rather than the time of
// the latest edit. The "Last updated" footer is what shows the edit time.
func TestApplyCommentsShowAppliedByAtTheApplyStart(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 20:00:00 UTC") // render time, ~18m after start
	const (
		startedAt = "2026-06-16T19:42:00Z"
		appliedBy = "*Applied by @mona at 2026-06-16 19:42:00 UTC*"
		editTime  = "*Applied by @mona at 2026-06-16 20:00:00 UTC*"
	)
	cases := map[string]string{
		"single database": RenderApplyStatusComment(ApplyStatusCommentData{
			Database: "testapp", Environment: "staging", State: state.Apply.Running,
			RequestedBy: "mona", StartedAt: startedAt,
		}),
		"sharded": RenderShardedApplyComment(ShardedApplyData{
			Database: "testapp", Environment: "staging", State: state.Apply.Running,
			ApplyID: "apply-x", RequestedBy: "mona", StartedAt: startedAt,
		}),
		"multi deployment": RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
			Model:   presentation.Derive([]presentation.Operation{rollingOp("us", so.Running)}),
			ApplyID: "apply-123", Environment: "production", RequestedBy: "mona", StartedAt: startedAt,
		}),
	}
	for name, out := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Contains(t, out, appliedBy)
			assert.NotContains(t, out, editTime)
		})
	}
}

// The locked apply comment says when the command was posted, not when the
// comment rendered: planning and lock acquisition both happen after the
// request, so the request time reads no later than the lock time.
func TestRenderPlanComment_RequestedAtIsWhenTheCommandWasPosted(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 19:42:30 UTC") // render time, after planning
	out := RenderPlanComment(PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true,
		RequestedBy: "mona", RequestedAt: time.Date(2026, 6, 16, 19, 42, 0, 0, time.UTC),
		IsLocked: true, LockOwner: "octo/repo#7", LockAcquired: "2026-06-16 19:42:20 UTC",
	})

	assert.Contains(t, out, "*Requested by @mona at 2026-06-16 19:42:00 UTC*")
	assert.Contains(t, out, "at 2026-06-16 19:42:20 UTC")
	assert.NotContains(t, out, "19:42:30")
}

// The duration is decoration: valid timestamps render it, and a completed
// timestamp earlier than the started timestamp (bad data, clock skew) drops it
// rather than rendering a negative duration.
func TestRenderApplySummaryComment_Duration(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Failed,
		StartedAt:   "2026-06-16T19:42:00Z",
		CompletedAt: "2026-06-16T19:59:00Z",
	}
	assert.Contains(t, RenderApplySummaryComment(data), "**Duration**: 17m")

	// An apply that runs past a day reads in its two largest units, as the CLI does.
	data.CompletedAt = "2026-06-17T20:43:00Z"
	assert.Contains(t, RenderApplySummaryComment(data), "**Duration**: 1d 1h\n")

	data.CompletedAt = "2026-06-16T19:00:00Z"
	assert.NotContains(t, RenderApplySummaryComment(data), "**Duration**:")
}

func TestRenderPRCommandNotAuthorized(t *testing.T) {
	result := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "mona",
		CommandName: "apply",
		Database:    "orders",
		Environment: "staging",
	})

	assert.Contains(t, result, "SchemaBot Command Not Authorized")
	assert.Contains(t, result, "`orders`")
	assert.Contains(t, result, "`staging`")
	assert.Contains(t, result, "@mona is not authorized")
	assert.Contains(t, result, "`schemabot apply`")
	assert.Contains(t, result, "SchemaBot admin/database operator")
}

func TestRenderPRCommandAuthorizationUnavailable(t *testing.T) {
	result := RenderPRCommandAuthorizationUnavailable(ActorAuthorizationCommentData{
		RequestedBy: "mona",
		CommandName: "apply-confirm",
		Database:    "orders",
		Environment: "production",
	})

	assert.Contains(t, result, "SchemaBot Authorization Check Failed")
	assert.Contains(t, result, "`orders`")
	assert.Contains(t, result, "`production`")
	assert.Contains(t, result, "could not verify authorization")
	assert.Contains(t, result, "No schema change was started")
	assert.Contains(t, result, "GitHub App can read organization members")
	assert.Contains(t, result, "inspect SchemaBot authorization logs")
}

func TestTaskStatusReadyForCutover(t *testing.T) {
	tests := []struct {
		status string
		ready  bool
	}{
		{state.Task.WaitingForCutover, true},
		{"WAITING_FOR_CUTOVER", true},
		{"waitingOnSentinelTable", true}, // raw Spirit status
		{"ready_to_complete", true},      // raw Vitess status
		{state.Task.Running, false},
		{"copyRows", false}, // raw Spirit status
		{state.Task.Completed, false},
		{state.Task.Stopped, false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.ready, TaskStatusReadyForCutover(tt.status), "status %q", tt.status)
	}
}

func TestApplyStatusFromProgress(t *testing.T) {
	resp := &apitypes.ProgressResponse{
		State:       "running",
		Engine:      "Spirit",
		ApplyID:     "apply_abc123",
		Database:    "testapp",
		Environment: "staging",
		Tables: []*apitypes.TableProgressResponse{
			{
				TableName:       "users",
				DDL:             "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
				Status:          "running",
				RowsCopied:      5000,
				RowsTotal:       10000,
				PercentComplete: 50,
				ETASeconds:      120,
			},
			{
				TableName:       "orders",
				DDL:             "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)",
				Status:          state.Task.WaitingForCutover,
				RowsCopied:      10000,
				RowsTotal:       10000,
				PercentComplete: 100,
			},
			{
				TableName: "", // empty table name should be filtered
			},
		},
	}

	data := ApplyStatusFromProgress(resp, "aparajon")

	assert.Equal(t, "testapp", data.Database)
	assert.Equal(t, "staging", data.Environment)
	assert.Equal(t, "aparajon", data.RequestedBy)
	assert.Equal(t, "running", data.State)
	assert.Equal(t, "Spirit", data.Engine)
	assert.Equal(t, "apply_abc123", data.ApplyID)
	require.Len(t, data.Tables, 2) // empty table name filtered
	assert.Equal(t, "users", data.Tables[0].TableName)
	assert.Equal(t, int64(5000), data.Tables[0].RowsCopied)
	assert.Equal(t, 50, data.Tables[0].PercentComplete)
	assert.Equal(t, "orders", data.Tables[1].TableName)
	assert.Equal(t, state.Task.WaitingForCutover, data.Tables[1].Status)
}

// A table whose constraints SchemaBot removed keeps that mark when the
// progress response becomes the PR comment's data.
func TestApplyStatusFromProgress_CarriesConstraintsRemoved(t *testing.T) {
	data := ApplyStatusFromProgress(&apitypes.ProgressResponse{
		State: state.Apply.Failed,
		Tables: []*apitypes.TableProgressResponse{
			{TableName: "users", Status: state.Task.Completed, ConstraintsRemoved: true},
			{TableName: "sessions", Status: state.Task.Completed},
		},
	}, "")

	require.Len(t, data.Tables, 2)
	assert.True(t, data.Tables[0].ConstraintsRemoved)
	assert.False(t, data.Tables[1].ConstraintsRemoved)
}

func TestPreviewCommentApplyProgress(t *testing.T) {
	result := PreviewCommentApplyProgress()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "**Schema `testapp`**")
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "**`users`**")
	assert.Contains(t, result, "**`products`**")
	assert.Contains(t, result, "62.38%")
	assert.Contains(t, result, "Queued")
}

func TestPreviewCommentApplyEstimateExceeded(t *testing.T) {
	result := PreviewCommentApplyEstimateExceeded()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "1 running (finalizing copy)")
	assert.Contains(t, result, "Finalizing copy")
	assert.Contains(t, result, "Rows copied: 145,000,000 so far")
	assert.NotContains(t, result, "145%")
	assert.NotContains(t, result, "100,000,000 / 100,000,000")
}

func TestPreviewCommentApplyCompleted(t *testing.T) {
	result := PreviewCommentApplyCompleted()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "**Status**: Applied")
	assert.Contains(t, result, "**Schema `testapp`**")
}

func TestPreviewCommentApplyFailed(t *testing.T) {
	result := PreviewCommentApplyFailed()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "**Status**: Failed")
	assert.Contains(t, result, "lock wait timeout")
	assert.Contains(t, result, "Cancelled (not started)")
}

func TestPreviewCommentApplyStopped(t *testing.T) {
	NowFunc = func() time.Time { return previewResumeBy.Add(-7 * 24 * time.Hour) }
	t.Cleanup(func() { NowFunc = time.Now })
	result := PreviewCommentApplyStopped()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "**Status**: Stopped")
	assert.Contains(t, result, "Stopped at 72.00%")
	assert.Contains(t, result, "schemabot start")
}

func TestPreviewCommentApplyResuming(t *testing.T) {
	result := PreviewCommentApplyResuming()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "🔄 Resuming…")
	// The indeterminate resume window hides the stale pre-stop percent.
	assert.NotContains(t, result, "72%")
}

func TestPreviewCommentApplyCancelled(t *testing.T) {
	result := PreviewCommentApplyCancelled()

	assert.Contains(t, result, "Schema Change Status")
	assert.Contains(t, result, "**Status**: Cancelled")
	assert.Contains(t, result, "cannot be resumed")
	assert.NotContains(t, result, "schemabot start", "a cancelled change is permanent — no resume affordance")
}

func TestPreviewCommentApplyWaitingForCutover(t *testing.T) {
	result := PreviewCommentApplyWaitingForCutover()

	assert.Contains(t, result, "Waiting for Cutover")
	assert.Contains(t, result, "schemabot cutover")
}

func TestPreviewCommentApplyWaitingForCutoverFirstLanded(t *testing.T) {
	result := PreviewCommentApplyWaitingForCutoverFirstLanded()

	assert.Contains(t, result, "Waiting for Cutover")
	assert.Contains(t, result, "**2/2** table(s) ready for cutover\n")
	assert.NotContains(t, result, "waiting on")
	assert.Contains(t, result, "schemabot cutover")
}

func TestPreviewCommentApplyWaitingForCutoverAutomatic(t *testing.T) {
	result := PreviewCommentApplyWaitingForCutoverAutomatic()

	assert.Contains(t, result, "Waiting for Cutover")
	assert.Contains(t, result, "SchemaBot triggers cutover automatically")
	assert.NotContains(t, result, "schemabot cutover", "a non-deferred apply cuts over on its own — offering the command tells the operator to act when no action is needed")
}

func TestPreviewCommentApplyCuttingOver(t *testing.T) {
	result := PreviewCommentApplyCuttingOver()

	assert.Contains(t, result, "Cutting Over")
	assert.Contains(t, result, "Cutting over...")
}

func TestPreviewCommentSummaryCompleted(t *testing.T) {
	result := PreviewCommentSummaryCompleted()

	assert.Contains(t, result, "Schema Change Applied")
	assert.Contains(t, result, "Applied successfully — your schema changes are live!")
	// Single namespace matching database name — header skipped
	assert.NotContains(t, result, "### ")
	assert.Contains(t, result, "**`orders`**")
	assert.Contains(t, result, "```sql")
	// On a successful apply the header already says every table completed —
	// per-table Completed labels would be noise.
	assert.NotContains(t, result, "— Completed")
}

func TestPreviewCommentSummaryFailed(t *testing.T) {
	result := PreviewCommentSummaryFailed()

	assert.Contains(t, result, "Schema Change Failed")
	// The error line says what an operator should do about the failure, and
	// names the code so they can search for it.
	assert.Contains(t, result, "A row had no value for a column that has no default")
	assert.Contains(t, result, "(error 1364)")
	assert.Contains(t, result, "1 of 3 tables completed before failure.")
	// Single namespace — no header, but table entries present
	assert.NotContains(t, result, "### ")
	assert.Contains(t, result, "**`users`** — Failed at 30.00%")
	assert.Contains(t, result, "**`orders`** — Completed", "on a failed apply, the reader must be able to tell which tables made it")
	assert.Contains(t, result, "**`products`** — Not run")
}

// A table whose copy finished short of its estimate, then halted, reads in
// the terminal summary as halted at 100.00%, not at a percent of the estimate.
func TestSummaryEntryReadsAFinishedCopyAsDone(t *testing.T) {
	for _, tc := range []struct {
		status string
		want   string
	}{
		{status: state.Task.Failed, want: "**`users`** — Failed at 100.00%"},
		{status: state.Task.Stopped, want: "**`users`** — Stopped at 100.00%"},
		{status: state.Task.Cancelled, want: "**`users`** — Cancelled at 100.00%"},
	} {
		t.Run(tc.status, func(t *testing.T) {
			heading := summaryTableHeading(TableProgressData{
				TableName: "users", Status: tc.status,
				RowsCopied: 3_261_100_506, RowsTotal: 3_291_032_158, PercentComplete: 100,
			}, true, false)
			assert.Contains(t, heading, tc.want)
			assert.NotContains(t, heading, "99.09%")
		})
	}
}

func TestPreviewCommentSummaryStopped(t *testing.T) {
	result := PreviewCommentSummaryStopped()

	assert.Contains(t, result, "⏹️ Schema Change Stopped")
	assert.Contains(t, result, "1 of 2 tables completed before stop.")
	// Single namespace — no header
	assert.NotContains(t, result, "### ")
	assert.Contains(t, result, "**`users`** — Stopped at 72.00%")
	assert.Contains(t, result, "**`orders`** — Completed", "on a stopped apply, the reader must be able to tell which tables made it")
	// A stopped change is resumable.
	assert.Contains(t, result, "schemabot start")
}

func TestPreviewCommentSummaryCancelled(t *testing.T) {
	result := PreviewCommentSummaryCancelled()

	assert.Contains(t, result, "🚫 Schema Change Cancelled")
	assert.Contains(t, result, "cannot be resumed")
	assert.Contains(t, result, "**`orders`** — Completed", "on a cancelled apply, the reader must be able to tell which tables made it")
	assert.Contains(t, result, "**`users`** — Cancelled")
	// A cancelled change is permanent — no resume affordance.
	assert.NotContains(t, result, "schemabot start")
}

// A terminal summary can carry a table whose task never reached a terminal
// status (e.g. the driver died mid-copy). The row must still show a visible
// outcome label — a bare table name reads as success.
func TestRenderApplySummaryComment_NonTerminalTableStatusLabeled(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Failed,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: state.Task.Failed},
			{TableName: "sessions", DDL: "ALTER TABLE `sessions` ADD INDEX `idx_expires_at` (`expires_at`)", Status: state.Task.Running},
		},
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "**`orders`** — Completed")
	assert.Contains(t, result, "**`users`** — Failed")
	assert.Contains(t, result, "**`sessions`** — Running")
}

// A table left mid-apply is named by where it was left, not by the internal
// state constant. The revert-window case matters most: the change is already
// applied and only the window is still open, which an operator reading a
// terminal record must not have to infer.
func TestRenderApplySummaryComment_NonTerminalTableOutcomeVocabulary(t *testing.T) {
	cases := []struct {
		status string
		label  string
	}{
		{state.Task.RevertWindow, "**`orders`** — Completed (revert window open)"},
		{state.Task.PostChecksum, "**`orders`** — Data verified, cutover not run"},
		{state.Task.FailedRetryable, "**`orders`** — Interrupted"},
		{state.Task.CuttingOver, "**`orders`** — Cutting over"},
		{state.Task.Pending, "**`orders`** — Pending"},
	}

	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			result := RenderApplySummaryComment(ApplyStatusCommentData{
				Database:    "testapp",
				Environment: "staging",
				RequestedBy: "aparajon",
				State:       state.Apply.Failed,
				Engine:      "Spirit",
				Tables: []TableProgressData{
					{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: tc.status},
				},
			})

			assert.Contains(t, result, tc.label)
		})
	}
}

// The terminal summary for a cancelled (permanent) change must not offer resume
// and must direct the operator to open a new schema change.
func TestRenderApplySummaryComment_Cancelled(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  "aparajon",
		State:        state.Apply.Cancelled,
		Engine:       "PlanetScale",
		ErrorMessage: "Concurrent index build cancelled. Invalid index \"public\".\"orders_ref_idx\" was removed",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: "cancelled"},
		},
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "## 🚫 Schema Change Cancelled")
	assert.Contains(t, result, "cannot be resumed")
	assert.Contains(t, result, "Open a new schema change")
	assert.Contains(t, result, "Concurrent index build cancelled. Invalid index `public`.`orders_ref_idx` was removed")
	assert.NotContains(t, result, "schemabot start", "a cancelled change is permanent — no resume affordance")
}

// A VSchema-only apply completes with no per-table tasks, so the terminal
// summary reports the VSchema outcome instead of an inaccurate "All 0 tables
// applied" message, and still records which keyspaces were applied.
func TestRenderApplySummaryComment_VSchemaOnly(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Completed,
		Engine:      "PlanetScale",
		VSchemaChanges: []apitypes.VSchemaChange{
			{Namespace: "commerce_sharded", Status: "applied", Diff: `+ "xxhash": {"type": "xxhash"}`},
		},
	}

	result := RenderApplySummaryComment(data)

	assert.NotContains(t, result, "0 tables")
	assert.Contains(t, result, "Applied successfully — your schema change is live!")
	assert.Contains(t, result, "<details><summary>Apply details (1 VSchema update)</summary>")
	assert.Contains(t, result, "### VSchema")
	assert.Contains(t, result, "**`commerce_sharded`**: Applied")
}

// A task-less apply that completes with no table or VSchema changes still
// surfaces its Apply ID so the summary stays auditable — without rendering an
// empty details block or an "Apply details ()" label.
func TestRenderApplySummaryComment_TasklessStillShowsApplyID(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-tasklessabc",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Completed,
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "_Apply ID: `apply-tasklessabc`_")
	assert.NotContains(t, result, "Apply details ()")
	assert.NotContains(t, result, "<details>")
}

func TestPreviewCommentSummaryCompletedLargeCollapsesAppliedDetails(t *testing.T) {
	result := PreviewCommentSummaryCompletedLarge()

	assert.Contains(t, result, "Applied successfully — your schema changes are live!")
	assert.Contains(t, result, "<details><summary>Apply details (8 tables)</summary>")
	assert.Contains(t, result, "_Apply ID: `apply-a1b2c3d4e5f6`_")
	assert.Equal(t, 1, strings.Count(result, "</details>"))
}

func TestRenderApplySummaryCommentCompletedCollapsedDetailsApplyIDInside(t *testing.T) {
	tableNames := []string{"users", "orders", "products", "invoices", "payments", "shipments"}
	tables := make([]TableProgressData, 0, len(tableNames))
	for _, tableName := range tableNames {
		tables = append(tables, TableProgressData{
			Namespace: "testapp_primary",
			TableName: tableName,
			DDL: fmt.Sprintf(
				"CREATE TABLE `%s` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
				tableName,
			),
			Status: state.Task.Completed,
		})
	}
	data := ApplyStatusCommentData{
		ApplyID:     "apply-a1b2c3d4e5f6",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Completed,
		Tables:      tables,
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "<details><summary>Apply details (6 tables)</summary>")
	// All namespaces succeeded, so the per-namespace header carries no redundant ✅.
	assert.Contains(t, result, "### testapp_primary")
	// The Apply ID lives inside the collapsed details block, not as a trailing line.
	assert.Contains(t, result, "_Apply ID: `apply-a1b2c3d4e5f6`_")
	idIdx := strings.Index(result, "_Apply ID: `apply-a1b2c3d4e5f6`_")
	closeIdx := strings.LastIndex(result, "</details>")
	assert.True(t, idIdx >= 0 && idIdx < closeIdx, "Apply ID should appear inside the details, before the closing tag")
}

// When namespaces have mixed outcomes, the summary keeps the per-namespace status
// emoji so the operator can see which keyspace failed and which succeeded.
func TestRenderApplySummaryCommentMixedNamespacesKeepEmoji(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-mixed01",
		Database:    "boardgames",
		Environment: "staging",
		State:       state.Apply.Failed,
		Tables: []TableProgressData{
			{TableName: "orders", Namespace: "commerce", Status: state.Task.Completed},
			{TableName: "users", Namespace: "identity", Status: state.Task.Failed},
		},
	}

	result := RenderApplySummaryComment(data)
	assert.Contains(t, result, "### ✅ commerce")
	assert.Contains(t, result, "### ❌ identity")
}

func TestPreviewCommentSummaryCompletedVitessTracksVSchema(t *testing.T) {
	result := PreviewCommentSummaryCompletedVitessDDLWithVSchema()

	assert.Contains(t, result, "Applied successfully — your schema changes are live!")
	assert.Contains(t, result, "<details><summary>Apply details (1 table, 1 VSchema update)</summary>")
	assert.Contains(t, result, "**`users`**")
	assert.Contains(t, result, "### VSchema")
	assert.Contains(t, result, "**`myapp_sharded`**: Applied")
}

func TestPreviewCommentSummaryCompletedVitessVSchemaOnly(t *testing.T) {
	result := PreviewCommentSummaryCompletedVitessVSchemaOnly()

	assert.NotContains(t, result, "0 tables")
	assert.Contains(t, result, "Applied successfully — your schema change is live!")
	assert.Contains(t, result, "<details><summary>Apply details (1 VSchema update)</summary>")
	assert.Contains(t, result, "### VSchema")
	assert.Contains(t, result, "**`myapp_sharded`**: Applied")
}

func TestPreviewCommentSummaryMultiNamespaceCompletedShowsNamespaceSummary(t *testing.T) {
	result := PreviewCommentSummaryMultiNamespaceCompleted()

	assert.Contains(t, result, "Applied by namespace:")
	assert.Contains(t, result, "- `commerce`: 2 tables")
	assert.Contains(t, result, "- `customers`: 2 tables")
	assert.Contains(t, result, "- `analytics`: 1 table")
}

func TestRenderApplySummaryCommentCompletedMultiNamespaceVSchemaSummary(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Completed,
		Tables: []TableProgressData{
			{Namespace: "commerce", TableName: "orders", Status: state.Task.Completed},
			{Namespace: "customers", TableName: "users", Status: state.Task.Completed},
		},
		VSchemaChanges: []apitypes.VSchemaChange{
			{Namespace: "commerce", Status: "applied"},
			{Namespace: "customers_sharded", Status: "applied"},
		},
	}

	result := RenderApplySummaryComment(data)

	assert.Contains(t, result, "<details><summary>Apply details (2 tables, 2 VSchema updates)</summary>")
	assert.Contains(t, result, "- `commerce`: 1 table, 1 VSchema update")
	assert.Contains(t, result, "- `customers`: 1 table")
	assert.Contains(t, result, "- `customers_sharded`: 1 VSchema update")
}

func TestRenderApplyBlockedByNonPassingChecks(t *testing.T) {
	notPassing := []BlockingCheck{
		{Name: "CI / unit-tests", State: "failure"},
		{Name: "CI / lint", State: "timed_out"},
	}

	result := RenderApplyBlockedByNonPassingChecks("staging", notPassing)

	assert.Contains(t, result, "## ⛔ Apply Blocked")
	assert.Contains(t, result, "— Staging")
	assert.Contains(t, result, "Cannot apply while PR checks are not passing")
	assert.Contains(t, result, "| Check | Status |")
	assert.Contains(t, result, "| `CI / unit-tests` | failure |")
	assert.Contains(t, result, "| `CI / lint` | timed_out |")
	assert.Contains(t, result, "schemabot apply -e staging")
}

func TestRenderApplyBlockedByNonPassingChecks_SingleCheck(t *testing.T) {
	notPassing := []BlockingCheck{
		{Name: "security-scan", State: "error"},
	}

	result := RenderApplyBlockedByNonPassingChecks("production", notPassing)

	assert.Contains(t, result, "— Production")
	assert.Contains(t, result, "| `security-scan` | error |")
	assert.Contains(t, result, "schemabot apply -e production")
}

func TestRenderApplyBlockedByNonPassingChecks_EmptyList(t *testing.T) {
	// Defensive guard: rendering with an empty slice must not emit an empty
	// Markdown table (header row with zero data rows). It should fall back
	// to a generic message that still preserves the environment-scoped header
	// and retry block.
	for _, notPassing := range [][]BlockingCheck{nil, {}} {
		result := RenderApplyBlockedByNonPassingChecks("staging", notPassing)

		assert.Contains(t, result, "## ⛔ Apply Blocked")
		assert.Contains(t, result, "— Staging")
		assert.Contains(t, result, "Cannot apply while PR checks are not passing.")
		assert.Contains(t, result, "Get the checks passing — fix failures and re-run cancelled or stale checks — then retry:\n```\nschemabot apply -e staging\n```",
			"retry command must be inside a fenced code block immediately after the retry copy")
		assert.NotContains(t, result, "| Check | Status |",
			"empty-list branch must not emit a table header with no data rows")
		assert.NotContains(t, result, "|-------|--------|",
			"empty-list branch must not emit a table separator with no data rows")
	}
}

func TestRenderApplyBlockedByCheckStatusError(t *testing.T) {
	t.Run("generic error posts sanitized copy with retry block", func(t *testing.T) {
		err := errors.New("get combined commit status: 500 Internal Server Error")

		result := RenderApplyBlockedByCheckStatusError("staging", err, nil)

		assert.Contains(t, result, "## ❌ Apply Blocked")
		assert.Contains(t, result, "— Staging")
		assert.Contains(t, result, "Unable to verify PR check statuses. See server logs for details.")
		assert.NotContains(t, result, "500 Internal Server Error",
			"raw error text must never render in PR markdown")
		assert.Contains(t, result, "Retry:\n```\nschemabot apply -e staging\n```",
			"retry command must be inside a fenced code block immediately after the retry copy")
	})

	t.Run("permission error surfaces a targeted hint with retry block", func(t *testing.T) {
		err := errors.New("GET https://api.github.com/...: 403 Resource not accessible by integration")

		result := RenderApplyBlockedByCheckStatusError("production", err, &CheckStatusAccessDetails{
			GitHubApp:          "schemabot-prod",
			MissingPermissions: []string{"Checks: Read"},
		})

		assert.Contains(t, result, "## ❌ Apply Blocked")
		assert.Contains(t, result, "— Production")
		assert.Contains(t, result, "SchemaBot GitHub App `schemabot-prod`")
		assert.Contains(t, result, "cannot read PR check statuses")
		assert.Contains(t, result, "**Checks: Read**")
		assert.NotContains(t, result, "**Commit statuses: Read**")
		assert.Contains(t, result, "then retry:\n```\nschemabot apply -e production\n```",
			"retry command must be inside a fenced code block immediately after the retry copy")
		assert.NotContains(t, result, "Unable to verify PR check statuses",
			"permission branch should replace the generic verbatim message")
		assert.NotContains(t, result, "Resolve the issue and retry:",
			"permission branch should not also emit the generic-branch retry copy")
	})

	t.Run("permission error explains ambiguous check-status failure when REST probes pass", func(t *testing.T) {
		err := errors.New("read check statuses for abc123: Resource not accessible by integration")

		result := RenderApplyBlockedByCheckStatusError("production", err, &CheckStatusAccessDetails{
			GitHubApp:              "schemabot-prod",
			ChecksReadable:         true,
			CommitStatusesReadable: true,
		})

		assert.Contains(t, result, "SchemaBot GitHub App `schemabot-prod`")
		assert.Contains(t, result, "Diagnostic REST probes could read both **Checks** and **Commit statuses**")
		assert.Contains(t, result, "inspect the SchemaBot logs")
		assert.NotContains(t, result, "Grant or accept those permissions")
	})

	t.Run("nil error renders the same sanitized copy", func(t *testing.T) {
		result := RenderApplyBlockedByCheckStatusError("staging", nil, nil)

		assert.Contains(t, result, "## ❌ Apply Blocked")
		assert.Contains(t, result, "— Staging")
		assert.Contains(t, result, "Unable to verify PR check statuses. See server logs for details.")
		assert.Contains(t, result, "Retry:\n```\nschemabot apply -e staging\n```",
			"retry command must be inside a fenced code block immediately after the retry copy")
	})
}

func TestRenderApplyBlockedByPriorEnvCheckError(t *testing.T) {
	t.Run("renders reason with sanitized detail", func(t *testing.T) {
		result := RenderApplyBlockedByPriorEnvCheckError("staging", "fetch PR details")

		assert.Contains(t, result, "## ❌ Apply Blocked")
		assert.Contains(t, result, "Could not verify staging status: failed to fetch PR details. Retry the apply command.")
		assert.Contains(t, result, "_See server logs for details._")
	})

	t.Run("each reason variant produces matching body", func(t *testing.T) {
		for _, reason := range []string{"create GitHub client", "fetch PR details", "query check runs"} {
			result := RenderApplyBlockedByPriorEnvCheckError("production", reason)
			assert.Contains(t, result, "Could not verify production status: failed to "+reason+". Retry the apply command.")
		}
	})

	t.Run("full body is stable", func(t *testing.T) {
		expected := "## ❌ Apply Blocked\n\nCould not verify staging status: failed to create GitHub client. Retry the apply command.\n\n_See server logs for details._\n" + supportChannelOfferMarker + "\n"

		assert.Equal(t, expected, RenderApplyBlockedByPriorEnvCheckError("staging", "create GitHub client"))
	})
}

func TestRenderApplyBlockedByMissingPriorEnvCheck(t *testing.T) {
	result := RenderApplyBlockedByMissingPriorEnvCheck("staging")

	assert.Contains(t, result, "## ⛔ Apply Blocked")
	assert.Contains(t, result, "could not find a completed `staging` check")
	assert.Contains(t, result, "schemabot plan -e staging")
	assert.Contains(t, result, "apply `staging`")
	assert.NotContains(t, result, "Retry the apply command")
}

func TestRenderApplyBlockedByStalePriorEnvCheck(t *testing.T) {
	result := RenderApplyBlockedByStalePriorEnvCheck("staging",
		"0123456789abcdef0123456789abcdef01234567", "abcdef1234567890abcdef1234567890abcdef12")

	assert.Contains(t, result, "## ⛔ Apply Blocked")
	assert.Contains(t, result, "The `staging` check for this PR was recorded on commit `0123456`, but this apply read the schema at commit `abcdef1`.")
	assert.Contains(t, result, "Re-check `staging` on the PR head with:")
	assert.NotContains(t, result, "latest commit",
		"the head can move while the command runs, so the comment must not claim which commit is newer")
	assert.Contains(t, result, "schemabot plan -e staging")
	assert.Contains(t, result, "apply `staging`")
	assert.NotContains(t, result, "could not find a completed")
	assert.NotContains(t, result, "Retry the apply command")
}

func TestRenderApplyBlockedByPriorEnvNotOnHead(t *testing.T) {
	result := RenderApplyBlockedByPriorEnvNotOnHead("orders", "production", "SchemaBot (staging)",
		"0123456789abcdef0123456789abcdef01234567", "abcdef1234567890abcdef1234567890abcdef12",
		ApplyRetry("production", "", ApplyCommandOptions{}))

	assert.Contains(t, result, "⏳ Apply Blocked")
	assert.Contains(t, result, "`orders`")
	assert.Contains(t, result, "The `SchemaBot (staging)` check last ran on commit `0123456`. It has not run on the latest commit `abcdef1` yet.")
	assert.Contains(t, result, "Wait for the `SchemaBot (staging)` check on `abcdef1` to finish. Then retry:")
	assert.Contains(t, result, "schemabot apply -e production")
	assert.NotContains(t, result, "schemabot plan",
		"the check on the latest commit is already on its way, so a manual plan is not the next step")
	assert.NotContains(t, result, "could not find a completed")
}

// A prior-environment block asks the operator to send their command again once
// the prior environment is ready. On a PR that changes several databases an
// unscoped retry is refused as ambiguous, and one without the operator's
// options would run with defaults they did not choose, so every such block
// retries the command scoped and optioned as it was sent. --allow-unsafe is
// not copied: the consent clause asks the operator to type it again.
func TestPriorEnvBlocksRetryTheCommandAsSent(t *testing.T) {
	opts := ApplyCommandOptions{Target: "us-east-1", AllowUnsafe: true, DeferCutover: true}
	renderers := map[string]func(RetryCommand) string{
		"prior environment in progress": func(r RetryCommand) string {
			return RenderApplyBlockedByPriorEnvInProgress("orders", "production", "staging", r)
		},
		"prior environment stopped": func(r RetryCommand) string {
			return RenderApplyBlockedByStoppedPriorEnvApply("orders", "production", "staging", r)
		},
		"prior environment check not on the latest commit": func(r RetryCommand) string {
			return RenderApplyBlockedByPriorEnvNotOnHead("orders", "production", "SchemaBot (staging)",
				"0123456789abcdef0123456789abcdef01234567", "abcdef1234567890abcdef1234567890abcdef12", r)
		},
	}
	for name, render := range renderers {
		t.Run(name+": apply", func(t *testing.T) {
			result := render(ApplyRetry("production", "orders", opts))
			assert.Contains(t, result, "retry with `--allow-unsafe` to confirm unsafe changes:\n")
			assert.Contains(t, result, "```\nschemabot apply -e production -d orders --target us-east-1 --defer-cutover\n```")
			assert.NotContains(t, result, "schemabot apply -e production --allow-unsafe")
		})
		t.Run(name+": apply-confirm", func(t *testing.T) {
			result := render(ApplyConfirmRetry("production", "orders", ApplyCommandOptions{Target: "us-east-1", Shards: []string{"-80"}, SkipRevert: true}))
			assert.Contains(t, result, "retry:\n```\nschemabot apply-confirm -e production -d orders --skip-revert\n```")
			assert.NotContains(t, result, "--allow-unsafe")
			assert.NotContains(t, result, "--target", "apply-confirm refuses --target")
			assert.NotContains(t, result, "--shard", "apply-confirm refuses --shard")
		})
		t.Run(name+": apply with a freeze override", func(t *testing.T) {
			result := render(ApplyRetry("production", "orders", ApplyCommandOptions{Override: true}))
			assert.Contains(t, result, "```\nschemabot apply -e production -d orders --override \"<why it can't wait>\"\n```")
		})
	}
}

func TestRenderApplyBlockedByUntrustedPriorEnvCheck(t *testing.T) {
	result := RenderApplyBlockedByUntrustedPriorEnvCheck("staging", "SchemaBot (staging)", []string{"schemabot-staging"})

	assert.Contains(t, result, "## ⛔ Apply Blocked")
	assert.Contains(t, result, "`SchemaBot (staging)`")
	assert.Contains(t, result, "- `schemabot-staging`")
	assert.Contains(t, result, "does not trust")
	assert.Contains(t, result, "trusted-check-app-slugs")
	assert.Contains(t, result, "Re-running `schemabot plan -e staging` will not resolve this")
	assert.NotContains(t, result, "could not find a completed")
}

// An environment missing from the promotion order is a configuration refusal:
// SchemaBot cannot place it in the staging-first sequence, and retrying
// unchanged refuses again, so the heading carries the refusal glyph and the
// body names the fix (add the environment to environment_order).
func TestRenderApplyBlockedByUnlistedEnvironment(t *testing.T) {
	result := RenderApplyBlockedByUnlistedEnvironment("canary", []string{"staging", "production"})

	assert.Contains(t, result, "## ⛔ Apply Blocked — Canary")
	assert.Contains(t, result, "`canary` is not in the configured promotion order")
	assert.Contains(t, result, "Configured promotion order: `staging` → `production`")
	assert.Contains(t, result, "Add `canary` to `environment_order`")

	t.Run("empty promotion order omits the order line", func(t *testing.T) {
		result := RenderApplyBlockedByUnlistedEnvironment("canary", nil)

		assert.Contains(t, result, "## ⛔ Apply Blocked — Canary")
		assert.NotContains(t, result, "Configured promotion order")
		assert.Contains(t, result, "Add `canary` to `environment_order`")
	})
}

func TestRenderApplyBlockedByInProgressChecks(t *testing.T) {
	inProgress := []BlockingCheck{
		{Name: "CI / unit-tests", State: "in_progress"},
		{Name: "CI / integration", State: "queued"},
	}

	result := RenderApplyBlockedByInProgressChecks("staging", inProgress, nil)

	assert.Contains(t, result, "⏳ Apply Blocked")
	assert.Contains(t, result, "— Staging")
	assert.Contains(t, result, "still running")
	assert.Contains(t, result, "| `CI / unit-tests` | in_progress |")
	assert.Contains(t, result, "| `CI / integration` | queued |")
	assert.Contains(t, result, "Wait for checks to complete")
	assert.Contains(t, result, "schemabot apply -e staging")
	assert.NotContains(t, result, "not reported",
		"in-progress-only render must not surface the never-reported remediation")
}

// A check in "waiting" is an Actions job paused on an environment protection
// rule: it will not finish until a deployment reviewer acts, so "wait and
// retry" alone is not enough guidance. The render names the cause and the
// configuration that lifts it (leave the check out of `required_checks`), while
// the gate decision — still blocked, still retry — is unchanged. Rows in other
// unfinished states do not get the note.
func TestRenderApplyBlockedByInProgressChecks_WaitingNamesTheReviewerGate(t *testing.T) {
	const waitingNote = "A check in `waiting` is paused for a deployment reviewer to approve or reject its environment and will not finish on its own."

	t.Run("waiting row", func(t *testing.T) {
		inProgress := []BlockingCheck{
			{Name: "CI / unit-tests", State: "in_progress"},
			{Name: "Deploy / production-approval", State: "waiting"},
		}

		result := RenderApplyBlockedByInProgressChecks("production", inProgress, nil)

		assert.Contains(t, result, "| `Deploy / production-approval` | waiting |")
		assert.Contains(t, result, waitingNote)
		assert.Contains(t, result, "If the apply should not depend on that approval, leave the check out of `required_checks`.")
		assert.Contains(t, result, "Wait for checks to complete and retry:\n```\nschemabot apply -e production\n```",
			"the gate decision is unchanged: the apply is still blocked and still retried")
		assert.Less(t, strings.Index(result, "| waiting |"), strings.Index(result, waitingNote),
			"the note follows the table it explains")
	})

	t.Run("no waiting row", func(t *testing.T) {
		inProgress := []BlockingCheck{
			{Name: "CI / unit-tests", State: "in_progress"},
			{Name: "CI / integration", State: "queued"},
			{Name: "Security scan", State: "requested"},
		}

		result := RenderApplyBlockedByInProgressChecks("production", inProgress, nil)

		assert.NotContains(t, result, waitingNote)
		assert.NotContains(t, result, "deployment reviewer")
	})
}

// A configured required check that has never reported on the commit gets
// remediation distinct from the still-running checks: waiting will not unblock
// it, so the operator is told to verify the name and that the check runs on the
// PR rather than to wait indefinitely.
func TestRenderApplyBlockedByInProgressChecks_NotReported(t *testing.T) {
	notReported := []BlockingCheck{
		{Name: "Security scan", State: "not reported"},
	}

	result := RenderApplyBlockedByInProgressChecks("production", nil, notReported)

	assert.Contains(t, result, "⏳ Apply Blocked")
	assert.Contains(t, result, "— Production")
	assert.Contains(t, result, "have not reported on this commit")
	assert.Contains(t, result, "| `Security scan` | not reported |")
	assert.Contains(t, result, "If a check never reports, waiting will not unblock the apply.")
	assert.Contains(t, result, "Verify the name in `required_checks` matches the check exactly and that it runs on this PR")
	assert.Contains(t, result, "schemabot apply -e production")
	assert.NotContains(t, result, "Cannot apply while PR checks are still running",
		"not-reported-only render must not surface the wait-and-retry headline")
}

// When both still-running checks and never-reported required checks block the
// same apply, each cause keeps its own remediation: the running checks get the
// wait-and-retry guidance and the missing required checks get the verify-the-name
// guidance, so the operator does not wait indefinitely on a check that will
// never report.
func TestRenderApplyBlockedByInProgressChecks_InProgressAndNotReported(t *testing.T) {
	inProgress := []BlockingCheck{
		{Name: "CI / unit-tests", State: "in_progress"},
	}
	notReported := []BlockingCheck{
		{Name: "Security scan", State: "not reported"},
	}

	result := RenderApplyBlockedByInProgressChecks("staging", inProgress, notReported)

	assert.Contains(t, result, "Cannot apply while PR checks are still running:")
	assert.Contains(t, result, "| `CI / unit-tests` | in_progress |")
	assert.Contains(t, result, "Wait for checks to complete and retry:")
	assert.Contains(t, result, "These required checks have not reported on this commit:")
	assert.Contains(t, result, "| `Security scan` | not reported |")
	assert.Contains(t, result, "Verify the name in `required_checks` matches the check exactly and that it runs on this PR")
}

func TestRenderApplyBlockedByInProgressChecks_EmptyList(t *testing.T) {
	// Defensive guard: rendering with empty slices must not emit an empty
	// Markdown table (header row with zero data rows). It should fall back
	// to a generic message that still preserves the environment-scoped header
	// and retry block.
	for _, inProgress := range [][]BlockingCheck{nil, {}} {
		result := RenderApplyBlockedByInProgressChecks("staging", inProgress, nil)

		assert.Contains(t, result, "## ⏳ Apply Blocked")
		assert.Contains(t, result, "— Staging")
		assert.Contains(t, result, "Cannot apply until PR checks finish verifying this commit.")
		assert.Contains(t, result, "Wait for checks to complete and retry:\n```\nschemabot apply -e staging\n```",
			"retry command must be inside a fenced code block immediately after the retry copy")
		assert.NotContains(t, result, "| Check | Status |",
			"empty-list branch must not emit a table header with no data rows")
		assert.NotContains(t, result, "|-------|--------|",
			"empty-list branch must not emit a table separator with no data rows")
	}
}

func TestRenderApplyStatusComment_WaitingForCutover_MixedReadiness(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:      "apply-abc123",
		Database:     "testapp",
		Environment:  "staging",
		State:        state.Apply.WaitingForCutover,
		DeferCutover: true,
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.WaitingForCutover, DDL: "ALTER TABLE users ADD INDEX idx_email (email)"},
			{TableName: "orders", Status: state.Task.WaitingForCutover, DDL: "ALTER TABLE orders ADD INDEX idx_status (status)"},
			{TableName: "items", Status: state.Task.Running, PercentComplete: 60, DDL: "ALTER TABLE items ADD INDEX idx_price (price_cents)"},
		},
	}

	result := RenderApplyStatusComment(data)

	// Header
	assert.Contains(t, result, "Waiting for Cutover")

	// Cutover summary counts parked tables as ready, still-copying as waiting
	assert.Contains(t, result, "2/3")
	assert.Contains(t, result, "waiting on 1")

	// Per-table: parked tables render as waiting for cutover
	assert.Contains(t, result, "Waiting for cutover")

	// Footer has cutover command
	assert.Contains(t, result, "schemabot cutover apply-abc123 -e staging")
}

func TestRenderApplyStatusComment_WaitingForCutover_AllReady(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.WaitingForCutover,
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.WaitingForCutover},
			{TableName: "orders", Status: state.Task.WaitingForCutover},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "2/2")
	assert.NotContains(t, result, "waiting on")
}

// A multi-table progress summary buckets every table: statuses without a
// dedicated counter (waiting for deploy, the revert family) fold into an
// "in other states" part instead of disappearing from the summary line, and
// tables parked at the cutover barrier count through the shared readiness
// predicate.
func TestRenderApplyStatusComment_ProgressSummaryCountsOtherStates(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Running,
		Tables: []TableProgressData{
			{TableName: "orders", Status: state.Task.Completed},
			{TableName: "users", Status: state.Task.WaitingForCutover},
			{TableName: "products", Status: state.Task.WaitingForDeploy},
			{TableName: "carts", Status: state.Task.RevertWindow},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "📊 1/4 complete")
	assert.Contains(t, result, "1 waiting for cutover")
	assert.Contains(t, result, "2 in other states")
}

func TestRenderApplyStatusComment_RevertWindow(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.RevertWindow,
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.RevertWindow},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.Contains(t, result, "Complete (revert window open)")
	assert.Contains(t, result, "schemabot revert apply-abc123 -e staging")
	assert.Contains(t, result, "schemabot skip-revert apply-abc123 -e staging")
	// Skip-revert (finalize) is the likelier action, so it is offered before revert.
	skipIdx := strings.Index(result, "To skip revert and keep changes:")
	revertIdx := strings.Index(result, "To revert:")
	require.GreaterOrEqual(t, skipIdx, 0, "skip-revert footer action should be present")
	require.GreaterOrEqual(t, revertIdx, 0, "revert footer action should be present")
	assert.Less(t, skipIdx, revertIdx, "skip-revert should be offered before revert in the revert-window footer")
}

// Once skip-revert is accepted the apply moves from revert_window to
// skipping_revert while PlanetScale discards the staged revert. The comment must
// show finalization is underway and stop offering revert/skip-revert, since the
// change can no longer be reverted.
func TestRenderApplyStatusComment_SkippingRevert(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.SkippingRevert,
		Tables: []TableProgressData{
			{TableName: "users", Status: state.Task.RevertWindow},
		},
	}

	result := RenderApplyStatusComment(data)

	assert.Contains(t, result, "## Schema Change Status")
	assert.Contains(t, result, "can no longer be reverted")
	assert.NotContains(t, result, "schemabot revert apply-abc123 -e staging")
	assert.NotContains(t, result, "schemabot skip-revert apply-abc123 -e staging")
}

// In the revert window the comment shows how long the operator has to revert or
// skip before the change becomes permanent. The countdown folds into the status
// line ("Revert Window | Closes in …") so the state and its deadline read
// together. A future deadline renders the countdown; an absent or past-due
// deadline shows the state alone rather than a stale or negative value.
func TestRenderApplyStatusComment_RevertWindowDeadline(t *testing.T) {
	base := ApplyStatusCommentData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.RevertWindow,
		Tables:      []TableProgressData{{TableName: "users", Status: state.Task.RevertWindow}},
	}

	withDeadline := base
	withDeadline.RevertExpiresAt = time.Now().Add(20 * time.Minute).UTC().Format(time.RFC3339)
	assert.Contains(t, RenderApplyStatusComment(withDeadline), "**Status**: Revert Window | Closes in")

	// No deadline → status line shows the state alone, no countdown.
	noDeadline := RenderApplyStatusComment(base)
	assert.Contains(t, noDeadline, "**Status**: Revert Window")
	assert.NotContains(t, noDeadline, "Closes in")

	// Past-due deadline → status line shows the state alone (never a negative countdown).
	pastDue := base
	pastDue.RevertExpiresAt = time.Now().Add(-1 * time.Minute).UTC().Format(time.RFC3339)
	assert.NotContains(t, RenderApplyStatusComment(pastDue), "Closes in")

	// A window longer than a day reads in its two largest units, as the CLI does.
	now := time.Date(2026, 6, 16, 19, 42, 0, 0, time.UTC)
	NowFunc = func() time.Time { return now }
	t.Cleanup(func() { NowFunc = time.Now })
	longWindow := base
	longWindow.RevertExpiresAt = now.Add(25*time.Hour + time.Minute).Format(time.RFC3339)
	assert.Contains(t, RenderApplyStatusComment(longWindow), "**Status**: Revert Window | Closes in 1d 1h\n")
}

// TestRenderApplyStatusComment_Rollback verifies that a rollback apply's
// in-place status comment uses rollback vocabulary: the stable headline reads
// "Rollback Status" for the apply's whole lifetime, and the Status line reads
// "Rolled Back" once it completes, so a PR reader always sees the comment as
// reverting a change rather than applying one.
func TestRenderApplyStatusComment_Rollback(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Running,
		Rollback:    true,
		Tables: []TableProgressData{
			{TableName: "users", DDL: "ALTER TABLE `users` DROP INDEX `idx_email`", Status: "running"},
		},
	}

	running := RenderApplyStatusComment(data)
	assert.Contains(t, running, "## Rollback Status")
	assert.Contains(t, running, "— Staging")
	assert.NotContains(t, running, "Schema Change Status")

	data.State = state.Apply.Completed
	completed := RenderApplyStatusComment(data)
	assert.Contains(t, completed, "## Rollback Status")
	assert.Contains(t, completed, "**Status**: Rolled Back")
	assert.NotContains(t, completed, "**Status**: Applied")
}

// TestRenderApplySummaryComment_Rollback verifies the terminal summary for a
// rollback apply: a completed rollback is announced as "Rollback Complete" with
// a rewind emoji and revert wording — never as a green-check applied schema
// change — and a failed rollback is announced as "Rollback Failed". The
// vocabulary switch must not drop the collapsible apply details: the apply ID
// and the reverse DDL statements stay in the comment for triage.
func TestRenderApplySummaryComment_Rollback(t *testing.T) {
	data := ApplyStatusCommentData{
		ApplyID:     "apply-123",
		Database:    "testapp",
		Environment: "staging",
		State:       state.Apply.Completed,
		Rollback:    true,
		Tables: []TableProgressData{
			{TableName: "users", DDL: "ALTER TABLE `users` DROP INDEX `idx_email`", Status: "completed"},
		},
	}

	completed := RenderApplySummaryComment(data)
	assert.Contains(t, completed, "## ⏪ Rollback Complete")
	assert.Contains(t, completed, "— Staging")
	assert.Contains(t, completed, "Rolled back successfully — the schema change has been reverted.")
	assert.NotContains(t, completed, "Schema Change Applied")
	assert.Contains(t, completed, "<details><summary>Apply details (1 table)</summary>")
	assert.Contains(t, completed, "_Apply ID: `apply-123`_")
	assert.Contains(t, completed, "ALTER TABLE `users`\n    DROP INDEX `idx_email`")

	plural := data
	plural.Tables = append(plural.Tables,
		TableProgressData{TableName: "orders", DDL: "ALTER TABLE `orders` DROP INDEX `idx_user_id`", Status: "completed"})
	assert.Contains(t, RenderApplySummaryComment(plural),
		"Rolled back successfully — the schema changes have been reverted.")

	data.State = state.Apply.Failed
	data.ErrorMessage = "copy interrupted"
	failed := RenderApplySummaryComment(data)
	assert.Contains(t, failed, "## ❌ Rollback Failed")
	assert.NotContains(t, failed, "Schema Change Failed")
}

// A cancel stops `orders` part-way through its row copy, reaches `users`
// after its engine began it but before it reported rows, and reaches
// `products` while it is still queued. Only `products` reads not started; the
// progress comment and the terminal summary both say how far `orders` got.
func TestRenderApplyComments_CancelledTableSaysHowFarItGot(t *testing.T) {
	data := ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "aparajon",
		State:       state.Apply.Cancelled,
		Engine:      "Spirit",
		Tables: []TableProgressData{
			{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Cancelled, Started: true, PercentComplete: 40, RowsCopied: 400, RowsTotal: 1000},
			{TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: state.Task.Cancelled, Started: true},
			{TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)", Status: state.Task.Cancelled},
		},
	}

	progress := RenderApplyStatusComment(data)
	assert.Contains(t, progress, "**`orders`**: 🚫 Cancelled at 40.00%\n", "%s", progress)
	assert.Contains(t, progress, "**`users`**: 🚫 Cancelled\n", "%s", progress)
	assert.Contains(t, progress, "**`products`**: 🚫 Cancelled (not started)\n", "%s", progress)

	summary := RenderApplySummaryComment(data)
	assert.Contains(t, summary, "**`orders`** — Cancelled at 40.00%\n", "%s", summary)
	assert.Contains(t, summary, "**`users`** — Cancelled\n", "%s", summary)
	assert.Contains(t, summary, "**`products`** — Cancelled (not started)\n", "%s", summary)
}

// A sharded table in a single-deployment apply whose shards are in different
// phases keeps its bar across every shard, as the sharded comment and the CLI
// show it: one verified shard of four, with the rest queued or not yet
// attached, reads 25% with its rows line, not the verifying shard's phase.
func TestRenderApplyStatusComment_ShardedPhaseBarSpansEveryShard(t *testing.T) {
	out := RenderApplyStatusComment(ApplyStatusFromProgress(&apitypes.ProgressResponse{
		ApplyID: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.Running,
		Tables: []*apitypes.TableProgressResponse{{
			TableName: "orders", Keyspace: "shop_001", DDL: "ALTER TABLE orders ADD COLUMN note text", ChangeType: "alter",
			Status: state.Task.Checksumming, RowsCopied: 1000, RowsTotal: 1000, PlannedShards: 4,
			Shards: []*apitypes.ShardProgressResponse{
				{Shard: "-40", Status: state.Task.Checksumming, RowsCopied: 1000, RowsTotal: 1000, PercentComplete: 100, ChecksumRowsChecked: 250, ChecksumRowsTotal: 1000},
				{Shard: "40-80", Status: state.Task.Pending},
			},
		}},
	}, "octocat"))

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(25)+" 25%\n", "%s", out)
	assert.Contains(t, out, "- Rows: 1,000 / 1,000 across 1 of 4 shards\n", "%s", out)
	assert.Contains(t, out, "  - ◉ `-40`: checksumming 25.00% · 250 / 1,000 rows verified\n", "%s", out)
	assert.NotContains(t, out, "Checksumming to verify data")
}

func TestPriorCheckCommentsQuoteRequestedDatabase(t *testing.T) {
	const database = "orders` old\n heading"
	for name, comment := range map[string]string{
		"pending":    RenderPendingPriorDatabases(database, "production", "qa", "", []string{"orders"}),
		"check link": RenderApplyBlockedByPriorCheck(database, "production", "qa", "https://example.org/check"),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Contains(t, comment, "**Production database requested**: `` orders` old heading ``\n\n")
		})
	}
}

// A table that runs several statements in one apply, such as the steps that
// add a NOT NULL online, keeps its rows together in the applied summary, and
// its heading is written once above them rather than over each statement.
func TestApplySummaryWritesATablesHeadingOnceOverItsStatements(t *testing.T) {
	steps := []string{
		"ALTER TABLE accounts ADD CONSTRAINT accounts_email_nn CHECK (email IS NOT NULL) NOT VALID",
		"ALTER TABLE accounts VALIDATE CONSTRAINT accounts_email_nn",
		"ALTER TABLE accounts ALTER COLUMN email SET NOT NULL",
		"ALTER TABLE accounts DROP CONSTRAINT accounts_email_nn",
	}
	data := ApplyStatusCommentData{Database: "testapp", Environment: "staging", State: state.Apply.Completed, Engine: "PostgreSQL"}
	for _, stmt := range steps {
		data.Tables = append(data.Tables, TableProgressData{TableName: "accounts", Status: state.Task.Completed, DDL: stmt})
	}
	data.Tables = append(data.Tables, TableProgressData{TableName: "orders", Status: state.Task.Completed, DDL: "ALTER TABLE orders ADD COLUMN note text"})

	out := RenderApplySummaryComment(data)

	assert.Equal(t, 1, strings.Count(out, "**`accounts`**"), "one heading over the table's statements")
	assert.Equal(t, 1, strings.Count(out, "**`orders`**"))
	for _, stmt := range []string{"VALIDATE CONSTRAINT accounts_email_nn", "SET NOT NULL", "DROP CONSTRAINT accounts_email_nn"} {
		assert.Contains(t, out, stmt, "every statement keeps its block")
	}
}
