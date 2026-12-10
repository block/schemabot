package apitypes

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlanResponse_UnsafeChanges(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*TableChangeResponse{
				{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN x INT", IsUnsafe: false},
				{TableName: "users", DDL: "DROP TABLE users", ChangeType: "drop", IsUnsafe: true, UnsafeReason: "DROP TABLE removes all data"},
				{TableName: "items", DDL: "ALTER TABLE items DROP INDEX idx", ChangeType: "alter", IsUnsafe: true, UnsafeReason: "DROP INDEX without making invisible first"},
			},
		}},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 2)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, "DROP TABLE removes all data", changes[0].Reason)
	assert.Equal(t, "drop", changes[0].ChangeType)
	assert.Equal(t, "items", changes[1].Table)
}

// A plan whose engine refuses a destructive statement lists it once, as
// refused: the operator's consent cannot make it run, so the disclosed unsafe
// changes leave it out, while the consent gate's set still holds it.
func TestPlanResponse_DisclosedUnsafeChangesLeavesOutRefusedChanges(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "app",
			TableChanges: []*TableChangeResponse{
				{TableName: "orders", DDL: "ALTER TABLE orders DROP CONSTRAINT orders_region_id_fkey", ChangeType: "alter", IsUnsafe: true, UnsafeReason: "statement removes live structure from table \"orders\"", ExecutionMode: "blocked", ModeReason: "refused"},
				{TableName: "items", DDL: "ALTER TABLE items DROP COLUMN legacy", ChangeType: "alter", IsUnsafe: true, UnsafeReason: "statement removes live structure from table \"items\""},
			},
		}},
		Shards: []*ShardPlanResponse{{
			Namespace: "app",
			Shard:     "-80",
			Changes: []*TableChangeResponse{
				{TableName: "events", DDL: "DROP TABLE events", ChangeType: "drop", ExecutionMode: "blocked", ModeReason: "refused"},
			},
		}},
	}

	disclosed := resp.DisclosedUnsafeChanges()
	require.Len(t, disclosed, 1)
	assert.Equal(t, "items", disclosed[0].Table)
	assert.Equal(t, "ALTER TABLE items DROP COLUMN legacy", disclosed[0].DDL)

	gated := resp.UnsafeChanges()
	require.Len(t, gated, 3)
	assert.Equal(t, []string{"orders", "items", "events"}, []string{gated[0].Table, gated[1].Table, gated[2].Table})
}

func TestPlanResponse_UnsafeChangesTreatsTableDropAsUnsafe(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*TableChangeResponse{
				{TableName: "users", DDL: "DROP TABLE `users`", ChangeType: "drop"},
			},
		}},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, "DROP TABLE removes all data", changes[0].Reason)
	assert.Equal(t, "DROP TABLE `users`", changes[0].DDL)
	assert.Equal(t, "drop", changes[0].ChangeType)
}

func TestPlanResponse_UnsafeChangesToleratesNilEntries(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{
			nil,
			{
				Namespace: "testdb",
				TableChanges: []*TableChangeResponse{
					nil,
					{TableName: "users", DDL: "DROP TABLE `users`", ChangeType: "drop"},
				},
			},
		},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, "DROP TABLE removes all data", changes[0].Reason)
}

// A keyspace whose shards diverged carries the drop only one shard needs in
// Shards; the namespace-level Changes, one entry per table, keep the safe
// ALTER its sibling runs. The unsafe set has to include that shard's drop,
// or a consent gate built on it consents to a change it never showed.
func TestPlanResponse_UnsafeChangesIncludesShardOnlyChanges(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "shop",
			TableChanges: []*TableChangeResponse{
				{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"},
			},
		}},
		Shards: []*ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*TableChangeResponse{
				{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"},
			}},
			{Namespace: "shop", Shard: "80-", Changes: []*TableChangeResponse{
				{TableName: "orders", ChangeType: "alter", DDL: "ALTER TABLE `orders` DROP COLUMN `legacy`;", IsUnsafe: true, UnsafeReason: `Column "legacy" is dropped`},
			}},
		},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "orders", changes[0].Table)
	assert.Equal(t, "ALTER TABLE `orders` DROP COLUMN `legacy`;", changes[0].DDL)
	assert.Equal(t, `Column "legacy" is dropped`, changes[0].Reason)
}

// A drop uniform across shards appears at the namespace level and in every
// shard; it is one change and is reported once, so the operator is not told
// the plan drops a table three times.
func TestPlanResponse_UnsafeChangesReportsAUniformShardChangeOnce(t *testing.T) {
	drop := &TableChangeResponse{TableName: "refunds", ChangeType: "drop", DDL: "DROP TABLE `refunds`;"}
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{Namespace: "shop", TableChanges: []*TableChangeResponse{drop}}},
		Shards: []*ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*TableChangeResponse{drop}},
			{Namespace: "shop", Shard: "80-", Changes: []*TableChangeResponse{drop}},
		},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "refunds", changes[0].Table)
}

// The same statement against a same-named table in two keyspaces is two
// changes: deduplication is per namespace, not per statement text.
func TestPlanResponse_UnsafeChangesKeepsSameStatementInTwoNamespaces(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{{TableName: "audit", ChangeType: "drop", DDL: "DROP TABLE `audit`;"}}},
			{Namespace: "payments", TableChanges: []*TableChangeResponse{{TableName: "audit", ChangeType: "drop", DDL: "DROP TABLE `audit`;"}}},
		},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 2)
	assert.Equal(t, "audit", changes[0].Table)
	assert.Equal(t, "audit", changes[1].Table)
}

// Nil shard rows and nil shard changes are skipped, as nil namespace rows are.
func TestPlanResponse_UnsafeChangesToleratesNilShardEntries(t *testing.T) {
	resp := &PlanResponse{
		Shards: []*ShardPlanResponse{
			nil,
			{Namespace: "shop", Shard: "80-", Changes: []*TableChangeResponse{
				nil,
				{TableName: "refunds", ChangeType: "drop", DDL: "DROP TABLE `refunds`;"},
			}},
		},
	}

	changes := resp.UnsafeChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "refunds", changes[0].Table)
}

func TestPlanResponse_UnsafeChanges_None(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			TableChanges: []*TableChangeResponse{
				{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN x INT", IsUnsafe: false},
			},
		}},
	}

	assert.Empty(t, resp.UnsafeChanges())
}

func TestPlanResponse_LintViolations(t *testing.T) {
	resp := &PlanResponse{
		LintResults: []*LintViolationResponse{
			{Message: "DROP TABLE", Table: "users", Linter: "unsafe", Severity: "error"},
			{Message: "invisible index", Table: "items", Linter: "invisible_index_before_drop", Severity: "error"},
			{Message: "INT PK", Table: "orders", Linter: "primary_key", Severity: "warning"},
			{Message: "charset", Table: "orders", Linter: "allow_charset", Severity: "info"},
		},
	}

	warnings := resp.LintNonErrors()
	require.Len(t, warnings, 2)
	assert.Equal(t, "primary_key", warnings[0].Linter)
	assert.Equal(t, "allow_charset", warnings[1].Linter)
}

func TestPlanResponse_LintErrors(t *testing.T) {
	resp := &PlanResponse{
		LintResults: []*LintViolationResponse{
			{Message: "DROP TABLE", Table: "users", Linter: "unsafe", Severity: "error"},
			{Message: "invisible index", Table: "items", Linter: "invisible_index_before_drop", Severity: "error"},
			{Message: "INT PK", Table: "orders", Linter: "primary_key", Severity: "warning"},
		},
	}

	errors := resp.LintErrors()
	require.Len(t, errors, 2)
	assert.Equal(t, "unsafe", errors[0].Linter)
	assert.Equal(t, "invisible_index_before_drop", errors[1].Linter)
}

func TestPlanResponse_LintViolations_Empty(t *testing.T) {
	resp := &PlanResponse{}
	assert.Empty(t, resp.LintNonErrors())
	assert.Empty(t, resp.LintErrors())
}

func TestPlanResponse_HasErrors(t *testing.T) {
	resp := &PlanResponse{
		LintResults: []*LintViolationResponse{
			{Severity: "warning"},
		},
	}
	assert.False(t, resp.HasErrors())

	resp.LintResults = append(resp.LintResults, &LintViolationResponse{Severity: "error"})
	assert.True(t, resp.HasErrors())
}

func TestPlanResponse_HasChanges(t *testing.T) {
	tests := []struct {
		name string
		resp *PlanResponse
		want bool
	}{
		{
			name: "no changes",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{Namespace: "testdb"}}},
			want: false,
		},
		{
			name: "table changes only",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace:    "testdb",
				TableChanges: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}}},
			want: true,
		},
		{
			name: "vschema diff only",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace: "boardgames_sharded",
				Metadata:  map[string]string{VSchemaDiffMetadataKey: "--- current\n+++ new\n+    \"xxhash\": {\"type\": \"xxhash\"}"},
			}}},
			want: true,
		},
		{
			name: "vschema changed flag only",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace: "boardgames_sharded",
				Metadata:  map[string]string{VSchemaChangedMetadataKey: "true"},
			}}},
			want: true,
		},
		{
			name: "vschema changed flag not true",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace: "boardgames_sharded",
				Metadata:  map[string]string{VSchemaChangedMetadataKey: "false"},
			}}},
			want: false,
		},
		{
			name: "finalize request only",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace: "payments",
				Metadata:  map[string]string{NeedsFinalizerMetadataKey: "true"},
			}}},
			want: true,
		},
		{
			name: "table changes and vschema",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{{
				Namespace:    "boardgames_sharded",
				TableChanges: []*TableChangeResponse{{TableName: "games", DDL: "ALTER TABLE `games` ADD COLUMN `rating` int"}},
				Metadata:     map[string]string{VSchemaDiffMetadataKey: "+ xxhash"},
			}}},
			want: true,
		},
		{
			name: "nil change entry",
			resp: &PlanResponse{Changes: []*SchemaChangeResponse{nil}},
			want: false,
		},
		{
			name: "empty plan",
			resp: &PlanResponse{},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.resp.HasChanges())
		})
	}
}

// A blocked verdict anywhere in the plan — namespace-level or per-shard —
// marks the plan as containing blocked changes, so apply gates reject it
// before the apply starts.
func TestPlanResponse_HasBlockedChanges(t *testing.T) {
	tests := []struct {
		name string
		resp *PlanResponse
		want bool
	}{
		{
			name: "namespace-level blocked change",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{
					Namespace: "testdb",
					TableChanges: []*TableChangeResponse{
						{TableName: "users", ExecutionMode: "blocked", ModeReason: "dropping primary key is not supported"},
					},
				}},
			},
			want: true,
		},
		{
			name: "per-shard blocked change only",
			resp: &PlanResponse{
				Shards: []*ShardPlanResponse{{
					Shard: "-40",
					Changes: []*TableChangeResponse{
						{TableName: "users", ExecutionMode: "blocked"},
					},
				}},
			},
			want: true,
		},
		{
			name: "direct and default modes are not blocked",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{
					Namespace: "testdb",
					TableChanges: []*TableChangeResponse{
						{TableName: "users", ExecutionMode: "direct"},
						{TableName: "orders"},
					},
				}},
			},
			want: false,
		},
		{
			name: "nil plan",
			resp: nil,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.resp.HasBlockedChanges())
		})
	}
}

// FirstBlockedChange returns the change a refusal names: the first blocked
// namespace-level change, else the first blocked per-shard change, so a
// verdict only a divergent shard carries is still named with its reason.
func TestPlanResponse_FirstBlockedChange(t *testing.T) {
	shardBlocked := &TableChangeResponse{TableName: "mutes", ExecutionMode: "blocked", ModeReason: "exact row count unavailable"}
	nsBlocked := &TableChangeResponse{TableName: "users", ExecutionMode: "blocked", ModeReason: "direct execution is disabled"}
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace:    "testdb",
			TableChanges: []*TableChangeResponse{{TableName: "orders", ExecutionMode: "direct"}, nsBlocked},
		}},
		Shards: []*ShardPlanResponse{{Shard: "-40", Changes: []*TableChangeResponse{shardBlocked}}},
	}
	assert.Same(t, nsBlocked, resp.FirstBlockedChange())

	resp.Changes = nil
	assert.Same(t, shardBlocked, resp.FirstBlockedChange())

	resp.Shards = nil
	assert.Nil(t, resp.FirstBlockedChange())
	assert.Nil(t, (*PlanResponse)(nil).FirstBlockedChange())
}

// DirectChanges collects direct-execution verdicts across namespace-level and
// per-shard changes, and only those.
func TestPlanResponse_DirectChanges(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*TableChangeResponse{
				{TableName: "users", ExecutionMode: "direct", ModeReason: "the table has ~40 rows"},
				{TableName: "orders"},
				{TableName: "items", ExecutionMode: "blocked"},
			},
		}},
		Shards: []*ShardPlanResponse{{
			Shard: "-40",
			Changes: []*TableChangeResponse{
				{TableName: "mutes", ExecutionMode: "direct"},
			},
		}},
	}

	direct := resp.DirectChanges()
	require.Len(t, direct, 2)
	assert.Equal(t, "users", direct[0].TableName)
	assert.Equal(t, "mutes", direct[1].TableName)

	assert.Empty(t, (&PlanResponse{}).DirectChanges())
}

// AllChangesDirect holds only when the plan has at least one table change and
// every one carries the direct verdict — a mixed or empty plan still has
// engine-driven work, and neither a VSchema change nor a finalize is direct.
func TestPlanResponse_AllChangesDirect(t *testing.T) {
	direct := func(table string) *TableChangeResponse {
		return &TableChangeResponse{TableName: table, ExecutionMode: "direct"}
	}
	tests := []struct {
		name string
		resp *PlanResponse
		want bool
	}{
		{
			name: "single direct change",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{Namespace: "testdb", TableChanges: []*TableChangeResponse{direct("users")}}},
			},
			want: true,
		},
		{
			name: "mixed direct and engine-driven",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{
					Namespace:    "testdb",
					TableChanges: []*TableChangeResponse{direct("users"), {TableName: "orders"}},
				}},
			},
			want: false,
		},
		{
			name: "direct namespace change with engine-driven shard change",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{Namespace: "testdb", TableChanges: []*TableChangeResponse{direct("users")}}},
				Shards:  []*ShardPlanResponse{{Shard: "-40", Changes: []*TableChangeResponse{{TableName: "orders"}}}},
			},
			want: false,
		},
		{
			name: "direct shard changes under an engine-driven collapsed namespace row",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{Namespace: "testdb", TableChanges: []*TableChangeResponse{{TableName: "orders"}}}},
				Shards: []*ShardPlanResponse{
					{Namespace: "testdb", Shard: "-80", Changes: []*TableChangeResponse{direct("orders")}},
					{Namespace: "testdb", Shard: "80-", Changes: []*TableChangeResponse{direct("orders")}},
				},
			},
			want: true,
		},
		{
			name: "vschema change alongside a direct change",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{
					Namespace:    "testdb",
					TableChanges: []*TableChangeResponse{direct("users")},
					Metadata:     map[string]string{"vschema": "{}"},
				}},
			},
			want: false,
		},
		{
			name: "finalize request alongside a direct change",
			resp: &PlanResponse{
				Changes: []*SchemaChangeResponse{{
					Namespace:    "testdb",
					TableChanges: []*TableChangeResponse{direct("users")},
					Metadata:     map[string]string{NeedsFinalizerMetadataKey: "true"},
				}},
			},
			want: false,
		},
		{
			name: "no changes",
			resp: &PlanResponse{},
			want: false,
		},
		{
			name: "nil plan",
			resp: nil,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.resp.AllChangesDirect())
		})
	}
}

// DiscardedCopies selects the copies an apply destroys. The caller uses it to
// decide whether an operator must confirm first, so an adopted copy — where
// nothing is lost — is the only thing it leaves out.
func TestPlanResponseDiscardedCopies(t *testing.T) {
	resp := &PlanResponse{
		ExistingCopies: []*ExistingCopyResponse{
			{Namespace: "orders_ks", Disposition: ExistingCopyDiscard, Tables: []string{"orders"}},
			{Namespace: "products_ks", Disposition: ExistingCopyAdopt, Tables: []string{"products"}},
		},
	}

	discarded := resp.DiscardedCopies()

	require.Len(t, discarded, 1)
	assert.Equal(t, "orders_ks", discarded[0].Namespace)
}

// A disposition this build does not recognize counts as discarded: the
// confirmation exists to protect work already done, and an unreadable verdict
// is not a reason to skip it.
func TestPlanResponseDiscardedCopiesCountsUnknownDisposition(t *testing.T) {
	resp := &PlanResponse{
		ExistingCopies: []*ExistingCopyResponse{
			{Namespace: "orders_ks", Disposition: "recycle", Tables: []string{"orders"}},
		},
	}

	require.Len(t, resp.DiscardedCopies(), 1)
}

// A clean target has nothing to confirm, so the apply proceeds as it always
// has.
func TestPlanResponseDiscardedCopiesEmpty(t *testing.T) {
	assert.Empty(t, (&PlanResponse{}).DiscardedCopies())
	assert.Empty(t, (*PlanResponse)(nil).DiscardedCopies())
}

// A refused request always advertises a wait a client can act on: whole
// seconds, never zero, and the same value in the message and the field.
func TestNewRateLimitedResponseAdvertisesAWholeSecondWait(t *testing.T) {
	for _, tc := range []struct {
		name       string
		retryAfter time.Duration
		want       int
	}{
		{"zero rounds up", 0, 1},
		{"negative rounds up", -time.Second, 1},
		{"sub-second rounds up", 500 * time.Millisecond, 1},
		{"partial second rounds up", 1500 * time.Millisecond, 2},
		{"whole seconds are kept", 30 * time.Second, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := NewRateLimitedResponse(PullRateLimitTargetReason, tc.retryAfter)

			assert.Equal(t, tc.want, resp.RetryAfterSeconds)
			assert.Equal(t, ErrCodeRateLimited, resp.ErrorCode)
			assert.True(t, IsRetryableErrorCode(resp.ErrorCode), "a limited caller should retry rather than fail the command")
			assert.Equal(t, fmt.Sprintf("%s. Retry in %ds", PullRateLimitTargetReason, tc.want), resp.Error)
		})
	}
}

// The two reasons name the budget that ran out, so a limited client can tell
// whether its own request rate or the load on one database refused it.
func TestPullRateLimitReasonsNameTheirBudget(t *testing.T) {
	assert.NotEqual(t, PullRateLimitCallerReason, PullRateLimitTargetReason)
	assert.Contains(t, PullRateLimitCallerReason, "caller")
	assert.Contains(t, PullRateLimitTargetReason, "database and environment")
}

// A retryable refusal answers both questions at once: whether to retry, and
// how long to wait first. Retrying on the code alone would ignore a delay the
// server expects a client to observe.
func TestErrorResponseRetryAfterPairsTheCodeWithTheDelay(t *testing.T) {
	limited := NewRateLimitedResponse(PullRateLimitCallerReason, 3*time.Second)
	retry, after := limited.RetryAfter()
	assert.True(t, retry)
	assert.Equal(t, 3*time.Second, after)

	// A retryable code with no advertised delay leaves the backoff to the
	// client rather than implying it may retry immediately in a tight loop.
	retryable := ErrorResponse{ErrorCode: ErrCodeEngineErrorRetryable}
	retry, after = retryable.RetryAfter()
	assert.True(t, retry)
	assert.Zero(t, after)

	// A permanent failure is never retryable, whatever delay it carries.
	permanent := ErrorResponse{ErrorCode: ErrCodeNotFound, RetryAfterSeconds: 30}
	retry, after = permanent.RetryAfter()
	assert.False(t, retry)
	assert.Zero(t, after)
}

// A sharded namespace collapses to one change per table at the namespace
// level, so the shard rows are what an operator surface renders and counts:
// a shard that creates a table its sibling alters adds a change, a change
// uniform across shards appears once, and every change names its namespace.
func TestPlanResponse_RenderedTablesUsesShardRowsForAShardedNamespace(t *testing.T) {
	createUsers := &TableChangeResponse{TableName: "users", DDL: "CREATE TABLE users (id BIGINT)", ChangeType: "create"}
	alterUsers := &TableChangeResponse{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN email TEXT", ChangeType: "alter"}
	alterOrders := &TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN note TEXT", ChangeType: "alter"}
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace:    "commerce",
			TableChanges: []*TableChangeResponse{createUsers, alterOrders},
		}},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{createUsers, alterOrders}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{alterUsers, alterOrders}},
		},
	}

	tables := resp.RenderedTables()
	require.Len(t, tables, 3)
	assert.Equal(t, createUsers.DDL, tables[0].DDL)
	assert.Equal(t, alterOrders.DDL, tables[1].DDL)
	assert.Equal(t, alterUsers.DDL, tables[2].DDL)
	for _, tbl := range tables {
		assert.Equal(t, "commerce", tbl.Namespace, "%s", tbl.DDL)
	}
	assert.Empty(t, createUsers.Namespace, "the plan's own change is left as received")
}

// Without shard rows the namespace-level changes are the rendered set, so an
// unsharded plan reads exactly as its changes arrived.
func TestPlanResponse_RenderedTablesIsFlatTablesWithoutShards(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{
			{Namespace: "app_a", TableChanges: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN a INT", ChangeType: "alter"}}},
			{Namespace: "app_b", TableChanges: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN b INT", ChangeType: "alter"}}},
		},
	}

	assert.Equal(t, resp.FlatTables(), resp.RenderedTables())
}

// Shard rows belong to their own namespace: one sharded namespace does not
// replace the changes of an unsharded sibling in the same plan.
func TestPlanResponse_RenderedTablesKeepsUnshardedNamespacesBesideShardedOnes(t *testing.T) {
	unsharded := &TableChangeResponse{TableName: "audit", DDL: "CREATE TABLE audit (id BIGINT)", ChangeType: "create", Namespace: "lookup"}
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN a INT", ChangeType: "alter"}}},
			{Namespace: "lookup", TableChanges: []*TableChangeResponse{unsharded}},
		},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN a INT", ChangeType: "alter"}}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN b INT", ChangeType: "alter"}}},
		},
	}

	tables := resp.RenderedTables()
	require.Len(t, tables, 3)
	assert.Equal(t, "ALTER TABLE users ADD COLUMN a INT", tables[0].DDL)
	assert.Equal(t, "ALTER TABLE users ADD COLUMN b INT", tables[1].DDL)
	assert.Same(t, unsharded, tables[2])
}

func TestPlanResponse_RenderedTablesSkipsAChangeWithNoDDL(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace:    "commerce",
			TableChanges: []*TableChangeResponse{{TableName: "users", DDL: "CREATE TABLE users (id BIGINT)", ChangeType: "create"}},
		}},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "users", DDL: "CREATE TABLE users (id BIGINT)", ChangeType: "create"}}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{{TableName: "orders", DDL: "", ChangeType: "alter"}}},
		},
	}

	tables := resp.RenderedTables()
	require.Len(t, tables, 1)
	assert.Equal(t, "users", tables[0].TableName)
}

func TestPlanResponse_RenderedTablesDoesNotMergeChangesWithNoDDL(t *testing.T) {
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{Namespace: "commerce"}},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "users", DDL: "", ChangeType: "create"}}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{{TableName: "orders", DDL: "", ChangeType: "alter"}}},
		},
	}

	assert.Empty(t, resp.RenderedTables())
}

func TestPlanResponse_RenderedTablesDedupesWithinANamespaceOnly(t *testing.T) {
	stmt := "ALTER TABLE users ADD COLUMN a INT"
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{
			{Namespace: "app_a", TableChanges: []*TableChangeResponse{{TableName: "users", DDL: stmt, ChangeType: "alter"}}},
			{Namespace: "app_b", TableChanges: []*TableChangeResponse{{TableName: "users", DDL: stmt, ChangeType: "alter"}}},
		},
		Shards: []*ShardPlanResponse{
			{Namespace: "app_a", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "users", DDL: stmt, ChangeType: "alter"}}},
			{Namespace: "app_b", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "users", DDL: stmt, ChangeType: "alter"}}},
		},
	}

	tables := resp.RenderedTables()
	require.Len(t, tables, 2)
	assert.Equal(t, "app_a", tables[0].Namespace)
	assert.Equal(t, "app_b", tables[1].Namespace)
}

func TestPlanResponse_RenderedTablesPreservesExplicitShardNamespace(t *testing.T) {
	explicit := &TableChangeResponse{Namespace: "reported", TableName: "users", DDL: "ALTER TABLE users ADD COLUMN a INT", ChangeType: "alter"}
	implicit := &TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN a INT", ChangeType: "alter"}
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{Namespace: "grouped"}},
		Shards:  []*ShardPlanResponse{{Namespace: "grouped", Shard: "-80", Changes: []*TableChangeResponse{explicit, implicit}}},
	}

	tables := resp.RenderedTables()
	require.Len(t, tables, 2)
	assert.Same(t, explicit, tables[0])
	assert.Equal(t, "reported", tables[0].Namespace)
	assert.NotSame(t, implicit, tables[1])
	assert.Equal(t, "grouped", tables[1].Namespace)
	assert.Empty(t, implicit.Namespace)
}

func TestPlanResponse_RenderedTablesHandlesNilInputs(t *testing.T) {
	var nilResponse *PlanResponse
	assert.Empty(t, nilResponse.RenderedTables())

	resp := &PlanResponse{Changes: []*SchemaChangeResponse{nil, {Namespace: "app"}}}
	assert.Empty(t, resp.RenderedTables())
}

// A rollout block lists the members an apply runs on, needs attention for, or
// refuses, so a null entry in any of those lists fails the decode of the whole
// plan response rather than reaching a reader as an entry with no member.
func TestPlanResponse_RolloutBlockWithANullEntryFailsToDecode(t *testing.T) {
	for _, tc := range []struct {
		list, want string
	}{
		{list: "groups", want: "group 1 is null"},
		{list: "attention", want: "attention entry 1 is null"},
		{list: "refused", want: "refusal 1 is null"},
		{list: "table_sizes", want: "table size 1 is null"},
	} {
		t.Run(tc.list, func(t *testing.T) {
			body := fmt.Sprintf(`{"plan_id":"plan-orders-1","rollout":{"members":2,%q:[{"member":"prod/payments-001","members":["prod/payments-001"]},null]}}`, tc.list)
			var resp PlanResponse
			err := json.Unmarshal([]byte(body), &resp)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "decode rollout block: "+tc.want)
		})
	}

	var resp PlanResponse
	require.NoError(t, json.Unmarshal([]byte(`{"plan_id":"plan-orders-1","rollout":{"members":2,"groups":[{"members":["prod/payments-001","prod/payments-002"],"primary":true,"changes":[]}]}}`), &resp))
	require.NotNil(t, resp.Rollout)
	assert.Equal(t, 2, resp.Rollout.Members)
	require.Len(t, resp.Rollout.Groups, 1)
	assert.Equal(t, []string{"prod/payments-001", "prod/payments-002"}, resp.Rollout.Groups[0].Members)
}

// A plan whose blocked changes are in a sharded namespace and an unsharded one
// lists both: the sharded namespace from its shard rows, the unsharded one from
// its namespace-level changes. Tables are qualified with their namespace once
// the refusals span two namespaces.
func TestPlanResponse_BlockedChangesInShardedAndUnshardedNamespaces(t *testing.T) {
	blocked := func(table, reason string) *TableChangeResponse {
		return &TableChangeResponse{TableName: table, ExecutionMode: "blocked", ModeReason: reason}
	}
	plan := &PlanResponse{
		Database: "orders",
		Changes: []*SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{blocked("events", "too large")}},
			{Namespace: "lookup", TableChanges: []*TableChangeResponse{blocked("codes", "collation change")}},
		},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{blocked("events", "too large")}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{{TableName: "events", ExecutionMode: "online"}}},
		},
	}
	assert.Equal(t, []BlockedChange{
		{Namespace: "commerce", Table: "commerce.events", TableName: "events", Reason: "too large", Steps: 1, Shards: []string{"-80"}, TotalShards: 2},
		{Namespace: "lookup", Table: "lookup.codes", TableName: "codes", Reason: "collation change", Steps: 1, WithoutStatement: 1},
	}, plan.BlockedChanges())
}

// The same table name refused in two namespaces is two relations to fix, so
// each is listed under its own namespace with its own step count.
func TestPlanResponse_BlockedChangesKeepNamespacesApart(t *testing.T) {
	blocked := &TableChangeResponse{TableName: "events", ExecutionMode: "blocked", ModeReason: "too large"}
	plan := &PlanResponse{
		Database: "app",
		Changes: []*SchemaChangeResponse{
			{Namespace: "public", TableChanges: []*TableChangeResponse{blocked, blocked, blocked}},
			{Namespace: "archive", TableChanges: []*TableChangeResponse{blocked}},
		},
	}
	assert.Equal(t, []BlockedChange{
		{Namespace: "public", Table: "public.events", TableName: "events", Reason: "too large", Steps: 3, WithoutStatement: 3},
		{Namespace: "archive", Table: "archive.events", TableName: "events", Reason: "too large", Steps: 1, WithoutStatement: 1},
	}, plan.BlockedChanges())
}

// A refused schema file is a blocked change with no statement. It counts
// as one step, like a refused statement, and WithoutStatement says that no
// statement stands for it, so a plan summary can count it as refused.
func TestPlanResponse_BlockedChangesCountARefusalWithoutAStatement(t *testing.T) {
	plan := &PlanResponse{
		Database: "orders",
		Changes: []*SchemaChangeResponse{{Namespace: "public", TableChanges: []*TableChangeResponse{
			{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT gen_random_uuid()", ExecutionMode: "blocked", ModeReason: "volatile default"},
			{TableName: "accounts", ExecutionMode: "blocked", ModeReason: "public/accounts.sql: unsupported schema change"},
		}}},
	}
	assert.Equal(t, []BlockedChange{
		{Namespace: "public", Table: "posts", TableName: "posts", Reason: "volatile default", Steps: 1},
		{Namespace: "public", Table: "accounts", TableName: "accounts", Reason: "public/accounts.sql: unsupported schema change", Steps: 1, WithoutStatement: 1},
	}, plan.BlockedChanges())
}

// A sharded namespace whose shard rows carry no verdict still lists the
// refusal its namespace-level changes carry, since the apply gate refuses it.
func TestPlanResponse_BlockedChangesFallBackToTheNamespaceView(t *testing.T) {
	plan := &PlanResponse{
		Database: "orders",
		Changes: []*SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{{TableName: "events", ExecutionMode: "blocked", ModeReason: "too large"}}},
		},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{{TableName: "events"}}},
		},
	}
	assert.Equal(t, []BlockedChange{{Namespace: "commerce", Table: "events", TableName: "events", Reason: "too large", Steps: 1, WithoutStatement: 1}}, plan.BlockedChanges())
}

// A sharded namespace lists the refusals its shard rows carry and, beside
// them, the ones only its namespace-level changes carry, read from every entry
// that names the namespace. A refusal both carry is listed once, from the
// shards.
func TestPlanResponse_BlockedChangesUnionShardAndNamespaceRefusals(t *testing.T) {
	blocked := func(table, reason string) *TableChangeResponse {
		return &TableChangeResponse{TableName: table, ExecutionMode: "blocked", ModeReason: reason}
	}
	plan := &PlanResponse{
		Database: "orders",
		Changes: []*SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{blocked("events", "too large"), blocked("codes", "collation change")}},
			{Namespace: "commerce", TableChanges: []*TableChangeResponse{blocked("refunds", "type narrowing")}},
		},
		Shards: []*ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*TableChangeResponse{blocked("events", "too large")}},
			{Namespace: "commerce", Shard: "80-", Changes: []*TableChangeResponse{blocked("events", "too large")}},
		},
	}
	assert.Equal(t, []BlockedChange{
		{Namespace: "commerce", Table: "events", TableName: "events", Reason: "too large", Steps: 1, Shards: []string{"-80", "80-"}, TotalShards: 2},
		{Namespace: "commerce", Table: "codes", TableName: "codes", Reason: "collation change", Steps: 1, WithoutStatement: 1},
		{Namespace: "commerce", Table: "refunds", TableName: "refunds", Reason: "type narrowing", Steps: 1, WithoutStatement: 1},
	}, plan.BlockedChanges())
}

// A blocked change is listed beside its table, so each cause drops the
// engine's lead-in naming that table, a cause whose sentence runs on from the
// lead-in keeps "the statement" as its subject, and a cause about another
// subject keeps its wording.
func TestPlanResponse_BlockedChangesDropTableLeadIn(t *testing.T) {
	reason := `statement for table "events": the table exceeds the size limit ‖ statement for table "events": run with a role that owns it ‖ statement for table "events" drops an object the planner did not record ‖ statement for table "orders": unrelated`
	resp := &PlanResponse{
		Changes: []*SchemaChangeResponse{{
			Namespace: "app",
			TableChanges: []*TableChangeResponse{
				{TableName: "events", ExecutionMode: "blocked", ModeReason: reason},
				{TableName: "events", ExecutionMode: "blocked", ModeReason: reason},
			},
		}},
	}
	got := resp.BlockedChanges()
	require.Len(t, got, 1)
	assert.Equal(t, "events", got[0].Table)
	assert.Equal(t, 2, got[0].Steps)
	assert.Equal(t, `the table exceeds the size limit ‖ run with a role that owns it ‖ the statement drops an object the planner did not record ‖ statement for table "orders": unrelated`, got[0].Reason)
}

// A table that plans more than one statement names every statement its
// reasons refuse, each change listing its own, and its last change says how
// many of the table's statements no engine refuses. A table whose only
// statement is refused names none.
func TestPlanResponse_BlockedChangesNameEveryRefusedStatement(t *testing.T) {
	refused := &TableChangeResponse{TableName: "posts", DDL: "ALTER TABLE posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()", ExecutionMode: "blocked", ModeReason: "full copy"}
	plan := func(changes ...*TableChangeResponse) *PlanResponse {
		return &PlanResponse{Changes: []*SchemaChangeResponse{{Namespace: "public", TableChanges: changes}}}
	}
	other := func(ddl string) *TableChangeResponse { return &TableChangeResponse{TableName: "posts", DDL: ddl} }

	got := plan(other("ALTER TABLE posts ADD COLUMN extra hstore"), refused, other("CREATE INDEX i ON posts (title)"),
		&TableChangeResponse{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN x int"}).BlockedChanges()
	require.Len(t, got, 1)
	assert.Equal(t, []string{refused.DDL}, got[0].Statements)
	assert.Equal(t, 2, got[0].Unrefused, "only the refused table's own statements count")

	got = plan(refused).BlockedChanges()
	require.Len(t, got, 1)
	assert.Empty(t, got[0].Statements, "the table's only statement needs no naming")
	assert.Zero(t, got[0].Unrefused)

	// Two statements refused for one reason are both named under it.
	twice := *refused
	twice.DDL = "ALTER TABLE posts ADD COLUMN b uuid DEFAULT uuid_generate_v4()"
	got = plan(refused, &twice, other("CREATE INDEX i ON posts USING gin (title gin_trgm_ops)")).BlockedChanges()
	require.Len(t, got, 1)
	assert.Equal(t, 2, got[0].Steps)
	assert.Equal(t, []string{refused.DDL, twice.DDL}, got[0].Statements)
	assert.Equal(t, 1, got[0].Unrefused)

	got = plan(refused, &twice).BlockedChanges()
	require.Len(t, got, 1)
	assert.Equal(t, []string{refused.DDL, twice.DDL}, got[0].Statements, "every statement on the table is refused, and each is named")
	assert.Zero(t, got[0].Unrefused)

	// Statements refused for different reasons are each named under their
	// own, and the count of the rest follows the last.
	another := *refused
	another.DDL, another.ModeReason = "ALTER TABLE posts ALTER COLUMN id TYPE bigint", "retype"
	got = plan(refused, &another, other("ALTER TABLE posts ADD COLUMN extra hstore")).BlockedChanges()
	require.Len(t, got, 2)
	assert.Equal(t, []string{refused.DDL}, got[0].Statements)
	assert.Zero(t, got[0].Unrefused)
	assert.Equal(t, []string{another.DDL}, got[1].Statements)
	assert.Equal(t, 1, got[1].Unrefused)

	// A statement the namespace accepts but one shard refuses is named too.
	sharded := plan(refused, other("ALTER TABLE posts ADD COLUMN extra hstore"))
	sharded.Shards = []*ShardPlanResponse{
		{Namespace: "public", Shard: "-80", Changes: []*TableChangeResponse{
			{TableName: "posts", DDL: "ALTER TABLE posts ADD COLUMN extra hstore", ExecutionMode: "blocked", ModeReason: "shard refuses"},
		}},
		{Namespace: "public", Shard: "80-", Changes: []*TableChangeResponse{
			{TableName: "posts", DDL: "ALTER TABLE posts ADD COLUMN extra hstore", ExecutionMode: "blocked", ModeReason: "shard refuses"},
		}},
	}
	got = sharded.BlockedChanges()
	require.Len(t, got, 2)
	assert.Equal(t, []string{"ALTER TABLE posts ADD COLUMN extra hstore"}, got[0].Statements, "a statement refused on two shards is named once")
	assert.Equal(t, []string{"-80", "80-"}, got[0].Shards)
	assert.Equal(t, []string{refused.DDL}, got[1].Statements)

	// A table whose one statement a shard refuses names none: the namespace
	// accepting the same statement does not make it another one.
	onlyOnShard := plan(other("ALTER TABLE posts ADD COLUMN extra hstore"))
	onlyOnShard.Shards = sharded.Shards[:1]
	got = onlyOnShard.BlockedChanges()
	require.Len(t, got, 1)
	assert.Empty(t, got[0].Statements)
	assert.Zero(t, got[0].Unrefused)
}

// A namespace ignore_namespaces kept out is excluded whether the primary target
// or another rollout member reported it, each once. A plan narrowed to one
// member says nothing about the others, so its rollout block is not read.
func TestExcludedManagedNamespaces(t *testing.T) {
	assert.Nil(t, (*PlanResponse)(nil).ExcludedManagedNamespaces())
	assert.Equal(t, []string{"ns58", "ns85"}, (&PlanResponse{
		IgnoredManagedNamespaces: []string{"ns85"},
		Rollout:                  &PlanRolloutResponse{IgnoredManagedNamespaces: []string{"ns58", "ns85"}},
	}).ExcludedManagedNamespaces())
	assert.Equal(t, []string{"ns85"}, (&PlanResponse{
		NarrowedTo:               "eu/testapp-002",
		IgnoredManagedNamespaces: []string{"ns85"},
		Rollout:                  &PlanRolloutResponse{IgnoredManagedNamespaces: []string{"ns58"}},
	}).ExcludedManagedNamespaces())
}

// A plan narrowed to shard -80 keeps only that shard and the tables it
// changes. Where the two shards need different statements for one table, the
// namespace's entry carries -80's statement and keeps the table's sizes. A plan
// of every shard is left as it is.
func TestPlanResponse_KeepNarrowedShards(t *testing.T) {
	rows := int64(1200)
	plan := func(narrowing ...string) *PlanResponse {
		return &PlanResponse{
			NarrowedToShards: narrowing,
			Changes: []*SchemaChangeResponse{{
				Namespace: "shop",
				TableChanges: []*TableChangeResponse{
					{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`), DROP COLUMN `note`", ChangeType: "alter", IsUnsafe: true, EstimatedRows: &rows, ShardCount: 2},
					{TableName: "legacy", DDL: "DROP TABLE `legacy`", ChangeType: "drop", IsUnsafe: true},
				},
			}},
			Shards: []*ShardPlanResponse{
				{Namespace: "shop", Shard: "80-", Changes: []*TableChangeResponse{
					{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`), DROP COLUMN `note`", ChangeType: "alter", IsUnsafe: true},
					{TableName: "legacy", DDL: "DROP TABLE `legacy`", ChangeType: "drop", IsUnsafe: true},
				}},
				{Namespace: "shop", Shard: "-80", Changes: []*TableChangeResponse{
					{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)", ChangeType: "alter"},
				}},
			},
		}
	}

	narrowed := plan("-80")
	narrowed.KeepNarrowedShards()
	require.Len(t, narrowed.Shards, 1)
	assert.Equal(t, "-80", narrowed.Shards[0].Shard)
	require.Len(t, narrowed.Changes[0].TableChanges, 1, "shard -80 does not drop legacy")
	orders := narrowed.Changes[0].TableChanges[0]
	assert.Equal(t, "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)", orders.DDL)
	assert.False(t, orders.IsUnsafe)
	assert.Equal(t, &rows, orders.EstimatedRows)
	assert.Equal(t, 2, orders.ShardCount)
	assert.Empty(t, narrowed.UnsafeChanges())

	whole := plan()
	whole.KeepNarrowedShards()
	assert.Len(t, whole.Shards, 2)
	assert.Len(t, whole.Changes[0].TableChanges, 2)
}

// A narrowed plan keeps every statement a named shard runs on one table, in
// the shard's order, and drops the finalizer and VSchema work its apply holds
// back for the apply that finishes every shard.
func TestPlanResponse_KeepNarrowedShardsKeepsEveryStatementOfATable(t *testing.T) {
	index := &TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)", ChangeType: "alter"}
	column := &TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` text", ChangeType: "alter"}
	plan := &PlanResponse{
		NarrowedToShards: []string{"-80"},
		Changes: []*SchemaChangeResponse{{
			Namespace:    "shop",
			TableChanges: []*TableChangeResponse{index, column},
			Metadata:     map[string]string{NeedsFinalizerMetadataKey: "true", VSchemaChangedMetadataKey: "true"},
		}},
		Shards: []*ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*TableChangeResponse{index, column}},
			{Namespace: "shop", Shard: "80-", Changes: []*TableChangeResponse{index, column}},
		},
	}

	plan.KeepNarrowedShards()

	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 2)
	assert.Equal(t, index.DDL, plan.Changes[0].TableChanges[0].DDL)
	assert.Equal(t, column.DDL, plan.Changes[0].TableChanges[1].DDL)
	assert.Empty(t, plan.Changes[0].Metadata)
}
