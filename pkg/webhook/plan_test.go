package webhook

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A sharded plan response's per-shard changes are threaded into the keyspace's
// Shards, so the plan comment can render "what applies where" — not just the
// collapsed namespace-level Changes.
func TestBuildPlanCommentData_CarriesPerShardChanges(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	const mutes = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)"
	const mutesDrift = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`), ADD COLUMN `reason` varchar(255)"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "cdb_resolute_sharded", Shard: "-40", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}}},
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutesDrift, ChangeType: "alter"}}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	require.Len(t, data.Changes[0].Shards, 2, "per-shard changes are threaded into the keyspace")
	assert.Equal(t, "-40", data.Changes[0].Shards[0].Shard)
	assert.Equal(t, []string{mutesDrift}, data.Changes[0].Shards[1].Statements, "the drifted shard keeps its own DDL")
}

// An engine's namespace-level metadata reaches the plan comment's keyspace
// data: the VSchema change and its diff, and the finalize. A VSchema change the
// engine generates from the DDL and finalizes carries only the finalize, and
// a namespace that carries only DDL gets neither.
func TestSetNamespaceWork_CarriesVSchemaAndFinalizeMetadata(t *testing.T) {
	var generated templates.KeyspaceChangeData
	setNamespaceWork(&generated, &apitypes.SchemaChangeResponse{Namespace: "payments_001", Metadata: map[string]string{
		apitypes.VSchemaChangedMetadataKey:       "true",
		apitypes.VSchemaGeneratedOnlyMetadataKey: "true",
		apitypes.NeedsFinalizerMetadataKey:       "true",
	}})
	assert.Equal(t, templates.KeyspaceChangeData{Finalize: true}, generated)

	var generatedUnfinalized templates.KeyspaceChangeData
	setNamespaceWork(&generatedUnfinalized, &apitypes.SchemaChangeResponse{Namespace: "payments_001", Metadata: map[string]string{
		apitypes.VSchemaChangedMetadataKey:       "true",
		apitypes.VSchemaGeneratedOnlyMetadataKey: "true",
	}})
	assert.Equal(t, templates.KeyspaceChangeData{VSchemaChanged: true}, generatedUnfinalized, "with no finalize to show, the VSchema change stays visible")

	var diffed templates.KeyspaceChangeData
	setNamespaceWork(&diffed, &apitypes.SchemaChangeResponse{Namespace: "payments_001", Metadata: map[string]string{
		apitypes.VSchemaDiffMetadataKey: "+    \"refunds\": {}",
	}})
	assert.Equal(t, templates.KeyspaceChangeData{VSchemaChanged: true, VSchemaDiff: "+    \"refunds\": {}"}, diffed)

	var ddlOnly templates.KeyspaceChangeData
	setNamespaceWork(&ddlOnly, &apitypes.SchemaChangeResponse{Namespace: "payments_001"})
	assert.Equal(t, templates.KeyspaceChangeData{}, ddlOnly)
}

// A rollback that recreates a table the forward apply dropped also updates the
// keyspace's VSchema entries from the DDL alone, so the rollback comment
// carries the keyspace's DDL and finalize with no VSchema change, as the plan
// comment would.
func TestRollbackKeyspaceChanges_CarriesNamespaceWork(t *testing.T) {
	got := rollbackKeyspaceChanges([]*apitypes.SchemaChangeResponse{{
		Namespace:    "payments_001",
		TableChanges: []*apitypes.TableChangeResponse{{TableName: "refund_notes", DDL: refundNotesDDL, ChangeType: "CREATE"}},
		Metadata: map[string]string{
			apitypes.VSchemaChangedMetadataKey:       "true",
			apitypes.VSchemaGeneratedOnlyMetadataKey: "true",
			apitypes.NeedsFinalizerMetadataKey:       "true",
		},
	}}, nil)
	assert.Equal(t, []templates.KeyspaceChangeData{{
		Keyspace:   "payments_001",
		Statements: []string{refundNotesDDL},
		Finalize:   true,
	}}, got)
}

// A sharded rollback restores a column on `orders`, and one shard's engine
// refuses the statement while the namespace-level row does not mark it. The
// rollback comment counts it as refused, as the plan comment does, so its
// summary agrees with the rejection beneath it.
func TestRollbackSummaryCountsAStatementOneShardRefusesAsRefused(t *testing.T) {
	const ddl = "ALTER TABLE `orders` ADD COLUMN `note` TEXT"
	got := rollbackKeyspaceChanges([]*apitypes.SchemaChangeResponse{{
		Namespace:    "commerce",
		TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ddl, ChangeType: "ALTER"}},
	}}, []*apitypes.ShardPlanResponse{
		{Namespace: "commerce", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ddl, ChangeType: "ALTER"}}},
		{Namespace: "commerce", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ddl, ChangeType: "ALTER",
			ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "the shard's table is over the direct execution bound"}}},
	})

	require.Len(t, got, 1)
	assert.Equal(t, map[string]bool{ddl: true}, got[0].Refused)
	summary := templates.RenderPlanComment(templates.PlanCommentData{
		Database: "commerce", Environment: "staging", IsMySQL: true, DatabaseType: "vitess", Changes: got,
	})
	assert.Contains(t, summary, "📋 **Plan**: **1** change refused")
}

// A divergent sharded plan, including a malformed shard row with no DDL,
// must produce the same UX-6 totals in the CLI and PR comment selections.
func TestPlanSummarySelectionsAgreeForDivergentShards(t *testing.T) {
	createUsers := &apitypes.TableChangeResponse{TableName: "users", DDL: "CREATE TABLE users (id BIGINT)", ChangeType: "CREATE"}
	alterUsers := &apitypes.TableChangeResponse{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN email TEXT", ChangeType: "ALTER"}
	planResp := &apitypes.PlanResponse{
		Database: "commerce",
		Engine:   "planetscale",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "commerce", TableChanges: []*apitypes.TableChangeResponse{createUsers},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*apitypes.TableChangeResponse{createUsers}},
			{Namespace: "commerce", Shard: "80-", Changes: []*apitypes.TableChangeResponse{alterUsers}},
			{Namespace: "commerce", Shard: "bad", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "ALTER"}}},
		},
	}

	var cliCounts ui.PlanCounts
	for _, change := range planResp.RenderedTables() {
		op := strings.ToLower(strings.TrimPrefix(strings.ToUpper(change.ChangeType), "CHANGE_TYPE_"))
		cliCounts.AddTable(change.Namespace, op, change.TableName)
	}
	cliParts := ui.PlanSummaryParts(cliCounts, len(planResp.RenderedTables()), false)
	require.Equal(t, []string{"1 table to create", "1 table to alter"}, cliParts)

	schema := &ghclient.SchemaRequestResult{Database: "commerce", Type: "mysql"}
	commentData := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")
	comment := templates.RenderPlanComment(commentData)
	commentSummary := "📋 **Plan**: " + strings.ReplaceAll(strings.Join(cliParts, ", "), "1 table", "**1** table")
	assert.Contains(t, comment, commentSummary)
	assert.Len(t, commentData.Errors, 1)
}

// A sharded plan adds two columns to `orders`, and one shard refuses the
// second. The PR comment's summary counts that statement as refused, not as
// work, so the plan reads as one table to alter and one change refused.
func TestPlanSummaryCountsAStatementOneShardRefusesAsRefused(t *testing.T) {
	addNote := &apitypes.TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN note TEXT", ChangeType: "ALTER"}
	addRef := &apitypes.TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE orders ADD COLUMN ref TEXT", ChangeType: "ALTER"}
	refusedRef := *addRef
	refusedRef.ExecutionMode, refusedRef.ModeReason = engine.ExecutionModeBlocked, "SchemaBot lacks a grant it needs"
	planResp := &apitypes.PlanResponse{
		Database: "commerce",
		Engine:   "planetscale",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "commerce", TableChanges: []*apitypes.TableChangeResponse{addNote, addRef},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*apitypes.TableChangeResponse{addNote, addRef}},
			{Namespace: "commerce", Shard: "80-", Changes: []*apitypes.TableChangeResponse{addNote, &refusedRef}},
		},
	}

	schema := &ghclient.SchemaRequestResult{Database: "commerce", Type: "mysql"}
	commentData := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")
	assert.Equal(t, map[string]bool{addRef.DDL: true}, commentData.Changes[0].Refused)
	assert.Contains(t, templates.RenderPlanComment(commentData), "📋 **Plan**: **1** table to alter, **1** change refused\n")
}

// Every exempt-table group on the plan response reaches the comment data with
// its namespace, tables, and reason intact, in response order; a nil entry is
// skipped rather than rendered as an empty group.
func TestBuildPlanCommentData_CarriesExemptTables(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "app", Type: "postgres"}
	planResp := &apitypes.PlanResponse{
		ExemptTables: []*apitypes.ExemptTablesResponse{
			{Namespace: "app", Tables: []string{"orders_archive_2024", "events_archive_2025_01"}, Reason: "archive naming"},
			nil,
			{Namespace: "audit", Tables: []string{"logs_archive_2023"}, Reason: "archive naming"},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.Equal(t, []templates.ExemptTablesData{
		{Namespace: "app", Tables: []string{"orders_archive_2024", "events_archive_2025_01"}, Reason: "archive naming"},
		{Namespace: "audit", Tables: []string{"logs_archive_2023"}, Reason: "archive naming"},
	}, data.ExemptTables)
}

// A repository names a leftover table from an earlier online schema change in
// drop_tables, so the plan drops `_jobs_old`. The PR comment shows the
// statement and lists the drop among the unsafe changes, the same as the CLI
// plan (TestWritePlanBody_ShowsDropOfUnderscoreTable).
func TestBuildPlanCommentData_ShowsDropOfUnderscoreTable(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "jobs", Type: "mysql"}
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "jobs",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:    "_jobs_old",
				DDL:          "DROP TABLE `_jobs_old`;",
				ChangeType:   "drop",
				IsUnsafe:     true,
				UnsafeReason: "DROP TABLE removes all data",
			}},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")
	require.Len(t, data.Changes, 1)
	assert.Equal(t, []string{"DROP TABLE `_jobs_old`;"}, data.Changes[0].Statements)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "_jobs_old", data.UnsafeChanges[0].Table)

	comment := templates.RenderPlanComment(data)
	assert.Contains(t, comment, "DROP TABLE `_jobs_old`;")
	assert.Contains(t, comment, "**1** table to drop")
	assert.Contains(t, comment, "`_jobs_old`")
	assert.Contains(t, comment, "DROP TABLE removes all data")
}

// A plan narrowed to shard -80 shows only what its apply runs there. Shard
// 80- also drops a table, and the comment neither shows that statement nor
// counts it as an unsafe change of this apply, because the apply never runs it
// (UX-10).
func TestPlanCommentOfShardNarrowedPlanShowsOnlyTheNamedShards(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "shop", Type: "mysql"}
	addIndex := &apitypes.TableChangeResponse{TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)", ChangeType: "alter"}
	dropLegacy := &apitypes.TableChangeResponse{TableName: "legacy", DDL: "DROP TABLE `legacy`", ChangeType: "drop", IsUnsafe: true, UnsafeReason: "DROP TABLE removes all data"}
	planResp := &apitypes.PlanResponse{
		NarrowedToShards: []string{"-80"},
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "shop",
			TableChanges: []*apitypes.TableChangeResponse{addIndex, dropLegacy},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*apitypes.TableChangeResponse{addIndex}},
			{Namespace: "shop", Shard: "80-", Changes: []*apitypes.TableChangeResponse{addIndex, dropLegacy}},
		},
	}
	planResp.KeepNarrowedShards()

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")
	comment := templates.RenderPlanComment(data)

	assert.Contains(t, comment, "ADD INDEX `idx_status`")
	assert.NotContains(t, comment, "DROP TABLE `legacy`", "shard 80- is left for later, so its drop is not shown")
	assert.False(t, data.HasUnsafeChanges, "the apply of shard -80 runs no unsafe change")
}

// An unsafe change on a single shard (per-shard plan) is surfaced with its shard,
// even when the collapsed namespace-level Changes don't carry it.
func TestBuildPlanCommentData_PerShardUnsafe(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX a", ChangeType: "alter"}},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "cdb_resolute_sharded", Shard: "-40", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX a", ChangeType: "alter"}}},
			// One combined ALTER per table; the drifted shard's single mutes change
			// also drops a column and is flagged unsafe.
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*apitypes.TableChangeResponse{
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX a, DROP COLUMN x", ChangeType: "alter", IsUnsafe: true, UnsafeReason: "DROP COLUMN removes data"},
			}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.True(t, data.HasUnsafeChanges)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "mutes", data.UnsafeChanges[0].Table)
	assert.Equal(t, []string{"40-80"}, data.UnsafeChanges[0].Shards, "the unsafe change is scoped to the drifted shard")
	assert.Equal(t, 2, data.UnsafeChanges[0].TotalShards, "coverage is stated against every planned shard")
}

// Two drifted shards that drop the same column for the same reason are one
// unsafe change covering both shards, not two. The rendered header counts one
// change and the drop guidance names one column, because the shard-level DDL
// (which differs only in what else the drifted shard rewrites) is carried from
// the first shard and parsed once per grouped change. The reason deliberately
// carries no "DROP" words so the count can only come from the parsed DDL.
func TestBuildPlanCommentData_PerShardUnsafeDriftGroupsOneDrop(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	const reason = "destructive change on a drifted shard"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: "ALTER TABLE `mutes` DROP COLUMN x", ChangeType: "alter"}},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "cdb_resolute_sharded", Shard: "-40", Changes: []*apitypes.TableChangeResponse{
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` DROP COLUMN x", ChangeType: "alter", IsUnsafe: true, UnsafeReason: reason},
			}},
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*apitypes.TableChangeResponse{
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX a, DROP COLUMN x", ChangeType: "alter", IsUnsafe: true, UnsafeReason: reason},
			}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.UnsafeChanges, 1, "same table and reason across shards is one unsafe change")
	assert.Equal(t, []string{"-40", "40-80"}, data.UnsafeChanges[0].Shards)
	assert.Equal(t, "ALTER TABLE `mutes` DROP COLUMN x", data.UnsafeChanges[0].DDL, "the first shard's DDL is what the guidance classifies")

	rendered := templates.RenderPlanComment(data)
	assert.Contains(t, rendered, "**Issues**: 1 unsafe change detected")
	assert.Contains(t, rendered, "no longer reads from or writes to the dropped column.")
	assert.NotContains(t, rendered, "any dropped columns")
}

// A Postgres unsafe change whose reason never says "DROP" is still classified
// as a column drop, because the plan comment carries the change's DDL and the
// database type through to the guidance, which parses the DDL with the
// Postgres parser. Dropping either the DDL or the database type on the way
// through buildPlanCommentData would leave the fallback with nothing to count
// and the guidance would disappear.
func TestBuildPlanCommentData_PostgresDropGuidanceClassifiedFromDDL(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "billing", Type: "postgres"}
	const ddl = `ALTER TABLE "customers" DROP COLUMN "nickname"`
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "public",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:    "customers",
				DDL:          ddl,
				ChangeType:   "alter",
				IsUnsafe:     true,
				UnsafeReason: `statement removes live structure from table "customers"`,
			}},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.Equal(t, "postgres", data.DatabaseType)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, ddl, data.UnsafeChanges[0].DDL, "the DDL is threaded so the guidance can parse it")

	rendered := templates.RenderPlanComment(data)
	assert.Contains(t, rendered, "1. Deploy application code that no longer reads from or writes to the dropped column.\n")
}

// The multi-environment comment renders each environment's unsafe section
// through the same guidance path, so a Postgres drop classified from DDL
// shows up there too.
func TestRenderMultiEnvPlanComment_PostgresDropGuidanceClassifiedFromDDL(t *testing.T) {
	data := templates.MultiEnvPlanCommentData{
		Database:     "billing",
		DatabaseType: "postgres",
		Environments: []string{"staging"},
		Plans: map[string]*templates.PlanCommentData{
			"staging": {
				Database:     "billing",
				Environment:  "staging",
				DatabaseType: "postgres",
				Changes: []templates.KeyspaceChangeData{{
					Keyspace:   "public",
					Statements: []string{`DROP TABLE "customers"`},
				}},
				HasUnsafeChanges: true,
				UnsafeChanges: []templates.UnsafeChangeData{{
					Table:      "customers",
					Reason:     `statement removes live structure from table "customers"`,
					DDL:        `DROP TABLE "customers"`,
					ChangeType: "alter",
				}},
			},
		},
		Errors: map[string]string{},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)

	assert.Contains(t, rendered, "1. Deploy application code that no longer reads from or writes to the dropped table.\n")
}

// A shard that already matches the desired schema while siblings change is
// carried as a satisfied (no-change) group, so a partially-applied keyspace
// renders its divergent state instead of hiding the shard.
func TestBuildPlanCommentData_CarriesSatisfiedShard(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	const mutes = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "cdb_resolute_sharded", Shard: "-40"}, // already matches — no changes
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	require.Len(t, data.Changes[0].Shards, 2, "the satisfied shard is carried, not dropped")
	assert.Equal(t, "-40", data.Changes[0].Shards[0].Shard)
	assert.True(t, data.Changes[0].Shards[0].Satisfied, "a shard with no changes is marked satisfied")
	assert.Empty(t, data.Changes[0].Shards[0].Statements)
	assert.False(t, data.Changes[0].Shards[1].Satisfied, "the changing shard is not satisfied")
	assert.Empty(t, data.Errors, "a satisfied shard is not an error")
}

// A shard that reports changes but produces no usable DDL is malformed: the plan
// is incomplete for that shard. It is surfaced as an error rather than silently
// dropped, which would hide the divergent state the sharded view exists to show.
func TestBuildPlanCommentData_MalformedShardSurfacesError(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	const mutes = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace:    "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "cdb_resolute_sharded", Shard: "-40", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: mutes, ChangeType: "alter"}}},
			// Reports a change but yields no DDL — malformed.
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: "", ChangeType: "alter"}}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	require.Len(t, data.Changes[0].Shards, 1, "the malformed shard is not carried into the rendered shards")
	assert.Equal(t, "-40", data.Changes[0].Shards[0].Shard)
	require.Len(t, data.Errors, 1, "the malformed shard is surfaced as an error")
	assert.Contains(t, data.Errors[0], `shard "40-80"`)
	assert.Contains(t, data.Errors[0], `keyspace "cdb_resolute_sharded"`)
	assert.Contains(t, data.Errors[0], "no DDL")
}

func TestBuildPlanCommentData_UnsafeChangesPopulated(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{
		Database: "testdb",
		Type:     "mysql",
	}

	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:    "orders",
				DDL:          "ALTER TABLE `orders` DROP INDEX `idx_status`",
				ChangeType:   "alter",
				IsUnsafe:     true,
				UnsafeReason: "DROP INDEX without making invisible first",
			}},
		}},
		LintResults: []*apitypes.LintViolationResponse{{
			Message:  `Index "idx_status" should be made invisible before dropping`,
			Table:    "orders",
			Linter:   "invisible_index_before_drop",
			Severity: "error",
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.True(t, data.HasUnsafeChanges, "expected HasUnsafeChanges=true when plan contains unsafe table changes")
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "orders", data.UnsafeChanges[0].Table)
	assert.Equal(t, "DROP INDEX without making invisible first", data.UnsafeChanges[0].Reason)
}

func TestBuildPlanCommentData_TableDropIsUnsafeWithoutEngineFlag(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{
		Database: "testdb",
		Type:     "mysql",
	}

	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:  "users",
				DDL:        "DROP TABLE `users`",
				ChangeType: "drop",
			}},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.True(t, data.HasUnsafeChanges)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "users", data.UnsafeChanges[0].Table)
	assert.Equal(t, "DROP TABLE removes all data", data.UnsafeChanges[0].Reason)
}

// A namespace whose plan carries recorded VSchema deletions and mutations —
// with no unsafe table changes at all — must still surface every recorded
// entry in the PR plan comment's unsafe-changes section, attributed to the
// namespace's vschema.json, so the operator sees the full blast radius before
// acknowledging with --allow-unsafe.
func TestBuildPlanCommentData_VSchemaDeletionsAndMutationsPopulated(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{
		Database: "testdb",
		Type:     "vitess",
	}

	deletionsMeta, err := apitypes.EncodeVSchemaDeletions([]apitypes.VSchemaDeletion{{
		Kind:   "vindex",
		Name:   "email_lookup",
		Reason: "removes lookup vindex \"email_lookup\": rows in its backing table go stale",
	}})
	require.NoError(t, err)
	mutationsMeta, err := apitypes.EncodeVSchemaMutations([]apitypes.VSchemaMutation{{
		Kind:   "vindex_type",
		Name:   "user_idx",
		Reason: "vindex \"user_idx\" changes type from \"hash\" to \"xxhash\": every row's keyspace id is computed differently the moment the VSchema is applied",
	}})
	require.NoError(t, err)

	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testapp_sharded",
			Metadata: map[string]string{
				apitypes.VSchemaChangedMetadataKey:   "true",
				apitypes.VSchemaDeletionsMetadataKey: deletionsMeta,
				apitypes.VSchemaMutationsMetadataKey: mutationsMeta,
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.True(t, data.HasUnsafeChanges, "expected HasUnsafeChanges=true when plan records VSchema deletions and mutations")
	require.Len(t, data.UnsafeChanges, 2)
	assert.Equal(t, "testapp_sharded/vschema.json", data.UnsafeChanges[0].Table)
	assert.Contains(t, data.UnsafeChanges[0].Reason, "email_lookup")
	assert.Contains(t, data.UnsafeChanges[0].Reason, "go stale")
	assert.Equal(t, "testapp_sharded/vschema.json", data.UnsafeChanges[1].Table)
	assert.Contains(t, data.UnsafeChanges[1].Reason, "user_idx")
	assert.Contains(t, data.UnsafeChanges[1].Reason, "changes type")
	for _, uc := range data.UnsafeChanges {
		assert.Equal(t, "testapp_sharded", uc.VSchemaNamespace, "the apply instruction names a VSchema change by its namespace")
	}
}

func TestBuildPlanCommentData_NoUnsafeChanges(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{
		Database:   "testdb",
		Type:       "mysql",
		HeadSHA:    "abcdef1234567890",
		Repository: "block/schemabot",
	}

	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:  "orders",
				DDL:        "ALTER TABLE `orders` ADD COLUMN `status2` varchar(50)",
				ChangeType: "alter",
				IsUnsafe:   false,
			}},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.False(t, data.HasUnsafeChanges)
	assert.Empty(t, data.UnsafeChanges)
	assert.Equal(t, "mysql", data.DatabaseType)
	assert.Equal(t, "abcdef1234567890", data.HeadSHA)
	assert.Equal(t, "block/schemabot", data.Repository)
}

func TestBuildPlanCommentData_MixedSafeAndUnsafe(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{
		Database: "testdb",
		Type:     "mysql",
	}

	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testdb",
			TableChanges: []*apitypes.TableChangeResponse{
				{
					TableName:  "orders",
					DDL:        "ALTER TABLE `orders` ADD COLUMN `status2` varchar(50)",
					ChangeType: "alter",
					IsUnsafe:   false,
				},
				{
					TableName:    "users",
					DDL:          "DROP TABLE `users`",
					ChangeType:   "drop",
					IsUnsafe:     true,
					UnsafeReason: "DROP TABLE removes all data",
				},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	assert.True(t, data.HasUnsafeChanges)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "users", data.UnsafeChanges[0].Table)
}

func TestRenderPlanComment_ShowsUnsafeWarning(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `orders` DROP INDEX `idx_status`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{{
			Table:  "orders",
			Reason: "DROP INDEX without making invisible first",
		}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "**Issues**: 1 unsafe change detected")
	assert.Contains(t, rendered, "`orders`")
	assert.Contains(t, rendered, "DROP INDEX without making invisible first")
}

// The unsafe warning is rendered as an "Issues" summary line — parallel to the
// "Plan" summary — with the total pluralized count, followed by a bullet per
// affected table so the reviewer sees both the headline and the detail.
func TestRenderPlanComment_UnsafeWarningSummaryCountsChanges(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace: "testdb",
			Statements: []string{
				"ALTER TABLE `orders` DROP INDEX `idx_status`",
				"ALTER TABLE `customers` DROP COLUMN `email`",
			},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{
			{Table: "orders", Reason: "DROP INDEX without making invisible first"},
			{Table: "customers", Reason: "DROP COLUMN is destructive"},
		},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "⚠️ **Issues**: 2 unsafe changes detected")
	assert.Contains(t, rendered, "1. `orders`: DROP INDEX without making invisible first")
	assert.Contains(t, rendered, "2. `customers`: DROP COLUMN is destructive")
}

func TestRenderPlanComment_TenantScopedHints(t *testing.T) {
	t.Run("plan hint preserves tenant", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:    "testdb",
			Environment: "staging",
			Tenant:      "alpha",
			IsMySQL:     true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)

		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "schemabot apply -e staging --tenant alpha")
	})

	t.Run("automatic apply preserves tenant metadata without showing apply-confirm", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:    "testdb",
			Environment: "staging",
			Tenant:      "alpha",
			IsMySQL:     true,
			IsLocked:    true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)

		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "Applying now")
		assert.NotContains(t, rendered, "schemabot apply-confirm -e staging --tenant alpha")
	})

	t.Run("downgrade hint preserves tenant", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:                  "testdb",
			Environment:               "staging",
			Tenant:                    "alpha",
			IsMySQL:                   true,
			IsLocked:                  true,
			PendingManualConfirmation: true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)

		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "**Confirmation required**")
		assert.Contains(t, rendered, "schemabot apply-confirm -e staging --tenant alpha")
		// The unlock hint is the other half of the same decision, and a tenant
		// deployment ignores a command that does not name its tenant.
		assert.Contains(t, rendered, "schemabot unlock --tenant alpha")
	})

	t.Run("preview shows tenant metadata without putting tenant in title", func(t *testing.T) {
		rendered := templates.PreviewCommentPlanTenant()
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "schemabot apply -e staging --tenant alpha")
		assert.NotContains(t, firstLine, "alpha")
	})
}

func TestRenderPlanComment_EnvironmentScopedTitle(t *testing.T) {
	t.Run("plan title includes environment without tenant", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:     "testdb",
			Environment:  "production",
			Tenant:       "alpha",
			DatabaseType: storage.DatabaseTypeStrata,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan — Production", firstLine)
		assert.Contains(t, rendered, "**Type**: `Strata`")
		assert.NotContains(t, firstLine, "alpha")
	})

	t.Run("locked apply title includes environment", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:    "testdb",
			Environment: "staging",
			IsMySQL:     true,
			IsLocked:    true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Apply — Staging", firstLine)
		assert.Contains(t, rendered, "**Type**: `MySQL`")
	})

	t.Run("environment suffix preserves identifier separators", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:    "testdb",
			Environment: "prod_us-east",
			IsMySQL:     true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "testdb",
				Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
			}},
		}

		rendered := templates.RenderPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan — Prod_us-east", firstLine)
	})

	t.Run("multi environment plan title stays generic", func(t *testing.T) {
		data := templates.MultiEnvPlanCommentData{
			Database:     "testdb",
			IsMySQL:      true,
			Environments: []string{"staging", "production"},
			Plans: map[string]*templates.PlanCommentData{
				"staging":    {Database: "testdb", Environment: "staging", IsMySQL: true},
				"production": {Database: "testdb", Environment: "production", IsMySQL: true},
			},
			Errors: map[string]string{},
		}

		rendered := templates.RenderMultiEnvPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan", firstLine)
		assert.Contains(t, rendered, "**Type**: `MySQL`")
	})

	t.Run("single environment multi-env plan title includes environment", func(t *testing.T) {
		data := templates.MultiEnvPlanCommentData{
			Database:     "testdb",
			IsMySQL:      true,
			Environments: []string{"staging"},
			Plans: map[string]*templates.PlanCommentData{
				"staging": {
					Database:    "testdb",
					Environment: "staging",
					IsMySQL:     true,
					Changes: []templates.KeyspaceChangeData{{
						Keyspace:   "testdb",
						Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
					}},
				},
			},
			Errors: map[string]string{},
		}

		rendered := templates.RenderMultiEnvPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
		assert.Contains(t, rendered, "**Type**: `MySQL`")
		assert.NotContains(t, rendered, "### Staging")
		assert.Contains(t, rendered, "schemabot apply -e staging")
	})

	t.Run("single environment tenant plan keeps tenant in production command", func(t *testing.T) {
		data := templates.MultiEnvPlanCommentData{
			Database:     "testdb",
			IsMySQL:      true,
			Tenant:       "alpha",
			Environments: []string{"production"},
			Plans: map[string]*templates.PlanCommentData{
				"production": {
					Database:    "testdb",
					Environment: "production",
					IsMySQL:     true,
					Changes: []templates.KeyspaceChangeData{{
						Keyspace:   "testdb",
						Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
					}},
				},
			},
			Errors: map[string]string{},
		}

		rendered := templates.RenderMultiEnvPlanComment(data)
		firstLine, _, _ := strings.Cut(rendered, "\n")

		assert.Equal(t, "## Schema Change Plan — Production", firstLine)
		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "schemabot apply -e production --tenant alpha")
	})

	t.Run("multi environment tenant plan keeps tenant in metadata and commands", func(t *testing.T) {
		data := templates.MultiEnvPlanCommentData{
			Database:     "testdb",
			IsMySQL:      true,
			Tenant:       "alpha",
			Environments: []string{"staging", "production"},
			Plans: map[string]*templates.PlanCommentData{
				"staging": {
					Database:    "testdb",
					Environment: "staging",
					IsMySQL:     true,
					Changes: []templates.KeyspaceChangeData{{
						Keyspace:   "testdb",
						Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
					}},
				},
				"production": {
					Database:    "testdb",
					Environment: "production",
					IsMySQL:     true,
					Changes: []templates.KeyspaceChangeData{{
						Keyspace:   "testdb",
						Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
					}},
				},
			},
			Errors: map[string]string{},
		}

		rendered := templates.RenderMultiEnvPlanComment(data)

		assert.Contains(t, rendered, "**Tenant**: `alpha`")
		assert.Contains(t, rendered, "schemabot apply -e staging --tenant alpha")
		assert.Contains(t, rendered, "schemabot apply -e production --tenant alpha")
	})
}

func TestRenderPlanComment_NoUnsafe_NoWarning(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
		}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.NotContains(t, rendered, "Unsafe")
}

func TestRenderPlanComment_StrataHeader(t *testing.T) {
	data := templates.PlanCommentData{
		Database:     "testdb",
		Environment:  "staging",
		DatabaseType: storage.DatabaseTypeStrata,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "## Schema Change Plan")
	assert.Contains(t, rendered, "**Type**: `Strata`")
}

func TestRenderPlanComment_CustomDatabaseTypeHeader(t *testing.T) {
	data := templates.PlanCommentData{
		Database:     "testdb",
		Environment:  "staging",
		DatabaseType: "custom-engine",
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "## Schema Change Plan")
	assert.Contains(t, rendered, "**Type**: `Custom Engine`")
}

func TestRenderPlanComment_PostgresHeader(t *testing.T) {
	data := templates.PlanCommentData{
		Database:     "testdb",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "## Schema Change Plan")
	assert.Contains(t, rendered, "**Type**: `PostgreSQL`")
}

func TestRenderPlanComment_ShowsPRHeadSHA(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		HeadSHA:     "abcdef1234567890",
		Repository:  "block/schemabot",
		IsMySQL:     true,
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "planned from [`abcdef1`](https://github.com/block/schemabot/commit/abcdef1234567890)")
	assert.NotContains(t, rendered, "**PR head SHA**")
}

func TestRenderPlanComment_ShowsRecoveredApplyOwnedCheckState(t *testing.T) {
	data := templates.PlanCommentData{
		Database:                      "testdb",
		Environment:                   "staging",
		IsMySQL:                       true,
		RecoveredApplyOwnedCheckState: true,
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "✅ **No schema changes detected**")
	assert.Contains(t, rendered, "SchemaBot found stored PR check state")
	assert.Contains(t, rendered, "still marked as an apply in progress")
	assert.Contains(t, rendered, "SchemaBot updated the PR check to passing")
}

func TestRenderMultiEnvPlanComment_ShowsPRHeadSHA(t *testing.T) {
	data := templates.MultiEnvPlanCommentData{
		Database:     "testdb",
		HeadSHA:      "abcdef1234567890",
		Repository:   "block/schemabot",
		IsMySQL:      true,
		Environments: []string{"staging"},
		Plans: map[string]*templates.PlanCommentData{
			"staging": {
				Database:    "testdb",
				Environment: "staging",
				IsMySQL:     true,
			},
		},
		Errors: map[string]string{},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)
	firstLine, _, _ := strings.Cut(rendered, "\n")

	assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
	assert.Contains(t, rendered, "planned from [`abcdef1`](https://github.com/block/schemabot/commit/abcdef1234567890)")
	assert.NotContains(t, rendered, "**PR head SHA**")
}

func TestRenderMultiEnvPlanComment_StrataHeaderWithErrors(t *testing.T) {
	data := templates.MultiEnvPlanCommentData{
		Database:     "testdb",
		DatabaseType: storage.DatabaseTypeStrata,
		Environments: []string{"staging"},
		Plans:        map[string]*templates.PlanCommentData{},
		Errors:       map[string]string{"staging": "resolver unavailable"},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)
	firstLine, _, _ := strings.Cut(rendered, "\n")

	assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
	assert.Contains(t, rendered, "**Type**: `Strata`")
}

// A multi-environment plan collapses its DDL behind a <details> block so the
// SQL doesn't dominate the comment, while the summary line advertises the
// statement count so a reviewer can gauge the change size without expanding it.
func TestRenderMultiEnvPlanComment_CollapsesDDL(t *testing.T) {
	changes := []templates.KeyspaceChangeData{{
		Keyspace: "testdb",
		Statements: []string{
			"CREATE TABLE `customers` (`id` bigint NOT NULL AUTO_INCREMENT PRIMARY KEY)",
			"CREATE TABLE `orders` (`id` bigint NOT NULL AUTO_INCREMENT PRIMARY KEY)",
		},
	}}
	data := templates.MultiEnvPlanCommentData{
		Database:     "testdb",
		IsMySQL:      true,
		DatabaseType: "mysql",
		Environments: []string{"staging", "production"},
		Plans: map[string]*templates.PlanCommentData{
			"staging":    {Database: "testdb", Environment: "staging", IsMySQL: true, DatabaseType: "mysql", Changes: changes},
			"production": {Database: "testdb", Environment: "production", IsMySQL: true, DatabaseType: "mysql", Changes: changes},
		},
		Errors: map[string]string{},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)

	assert.Contains(t, rendered, "<details>\n<summary>Show SQL (2 statements)</summary>")
	assert.Contains(t, rendered, "</details>")
	assert.Contains(t, rendered, "```sql")
	assert.Contains(t, rendered, "CREATE TABLE `customers`")
	// The DDL fence lives inside the collapsed block, before it closes.
	assert.Less(t, strings.Index(rendered, "```sql"), strings.Index(rendered, "</details>"),
		"the SQL fence should be rendered inside the <details> block")
	// The plan summary stays outside the collapse so it is visible at a glance.
	assert.Contains(t, rendered, "📋 **Plan**: **2** tables to create")
	assert.Greater(t, strings.Index(rendered, "📋 **Plan**"), strings.Index(rendered, "</details>"),
		"the plan summary should stay outside (below) the collapsed DDL")
}

// A multi-environment plan with a single change is small enough to show inline,
// so its DDL is rendered directly instead of behind a <details> block while the
// plan summary still appears below.
func TestRenderMultiEnvPlanComment_SingleChangeInline(t *testing.T) {
	changes := []templates.KeyspaceChangeData{{
		Keyspace:   "testdb",
		Statements: []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
	}}
	data := templates.MultiEnvPlanCommentData{
		Database:     "testdb",
		IsMySQL:      true,
		DatabaseType: "mysql",
		Environments: []string{"staging", "production"},
		Plans: map[string]*templates.PlanCommentData{
			"staging":    {Database: "testdb", Environment: "staging", IsMySQL: true, DatabaseType: "mysql", Changes: changes},
			"production": {Database: "testdb", Environment: "production", IsMySQL: true, DatabaseType: "mysql", Changes: changes},
		},
		Errors: map[string]string{},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)

	assert.NotContains(t, rendered, "<details>", "a single change renders inline, not collapsed")
	assert.Contains(t, rendered, "```sql")
	assert.Contains(t, rendered, "ALTER TABLE `orders`\n    ADD COLUMN `x` int")
	// The plan summary still appears (below the inline DDL).
	assert.Contains(t, rendered, "📋 **Plan**")
}

// When a plan has more than one change overall — here a single DDL statement
// alongside a VSchema update — the DDL still collapses, and the summary uses the
// singular "statement" for the one statement it contains.
func TestRenderMultiEnvPlanComment_CollapseSummarySingular(t *testing.T) {
	changes := []templates.KeyspaceChangeData{{
		Keyspace:       "testks",
		Statements:     []string{"ALTER TABLE `orders` ADD COLUMN `x` INT"},
		VSchemaChanged: true,
		VSchemaDiff:    "+ vindex added",
	}}
	data := templates.MultiEnvPlanCommentData{
		Database:     "testks",
		IsMySQL:      false,
		DatabaseType: "vitess",
		Environments: []string{"staging", "production"},
		Plans: map[string]*templates.PlanCommentData{
			"staging":    {Database: "testks", Environment: "staging", IsMySQL: false, DatabaseType: "vitess", Changes: changes},
			"production": {Database: "testks", Environment: "production", IsMySQL: false, DatabaseType: "vitess", Changes: changes},
		},
		Errors: map[string]string{},
	}

	rendered := templates.RenderMultiEnvPlanComment(data)

	assert.Contains(t, rendered, "<summary>Show SQL (1 statement)</summary>")
}

// A remote data plane that does not answer is named by deployment and target
// on the PR. The transport error behind it, with its addresses, stays in the
// server log.
func TestUserFacingErrorHidesTheTransportErrorOfAnUnreachableRemoteDeployment(t *testing.T) {
	const dialFailure = "dial tcp 10.1.2.3:3306: connect: connection refused"

	t.Run("a deployment and target", func(t *testing.T) {
		got := userFacingError(&api.RemoteDeploymentUnavailableError{
			Deployment: "pie",
			Target:     "orders-staging",
			Err:        status.Error(codes.Unavailable, dialFailure),
		})

		assert.Equal(t, "SchemaBot could not reach the remote deployment `pie` for target `orders-staging`. Run the command again once that deployment is healthy. If it fails again, the SchemaBot server logs have the cause.", got)
		assert.NotContains(t, got, "10.1.2.3")
	})
	t.Run("a deployment without a target", func(t *testing.T) {
		got := userFacingError(&api.RemoteDeploymentUnavailableError{
			Deployment: "pie",
			Err:        status.Error(codes.Unavailable, dialFailure),
		})

		assert.Equal(t, "SchemaBot could not reach the remote deployment `pie`. Run the command again once that deployment is healthy. If it fails again, the SchemaBot server logs have the cause.", got)
		assert.NotContains(t, got, "10.1.2.3")
	})
	t.Run("a gRPC unavailable status", func(t *testing.T) {
		got := userFacingError(fmt.Errorf("plan orders/staging: %w", status.Error(codes.Unavailable, dialFailure)))

		assert.Equal(t, "SchemaBot could not reach the remote schema change service. Run the command again once the service is healthy. If it fails again, the SchemaBot server logs have the cause.", got)
		assert.NotContains(t, got, "10.1.2.3")
	})
}

// A plan refused because SchemaBot could not read whether an apply still
// needs a drop_tables entry shows a fixed line on the PR. The storage error
// behind it, with its hosts and driver text, stays in the server log.
func TestUserFacingErrorHidesTheCauseOfAFailedDropTablesCheck(t *testing.T) {
	err := fmt.Errorf("plan orders/staging: %w", &api.DropTablesCheckError{
		Database:    "orders",
		Environment: "staging",
		Err:         errors.New("dial tcp 10.1.2.3:3306: connect: connection refused"),
	})

	got := userFacingError(err)

	assert.Equal(t, "SchemaBot could not check whether an apply that may still resume needs a table listed under `drop_tables`, so the plan was refused. Run the command again. If it fails again, the SchemaBot server logs have the cause.", got)
	assert.NotContains(t, got, "10.1.2.3")
}

func TestUserFacingErrorExplainsConfigOutsideAllowedDirs(t *testing.T) {
	err := &schemaConfigOutsideAllowedDirsError{
		Database:     "orders",
		DatabaseType: "mysql",
		SchemaPath:   "services/orders/schema",
	}

	got := userFacingError(err)

	assert.Contains(t, got, "SchemaBot found a `schemabot.yaml` configuration")
	assert.Contains(t, got, "Schema directory: `services/orders/schema`")
	assert.Contains(t, got, "`databases.orders.allowed_dirs`")
}

func TestRenderUnsafeChangesBlocked_UsedByApplyFlow(t *testing.T) {
	// Verify RenderUnsafeChangesBlocked produces the expected blocking content
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"DROP TABLE `users`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{{
			Table:  "users",
			Reason: "DROP TABLE removes all data",
		}},
	}

	rendered := templates.RenderUnsafeChangesBlocked(data)

	assert.Contains(t, rendered, "**⛔ Apply rejected**: 1 unsafe change detected")
	assert.Contains(t, rendered, "`users`")
	assert.Contains(t, rendered, "DROP TABLE removes all data")
	assert.Contains(t, rendered, "**🚨 To proceed with these destructive changes**:\n1. Deploy application code that no longer reads from or writes to the dropped table.\n2. Post this command to confirm 1 unsafe change on `users`:\n   ```\n   schemabot apply -e staging --allow-unsafe\n   ```\n")
}

// A table can carry several lint violations in one engine-joined reason
// string. The blocking comment must render each violation as its own nested
// bullet — not one run-on line — and the header must count the violations
// the list shows.
func TestRenderUnsafeChangesBlocked_SplitsJoinedReasonsIntoBullets(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"CREATE TABLE `uploads` (`uid` varchar(64) NOT NULL, PRIMARY KEY(`uid`))"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{{
			Table:  "uploads",
			Reason: `Column "expires_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.; Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.; Primary key column "uid" has type "varchar"`,
		}},
	}

	rendered := templates.RenderUnsafeChangesBlocked(data)

	assert.Contains(t, rendered, "**⛔ Apply rejected**: 3 unsafe changes detected")
	assert.Contains(t, rendered, "1. `uploads`: Column `expires_at` uses `TIMESTAMP` which overflows on 2038-01-19. Consider using `DATETIME` instead.\n")
	assert.Contains(t, rendered, "2. `uploads`: Column `created_at` uses `TIMESTAMP` which overflows on 2038-01-19. Consider using `DATETIME` instead.\n")
	assert.Contains(t, rendered, "3. `uploads`: Primary key column `uid` has type `varchar`\n")
	assert.NotContains(t, rendered, "instead.; ")
}

// The plan comment's unsafe-issues section renders the same engine-joined
// reasons, so it splits them the same way and counts individual violations
// in its header.
func TestRenderPlanComment_SplitsJoinedUnsafeReasonsIntoBullets(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"ALTER TABLE `orders` DROP COLUMN `legacy`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{
			{
				Table:  "orders",
				Reason: `[ERROR] unsafe: DROP COLUMN removes data; [ERROR] has_timestamp: Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`,
			},
			{Table: "users", Reason: "DROP TABLE removes all data"},
		},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "3 unsafe changes detected")
	assert.Contains(t, rendered, "1. `orders`: DROP COLUMN removes data\n")
	assert.Contains(t, rendered, "2. `orders`: Column `created_at` uses `TIMESTAMP` which overflows on 2038-01-19. Consider using `DATETIME` instead.\n")
	assert.Contains(t, rendered, "3. `users`: DROP TABLE removes all data\n")
	assert.NotContains(t, rendered, "data; ")
}

// An engine can report an unsafe change without a parseable reason. The
// blocking comment still lists the table — with the engine's change type as
// the explanation, matching the CLI — and the header counts it as one finding.
func TestRenderUnsafeChangesBlocked_EmptyReasonListsChangeTypeAndCountsOnce(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"DROP TABLE `users`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{
			{Table: "users", Reason: "", ChangeType: "drop"},
			{Table: "orders", Reason: "DROP TABLE removes all data"},
		},
	}

	rendered := templates.RenderUnsafeChangesBlocked(data)

	assert.Contains(t, rendered, "**⛔ Apply rejected**: 2 unsafe changes detected")
	assert.Contains(t, rendered, "1. `users`: drop\n")
	assert.Contains(t, rendered, "2. `orders`: DROP TABLE removes all data\n")
}

// A change with neither a reason nor a change type still gets a line in the
// plan comment's unsafe-issues section — a bare table entry, no dangling
// colon — and still counts once in the header.
func TestRenderPlanComment_EmptyUnsafeReasonListsBareTableAndCountsOnce(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"DROP TABLE `users`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges:    []templates.UnsafeChangeData{{Table: "users", Reason: ""}},
	}

	rendered := templates.RenderPlanComment(data)

	assert.Contains(t, rendered, "1 unsafe change detected")
	assert.Contains(t, rendered, "1. `users`\n")
	assert.NotContains(t, rendered, "1. `users`:")
}

func TestRenderUnsafeChangesBlocked_CustomDatabaseTypeHeader(t *testing.T) {
	data := templates.PlanCommentData{
		Database:     "testdb",
		Environment:  "staging",
		DatabaseType: "custom-engine",
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"DROP TABLE `users`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []templates.UnsafeChangeData{{
			Table:  "users",
			Reason: "DROP TABLE removes all data",
		}},
	}

	rendered := templates.RenderUnsafeChangesBlocked(data)

	assert.Contains(t, rendered, "## Schema Change Plan")
	assertPasteableCommand(t, rendered, "schemabot apply -e staging --allow-unsafe")
}

func TestRenderUnsafeChangesBlocked_PreservesTenantInRetryCommand(t *testing.T) {
	data := templates.PlanCommentData{
		Database:    "testdb",
		Environment: "staging",
		Tenant:      "alpha",
		IsMySQL:     true,
		Changes: []templates.KeyspaceChangeData{{
			Keyspace:   "testdb",
			Statements: []string{"DROP TABLE `orders`"},
		}},
		UnsafeChanges: []templates.UnsafeChangeData{{
			Table:  "orders",
			Reason: "DROP TABLE removes all data",
		}},
	}

	rendered := templates.RenderUnsafeChangesBlocked(data)

	assert.Contains(t, rendered, "**Tenant**: `alpha`")
	assertPasteableCommand(t, rendered, "schemabot apply -e staging --tenant alpha --allow-unsafe")
}

// A plan comment's copy-paste commands name a database only where a bare
// command would not resolve. For an operator's command that database is the -d
// they typed, echoed back so the follow-up they are offered keeps the scope
// they chose, and an unscoped command is answered with an unscoped one.
// An auto-plan names the database its own comment plans when the pull request
// touches several, because each comment's command would otherwise be the same
// ambiguous line, and leaves it off when the pull request touches one, because
// discovery resolves that command on its own.
func TestPlanCommentDatabaseFlag(t *testing.T) {
	assert.Equal(t, "payments", planCommentDatabaseFlag("payments", "payments", false, 0), "a command's -d is echoed back")
	assert.Empty(t, planCommentDatabaseFlag("", "payments", false, 0), "an unscoped command stays unscoped")
	assert.Equal(t, "payments", planCommentDatabaseFlag("", "payments", true, 2), "an auto-plan on a PR touching several databases names the one its comment plans")
	assert.Empty(t, planCommentDatabaseFlag("", "payments", true, 1), "an auto-plan on a PR touching one database has nothing to disambiguate")
}

// Primary-key advice remains reachable for legacy warnings and new-schema
// errors; the latter still render as Issues and retain their consent gate.
func TestBuildPlanCommentData_PrimaryKeyGuidance(t *testing.T) {
	for _, severity := range []string{"warning", "error"} {
		t.Run(severity, func(t *testing.T) {
			resp := &apitypes.PlanResponse{
				Changes:     []*apitypes.SchemaChangeResponse{{Namespace: "app", TableChanges: []*apitypes.TableChangeResponse{{TableName: "customers", DDL: "ALTER TABLE `customers` ADD COLUMN `name` varchar(64)", ChangeType: "alter", IsUnsafe: severity == "error", UnsafeReason: "Primary key uses a discouraged type"}}}},
				LintResults: []*apitypes.LintViolationResponse{{Table: "customers", Linter: "primary_key", Severity: severity, Message: "Primary key uses a discouraged type"}},
			}
			data := buildPlanCommentData(&ghclient.SchemaRequestResult{Database: "app", Type: "mysql"}, resp, "staging", "", "", "", "")
			assert.Contains(t, data.LintRuleNames, "primary_key")
			if severity == "warning" {
				require.Len(t, data.LintViolations, 1)
				assert.Equal(t, "primary_key", data.LintViolations[0].LinterName)
			} else {
				assert.Empty(t, data.LintViolations)
				assert.True(t, data.HasUnsafeChanges)
			}
			out := templates.RenderPlanComment(data)
			assert.Equal(t, 1, strings.Count(out, "docs/mysql.md#choosing-a-primary-key"))
		})
	}
}

// The plan comment carries the stored plan's identifier, so DDL the comment
// cuts to fit names the command that prints the plan in full.
func TestBuildPlanCommentData_CarriesPlanID(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql"}
	data := buildPlanCommentData(schema, &apitypes.PlanResponse{PlanID: "plan_7c41f9"}, "staging", "", "testuser", "", "")
	assert.Equal(t, "plan_7c41f9", data.PlanID)
}

// Per-table size estimates on the namespace-level plan changes are threaded
// into the keyspace's TableSizes for rendering, but only for statements whose
// cost scales with the table: an index add and a column widening carry size
// lines, while a metadata-only column add and a table being created (no size
// to report) are omitted.
func TestBuildPlanCommentData_TableSizes(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	rows, largest, bytes := int64(48_200_000), int64(13_100_000), int64(23_400_000_000)
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "widgets", DDL: "CREATE TABLE `widgets` (`id` bigint unsigned NOT NULL, PRIMARY KEY (`id`))", ChangeType: "create"},
				{TableName: "audits", DDL: "ALTER TABLE `audits` ADD COLUMN `reason` varchar(255)", ChangeType: "alter",
					EstimatedRows: &rows, ShardCount: 4, LargestShardRows: &largest, EstimatedBytes: &bytes},
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)", ChangeType: "alter",
					EstimatedRows: &rows, ShardCount: 4, LargestShardRows: &largest, EstimatedBytes: &bytes},
				{TableName: "outcomes", DDL: "ALTER TABLE `outcomes` MODIFY COLUMN `note` varchar(500)", ChangeType: "alter",
					EstimatedRows: &rows, ShardCount: 4, LargestShardRows: &largest, EstimatedBytes: &bytes},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	assert.Len(t, data.Changes[0].Statements, 4, "all statements still render as DDL")
	require.Len(t, data.Changes[0].TableSizes, 2,
		"the index add and the widening carry size lines; the created table and the metadata-only column add are omitted")
	size := data.Changes[0].TableSizes[0]
	assert.Equal(t, "mutes", size.Table)
	assert.Equal(t, 4, size.ShardCount)
	require.NotNil(t, size.EstimatedBytes)
	assert.Equal(t, bytes, *size.EstimatedBytes)
	assert.Equal(t, "outcomes", data.Changes[0].TableSizes[1].Table)
}

// Every change to a table carries the whole table's estimate, so a table that
// two size-scaling statements change is listed once, not once per statement.
func TestBuildPlanCommentData_TableSizesListEachTableOnce(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "cdb_resolute", Type: "strata"}
	bytes := int64(23_400_000_000)
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "cdb_resolute_sharded",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)", ChangeType: "alter", EstimatedBytes: &bytes},
				{TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX `status`(`status`)", ChangeType: "alter", EstimatedBytes: &bytes},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	assert.Len(t, data.Changes[0].Statements, 2, "both statements still render as DDL")
	require.Len(t, data.Changes[0].TableSizes, 1)
	assert.Equal(t, "mutes", data.Changes[0].TableSizes[0].Table)
}

// A table's DDL can join several statements, as a PostgreSQL change set does.
// Each statement is inspected on its own, so an index build joined after a
// metadata-only column add still carries the table's size line.
func TestBuildPlanCommentData_TableSizesInspectEachJoinedStatement(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "postgres"}
	bytes := int64(1_130_000_000)
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "public",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "users", DDL: "ALTER TABLE users ADD COLUMN email text;\nCREATE INDEX idx_email ON users (email);",
					ChangeType: "alter", EstimatedBytes: &bytes},
				{TableName: "accounts", DDL: "ALTER TABLE accounts ADD COLUMN nickname text;\nALTER TABLE accounts DROP COLUMN legacy;",
					ChangeType: "alter", EstimatedBytes: &bytes},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	require.Len(t, data.Changes[0].TableSizes, 1, "only the table whose joined DDL builds an index carries a size line")
	assert.Equal(t, "users", data.Changes[0].TableSizes[0].Table)
	require.NotNil(t, data.Changes[0].TableSizes[0].EstimatedBytes)
	assert.Equal(t, bytes, *data.Changes[0].TableSizes[0].EstimatedBytes)
}

// A table the plan creates has no data to size, even when its create set
// builds an index on it.
func TestBuildPlanCommentData_TableSizesSkipCreatedTables(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "postgres"}
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "public",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "sessions", DDL: "CREATE TABLE sessions (id bigint PRIMARY KEY, user_id bigint);\nCREATE INDEX idx_user ON sessions (user_id);",
					ChangeType: "create"},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	assert.Empty(t, data.Changes[0].TableSizes)
}

// A sharded namespace decides a table's size line from every shard's DDL, so
// an index build that only some shards run still shows the table's size.
func TestBuildPlanCommentData_TableSizesReadEveryShard(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "testapp", Type: "strata"}
	bytes := int64(23_400_000_000)
	addColumn := "ALTER TABLE `mutes` ADD COLUMN `reason` varchar(255)"
	addIndex := "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "testapp_sharded",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "mutes", DDL: addColumn, ChangeType: "alter", ShardCount: 2, EstimatedBytes: &bytes},
			},
		}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "testapp_sharded", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: addColumn, ChangeType: "alter"}}},
			{Namespace: "testapp_sharded", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "mutes", DDL: addIndex, ChangeType: "alter"}}},
		},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	require.Len(t, data.Changes[0].TableSizes, 1)
	size := data.Changes[0].TableSizes[0]
	assert.Equal(t, "mutes", size.Table)
	assert.Equal(t, 2, size.ShardCount)
	require.NotNil(t, size.EstimatedBytes)
	assert.Equal(t, bytes, *size.EstimatedBytes)
}

// Every refusal the environment's namespace placement owns stores a failing
// check for the environment, so a later fold cannot read an older passing row
// in its place: a namespace no targets entry selects, a plan proposing drops in
// a namespace the target's entry does not select, and drops that could not be
// checked. Any other plan failure is not stored as a placement block.
func TestPlanRefusedByNamespacePlacement(t *testing.T) {
	coverage := &api.NamespaceCoverageError{Database: "orders", Environment: "production", Uncovered: []string{"ns_1"}}
	drop := &api.UnselectedTableDropError{Deployment: "eu", Target: "orders-001", Placed: []string{"payments"}, PlacedNamespaces: []string{"ns_1"}}
	check := &api.UnselectedTableDropCheckError{Database: "orders", Environment: "production", Target: "orders-001", Err: errors.New("split schema file ns_1/payments.sql: syntax error")}

	assert.True(t, planRefusedByNamespacePlacement(coverage), "a namespace no targets entry selects")
	assert.True(t, planRefusedByNamespacePlacement(fmt.Errorf("plan: %w", drop)), "a drop in an unselected namespace, wrapped")
	assert.True(t, planRefusedByNamespacePlacement(check), "drops that could not be checked")
	assert.False(t, planRefusedByNamespacePlacement(errors.New("tern unavailable")), "an unrelated plan failure")
	assert.False(t, planRefusedByNamespacePlacement(nil), "a plan that succeeded")
}

// When the source policy refuses any environment of a plan that failed in
// every environment, each environment's aggregate is held by the refusal. A
// refused environment shows its own refusal, and an environment that failed
// some other way shows the refusal of the first refused environment in plan
// order, never its own failure.
func TestSourcePolicyRefusalHoldingEachFailure(t *testing.T) {
	failures := map[string]string{
		"sandbox":    "no schema files found",
		"staging":    `schema path "schema/staging" is not authorized for database "orders"`,
		"production": `schema path "schema/production" is not authorized for database "orders"`,
	}
	refused := map[string]bool{"staging": true, "production": true}

	got := sourcePolicyRefusalHoldingEachFailure([]string{"sandbox", "staging", "production"}, failures, refused)

	assert.Equal(t, map[string]string{
		"sandbox":    `schema path "schema/staging" is not authorized for database "orders"`,
		"staging":    `schema path "schema/staging" is not authorized for database "orders"`,
		"production": `schema path "schema/production" is not authorized for database "orders"`,
	}, got)
}

// assertPasteableCommand asserts the comment carries cmd as a fenced block of
// its own, at whatever list indentation the block renders.
func assertPasteableCommand(t *testing.T, comment, cmd string) {
	t.Helper()
	assert.Regexp(t, "(?m)^ *```\n *"+regexp.QuoteMeta(cmd)+"\n *```$", comment)
}

// Every plan comment an apply command posts (the locked comment, the
// confirmation downgrade, the no-change and blocked-change replies) shows the
// time the command was posted, not the time the comment rendered, so a slow
// re-plan does not move the "Requested by" line.
func TestCommandPlanCommentData_StampsRequestTime(t *testing.T) {
	h := &Handler{}
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql"}
	planResp := &apitypes.PlanResponse{PlanID: "plan_abc123"}
	requestedAt := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	result := CommandResult{Tenant: "default", RequestedAt: requestedAt}

	data := h.commandPlanCommentData(schema, planResp, nil, "staging", "jdoe", result)

	assert.Equal(t, requestedAt, data.RequestedAt)
	assert.Equal(t, "default", data.Tenant)
	assert.Equal(t, "jdoe", data.RequestedBy)
	assert.Equal(t, "plan_abc123", data.PlanID)
	assert.Contains(t, templates.RenderPlanComment(data), "at 2026-02-03 04:05:06 UTC")
	assert.Contains(t, templates.RenderBlockedChangesApplyRejected(data), "at 2026-02-03 04:05:06 UTC")
}

// A plan holds a foreign-key drop the engine refuses and a column drop that
// needs consent. The PR comment lists the refused drop once, under what
// cannot be applied, and its unsafe issues list only the column drop that
// consent can make run, the same way the CLI plan renders it.
func TestPlanCommentListsARefusedUnsafeChangeOnce(t *testing.T) {
	const (
		refusedUnsafeReason = `statement drops foreign key "orders_region_id_fkey" from table "orders"`
		refusedCause        = `drops foreign key "orders_region_id_fkey", which a schema file cannot declare`
	)
	planResp := &apitypes.PlanResponse{
		Database:     "shop",
		DatabaseType: "postgres",
		Engine:       "postgres",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{
			{TableName: "orders", DDL: "ALTER TABLE public.orders DROP CONSTRAINT orders_region_id_fkey", ChangeType: "alter",
				IsUnsafe: true, UnsafeReason: refusedUnsafeReason, ExecutionMode: "blocked", ModeReason: `statement for table "orders" ` + refusedCause},
			{TableName: "items", DDL: "ALTER TABLE public.items DROP COLUMN legacy", ChangeType: "alter",
				IsUnsafe: true, UnsafeReason: `statement drops column "legacy" from table "items"`},
		}}},
	}
	data := buildPlanCommentData(&ghclient.SchemaRequestResult{Database: "shop", Type: "postgres"}, planResp, "staging", "", "octocat", "", "schemabot")
	body := templates.RenderPlanComment(data)

	_, issues, found := strings.Cut(body, "**Issues**")
	require.True(t, found, "the column drop is listed as an unsafe issue:\n%s", body)
	blocked, _, found := strings.Cut(body, "**Issues**")
	require.True(t, found)
	assert.Contains(t, issues, ": 1 unsafe change detected\n1. `items`: statement drops column `legacy` from table `items`")
	assert.NotContains(t, issues, "orders", "the refused drop is not offered for consent")
	assert.Equal(t, 1, strings.Count(body, refusedCause), "the refused drop is listed once")
	assert.Contains(t, blocked, "**Cannot apply**")
	assert.Contains(t, blocked, refusedCause)
}

// A widen the engine proved catalog-only carries the label and no size line,
// even though the DDL alone could rewrite the table. A table with one
// unlabelled change keeps its size line, and a blocked change that still has
// CatalogOnly set renders neither the label nor a free pass on its size.
func TestBuildPlanCommentData_CatalogOnlyTablesGetNoSizeLine(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "postgres"}
	bytes := int64(1_130_000_000)
	widen := "ALTER TABLE public.users ALTER COLUMN code TYPE varchar(20);"
	widenOrders := "ALTER TABLE public.orders ALTER COLUMN code TYPE varchar(20);"
	notNull := "ALTER TABLE public.orders ALTER COLUMN code SET NOT NULL;"
	blocked := "ALTER TABLE public.lines ALTER COLUMN code TYPE varchar(20);"
	planResp := &apitypes.PlanResponse{
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "public",
			TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "users", DDL: widen, ChangeType: "alter", EstimatedBytes: &bytes, CatalogOnly: true},
				{TableName: "orders", DDL: widenOrders, ChangeType: "alter", EstimatedBytes: &bytes, CatalogOnly: true},
				{TableName: "orders", DDL: notNull, ChangeType: "alter", EstimatedBytes: &bytes},
				{TableName: "lines", DDL: blocked, ChangeType: "alter", EstimatedBytes: &bytes, CatalogOnly: true, ExecutionMode: "blocked"},
			},
		}},
	}

	data := buildPlanCommentData(schema, planResp, "staging", "", "testuser", "", "")

	require.Len(t, data.Changes, 1)
	assert.Equal(t, map[string]bool{widen: true, widenOrders: true}, data.Changes[0].CatalogOnly)
	var sized []string
	for _, s := range data.Changes[0].TableSizes {
		sized = append(sized, s.Table)
	}
	assert.Equal(t, []string{"orders", "lines"}, sized)
}
