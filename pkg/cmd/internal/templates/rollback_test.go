package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Preview and progress retain the same SQL while leaving the supplied plan intact.
func TestRollbackAndProgressPreservePlanSQL(t *testing.T) {
	for _, databaseType := range []string{"mysql", "postgres", "custom"} {
		t.Run(databaseType, func(t *testing.T) {
			raw := `ALTER TABLE "INT" ADD COLUMN "TEXT" text DEFAULT 'KEEP INT, DEFAULT NULL';`
			if databaseType == "mysql" {
				raw = "ALTER TABLE `INT` ADD COLUMN `TEXT` varchar(64) DEFAULT 'KEEP INT, DEFAULT NULL';"
			}
			table := &apitypes.TableChangeResponse{TableName: "INT", ChangeType: "alter", DDL: raw}
			plan := &apitypes.PlanResponse{Database: "shop", DatabaseType: databaseType, Environment: "staging", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{table}}}}
			preview := captureStdout(t, func() { WriteRollbackPlan(plan, "apply-example-85") })
			assert.Equal(t, raw, table.DDL)
			progress := FormatTableProgress(TableProgress{TableName: "INT", ChangeType: "alter", DDL: raw, Dialect: schema.DialectForDatabaseType(databaseType), Status: state.Apply.Running})
			if databaseType == "custom" {
				assert.Contains(t, ansi.Strip(preview), raw)
				assert.Contains(t, ansi.Strip(progress), raw)
			} else {
				// A known dialect lays the clause out beneath the table name,
				// each surface at its own indent.
				name, clause, found := strings.Cut(raw, " ADD COLUMN ")
				require.True(t, found)
				assert.Contains(t, ansi.Strip(preview), name+"\n        ADD COLUMN "+clause)
				assert.Contains(t, ansi.Strip(progress), name+"\n           ADD COLUMN "+clause)
			}
			assert.Equal(t, raw, table.DDL)
		})
	}
}

// A rollback whose only work in payments is the engine's finalize, and whose
// commerce keyspace reverts its VSchema, lists both under the changes the
// operator is asked to confirm, rather than an empty list.
func TestRollbackPlanListsFinalizeOnlyKeyspaces(t *testing.T) {
	plan := &apitypes.PlanResponse{Database: "shop", DatabaseType: "vitess", Environment: "staging", Changes: []*apitypes.SchemaChangeResponse{
		{Namespace: "commerce", Metadata: map[string]string{apitypes.VSchemaChangedMetadataKey: "true", apitypes.NeedsFinalizerMetadataKey: "true"}},
		{Namespace: "payments", Metadata: map[string]string{apitypes.NeedsFinalizerMetadataKey: "true"}},
	}}

	preview := ansi.Strip(captureStdout(t, func() { WriteRollbackPlan(plan, "apply-example-85") }))

	assert.Contains(t, preview, "The following changes will be applied to rollback:\n\n  commerce: VSchema update\n  payments: finalized by the engine once every shard's DDL has landed\n")
}

// A rollback that recreates a table in a keyspace the engine then finalizes
// lists the CREATE alone: the finalize is part of that work, as the PR comment
// shows it.
func TestRollbackPlanListsOnlyTheDDLOfAFinalizedKeyspace(t *testing.T) {
	plan := &apitypes.PlanResponse{Database: "shop", DatabaseType: "vitess", Environment: "staging", Changes: []*apitypes.SchemaChangeResponse{
		{
			Namespace:    "payments",
			TableChanges: []*apitypes.TableChangeResponse{{TableName: "refund_notes", Namespace: "payments", ChangeType: "create", DDL: "CREATE TABLE `refund_notes` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"}},
			Metadata: map[string]string{
				apitypes.VSchemaChangedMetadataKey:       "true",
				apitypes.VSchemaGeneratedOnlyMetadataKey: "true",
				apitypes.NeedsFinalizerMetadataKey:       "true",
			},
		},
	}}

	preview := ansi.Strip(captureStdout(t, func() { WriteRollbackPlan(plan, "apply-example-85") }))

	assert.Contains(t, preview, "  refund_notes (create):\n")
	assert.NotContains(t, preview, "finalized by the engine")
	assert.NotContains(t, preview, "VSchema update")
}

// A keyspace on its only shard carries its DDL on that shard. The rollback
// lists that DDL alone: the finalize is part of that work.
func TestRollbackPlanListsOnlyTheShardCarriedDDLOfAFinalizedKeyspace(t *testing.T) {
	plan := &apitypes.PlanResponse{Database: "shop", DatabaseType: "vitess", Environment: "staging",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "payments", Metadata: map[string]string{apitypes.NeedsFinalizerMetadataKey: "true"}}},
		Shards: []*apitypes.ShardPlanResponse{{Namespace: "payments", Shard: "-", Changes: []*apitypes.TableChangeResponse{
			{TableName: "refunds", ChangeType: "alter", DDL: "ALTER TABLE `refunds` ADD COLUMN `note` text"},
		}}},
	}

	preview := ansi.Strip(captureStdout(t, func() { WriteRollbackPlan(plan, "apply-example-85") }))

	assert.Contains(t, preview, "  refunds (alter):\n")
	assert.NotContains(t, preview, "finalized by the engine")
}

// A keyspace whose shards diverged lists what each shard will run: the drop
// only one shard needs is shown beside the ALTER its sibling runs, instead of
// the one entry per table the namespace-level changes keep. A statement
// uniform across shards appears once.
func TestRollbackPlanListsADivergentShardsStatement(t *testing.T) {
	safeAlter := "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`);"
	shardDrop := "ALTER TABLE `orders` DROP COLUMN `legacy`;"
	plan := &apitypes.PlanResponse{Database: "shop", DatabaseType: "vitess", Environment: "staging",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: safeAlter}}}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "shop", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: safeAlter}}},
			{Namespace: "shop", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "alter", DDL: safeAlter}, {TableName: "orders", ChangeType: "alter", DDL: shardDrop}}},
		}}

	preview := ansi.Strip(captureStdout(t, func() { WriteRollbackPlan(plan, "apply-example-85") }))

	assert.Contains(t, preview, "DROP COLUMN `legacy`")
	assert.Equal(t, 1, strings.Count(preview, "ADD INDEX `idx_status`"))
	assert.Equal(t, 2, strings.Count(preview, "  orders (alter):\n"))
}

// The CLI names the type changes of the apply being rolled back that the
// rollback leaves in place, as text rather than SQL, and prints nothing when
// there are none.
func TestWriteRollbackKeeps(t *testing.T) {
	plan := &apitypes.PlanResponse{
		DatabaseType: "postgres",
		RollbackKeeps: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mood", DDL: "ALTER TYPE app.mood ADD VALUE 'happy'", Label: "'happy'"},
			{Namespace: "app", Name: "status", DDL: "CREATE TYPE app.status AS ENUM ('new')"},
		},
	}
	output := ansi.Strip(captureStdout(t, func() { WriteRollbackKeeps(plan, "apply-xyz") }))
	assert.Equal(t, "\n⚠️  Rolling back apply-xyz does not undo:\n\n"+
		"  - the label 'happy' on app.mood: PostgreSQL can't remove an enum label\n"+
		"  - the type app.status: rollback reverses only table changes\n", output)

	assert.Empty(t, captureStdout(t, func() { WriteRollbackKeeps(&apitypes.PlanResponse{}, "apply-xyz") }))
}

// A rejected rollback's fix is a PR that undoes the apply, which cannot
// remove an enum label, so the CLI names the label beneath the refusal and
// leaves out a type the apply created.
func TestWriteRejectedRollbackLabels(t *testing.T) {
	plan := &apitypes.PlanResponse{
		RollbackKeeps: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mood", Label: "'happy'"},
			{Namespace: "app", Name: "status"},
		},
	}
	output := ansi.Strip(captureStdout(t, func() { WriteRejectedRollbackLabels(plan) }))
	assert.Equal(t, "⚠️  A PR that undoes this apply can't drop the label 'happy' from the existing type app.mood, since PostgreSQL can't remove an enum label.\n\n", output)

	plan.RollbackKeeps = append(plan.RollbackKeeps, &apitypes.RollbackKeptChange{Namespace: "app", Name: "mood", Label: "'sad'"})
	output = ansi.Strip(captureStdout(t, func() { WriteRejectedRollbackLabels(plan) }))
	assert.Equal(t, "⚠️  A PR that undoes this apply can't drop these labels from their existing types, since PostgreSQL can't remove an enum label:\n\n"+
		"  - the label 'happy' on app.mood\n"+
		"  - the label 'sad' on app.mood\n\n", output)

	assert.Empty(t, captureStdout(t, func() {
		WriteRejectedRollbackLabels(&apitypes.PlanResponse{RollbackKeeps: []*apitypes.RollbackKeptChange{{Namespace: "app", Name: "status"}}})
	}))
}

// The CLI names the tables a rollback restores from quarantine, with the
// size each had and how long its copy is kept, before the operator confirms.
// After the restore it names them again, and a rollback that only restored
// tables says it is complete. Each prints nothing when nothing is restored.
func TestWriteRollbackRestores(t *testing.T) {
	rows, bytes := int64(1200), int64(16384)
	expires := time.Date(2026, 12, 11, 14, 30, 22, 0, time.UTC)
	restores := []*apitypes.RollbackRestore{
		{Namespace: "shop", Table: "refunds", DropID: "drop_refunds", EstimatedRows: &rows, EstimatedBytes: &bytes, ExpiresAt: &expires},
		{Namespace: "shop", Table: "notes", DropID: "drop_notes"},
	}
	items := "  - shop.refunds (drop_refunds) · ~1.2k rows · ~16.4 KB · kept until 2026-12-11 14:30 UTC\n" +
		"  - shop.notes (drop_notes)\n"

	output := ansi.Strip(captureStdout(t, func() {
		WriteRollbackRestores(&apitypes.PlanResponse{RollbackRestores: restores}, "apply-xyz")
	}))
	assert.Equal(t, "\nRolling back apply-xyz restores these tables from quarantine with their rows, before it runs anything else:\n\n"+items, output)

	output = ansi.Strip(captureStdout(t, func() { WriteRollbackRestored(restores) }))
	assert.Equal(t, "\nRestored from quarantine with their rows:\n\n"+items, output)

	output = ansi.Strip(captureStdout(t, func() { WriteRollbackRestoredOnly(restores) }))
	assert.Equal(t, "\nRestored from quarantine with their rows:\n\n"+items+
		"\nRollback complete: restoring these tables was all it had to do.\n", output)

	output = ansi.Strip(captureStdout(t, func() {
		WriteStoredRollbackRestores(&apitypes.PlanResponse{RollbackRestores: restores})
	}))
	assert.Equal(t, "\nThis rollback plan restores these tables from quarantine with their rows, before it runs anything else:\n\n"+items, output)

	assert.Empty(t, captureStdout(t, func() { WriteRollbackRestores(&apitypes.PlanResponse{}, "apply-xyz") }))
	assert.Empty(t, captureStdout(t, func() { WriteStoredRollbackRestores(&apitypes.PlanResponse{}) }))
	assert.Empty(t, captureStdout(t, func() { WriteRollbackRestored(nil) }))
}

// The CLI names each dropped table a rollback creates again without its rows,
// with the reason its copy cannot be restored, and prints nothing when every
// dropped table comes back with its rows.
func TestWriteRollbackEmptyTables(t *testing.T) {
	empty := []*apitypes.RollbackEmptyTable{
		{Namespace: "shop", Table: "audit_log", Reason: apitypes.RollbackEmptyCopyDropped},
		{Namespace: "shop", Table: "notes", Reason: apitypes.RollbackEmptyNoCopy},
	}

	output := ansi.Strip(captureStdout(t, func() {
		WriteRollbackEmptyTables(&apitypes.PlanResponse{RollbackEmptyTables: empty})
	}))
	assert.Equal(t, "\n⚠️  These dropped tables come back empty, without their rows:\n\n"+
		"  - shop.audit_log: its copy in quarantine was dropped\n"+
		"  - shop.notes: the apply dropped it without keeping a copy\n", output)

	assert.Empty(t, captureStdout(t, func() { WriteRollbackEmptyTables(&apitypes.PlanResponse{}) }))
}

func TestRestoresOnly(t *testing.T) {
	restores := []*apitypes.RollbackRestore{{Namespace: "shop", Table: "refunds", DropID: "drop_refunds"}}
	alter := []*apitypes.SchemaChangeResponse{{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{{TableName: "users", ChangeType: "alter"}}}}

	assert.True(t, RestoresOnly(&apitypes.PlanResponse{RollbackRestores: restores}))
	assert.False(t, RestoresOnly(&apitypes.PlanResponse{RollbackRestores: restores, Changes: alter}), "a plan that also reverts DDL has more work")
	assert.False(t, RestoresOnly(&apitypes.PlanResponse{}), "a plan with no restores")
}
