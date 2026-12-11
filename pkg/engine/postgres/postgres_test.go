package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/block/pg-sprite/pkg/executor"
	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/router"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/block/pg-sprite/pkg/suggest"
	"github.com/block/pg-sprite/pkg/verdict"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/engine/enginetest"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
)

// mustIgnoredTables indexes ignore_tables entries the test knows are valid.
func mustIgnoredTables(t *testing.T, entries []string) engine.IgnoredTables {
	t.Helper()
	ignored, err := engine.NewIgnoredTables(entries)
	require.NoError(t, err)
	return ignored
}

func TestBaselinePolicyTableMembership(t *testing.T) {
	declared := map[string]bool{"users": true, "audit_log_archive_2019": true}
	ignored := mustIgnoredTables(t, []string{"flyway_schema_history", "audit_log_archive_2018"})
	tests := []struct {
		table              string
		wantRollbackReason string
	}{
		{table: "users"},
		{table: "legacy_users"},
		{table: "flyway_schema_history", wantRollbackReason: engine.ExemptReasonIgnoreTables},
		{table: "Flyway_schema_history"},
		{table: "audit_log_archive_2019"},
		{table: "audit_log_archive_2020", wantRollbackReason: engine.ExemptReasonArchiveNaming},
		{table: "audit_log_archive_2018", wantRollbackReason: engine.ExemptReasonIgnoreTables},
	}
	for _, tt := range tests {
		t.Run(tt.table, func(t *testing.T) {
			assert.Equal(t, tt.wantRollbackReason, rollbackBaseline(declared, nil, ignored, nil).exclusionReason(tt.table))
			assert.Empty(t, pulledBaseline.exclusionReason(tt.table), "pull exports every enumerated table")
		})
	}
	assert.Equal(t, engine.ExemptReasonIgnoreTables, rollbackBaseline(declared, nil, mustIgnoredTables(t, []string{"audit_log_archive_2019"}), nil).exclusionReason("audit_log_archive_2019"),
		"the exact ignore policy withholds a named table before introspection. The plan separately refuses declared contradictions")
}

func TestExecutionVerdict(t *testing.T) {
	tests := []struct {
		name             string
		version          int
		statement        pgplan.Statement
		wantMode         string
		wantReason       string
		wantUnrecognized *unrecognizedPlannerVocabulary
	}{
		{
			name:             "unrecognized plan contract",
			version:          pgplan.FormatVersion + 1,
			statement:        pgplan.Statement{Disposition: router.DispositionExecute},
			wantMode:         engine.ExecutionModeBlocked,
			wantReason:       `statement for table "users" has an unrecognized plan contract` + refusalFixUpgrade,
			wantUnrecognized: &unrecognizedPlannerVocabulary{kind: "plan_contract", value: strconv.Itoa(pgplan.FormatVersion + 1)},
		},
		{
			name: "native safe",
			statement: pgplan.Statement{Route: planner.RouteNative, Backend: router.BackendNative,
				Disposition: router.DispositionExecute, ExecSQL: []string{"ALTER TABLE public.users ADD COLUMN email text"}},
		},
		{
			name: "copy and swap the engine does not carry",
			statement: pgplan.Statement{Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap,
				Disposition: router.DispositionUnavailable},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users": the change needs a full copy of the table, which SchemaBot's PostgreSQL support does not run yet. Reach the same schema without rewriting the table, such as a new column filled in batches, or make this change outside SchemaBot`,
		},
		{
			name: "copy and swap the engine carries",
			statement: pgplan.Statement{Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap,
				Disposition: router.DispositionExecute},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users": the change needs a full copy of the table, which SchemaBot's PostgreSQL support does not run yet. Reach the same schema without rewriting the table, such as a new column filled in batches, or make this change outside SchemaBot`,
		},
		{
			name: "copy and swap for a type change that narrows a column",
			statement: pgplan.Statement{SQL: "ALTER TABLE public.users ALTER COLUMN status TYPE varchar(4)",
				Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable,
				Decisions: []planner.Decision{{Route: planner.RouteCopyAndSwap, Reason: planner.ReasonTypeRewrite, LiveType: "text"}}},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: "statement for table \"users\" changes column \"status\" to varchar(4), which fails on any existing value varchar(4) cannot hold. List them with `SELECT * FROM public.users WHERE length(rtrim(status::text, ' ')) > 4 LIMIT 20`. Change those values so they fit, then reach the same schema without rewriting the table, such as a new column filled in batches. You can also make this change outside SchemaBot, since SchemaBot's PostgreSQL support does not run a full copy of the table yet",
		},
		{
			name: "copy and swap for a type change whose refusal outgrows an apply error",
			statement: pgplan.Statement{SQL: "ALTER TABLE public.users ALTER COLUMN customer_delivery_status TYPE varchar(4)",
				Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable,
				Decisions: []planner.Decision{{Route: planner.RouteCopyAndSwap, Reason: planner.ReasonTypeRewrite, LiveType: "text"}}},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: "statement for table \"users\" changes column \"customer_delivery_status\" to varchar(4), which fails on any existing value varchar(4) cannot hold. List them with `SELECT * FROM public.users WHERE length(rtrim(customer_delivery_status::text, ' ')) > 4 LIMIT 20`. Change those values so they fit, then reach the same schema without rewriting the table, such as a new column filled in batches. You can also make this change outside SchemaBot, since SchemaBot's PostgreSQL support does not run a full copy of the table yet",
		},
		{
			name: "copy and swap for a type change whose finder cannot reach the PR comment intact",
			statement: pgplan.Statement{SQL: "ALTER TABLE public.users ALTER COLUMN \"st`atus\" TYPE varchar(4)",
				Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable,
				Decisions: []planner.Decision{{Route: planner.RouteCopyAndSwap, Reason: planner.ReasonTypeRewrite, LiveType: "text"}}},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: "statement for table \"users\" changes column \"st`atus\" to varchar(4), which fails on any existing value varchar(4) cannot hold. Find them by checking \"st`atus\" for values outside the limits of varchar(4). Change those values so they fit, then reach the same schema without rewriting the table, such as a new column filled in batches. You can also make this change outside SchemaBot, since SchemaBot's PostgreSQL support does not run a full copy of the table yet",
		},
		{
			name: "copy and swap for a type change every live value fits",
			statement: pgplan.Statement{SQL: "ALTER TABLE public.users ALTER COLUMN id TYPE text",
				Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable,
				Decisions: []planner.Decision{{Route: planner.RouteCopyAndSwap, Reason: planner.ReasonTypeRewrite, LiveType: "bigint"}}},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users": the change needs a full copy of the table, which SchemaBot's PostgreSQL support does not run yet. Reach the same schema without rewriting the table, such as a new column filled in batches, or make this change outside SchemaBot`,
		},
		{
			name: "copy and swap for a stored generated column",
			statement: pgplan.Statement{Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap,
				Disposition: router.DispositionUnavailable, Decisions: []planner.Decision{{Route: planner.RouteCopyAndSwap, Reason: planner.ReasonGeneratedStored}}},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users" adds a stored generated column, which computes every row while a lock blocks reads and writes, and SchemaBot's PostgreSQL support does not run that yet. Add the column outside SchemaBot through a separately reviewed process, then plan again`,
		},
		{
			name: "unavailable without copy-and-swap backend",
			statement: pgplan.Statement{Route: planner.RouteNative, Backend: router.BackendNative,
				Disposition: router.DispositionUnavailable},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users" requires an execution path SchemaBot's PostgreSQL support does not provide yet` + refusalFixNoPath,
		},
		{
			name:       "rewrite required",
			statement:  pgplan.Statement{Disposition: router.DispositionRewriteRequired},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users" must be rewritten into a form the engine can execute natively, then re-planned`,
		},
		{
			name:       "refuse",
			statement:  pgplan.Statement{Route: planner.RouteRefuse, Disposition: router.DispositionRefuse},
			wantMode:   engine.ExecutionModeBlocked,
			wantReason: `statement for table "users" is refused: it cannot be executed safely as written. Ask whoever runs SchemaBot to check its server log for why`,
		},
		{
			name:             "unrecognized disposition",
			statement:        pgplan.Statement{Disposition: router.Disposition("future")},
			wantMode:         engine.ExecutionModeBlocked,
			wantReason:       `statement for table "users" has an unrecognized planner verdict` + refusalFixUpgrade,
			wantUnrecognized: &unrecognizedPlannerVocabulary{kind: "disposition", value: "future"},
		},
		{
			name: "execute without authoritative steps",
			statement: pgplan.Statement{Route: planner.RouteNative, Backend: router.BackendNative,
				Disposition: router.DispositionExecute},
			wantMode:         engine.ExecutionModeBlocked,
			wantReason:       `statement for table "users" has an unrecognized planner verdict` + refusalFixUpgrade,
			wantUnrecognized: &unrecognizedPlannerVocabulary{kind: "execute_shape", value: "route=native backend=native steps=0"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			version := tt.version
			if version == 0 {
				version = pgplan.FormatVersion
			}
			assert.Equal(t, stepVerdict{
				mode:         tt.wantMode,
				reason:       tt.wantReason,
				unrecognized: tt.wantUnrecognized,
			}, executionVerdict(version, "", tt.statement, "public", "users", nil))
		})
	}
}

// createShapeRefusalSentences is the operator-facing sentence for every create
// shape cause the planner can report, keyed by the cause so each one is pinned
// to its own text: an author told to remove a clause is told about the clause
// their statement actually has, never a neighbouring cause's remedy. The test
// below derives completeness from the planner's closed set rather than from
// this table, so a cause added upstream fails with the cause's name.
var createShapeRefusalSentences = map[executor.CreateShapeCause]string{
	executor.CreateShapePartitionOf:         `statement for table "users" declares PARTITION OF against a live parent, which SchemaBot's PostgreSQL create path does not support. Create the partition outside SchemaBot or re-model the table`,
	executor.CreateShapeInherits:            `statement for table "users" declares INHERITS against a live parent, which SchemaBot's PostgreSQL create path does not support. Create the inheritance relationship outside SchemaBot or model a standalone table`,
	executor.CreateShapeLike:                `statement for table "users" declares LIKE against a live source table, which SchemaBot's PostgreSQL create path does not support. Declare the new table's columns and constraints explicitly`,
	executor.CreateShapeOfType:              `statement for table "users" declares OF against a live composite type, which SchemaBot's PostgreSQL create path does not support. Declare the new table's columns explicitly`,
	executor.CreateShapeIfNotExists:         `statement for table "users" declares IF NOT EXISTS, which cannot verify that an existing relation has the requested shape. Remove the clause and make sure the relation name is available`,
	executor.CreateShapeConcurrently:        `statement for table "users" declares CONCURRENTLY for an index on a new table, which SchemaBot's PostgreSQL create path does not support. Remove CONCURRENTLY so the index can be built before the table receives traffic`,
	executor.CreateShapeDuplicateName:       `statement for table "users" declares the same relation name more than once. Give every table, index, constraint, and sequence a unique name`,
	executor.CreateShapeMultipleOperations:  `statement for table "users" contains multiple create operations in one statement. Split them into separate CREATE TABLE or CREATE INDEX statements`,
	executor.CreateShapeUnsupportedKind:     `statement for table "users" uses a statement kind SchemaBot's PostgreSQL create path does not support. Use CREATE TABLE or CREATE INDEX, or create the object outside SchemaBot`,
	executor.CreateShapePublishedWithoutKey: `statement for table "users" declares no primary key, and a publication on the target would publish its updates or deletes, so each published UPDATE or DELETE on it would fail. Add a primary key to its CREATE TABLE`,
}

// A keyless new table's refusal names the publications that would publish
// it, so the reader knows which one to look at.
func TestPublishedWithoutKeyNamesThePublications(t *testing.T) {
	for _, tc := range []struct {
		publications []string
		subject      string
	}{
		{[]string{"cdc"}, `publication "cdc" would publish`},
		{[]string{"audit", "cdc"}, `publications "audit", "cdc" would publish`},
	} {
		want := `statement for table "users" declares no primary key, and ` + tc.subject + ` its updates or deletes, so each published UPDATE or DELETE on it would fail. Add a primary key to its CREATE TABLE`
		assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: want},
			executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
				Disposition:  router.DispositionRefuse,
				Cause:        executor.CreateShapePublishedWithoutKey,
				Publications: tc.publications,
			}, "public", "users", nil))
	}
}

// Every create shape cause the planner can report renders as the sentence
// written for that cause, through the same verdict path the plan uses, and
// without the placeholder record an unmapped cause would carry.
func TestCreateShapeRefusalReasonCoversEveryCause(t *testing.T) {
	causes := executor.CreateShapeCauses()
	assert.Len(t, createShapeRefusalSentences, len(causes), "golden table carries a cause the planner no longer reports")
	for _, cause := range causes {
		t.Run(string(cause), func(t *testing.T) {
			want, ok := createShapeRefusalSentences[cause]
			require.True(t, ok, "no expected sentence for cause %q", cause)

			got, ok := createShapeRefusalReason(cause, "users", nil)
			assert.True(t, ok)
			assert.Equal(t, want, got)

			assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: want},
				executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
					Disposition: router.DispositionRefuse,
					Cause:       cause,
				}, "public", "users", nil))
		})
	}
}

// A cause this build has no sentence for renders the generic refusal and
// reports the cause for the server log, since the planner's vocabulary grew.
func TestExecutionVerdictUnknownCreateShapeCause(t *testing.T) {
	assert.Equal(t, stepVerdict{
		mode:         engine.ExecutionModeBlocked,
		reason:       `statement for table "users" is refused: it cannot be executed safely as written. Ask whoever runs SchemaBot to check its server log for why`,
		unrecognized: &unrecognizedPlannerVocabulary{kind: "create_shape_cause", value: "unknown"},
	}, executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
		Disposition: router.DispositionRefuse,
		Cause:       executor.CreateShapeCause("unknown"),
	}, "public", "users", nil))
}

// A refusal with no cause comes from outside the create path; the generic
// sentence is the right one and nothing about the vocabulary has moved.
func TestExecutionVerdictEmptyCreateShapeCause(t *testing.T) {
	assert.Equal(t, stepVerdict{
		mode:   engine.ExecutionModeBlocked,
		reason: `statement for table "users" is refused: it cannot be executed safely as written. Ask whoever runs SchemaBot to check its server log for why`,
	}, executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
		Disposition: router.DispositionRefuse,
	}, "public", "users", nil))
}

// TestExecutionVerdictRunsPartitionedIndexBuild pins that the planner's
// partitioned index build is an executable step: SchemaBot runs it through
// pg-sprite's partition-by-partition build rather than as the statement.
func TestExecutionVerdictRunsPartitionedIndexBuild(t *testing.T) {
	assert.Equal(t, stepVerdict{}, executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
		Disposition: router.DispositionExecute,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Execution:   planner.ExecutionPartitionedIndexBuild,
		ExecSQL:     []string{"CREATE INDEX events_created_at_idx ON public.events (created_at)"},
	}, "public", "events", nil))
}

// TestExecutionVerdictBlocksPartitionedIndexShapeTheBuildRefuses pins that a
// partitioned index build the executor would refuse at admission is blocked
// on the plan, in the same words the apply would fail with, so the refusal
// gates the apply instead of surfacing after it starts.
func TestExecutionVerdictBlocksPartitionedIndexShapeTheBuildRefuses(t *testing.T) {
	statement := pgplan.Statement{
		Disposition: router.DispositionExecute,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Execution:   planner.ExecutionPartitionedIndexBuild,
		ExecSQL:     []string{"CREATE INDEX events_created_at_idx ON public.events (created_at) TABLESPACE fast"},
	}
	assert.Equal(t, stepVerdict{
		mode:   engine.ExecutionModeBlocked,
		reason: `statement for table "events": the index on "events" names a TABLESPACE, which the partitions' indexes would not use. Remove the TABLESPACE clause from the schema file, then re-plan against the current schema`,
	}, executionVerdict(pgplan.FormatVersion, "", statement, "public", "events", nil))

	statement.ExecSQL = []string{"CREATE INDEX a_idx ON public.events (a)", "CREATE INDEX b_idx ON public.events (b)"}
	assert.Equal(t, stepVerdict{
		mode:         engine.ExecutionModeBlocked,
		reason:       `statement for table "events" has an unrecognized planner verdict` + refusalFixUpgrade,
		unrecognized: &unrecognizedPlannerVocabulary{kind: "partitioned_index_build_steps", value: "2"},
	}, executionVerdict(pgplan.FormatVersion, "", statement, "public", "events", nil))
}

// The drop of a changed partitioned index's old definition, which the plan
// writes after building the replacement, runs. A partitioned index the file
// removes outright stays refused, since nothing replaces what it enforced.
func TestExecutionVerdictRunsOnlyAReplacedPartitionedIndexDrop(t *testing.T) {
	drop := pgplan.Statement{
		SQL:         "DROP INDEX public.events_id_day_uq",
		ExecSQL:     []string{"DROP INDEX public.events_id_day_uq"},
		Disposition: router.DispositionRefuse,
		Execution:   planner.ExecutionBlockingIndexDrop,
		Drops:       &schemadiff.DroppedObject{Kind: schemadiff.DroppedIndex, Name: "events_id_day_uq", Definition: "CREATE UNIQUE INDEX events_id_day_uq ON ONLY public.events USING btree (id, day)"},
	}
	assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: blockingIndexDropReason("events")},
		executionVerdict(pgplan.FormatVersion, "", drop, "public", "events", nil))

	drop.Replacement = &schemadiff.IndexReplacement{Index: "events_id_day_uq_new", Def: "CREATE UNIQUE INDEX events_id_day_uq_new ON ONLY public.events USING btree (id, day) INCLUDE (kind)"}
	assert.Equal(t, stepVerdict{}, executionVerdict(pgplan.FormatVersion, "", drop, "public", "events", nil))
}

// Every execution contract the planner can attach either runs or is blocked
// with a sentence written for it; only a contract outside the planner's
// closed set is reported as vocabulary that moved.
func TestExecutionContractVerdictCoversEveryExecution(t *testing.T) {
	blocked := map[planner.Execution]string{
		planner.ExecutionBlockingIndexDrop:              blockingIndexDropReason("users"),
		planner.ExecutionPartitionedKeyBuild:            partitionedKeyBuildReason("users"),
		planner.ExecutionPartitionedForeignKeyBuild:     partitionedForeignKeyBuildReason("users"),
		planner.ExecutionOnlineAttach:                   onlineAttachReason("users"),
		planner.ExecutionOnlineCreatePartition:          onlineCreatePartitionReason("users"),
		planner.ExecutionUnfinishedPartitionedIndexDrop: unfinishedPartitionedIndexDropReason("users"),
	}
	for _, execution := range planner.Executions() {
		t.Run(string(execution), func(t *testing.T) {
			verdict, runs := executionContractVerdict(execution, "users")
			reason, isBlocked := blocked[execution]
			if !isBlocked {
				assert.True(t, runs, "a contract the planner names must run or have its own sentence")
				assert.Equal(t, stepVerdict{}, verdict)
				return
			}
			assert.False(t, runs)
			assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: reason}, verdict)
			assert.Nil(t, verdict.unrecognized, "a contract the planner names is not vocabulary that moved")
		})
	}

	verdict, runs := executionContractVerdict(planner.Execution("unknown"), "users")
	assert.False(t, runs)
	assert.Equal(t, stepVerdict{
		mode:         engine.ExecutionModeBlocked,
		reason:       `statement for table "users" has an unrecognized planner verdict` + refusalFixUpgrade,
		unrecognized: &unrecognizedPlannerVocabulary{kind: "execution", value: "unknown"},
	}, verdict)
}

// rewriteRequiredSentences is the operator-facing sentence for every guidance
// code the planner can attach to a statement it will not run as written,
// keyed by the code so each one is pinned to its own remedy. The test below
// derives completeness from the planner's closed set rather than from this
// table, so a code added upstream fails with the code's name.
var rewriteRequiredSentences = map[suggest.Guidance]string{
	suggest.GuidanceSplitStatement:              `statement for table "users" combines several changes that each need their own safer form. Make one of the changes in the schema file and apply it, then make the next`,
	suggest.GuidanceAddColumnThenConstraint:     `statement for table "users" adds a column together with a constraint, which builds or checks the constraint while the table is locked. Add the column without the constraint and apply it. Then add the constraint with a name as its own change`,
	suggest.GuidancePrevalidatedCheck:           "statement for table \"users\" attaches a partition, which scans it while the parent table is locked. Outside SchemaBot, add a `CHECK` constraint to the partition that matches its bound as `NOT VALID` and commit it. Then validate it in its own transaction and plan again. Drop that `CHECK` once the partition is attached",
	suggest.GuidanceNotNullScaffold:             "statement for table \"users\" sets `NOT NULL`, which scans the table while it is locked. Outside SchemaBot, add a `CHECK (column IS NOT NULL)` constraint as `NOT VALID` and commit it. Then validate it in its own transaction and plan again",
	suggest.GuidanceNameConstraintThenValidate:  "statement for table \"users\" adds a constraint, which checks every row while the table is locked. Outside SchemaBot, add the constraint with a name as `NOT VALID` and commit it. Then validate it in its own transaction and plan again",
	suggest.GuidanceUniqueIndexThenConstraint:   `statement for table "users" adds a primary key or unique constraint, which builds its index while the table is locked. Outside SchemaBot, build a unique index on the same columns with CREATE UNIQUE INDEX CONCURRENTLY, keeping the statement's INCLUDE, NULLS NOT DISTINCT, WITH (...) and TABLESPACE. Attach it with ADD CONSTRAINT ... USING INDEX, keeping any DEFERRABLE and INITIALLY DEFERRED, then plan again`,
	suggest.GuidanceExpandContractColumn:        `statement for table "users" renames a column, which breaks running application code that still uses the old name. Add the new column, have the application write to both and backfill it, and switch reads to the new column. Then drop the old column as its own change`,
	suggest.GuidanceCoordinatedTableRename:      `statement for table "users" renames a table, which breaks running application code that still uses the old name. Run the rename outside SchemaBot together with the application deploy that uses the new name, or keep the old name readable through a view until every instance has moved. Then plan again`,
	suggest.GuidanceCoordinatedConstraintRename: `statement for table "users" renames an index that backs a constraint, which also renames the constraint and breaks application code that still names the old one. Run the rename outside SchemaBot together with the application deploy that stops using the old constraint name, then plan again`,
	suggest.GuidanceAlterColumnTypeInPlace:      `statement for table "users" drops a column and adds it back, which discards every value the column holds. Change the column's type in place with ALTER COLUMN ... TYPE ... USING ..., which converts its values`,
	suggest.GuidanceAddIntegerPrimaryKey:        `statement for table "users" has to rebuild the table, which needs an integer primary key the table does not have. SchemaBot's PostgreSQL support does not run table rebuilds yet, so make the change outside SchemaBot`,
}

// Every guidance code the planner can attach to a statement it will not run
// as written renders as the remedy written for that code, through the same
// verdict path the plan uses, and without the placeholder record an unmapped
// code would carry.
func TestRewriteRequiredReasonCoversEveryGuidance(t *testing.T) {
	guidances := suggest.Guidances()
	assert.Len(t, rewriteRequiredSentences, len(guidances), "golden table carries a guidance code the planner no longer reports")
	for _, guidance := range guidances {
		t.Run(string(guidance), func(t *testing.T) {
			want, ok := rewriteRequiredSentences[guidance]
			require.True(t, ok, "no expected sentence for guidance %q", guidance)

			got, ok := rewriteRequiredReason(guidance, "users")
			assert.True(t, ok)
			assert.Equal(t, want, got)

			assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: want},
				executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
					Disposition: router.DispositionRewriteRequired,
					Guidance:    guidance,
				}, "public", "users", nil))
		})
	}
}

// A guidance code this build has no remedy for renders the generic
// rewrite-required sentence and reports the code for the server log, since
// the planner's vocabulary grew.
func TestExecutionVerdictUnknownGuidance(t *testing.T) {
	assert.Equal(t, stepVerdict{
		mode:         engine.ExecutionModeBlocked,
		reason:       `statement for table "users" must be rewritten into a form the engine can execute natively, then re-planned`,
		unrecognized: &unrecognizedPlannerVocabulary{kind: "guidance", value: "unknown"},
	}, executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
		Disposition: router.DispositionRewriteRequired,
		Guidance:    suggest.Guidance("unknown"),
	}, "public", "users", nil))
}

// A refused foreign-key drop carries the planner's cause, and each cause gets
// its own way forward: a key a schema file cannot declare is removed outside
// SchemaBot, and a key changed under the same name is declared under a new
// one. A cause this build does not know renders a sentence true for both and
// is reported for the server log. A refusal without the planner's record of
// the key still names what it drops.
func TestExecutionVerdictForeignKeyDropRefusal(t *testing.T) {
	recorded := &schemadiff.DroppedObject{Kind: schemadiff.DroppedConstraint, Name: "users_region_id_fkey", Definition: "FOREIGN KEY (region_id) REFERENCES geo.regions(id)"}
	for _, tt := range []struct {
		name    string
		cause   verdict.Cause
		drops   *schemadiff.DroppedObject
		want    string
		unknown *unrecognizedPlannerVocabulary
	}{
		{name: "undeclarable key", cause: verdict.CauseUndeclarableForeignKey, drops: recorded,
			want: `statement for table "users" drops foreign key "users_region_id_fkey", which a schema file cannot declare because it references another namespace or references its own table through a standalone unique index, so SchemaBot does not drop it. The plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process`},
		{name: "changed key", cause: verdict.CauseChangedForeignKey, drops: recorded,
			want: `statement for table "users" drops foreign key "users_region_id_fkey" before the plan adds its changed definition under the same name, so writes in between would be checked against no foreign key. SchemaBot does not apply it. Declare the changed key under a new name and plan again. The new key is then added and validated before the old one is dropped`},
		{name: "unknown cause", cause: verdict.Cause("a-later-cause"), drops: recorded,
			want:    `statement for table "users" drops foreign key "users_region_id_fkey", which SchemaBot does not apply. If the file changes the key, declare the changed key under a new name and plan again. Otherwise the plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process`,
			unknown: &unrecognizedPlannerVocabulary{kind: "refusal_cause", value: "a-later-cause"}},
		{name: "unrecorded key", cause: verdict.CauseChangedForeignKey,
			want: `statement for table "users" drops a foreign key before the plan adds its changed definition under the same name, so writes in between would be checked against no foreign key. SchemaBot does not apply it. Declare the changed key under a new name and plan again. The new key is then added and validated before the old one is dropped`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, stepVerdict{mode: engine.ExecutionModeBlocked, reason: tt.want, unrecognized: tt.unknown},
				executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{
					Kind:         schemadiff.ChangeDropForeignKey,
					Disposition:  router.DispositionRefuse,
					Reason:       verdict.ReasonDeclarativeForeignKey,
					RefusalCause: tt.cause,
					Drops:        tt.drops,
				}, "public", "users", nil))
		})
	}
}

// A changed stored generated expression is refused with its own remedy:
// declaring the live expression plans no change, and changing it is a
// rewrite the operator runs outside SchemaBot. SET EXPRESSION exists from
// PostgreSQL 17; on an older server the planner shows the drop and re-add
// instead, and the remedy says what that statement drops and that the next
// plan adds back what the file declares.
func TestExecutionVerdictGeneratedExpressionChange(t *testing.T) {
	const prefix = `statement for table "events" changes a stored generated column's expression, which rewrites every row under a lock that blocks reads and writes, so SchemaBot does not apply it. To keep the live expression, declare it in the schema file and plan again. To change it, declare the live expression so the rest of the plan applies first, then `
	const setExpression = "run this statement (PostgreSQL 17 or later) outside SchemaBot through a separately reviewed process and put the new expression back in the file"
	const dropAndAdd = `ALTER TABLE public.events DROP COLUMN search, ADD COLUMN search tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, body)) STORED`
	for _, tt := range []struct {
		name          string
		serverVersion string
		dropAndAdd    string
		change        string
	}{
		{name: "unread version", serverVersion: "", change: setExpression},
		{name: "PostgreSQL 17", serverVersion: "17.6 (Debian 17.6-1.pgdg13+1)", change: setExpression},
		{name: "PostgreSQL 16", serverVersion: "16.14 (Debian 16.14-1.pgdg13+1)", dropAndAdd: dropAndAdd, change: "run this statement outside SchemaBot through a separately reviewed process and put the new expression back in the file. PostgreSQL 16 has no SET EXPRESSION, so the statement drops the column and adds it back at the end of the table. That drops the column's indexes and constraints too, and it fails while a view, policy, trigger, rule or another table's foreign key depends on the column. The next plan adds back the indexes and constraints the file declares"},
		{name: "drop and re-add on an unread version", serverVersion: "not a version", dropAndAdd: dropAndAdd, change: "run this statement outside SchemaBot through a separately reviewed process and put the new expression back in the file. This server has no SET EXPRESSION, so the statement drops the column and adds it back at the end of the table. That drops the column's indexes and constraints too, and it fails while a view, policy, trigger, rule or another table's foreign key depends on the column. The next plan adds back the indexes and constraints the file declares"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, stepVerdict{
				mode:   engine.ExecutionModeBlocked,
				reason: prefix + tt.change,
			}, executionVerdict(pgplan.FormatVersion, tt.serverVersion, pgplan.Statement{
				Kind:        schemadiff.ChangeSetGeneratedExpression,
				Disposition: router.DispositionRefuse,
				Reason:      verdict.ReasonUnsupportedStatement,
				DropAndAdd:  tt.dropAndAdd,
			}, "public", "events", nil))
		})
	}
}

// A step that shows a drop and re-add is blocked even when the planner routes
// it to run natively: the statement drops the column and its data, so it is
// only ever shown for the operator to run by hand.
func TestExecutionVerdictBlocksADropAndAddWhateverItsDisposition(t *testing.T) {
	const dropAndAdd = `ALTER TABLE public.events DROP COLUMN search, ADD COLUMN search tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, body)) STORED`
	got := executionVerdict(pgplan.FormatVersion, "16.14", pgplan.Statement{
		Kind:        schemadiff.ChangeSetGeneratedExpression,
		Disposition: router.DispositionExecute,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		ExecSQL:     []string{dropAndAdd},
		DropAndAdd:  dropAndAdd,
	}, "public", "events", nil)
	assert.Equal(t, engine.ExecutionModeBlocked, got.mode)
	assert.Contains(t, got.reason, "PostgreSQL 16 has no SET EXPRESSION, so the statement drops the column and adds it back at the end of the table")
}

// A foreign key that references a table the target does not have fails the
// plan with the fix appended: declare the referenced table. The remedy matches through wrapping, and any other failure gets
// none, a referenced table the planning role cannot read or reference
// included, since that refusal leads with its grant.
func TestReferencedTableRemedy(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want string
	}{
		{"not found", fmt.Errorf("plan: %w: public.customers", schemadiff.ErrReferencedTableNotFound),
			". A foreign key can reference a table on the target or a new table another file in this namespace declares, so add a schema file for the referenced table"},
		{"not readable", fmt.Errorf("plan: %w: public.customers", schemadiff.ErrReferencedTableNotReadable), ""},
		{"not referenceable", fmt.Errorf("plan: %w: public.customers", schemadiff.ErrReferencedTableNotReferenceable), ""},
		{"other failure", errors.New("connection reset"), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, referencedTableRemedy(tt.err))
		})
	}
}

func TestTableChangesMapsDestructiveSafety(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{
		{
			SQL:         "ALTER TABLE public.users DROP COLUMN legacy",
			Route:       planner.RouteNative,
			Backend:     router.BackendNative,
			Disposition: router.DispositionExecute,
			ExecSQL:     []string{"ALTER TABLE public.users DROP COLUMN legacy"},
			Destructive: true,
		},
		{
			SQL:         "ALTER TABLE public.users ADD COLUMN email text",
			Route:       planner.RouteNative,
			Backend:     router.BackendNative,
			Disposition: router.DispositionExecute,
			ExecSQL:     []string{"ALTER TABLE public.users ADD COLUMN email text"},
		},
	}

	changes, _, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 2)
	assert.True(t, changes[0].IsUnsafe)
	assert.NotEmpty(t, changes[0].UnsafeReason)
	assert.False(t, changes[1].IsUnsafe)
	assert.Empty(t, changes[1].UnsafeReason)
}

func TestTableChangesRendersOrderedExecutionSteps(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{{
		SQL:         "ALTER TABLE public.users ADD COLUMN email text",
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Disposition: router.DispositionExecute,
		ExecSQL: []string{
			"ALTER TABLE public.users ADD COLUMN email text",
			"CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)",
		},
	}}

	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 2)
	assert.Equal(t, "ALTER TABLE public.users ADD COLUMN email text", changes[0].DDL)
	assert.Equal(t, ddl.StatementAlterTable, changes[0].Operation)
	assert.Equal(t, "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", changes[1].DDL)
	assert.Equal(t, ddl.StatementCreateIndex, changes[1].Operation)
	assert.Empty(t, changes[0].ExecutionMode)
	assert.Empty(t, changes[1].ExecutionMode)
	require.Len(t, tiers, 2)
	assert.Equal(t, preflight.TierAlterInPlace, tiers[0],
		"an in-place ALTER needs only owner membership, never the index tier's schema CREATE")
	assert.Equal(t, preflight.TierIndexBuild, tiers[1])
}

func TestTableChangesCollapsesGreenfieldCreateSet(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := false
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "widgets"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{
		{SQL: "CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text)"}},
		{SQL: "CREATE UNIQUE INDEX widgets_name_key ON public.widgets (name)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE UNIQUE INDEX CONCURRENTLY widgets_name_key ON public.widgets (name)"}},
		{SQL: "CREATE INDEX widgets_id_idx ON public.widgets (id)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE INDEX CONCURRENTLY widgets_id_idx ON public.widgets (id)"}},
	}

	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	assert.Equal(t, "CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text);\nCREATE UNIQUE INDEX widgets_name_key ON public.widgets (name);\nCREATE INDEX widgets_id_idx ON public.widgets (id)", changes[0].DDL)
	assert.Equal(t, "widgets", changes[0].Table)
	assert.Equal(t, ddl.StatementCreateTable, changes[0].Operation)
	assert.False(t, changes[0].IsUnsafe)
	assert.Empty(t, changes[0].ExecutionMode)
	require.Equal(t, []preflight.Tier{preflight.TierCreateTable}, tiers)
}

func TestTableChangesKeepsGreenfieldVerdictsPerStatement(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := false
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "widgets"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{
		{SQL: "CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text)"}},
		{SQL: "CREATE INDEX widgets_name_idx ON public.widgets (name)", Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable},
		{SQL: "CREATE INDEX widgets_id_idx ON public.widgets (id)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE INDEX CONCURRENTLY widgets_id_idx ON public.widgets (id)"}},
	}

	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 3)
	blockAbsentTableDependents(changes, tiers, report.Table)
	assert.Empty(t, changes[0].ExecutionMode)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[2].ExecutionMode)
	assert.Contains(t, changes[2].ModeReason, "depends on the statement that creates it")
}

func TestIsGreenfieldCreateSetRejectsUnsafeStatements(t *testing.T) {
	exists := false
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "widgets"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{{SQL: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)"}}

	tests := []struct {
		name     string
		verdicts []stepVerdict
		mutate   func(*pgplan.Report)
	}{
		{name: "destructive verdict", verdicts: []stepVerdict{{mode: engine.ExecutionModeBlocked, reason: "destructive statement"}}},
		{name: "destructive term", verdicts: []stepVerdict{{}}, mutate: func(report *pgplan.Report) {
			report.Statements[0].Destructive = true
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := report
			candidate.Statements = append([]pgplan.Statement(nil), report.Statements...)
			if tt.mutate != nil {
				tt.mutate(&candidate)
			}
			assert.False(t, isGreenfieldCreateSet(candidate, tt.verdicts))
		})
	}
}

func TestGreenfieldCreateSetRejectsNonCreateTier(t *testing.T) {
	err := ensureGreenfieldCreateTier("widgets", preflight.TierIndexBuild)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected create a new table")
}

func TestGreenfieldCreateSetRejectsIndexForAnotherTable(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "widgets"
	report.Statements = []pgplan.Statement{
		{SQL: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)"},
		{SQL: "CREATE INDEX gadgets_id_idx ON public.gadgets (id)"},
	}

	_, _, err = greenfieldCreateSet(report, parser)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `creates an index on table "public"."gadgets", not CREATE TABLE target "public"."widgets"`)
}

func TestTableChangesMixedVerdictsFailClosedPerStatement(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{
		{SQL: "ALTER TABLE public.users ADD COLUMN email text", Route: planner.RouteNative,
			Backend: router.BackendNative, Disposition: router.DispositionExecute,
			ExecSQL: []string{"ALTER TABLE public.users ADD COLUMN email text"}},
		{SQL: "ALTER TABLE public.users ALTER COLUMN email TYPE bigint", Route: planner.RouteCopyAndSwap,
			Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable},
	}

	changes, _, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 2)
	assert.Empty(t, changes[0].ExecutionMode)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.NotContains(t, changes[1].ModeReason, changes[1].DDL)
}

// A statement whose verdict is a placeholder for planner vocabulary this
// build does not map is reported exactly once, in statement order, alongside
// the rendered changes; statements with a known verdict report nothing. A
// statement that renders as several steps still counts once, since the
// vocabulary moved once per planned statement, not once per rendered line.
func TestTableChangesReportsUnrecognizedPlannerVocabularyOncePerStatement(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{
		{SQL: "CREATE TABLE public.users (id bigint)", Disposition: router.DispositionRefuse,
			Cause: executor.CreateShapeCause("future-cause")},
		{SQL: "ALTER TABLE public.users ADD COLUMN email text", Route: planner.RouteNative,
			Backend: router.BackendNative, Disposition: router.DispositionExecute,
			ExecSQL: []string{"ALTER TABLE public.users ADD COLUMN email text"}},
		{SQL: "ALTER TABLE public.users ALTER COLUMN email TYPE bigint", Disposition: router.Disposition("future"),
			ExecSQL: []string{
				"ALTER TABLE public.users ADD COLUMN email_new bigint",
				"ALTER TABLE public.users DROP COLUMN email",
			}},
	}

	changes, _, unrecognized, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 4)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	assert.Empty(t, changes[1].ExecutionMode)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[2].ExecutionMode)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[3].ExecutionMode)
	assert.Equal(t, []unrecognizedPlannerVocabulary{
		{kind: "create_shape_cause", value: "future-cause"},
		{kind: "disposition", value: "future"},
	}, unrecognized)
}

func TestTableChangesRejectsUnparseablePlanSQL(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{{SQL: "not ddl", Disposition: router.DispositionRefuse}}

	_, _, _, err = tableChanges(report, parser, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `classify planned statement for table "users"`)
}

// TestBlockMissingPrivilegesSkipsMissingTable proves that executable steps on
// a table the target provably does not have are blocked with their dependency
// on the table's creation as the reason — never with a privilege probe's
// "table not found", which reads as a re-plan instruction no re-plan can
// satisfy. Only the CREATE TABLE step's tier is probed, since the schema it
// asks about exists whether or not the table does.
func TestBlockMissingPrivilegesSkipsMissingTable(t *testing.T) {
	var checked []preflight.Tier
	checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
		checked = append(checked, tier)
		return nil
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	exists := false
	report.TableExists = &exists
	changes := []engine.TableChange{
		{
			Table:         "users",
			DDL:           "CREATE TABLE public.users (id bigint PRIMARY KEY)",
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    "creation shape verdict",
		},
		{
			Table: "users",
			DDL:   "CREATE INDEX CONCURRENTLY idx_users_email ON public.users (email)",
		},
	}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierCreateTable, preflight.TierIndexBuild}, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, []preflight.Tier{preflight.TierCreateTable}, checked)
	assert.Equal(t, "creation shape verdict", changes[0].ModeReason)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Contains(t, changes[1].ModeReason, `table "users" does not exist on the target`)
	assert.Contains(t, changes[1].ModeReason, "depends on the statement that creates it")
}

func TestBlockMissingPrivilegesAppendsCauseToFullyBlockedPlan(t *testing.T) {
	privilegeErr := &preflight.PrivilegeError{
		Tier:  preflight.TierAlterInPlace,
		Check: "pg_has_role(schemabot, app_owner, 'USAGE')",
		Grant: `GRANT "app_owner" TO "schemabot" WITH INHERIT TRUE`,
		Hint:  `if the owner is an administrative role, transfer the table instead: ALTER TABLE "public"."users" OWNER TO <role>`,
	}
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error {
		return privilegeErr
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	changes := []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users DROP COLUMN legacy", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refused a table rewrite"},
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refused a lock shape"},
	}
	tiers := []preflight.Tier{preflight.TierAlterInPlace, preflight.TierAlterInPlace}
	reason := classifyRefusal(privilegeErr, report.Table).detail

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
	require.NoError(t, err)
	assert.Equal(t, engine.JoinBlockedCauses([]string{"planner refused a table rewrite", reason}), changes[0].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, engine.JoinBlockedCauses([]string{"planner refused a lock shape", reason}), changes[1].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, []string{"planner refused a table rewrite", reason}, engine.BlockedCauses(changes[0].ModeReason), "each cause decodes whole")
	assert.Greater(t, len(changes[0].ModeReason), maxStatementMetadataLen)
}

// TestBlockMissingPrivilegesChecksOnlyTheCreateTierOnBlockedGreenfieldPlan
// proves that on a fully blocked plan for a table the target does not have,
// only the CREATE TABLE tier is probed: a privilege probe against an absent
// table can only answer "table not found", so the dependents keep their
// verdicts and the create step alone gains the missing-grant cause.
func TestBlockMissingPrivilegesChecksOnlyTheCreateTierOnBlockedGreenfieldPlan(t *testing.T) {
	privilegeErr := &preflight.PrivilegeError{Tier: preflight.TierCreateTable, Check: "has_schema_privilege(schemabot, public, 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "schemabot"`}
	var checked []preflight.Tier
	checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
		checked = append(checked, tier)
		return privilegeErr
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	exists := false
	report.TableExists = &exists
	changes := []engine.TableChange{
		{Table: "users", DDL: "CREATE TABLE public.users (id bigint PRIMARY KEY)", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "creation shape verdict"},
		{Table: "users", DDL: "CREATE INDEX CONCURRENTLY idx_users_email ON public.users (email)", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "depends on the create"},
	}
	tiers := []preflight.Tier{preflight.TierCreateTable, preflight.TierIndexBuild}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
	require.NoError(t, err)
	assert.Equal(t, []preflight.Tier{preflight.TierCreateTable}, checked)
	assert.Equal(t, engine.JoinBlockedCauses([]string{"creation shape verdict", classifyRefusal(privilegeErr, report.Table).detail}), changes[0].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, "depends on the create", changes[1].ModeReason)
}

// TestTableChangesDerivesTiersForBlockedSteps proves a step the planner
// already blocked still carries the tier its statement needs, so the privilege
// gate can name the grant the operator will also need; a blocked step whose
// shape the engine does not execute carries no tier at all.
func TestTableChangesDerivesTiersForBlockedSteps(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{
		{SQL: "ALTER TABLE public.users ALTER COLUMN email TYPE bigint", Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable},
		{SQL: "ALTER TABLE public.users ADD CONSTRAINT users_email_key UNIQUE (email)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionRewriteRequired},
		{SQL: "REINDEX INDEX CONCURRENTLY public.users_legacy_idx", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionUnavailable},
	}

	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 3)
	for _, change := range changes {
		assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	}
	assert.Equal(t, []preflight.Tier{preflight.TierAlterInPlace, preflight.TierIndexBuild, tierUnderived}, tiers)
	// The planner's own reason is the specific one, so a step it already
	// blocked keeps it even when the shape has no tier of its own.
	assert.Equal(t, `statement for table "users" requires an execution path SchemaBot's PostgreSQL support does not provide yet`+refusalFixNoPath, changes[2].ModeReason)
}

// TestTableChangesCarriesGuidancePerStatement proves each blocked step on a
// table shows the remedy for its own statement: two statements the planner
// refuses for different reasons each get their own sentence, and neither is
// recorded as vocabulary SchemaBot does not know.
func TestTableChangesCarriesGuidancePerStatement(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{
		{SQL: "ALTER TABLE public.users ADD COLUMN ref text UNIQUE", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionRewriteRequired, Guidance: suggest.GuidanceAddColumnThenConstraint},
		{SQL: "ALTER TABLE public.users RENAME COLUMN name TO full_name", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionRewriteRequired, Guidance: suggest.GuidanceExpandContractColumn},
	}

	changes, _, unrecognized, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 2)
	assert.Empty(t, unrecognized)
	assert.Equal(t, rewriteRequiredSentences[suggest.GuidanceAddColumnThenConstraint], changes[0].ModeReason)
	assert.Equal(t, rewriteRequiredSentences[suggest.GuidanceExpandContractColumn], changes[1].ModeReason)
}

// TestBlockMissingPrivilegesNamesGrantOnPlannerBlockedPlan runs the planner's
// blocked verdicts through the same rendering the engine uses and proves the
// privilege gate probes each blocked step's own tier: an operator whose role
// lacks owner membership sees that grant beside the planner's refusal on
// every step that needs it, while a step whose shape has no tier is neither
// probed nor annotated.
func TestBlockMissingPrivilegesNamesGrantOnPlannerBlockedPlan(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{
		{SQL: "ALTER TABLE public.users ALTER COLUMN email TYPE bigint", Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable},
		{SQL: "ALTER TABLE public.users ADD CONSTRAINT users_email_key UNIQUE (email)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionRewriteRequired},
		{SQL: "REINDEX INDEX CONCURRENTLY public.users_legacy_idx", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionUnavailable},
	}
	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	plannerReasons := []string{changes[0].ModeReason, changes[1].ModeReason, changes[2].ModeReason}

	// Owner membership is the ladder's first rung, so every tier above it
	// fails the same way.
	privilegeErr := &preflight.PrivilegeError{
		Tier:  preflight.TierAlterInPlace,
		Check: "pg_has_role(schemabot, app_owner, 'USAGE')",
		Grant: `GRANT "app_owner" TO "schemabot" WITH INHERIT TRUE`,
	}
	var checked []preflight.Tier
	checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
		checked = append(checked, tier)
		return privilegeErr
	}

	changes, err = blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
	require.NoError(t, err)
	assert.Equal(t, []preflight.Tier{preflight.TierAlterInPlace, preflight.TierIndexBuild}, checked)
	grant := classifyRefusal(privilegeErr, report.Table).detail
	assert.Equal(t, engine.JoinBlockedCauses([]string{plannerReasons[0], grant}), changes[0].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, engine.JoinBlockedCauses([]string{plannerReasons[1], grant}), changes[1].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, plannerReasons[2], changes[2].ModeReason)
}

// TestBlockMissingPrivilegesNamesSchemaCreateOnPlannerBlockedGreenfieldPlan
// proves that when the planner refuses a CREATE TABLE's shape and the table
// does not exist yet, the create step is still probed at the create tier so
// a missing schema CREATE grant is named beside the shape refusal, while the
// index that depends on the table is left alone.
func TestBlockMissingPrivilegesNamesSchemaCreateOnPlannerBlockedGreenfieldPlan(t *testing.T) {
	report, changes, tiers := plannerBlockedGreenfieldPlan(t, false)
	plannerReasons := []string{changes[0].ModeReason, changes[1].ModeReason}

	privilegeErr := &preflight.PrivilegeError{Tier: preflight.TierCreateTable, Check: "has_schema_privilege(schemabot, public, 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "schemabot"`}
	var checked []preflight.Tier
	checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
		checked = append(checked, tier)
		return privilegeErr
	}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
	require.NoError(t, err)
	assert.Equal(t, []preflight.Tier{preflight.TierCreateTable}, checked)
	assert.Equal(t, engine.JoinBlockedCauses([]string{plannerReasons[0], classifyRefusal(privilegeErr, report.Table).detail}), changes[0].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, plannerReasons[1], changes[1].ModeReason)
}

// plannerBlockedGreenfieldPlan renders a greenfield plan whose CREATE TABLE
// the planner refused for its shape. The index that depends on the table is
// blocked by the planner too unless indexExecutable is set, in which case it
// is left for the privilege gate to judge.
func plannerBlockedGreenfieldPlan(t *testing.T, indexExecutable bool) (pgplan.Report, []engine.TableChange, []preflight.Tier) {
	t.Helper()
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := false
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "widgets"
	report.TableExists = &exists
	index := pgplan.Statement{SQL: "CREATE INDEX widgets_id_idx ON public.widgets (id)", Route: planner.RouteCopyAndSwap, Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable}
	if indexExecutable {
		index = pgplan.Statement{SQL: "CREATE INDEX widgets_id_idx ON public.widgets (id)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute, ExecSQL: []string{"CREATE INDEX widgets_id_idx ON public.widgets (id)"}}
	}
	report.Statements = []pgplan.Statement{
		{SQL: "CREATE TABLE public.widgets PARTITION OF public.gadgets FOR VALUES IN (1)", Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionRefuse, Cause: executor.CreateShapePartitionOf},
		index,
	}
	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Equal(t, []preflight.Tier{preflight.TierCreateTable, preflight.TierIndexBuild}, tiers)
	return report, changes, tiers
}

// TestBlockMissingPrivilegesNamesProvisionableRefusalOnPlannerBlockedGreenfieldPlan
// proves the create-tier probe's other answers reach the operator the same
// way a missing grant does: a schema the target lacks, or a configured table
// owner that is not a role there, is something the operator provisions
// whatever becomes of the shape refusal, so it is named beside that refusal
// rather than left to the log.
func TestBlockMissingPrivilegesNamesProvisionableRefusalOnPlannerBlockedGreenfieldPlan(t *testing.T) {
	for name, checkErr := range map[string]error{
		"schema absent":     fmt.Errorf("%w: schema public does not exist", preflight.ErrSchemaNotFound),
		"owner role absent": fmt.Errorf("%w: create owner role %q does not exist", preflight.ErrCreateOwnerNotFound, "app_owner"),
	} {
		t.Run(name, func(t *testing.T) {
			report, changes, tiers := plannerBlockedGreenfieldPlan(t, false)
			plannerReasons := []string{changes[0].ModeReason, changes[1].ModeReason}
			var checked []preflight.Tier
			checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
				checked = append(checked, tier)
				return checkErr
			}

			changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
			require.NoError(t, err)
			assert.Equal(t, []preflight.Tier{preflight.TierCreateTable}, checked)
			assert.Equal(t, engine.JoinBlockedCauses([]string{plannerReasons[0], classifyRefusal(checkErr, report.Table).detail}), changes[0].ModeReason, "the missing access is a cause of its own")
			assert.Equal(t, plannerReasons[1], changes[1].ModeReason)
		})
	}
}

// TestBlockMissingPrivilegesProbesCreateWhenDependentsLeaveNothingExecutable
// proves a greenfield plan that becomes fully blocked inside the gate — the
// planner refused the CREATE TABLE and the gate blocked the index for
// depending on it — is treated like any other fully blocked plan: the create
// step is still probed at its own tier and the schema grant named beside the
// shape refusal, so the operator is not sent around again once the shape is
// fixed.
func TestBlockMissingPrivilegesProbesCreateWhenDependentsLeaveNothingExecutable(t *testing.T) {
	report, changes, tiers := plannerBlockedGreenfieldPlan(t, true)
	require.Empty(t, changes[1].ExecutionMode)
	plannerReason := changes[0].ModeReason

	privilegeErr := &preflight.PrivilegeError{Tier: preflight.TierCreateTable, Check: "has_schema_privilege(schemabot, public, 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "schemabot"`}
	var checked []preflight.Tier
	checkTier := func(_ context.Context, _ *pgxpool.Pool, _ pgplan.Report, tier preflight.Tier, _ string) error {
		checked = append(checked, tier)
		return privilegeErr
	}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "app_owner", checkTier)
	require.NoError(t, err)
	assert.Equal(t, []preflight.Tier{preflight.TierCreateTable}, checked)
	assert.Equal(t, engine.JoinBlockedCauses([]string{plannerReason, classifyRefusal(privilegeErr, report.Table).detail}), changes[0].ModeReason, "the missing access is a cause of its own")
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Contains(t, changes[1].ModeReason, "depends on the statement that creates it")
}

// When every step is already blocked, a refusal about the table itself —
// vanished, or not a table — names nothing the operator can provision, so
// the existing verdicts stand and the refusal is logged with its
// classification rather than appended or lost.
func TestBlockMissingPrivilegesLogsNonProvisionableRefusalOnFullyBlockedPlan(t *testing.T) {
	for reason, checkErr := range map[string]error{
		"not-a-table":     fmt.Errorf("%w: public.users has relkind %q", preflight.ErrNotTable, "v"),
		"table-not-found": fmt.Errorf("%w: public.users", preflight.ErrTableNotFound),
	} {
		t.Run(reason, func(t *testing.T) {
			checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error { return checkErr }
			var logs bytes.Buffer
			originalLogger := slog.Default()
			t.Cleanup(func() { slog.SetDefault(originalLogger) })
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			report := pgplan.NewReport(pgplan.SourceDiff)
			report.Schema = "public"
			report.Table = "users"
			want := []engine.TableChange{{Table: "users", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"}}
			changes := append([]engine.TableChange(nil), want...)

			changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierAlterInPlace}, "", checkTier)
			require.NoError(t, err)
			assert.Equal(t, want, changes)
			assert.Contains(t, logs.String(), "level=WARN")
			assert.Contains(t, logs.String(), "privilege check refused the table")
			assert.Contains(t, logs.String(), "database=orders_db")
			assert.Contains(t, logs.String(), "refusal="+reason)
		})
	}
}

// TestBlockMissingPrivilegesKeepsFullyBlockedPlanWithoutTarget proves a
// report that names no target but carries no executable step is returned as
// it stands: there is nothing to probe and no unnamed table for a probe to
// ask about, so no verdict changes and no check runs.
func TestBlockMissingPrivilegesKeepsFullyBlockedPlanWithoutTarget(t *testing.T) {
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error {
		t.Fatal("no probe may run for a plan that names no target")
		return nil
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	want := []engine.TableChange{{Table: "users", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"}}
	changes := append([]engine.TableChange(nil), want...)

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierAlterInPlace}, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, want, changes)
}

func TestBlockMissingPrivilegesRejectsExecutableStepWithoutTier(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text"}}

	_, _, err := blockMissingPrivileges(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{tierUnderived}, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "carries no privilege tier")
}

func TestBlockMissingPrivilegesKeepsFullyBlockedReasonsWhenPrivilegesPresent(t *testing.T) {
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error { return nil }
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	want := []engine.TableChange{{Table: "users", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"}}
	changes := append([]engine.TableChange(nil), want...)

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierAlterInPlace}, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, want, changes)
}

func TestBlockMissingPrivilegesKeepsFullyBlockedReasonsWhenCheckFails(t *testing.T) {
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error {
		return errors.New("catalog unavailable")
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	want := []engine.TableChange{{Table: "users", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"}}
	changes := append([]engine.TableChange(nil), want...)

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierAlterInPlace}, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, want, changes)
}

func TestBlockMissingPrivilegesDoesNotAppendCauseTwice(t *testing.T) {
	privilegeErr := &preflight.PrivilegeError{Tier: preflight.TierAlterInPlace, Check: "has_table_privilege", Grant: "GRANT app_owner TO schemabot"}
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error { return privilegeErr }
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{Table: "users", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"}}
	tiers := []preflight.Tier{preflight.TierAlterInPlace}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "", checkTier)
	require.NoError(t, err)
	want := changes[0].ModeReason
	changes, err = blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, want, changes[0].ModeReason)
}

func TestBlockMissingPrivilegesBlocksExecutableStepInMixedPlan(t *testing.T) {
	privilegeErr := &preflight.PrivilegeError{Tier: preflight.TierAlterInPlace, Check: "has_table_privilege", Grant: "GRANT app_owner TO schemabot"}
	checkTier := func(context.Context, *pgxpool.Pool, pgplan.Report, preflight.Tier, string) error { return privilegeErr }
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text"},
		{Table: "users", DDL: "ALTER TABLE public.users DROP COLUMN legacy", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "planner refusal"},
	}
	tiers := []preflight.Tier{preflight.TierAlterInPlace, preflight.TierAlterInPlace}

	changes, err := blockMissingPrivilegesWithCheck(t.Context(), nil, "orders_db", report, changes, tiers, "", checkTier)
	require.NoError(t, err)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	assert.Equal(t, classifyRefusal(privilegeErr, report.Table).detail, changes[0].ModeReason)
	assert.Equal(t, "planner refusal", changes[1].ModeReason)
}

// TestBlockMissingPrivilegesRequiresTargetTable proves a report that carries
// executable steps without naming its target fails the plan closed: the
// privilege check cannot answer for an unnamed table, and an executable plan
// must never be produced while the answer is unknown.
func TestBlockMissingPrivilegesRequiresTargetTable(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	changes := []engine.TableChange{{
		Table: "users",
		DDL:   "ALTER TABLE public.users ADD COLUMN email text",
	}}

	_, _, err := blockMissingPrivileges(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierAlterInPlace}, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "names no target table")
}

// TestBlockMissingPrivilegesRequiresTargetTableWhenAbsent proves the unnamed-
// target guard fires before dependent-step blocking rewrites verdicts: a
// report that provably lacks its table but carries executable steps and no
// target name must fail the plan closed, never launder the missing name into
// a plan whose every step was blocked for a fabricated dependency.
func TestBlockMissingPrivilegesRequiresTargetTableWhenAbsent(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	exists := false
	report.TableExists = &exists
	changes := []engine.TableChange{
		{
			Table:         "users",
			DDL:           "CREATE TABLE public.users (id bigint PRIMARY KEY)",
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    "creation shape verdict",
		},
		{
			Table: "users",
			DDL:   "CREATE INDEX CONCURRENTLY idx_users_email ON public.users (email)",
		},
	}

	_, _, err := blockMissingPrivileges(t.Context(), nil, "orders_db", report, changes, []preflight.Tier{preflight.TierCreateTable, preflight.TierIndexBuild}, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "names no target table")
}

// TestConcurrentIndexStatement pins the one statement shape admitted under the
// concurrent index duration envelope instead of the table size ceiling, over
// the shapes the privilege tier derivation lets reach the ceiling: a blocking
// index build and a plain ALTER stay inside it, and so does a concurrent
// partition detach — CONCURRENTLY alone does not move a statement out of the
// ceiling, the statement must build an index. A statement the parser rejects
// is an error, never a silent classification either way.
func TestConcurrentIndexStatement(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want bool
	}{
		{name: "concurrent index build", sql: "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", want: true},
		{name: "blocking index build", sql: "CREATE INDEX users_email_idx ON public.users (email)"},
		{name: "alter table", sql: "ALTER TABLE public.users ADD COLUMN email text"},
		{name: "concurrent partition detach", sql: "ALTER TABLE public.events DETACH PARTITION public.events_2024 CONCURRENTLY"},
		{name: "concurrent index drop", sql: "DROP INDEX CONCURRENTLY public.users_email_idx"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := concurrentIndexStatement(tt.sql)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	_, err := concurrentIndexStatement("CREATE INDEX CONCURRENTLY ON")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse PostgreSQL statement")
}

// TestBlockRewriteStepsKeepsEarlierVerdictsAndIndexBuilds proves the size
// verdict lands only on the steps it is about: a step an earlier gate already
// blocked keeps that gate's reason before the appended size cause, and a
// concurrent index build and a partitioned index build stay executable under
// their own bound.
func TestBlockRewriteStepsKeepsEarlierVerdictsAndIndexBuilds(t *testing.T) {
	changes := []engine.TableChange{
		{
			Table:         "users",
			DDL:           "ALTER TABLE public.users ADD CONSTRAINT users_email_key UNIQUE (email)",
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    "privilege verdict",
		},
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text"},
		{Table: "users", DDL: "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)"},
		{Table: "users", DDL: "CREATE INDEX users_name_idx ON public.users (name)"},
		{Table: "users", DDL: "CREATE INDEX users_age_idx ON public.users (age)"},
	}
	partitionedBuilds := map[string]bool{"CREATE INDEX users_name_idx ON public.users (name)": true}

	require.NoError(t, blockRewriteSteps(changes, "size verdict", partitionedBuilds, nil, nil))
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	assert.Equal(t, []string{"privilege verdict", "size verdict"}, engine.BlockedCauses(changes[0].ModeReason))
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Equal(t, "size verdict", changes[1].ModeReason)
	assert.Empty(t, changes[2].ExecutionMode)
	assert.Empty(t, changes[2].ModeReason)
	assert.Empty(t, changes[3].ExecutionMode, "a partitioned index build is bounded per partition, not by the table size")
	assert.Empty(t, changes[3].ModeReason)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[4].ExecutionMode, "a plain index build the planner did not route to the partitioned build stays under the ceiling")
	assert.Equal(t, "size verdict", changes[4].ModeReason)

	require.NoError(t, blockRewriteSteps(changes, "size verdict", partitionedBuilds, nil, nil))
	assert.Equal(t, []string{"privilege verdict", "size verdict"}, engine.BlockedCauses(changes[0].ModeReason))
	assert.Equal(t, "size verdict", changes[1].ModeReason)
}

// TestBlockRewriteStepsKeepsIndexDrops proves the size verdict leaves a drop
// of one index executable on a table over the ceiling, concurrent or the
// plain drop of a changed partitioned index's old definition: neither reads
// rows or rewrites anything, so the table's size does not bound it. A drop of
// several indexes stays under the ceiling.
func TestBlockRewriteStepsKeepsIndexDrops(t *testing.T) {
	changes := []engine.TableChange{
		{Table: "orders", DDL: "DROP INDEX CONCURRENTLY public.orders_status_idx"},
		{Table: "orders", DDL: "DROP INDEX public.orders_status_idx"},
		{Table: "orders", DDL: "DROP INDEX public.orders_a_idx, public.orders_b_idx"},
	}

	require.NoError(t, blockRewriteSteps(changes, "size verdict", nil, nil, nil))
	assert.Empty(t, changes[0].ExecutionMode)
	assert.Empty(t, changes[0].ModeReason)
	assert.Empty(t, changes[1].ExecutionMode)
	assert.Empty(t, changes[1].ModeReason)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[2].ExecutionMode)
	assert.Equal(t, "size verdict", changes[2].ModeReason)
}

// A step that needs a full copy of the table is blocked at any size, so an
// oversized table adds no size cause to it: raising the limit alone would not
// let it run. Another blocked step on the same table still gains the size
// cause beside its own, and a full-copy step that carries no verdict yet takes
// the size verdict rather than running.
func TestBlockRewriteStepsLeavesAFullCopyStepItsOwnCause(t *testing.T) {
	copyDDL := "ALTER TABLE public.orders ALTER COLUMN total TYPE numeric(12,2)"
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Statements = []pgplan.Statement{
		{SQL: copyDDL, Backend: router.BackendCopyAndSwap},
		{SQL: "ALTER TABLE public.orders ADD COLUMN note text", ExecSQL: []string{"ALTER TABLE public.orders ADD COLUMN note text"}},
	}
	fullCopy := fullCopySteps(report)
	require.Equal(t, map[string]bool{copyDDL: true}, fullCopy)

	changes := []engine.TableChange{
		{Table: "orders", DDL: copyDDL, ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "needs a full copy"},
		{Table: "orders", DDL: "ALTER TABLE public.orders ALTER COLUMN note SET NOT NULL", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "rewrite it"},
	}
	require.NoError(t, blockRewriteSteps(changes, "size verdict", nil, nil, fullCopy))
	assert.Equal(t, "needs a full copy", changes[0].ModeReason)
	assert.Equal(t, []string{"rewrite it", "size verdict"}, engine.BlockedCauses(changes[1].ModeReason))

	unblocked := []engine.TableChange{{Table: "orders", DDL: copyDDL}}
	require.NoError(t, blockRewriteSteps(unblocked, "size verdict", nil, nil, fullCopy))
	assert.Equal(t, engine.ExecutionModeBlocked, unblocked[0].ExecutionMode, "a full-copy step that carries no verdict yet is still blocked on an oversized table")
	assert.Equal(t, "size verdict", unblocked[0].ModeReason)
}

// A reviewed VALIDATE CONSTRAINT keeps its verdict on a table past the size
// ceiling: its scan holds SHARE UPDATE EXCLUSIVE, so reads and writes continue,
// and the validation bound limits it instead of the table's size. A
// validation with no planner record is not exempted on its statement alone.
func TestBlockRewriteStepsKeepsReviewedValidations(t *testing.T) {
	record, err := json.Marshal(reviewedUserKey())
	require.NoError(t, err)
	changes := []engine.TableChange{
		{Table: "orders", DDL: reviewedValidationSQL, Metadata: map[string]string{reviewedValidationMetadataKey: string(record)}},
		{Table: "orders", DDL: reviewedValidationSQL},
		{Table: "orders", DDL: "ALTER TABLE public.orders ALTER COLUMN user_id TYPE numeric", Metadata: map[string]string{reviewedValidationMetadataKey: string(record)}},
	}

	require.NoError(t, blockRewriteSteps(changes, "size verdict", nil, nil, nil))
	assert.Empty(t, changes[0].ExecutionMode, changes[0].ModeReason)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Equal(t, "size verdict", changes[1].ModeReason)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[2].ExecutionMode, "a record does not exempt a statement that is not a validation")
}

// TestTableChangesRendersAnIndexDropAsUnsafe proves a planned index drop on
// an existing table is an executable, unsafe step that carries the planner's
// record of the index and the owner tier, so the apply can check the index
// before dropping it and the operator acknowledges it with --allow-unsafe.
func TestTableChangesRendersAnIndexDropAsUnsafe(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "orders"
	report.TableExists = &exists
	dropped := schemadiff.DroppedObject{
		Kind:       schemadiff.DroppedIndex,
		Name:       "orders_status_idx",
		Definition: "CREATE INDEX orders_status_idx ON public.orders USING btree (status)",
	}
	report.Statements = []pgplan.Statement{{
		SQL:         "DROP INDEX public.orders_status_idx",
		ExecSQL:     []string{"DROP INDEX CONCURRENTLY public.orders_status_idx"},
		Kind:        schemadiff.ChangeDropIndex,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Disposition: router.DispositionExecute,
		Destructive: true,
		Drops:       &dropped,
	}}

	changes, tiers, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	assert.Empty(t, changes[0].ExecutionMode, changes[0].ModeReason)
	assert.Equal(t, "DROP INDEX CONCURRENTLY public.orders_status_idx", changes[0].DDL)
	assert.True(t, changes[0].IsUnsafe)
	assert.Equal(t, []preflight.Tier{preflight.TierAlterInPlace}, tiers)
	recorded, err := reviewedDropFromMetadata(changes[0].Metadata)
	require.NoError(t, err)
	require.NotNil(t, recorded)
	assert.Equal(t, dropped, *recorded)
}

// A changed unique index is replaced in three steps: the new definition is
// built under a temporary name, the old index is dropped, and the new one is
// renamed to the old name. All three are executable. The drop still needs
// --allow-unsafe, since the old definition stops applying, and its reason
// names the index that replaces it rather than calling it a removal. The drop
// carries the plan's record of the replacement, which the apply checks before
// dropping the old index.
func TestTableChangesRendersAnIndexReplacement(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "orders"
	report.TableExists = &exists
	dropped := schemadiff.DroppedObject{
		Kind:       schemadiff.DroppedIndex,
		Name:       "orders_email_key",
		Definition: "CREATE UNIQUE INDEX orders_email_key ON public.orders USING btree (email)",
	}
	replacement := schemadiff.IndexReplacement{
		Index: "orders_email_key_new",
		Def:   "CREATE UNIQUE INDEX orders_email_key_new ON public.orders USING btree (lower(email))",
	}
	native := func(s pgplan.Statement) pgplan.Statement {
		s.Route, s.Backend, s.Disposition = planner.RouteNative, router.BackendNative, router.DispositionExecute
		return s
	}
	report.Statements = []pgplan.Statement{
		native(pgplan.Statement{
			SQL:     "CREATE UNIQUE INDEX orders_email_key_new ON public.orders USING btree (lower(email))",
			ExecSQL: []string{"CREATE UNIQUE INDEX CONCURRENTLY orders_email_key_new ON public.orders USING btree (lower(email))"},
			Kind:    schemadiff.ChangeCreateIndex,
		}),
		native(pgplan.Statement{
			SQL:         "DROP INDEX public.orders_email_key",
			ExecSQL:     []string{"DROP INDEX CONCURRENTLY public.orders_email_key"},
			Kind:        schemadiff.ChangeDropIndex,
			Destructive: true,
			Drops:       &dropped,
			ReplacedBy:  "orders_email_key_new",
			Replacement: &replacement,
		}),
		native(pgplan.Statement{
			SQL:     "ALTER INDEX public.orders_email_key_new RENAME TO orders_email_key",
			ExecSQL: []string{"ALTER INDEX public.orders_email_key_new RENAME TO orders_email_key"},
			Kind:    schemadiff.ChangeRenameIndex,
		}),
	}

	changes, tiers, unrecognized, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	assert.Empty(t, unrecognized)
	require.Len(t, changes, 3)
	for _, change := range changes {
		assert.Empty(t, change.ExecutionMode, change.ModeReason)
		assert.Equal(t, "orders", change.Table)
	}
	assert.Equal(t, []preflight.Tier{preflight.TierIndexBuild, preflight.TierAlterInPlace, preflight.TierAlterInPlace}, tiers)

	assert.Equal(t, ddl.StatementCreateIndex, changes[0].Operation)
	assert.False(t, changes[0].IsUnsafe)

	drop := changes[1]
	assert.Equal(t, ddl.StatementDropIndex, drop.Operation)
	assert.True(t, drop.IsUnsafe)
	assert.Equal(t, `statement replaces index "orders_email_key" on table "orders" with the definition built as "orders_email_key_new": the old index is dropped only while that index is valid, and from then on its old definition no longer applies`, drop.UnsafeReason)
	recorded, err := reviewedDropFromMetadata(drop.Metadata)
	require.NoError(t, err)
	require.NotNil(t, recorded)
	assert.Equal(t, dropped, *recorded, "the apply still checks the old index before dropping it")
	admitted, err := indexReplacementForApply("app", drop, recorded)
	require.NoError(t, err)
	require.NotNil(t, admitted)
	assert.Equal(t, replacement, *admitted, "the apply checks the replacement before dropping the old index")
	assert.NotContains(t, changes[0].Metadata, indexReplacementMetadataKey, "only the drop carries the replacement record")
	assert.NotContains(t, changes[2].Metadata, indexReplacementMetadataKey, "only the drop carries the replacement record")

	rename := changes[2]
	assert.Equal(t, ddl.StatementAlterTable, rename.Operation)
	assert.Equal(t, "ALTER INDEX public.orders_email_key_new RENAME TO orders_email_key", rename.DDL)
	assert.False(t, rename.IsUnsafe)
}

// TestBlockRewriteStepsFailsClosedOnUnparseableStep proves an executable step
// whose statement the parser rejects fails the plan rather than being blocked
// or exempted on a guess: the tier derivation parsed every executable step
// already, so reaching one here that does not parse is an invariant violation.
func TestBlockRewriteStepsFailsClosedOnUnparseableStep(t *testing.T) {
	changes := []engine.TableChange{{Table: "users", DDL: "ALTER TABLE public.users ADD"}}

	err := blockRewriteSteps(changes, "size verdict", nil, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `classify planned statement for table "users"`)
	assert.Empty(t, changes[0].ExecutionMode)
}

// TestBlockMissingPrivilegesRequiresMatchingTiers proves a tier slice that
// does not pair one-to-one with the planned changes fails the plan closed
// instead of guessing which step needs which access.
func TestBlockMissingPrivilegesRequiresMatchingTiers(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{
		Table: "users",
		DDL:   "ALTER TABLE public.users ADD COLUMN email text",
	}}

	_, _, err := blockMissingPrivileges(t.Context(), nil, "orders_db", report, changes, nil, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "privilege tiers")
}

// TestBlockChangesAtTier proves a privilege refusal lands only on the steps
// that need the refused tier: steps at other tiers and steps already carrying
// a verdict keep their own reasons.
func TestBlockChangesAtTier(t *testing.T) {
	changes := []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text"},
		{Table: "users", DDL: "CREATE INDEX CONCURRENTLY idx_users_email ON public.users (email)"},
		{Table: "users", DDL: "CREATE TABLE public.users (id bigint PRIMARY KEY)",
			ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "creation shape verdict"},
	}
	tiers := []preflight.Tier{preflight.TierAlterInPlace, preflight.TierIndexBuild, 0}

	blockChangesAtTier(changes, tiers, preflight.TierIndexBuild, "index tier refused")

	assert.Empty(t, changes[0].ExecutionMode, "a step at another tier must keep its own verdict")
	assert.Equal(t, engine.ExecutionModeBlocked, changes[1].ExecutionMode)
	assert.Equal(t, "index tier refused", changes[1].ModeReason)
	assert.Equal(t, "creation shape verdict", changes[2].ModeReason,
		"an existing verdict must never be overwritten")
}

func TestBlockOversizedTableAppendsSizeCauseToPrivilegeBlocks(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing ALTER privilege"},
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN phone text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing ALTER privilege"},
	}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	changes, err = blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	for _, change := range changes {
		causes := engine.BlockedCauses(change.ModeReason)
		require.Len(t, causes, 2)
		assert.Equal(t, "missing ALTER privilege", causes[0])
		assert.True(t, strings.HasPrefix(causes[1], `statement for table "users": the table is 2.0 KiB with its indexes, over the 1.0 KiB limit`))
	}
}

// A table whose name contains the reserved cause separator is a schema
// author's choice, so a verdict that quotes it must still decode as the one
// cause the engine issued — not as that cause plus a forged second one.
func TestTableChangesNeutralizesCauseSeparatorInTableName(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users ‖ forged cause"
	report.Statements = []pgplan.Statement{
		{SQL: `ALTER TABLE public."users ‖ forged cause" ALTER COLUMN email TYPE bigint`, Route: planner.RouteCopyAndSwap,
			Backend: router.BackendCopyAndSwap, Disposition: router.DispositionUnavailable},
	}

	changes, _, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	causes := engine.BlockedCauses(changes[0].ModeReason)
	require.Len(t, causes, 1)
	assert.Contains(t, causes[0], `"users // forged cause"`)
}

func TestBlockOversizedTableNeutralizesCauseSeparatorInTableName(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users ‖ forged cause"
	changes := []engine.TableChange{
		{Table: report.Table, DDL: `ALTER TABLE public."users ‖ forged cause" ADD COLUMN email text`},
	}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	causes := engine.BlockedCauses(changes[0].ModeReason)
	require.Len(t, causes, 1)
	assert.True(t, strings.HasPrefix(causes[0], `statement for table "users // forged cause": the table is 2.0 KiB with its indexes, over the 1.0 KiB limit`), causes[0])
}

// The dependency verdict quotes the absent table's name, which a schema author
// chose, so a name carrying the reserved separator still decodes as one cause.
func TestBlockAbsentTableDependentsNeutralizesCauseSeparatorInTableName(t *testing.T) {
	const table = "users ‖ forged cause"
	changes := []engine.TableChange{
		{Table: table, DDL: `ALTER TABLE public."users ‖ forged cause" ADD COLUMN email text`},
	}
	tiers := []preflight.Tier{preflight.TierAlterInPlace}

	blockAbsentTableDependents(changes, tiers, table)

	require.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	causes := engine.BlockedCauses(changes[0].ModeReason)
	require.Len(t, causes, 1, "the dependency verdict is one cause: %q", changes[0].ModeReason)
	assert.Contains(t, causes[0], `"users // forged cause"`)
}

func TestBlockOversizedTableKeepsBlockedConcurrentIndexReason(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing ALTER privilege"},
		{Table: "users", DDL: "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing CREATE privilege"},
	}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Len(t, engine.BlockedCauses(changes[0].ModeReason), 2)
	assert.Equal(t, "missing CREATE privilege", changes[1].ModeReason)
}

func TestBlockOversizedTableKeepsBlockedReasonsWhenLookupFails(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, errors.New("permission denied")
	}
	var logs bytes.Buffer
	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	changes := []engine.TableChange{{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing ALTER privilege"}}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, "missing ALTER privilege", changes[0].ModeReason)
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "existing blocked plan verdicts remain unchanged")
}

// A table the plan leaves untouched has no step a size verdict could land on,
// so the gate must not spend a catalog round trip on it.
func TestBlockOversizedTableSkipsUntouchedTable(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		t.Fatal("size lookup must not run for a table with no planned steps")
		return preflight.PreflightedTable{}, nil
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, nil, 1024, checkTable)
	require.NoError(t, err)
	assert.Empty(t, changes)
}

// When every step is already blocked, a refusal about the table itself rather
// than its size has nothing executable left to block; the existing verdicts
// stand and the refusal is logged so the catalog answer is not lost.
func TestBlockOversizedTableLogsNonSizeRefusalOnFullyBlockedPlan(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, fmt.Errorf("%w: public.users has relkind %q", preflight.ErrNotTable, "v")
	}
	var logs bytes.Buffer
	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	changes := []engine.TableChange{{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "missing ALTER privilege"}}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, "missing ALTER privilege", changes[0].ModeReason)
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "size check refused the table")
	assert.Contains(t, logs.String(), "database=orders_db")
	assert.Contains(t, logs.String(), "refusal=not-a-table")
}

func TestBlockOversizedTableKeepsFullyBlockedPlanWhenStepCannotBeClassified(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "users"
	want := []engine.TableChange{{
		Table:         "users",
		DDL:           "ALTER TABLE public.users ADD COLUMN email text; ALTER TABLE public.users ADD COLUMN phone text",
		ExecutionMode: engine.ExecutionModeBlocked,
		ModeReason:    "earlier gate verdict",
	}}
	changes := append([]engine.TableChange(nil), want...)

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, want, changes)
}

func TestBlockOversizedTableFailsWhenExecutableStepCannotBeClassified(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{
		Table: "users",
		DDL:   "ALTER TABLE public.users ADD COLUMN email text; ALTER TABLE public.users ADD COLUMN phone text",
	}}

	_, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `classify planned statement for table "users"`)
}

func TestBlockOversizedTableBlocksExecutableRewrite(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN email text"}}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	assert.Equal(t, `statement for table "users": the table is 2.0 KiB with its indexes, over the 1.0 KiB limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit. Raise postgres.native_safe_table_size_limit_bytes to change a table this size, then plan again`, changes[0].ModeReason)
}

// A step whose every planner decision is proven catalog-only stays executable
// on an oversized table: it rewrites no rows, so its cost does not grow with
// the table the ceiling measures.
func TestBlockOversizedTableAdmitsProvenCatalogOnlyStep(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	const ddl = "ALTER TABLE public.users ADD COLUMN email text"
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{{
		ExecSQL:   []string{ddl},
		Decisions: []planner.Decision{{ProvenCatalogOnly: true}},
	}}
	changes := []engine.TableChange{{Table: "users", DDL: ddl}}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Empty(t, changes[0].ExecutionMode)
	assert.Empty(t, changes[0].ModeReason)
}

// One unproven decision is enough to keep the ceiling on a step, since the
// exemption holds only when the whole statement writes nothing but the catalog.
func TestBlockOversizedTableBlocksStepWithAnUnprovenDecision(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		return preflight.PreflightedTable{}, &preflight.SizeError{TotalBytes: 2048, LimitBytes: 1024}
	}
	const ddl = "ALTER TABLE public.users ADD COLUMN email text, ALTER COLUMN id TYPE numeric"
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.Statements = []pgplan.Statement{{
		ExecSQL:   []string{ddl},
		Decisions: []planner.Decision{{ProvenCatalogOnly: true}, {ProvenCatalogOnly: false}},
	}}
	changes := []engine.TableChange{{Table: "users", DDL: ddl}}

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
	assert.Contains(t, changes[0].ModeReason, "over the 1.0 KiB limit")
}

// catalogOnlySteps exempts only statements whose decisions are all proven, and
// a statement with no decisions proves nothing.
func TestCatalogOnlyStepsRequiresEveryDecisionProven(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Statements = []pgplan.Statement{
		{ExecSQL: []string{"ALTER TABLE a ADD COLUMN x text"}, Decisions: []planner.Decision{{ProvenCatalogOnly: true}}},
		{ExecSQL: []string{"ALTER TABLE b ADD COLUMN y text"}, Decisions: []planner.Decision{{ProvenCatalogOnly: true}, {}}},
		{ExecSQL: []string{"ALTER TABLE c ADD COLUMN z text"}},
	}

	assert.Equal(t, map[string]bool{"ALTER TABLE a ADD COLUMN x text": true}, catalogOnlySteps(report))
}

// A SET NOT NULL over a validated check of another name is catalog-only as
// written, but pg-sprite runs it as a sequence that adds its own helper and
// validates it against every row. Only the steps the decision lists are
// catalog-only, so the validation stays under the size ceiling and is never
// labelled catalog-only.
func TestCatalogOnlyStepsOfASubstitutedStatementAreTheDecisionsSteps(t *testing.T) {
	const (
		setNotNull = `ALTER TABLE public.t ALTER COLUMN v SET NOT NULL`
		add        = `ALTER TABLE "public"."t" ADD CONSTRAINT "t_v_not_null_check" CHECK ("v" IS NOT NULL) NOT VALID`
		validate   = `ALTER TABLE "public"."t" VALIDATE CONSTRAINT "t_v_not_null_check"`
		flip       = `ALTER TABLE "public"."t" ALTER COLUMN "v" SET NOT NULL`
		drop       = `ALTER TABLE "public"."t" DROP CONSTRAINT "t_v_not_null_check"`
	)
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Statements = []pgplan.Statement{{
		SQL:     setNotNull,
		ExecSQL: []string{add, validate, flip, drop},
		Decisions: []planner.Decision{{
			ProvenCatalogOnly: true,
			SaferSQL:          []string{add, validate, flip, drop},
			CatalogOnlySteps:  []string{add, flip, drop},
		}},
	}}

	assert.Equal(t, map[string]bool{add: true, flip: true, drop: true}, catalogOnlySteps(report))
}

// An executable step without a named target fails the plan closed because a
// size check cannot answer for an unidentified table.
func TestBlockOversizedTableRequiresTargetTable(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	changes := []engine.TableChange{{
		Table: "users",
		DDL:   "ALTER TABLE public.users ADD COLUMN email text",
	}}

	_, err := blockOversizedTable(t.Context(), nil, "orders_db", report, changes, 1)
	require.Error(t, err)
	assert.EqualError(t, err, "plan report carries executable steps but names no target table")
}

func TestBlockOversizedTableKeepsFullyBlockedPlanWithoutTargetTable(t *testing.T) {
	checkTable := func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error) {
		t.Fatal("size lookup must not run without a target table")
		return preflight.PreflightedTable{}, nil
	}
	report := pgplan.NewReport(pgplan.SourceDiff)
	want := []engine.TableChange{{
		Table:         "users",
		DDL:           "ALTER TABLE public.users ADD COLUMN email text",
		ExecutionMode: engine.ExecutionModeBlocked,
		ModeReason:    "earlier gate verdict",
	}}
	changes := append([]engine.TableChange(nil), want...)

	changes, err := blockOversizedTableWithCheck(t.Context(), nil, "orders_db", report, changes, 1024, checkTable)
	require.NoError(t, err)
	assert.Equal(t, want, changes)
}

// An operational size-check failure fails the plan closed instead of leaving
// the step executable. A non-positive limit is rejected before catalog access.
func TestBlockOversizedTableFailsClosedOnCheckError(t *testing.T) {
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	changes := []engine.TableChange{{
		Table: "users",
		DDL:   "ALTER TABLE public.users ADD COLUMN email text",
	}}

	_, err := blockOversizedTable(t.Context(), nil, "orders_db", report, changes, -1)
	require.Error(t, err)
	assert.EqualError(t, err, `check size for table "users": size limit must be positive, got -1`)
}

func TestPlanRejectsInvalidInputsBeforeConnecting(t *testing.T) {
	eng := New()

	_, err := eng.Plan(t.Context(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "request is required")

	_, err = eng.Plan(t.Context(), &engine.PlanRequest{Database: "app"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DSN credentials are required")
}

// Two schema files in one namespace that declare the same table give the plan
// no single desired definition: diffing each on its own would drop from the
// live table whatever only the other file declares. The namespace planner
// fails before diffing any file, naming the table and both files.
func TestPlanSchemasRefusesTableDeclaredByTwoFiles(t *testing.T) {
	req := &engine.PlanRequest{
		Database: "orders_db",
		SchemaFiles: schema.SchemaFiles{
			"public": {Files: map[string]string{
				"users.sql":         "CREATE TABLE users (id bigint PRIMARY KEY, email text NOT NULL)",
				"users_profile.sql": "CREATE TABLE users (id bigint PRIMARY KEY, display_name text)",
			}},
		},
	}

	// The nil pool proves the refusal lands before any file is diffed.
	_, err := planSchemas(t.Context(), nil, req, DefaultNativeSafeTableSizeLimitBytes, "")
	require.Error(t, err)
	assert.EqualError(t, err, `plan PostgreSQL namespace "public": table "users" is declared by both schema files "users.sql" and "users_profile.sql". Declare each table in exactly one schema file`)
}

// Table identity follows PostgreSQL's parser: an unquoted name folds to lower
// case, so Users and users are one table, while a quoted "Users" is a
// different table. A file declaring row security names its table through the
// same admission parse, so it collides with a plain file for that table too.
func TestRefuseTableDeclaredTwice(t *testing.T) {
	tests := []struct {
		name    string
		files   map[string]string
		wantErr string
	}{
		{
			name: "different tables plan independently",
			files: map[string]string{
				"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY)",
				"users.sql":  "CREATE TABLE users (id bigint PRIMARY KEY)",
			},
		},
		{
			name: "quoted mixed-case name is a different table",
			files: map[string]string{
				"a.sql": `CREATE TABLE "Users" (id bigint PRIMARY KEY)`,
				"b.sql": "CREATE TABLE users (id bigint PRIMARY KEY)",
			},
		},
		{
			name: "unquoted names fold to the same table",
			files: map[string]string{
				"a.sql": "CREATE TABLE Users (id bigint PRIMARY KEY)",
				"b.sql": "CREATE TABLE users (id bigint PRIMARY KEY, email text)",
			},
			wantErr: `plan PostgreSQL namespace "public": table "users" is declared by both schema files "a.sql" and "b.sql". Declare each table in exactly one schema file`,
		},
		{
			name: "row security file collides with a plain file",
			files: map[string]string{
				"accounts.sql":     "CREATE TABLE accounts (id bigint PRIMARY KEY)",
				"accounts_rls.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY); ALTER TABLE accounts ENABLE ROW LEVEL SECURITY",
			},
			wantErr: `plan PostgreSQL namespace "public": table "accounts" is declared by both schema files "accounts.sql" and "accounts_rls.sql". Declare each table in exactly one schema file`,
		},
		{
			name: "unparseable file names the file",
			files: map[string]string{
				"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY",
			},
			wantErr: `public/users.sql, line 1: The parser stopped at column`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, problems, _ := parseDesiredFiles("public", tc.files)
			var err error
			if len(problems) > 0 {
				err = errors.New(engine.PlanProblemsText(problems))
			} else {
				err = refuseTableDeclaredTwice("public", parsed)
			}
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// Lifecycle controls without a PostgreSQL execution phase decline with a typed unsupported-operation error:
// PostgreSQL DDL runs each statement as a single transactional statement with
// no engine phase to pause, resume, swap, revert, or retune. The typed decline
// is what lets the durable control path resolve a request terminally instead
// of retrying a rejection forever while the schema change keeps executing.
func TestLifecycleControlsDeclineAsUnsupported(t *testing.T) {
	eng := New()

	tests := []struct {
		name string
		call func(t *testing.T) error
	}{
		{"stop", func(t *testing.T) error {
			result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}},
		{"start", func(t *testing.T) error {
			result, err := eng.Start(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}},
		{"cutover", func(t *testing.T) error {
			result, err := eng.Cutover(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}},
		{"revert", func(t *testing.T) error {
			result, err := eng.Revert(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}},
		{"skip-revert", func(t *testing.T) error {
			result, err := eng.SkipRevert(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(t)
			require.Error(t, err)
			assert.True(t, engine.IsUnsupportedOperation(err),
				"the decline must be typed so durable control consumers resolve it terminally")
		})
	}
}

// The PostgreSQL engine runs each statement in a goroutine of this process and
// claims the tracked progress before Apply returns, so it declares its work
// registration synchronous. A driver reads that declaration to decide whether
// a pending progress report about work it believes is in flight is conclusive.
func TestRegistersWorkSynchronously(t *testing.T) {
	eng := New()

	assert.True(t, eng.RegistersWorkSynchronously(),
		"the engine claims the tracked schema change before Apply returns")
	assert.True(t, engine.RegistersWorkSynchronously(eng),
		"the package helper resolves the engine's declaration")
}

// optionalCapabilityVerdicts records, per optional interface package engine
// declares, whether the PostgreSQL engine implements it. The engine capability
// mapping in docs/postgresql.md states the same verdicts in prose.
var optionalCapabilityVerdicts = map[reflect.Type]bool{
	reflect.TypeFor[engine.Drainer]():                         true,
	reflect.TypeFor[engine.ShutdownHalter]():                  true,
	reflect.TypeFor[engine.OwnedWorkHalter]():                 true,
	reflect.TypeFor[engine.SynchronousWorkRegistration]():     true,
	reflect.TypeFor[engine.DeferredCutoverSignalChecker]():    false,
	reflect.TypeFor[engine.ExternallyAuthoritativeProgress](): false,
	reflect.TypeFor[engine.CancelledArtifactReleaser]():       true,
	reflect.TypeFor[engine.FailedArtifactReleaser]():          true,
	reflect.TypeFor[engine.CancelledResumeStateReclaimer]():   false,
	reflect.TypeFor[engine.ControlResumeValidator]():          false,
	reflect.TypeFor[engine.ShardKeyedPlanning]():              false,
	reflect.TypeFor[engine.ShardSubsetApply]():                false,
	reflect.TypeFor[engine.TargetDrainer]():                   false,
	reflect.TypeFor[engine.PendingDropQuarantine]():           false,
}

// TestOptionalCapabilitySet checks the recorded verdicts against the engine's
// method set and against the optional interfaces package engine declares: a
// verdict the engine does not hold fails, and so does an optional interface
// without a verdict, so the verdict table cannot drift from package engine
// unnoticed. Whether docs/postgresql.md agrees with the verdicts is checked
// separately by TestCapabilityMappingMatchesEngine.
func TestOptionalCapabilitySet(t *testing.T) {
	inventory := enginetest.OptionalCapabilities(t)
	engineType := reflect.TypeOf(New())
	for typ, implements := range optionalCapabilityVerdicts {
		assert.True(t, inventory[typ.Name()],
			"verdict names %s, which package engine no longer declares as an optional interface", typ.Name())
		delete(inventory, typ.Name())
		assert.Equal(t, implements, engineType.Implements(typ), "PostgreSQL engine verdict for %s", typ.Name())
	}
	assert.Empty(t, inventory,
		"optional engine capabilities without a PostgreSQL verdict. Add the verdict here and its row to the capability mapping in docs/postgresql.md")
}

// TestCapabilityMappingMatchesEngine reads the engine capability mapping table
// in docs/postgresql.md and checks its verdict column against the engine: an
// optional interface's row must say "Implemented" exactly when the engine
// implements it and "Not applicable; not implemented" otherwise, and every
// method of the required engine.Engine interface must have a row. The Why and
// Where columns are prose and are not checked.
func TestCapabilityMappingMatchesEngine(t *testing.T) {
	rows := capabilityMappingRows(t)

	for typ, implements := range optionalCapabilityVerdicts {
		prefix := "engine." + typ.Name() + "."
		var matched []string
		for method, verdict := range rows {
			if strings.HasPrefix(method, prefix) {
				matched = append(matched, method)
				if implements {
					assert.True(t, strings.HasPrefix(verdict, "Implemented"),
						"docs/postgresql.md row %s says %q but the engine implements %s", method, verdict, typ.Name())
				} else {
					assert.True(t, strings.HasPrefix(verdict, "Not applicable; not implemented"),
						"docs/postgresql.md row %s says %q but the engine does not implement %s", method, verdict, typ.Name())
				}
			}
		}
		assert.NotEmpty(t, matched, "docs/postgresql.md has no capability mapping row for %s", typ.Name())
	}

	engineType := reflect.TypeFor[engine.Engine]()
	for method := range engineType.Methods() {
		method := "engine.Engine." + method.Name
		assert.Contains(t, rows, method, "docs/postgresql.md has no capability mapping row for %s", method)
	}
}

// capabilityMappingRows returns the engine capability mapping table from
// docs/postgresql.md keyed by the interface method in its first column, with
// the PostgreSQL behavior column as the value.
func capabilityMappingRows(t *testing.T) map[string]string {
	t.Helper()

	doc, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "postgresql.md"))
	require.NoError(t, err)

	rows := make(map[string]string)
	inSection := false
	for line := range strings.SplitSeq(string(doc), "\n") {
		if strings.HasPrefix(line, "## ") {
			inSection = line == "## Engine capability mapping"
			continue
		}
		if !inSection || !strings.HasPrefix(line, "| `engine.") {
			continue
		}
		cells := strings.Split(line, "|")
		require.GreaterOrEqual(t, len(cells), 4, "capability mapping row has too few columns: %s", line)
		method := strings.Trim(strings.TrimSpace(cells[1]), "`")
		rows[method] = strings.TrimSpace(cells[2])
	}
	require.NotEmpty(t, rows, "no engine capability mapping rows found in docs/postgresql.md")
	return rows
}

// A zero ceiling means unset and adopts the default, so a zero-valued client
// config preserves the stock ceiling instead of disabling the size guard.
func TestNewWithTableSizeLimitTreatsZeroAsUnset(t *testing.T) {
	assert.Equal(t, DefaultNativeSafeTableSizeLimitBytes, NewWithTableSizeLimit(0).TableSizeLimit())
	assert.Equal(t, int64(42), NewWithTableSizeLimit(42).TableSizeLimit())
}

// A baseline render never runs more introspections than the pool can hold
// connections for, and never more than the cap, whichever is smaller.
func TestBaselineIntrospectionLimitIsBoundedByPoolAndCap(t *testing.T) {
	tests := []struct {
		name     string
		maxConns int32
		want     int
	}{
		{name: "pool smaller than cap", maxConns: 2, want: 2},
		{name: "pool equal to cap", maxConns: baselineIntrospectionConcurrency, want: baselineIntrospectionConcurrency},
		{name: "pool larger than cap", maxConns: baselineIntrospectionConcurrency * 4, want: baselineIntrospectionConcurrency},
		{name: "single-connection pool", maxConns: 1, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := pgxpool.ParseConfig("postgres://baseline@localhost:1/limit_test")
			require.NoError(t, err)
			cfg.MaxConns = tt.maxConns
			cfg.MinConns = 0
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			require.NoError(t, err)
			defer pool.Close()

			assert.Equal(t, tt.want, baselineIntrospectionLimit(pool))
		})
	}
}

// A reserved schema is refused before the target is read, as a refusal the
// caller is answered with rather than an internal error to retry.
func TestPullNamespacesRejectsReservedSchema(t *testing.T) {
	_, err := pullNamespaces(t.Context(), nil, "pg_catalog")
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "a reserved schema is refused: %v", err)
	text, _ := refusal.AuthoredText()
	assert.Equal(t, `schema "pg_catalog" is reserved and cannot be pulled. Pull a schema of your own, or pull without a namespace to get every schema`, text)
}

func TestPullSchemaRequiresConfiguredCredentials(t *testing.T) {
	_, err := New().PullSchema(t.Context(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "request is required")

	_, err = New().PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DSN credentials are required")
}

// Detailed catalog detail is a MySQL feature, so a PostgreSQL pull that asks for
// it is refused with what to ask for instead.
func TestPullSchemaRejectsDetailedCatalog(t *testing.T) {
	_, err := New().PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:      "orders",
		CatalogDetail: ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_DETAILED,
	})
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "detailed catalog detail is refused, not retried: %v", err)
	text, _ := refusal.AuthoredText()
	assert.Equal(t, "PostgreSQL pulls support only basic catalog detail. Pull again with basic catalog detail, which is the default", text)
	assert.Contains(t, err.Error(), `catalog detail "PULL_CATALOG_DETAIL_DETAILED" is unsupported`, "the log keeps the requested value")
}

// PostgreSQL does not honor drop_tables, so a plan that carries the list is
// refused before the engine connects to the target, rather than planned as if
// the list were empty and the listed tables silently left in place.
func TestPlanRefusesDropTablesBeforeConnecting(t *testing.T) {
	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database:    "app",
		Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
		DropTables:  []string{"_orders_old"},
	})
	require.EqualError(t, err, `plan PostgreSQL database "app": drop_tables is supported only on MySQL, and this is a PostgreSQL target. Remove drop_tables from schemabot.yaml`)
	assert.Nil(t, result)
}

// A type change that dozens of views block still tells the operator,
// within the length every surface clamps each line of a cause to, what the
// one transaction blocks and everything to restore with each view. The
// views that read the column are counted rather than named twice, and the
// drop order, the only line whose length grows with the views, is a step of
// its own, so clamping it cuts nothing from the other steps.
func TestExecutionVerdictForManyViewsKeepsTheRecipeWithinTheClamp(t *testing.T) {
	var order []string
	for i := range 40 {
		order = append(order, fmt.Sprintf(`"reporting"."order_rollup_by_region_%02d"`, i))
	}
	d := planner.Decision{
		Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
		DependentViews:             order[30:],
		DependentViewDropOrder:     order,
		DependentMaterializedViews: order[38:],
	}
	got := executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{d}}, "public", "orders", nil)
	require.Nil(t, got.unrecognized)
	causes := presentation.InlineBlockedCauses(got.reason)
	require.Len(t, causes, 1)
	cause := causes[0]
	assert.Equal(t, `statement for table "orders" is refused: it changes the type of a column that 8 views and 2 materialized views read. Outside SchemaBot, in one transaction:`, cause.Headline)
	require.Len(t, cause.Steps, 4)
	assert.Greater(t, len(engine.BlockedCauses(got.reason)[0]), presentation.MaxBlockedCauseLen, "the drop order alone outgrows the clamp")
	assert.True(t, strings.HasPrefix(cause.Steps[0], "Drop the views, each one only after every view that reads it. The order is too long to show in full, so list which views read which before you drop or recreate anything. It begins: "+`"reporting"."order_rollup_by_region_00", then `), cause.Steps[0])
	assert.Equal(t, 1, strings.Count(cause.Steps[0], `"reporting"."order_rollup_by_region_00"`), "each view is named once")
	assert.Equal(t, "Change the column.", cause.Steps[1])
	assert.Contains(t, cause.Steps[2], `restoring the views' grants, comments, owners, `+"options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults"+`, and the materialized views' grants, comments, owners, options, and indexes.`)
	assert.Equal(t, "Commit, then plan again. The table's reads and writes wait until the commit, through the materialized views' queries.", cause.Steps[3])
}

// A drop order long enough to be clamped costs the operator only the order,
// and says before it begins that it is cut, so the operator lists the full
// dependency order before dropping or recreating anything.
// The one-transaction path drops the other blockers in a step of its own,
// and the path that moves the readers to a new column keeps the
// recreation, what to restore, and the materialized views' wait ahead of the
// order in its one-transaction step.
func TestExecutionVerdictClampsOnlyTheDropOrder(t *testing.T) {
	var order []string
	for i := range 40 {
		order = append(order, fmt.Sprintf(`"reporting"."order_rollup_by_region_%02d"`, i))
	}
	views := func(fix planner.DependentFix) planner.Decision {
		return planner.Decision{
			Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: fix,
			DependentViews:             order[30:],
			DependentViewDropOrder:     order,
			DependentMaterializedViews: order[38:],
		}
	}
	verdictSteps := func(d planner.Decision) []string {
		got := executionVerdict(pgplan.FormatVersion, "", pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{d}}, "public", "orders", nil)
		require.Nil(t, got.unrecognized)
		causes := presentation.InlineBlockedCauses(got.reason)
		require.Len(t, causes, 1)
		return causes[0].Steps
	}

	t.Run("one transaction", func(t *testing.T) {
		d := views(planner.DependentFixRecreateAroundChange)
		d.DependentPolicies = []string{`row security policy "owner_only" ON "public"."orders"`}
		steps := verdictSteps(d)
		require.Len(t, steps, 5)
		assert.True(t, strings.HasPrefix(steps[0], "Drop the views, each one only after every view that reads it. The order is too long to show in full, so list which views read which before you drop or recreate anything. It begins: "), steps[0])
		assert.Equal(t, "Drop the policy.", steps[1])
		assert.Equal(t, "Change the column.", steps[2])
	})

	t.Run("readers moved to a new column", func(t *testing.T) {
		d := views(planner.DependentFixExpandContract)
		d.DependentTriggers = []string{`trigger "audit" ON "public"."orders"`}
		steps := verdictSteps(d)
		require.Len(t, steps, 5)
		move := steps[2]
		assert.Less(t, len(move), len(strings.Join(order, ", then ")), "the step is clamped")
		assert.True(t, strings.HasPrefix(move, "Outside SchemaBot, in one transaction, drop the views and recreate them in reverse order reading the new column, restoring the views' grants,"), move)
		assert.Contains(t, move, "Readers of the materialized views wait while their query runs again before commit.")
		assert.Contains(t, move, ` Drop each view only after every view that reads it. The order is too long to show in full, so list which views read which before you drop or recreate anything. It begins: "reporting"."order_rollup_by_region_00", then `)
		assert.Equal(t, "Move the application's reads to the new column.", steps[3])
	})
}

// filePolicies declares the policies the refusal tests put in the way, as
// row security files would, and gives accounts a row security file that
// declares none of its policies. A policy on orders named tenant_only is not
// among them, and orders has no row security file.
var filePolicies = &declaredPolicies{
	policies: map[string]bool{
		`"owner_only" ON "public"."orders"`:    true,
		`"tenant_only" ON "public"."invoices"`: true,
	},
	tables: map[string]bool{`"public"."accounts"`: true},
}

// A policy in the way that no schema file manages was created outside
// SchemaBot, so the refusal says to change it there rather than in a schema
// file. A declared policy beside it keeps the advice to change its file. A
// policy on a table whose row security file leaves it out is changed in that
// file, since the file owns the table's whole policy set and the plan drops
// the policy otherwise. With views in the way too, the advice reads the same.
func TestExecutionVerdictSendsAnUndeclaredPolicyOutsideSchemaBot(t *testing.T) {
	refused := func(d planner.Decision) pgplan.Statement {
		return pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{d}}
	}
	cases := []struct {
		name     string
		decision planner.Decision
		want     []string
	}{
		{
			name: "a dropped column an undeclared policy reads",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"tenant_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policy "tenant_only" ON "public"."orders" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
			},
		},
		{
			name: "a dropped column a declared and an undeclared policy read",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`, `"tenant_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policies "owner_only" ON "public"."orders", "tenant_only" ON "public"."orders" read. First change the policy "owner_only" ON "public"."orders" in the schema file that declares it and the policy "tenant_only" ON "public"."orders" outside SchemaBot so they no longer read the column, then plan again`,
			},
		},
		{
			name: "a type change that rewrites the table under an undeclared policy and a trigger",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentPolicies: []string{`"tenant_only" ON "public"."orders"`}, DependentTriggers: []string{`"audit" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that row security policy "tenant_only" ON "public"."orders" and trigger "audit" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the policy and the trigger outside SchemaBot to read the new column.`,
				`  3. Move the application's reads to the new column.`,
				`  4. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a type change that rewrites the table under a declared and an undeclared policy",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`, `"tenant_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that row security policies "owner_only" ON "public"."orders", "tenant_only" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the policy "owner_only" ON "public"."orders" in the schema file that declares it and the policy "tenant_only" ON "public"."orders" outside SchemaBot to read the new column.`,
				`  3. Move the application's reads to the new column.`,
				`  4. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a dropped column a policy reads that its table's row security file leaves out",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"eu_only" ON "public"."accounts"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."accounts" reads. Its table's schema file also asks to drop the policy by leaving it out, so move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
			},
		},
		{
			name: "a dropped column a declared, a left-out and an undeclared policy read",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`, `"eu_only" ON "public"."accounts"`, `"tenant_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policies "owner_only" ON "public"."orders", "eu_only" ON "public"."accounts", "tenant_only" ON "public"."orders" read. First change the policy "owner_only" ON "public"."orders" in the schema file that declares it and the policy "tenant_only" ON "public"."orders" outside SchemaBot so they no longer read the column. The schema file for "public"."accounts" also asks to drop the policy "eu_only" ON "public"."accounts" by leaving it out, so move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
			},
		},
		{
			name: "views, an undeclared policy and a trigger over a retype that rewrites the table",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentViews:    []string{`"public"."totals"`},
				DependentPolicies: []string{`"tenant_only" ON "public"."orders"`},
				DependentTriggers: []string{`"audit" ON "public"."orders"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."totals", row security policy "tenant_only" ON "public"."orders", and trigger "audit" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the policy and the trigger outside SchemaBot to read the new column.`,
				`  3. Outside SchemaBot, in one transaction, drop the view and recreate it reading the new column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  4. Move the application's reads to the new column.`,
				`  5. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "views and a declared and an undeclared policy over a retype that rewrites the table",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentViews:    []string{`"public"."totals"`},
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`, `"tenant_only" ON "public"."orders"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."totals" and row security policies "owner_only" ON "public"."orders", "tenant_only" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the policy "owner_only" ON "public"."orders" in the schema file that declares it and the policy "tenant_only" ON "public"."orders" outside SchemaBot to read the new column.`,
				`  3. Outside SchemaBot, in one transaction, drop the view and recreate it reading the new column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  4. Move the application's reads to the new column.`,
				`  5. Drop the old column once nothing uses it.`,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := executionVerdict(pgplan.FormatVersion, "", refused(tc.decision), "public", "orders", filePolicies)
			assert.Equal(t, engine.ExecutionModeBlocked, got.mode)
			assert.Equal(t, tc.want, strings.Split(readableReason(got.reason), "\n"))
			assert.Nil(t, got.unrecognized)
		})
	}
}

// A column change PostgreSQL refuses because other objects read the column
// names those objects and what to do with them, so the operator does not
// have to search the catalog for what blocks the change.
func TestExecutionVerdictNamesTheObjectsThatBlockAColumnChange(t *testing.T) {
	refused := func(d planner.Decision) pgplan.Statement {
		return pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{d}}
	}
	cases := []struct {
		name     string
		decision planner.Decision
		want     []string
	}{
		{
			name:     "a view",
			decision: planner.Decision{Reason: planner.ReasonDependentView, DependentViews: []string{`"public"."order_remarks"`}},
			want: []string{
				`statement for table "orders" is refused: it changes or drops a column that view "public"."order_remarks" reads. Drop or redefine the view outside SchemaBot, then plan again`,
			},
		},
		{
			name:     "a view over a retyped column",
			decision: planner.Decision{Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange, DependentViews: []string{`"public"."order_remarks"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."order_remarks" reads. Outside SchemaBot, in one transaction:`,
				`  1. Drop the view.`,
				`  2. Change the column.`,
				`  3. Recreate the view, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  4. Commit, then plan again.`,
			},
		},
		{
			name:     "two views over a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentView, Kind: pgstatement.OpDropColumn, DependentViews: []string{`"public"."a"`, `"public"."b"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that views "public"."a", "public"."b" read. Outside SchemaBot, in one transaction:`,
				`  1. Drop the views.`,
				`  2. Recreate them so they no longer read the column, restoring the views' grants, comments, owners, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  3. Commit, then plan again.`,
			},
		},
		{
			name: "a view another view reads, and a materialized view",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentViews:             []string{`"public"."totals"`, `"public"."daily"`},
				DependentViewDropOrder:     []string{`"public"."report"`, `"public"."totals"`, `"public"."daily"`},
				DependentMaterializedViews: []string{`"public"."daily"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that a view and a materialized view read. Outside SchemaBot, in one transaction:`,
				`  1. Drop the views in this order: "public"."report", then "public"."totals", then "public"."daily".`,
				`  2. Change the column.`,
				`  3. Recreate the views in reverse order, restoring the views' grants, comments, owners, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults, and the materialized view's grants, comment, owner, options, and indexes. Readers of the materialized view wait while its query runs again before commit.`,
				`  4. Commit, then plan again. The table's reads and writes wait until the commit, through the materialized view's query.`,
			},
		},
		{
			name:     "a view over a retype that rewrites the table",
			decision: planner.Decision{Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract, DependentViews: []string{`"public"."order_remarks"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."order_remarks" reads and rewrites the table, which SchemaBot cannot run yet. Move its reader to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Outside SchemaBot, in one transaction, drop the view and recreate it reading the new column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  3. Move the application's reads to the new column.`,
				`  4. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a view, a policy, and a generated column over a retyped column",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentViews:            []string{`"public"."order_remarks"`},
				DependentPolicies:         []string{`"owner_only" ON "public"."orders"`},
				DependentGeneratedColumns: []string{`"public"."orders"."total"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."order_remarks", row security policy "owner_only" ON "public"."orders", and generated column "public"."orders"."total" read. Outside SchemaBot, in one transaction:`,
				`  1. Drop the view.`,
				`  2. Drop the policy and the generated column.`,
				`  3. Change the column.`,
				`  4. Recreate the policy and the generated column, then the view last, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  5. Commit, then plan again. The table's reads and writes wait until the commit, through a rewrite when a generated column added back is stored.`,
			},
		},
		{
			name: "views and a trigger over a retype that rewrites the table",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentViews:             []string{`"public"."totals"`, `"public"."daily"`},
				DependentMaterializedViews: []string{`"public"."daily"`},
				DependentTriggers:          []string{`"audit" ON "public"."orders"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."totals", materialized view "public"."daily", and trigger "audit" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the trigger outside SchemaBot to read the new column.`,
				`  3. Outside SchemaBot, in one transaction, drop the view and the materialized view and recreate them reading the new column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults, and the materialized view's grants, comment, owner, options, and indexes. Readers of the materialized view wait while its query runs again before commit.`,
				`  4. Move the application's reads to the new column.`,
				`  5. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a view another view reads, and a policy, over a retyped column",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentViews:         []string{`"public"."totals"`},
				DependentViewDropOrder: []string{`"public"."report"`, `"public"."totals"`},
				DependentPolicies:      []string{`"owner_only" ON "public"."orders"`},
			},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that a view and row security policy "owner_only" ON "public"."orders" read. Outside SchemaBot, in one transaction:`,
				`  1. Drop the views in this order: "public"."report", then "public"."totals".`,
				`  2. Drop the policy.`,
				`  3. Change the column.`,
				`  4. Recreate the policy, then the views last in reverse order, restoring the views' grants, comments, owners, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  5. Commit, then plan again.`,
			},
		},
		{
			name: "a view over a dropped column that a materialized view reads too",
			decision: planner.Decision{
				Reason: planner.ReasonDependentView, Kind: pgstatement.OpDropColumn,
				DependentViews:             []string{`"public"."totals"`, `"public"."daily"`},
				DependentMaterializedViews: []string{`"public"."daily"`},
			},
			want: []string{
				`statement for table "orders" is refused: it drops a column that view "public"."totals" and materialized view "public"."daily" read. Outside SchemaBot, in one transaction:`,
				`  1. Drop the view and the materialized view.`,
				`  2. Recreate them so they no longer read the column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults, and the materialized view's grants, comment, owner, options, and indexes. Readers of the materialized view wait while its query runs again before commit.`,
				`  3. Commit, then plan again.`,
			},
		},
		{
			name:     "two views",
			decision: planner.Decision{Reason: planner.ReasonDependentView, DependentViews: []string{`"public"."a"`, `"public"."b"`}},
			want: []string{
				`statement for table "orders" is refused: it changes or drops a column that views "public"."a", "public"."b" read. Drop or redefine the views outside SchemaBot, then plan again`,
			},
		},
		{
			name: "a policy on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policy "owner_only" ON "public"."orders" reads. First change the policy in the schema file that declares it so it no longer reads the column, then plan again`,
			},
		},
		{
			name: "a policy on a type change that runs in place",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that row security policy "owner_only" ON "public"."orders" reads, which SchemaBot cannot run yet. The change does not rewrite the table, so make it outside SchemaBot, through a separately reviewed process, in one transaction that never leaves the table without it:`,
				`  1. Drop the policy.`,
				`  2. Change the column.`,
				`  3. Recreate the policy.`,
				`  4. Commit, then plan again.`,
			},
		},
		{
			name: "a policy and a trigger on a type change that rewrites the table",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}, DependentTriggers: []string{`"audit" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that row security policy "owner_only" ON "public"."orders" and trigger "audit" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the policy in the schema file that declares it and the trigger outside SchemaBot to read the new column.`,
				`  3. Move the application's reads to the new column.`,
				`  4. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a trigger on a type change that rewrites the table",
			decision: planner.Decision{Reason: planner.ReasonDependentTrigger, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentTriggers: []string{`"audit" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that trigger "audit" ON "public"."orders" reads and rewrites the table, which SchemaBot cannot run yet. Move its reader to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the trigger outside SchemaBot to read the new column.`,
				`  3. Move the application's reads to the new column.`,
				`  4. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "two triggers on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentTrigger, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentTriggers: []string{`"audit" ON "public"."orders"`, `"stamp" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that triggers "audit" ON "public"."orders", "stamp" ON "public"."orders" read. First change the triggers outside SchemaBot so they no longer read the column, then plan again`,
			},
		},
		{
			name: "a rule on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentRule, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentRules: []string{`"soft_delete" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that rule "soft_delete" ON "public"."orders" reads. First change the rule outside SchemaBot so it no longer reads the column, then plan again`,
			},
		},
		{
			name: "a rule on a type change that runs in place",
			decision: planner.Decision{Reason: planner.ReasonDependentRule, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentRules: []string{`"soft_delete" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that rule "soft_delete" ON "public"."orders" reads, which SchemaBot cannot run yet. The change does not rewrite the table, so make it outside SchemaBot, through a separately reviewed process, in one transaction that never leaves the table without it:`,
				`  1. Drop the rule.`,
				`  2. Change the column.`,
				`  3. Recreate the rule.`,
				`  4. Set each recreated rule back to the firing mode it had (disabled, replica or always) with ALTER TABLE, since a recreated one fires in the default mode.`,
				`  5. Commit, then plan again.`,
			},
		},
		{
			name: "a policy, a trigger, and a rule on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}, DependentTriggers: []string{`"audit" ON "public"."orders"`}, DependentRules: []string{`"soft_delete" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policy "owner_only" ON "public"."orders", trigger "audit" ON "public"."orders", and rule "soft_delete" ON "public"."orders" read. First change the policy in the schema file that declares it and the trigger and the rule outside SchemaBot so they no longer read the column, then plan again`,
			},
		},
		{
			name: "a view and a rule over a retype that rewrites the table",
			decision: planner.Decision{Reason: planner.ReasonDependentView, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentViews: []string{`"public"."order_remarks"`}, DependentRules: []string{`"soft_delete" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that view "public"."order_remarks" and rule "soft_delete" ON "public"."orders" read and rewrites the table, which SchemaBot cannot run yet. Move its readers to a new column, one change per step:`,
				`  1. Add a column of the new type, and have the application write to both while you backfill it.`,
				`  2. Change the rule outside SchemaBot to read the new column.`,
				`  3. Outside SchemaBot, in one transaction, drop the view and recreate it reading the new column, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.`,
				`  4. Move the application's reads to the new column.`,
				`  5. Drop the old column once nothing uses it.`,
			},
		},
		{
			name: "a policy and a trigger on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}, DependentTriggers: []string{`"audit" ON "public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policy "owner_only" ON "public"."orders" and trigger "audit" ON "public"."orders" read. First change the policy in the schema file that declares it and the trigger outside SchemaBot so they no longer read the column, then plan again`,
			},
		},
		{
			name: "two policies on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`, `"tenant_only" ON "public"."invoices"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that row security policies "owner_only" ON "public"."orders", "tenant_only" ON "public"."invoices" read. First change the policies in the schema files that declare them so they no longer read the column, then plan again`,
			},
		},
		{
			name: "a generated column on a type change",
			decision: planner.Decision{Reason: planner.ReasonDependentGeneratedColumn, Kind: pgstatement.OpAlterColumnType,
				DependentGeneratedColumns: []string{`"public"."orders"."total"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that generated column "public"."orders"."total" reads, which SchemaBot cannot run yet. To keep it, make the change outside SchemaBot, through a separately reviewed process, in one transaction:`,
				`  1. Drop the generated column.`,
				`  2. Change the column.`,
				`  3. Add the generated column back.`,
				`  4. Commit, then plan again. The table's reads and writes wait until the commit, through a rewrite of the table when a generated column added back is stored.`,
			},
		},
		{
			name: "a policy and a generated column on a type change that rewrites the table",
			decision: planner.Decision{Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixExpandContract,
				DependentPolicies: []string{`"owner_only" ON "public"."orders"`}, DependentGeneratedColumns: []string{`"public"."orders"."total"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that row security policy "owner_only" ON "public"."orders" and generated column "public"."orders"."total" read, which SchemaBot cannot run yet. To keep them, make the change outside SchemaBot, through a separately reviewed process, in one transaction:`,
				`  1. Drop the policy and the generated column.`,
				`  2. Change the column.`,
				`  3. Recreate the policy and the generated column.`,
				`  4. Commit, then plan again. The table's reads and writes wait until the commit, through the table's rewrite.`,
			},
		},
		{
			name: "a trigger and two generated columns on a type change that runs in place",
			decision: planner.Decision{Reason: planner.ReasonDependentTrigger, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFixRecreateAroundChange,
				DependentTriggers: []string{`"audit" ON "public"."orders"`}, DependentGeneratedColumns: []string{`"public"."orders"."net"`, `"public"."orders"."total"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that trigger "audit" ON "public"."orders" and generated columns "public"."orders"."net", "public"."orders"."total" read, which SchemaBot cannot run yet. To keep them, make the change outside SchemaBot, through a separately reviewed process, in one transaction:`,
				`  1. Drop the trigger and the generated columns.`,
				`  2. Change the column.`,
				`  3. Recreate the trigger and the generated columns.`,
				`  4. Set each recreated trigger back to the firing mode it had (disabled, replica or always) with ALTER TABLE, since a recreated one fires in the default mode.`,
				`  5. Commit, then plan again. The table's reads and writes wait until the commit, through a rewrite of the table when a generated column added back is stored.`,
			},
		},
		{
			name: "a generated column on a change of no named kind",
			decision: planner.Decision{Reason: planner.ReasonDependentGeneratedColumn,
				DependentGeneratedColumns: []string{`"public"."orders"."total"`}},
			want: []string{
				`statement for table "orders" is refused: it changes or drops a column that generated column "public"."orders"."total" reads, which SchemaBot cannot run yet. Make the change outside SchemaBot through a separately reviewed process, then plan again`,
			},
		},
		{
			name: "a generated column on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentGeneratedColumn, Kind: pgstatement.OpDropColumn,
				DependentGeneratedColumns: []string{`"public"."orders"."total"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that generated column "public"."orders"."total" reads. If it should go too, remove it from the file and apply that first, or to keep it, make the change outside SchemaBot through a separately reviewed process, then plan again`,
			},
		},
		{
			name: "a publication on a dropped column",
			decision: planner.Decision{Reason: planner.ReasonDependentPublication, Kind: pgstatement.OpDropColumn,
				DependentPublications: []string{`"orders_feed"`}},
			want: []string{
				`statement for table "orders" is refused: it drops a column that publication "orders_feed" names in a column list or row filter, which PostgreSQL refuses. Take the column out of the publication's column list and row filter outside SchemaBot with ALTER PUBLICATION ... SET TABLE, then plan again`,
			},
		},
		{
			name: "two publications on a type change",
			decision: planner.Decision{Reason: planner.ReasonDependentPublication, Kind: pgstatement.OpAlterColumnType,
				DependentPublications: []string{`"orders_feed"`, `"search_feed"`}},
			want: []string{
				`statement for table "orders" is refused: it changes the type of a column that publications "orders_feed", "search_feed" name in a column list or row filter, which PostgreSQL refuses:`,
				`  1. Take the column out of each publication's column list and row filter outside SchemaBot with ALTER PUBLICATION ... SET TABLE.`,
				`  2. Plan and apply this change.`,
				`  3. Put the column back. Until it is back, subscribers do not receive the column, or receive rows the row filter would have held back.`,
			},
		},
		{
			name:     "a partition key",
			decision: planner.Decision{Reason: planner.ReasonPartitionKey, PartitionKeyTables: []string{`"public"."orders"`}},
			want: []string{
				`statement for table "orders" is refused: it changes or drops a column in the partition key of "public"."orders", which PostgreSQL never allows. Create a new partitioned table with the new key and move the rows into it, then plan again`,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := executionVerdict(pgplan.FormatVersion, "", refused(tc.decision), "public", "orders", filePolicies)
			assert.Equal(t, engine.ExecutionModeBlocked, got.mode)
			assert.Equal(t, tc.want, strings.Split(readableReason(got.reason), "\n"))
			assert.Nil(t, got.unrecognized)
		})
	}
}

// A manual path past the objects in the way that this build has no sentence
// for renders the generic refusal and reports the path as planner
// vocabulary that moved, so the server log names it with the plan's
// identifiers; a dependent beside it that renders does not hide that.
func TestExecutionVerdictReportsADependentFixWithNoSentence(t *testing.T) {
	for name, d := range map[string]planner.Decision{
		"a policy": {Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFix("a-later-path"),
			DependentPolicies: []string{`"owner_only" ON "public"."orders"`}, DependentViews: []string{`"public"."order_remarks"`}},
		"a trigger and a generated column": {Reason: planner.ReasonDependentTrigger, Kind: pgstatement.OpAlterColumnType, DependentFix: planner.DependentFix("a-later-path"),
			DependentTriggers: []string{`"audit" ON "public"."orders"`}, DependentGeneratedColumns: []string{`"public"."orders"."total"`}},
	} {
		t.Run(name, func(t *testing.T) {
			st := pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{d}}
			assert.Equal(t, stepVerdict{
				mode:         engine.ExecutionModeBlocked,
				reason:       `statement for table "orders" is refused: it cannot be executed safely as written. Ask whoever runs SchemaBot to check its server log for why`,
				unrecognized: &unrecognizedPlannerVocabulary{kind: "dependent_fix", value: "a-later-path"},
			}, executionVerdict(pgplan.FormatVersion, "", st, "public", "orders", nil))
		})
	}
}

// A step the planner proved touches only the catalog is labelled so on the
// plan, whatever the table's size; an unproven step and a blocked one are
// not, since only a step that runs has a cost for the reviewer to weigh.
func TestTableChangesLabelsProvenCatalogOnlySteps(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "users"
	report.TableExists = &exists
	native := func(sql string, proven bool) pgplan.Statement {
		return pgplan.Statement{
			SQL:         sql,
			Route:       planner.RouteNative,
			Backend:     router.BackendNative,
			Disposition: router.DispositionExecute,
			ExecSQL:     []string{sql},
			Decisions:   []planner.Decision{{ProvenCatalogOnly: proven}},
		}
	}
	report.Statements = []pgplan.Statement{
		native("ALTER TABLE public.users ALTER COLUMN note SET DEFAULT ''", true),
		native("ALTER TABLE public.users ALTER COLUMN note TYPE varchar(20)", false),
		{
			SQL:         "ALTER TABLE public.users ALTER COLUMN age SET DEFAULT 0",
			Disposition: router.DispositionRefuse,
			Decisions:   []planner.Decision{{ProvenCatalogOnly: true}},
		},
		{
			SQL:         "ALTER TABLE public.users ADD CONSTRAINT age_set CHECK (age > 0)",
			Route:       planner.RouteNative,
			Backend:     router.BackendNative,
			Disposition: router.DispositionExecute,
			ExecSQL: []string{
				"ALTER TABLE public.users ADD CONSTRAINT age_set CHECK (age > 0) NOT VALID",
				"ALTER TABLE public.users VALIDATE CONSTRAINT age_set",
			},
			Decisions: []planner.Decision{{CatalogOnlySteps: []string{
				"ALTER TABLE public.users ADD CONSTRAINT age_set CHECK (age > 0) NOT VALID",
			}}},
		},
	}

	changes, _, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 5)
	assert.True(t, changes[3].CatalogOnly, "the NOT VALID step of a safer sequence is catalog-only")
	assert.False(t, changes[4].CatalogOnly, "the step that validates every row is not")
	assert.True(t, changes[0].CatalogOnly, "proven and executable")
	assert.False(t, changes[1].CatalogOnly, "unproven")
	assert.Equal(t, engine.ExecutionModeBlocked, changes[2].ExecutionMode)
	assert.False(t, changes[2].CatalogOnly, "blocked steps carry no cost label")
}

// A step proven catalog-only that a later gate blocks, such as a missing
// grant, is not reported catalog-only: a blocked change runs nowhere. A
// step that still runs keeps the field.
func TestUnlabelBlockedChangesClearsOnlyBlockedSteps(t *testing.T) {
	changes := []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{
		{Table: "users", DDL: "ALTER TABLE public.users ADD COLUMN note text", CatalogOnly: true},
		{Table: "orders", DDL: "ALTER TABLE public.orders ADD COLUMN note text", CatalogOnly: true, ExecutionMode: engine.ExecutionModeBlocked},
	}}}

	unlabelBlockedChanges(changes)

	assert.True(t, changes[0].TableChanges[0].CatalogOnly)
	assert.False(t, changes[0].TableChanges[1].CatalogOnly)
	assert.Equal(t, engine.ExecutionModeBlocked, changes[0].TableChanges[1].ExecutionMode)
}

// A policy on a table of a planned namespace that no schema file declares
// goes with that table, which the same plan drops. The refusal says to apply
// that drop first in a pull request of its own, never to change the policy
// outside SchemaBot, and names it beside a policy its row security file
// leaves out, whose drop goes in the same pull request. A policy on a table
// the plan does not drop, because no planned namespace holds it, the config
// withholds it, it is an archive, or it is not a live table the drop planner
// manages, such as a partition, or the plan blocks its drop, is still changed
// outside SchemaBot.
func TestExecutionVerdictSendsAPolicyOnADroppedTableToThatDrop(t *testing.T) {
	ignored, err := engine.NewIgnoredTables([]string{"kept_regions"})
	require.NoError(t, err)
	policies := newDeclaredPolicies()
	for _, table := range []string{"orders", "regions", "kept_regions", "invoices_archive_2025"} {
		policies.liveTable("public", table, ignored, false)
	}
	policies.liveTable("public", "invoices", ignored, true)
	policies.declareTable("public", "orders")
	policies.add("public", "orders", []string{"owner_only"})
	policies.declareTable("public", "accounts")
	policies.add("public", "accounts", nil)
	dropColumn := func(dependents ...string) pgplan.Statement {
		return pgplan.Statement{Disposition: router.DispositionRefuse, Decisions: []planner.Decision{{
			Reason: planner.ReasonDependentPolicy, Kind: pgstatement.OpDropColumn, DependentFix: planner.DependentFixRewriteDependents,
			DependentPolicies: dependents,
		}}}
	}
	cases := []struct {
		name      string
		statement pgplan.Statement
		want      string
	}{
		{
			name:      "a policy on a table no file declares",
			statement: dropColumn(`"eu_only" ON "public"."regions"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."regions" reads. No schema file declares "public"."regions", which holds the policy, so this change drops it too. Move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name:      "beside a declared policy",
			statement: dropColumn(`"owner_only" ON "public"."orders"`, `"eu_only" ON "public"."regions"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policies "owner_only" ON "public"."orders", "eu_only" ON "public"."regions" read. First change the policy in the schema file that declares it so it no longer reads the column. No schema file declares "public"."regions", which holds the policy "eu_only" ON "public"."regions", so this change drops it too. Move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name:      "beside a policy its table's row security file leaves out",
			statement: dropColumn(`"tenant_only" ON "public"."accounts"`, `"eu_only" ON "public"."regions"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policies "tenant_only" ON "public"."accounts", "eu_only" ON "public"."regions" read. The schema file for "public"."accounts" also asks to drop the policy "tenant_only" ON "public"."accounts" by leaving it out, and no schema file declares "public"."regions", which holds the policy "eu_only" ON "public"."regions", so this change drops it too. Move both drops to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name:      "a policy on an archive table no file declares",
			statement: dropColumn(`"eu_only" ON "public"."invoices_archive_2025"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices_archive_2025" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
		{
			name:      "a policy on a table that is not a live table the plan manages",
			statement: dropColumn(`"eu_only" ON "public"."regions_2026_q1"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."regions_2026_q1" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
		{
			name:      "a policy on a table in a namespace the plan does not cover",
			statement: dropColumn(`"eu_only" ON "audit"."regions"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "audit"."regions" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
		{
			name:      "a policy on a table no file declares whose drop the plan blocks",
			statement: dropColumn(`"eu_only" ON "public"."invoices"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
		{
			name:      "a policy on a table the config withholds",
			statement: dropColumn(`"eu_only" ON "public"."kept_regions"`),
			want:      `statement for table "orders" is refused: it drops a column that row security policy "eu_only" ON "public"."kept_regions" reads. First change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := executionVerdict(pgplan.FormatVersion, "", tc.statement, "public", "orders", policies)
			assert.Equal(t, engine.ExecutionModeBlocked, got.mode)
			assert.Equal(t, tc.want, readableReason(got.reason))
			assert.Nil(t, got.unrecognized)
		})
	}
}

// An undeclared table whose name marks it as an archive by year, month or day is
// kept, while a near miss is dropped like any other table no schema file
// declares. SchemaBot takes the convention from Spirit, so a Spirit release that
// widens or narrows it fails here rather than silently changing which tables a
// plan drops.
func TestUndeclaredTableKeptByArchiveNaming(t *testing.T) {
	for name, want := range map[string]undeclaredTableKeep{
		"orders_archive_2024":         undeclaredTableArchived,
		"orders_archive_2024_06":      undeclaredTableArchived,
		"orders_archive_2024_06_30":   undeclaredTableArchived,
		"orders_archive":              undeclaredTableDropped,
		"orders_archive_24":           undeclaredTableDropped,
		"orders_ARCHIVE_2024":         undeclaredTableDropped,
		"orders_archive_2024_6":       undeclaredTableDropped,
		"orders_archive_2024_06_30_1": undeclaredTableDropped,
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, want, undeclaredTableKept(name, engine.IgnoredTables{}))
		})
	}
}
