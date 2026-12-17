package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// TestClassifyRefusal pins the boundary between permanent refusals (retrying
// cannot succeed until the plan, target, or provisioning changes) and
// operational failures (retry may succeed). Lock-budget exhaustion sits on
// the operational side: the statement is native-safe and only lost a bounded
// race with concurrent lock holders.
func TestClassifyRefusal(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantReason    string
		wantDetail    []string
		wantNotDetail []string
	}{
		{
			name: "privilege error is a refusal with provisioning detail",
			err: fmt.Errorf("check privileges: %w", &preflight.PrivilegeError{
				Tier:  preflight.TierAlterInPlace,
				Check: "pg_has_role(limited, app_owner, 'USAGE')",
				Grant: `GRANT "app_owner" TO "limited" WITH INHERIT TRUE`,
				Hint:  "Membership must be inheritable",
			}),
			wantReason: "insufficient-privileges",
			wantDetail: []string{
				"in-place changes that need ownership",
				`table "users"`,
				`GRANT "app_owner" TO "limited" WITH INHERIT TRUE`,
				"Membership must be inheritable",
			},
		},
		{
			name: "database-sourced identifiers are sanitized for Markdown",
			err: fmt.Errorf("check privileges: %w", &preflight.PrivilegeError{
				Tier:  preflight.TierAlterInPlace,
				Check: "pg_has_role(evil\nrole, app|owner, 'USAGE')",
				Grant: "GRANT \"app|owner\" TO \"evil\nrole\"",
				Hint:  "membership\tmust be inheritable",
			}),
			wantReason: "insufficient-privileges",
			wantDetail: []string{
				`GRANT "app/owner" TO "evil role"`,
				"Membership must be inheritable",
			},
		},
		{
			name: "create-tier privilege refusal names the schema, not the absent table",
			err: fmt.Errorf("check creation access: %w", &preflight.PrivilegeError{
				Tier:  preflight.TierCreateTable,
				Check: "has_schema_privilege(limited, 'public', 'CREATE')",
				Grant: `GRANT CREATE ON SCHEMA "public" TO "limited"`,
			}),
			wantReason: "insufficient-privileges",
			wantDetail: []string{
				`in the schema that would hold table "users"`,
				`GRANT CREATE ON SCHEMA "public" TO "limited"`,
			},
			wantNotDetail: []string{`on table "users"`},
		},
		{
			name:       "IF NOT EXISTS create is a refusal that names the clause",
			err:        fmt.Errorf("execute PostgreSQL CREATE TABLE %q: %w", "users", executor.ErrIfNotExistsUnsupported),
			wantReason: "unsupported-create-step",
			wantDetail: []string{"IF NOT EXISTS", "Drop the clause"},
		},
		{
			name:       "create collision is a refusal whoever took the name first",
			err:        fmt.Errorf("execute: %w", executor.ErrCreateCollision),
			wantReason: "create-collision",
			wantDetail: []string{"(table, view, index, or sequence)", ui.CapitalizeFirst(createCollisionRemedy)},
		},
		{
			name: "create collision identifies the failed sequence step",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 2, Total: 3, Err: executor.ErrCreateCollision,
			}),
			wantReason:    "create-collision",
			wantDetail:    []string{`for "users"`, "Step 2 of 3 failed after the CREATE TABLE committed", ui.CapitalizeFirst(createCollisionRemedy)},
			wantNotDetail: []string{replanRemedy},
		},
		{
			name: "single-statement refusal omits sequence position",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 1, Err: executor.ErrCreateCollision,
			}),
			wantReason:    "create-collision",
			wantDetail:    []string{"already occupied"},
			wantNotDetail: []string{"step 1 of 1"},
		},
		{
			name: "create name mismatch names the relations and leaves the table standing",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 3, Err: &executor.CreateNameMismatchError{
					Schema: "public", Table: "users",
					Missing:   []string{"users_pkey", "users_id_seq"},
					Unclaimed: []string{"users_pkey1", "users_id_seq1"},
				},
			}),
			wantReason: "create-name-mismatch",
			wantDetail: []string{
				`the CREATE TABLE for "users" committed`,
				`"users_pkey", "users_id_seq"`,
				`owns "users_pkey1", "users_id_seq1" instead`,
				"Step 1 of 3 failed",
				"Free the first-choice name and rename the owned relation to it, or drop the table, then re-plan against the current schema",
			},
			wantNotDetail: []string{"after the CREATE TABLE committed"},
		},
		{
			name: "create name mismatch identifiers are sanitized for Markdown",
			err: &executor.CreateNameMismatchError{
				Schema: "public", Table: "users",
				Missing:   []string{"users|pkey"},
				Unclaimed: []string{"users\npkey1"},
			},
			wantReason:    "create-name-mismatch",
			wantDetail:    []string{`"users/pkey"`, `U&"users\000apkey1"`},
			wantNotDetail: []string{"|", "\n"},
		},
		{
			name:       "bare create name mismatch code still refuses",
			err:        fmt.Errorf("execute: %w", executor.ErrCreateNameMismatch),
			wantReason: "create-name-mismatch",
			wantDetail: []string{`the CREATE TABLE for "users" committed but the table does not own a name the schema file claims`, ui.CapitalizeFirst(createNameMismatchRemedy)},
		},
		{
			name:       "an application object in an extension schema refuses the create",
			err:        fmt.Errorf("execute: %w", &schemadiff.NonExtensionObjectError{Schema: "extensions", Object: "function make_id()"}),
			wantReason: "non-extension-object",
			wantDetail: []string{
				`table "users" uses function make_id() in extension schema "extensions", which no extension installs`,
				"Move the object out of that schema, or stop listing the schema as an extension schema, then re-plan against the current schema",
			},
		},
		{
			name:       "create owner mismatch leaves the committed table untouched",
			err:        &executor.CreateOwnerMismatchError{Expected: "app_owner", Actual: "engine"},
			wantReason: "create-owner-mismatch",
			wantDetail: []string{`the CREATE TABLE for "users" committed with owner "engine" instead of "app_owner"`, "Nothing was repaired"},
		},
		{
			name:       "unverified create owner leaves the committed table untouched",
			err:        fmt.Errorf("read owner: %w", executor.ErrCreateOwnerUnverified),
			wantReason: "create-owner-unverified",
			wantDetail: []string{`the CREATE TABLE for "users" committed`, "owner could not be read back", "Nothing was repaired"},
		},
		{
			name:       "a configured owner the target has no role for blocks the create before anything runs",
			err:        fmt.Errorf("verify creation access: %w: create owner role \"app_ownr\" does not exist", preflight.ErrCreateOwnerNotFound),
			wantReason: "insufficient-privileges",
			wantDetail: []string{
				`the configured table owner for "users" is not a role on the target`,
				"Create the role or correct the target's table_owner, then re-plan",
			},
			wantNotDetail: []string{"GRANT", "engine role lacks access"},
		},
		{
			name: "unverified create names refuse because a retry collides with the committed table",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 2, Err: fmt.Errorf("%w: %w", executor.ErrCreateNamesUnverified, context.Canceled),
			}),
			wantReason: "create-names-unverified",
			wantDetail: []string{
				`the CREATE TABLE for "users" committed`,
				"could not be read",
				"Step 1 of 2 failed",
				"Compare the table's constraint-index and sequence names against the schema file, then " + replanRemedy,
			},
			wantNotDetail: []string{context.Canceled.Error()},
		},
		{
			name: "unverified create names keep their verdict when the read-back found no table at the name",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 2, Err: fmt.Errorf("%w: public.users: %w", executor.ErrCreateNamesUnverified,
					fmt.Errorf("%w: public.users", preflight.ErrTableNotFound)),
			}),
			wantReason:    "create-names-unverified",
			wantDetail:    []string{`the CREATE TABLE for "users" committed`, "could not be read"},
			wantNotDetail: []string{"does not exist on the target"},
		},
		{
			name: "unverified create names keep their verdict when the read-back found a non-table at the name",
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 2, Err: fmt.Errorf("%w: public.users: %w", executor.ErrCreateNamesUnverified,
					fmt.Errorf("%w: public.users has relkind %q", preflight.ErrNotTable, "v")),
			}),
			wantReason:    "create-names-unverified",
			wantDetail:    []string{`the CREATE TABLE for "users" committed`, "could not be read"},
			wantNotDetail: []string{"is not an ordinary or partitioned table"},
		},
		{
			name: "create name mismatch with nothing owned unclaimed omits the owned clause",
			err: &executor.CreateNameMismatchError{
				Schema: "public", Table: "users",
				Missing: []string{"users_pkey"},
			},
			wantReason:    "create-name-mismatch",
			wantDetail:    []string{`does not own "users_pkey" the schema file claims`, ui.CapitalizeFirst(createNameMismatchRemedy)},
			wantNotDetail: []string{"instead", "no name"},
		},
		{
			name: "create name mismatch enumerates the prefix of a wide table's names that fits and counts the rest",
			err: &executor.CreateNameMismatchError{
				Schema: "public", Table: "users",
				Missing:   []string{"users_a_key", "users_b_key", "users_c_key", "users_d_key", "users_e_key"},
				Unclaimed: []string{"users_a_key1", "users_b_key1", "users_c_key1", "users_d_key1", "users_e_key1"},
			},
			wantReason: "create-name-mismatch",
			wantDetail: []string{
				`does not own "users_a_key", "users_b_key", "users_c_key", and 2 more the schema file claims`,
				`owns "users_a_key1", "users_b_key1", and 3 more instead`,
			},
			wantNotDetail: []string{"users_d_key", "users_c_key1"},
		},
		{
			name: "create name mismatch names the one long name that fits and counts the rest",
			err: &executor.CreateNameMismatchError{
				Schema: "public", Table: "users",
				Missing:   []string{strings.Repeat("m", 63), strings.Repeat("n", 63)},
				Unclaimed: []string{strings.Repeat("o", 63)},
			},
			wantReason:    "create-name-mismatch",
			wantDetail:    []string{`does not own "` + strings.Repeat("m", 63) + `", and 1 more the schema file claims. It owns 1 name instead`},
			wantNotDetail: []string{`"nnn`, `"ooo`},
		},
		{
			name:       "invariant violation fails closed as a refusal",
			err:        fmt.Errorf("execute: %w", executor.ErrInvariantViolation),
			wantReason: "engine-invariant-violation",
			wantDetail: []string{"Inspect the target and server logs"},
		},
		{
			name: "external cancellation is operational",
			err:  fmt.Errorf("execute: %w", executor.ErrCancelledExternally),
		},
		{
			name: "the caller's own cancellation is operational",
			err:  fmt.Errorf("execute: %w", executor.ErrCancelledByCaller),
		},
		{
			name: "invalid index on another table is a refusal that renders the typed advice",
			err: fmt.Errorf("execute: %w", &executor.InvalidIndexError{
				Schema:  "public",
				Index:   "users_ref_idx",
				Table:   "shipments",
				Cleanup: executor.ErrInvalidIndexOnOtherTable,
			}),
			wantReason:    "invalid-index-occupied",
			wantDetail:    []string{`"public"."users_ref_idx"`, `"shipments"`, "re-plan"},
			wantNotDetail: []string{"retry removes it"},
		},
		{
			name: "non-droppable invalid index is a refusal even when it wraps a statement-budget cause",
			err: fmt.Errorf("execute: %w", &executor.InvalidIndexError{
				Schema:  "public",
				Index:   "users_pkey",
				Table:   "users",
				Build:   &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second},
				Cleanup: executor.ErrInvalidIndexNotDroppable,
			}),
			wantReason:    "invalid-index-occupied",
			wantDetail:    []string{`"public"."users_pkey"`, "constraint's index", "operator must resolve"},
			wantNotDetail: []string{"budget", "retry removes it"},
		},
		{
			name: "abandoned invalid index is operational",
			err: fmt.Errorf("execute: %w", &executor.InvalidIndexError{
				Schema: "public", Index: "users_ref_idx", Table: "users",
				Cleanup: executor.ErrAbandonedInvalidIndex,
			}),
		},
		{
			name: "partitioned-parent admission refusal renders the typed sentence",
			err: fmt.Errorf("admit statement for partitioned PostgreSQL table %q: %w", "users",
				&preflight.UnsupportedPartitionedParentError{Cause: preflight.PartitionCauseConcurrentIndexBuild}),
			wantReason: "unsupported-partitioned-parent",
			wantDetail: []string{"cannot build parent-level indexes concurrently"},
		},
		{
			name:       "statement budget exhaustion is a refusal",
			err:        fmt.Errorf("execute: %w", &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second}),
			wantReason: "not-native-safe-budget-exceeded",
		},
		{
			name: "concurrent build that ran past its bound and left nothing is a refusal naming the option",
			err: fmt.Errorf("build PostgreSQL index concurrently on table %q: %w", "users",
				nameConcurrentIndexBound(&executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour}, 36*time.Hour, 36*time.Hour)),
			wantReason:    "concurrent-index-bound-exceeded",
			wantDetail:    []string{"ran past postgres.concurrent_index_max_duration (36h0m0s)", "Raise postgres.concurrent_index_max_duration and re-run"},
			wantNotDetail: []string{"statement budget", replanRemedy},
		},
		{
			name: "bound ending the executor's catalog reads ahead of the build is the same refusal",
			err: fmt.Errorf("build PostgreSQL index concurrently on table %q: %w", "users",
				nameConcurrentIndexBound(fmt.Errorf("resolve target: %w", &pgconn.PgError{Code: sqlstateQueryCanceled}),
					36*time.Hour, 36*time.Hour+time.Second)),
			wantReason:    "concurrent-index-bound-exceeded",
			wantDetail:    []string{"ran past postgres.concurrent_index_max_duration (36h0m0s)", "Raise postgres.concurrent_index_max_duration and re-run"},
			wantNotDetail: []string{"statement budget", replanRemedy},
		},
		{
			name: "validation that ran past its bound is a refusal naming the option and what stays live",
			err: fmt.Errorf("validate reviewed constraint %q on PostgreSQL table %q: %w", "orders_user_id_fkey", "orders",
				nameValidationBound(&executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour}, "orders_user_id_fkey", 36*time.Hour)),
			wantReason: "validation-bound-exceeded",
			wantDetail: []string{
				"constraint \"orders_user_id_fkey\" ran past postgres.validate_max_duration (36h0m0s). It stays `NOT VALID` and checks new writes only",
				"Raise postgres.validate_max_duration and re-run",
			},
			wantNotDetail: []string{"statement budget", replanRemedy},
		},
		{
			name: "validation that lost its lock budget stays operational",
			err: fmt.Errorf("validate reviewed constraint %q on PostgreSQL table %q: %w", "orders_user_id_fkey", "orders",
				nameValidationBound(&executor.BudgetError{Cause: executor.CauseLock, Budget: 3 * time.Second}, "orders_user_id_fkey", 36*time.Hour)),
		},
		{
			name: "concurrent index drop that ran past its limit names the index and the drop to finish",
			err: fmt.Errorf("drop reviewed index %q on PostgreSQL table %q.%q: %w", "orders_status_idx", "sales", "orders",
				nameInterruptedIndexDrop(&executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Hour}, "sales", "orders_status_idx", time.Hour)),
			wantReason: "index-drop-timed-out",
			wantDetail: []string{
				`the drop of index "orders_status_idx" on "users" ran past 1h0m0s and was cancelled, which can leave the index invalid`,
				`If index "orders_status_idx" is still on the table and invalid, finish the drop outside SchemaBot by running DROP INDEX CONCURRENTLY "sales"."orders_status_idx", then ` + replanRemedy,
			},
			wantNotDetail: []string{"statement budget"},
		},
		{
			name: "concurrent index drop cancelled by the apply names the index and the drop to finish",
			err: fmt.Errorf("drop reviewed index: %w",
				nameInterruptedIndexDrop(fmt.Errorf("%w (after 2s: context canceled)", executor.ErrCancelledByCaller), "sales", "orders_status_idx", time.Hour)),
			wantReason: "index-drop-cancelled",
			wantDetail: []string{
				`the drop of index "orders_status_idx" on "users" was cancelled before it finished, which can leave the index invalid`,
				`finish the drop outside SchemaBot by running DROP INDEX CONCURRENTLY "sales"."orders_status_idx", then ` + replanRemedy,
			},
		},
		{
			name: "concurrent index drop cancelled from outside SchemaBot names the index and the drop to finish",
			err: fmt.Errorf("drop reviewed index: %w",
				nameInterruptedIndexDrop(fmt.Errorf("%w (after 2s)", executor.ErrCancelledExternally), "sales", "orders_status_idx", time.Hour)),
			wantReason: "index-drop-cancelled",
			wantDetail: []string{`finish the drop outside SchemaBot by running DROP INDEX CONCURRENTLY "sales"."orders_status_idx", then ` + replanRemedy},
		},
		{
			name: "the drop to finish quotes an index name holding a double quote as SQL",
			err: fmt.Errorf("drop reviewed index: %w",
				nameInterruptedIndexDrop(&executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Hour}, "public", `orders"idx`, time.Hour)),
			wantReason: "index-drop-timed-out",
			wantDetail: []string{`DROP INDEX CONCURRENTLY "public"."orders""idx"`},
		},
		{
			name: "a concurrent index drop that lost its lock budget is not named as a timeout",
			err: fmt.Errorf("drop reviewed index: %w",
				nameInterruptedIndexDrop(&executor.BudgetError{Cause: executor.CauseLock, Budget: time.Second}, "public", "orders_status_idx", time.Hour)),
		},
		{
			name: "lock budget exhaustion is operational",
			err:  fmt.Errorf("execute: %w", &executor.BudgetError{Cause: executor.CauseLock, Budget: time.Second}),
		},
		{
			name: "invalid-index verdict is operational even when it wraps a statement-budget cause",
			err: fmt.Errorf("execute: %w", &executor.InvalidIndexError{
				Schema:  "public",
				Index:   "big_ref_idx",
				Build:   &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second},
				Cleanup: executor.ErrBuildLeftInvalidIndex,
			}),
		},
		{
			name: "invalid-index verdict stays operational when the bound wrapper names it",
			err: fmt.Errorf("build PostgreSQL index concurrently on table %q: %w", "users",
				nameConcurrentIndexBound(&executor.InvalidIndexError{
					Schema:  "public",
					Index:   "big_ref_idx",
					Build:   &executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour},
					Cleanup: executor.ErrBuildLeftInvalidIndex,
				}, 36*time.Hour, 36*time.Hour)),
		},
		{
			name:       "oversized table is a refusal",
			err:        fmt.Errorf("preflight: %w", &preflight.SizeError{TotalBytes: 2, LimitBytes: 1}),
			wantReason: "table-too-large",
		},
		{
			name: "oversized table whose catalog-only proof lacks the TEMPORARY grant is a provisioning refusal",
			err: fmt.Errorf("preflight: %w", &catalogOnlyProofError{
				size: &preflight.SizeError{TotalBytes: 2, LimitBytes: 1},
				proof: fmt.Errorf("prove: %w", fmt.Errorf("%w: grant TEMPORARY: %w",
					preflight.ErrAddColumnProbeUnavailable, &pgconn.PgError{Code: "42501", Message: "permission denied for database app"})),
			}),
			wantReason:    "insufficient-privileges",
			wantDetail:    []string{`table "users" is over the size limit`, "Grant TEMPORARY on the database to the engine role"},
			wantNotDetail: []string{"permission denied for database app"},
		},
		{
			name: "oversized table whose catalog-only proof lost its connection is operational",
			err: fmt.Errorf("preflight: %w", &catalogOnlyProofError{
				size:  &preflight.SizeError{TotalBytes: 2, LimitBytes: 1},
				proof: fmt.Errorf("read live facts: %w", errors.New("conn closed")),
			}),
		},
		{
			name: "oversized table whose catalog-only probe met a read-only server is operational",
			err: fmt.Errorf("preflight: %w", &catalogOnlyProofError{
				size: &preflight.SizeError{TotalBytes: 2, LimitBytes: 1},
				proof: fmt.Errorf("%w: the server accepts no writes: %w",
					preflight.ErrAddColumnProbeUnavailable, &pgconn.PgError{Code: "25006"}),
			}),
		},
		{
			name:       "missing table is a refusal",
			err:        fmt.Errorf("preflight: %w", preflight.ErrTableNotFound),
			wantReason: "table-not-found",
		},
		{
			name:       "non-table relation is a refusal",
			err:        fmt.Errorf("preflight: %w", preflight.ErrNotTable),
			wantReason: "not-a-table",
		},
		{
			name:       "pool too small for the build's sessions is a refusal that names the pool",
			err:        fmt.Errorf("admit concurrent build: %w", executor.ErrPoolTooSmall),
			wantReason: "pool-too-small",
			wantDetail: []string{"connection pool", `"users"`, "Raise the pool size"},
		},
		{
			name: "untyped error is operational",
			err:  errors.New("dial tcp: connection refused"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := classifyRefusal(tt.err, "users")
			if tt.wantReason == "" {
				assert.Nil(t, r)
				return
			}
			require.NotNil(t, r)
			assert.Equal(t, tt.wantReason, r.reason)
			assert.NotEmpty(t, r.detail)
			for _, want := range tt.wantDetail {
				assert.Contains(t, r.detail, want)
			}
			for _, notWant := range tt.wantNotDetail {
				assert.NotContains(t, r.detail, notWant)
			}
			if strings.Contains(r.detail, "CREATE TABLE") {
				assert.LessOrEqual(t, strings.Count(r.detail, "re-plan"), 1)
			}
		})
	}
}

func TestCreateCollisionRefusalEntryPathsMatch(t *testing.T) {
	preflightRefusal := classifyRefusal(fmt.Errorf("preflight: %w", preflight.ErrRelationExists), "users")
	executorRefusal := classifyRefusal(fmt.Errorf("execute: %w", executor.ErrCreateCollision), "users")

	require.NotNil(t, preflightRefusal)
	require.NotNil(t, executorRefusal)
	assert.Equal(t, "create-collision", preflightRefusal.reason)
	assert.Equal(t, preflightRefusal.detail, executorRefusal.detail)
	assert.Equal(t, `a name the create set for "users" needs is already occupied (table, view, index, or sequence). Re-plan, and if it recurs drop or rename the occupant or give the constraint, index, or sequence another name`, preflightRefusal.detail)
}

func TestApplyTablePreflightLimitFollowsStatementCost(t *testing.T) {
	const configuredLimit = int64(1234)

	assert.Equal(t, preflight.NoSizeLimit, applyTablePreflightLimit(nativeApply{concurrentIndex: true}, configuredLimit))
	assert.Equal(t, preflight.NoSizeLimit, applyTablePreflightLimit(nativeApply{partitionedIndex: true}, configuredLimit))
	key := reviewedUserKey()
	assert.Equal(t, preflight.NoSizeLimit, applyTablePreflightLimit(nativeApply{validates: &key}, configuredLimit),
		"a validation scan rewrites nothing, so its cost is bounded by time, not table size")
	assert.Equal(t, configuredLimit, applyTablePreflightLimit(nativeApply{}, configuredLimit))
}

// The CLI status listing is the narrowest operator surface a refusal detail
// is rendered on: it clamps the failure reason to the width apitypes
// publishes and truncates from the tail, where the remedy sits. The full
// create-collision remedy cannot fit there for every shape — a legal table
// name alone runs to maxIdentifierLength bytes — so what the composition
// guarantees, and what these tests pin, is narrower: the remedy leads with
// the re-plan that resolves a lost race on its own, and that lead lands
// inside the clamp for a table name of any legal length, whether the
// collision was the single statement or a step past the committed CREATE
// TABLE. A realistic single-statement detail still fits whole.
const (
	statusReasonColumnWidth = apitypes.StatusFailureReasonWidth
	statusReasonKeptWidth   = apitypes.StatusFailureReasonKeptWidth
	maxIdentifierLength     = 63
	createCollisionLead     = ". Re-plan"
)

func TestCreateCollisionRefusalLeadSurvivesStatusReasonClamp(t *testing.T) {
	longest := strings.Repeat("a", maxIdentifierLength)
	tests := []struct {
		name  string
		table string
		err   error
	}{
		{name: "single statement", table: longest, err: fmt.Errorf("preflight: %w", preflight.ErrRelationExists)},
		{name: "step past the committed CREATE TABLE", table: longest, err: fmt.Errorf("execute: %w",
			&executor.SequenceStepError{Step: 2, Total: 3, Err: executor.ErrCreateCollision})},
		{name: "table name whose quoting doubles its bytes", table: strings.Repeat(`"`, maxIdentifierLength),
			err: fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 2, Total: 3, Err: executor.ErrCreateCollision})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := classifyRefusal(tt.err, tt.table)

			require.NotNil(t, r)
			lead := strings.Index(r.detail, createCollisionLead)
			require.GreaterOrEqual(t, lead, 0, r.detail)
			assert.LessOrEqual(t, lead+len(createCollisionLead), statusReasonKeptWidth, r.detail)
		})
	}
}

// The mismatch cause carries the identifiers the remedy acts on, and the
// enumeration yields room to the table name so that, like the collision
// detail, the remedy's lead lands inside the clamp for a table name of any
// legal length and spelling, however many names of whatever length the table
// claims and owns. The room is spent on pairs first — a missing name beside
// the suffixed name that took its place — and a table name with the shape a
// real table produces, a primary key and a serial column with their suffixed
// twins, keeps at least one pair on screen well past the width a short name
// enjoys. The room is charged the step clause the detail actually carries,
// so the tightest shape — a short table name with names that fill the room to
// the byte — ends its lead exactly at the clamp whether the statement stood
// alone or failed first in a create set of four or five digits, and the room
// has no slack to lose in either direction at any of those widths.
func TestCreateNameMismatchRefusalLeadSurvivesStatusReasonClamp(t *testing.T) {
	lead := nextSentence(createNameMismatchLead)
	longest := strings.Repeat("a", maxIdentifierLength)
	widest := []string{longest, longest, longest, longest, longest}
	tests := []struct {
		name       string
		table      string
		mismatch   *executor.CreateNameMismatchError
		total      int
		wantDetail []string
		wantExact  bool
	}{
		{
			name:  "realistic shape shows every name",
			table: "users",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{"users_pkey", "users_id_seq"}, Unclaimed: []string{"users_pkey1", "users_id_seq1"},
			},
			total:      3,
			wantDetail: []string{`"users_pkey", "users_id_seq" the schema file claims. It owns "users_pkey1", "users_id_seq1" instead`},
		},
		{
			name:  "ordinary table name keeps one pair when two do not fit",
			table: "payment_methods",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{"payment_methods_pkey", "payment_methods_id_seq"}, Unclaimed: []string{"payment_methods_pkey1", "payment_methods_id_seq1"},
			},
			total:      3,
			wantDetail: []string{`"payment_methods_pkey", and 1 more the schema file claims. It owns "payment_methods_pkey1", and 1 more instead`},
		},
		{
			name:  "longer table name names the missing side when a pair does not fit",
			table: "payment_method_attachments",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{"payment_method_attachments_pkey"}, Unclaimed: []string{"payment_method_attachments_pkey1"},
			},
			total:      3,
			wantDetail: []string{`"payment_method_attachments_pkey" the schema file claims. It owns 1 name instead`},
		},
		{
			name:  "nothing owned unclaimed spends the owned clause's room on names",
			table: "payment_method_attachment",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{"payment_method_attachment_pkey", "payment_method_attachment_id_seq"},
			},
			total:      3,
			wantDetail: []string{`"payment_method_attachment_pkey", "payment_method_attachment_id_seq" the schema file claims`},
		},
		{
			name:  "short table name with names that fill the room at a four-digit create set",
			table: "tt",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{longest}, Unclaimed: []string{"tt_pkey_suffix1"},
			},
			total:      1200,
			wantDetail: []string{`"` + longest + `" the schema file claims. It owns "tt_pkey_suffix1" instead`},
			wantExact:  true,
		},
		{
			name:  "one byte past the room gives up the owned name rather than the lead",
			table: "tt",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{longest}, Unclaimed: []string{"tt_pkey_suffix10"},
			},
			total:      1200,
			wantDetail: []string{`"` + longest + `" the schema file claims. It owns 1 name instead`},
		},
		{
			name:  "a five-digit create set charges its wider step clause to the names",
			table: "tt",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{longest}, Unclaimed: []string{"tt_pkey_suffix"},
			},
			total:      10000,
			wantDetail: []string{`"` + longest + `" the schema file claims. It owns "tt_pkey_suffix" instead`},
			wantExact:  true,
		},
		{
			name:  "the name that filled the room at four digits gives way at five",
			table: "tt",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{longest}, Unclaimed: []string{"tt_pkey_suffix1"},
			},
			total:      10000,
			wantDetail: []string{`"` + longest + `" the schema file claims. It owns 1 name instead`},
		},
		{
			name:  "a single statement carries no step clause and spends its bytes on names",
			table: "tt",
			mismatch: &executor.CreateNameMismatchError{
				Missing: []string{longest}, Unclaimed: []string{"tt_pkey_" + strings.Repeat("x", 30)},
			},
			total:      1,
			wantDetail: []string{`"` + longest + `" the schema file claims. It owns "tt_pkey_` + strings.Repeat("x", 30) + `" instead`},
			wantExact:  true,
		},
		{
			name:       "maximal table name, maximal names, three-digit create set",
			table:      longest,
			mismatch:   &executor.CreateNameMismatchError{Missing: widest, Unclaimed: widest},
			total:      120,
			wantDetail: []string{"does not own 5 names the schema file claims. It owns 5 names instead"},
		},
		{
			name:     "maximal table name with nothing owned unclaimed",
			table:    longest,
			mismatch: &executor.CreateNameMismatchError{Missing: widest},
			total:    120,
		},
		{
			name:     "table name whose quoting doubles its bytes",
			table:    strings.Repeat(`"`, maxIdentifierLength),
			mismatch: &executor.CreateNameMismatchError{Missing: widest, Unclaimed: widest},
			total:    1200,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.mismatch.Schema, tt.mismatch.Table = "public", tt.table
			err := fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 1, Total: tt.total, Err: tt.mismatch})

			r := classifyRefusal(err, tt.table)

			require.NotNil(t, r)
			assert.Equal(t, "create-name-mismatch", r.reason)
			at := strings.Index(r.detail, lead)
			require.GreaterOrEqual(t, at, 0, r.detail)
			assert.LessOrEqual(t, at+len(lead), statusReasonKeptWidth, r.detail)
			if tt.wantExact {
				assert.Equal(t, statusReasonKeptWidth, at+len(lead), r.detail)
			}
			for _, want := range tt.wantDetail {
				assert.Contains(t, r.detail, want)
			}
		})
	}
}

// quotedTable is the quoted identifier for any name whose quoting adds only
// the two quotes, and for a name whose escapes would take it past the width
// a plain name of the maximum legal length takes, it is cut on a rune
// boundary and marked so it never exceeds that width.
func TestQuotedTableBoundsEscapedNames(t *testing.T) {
	longest := strings.Repeat("a", maxIdentifierLength)
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{name: "ordinary name", table: "users", want: `"users"`},
		{name: "maximal plain name", table: longest, want: `"` + longest + `"`},
		{name: "an embedded quote is doubled", table: `us"ers`, want: `"us""ers"`},
		{name: "a backslash is left as written", table: `back\slash`, want: `"back\slash"`},
		{name: "quotes throughout", table: strings.Repeat(`"`, maxIdentifierLength), want: `"` + strings.Repeat(`""`, 30) + `..."`},
		{name: "multi-byte runes behind doubled quotes", table: strings.Repeat(`"`, 20) + strings.Repeat("é", 21), want: `"` + strings.Repeat(`""`, 20) + strings.Repeat("é", 10) + `..."`},
		{name: "a control character is escaped", table: "a\nb", want: `U&"a\000ab"`},
		{name: "a byte that is not UTF-8 is escaped", table: "caf\xe9", want: `U&"caf\xe9"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := quotedTable(tt.table)

			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, len(got), quotedTableWidth)
			assert.True(t, utf8.ValidString(got))
		})
	}
}

// A cut never lands between the two quotes that stand for one, because the kept prefix is
// requoted rather than sliced out of the quoted form, and a width too narrow
// for anything but the mark still gets the mark, so a cause always shows
// where a name stood. Every rendering is therefore a well-formed quoted
// string whose text, less the mark, is a prefix of the identifier — which is
// what a cut that fell between the two bytes of an escape would break.
func TestBoundedQuoteCutsBetweenEscapes(t *testing.T) {
	tests := []struct {
		name  string
		ident string
		width int
		want  string
	}{
		{name: "fits", ident: `ab"cd`, width: 8, want: `"ab""cd"`},
		{name: "cut before the escape it cannot fit", ident: `ab"cd`, width: 7, want: `"ab..."`},
		{name: "cut keeps a whole doubled quote when it fits", ident: `ab"cdef`, width: 9, want: `"ab""..."`},
		{name: "cut that would land between the halves of an escape", ident: `a"""`, width: 7, want: `"a..."`},
		{name: "width below the mark still gets the mark", ident: "users", width: 3, want: `"..."`},
		{name: "empty name", ident: "", width: 2, want: `""`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := boundedQuote(tt.ident, tt.width)

			assert.Equal(t, tt.want, got)
			assert.True(t, utf8.ValidString(got))
			text, err := unquoteName(got)
			require.NoError(t, err, "a cut leaves a well-formed quoted name: %s", got)
			kept := strings.TrimSuffix(text, "...")
			assert.True(t, strings.HasPrefix(tt.ident, kept), "the kept text %q is a prefix of the identifier %q", kept, tt.ident)
		})
	}
}

// The identifiers an invalid-index cause names give way in a fixed order
// when they do not all fit the room: the schema is cut first, the table the
// entry sits on next, and the index name — the one the remedy tells the
// operator to rename or resolve — last, each keeping at least its cut mark.
// Those marks are the floor: a room narrower than the cut marks and their
// punctuation is overdrawn by design, so that the cause still shows where
// every name stood rather than dropping one.
func TestInvalidIndexNamesCutsTheIndexLast(t *testing.T) {
	longest := strings.Repeat("a", maxIdentifierLength)
	tests := []struct {
		name      string
		err       *executor.InvalidIndexError
		withTable bool
		room      int
		// around is how the table is written, in parentheses by default.
		around tableAround
		want   string
		// belowFloor marks a room the marks alone cannot fit, whose
		// rendering is wider than the room.
		belowFloor bool
	}{
		{
			name:      "everything fits",
			err:       &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders"},
			withTable: true, room: 40,
			want: `"public"."orders_ref_idx" ("orders")`,
		},
		{
			name: "no table when the cause does not name one",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders"},
			room: 25,
			want: `"public"."orders_ref_idx"`,
		},
		{
			name: "the schema is cut first",
			err:  &executor.InvalidIndexError{Schema: "reporting_archive", Index: "orders_ref_idx"},
			room: 30,
			want: `"reportin..."."orders_ref_idx"`,
		},
		{
			name:      "the table is cut before the index, the schema before the table",
			err:       &executor.InvalidIndexError{Schema: "public", Index: "orders_customer_id_idx", Table: "shipments_archive_2024"},
			withTable: true, room: 50,
			want: `"..."."orders_customer_id_idx" ("shipments_ar...")`,
		},
		{
			name: "the index is cut last and keeps what the others leave",
			err:  &executor.InvalidIndexError{Schema: "public", Index: longest},
			room: 30,
			want: `"..."."` + strings.Repeat("a", 19) + `..."`,
		},
		{
			name:      "a partition outside its parent's schema is qualified",
			err:       &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_key", Table: "orders_2024"},
			withTable: true, room: 70, around: tableAround{open: " on partition ", schema: "archive"},
			want: `"public"."orders_ref_key" on partition "archive"."orders_2024"`,
		},
		{
			name:      "a qualified partition is cut before the index, its schema before its name",
			err:       &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_key", Table: "orders_archive_2024"},
			withTable: true, room: 60, around: tableAround{open: " on partition ", schema: "reporting_archive"},
			want: `"..."."orders_ref_key" on partition "..."."orders_archiv..."`,
		},
		{
			name:       "no room at all still shows where each name stood",
			err:        &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders"},
			room:       0,
			want:       `"..."."..."`,
			belowFloor: true,
		},
		{
			name:      "a room one byte under the floor is overdrawn rather than dropping a name",
			err:       &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders"},
			withTable: true, room: 18,
			want:       `"..."."..." ("...")`,
			belowFloor: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			around := tt.around
			if around == (tableAround{}) {
				around = tableInParens
			}
			got := invalidIndexNames(tt.err, tt.withTable, around, tt.room)

			assert.Equal(t, tt.want, got)
			if tt.belowFloor {
				assert.Greater(t, len(got), tt.room)
			} else {
				assert.LessOrEqual(t, len(got), tt.room)
			}
		})
	}
}

// Every invalid-index verdict published on the operational path keeps its
// remedy's lead inside the narrowest surface's clamp, and renders no
// identifier raw, for a schema, index, and table of the widest legal
// spelling and a builder of the widest PID; the two permanent verdicts are
// swept as refusals, with the step clauses they can carry, by
// TestEveryRefusalLeadSurvivesStatusReasonClamp.
func TestInvalidIndexDetailKeepsItsRemedyLeadInsideTheClamp(t *testing.T) {
	for _, fixture := range identifierFixtures() {
		t.Run(fixture.name, func(t *testing.T) { invalidIndexLeadsInsideTheClamp(t, fixture) })
	}
}

func invalidIndexLeadsInsideTheClamp(t *testing.T, fixture identifierFixture) {
	widest := fixture.ident
	verdicts := map[string]*executor.InvalidIndexError{
		"own leftover":                       {Cleanup: executor.ErrBuildLeftInvalidIndex},
		"own leftover the bound cancelled":   {Build: &executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour}, Cleanup: executor.ErrBuildLeftInvalidIndex},
		"own leftover database code refused": {Build: &pgconn.PgError{Code: sqlstateRaiseException}, Cleanup: executor.ErrBuildLeftInvalidIndex},
		"abandoned":                          {Cleanup: executor.ErrAbandonedInvalidIndex},
		"build in flight":                    {BuilderPID: math.MaxUint32, Cleanup: executor.ErrInvalidIndexBuildInFlight},
		"builder unobservable":               {Cleanup: executor.ErrInvalidIndexBuilderUnobservable},
		"on another table":                   {Cleanup: executor.ErrInvalidIndexOnOtherTable},
		"the server will not drop":           {Cleanup: executor.ErrInvalidIndexNotDroppable},
		"unproven":                           {Cleanup: errors.New("catalog read failed")},
	}
	for name, verdict := range verdicts {
		t.Run(name, func(t *testing.T) {
			verdict.Schema, verdict.Index, verdict.Table = widest, widest, widest

			detail := invalidIndexDetail(verdict)
			_, remedy := invalidIndexAdvice(verdict, nil, "")

			fixture.assertNotRaw(t, detail)
			lead := nextSentence(remedyLead(remedy))
			at := strings.Index(detail, lead)
			require.GreaterOrEqual(t, at, 0, detail)
			assert.LessOrEqual(t, at+len(lead), statusReasonKeptWidth, detail)
		})
	}
}

// The lead of each invalid-index remedy — the clause the narrowest surface
// keeps once the detail is cut from the tail — is the instruction itself,
// the verb and its object, never the reasoning behind it. A remedy that
// opened with why an operator is needed and left what to do for a later
// clause would survive the clamp as an explanation with no action.
func TestInvalidIndexRemedyLeadsWithTheInstruction(t *testing.T) {
	tests := []struct {
		name    string
		verdict *executor.InvalidIndexError
		want    string
	}{
		{
			name:    "own leftover",
			verdict: &executor.InvalidIndexError{Cleanup: executor.ErrBuildLeftInvalidIndex},
			want:    "the retry removes it",
		},
		{
			name: "own leftover the bound cancelled",
			verdict: &executor.InvalidIndexError{
				Build:   &executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour},
				Cleanup: executor.ErrBuildLeftInvalidIndex,
			},
			want: "the retry removes it",
		},
		{
			name: "own leftover database code refused",
			verdict: &executor.InvalidIndexError{
				Build:   &pgconn.PgError{Code: sqlstateAssertFailure},
				Cleanup: executor.ErrBuildLeftInvalidIndex,
			},
			want: "change the database code that refused it",
		},
		{
			name:    "abandoned",
			verdict: &executor.InvalidIndexError{Cleanup: executor.ErrAbandonedInvalidIndex},
			want:    "the retry removes it",
		},
		{
			name:    "build in flight",
			verdict: &executor.InvalidIndexError{BuilderPID: 4242, Cleanup: executor.ErrInvalidIndexBuildInFlight},
			want:    "wait for that build to finish",
		},
		{
			name:    "builder unobservable",
			verdict: &executor.InvalidIndexError{Cleanup: executor.ErrInvalidIndexBuilderUnobservable},
			want:    "the retry proves it abandoned under the table's lock",
		},
		{
			name:    "on another table",
			verdict: &executor.InvalidIndexError{Table: "shipments", Cleanup: executor.ErrInvalidIndexOnOtherTable},
			want:    "rename the index in the schema file",
		},
		{
			name:    "the server will not drop",
			verdict: &executor.InvalidIndexError{Cleanup: executor.ErrInvalidIndexNotDroppable},
			want:    "an operator must resolve it on the target",
		},
		{
			name:    "unproven",
			verdict: &executor.InvalidIndexError{Cleanup: errors.New("catalog read failed")},
			want:    "inspect pg_index.indisvalid on the target before any recovery",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.verdict.Schema, tt.verdict.Index = "public", "orders_ref_idx"

			_, remedy := invalidIndexAdvice(tt.verdict, nil, "")

			assert.Equal(t, tt.want, remedyLead(remedy), remedy)
		})
	}
}

// mismatchNames spends a shared room on pairs before it spends on either
// list alone, so a rendering that shows a missing name beside the owned name
// that displaced it wins over one that shows more names from one side, and
// when no pair fits, more names win, the missing side ahead on a tie.
func TestMismatchNamesPrefersPairs(t *testing.T) {
	missing := []string{"aaaa", strings.Repeat("b", 30)}
	unclaimed := []string{"ccccc"}
	tests := []struct {
		name          string
		room          int
		wantMissing   string
		wantUnclaimed string
	}{
		{name: "a pair beats both missing names alone", room: 46, wantMissing: `"aaaa", and 1 more`, wantUnclaimed: `"ccccc"`},
		{name: "one name from either side, the missing side wins the tie", room: 24, wantMissing: `"aaaa", and 1 more`, wantUnclaimed: "1 name"},
		{name: "only the owned side fits", room: 14, wantMissing: "2 names", wantUnclaimed: `"ccccc"`},
		{name: "nothing fits", room: 0, wantMissing: "2 names", wantUnclaimed: "1 name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotMissing, gotUnclaimed := mismatchNames(missing, unclaimed, tt.room)

			assert.Equal(t, tt.wantMissing, gotMissing)
			assert.Equal(t, tt.wantUnclaimed, gotUnclaimed)
		})
	}
}

// namesWithinRoom is the ceiling the name searches run to instead of the end
// of the lists, so it must admit every count whose rendering fits the room:
// a ceiling that turned away a count that fits would make the searches show
// fewer names than the room holds. The cheapest rendering is the one the
// bound is derived from — single-character names with no count of the rest —
// so a room that holds exactly that many names must admit that many.
func TestNamesWithinRoomAdmitsEveryRenderingThatFits(t *testing.T) {
	for count := 1; count <= 8; count++ {
		names := make([]string, count)
		for i := range names {
			names[i] = "a"
		}
		room := len(leadingNames(names, count))

		assert.Equal(t, count, namesWithinRoom(names, room), "room %d holds all %d names", room, count)
	}
}

// namesWithinRoom is also the ceiling the searches must not run past, so it
// must turn away every count the room cannot hold: a ceiling that admitted a
// count the room can never show would spend the work the bound exists to
// avoid, and a ceiling that went negative would have the searches index a
// rendering that was never made. The bound is exact at the cheapest
// rendering — the room that holds n single-character names admits n, not
// n+1 — and a room already overdrawn by any amount admits none.
func TestNamesWithinRoomRejectsEveryCountThatCannotFit(t *testing.T) {
	for count := 1; count <= 8; count++ {
		names := make([]string, count+1)
		for i := range names {
			names[i] = "a"
		}
		room := count * len(`"a"`)

		assert.Equal(t, count, namesWithinRoom(names, room), "room %d holds %d names, not %d", room, count, count+1)
	}
	for _, room := range []int{-1, -3, -6} {
		assert.Zero(t, namesWithinRoom([]string{"a"}, room), "a room overdrawn by %d holds no names", -room)
	}
}

// The name searches spend work in proportion to the room, not to the width
// of the table: a table that lost every one of thousands of names renders
// the same leading names and count as a search over every candidate would,
// without visiting the candidates the room can never show.
func TestMismatchNamesWorkIsBoundedByTheRoom(t *testing.T) {
	names := make([]string, 10000)
	for i := range names {
		names[i] = "ab"
	}

	missing, unclaimed := mismatchNames(names, names, 46)
	alone := quotedNames(names, 30)

	assert.Equal(t, `"ab", "ab", and 9998 more`, missing)
	assert.Equal(t, `"ab", and 9999 more`, unclaimed)
	assert.Equal(t, `"ab", "ab", and 9998 more`, alone)
	assert.Equal(t, 15, namesWithinRoom(names, 46), "the searches visit at most the fifteen counts a 46-byte room could show, not ten thousand")
	assert.Equal(t, 10, namesWithinRoom(names, 30), "the searches visit at most the ten counts a 30-byte room could show, not ten thousand")
}

// quotedNames spends its budget on whole names: it shows the most leading
// names whose rendering, with the count of what follows, fits the budget, so
// the rendering never exceeds the budget it was given, and a budget too small
// for even the first name still says how many names there are.
func TestQuotedNamesFitsBudget(t *testing.T) {
	names := []string{"users_pkey", "users_id_seq", "users_email_key"}
	tests := []struct {
		name   string
		names  []string
		budget int
		want   string
	}{
		{name: "everything fits", names: names, budget: 60, want: `"users_pkey", "users_id_seq", "users_email_key"`},
		{name: "everything fits exactly, with no count to charge", names: []string{"ab", "cd"}, budget: 10, want: `"ab", "cd"`},
		{name: "the count of the rest is charged against the budget", names: names, budget: 39, want: `"users_pkey", and 2 more`},
		{name: "two names and the count fit exactly", names: names, budget: 40, want: `"users_pkey", "users_id_seq", and 1 more`},
		{name: "nothing fits", names: names, budget: 11, want: "3 names"},
		{name: "a single name that does not fit is counted in the singular", names: names[:1], budget: 0, want: "1 name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := quotedNames(tt.names, tt.budget)

			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, len(got), max(tt.budget, len(countedNames(len(tt.names)))))
		})
	}
}

// The bare create-names-unverified code is never what production hands the
// outcome switch — the sentinel rides along whenever the code does, and
// refusalForCause decides on it first — so the arm that keeps the switch total
// is pinned to the same verdict the sentinel produces.
func TestRefusalForOutcomeBareUnverifiedCodeMatchesTheSentinelVerdict(t *testing.T) {
	fromCode, known := refusalForOutcome(executor.CodeCreateNamesUnverified, "users")
	fromSentinel := classifyRefusal(fmt.Errorf("execute: %w", executor.ErrCreateNamesUnverified), "users")

	require.True(t, known)
	require.NotNil(t, fromCode)
	require.NotNil(t, fromSentinel)
	assert.Equal(t, "create-names-unverified", fromCode.reason)
	assert.Equal(t, fromSentinel.reason, fromCode.reason)
	assert.Equal(t, fromSentinel.cause, fromCode.cause)
	assert.Equal(t, fromSentinel.remedy, fromCode.remedy)
	assert.Contains(t, fromCode.remedy, "compare the table's constraint-index and sequence names against the schema file")
}

// The bare create-name-mismatch code is never what production hands the
// outcome switch either — the code is carried only by the typed error that
// enumerates the names, and refusalForCause decides on that error first — so
// the arm that keeps the switch total is pinned to the typed error's verdict
// and remedy. Only the cause differs, by design: the bare code knows that the
// names differ but not which.
func TestRefusalForOutcomeBareMismatchCodeMatchesTheTypedVerdict(t *testing.T) {
	fromCode, known := refusalForOutcome(executor.CodeCreateNameMismatch, "users")
	fromTyped := classifyRefusal(fmt.Errorf("execute: %w", &executor.CreateNameMismatchError{
		Schema: "public", Table: "users", Missing: []string{"users_pkey"}, Unclaimed: []string{"users_pkey1"},
	}), "users")

	require.True(t, known)
	require.NotNil(t, fromCode)
	require.NotNil(t, fromTyped)
	assert.Equal(t, "create-name-mismatch", fromCode.reason)
	assert.Equal(t, fromTyped.reason, fromCode.reason)
	assert.Equal(t, fromTyped.remedy, fromCode.remedy)
	assert.Equal(t, `the CREATE TABLE for "users" committed but the table does not own a name the schema file claims`, fromCode.cause)
}

// The bare owner codes are pinned to the verdicts their sentinel and typed
// error produce, the same way the name codes are: refusalForCause decides
// on the error first, so the arms exist to keep the switch total, and a
// bare code must not drift to a different disposition than the error that
// carries it.
func TestRefusalForOutcomeBareOwnerCodesMatchTheirErrorVerdicts(t *testing.T) {
	t.Run("unverified", func(t *testing.T) {
		fromCode, known := refusalForOutcome(executor.CodeCreateOwnerUnverified, "users")
		fromSentinel := classifyRefusal(fmt.Errorf("execute: %w", executor.ErrCreateOwnerUnverified), "users")

		require.True(t, known)
		require.NotNil(t, fromCode)
		require.NotNil(t, fromSentinel)
		assert.Equal(t, "create-owner-unverified", fromCode.reason)
		assert.Equal(t, fromSentinel.reason, fromCode.reason)
		assert.Equal(t, fromSentinel.cause, fromCode.cause)
		assert.Equal(t, fromSentinel.remedy, fromCode.remedy)
	})
	t.Run("mismatch", func(t *testing.T) {
		fromCode, known := refusalForOutcome(executor.CodeCreateOwnerMismatch, "users")
		fromTyped := classifyRefusal(fmt.Errorf("execute: %w", &executor.CreateOwnerMismatchError{
			Expected: "app_owner", Actual: "engine",
		}), "users")

		require.True(t, known)
		require.NotNil(t, fromCode)
		require.NotNil(t, fromTyped)
		assert.Equal(t, "create-owner-mismatch", fromCode.reason)
		assert.Equal(t, fromTyped.reason, fromCode.reason)
		assert.Equal(t, fromTyped.remedy, fromCode.remedy)
		assert.Equal(t, `the CREATE TABLE for "users" committed under a role other than the configured owner`, fromCode.cause)
		assert.Equal(t, `the CREATE TABLE for "users" committed with owner "engine" instead of "app_owner"`, fromTyped.cause)
	})
}

// The accepted-blocking outcomes are neither statement-shape refusals nor
// plain operational failures: an invalid budget is engine configuration,
// which no schema file edit changes, and an unknown commit outcome is the
// one case a blind retry can turn into a duplicate effect. Each carries a
// remedy that names the thing the operator actually has to look at.
func TestAcceptedBlockingOutcomesCarryTheirOwnRemedies(t *testing.T) {
	budget, known := refusalForOutcome(executor.CodeInvalidBlockingBudget, "users")
	require.True(t, known)
	require.NotNil(t, budget)
	assert.Equal(t, "invalid-blocking-budget", budget.reason)
	assert.Contains(t, budget.remedy, "blocking budget configuration")
	assert.NotContains(t, budget.remedy, "rewrite the schema change")

	unknown, known := refusalForOutcome(executor.CodeBlockingOutcomeUnknown, "users")
	require.True(t, known)
	require.NotNil(t, unknown, "an unknown commit outcome must not fall into the retryable tail")
	assert.Equal(t, "blocking-outcome-unknown", unknown.reason)
	assert.Contains(t, unknown.cause, `whether the blocking statement for "users" committed is unknown`)
	assert.Contains(t, unknown.remedy, "inspect the target catalog before re-running")

	commit, known := refusalForOutcome(executor.CodeCommitOutcomeUnknown, "users")
	require.True(t, known)
	require.NotNil(t, commit, "an unknown commit outcome must not fall into the retryable tail")
	assert.Equal(t, "commit-outcome-unknown", commit.reason)
	assert.Contains(t, commit.cause, `whether the statement for "users" committed is unknown`)
	assert.Equal(t, unknown.remedy, commit.remedy)
}

// The outcomes the engine reaches by re-reading the catalog or the rows
// under the table's lock — a drop that would take a replica identity's index
// with it, an index or constraint that changed after planning, rows the
// statement's shape rejects — apply nothing, and an unchanged retry meets
// the same catalog or the same rows. Each is a permanent refusal whose
// remedy tells the operator what has to change before the re-plan.
func TestCatalogAndRowRefusalsNameTheirRemedies(t *testing.T) {
	tests := []struct {
		code   executor.Code
		reason string
		cause  string
		remedy string
	}{
		{code: executor.CodeReplicaIdentityDrop, reason: "replica-identity-drop",
			cause:  `the planned drop on "users" would remove what its replica identity index is built on`,
			remedy: "point REPLICA IDENTITY elsewhere, then re-plan against the current schema"},
		{code: executor.CodeAdoptedIndexDrift, reason: "planned-object-drift",
			cause:  `the index or constraint the planned statement for "users" names changed after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeValidatedConstraintDrift, reason: "planned-object-drift",
			cause:  `the index or constraint the planned statement for "users" names changed after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeRenamedIndexDrift, reason: "planned-object-drift",
			cause:  `the index or constraint the planned statement for "users" names changed after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeEnumTypeDrift, reason: "planned-object-drift",
			cause:  `the enum type the planned statement for "users" names is a different type than the one checked`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeEnumLabelExists, reason: "planned-object-drift",
			cause:  `the enum type the planned statement for "users" names changed its labels after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeEnumNeighborMissing, reason: "planned-object-drift",
			cause:  `the enum type the planned statement for "users" names changed its labels after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeDataFault, reason: "data-fault",
			cause:  `the rows of "users" do not fit the shape the planned statement gives them`,
			remedy: "correct the data or the statement, then re-plan against the current schema"},
		{code: executor.CodeResourceExhausted, reason: "resource-exhausted",
			cause:  `the server ran out of a resource or hit a limit while changing "users"`,
			remedy: "free the resource or raise the limit, then re-run"},
		{code: executor.CodeDroppedIndexDrift, reason: "planned-object-drift",
			cause:  `the index or constraint the planned statement for "users" names changed after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeDroppedObjectDrift, reason: "planned-object-drift",
			cause:  `the object the planned drop on "users" removes changed after planning`,
			remedy: "re-plan against the current schema"},
		{code: executor.CodeDroppedObjectHasDescendants, reason: "dropped-object-has-descendants",
			cause:  `the planned drop on "users" would also reach unreviewed partitions or child tables`,
			remedy: "make the drop outside SchemaBot on the whole table tree, then re-plan against the current schema"},
		{code: executor.CodeDroppedColumnPartitionKey, reason: "dropped-column-partition-key",
			cause:  `the planned column drop on "users" names a column in a partition key, which PostgreSQL cannot drop`,
			remedy: "declare the column again in the schema file, then re-plan against the current schema"},
		{code: executor.CodeDroppedColumnPartitionDependent, reason: "dropped-column-partition-dependent",
			cause:  `the planned column drop on "users" would also remove an index, constraint, or other object a partition has on that column`,
			remedy: "drop or change that object on the partition, then re-plan against the current schema"},
		{code: executor.CodeDroppedIndexReplaced, reason: "dropped-index-replaced",
			cause:  `the index drop on "users" removed an index created after review under the reviewed index's name`,
			remedy: "inspect the table's indexes and recreate the dropped one if it should stay, then re-plan against the current schema"},
	}
	for _, tt := range tests {
		t.Run(string(tt.code), func(t *testing.T) {
			r, known := refusalForOutcome(tt.code, "users")
			require.True(t, known)
			require.NotNil(t, r, "outcome %q must not fall into the retryable tail", tt.code)
			assert.True(t, tt.code.Permanent(), "the engine marks %q permanent", tt.code)
			assert.Equal(t, tt.reason, r.reason)
			assert.Equal(t, tt.cause, r.cause)
			assert.Equal(t, tt.remedy, r.remedy)
			assert.False(t, r.provisionable, "nothing to provision answers %q", tt.code)
		})
	}
}

// A partitioned key constraint or a concurrent detach that the target's
// partition tree rules out changes nothing, and an unchanged retry meets the
// same tree. Each is a permanent refusal whose remedy names what has to
// change first. A concurrent detach that stopped after its first transaction
// is the exception: running the same statement again finishes it, so it stays
// retryable.
func TestPartitionedKeyAndDetachOutcomesNameTheirRemedies(t *testing.T) {
	tests := []struct {
		code   executor.Code
		reason string
		cause  string
		remedy string
	}{
		{code: executor.CodeDetachDefaultPartition, reason: "detach-default-partition",
			cause:  `"users" has a DEFAULT partition, so PostgreSQL will not detach a partition from it concurrently. Nothing ran`,
			remedy: "detach the partition outside SchemaBot, then re-plan against the current schema"},
		{code: executor.CodePartitionedKeyNameTaken, reason: "partitioned-key-name-taken",
			cause:  `a name the key constraint on partitioned table "users" needs on a partition is held by something else`,
			remedy: "rename the constraint in the schema file and re-plan, or drop or rename what holds the name"},
		{code: executor.CodePartitionedKeyConflict, reason: "partitioned-key-conflict",
			cause:  `a partition of "users" already has a key constraint that conflicts with the planned one. Nothing was added`,
			remedy: "drop or change the partition's key, or change the key in the schema file, then re-plan against the current schema"},
		{code: executor.CodePartitionedKeyNullableColumn, reason: "partitioned-key-nullable-column",
			cause:  "the planned primary key on \"users\" covers a column a partition allows to be `NULL`. Nothing was built",
			remedy: "make the column `NOT NULL` on every partition, then re-plan against the current schema"},
		{code: executor.CodePartitionedKeyUnsupportedShape, reason: "unsupported-statement-shape",
			cause:  `the key on partitioned table "users" has no name or a clause its partitions cannot carry`,
			remedy: "name the key and drop that clause in the schema file, then re-plan against the current schema"},
		{code: executor.CodePartitionedKeyParentConflict, reason: "partitioned-key-parent-conflict",
			cause:  `partitioned table "users" already has the key's name in use, or a primary key`,
			remedy: "rename the key in the schema file, or free the name, then re-plan against the current schema"},
	}
	for _, tt := range tests {
		t.Run(string(tt.code), func(t *testing.T) {
			r, known := refusalForOutcome(tt.code, "users")
			require.True(t, known)
			require.NotNil(t, r, "outcome %q must not fall into the retryable tail", tt.code)
			assert.True(t, tt.code.Permanent(), "the engine marks %q permanent", tt.code)
			assert.Equal(t, tt.reason, r.reason)
			assert.Equal(t, tt.cause, r.cause)
			assert.Equal(t, tt.remedy, r.remedy)
			assert.False(t, r.provisionable, "nothing to provision answers %q", tt.code)
		})
	}

	t.Run(string(executor.CodeDetachInterrupted), func(t *testing.T) {
		r, known := refusalForOutcome(executor.CodeDetachInterrupted, "users")
		require.True(t, known)
		assert.Nil(t, r, "a rerun finishes an interrupted detach, so it is retried")
		assert.False(t, executor.CodeDetachInterrupted.Permanent())
	})
}

// An index build on a partitioned table that the target's partition tree or
// configuration rules out creates nothing, and an unchanged retry meets the
// same tree. Each is a permanent refusal whose remedy names what has to
// change first. A build that ran out of passes while partitions kept
// appearing is the exception: a rerun resumes it, so it stays retryable.
func TestPartitionedIndexBuildOutcomesNameTheirRemedies(t *testing.T) {
	tests := []struct {
		code          executor.Code
		reason        string
		cause         string
		remedy        string
		provisionable bool
	}{
		{code: executor.CodePartitionedIndexNameTaken, reason: "partitioned-index-name-taken",
			cause:  `a name the index build on partitioned table "users" needs is held by another relation`,
			remedy: "rename the index in the schema file and re-plan, or drop or rename the relation that holds the name"},
		{code: executor.CodeForeignTablePartition, reason: "foreign-table-partition",
			cause:  `a partition of "users" is a foreign table, which cannot have an index. Nothing was created`,
			remedy: "detach the foreign table partition, or leave the index out of the schema file, then re-plan against the current schema"},
		{code: executor.CodeUniqueIndexPartitionKey, reason: "unique-index-partition-key",
			cause:  `the unique index on "users" does not include every partition key column`,
			remedy: "add the partition key columns to the index in the schema file, then re-plan against the current schema"},
		{code: executor.CodeTableLockUnconfirmed, reason: "insufficient-privileges",
			cause:         `the connected role cannot see other sessions' start times, which the index build on "users" needs`,
			remedy:        "grant the role pg_read_all_stats, then re-run",
			provisionable: true},
		{code: executor.CodePartitionDetachPending, reason: "partition-detach-pending",
			cause:  `a partition of "users" has an unfinished concurrent detach`,
			remedy: "finish the detach with ALTER TABLE ... DETACH PARTITION ... FINALIZE, then re-run"},
		{code: executor.CodePartitionedIndexTablespace, reason: "unsupported-statement-shape",
			cause:  `the index on "users" names a TABLESPACE, which the partitions' indexes would not use`,
			remedy: "remove the TABLESPACE clause from the schema file, then re-plan against the current schema"},
	}
	for _, tt := range tests {
		t.Run(string(tt.code), func(t *testing.T) {
			r, known := refusalForOutcome(tt.code, "users")
			require.True(t, known)
			require.NotNil(t, r, "outcome %q must not fall into the retryable tail", tt.code)
			assert.True(t, tt.code.Permanent(), "the engine marks %q permanent", tt.code)
			assert.Equal(t, tt.reason, r.reason)
			assert.Equal(t, tt.cause, r.cause)
			assert.Equal(t, tt.remedy, r.remedy)
			assert.Equal(t, tt.provisionable, r.provisionable)
		})
	}

	for _, code := range []executor.Code{executor.CodePartitionedIndexUnsettled, executor.CodePartitionedForeignKeyDeadlocked} {
		r, known := refusalForOutcome(code, "users")
		assert.True(t, known, "outcome %q", code)
		assert.Nil(t, r, "outcome %q is a step a rerun resumes or redoes, so it must stay retryable", code)
	}
}

// A reviewed index drop that ran, but whose check of which index it removed
// failed, must not be retried blindly: the retry would drop whatever holds
// the name now.
func TestDropOutcomeUnknownFailsClosed(t *testing.T) {
	r, known := refusalForOutcome(executor.CodeDropOutcomeUnknown, "users")
	require.True(t, known)
	require.NotNil(t, r, "an unknown drop outcome must not fall into the retryable tail")
	assert.Equal(t, "drop-outcome-unknown", r.reason)
	assert.Equal(t, `an index drop on "users" ran, and which index it removed could not be confirmed`, r.cause)
	assert.Equal(t, "inspect the table's indexes before re-running", r.remedy)
}

// The unverified cause carries only the table name, so like the collision
// detail it can promise its remedy's lead for a table name of any legal
// length and spelling. The read-back runs right after the CREATE TABLE, so
// the step clause is always the first step's, and the lead that must survive
// is the one that tells the operator which of the table's names to compare.
// The composed detail for the maximal plain name is pinned whole: the cause
// has bytes to spare under the clamp, so a rewording that spent them would
// pass the clamp check alone, and the pin is what makes the wording a
// deliberate change rather than drift.
func TestCreateNamesUnverifiedRefusalLeadSurvivesStatusReasonClamp(t *testing.T) {
	const lead = ". Compare the table's constraint-index and sequence names"
	longest := strings.Repeat("a", maxIdentifierLength)
	tests := []struct {
		name       string
		table      string
		wantDetail string
	}{
		{
			name:  "maximal table name",
			table: longest,
			wantDetail: `the CREATE TABLE for "` + longest + `" committed but the names it owns could not be read back. ` +
				`Step 1 of 1200 failed. Compare the table's constraint-index and sequence names against the schema file, then re-plan against the current schema`,
		},
		{name: "table name whose quoting doubles its bytes", table: strings.Repeat(`"`, maxIdentifierLength)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fmt.Errorf("execute: %w", &executor.SequenceStepError{
				Step: 1, Total: 1200, Err: fmt.Errorf("%w: public.%s: %w", executor.ErrCreateNamesUnverified, tt.table, context.Canceled),
			})

			r := classifyRefusal(err, tt.table)

			require.NotNil(t, r)
			assert.Equal(t, "create-names-unverified", r.reason)
			at := strings.Index(r.detail, lead)
			require.GreaterOrEqual(t, at, 0, r.detail)
			assert.LessOrEqual(t, at+len(lead), statusReasonKeptWidth, r.detail)
			if tt.wantDetail != "" {
				assert.Equal(t, tt.wantDetail, r.detail)
			}
		})
	}
}

// A validation refused for running past its bound ends in the remedy, and the
// whole remedy stays inside the status listing's kept width for any legal
// constraint name at the widest bound, including a name whose quoting doubles
// its bytes, so the narrowest operator surface still says what to do.
func TestValidationBoundRefusalKeepsItsRemedyInTheStatusWidth(t *testing.T) {
	const remedy = "Raise postgres.validate_max_duration and re-run"
	for _, constraint := range []string{
		strings.Repeat("a", maxIdentifierLength),
		strings.Repeat(`"`, maxIdentifierLength),
		strings.Repeat("\n", maxIdentifierLength/2),
	} {
		err := fmt.Errorf("validate reviewed constraint %q on PostgreSQL table %q: %w", constraint, "orders",
			nameValidationBound(&executor.BudgetError{Cause: executor.CauseStatement, Budget: MaxConcurrentIndexMaxDuration}, constraint, MaxConcurrentIndexMaxDuration))

		r := classifyRefusal(err, "orders")

		require.NotNil(t, r)
		assert.Equal(t, "validation-bound-exceeded", r.reason)
		assert.True(t, strings.HasSuffix(r.detail, remedy), r.detail)
		assert.LessOrEqual(t, len(r.detail), statusReasonKeptWidth, r.detail)
	}
}

// widestCreateSet is a statement count wider than any create set a schema
// file can carry: it is the largest count a 32-bit integer holds, and its
// step clause is the widest the composition is asked to leave room for.
const widestCreateSet = math.MaxInt32

// Every refusal keeps its remedy's lead inside the narrowest surface's clamp
// for a table name of any legal length and spelling, whether the statement
// stood alone or failed first in a create set of any size. The refusals a
// later step can raise also keep it past the committed CREATE TABLE, where a
// refusal without a remedy of its own is told to re-plan; the rest are
// decided at admission, before any step runs, or by the read-back that is
// part of the first step, so they never carry a later step's clause. The
// lead is the remedy's first clause — the instruction up to its first
// conjunction or punctuation, which is the verb and its object — so the
// operator reads what to do even when the detail is cut from the tail. The
// sweep runs over the whole outcome vocabulary and over every refusal
// refusalForCause decides on a typed error — including the invalid-index
// verdicts, whose typed error replaces the outcome code's cause with advice
// naming the index — so a new cause that renders an identifier unbounded, or
// renders it raw, fails here rather than on an operator's screen: an
// identifier of legal length is always narrower raw than quoted, so the
// width check alone cannot tell the two apart, and the detail is also
// checked for the quoted form itself. The sweep runs once per spelling
// identifierFixtures returns: the widest for the width check, and a probe
// whose raw form a quoted rendering can never contain for the raw check.
func TestEveryRefusalLeadSurvivesStatusReasonClamp(t *testing.T) {
	for _, fixture := range identifierFixtures() {
		t.Run(fixture.name, func(t *testing.T) { sweepRefusalLeads(t, fixture) })
	}
}

func sweepRefusalLeads(t *testing.T, fixture identifierFixture) {
	widest := fixture.ident
	type sweepCase struct {
		cause error
		// pastFirstStep marks a refusal a step after the CREATE TABLE can
		// raise: a name it needs is occupied, an invalid index it cannot
		// clear holds the name, the statement ran past its budget, or the
		// engine's own accounting failed while the step ran. The name
		// read-back is not among them: pg-sprite reads the names the CREATE
		// TABLE owns back once, as part of the first step, and reports a
		// mismatch or an unverified read at that step, so those causes are
		// charged for no later step's clause. A read-back reported at a
		// later step upstream would give them a step clause the room does
		// not pay for, and this sweep is where that would show.
		pastFirstStep bool
		// typedSentence marks a refusal whose cause is pg-sprite's own typed
		// sentence rendered verbatim, which carries no identifier by
		// construction, so the table name is not looked for in it.
		typedSentence bool
		// namesIndex marks a refusal whose cause names the index a verdict
		// is about, and the table that entry sits on, in place of the table
		// under change; those identifiers share one room, so the detail is
		// checked for no raw identifier rather than for the table's own
		// bounded form.
		namesIndex bool
	}
	cases := map[string]sweepCase{
		"privilege on the table":     {cause: &preflight.PrivilegeError{Tier: preflight.TierAlterInPlace, Check: "has_table_privilege", Grant: "GRANT"}},
		"privilege to create":        {cause: &preflight.PrivilegeError{Tier: preflight.TierCreateTable, Check: "has_schema_privilege", Grant: "GRANT"}},
		"table not found":            {cause: preflight.ErrTableNotFound},
		"not a table":                {cause: preflight.ErrNotTable},
		"schema not found":           {cause: preflight.ErrSchemaNotFound},
		"create collision":           {cause: preflight.ErrRelationExists, pastFirstStep: true},
		"create names unverified":    {cause: fmt.Errorf("%w: %w", executor.ErrCreateNamesUnverified, context.Canceled)},
		"create name mismatch":       {cause: &executor.CreateNameMismatchError{Schema: "public", Table: widest, Missing: []string{widest}, Unclaimed: []string{widest}}},
		"statement budget exhausted": {cause: &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second}, pastFirstStep: true, typedSentence: true},
		"invalid index on another table": {cause: &executor.InvalidIndexError{Schema: widest, Index: widest, Table: widest, Cleanup: executor.ErrInvalidIndexOnOtherTable},
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate": {cause: &executor.InvalidIndexError{Schema: widest, Index: widest, Table: widest,
			Build: &pgconn.PgError{Code: "23505"}, Cleanup: executor.ErrBuildLeftInvalidIndex},
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate, left quarantined": {cause: quarantinedDataFaultLeftover(widest),
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate, beside another quarantined entry": {cause: mixedDataFaultSweep(widest),
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate, drop failed after quarantining it": {cause: failedDataFaultDrop(widest, executor.ErrInvalidIndexBuilderUnobservable),
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate, another build now holds the name": {cause: failedDataFaultDrop(widest, executor.ErrInvalidIndexBuildInFlight),
			pastFirstStep: true, namesIndex: true},
		"invalid index the bound ended, left quarantined": {cause: quarantinedBoundOverrunLeftover(widest),
			pastFirstStep: true, namesIndex: true},
		"invalid index the bound ended, drop failed after quarantining it": {cause: failedBoundOverrunDrop(widest),
			pastFirstStep: true, namesIndex: true},
		"invalid index the rows violate, not proven its own": {cause: &executor.InvalidIndexError{Schema: widest, Index: widest, Table: widest,
			Build: &pgconn.PgError{Code: "23505"}, Cleanup: executor.ErrAbandonmentUnproven},
			pastFirstStep: true, namesIndex: true},
		"invalid index the server will not drop": {cause: &executor.InvalidIndexError{Schema: widest, Index: widest, Table: widest, Cleanup: executor.ErrInvalidIndexNotDroppable},
			pastFirstStep: true, namesIndex: true},
	}
	for code, message := range map[string]string{
		"53100": "", "53200": "", "53300": "", "53400": "", "53000": "",
		"53400 temp_file_limit": "temporary file size exceeds temp_file_limit (2147483647kB)",
	} {
		cases["invalid index the server had no resource for, "+code] = sweepCase{cause: &executor.InvalidIndexError{Schema: widest, Index: widest, Table: widest,
			Build: &pgconn.PgError{Code: code[:5], Message: message}, Cleanup: executor.ErrBuildLeftInvalidIndex},
			pastFirstStep: true, namesIndex: true}
	}
	pastFirstStepCodes := map[executor.Code]bool{
		executor.CodeCreateCollision:          true,
		executor.CodeInvalidIndexOtherTable:   true,
		executor.CodeInvalidIndexNotDroppable: true,
		executor.CodeBudgetStatementExceeded:  true,
		executor.CodeInvariantViolation:       true,
	}
	for _, code := range executor.Codes() {
		if r, _ := refusalForOutcome(code, widest); r != nil {
			cases["outcome code "+string(code)] = sweepCase{cause: refusalCodeError{code: code}, pastFirstStep: pastFirstStepCodes[code]}
		}
	}
	for name, tc := range cases {
		steps := []*executor.SequenceStepError{nil, {Step: 1, Total: widestCreateSet}}
		if tc.pastFirstStep {
			steps = append(steps, &executor.SequenceStepError{Step: 2, Total: widestCreateSet})
		}
		for _, step := range steps {
			err := tc.cause
			shape := "single statement"
			if step != nil {
				err = &executor.SequenceStepError{Step: step.Step, Total: step.Total, Err: tc.cause}
				shape = sequenceStepClause(err)
			}
			t.Run(name+" / "+shape, func(t *testing.T) {
				r := refusalForSweep(err, widest)

				require.NotNil(t, r)
				require.NotEmpty(t, r.detail)
				fixture.assertNotRaw(t, r.detail)
				if !tc.typedSentence && !tc.namesIndex {
					assert.Contains(t, r.detail, quotedTable(widest), "a refusal that names the table renders it quoted and bounded")
				}
				remedy := r.remedy
				if remedy == "" {
					if step == nil || step.Step <= 1 {
						return
					}
					remedy = replanRemedy
					assert.True(t, strings.HasSuffix(r.detail, nextSentence(replanRemedy)), r.detail,
						"a refusal without a remedy of its own that failed past the committed CREATE TABLE tells the operator to re-plan")
				}
				lead := nextSentence(remedyLead(remedy))
				at := strings.Index(r.detail, lead)
				require.GreaterOrEqual(t, at, 0, r.detail)
				assert.LessOrEqual(t, at+len(lead), statusReasonKeptWidth, r.detail)
			})
		}
	}
	t.Run("committed create prefix", func(t *testing.T) {
		detail, ok := committedCreatePrefixDetail(&executor.SequenceStepError{Step: 2, Total: widestCreateSet}, widest)

		require.True(t, ok)
		lead := nextSentence(remedyLead(replanRemedy))
		at := strings.Index(detail, lead)
		require.GreaterOrEqual(t, at, 0, detail)
		assert.LessOrEqual(t, at+len(lead), statusReasonKeptWidth, detail)
	})
}

// refusalCodeError stands in for the error pg-sprite would return with a
// given outcome code, for the codes whose typed error is not constructible
// here or whose arm is reached only through the bare code.
type refusalCodeError struct {
	code executor.Code
}

func (e refusalCodeError) Error() string { return string(e.code) }

// refusalForSweep classifies an error the way the apply path does, except
// that a bare outcome code is handed to the outcome switch directly, since
// pg-sprite maps only its own typed errors to codes.
func refusalForSweep(err error, table string) *refusal {
	var codeErr refusalCodeError
	if !errors.As(err, &codeErr) {
		return classifyRefusal(err, table)
	}
	r, _ := refusalForOutcome(codeErr.code, table)
	if r == nil {
		return nil
	}
	r.compose(err)
	return r
}

// remedyLead is the remedy's first clause: the text up to its first
// conjunction or punctuation, which carries the verb and its object.
func remedyLead(remedy string) string {
	lead := remedy
	for _, cut := range []string{", ", ". ", " and ", " or ", ": "} {
		if at := strings.Index(lead, cut); at >= 0 {
			lead = lead[:at]
		}
	}
	return lead
}

func TestCreateCollisionRefusalFitsStatusReasonColumn(t *testing.T) {
	table := strings.Repeat("a", 30)

	r := classifyRefusal(fmt.Errorf("preflight: %w", preflight.ErrRelationExists), table)

	require.NotNil(t, r)
	assert.LessOrEqual(t, len(r.detail), statusReasonColumnWidth, r.detail)
	assert.True(t, strings.HasSuffix(r.detail, ui.CapitalizeFirst(createCollisionRemedy)), r.detail)
}

func TestCreateCollisionRefusalAfterCommittedCreateStep(t *testing.T) {
	err := &executor.SequenceStepError{Step: 2, Total: 3, Err: executor.ErrCreateCollision}

	r := classifyRefusal(err, "users")

	require.NotNil(t, r)
	assert.Equal(t, `a name the create set for "users" needs is already occupied (table, view, index, or sequence). Step 2 of 3 failed after the CREATE TABLE committed. Re-plan, and if it recurs drop or rename the occupant or give the constraint, index, or sequence another name`, r.detail)
	assert.NotContains(t, r.detail, replanRemedy)
	assert.Equal(t, 1, strings.Count(r.detail, ui.CapitalizeFirst(createCollisionRemedy)))
}

// TestRefusalWithoutRemedyAtFirstStepGetsNoReplan pins the boundary of the
// re-plan fallback: a first-step refusal committed nothing, so the plan still
// matches the target and there is nothing to re-plan. The detail names the
// step and stops.
func TestRefusalWithoutRemedyAtFirstStepGetsNoReplan(t *testing.T) {
	err := fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 1, Total: 3,
		Err: &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second}})

	r := classifyRefusal(err, "users")

	require.NotNil(t, r)
	assert.Equal(t, "not-native-safe-budget-exceeded", r.reason)
	assert.True(t, strings.HasSuffix(r.detail, ". Step 1 of 3 failed"), r.detail)
	assert.NotContains(t, r.detail, "re-plan")
}

// TestTableNotFoundRefusalCarriesItsOwnReplan reads the missing-table refusal
// at the first step, where the fallback cannot contribute a re-plan, so the
// re-plan in the detail is provably the refusal's own remedy.
func TestTableNotFoundRefusalCarriesItsOwnReplan(t *testing.T) {
	err := fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 1, Total: 3, Err: preflight.ErrTableNotFound})

	r := classifyRefusal(err, "users")

	require.NotNil(t, r)
	assert.Equal(t, "table-not-found", r.reason)
	assert.Equal(t, `table "users" does not exist on the target. Step 1 of 3 failed. `+ui.CapitalizeFirst(replanRemedy), r.detail)
}

// TestRefusalAfterCommittedCreateStepKeepsOwnRemedy pins the shape of every
// refusal that fails past the first step of a create set: the cause, then
// the committed CREATE TABLE, then exactly one remedy — the refusal's own when
// it carries one, a re-plan only when it does not. An operator reading the
// last clause never sees two competing instructions.
func TestRefusalAfterCommittedCreateStepKeepsOwnRemedy(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantReason string
		wantRemedy string
	}{
		{
			name:       "invariant violation keeps its inspection remedy",
			err:        executor.ErrInvariantViolation,
			wantReason: "engine-invariant-violation",
			wantRemedy: "inspect the target and server logs before re-running",
		},
		{
			name:       "IF NOT EXISTS keeps its drop-the-clause remedy",
			err:        executor.ErrIfNotExistsUnsupported,
			wantReason: "unsupported-create-step",
			wantRemedy: "drop the clause and re-plan",
		},
		{
			name:       "duplicate create name keeps its rename remedy",
			err:        executor.ErrDuplicateCreateName,
			wantReason: "duplicate-create-name",
			wantRemedy: "rename the index or constraint that repeats it in the schema file, then " + replanRemedy,
		},
		{
			name:       "missing schema keeps its create-the-schema remedy",
			err:        preflight.ErrSchemaNotFound,
			wantReason: "schema-not-found",
			wantRemedy: "create the schema first",
		},
		{
			name:       "missing table states its re-plan once",
			err:        preflight.ErrTableNotFound,
			wantReason: "table-not-found",
			wantRemedy: replanRemedy,
		},
		{
			name:       "privilege refusal keeps its provisioning remedy",
			err:        &preflight.PrivilegeError{Tier: preflight.TierCreateTable, Check: "has_schema_privilege(limited, 'public', 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "limited"`},
			wantReason: "insufficient-privileges",
			wantRemedy: `provision with: GRANT CREATE ON SCHEMA "public" TO "limited"`,
		},
		{
			name:       "refusal without a remedy gets a re-plan",
			err:        &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second},
			wantReason: "not-native-safe-budget-exceeded",
			wantRemedy: replanRemedy,
		},
		{
			name: "permanent invalid-index verdict keeps the typed advice's remedy",
			err: &executor.InvalidIndexError{Schema: "public", Index: "users_ref_idx", Table: "shipments",
				Cleanup: executor.ErrInvalidIndexOnOtherTable},
			wantReason: "invalid-index-occupied",
			wantRemedy: "rename the index in the schema file and re-plan, or clear the entry through that table's own change. This change cannot claim it",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 2, Total: 3, Err: tt.err})

			r := classifyRefusal(err, "users")

			require.NotNil(t, r)
			assert.Equal(t, tt.wantReason, r.reason)
			step := `. Step 2 of 3 failed after the CREATE TABLE committed. `
			assert.True(t, strings.HasSuffix(r.detail, step+ui.CapitalizeFirst(tt.wantRemedy)), r.detail)
			assert.Equal(t, 1, strings.Count(r.detail, ui.CapitalizeFirst(tt.wantRemedy)), r.detail)
			assert.Equal(t, 1, strings.Count(r.detail, ". Step 2 of 3 failed"), r.detail)
		})
	}
}

// TestRefusalAtFirstSequenceStepPlacesRemedyLast pins that a first-step
// failure of a create set names the step without claiming a committed CREATE
// TABLE, and still ends on the refusal's own remedy.
func TestRefusalAtFirstSequenceStepPlacesRemedyLast(t *testing.T) {
	err := fmt.Errorf("execute: %w", &executor.SequenceStepError{Step: 1, Total: 3, Err: executor.ErrIfNotExistsUnsupported})

	r := classifyRefusal(err, "users")

	require.NotNil(t, r)
	assert.Equal(t, `the planned statement for "users" carries IF NOT EXISTS, whose no-op outcome the native-safe path cannot prove. Step 1 of 3 failed. Drop the clause and re-plan`, r.detail)
	assert.NotContains(t, r.detail, "committed")
}

// TestCommittedCreatePrefixDetail pins the retry boundary for create sets: a
// first-step failure has changed nothing and may be retried, while any later
// failure leaves the CREATE TABLE committed and requires a fresh plan.
func TestCommittedCreatePrefixDetail(t *testing.T) {
	first := &executor.SequenceStepError{Step: 1, Total: 3, Err: errors.New("server failure")}
	detail, committed := committedCreatePrefixDetail(first, "users")
	assert.False(t, committed)
	assert.Empty(t, detail)

	later := &executor.SequenceStepError{Step: 2, Total: 3, Err: errors.New("server failure")}
	detail, committed = committedCreatePrefixDetail(later, "users")
	assert.True(t, committed)
	assert.Equal(t, `step 2 of 3 failed after the CREATE TABLE for "users" committed. Re-plan against the current schema`, detail)
}

// A step refused because the server's synchronous standbys are missing
// retries, and the detail says what clears it without naming the standbys:
// their return, or pg_monitor for a role that cannot see them.
func TestClassifyApplyFailureSynchronousStandbyMissing(t *testing.T) {
	missing := fmt.Errorf("run step: %w", &executor.SynchronousStandbyMissingError{
		StandbyNames: "ANY 2 (replica_a, replica_b)", Required: 2, Connected: 1})
	failure := classifyApplyFailure(missing, failedStep{table: "users"})
	assert.True(t, failure.retryable)
	assert.True(t, failure.standbyMissing, "the drive logs a missing standby as a wait, not a failed statement")
	assert.Equal(t, `the step on "users" was not run: every commit on this server waits for 2 synchronous standbys and 1 is connected, so its commit would hold its lock and block the table's reads. SchemaBot retries it a limited number of times. If the standbys are still missing when the retries run out, apply again once they return`, failure.detail)
	assert.NotContains(t, failure.detail, "replica_a")

	hidden := &executor.SynchronousStandbyMissingError{StandbyNames: "replica_a", Required: 1, Hidden: 1}
	failure = classifyApplyFailure(hidden, failedStep{table: "users"})
	assert.True(t, failure.retryable)
	assert.Equal(t, `the step on "users" was not run: every commit on this server waits for synchronous standbys, and the engine role cannot see whether they are synchronous. Grant it pg_monitor, and the next automatic retry runs the step. If the retries have run out by then, apply again`, failure.detail)
	assert.NotContains(t, failure.detail, "replica_a")
}

// A step whose wait for a conflicting lock runs out never requests its own
// lock, and the drive retries it. Every attempt's detail leads with what to do
// if the retries run out, conditioned on every conflicting lock clearing, and
// then names the session that still held one when the wait ended and what
// pg_stat_activity showed of it. It never presents that session's time as the
// whole wait, since another session may have held a lock earlier in the same
// wait. The session's application name, which its client sets, stays out of
// the detail.
func TestClassifyApplyFailureLingeringHolder(t *testing.T) {
	idle := fmt.Errorf("run step: %w", &executor.LingeringHolderError{
		PID: 72617, Table: "public.accounts", Watched: 30 * time.Second,
		State: "idle in transaction", TransactionAge: 40 * time.Second, ApplicationName: "report_job",
	})
	failure := classifyApplyFailure(idle, failedStep{table: "accounts"})
	assert.True(t, failure.retryable, "the step runs once the conflicting locks clear")
	assert.True(t, failure.lockBudget, "the drive logs it as a lost lock budget")
	assert.Equal(t, "The step did not run and did not block the table's reads or writes. "+
		"SchemaBot retries it, and if the retries run out, apply again once no session holds a conflicting lock on public.accounts. "+
		"Session 72617 (idle in transaction, transaction open for 40s) still held one when the step's wait ended. "+
		"An idle transaction keeps its lock until its client commits or rolls back", failure.detail)
	assert.NotContains(t, failure.detail, "report_job")

	// A second session took over the conflicting lock 4 seconds before the
	// wait ended, so the error watched it for 4 seconds of the 30.
	overlapping := &executor.LingeringHolderError{PID: 30338, Table: "public.orders", Watched: 4 * time.Second}
	failure = classifyApplyFailure(overlapping, failedStep{table: "orders"})
	assert.True(t, failure.retryable)
	assert.Equal(t, "The step did not run and did not block the table's reads or writes. "+
		"SchemaBot retries it, and if the retries run out, apply again once no session holds a conflicting lock on public.orders. "+
		"Session 30338 still held one when the step's wait ended", failure.detail)
	assert.NotContains(t, failure.detail, "4s")
}

// The status listing clamps a failure reason from the tail, so the remedy of
// a step whose wait ran out leads the detail and survives the clamp for a
// table name of any legal length.
func TestLingeringHolderRemedySurvivesStatusReasonClamp(t *testing.T) {
	longest := strings.Repeat("a", maxIdentifierLength)
	err := &executor.LingeringHolderError{
		PID: 2147483647, Table: longest + "." + longest, Watched: 30 * time.Second,
		State: "idle in transaction", TransactionAge: 26 * time.Hour,
	}
	detail := classifyApplyFailure(err, failedStep{table: longest}).detail
	require.Greater(t, len(detail), statusReasonColumnWidth, "the clamp has to cut this detail for the test to mean anything")
	const remedy = "apply again once no session holds a conflicting lock"
	at := strings.Index(detail, remedy)
	require.GreaterOrEqual(t, at, 0, detail)
	assert.LessOrEqual(t, at+len(remedy), statusReasonKeptWidth, detail)
}

func TestClassifyApplyFailureCommittedCreatePrefix(t *testing.T) {
	err := &executor.SequenceStepError{Step: 2, Total: 3, Err: errors.New("server failure")}

	failure := classifyApplyFailure(err, failedStep{table: "users"})

	assert.False(t, failure.retryable)
	assert.True(t, failure.committedPrefix)
	assert.Contains(t, failure.detail, `CREATE TABLE for "users" committed`)
	assert.Contains(t, failure.detail, "Re-plan against the current schema")
	assert.Equal(t, 1, strings.Count(failure.detail, "Re-plan"))
}

// A validation that existing rows fail names the key and the fix, ends the
// apply rather than retrying it, and leaves the row values the server quotes
// in its message out of the detail.
func TestClassifyApplyFailureBrokenForeignKey(t *testing.T) {
	err := fmt.Errorf("validate: %w", &pgconn.PgError{
		Code:           "23503",
		Message:        `insert or update on table "orders" violates foreign key constraint "orders_user_id_fkey"`,
		Detail:         `Key (user_id)=(99) is not present in table "users".`,
		ConstraintName: "orders_user_id_fkey",
	})

	failure := classifyApplyFailure(err, failedStep{table: "orders"})

	assert.False(t, failure.retryable, "rows that break the key keep breaking it until someone fixes them")
	assert.Equal(t, `existing rows in "orders" break foreign key "orders_user_id_fkey": they reference rows that do not exist. Add the missing rows or change the references, then apply again`, failure.detail)
	assert.NotContains(t, failure.detail, "99")
}

func TestClassifyApplyFailureDuplicateKey(t *testing.T) {
	err := fmt.Errorf("add unique: %w", &pgconn.PgError{
		Code:           "23505",
		Message:        `could not create unique index "users_email_key"`,
		Detail:         `Key (email)=(ada@example.com) is duplicated.`,
		ConstraintName: "users_email_key",
	})

	failure := classifyApplyFailure(err, failedStep{table: "users"})

	assert.False(t, failure.retryable, "duplicates stay until someone removes or merges them")
	assert.Equal(t, `existing rows in "users" hold duplicate values that unique key "users_email_key" does not allow. Remove or merge the duplicates, then apply again`, failure.detail)
	assert.NotContains(t, failure.detail, "ada@example.com")
}

// A column add on a table at PostgreSQL's column limit meets the same limit
// on every retry, so the apply ends at once and names how to reclaim the
// column numbers that dropped columns still hold.
func TestClassifyApplyFailureTooManyColumns(t *testing.T) {
	err := fmt.Errorf("execute: %w", &pgconn.PgError{Code: "54011", Message: "tables can have at most 1600 columns"})

	failure := classifyApplyFailure(err, failedStep{table: "events"})

	assert.False(t, failure.retryable, "the table stays at the limit until someone rebuilds it")
	assert.Equal(t, `"events", or one of its partitions or child tables, has reached PostgreSQL's limit of 1,600 columns, which counts dropped columns until the table is rebuilt (SQLSTATE 54011). `+
		`Copy whichever table is full into a new one to reclaim them (VACUUM FULL does not), then apply again`, failure.detail)
}

// Only a failure that a retry cannot clear ends the apply at once. Rows that
// break a validated constraint stay broken until someone changes them, so
// the apply fails for good and says to apply again. A lost lock budget and a
// dropped connection can clear on their own, so the drive keeps retrying them.
func TestClassifyApplyFailureRetriesOnlyWhatARetryCanClear(t *testing.T) {
	const validateSQL = `ALTER TABLE users VALIDATE CONSTRAINT users_name_check`
	validates := &schemadiff.ConstraintValidation{Constraint: "users_name_check", Def: "CHECK ((length(name) > 0)) NOT VALID"}
	brokenCheck := fmt.Errorf("validate: %w", &pgconn.PgError{Code: sqlstateCheckViolation, ConstraintName: "users_name_check"})
	lockBudget := fmt.Errorf("validate: %w", &executor.BudgetError{Cause: executor.CauseLock, Budget: 3 * time.Second, Attempts: 3})
	connection := fmt.Errorf("validate: %w", &pgconn.ConnectError{})

	check := classifyApplyFailure(brokenCheck, failedStep{schema: "public", table: "users", sql: validateSQL, validates: validates})
	assert.False(t, check.retryable, "rows that break the check do not change between retries")
	assert.Equal(t, `existing rows in "public"."users" break check constraint "users_name_check". `+
		"List them with `SELECT * FROM public.users WHERE NOT length(name) > 0 LIMIT 20`. Fix those rows, then apply again", check.detail)

	budget := classifyApplyFailure(lockBudget, failedStep{table: "users", sql: validateSQL, validates: validates})
	assert.True(t, budget.retryable, "lock contention can subside before the next retry")
	assert.True(t, budget.lockBudget)

	dropped := classifyApplyFailure(connection, failedStep{table: "users", sql: validateSQL, validates: validates})
	assert.True(t, dropped.retryable, "a connection can come back before the next retry")
	assert.Equal(t, "PostgreSQL schema change failed. See the server logs", dropped.detail)
}

// A trigger or function in the database that raises on the statement, such
// as an event trigger a DBA installed to guard DDL, raises again on every
// retry, so the apply ends at once. The detail names the SQLSTATE and the
// server log, never the message, which is untrusted text.
func TestClassifyApplyFailureRaisedByDatabaseCode(t *testing.T) {
	for _, code := range []string{sqlstateRaiseException, sqlstateAssertFailure} {
		raised := fmt.Errorf("execute: %w", &pgconn.PgError{Code: code, Message: "DROP TABLE is blocked by the DBA policy"})

		failure := classifyApplyFailure(raised, failedStep{table: "orders"})

		assert.False(t, failure.retryable, code)
		assert.Equal(t, `a trigger or function in the database refused the statement on "orders" (SQLSTATE `+code+
			`). Its message is in the server log. Change or disable it, then apply again`, failure.detail)
		assert.NotContains(t, failure.detail, "DBA policy")
	}
}

// A trigger or function in the database that raises inside a concurrent
// index build, such as a function an index expression calls, leaves the
// build's own invalid index. The retry would remove that leftover only to
// meet the same refusal, so the apply ends at once, and the detail names the
// SQLSTATE and the code to change rather than promising a retry.
func TestInvalidIndexBuildRaisedByDatabaseCodeIsTerminal(t *testing.T) {
	for _, code := range []string{sqlstateRaiseException, sqlstateAssertFailure} {
		err := fmt.Errorf("execute: %w", &executor.InvalidIndexError{
			Schema: "public", Index: "orders_total_idx", Table: "orders",
			Build:   fmt.Errorf("create index: %w", &pgconn.PgError{Code: code, Message: "total must be positive"}),
			Cleanup: executor.ErrBuildLeftInvalidIndex,
		})
		var invalidErr *executor.InvalidIndexError
		require.ErrorAs(t, err, &invalidErr)
		require.False(t, invalidErr.Code().Permanent(), "the verdict stays on the operational path")

		assert.False(t, invalidIndexRetryable(invalidErr), code)
		assert.Equal(t, `this build left its own invalid index "public"."orders_total_idx" on the target after a trigger or function in the database refused it (SQLSTATE `+code+
			`). Change the database code that refused it, or disable it, then apply again. Its message is in the server log, and the next apply removes the leftover and rebuilds the index`,
			invalidIndexDetail(invalidErr))
	}

	other := &executor.InvalidIndexError{Schema: "public", Index: "orders_total_idx", Table: "orders",
		Build: &pgconn.PgError{Code: "57014"}, Cleanup: executor.ErrBuildLeftInvalidIndex}
	assert.True(t, invalidIndexRetryable(other), "any other build cause keeps the retry")
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "orders_total_idx", Table: "orders",
		Build: &pgconn.PgError{Code: sqlstateRaiseException}, Cleanup: executor.ErrAbandonedInvalidIndex}
	assert.True(t, invalidIndexRetryable(abandoned), "only the build's own leftover carries the refusal")
}

// A failure no classifier recognizes stays retryable and names the server's
// SQLSTATE when it has one, never the server's message.
func TestClassifyApplyFailureNamesAnUnclassifiedSQLSTATE(t *testing.T) {
	failure := classifyApplyFailure(fmt.Errorf("execute: %w", &pgconn.PgError{Code: "XX000", Message: "internal detail"}), failedStep{table: "orders"})

	assert.True(t, failure.retryable)
	assert.Equal(t, "PostgreSQL schema change failed (SQLSTATE XX000). See the server logs", failure.detail)
}

// A statement the server refuses for a missing grant, such as a foreign key
// whose referenced table the engine role cannot reference, says a grant is
// missing instead of reporting a generic failure.
func TestClassifyApplyFailureMissingGrant(t *testing.T) {
	err := fmt.Errorf("add foreign key: %w", &pgconn.PgError{Code: "42501", Message: "permission denied for table users"})

	failure := classifyApplyFailure(err, failedStep{table: "orders"})

	assert.True(t, failure.retryable)
	assert.Equal(t, `the engine role lacks a privilege the statement on "orders" needs, such as REFERENCES on the table a foreign key references. The server log names it. Grant it, then retry`, failure.detail)
}

// A statement the server refuses because other objects depend on what it
// drops, such as a column a publication names, ends the apply at
// once: the dependency stays until someone removes it, so retrying cannot
// clear it. The detail names the dependents the server lists, on one line
// and cut when the list runs long, since the owner cannot read the server
// log.
func TestClassifyApplyFailureDependentObjects(t *testing.T) {
	refusal := func(detail string) error {
		return fmt.Errorf("drop column: %w", &pgconn.PgError{
			Code:    "2BP01",
			Message: `cannot drop column amt of table orders because other objects depend on it`,
			Detail:  detail,
		})
	}

	t.Run("names the dependents", func(t *testing.T) {
		failure := classifyApplyFailure(refusal("publication of table orders in publication orders_pub depends on column amt of table orders\nview order_totals depends on column amt of table orders"), failedStep{table: "orders"})
		assert.False(t, failure.retryable, "the dependency stays until someone removes it")
		assert.Equal(t, `other objects depend on what the statement on "orders" drops: publication of table orders in publication orders_pub depends on column amt of table orders, view order_totals depends on column amt of table orders. Remove the dependency, then apply again`, failure.detail)
	})

	t.Run("cuts a long list", func(t *testing.T) {
		failure := classifyApplyFailure(refusal(strings.Repeat("view v depends on column amt of table orders\n", 20)), failedStep{table: "orders"})
		assert.Contains(t, failure.detail, "…. Remove the dependency, then apply again")
		assert.Less(t, len([]rune(failure.detail)), maxDependentObjectsDetailLen+120)
	})

	t.Run("points at the server log without a list", func(t *testing.T) {
		failure := classifyApplyFailure(refusal(""), failedStep{table: "orders"})
		assert.False(t, failure.retryable)
		assert.Equal(t, `other objects depend on what the statement on "orders" drops, such as a publication that names the column. The server log names them. Remove the dependency, then apply again`, failure.detail)
	})
}

// The server log carries the objects a dependent-objects or privilege
// refusal names, which the operator-facing detail leaves out, and never a
// constraint violation's DETAIL, which quotes row values.
func TestCatalogErrorLogAttrs(t *testing.T) {
	dependents := fmt.Errorf("drop column: %w", &pgconn.PgError{
		Code:   "2BP01",
		Detail: `publication of table orders in publication orders_pub depends on column amt of table orders`,
		Hint:   `Use DROP ... CASCADE to drop the dependent objects too.`,
	})
	assert.Equal(t, []any{
		"server_detail", `publication of table orders in publication orders_pub depends on column amt of table orders`,
		"server_hint", `Use DROP ... CASCADE to drop the dependent objects too.`,
	}, catalogErrorLogAttrs(dependents))

	grant := &pgconn.PgError{Code: "42501"}
	assert.Empty(t, catalogErrorLogAttrs(grant), "a refusal with no DETAIL or HINT logs neither")

	duplicate := &pgconn.PgError{Code: "23505", Detail: `Key (email)=(ada@example.com) is duplicated.`}
	assert.Nil(t, catalogErrorLogAttrs(duplicate))
	assert.Nil(t, catalogErrorLogAttrs(errors.New("connection reset")))
}

func TestProgressResultReportsCreateSequenceLength(t *testing.T) {
	result := progressResult(engine.StateRunning, "running", time.Now(), nativeApply{
		namespace: "public",
		table:     "widgets",
		sql:       "CREATE TABLE public.widgets (id bigint PRIMARY KEY)",
		steps:     3,
	}, "")

	assert.Equal(t, "1", result.Metadata["step"])
	assert.Equal(t, "3", result.Metadata["steps_total"])
}

func newTestTracker(t *testing.T) *progress.Tracker {
	t.Helper()
	tracker, err := progress.NewTracker(progress.WallClock{})
	require.NoError(t, err)
	return tracker
}

// claimTracked claims a progress entry for key the way Apply does, failing the
// test if the claim is refused. A claim that would have to wait for a running
// entry fails once backgroundApplyDeadline passes rather than hanging.
func claimTracked(t *testing.T, eng *Engine, key string, result *engine.ProgressResult, tracker *progress.Tracker, logger *slog.Logger, shape buildShape, cancelApply context.CancelFunc, owner string) chan struct{} {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), backgroundApplyDeadline)
	defer cancel()
	done, err := eng.claimProgress(ctx, key, result, tracker, logger, shape, cancelApply, owner)
	require.NoError(t, err)
	return done
}

// TestProgressReportsExecutorStepPosition proves a poll during execution
// reads the step the executor is running from the pg-sprite tracker — not
// the first-step position the engine recorded at accept — and carries that
// step's statement in the single-line, control-free form the progress
// metadata is contracted to hold.
func TestProgressReportsExecutorStepPosition(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 3}
	tracker := newTestTracker(t)
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	req := &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}}

	before, err := eng.Progress(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "1", before.Metadata["step"], "before the executor reports, the record keeps the planned first step")
	assert.Equal(t, "3", before.Metadata["steps_total"])
	assert.NotContains(t, before.Metadata, "statement")
	for _, key := range []string{"executor_operation", "server_phase", "attempt", "blocks_done", "blocks_total", "tuples_done", "tuples_total", "lockers_done", "lockers_total"} {
		assert.NotContains(t, before.Metadata, key)
	}

	tracker.Start(3, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationBrief, "CREATE INDEX widgets_name_idx\n\tON public.widgets ((first_name || ' ' ||\x00 last_name))")

	during, err := eng.Progress(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, during.State)
	assert.Equal(t, "2", during.Metadata["step"])
	assert.Equal(t, "3", during.Metadata["steps_total"])
	assert.Equal(t, "CREATE INDEX widgets_name_idx ON public.widgets ((first_name || ' ' || last_name))", during.Metadata["statement"],
		"the statement collapses whitespace and drops control runes but keeps its SQL operators intact")
	assert.Equal(t, change.sql, during.Tables[0].DDL, "the table's DDL stays the planned change, not the step in flight")
}

// TestProgressMetadataIsStableWhilePositionIsUnchanged pins the contract the
// driver's persistence relies on: two polls of a running apply whose executor
// position has not moved return identical metadata, so the driver's
// change detection sees no difference and writes nothing. A field derived
// from the wall clock would differ on every poll and defeat that check.
func TestProgressMetadataIsStableWhilePositionIsUnchanged(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 3}
	tracker := newTestTracker(t)
	tracker.Start(3, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationBrief, "CREATE INDEX widgets_name_idx ON public.widgets (name)")
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now().Add(-time.Minute), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	req := &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}}

	first, err := eng.Progress(t.Context(), req)
	require.NoError(t, err)
	time.Sleep(2 * time.Millisecond)
	second, err := eng.Progress(t.Context(), req)
	require.NoError(t, err)

	assert.Equal(t, map[string]string{
		"phase": "preflight", "step": "2", "steps_total": "3",
		"statement":                       "CREATE INDEX widgets_name_idx ON public.widgets (name)",
		"executor_operation":              string(progress.OperationBrief),
		apitypes.CancelDeclineMetadataKey: first.Metadata[apitypes.CancelDeclineMetadataKey],
	}, first.Metadata)
	assert.NotEmpty(t, first.Metadata[apitypes.CancelDeclineMetadataKey], "a running statement that is not an index build publishes why a cancel would be declined")
	assert.Equal(t, first.Metadata, second.Metadata)
}

// TestSanitizeStatementText pins the statement metadata contract: one line,
// no control or format runes, bounded length, and otherwise the SQL exactly
// as the executor runs it — a reason may trade its pipes for slashes because
// it is prose, but a statement's pipes are operators.
func TestSanitizeStatementText(t *testing.T) {
	t.Run("keeps SQL operators and collapses layout", func(t *testing.T) {
		got := sanitizeStatementText("SELECT 1 | 2,\n\ta || b\u202e FROM t\r\n")
		assert.Equal(t, "SELECT 1 | 2, a || b FROM t", got)
	})
	t.Run("clamps on a rune boundary with an ellipsis", func(t *testing.T) {
		long := strings.Repeat("é", maxStatementMetadataLen+40)
		got := sanitizeStatementText(long)
		runes := []rune(got)
		assert.Len(t, runes, maxStatementMetadataLen)
		assert.Equal(t, '…', runes[len(runes)-1])
		assert.Equal(t, strings.Repeat("é", maxStatementMetadataLen-1), string(runes[:len(runes)-1]))
	})
	t.Run("leaves a statement at the limit untouched", func(t *testing.T) {
		exact := strings.Repeat("x", maxStatementMetadataLen)
		assert.Equal(t, exact, sanitizeStatementText(exact))
	})
}

// TestPublishProgressKeepsTerminalPositionAsPublished proves a terminal
// result answers with the position folded in at publish time: a later poll
// never re-reads the tracker for a finished apply.
func TestPublishProgressKeepsTerminalPositionAsPublished(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 2}
	tracker := newTestTracker(t)
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationBrief, "CREATE INDEX widgets_name_idx ON public.widgets (name)")
	tracker.Finish(errors.New("boom"))

	terminal := progressResult(engine.StateFailed, "failed", time.Now(), change, "detail")
	require.NoError(t, executorProgressMetadata(t.Context(), tracker, terminal))
	eng.publishProgress("task-a", terminal, slog.Default())

	got, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}})
	require.NoError(t, err)
	assert.Equal(t, engine.StateFailed, got.State)
	assert.Equal(t, "2", got.Metadata["step"])
	assert.Equal(t, "2", got.Metadata["steps_total"])
	assert.Equal(t, "CREATE INDEX widgets_name_idx ON public.widgets (name)", got.Metadata["statement"])
}

// backgroundApplyDeadline bounds how long a unit test waits for the
// engine's background apply drive to publish, or for a blocked call to
// return. The drives under test run a scripted executor, so anything close
// to this is a hang, not a slow target.
const backgroundApplyDeadline = 10 * time.Second

// scriptedExecutor stands in for pg-sprite's executor behind the engine's
// execute seam. It hands the tracker the drive gave it to the test, then
// waits to be released so the test can poll the engine mid-execution, and
// returns whatever outcome the test scripted.
type scriptedExecutor struct {
	trackers    chan *progress.Tracker
	envelopes   chan applyEnvelope
	released    chan struct{}
	releaseOnce sync.Once
	run         func(tracker *progress.Tracker) error
	// ended, when set, is what the executor returns when the drive's
	// context ends while it is parked; otherwise it returns the context's
	// error.
	ended func(ctxErr error) error
}

// applyEnvelope is what the drive handed the executor: the change as the
// drive resolved it and the deadline of the context it runs under, read at
// observed so a test can measure the time the drive granted.
type applyEnvelope struct {
	change      nativeApply
	deadline    time.Time
	hasDeadline bool
	observed    time.Time
}

func newScriptedExecutor(run func(tracker *progress.Tracker) error) *scriptedExecutor {
	return &scriptedExecutor{
		trackers:  make(chan *progress.Tracker, 1),
		envelopes: make(chan applyEnvelope, 1),
		released:  make(chan struct{}),
		run:       run,
	}
}

func (s *scriptedExecutor) execute(ctx context.Context, _ targetConn, change nativeApply, _ int64, tracker *progress.Tracker, _ *slog.Logger) error {
	deadline, hasDeadline := ctx.Deadline()
	s.envelopes <- applyEnvelope{change: change, deadline: deadline, hasDeadline: hasDeadline, observed: time.Now()}
	s.trackers <- tracker
	select {
	case <-s.released:
	case <-ctx.Done():
		if s.ended != nil {
			return s.ended(ctx.Err())
		}
		return ctx.Err()
	}
	return s.run(tracker)
}

// release lets the parked executor return. It is safe to call more than
// once, so a test can release mid-way and cleanup can release again for a
// test that failed before it got there — otherwise the drive would stay
// parked and Drain would wait on it for the apply ceiling.
func (s *scriptedExecutor) release() {
	s.releaseOnce.Do(func() { close(s.released) })
}

// tracker returns the tracker the drive handed the executor, failing the
// test if the drive never reached it.
func (s *scriptedExecutor) tracker(t *testing.T) *progress.Tracker {
	t.Helper()
	select {
	case tracker := <-s.trackers:
		return tracker
	case <-time.After(backgroundApplyDeadline):
		t.Fatal("the background drive never reached the executor")
		return nil
	}
}

// envelope returns what the drive handed the executor, failing the test if
// the drive never reached it.
func (s *scriptedExecutor) envelope(t *testing.T) applyEnvelope {
	t.Helper()
	select {
	case env := <-s.envelopes:
		require.True(t, env.hasDeadline, "the drive must bound the executor's context")
		return env
	case <-time.After(backgroundApplyDeadline):
		t.Fatal("the background drive never reached the executor")
		return applyEnvelope{}
	}
}

// applyAlterUsers accepts one native-safe ALTER on public.users through
// applyChange.
func applyAlterUsers(t *testing.T, eng *Engine, scripted *scriptedExecutor, key string, logger *slog.Logger) {
	t.Helper()
	applyChange(t, eng, scripted, key, "ALTER TABLE public.users ADD COLUMN email text", logger)
}

// applyChange wires scripted in as eng's executor and accepts one change on
// public.users through Apply under key, logging to logger, with credentials
// the executor never dials. When the test ends the executor is released and
// the engine drained, in that order, so a drive parked at the executor
// cannot outlive the test or hold Drain open.
func applyChange(t *testing.T, eng *Engine, scripted *scriptedExecutor, key, ddl string, logger *slog.Logger) {
	t.Helper()
	applyChangeUnder(t, t.Context(), eng, scripted, key, ddl, logger)
}

// applyChangeUnder is applyChange with the Apply made under ctx, so a test
// can name the owner the change is started for.
func applyChangeUnder(t *testing.T, ctx context.Context, eng *Engine, scripted *scriptedExecutor, key, ddl string, logger *slog.Logger) {
	t.Helper()
	eng.execute = scripted.execute
	t.Cleanup(eng.Drain)
	t.Cleanup(scripted.release)
	accepted, err := eng.Apply(ctx, &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{
			Namespace: "public",
			TableChanges: []engine.TableChange{{
				Table: "users", DDL: ddl,
			}},
		}},
		Credentials: &engine.Credentials{DSN: "postgres://schemabot:secret@db.invalid/app?sslmode=disable"},
		ResumeState: &engine.ResumeState{MigrationContext: key},
		Logger:      logger,
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted)
}

// pollProgress reads the engine's progress for key.
func pollProgress(t *testing.T, eng *Engine, key string) *engine.ProgressResult {
	t.Helper()
	got, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
	require.NoError(t, err)
	return got
}

// TestApplyRegistersExecutorTracker proves Apply hands the executor the very
// tracker it claimed for the progress record, so a poll during execution
// reads the step the executor is running, and the terminal result published
// when the executor returns carries the position the executor finished at.
// The poll-time tests above inject the tracker through claimProgress
// directly; this one pins the wiring they take for granted, end to end
// through the apply drive.
func TestApplyRegistersExecutorTracker(t *testing.T) {
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Finish(nil)
		return nil
	})
	eng := New()
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))

	tracker := scripted.tracker(t)
	eng.mu.Lock()
	tracked := eng.progress[key]
	eng.mu.Unlock()
	require.NotNil(t, tracked, "Apply must claim a progress record under the task identity")
	require.Same(t, tracker, tracked.tracker, "the executor must feed the tracker the progress record reads")

	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationBrief, "ALTER TABLE public.users ADD COLUMN email text")
	during := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateRunning, during.State)
	assert.Equal(t, "2", during.Metadata["step"], "a poll mid-execution reads the executor's live step")
	assert.Equal(t, "2", during.Metadata["steps_total"])

	scripted.release()
	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond, "the drive must publish a terminal result once the executor returns")
	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateCompleted, terminal.State)
	assert.Equal(t, "2", terminal.Metadata["step"], "the terminal result carries the position the executor finished at")
	assert.Equal(t, "2", terminal.Metadata["steps_total"])
	assert.Equal(t, "ALTER TABLE public.users ADD COLUMN email text", terminal.Metadata["statement"])
}

// An executor cancellation is this apply's operator cancellation only when
// the engine recorded that it sent the signal. A successful cleanup is named
// in the terminal summary without changing the cancelled outcome.
func TestApplyClassifiesRequestedConcurrentBuildCancel(t *testing.T) {
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Finish(errors.New("cancelled"))
		return &cancelledIndexCleanupError{verdict: &executor.InvalidIndexError{
			Schema: "public", Index: "users_email_idx", Table: "users",
			Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex,
		}, cleaned: true, dropped: []executor.DroppedIndex{{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}}
	})
	eng := New()
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))
	scripted.tracker(t)
	eng.mu.Lock()
	eng.progress[key].cancelRequested = true
	eng.mu.Unlock()
	scripted.release()

	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond)
	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateCancelled, terminal.State)
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" was removed`, terminal.ErrorMessage)
}

func TestApplyKeepsCancelledOutcomeWhenIndexCleanupFails(t *testing.T) {
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Finish(errors.New("cancelled"))
		return &cancelledIndexCleanupError{verdict: &executor.InvalidIndexError{
			Schema: "public", Index: "users_email_idx", Table: "users",
			Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex,
		}, existing: &executor.InvalidIndexError{Schema: "public", Index: "pgsprite_abandoned_42"}}
	})
	eng := New()
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))
	scripted.tracker(t)
	eng.mu.Lock()
	eng.progress[key].cancelRequested = true
	eng.mu.Unlock()
	scripted.release()

	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond)
	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateCancelled, terminal.State)
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."pgsprite_abandoned_42" remains until someone removes it. See the PostgreSQL invalid-index recovery guidance`, terminal.ErrorMessage)
}

// A build cancelled from outside SchemaBot — an operator's pg_cancel_backend,
// a connection reaper — is not a cancel nobody asked for: with no cancel
// recorded on the apply it is a retryable failure whose leftover index the
// next drive recovers.
func TestApplyTreatsAnUnrequestedCancellationAsAFailure(t *testing.T) {
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Finish(errors.New("cancelled"))
		return &executor.InvalidIndexError{
			Schema: "public", Index: "users_email_idx", Table: "users",
			Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex,
		}
	})
	eng := New()
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))
	scripted.tracker(t)
	scripted.release()

	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond)
	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateFailed, terminal.State)
	assert.True(t, terminal.Retryable)
	assert.Contains(t, terminal.ErrorMessage, "users_email_idx")
}

const concurrentIndexDDL = "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)"

// applyConcurrentIndex accepts one concurrent index build on public.users
// through applyChange.
func applyConcurrentIndex(t *testing.T, eng *Engine, scripted *scriptedExecutor, key string) {
	t.Helper()
	applyChange(t, eng, scripted, key, concurrentIndexDDL, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// A cancel issued while the drive has not yet reserved a build backend cannot
// signal anything, so the engine ends the drive's own context; the executor
// returns the cancellation, the drive publishes it as this cancel, and the
// cancel is answered from that outcome.
func TestCancelEndsAConcurrentBuildThroughTheApplyDrive(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error {
		return errors.New("the executor must be ended by its context, not released")
	})
	eng := New()
	const key = "task-a"
	applyConcurrentIndex(t, eng, scripted, key)
	scripted.tracker(t)

	result, err := eng.Cancel(t.Context(), &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
	require.NoError(t, err)
	assert.True(t, result.Accepted)

	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateCancelled, terminal.State)
	assert.Equal(t, "Concurrent index build cancelled", terminal.ErrorMessage)
}

// A halt for shutdown ends a running concurrent build without recording a
// cancel: the outcome the drive publishes is the executor's failure, so the
// apply stays active for another driver to claim and recover the leftover.
func TestHaltForShutdownEndsConcurrentBuildsWithoutRecordingACancel(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error {
		return errors.New("the executor must be ended by its context, not released")
	})
	eng := New()
	const key = "task-a"
	applyConcurrentIndex(t, eng, scripted, key)
	scripted.tracker(t)

	ctx, cancel := context.WithTimeout(t.Context(), backgroundApplyDeadline)
	defer cancel()
	require.NoError(t, eng.HaltForShutdown(ctx))

	terminal := pollProgress(t, eng, key)
	assert.True(t, terminal.State.IsTerminal(), "the halted drive must have published before the halt returned")
	assert.NotEqual(t, engine.StateCancelled, terminal.State, "a halt is not an operator cancel")
}

// One engine serves every drive of a target in this process. A drive that
// hands its apply back halts the build it started and leaves the build
// another drive started running.
func TestHaltWorkOwnedByEndsOnlyThatOwnersBuild(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error {
		return errors.New("the executor must be ended by its context, not released")
	})
	eng := New()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	applyChangeUnder(t, engine.WithWorkOwner(t.Context(), "drive-a"), eng, scripted, "task-a", concurrentIndexDDL, discard)
	scripted.envelope(t)
	scripted.tracker(t)
	applyChangeUnder(t, engine.WithWorkOwner(t.Context(), "drive-b"), eng, scripted, "task-b", concurrentIndexDDL, discard)
	scripted.envelope(t)
	scripted.tracker(t)

	ctx, cancel := context.WithTimeout(t.Context(), backgroundApplyDeadline)
	defer cancel()
	require.NoError(t, eng.HaltWorkOwnedBy(ctx, "drive-a"))

	assert.True(t, pollProgress(t, eng, "task-a").State.IsTerminal(), "drive-a's build came down before the halt returned")
	assert.Equal(t, engine.StateRunning, pollProgress(t, eng, "task-b").State, "drive-b's build is not drive-a's to halt")
}

// A drive that hands its apply back halts a constraint validation it started,
// as it does an index build: the scan can run for hours, and left running it
// would hold the table's lock under a lease nobody renews. The halt records
// no cancel, so the drive publishes a retryable failure and the next driver
// validates the constraint, which stayed NOT VALID.
func TestHaltWorkOwnedByEndsAValidationWithoutRecordingACancel(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error {
		return errors.New("the executor must be ended by its context, not released")
	})
	eng := New()
	eng.execute = scripted.execute
	t.Cleanup(eng.Drain)
	t.Cleanup(scripted.release)
	record, err := json.Marshal(reviewedUserKey())
	require.NoError(t, err)
	const key = "task-validate"
	accepted, err := eng.Apply(engine.WithWorkOwner(t.Context(), "drive-a"), &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "orders", DDL: reviewedValidationSQL,
			Metadata: map[string]string{reviewedValidationMetadataKey: string(record)},
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://schemabot:secret@db.invalid/app?sslmode=disable"},
		ResumeState: &engine.ResumeState{MigrationContext: key},
		Logger:      slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted)
	scripted.envelope(t)
	scripted.tracker(t)

	ctx, cancel := context.WithTimeout(t.Context(), backgroundApplyDeadline)
	defer cancel()
	require.NoError(t, eng.HaltWorkOwnedBy(ctx, "drive-a"))

	terminal := pollProgress(t, eng, key)
	require.Equal(t, engine.StateFailed, terminal.State, "a halt is not an operator cancel")
	assert.True(t, terminal.Retryable, "the next driver validates the constraint the halt left NOT VALID")
}

// An operator cancels an apply while it validates a constraint. PostgreSQL
// cancels only index builds, so the cancel is refused, and the refusal says
// when the validation ends on its own and what it leaves if the scan runs
// out, instead of leaving the operator to wait without a bound.
func TestCancelOfAValidationNamesItsBound(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error {
		return errors.New("the executor must be ended by its context, not released")
	})
	eng := New()
	eng.execute = scripted.execute
	t.Cleanup(eng.Drain)
	t.Cleanup(scripted.release)
	record, err := json.Marshal(reviewedUserKey())
	require.NoError(t, err)
	const key = "task-validate"
	accepted, err := eng.Apply(engine.WithWorkOwner(t.Context(), "drive-a"), &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "orders", DDL: reviewedValidationSQL,
			Metadata: map[string]string{reviewedValidationMetadataKey: string(record)},
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://schemabot:secret@db.invalid/app?sslmode=disable"},
		ResumeState: &engine.ResumeState{MigrationContext: key},
		Logger:      slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted)
	scripted.envelope(t)
	scripted.tracker(t)

	_, err = eng.Cancel(t.Context(), &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
	require.Error(t, err)
	assert.True(t, engine.IsUnsupportedOperation(err))
	assert.True(t, engine.DeclinesRunningStepOnly(err), "the decline speaks for the running validation, so a queued step can still be cancelled")
	assert.Equal(t, "A running constraint validation cannot be interrupted: it runs until its scan finishes, at most 1d, and leaves the constraint `NOT VALID` if the scan runs out of time", err.Error())
	assert.Equal(t, engine.StateRunning, pollProgress(t, eng, key).State, "a refused cancel leaves the validation running")

	ctx, cancel := context.WithTimeout(t.Context(), backgroundApplyDeadline)
	defer cancel()
	require.NoError(t, eng.HaltWorkOwnedBy(ctx, "drive-a"))
}

// A validation apply's ceiling leaves room for the setup ahead of the scan and
// for every lock retry before the attempt that scans, so the server's timer,
// not the ceiling, ends an over-long scan and the refusal names the option.
func TestValidationCeilingCoversSetupAndLockRetries(t *testing.T) {
	policy := executor.DefaultRetryPolicy()
	lockRetries := time.Duration(policy.MaxAttempts-1) * (optimisticLockTimeout + policy.MaxBackoff)
	assert.Equal(t, 8*time.Second, lockRetries, "two lock waits of the short budget, each followed by the longest backoff")
	assert.Equal(t, DefaultValidateMaxDuration+concurrentIndexHeadroom+lockRetries, validationCeiling(DefaultValidateMaxDuration))
	assert.Equal(t, time.Second+concurrentIndexHeadroom+time.Duration(policy.MaxAttempts-1)*(500*time.Millisecond+policy.MaxBackoff), validationCeiling(time.Second),
		"a short bound's lock retries wait half the bound each")
}

// A validation's lock wait keeps the short lock budget, and gets half the
// bound when the bound is shorter, so the lock wait always ends before the
// bound's statement timer and lock contention is never read as an over-long
// scan.
func TestValidationLockBudgetEndsBeforeTheBound(t *testing.T) {
	assert.Equal(t, optimisticLockTimeout, validationLockBudget(DefaultValidateMaxDuration))
	assert.Equal(t, optimisticLockTimeout, validationLockBudget(2*optimisticLockTimeout))
	assert.Equal(t, 500*time.Millisecond, validationLockBudget(time.Second))
	assert.Equal(t, time.Millisecond, validationLockBudget(MinValidateMaxDuration), "the shortest bound still leaves a whole-millisecond lock wait")
}

// A halt for shutdown leaves plain DDL to finish, so a statement that will not
// return within the shutdown budget is reported as still holding the target
// rather than interrupted.
func TestHaltForShutdownLeavesPlainDDLToFinish(t *testing.T) {
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Finish(nil)
		return nil
	})
	eng := New()
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))
	scripted.tracker(t)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := eng.HaltForShutdown(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "still running on the target")
	assert.Equal(t, engine.StateRunning, pollProgress(t, eng, key).State, "plain DDL is not interrupted by a halt")

	scripted.release()
	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond)
	assert.Equal(t, engine.StateCompleted, pollProgress(t, eng, key).State)
}

// TestTerminalPublishReportsAnUnfinishedExecutorBuild pins the guard on the
// terminal publish's premise: an executor that returns while its tracker
// still reports a live build has broken the contract the fold-in relies on,
// and the drive says so — the terminal result carries the tracker's
// last-known position and the failed read is logged under the apply's
// identifiers — instead of publishing silently as though the position were
// final.
func TestTerminalPublishReportsAnUnfinishedExecutorBuild(t *testing.T) {
	session := &indexProgressSession{err: errors.New("connection reset by peer")}
	scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
		tracker.Start(2, progress.OperationAdmitting)
		tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)")
		tracker.SetConcurrentBuild(session, 42)
		return errors.New("executor returned mid-build")
	})
	eng := New()
	var logs bytes.Buffer
	const key = "task-a"
	applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(&logs, nil)))
	scripted.tracker(t)
	scripted.release()

	require.Eventually(t, func() bool {
		return pollProgress(t, eng, key).State.IsTerminal()
	}, backgroundApplyDeadline, 10*time.Millisecond)
	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateFailed, terminal.State)
	assert.Equal(t, "2", terminal.Metadata["step"], "the terminal result keeps the tracker's last-known position")
	assert.Equal(t, "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", terminal.Metadata["statement"])
	assert.True(t, session.queried, "the terminal fold-in reads the tracker the executor left active")
	assert.Contains(t, logs.String(), "terminal progress reports the last-known executor position")
	assert.Contains(t, logs.String(), "task_id=task-a")
	assert.Contains(t, logs.String(), "connection reset by peer")
}

// blockingProgressSession is a reserved build session whose progress read
// parks until the test releases it, so a test can hold a tracker read open
// and observe what else the engine lets through meanwhile.
type blockingProgressSession struct {
	started chan struct{}
	release chan struct{}
}

func (s *blockingProgressSession) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	close(s.started)
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return failingRow{err: errors.New("progress read released")}
}

// TestProgressReadsTheTrackerOutsideTheEngineLock proves a poll's tracker
// read — a database round trip for an active concurrent index build — never
// holds the engine lock: while one poll is parked on the server, Apply's
// claim and the drive's terminal publish still go through. Otherwise a slow
// progress view would stall every apply the engine tracks.
func TestProgressReadsTheTrackerOutsideTheEngineLock(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 2}
	tracker := newTestTracker(t)
	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)")
	session := &blockingProgressSession{started: make(chan struct{}), release: make(chan struct{})}
	tracker.SetConcurrentBuild(session, 42)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), tracker, logger, buildShape{}, nil, "")

	polled := make(chan error, 1)
	go func() {
		_, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}})
		polled <- err
	}()
	select {
	case <-session.started:
	case <-time.After(backgroundApplyDeadline):
		t.Fatal("the poll never reached the tracker's progress read")
	}

	claimed := make(chan struct{})
	go func() {
		defer close(claimed)
		claimTracked(t, eng, "task-b", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), newTestTracker(t), logger, buildShape{}, nil, "")
		eng.publishProgress("task-b", progressResult(engine.StateCompleted, "completed", time.Now(), change, ""), logger)
	}()
	select {
	case <-claimed:
	case <-time.After(backgroundApplyDeadline):
		t.Fatal("a claim and publish waited behind another apply's tracker read")
	}

	close(session.release)
	select {
	case err := <-polled:
		require.NoError(t, err, "a failed tracker read is logged, not returned to the poller")
	case <-time.After(backgroundApplyDeadline):
		t.Fatal("the parked poll did not return once its read was released")
	}
}

// TestProgressNeverReadsTheTrackerForATerminalApply proves a poll on a
// published terminal result answers from the record alone: even a tracker
// that still holds an active build session is not consulted, so a finished
// apply's poll never reaches the target.
func TestProgressNeverReadsTheTrackerForATerminalApply(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 2}
	tracker, session := activeBuildTracker(t, errors.New("progress view unavailable"))
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	terminal := progressResult(engine.StateFailed, "failed", time.Now(), change, "detail")
	terminal.Metadata["step"] = "2"
	eng.publishProgress("task-a", terminal, slog.Default())

	got, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}})

	require.NoError(t, err)
	assert.Equal(t, engine.StateFailed, got.State)
	assert.Equal(t, "2", got.Metadata["step"])
	assert.False(t, session.queried, "a terminal poll must not read the tracker")
}

// TestExecutorProgressReadOutlivesTheSessionStatementTimeout pins the order
// of the two deadlines on a tracker read: the apply pool leaves pg-sprite's
// default statement_timeout on every session, and the engine's read deadline
// must sit past it, so a slow progress query is cancelled by the server —
// which hands the session back intact — before the client gives up on the
// socket and closes the connection the build's failure verdict runs on.
func TestExecutorProgressReadOutlivesTheSessionStatementTimeout(t *testing.T) {
	cfg, err := spritePoolConfig("postgres://schemabot:secret@db.invalid/app", "")
	require.NoError(t, err)
	require.Zero(t, cfg.StatementTimeout, "the apply pool runs under pg-sprite's default statement_timeout")
	require.Positive(t, executorProgressReadHeadroom)
	assert.Greater(t, executorProgressReadTimeout, dbconn.DefaultStatementTimeout)
	assert.Equal(t, dbconn.DefaultStatementTimeout+executorProgressReadHeadroom, executorProgressReadTimeout)
}

// indexProgressSession stands in for the session the executor reserves for a
// concurrent index build, with a progress view whose read fails. It records
// the context the read arrived on so a test can check how the engine bounds
// it.
type indexProgressSession struct {
	err             error
	queried         bool
	cancelledAtRead error
	hadDeadline     bool
}

func (s *indexProgressSession) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	s.queried = true
	s.cancelledAtRead = ctx.Err()
	_, s.hadDeadline = ctx.Deadline()
	return failingRow{err: s.err}
}

type failingRow struct{ err error }

func (r failingRow) Scan(...any) error { return r.err }

// indexProgressRow is one row of pg_stat_progress_create_index as pg-sprite
// scans it: phase, blocks, tuples, lockers, then the current locker's PID.
type indexProgressRow struct {
	phase                     string
	blocksDone, blocksTotal   uint64
	tuplesDone, tuplesTotal   uint64
	lockersTotal, lockersDone uint64
	currentLockerPID          int32
}

func (r indexProgressRow) Scan(dest ...any) error {
	*(dest[0].(*string)) = r.phase
	*(dest[1].(*uint64)) = r.blocksDone
	*(dest[2].(*uint64)) = r.blocksTotal
	*(dest[3].(*uint64)) = r.tuplesDone
	*(dest[4].(*uint64)) = r.tuplesTotal
	*(dest[5].(*uint64)) = r.lockersTotal
	*(dest[6].(*uint64)) = r.lockersDone
	pid := r.currentLockerPID
	*(dest[7].(**int32)) = &pid
	return nil
}

// heapScanRow is a btree build part-way through its first heap scan.
var heapScanRow = indexProgressRow{
	phase: "building index: scanning table", blocksDone: 25, blocksTotal: 40,
	tuplesDone: 12, tuplesTotal: 30, lockersTotal: 4, lockersDone: 2, currentLockerPID: 31337,
}

// publishedIndexProgressSession answers every progress read with the row it
// currently holds, or with no row at all when the build has left the view.
type publishedIndexProgressSession struct {
	row    *indexProgressRow
	onRead func()
}

func (s *publishedIndexProgressSession) QueryRow(context.Context, string, ...any) pgx.Row {
	if s.onRead != nil {
		s.onRead()
	}
	if s.row == nil {
		return failingRow{err: pgx.ErrNoRows}
	}
	return *s.row
}

func claimRunningIndexBuild(t *testing.T, eng *Engine, session *publishedIndexProgressSession) *progress.Tracker {
	t.Helper()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE INDEX widgets_name_idx ON public.widgets (name)", steps: 2}
	tracker := newTestTracker(t)
	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)")
	tracker.SetAttempt(3)
	tracker.SetConcurrentBuild(session, 42)
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "running", time.Now(), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	return tracker
}

func pollRunningIndexBuild(t *testing.T, eng *Engine) *engine.ProgressResult {
	t.Helper()
	got, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}})
	require.NoError(t, err)
	return got
}

// TestProgressReportsExecutorDetailAndBuildPercent proves a poll during a
// concurrent index build carries the executor's operation class and attempt,
// the server's phase and every counter of its progress row, and pg-sprite's
// whole-build percent rounded down to a whole number, on the apply and its
// table alike.
func TestProgressReportsExecutorDetailAndBuildPercent(t *testing.T) {
	eng := New()
	row := heapScanRow
	claimRunningIndexBuild(t, eng, &publishedIndexProgressSession{row: &row})

	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, "concurrent-index-build", got.Metadata["executor_operation"])
	assert.Equal(t, "building index: scanning table", got.Metadata["server_phase"])
	assert.Equal(t, "3", got.Metadata["attempt"])
	assert.Equal(t, "25", got.Metadata["blocks_done"])
	assert.Equal(t, "40", got.Metadata["blocks_total"])
	assert.Equal(t, "12", got.Metadata["tuples_done"])
	assert.Equal(t, "30", got.Metadata["tuples_total"])
	assert.Equal(t, "2", got.Metadata["lockers_done"])
	assert.Equal(t, "4", got.Metadata["lockers_total"])
	assert.NotContains(t, got.Metadata, "current_locker_pid")
	assert.Equal(t, 21, got.Tables[0].Progress, "pg-sprite places 25 of 40 heap blocks at 21.88% of the build, rounded down")
	assert.Equal(t, got.Tables[0].Progress, got.Progress, "the apply and its table report the same percent")
	assert.Equal(t, "21.88", got.Metadata["percent"], "the metadata keeps pg-sprite's percent with its decimals")
}

// TestProgressReportsHonestZerosWhileWaitingForWriters proves a phase that
// publishes no block work still reports every counter: a build parked behind
// writers reports zero lockers cleared and zero blocks, not missing keys, and
// its percent is pg-sprite's position for the phase on the whole build, not
// a division of the zero block total.
func TestProgressReportsHonestZerosWhileWaitingForWriters(t *testing.T) {
	eng := New()
	row := indexProgressRow{phase: "waiting for writers before validation", lockersTotal: 3}
	claimRunningIndexBuild(t, eng, &publishedIndexProgressSession{row: &row})

	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, "0", got.Metadata["lockers_done"])
	assert.Equal(t, "3", got.Metadata["lockers_total"])
	assert.Equal(t, "0", got.Metadata["blocks_done"])
	assert.Equal(t, "0", got.Metadata["blocks_total"])
	assert.Equal(t, "0", got.Metadata["tuples_done"])
	assert.Equal(t, "0", got.Metadata["tuples_total"])
	assert.Equal(t, 50, got.Tables[0].Progress, "the build is behind it, validation ahead of it")
	assert.Equal(t, 50, got.Progress)
}

// TestProgressKeepsLastKnownPercentWithoutABuildRow proves the derived
// percent is part of the last-known position: once a poll has placed the
// build on the whole scale, a later poll that finds no progress row — the
// build between phases, its session released, or the view unreadable —
// answers with that percent instead of the record's pre-execution zero, and
// the next row moves it forward again.
func TestProgressKeepsLastKnownPercentWithoutABuildRow(t *testing.T) {
	eng := New()
	row := heapScanRow
	session := &publishedIndexProgressSession{row: &row}
	claimRunningIndexBuild(t, eng, session)
	require.Equal(t, 21, pollRunningIndexBuild(t, eng).Tables[0].Progress)

	session.row = nil
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, 21, got.Tables[0].Progress, "no row keeps the last-known percent")
	assert.Equal(t, 21, got.Progress)
	assert.Equal(t, "21.88", got.Metadata["percent"], "no row keeps the last-known precise percent")
	assert.NotContains(t, got.Metadata, "blocks_done", "no row publishes no counters")

	validation := indexProgressRow{phase: "index validation: scanning table", blocksDone: 40, blocksTotal: 40}
	session.row = &validation
	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, 95, got.Tables[0].Progress, "a completed validation scan stays below 100 until the apply completes")
	assert.Equal(t, "40", got.Metadata["blocks_done"])
}

// TestProgressNeverRegressesWithinABuild proves a row that derives a lower
// percent than the record already carries is a stale reading — a build
// moves through its phases in one direction — so the poll answers with the
// record's percent and the record keeps it, rather than the earlier reading
// being pinned as the last-known position.
func TestProgressNeverRegressesWithinABuild(t *testing.T) {
	eng := New()
	validation := indexProgressRow{phase: "index validation: scanning table", blocksDone: 40, blocksTotal: 40}
	session := &publishedIndexProgressSession{row: &validation}
	claimRunningIndexBuild(t, eng, session)
	require.Equal(t, 95, pollRunningIndexBuild(t, eng).Tables[0].Progress)

	stale := heapScanRow
	session.row = &stale
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, 95, got.Tables[0].Progress, "a row from an earlier phase does not pull the percent back")
	assert.Equal(t, 95, got.Progress)
	assert.Equal(t, "95.00", got.Metadata["percent"], "nor the precise percent")
	assert.Equal(t, "25", got.Metadata["blocks_done"], "the counters still report the row that was read")

	session.row = nil
	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, 95, got.Tables[0].Progress, "the record kept the later position")
	assert.Equal(t, 95, got.Progress)
}

// TestProgressDecimalsNeverRegressWithinAWholePercent proves the decimals
// follow the same rule as the whole percent: 24 and 25 of 40 heap blocks both
// round down to 21%, so only the precise percent shows that the 24-block row
// is the stale one, and the poll answers with the record's 21.88 rather than
// stepping back to 21.00.
func TestProgressDecimalsNeverRegressWithinAWholePercent(t *testing.T) {
	eng := New()
	row := heapScanRow
	session := &publishedIndexProgressSession{row: &row}
	claimRunningIndexBuild(t, eng, session)
	require.Equal(t, "21.88", pollRunningIndexBuild(t, eng).Metadata["percent"])

	stale := heapScanRow
	stale.blocksDone = 24
	session.row = &stale
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, "21.88", got.Metadata["percent"], "a stale row in the same whole percent does not pull the decimals back")
	assert.Equal(t, 21, got.Progress)

	session.row = nil
	assert.Equal(t, "21.88", pollRunningIndexBuild(t, eng).Metadata["percent"], "the record kept the later reading")
}

// An apply builds an index in step 2 of 4, runs an ALTER TABLE in step 3, and
// builds a second index in step 4. While step 3 runs, the apply reports no
// precise percent, because the build it described has ended. Step 4's build
// starts its own percent from its first reading instead of being held at the
// first build's 21.88.
func TestPrecisePercentBelongsToTheIndexBuildInFlight(t *testing.T) {
	eng := New()
	row := heapScanRow
	tracker := claimRunningIndexBuild(t, eng, &publishedIndexProgressSession{row: &row})
	require.Equal(t, "21.88", pollRunningIndexBuild(t, eng).Metadata["percent"])

	tracker.StartStep(3, progress.OperationBrief, "ALTER TABLE public.widgets ADD COLUMN note text")
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, "3", got.Metadata["step"])
	assert.NotContains(t, got.Metadata, "percent", "another step is in flight")
	assert.NotContains(t, pollRunningIndexBuild(t, eng).Metadata, "percent", "the record no longer carries the first build's percent")

	early := heapScanRow
	early.blocksDone = 4
	tracker.StartStep(4, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_note_idx ON public.widgets (note)")
	tracker.SetConcurrentBuild(&publishedIndexProgressSession{row: &early}, 43)
	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, "4", got.Metadata["step"])
	assert.Equal(t, "3.50", got.Metadata["percent"], "the second build reports its own reading")
	assert.Equal(t, 3, got.Progress)
	assert.Equal(t, "3.50", pollRunningIndexBuild(t, eng).Metadata["percent"], "the record keeps the second build's reading")
}

// A partitioned index build on events builds events_2025's index in step 2
// of 3, attaches it, and builds events_2026's index in step 3. Each
// partition's build is its own step, so events_2026 reports its own reading
// from its first poll instead of being held at events_2025's 21.88.
func TestPartitionedBuildReportsEachPartitionsOwnPercent(t *testing.T) {
	eng := New()
	first := heapScanRow
	change := nativeApply{namespace: "public", table: "events", sql: "CREATE INDEX events_kind_idx ON public.events (kind)", steps: 1, partitionedIndex: true}
	tracker := newTestTracker(t)
	tracker.Start(3, progress.OperationBrief)
	tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY events_2025_kind_idx ON public.events_2025 (kind)")
	tracker.SetConcurrentBuild(&publishedIndexProgressSession{row: &first}, 42)
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "running", time.Now(), change, ""), tracker, slog.Default(), change.buildShape(eng.validateMaxDuration), nil, "")
	got := pollRunningIndexBuild(t, eng)
	require.Equal(t, "2", got.Metadata["step"])
	require.Equal(t, "21.88", got.Metadata["percent"])

	tracker.StartStep(2, progress.OperationBrief, "ALTER INDEX public.events_kind_idx ATTACH PARTITION public.events_2025_kind_idx")
	assert.NotContains(t, pollRunningIndexBuild(t, eng).Metadata, "percent", "the attach is not an index build")

	second := heapScanRow
	second.blocksDone = 4
	tracker.StartStep(3, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY events_2026_kind_idx ON public.events_2026 (kind)")
	tracker.SetConcurrentBuild(&publishedIndexProgressSession{row: &second}, 43)
	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, "3", got.Metadata["step"])
	assert.Equal(t, "3", got.Metadata["steps_total"])
	assert.Equal(t, "3.50", got.Metadata["percent"], "events_2026 reports its own reading")
	assert.Equal(t, 3, got.Progress)
}

// Two polls clone the record while it still reads 0%. The first stores a
// reading of 0.10%; the second finds no progress row and derives nothing. The
// second poll adopts the stored 0.10% instead of showing the build as just
// starting.
func TestOverlappingPollWithNoReadingKeepsTheStoredDecimals(t *testing.T) {
	eng := New()
	source := &engine.ProgressResult{State: engine.StateRunning, Tables: []engine.TableProgress{{Table: "widgets"}}}
	eng.progress = map[string]*trackedApply{"task-a": {result: source}}

	reading := &engine.ProgressResult{State: engine.StateRunning, Tables: []engine.TableProgress{{Table: "widgets"}}, Metadata: map[string]string{}}
	setRunningPercent(reading, 0.1)
	eng.retainRunningPercent("task-a", source, reading)
	require.Equal(t, "0.10", source.Metadata["percent"])

	noReading := &engine.ProgressResult{State: engine.StateRunning, Tables: []engine.TableProgress{{Table: "widgets"}}, Metadata: map[string]string{}}
	eng.retainRunningPercent("task-a", source, noReading)
	assert.Equal(t, "0.10", noReading.Metadata["percent"])
	assert.Equal(t, 0, noReading.Progress)
	assert.Equal(t, "0.10", source.Metadata["percent"], "the record keeps the reading")
}

func TestProgressStraddlingATerminalPublishDoesNotFloorToTheRetiredRecord(t *testing.T) {
	eng := New()
	validation := indexProgressRow{phase: "index validation: scanning table", blocksDone: 40, blocksTotal: 40}
	session := &publishedIndexProgressSession{row: &validation}
	claimRunningIndexBuild(t, eng, session)
	require.Equal(t, 95, pollRunningIndexBuild(t, eng).Progress)

	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE INDEX widgets_name_idx ON public.widgets (name)", steps: 2}
	heapScan := heapScanRow
	session.row = &heapScan
	session.onRead = func() {
		session.onRead = nil
		eng.publishProgress("task-a", progressResult(engine.StateCompleted, "completed", time.Now(), change, ""), slog.Default())
	}
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, engine.StateRunning, got.State)
	assert.Equal(t, 21, got.Progress)
	assert.Equal(t, 21, got.Tables[0].Progress)

	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, engine.StateCompleted, got.State)
	assert.Equal(t, 100, got.Progress)
	assert.Equal(t, 100, got.Tables[0].Progress)
}

func TestProgressStraddlingAReclaimDoesNotFloorToTheRetiredRecord(t *testing.T) {
	eng := New()
	validation := indexProgressRow{phase: "index validation: scanning table", blocksDone: 40, blocksTotal: 40}
	session := &publishedIndexProgressSession{row: &validation}
	tracker := claimRunningIndexBuild(t, eng, session)
	require.Equal(t, 95, pollRunningIndexBuild(t, eng).Progress)

	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE INDEX widgets_name_idx ON public.widgets (name)", steps: 2}
	heapScan := heapScanRow
	session.row = &heapScan
	session.onRead = func() {
		session.onRead = nil
		// The first drive exits before the same identity is claimed again.
		eng.mu.Lock()
		close(eng.progress["task-a"].done)
		eng.mu.Unlock()
		claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "running", time.Now(), change, ""), tracker, slog.Default(), buildShape{}, nil, "")
	}
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, engine.StateRunning, got.State)
	assert.Equal(t, 21, got.Progress)
	assert.Equal(t, 21, got.Tables[0].Progress)

	session.row = nil
	got = pollRunningIndexBuild(t, eng)
	assert.Equal(t, engine.StateRunning, got.State)
	assert.Equal(t, 0, got.Progress)
	assert.Equal(t, 0, got.Tables[0].Progress)
}

// TestProgressKeepsPercentWhenTheBuildRowReadFails proves a tolerated
// progress-view failure does not reset the percent: the poll answers with
// the last-known percent alongside the last-known step and statement.
func TestProgressKeepsPercentWhenTheBuildRowReadFails(t *testing.T) {
	eng := New()
	row := heapScanRow
	session := &publishedIndexProgressSession{row: &row}
	tracker := claimRunningIndexBuild(t, eng, session)
	require.Equal(t, 21, pollRunningIndexBuild(t, eng).Tables[0].Progress)

	tracker.SetConcurrentBuild(&indexProgressSession{err: errors.New("connection reset by peer")}, 42)
	got := pollRunningIndexBuild(t, eng)
	assert.Equal(t, engine.StateRunning, got.State)
	assert.Equal(t, 21, got.Tables[0].Progress)
	assert.Equal(t, "2", got.Metadata["step"])
}

// TestExecutorProgressMetadataKeepsTerminalPercent proves a terminal result's
// percent is decided by its state: a tracker still answering with a partial
// build position folds its counters into the metadata but never pulls a
// completed apply below 100.
func TestExecutorProgressMetadataKeepsTerminalPercent(t *testing.T) {
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE INDEX widgets_name_idx ON public.widgets (name)", steps: 2}
	tracker := newTestTracker(t)
	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)")
	row := heapScanRow
	tracker.SetConcurrentBuild(&publishedIndexProgressSession{row: &row}, 42)
	terminal := progressResult(engine.StateCompleted, "completed", time.Now(), change, "")

	require.NoError(t, executorProgressMetadata(t.Context(), tracker, terminal))

	assert.Equal(t, 100, terminal.Tables[0].Progress)
	assert.Equal(t, 100, terminal.Progress)
	assert.NotContains(t, terminal.Metadata, "percent", "a finished build has no running percent")
	assert.Equal(t, "25", terminal.Metadata["blocks_done"])
	assert.Equal(t, "40", terminal.Metadata["blocks_total"])
}

// TestExecutorProgressMetadataBoundsTheServerPhase proves the server phase
// gets the same single-line treatment as every other operator-facing value
// in the metadata, and that an unrecognised phase leaves the percent alone.
func TestExecutorProgressMetadataBoundsTheServerPhase(t *testing.T) {
	tracker := newTestTracker(t)
	tracker.Start(1, progress.OperationAdmitting)
	tracker.StartStep(1, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)")
	row := indexProgressRow{phase: "future phase |\nwith layout", blocksDone: 5, blocksTotal: 10}
	tracker.SetConcurrentBuild(&publishedIndexProgressSession{row: &row}, 42)
	result := &engine.ProgressResult{State: engine.StateRunning, Tables: []engine.TableProgress{{Progress: 7}}}

	require.NoError(t, executorProgressMetadata(t.Context(), tracker, result))

	assert.Equal(t, "future phase / with layout", result.Metadata["server_phase"])
	assert.Equal(t, 7, result.Tables[0].Progress)
	assert.Equal(t, "1", result.Metadata["step"], "a nil metadata map is allocated rather than written through")
}

// TestExecutorProgressMetadataNamesTheLockHolder proves a step waiting
// outside the lock queue publishes the session it waits on, the table, and
// how long it has waited against its limit, and that the keys go away once
// the wait ends.
func TestExecutorProgressMetadataNamesTheLockHolder(t *testing.T) {
	tracker := newTestTracker(t)
	tracker.Start(1, progress.OperationAdmitting)
	tracker.StartStep(1, progress.OperationBrief, "ALTER TABLE public.widgets ADD COLUMN note text")
	tracker.SetLockHolderWait(&progress.LockHolderWait{PID: 4242, Table: "public.widgets", Waited: 3500 * time.Millisecond, Limit: 30 * time.Second})
	result := &engine.ProgressResult{State: engine.StateRunning, Tables: []engine.TableProgress{{}}}

	require.NoError(t, executorProgressMetadata(t.Context(), tracker, result))

	assert.Equal(t, "4242", result.Metadata["lock_holder_pid"])
	assert.Equal(t, "public.widgets", result.Metadata["lock_holder_table"])
	assert.Equal(t, "3500", result.Metadata["lock_holder_waited_ms"])
	assert.Equal(t, "30000", result.Metadata["lock_holder_limit_ms"])

	tracker.SetLockHolderWait(nil)
	require.NoError(t, executorProgressMetadata(t.Context(), tracker, result))

	for _, key := range []string{"lock_holder_pid", "lock_holder_table", "lock_holder_waited_ms", "lock_holder_limit_ms"} {
		assert.NotContains(t, result.Metadata, key, "the wait has ended")
	}
}

// activeBuildTracker returns a tracker mid-way through a concurrent index
// build whose server-side progress read fails with readErr.
func activeBuildTracker(t *testing.T, readErr error) (*progress.Tracker, *indexProgressSession) {
	t.Helper()
	tracker := newTestTracker(t)
	tracker.Start(2, progress.OperationAdmitting)
	tracker.StartStep(2, progress.OperationConcurrentIndex, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)")
	session := &indexProgressSession{err: readErr}
	tracker.SetConcurrentBuild(session, 42)
	return tracker, session
}

// TestExecutorProgressMetadataKeepsLastKnownPositionOnReadError proves the
// read's error contract: when the server's progress view cannot be queried,
// the metadata still receives the tracker's last-known step, total, and
// statement, and the wrapped error goes back to the caller to log.
func TestExecutorProgressMetadataKeepsLastKnownPositionOnReadError(t *testing.T) {
	readErr := errors.New("connection reset by peer")
	tracker, session := activeBuildTracker(t, readErr)
	metadata := map[string]string{"step": "1", "steps_total": "1"}

	err := executorProgressMetadata(t.Context(), tracker, &engine.ProgressResult{Metadata: metadata})

	require.Error(t, err)
	assert.ErrorIs(t, err, readErr)
	assert.Contains(t, err.Error(), "read pg-sprite executor progress")
	assert.True(t, session.queried)
	assert.Equal(t, "2", metadata["step"])
	assert.Equal(t, "2", metadata["steps_total"])
	assert.Equal(t, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)", metadata["statement"])
}

// TestExecutorProgressMetadataReadsOnItsOwnBoundedContext proves the
// progress-view read never inherits the caller's cancellation — a cancelled
// poller or drive context must not tear down the session the executor
// reserved for its failure verdict — while still carrying a deadline of the
// engine's own.
func TestExecutorProgressMetadataReadsOnItsOwnBoundedContext(t *testing.T) {
	tracker, session := activeBuildTracker(t, errors.New("progress view unavailable"))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := executorProgressMetadata(ctx, tracker, &engine.ProgressResult{Metadata: map[string]string{}})

	require.Error(t, err)
	require.True(t, session.queried)
	assert.NoError(t, session.cancelledAtRead, "the read must not observe the caller's cancellation")
	assert.True(t, session.hadDeadline, "the read must carry the engine's own deadline")
}

// TestProgressAnswersLastKnownPositionWhenTrackerReadFails proves a poll
// whose progress-view read fails still answers: the running state and the
// tracker's last-known position come back with a nil error, and the failure
// is logged for triage instead of telling the driver its apply is
// unobservable.
func TestProgressAnswersLastKnownPositionWhenTrackerReadFails(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE public.widgets (id bigint PRIMARY KEY)", steps: 2}
	tracker, _ := activeBuildTracker(t, errors.New("connection reset by peer"))
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), change, ""), tracker, logger, buildShape{}, nil, "")

	got, err := eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: "task-a"}})

	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, got.State)
	assert.Equal(t, "2", got.Metadata["step"])
	assert.Equal(t, "2", got.Metadata["steps_total"])
	assert.Equal(t, "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)", got.Metadata["statement"])
	assert.Contains(t, logs.String(), "reports the last-known executor position")
	assert.Contains(t, logs.String(), "task_id=task-a")
	assert.Contains(t, logs.String(), "connection reset by peer")
}

// TestRefusalForOutcomeTotalOverExecutorCodes pins the classifier to
// pg-sprite's full outcome vocabulary: every code the executor can return
// maps to an explicit disposition — refusal or operational — so a code added
// upstream fails this test instead of silently draining into the generic
// retryable tail. Every refusal also carries a cause: it is the clause the
// composed detail opens with, and a remedy alone would publish a detail that
// starts mid-sentence.
//
// The disposition is also pinned to the executor's own verdict: a code
// pg-sprite marks permanent refuses here, and a code it does not marks
// operational, unless the exception table names the code and states why
// SchemaBot's apply policy departs from the engine's floor. Departing in the
// other direction — retrying a code the engine calls permanent — is never
// sanctioned, because the drive would re-run a verdict that cannot change
// until its attempt ceiling ends it.
func TestRefusalForOutcomeTotalOverExecutorCodes(t *testing.T) {
	// refusedThoughNotPermanent lists the codes SchemaBot refuses although
	// pg-sprite leaves them retryable, with the reason for each. The
	// engine's Permanent doc names this direction of disagreement as an
	// adapter's own retry policy.
	refusedThoughNotPermanent := map[executor.Code]string{
		// The statement budget is sized as SchemaBot's native-safety lease:
		// a statement that needs longer is not native-safe under this
		// policy, so re-running it unchanged would only spend the lease
		// again.
		executor.CodeBudgetStatementExceeded: "the statement budget is the native-safety lease",
		// The CREATE TABLE committed before the names read failed, and
		// SchemaBot's retry re-runs the whole plan rather than the read
		// alone, so every retry collides with the table this apply created.
		executor.CodeCreateNamesUnverified: "a retry re-runs the committed CREATE TABLE",
		// Same shape as the names: the owner read failed after the CREATE
		// TABLE committed, and the retry cannot repeat only the read.
		executor.CodeCreateOwnerUnverified: "a retry re-runs the committed CREATE TABLE",
		// The engine could not learn whether the blocking statement's commit
		// landed and leaves the retry decision to its adapter. SchemaBot's
		// retry re-runs the identical statement, which replays a committed
		// DDL onto its own result, so the apply waits for an operator to
		// read the catalog instead.
		executor.CodeBlockingOutcomeUnknown: "a retry replays a statement that may have committed",
		// The bounded attempt's COMMIT did not answer; the same retry hazard
		// as the blocking case, so the apply waits for an operator.
		executor.CodeCommitOutcomeUnknown: "a retry replays a statement that may have committed",
		// Keep the outcome vocabulary total. pg-sprite requires catalog inspection
		// before retrying an unknown commit outcome.
		executor.CodeRowSecurityOutcomeUnknown: "inspect the catalog before deciding whether to retry",
		// The drop ran and the check of which index it removed failed.
		// SchemaBot's retry re-runs the drop against whatever holds the name
		// now, so the apply waits for an operator to read the catalog.
		executor.CodeDropOutcomeUnknown: "a retry replays a drop that already ran",
	}
	for _, code := range executor.Codes() {
		t.Run(string(code), func(t *testing.T) {
			r, known := refusalForOutcome(code, "users")
			require.True(t, known, "outcome code %q has no explicit apply disposition", code)
			if r != nil {
				assert.NotEmpty(t, r.reason, "refusal for %q has no reason", code)
				assert.NotEmpty(t, r.cause, "refusal for %q has no cause", code)
			}
			refused := r != nil
			if why, exempt := refusedThoughNotPermanent[code]; exempt {
				assert.False(t, code.Permanent(), "exception for %q is stale: the engine now marks it permanent", code)
				assert.True(t, refused, "code %q is listed as a policy refusal (%s) but is operational", code, why)
				return
			}
			assert.Equal(t, code.Permanent(), refused,
				"disposition for %q disagrees with the engine's permanence verdict", code)
		})
	}
}

// TestOrdinaryApplyRunsUnderTheFixedCeiling proves a native statement's
// drive hands the executor a context bounded by the fixed apply ceiling —
// not by the concurrent index envelope — with room under it for the whole
// retry path. The bound is measured from the executor's side, so it is the
// ceiling the engine actually grants that must hold the retry path, not the
// constant it is seeded from: a constructor that seeded a shorter ceiling
// would still sit under the constant and still clear the statement budget,
// but would cancel a lock-contended statement mid-retry and turn its typed
// budget verdict into an external cancellation.
func TestOrdinaryApplyRunsUnderTheFixedCeiling(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
	eng := NewWithOptions(0, 3*time.Hour)
	applyAlterUsers(t, eng, scripted, "task-a", slog.New(slog.DiscardHandler))

	env := scripted.envelope(t)
	granted := env.deadline.Sub(env.observed)
	assert.False(t, env.change.concurrentIndex)
	assert.Zero(t, env.change.concurrentIndexMaxDuration, "the build bound is stamped only on a concurrent index apply")
	assert.LessOrEqual(t, granted, optimisticApplyCeiling)
	assert.Greater(t, granted, retryPathWorstCase(t), "the retry path must fit under the ceiling the engine actually grants")
}

// retryPathWorstCase is the longest legitimate run of the native retry path:
// every attempt the default retry policy allows, each at its full statement
// limit, plus the longest backoff between attempts. The policy comes from
// pg-sprite, so a dependency bump that widens it moves this value.
func retryPathWorstCase(t *testing.T) time.Duration {
	t.Helper()
	policy := executor.DefaultRetryPolicy()
	require.Positive(t, policy.MaxAttempts)
	attempts := time.Duration(policy.MaxAttempts)
	return attempts*optimisticStatementLimit + (attempts-1)*policy.MaxBackoff
}

// TestConcurrentIndexApplyCeilingLeavesSetupHeadroom proves the drive runs a
// concurrent index build under a ceiling that sits above the configured
// build bound — so the build's own deadline, not the ceiling, is what ends
// an over-long build — and stamps that bound on the change the executor
// receives. The granted time is measured from the executor's side: a ceiling
// equal to the bound would fail here, and so would one padded past the
// headroom the engine documents.
func TestConcurrentIndexApplyCeilingLeavesSetupHeadroom(t *testing.T) {
	const bound = 3 * time.Hour
	scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
	eng := NewWithOptions(0, bound)
	applyChange(t, eng, scripted, "task-a",
		"CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", slog.New(slog.DiscardHandler))

	env := scripted.envelope(t)
	granted := env.deadline.Sub(env.observed)
	assert.True(t, env.change.concurrentIndex)
	assert.Equal(t, bound, env.change.concurrentIndexMaxDuration)
	assert.Greater(t, granted, bound, "the ceiling must outlast the build bound it wraps")
	assert.LessOrEqual(t, granted, bound+concurrentIndexHeadroom)
}

// TestValidationApplyRunsUnderTheValidationBound proves the drive runs a
// VALIDATE CONSTRAINT under a ceiling above the configured validation bound
// and the lock retries ahead of it, so the scan's own statement_timeout ends an over-long validation and the
// outcome names the option, and stamps that bound on the change the executor
// receives instead of the per-statement limit.
func TestValidationApplyRunsUnderTheValidationBound(t *testing.T) {
	const bound = 5 * time.Hour
	scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
	eng := NewWithOptions(0, 3*time.Hour).WithValidateMaxDuration(bound)
	eng.execute = scripted.execute
	t.Cleanup(eng.Drain)
	t.Cleanup(scripted.release)
	record, err := json.Marshal(reviewedUserKey())
	require.NoError(t, err)
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "orders", DDL: reviewedValidationSQL,
			Metadata: map[string]string{reviewedValidationMetadataKey: string(record)},
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://schemabot:secret@db.invalid/app?sslmode=disable"},
		ResumeState: &engine.ResumeState{MigrationContext: "task-validate"},
		Logger:      slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted)

	env := scripted.envelope(t)
	granted := env.deadline.Sub(env.observed)
	require.NotNil(t, env.change.validates)
	assert.Equal(t, bound, env.change.validateMaxDuration)
	assert.Zero(t, env.change.concurrentIndexMaxDuration, "the build bound is stamped only on a concurrent index apply")
	assert.Greater(t, granted, bound+concurrentIndexHeadroom, "the ceiling outlasts the bound, the setup headroom, and the lock retries before the scan")
	assert.LessOrEqual(t, granted, validationCeiling(bound))
}

// TestValidateMaxDurationIsNormalizedLikeTheBuildBound pins the validation
// bound to the range statement_timeout can hold with a whole-millisecond lock
// wait inside it: a bound that is not positive adopts the default, and one
// outside the range is clamped into it.
func TestValidateMaxDurationIsNormalizedLikeTheBuildBound(t *testing.T) {
	assert.Equal(t, DefaultValidateMaxDuration, New().ValidateMaxDuration())
	assert.Equal(t, 24*time.Hour, DefaultValidateMaxDuration)
	assert.Equal(t, DefaultValidateMaxDuration, New().WithValidateMaxDuration(0).ValidateMaxDuration())
	assert.Equal(t, DefaultValidateMaxDuration, New().WithValidateMaxDuration(-time.Second).ValidateMaxDuration())
	assert.Equal(t, MinValidateMaxDuration, New().WithValidateMaxDuration(time.Millisecond).ValidateMaxDuration())
	assert.Equal(t, MaxConcurrentIndexMaxDuration, New().WithValidateMaxDuration(MaxConcurrentIndexMaxDuration+1).ValidateMaxDuration())
	assert.Equal(t, 36*time.Hour, New().WithValidateMaxDuration(36*time.Hour).ValidateMaxDuration())
}

// TestConcurrentIndexHeadroomCoversSessionSetup pins the headroom to what it
// exists to absorb: the session setup executeOptimistic runs before the
// build starts, with every step at the server-side limit the apply pool
// gives it — one dial at the connect timeout, then the privilege check, the
// table preflight and the partition facts lookup each at the pool's
// statement_timeout. Under that headroom the build gets the full configured
// bound even when setup is as slow as the server allows it to be.
//
// The privilege check counts as one read: its second query runs only when
// the first finds no target table, and that ends the apply as a refusal
// before any build a bound could be shortened for; the SET ROLE probe it
// also carries belongs to the copy-and-swap tier, which a concurrent index
// build never reaches.
//
// The executor's own catalog reads ahead of the build — resolving the
// target, inspecting the requested name, listing quarantined debris — are
// not in the census: they run in the build session, whose statement_timeout
// is already the bound, so the bound rather than the pool's limit is what
// ends one that stalls, and the drive names the option for it.
func TestConcurrentIndexHeadroomCoversSessionSetup(t *testing.T) {
	setup := dbconn.DefaultConnectTimeout + // pool dial
		dbconn.DefaultStatementTimeout + // preflight.CheckPrivileges
		dbconn.DefaultStatementTimeout + // preflight.CheckTable
		dbconn.DefaultStatementTimeout // preflight.LookupTargetFacts
	assert.GreaterOrEqual(t, concurrentIndexHeadroom, setup)
}

// TestConcurrentIndexMaximumIsTheServerStatementTimeoutCeiling pins the
// accepted build bound to the range statement_timeout itself can hold: the
// largest value PostgreSQL accepts at the top, and one millisecond, its
// resolution, at the bottom, below which the server's timer rounds to zero
// and switches off. The constructor's normalization around that range: a
// bound above it is clamped, a positive bound below it is raised, and a
// bound that is not positive adopts the default instead of a deadline that
// would end every build on arrival.
func TestConcurrentIndexMaximumIsTheServerStatementTimeoutCeiling(t *testing.T) {
	assert.Equal(t, time.Duration(math.MaxInt32)*time.Millisecond, MaxConcurrentIndexMaxDuration)
	assert.Less(t, MaxConcurrentIndexMaxDuration+concurrentIndexHeadroom, time.Duration(math.MaxInt64),
		"the ceiling built on the maximum must not overflow")
	assert.Equal(t, time.Millisecond, MinConcurrentIndexMaxDuration)

	assert.Equal(t, MaxConcurrentIndexMaxDuration, NewWithOptions(0, MaxConcurrentIndexMaxDuration+1).ConcurrentIndexMaxDuration())
	assert.Equal(t, MinConcurrentIndexMaxDuration, NewWithOptions(0, 500*time.Microsecond).ConcurrentIndexMaxDuration())
	assert.Equal(t, MinConcurrentIndexMaxDuration, NewWithOptions(0, MinConcurrentIndexMaxDuration).ConcurrentIndexMaxDuration())
	assert.Equal(t, DefaultConcurrentIndexMaxDuration, NewWithOptions(0, 0).ConcurrentIndexMaxDuration())
	assert.Equal(t, DefaultConcurrentIndexMaxDuration, NewWithOptions(0, -time.Second).ConcurrentIndexMaxDuration())
	assert.Equal(t, 36*time.Hour, NewWithOptions(0, 36*time.Hour).ConcurrentIndexMaxDuration())
}

// TestConcurrentIndexBoundsMatchTheExecutorsBudgetRange proves the engine's
// floor and ceiling are the executor's own, not a copy of them: the executor
// refuses a served budget one step outside either bound as unbounded and
// accepts a budget exactly on it. The executor validates the budget before
// it touches the pool or the statement, so the probe needs neither a target
// nor a real build; the accepted cases use a plain CREATE INDEX so the call
// stops at admission, one step past validation, instead of reaching the
// pool. Asserting the refusal's wording pins the value the executor holds,
// so a dependency bump that moves either bound fails here rather than in a
// refused apply on a configuration this engine had accepted.
func TestConcurrentIndexBoundsMatchTheExecutorsBudgetRange(t *testing.T) {
	const concurrent = "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)"
	const plain = "CREATE INDEX users_email_idx ON public.users (email)"
	probe := func(sql string, overall time.Duration) error {
		_, err := executor.BuildIndexConcurrentlyWithProgress(t.Context(), nil, sql, executor.ConcurrentBudget{Overall: overall}, newTestTracker(t))
		return err
	}

	err := probe(concurrent, MinConcurrentIndexMaxDuration-time.Nanosecond)
	require.ErrorIs(t, err, executor.ErrUnboundedBudget)
	assert.ErrorContains(t, err, "at least 1ms")

	err = probe(concurrent, MaxConcurrentIndexMaxDuration+time.Millisecond)
	require.ErrorIs(t, err, executor.ErrUnboundedBudget)
	assert.ErrorContains(t, err, "at most "+MaxConcurrentIndexMaxDuration.String())

	for _, bound := range []time.Duration{MinConcurrentIndexMaxDuration, MaxConcurrentIndexMaxDuration} {
		err = probe(plain, bound)
		require.ErrorIs(t, err, executor.ErrNotConcurrentIndexBuild, "the probe must stop at admission, past validation")
		assert.NotErrorIs(t, err, executor.ErrUnboundedBudget, "a bound the engine accepts must be one the executor serves")
	}
}

// TestBuildIndexConcurrentlyRefusesAnUnsetBound proves a concurrent build
// never starts under a bound the drive did not stamp: the bound is the
// build's server-side statement timeout and the recovery's only deadline, so
// a missing one is refused before any session is acquired rather than handed
// to the executor as an unbounded budget or run to an instant cancellation.
// The drive always stamps a normalized bound, so this exercises the guard a
// directly constructed nativeApply meets, not a state the drive produces.
func TestBuildIndexConcurrentlyRefusesAnUnsetBound(t *testing.T) {
	change := nativeApply{namespace: "public", table: "users",
		sql: "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", concurrentIndex: true}

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.ErrorContains(t, err, `build PostgreSQL index concurrently on table "users": build bound is unset`)
}

// concurrentIndexCall records the envelope one executor entry point was
// handed: the budget, the deadline of the context it ran under, and whether
// that context was already done when the call began.
type concurrentIndexCall struct {
	budget      executor.ConcurrentBudget
	sql         string
	deadline    time.Time
	hasDeadline bool
	ctxErr      error
}

type concurrentIndexCalls struct {
	build, rebuild, drop []concurrentIndexCall
}

// dropScript answers a scripted cleanup with the executor's report of what
// it did and the error it ended on.
type dropScript func() (executor.IndexRecoveryReport, error)

// droppedOneIndex is a cleanup that removed the quarantined entry.
func droppedOneIndex() (executor.IndexRecoveryReport, error) {
	return executor.IndexRecoveryReport{Dropped: []executor.DroppedIndex{
		{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}}, nil
}

// droppedNothing is a cleanup that ran to completion and found no entry to
// remove.
func droppedNothing() (executor.IndexRecoveryReport, error) {
	return executor.IndexRecoveryReport{}, nil
}

// dropFailed is a cleanup that ended on the given error.
func dropFailed(err error) dropScript {
	return func() (executor.IndexRecoveryReport, error) { return executor.IndexRecoveryReport{}, err }
}

// scriptConcurrentIndex swaps the concurrent index executor for one whose
// build and recovery are scripted, restoring the executor's own functions
// when the test ends. Each call's envelope is recorded before the script
// answers.
func scriptConcurrentIndex(t *testing.T, build func() error, rebuild func() error, drops ...dropScript) *concurrentIndexCalls {
	t.Helper()
	calls := &concurrentIndexCalls{}
	record := func(ctx context.Context, sql string, budget executor.ConcurrentBudget) concurrentIndexCall {
		deadline, ok := ctx.Deadline()
		return concurrentIndexCall{budget: budget, sql: sql, deadline: deadline, hasDeadline: ok, ctxErr: ctx.Err()}
	}
	drop := dropFailed(errors.New("no drop is expected"))
	if len(drops) > 0 {
		drop = drops[0]
	}
	previous := concurrentIndex
	concurrentIndex = concurrentIndexExecutor{
		build: func(ctx context.Context, _ *pgxpool.Pool, sql string, budget executor.ConcurrentBudget, _ *progress.Tracker) (executor.IndexBuildReport, error) {
			calls.build = append(calls.build, record(ctx, sql, budget))
			return executor.IndexBuildReport{}, build()
		},
		rebuild: func(ctx context.Context, _ *pgxpool.Pool, sql string, budget executor.ConcurrentBudget) (executor.IndexRecoveryReport, error) {
			calls.rebuild = append(calls.rebuild, record(ctx, sql, budget))
			return executor.IndexRecoveryReport{}, rebuild()
		},
		drop: func(ctx context.Context, _ *pgxpool.Pool, sql string, budget executor.ConcurrentBudget) (executor.IndexRecoveryReport, error) {
			calls.drop = append(calls.drop, record(ctx, sql, budget))
			return drop()
		},
	}
	t.Cleanup(func() { concurrentIndex = previous })
	return calls
}

// TestBuildIndexConcurrentlyCleansUpAnOperatorCancelledBuild proves the
// cleanup of an operator-cancelled build runs detached from the cancelled
// apply context — the drop sees a live context, not the cancelled one it was
// derived from — under its own bound and in caller-owned mode, and that the
// summary reports the removal only because the executor's report carries a
// dropped entry.
func TestBuildIndexConcurrentlyCleansUpAnOperatorCancelledBuild(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return leftover }, func() error {
		return errors.New("no rebuild is expected")
	}, droppedOneIndex)
	change := concurrentIndexChange(3 * time.Hour)
	change.cancelRequested = func() bool { return true }
	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	before := time.Now()
	err := buildIndexConcurrently(cancelledCtx, nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.True(t, isCancellation(err))
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" was removed`, cancelledIndexCleanupDetail(err))
	require.Len(t, calls.drop, 1)
	assert.Equal(t, concurrentIndexDDL, calls.drop[0].sql)
	assert.Equal(t, executor.ConcurrentBudget{CallerOwned: true}, calls.drop[0].budget)
	assert.NoError(t, calls.drop[0].ctxErr, "the cleanup must run on a context detached from the cancelled apply")
	require.True(t, calls.drop[0].hasDeadline)
	assert.WithinDuration(t, before.Add(cancelledIndexCleanupBound), calls.drop[0].deadline, time.Second)
}

// TestCancelledIndexCleanupBoundSettlesInsideCancelWait pins the cleanup
// bound strictly inside Cancel's settle wait, with room left for the
// executor's detached catalog verdict and the terminal publish that share
// the same window: a cleanup that spends its whole budget must still let the
// cancel settle rather than answer "signalled but has not settled".
func TestCancelledIndexCleanupBoundSettlesInsideCancelWait(t *testing.T) {
	assert.Less(t, cancelledIndexCleanupBound, cancelSettleTimeout/2)
}

// TestBuildIndexConcurrentlyReportsAnUndroppableLeftoverAsQuarantined proves
// a cleanup the executor completes without dropping anything — the entry was
// quarantined but the server refuses to drop it concurrently, so the sweep
// stepped over it — is never reported as a removal: the summary names the
// quarantine name an operator will find on the table.
func TestBuildIndexConcurrentlyReportsAnUndroppableLeftoverAsQuarantined(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	var logs bytes.Buffer
	scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil },
		func() (executor.IndexRecoveryReport, error) {
			return executor.IndexRecoveryReport{Skipped: []executor.QuarantinedIndex{
				{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}}, nil
		})
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.NewTextHandler(&logs, nil)))

	require.Error(t, err)
	assert.True(t, isCancellation(err))
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" remains quarantined as "public"."pgsprite_abandoned_42" because the server refuses to drop it concurrently. Remove it yourself, following the PostgreSQL invalid-index recovery guidance`,
		cancelledIndexCleanupDetail(err))
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "skipped=1")
}

// TestBuildIndexConcurrentlyReportsAnAlreadyGoneLeftover proves a cleanup
// that ran to completion with nothing to drop — the entry the build verdict
// named was gone by the time the cleanup looked — does not claim this drive
// removed it.
func TestBuildIndexConcurrentlyReportsAnAlreadyGoneLeftover(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil }, droppedNothing)
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.True(t, isCancellation(err))
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" was already gone when the cleanup ran`, cancelledIndexCleanupDetail(err))
}

func TestBuildIndexConcurrentlyKeepsCancelledOutcomeWhenCleanupFails(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil }, dropFailed(
		&executor.InvalidIndexError{Schema: "public", Index: "pgsprite_abandoned_42", Table: "users", Cleanup: errors.New("drop failed")}))
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }
	var logs bytes.Buffer

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.NewTextHandler(&logs, nil)))

	require.Error(t, err)
	assert.True(t, isCancellation(err))
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."pgsprite_abandoned_42" remains until someone removes it. See the PostgreSQL invalid-index recovery guidance`, cancelledIndexCleanupDetail(err))
	assert.Contains(t, logs.String(), `index=pgsprite_abandoned_42`)
	require.Len(t, calls.drop, 1)
}

func TestBuildIndexConcurrentlyDescribesBothNamesWhenCleanupDoesNotExposeIdentity(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil }, dropFailed(
		&executor.BudgetError{Cause: executor.CauseLock, Budget: time.Second}))
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Equal(t, `Concurrent index build cancelled. The invalid index remains under "public"."users_email_idx" or an identity-derived pgsprite_abandoned_<oid> name. Query pg_index joined to pg_class for invalid indexes on the table, then follow the PostgreSQL invalid-index recovery guidance`, cancelledIndexCleanupDetail(err))
}

func TestCancelledIndexCleanupDetailSanitizesIdentifier(t *testing.T) {
	err := &cancelledIndexCleanupError{
		verdict: &executor.InvalidIndexError{Schema: "public", Index: "users|email\nidx", Table: "users"},
		cleaned: true,
		dropped: []executor.DroppedIndex{{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}},
	}

	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public".U&"users/email\000aidx" was removed`, cancelledIndexCleanupDetail(err))
}

func TestBuildIndexConcurrentlyCleansUpCancelledBuildWithUnobservableBuilder(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledByCaller, Cleanup: executor.ErrInvalidIndexBuilderUnobservable}
	calls := scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil }, droppedOneIndex)
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" was removed`, cancelledIndexCleanupDetail(err))
	require.Len(t, calls.drop, 1)
}

func TestBuildIndexConcurrentlyCleansUpAnOperatorCancelledRebuild(t *testing.T) {
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	rebuildLeftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledByCaller, Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return abandoned }, func() error { return rebuildLeftover }, droppedOneIndex)
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Equal(t, `Concurrent index build cancelled. Invalid index "public"."users_email_idx" was removed`, cancelledIndexCleanupDetail(err))
	require.Len(t, calls.rebuild, 1)
	require.Len(t, calls.drop, 1)
}

func TestBuildIndexConcurrentlyDoesNotCleanUpExternalCancellation(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil })
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return false }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Empty(t, calls.drop)
}

// TestCancelledBuildLeftOwnIndexRequiresEveryGuard pins each conjunct of the
// cleanup's eligibility predicate: the cleanup drops an index only when this
// engine requested the cancel, the build ended on a cancellation, the verdict
// is one that can describe the cancelled build's own entry, and the entry is
// on the table this change targets. Dropping any one of them widens what an
// operator's cancel is allowed to remove.
func TestCancelledBuildLeftOwnIndexRequiresEveryGuard(t *testing.T) {
	ownLeftover := func() *executor.InvalidIndexError {
		return &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
			Build: executor.ErrCancelledExternally, Cleanup: executor.ErrBuildLeftInvalidIndex}
	}
	requested := func() bool { return true }
	cases := []struct {
		name            string
		cancelRequested func() bool
		verdict         *executor.InvalidIndexError
		table           string
		want            bool
	}{
		{name: "operator cancel left its own index", cancelRequested: requested, verdict: ownLeftover(), table: "users", want: true},
		{name: "builder unobservable after operator cancel", cancelRequested: requested, table: "users", want: true,
			verdict: &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: executor.ErrCancelledByCaller, Cleanup: executor.ErrInvalidIndexBuilderUnobservable}},
		{name: "no cancel was requested", cancelRequested: func() bool { return false }, verdict: ownLeftover(), table: "users", want: false},
		{name: "cancel request is unknown", cancelRequested: nil, verdict: ownLeftover(), table: "users", want: false},
		{name: "build failed for a reason other than cancellation", cancelRequested: requested, table: "users", want: false,
			verdict: &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: errors.New("could not extend file: No space left on device"), Cleanup: executor.ErrBuildLeftInvalidIndex}},
		{name: "verdict is abandoned debris, not this build's entry", cancelRequested: requested, table: "users", want: false,
			verdict: &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: executor.ErrCancelledExternally, Cleanup: executor.ErrAbandonedInvalidIndex}},
		{name: "verdict is permanent", cancelRequested: requested, table: "users", want: false,
			verdict: &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: executor.ErrCancelledExternally, Cleanup: executor.ErrInvalidIndexNotDroppable}},
		{name: "verdict is about another table", cancelRequested: requested, verdict: ownLeftover(), table: "orders", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			change := concurrentIndexChange(time.Hour)
			change.table = tc.table
			change.cancelRequested = tc.cancelRequested

			assert.Equal(t, tc.want, cancelledBuildLeftOwnIndex(change, tc.verdict, tc.verdict))
		})
	}
}

// TestBuildIndexConcurrentlyLeavesAFailedBuildsIndexForRecovery proves a
// build that failed for its own reason while a cancel was pending is not
// cleaned up: the failure, not the cancel, is the outcome, and the invalid
// index it left is the retry's to recover. Dropping it here would report an
// index for automatic recovery that this drive had already deleted.
func TestBuildIndexConcurrentlyLeavesAFailedBuildsIndexForRecovery(t *testing.T) {
	leftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: errors.New("could not extend file: No space left on device"), Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return leftover }, func() error { return nil })
	change := concurrentIndexChange(time.Hour)
	change.cancelRequested = func() bool { return true }

	err := buildIndexConcurrently(t.Context(), nil, change, newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.False(t, isCancellation(err))
	assert.Empty(t, cancelledIndexCleanupDetail(err))
	assert.Empty(t, calls.drop)
	var invalidErr *executor.InvalidIndexError
	require.ErrorAs(t, err, &invalidErr)
	assert.Equal(t, executor.CodeInvalidIndexOwnLeftover, invalidErr.Code())
}

func concurrentIndexChange(bound time.Duration) nativeApply {
	return nativeApply{namespace: "public", table: "users",
		sql:             "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)",
		concurrentIndex: true, concurrentIndexMaxDuration: bound}
}

// TestBuildIndexConcurrentlyRunsTheBuildUnderTheServedBound proves the plain
// build is handed the configured bound as its served statement budget, so
// the server's own timer ends an over-long build and reports exhaustion as
// the executor's typed verdict, rather than running caller-owned with no
// server-side statement timeout.
func TestBuildIndexConcurrentlyRunsTheBuildUnderTheServedBound(t *testing.T) {
	const bound = 3 * time.Hour
	calls := scriptConcurrentIndex(t, func() error { return nil }, func() error {
		return errors.New("no recovery is expected for a build that succeeded")
	})

	err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

	require.NoError(t, err)
	require.Len(t, calls.build, 1)
	assert.Equal(t, executor.ConcurrentBudget{Overall: bound}, calls.build[0].budget)
	assert.Empty(t, calls.rebuild)
}

// TestBuildIndexConcurrentlyRecoversUnderItsOwnCallerOwnedDeadline proves the
// recovery over an abandoned invalid index runs as one caller-owned envelope
// bounded by a fresh deadline of the configured bound: caller-owned, because
// the executor's served mode would spend the bound once on the drops and
// again on the build; a deadline of its own, because the apply ceiling the
// caller holds is the bound plus the setup headroom, and the recovery must
// end within the bound the operator configured, not the ceiling above it.
func TestBuildIndexConcurrentlyRecoversUnderItsOwnCallerOwnedDeadline(t *testing.T) {
	const bound = 3 * time.Hour
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	require.True(t, abandonedBeforeBuild(abandoned), "the scripted verdict must be one the drive recovers")
	calls := scriptConcurrentIndex(t, func() error { return abandoned }, func() error { return nil })
	ctx, cancel := context.WithTimeout(t.Context(), bound+concurrentIndexHeadroom)
	defer cancel()
	ceiling, _ := ctx.Deadline()

	before := time.Now()
	err := buildIndexConcurrently(ctx, nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

	require.NoError(t, err)
	require.Len(t, calls.build, 1)
	require.Len(t, calls.rebuild, 1)
	recovery := calls.rebuild[0]
	assert.Equal(t, executor.ConcurrentBudget{CallerOwned: true}, recovery.budget)
	require.True(t, recovery.hasDeadline, "the recovery must run under a deadline")
	assert.WithinDuration(t, before.Add(bound), recovery.deadline, concurrentIndexHeadroom/2,
		"the recovery starts with the configured bound ahead of it, not the caller's ceiling")
	assert.True(t, recovery.deadline.Before(ceiling), "the recovery's deadline must fall inside the caller's ceiling")
}

// TestBuildIndexConcurrentlyNamesTheBoundThatEndedTheBuild proves the option
// is named on the drive's own error path, for each way the bound ends a
// build: the served build's typed statement budget verdict, and a raw
// cancellation of the executor's in-session catalog reads once the bound
// has elapsed. Both classify as the same refusal with the same remedy.
func TestBuildIndexConcurrentlyNamesTheBoundThatEndedTheBuild(t *testing.T) {
	const bound = 5 * time.Millisecond
	cases := []struct {
		name  string
		build func() error
	}{
		{
			name: "served build exhausts its statement budget",
			build: func() error {
				return &executor.BudgetError{Cause: executor.CauseStatement, Budget: bound}
			},
		},
		{
			name: "pre-build catalog read is cancelled once the bound has elapsed",
			build: func() error {
				// The drive names the bound on a raw cancellation only once
				// the bound has elapsed on its own clock, so real time must
				// pass here; overshooting is the safe direction.
				time.Sleep(2 * bound)
				return fmt.Errorf("resolve target: %w", &pgconn.PgError{Code: sqlstateQueryCanceled})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := scriptConcurrentIndex(t, tc.build, func() error {
				return errors.New("no recovery is expected for a build the bound ended")
			})

			err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

			require.Error(t, err)
			assert.Empty(t, calls.rebuild)
			r := classifyRefusal(err, "users")
			require.NotNil(t, r, "a bound-ended build that left nothing is a refusal")
			assert.Equal(t, "concurrent-index-bound-exceeded", r.reason)
			assert.Contains(t, r.detail, "postgres.concurrent_index_max_duration (5ms)")
			assert.Contains(t, r.detail, "Raise postgres.concurrent_index_max_duration and re-run")
		})
	}
}

// TestBuildIndexConcurrentlyRefusesARecoveryTheBoundEnded proves a recovery
// rebuild that runs past the configured bound is refused with the option
// named, rather than retried under the same bound. The recovery runs
// caller-owned, so its own deadline ends it and the executor reports a
// cancellation, not a statement budget verdict. The invalid index the
// rebuild left is dropped only when pg-sprite proved it the rebuild's own.
func TestBuildIndexConcurrentlyRefusesARecoveryTheBoundEnded(t *testing.T) {
	const bound = 5 * time.Millisecond
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	ownLeftover := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: context.DeadlineExceeded, Cleanup: executor.ErrBuildLeftInvalidIndex}
	require.Equal(t, executor.CodeInvalidIndexOwnLeftover, ownLeftover.Code(), "the scripted verdict must be a proven own leftover")
	cases := []struct {
		name         string
		rebuild      error
		drops        []dropScript
		wantDrops    int
		wantInDetail string
	}{
		{
			name:         "the rebuild leaves its own invalid index",
			rebuild:      ownLeftover,
			drops:        []dropScript{droppedOneIndex},
			wantDrops:    1,
			wantInDetail: "postgres.concurrent_index_max_duration (5ms)",
		},
		{
			name:         "the bound ends the recovery before it leaves an index",
			rebuild:      fmt.Errorf("drop abandoned index: %w", context.DeadlineExceeded),
			wantDrops:    0,
			wantInDetail: "Raise postgres.concurrent_index_max_duration and re-run",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := scriptConcurrentIndex(t, func() error { return abandoned }, func() error {
				// The recovery's own deadline must have ended it, so real
				// time must pass; overshooting is the safe direction.
				time.Sleep(4 * bound)
				return tc.rebuild
			}, tc.drops...)

			err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

			require.Error(t, err)
			require.Len(t, calls.rebuild, 1)
			assert.Len(t, calls.drop, tc.wantDrops, "only a proven own leftover is dropped")
			r := classifyRefusal(err, "users")
			require.NotNil(t, r, "a recovery the bound ended is a refusal, not a retry")
			assert.Equal(t, "concurrent-index-bound-exceeded", r.reason)
			assert.Contains(t, r.detail, "postgres.concurrent_index_max_duration")
			assert.Contains(t, r.detail, tc.wantInDetail)
		})
	}
}

// TestBuildIndexConcurrentlyLeavesAForeignVerdictTheBoundEndedToItsCode
// proves a recovery the bound ended over an invalid index pg-sprite did not
// prove the rebuild's own drops nothing, so a foreign index is never
// removed on the strength of a timer.
func TestBuildIndexConcurrentlyLeavesAForeignVerdictTheBoundEndedToItsCode(t *testing.T) {
	const bound = 5 * time.Millisecond
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	foreign := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: context.DeadlineExceeded}
	require.NotEqual(t, executor.CodeInvalidIndexOwnLeftover, foreign.Code())
	calls := scriptConcurrentIndex(t, func() error { return abandoned }, func() error {
		time.Sleep(4 * bound)
		return foreign
	})

	err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Empty(t, calls.drop, "an index not proven the rebuild's own is never dropped")
	var invalidErr *executor.InvalidIndexError
	require.ErrorAs(t, err, &invalidErr)
	assert.Same(t, foreign, invalidErr)
}

// TestBuildIndexConcurrentlyDoesNotBlameTheBoundForACancelledRecovery proves
// a recovery that ends because the apply itself was cancelled is not refused
// as a bound overrun: the bound was not what ended it.
func TestBuildIndexConcurrentlyDoesNotBlameTheBoundForACancelledRecovery(t *testing.T) {
	const bound = 3 * time.Hour
	abandoned := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scriptConcurrentIndex(t, func() error { return abandoned }, func() error {
		cancel()
		return fmt.Errorf("rebuild: %w", context.Canceled)
	})

	err := buildIndexConcurrently(ctx, nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	var boundErr *concurrentIndexBoundError
	assert.False(t, errors.As(err, &boundErr), "a cancelled recovery must not name the bound")
	if r := classifyRefusal(err, "users"); r != nil {
		assert.NotEqual(t, "concurrent-index-bound-exceeded", r.reason)
	}
}

// TestNameConcurrentIndexBoundWrapsOnlyTheBoundsOwnVerdict pins which build
// failures get the option named: the statement budget verdict is the bound's
// statement_timeout firing and is wrapped with the verdict still reachable,
// while a lock budget, a cancellation, and an invalid-index verdict that
// carries no build failure pass through untouched — none of them was the
// bound's doing.
func TestNameConcurrentIndexBoundWrapsOnlyTheBoundsOwnVerdict(t *testing.T) {
	bound := 36 * time.Hour
	statementBudget := &executor.BudgetError{Cause: executor.CauseStatement, Budget: bound}

	// The executor's typed verdict is authoritative on its own; the elapsed
	// time is not consulted for it.
	named := nameConcurrentIndexBound(fmt.Errorf("build: %w", statementBudget), bound, time.Second)
	var boundErr *concurrentIndexBoundError
	require.ErrorAs(t, named, &boundErr)
	assert.Equal(t, "the concurrent index build ran past postgres.concurrent_index_max_duration (36h0m0s) and was cancelled", boundErr.Error())
	var budgetErr *executor.BudgetError
	require.ErrorAs(t, named, &budgetErr)
	assert.Same(t, statementBudget, budgetErr)

	// A raw server cancellation of one of the executor's catalog reads ahead
	// of the build is the bound's once the bound has elapsed; the server's
	// error stays reachable for callers that read the code.
	cancelled := &pgconn.PgError{Code: sqlstateQueryCanceled, Message: "canceling statement due to statement timeout"}
	named = nameConcurrentIndexBound(fmt.Errorf("resolve target: %w", cancelled), bound, bound)
	require.ErrorAs(t, named, &boundErr)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, named, &pgErr)
	assert.Same(t, cancelled, pgErr)

	passThrough := []struct {
		name    string
		err     error
		elapsed time.Duration
	}{
		{name: "lock budget", err: &executor.BudgetError{Cause: executor.CauseLock, Budget: time.Second}, elapsed: 2 * bound},
		{name: "cancellation", err: executor.ErrCancelledByCaller, elapsed: 2 * bound},
		{name: "abandoned entry without a build failure", elapsed: 2 * bound,
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "users", Cleanup: executor.ErrAbandonedInvalidIndex}},
		{name: "raw cancellation before the bound could fire", err: fmt.Errorf("resolve target: %w", cancelled), elapsed: bound - time.Millisecond},
		{name: "raw cancellation the executor attributed to the caller", elapsed: 2 * bound,
			err: fmt.Errorf("%w (after 1h): %w", executor.ErrCancelledByCaller, cancelled)},
		{name: "raw cancellation the executor attributed to an outside party", elapsed: 2 * bound,
			err: fmt.Errorf("%w (after 1h of a 36h budget): %w", executor.ErrCancelledExternally, cancelled)},
		{name: "server error under another code after the bound", elapsed: 2 * bound,
			err: fmt.Errorf("resolve target: %w", &pgconn.PgError{Code: "55P03"})},
	}
	for _, tc := range passThrough {
		t.Run(tc.name, func(t *testing.T) {
			assert.Same(t, tc.err, nameConcurrentIndexBound(tc.err, bound, tc.elapsed))
		})
	}
}

// TestRetryPathFitsUnderApplyCeiling pins the constant the engine's ceiling
// is seeded from against the retry path: every attempt the default retry
// policy allows, each at its full statement limit, plus the longest backoff
// between them, must finish before the ceiling cancels the session —
// otherwise a lock-contended native statement would surface as an external
// cancellation instead of the typed budget verdict. A dependency bump that
// widens the policy fails here instead of in an apply;
// TestOrdinaryApplyRunsUnderTheFixedCeiling pins the same relationship on
// the ceiling the drive actually grants.
func TestRetryPathFitsUnderApplyCeiling(t *testing.T) {
	assert.Less(t, retryPathWorstCase(t), optimisticApplyCeiling)
}

// TestInvalidIndexDetailMatchesVerdictOwnership pins the advice ladder to
// the verdict code: a removal is promised only where the recovery proves the
// entry is a failed build's debris on the target table before it drops —
// this build's own leftover, an abandoned entry, or an entry whose builder
// the role cannot see, which the recovery settles under the table's lock —
// and there the retry performs it; a build in flight says wait and names the
// builder; an entry on another table, one the server will not drop
// concurrently, and an unproven verdict get investigation steps because the
// index may be healthy or intentional, and never mention a drop in any
// form. Every branch names the index and none renders the wrapped build or
// cleanup errors, which may carry raw server text.
func TestInvalidIndexDetailMatchesVerdictOwnership(t *testing.T) {
	rawServerText := errors.New("ERROR: deadline exceeded at host db-internal-1.example.com")
	tests := []struct {
		name          string
		err           *executor.InvalidIndexError
		wantDetail    []string
		wantNotDetail []string
	}{
		{
			name: "own leftover says the retry removes and rebuilds it",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx",
				Build: rawServerText, Cleanup: executor.ErrBuildLeftInvalidIndex},
			wantDetail:    []string{`"public"."big_ref_idx"`, "own invalid index", "retry removes it", "rebuilds the index"},
			wantNotDetail: []string{"db-internal-1", "concurrent_index_max_duration"},
		},
		{
			name: "own leftover the bound cancelled names the option to raise before the retry",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx",
				Build: &executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour}, Cleanup: executor.ErrBuildLeftInvalidIndex},
			wantDetail:    []string{`"public"."big_ref_idx"`, "own invalid index", "running past postgres.concurrent_index_max_duration (36h0m0s)", "retry removes it", "rebuilds the index under the same bound", "raise postgres.concurrent_index_max_duration first"},
			wantNotDetail: []string{"statement budget"},
		},
		{
			name: "own leftover from a lost lock budget does not blame the bound",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx",
				Build: &executor.BudgetError{Cause: executor.CauseLock, Budget: time.Second}, Cleanup: executor.ErrBuildLeftInvalidIndex},
			wantDetail:    []string{`"public"."big_ref_idx"`, "own invalid index", "retry removes it"},
			wantNotDetail: []string{"concurrent_index_max_duration"},
		},
		{
			name: "abandoned entry says the retry removes and rebuilds it",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "orders",
				Cleanup: executor.ErrAbandonedInvalidIndex},
			wantDetail:    []string{`"public"."big_ref_idx"`, "abandoned", "no backend building it", "retry removes it", "rebuilds the index"},
			wantNotDetail: []string{"db-internal-1"},
		},
		{
			name: "build in flight says wait and names the builder, never a drop",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "orders",
				BuilderPID: 4242, Cleanup: executor.ErrInvalidIndexBuildInFlight},
			wantDetail:    []string{`"public"."big_ref_idx"`, "backend 4242", "still building it", "Wait"},
			wantNotDetail: []string{"retry removes it", "drop", "db-internal-1"},
		},
		{
			name: "unobservable builder says the retry proves abandonment under the lock and rebuilds",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "orders",
				Cleanup: executor.ErrInvalidIndexBuilderUnobservable},
			wantDetail:    []string{`"public"."big_ref_idx"`, "cannot observe", "table's lock", "removes it", "rebuilds the index", "lock budget"},
			wantNotDetail: []string{"pg_read_all_stats", "drop", "db-internal-1"},
		},
		{
			name: "entry on another table names that table and a re-plan, never a drop",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "shipments",
				Cleanup: executor.ErrInvalidIndexOnOtherTable},
			wantDetail:    []string{`"public"."big_ref_idx"`, "different table", `"shipments"`, "re-plan"},
			wantNotDetail: []string{"retry removes it", "retry", "drop", "db-internal-1"},
		},
		{
			name: "entry on another table with no inspected table name still re-plans",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx",
				Cleanup: executor.ErrInvalidIndexOnOtherTable},
			wantDetail:    []string{`"public"."big_ref_idx"`, "different table.", "re-plan"},
			wantNotDetail: []string{"retry removes it", "drop", `("")`},
		},
		{
			name: "non-droppable entry is left to an operator, never a drop",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx", Table: "orders",
				Cleanup: executor.ErrInvalidIndexNotDroppable},
			wantDetail:    []string{`"public"."big_ref_idx"`, "constraint's index", "operator must resolve", "re-plan"},
			wantNotDetail: []string{"retry removes it", "retry", "drop", "db-internal-1"},
		},
		{
			name: "unproven verdict gets catalog inspection, never a drop",
			err: &executor.InvalidIndexError{Schema: "public", Index: "big_ref_idx",
				Build: rawServerText, Cleanup: rawServerText},
			wantDetail:    []string{`"public"."big_ref_idx"`, "pg_index.indisvalid"},
			wantNotDetail: []string{"retry removes it", "drop", "db-internal-1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			detail := invalidIndexDetail(tt.err)
			for _, want := range tt.wantDetail {
				assert.Contains(t, detail, want)
			}
			for _, notWant := range tt.wantNotDetail {
				assert.NotContains(t, detail, notWant)
			}
		})
	}
}

// TestAbandonedBeforeBuildAdmitsOnlyProvenRecoveryVerdicts pins the gate on
// the one action in this engine that removes an index from a live table:
// pg-sprite's recovery runs only over a verdict the build returned before
// running — an entry proven abandoned on the target table, or one there
// whose builder this role cannot observe and the recovery settles under the
// table's lock. This drive's own leftover stays with the failure that
// produced it whether or not a build error is attached; a visibly in-flight
// build, another table's entry, an index the server will not drop
// concurrently, and an unproven verdict are never this actor's to clear, and
// a verdict wrapping a build failure means the build ran.
func TestAbandonedBeforeBuildAdmitsOnlyProvenRecoveryVerdicts(t *testing.T) {
	buildFailure := &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Second}
	tests := []struct {
		name string
		err  *executor.InvalidIndexError
		want bool
	}{
		{
			name: "abandoned entry on the target table is recovered",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "orders", Cleanup: executor.ErrAbandonedInvalidIndex},
			want: true,
		},
		{
			name: "entry whose builder the role cannot observe is recovered under the lock",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "orders", Cleanup: executor.ErrInvalidIndexBuilderUnobservable},
			want: true,
		},
		{
			name: "own leftover with its build failure stays with that failure",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Build: buildFailure, Cleanup: executor.ErrBuildLeftInvalidIndex},
			want: false,
		},
		{
			name: "own leftover from a build that reported success stays with that outcome",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Cleanup: executor.ErrBuildLeftInvalidIndex},
			want: false,
		},
		{
			name: "abandoned verdict wrapping a build failure means the build ran",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "orders", Build: buildFailure, Cleanup: executor.ErrAbandonedInvalidIndex},
			want: false,
		},
		{
			name: "visibly in-flight build is waited out, never recovered",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "orders", BuilderPID: 4242, Cleanup: executor.ErrInvalidIndexBuildInFlight},
			want: false,
		},
		{
			name: "entry on another table is never this change's to clear",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "shipments", Cleanup: executor.ErrInvalidIndexOnOtherTable},
			want: false,
		},
		{
			name: "index the server will not drop concurrently is never recovered",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Table: "orders", Cleanup: executor.ErrInvalidIndexNotDroppable},
			want: false,
		},
		{
			name: "unproven verdict fails safe",
			err:  &executor.InvalidIndexError{Schema: "public", Index: "ref_idx", Cleanup: errors.New("catalog read failed")},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, abandonedBeforeBuild(tt.err))
		})
	}
}

// TestRecoveryFailureDetailNamesTheAbandonedIndex proves a recovery that
// fails for a reason pg-sprite types without an index in it — its proof lock
// lost to a build still holding the table, a pool with no room for its extra
// session — still publishes a detail naming the abandoned entry the retry
// acts on, in front of the failure's own classification and remedy; while a
// recovery that ends in a fresh invalid-index verdict is classified by that
// verdict alone, since it already names the index.
func TestRecoveryFailureDetailNamesTheAbandonedIndex(t *testing.T) {
	verdict := &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders",
		Cleanup: executor.ErrAbandonedInvalidIndex}
	wrap := func(recoveryErr error) error {
		return fmt.Errorf("rebuild PostgreSQL index concurrently on table %q: %w", "orders",
			&indexRecoveryError{verdict: verdict, err: recoveryErr})
	}

	t.Run("lost proof lock stays retryable and names the index before the lock remedy", func(t *testing.T) {
		err := wrap(&executor.BudgetError{Cause: executor.CauseLock, Budget: 5 * time.Second})
		require.Nil(t, classifyRefusal(err, "orders"), "a lock budget lost during recovery is operational")
		failure := classifyApplyFailure(err, failedStep{table: "orders"})
		assert.True(t, failure.retryable)
		assert.True(t, failure.lockBudget)
		detail := failure.detail
		assert.True(t, strings.HasPrefix(detail, `recovering abandoned invalid index "public"."orders_ref_idx" failed: `), detail)
		assert.Contains(t, detail, "lock budget")
		assert.Contains(t, detail, "Retry once lock contention subsides")
	})

	t.Run("pool too small stays a permanent refusal and names the index before the pool remedy", func(t *testing.T) {
		err := wrap(fmt.Errorf("admit recovery session: %w", executor.ErrPoolTooSmall))
		r := classifyRefusal(err, "orders")
		require.NotNil(t, r)
		assert.Equal(t, "pool-too-small", r.reason)
		detail := recoveryContextDetail(err, r.detail)
		assert.True(t, strings.HasPrefix(detail, `recovering abandoned invalid index "public"."orders_ref_idx" failed: `), detail)
		assert.Contains(t, detail, "Raise the pool size")
	})

	t.Run("a fresh invalid-index verdict from the recovery is the outcome", func(t *testing.T) {
		unproven := &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx",
			Cleanup: executor.ErrAbandonmentUnproven}
		err := wrap(unproven)
		var got *executor.InvalidIndexError
		require.ErrorAs(t, err, &got)
		assert.Same(t, unproven, got, "the recovery's own verdict must win over the pre-build one")
		assert.Equal(t, executor.CodeInvalidIndexUnproven, got.Code())
	})

	t.Run("a rebuild that fails on the table's rows keeps its own detail unprefixed", func(t *testing.T) {
		rows := &executor.InvalidIndexError{Schema: "public", Index: "orders_ref_idx", Table: "orders",
			Build: &pgconn.PgError{Code: "23505"}, Cleanup: executor.ErrBuildLeftInvalidIndex}
		err := wrap(&ownLeftoverCleanupError{err: rows, verdict: rows, cleaned: true,
			dropped: []executor.DroppedIndex{{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}})
		r := classifyRefusal(err, "orders")
		require.NotNil(t, r)
		detail := recoveryContextDetail(err, r.detail)
		assert.Equal(t, `index "public"."orders_ref_idx" was not built: rows duplicate its key (23505), and its invalid leftover was dropped. Correct the rows, then re-run`, detail)
	})

	// The lead counts against the detail's budget, so a finder that fits a
	// row fault's detail on its own is left out once the lead would push the
	// detail past what the surfaces show, and the fix still ends it.
	t.Run("a row fault during recovery keeps its fix within the budget", func(t *testing.T) {
		const lead = `recovering abandoned invalid index "public"."orders_ref_idx" failed: `
		build := func(pad int) (failedStep, error) {
			step := failedStep{schema: "public", table: "orders",
				sql: "ALTER TABLE public.orders ADD CONSTRAINT orders_ref_check CHECK (ref <> '" + strings.Repeat("x", pad) + "')"}
			return step, wrap(&pgconn.PgError{Code: sqlstateCheckViolation, ConstraintName: "orders_ref_check"})
		}
		pad := 0
		for {
			step, err := build(pad + 1)
			rows, ok := findViolatingRows(err, step)
			require.True(t, ok)
			if !strings.Contains(rowFaultDetail(rows, step, ""), "List them with") {
				break
			}
			pad++
		}
		require.Positive(t, pad, "the largest finder that fits without the lead")
		step, err := build(pad)
		rows, ok := findViolatingRows(err, step)
		require.True(t, ok)
		require.Contains(t, rowFaultDetail(rows, step, ""), "List them with")

		detail := classifyApplyFailure(err, step).detail
		assert.True(t, strings.HasPrefix(detail, lead), detail)
		assert.NotContains(t, detail, "List them with")
		assert.True(t, strings.HasSuffix(detail, ". Fix those rows, then apply again"), detail)
		assert.LessOrEqual(t, len([]rune(detail)), presentation.MaxErrorLen)
	})

	t.Run("a failure outside any recovery is left alone", func(t *testing.T) {
		detail := recoveryContextDetail(errors.New("connection reset"), "PostgreSQL schema change failed. See the server logs")
		assert.Equal(t, "PostgreSQL schema change failed. See the server logs", detail)
	})
}

// TestProgressIsKeyedToTheRequestingApply proves the engine answers Progress
// for the apply the caller identifies, not for whichever apply wrote last:
// one engine is shared for a target's lifetime, so a mismatched identity must
// read the idle sentinel instead of another schema change's state, and a
// request with no identity is an error rather than that sentinel.
func TestProgressIsKeyedToTheRequestingApply(t *testing.T) {
	eng := New()
	change := nativeApply{namespace: "public", table: "t_a", sql: "ALTER TABLE public.t_a ADD COLUMN a text"}
	claimTracked(t, eng, "task-a", progressResult(engine.StateCompleted, "completed", time.Now(), change, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	tracked, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-a"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StateCompleted, tracked.State)
	require.Len(t, tracked.Tables, 1)
	assert.Equal(t, "t_a", tracked.Tables[0].Table)

	other, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-b"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StatePending, other.State)
	assert.Equal(t, "No active schema change", other.Message)
	assert.False(t, other.State.IsTerminal(), "another apply's identity must never read a terminal state")

	// A request that names no apply has not asked about one, so it never reads
	// the idle sentinel a caller may take as "nothing runs".
	anonymous, err := eng.Progress(t.Context(), &engine.ProgressRequest{})
	require.ErrorContains(t, err, "PostgreSQL progress request names no apply")
	assert.Nil(t, anonymous)
}

// TestConcurrentAppliesEachAnswerForTheirOwnWork proves accepting a second
// apply on the same target leaves the first one's progress intact. One engine
// serves a target for its whole lifetime, and a running apply's driver reading
// pending would take it as evidence its work was lost and settle the apply
// against the target schema while the statement is still executing.
func TestConcurrentAppliesEachAnswerForTheirOwnWork(t *testing.T) {
	eng := New()
	changeA := nativeApply{namespace: "public", table: "t_a", sql: "ALTER TABLE public.t_a ADD COLUMN a text"}
	changeB := nativeApply{namespace: "public", table: "t_b", sql: "ALTER TABLE public.t_b ADD COLUMN b text"}
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "preflight", time.Now(), changeA, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")
	claimTracked(t, eng, "task-b", progressResult(engine.StateRunning, "preflight", time.Now(), changeB, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	first, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-a"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, first.State)
	require.Len(t, first.Tables, 1)
	assert.Equal(t, "t_a", first.Tables[0].Table)

	second, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-b"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, second.State)
	require.Len(t, second.Tables, 1)
	assert.Equal(t, "t_b", second.Tables[0].Table)
}

// TestClaimProgressRetiresSettledApplies proves accepting an apply retires the
// entries that already reached a terminal state, so a long-lived engine does
// not accumulate one entry per apply it has ever served, while entries for
// applies that are still running survive untouched.
func TestClaimProgressRetiresSettledApplies(t *testing.T) {
	eng := New()
	settled := nativeApply{namespace: "public", table: "t_settled", sql: "ALTER TABLE public.t_settled ADD COLUMN a text"}
	running := nativeApply{namespace: "public", table: "t_running", sql: "ALTER TABLE public.t_running ADD COLUMN b text"}
	fresh := nativeApply{namespace: "public", table: "t_fresh", sql: "ALTER TABLE public.t_fresh ADD COLUMN c text"}
	claimTracked(t, eng, "task-settled", progressResult(engine.StateCompleted, "completed", time.Now(), settled, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")
	claimTracked(t, eng, "task-running", progressResult(engine.StateRunning, "preflight", time.Now(), running, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	claimTracked(t, eng, "task-fresh", progressResult(engine.StateRunning, "preflight", time.Now(), fresh, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	retired, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-settled"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StatePending, retired.State)
	assert.Equal(t, "No active schema change", retired.Message)

	survivor, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-running"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, survivor.State)
	require.Len(t, survivor.Tables, 1)
	assert.Equal(t, "t_running", survivor.Tables[0].Table)
}

// TestUntrackedApplyProgressIsDiscarded proves a background writer whose apply
// the engine has stopped tracking cannot resurrect an entry or disturb the
// applies still being tracked. Drain is what stops tracking a running apply,
// and it means the drive that accepted the work has given it up.
func TestUntrackedApplyProgressIsDiscarded(t *testing.T) {
	eng := New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	changeB := nativeApply{namespace: "public", table: "t_b", sql: "ALTER TABLE public.t_b ADD COLUMN b text"}
	claimTracked(t, eng, "task-b", progressResult(engine.StateRunning, "preflight", time.Now(), changeB, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	changeA := nativeApply{namespace: "public", table: "t_a", sql: "ALTER TABLE public.t_a ADD COLUMN a text"}
	eng.publishProgress("task-a", progressResult(engine.StateCompleted, "completed", time.Now(), changeA, ""), logger)

	discarded, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-a"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StatePending, discarded.State)
	assert.Equal(t, "No active schema change", discarded.Message)

	tracked, err := eng.Progress(t.Context(), &engine.ProgressRequest{
		ResumeState: &engine.ResumeState{MigrationContext: "task-b"},
	})
	require.NoError(t, err)
	assert.Equal(t, engine.StateRunning, tracked.State)
	require.Len(t, tracked.Tables, 1)
	assert.Equal(t, "t_b", tracked.Tables[0].Table)
}

// TestDrainStopsTrackingEverySchemaChange proves a drain leaves the engine
// idle for every apply it was serving: resume paths drain precisely so the next
// poll reads the idle sentinel instead of a previous change's snapshot.
func TestDrainStopsTrackingEverySchemaChange(t *testing.T) {
	eng := New()
	changeA := nativeApply{namespace: "public", table: "t_a", sql: "ALTER TABLE public.t_a ADD COLUMN a text"}
	changeB := nativeApply{namespace: "public", table: "t_b", sql: "ALTER TABLE public.t_b ADD COLUMN b text"}
	close(claimTracked(t, eng, "task-a", progressResult(engine.StateCompleted, "completed", time.Now(), changeA, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, ""))
	close(claimTracked(t, eng, "task-b", progressResult(engine.StateRunning, "preflight", time.Now(), changeB, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, ""))

	eng.Drain()

	for _, key := range []string{"task-a", "task-b"} {
		progress, err := eng.Progress(t.Context(), &engine.ProgressRequest{
			ResumeState: &engine.ResumeState{MigrationContext: key},
		})
		require.NoError(t, err)
		assert.Equal(t, engine.StatePending, progress.State, "apply %q must read the idle sentinel after a drain", key)
		assert.Equal(t, "No active schema change", progress.Message)
	}
}

// TestValidateOptimisticApplyRefusesNonNativeShape proves acceptance-time
// validation refuses statement shapes the native-safe path cannot execute,
// without touching the target database.
func TestValidateOptimisticApplyRefusesNonNativeShape(t *testing.T) {
	req := &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{
			Namespace: "public",
			TableChanges: []engine.TableChange{{
				Table: "users", DDL: "TRUNCATE public.users",
			}},
		}},
		Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
	}

	_, err := validateOptimisticApply(req)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not execute this statement shape yet")
}

// TestValidateOptimisticApplyRefusesSchemaRouteDrift pins that an apply is
// refused before any work is queued when the planned DDL names one schema and
// the request addresses another: the request's schema is what preflight
// proves, and the statement's qualification is what executes, so the two must
// agree. An unqualified statement makes no such claim and is accepted.
func TestValidateOptimisticApplyRefusesSchemaRouteDrift(t *testing.T) {
	request := func(ddl string) *engine.ApplyRequest {
		return &engine.ApplyRequest{
			Database: "app",
			Changes: []engine.SchemaChange{{Namespace: "svc_qa", TableChanges: []engine.TableChange{{
				Table: "users",
				DDL:   ddl,
			}}}},
			Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
		}
	}

	_, err := validateOptimisticApply(request("ALTER TABLE svc.users ADD COLUMN email text"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), `planned statement 1 names schema "svc" but the apply targets schema "svc_qa"`)

	_, err = validateOptimisticApply(request("CREATE TABLE svc.users (id bigint PRIMARY KEY);\nCREATE UNIQUE INDEX users_id_key ON svc.users (id)"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), `planned statement 1 names schema "svc" but the apply targets schema "svc_qa"`, "a create set is checked statement by statement")

	change, err := validateOptimisticApply(request("ALTER TABLE svc_qa.users ADD COLUMN email text"))
	require.NoError(t, err)
	assert.Equal(t, "svc_qa", change.namespace)

	change, err = validateOptimisticApply(request("ALTER TABLE users ADD COLUMN email text"))
	require.NoError(t, err)
	assert.Equal(t, "svc_qa", change.namespace)
}

func TestValidateOptimisticApplyAcceptsCreateSet(t *testing.T) {
	req := &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "widgets",
			DDL:   "CREATE TABLE public.widgets (id bigint PRIMARY KEY, name text);\nCREATE UNIQUE INDEX widgets_name_key ON public.widgets (name)",
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
	}

	change, err := validateOptimisticApply(req)
	require.NoError(t, err)
	assert.Equal(t, req.Changes[0].TableChanges[0].DDL, change.sql)
	assert.False(t, change.concurrentIndex)
}

// TestValidateOptimisticApplyClassifiesIndexBuilds pins the predicate that
// routes a lone statement to an index build executor: a CREATE INDEX that
// names CONCURRENTLY goes to the concurrent build, and a plain CREATE INDEX,
// which reaches the apply alone only as the planner's partitioned index build,
// goes to the partitioned build and never runs as written. Both are duration
// bounded and cancellable; any other statement is neither.
// TestValidateOptimisticApplyAcceptsCreateSet pins that a create set, which
// is never one statement, does not qualify either.
func TestValidateOptimisticApplyClassifiesIndexBuilds(t *testing.T) {
	tests := []struct {
		name        string
		ddl         string
		concurrent  bool
		partitioned bool
	}{
		{
			name:       "concurrent index",
			ddl:        "CREATE INDEX CONCURRENTLY widgets_name_idx ON public.widgets (name)",
			concurrent: true,
		},
		{
			name:        "plain index is the partitioned build",
			ddl:         "CREATE INDEX widgets_name_idx ON public.widgets (name)",
			partitioned: true,
		},
		{
			name: "column addition is no index build",
			ddl:  "ALTER TABLE public.widgets ADD COLUMN name text",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &engine.ApplyRequest{
				Database: "app",
				Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
					Table: "widgets",
					DDL:   tc.ddl,
				}}}},
				Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
			}

			change, err := validateOptimisticApply(req)
			require.NoError(t, err)
			assert.Equal(t, tc.concurrent, change.concurrentIndex)
			assert.Equal(t, tc.partitioned, change.partitionedIndex)
			assert.Equal(t, tc.concurrent || tc.partitioned, change.durationBoundedIndexBuild())
		})
	}
}

func TestValidateOptimisticApplyRefusesMixedCreateScript(t *testing.T) {
	req := &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "widgets",
			DDL:   "CREATE TABLE public.widgets (id bigint PRIMARY KEY);\nALTER TABLE public.widgets ADD COLUMN name text",
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
	}

	_, err := validateOptimisticApply(req)
	require.Error(t, err)
	assert.Equal(t, `apply PostgreSQL table "widgets": planned DDL is not one statement or a valid greenfield create set`, err.Error())
}

// The apply pool inherits the CA bundle the acceptance path resolved; a
// bundle that disappears between acceptance and execution fails the pool
// build closed, before any statement is attempted.
func TestExecuteOptimisticRefusesUnreadableCABundle(t *testing.T) {
	conn := targetConn{
		dsn:        "postgres://schemabot:secret@localhost:5432/app?sslmode=verify-full",
		caCertPath: filepath.Join(t.TempDir(), "missing.pem"),
	}

	err := executeOptimistic(t.Context(), conn, nativeApply{namespace: "public", table: "widgets", sql: "CREATE TABLE widgets (id bigint PRIMARY KEY)"}, DefaultNativeSafeTableSizeLimitBytes, newTestTracker(t), slog.Default(), "")

	require.Error(t, err)
	assert.Contains(t, err.Error(), `take the table lock on "public"."widgets"`)
	assert.Contains(t, err.Error(), "read CA bundle")
}

// Malformed SQL must retain the operator-facing refusal, not expose parser internals.
func TestValidateOptimisticApplyRefusesMalformedSQL(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	req := &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "widgets", DDL: "ALTER TABLE public.widgets ADD COLUMN",
		}}}},
		Credentials: &engine.Credentials{DSN: "postgres://localhost/app"},
	}
	_, err := validateOptimisticApply(req)
	require.EqualError(t, err, `apply PostgreSQL table "widgets": planned DDL is not one statement or a valid greenfield create set`)
	assert.Contains(t, logs.String(), "syntax error")
	assert.Contains(t, logs.String(), "database=app")
	assert.Contains(t, logs.String(), "table=widgets")
}

func TestChangedRowSecurityReviewRequiresNewPlan(t *testing.T) {
	r := classifyRefusal(executor.ErrRowSecurityPlanChanged, "documents")
	require.NotNil(t, r)
	assert.Equal(t, "row-security-plan-changed", r.reason)
	assert.Equal(t, "re-plan and review the new SQL before applying", r.remedy)
}

// TestSetRunningPercentRoundsDown proves the apply and its table carry
// pg-sprite's percent as a whole number rounded down, and the metadata carries
// it rounded down to hundredths, so a step pg-sprite places just below the end
// never reads as finished.
func TestSetRunningPercentRoundsDown(t *testing.T) {
	cases := []struct {
		name        string
		percent     float64
		want        int
		wantPrecise string
	}{
		{name: "a fraction rounds down", percent: 21.9, want: 21, wantPrecise: "21.90"},
		{name: "hundredths are kept as reported", percent: 21.88, want: 21, wantPrecise: "21.88"},
		{name: "the highest running percent stays below 100", percent: 99.99, want: 99, wantPrecise: "99.99"},
		{name: "finer precision rounds down to hundredths", percent: 99.996, want: 99, wantPrecise: "99.99"},
		{name: "a whole percent is kept", percent: 50, want: 50, wantPrecise: "50.00"},
		{name: "zero is a reading", percent: 0, want: 0, wantPrecise: "0.00"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := &engine.ProgressResult{Progress: 7, Tables: []engine.TableProgress{{Progress: 7}}}
			setRunningPercent(result, tc.percent)
			assert.Equal(t, tc.want, result.Progress)
			assert.Equal(t, tc.want, result.Tables[0].Progress)
			assert.Equal(t, tc.wantPrecise, result.Metadata["percent"])
		})
	}
}

// TestOnlyAConcurrentIndexBuildSetsTheApplyPercent proves the apply and its
// table take pg-sprite's percent only from a concurrent index build. pg-sprite
// also measures other steps, such as a copy, by their own completion, and
// reporting one step's completion as the apply's would misstate how far the
// apply has come.
func TestOnlyAConcurrentIndexBuildSetsTheApplyPercent(t *testing.T) {
	cases := []struct {
		operation progress.Operation
		want      int
	}{
		{operation: progress.OperationConcurrentIndex, want: 42},
		{operation: progress.OperationCopy, want: 7},
		{operation: progress.OperationChecksum, want: 7},
		{operation: progress.OperationValidate, want: 7},
		{operation: progress.OperationOptimistic, want: 7},
	}
	for _, tc := range cases {
		t.Run(string(tc.operation), func(t *testing.T) {
			percent := 42.0
			tracker := &fakeBuildTracker{snapshot: progress.Snapshot{
				Step:       1,
				TotalSteps: 1,
				Detail:     progress.Detail{Operation: tc.operation, Percent: &percent},
			}}
			result := &engine.ProgressResult{State: engine.StateRunning, Progress: 7, Tables: []engine.TableProgress{{Progress: 7}}}

			require.NoError(t, executorProgressMetadata(t.Context(), tracker, result))

			assert.Equal(t, tc.want, result.Progress)
			assert.Equal(t, tc.want, result.Tables[0].Progress)
			assert.Equal(t, string(tc.operation), result.Metadata["executor_operation"])
			if tc.operation == progress.OperationConcurrentIndex {
				assert.Equal(t, "42.00", result.Metadata["percent"])
			} else {
				assert.NotContains(t, result.Metadata, "percent")
			}
		})
	}
}

// A check violation gets the broken-rows detail only when the failed step
// validates the check the server names. A check violation from a step that
// validates nothing, or one naming a different constraint than the step
// validates, is not about the rows the validation checks, so it falls through
// to the generic failure. The detail is built from the constraint name and
// the reviewed definition, never the server's message, which can quote row
// values.
func TestFindViolatingRowsNamesOnlyTheValidatedCheck(t *testing.T) {
	violation := &pgconn.PgError{
		Code:           sqlstateCheckViolation,
		ConstraintName: "accounts_balance_check",
		Message:        `check constraint "accounts_balance_check" of relation "accounts" is violated by some row`,
		Detail:         "Failing row contains (2, -5).",
	}
	validates := &schemadiff.ConstraintValidation{Constraint: "accounts_balance_check", Def: "CHECK ((balance >= 0)) NOT VALID"}
	step := failedStep{schema: "public", table: "accounts", sql: "ALTER TABLE accounts VALIDATE CONSTRAINT accounts_balance_check", validates: validates}

	rows, ok := findViolatingRows(fmt.Errorf("validate: %w", violation), step)
	require.True(t, ok)
	detail := rowFaultDetail(rows, step, "")
	assert.Equal(t, `existing rows in "public"."accounts" break check constraint "accounts_balance_check". `+
		"List them with `SELECT * FROM public.accounts WHERE NOT balance >= 0 LIMIT 20`. Fix those rows, then apply again", detail)
	assert.NotContains(t, detail, "Failing row")
	assert.NotContains(t, detail, "-5")

	_, ok = findViolatingRows(violation, failedStep{table: "accounts", sql: "ALTER TABLE accounts ALTER COLUMN balance TYPE numeric"})
	assert.False(t, ok, "a step that validates nothing gets no broken-rows detail")

	other := step
	other.validates = &schemadiff.ConstraintValidation{Constraint: "accounts_other_check", Def: "CHECK ((balance < 100)) NOT VALID"}
	other.sql = "ALTER TABLE accounts VALIDATE CONSTRAINT accounts_other_check"
	_, ok = findViolatingRows(violation, other)
	assert.False(t, ok, "a violation of another constraint is not the validated one")

	_, ok = findViolatingRows(errors.New("connection reset"), step)
	assert.False(t, ok, "an error that is not a server error is not a broken check")
}

// A unique key on a plain table covers only its own rows, so its finder reads
// the table ONLY; on a partitioned parent the key covers every partition, so
// the finder reads them all. Whether the table is partitioned comes from the
// table preflight the failed statement ran after.
func TestFailedStepReadsTheRowsThePreflightedTableKeys(t *testing.T) {
	change := nativeApply{namespace: "public", table: "ledger", sql: "ALTER TABLE ledger ADD CONSTRAINT ledger_ref_key UNIQUE (ref, day)"}
	duplicate := &pgconn.PgError{Code: sqlstateUniqueViolation, ConstraintName: "ledger_ref_key"}

	partitioned := fmt.Errorf("execute native-safe PostgreSQL statement on table %q: %w", "ledger",
		&preflightedStepError{partitioned: true, err: duplicate})
	rows, ok := findViolatingRows(partitioned, change.failedStep(partitioned))
	require.True(t, ok)
	assert.Equal(t, "SELECT ref, day, count(*) FROM public.ledger WHERE ref IS NOT NULL AND day IS NOT NULL GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20", rows.query)

	plain := &preflightedStepError{partitioned: false, err: duplicate}
	rows, ok = findViolatingRows(plain, change.failedStep(plain))
	require.True(t, ok)
	assert.Equal(t, "SELECT ref, day, count(*) FROM ONLY public.ledger WHERE ref IS NOT NULL AND day IS NOT NULL GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20", rows.query)
	assert.Equal(t, duplicate.Error(), plain.Error(), "the wrapper keeps the failure's own text")
}

// Each way existing rows can break the constraint or index a step adds names
// its own fix and, where the reviewed statement gives the key, a bounded query
// that lists the rows. The query comes from the statement, never from the
// server's DETAIL, which quotes row values.
func TestFindViolatingRowsNamesEachFaultAndItsRows(t *testing.T) {
	cases := []struct {
		name   string
		err    *pgconn.PgError
		step   failedStep
		detail string
	}{
		{
			name: "duplicates under a unique index",
			err:  &pgconn.PgError{Code: sqlstateUniqueViolation, ConstraintName: "users_email_key", Detail: "Key (email)=(ada@example.com) is duplicated."},
			step: failedStep{schema: "app", table: "users", sql: "CREATE UNIQUE INDEX CONCURRENTLY users_email_key ON app.users (lower(email)) WHERE deleted_at IS NULL"},
			detail: `existing rows in "app"."users" hold duplicate values that unique key "users_email_key" does not allow. ` +
				"List them with `SELECT lower(email), count(*) FROM ONLY app.users WHERE lower(email) IS NOT NULL AND deleted_at IS NULL GROUP BY 1 HAVING count(*) > 1 LIMIT 20`. " +
				"Remove or merge the duplicates, then apply again",
		},
		{
			name: "duplicates under a unique key that treats NULLs as equal",
			err:  &pgconn.PgError{Code: sqlstateUniqueViolation, ConstraintName: "users_team_handle_key"},
			step: failedStep{schema: "app", table: "users", sql: "ALTER TABLE app.users ADD CONSTRAINT users_team_handle_key UNIQUE NULLS NOT DISTINCT (team_id, handle)"},
			detail: `existing rows in "app"."users" hold duplicate values that unique key "users_team_handle_key" does not allow. ` +
				"List them with `SELECT team_id, handle, count(*) FROM ONLY app.users GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20`. " +
				"Remove or merge the duplicates, then apply again",
		},
		{
			name: "rows that reference a missing parent",
			err:  &pgconn.PgError{Code: sqlstateForeignKeyViolation, ConstraintName: "orders_user_id_fkey", Detail: `Key (user_id)=(99) is not present in table "users".`},
			step: failedStep{schema: "app", table: "orders", sql: "ALTER TABLE app.orders VALIDATE CONSTRAINT orders_user_id_fkey",
				validates: &schemadiff.ConstraintValidation{Constraint: "orders_user_id_fkey", Def: "FOREIGN KEY (user_id) REFERENCES app.users(id) NOT VALID"}},
			detail: `existing rows in "app"."orders" reference rows missing from app.users, so they break foreign key "orders_user_id_fkey". ` +
				"List them with `SELECT c.user_id FROM ONLY app.orders c WHERE c.user_id IS NOT NULL AND NOT EXISTS (SELECT FROM app.users p WHERE p.id = c.user_id) LIMIT 20`. " +
				"Add the missing rows or change the references, then apply again",
		},
		{
			name: "MATCH FULL rows with a missing parent or a partly NULL key",
			err:  &pgconn.PgError{Code: sqlstateForeignKeyViolation, ConstraintName: "lines_order_fkey", Detail: "MATCH FULL does not allow mixing of null and nonnull key values."},
			step: failedStep{schema: "app", table: "lines", sql: "ALTER TABLE app.lines ADD CONSTRAINT lines_order_fkey FOREIGN KEY (shop_id, order_id) REFERENCES app.orders (shop_id, id) MATCH FULL"},
			detail: `existing rows in "app"."lines" break MATCH FULL foreign key "lines_order_fkey". ` +
				"List them with `SELECT c.shop_id, c.order_id FROM ONLY app.lines c WHERE num_nulls(c.shop_id, c.order_id) BETWEEN 1 AND 1 OR (c.shop_id IS NOT NULL AND c.order_id IS NOT NULL AND NOT EXISTS (SELECT FROM app.orders p WHERE p.shop_id = c.shop_id AND p.id = c.order_id)) LIMIT 20`. " +
				"Add the missing rows to app.orders, or set every key column or none, then apply again",
		},
		{
			name: "MATCH FULL rows whose recorded definition names the parent unqualified outside public",
			err:  &pgconn.PgError{Code: sqlstateForeignKeyViolation, ConstraintName: "lines_order_fkey", Detail: "MATCH FULL does not allow mixing of null and nonnull key values."},
			step: failedStep{schema: "shop", table: "lines", sql: "ALTER TABLE shop.lines VALIDATE CONSTRAINT lines_order_fkey",
				validates: &schemadiff.ConstraintValidation{Constraint: "lines_order_fkey", Def: "FOREIGN KEY (shop_id, order_id) REFERENCES orders(shop_id, id) MATCH FULL NOT VALID", ParentSchema: "shop"}},
			detail: `existing rows in "shop"."lines" break MATCH FULL foreign key "lines_order_fkey". ` +
				"List them with `SELECT c.shop_id, c.order_id FROM ONLY shop.lines c WHERE num_nulls(c.shop_id, c.order_id) BETWEEN 1 AND 1 OR (c.shop_id IS NOT NULL AND c.order_id IS NOT NULL AND NOT EXISTS (SELECT FROM shop.orders p WHERE p.shop_id = c.shop_id AND p.id = c.order_id)) LIMIT 20`. " +
				"Add the missing rows to shop.orders, or set every key column or none, then apply again",
		},
		{
			name: "NULLs under the check a SET NOT NULL validates first",
			err:  &pgconn.PgError{Code: sqlstateCheckViolation, ConstraintName: "users_name_not_null"},
			step: failedStep{schema: "app", table: "users", sql: "ALTER TABLE app.users VALIDATE CONSTRAINT users_name_not_null",
				validates: &schemadiff.ConstraintValidation{Constraint: "users_name_not_null", Def: "CHECK ((name IS NOT NULL)) NOT VALID"}},
			detail: "existing rows in \"app\".\"users\" hold `NULL` in column \"name\", which `NOT NULL` does not allow. " +
				"List them with `SELECT * FROM app.users WHERE name IS NULL LIMIT 20`. Give each of them a value, then apply again",
		},
		{
			name: "NULLs under SET NOT NULL",
			err:  &pgconn.PgError{Code: sqlstateNotNullViolation, ColumnName: "name"},
			step: failedStep{schema: "app", table: "users", sql: "ALTER TABLE app.users ALTER COLUMN name SET NOT NULL"},
			detail: "existing rows in \"app\".\"users\" hold `NULL` in column \"name\", which `NOT NULL` does not allow. " +
				"List them with `SELECT * FROM app.users WHERE name IS NULL LIMIT 20`. Give each of them a value, then apply again",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, ok := findViolatingRows(fmt.Errorf("apply: %w", tc.err), tc.step)
			require.True(t, ok)
			detail := rowFaultDetail(rows, tc.step, "")
			assert.Equal(t, tc.detail, detail)
			assert.NotContains(t, detail, "ada@example.com")
			assert.NotContains(t, detail, "99")
		})
	}
}

// A finder query is shown only when it reaches the PR comment as the query
// it is, with the fix after it. One that would push the detail past the
// surfaces' clamp, or that their sanitizing would change, is left out rather
// than cut or rewritten, since such a query does not list the rows the
// server refused. The detail still names the fault and the fix.
func TestRowFaultDetailLeavesOutAFinderTheSurfacesWouldChange(t *testing.T) {
	const plain = `existing rows in "app"."users" break check constraint "users_name_check". Fix those rows, then apply again`
	for name, check := range map[string]string{
		"too long for the clamp":     "name <> '" + strings.Repeat("x", 400) + "'",
		"a backtick":                 "name <> 'a`b'",
		"a run of spaces in a value": "name <> 'a  b'",
		"concatenation":              "name || 'x' <> 'yx'",
	} {
		t.Run(name, func(t *testing.T) {
			step := failedStep{schema: "app", table: "users", sql: "ALTER TABLE app.users ADD CONSTRAINT users_name_check CHECK (" + check + ")"}
			rows, ok := findViolatingRows(&pgconn.PgError{Code: sqlstateCheckViolation, ConstraintName: "users_name_check"}, step)
			require.True(t, ok)
			assert.Equal(t, plain, rowFaultDetail(rows, step, ""))
		})
	}
}

// A VALIDATE CONSTRAINT whose plan record names another constraint names the
// fault without a finder, since the record's definition would list the rows
// of a different rule.
func TestFindViolatingRowsGivesNoFinderFromAnotherConstraintsRecord(t *testing.T) {
	step := failedStep{schema: "app", table: "orders", sql: "ALTER TABLE app.orders VALIDATE CONSTRAINT orders_user_id_fkey",
		validates: &schemadiff.ConstraintValidation{Constraint: "orders_shop_id_fkey", Def: "FOREIGN KEY (shop_id) REFERENCES app.shops(id) NOT VALID"}}
	rows, ok := findViolatingRows(&pgconn.PgError{Code: sqlstateForeignKeyViolation, ConstraintName: "orders_user_id_fkey"}, step)
	require.True(t, ok)
	assert.Equal(t, `existing rows in "app"."orders" break foreign key "orders_user_id_fkey": they reference rows that do not exist. `+
		"Add the missing rows or change the references, then apply again", rowFaultDetail(rows, step, ""))
}

// A size refusal reads in units a person compares at a glance and names the
// option that sets the limit. Two sizes that round to the same figure fall
// back to bytes, so the table never reads as no larger than its limit.
func TestTableTooLargeRefusalReadsInBinaryUnits(t *testing.T) {
	r := tableTooLargeRefusal(&preflight.SizeError{TotalBytes: 1556684800, LimitBytes: 1073741824})
	assert.Equal(t, "table-too-large", r.reason)
	assert.Equal(t, "the table is 1.4 GiB with its indexes, over the 1.0 GiB limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit", r.cause)
	assert.Equal(t, "raise postgres.native_safe_table_size_limit_bytes to change a table this size, then plan again", r.remedy)

	r = tableTooLargeRefusal(&preflight.SizeError{TotalBytes: 1073741825, LimitBytes: 1073741824})
	assert.Equal(t, "the table is 1073741825 bytes with its indexes, over the 1073741824 bytes limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit", r.cause)
}

// quarantinedDataFaultLeftover is a unique build that failed on duplicate
// rows and whose invalid leftover the cleanup quarantined but the server
// would not drop concurrently, the longest data-fault wording, with every
// identifier set to name.
func quarantinedDataFaultLeftover(name string) error {
	verdict := &executor.InvalidIndexError{Schema: name, Index: name, Table: name,
		Build: &pgconn.PgError{Code: "23505"}, Cleanup: executor.ErrBuildLeftInvalidIndex}
	return &ownLeftoverCleanupError{err: verdict, verdict: verdict, cleaned: true,
		skipped: []executor.QuarantinedIndex{{Schema: name, Index: "pgsprite_abandoned_42", IndexOID: 42}}}
}

// mixedDataFaultSweep is quarantinedDataFaultLeftover where the sweep also
// dropped another entry, so the wording cannot say which one was the build's.
func mixedDataFaultSweep(name string) error {
	cleanup := func() *ownLeftoverCleanupError {
		target := &ownLeftoverCleanupError{}
		_ = errors.As(quarantinedDataFaultLeftover(name), &target)
		return target
	}()
	cleanup.dropped = []executor.DroppedIndex{{Schema: name, Index: "pgsprite_abandoned_41", IndexOID: 41}}
	return cleanup
}

// quarantinedBoundOverrunLeftover is a build the bound's statement timeout
// ended whose invalid leftover the cleanup quarantined but the server would
// not drop concurrently, the longest bound-overrun wording, with every
// identifier set to name.
func quarantinedBoundOverrunLeftover(name string) error {
	verdict := boundOverrunVerdict(name)
	return &ownLeftoverCleanupError{err: verdict, verdict: verdict, cleaned: true,
		skipped: []executor.QuarantinedIndex{{Schema: name, Index: "pgsprite_abandoned_42", IndexOID: 42}}}
}

// failedBoundOverrunDrop is a build the bound's statement timeout ended whose
// cleanup quarantined the leftover under name and then failed to drop it.
func failedBoundOverrunDrop(name string) error {
	verdict := boundOverrunVerdict(name)
	return &ownLeftoverCleanupError{err: verdict, verdict: verdict,
		existing: &executor.InvalidIndexError{Schema: name, Index: name, Table: name, Cleanup: executor.ErrInvalidIndexBuilderUnobservable}}
}

// boundOverrunVerdict is the verdict of a build on table name that the
// bound's statement timeout ended, leaving its own invalid index.
func boundOverrunVerdict(name string) *executor.InvalidIndexError {
	return &executor.InvalidIndexError{Schema: name, Index: name, Table: name,
		Build: &executor.BudgetError{Cause: executor.CauseStatement, Budget: 36 * time.Hour}, Cleanup: executor.ErrBuildLeftInvalidIndex}
}

// failedDataFaultDrop is a unique build that failed on duplicate rows whose
// cleanup quarantined the leftover under name and then failed to drop it.
func failedDataFaultDrop(name string, found error) error {
	verdict := &executor.InvalidIndexError{Schema: name, Index: name, Table: name,
		Build: &pgconn.PgError{Code: "23505"}, Cleanup: executor.ErrBuildLeftInvalidIndex}
	return &ownLeftoverCleanupError{err: verdict, verdict: verdict,
		existing: &executor.InvalidIndexError{Schema: name, Index: name, Table: name, Cleanup: found}}
}

// A concurrent build that fails because the server ran out of a resource, or
// hit a configured limit, fails the same way on every rerun, so the apply is
// refused at once and names the resource as the fix. The leftover stays for
// the rerun's recovery to remove: the engine sends no more work to a server
// short of a resource.
func TestClassifyRefusalNamesAResourceExhaustedIndexBuild(t *testing.T) {
	const remedyRest = `, then re-run. The rerun removes the invalid index once it proves no build holds it`
	for name, tc := range map[string]struct {
		build   error
		cleanup error
		detail  string
	}{
		"disk full, own leftover": {
			build: &pgconn.PgError{Code: "53100", Message: `could not extend file "base/16384/16390": No space left on device`}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: the server ran out of disk or shared memory space (53100), and its invalid leftover is still checked on every write. ` +
				`Free disk space or shared memory on the server` + remedyRest,
		},
		"disk full, leftover not proven its own": {
			build: &pgconn.PgError{Code: "53100"}, cleanup: executor.ErrAbandonmentUnproven,
			detail: `index "public"."users_email_idx" was not built: the server ran out of disk or shared memory space (53100), and an invalid index not proven its own holds the name. ` +
				`Free disk space or shared memory on the server` + remedyRest,
		},
		"out of memory": {
			build: &pgconn.PgError{Code: "53200"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: the server ran out of memory or locks (53200), and its invalid leftover is still checked on every write. ` +
				`Lower maintenance_work_mem or raise max_locks_per_transaction, which takes a restart` + remedyRest,
		},
		"no connection slot": {
			build: &pgconn.PgError{Code: "53300"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: the server had no connection slot left (53300), and its invalid leftover is still checked on every write. ` +
				`Free connection slots or raise max_connections, which takes a restart` + remedyRest,
		},
		"temp_file_limit is named with its value": {
			build: &pgconn.PgError{Code: "53400", Message: "temporary file size exceeds temp_file_limit (8192kB)"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: the build hit temp_file_limit of 8192kB (53400), and its invalid leftover is still checked on every write. ` +
				`Raise temp_file_limit` + remedyRest,
		},
		"a configured limit raised with other text renders none of it": {
			build: &pgconn.PgError{Code: "53400", Message: "row value secret@example.com exceeds limit"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: a setting or an index function hit a limit (53400), and its invalid leftover is still checked on every write. ` +
				`Raise the setting or fix the function` + remedyRest,
		},
		"a temp_file_limit lookalike carrying text renders none of it": {
			build: &pgconn.PgError{Code: "53400", Message: "temporary file size exceeds temp_file_limit (secret@example.com kB)"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: a setting or an index function hit a limit (53400), and its invalid leftover is still checked on every write. ` +
				`Raise the setting or fix the function` + remedyRest,
		},
		"configured limit without a message": {
			build: &pgconn.PgError{Code: "53400"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: a setting or an index function hit a limit (53400), and its invalid leftover is still checked on every write. ` +
				`Raise the setting or fix the function` + remedyRest,
		},
		"another insufficient resource": {
			build: &pgconn.PgError{Code: "53000"}, cleanup: executor.ErrBuildLeftInvalidIndex,
			detail: `index "public"."users_email_idx" was not built: the server ran out of a resource or hit a limit (53000), and its invalid leftover is still checked on every write. ` +
				`Free the resource or raise the limit` + remedyRest,
		},
	} {
		t.Run(name, func(t *testing.T) {
			verdict := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: tc.build, Cleanup: tc.cleanup}
			require.Equal(t, executor.CodeResourceExhausted, verdict.Code())

			r := classifyRefusal(verdict, "users")
			require.NotNil(t, r)
			assert.Equal(t, "resource-exhausted", r.reason)
			assert.Equal(t, tc.detail, r.detail)
			assert.NotContains(t, r.detail, "base/16384", "a disk-full path is never rendered")
			assert.NotContains(t, r.detail, "secret", "no text a function raised is rendered")
		})
	}
}

// A unique build that fails on duplicate rows leaves an invalid index that
// PostgreSQL still maintains on every write, so it rejects writes that
// duplicate its key although the live schema declares no such rule. The
// engine drops that leftover right away through pg-sprite's proven drop,
// detached from the apply under its own bound, and the refusal says what
// became of it; a leftover the build did not prove its own is never touched.
func TestBuildIndexConcurrentlyDropsTheIndexADataFaultLeft(t *testing.T) {
	duplicate := &pgconn.PgError{Code: "23505"}
	expression := &pgconn.PgError{Code: "22012"}
	own := func(build error) *executor.InvalidIndexError {
		return &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
			Build: build, Cleanup: executor.ErrBuildLeftInvalidIndex}
	}
	for name, tc := range map[string]struct {
		verdict *executor.InvalidIndexError
		drop    dropScript
		drops   int
		detail  string
	}{
		"dropped": {
			verdict: own(duplicate), drop: droppedOneIndex, drops: 1,
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and its invalid leftover was dropped. Correct the rows, then re-run`,
		},
		"dropped after an expression failed on a row": {
			verdict: own(expression), drop: droppedOneIndex, drops: 1,
			detail: `index "public"."users_email_idx" was not built: the rows violate it (22012), and its invalid leftover was dropped. Correct the rows, then re-run`,
		},
		"already gone": {
			verdict: own(duplicate), drop: droppedNothing, drops: 1,
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and its invalid leftover was already gone. Correct the rows, then re-run`,
		},
		"stepped over older debris": {
			verdict: own(duplicate), drops: 1,
			drop: func() (executor.IndexRecoveryReport, error) {
				return executor.IndexRecoveryReport{Skipped: []executor.QuarantinedIndex{
					{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}}, nil
			},
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and older invalid indexes stay quarantined. ` +
				`An operator must drop them, named "public"."pgsprite_abandoned_42", since the server refuses to drop them concurrently (see the PostgreSQL invalid-index recovery guidance), then correct the rows and re-run`,
		},
		"dropped one entry and stepped over another": {
			verdict: own(duplicate), drops: 1,
			drop: func() (executor.IndexRecoveryReport, error) {
				return executor.IndexRecoveryReport{
					Dropped: []executor.DroppedIndex{{Schema: "public", Index: "pgsprite_abandoned_41", IndexOID: 41}},
					Skipped: []executor.QuarantinedIndex{{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}},
				}, nil
			},
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and invalid indexes the server refuses to drop concurrently stay quarantined. ` +
				`An operator must drop them, named "public"."pgsprite_abandoned_42" (see the PostgreSQL invalid-index recovery guidance), then correct the rows and re-run`,
		},
		"drop failed after quarantining the leftover": {
			verdict: own(duplicate), drops: 1,
			drop: dropFailed(&executor.InvalidIndexError{Schema: "public", Index: "pgsprite_abandoned_42", Table: "users",
				Cleanup: executor.ErrInvalidIndexBuilderUnobservable}),
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and its invalid leftover still rejects writes that duplicate its key. ` +
				`An operator must drop it, named "public"."pgsprite_abandoned_42" (see the PostgreSQL invalid-index recovery guidance), then correct the rows and re-run`,
		},
		"another build now holds the name": {
			verdict: own(duplicate), drops: 1,
			drop: dropFailed(&executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				BuilderPID: 7, Cleanup: executor.ErrInvalidIndexBuildInFlight}),
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and another build now holds the name. ` +
				`Correct the rows, then re-run once that build ends. Leave its index, "public"."users_email_idx", alone`,
		},
		"drop failed without saying where the leftover is": {
			verdict: own(duplicate), drop: dropFailed(errors.New("lock not granted")), drops: 1,
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and its invalid leftover still rejects writes that duplicate its key. ` +
				`An operator must drop it, under this name or a pgsprite_abandoned_<oid> name (see the PostgreSQL invalid-index recovery guidance), then correct the rows and re-run`,
		},
		"not proven its own": {
			verdict: &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				Build: duplicate, Cleanup: executor.ErrAbandonmentUnproven},
			detail: `index "public"."users_email_idx" was not built: rows duplicate its key (23505), and an invalid index not proven its own holds the name. ` +
				`Correct the rows, then re-run. The rerun removes the invalid index once it proves no build holds it`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			drop := tc.drop
			if drop == nil {
				drop = dropFailed(errors.New("no drop is expected"))
			}
			// The apply's context is cancelled as the build fails, so the
			// drop proves it runs detached from it.
			applyCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := scriptConcurrentIndex(t, func() error { cancel(); return tc.verdict }, func() error {
				return errors.New("no rebuild is expected")
			}, drop)

			before := time.Now()
			err := buildIndexConcurrently(applyCtx, nil, concurrentIndexChange(time.Hour), newTestTracker(t), slog.New(slog.DiscardHandler))

			require.Error(t, err)
			r := classifyRefusal(err, "users")
			require.NotNil(t, r)
			assert.Equal(t, "data-fault", r.reason)
			assert.Equal(t, tc.detail, r.detail)
			require.Len(t, calls.drop, tc.drops)
			if tc.drops == 0 {
				return
			}
			assert.Equal(t, concurrentIndexDDL, calls.drop[0].sql)
			assert.Equal(t, executor.ConcurrentBudget{CallerOwned: true}, calls.drop[0].budget)
			assert.NoError(t, calls.drop[0].ctxErr)
			require.True(t, calls.drop[0].hasDeadline)
			assert.WithinDuration(t, before.Add(ownLeftoverCleanupBound), calls.drop[0].deadline, time.Second)
		})
	}
}

// TestDescribeTableLockHolderRendersOnlyASchemaBotApply pins what a table
// lock refusal says about its holder: another SchemaBot apply by its
// identifier, and any other session by its backend alone, since a foreign
// application_name is the holding client's own text.
func TestDescribeTableLockHolderRendersOnlyASchemaBotApply(t *testing.T) {
	id := engine.NewApplyID()
	assert.Equal(t, "another SchemaBot apply ("+id+")",
		describeTableLockHolder(dbconn.TableLockHolder{PID: 4127, ApplicationName: applyApplicationName(id)}))
	assert.Equal(t, "another session (backend 4127)",
		describeTableLockHolder(dbconn.TableLockHolder{PID: 4127, ApplicationName: "pg-sprite"}))
	assert.Equal(t, "another session (backend 4127)",
		describeTableLockHolder(dbconn.TableLockHolder{PID: 4127, ApplicationName: "schemabot apply-x | db-7.internal"}))
	assert.Equal(t, "another session", describeTableLockHolder(dbconn.TableLockHolder{}))
	assert.Equal(t, "schemabot", applyApplicationName(""))
}

// A build that runs past the bound is ended by the server's statement
// timeout and leaves its own invalid index, which PostgreSQL goes on
// maintaining on every write. A retry would rebuild under the same bound and
// run past it again, so the engine drops the leftover through pg-sprite's
// proven drop, detached from the apply under its own bound, and refuses the
// apply with the option to raise, saying what became of the leftover.
func TestBuildIndexConcurrentlyRefusesABuildTheBoundEnded(t *testing.T) {
	const bound = time.Hour
	ranPast := &executor.BudgetError{Cause: executor.CauseStatement, Budget: bound}
	own := &executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
		Build: ranPast, Cleanup: executor.ErrBuildLeftInvalidIndex}
	const notBuilt = `index "public"."users_email_idx" was not built within postgres.concurrent_index_max_duration (1h0m0s), `
	for name, tc := range map[string]struct {
		drop   dropScript
		detail string
	}{
		"dropped": {
			drop:   droppedOneIndex,
			detail: notBuilt + `and its invalid leftover was dropped. Raise postgres.concurrent_index_max_duration, then re-run`,
		},
		"already gone": {
			drop:   droppedNothing,
			detail: notBuilt + `and its invalid leftover was already gone. Raise postgres.concurrent_index_max_duration, then re-run`,
		},
		"stepped over older debris": {
			drop: func() (executor.IndexRecoveryReport, error) {
				return executor.IndexRecoveryReport{Skipped: []executor.QuarantinedIndex{
					{Schema: "public", Index: "pgsprite_abandoned_42", IndexOID: 42}}}, nil
			},
			detail: notBuilt + `and older invalid indexes stay quarantined. An operator must drop them, named "public"."pgsprite_abandoned_42", ` +
				`since the server refuses to drop them concurrently (see the PostgreSQL invalid-index recovery guidance), then raise postgres.concurrent_index_max_duration and re-run`,
		},
		"drop failed after quarantining the leftover": {
			drop: dropFailed(&executor.InvalidIndexError{Schema: "public", Index: "pgsprite_abandoned_42", Table: "users",
				Cleanup: executor.ErrInvalidIndexBuilderUnobservable}),
			detail: notBuilt + `and its invalid leftover is still checked on every write. An operator must drop it, named "public"."pgsprite_abandoned_42" ` +
				`(see the PostgreSQL invalid-index recovery guidance), then raise postgres.concurrent_index_max_duration and re-run`,
		},
		"another build now holds the name": {
			drop: dropFailed(&executor.InvalidIndexError{Schema: "public", Index: "users_email_idx", Table: "users",
				BuilderPID: 7, Cleanup: executor.ErrInvalidIndexBuildInFlight}),
			detail: notBuilt + `and another build now holds the name. Raise postgres.concurrent_index_max_duration, then re-run once that build ends. ` +
				`Leave its index, "public"."users_email_idx", alone`,
		},
		"drop failed without saying where the leftover is": {
			drop: dropFailed(errors.New("lock not granted")),
			detail: notBuilt + `and its invalid leftover is still checked on every write. An operator must drop it, under this name or a pgsprite_abandoned_<oid> name ` +
				`(see the PostgreSQL invalid-index recovery guidance), then raise postgres.concurrent_index_max_duration and re-run`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			calls := scriptConcurrentIndex(t, func() error { return own }, func() error {
				return errors.New("no rebuild is expected")
			}, tc.drop)

			before := time.Now()
			err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(bound), newTestTracker(t), slog.New(slog.DiscardHandler))

			require.Error(t, err)
			assert.Empty(t, calls.rebuild)
			r := classifyRefusal(err, "users")
			require.NotNil(t, r, "a build the bound ended is refused, not retried under the same bound")
			assert.Equal(t, "concurrent-index-bound-exceeded", r.reason)
			assert.Equal(t, tc.detail, r.detail)
			require.Len(t, calls.drop, 1)
			assert.Equal(t, concurrentIndexDDL, calls.drop[0].sql)
			assert.Equal(t, executor.ConcurrentBudget{CallerOwned: true}, calls.drop[0].budget)
			require.True(t, calls.drop[0].hasDeadline)
			assert.WithinDuration(t, before.Add(ownLeftoverCleanupBound), calls.drop[0].deadline, time.Second)
		})
	}
}

// A leftover the bound ended on a table other than the change's own, such as
// one leaf of a partitioned build, is not this build's to drop: the engine
// leaves it, and the failure stays retryable so the retry recovers it.
func TestBuildIndexConcurrentlyLeavesABoundLeftoverOnAnotherTable(t *testing.T) {
	leaf := &executor.InvalidIndexError{Schema: "public", Index: "users_2026_email_idx", Table: "users_2026",
		Build: &executor.BudgetError{Cause: executor.CauseStatement, Budget: time.Hour}, Cleanup: executor.ErrBuildLeftInvalidIndex}
	calls := scriptConcurrentIndex(t, func() error { return leaf }, func() error {
		return errors.New("no rebuild is expected")
	})

	err := buildIndexConcurrently(t.Context(), nil, concurrentIndexChange(time.Hour), newTestTracker(t), slog.New(slog.DiscardHandler))

	require.Error(t, err)
	assert.Empty(t, calls.drop)
	assert.Nil(t, classifyRefusal(err, "users"))
	assert.Contains(t, invalidIndexDetail(leaf), "The retry removes it and rebuilds the index under the same bound")
}

// An apply can change a table named dup in two schemas, so the failure detail
// names the table with its schema, in the same quoted form as the constraint
// it names, rather than leaving the operator to guess which dup failed.
func TestClassifyApplyFailureNamesTheTablesSchema(t *testing.T) {
	step := failedStep{schema: "bulk", table: "dup"}

	standby := &executor.SynchronousStandbyMissingError{StandbyNames: "replica_a", Required: 1, Hidden: 1}
	assert.Contains(t, classifyApplyFailure(standby, step).detail, `the step on "bulk"."dup" was not run`)

	raised := &pgconn.PgError{Code: sqlstateRaiseException, Message: "blocked"}
	assert.Contains(t, classifyApplyFailure(raised, step).detail, `refused the statement on "bulk"."dup" (SQLSTATE `)

	dependents := &pgconn.PgError{Code: "2BP01", Message: "cannot drop column", Detail: "view v depends on column w"}
	assert.Contains(t, classifyApplyFailure(dependents, step).detail, `the statement on "bulk"."dup" drops: view v depends on column w`)

	columns := &pgconn.PgError{Code: sqlstateTooManyColumns}
	assert.Contains(t, classifyApplyFailure(columns, step).detail, `"bulk"."dup", or one of its partitions or child tables, has reached`)

	validates := &schemadiff.ConstraintValidation{Constraint: "dup_w_ck", Def: "CHECK ((w > 0)) NOT VALID"}
	broken := &pgconn.PgError{Code: sqlstateCheckViolation, ConstraintName: "dup_w_ck"}
	step.sql, step.validates = "ALTER TABLE bulk.dup VALIDATE CONSTRAINT dup_w_ck", validates
	assert.Equal(t, `existing rows in "bulk"."dup" break check constraint "dup_w_ck". `+
		"List them with `SELECT * FROM bulk.dup WHERE NOT w > 0 LIMIT 20`. Fix those rows, then apply again",
		classifyApplyFailure(fmt.Errorf("validate: %w", broken), step).detail)
}
