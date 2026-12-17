//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A retype of a column that generated columns read is refused with the
// recipe for a type change, from what the real planner reports: on its own,
// the generated column is dropped and added back around the change in one
// transaction; beside a trigger that also reads the column, one transaction
// moves both out of the way, since PostgreSQL refuses the change while
// either stands.
func TestEnginePlanRefusesARetypeGeneratedColumnsRead(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "plan_dependent_generated_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.prices (
		    id bigint PRIMARY KEY,
		    amount int NOT NULL,
		    doubled int GENERATED ALWAYS AS (amount * 2) STORED
		);
		CREATE TABLE public.ledger (
		    id bigint PRIMARY KEY,
		    amount int NOT NULL,
		    doubled int GENERATED ALWAYS AS (amount * 2) STORED
		);
		CREATE FUNCTION public.ledger_touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
		CREATE TRIGGER ledger_audit BEFORE UPDATE OF amount ON public.ledger FOR EACH ROW EXECUTE FUNCTION public.ledger_touch()`)
	require.NoError(t, err)
	req := &engine.PlanRequest{
		Database: "plan_dependent_generated_test",
		SchemaFiles: schema.SchemaFiles{
			"public": {Files: map[string]string{
				"prices.sql": `CREATE TABLE prices (
    id bigint PRIMARY KEY,
    amount bigint NOT NULL,
    doubled int GENERATED ALWAYS AS (amount * 2) STORED
);`,
				"ledger.sql": `CREATE TABLE ledger (
    id bigint PRIMARY KEY,
    amount bigint NOT NULL,
    doubled int GENERATED ALWAYS AS (amount * 2) STORED
);`,
			}},
		},
		Credentials: &engine.Credentials{DSN: dsn},
	}

	result, err := New().Plan(t.Context(), req)
	require.NoError(t, err)

	byTable := map[string]engine.TableChange{}
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			byTable[tc.Table] = tc
		}
	}
	require.Len(t, byTable, 2, "one change per table, got %v", byTable)

	prices := byTable["prices"]
	assert.Equal(t, engine.ExecutionModeBlocked, prices.ExecutionMode)
	assert.Equal(t, []string{
		`statement for table "prices" is refused: it changes the type of a column that generated column "public"."prices"."doubled" reads, which SchemaBot cannot run yet. To keep it, make the change outside SchemaBot, through a separately reviewed process, in one transaction:`,
		`  1. Drop the generated column.`,
		`  2. Change the column.`,
		`  3. Add the generated column back.`,
		`  4. Commit, then plan again. The table's reads and writes wait until the commit, through a rewrite of the table when a generated column added back is stored.`,
	}, strings.Split(readableReason(prices.ModeReason), "\n"))

	ledger := byTable["ledger"]
	assert.Equal(t, engine.ExecutionModeBlocked, ledger.ExecutionMode)
	assert.Equal(t, []string{
		`statement for table "ledger" is refused: it changes the type of a column that trigger "ledger_audit" ON "public"."ledger" and generated column "public"."ledger"."doubled" read, which SchemaBot cannot run yet. To keep them, make the change outside SchemaBot, through a separately reviewed process, in one transaction:`,
		`  1. Drop the trigger and the generated column.`,
		`  2. Change the column.`,
		`  3. Recreate the trigger and the generated column.`,
		`  4. Set each recreated trigger back to the firing mode it had (disabled, replica or always) with ALTER TABLE, since a recreated one fires in the default mode.`,
		`  5. Commit, then plan again. The table's reads and writes wait until the commit, through the table's rewrite.`,
	}, strings.Split(readableReason(ledger.ModeReason), "\n"))
}

// A rewrite rule on the table that reads a column blocks dropping it and
// changing its type, and SchemaBot does not manage rules, so the plan
// refuses both, names the rule, and says to change it outside SchemaBot. It
// never promises the drop takes the rule along: PostgreSQL refuses the drop
// while the rule stands.
func TestEnginePlanRefusesAColumnChangeARuleReads(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "plan_dependent_rule_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (
		    id bigint PRIMARY KEY,
		    note varchar(32),
		    deleted_at timestamptz
		);
		CREATE RULE orders_soft_delete AS ON DELETE TO public.orders
		    DO INSTEAD UPDATE public.orders SET deleted_at = now(), note = 'deleted' WHERE id = OLD.id`)
	require.NoError(t, err)
	req := &engine.PlanRequest{
		Database: "plan_dependent_rule_test",
		SchemaFiles: schema.SchemaFiles{
			"public": {Files: map[string]string{
				"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    note varchar(64)
);`,
			}},
		},
		Credentials: &engine.Credentials{DSN: dsn},
	}

	result, err := New().Plan(t.Context(), req)
	require.NoError(t, err)

	var reasons []string
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			assert.Equal(t, engine.ExecutionModeBlocked, tc.ExecutionMode, "%s: %s", tc.DDL, tc.ModeReason)
			assert.NotContains(t, tc.UnsafeReason, "It also drops", "the drop does not take the rule along: %s", tc.DDL)
			reasons = append(reasons, readableReason(tc.ModeReason))
		}
	}
	assert.ElementsMatch(t, []string{
		`statement for table "orders" is refused: it drops a column that rule "orders_soft_delete" ON "public"."orders" reads. First change the rule outside SchemaBot so it no longer reads the column, then plan again`,
		`statement for table "orders" is refused: it changes the type of a column that rule "orders_soft_delete" ON "public"."orders" reads, which SchemaBot cannot run yet. The change does not rewrite the table, so make it outside SchemaBot, through a separately reviewed process, in one transaction that never leaves the table without it:
  1. Drop the rule.
  2. Change the column.
  3. Recreate the rule.
  4. Set each recreated rule back to the firing mode it had (disabled, replica or always) with ALTER TABLE, since a recreated one fires in the default mode.
  5. Commit, then plan again.`,
	}, reasons)
}
