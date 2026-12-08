package postgres

import (
	"testing"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/router"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/verdict"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

const dropOrdersUserFK = "ALTER TABLE public.orders DROP CONSTRAINT orders_user_id_fkey"

func ordersUserFK() *schemadiff.DroppedObject {
	return &schemadiff.DroppedObject{
		Kind:       schemadiff.DroppedConstraint,
		Name:       "orders_user_id_fkey",
		Definition: "FOREIGN KEY (user_id) REFERENCES users(id)",
	}
}

// executedStatement is a planned statement the planner runs natively as
// written.
func executedStatement(kind schemadiff.ChangeKind, sql string) pgplan.Statement {
	return pgplan.Statement{
		SQL:         sql,
		Kind:        kind,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Disposition: router.DispositionExecute,
		ExecSQL:     []string{sql},
	}
}

// refusedForeignKeyDropStatement is the planner's refused drop of the orders
// table's user foreign key, for the given cause.
func refusedForeignKeyDropStatement(cause verdict.Cause) pgplan.Statement {
	return pgplan.Statement{
		SQL:          dropOrdersUserFK,
		Kind:         schemadiff.ChangeDropForeignKey,
		Disposition:  router.DispositionRefuse,
		Reason:       verdict.ReasonDeclarativeForeignKey,
		RefusalCause: cause,
		Destructive:  true,
		Drops:        ordersUserFK(),
	}
}

func ordersReport(statements ...pgplan.Statement) pgplan.Report {
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Schema = "public"
	report.Table = "orders"
	report.TableExists = &exists
	report.Statements = statements
	return report
}

// A schema file leaves out the orders table's live foreign key to users. The
// planner runs that drop, so SchemaBot plans it as an executable step that
// needs --allow-unsafe, says which rule stops being checked, and carries the
// planner's record of the key, which the apply admits and checks under the
// table's lock before it drops anything.
func TestTableChangesRunsAForeignKeyDropAsAReviewedUnsafeStep(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	drop := executedStatement(schemadiff.ChangeDropForeignKey, dropOrdersUserFK)
	drop.Destructive = true
	drop.Drops = ordersUserFK()

	changes, _, unrecognized, err := tableChanges(ordersReport(drop), parser, nil)
	require.NoError(t, err)
	assert.Empty(t, unrecognized)
	require.Len(t, changes, 1)
	change := changes[0]
	assert.Equal(t, dropOrdersUserFK, change.DDL)
	assert.Empty(t, change.ExecutionMode, "the drop runs")
	assert.Empty(t, change.ModeReason)
	assert.True(t, change.IsUnsafe)
	assert.Equal(t, `statement drops foreign key "orders_user_id_fkey" from table "orders": rows written after the drop are not checked against FOREIGN KEY (user_id) REFERENCES users(id), so they can point at rows that do not exist. To keep the key, declare it in the table's schema file, or run pull to write the file with it`, change.UnsafeReason)

	reviewed, err := reviewedDropForApply("app", change, change.DDL)
	require.NoError(t, err)
	require.NotNil(t, reviewed, "the apply checks the drop against the plan's record of the key")
	assert.Equal(t, *ordersUserFK(), *reviewed)
}

// A foreign-key drop the planner still refuses is shown for review and
// blocked, and the reason names the planner's cause and the change that gets
// past it: removal outside SchemaBot for a key a schema file cannot declare,
// and a new name for a key changed under the same one, whether the table is
// partitioned or the plan also drops or retypes a column.
func TestTableChangesNamesWhyAForeignKeyDropIsRefused(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	const undeclarable = `statement for table "orders" drops foreign key "orders_user_id_fkey", which a schema file cannot declare because it references another namespace or references its own table through a standalone unique index, so SchemaBot does not drop it. The plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process`
	const changed = `statement for table "orders" drops foreign key "orders_user_id_fkey" before the plan adds its changed definition under the same name, so writes in between would be checked against no foreign key, so SchemaBot does not apply it. Declare the changed key under a new name and plan again. The new key is then added and validated before the old one is dropped`
	const columnFirst = `statement for table "orders" drops foreign key "orders_user_id_fkey" in a plan that also drops or changes the type of a column on the table, and such a plan runs its drops first, so writes would be checked against no foreign key until the plan's new one is in place, so SchemaBot does not apply it. Make the column change in its own pull request, then the foreign key change`
	readd := executedStatement(schemadiff.ChangeAddForeignKey, "ALTER TABLE public.orders ADD CONSTRAINT orders_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users (id) ON DELETE CASCADE")
	for _, tt := range []struct {
		name   string
		report pgplan.Report
		want   string
	}{
		{
			name:   "key a schema file cannot declare",
			report: ordersReport(refusedForeignKeyDropStatement(verdict.CauseUndeclarableForeignKey)),
			want:   undeclarable,
		},
		{
			// A partitioned table cannot replace a changed key in one
			// statement, so the planner drops the key and adds it again.
			name:   "key changed under the same name on a partitioned table",
			report: ordersReport(refusedForeignKeyDropStatement(verdict.CauseChangedForeignKey), readd),
			want:   changed,
		},
		{
			// A plan that drops a column beside an added column that may
			// rewrite the table runs its drops first, so a new key name does
			// not help; the column change goes first.
			name: "key dropped in a plan that also drops a column and adds one",
			report: ordersReport(
				executedStatement(schemadiff.ChangeDropColumn, "ALTER TABLE public.orders DROP COLUMN legacy"),
				executedStatement(schemadiff.ChangeAddColumn, "ALTER TABLE public.orders ADD COLUMN placed_at timestamptz DEFAULT now()"),
				refusedForeignKeyDropStatement(verdict.CauseColumnFirstForeignKey),
				readd,
			),
			want: columnFirst,
		},
		{
			// On a partitioned table, a nullable added column does not move
			// the drops first, so the planner refuses the key for its own
			// name and the new-name remedy is the one that unblocks it.
			name: "key changed under the same name beside a column drop and a nullable add",
			report: ordersReport(
				executedStatement(schemadiff.ChangeDropColumn, "ALTER TABLE public.orders DROP COLUMN legacy"),
				executedStatement(schemadiff.ChangeAddColumn, "ALTER TABLE public.orders ADD COLUMN note text"),
				refusedForeignKeyDropStatement(verdict.CauseChangedForeignKey),
				readd,
			),
			want: changed,
		},
		{
			name: "key dropped in a plan that also retypes a column",
			report: ordersReport(
				executedStatement(schemadiff.ChangeAlterType, "ALTER TABLE public.orders ALTER COLUMN user_id TYPE bigint"),
				refusedForeignKeyDropStatement(verdict.CauseColumnFirstForeignKey),
				executedStatement(schemadiff.ChangeValidateForeignKey, "ALTER TABLE public.orders VALIDATE CONSTRAINT orders_user_id_fkey"),
			),
			want: columnFirst,
		},
		{
			// A key a file cannot declare keeps its own remedy whatever else
			// the plan changes.
			name: "undeclarable key in a plan that also retypes a column",
			report: ordersReport(
				executedStatement(schemadiff.ChangeAlterType, "ALTER TABLE public.orders ALTER COLUMN user_id TYPE bigint"),
				refusedForeignKeyDropStatement(verdict.CauseUndeclarableForeignKey),
				readd,
			),
			want: undeclarable,
		},
		{
			// Without the planner's record of the key there is no name to
			// give, so the reason names the drop and keeps the remedy.
			name: "refused drop the planner left without a record",
			report: ordersReport(func() pgplan.Statement {
				statement := refusedForeignKeyDropStatement(verdict.CauseUndeclarableForeignKey)
				statement.Drops = nil
				return statement
			}()),
			want: `statement for table "orders" drops a foreign key, which a schema file cannot declare because it references another namespace or references its own table through a standalone unique index, so SchemaBot does not drop it. The plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			changes, _, unrecognized, err := tableChanges(tt.report, parser, nil)
			require.NoError(t, err)
			assert.Empty(t, unrecognized)
			var drop *engine.TableChange
			for i := range changes {
				if changes[i].DDL == dropOrdersUserFK {
					drop = &changes[i]
				}
			}
			require.NotNil(t, drop, "the refused drop is shown for review")
			assert.Equal(t, engine.ExecutionModeBlocked, drop.ExecutionMode)
			assert.Equal(t, tt.want, drop.ModeReason)
		})
	}
}
