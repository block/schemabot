//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A file drops a column a row security policy reads. When the policy was
// created in psql and no schema file declares it, the refusal says to change
// it outside SchemaBot. When another table's row security file declares it,
// reading the column through a subquery, the refusal sends the operator to
// that schema file instead, whichever namespace that file is in. When the
// policy's table has a row security file that leaves the policy out, the
// file drops it, so the refusal sends the operator to that file too: an edit
// made outside SchemaBot would be dropped. When no schema file declares the
// policy's table, the same plan drops that table and the policy with it, so
// the refusal says to apply that drop first in a pull request of its own.
// When the plan blocks that drop, here because a declared foreign key
// references the table, no drop can be applied first, so the refusal says to
// change the policy outside SchemaBot.
func TestEnginePlanSaysWhereToChangeAPolicyThatBlocksAColumnDrop(t *testing.T) {
	for _, tt := range []struct {
		name, live string
		files      schema.SchemaFiles
		table      string
		want       string
	}{
		{
			name: "a policy created in psql",
			live: `CREATE TABLE public.orders (id bigint PRIMARY KEY, owner text, note text);
				ALTER TABLE public.orders ENABLE ROW LEVEL SECURITY;
				CREATE POLICY owner_only ON public.orders USING (owner = current_user)`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY, note text);"}}},
			table: "orders",
			want:  `statement for table "orders" is refused: it drops a column that row security policy "owner_only" ON "public"."orders" reads; first change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
		{
			name: "a policy another table's row security file declares",
			live: `CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE public.invoices (id bigint PRIMARY KEY, account_id bigint);
				ALTER TABLE public.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY eu_only ON public.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{
				"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);",
				"invoices.sql": `CREATE TABLE invoices (id bigint PRIMARY KEY, account_id bigint);
					ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
					CREATE POLICY eu_only ON invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'));`,
			}}},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads; first change the policy in the schema file that declares it so it no longer reads the column, then plan again`,
		},
		{
			name: "a policy another namespace's row security file declares",
			live: `CREATE SCHEMA app;
				CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE app.invoices (id bigint PRIMARY KEY, account_id bigint);
				ALTER TABLE app.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY eu_only ON app.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{
				"public": {Files: map[string]string{"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);"}},
				"app": {Files: map[string]string{"invoices.sql": `CREATE TABLE invoices (id bigint PRIMARY KEY, account_id bigint);
					ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
					CREATE POLICY eu_only ON invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'));`}},
			},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "app"."invoices" reads; first change the policy in the schema file that declares it so it no longer reads the column, then plan again`,
		},
		{
			name: "a policy its table's row security file leaves out",
			live: `CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE public.invoices (id bigint PRIMARY KEY, account_id bigint);
				ALTER TABLE public.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY readers ON public.invoices FOR SELECT USING (true);
				CREATE POLICY eu_only ON public.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{
				"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);",
				"invoices.sql": `CREATE TABLE invoices (id bigint PRIMARY KEY, account_id bigint);
					ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
					CREATE POLICY readers ON invoices FOR SELECT USING (true);`,
			}}},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads; its table's schema file also asks to drop the policy by leaving it out, so move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name: "a policy its table's refused row security file leaves out",
			live: `CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE public.invoices (id bigint PRIMARY KEY, account_id bigint);
				ALTER TABLE public.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY readers ON public.invoices FOR SELECT USING (true);
				CREATE POLICY eu_only ON public.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{
				"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);",
				// Leaving the policy out and adding a column in the same file
				// changes row security and the table together, so this file is
				// refused too and the plan carries no policy drop.
				"invoices.sql": `CREATE TABLE invoices (id bigint PRIMARY KEY, account_id bigint, note text);
					ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
					CREATE POLICY readers ON invoices FOR SELECT USING (true);`,
			}}},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads; its table's schema file also asks to drop the policy by leaving it out, so move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name: "a policy on a table the same plan drops",
			live: `CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE public.invoices (id bigint PRIMARY KEY, account_id bigint);
				ALTER TABLE public.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY eu_only ON public.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{
				"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);",
			}}},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads; no schema file declares "public"."invoices", which holds the policy, so this change drops it too; move that drop to a pull request of its own that keeps the column and apply it first, then plan again`,
		},
		{
			name: "a policy on a table no file declares whose drop the plan blocks",
			live: `CREATE TABLE public.accounts (id bigint PRIMARY KEY, region text);
				CREATE TABLE public.invoices (id bigint PRIMARY KEY, account_id bigint);
				CREATE TABLE public.payments (id bigint PRIMARY KEY, invoice_id bigint);
				ALTER TABLE public.invoices ENABLE ROW LEVEL SECURITY;
				CREATE POLICY eu_only ON public.invoices FOR SELECT USING (account_id IN (SELECT id FROM public.accounts WHERE region = 'eu'))`,
			files: schema.SchemaFiles{"public": {Files: map[string]string{
				"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);",
				"payments.sql": "CREATE TABLE payments (id bigint PRIMARY KEY, invoice_id bigint REFERENCES invoices (id));",
			}}},
			table: "accounts",
			want:  `statement for table "accounts" is refused: it drops a column that row security policy "eu_only" ON "public"."invoices" reads; first change the policy outside SchemaBot so it no longer reads the column, then plan again`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dsn, db := testutil.StartSharedPostgres(t, "undeclared_policy")
			_, err := db.ExecContext(t.Context(), tt.live)
			require.NoError(t, err)

			result, err := New().Plan(t.Context(), &engine.PlanRequest{
				Database:    "app",
				SchemaFiles: tt.files,
				Credentials: &engine.Credentials{DSN: dsn},
			})
			require.NoError(t, err)
			var reasons []string
			for _, change := range result.Changes {
				for _, tc := range change.TableChanges {
					if tc.Table == tt.table {
						assert.Equal(t, engine.ExecutionModeBlocked, tc.ExecutionMode)
						reasons = append(reasons, tc.ModeReason)
					}
				}
			}
			assert.Equal(t, []string{tt.want}, reasons)
		})
	}
}
