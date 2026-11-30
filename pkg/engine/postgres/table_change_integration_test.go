//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/testutil"
)

// A pull request edits orders.sql and is approved; the default branch then
// edits the same file and the PR is rebased, so the head's file combines both
// edits. The target runs all four versions and keeps the approval only when
// every statement the head runs from its base is one the approved commit runs
// from its own, in the same order. Running the files leaves nothing behind on
// the target.
func TestEngineCompareSchemaFileChange(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "compare_test")
	eng := NewForTarget(0, 0, "compare_test", &engine.Credentials{DSN: dsn})
	orders := func(body string) string { return "CREATE TABLE orders (" + body + ");" }

	tests := []struct {
		name                                   string
		approvedBase, approved, headBase, head string
		wantSame                               bool
		wantReason                             string
	}{
		{
			name:         "a column the default branch added beside the PR's column",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint NOT NULL DEFAULT 0"),
			head:         orders("id bigint PRIMARY KEY, total bigint NOT NULL DEFAULT 0, note text"),
			wantSame:     true,
		},
		{
			name:         "a check and an index the default branch added beside the PR's column",
			approvedBase: orders("id bigint PRIMARY KEY, total bigint"),
			approved:     orders("id bigint PRIMARY KEY, total bigint, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint, CONSTRAINT total_positive CHECK (total > 0)") + "\nCREATE INDEX orders_total_idx ON orders (total);",
			head:         orders("id bigint PRIMARY KEY, total bigint, note text, CONSTRAINT total_positive CHECK (total > 0)") + "\nCREATE INDEX orders_total_idx ON orders (total);",
			wantSame:     true,
		},
		{
			name:         "a file the PR reformatted on an unchanged base",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     "create table orders (\n  id bigint primary key,\n  note text\n);",
			headBase:     orders("id bigint PRIMARY KEY"),
			head:         orders("id bigint PRIMARY KEY, note text"),
			wantSame:     true,
		},
		{
			name:         "a column the default branch made NOT NULL and the PR widened",
			approvedBase: orders("id bigint PRIMARY KEY, total integer"),
			approved:     orders("id bigint PRIMARY KEY, total bigint"),
			headBase:     orders("id bigint PRIMARY KEY, total integer NOT NULL"),
			head:         orders("id bigint PRIMARY KEY, total bigint NOT NULL"),
			wantSame:     true,
		},
		{
			name:         "a head that drops the column the default branch added",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint"),
			head:         orders("id bigint PRIMARY KEY, note text"),
			wantReason:   "DROP COLUMN \\\"total\\\"",
		},
		{
			name:         "a head that declares the PR's column differently",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint"),
			head:         orders("id bigint PRIMARY KEY, total bigint, note varchar(10)"),
			wantReason:   "ADD COLUMN \\\"note\\\" character varying(10)",
		},
		{
			// The diff does not act on this clause, so the head runs only the
			// approved ADD COLUMN.
			name:         "a tablespace the head adds beyond the PR's edit",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint"),
			head:         "CREATE TABLE orders (id bigint PRIMARY KEY, total bigint, note text) TABLESPACE pg_default;",
			wantSame:     true,
		},
		{
			// The storage mode is part of the column the head adds, so the
			// head runs a statement the approval did not cover.
			name:         "a column storage mode the head adds to the PR's column",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint"),
			head:         orders("id bigint PRIMARY KEY, total bigint, note text STORAGE EXTERNAL"),
			wantReason:   "text STORAGE EXTERNAL",
		},
		{
			name:         "index storage parameters the head changes on the default branch's index",
			approvedBase: orders("id bigint PRIMARY KEY, total bigint"),
			approved:     orders("id bigint PRIMARY KEY, total bigint, note text"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint") + "\nCREATE INDEX orders_total_idx ON orders (total);",
			head:         orders("id bigint PRIMARY KEY, total bigint, note text") + "\nCREATE INDEX orders_total_idx ON orders (total) WITH (fillfactor = 50);",
			wantReason:   "DROP INDEX \\\"public\\\".\\\"orders_total_idx\\\"",
		},
		{
			name:         "unnamed checks the PR and the default branch both add, which PostgreSQL names by position",
			approvedBase: orders("id bigint PRIMARY KEY, total bigint"),
			approved:     orders("id bigint PRIMARY KEY, total bigint, CHECK (total > 0)"),
			headBase:     orders("id bigint PRIMARY KEY, total bigint, CHECK (total < 1000000)"),
			head:         orders("id bigint PRIMARY KEY, total bigint, CHECK (total < 1000000), CHECK (total > 0)"),
			wantReason:   "table orders: the approved commit generates",
		},
		{
			name:         "a head that reorders two columns the PR changed",
			approvedBase: orders("id bigint PRIMARY KEY, x integer, y integer"),
			approved:     orders("id bigint PRIMARY KEY, x bigint, y bigint"),
			headBase:     orders("id bigint PRIMARY KEY, x integer, y integer, note text"),
			head:         orders("id bigint PRIMARY KEY, y bigint, x bigint, note text"),
			wantReason:   "table orders: the approved commit generates",
		},
		{
			// The author drops the approved index without a rebase, so the
			// head runs only part of what the reviewer approved.
			name:         "a head on the same base that drops the approved index",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text") + "\nCREATE INDEX orders_note_idx ON orders (note);",
			headBase:     orders("id bigint PRIMARY KEY"),
			head:         orders("id bigint PRIMARY KEY, note text"),
			wantReason:   "and the head's base already runs []",
		},
		{
			// A stacked PR below this one merged the note column with another
			// type, so the head runs only the approved index.
			name:         "a head whose base already added the PR's column with another type",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text") + "\nCREATE INDEX orders_note_idx ON orders (note);",
			headBase:     orders("id bigint PRIMARY KEY, note varchar(10)"),
			head:         orders("id bigint PRIMARY KEY, note varchar(10)") + "\nCREATE INDEX orders_note_idx ON orders (note);",
			wantSame:     true,
		},
		{
			name:         "a file that declares another table at the head",
			approvedBase: orders("id bigint PRIMARY KEY"),
			approved:     orders("id bigint PRIMARY KEY, note text"),
			headBase:     orders("id bigint PRIMARY KEY"),
			head:         "CREATE TABLE invoices (id bigint PRIMARY KEY, note text);",
			wantReason:   "the file declares table orders at the approved commit's base but invoices at the head",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := eng.CompareSchemaFileChange(t.Context(), &ternv1.CompareSchemaFileChangeRequest{
				Database: "compare_test", Type: "postgres", Environment: "test",
				ApprovedBase: tt.approvedBase, Approved: tt.approved, HeadBase: tt.headBase, Head: tt.head,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantSame, resp.GetSame())
			if tt.wantSame {
				assert.Empty(t, resp.GetReason())
			} else {
				assert.Contains(t, resp.GetReason(), tt.wantReason)
			}
		})
	}

	var tables int
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE c.relname IN ('orders', 'invoices') AND n.nspname NOT IN ('pg_catalog', 'information_schema')`).Scan(&tables))
	assert.Zero(t, tables, "running the files on the target leaves no table behind")
}

// A file the comparison cannot run proves nothing, so it is an error rather
// than a verdict, and the review gate treats the file as changed.
func TestEngineCompareSchemaFileChangeRejectsFilesItCannotRun(t *testing.T) {
	dsn, _ := testutil.StartSharedPostgres(t, "compare_reject_test")
	eng := NewForTarget(0, 0, "compare_reject_test", &engine.Credentials{DSN: dsn})
	base := "CREATE TABLE orders (id bigint PRIMARY KEY);"
	approved := "CREATE TABLE orders (id bigint PRIMARY KEY, note text);"

	tests := []struct {
		name string
		// approvedBase and headBase default to the shared base; approved
		// defaults to the file with the PR's column. A case that must reach
		// the target with matching files sets approved to its head, and a
		// case whose uncomparable property sits on one base sets that base.
		approvedBase, headBase string
		approved               string
		head                   string
		wantErr                string
	}{
		{
			name:    "a file that does not parse",
			head:    "CREATE TABLE orders (id bigint PRIMARY KEY,",
			wantErr: "read the file at the head",
		},
		{
			name:    "a file with row security",
			head:    approved + "\nALTER TABLE orders ENABLE ROW LEVEL SECURITY;\nCREATE POLICY orders_read ON orders FOR SELECT USING (true);",
			wantErr: "row security",
		},
		{
			name:    "a file with a foreign key",
			head:    "CREATE TABLE orders (id bigint PRIMARY KEY, note text, customer_id bigint REFERENCES customers (id));",
			wantErr: "table orders declares foreign keys to customers, which the comparison does not cover",
		},
		{
			name:    "a table property the diff cannot change",
			head:    "CREATE UNLOGGED TABLE orders (id bigint PRIMARY KEY, note text);",
			wantErr: "diff the head against its base: table persistence (unlogged) differs",
		},
		{
			// The diff refuses a storage parameter difference, so the head's
			// statements cannot be derived and the comparison proves nothing.
			name:    "a storage parameter the head adds beyond the PR's edit",
			head:    "CREATE TABLE orders (id bigint PRIMARY KEY, note text) WITH (autovacuum_enabled = false);",
			wantErr: "diff the head against its base: table storage parameters differ",
		},
		{
			// The default branch declared a storage parameter the approved
			// commit's base lacks; the move between the two bases is the diff
			// the comparison cannot derive, even though the head and its base
			// agree on the parameter.
			name:     "a storage parameter the default branch added beside the PR's column",
			headBase: "CREATE TABLE orders (id bigint PRIMARY KEY) WITH (fillfactor = 70);",
			head:     "CREATE TABLE orders (id bigint PRIMARY KEY, note text) WITH (fillfactor = 70);",
			wantErr:  "diff the head's base against the approved commit's base: table storage parameters differ",
		},
		{
			// The diff refuses an identity sequence option difference the
			// same way.
			name:         "identity sequence options the head changes beyond the PR's edit",
			approvedBase: "CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY);",
			approved:     "CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note text);",
			headBase:     "CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY);",
			head:         "CREATE TABLE orders (id bigint GENERATED ALWAYS AS IDENTITY (START WITH 1000) PRIMARY KEY, note text);",
			wantErr:      `diff the head against its base: unsupported schema change: column "id" identity sequence differs`,
		},
		{
			name:     "a file the target rejects",
			approved: "CREATE TABLE orders (id bigint PRIMARY KEY, note no_such_type);",
			head:     "CREATE TABLE orders (id bigint PRIMARY KEY, note no_such_type);",
			wantErr:  "run table orders at the approved commit",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			caseApproved := approved
			if tt.approved != "" {
				caseApproved = tt.approved
			}
			approvedBase, headBase := base, base
			if tt.approvedBase != "" {
				approvedBase = tt.approvedBase
			}
			if tt.headBase != "" {
				headBase = tt.headBase
			}
			resp, err := eng.CompareSchemaFileChange(t.Context(), &ternv1.CompareSchemaFileChangeRequest{
				Database: "compare_reject_test", Type: "postgres", Environment: "test",
				ApprovedBase: approvedBase, Approved: caseApproved, HeadBase: headBase, Head: tt.head,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Nil(t, resp)
		})
	}
}
