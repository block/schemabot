package tern

import (
	"context"
	"log/slog"
	"slices"
	"testing"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// exemptTablesEngine plans one namespace at a time, reporting the live tables
// the test recorded as exempt for the namespace it was asked about. A test that
// wants the plan to propose DDL sets changes; otherwise the target is clean.
// Only Plan is exercised.
type exemptTablesEngine struct {
	engine.Engine
	exempt  map[string][]*engine.ExemptTables
	changes []engine.SchemaChange
	// unmatched is the drop_tables entries each namespace reports naming no
	// live table.
	unmatched map[string][]string
	// lint is the lint findings each namespace's plan raises.
	lint map[string][]engine.LintViolation
	// ignoredManaged is the namespaces the plan reports ignore_namespaces
	// kept out while SchemaBot managed them.
	ignoredManaged []string
}

func (e exemptTablesEngine) Name() string { return "postgres" }

func (e exemptTablesEngine) Plan(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
	return &engine.PlanResult{
		PlanID:              "plan-" + req.Database,
		NoChanges:           len(e.changes) == 0,
		Changes:             e.changes,
		ExemptTables:        e.exempt[req.Database],
		UnmatchedDropTables: e.unmatched[req.Database],
		LintViolations:      e.lint[req.Database],
		// The plan's own slice is canonicalized in place, so each plan gets
		// a copy.
		IgnoredManagedNamespaces: slices.Clone(e.ignoredManaged),
	}, nil
}

func archiveExempt(namespace string, tables ...string) *engine.ExemptTables {
	return &engine.ExemptTables{Namespace: namespace, Tables: tables, Reason: "archive naming"}
}

func exemptTablesClient(store *fakePlanStore, eng exemptTablesEngine) *LocalClient {
	return &LocalClient{
		config:         LocalConfig{Database: "app", Type: storage.DatabaseTypePostgres},
		storage:        &fakePlanStorage{plans: store},
		logger:         slog.Default(),
		postgresEngine: eng,
	}
}

func appSchemaFiles() map[string]*ternv1.SchemaFiles {
	return map[string]*ternv1.SchemaFiles{"app": {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id bigint)"}}}
}

func assertExemptGroup(t *testing.T, got *ternv1.ExemptTables, namespace string, tables ...string) {
	t.Helper()
	assert.Equal(t, namespace, got.Namespace)
	assert.Equal(t, tables, got.Tables)
	assert.Equal(t, "archive naming", got.Reason)
}

// TestPlanWithNoChangesDisclosesExemptTables verifies a plan that proposes no
// DDL still carries the exempt-table disclosure to the control plane. A clean
// plan skips storage, and that is exactly the plan where a reviewer needs to
// see that an undeclared table was exempted rather than overlooked.
func TestPlanWithNoChangesDisclosesExemptTables(t *testing.T) {
	store := &fakePlanStore{createErr: assert.AnError}
	client := exemptTablesClient(store, exemptTablesEngine{
		exempt: map[string][]*engine.ExemptTables{"app": {archiveExempt("app", "orders_archive_2024")}},
	})

	resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles()})
	require.NoError(t, err)

	assert.Nil(t, store.created, "a plan with no changes is not stored")
	assert.Equal(t, "plan-app", resp.PlanId)
	require.Len(t, resp.ExemptTables, 1)
	assertExemptGroup(t, resp.ExemptTables[0], "app", "orders_archive_2024")
}

// A plan with nothing to run still returns its lint findings, so a file that
// only drops an enum label, which stays on the type, warns the reviewer
// instead of reading as a plan that matches the file.
func TestPlanWithNoChangesCarriesLintFindings(t *testing.T) {
	store := &fakePlanStore{createErr: assert.AnError}
	client := exemptTablesClient(store, exemptTablesEngine{
		lint: map[string][]engine.LintViolation{"app": {{
			Table:    "order_status",
			Linter:   "enum_label_kept",
			Severity: "warning",
			Message:  `PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type "order_status"`,
		}}},
	})

	resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles()})
	require.NoError(t, err)

	assert.Nil(t, store.created, "a plan with no changes is not stored")
	require.Len(t, resp.LintViolations, 1)
	assert.Equal(t, "order_status", resp.LintViolations[0].Table)
	assert.Equal(t, "enum_label_kept", resp.LintViolations[0].Linter)
	assert.Equal(t, "warning", resp.LintViolations[0].Severity)
	assert.Equal(t, `PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type "order_status"`, resp.LintViolations[0].Message)
}

// TestPlanWithChangesDisclosesExemptTables verifies the disclosure also rides
// the stored-plan response, next to the DDL it qualifies: a plan that both
// proposes a change and exempted a live table tells the reviewer about both.
func TestPlanWithChangesDisclosesExemptTables(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 7}
	client := exemptTablesClient(store, exemptTablesEngine{
		exempt:  map[string][]*engine.ExemptTables{"app": {archiveExempt("app", "orders_archive_2024", "events_archive_2025_01")}},
		changes: []engine.SchemaChange{{Namespace: "app", TableChanges: alterUsersEmail()}},
	})

	resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles()})
	require.NoError(t, err)

	require.NotNil(t, store.created, "a plan with changes is stored")
	require.Len(t, resp.Changes, 1)
	require.Len(t, resp.ExemptTables, 1)
	assertExemptGroup(t, resp.ExemptTables[0], "app", "orders_archive_2024", "events_archive_2025_01")
}

// A deployment that plans locally stores the plan, and the stored row is where
// every later re-plan of it — a rollback, a resume, the drift check a dispatch
// to another deployment runs — reads its exclusions back. The row records the
// whole config the plan was planned under rather than the subset that matched a
// live table here: an entry that withheld nothing on this target still names a
// table a member holds, and a member re-planning without it proposes dropping
// that table and then refuses an apply of the plan it was handed. The
// drop_tables config is recorded whole for the same reason, so a member's
// re-plan proposes the drops the reviewed plan carries.
func TestPlanRecordsTheWholeIgnoreAndDropTablesConfigItWasPlannedUnder(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 12}
	client := exemptTablesClient(store, exemptTablesEngine{
		exempt: map[string][]*engine.ExemptTables{"app": {{
			Namespace: "app",
			Tables:    []string{"legacy_audit"},
			Reason:    engine.ExemptReasonIgnoreTables,
		}}},
		changes: []engine.SchemaChange{{Namespace: "app", TableChanges: alterUsersEmail()}},
	})

	_, err := client.Plan(t.Context(), &ternv1.PlanRequest{
		SchemaFiles:  appSchemaFiles(),
		IgnoreTables: []string{"legacy_audit", "reporting_snapshots"},
		DropTables:   []string{"_users_old", "_orders_old"},
	})
	require.NoError(t, err)

	require.NotNil(t, store.created)
	assert.Equal(t, []string{"legacy_audit", "reporting_snapshots"}, store.created.IgnoreTables(),
		"the entry that matched no live table here is recorded too: a member that holds it must still withhold it")
	assert.Equal(t, []string{"_orders_old", "_users_old"}, store.created.DropTables(),
		"every drop_tables entry is recorded, whether or not it named a live table here")
}

// TestPlanMySQLNamespacesKeepsEveryNamespacesExemptTables verifies a
// multi-namespace plan carries each namespace's exempt tables, in namespace
// order, rather than only the first namespace's. Each namespace is planned on
// its own, so a group dropped here is a live table the reviewer is never told
// the verdict skipped.
func TestPlanMySQLNamespacesKeepsEveryNamespacesExemptTables(t *testing.T) {
	client := &LocalClient{config: LocalConfig{
		Database:  "commerce",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "root:pass@tcp(127.0.0.1:3306)/commerce",
	}}
	eng := exemptTablesEngine{exempt: map[string][]*engine.ExemptTables{
		"orders":   {archiveExempt("orders", "line_items_archive_2024")},
		"payments": {archiveExempt("payments", "charges_archive_2023", "charges_archive_2024")},
	}}

	result, err := client.planMySQLNamespacesWithEngine(t.Context(), eng, &ternv1.PlanRequest{}, schema.SchemaFiles{
		"payments": {Files: map[string]string{"charges.sql": "CREATE TABLE `charges` (`id` int)"}},
		"orders":   {Files: map[string]string{"line_items.sql": "CREATE TABLE `line_items` (`id` int)"}},
	})
	require.NoError(t, err)

	require.Len(t, result.ExemptTables, 2, "every namespace that exempted a table is disclosed")
	assert.Equal(t, archiveExempt("orders", "line_items_archive_2024"), result.ExemptTables[0])
	assert.Equal(t, archiveExempt("payments", "charges_archive_2023", "charges_archive_2024"), result.ExemptTables[1])
}

// A multi-namespace plan tags each lint finding with the namespace that
// raised it. A linter compares tables only within one namespace, so the plan
// comment and the CLI need the tag to keep two namespaces' findings about
// same-named tables apart.
func TestPlanMySQLNamespacesTagsEachLintFindingWithItsNamespace(t *testing.T) {
	client := &LocalClient{config: LocalConfig{
		Database:  "commerce",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "root:pass@tcp(127.0.0.1:3306)/commerce",
	}}
	finding := engine.LintViolation{Table: "users", Column: "email", Linter: "type_pedantic", Message: `Column "email" in table "users" uses collation "utf8mb4_bin"`, Severity: "warning"}
	eng := exemptTablesEngine{lint: map[string][]engine.LintViolation{
		"orders":   {finding},
		"payments": {finding},
	}}

	result, err := client.planMySQLNamespacesWithEngine(t.Context(), eng, &ternv1.PlanRequest{}, schema.SchemaFiles{
		"payments": {Files: map[string]string{"users.sql": "CREATE TABLE `users` (`id` int)"}},
		"orders":   {Files: map[string]string{"users.sql": "CREATE TABLE `users` (`id` int)"}},
	})
	require.NoError(t, err)

	require.Len(t, result.LintViolations, 2, "each namespace's finding is kept")
	assert.Equal(t, "orders", result.LintViolations[0].Namespace)
	assert.Equal(t, "users", result.LintViolations[0].Table)
	assert.Equal(t, "payments", result.LintViolations[1].Namespace)
	assert.Equal(t, "users", result.LintViolations[1].Table)
}

// A drop_tables entry that names no live table plans nothing, so a clean plan
// is where it most needs reporting, and a plan with changes carries it beside
// the DDL. The control plane cannot work it out from the plan, because the
// entry appears nowhere in it.
func TestPlanCarriesUnmatchedDropTables(t *testing.T) {
	cases := map[string]struct {
		store   *fakePlanStore
		changes []engine.SchemaChange
	}{
		"no changes":   {store: &fakePlanStore{createErr: assert.AnError}},
		"with changes": {store: &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 9}, changes: []engine.SchemaChange{{Namespace: "app", TableChanges: alterUsersEmail()}}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client := exemptTablesClient(tc.store, exemptTablesEngine{
				changes:   tc.changes,
				unmatched: map[string][]string{"app": {"_orders_olds"}},
			})

			resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), DropTables: []string{"_users_old", "_orders_olds"}})
			require.NoError(t, err)
			assert.Equal(t, []string{"_orders_olds"}, resp.GetUnmatchedDropTables())
		})
	}
}

// A rollout member's diff reports its own unmatched drop_tables entries, so
// the control plane can tell an entry no member matched from one another
// member still drops a table for.
func TestPlanDiffCarriesUnmatchedDropTables(t *testing.T) {
	client := exemptTablesClient(&fakePlanStore{createErr: assert.AnError}, exemptTablesEngine{
		unmatched: map[string][]string{"app": {"_orders_olds"}},
	})

	resp, err := client.PlanDiff(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), DropTables: []string{"_users_old", "_orders_olds"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"_orders_olds"}, resp.GetUnmatchedDropTables())
}

// A rollout member's diff reports the namespaces ignore_namespaces kept out of
// it that SchemaBot managed on that member, so an entry for a namespace
// retired on a member other than the primary is not reported as excluding
// nothing.
func TestPlanDiffCarriesIgnoredManagedNamespaces(t *testing.T) {
	client := exemptTablesClient(&fakePlanStore{createErr: assert.AnError}, exemptTablesEngine{
		ignoredManaged: []string{"ns85"},
	})

	resp, err := client.PlanDiff(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), IgnoreNamespaces: []string{"ns85"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ns85"}, resp.GetIgnoredManagedNamespaces())
}

// Every MySQL namespace is planned with the whole drop_tables list, so an
// entry that names a table in one namespace's database plans a drop there and
// is not reported, even though the other namespaces find no such table. Only
// an entry no namespace matched is reported, in the order the config lists it.
func TestPlanMySQLNamespacesReportsOnlyDropTablesNoNamespaceMatched(t *testing.T) {
	client := &LocalClient{config: LocalConfig{
		Database:  "commerce",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "root:pass@tcp(127.0.0.1:3306)/commerce",
	}}
	eng := exemptTablesEngine{unmatched: map[string][]string{
		"orders":   {"_charges_old", "_typo_old"},
		"payments": {"_line_items_old", "_typo_old"},
	}}

	result, err := client.planMySQLNamespacesWithEngine(t.Context(), eng, &ternv1.PlanRequest{
		DropTables: []string{"_charges_old", "_line_items_old", "_typo_old"},
	}, schema.SchemaFiles{
		"payments": {Files: map[string]string{"charges.sql": "CREATE TABLE `charges` (`id` int)"}},
		"orders":   {Files: map[string]string{"line_items.sql": "CREATE TABLE `line_items` (`id` int)"}},
	})
	require.NoError(t, err)

	assert.Equal(t, []string{"_typo_old"}, result.UnmatchedDropTables)
}
