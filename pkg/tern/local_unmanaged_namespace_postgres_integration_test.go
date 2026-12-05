//go:build integration

package tern

import (
	"log/slog"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// Namespace ns85 was applied, and its directory is then deleted together with
// its file. The plan for the remaining files has no changes, and says that
// ns85's tables are no longer managed instead of reading as a clean verdict
// over a namespace it stopped looking at. Namespace ns86 was planned but never
// applied, so its directory going away is disclosed the same way. Legacy was
// never part of any plan or apply, so its tables are the target's own and
// draw no notice. A namespace the configuration ignores or leaves unselected
// is silent. Keeping ns85's directory with only the empty-namespace marker
// plans the drop of its tables as an unsafe change and shows no notice, since
// the schema files again declare the namespace.
func TestLocalClientPostgresPlanDisclosesNamespaceWhoseDirectoryIsGone(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const database = "unmanaged_namespace"
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	for _, statement := range []string{
		`CREATE SCHEMA ns85`,
		`CREATE SCHEMA ns86`,
		`CREATE SCHEMA keep`,
		`CREATE SCHEMA legacy`,
		`CREATE TABLE keep.k (id bigint PRIMARY KEY)`,
		`CREATE TABLE ns86.t86 (id bigint PRIMARY KEY)`,
		`CREATE TABLE legacy.old_orders (id bigint PRIMARY KEY)`,
	} {
		_, err := targetDB.ExecContext(t.Context(), statement)
		require.NoError(t, err, statement)
	}

	stor := createStorage(t, storageDSN)
	defer utils.CloseAndLog(stor)
	client, err := NewLocalClient(LocalConfig{
		Database:  database,
		Type:      storage.DatabaseTypePostgres,
		TargetDSN: targetDSN,
	}, stor, slog.Default())
	require.NoError(t, err)
	defer utils.CloseAndLog(client)

	const keepFile = `CREATE TABLE k (id bigint PRIMARY KEY);`
	keep := &ternv1.SchemaFiles{Files: map[string]string{"k.sql": keepFile}}
	// ignored is the config's ignore_namespaces. A caller removes an ignored
	// namespace's directory before it plans and names the namespace in
	// IgnoredNamespaces only when it removed one, so a namespace whose directory
	// is already gone reaches the plan through IgnoreNamespaces alone, as the CLI
	// and the pull request path send it.
	planSelecting := func(files map[string]*ternv1.SchemaFiles, ignored, unselected, selected []string) *ternv1.PlanResponse {
		t.Helper()
		resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{
			Database:             database,
			Type:                 storage.DatabaseTypePostgres,
			Environment:          localClientTestEnvironment,
			SchemaFiles:          files,
			IgnoreNamespaces:     ignored,
			UnselectedNamespaces: unselected,
			SelectedNamespaces:   selected,
		})
		require.NoError(t, err)
		return resp
	}
	plan := func(files map[string]*ternv1.SchemaFiles, ignored, unselected []string) *ternv1.PlanResponse {
		t.Helper()
		return planSelecting(files, ignored, unselected, nil)
	}
	unmanaged := func(resp *ternv1.PlanResponse) map[string][]string {
		groups := map[string][]string{}
		for _, group := range resp.GetExemptTables() {
			if group.GetReason() == engine.ExemptReasonUnmanagedNamespace {
				groups[group.GetNamespace()] = group.GetTables()
			}
		}
		return groups
	}

	// ns85 is planned and applied.
	create := plan(map[string]*ternv1.SchemaFiles{
		"keep": keep,
		"ns85": {Files: map[string]string{"t85.sql": `CREATE TABLE t85 (id bigint PRIMARY KEY);`}},
	}, nil, nil)
	require.Len(t, create.Changes, 1)
	require.Equal(t, "ns85", create.Changes[0].GetNamespace())
	applyResponse, err := client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:      create.PlanId,
		Environment: localClientTestEnvironment,
		DdlChanges:  create.Changes[0].TableChanges,
	})
	require.NoError(t, err)
	require.True(t, applyResponse.Accepted, applyResponse.ErrorMessage)
	driveQueuedApply(t, stor, client, applyResponse.ApplyId)
	apply, err := stor.Applies().GetByApplyIdentifier(t.Context(), applyResponse.ApplyId)
	require.NoError(t, err)
	require.NotNil(t, apply)
	require.Equal(t, state.Apply.Completed, apply.State, apply.ErrorMessage)

	// ns86 is planned against a live table that differs from its file, and
	// never applied.
	planned := plan(map[string]*ternv1.SchemaFiles{
		"keep": keep,
		"ns86": {Files: map[string]string{"t86.sql": `CREATE TABLE t86 (id bigint PRIMARY KEY, note text);`}},
	}, nil, nil)
	require.Len(t, planned.Changes, 1)
	require.Equal(t, "ns86", planned.Changes[0].GetNamespace())

	// Both directories are gone: no change is planned, and both namespaces are
	// disclosed with their live tables. Legacy, which no plan or apply ever
	// addressed, is not.
	gone := plan(map[string]*ternv1.SchemaFiles{"keep": keep}, nil, nil)
	assert.Empty(t, gone.Changes, "a namespace with no directory plans no drop")
	assert.Equal(t, map[string][]string{"ns85": {"t85"}, "ns86": {"t86"}}, unmanaged(gone))

	// The configuration says to leave a namespace alone, so there is nothing to disclose.
	silent := plan(map[string]*ternv1.SchemaFiles{"keep": keep}, []string{"ns85"}, []string{"ns86"})
	assert.Empty(t, silent.Changes)
	assert.Empty(t, unmanaged(silent), "a namespace the config ignores, or a targets entry leaves unselected, draws no notice whether or not its directory exists")
	assert.Equal(t, []string{"ns85"}, silent.GetIgnoredManagedNamespaces(),
		"the plan reports the entry that kept a managed namespace out, and not the unselected one")

	// An entry that names nothing SchemaBot managed excluded nothing, so the
	// plan does not report it and a caller still warns about it.
	typo := plan(map[string]*ternv1.SchemaFiles{"keep": keep}, []string{"ns85", "typo"}, nil)
	assert.Equal(t, []string{"ns85"}, typo.GetIgnoredManagedNamespaces())
	assert.Equal(t, map[string][]string{"ns86": {"t86"}}, unmanaged(typo))

	// A targets entry that selects namespaces leaves the others to another
	// target, whether or not their directories exist: only a selected namespace
	// whose directory is gone is disclosed.
	selected := planSelecting(map[string]*ternv1.SchemaFiles{"keep": keep}, nil, nil, []string{"keep", "ns86"})
	assert.Empty(t, selected.Changes)
	assert.Equal(t, map[string][]string{"ns86": {"t86"}}, unmanaged(selected))

	// ns85 keeps its directory, holding only the empty-namespace marker.
	grouped, _, err := schema.GroupFilesByNamespace(map[string]string{
		"keep/k.sql":      keepFile,
		"ns85/schema.sql": schema.EmptyNamespaceDeclaration,
	}, "ignored", localClientTestEnvironment, nil)
	require.NoError(t, err)
	require.Empty(t, grouped["ns85"].Files)
	files := map[string]*ternv1.SchemaFiles{}
	for namespace, declared := range grouped {
		files[namespace] = &ternv1.SchemaFiles{Files: declared.Files}
	}
	dropped := plan(files, nil, []string{"ns86"})
	require.Len(t, dropped.Changes, 1)
	require.Equal(t, "ns85", dropped.Changes[0].GetNamespace())
	require.Len(t, dropped.Changes[0].TableChanges, 1)
	drop := dropped.Changes[0].TableChanges[0]
	assert.Equal(t, "t85", drop.GetTableName())
	assert.Contains(t, drop.GetDdl(), "DROP TABLE")
	assert.True(t, drop.GetIsUnsafe(), "a drop needs the usual confirmation")
	assert.Empty(t, unmanaged(dropped), "a namespace whose directory is kept is declared, not disclosed")
}
