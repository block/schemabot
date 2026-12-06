package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// An operator retires namespace ns85, deletes its directory, and lists it under
// ignore_namespaces to silence the "no longer managed" notice; an {env} entry
// does the same for nsx_staging. The plan names both as namespaces the entries
// kept out of it, so neither entry is reported as matching nothing, while a
// typo that keeps nothing out still is.
func TestPlanDoesNotReportAnIgnoreEntryThatKeptARetiredNamespaceOut(t *testing.T) {
	setColors(t, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/plan", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(apitypes.PlanResponse{
			PlanID:                   "plan-1",
			Engine:                   "postgres",
			IgnoredManagedNamespaces: []string{"ns85", "nsx_staging"},
		}))
	}))
	defer server.Close()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"),
		[]byte("database: testdb\ntype: postgres\nignore_namespaces:\n  - ns85\n  - nsx_{env}\n  - ns58\n"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "keep"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "keep", "k.sql"), []byte("CREATE TABLE k (id bigint PRIMARY KEY);"), 0o644))

	cmd := PlanCmd{SchemaDir: dir, Environment: "staging"}
	var runErr error
	out := captureStdout(func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })
	require.NoError(t, runErr)

	assert.NotContains(t, out, `entry "ns85"`, out)
	assert.NotContains(t, out, `entry "nsx_staging"`, out)
	assert.Contains(t, out, `ignore_namespaces entry "ns58" matched no namespace and excluded nothing`, out)
}

// A plan from a data plane that does not report the namespaces it kept out
// leaves the warning as the schema directories alone decide it.
func TestUnmatchedIgnoreNamespacesWithoutAPlan(t *testing.T) {
	assert.Equal(t, []string{"ns85"}, unmatchedIgnoreNamespaces([]string{"ns85", "keep"}, "staging", []string{"keep"}, nil))
	assert.Equal(t, []string{"ns85"}, unmatchedIgnoreNamespaces([]string{"ns85", "keep"}, "staging", []string{"keep"}, &apitypes.PlanResponse{}))
	assert.Empty(t, unmatchedIgnoreNamespaces([]string{"ns85", "keep"}, "staging", []string{"keep"}, &apitypes.PlanResponse{IgnoredManagedNamespaces: []string{"ns85"}}))
}
