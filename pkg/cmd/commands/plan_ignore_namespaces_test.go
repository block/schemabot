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
// kept out of it, so both are listed as excluded and neither entry is reported
// as matching nothing, while a typo that keeps nothing out still is.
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

	assert.Contains(t, out, "Namespaces excluded by ignore_namespaces: ns85, nsx_staging", out)
	assert.NotContains(t, out, `entry "ns85"`, out)
	assert.NotContains(t, out, `entry "nsx_staging"`, out)
	assert.Contains(t, out, `ignore_namespaces entry "ns58" matched no namespace and excluded nothing`, out)
}

// A plan from a data plane that does not report the namespaces it kept out
// leaves the disclosure as the schema directories alone decide it. A
// namespace retired on a rollout member other than the primary is excluded
// as much as one retired on the primary.
func TestIgnoreNamespacesDisclosure(t *testing.T) {
	configured := []string{"ns85", "keep"}
	for name, tc := range map[string]struct {
		plan          *apitypes.PlanResponse
		wantExcluded  []string
		wantUnmatched []string
	}{
		"no plan":                  {plan: nil, wantExcluded: []string{"keep"}, wantUnmatched: []string{"ns85"}},
		"a plan without the field": {plan: &apitypes.PlanResponse{}, wantExcluded: []string{"keep"}, wantUnmatched: []string{"ns85"}},
		"retired on the primary": {
			plan:         &apitypes.PlanResponse{IgnoredManagedNamespaces: []string{"ns85"}},
			wantExcluded: []string{"keep", "ns85"},
		},
		"retired on another member": {
			plan:         &apitypes.PlanResponse{Rollout: &apitypes.PlanRolloutResponse{IgnoredManagedNamespaces: []string{"ns85"}}},
			wantExcluded: []string{"keep", "ns85"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			excluded, unmatched := ignoreNamespacesDisclosure(configured, "staging", []string{"keep"}, tc.plan)
			assert.Equal(t, tc.wantExcluded, excluded)
			assert.Equal(t, tc.wantUnmatched, unmatched)
		})
	}
}
