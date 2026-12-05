package postgres

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// countingCatalog serves a fixed catalog and records which schemas had their
// tables listed.
type countingCatalog struct {
	populated []string
	tables    map[string][]string
	listed    []string
}

func (c *countingCatalog) PopulatedNamespaces(context.Context) ([]string, error) {
	return c.populated, nil
}

func (c *countingCatalog) DeclarableTables(_ context.Context, namespace string) ([]string, error) {
	c.listed = append(c.listed, namespace)
	return c.tables[namespace], nil
}

// A populated schema no schema file declares is looked up in the history, and
// only one SchemaBot managed has its tables listed: a schema per tenant that
// SchemaBot never managed costs no query beyond the one catalog read. Declared
// schemas, reserved ones, and managed ones with nothing a plan could drop
// leave no disclosure.
func TestUnmanagedNamespaceExemptionsListTablesOnlyOfManagedNamespaces(t *testing.T) {
	catalog := &countingCatalog{
		populated: []string{"declared", "information_schema", "legacy", "ns85", "tenant_1", "tenant_2", "archived_only"},
		tables: map[string][]string{
			"ns85":          {"t85", "t86"},
			"archived_only": {"events_archive_2025"},
			"legacy":        {"old_orders"},
		},
	}
	var asked [][]string
	managedNamespaces := map[string]bool{"ns85": true, "archived_only": true}
	req := &engine.PlanRequest{
		Database:    "app",
		SchemaFiles: schema.SchemaFiles{"declared": {Files: map[string]string{}}},
		NamespacesManaged: func(_ context.Context, namespaces []string) ([]string, error) {
			asked = append(asked, namespaces)
			var managed []string
			for _, namespace := range namespaces {
				if managedNamespaces[namespace] {
					managed = append(managed, namespace)
				}
			}
			return managed, nil
		},
	}

	exemptions, err := unmanagedNamespaceExemptions(t.Context(), catalog, req, engine.IgnoredTables{})
	require.NoError(t, err)

	require.Len(t, exemptions, 1)
	assert.Equal(t, "ns85", exemptions[0].Namespace)
	assert.Equal(t, []string{"t85", "t86"}, exemptions[0].Tables)
	assert.Equal(t, engine.ExemptReasonUnmanagedNamespace, exemptions[0].Reason)
	assert.Equal(t, [][]string{{"legacy", "ns85", "tenant_1", "tenant_2", "archived_only"}}, asked,
		"the history is asked once, about every undeclared, non-reserved, populated schema")
	assert.Equal(t, []string{"ns85", "archived_only"}, catalog.listed,
		"a schema SchemaBot never managed never reaches the table listing")
}

// A plan with no history to read discloses nothing and reads nothing.
func TestUnmanagedNamespaceExemptionsWithoutHistoryReadNothing(t *testing.T) {
	catalog := &countingCatalog{populated: []string{"ns85"}}

	exemptions, err := unmanagedNamespaceExemptions(t.Context(), catalog, &engine.PlanRequest{Database: "app"}, engine.IgnoredTables{})
	require.NoError(t, err)

	assert.Empty(t, exemptions)
	assert.Empty(t, catalog.listed)
}
