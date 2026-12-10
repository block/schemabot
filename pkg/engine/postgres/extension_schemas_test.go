package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// The plan records the extension schemas, in search order, on each change,
// and the apply reads back exactly that list. A plan that resolved against
// none records nothing, and reads back as none.
func TestExtensionSchemasRoundTripThroughThePlan(t *testing.T) {
	changes := []engine.TableChange{{Table: "docs"}, {Table: "docs", Metadata: map[string]string{"other": "kept"}}}
	require.NoError(t, recordExtensionSchemas(changes, []string{"extensions", "more"}))
	for _, tc := range changes {
		got, err := plannedExtensionSchemas(tc)
		require.NoError(t, err)
		assert.Equal(t, []string{"extensions", "more"}, got)
	}
	assert.Equal(t, "kept", changes[1].Metadata["other"])

	none := []engine.TableChange{{Table: "docs"}}
	require.NoError(t, recordExtensionSchemas(none, nil))
	assert.Nil(t, none[0].Metadata)
	got, err := plannedExtensionSchemas(none[0])
	require.NoError(t, err)
	assert.Empty(t, got)
}

// An apply whose plan record of the extension schemas is unreadable is
// refused before any work is queued, so the operator re-plans.
func TestApplyAdmissionRefusesAnUnreadableExtensionSchemaRecord(t *testing.T) {
	_, err := validateOptimisticApply(&engine.ApplyRequest{
		Database:    "app",
		Credentials: &engine.Credentials{DSN: "postgres://u:p@localhost/app"},
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table:    "docs",
			DDL:      "CREATE TABLE public.docs (id bigint PRIMARY KEY)",
			Metadata: map[string]string{extensionSchemasMetadataKey: "{"},
		}}}},
	})
	require.Error(t, err)
	assert.Equal(t, `apply PostgreSQL table "docs": the plan's record of its extension schemas is unreadable. Re-plan`, err.Error())
}
