package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
)

// The CLI says the same thing the PR comment does about a namespace whose
// schema directory is gone, with the file name and the marker line quoted.
func TestWriteExemptTablesUnmanagedNamespaceNamesBothWaysForward(t *testing.T) {
	output := captureStdout(t, func() {
		WriteExemptTables([]*apitypes.ExemptTablesResponse{{
			Namespace: "ns85",
			Tables:    []string{"t85", "t86"},
			Reason:    engine.ExemptReasonUnmanagedNamespace,
		}}, "staging")
	})

	assert.Contains(t, output, "Tables in ns85 are no longer managed by SchemaBot (no schema directory): t85, t86\n")
	assert.Contains(t, output, "   Restore \"ns85/\" to keep managing them, or keep it with only a \"schema.sql\" holding \"-- This namespace is empty. Add CREATE TABLE declarations here.\" to plan their drop.\n")
}
