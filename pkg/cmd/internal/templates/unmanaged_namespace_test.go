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

// A namespace whose name carries the plan's environment came from a templated
// directory, so the CLI names the namespace rather than a directory that was
// never called that.
func TestWriteExemptTablesUnmanagedNamespaceNamesTheTemplatedDirectory(t *testing.T) {
	output := captureStdout(t, func() {
		WriteExemptTables([]*apitypes.ExemptTablesResponse{{
			Namespace: "nsx_development",
			Tables:    []string{"t85"},
			Reason:    engine.ExemptReasonUnmanagedNamespace,
		}}, "development")
	})

	assert.Contains(t, output, "   Restore the schema directory that declared \"nsx_development\" to keep managing them, or keep it with only a \"schema.sql\" holding \"-- This namespace is empty. Add CREATE TABLE declarations here.\" to plan their drop.\n")
	assert.NotContains(t, output, "nsx_development/")
}
