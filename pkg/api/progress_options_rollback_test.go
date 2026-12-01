package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// A progress response built from a stored rollback carries the rollback
// option on the wire, so the CLI can tell a failed rollback from a failed
// apply and give the recovery that finishes the undo.
func TestProgressResponseFromStorageCarriesRollback(t *testing.T) {
	rollback := &storage.Apply{}
	rollback.SetOptions(storage.ApplyOptions{Rollback: true})
	resp := &apitypes.ProgressResponse{}
	overlayApplyOptions(resp, rollback)

	body, err := json.Marshal(resp)
	require.NoError(t, err)
	var decoded apitypes.ProgressResponse
	require.NoError(t, json.Unmarshal(body, &decoded))
	assert.Equal(t, map[string]string{"rollback": "true"}, decoded.Options)

	apply := &storage.Apply{}
	apply.SetOptions(storage.ApplyOptions{})
	resp = &apitypes.ProgressResponse{}
	overlayApplyOptions(resp, apply)
	assert.Empty(t, resp.Options)
}
