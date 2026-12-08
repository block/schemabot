package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// An operator restores a copy by the drop ID the list showed with only -e, or
// by its table name with -d. A table name without -d is refused before any
// request, since only an ID can find its own database.
func TestPendingDropsRestoreRequest(t *testing.T) {
	req, err := (&PendingDropsRestoreCmd{Copy: "drop-3e9b0c7d21a4f586", Environment: "staging"}).request()
	require.NoError(t, err)
	assert.Equal(t, apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: "drop-3e9b0c7d21a4f586"}, req)

	req, err = (&PendingDropsRestoreCmd{Copy: "drop-3e9b0c7d21a4f586", Database: "shop", Environment: "staging"}).request()
	require.NoError(t, err)
	assert.Equal(t, apitypes.PendingDropRestoreRequest{Database: "shop", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586"}, req)

	req, err = (&PendingDropsRestoreCmd{Copy: "20261208143022123_users", Database: "shop", Environment: "staging"}).request()
	require.NoError(t, err)
	assert.Equal(t, apitypes.PendingDropRestoreRequest{Database: "shop", Environment: "staging", Table: "20261208143022123_users"}, req)

	_, err = (&PendingDropsRestoreCmd{Copy: "20261208143022123_users", Environment: "staging"}).request()
	require.EqualError(t, err, "restoring by table name needs -d <database>; pass the copy's drop ID to restore without it")
}
