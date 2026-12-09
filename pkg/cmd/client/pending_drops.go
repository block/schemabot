package client

import (
	"fmt"
	"net/url"

	"github.com/block/schemabot/pkg/apitypes"
)

// ListPendingDrops lists the tables in the pending drops quarantine of every
// server database's environment executes against.
func ListPendingDrops(endpoint, database, environment string) (*apitypes.PendingDropsResponse, error) {
	if database == "" || environment == "" {
		return nil, fmt.Errorf("database and environment are required")
	}
	path := "/api/pending-drops/" + url.PathEscape(database) + "?" + url.Values{"environment": {environment}}.Encode()
	var result apitypes.PendingDropsResponse
	if err := doGetInto(endpoint, path, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// RestorePendingDrop renames a quarantined table back to the table it was
// dropped from. The request names the copy by drop ID, with or without its
// database, or by table name with its database.
func RestorePendingDrop(endpoint string, req apitypes.PendingDropRestoreRequest) (*apitypes.PendingDropRestoreResponse, error) {
	if req.Environment == "" {
		return nil, fmt.Errorf("environment is required")
	}
	if req.Table == "" && req.DropID == "" {
		return nil, fmt.Errorf("a drop ID or table name is required")
	}
	if req.DropID == "" && req.Database == "" {
		return nil, fmt.Errorf("database is required to restore by table name")
	}
	var result apitypes.PendingDropRestoreResponse
	if err := doPostInto(endpoint, "/api/pending-drops/restore", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}
