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

// RestorePendingDrop renames a quarantined table of database's environment back
// to the table it was dropped from.
func RestorePendingDrop(endpoint, database, environment, table string) (*apitypes.PendingDropRestoreResponse, error) {
	if database == "" || environment == "" || table == "" {
		return nil, fmt.Errorf("database, environment, and table are required")
	}
	var result apitypes.PendingDropRestoreResponse
	req := apitypes.PendingDropRestoreRequest{Database: database, Environment: environment, Table: table}
	if err := doPostInto(endpoint, "/api/pending-drops/restore", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}
