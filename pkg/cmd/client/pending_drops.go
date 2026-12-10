package client

import (
	"context"
	"fmt"
	"net/url"

	"github.com/block/schemabot/pkg/apitypes"
)

// ListPendingDrops lists the tables in the pending drops quarantine of every
// server database's environment executes against. The server connects to
// every target's server before it answers, so the read takes the operator
// budget rather than the default request timeout.
func ListPendingDrops(ctx context.Context, endpoint, database, environment string) (*apitypes.PendingDropsResponse, error) {
	if database == "" || environment == "" {
		return nil, fmt.Errorf("database and environment are required")
	}
	path := "/api/pending-drops/" + url.PathEscape(database) + "?" + url.Values{"environment": {environment}}.Encode()
	var result apitypes.PendingDropsResponse
	if err := doSlowGetIntoCtx(ctx, endpoint, path, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// RestorePendingDrop renames every copy of a drop back to the table it was
// dropped from, on every target of the database whose apply made it.
func RestorePendingDrop(endpoint string, req apitypes.PendingDropRestoreRequest) (*apitypes.PendingDropRestoreResponse, error) {
	if req.Environment == "" {
		return nil, fmt.Errorf("environment is required")
	}
	if req.DropID == "" {
		return nil, fmt.Errorf("a drop ID is required")
	}
	var result apitypes.PendingDropRestoreResponse
	if err := doPostInto(endpoint, "/api/pending-drops/restore", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}
