package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// A plan names the database it was made for and that database's type, so a
// client renders the plan's statements in the database's own dialect (UX-14).
func TestHandlePlan_NamesTheDatabaseAndItsType(t *testing.T) {
	client := &mockTernClient{isRemote: true, planResp: &ternv1.PlanResponse{PlanId: "plan-orders", Engine: ternv1.Engine_ENGINE_SPIRIT}}
	svc := New(&mockStorageWithPlanLookup{plans: &recordingPlanStore{}}, singleTargetServerConfig(), map[string]tern.Client{
		DefaultDeployment + "/production": client,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	body, err := json.Marshal(apitypes.PlanRequest{
		Database: "orders", Environment: "production", Type: storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*apitypes.SchemaFiles{"orders": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}}},
	})
	require.NoError(t, err)

	w := serveNarrowing(t, svc, "/api/plan", string(body))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp apitypes.PlanResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "orders", resp.Database)
	assert.Equal(t, storage.DatabaseTypeMySQL, resp.DatabaseType)
}
