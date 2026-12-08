package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// pendingDropsTernClient answers ListPendingDrops with a fixed response or
// error and records the request it was sent.
type pendingDropsTernClient struct {
	mockTernClient
	resp *ternv1.ListPendingDropsResponse
	err  error
	got  *ternv1.ListPendingDropsRequest
}

func (c *pendingDropsTernClient) ListPendingDrops(_ context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	c.got = req
	return c.resp, c.err
}

func newPendingDropsService(t *testing.T, client tern.Client) *Service {
	t.Helper()
	svc := New(&mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{
					"staging": {Deployment: "dataplane", Target: "shop-eu"},
				},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)
	return svc
}

func getPendingDrops(t *testing.T, svc *Service, path string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	return rec
}

// An operator lists a database's quarantined tables. The request reaches the
// deployment that executes against the environment's target, and each copy
// comes back with when the cleaner drops it under that deployment's retention.
func TestHandlePendingDropsListAnswersFromTheTargetsDeployment(t *testing.T) {
	client := &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{
		QuarantineEnabled: true,
		RetentionSeconds:  int64((72 * time.Hour).Seconds()),
		Cleanup:           ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN,
		Copies: []*ternv1.PendingDropCopy{
			{Table: "20261208143022123_users", QuarantinedAt: "2026-12-08T14:30:22.123Z", SourceSchema: "shop", SourceTable: "users", ApplyIdentifier: "apply_abc", Rows: 12, Bytes: 16384},
			{Table: "hand_made"},
		},
	}}
	rec := getPendingDrops(t, newPendingDropsService(t, client), "/api/pending-drops/shop?environment=staging")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	require.NotNil(t, client.got)
	assert.Equal(t, "shop", client.got.GetDatabase())
	assert.Equal(t, "staging", client.got.GetEnvironment())
	assert.Equal(t, "shop-eu", client.got.GetTarget())
	assert.Equal(t, storage.DatabaseTypeMySQL, client.got.GetType())

	var resp apitypes.PendingDropsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Len(t, resp.Targets, 1)
	target := resp.Targets[0]
	assert.Equal(t, "dataplane", target.Deployment)
	assert.Equal(t, "shop-eu", target.Target)
	assert.True(t, target.QuarantineEnabled)
	assert.Equal(t, apitypes.PendingDropsCleanupDryRun, target.Cleanup)
	require.Len(t, target.Copies, 2)
	assert.Equal(t, apitypes.PendingDropCopy{
		Table: "20261208143022123_users", QuarantinedAt: "2026-12-08T14:30:22.123Z", ExpiresAt: "2026-12-11T14:30:22Z",
		SourceSchema: "shop", SourceTable: "users", ApplyID: "apply_abc", Rows: 12, Bytes: 16384,
	}, target.Copies[0])
	assert.Equal(t, apitypes.PendingDropCopy{Table: "hand_made"}, target.Copies[1], "a copy with no timestamp has no expiry")
}

// Each way a list can fail answers with its own status and an actionable line,
// and none of them echoes the data plane's raw error.
func TestHandlePendingDropsListFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		path     string
		remote   bool
		err      error
		wantCode int
		wantText string
	}{
		"no environment": {path: "/api/pending-drops/shop", wantCode: http.StatusBadRequest, wantText: "environment is required"},
		"unconfigured environment": {
			path: "/api/pending-drops/shop?environment=production", wantCode: http.StatusBadRequest, wantText: "production",
		},
		"no quarantine": {
			path: "/api/pending-drops/shop?environment=staging", err: tern.ErrPendingDropsUnsupported,
			wantCode: http.StatusBadRequest, wantText: "does not quarantine dropped tables, because its engine has no pending drops quarantine.",
		},
		"data plane predates the RPC": {
			path: "/api/pending-drops/shop?environment=staging", err: tern.ErrPendingDropsUnimplemented,
			wantCode: http.StatusNotImplemented, wantText: "Upgrade it and try again.",
		},
		"remote data plane unreachable": {
			path: "/api/pending-drops/shop?environment=staging", remote: true,
			err:      grpcstatus.Error(grpccodes.Unavailable, "dial tcp 10.1.2.3:9090: connection refused"),
			wantCode: http.StatusServiceUnavailable, wantText: apitypes.ErrCodeEngineUnavailable,
		},
		"list fails": {
			path: "/api/pending-drops/shop?environment=staging", err: errors.New("dial tcp 10.1.2.3:3306: connection refused"),
			wantCode: http.StatusInternalServerError, wantText: "See the server logs.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := getPendingDrops(t, newPendingDropsService(t, &pendingDropsTernClient{mockTernClient: mockTernClient{isRemote: tc.remote}, err: tc.err}), tc.path)
			assert.Equal(t, tc.wantCode, rec.Code)
			assert.Contains(t, rec.Body.String(), tc.wantText)
			assert.NotContains(t, rec.Body.String(), "10.1.2.3")
		})
	}
}
