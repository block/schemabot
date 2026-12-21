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
	return newPendingDropsServiceWith(t, &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}, client)
}

func newPendingDropsServiceWith(t *testing.T, store storage.Storage, client tern.Client) *Service {
	t.Helper()
	svc := New(store, &ServerConfig{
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
// comes back with when it expires under that deployment's retention.
func TestHandlePendingDropsListAnswersFromTheTargetsDeployment(t *testing.T) {
	client := &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{
		QuarantineEnabled: true,
		RetentionSeconds:  int64((72 * time.Hour).Seconds()),
		Cleanup:           ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN,
		Copies: []*ternv1.PendingDropCopy{
			{Table: "20261208143022123_users", QuarantinedAt: "2026-12-08T14:30:22.123Z", SourceNamespace: "shop", SourceTable: "users", ApplyIdentifier: "apply_abc", Rows: 12, Bytes: 16384},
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
		SourceNamespace: "shop", SourceTable: "users", ApplyID: "apply_abc", Rows: 12, Bytes: 16384,
	}, target.Copies[0])
	assert.Equal(t, apitypes.PendingDropCopy{Table: "hand_made"}, target.Copies[1], "a copy with no timestamp has no expiry")
}

// listedDropsStorage serves the pending drops this server recorded.
type listedDropsStorage struct {
	mockStorageWithApplyStores
	drops storage.PendingDropStore
}

func (s *listedDropsStorage) PendingDrops() storage.PendingDropStore { return s.drops }

// countedDrops counts the reads a list makes of the pending drops it holds.
type countedDrops struct {
	*expiryDrops
	gets, lists int
}

func (d *countedDrops) Get(ctx context.Context, dropID string) (*storage.PendingDrop, error) {
	d.gets++
	return d.expiryDrops.Get(ctx, dropID)
}

func (d *countedDrops) ListTargets(ctx context.Context, pendingDropID int64) ([]*storage.PendingDropTarget, error) {
	d.lists++
	return d.expiryDrops.ListTargets(ctx, pendingDropID)
}

// A list reads each pending drop once, however many listed copies share its
// drop ID, as every shard's copy of one drop does.
func TestListPendingDropsReadsEachRecordedDropOnce(t *testing.T) {
	quarantinedAt := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	drops := &countedDrops{expiryDrops: &expiryDrops{
		drop: &storage.PendingDrop{ID: 7, DropIdentifier: "drop-3e9b0c7d21a4f586", Database: "shop"},
		targets: []*storage.PendingDropTarget{
			{ID: 1, PendingDropID: 7, Deployment: "dataplane", Target: "shop-eu", OperationKey: "-80", QuarantineNamespace: "_pending_drops_20261201090000000_users",
				QuarantineTable: "users", QuarantinedAt: &quarantinedAt, State: storage.PendingDropTargetQuarantined, Outcome: storage.PendingDropOutcomeCopyHasDependents},
			{ID: 2, PendingDropID: 7, Deployment: "dataplane", Target: "shop-eu", OperationKey: "80-", QuarantineNamespace: "_pending_drops_20261201090000001_users",
				QuarantineTable: "users", QuarantinedAt: &quarantinedAt, State: storage.PendingDropTargetQuarantined},
		},
	}}
	client := &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: []*ternv1.PendingDropCopy{
		{QuarantineNamespace: "_pending_drops_20261201090000000_users", Table: "users", DropId: "drop-3e9b0c7d21a4f586", Recorded: true},
		{QuarantineNamespace: "_pending_drops_20261201090000001_users", Table: "users", DropId: "drop-3e9b0c7d21a4f586", Recorded: true},
	}}}
	store := &listedDropsStorage{mockStorageWithApplyStores: mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}, drops: drops}

	resp, err := newPendingDropsServiceWith(t, store, client).ListPendingDrops(t.Context(), "shop", "staging")
	require.NoError(t, err)
	require.Len(t, resp.Targets, 1)
	require.Len(t, resp.Targets[0].Copies, 2)
	assert.Equal(t, apitypes.PendingDropRefusalCopyHasDependents, resp.Targets[0].Copies[0].DropRefusal)
	assert.Empty(t, resp.Targets[0].Copies[1].DropRefusal)
	assert.Equal(t, 1, drops.gets, "the drop is read once")
	assert.Equal(t, 1, drops.lists, "its copies are read once")
}

// A recorded copy whose drop this server keeps being refused, because another
// object depends on it, is listed with that refusal, so the operator is not
// told to wait for a drop that will not happen. A copy refused for a reason
// that clears on its own, and one recorded on another target, list none.
func TestHandlePendingDropsListNamesTheRefusalThatKeepsACopy(t *testing.T) {
	quarantinedAt := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	drops := &expiryDrops{
		drop: &storage.PendingDrop{ID: 7, DropIdentifier: "drop-3e9b0c7d21a4f586", Database: "shop"},
		targets: []*storage.PendingDropTarget{
			{ID: 1, PendingDropID: 7, Deployment: "dataplane", Target: "shop-us", QuarantineNamespace: "_pending_drops_20261201090000000_users",
				QuarantineTable: "users", QuarantinedAt: &quarantinedAt, State: storage.PendingDropTargetQuarantined, Outcome: storage.PendingDropOutcomeCleanupOff},
			{ID: 2, PendingDropID: 7, Deployment: "dataplane", Target: "shop-eu", QuarantineNamespace: "_pending_drops_20261201090000000_users",
				QuarantineTable: "users", QuarantinedAt: &quarantinedAt, State: storage.PendingDropTargetQuarantined, Outcome: storage.PendingDropOutcomeCopyHasDependents},
		},
	}
	recorded := &ternv1.PendingDropCopy{
		QuarantineNamespace: "_pending_drops_20261201090000000_users", Table: "users", DropId: "drop-3e9b0c7d21a4f586",
		QuarantinedAt: "2026-12-01T09:00:00Z", Recorded: true,
	}
	client := &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: []*ternv1.PendingDropCopy{recorded}}}
	store := &listedDropsStorage{mockStorageWithApplyStores: mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}, drops: drops}

	list := func() apitypes.PendingDropCopy {
		t.Helper()
		resp, err := newPendingDropsServiceWith(t, store, client).ListPendingDrops(t.Context(), "shop", "staging")
		require.NoError(t, err)
		require.Len(t, resp.Targets, 1)
		require.Len(t, resp.Targets[0].Copies, 1)
		return resp.Targets[0].Copies[0]
	}
	assert.Equal(t, apitypes.PendingDropRefusalCopyHasDependents, list().DropRefusal)

	drops.targets[1].Outcome = storage.PendingDropOutcomeNamespaceHoldsOtherObjects
	assert.Equal(t, apitypes.PendingDropRefusalNamespaceHoldsOtherObjects, list().DropRefusal)

	drops.targets[1].Outcome = storage.PendingDropOutcomeError
	assert.Empty(t, list().DropRefusal, "a failed call is retried, so nothing waits for an operator")

	drops.targets[1].Outcome = storage.PendingDropOutcomeCopyHasDependents
	drops.targets[1].QuarantineNamespace = "_pending_drops_20261202090000000_users"
	assert.Empty(t, list().DropRefusal, "a refusal of another copy of the table is not this copy's")
}

// A data plane ran the drop of shop's users table under an apply of its own,
// and its list names that apply, which the control plane's status and logs
// commands cannot find. The control plane recorded the drop under its own
// apply, so the list names that one. The copy's drop was refused at 09:31
// because a view depends on it, and the list says when the next attempt
// runs and passes on the objects that keep the copy, as the data plane
// describes them.
func TestHandlePendingDropsListNamesTheControlPlaneApplyAndWhatKeepsACopy(t *testing.T) {
	quarantinedAt := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	refusedAt := time.Date(2026, 12, 8, 9, 31, 0, 0, time.UTC)
	drops := &expiryDrops{
		drop: &storage.PendingDrop{ID: 7, DropIdentifier: "drop-3e9b0c7d21a4f586", Database: "shop", ApplyID: 41},
		targets: []*storage.PendingDropTarget{
			{ID: 1, PendingDropID: 7, Deployment: "dataplane", Target: "shop-eu", QuarantineNamespace: "_pending_drops_20261201090000000_users",
				QuarantineTable: "users", QuarantinedAt: &quarantinedAt, State: storage.PendingDropTargetQuarantined,
				Outcome: storage.PendingDropOutcomeCopyHasDependents, OutcomeAt: &refusedAt},
		},
	}
	client := &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: []*ternv1.PendingDropCopy{{
		QuarantineNamespace: "_pending_drops_20261201090000000_users", Table: "users", DropId: "drop-3e9b0c7d21a4f586",
		QuarantinedAt: "2026-12-01T09:00:00Z", Recorded: true, ApplyIdentifier: "apply-5378a62321ef4960",
		SourceNamespace: "public", SourceTable: "users",
		Dependents: []string{"view public.user_emails"}, NamespaceObjects: []string{"table _pending_drops_20261201090000000_users.scratch"},
		BlockersReported: true,
	}}}}
	applies := &staticApplyStore{applies: []*storage.Apply{{ID: 41, ApplyIdentifier: "apply-71adcac109024ea1"}}}
	store := &listedDropsStorage{mockStorageWithApplyStores: mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies}, drops: drops}

	resp, err := newPendingDropsServiceWith(t, store, client).ListPendingDrops(t.Context(), "shop", "staging")
	require.NoError(t, err)
	require.Len(t, resp.Targets, 1)
	require.Len(t, resp.Targets[0].Copies, 1)
	copied := resp.Targets[0].Copies[0]
	assert.Equal(t, "apply-71adcac109024ea1", copied.ApplyID)
	assert.Equal(t, apitypes.PendingDropRefusalCopyHasDependents, copied.DropRefusal)
	assert.Equal(t, "2026-12-08T09:36:00Z", copied.NextDropAttemptAt, "a blocked drop is tried again within minutes")
	assert.Equal(t, []string{"view public.user_emails"}, copied.Dependents)
	assert.Equal(t, []string{"table _pending_drops_20261201090000000_users.scratch"}, copied.NamespaceObjects)
	assert.True(t, copied.BlockersReported)
}

// Each way a list can fail answers with its own status and an actionable line,
// and none of them echoes the data plane's raw error.
func TestHandlePendingDropsListFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		path          string
		remote        bool
		err           error
		wantCode      int
		wantErrorCode string
		wantText      string
	}{
		"no environment": {path: "/api/pending-drops/shop", wantCode: http.StatusBadRequest, wantText: "environment is required"},
		"unconfigured environment": {
			path: "/api/pending-drops/shop?environment=production", wantCode: http.StatusBadRequest, wantText: "production",
		},
		"no quarantine": {
			path: "/api/pending-drops/shop?environment=staging", err: tern.ErrPendingDropsUnsupported,
			wantCode: http.StatusBadRequest, wantErrorCode: apitypes.ErrCodePendingDropsUnsupported,
			wantText: "does not quarantine dropped tables, because its engine has no pending drops quarantine.",
		},
		"data plane predates the RPC": {
			path: "/api/pending-drops/shop?environment=staging", err: tern.ErrPendingDropsUnimplemented,
			wantCode: http.StatusNotImplemented, wantErrorCode: apitypes.ErrCodeDataPlaneOutdated,
			wantText: "Upgrade it and try again.",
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
			if tc.wantErrorCode != "" {
				assert.Contains(t, rec.Body.String(), `"error_code":"`+tc.wantErrorCode+`"`, "the CLI prints the message as its own sentence only under an authored code")
			}
			assert.NotContains(t, rec.Body.String(), "10.1.2.3")
		})
	}
}

// perTargetPendingDropsClient answers each target with a copy named after it.
// The first target answers last, so a list that kept the order answers
// arrived in would put it at the end.
type perTargetPendingDropsClient struct {
	mockTernClient
	first   string
	release chan struct{}
}

func (c *perTargetPendingDropsClient) ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	if req.GetTarget() == c.first {
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		defer func() { c.release <- struct{}{} }()
	}
	return &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: []*ternv1.PendingDropCopy{{Table: "copy_on_" + req.GetTarget()}}}, nil
}

// A sharded environment's targets are read at the same time, and the list
// still comes back in the order the targets are configured, each target with
// its own copies.
func TestListPendingDropsReadsTargetsTogetherInConfiguredOrder(t *testing.T) {
	client := &perTargetPendingDropsClient{first: "shop-001", release: make(chan struct{}, 2)}
	svc := New(&mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{
					"staging": {Deployment: "dataplane", Targets: []TargetEntry{{Target: "shop-001"}, {Target: "shop-002"}}},
				},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resp, err := svc.ListPendingDrops(ctx, "shop", "staging")
	require.NoError(t, err, "the first target waits for the second, so reading them one at a time would time out")
	require.Len(t, resp.Targets, 2)
	for i, target := range []string{"shop-001", "shop-002"} {
		assert.Equal(t, target, resp.Targets[i].Target)
		require.Len(t, resp.Targets[i].Copies, 1)
		assert.Equal(t, "copy_on_"+target, resp.Targets[i].Copies[0].Table)
	}
}
