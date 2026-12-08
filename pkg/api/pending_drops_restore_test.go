package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// restoreApplyStore holds the apply target by running fn, records the hold,
// and answers the apply reads a restore makes.
type restoreApplyStore struct {
	storage.ApplyStore
	applies []*storage.Apply
	// operations holds the operations of each apply, by apply identifier.
	operations map[string][]*storage.ApplyOperation
	held       []string
}

func (s *restoreApplyStore) UnsettledWorkOnTarget(_ context.Context, database, dbType, environment string) (*storage.UnsettledWork, error) {
	for _, apply := range s.applies {
		if apply.Database != database || apply.DatabaseType != dbType || apply.Environment != environment {
			continue
		}
		if !state.IsState(apply.State, state.SettledApplyStates...) {
			return &storage.UnsettledWork{ApplyIdentifier: apply.ApplyIdentifier, ApplyState: apply.State}, nil
		}
		for _, op := range s.operations[apply.ApplyIdentifier] {
			if !state.IsState(op.State, state.SettledApplyStates...) {
				return &storage.UnsettledWork{ApplyIdentifier: apply.ApplyIdentifier, ApplyState: apply.State, OperationDeployment: op.Deployment, OperationState: op.State}, nil
			}
		}
	}
	return nil, nil
}

func (s *restoreApplyStore) WithTargetHeld(ctx context.Context, database, dbType, environment string, fn func(context.Context) error) error {
	s.held = append(s.held, database+"/"+dbType+"/"+environment)
	return fn(ctx)
}

func (s *restoreApplyStore) GetByDatabase(_ context.Context, database, dbType, environment string) ([]*storage.Apply, error) {
	var out []*storage.Apply
	for _, apply := range s.applies {
		if apply.Database == database && apply.DatabaseType == dbType && apply.Environment == environment {
			out = append(out, apply)
		}
	}
	return out, nil
}

func (s *restoreApplyStore) GetByApplyIdentifier(_ context.Context, applyIdentifier string) (*storage.Apply, error) {
	for _, apply := range s.applies {
		if apply.ApplyIdentifier == applyIdentifier {
			return apply, nil
		}
	}
	return nil, nil
}

// restoreTernClient lists a fixed quarantine and answers restores with a fixed
// response or error, recording what it was asked to restore.
type restoreTernClient struct {
	mockTernClient
	copies   []*ternv1.PendingDropCopy
	resp     *ternv1.RestorePendingDropResponse
	err      error
	restored []*ternv1.RestorePendingDropRequest
}

func (c *restoreTernClient) ListPendingDrops(context.Context, *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	return &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: c.copies}, nil
}

func (c *restoreTernClient) RestorePendingDrop(_ context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	c.restored = append(c.restored, req)
	if c.err != nil {
		return nil, c.err
	}
	if c.resp != nil {
		return c.resp, nil
	}
	return &ternv1.RestorePendingDropResponse{Restored: &ternv1.PendingDropCopy{Table: req.GetTable()}}, nil
}

const (
	restoreCopyName = "20261208143022123_refunds"
	restoreDropID   = "drop-3e9b0c7d21a4f586"
)

func recordedRefundsCopy() *ternv1.PendingDropCopy {
	return &ternv1.PendingDropCopy{Table: restoreCopyName, DropId: restoreDropID, QuarantinedAt: "2026-12-08T14:30:22.123Z", SourceSchema: "shop", SourceTable: "refunds", ApplyIdentifier: "apply-drop"}
}

func cancelledCopy() *ternv1.PendingDropCopy {
	copied := recordedRefundsCopy()
	copied.Reason = ternv1.PendingDropReason_PENDING_DROP_REASON_CANCEL
	return copied
}

func completedDropApply() *storage.Apply {
	return &storage.Apply{ApplyIdentifier: "apply-drop", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Completed}
}

// restoreOperationStore maps a data plane's apply identifier to the control
// plane's apply that dispatched it.
type restoreOperationStore struct {
	storage.ApplyOperationStore
	remote map[string]string
}

func (s *restoreOperationStore) ApplyIdentifierForRemoteApply(_ context.Context, externalID string) (string, error) {
	return s.remote[externalID], nil
}

func newRestoreService(t *testing.T, applies *restoreApplyStore, client *restoreTernClient) *Service {
	t.Helper()
	return newRestoreServiceMapping(t, applies, nil, client)
}

// newRestoreServiceMapping builds a restore service whose storage maps each
// data plane apply identifier in remote to the control plane's apply.
func newRestoreServiceMapping(t *testing.T, applies *restoreApplyStore, remote map[string]string, client *restoreTernClient) *Service {
	t.Helper()
	svc := New(&mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies, operations: &restoreOperationStore{remote: remote}}, &ServerConfig{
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

func postRestore(t *testing.T, svc *Service, table string) *httptest.ResponseRecorder {
	t.Helper()
	return postRestoreRequest(t, svc, apitypes.PendingDropRestoreRequest{Database: "shop", Environment: "staging", Table: table})
}

func postRestoreRequest(t *testing.T, svc *Service, req apitypes.PendingDropRestoreRequest) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	body, err := json.Marshal(req)
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pending-drops/restore", strings.NewReader(string(body))))
	return rec
}

// An operator restores a dropped table. The restore holds the environment's
// apply target, and the target is asked to rename the copy back to exactly the
// source and apply its quarantine log record named when it was listed.
func TestHandlePendingDropRestoreRenamesTheRecordedCopy(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
	rec := postRestore(t, newRestoreService(t, applies, client), restoreCopyName)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	assert.Equal(t, []string{"shop/mysql/staging"}, applies.held, "the restore holds the apply target")
	require.Len(t, client.restored, 1)
	got := client.restored[0]
	assert.Equal(t, restoreCopyName, got.GetTable())
	assert.Equal(t, "shop", got.GetSourceSchema())
	assert.Equal(t, "refunds", got.GetSourceTable())
	assert.Equal(t, "apply-drop", got.GetApplyIdentifier())
	assert.Equal(t, restoreDropID, got.GetDropId(), "the target checks the record still holds the listed ID")
	assert.Equal(t, "shop-eu", got.GetTarget())
	assert.Equal(t, "staging", got.GetEnvironment())

	var resp apitypes.PendingDropRestoreResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, apitypes.PendingDropRestoreResponse{
		Database: "shop", Environment: "staging", Deployment: "dataplane", Target: "shop-eu",
		Table: restoreCopyName, DropID: restoreDropID, SourceSchema: "shop", SourceTable: "refunds", ApplyID: "apply-drop",
	}, resp)
}

// A restore refuses, and asks the target for nothing, whenever renaming the
// copy back could be undone by an apply, could restore another database's
// table, or has no recorded source to restore to. A refusal from the target
// itself is reported with what to do next.
// In split mode the data plane executes the apply, so its quarantine log names
// the data plane's apply. The control plane maps that identifier back to the
// apply it dispatched to confirm the copy belongs to the database, and asks the
// data plane to restore against its own identifier.
func TestHandlePendingDropRestoreMapsTheDataPlaneApply(t *testing.T) {
	copied := recordedRefundsCopy()
	copied.ApplyIdentifier = "apply-dataplane-41"
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{copied}}
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	rec := postRestore(t, newRestoreServiceMapping(t, applies, map[string]string{"apply-dataplane-41": "apply-drop"}, client), restoreCopyName)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, client.restored, 1)
	assert.Equal(t, "apply-dataplane-41", client.restored[0].GetApplyIdentifier(),
		"the target checks its record against its own identifier")
}

func TestHandlePendingDropRestoreRefusals(t *testing.T) {
	otherDatabase := &storage.Apply{ApplyIdentifier: "apply-drop", Database: "billing", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Completed}
	running := &storage.Apply{ApplyIdentifier: "apply-running", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Running}
	stopped := &storage.Apply{ApplyIdentifier: "apply-stopped", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Stopped}
	failedRollout := &storage.Apply{ApplyIdentifier: "apply-rollout", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Failed}
	rolloutOperations := map[string][]*storage.ApplyOperation{"apply-rollout": {
		{Deployment: "eu", State: state.ApplyOperation.Failed},
		{Deployment: "us", State: state.ApplyOperation.Running},
	}}
	unrecorded := &ternv1.PendingDropCopy{Table: restoreCopyName}

	cases := []struct {
		name        string
		applies     []*storage.Apply
		operations  map[string][]*storage.ApplyOperation
		copies      []*ternv1.PendingDropCopy
		resp        *ternv1.RestorePendingDropResponse
		err         error
		table       string
		wantStatus  int
		wantCode    string
		wantMessage string
		wantAsked   bool
	}{
		{
			name: "an apply can still run", applies: []*storage.Apply{completedDropApply(), running}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodeActiveApplyExists,
			wantMessage: "Apply apply-running is running on shop/staging. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for the apply to finish or cancel it, then try again.",
		},
		{
			name: "a stopped apply can be started again", applies: []*storage.Apply{completedDropApply(), stopped}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodeActiveApplyExists,
			wantMessage: "Apply apply-stopped is stopped on shop/staging. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for the apply to finish or cancel it, then try again.",
		},
		{
			name: "a failed apply's work is still running", applies: []*storage.Apply{completedDropApply(), failedRollout}, operations: rolloutOperations, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodeActiveApplyExists,
			wantMessage: "Apply apply-rollout is failed, but its work on deployment us is still running on shop/staging. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for that work to finish or cancel the apply, then try again.",
		},
		{
			name: "no such copy", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}, table: "20261208143022123_missing",
			wantStatus: http.StatusNotFound, wantCode: apitypes.ErrCodeNotFound,
			wantMessage: "No quarantined table named 20261208143022123_missing for shop/staging. Run 'schemabot pending-drops -d shop -e staging' to list them.",
		},
		{
			name: "the copy has no record", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{unrecorded},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused,
			wantMessage: "20261208143022123_refunds has no quarantine log record, so SchemaBot does not know which table it came from and cannot restore it.",
		},
		{
			name: "another database's apply made the copy", applies: []*storage.Apply{otherDatabase}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused,
			wantMessage: "20261208143022123_refunds was quarantined by apply apply-drop on billing/staging, not shop/staging. Restore it through billing.",
		},
		{
			name: "SchemaBot has no record of the apply", copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused,
			wantMessage: "20261208143022123_refunds was quarantined by apply apply-drop, which SchemaBot has no record of, so it cannot confirm which database the table belongs to.",
		},
		{
			name: "a table holds the source name", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			resp:       &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused, wantAsked: true,
			wantMessage: "Table shop.refunds already exists, so 20261208143022123_refunds was not restored. Check whether shop.refunds holds rows you need. Then remove refunds.sql from the schema repository, apply that change, and retry.",
		},
		{
			name: "the target does not serve the source schema", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			err: fmt.Errorf("restore: %w", tern.ErrSourceSchemaNotServed), wantStatus: http.StatusForbidden, wantCode: apitypes.ErrCodePendingDropRefused, wantAsked: true,
			wantMessage: "20261208143022123_refunds came from schema shop, which target shop-eu does not serve for shop, so SchemaBot will not restore it there.",
		},
		{
			name: "the listed copy is what a cancelled change left", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{cancelledCopy()},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused,
			wantMessage: "20261208143022123_refunds holds the unfinished work of cancelled apply apply-drop, not a dropped table, so there is no table to restore it to. Run 'schemabot pending-drops -d shop -e staging' to see when its retention expires and whether this deployment's cleanup drops it.",
		},
		{
			name: "the target's record says a cancelled change left it", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			resp:       &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CANCELLED_COPY},
			wantStatus: http.StatusConflict, wantCode: apitypes.ErrCodePendingDropRefused, wantAsked: true,
			wantMessage: "20261208143022123_refunds holds the unfinished work of cancelled apply apply-drop, not a dropped table, so there is no table to restore it to. Run 'schemabot pending-drops -d shop -e staging' to see when its retention expires and whether this deployment's cleanup drops it.",
		},
		{
			name: "the target fails", applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			err: errors.New("dial tcp 10.0.0.7:3306: connection refused"), wantStatus: http.StatusInternalServerError, wantAsked: true,
			wantMessage: "Restoring 20261208143022123_refunds for shop/staging failed. See the server logs, then list the quarantine to see whether the table moved.",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &restoreTernClient{copies: tc.copies, resp: tc.resp, err: tc.err}
			table := tc.table
			if table == "" {
				table = restoreCopyName
			}
			rec := postRestore(t, newRestoreService(t, &restoreApplyStore{applies: tc.applies, operations: tc.operations}, client), table)
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())

			var errResp apitypes.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			assert.Equal(t, tc.wantMessage, errResp.Error)
			if tc.wantCode != "" {
				assert.Equal(t, tc.wantCode, errResp.ErrorCode)
			}
			assert.Equal(t, tc.wantAsked, len(client.restored) > 0, "whether the target was asked to restore")
			assert.NotContains(t, rec.Body.String(), "10.0.0.7", "a raw target error never reaches the caller")
		})
	}
}

// newSharedServerRestoreService configures two MySQL databases whose staging
// targets share one server, and a PostgreSQL database that has no quarantine,
// so a lookup by drop ID sees the same copy through both MySQL databases.
func newSharedServerRestoreService(t *testing.T, applies *restoreApplyStore, client *restoreTernClient) *Service {
	t.Helper()
	svc := New(&mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies}, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "shop-eu"}},
			},
			"shop_archive": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "shop-archive-eu"}},
			},
			"ledger": {
				Type:         storage.DatabaseTypePostgres,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "ledger-eu"}},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)
	return svc
}

// An operator restores a table by the drop ID the list showed, naming only the
// environment. SchemaBot finds the copy, takes the database from the apply
// that quarantined it, and restores it there as if the database were named.
func TestHandlePendingDropRestoreByIDFindsTheDatabase(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
	rec := postRestoreRequest(t, newSharedServerRestoreService(t, applies, client),
		apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	assert.Equal(t, []string{"shop/mysql/staging"}, applies.held, "the restore holds the target of the apply's database")
	require.Len(t, client.restored, 1)
	got := client.restored[0]
	assert.Equal(t, "shop", got.GetDatabase())
	assert.Equal(t, "shop-eu", got.GetTarget())
	assert.Equal(t, restoreCopyName, got.GetTable())
	assert.Equal(t, restoreDropID, got.GetDropId())

	var resp apitypes.PendingDropRestoreResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, "shop", resp.Database)
	assert.Equal(t, restoreDropID, resp.DropID)
}

// A restore by ID refuses, and asks no target to rename anything, when the ID
// does not name exactly one copy whose apply SchemaBot knows in the
// environment, or when the request does not name a copy properly.
func TestHandlePendingDropRestoreByIDRefusals(t *testing.T) {
	otherCopy := recordedRefundsCopy()
	otherCopy.Table = "20261208150000000_refunds"
	otherEnvironment := completedDropApply()
	otherEnvironment.Environment = "production"

	cases := []struct {
		name        string
		req         apitypes.PendingDropRestoreRequest
		applies     []*storage.Apply
		copies      []*ternv1.PendingDropCopy
		wantStatus  int
		wantMessage string
	}{
		{
			name: "no copy has the ID", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: "drop-0000000000000000"},
			applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus:  http.StatusNotFound,
			wantMessage: "No quarantined table has ID drop-0000000000000000 in staging. Run 'schemabot pending-drops -d <database> -e staging' to list them.",
		},
		{
			name: "two copies have the ID", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			applies: []*storage.Apply{completedDropApply()}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy(), otherCopy},
			wantStatus:  http.StatusConflict,
			wantMessage: "2 quarantined tables in staging have ID drop-3e9b0c7d21a4f586, so SchemaBot cannot tell which to restore. Restore one by table name with -d.",
		},
		{
			name: "SchemaBot has no record of the apply", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			copies:      []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus:  http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 was quarantined by apply apply-drop, which SchemaBot has no record of, so it cannot confirm which database the table belongs to.",
		},
		{
			name: "the apply ran in another environment", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			applies: []*storage.Apply{otherEnvironment}, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()},
			wantStatus:  http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 was quarantined by apply apply-drop in production, not staging. Restore it with -e production.",
		},
		{
			name: "the copy is named twice", req: apitypes.PendingDropRestoreRequest{Database: "shop", Environment: "staging", Table: restoreCopyName, DropID: restoreDropID},
			wantStatus:  http.StatusBadRequest,
			wantMessage: "name the quarantined table by its drop ID or its table name, not both",
		},
		{
			name: "a table name without its database", req: apitypes.PendingDropRestoreRequest{Environment: "staging", Table: restoreCopyName},
			wantStatus:  http.StatusBadRequest,
			wantMessage: "database is required to restore by table name; pass the drop ID to restore without it",
		},
		{
			name: "no copy named", req: apitypes.PendingDropRestoreRequest{Environment: "staging"},
			wantStatus:  http.StatusBadRequest,
			wantMessage: "name the quarantined table by its drop ID or its table name",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &restoreTernClient{copies: tc.copies}
			rec := postRestoreRequest(t, newSharedServerRestoreService(t, &restoreApplyStore{applies: tc.applies}, client), tc.req)
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())

			var errResp apitypes.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			assert.Equal(t, tc.wantMessage, errResp.Error)
			assert.Empty(t, client.restored, "no target is asked to restore")
		})
	}
}
