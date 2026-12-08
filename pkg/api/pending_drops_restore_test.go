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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/auth"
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
	// onRestore, when set, runs after the target renames the copy back.
	onRestore func()
}

func (c *restoreTernClient) ListPendingDrops(context.Context, *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	return &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: c.copies}, nil
}

func (c *restoreTernClient) RestorePendingDrop(_ context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	c.restored = append(c.restored, req)
	if c.err != nil {
		return nil, c.err
	}
	if c.onRestore != nil {
		c.onRestore()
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

// restoreStorage serves the restore's applies, the index, and the mapping from
// a data plane's apply identifiers to this control plane's.
func restoreStorage(applies *restoreApplyStore, drops storage.PendingDropStore, remote map[string]string) *sweepStorage {
	if drops == nil {
		drops = newMemPendingDrops()
	}
	return &sweepStorage{
		mockStorageWithApplyStores: mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies, operations: &remoteApplyOperations{remote: remote}},
		drops:                      drops,
	}
}

func newRestoreService(t *testing.T, applies *restoreApplyStore, client *restoreTernClient) *Service {
	t.Helper()
	return newRestoreServiceWith(t, restoreStorage(applies, nil, nil), client)
}

func newRestoreServiceWith(t *testing.T, store *sweepStorage, client *restoreTernClient) *Service {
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

func postRestore(t *testing.T, svc *Service, table string) *httptest.ResponseRecorder {
	t.Helper()
	return postRestoreRequest(t, svc, apitypes.PendingDropRestoreRequest{Database: "shop", Environment: "staging", Table: table})
}

func postRestoreRequest(t *testing.T, svc *Service, req apitypes.PendingDropRestoreRequest) *httptest.ResponseRecorder {
	t.Helper()
	return postRestoreRequestAs(t, svc, req, nil)
}

// postRestoreRequestAs posts the restore as user, or anonymously when user is
// nil.
func postRestoreRequestAs(t *testing.T, svc *Service, req apitypes.PendingDropRestoreRequest, user *auth.User) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	body, err := json.Marshal(req)
	require.NoError(t, err)
	ctx := t.Context()
	if user != nil {
		ctx = auth.WithUser(ctx, user)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pending-drops/restore", strings.NewReader(string(body))))
	return rec
}

// An operator restores a dropped table. The restore holds the environment's
// apply target, and the target is asked to rename the copy back to exactly the
// source and apply its quarantine log record named when it was listed.
func TestHandlePendingDropRestoreRenamesTheRecordedCopy(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
	drops := newMemPendingDrops()
	rec := postRestore(t, newRestoreServiceWith(t, restoreStorage(applies, drops, nil), client), restoreCopyName)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, storage.PendingDropRestored, drops.state(t, restoreDropID),
		"the listing indexed the copy and the restore marked its row restored")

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
// targets share one server, and a PostgreSQL database that has no quarantine.
func newSharedServerRestoreService(t *testing.T, store *sweepStorage, client *restoreTernClient) *Service {
	t.Helper()
	return newByIDRestoreService(t, store, client, byIDRestoreConfig("shop-archive-eu"))
}

// byIDRestoreConfig configures shop on target shop-eu, shop_archive on
// archiveTarget, and a PostgreSQL database, all in staging.
func byIDRestoreConfig(archiveTarget string) *ServerConfig {
	return &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "shop-eu"}},
			},
			"shop_archive": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: archiveTarget}},
			},
			"ledger": {
				Type:         storage.DatabaseTypePostgres,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "ledger-eu"}},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}
}

func newByIDRestoreService(t *testing.T, store *sweepStorage, client *restoreTernClient, cfg *ServerConfig) *Service {
	t.Helper()
	svc := New(store, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)
	return svc
}

// indexedRefundsRow is the index row the sweep or a listing records for
// recordedRefundsCopy on shop's staging target.
func indexedRefundsRow() *storage.PendingDrop {
	return &storage.PendingDrop{
		DropIdentifier: restoreDropID, ApplyID: 7, Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", Deployment: "dataplane", Target: "shop-eu",
		QuarantineTable: restoreCopyName, SourceSchema: "shop", SourceTable: "refunds", Reason: apitypes.PendingDropReasonDrop,
		QuarantinedAt: time.Date(2026, 12, 8, 14, 30, 22, 0, time.UTC),
	}
}

// indexWith returns an index holding row in state.
func indexWith(t *testing.T, row *storage.PendingDrop, state storage.PendingDropState) *memPendingDrops {
	t.Helper()
	drops := newMemPendingDrops()
	_, err := drops.Record(t.Context(), row)
	require.NoError(t, err)
	if state != storage.PendingDropQuarantined {
		drops.rows[row.DropIdentifier].State = state
		if state == storage.PendingDropRestored {
			restoredAt := time.Date(2026, 12, 9, 9, 15, 0, 0, time.UTC)
			drops.rows[row.DropIdentifier].RestoredAt = &restoredAt
			drops.rows[row.DropIdentifier].RestoredBy = "alice@example.com"
		}
	}
	return drops
}

// unreadableIndex is an index whose reads fail.
type unreadableIndex struct{ *memPendingDrops }

func (unreadableIndex) Get(context.Context, string) (*storage.PendingDrop, error) {
	return nil, errors.New("dial tcp 10.0.0.9:3306: connection refused")
}

// An operator restores a table by the drop ID the list showed, naming only the
// environment. SchemaBot reads the ID's index row, takes the database and the
// target from it, restores the copy there, and records who restored it.
func TestHandlePendingDropRestoreByIDFindsTheDatabase(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
	drops := indexWith(t, indexedRefundsRow(), storage.PendingDropQuarantined)
	rec := postRestoreRequestAs(t, newSharedServerRestoreService(t, restoreStorage(applies, drops, nil), client),
		apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID}, &auth.User{Subject: "bob@example.com"})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	assert.Equal(t, []string{"shop/mysql/staging"}, applies.held, "the restore holds the target of the row's database")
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

	row, err := drops.Get(t.Context(), restoreDropID)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.PendingDropRestored, row.State)
	assert.Equal(t, "bob@example.com", row.RestoredBy)
}

// In split mode the quarantine log names the apply by the data plane's
// identifier. The restore maps it back to this control plane's apply before
// checking that the copy belongs to the database being restored.
func TestHandlePendingDropRestoreMapsTheDataPlaneApply(t *testing.T) {
	copied := recordedRefundsCopy()
	copied.ApplyIdentifier = "apply-dataplane-41"
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{copied}}
	store := restoreStorage(applies, nil, map[string]string{"apply-dataplane-41": "apply-drop"})
	rec := postRestore(t, newRestoreServiceWith(t, store, client), restoreCopyName)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, client.restored, 1)
	assert.Equal(t, "apply-dataplane-41", client.restored[0].GetApplyIdentifier(),
		"the target checks its record against its own identifier")
}

// A restore by ID refuses, and asks no target to rename anything, when the
// index has no quarantined row for the ID in this environment and database,
// when the target the row names is no longer routed or no longer holds the
// copy, or when the request does not name a copy properly.
func TestHandlePendingDropRestoreByIDRefusals(t *testing.T) {
	quarantined := func(t *testing.T) storage.PendingDropStore {
		return indexWith(t, indexedRefundsRow(), storage.PendingDropQuarantined)
	}
	inState := func(state storage.PendingDropState) func(*testing.T) storage.PendingDropStore {
		return func(t *testing.T) storage.PendingDropStore { return indexWith(t, indexedRefundsRow(), state) }
	}
	withRow := func(edit func(*storage.PendingDrop)) func(*testing.T) storage.PendingDropStore {
		return func(t *testing.T) storage.PendingDropStore {
			row := indexedRefundsRow()
			edit(row)
			return indexWith(t, row, storage.PendingDropQuarantined)
		}
	}

	cases := []struct {
		name        string
		req         apitypes.PendingDropRestoreRequest
		index       func(*testing.T) storage.PendingDropStore
		copies      []*ternv1.PendingDropCopy
		wantStatus  int
		wantMessage string
		wantHeld    bool
	}{
		{
			name: "the index has no row for the ID", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: "drop-0000000000000000"},
			index: quarantined, copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}, wantStatus: http.StatusNotFound,
			wantMessage: "No quarantined table has ID drop-0000000000000000 in staging. Run 'schemabot pending-drops -d <database> -e staging' to list them.",
		},
		{
			name: "the index cannot be read", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index:       func(*testing.T) storage.PendingDropStore { return unreadableIndex{newMemPendingDrops()} },
			wantStatus:  http.StatusInternalServerError,
			wantMessage: "Restoring drop-3e9b0c7d21a4f586 for staging failed. See the server logs, then list the quarantine to see whether the table moved.",
		},
		{
			name: "the copy was quarantined in another environment", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: withRow(func(row *storage.PendingDrop) { row.Environment = "production" }), wantStatus: http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 was quarantined in production, not staging. Restore it with -e production.",
		},
		{
			name: "the copy belongs to another database", req: apitypes.PendingDropRestoreRequest{Database: "shop_archive", Environment: "staging", DropID: restoreDropID},
			index: quarantined, wantStatus: http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 holds a table of shop, not shop_archive. Restore it with -d shop, or pass only the drop ID.",
		},
		{
			name: "the copy was already restored", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: inState(storage.PendingDropRestored), wantStatus: http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 was already restored to shop.refunds by alice@example.com at 2026-12-09 09:15:00 UTC.",
		},
		{
			name: "the copy was dropped", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: inState(storage.PendingDropDropped), wantStatus: http.StatusNotFound,
			wantMessage: "drop-3e9b0c7d21a4f586 was dropped after its retention expired, so shop.refunds cannot be restored.",
		},
		{
			name: "the copy went missing", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: inState(storage.PendingDropMissing), wantStatus: http.StatusNotFound,
			wantMessage: "drop-3e9b0c7d21a4f586 is no longer in the quarantine of shop-eu, so it cannot be restored. Run 'schemabot pending-drops -d shop -e staging' to list what is there.",
		},
		{
			name: "the database no longer routes to the row's target", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: withRow(func(row *storage.PendingDrop) { row.Target = "shop-us" }), wantStatus: http.StatusConflict,
			wantMessage: "drop-3e9b0c7d21a4f586 is on target shop-us of deployment dataplane, which shop/staging no longer routes to, so SchemaBot cannot reach it to restore.",
		},
		{
			name: "the row's target no longer holds the copy", req: apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID},
			index: quarantined, wantStatus: http.StatusNotFound, wantHeld: true,
			wantMessage: "No quarantined table has ID drop-3e9b0c7d21a4f586 for shop/staging. Run 'schemabot pending-drops -d shop -e staging' to list them.",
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
			var index storage.PendingDropStore
			if tc.index != nil {
				index = tc.index(t)
			}
			applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
			client := &restoreTernClient{copies: tc.copies}
			rec := postRestoreRequest(t, newSharedServerRestoreService(t, restoreStorage(applies, index, nil), client), tc.req)
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())

			var errResp apitypes.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			assert.Equal(t, tc.wantMessage, errResp.Error)
			assert.Empty(t, client.restored, "no target is asked to restore")
			assert.Equal(t, tc.wantHeld, len(applies.held) > 0, "whether the apply target was held")
			assert.NotContains(t, rec.Body.String(), "10.0.0.9", "a raw storage error never reaches the caller")
		})
	}
}

// With scoped grants, a restore by ID is authorized against the database the
// ID's index row names, in the environment the caller named (AZ-2). A grant on
// another database of the environment, or on the row's database in another
// environment, does not reach it: the caller gets 403, no apply target is
// held, and no target is asked to restore.
func TestHandlePendingDropRestoreByIDAuthorizesTheRowsDatabase(t *testing.T) {
	scoped := func(operatorEnvironments ...string) *ServerConfig {
		cfg := byIDRestoreConfig("shop-archive-eu")
		cfg.Auth = AuthConfig{Type: "forward_auth", ForwardAuth: ForwardAuthSettings{
			TrustedProxyCIDRs:    []string{"127.0.0.1/32"},
			WriteGroups:          []string{"schema-admins"},
			OperatorEnvironments: operatorEnvironments,
		}}
		shop := cfg.Databases["shop"]
		shop.OperatorGroups = []string{"shop-team"}
		cfg.Databases["shop"] = shop
		archive := cfg.Databases["shop_archive"]
		archive.OperatorGroups = []string{"archive-team"}
		cfg.Databases["shop_archive"] = archive
		return cfg
	}
	cases := []struct {
		name string
		cfg  *ServerConfig
		user *auth.User
	}{
		{name: "a grant on another database of the environment", cfg: scoped("staging"), user: &auth.User{Subject: "erin", Groups: []string{"archive-team"}}},
		{name: "a grant that excludes the environment", cfg: scoped("production"), user: &auth.User{Subject: "frank", Groups: []string{"shop-team"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
			client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
			rec := postRestoreRequestAs(t, newByIDRestoreService(t, restoreStorage(applies, indexWith(t, indexedRefundsRow(), storage.PendingDropQuarantined), nil), client, tc.cfg),
				apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID}, tc.user)
			require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Empty(t, applies.held, "no apply target is held")
			assert.Empty(t, client.restored, "no target is asked to restore")
		})
	}

	t.Run("a grant on the row's database in the environment", func(t *testing.T) {
		applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
		client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
		rec := postRestoreRequestAs(t, newByIDRestoreService(t, restoreStorage(applies, indexWith(t, indexedRefundsRow(), storage.PendingDropQuarantined), nil), client, scoped("staging")),
			apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID}, &auth.User{Subject: "gina", Groups: []string{"shop-team"}})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Len(t, client.restored, 1)
		assert.Equal(t, "shop", client.restored[0].GetDatabase())
	})
}

// A sweep that reads the target after the rename and before the restore
// records it finds the copy gone and marks its row missing. The restore the
// target confirmed still records the row restored, with who restored it.
func TestHandlePendingDropRestoreByIDRecordsARestoreTheSweepMarkedMissing(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	drops := indexWith(t, indexedRefundsRow(), storage.PendingDropQuarantined)
	client := &restoreTernClient{copies: []*ternv1.PendingDropCopy{recordedRefundsCopy()}}
	client.onRestore = func() {
		marked, err := drops.MarkMissing(t.Context(), restoreDropID)
		require.NoError(t, err)
		require.True(t, marked)
	}
	rec := postRestoreRequestAs(t, newSharedServerRestoreService(t, restoreStorage(applies, drops, nil), client),
		apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: restoreDropID}, &auth.User{Subject: "bob@example.com"})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	row, err := drops.Get(t.Context(), restoreDropID)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.PendingDropRestored, row.State)
	assert.Equal(t, "bob@example.com", row.RestoredBy)
}
