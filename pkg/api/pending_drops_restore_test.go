package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/auth"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const restoreDropID = "drop-3e9b0c7d21a4f586"

// restoreApplyStore holds the apply target by running fn, records the hold,
// and answers the apply reads a restore makes.
type restoreApplyStore struct {
	storage.ApplyStore
	applies []*storage.Apply
	held    []string
}

func (s *restoreApplyStore) UnsettledWorkOnTarget(_ context.Context, database, dbType, environment string) (*storage.UnsettledWork, error) {
	for _, apply := range s.applies {
		if apply.Database == database && apply.DatabaseType == dbType && apply.Environment == environment &&
			!state.IsState(apply.State, state.SettledApplyStates...) {
			return &storage.UnsettledWork{ApplyIdentifier: apply.ApplyIdentifier, ApplyState: apply.State}, nil
		}
	}
	return nil, nil
}

func (s *restoreApplyStore) WithTargetHeld(ctx context.Context, database, dbType, environment string, fn func(context.Context) error) error {
	s.held = append(s.held, database+"/"+dbType+"/"+environment)
	return fn(ctx)
}

func (s *restoreApplyStore) GetByApplyIdentifier(_ context.Context, applyIdentifier string) (*storage.Apply, error) {
	for _, apply := range s.applies {
		if apply.ApplyIdentifier == applyIdentifier {
			return apply, nil
		}
	}
	return nil, nil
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

// restoreTarget is one target's quarantine as the fake data plane serves it.
type restoreTarget struct {
	copies []*ternv1.PendingDropCopy
	// landed are the copies a rename took back, which the target reports as
	// already restored once it holds no other copy of the drop.
	landed []*ternv1.PendingDropCopy
	// server is the identity of the server the target reaches.
	server string
	// checkRefusal and renameRefusal refuse the check or the rename.
	checkRefusal  ternv1.RestorePendingDropRefusal
	renameRefusal ternv1.RestorePendingDropRefusal
	// unreachable fails every call to the target as a data plane that does
	// not answer, and stopsAnswering fails only the calls after the search.
	unreachable    bool
	stopsAnswering bool
	// outdated answers the search as a data plane that predates listing, and
	// restoreOutdated answers the restore as one that lists but predates
	// restoring.
	outdated        bool
	restoreOutdated bool
	// noQuarantine answers the search as a target whose engine has no
	// quarantine.
	noQuarantine bool
	// expires drops the target's copies between the check and the rename.
	expires bool
	// incomplete fails the rename of the last table.
	incomplete bool
	// restoredEarlier lists the target's copies but answers every restore as
	// one an earlier restore already renamed back.
	restoredEarlier bool
}

// restoreTernClient is a data plane holding one quarantine per target. It
// answers checks with the target's copies and renames by taking the copies
// out into the target's landed copies, recording every restore request.
type restoreTernClient struct {
	mockTernClient
	mu       sync.Mutex
	targets  map[string]*restoreTarget
	requests []*ternv1.RestorePendingDropRequest
}

func (c *restoreTernClient) IsRemote() bool { return true }

func (c *restoreTernClient) ListPendingDrops(_ context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	target := c.targets[req.GetTarget()]
	if target == nil {
		return &ternv1.ListPendingDropsResponse{QuarantineEnabled: true}, nil
	}
	if target.unreachable {
		return nil, grpcstatus.Error(grpccodes.Unavailable, "connection refused")
	}
	if target.outdated {
		return nil, fmt.Errorf("list pending drops on %s: %w", req.GetTarget(), tern.ErrPendingDropsUnimplemented)
	}
	if target.noQuarantine {
		return nil, fmt.Errorf("list pending drops on %s: %w", req.GetTarget(), tern.ErrPendingDropsUnsupported)
	}
	return &ternv1.ListPendingDropsResponse{QuarantineEnabled: true, Copies: target.copies}, nil
}

func (c *restoreTernClient) RestorePendingDrop(_ context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, req)
	target := c.targets[req.GetTarget()]
	if target == nil {
		return &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND}, nil
	}
	if target.unreachable || target.stopsAnswering {
		return nil, grpcstatus.Error(grpccodes.Unavailable, "connection refused")
	}
	if target.restoreOutdated {
		return nil, fmt.Errorf("restore pending drop on %s: %w", req.GetTarget(), tern.ErrPendingDropRestoreUnimplemented)
	}
	var copies []*ternv1.PendingDropCopy
	for _, copied := range target.copies {
		if copied.GetDropId() == req.GetDropId() {
			copies = append(copies, copied)
		}
	}
	if target.restoredEarlier && len(copies) > 0 {
		return &ternv1.RestorePendingDropResponse{AlreadyRestored: copies, ServerIdentity: target.server}, nil
	}
	if len(copies) == 0 {
		if len(target.landed) > 0 {
			return &ternv1.RestorePendingDropResponse{AlreadyRestored: target.landed, ServerIdentity: target.server}, nil
		}
		return &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND}, nil
	}
	if req.GetCheckOnly() {
		if target.checkRefusal != ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED {
			return &ternv1.RestorePendingDropResponse{Refusal: target.checkRefusal, RefusedCopy: copies[0], ServerIdentity: target.server}, nil
		}
		return &ternv1.RestorePendingDropResponse{Copies: copies, ServerIdentity: target.server}, nil
	}
	if target.expires {
		target.copies = nil
		return &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND, ServerIdentity: target.server}, nil
	}
	if target.renameRefusal != ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED {
		return &ternv1.RestorePendingDropResponse{Refusal: target.renameRefusal, RefusedCopy: copies[0], ServerIdentity: target.server}, nil
	}
	if target.incomplete {
		last := copies[len(copies)-1]
		target.copies = []*ternv1.PendingDropCopy{last}
		target.landed = append(target.landed, copies[:len(copies)-1]...)
		return &ternv1.RestorePendingDropResponse{Copies: copies[:len(copies)-1], Incomplete: true, FailedTable: last.GetTable(), ServerIdentity: target.server}, nil
	}
	target.copies = nil
	target.landed = append(target.landed, copies...)
	return &ternv1.RestorePendingDropResponse{Copies: copies, ServerIdentity: target.server}, nil
}

// renames returns the targets each rename, not check, was sent to, sorted,
// since a restore renames on its targets concurrently.
func (c *restoreTernClient) renames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, req := range c.requests {
		if !req.GetCheckOnly() {
			out = append(out, req.GetTarget()+":"+strings.Join(req.GetTables(), ","))
		}
	}
	slices.Sort(out)
	return out
}

func refundsCopy(table, schema, apply string) *ternv1.PendingDropCopy {
	return &ternv1.PendingDropCopy{Table: table, DropId: restoreDropID, QuarantinedAt: "2026-12-08T14:30:22.123Z", SourceNamespace: schema, SourceTable: "refunds", ApplyIdentifier: apply}
}

func completedDropApply() *storage.Apply {
	return &storage.Apply{ApplyIdentifier: "apply-drop", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Completed}
}

// newRestoreService builds a service for shop, which lives on two targets,
// shop-001 and shop-002, behind one data plane in staging. remote maps a data
// plane's apply identifier to the control plane's apply that dispatched it.
func newRestoreService(t *testing.T, applies *restoreApplyStore, remote map[string]string, client *restoreTernClient) *Service {
	t.Helper()
	return newRestoreServiceWithStorage(t, &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies, operations: &restoreOperationStore{remote: remote}}, client, "shop-001", "shop-002")
}

// newRestoreServiceWithStorage is newRestoreService over a storage the test
// builds, such as one that also stores the applies a rollback queues, with
// shop on targets.
func newRestoreServiceWithStorage(t *testing.T, store storage.Storage, client *restoreTernClient, targets ...string) *Service {
	t.Helper()
	entries := make([]TargetEntry, 0, len(targets))
	for _, target := range targets {
		entries = append(entries, TargetEntry{Target: target})
	}
	svc := New(store, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{
					"staging": {Deployment: "dataplane", Targets: entries},
				},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)
	return svc
}

func postRestore(t *testing.T, svc *Service, body string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pending-drops/restore", strings.NewReader(body)))
	return rec
}

func restoreBody(dropID string) string {
	return `{"environment":"staging","drop_id":"` + dropID + `"}`
}

func decodeRestore(t *testing.T, rec *httptest.ResponseRecorder) apitypes.PendingDropRestoreResponse {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp apitypes.PendingDropRestoreResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	return resp
}

func errorMessage(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	return body.Error
}

// An apply dropped refunds from shop, which lives on two targets, and each
// target quarantined its copy under the same drop ID. One restore, named by
// that ID alone, checks both targets and then renames exactly the copies the
// check returned, under the held apply target, and reports each target.
func TestRestorePendingDropRenamesTheDropOnEveryTarget(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
		"shop-002": {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
	}}
	svc := newRestoreService(t, applies, nil, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.Equal(t, "shop", resp.Database)
	assert.Equal(t, "apply-drop", resp.ApplyID)
	assert.Equal(t, "refunds", resp.SourceTable)
	assert.True(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	for i, want := range []string{"20261208143022123_refunds", "20261208143022456_refunds"} {
		assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[i].Outcome)
		require.Len(t, resp.Targets[i].Restored, 1)
		assert.Equal(t, want, resp.Targets[i].Restored[0].Table)
		assert.Equal(t, "refunds", resp.Targets[i].Restored[0].SourceTable)
	}
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds", "shop-002:20261208143022456_refunds"}, client.renames())
	assert.Equal(t, []string{"shop/mysql/staging"}, applies.held)
}

// A freeze covers all of staging while an operator restores refunds. The
// restore only puts back a table a drop set aside, so the freeze does not hold
// it: both targets rename their copy, as they would with no freeze.
func TestRestorePendingDropGoesThroughAFreeze(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
		"shop-002": {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
	}}
	store := &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies, operations: &restoreOperationStore{}, freezes: newGateFreezeStore(t, gateTestFreeze("freeze-incident"))}
	svc := newRestoreServiceWithStorage(t, store, client, "shop-001", "shop-002")

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.True(t, resp.Complete)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds", "shop-002:20261208143022456_refunds"}, client.renames())
}

// The environment also runs ledger, whose engine has no quarantine. Its
// server cannot hold the drop, so the search leaves it out instead of failing,
// and shop's drop is restored.
func TestRestorePendingDropLeavesOutServersWithoutAQuarantine(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001":   {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
		"shop-002":   {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
		"ledger-001": {noQuarantine: true},
	}}
	svc := newRestoreService(t, applies, nil, client)
	svc.config.Databases["ledger"] = DatabaseConfig{
		Type: storage.DatabaseTypePostgres,
		Environments: map[string]EnvironmentConfig{
			"staging": {Deployment: "dataplane", Targets: []TargetEntry{{Target: "ledger-001"}}},
		},
	}

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.Equal(t, "shop", resp.Database)
	assert.True(t, resp.Complete)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds", "shop-002:20261208143022456_refunds"}, client.renames())
}

// shop's drop sits on shop-001 and shop-002, and ledger's server cannot be
// read: its data plane does not answer, or predates listing the quarantine.
// The drop's apply names shop, which does not execute against ledger's
// server, so that server cannot hold a copy and the restore goes on without
// it. When no copy is found, the unread server may hold the drop, so the
// search fails instead of answering that the drop does not exist.
func TestRestorePendingDropGoesOnWithoutAnotherDatabasesUnreadServer(t *testing.T) {
	ledgerServers := map[string]*restoreTarget{
		"the data plane does not answer":  {unreachable: true},
		"the data plane predates listing": {outdated: true},
	}
	for name, ledger := range ledgerServers {
		t.Run(name, func(t *testing.T) {
			applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
			client := &restoreTernClient{targets: map[string]*restoreTarget{
				"shop-001":   {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002":   {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
				"ledger-001": ledger,
			}}
			svc := newRestoreService(t, applies, nil, client)
			addLedgerDatabase(svc)

			resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

			assert.Equal(t, "shop", resp.Database)
			assert.True(t, resp.Complete)
			assert.Equal(t, []string{"shop-001:20261208143022123_refunds", "shop-002:20261208143022456_refunds"}, client.renames())
		})
	}

	t.Run("no copy is found", func(t *testing.T) {
		applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
		client := &restoreTernClient{targets: map[string]*restoreTarget{"ledger-001": {unreachable: true}}}
		svc := newRestoreService(t, applies, nil, client)
		addLedgerDatabase(svc)

		rec := postRestore(t, svc, restoreBody(restoreDropID))

		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
		assert.Contains(t, errorMessage(t, rec), "SchemaBot could not read the quarantine of ledger-001, so it cannot tell where drop-3e9b0c7d21a4f586 is. Nothing was restored.")
		assert.Empty(t, client.renames())
	})
}

// addLedgerDatabase adds ledger, a MySQL database on its own server,
// ledger-001, behind the same data plane as shop.
func addLedgerDatabase(svc *Service) {
	svc.config.Databases["ledger"] = DatabaseConfig{
		Type: storage.DatabaseTypeMySQL,
		Environments: map[string]EnvironmentConfig{
			"staging": {Deployment: "dataplane", Targets: []TargetEntry{{Target: "ledger-001"}}},
		},
	}
}

// Whether a server can hold the drop is its engine's to say, not the
// database's type: ledger runs on an engine of another type that implements
// the quarantine, so the search reads its server and restores its drop.
func TestRestorePendingDropFindsADropOnAnyEngineWithAQuarantine(t *testing.T) {
	ledgerApply := &storage.Apply{ApplyIdentifier: "apply-ledger", Database: "ledger", DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", State: state.Apply.Completed}
	applies := &restoreApplyStore{applies: []*storage.Apply{ledgerApply}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"ledger-001": {server: "uuid-9", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "ledger", "apply-ledger")}},
	}}
	svc := newRestoreService(t, applies, nil, client)
	svc.config.Databases["ledger"] = DatabaseConfig{
		Type: storage.DatabaseTypePostgres,
		Environments: map[string]EnvironmentConfig{
			"staging": {Deployment: "dataplane", Targets: []TargetEntry{{Target: "ledger-001"}}},
		},
	}

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.Equal(t, "ledger", resp.Database)
	assert.Equal(t, "apply-ledger", resp.ApplyID)
	assert.True(t, resp.Complete)
	assert.Equal(t, []string{"ledger-001:20261208143022123_refunds"}, client.renames())
	assert.Equal(t, []string{"ledger/postgres/staging"}, applies.held)
}

// A data plane records the apply it executed, not the control plane's. The
// restore maps that identifier back to the apply that dispatched it to find
// the database.
func TestRestorePendingDropFindsTheDatabaseThroughTheDispatchedApply(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "remote-7")}},
	}}
	svc := newRestoreService(t, applies, map[string]string{"remote-7": "apply-drop"}, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.True(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[0].Outcome)
	assert.Equal(t, apitypes.PendingDropRestoreNoCopy, resp.Targets[1].Outcome)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, client.renames())
}

// Two targets that reach the same server see the same schemas, so the copies
// are renamed once, through the first target.
func TestRestorePendingDropRenamesASharedServersCopiesOnce(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	copies := []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: copies},
		"shop-002": {server: "uuid-1", copies: copies},
	}}
	svc := newRestoreService(t, applies, nil, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.True(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[0].Outcome)
	assert.Equal(t, apitypes.PendingDropRestoreSameServer, resp.Targets[1].Outcome)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, client.renames())
}

// A rename that fails after both targets passed the check leaves that target
// holding its copy. The other target is still restored, and the response says
// the restore is not complete and which table is left.
func TestRestorePendingDropReportsATargetLeftHoldingItsCopy(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", incomplete: true, copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
		"shop-002": {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
	}}
	svc := newRestoreService(t, applies, nil, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.False(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreNotRestored, resp.Targets[0].Outcome)
	assert.Equal(t, []string{"20261208143022123_refunds"}, resp.Targets[0].NotRestored)
	assert.Equal(t, "the server logs say why a rename failed", resp.Targets[0].Reason)
	assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[1].Outcome)
}

// A restore that left one target holding its copy is run again. The target
// the first run restored now holds no copy, and reports the one an earlier
// restore renamed back, so the retry renames only on the target still holding
// its copy and reports the other as already restored.
func TestRestorePendingDropRetryRenamesOnlyWhatIsLeft(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", incomplete: true, copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
		"shop-002": {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
	}}
	svc := newRestoreService(t, applies, nil, client)
	require.False(t, decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID))).Complete)
	client.targets["shop-001"].incomplete = false
	client.requests = nil

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.True(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[0].Outcome)
	require.Len(t, resp.Targets[0].Restored, 1)
	assert.Equal(t, "20261208143022123_refunds", resp.Targets[0].Restored[0].Table)
	assert.Equal(t, apitypes.PendingDropRestoreAlreadyRestored, resp.Targets[1].Outcome)
	require.Len(t, resp.Targets[1].Restored, 1)
	assert.Equal(t, "20261208143022456_refunds", resp.Targets[1].Restored[0].Table)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, client.renames())
}

// A target whose rename fails as a whole still holds every copy it was asked
// to rename, and the response names each of them. A target whose copy expired
// between the check and the rename names none, since running the restore again
// cannot bring it back.
func TestRestorePendingDropNamesEveryCopyATargetStillHolds(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", renameRefusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, copies: []*ternv1.PendingDropCopy{
			refundsCopy("20261208143022123_refunds", "shop_eu", "apply-drop"), refundsCopy("20261208143022124_refunds", "shop_us", "apply-drop"),
		}},
		"shop-002": {server: "uuid-2", expires: true, copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
	}}
	svc := newRestoreService(t, applies, nil, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.False(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreNotRestored, resp.Targets[0].Outcome)
	assert.Equal(t, []string{"20261208143022123_refunds", "20261208143022124_refunds"}, resp.Targets[0].NotRestored)
	assert.Equal(t, "a table took the source name after the check", resp.Targets[0].Reason)
	assert.Equal(t, apitypes.PendingDropRestoreNotRestored, resp.Targets[1].Outcome)
	assert.Empty(t, resp.Targets[1].NotRestored)
	assert.Equal(t, "its copy left the quarantine after the check", resp.Targets[1].Reason)
}

// A drop ID names no database, so the restore finds the database from the
// apply that made the drop before it can authorize the caller. A refusal that
// names that apply, such as a drop made in another environment, waits for the
// authorization, so a caller scoped to another database learns nothing about
// it.
func TestRestorePendingDropAuthorizesBeforeNamingTheApply(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{{ApplyIdentifier: "apply-1", Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "production", State: state.Apply.Completed}}}
	svc := New(&mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: applies, operations: &restoreOperationStore{}}, scopedWriteConfig(), nil, slog.New(slog.DiscardHandler))
	svc.RegisterTernClient("orders", "staging", sweepQuarantine())
	svc.RegisterTernClient("payments", "staging", &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{QuarantineEnabled: true}})
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	ctx := auth.WithUser(t.Context(), &auth.User{Subject: "bob", Groups: []string{"payments-team"}})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pending-drops/restore", strings.NewReader(restoreBody(restoreDropID))))

	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "apply-1")
	assert.NotContains(t, rec.Body.String(), "production")
}

// Anything the check can know refuses the whole restore before a single table
// is renamed on any target, so one command never restores a drop on some
// targets and leaves it on others it could have known about.
func TestRestorePendingDropRefusesBeforeRenamingAnything(t *testing.T) {
	cases := map[string]struct {
		applies  []*storage.Apply
		targets  map[string]*restoreTarget
		body     string
		status   int
		contains string
	}{
		"the source table exists on one target": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002": {server: "uuid-2", checkRefusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
			},
			status:   http.StatusConflict,
			contains: "Table shop.refunds already exists on shop-002",
		},
		"a target cannot be reached during the check": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002": {server: "uuid-2", stopsAnswering: true, copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
			},
			status:   http.StatusServiceUnavailable,
			contains: "SchemaBot could not reach shop-002, so it cannot check its copy of drop-3e9b0c7d21a4f586. Nothing was restored.",
		},
		"two targets on one server cover different copies": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{
					refundsCopy("20261208143022123_refunds", "shop", "apply-drop"), refundsCopy("20261208143022456_refunds", "shop_2", "apply-drop"),
				}},
			},
			status:   http.StatusConflict,
			contains: "shop-002 shares a server with another target",
		},
		"an apply of the database is still running": {
			applies: []*storage.Apply{completedDropApply(), {ApplyIdentifier: "apply-next", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Running}},
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
			},
			status:   http.StatusConflict,
			contains: "Apply apply-next is running on shop/staging.",
		},
		"a quarantine cannot be read during the search": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002": {unreachable: true},
			},
			status:   http.StatusServiceUnavailable,
			contains: "SchemaBot could not read the quarantine of shop-002, so it cannot tell where drop-3e9b0c7d21a4f586 is. Nothing was restored.",
		},
		"no target holds the drop": {
			targets:  map[string]*restoreTarget{},
			status:   http.StatusNotFound,
			contains: "No quarantined table has ID drop-3e9b0c7d21a4f586 in staging.",
		},
		"the drop's apply is unknown": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-gone")}},
			},
			status:   http.StatusConflict,
			contains: "SchemaBot has no record of the apply that quarantined drop-3e9b0c7d21a4f586",
		},
		"a data plane predates listing the quarantine": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
				"shop-002": {outdated: true},
			},
			status:   http.StatusNotImplemented,
			contains: "A data plane for staging runs a SchemaBot version that cannot restore pending drops.",
		},
		"one data plane does not answer and another predates listing the quarantine": {
			targets: map[string]*restoreTarget{
				"shop-001": {unreachable: true},
				"shop-002": {outdated: true},
			},
			status:   http.StatusNotImplemented,
			contains: "A data plane for staging runs a SchemaBot version that cannot restore pending drops.",
		},
		"a copy an earlier restore renamed back names another apply": {
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", landed: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-other")}},
				"shop-002": {server: "uuid-2", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022456_refunds", "shop", "apply-drop")}},
			},
			status:   http.StatusConflict,
			contains: "A copy of drop-3e9b0c7d21a4f586 on shop-001 was quarantined by apply apply-other, not apply-drop",
		},
		"the drop was made in another environment": {
			applies: []*storage.Apply{{ApplyIdentifier: "apply-drop", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "production", State: state.Apply.Completed}},
			targets: map[string]*restoreTarget{
				"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
			},
			status:   http.StatusConflict,
			contains: "Restore it with -e production.",
		},
		"the ID is not a drop ID": {
			body:     restoreBody("refunds"),
			status:   http.StatusBadRequest,
			contains: `"refunds" is not a drop ID.`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			applies := tc.applies
			if applies == nil {
				applies = []*storage.Apply{completedDropApply()}
			}
			client := &restoreTernClient{targets: tc.targets}
			svc := newRestoreService(t, &restoreApplyStore{applies: applies}, nil, client)
			body := tc.body
			if body == "" {
				body = restoreBody(restoreDropID)
			}

			rec := postRestore(t, svc, body)

			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			assert.Contains(t, errorMessage(t, rec), tc.contains)
			assert.Empty(t, client.renames(), "a refused restore must rename nothing")
		})
	}
}

// shop keeps refunds in two namespaces, and its engine keeps each dropped
// copy under its source table's name in a quarantine namespace of its own, so
// one target holds two copies named refunds. The restore tells them apart by
// their quarantine namespaces: the rename names each table beside the
// namespace that holds it, and the response reports the namespace of each
// copy it restored.
func TestRestorePendingDropTellsApartCopiesThatShareATableName(t *testing.T) {
	applies := &restoreApplyStore{applies: []*storage.Apply{completedDropApply()}}
	eu := refundsCopy("refunds", "shop_eu", "apply-drop")
	eu.QuarantineNamespace = "_pending_drops_20261208143022123_refunds"
	us := refundsCopy("refunds", "shop_us", "apply-drop")
	us.QuarantineNamespace = "_pending_drops_20261208143022124_refunds"
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{us, eu}},
	}}
	svc := newRestoreService(t, applies, nil, client)

	resp := decodeRestore(t, postRestore(t, svc, restoreBody(restoreDropID)))

	assert.True(t, resp.Complete)
	require.Len(t, resp.Targets, 2)
	assert.Equal(t, apitypes.PendingDropRestoreRestored, resp.Targets[0].Outcome)
	assert.Equal(t, apitypes.PendingDropRestoreNoCopy, resp.Targets[1].Outcome)
	require.Len(t, resp.Targets[0].Restored, 2)
	var restored []string
	for _, copied := range resp.Targets[0].Restored {
		restored = append(restored, copied.QuarantineNamespace+"."+copied.Table)
	}
	assert.ElementsMatch(t, []string{"_pending_drops_20261208143022123_refunds.refunds", "_pending_drops_20261208143022124_refunds.refunds"}, restored)

	var renamed []*ternv1.RestorePendingDropRequest
	for _, req := range client.requests {
		if !req.GetCheckOnly() {
			renamed = append(renamed, req)
		}
	}
	require.Len(t, renamed, 1)
	assert.Equal(t, []string{"refunds", "refunds"}, renamed[0].GetTables())
	assert.Equal(t, []string{"_pending_drops_20261208143022123_refunds", "_pending_drops_20261208143022124_refunds"}, renamed[0].GetQuarantineNamespaces())
}

// A copy is named by its quarantine namespace and table together, so two
// copies of one table in different namespaces never cover each other, and a
// copy from a data plane that does not report its namespace is named by its
// table alone. A rename names namespaces only when a copy has one, in the
// order of the tables.
func TestCopyNamesAndRenameRequest(t *testing.T) {
	inA := &ternv1.PendingDropCopy{QuarantineNamespace: "quarantine_b", Table: "refunds"}
	inB := &ternv1.PendingDropCopy{QuarantineNamespace: "quarantine_a", Table: "refunds"}
	bare := &ternv1.PendingDropCopy{Table: "20261208143022123_orders"}

	assert.Equal(t, []string{"quarantine_a.refunds", "quarantine_b.refunds"}, copyNames([]*ternv1.PendingDropCopy{inA, inB}))
	assert.Equal(t, []string{"20261208143022123_orders"}, copyNames([]*ternv1.PendingDropCopy{bare}))

	req := renameRequest([]*ternv1.PendingDropCopy{inA, inB})
	assert.Equal(t, []string{"refunds", "refunds"}, req.GetTables())
	assert.Equal(t, []string{"quarantine_a", "quarantine_b"}, req.GetQuarantineNamespaces())

	req = renameRequest([]*ternv1.PendingDropCopy{bare})
	assert.Equal(t, []string{"20261208143022123_orders"}, req.GetTables())
	assert.Empty(t, req.GetQuarantineNamespaces())

	assert.Equal(t, []string{"refunds"}, stillHeld([]*ternv1.PendingDropCopy{inA, inB}, []*ternv1.PendingDropCopy{inB}),
		"a renamed copy of the same table in another namespace does not cover this one")
}

// While data planes on two versions run, one MySQL copy can come back named
// by its table alone from one and beside its namespace from the other. A
// restore compares such sets by table, so a shared server restores the copy
// once and a renamed copy is never reported as still held.
func TestCopiesCompareAcrossDataPlaneVersions(t *testing.T) {
	named := &ternv1.PendingDropCopy{QuarantineNamespace: "_pending_drops", Table: "20261208143022123_orders"}
	bare := &ternv1.PendingDropCopy{Table: "20261208143022123_orders"}
	other := &ternv1.PendingDropCopy{Table: "20261208143022124_refunds"}

	assert.True(t, sameCopies([]*ternv1.PendingDropCopy{named}, []*ternv1.PendingDropCopy{bare}))
	assert.False(t, sameCopies([]*ternv1.PendingDropCopy{named}, []*ternv1.PendingDropCopy{other}))
	coveredNames, names := comparableNames([]*ternv1.PendingDropCopy{named}, []*ternv1.PendingDropCopy{bare, other})
	assert.Equal(t, []string{"20261208143022123_orders"}, coveredNames)
	assert.Equal(t, []string{"20261208143022123_orders", "20261208143022124_refunds"}, names)
	assert.True(t, slicesOverlap(coveredNames, names))

	assert.Empty(t, stillHeld([]*ternv1.PendingDropCopy{named}, []*ternv1.PendingDropCopy{bare}))
	assert.Equal(t, []string{"20261208143022124_refunds"}, stillHeld([]*ternv1.PendingDropCopy{named, other}, []*ternv1.PendingDropCopy{bare}))
}
