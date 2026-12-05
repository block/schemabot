//go:build integration

package api

import (
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

const (
	runningApplyOrdersDDL   = "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"
	runningApplyInvoicesDDL = "ALTER TABLE `invoices` ADD COLUMN `note` varchar(255)"
)

// runningApplyPlanClient plans two changes against the target: the index on
// orders, and a column on invoices the running apply does not make.
func runningApplyPlanClient() *mockTernClient {
	return &mockTernClient{isRemote: true, planResp: &ternv1.PlanResponse{
		PlanId: "plan-new",
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{
				{TableName: "orders", Ddl: "alter table orders add index idx_status (status)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
				{TableName: "invoices", Ddl: runningApplyInvoicesDDL, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
			},
		}},
	}}
}

// runningApplyFixture is storage holding an apply on payments in staging, in
// the given state, with the stored plan it was created from, which adds the
// index on orders, and the service that plans against the same database.
func runningApplyFixture(t *testing.T, applyState string) (*Service, storage.Storage) {
	t.Helper()
	ctx := t.Context()
	db, err := sql.Open("block-mysql", newStorageDatabaseWithSchema(t).DSN)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(ctx))
	t.Cleanup(func() { utils.CloseAndLog(db) })
	st := mysqlstore.New(db)

	planID, err := st.Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: "plan-running-apply",
		Database:       "payments",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     DefaultDeployment,
		Target:         "payments-staging-target",
		Environment:    "staging",
		Namespaces: map[string]*storage.NamespacePlanData{"payments": {Tables: []storage.TableChange{
			{Namespace: "payments", Table: "orders", Operation: "alter", DDL: runningApplyOrdersDDL},
		}}},
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)
	_, err = st.Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-running-example",
		PlanID:          planID,
		Database:        "payments",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Deployment:      DefaultDeployment,
		Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
		State:           applyState,
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{}),
	})
	require.NoError(t, err)

	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"payments": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Target: "payments-staging-target", Deployment: DefaultDeployment}},
			},
		},
		TernDeployments: TernConfig{DefaultDeployment: {"staging": "localhost:9090"}},
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(st, cfg, map[string]tern.Client{DefaultDeployment + "/staging": runningApplyPlanClient()}, logger), st
}

func postPlan(t *testing.T, svc *Service) apitypes.PlanResponse {
	t.Helper()
	body := `{"database":"payments","environment":"staging","type":"mysql","repository":"octo/payments","schema_files":{"payments":{"files":{"orders.sql":"CREATE TABLE orders (id bigint primary key)"}}}}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", strings.NewReader(body))
	rec := httptest.NewRecorder()
	svc.handlePlan(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp apitypes.PlanResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	return resp
}

// While an apply is building the index a plan proposes, the plan response
// names that apply and its state, marks the index as being applied by it, and
// leaves the column the apply does not make unmarked. The apply's statement is
// stored in one layout and planned in another, and still matches.
func TestHandlePlan_NamesTheRunningApplyAndMarksWhatItCovers(t *testing.T) {
	svc, _ := runningApplyFixture(t, state.Apply.Running)

	resp := postPlan(t, svc)

	require.NotNil(t, resp.RunningApply)
	assert.Equal(t, "apply-running-example", resp.RunningApply.ApplyID)
	assert.Equal(t, state.Apply.Running, resp.RunningApply.State)
	require.Len(t, resp.Changes, 1)
	tables := resp.Changes[0].TableChanges
	require.Len(t, tables, 2)
	for _, table := range tables {
		switch table.TableName {
		case "orders":
			assert.Equal(t, "apply-running-example", table.BeingAppliedBy, "the index the running apply is building is marked")
		case "invoices":
			assert.Empty(t, table.BeingAppliedBy, "a change the running apply does not make is not marked")
		default:
			t.Fatalf("unexpected table %q in the plan", table.TableName)
		}
	}
}

// An apply that has ended no longer holds the database, so the plan names no
// apply and marks nothing, however closely its statements match.
func TestHandlePlan_IgnoresAnApplyThatHasEnded(t *testing.T) {
	for _, ended := range []string{state.Apply.Completed, state.Apply.Failed, state.Apply.Cancelled} {
		t.Run(ended, func(t *testing.T) {
			svc, _ := runningApplyFixture(t, ended)

			resp := postPlan(t, svc)

			assert.Nil(t, resp.RunningApply)
			for _, table := range resp.Changes[0].TableChanges {
				assert.Empty(t, table.BeingAppliedBy)
			}
		})
	}
}

// A plan response from a server with no running apply carries neither field,
// which is every response a client of an earlier release already reads.
func TestHandlePlan_OmitsTheRunningApplyFieldsWhenNoneHoldsTheDatabase(t *testing.T) {
	svc, _ := runningApplyFixture(t, state.Apply.Completed)
	body := `{"database":"payments","environment":"staging","type":"mysql","repository":"octo/payments","schema_files":{"payments":{"files":{"orders.sql":"CREATE TABLE orders (id bigint primary key)"}}}}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", strings.NewReader(body))
	rec := httptest.NewRecorder()

	svc.handlePlan(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), "running_apply")
	assert.NotContains(t, rec.Body.String(), "being_applied_by")
}
