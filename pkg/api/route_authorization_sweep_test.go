package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/auth"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// sweepPlanStore serves the sweep's stored-plan resolutions: Get resolves the
// apply path's plan lookup, GetByID resolves the rollback source plan.
type sweepPlanStore struct {
	mockPlanLookupStore
	byID *storage.Plan
}

func (s *sweepPlanStore) GetByID(context.Context, int64) (*storage.Plan, error) {
	return s.byID, nil
}

// staticTaskStore returns a fixed task list for any database.
type staticTaskStore struct {
	storage.TaskStore
	tasks []*storage.Task
}

func (s *staticTaskStore) GetByDatabase(context.Context, string) ([]*storage.Task, error) {
	return s.tasks, nil
}

// The forward-auth middleware admits every operator-group member to every
// write-tier route before the target database is known, so per-database scope
// exists only if each mutating handler individually re-establishes it. This
// sweep walks the service's complete route table with the same tier rule the
// middleware applies, drives every write-tier route as a scoped operator whose
// grant does not cover the fixture's target, and requires a 403. A mutating
// route without a fixture fails the sweep — a new endpoint cannot ship until
// it proves it denies scoped operators by default.
func TestMutatingRoutesDenyScopedOperatorByDefault(t *testing.T) {
	operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}
	runMutatingRouteSweep(t, scopedWriteConfig(), operator, false, nil)
}

// A freeze group lets its members set and lift freezes and approve overrides, and nothing else. The
// same sweep, driven as a caller in freeze.groups and no other group, requires
// a 403 from every other write route, including routes added later, and no
// 403 from the two freeze writes.
func TestMutatingRoutesDenyFreezeOnlyCallerByDefault(t *testing.T) {
	cfg := scopedWriteConfig()
	cfg.Freeze = FreezeConfig{Groups: []string{"incident-commanders"}}
	commander := &auth.User{Subject: "ida", Groups: []string{"incident-commanders"}}
	runMutatingRouteSweep(t, cfg, commander, false, map[string]bool{
		"POST /api/freezes":           true,
		"POST /api/freezes/{id}/lift": true,

		"POST /api/freezes/overrides/{id}/approve": true,
	})
}

// A control group lets its members run the control commands on their own
// database's applies, and nothing else. The sweep, driven as a verified caller
// in the orders database's control group and no other group, requires a 403
// from every other write route, including routes added later, and no 403 from
// the control routes.
func TestMutatingRoutesDenyControlOnlyCallerByDefault(t *testing.T) {
	cfg := scopedWriteConfig()
	db := cfg.Databases["orders"]
	db.ControlGroups = []string{"orders-control"}
	cfg.Databases["orders"] = db
	controller := &auth.User{Subject: "carol", Groups: []string{"orders-control"}}
	runMutatingRouteSweep(t, cfg, controller, true, map[string]bool{
		"POST /api/stop":        true,
		"POST /api/start":       true,
		"POST /api/cutover":     true,
		"POST /api/cancel":      true,
		"POST /api/release":     true,
		"POST /api/revert":      true,
		"POST /api/skip-revert": true,
	})
}

// runMutatingRouteSweep drives every write-tier route as caller and requires a
// 403 from each route not in allowed, and anything but a 403 from each route
// in it. verified says whether the caller's identity came from the
// authenticating proxy rather than a loopback break-glass request.
func runMutatingRouteSweep(t *testing.T, cfg *ServerConfig, caller *auth.User, verified bool, allowed map[string]bool) {
	t.Helper()
	// Every stored object resolves to the orders database, which the
	// payments-team operator's grant does not cover. The rollback source
	// chain (completed apply -> plan with captured original files -> latest
	// completed task) is fully consistent so the rollback route reaches its
	// authorization check rather than failing input validation first.
	sourcePlan := &storage.Plan{
		ID:          7,
		Database:    "orders",
		Environment: "staging",
		Namespaces: map[string]*storage.NamespacePlanData{
			"orders": {OriginalFilesCaptured: true},
		},
	}
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-1",
		Database:        "orders",
		DatabaseType:    "mysql",
		Environment:     "staging",
		State:           state.Apply.Completed,
		PlanID:          7,
	}
	task := &storage.Task{
		ApplyID:      42,
		PlanID:       7,
		Database:     "orders",
		DatabaseType: "mysql",
		Environment:  "staging",
		State:        state.Task.Completed,
	}
	st := &mockStorageWithApplyStores{
		plans: &sweepPlanStore{
			mockPlanLookupStore: mockPlanLookupStore{plan: &storage.Plan{
				PlanIdentifier: "plan-1",
				Database:       "orders",
				Environment:    "staging",
			}},
			byID: sourcePlan,
		},
		applies: &staticApplyStore{apply: apply},
		tasks:   &staticTaskStore{tasks: []*storage.Task{task}},
		locks:   &recordingLockStore{},
	}

	controlBody := `{"apply_id":"apply-1","environment":"staging"}`
	lockBody := `{"database":"orders","database_type":"mysql","owner":"sweep"}`
	fixtures := map[string]string{
		"POST /api/plan":                  `{"database":"orders","environment":"staging","type":"mysql","schema_files":{"default":{"files":{"t.sql":"CREATE TABLE t (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"}}}}`,
		"POST /api/apply":                 `{"plan_id":"plan-1","environment":"staging"}`,
		"POST /api/cutover":               controlBody,
		"POST /api/stop":                  controlBody,
		"POST /api/cancel":                controlBody,
		"POST /api/start":                 controlBody,
		"POST /api/release":               controlBody,
		"POST /api/revert":                controlBody,
		"POST /api/skip-revert":           controlBody,
		"POST /api/rollback/plan":         controlBody,
		"POST /api/locks/acquire":         lockBody,
		"DELETE /api/locks":               lockBody,
		"POST /api/settings":              `{"key":"pause_applies","value":"true"}`,
		"POST /api/freezes":               `{"environment":"staging","reason":"incident"}`,
		"POST /api/freezes/{id}/lift":     `{}`,
		"POST /api/pending-drops/restore": `{"environment":"staging","drop_id":"drop-3e9b0c7d21a4f586"}`,
		"POST /api/checks/scan":           `{}`,
		"POST /api/checks/synthesize":     `{}`,
		"POST /api/checks/repos":          `{}`,
		// The storage schema routes take no database — they are about
		// SchemaBot's own bookkeeping database — so a scoped operator is denied
		// on the admin requirement itself rather than on a target outside their
		// grant.
		"POST /api/storage/schema/plan":  `{}`,
		"POST /api/storage/schema/apply": `{}`,

		"POST /api/freezes/overrides/{id}/approve": `{}`,
	}

	svc := New(st, cfg, nil, slog.New(slog.DiscardHandler))
	// A restore finds its database from the apply that quarantined the copy,
	// so each staging database's quarantine answers with a copy apply-1 made.
	// A database configured by DSN executes through a deployment of its own
	// name.
	svc.RegisterTernClient("orders", "staging", sweepQuarantine())
	svc.RegisterTernClient("payments", "staging", sweepQuarantine())
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	used := make(map[string]bool)
	for _, route := range svc.apiRoutes() {
		method, path, found := strings.Cut(route.pattern, " ")
		require.Truef(t, found, "route pattern %q must be METHOD /path", route.pattern)
		if auth.TierForRequest(method, path) == auth.TierRead {
			continue
		}

		t.Run(fmt.Sprintf("%s %s", method, path), func(t *testing.T) {
			body, ok := fixtures[route.pattern]
			require.Truef(t, ok,
				"mutating route %q has no scoped-operator denial fixture: add one here and ensure the handler enforces an authorizeDirect* check before mutating anything",
				route.pattern)
			used[route.pattern] = true

			ctx := auth.WithUser(t.Context(), caller)
			if verified {
				ctx = auth.WithVerifiedUser(t.Context(), caller)
			}
			req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if allowed[route.pattern] {
				assert.NotEqualf(t, http.StatusForbidden, rec.Code,
					"%s must be admitted to this route; got 403 body %q", caller.Subject, rec.Body.String())
				return
			}
			assert.Equalf(t, http.StatusForbidden, rec.Code,
				"%s is outside their grant and must be denied with 403; got %d body %q", caller.Subject, rec.Code, rec.Body.String())
		})
	}

	for pattern := range fixtures {
		assert.Truef(t, used[pattern], "fixture %q matches no registered mutating route; remove it", pattern)
	}
	for pattern := range allowed {
		assert.Truef(t, used[pattern], "allowed route %q matches no registered mutating route", pattern)
	}
}

// sweepQuarantine is a quarantine holding one copy of drop-3e9b0c7d21a4f586,
// quarantined by apply-1, so a restore of that drop reaches its authorization
// check against the database apply-1 belongs to.
func sweepQuarantine() *pendingDropsTernClient {
	return &pendingDropsTernClient{resp: &ternv1.ListPendingDropsResponse{
		QuarantineEnabled: true,
		Copies: []*ternv1.PendingDropCopy{{
			Table: "20261208143022123_refunds", DropId: "drop-3e9b0c7d21a4f586", SourceTable: "refunds", ApplyIdentifier: "apply-1",
		}},
	}}
}
