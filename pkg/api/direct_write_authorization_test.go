package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/storage"
)

// scopedWriteConfig returns a valid server config with one scoped-write grant:
// the payments-team operator group may mutate the payments database, and the
// instance-wide operator environment policy allows staging only, while
// schema-admins hold the deployment-wide write groups.
func scopedWriteConfig() *ServerConfig {
	return &ServerConfig{
		Auth: AuthConfig{
			Type: "forward_auth",
			ForwardAuth: ForwardAuthSettings{
				TrustedProxyCIDRs:    []string{"127.0.0.1/32"},
				WriteGroups:          []string{"schema-admins"},
				OperatorEnvironments: []string{"staging"},
			},
		},
		Databases: map[string]DatabaseConfig{
			"payments": {
				Type: "mysql",
				Environments: map[string]EnvironmentConfig{
					"staging":    {DSN: "root@tcp(localhost)/payments"},
					"production": {DSN: "root@tcp(localhost)/payments_prod"},
				},
				OperatorGroups: []string{"payments-team"},
			},
			"orders": {
				Type: "mysql",
				Environments: map[string]EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost)/orders"},
				},
			},
		},
	}
}

func TestServerConfig_ValidateOperatorScoping(t *testing.T) {
	t.Run("valid scoped grant passes", func(t *testing.T) {
		require.NoError(t, scopedWriteConfig().Validate())
	})

	t.Run("neither grants nor environments set is a no-op", func(t *testing.T) {
		cfg := scopedWriteConfig()
		db := cfg.Databases["payments"]
		db.OperatorGroups = nil
		cfg.Databases["payments"] = db
		cfg.Auth.ForwardAuth.OperatorEnvironments = nil
		require.NoError(t, cfg.Validate())
	})

	t.Run("grants without the environment policy are rejected", func(t *testing.T) {
		cfg := scopedWriteConfig()
		cfg.Auth.ForwardAuth.OperatorEnvironments = nil
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "databases.payments.operator_groups requires at least one auth.forward_auth.operator_environments entry")
	})

	t.Run("environment policy without any grant is rejected", func(t *testing.T) {
		cfg := scopedWriteConfig()
		db := cfg.Databases["payments"]
		db.OperatorGroups = nil
		cfg.Databases["payments"] = db
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "auth.forward_auth.operator_environments requires at least one databases.*.operator_groups grant")
	})

	t.Run("whitespace-only entries count as empty", func(t *testing.T) {
		cfg := scopedWriteConfig()
		cfg.Auth.ForwardAuth.OperatorEnvironments = []string{"  "}
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "operator_groups requires at least one auth.forward_auth.operator_environments entry")
	})

	t.Run("requires forward_auth", func(t *testing.T) {
		cfg := scopedWriteConfig()
		cfg.Auth.Type = "none"
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "requires auth type forward_auth")
	})

	t.Run("operator environment must exist on some database", func(t *testing.T) {
		cfg := scopedWriteConfig()
		cfg.Auth.ForwardAuth.OperatorEnvironments = []string{"staging", "sandbox"}
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), `"sandbox" is not a configured environment on any database`)
	})

	t.Run("granted database must define an operator environment", func(t *testing.T) {
		cfg := scopedWriteConfig()
		db := cfg.Databases["payments"]
		db.Environments = map[string]EnvironmentConfig{
			"production": {DSN: "root@tcp(localhost)/payments_prod"},
		}
		cfg.Databases["payments"] = db
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "databases.payments.operator_groups grant can never authorize an operation")
		assert.Contains(t, err.Error(), "staging")
	})

	t.Run("duplicate operator groups are rejected", func(t *testing.T) {
		cfg := scopedWriteConfig()
		db := cfg.Databases["payments"]
		db.OperatorGroups = []string{"payments-team", "payments-team"}
		cfg.Databases["payments"] = db
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate")
	})

	t.Run("duplicate operator environments are rejected", func(t *testing.T) {
		cfg := scopedWriteConfig()
		cfg.Auth.ForwardAuth.OperatorEnvironments = []string{"staging", "staging"}
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate")
	})
}

// Metric attributes that can arrive from request bodies are bounded to
// configured names so the authorization counter stays low-cardinality no
// matter what callers send.
func TestServerConfig_MetricAttributeBounding(t *testing.T) {
	cfg := scopedWriteConfig()

	assert.Equal(t, "payments", cfg.metricDatabaseAttribute("payments"))
	assert.Equal(t, "unconfigured", cfg.metricDatabaseAttribute("ghost"))
	assert.Equal(t, "", cfg.metricDatabaseAttribute(""))

	assert.Equal(t, "staging", cfg.metricEnvironmentAttribute("staging"))
	assert.Equal(t, "production", cfg.metricEnvironmentAttribute("production"))
	assert.Equal(t, "unconfigured", cfg.metricEnvironmentAttribute("mars"))
	assert.Equal(t, "", cfg.metricEnvironmentAttribute(""))
}

func TestServerConfig_OperatorGroupUnion(t *testing.T) {
	cfg := scopedWriteConfig()
	orders := cfg.Databases["orders"]
	orders.OperatorGroups = []string{"orders-team", "payments-team"}
	cfg.Databases["orders"] = orders

	assert.Equal(t, []string{"orders-team", "payments-team"}, cfg.OperatorGroupUnion(),
		"union is deduplicated and sorted")

	assert.Empty(t, (&ServerConfig{}).OperatorGroupUnion(), "no databases means no operator groups")
}

func TestAuthorizeDirectWrite(t *testing.T) {
	cfg := scopedWriteConfig()
	admin := &auth.User{Subject: "alice", Groups: []string{"schema-admins"}}
	operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}

	t.Run("disabled lane passes through", func(t *testing.T) {
		unscoped := scopedWriteConfig()
		db := unscoped.Databases["payments"]
		db.OperatorGroups = nil
		unscoped.Databases["payments"] = db
		unscoped.Auth.ForwardAuth.OperatorEnvironments = nil

		result := unscoped.AuthorizeDirectWrite(nil, "payments", "production")
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonScopedLaneDisabled, result.Reason)
	})

	t.Run("missing identity is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(nil, "payments", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonMissingIdentity, result.Reason)
	})

	t.Run("admin is allowed on any database and environment", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(admin, "orders", "staging")
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonAdminAllow, result.Reason)
		assert.Equal(t, "schema-admins", result.MatchedPrincipal)
	})

	t.Run("operator is allowed on their database in a granted environment", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(operator, "payments", "staging")
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonScopedAllow, result.Reason)
		assert.Equal(t, "payments-team", result.MatchedPrincipal)
	})

	t.Run("operator group slug matches an org-qualified caller group", func(t *testing.T) {
		qualified := &auth.User{Subject: "bob", Groups: []string{"example-org/payments-team"}}
		result := cfg.AuthorizeDirectWrite(qualified, "payments", "staging")
		assert.True(t, result.Allowed)
		assert.Equal(t, "payments-team", result.MatchedPrincipal,
			"the configured name is attributed, not the caller's raw group")
	})

	t.Run("operator is denied outside their granted environments", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(operator, "payments", "production")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonEnvironmentNotAllowed, result.Reason)
	})

	t.Run("operator is denied on a database without their grant", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(operator, "orders", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonNotDatabaseOperator, result.Reason)
	})

	t.Run("unknown database is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(operator, "ghost", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonMissingDatabaseConfig, result.Reason)
	})
}

func TestAuthorizeDirectDatabaseWrite(t *testing.T) {
	cfg := scopedWriteConfig()
	operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}

	t.Run("operator grant covers the database regardless of environment", func(t *testing.T) {
		result := cfg.AuthorizeDirectDatabaseWrite(operator, "payments")
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonScopedAllow, result.Reason)
		assert.Equal(t, "payments-team", result.MatchedPrincipal)
	})

	t.Run("non-operator is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectDatabaseWrite(operator, "orders")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonNotDatabaseOperator, result.Reason)
	})

	t.Run("unknown database is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectDatabaseWrite(operator, "ghost")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonMissingDatabaseConfig, result.Reason)
	})
}

func TestAuthorizeDirectAdminWrite(t *testing.T) {
	cfg := scopedWriteConfig()

	t.Run("admin is allowed", func(t *testing.T) {
		result := cfg.AuthorizeDirectAdminWrite(&auth.User{Subject: "alice", Groups: []string{"schema-admins"}})
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonAdminAllow, result.Reason)
	})

	t.Run("scoped operator is denied on database-less operations", func(t *testing.T) {
		result := cfg.AuthorizeDirectAdminWrite(&auth.User{Subject: "bob", Groups: []string{"payments-team"}})
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonNotAdmin, result.Reason)
	})

	t.Run("disabled lane passes through", func(t *testing.T) {
		result := (&ServerConfig{}).AuthorizeDirectAdminWrite(nil)
		assert.True(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonScopedLaneDisabled, result.Reason)
	})
}

// scopedDenialRequest sends the request to the handler as the given caller and
// returns the response, for asserting on handler-level scoped-write denials.
func scopedDenialRequest(t *testing.T, handler http.HandlerFunc, user *auth.User, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	ctx := auth.WithVerifiedUser(t.Context(), user)
	req := httptest.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

// A scoped operator's mutating requests are denied at the handler once the
// target database resolves outside their grant. The 403 names the principals
// that would grant access so a blocked caller knows who to ask.
func TestHandlersEnforceScopedWriteDenials(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}

	t.Run("plan denies an environment outside the grant", func(t *testing.T) {
		svc := New(&mockStorage{}, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handlePlan, operator, http.MethodPost, "/api/plan",
			`{"database":"payments","environment":"production","type":"mysql","schema_files":{"default":{"files":{"t.sql":"CREATE TABLE t (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"}}}}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "staging", "the denial lists the environments the grant allows")
		assert.Contains(t, rec.Body.String(), "schema-admins", "the denial names the groups that could act instead")
	})

	t.Run("apply resolves the database from the stored plan", func(t *testing.T) {
		st := &mockStorageWithPlanLookup{plans: &mockPlanLookupStore{plan: &storage.Plan{
			PlanIdentifier: "plan-1",
			Database:       "payments",
			Environment:    "production",
		}}}
		svc := New(st, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleApply, operator, http.MethodPost, "/api/apply",
			`{"plan_id":"plan-1","environment":"production"}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "payments", "the denial names the database resolved from the plan")
	})

	t.Run("apply denies when the plan lookup fails: an unresolvable target never authorizes", func(t *testing.T) {
		st := &mockStorageWithPlanLookup{plans: &mockPlanLookupStore{err: assert.AnError}}
		svc := New(st, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleApply, operator, http.MethodPost, "/api/apply",
			`{"plan_id":"plan-1","environment":"staging"}`)

		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		var resp apitypes.ErrorResponse
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
		assert.Equal(t, apitypes.ErrCodeStorageError, resp.ErrorCode)
		assert.Contains(t, resp.Error, "failed to get plan plan-1")
		assert.NotContains(t, resp.Error, assert.AnError.Error(), "the storage error stays in the server log")
	})

	t.Run("apply rejects a plan that does not exist at decision time", func(t *testing.T) {
		st := &mockStorageWithPlanLookup{plans: &mockPlanLookupStore{}}
		svc := New(st, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleApply, operator, http.MethodPost, "/api/apply",
			`{"plan_id":"plan-missing","environment":"staging"}`)

		assert.Equal(t, http.StatusNotFound, rec.Code)
		var resp apitypes.ErrorResponse
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&resp))
		assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
		assert.Contains(t, resp.Error, `no plan found with ID "plan-missing" on this server`,
			"the authorization decision is bound to a plan that exists when it is made")
	})

	t.Run("control operation resolves the database from the stored apply", func(t *testing.T) {
		st := &mockStorageWithApplyStores{applies: &staticApplyStore{apply: &storage.Apply{
			ApplyIdentifier: "apply-1",
			Database:        "orders",
			Environment:     "staging",
		}}}
		svc := New(st, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleStop, operator, http.MethodPost, "/api/stop",
			`{"apply_id":"apply-1","environment":"staging"}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "orders", "the denial names the database resolved from the apply")
	})

	t.Run("lock acquire denies a database outside the grant", func(t *testing.T) {
		svc := New(&mockStorage{}, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleLockAcquire, operator, http.MethodPost, "/api/locks/acquire",
			`{"database":"orders","database_type":"mysql","owner":"bob"}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("lock release denies a database outside the grant", func(t *testing.T) {
		svc := New(&mockStorage{}, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleLockRelease, operator, http.MethodDelete, "/api/locks",
			`{"database":"orders","database_type":"mysql","owner":"bob"}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "schema-admins")
	})

	t.Run("settings mutation stays admin-only for scoped operators", func(t *testing.T) {
		svc := New(&mockStorage{}, scopedWriteConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleSettingsSet, operator, http.MethodPost, "/api/settings",
			`{"key":"pause_applies","value":"true"}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "schema-admins")
	})
}

// recordingLockStore records lock mutations so a test can assert whether a
// handler reached the storage layer at all.
type recordingLockStore struct {
	storage.LockStore
	forceReleased bool
	released      bool
}

func (s *recordingLockStore) ForceRelease(context.Context, string, string) error {
	s.forceReleased = true
	return nil
}

func (s *recordingLockStore) ForceReleaseByID(context.Context, int64, string, string) error {
	s.forceReleased = true
	return nil
}

func (s *recordingLockStore) Release(context.Context, string, string, string) error {
	s.released = true
	return nil
}

// Force lock release bypasses the ownership check, so it is an administrative
// override: a database operator's grant covers releasing locks their own
// operator group took, but never force-releasing someone else's — for example
// an admin's incident lock holding applies off the database. Only deployment
// write-group members may force.
func TestForceLockReleaseIsAdminOnly(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	body := `{"database":"payments","database_type":"mysql","force":true}`

	t.Run("a scoped operator cannot force even on their granted database", func(t *testing.T) {
		locks := &recordingLockStore{}
		svc := New(&mockStorageWithApplyStores{locks: locks}, scopedWriteConfig(), nil, logger)
		operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}
		rec := scopedDenialRequest(t, svc.handleLockRelease, operator, http.MethodDelete, "/api/locks", body)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "schema-admins", "the denial names the write groups that may force")
		assert.False(t, locks.forceReleased, "the handler must not reach storage on a denied force release")
		assert.False(t, locks.released, "a denied force release must not fall through to a normal release")
	})

	t.Run("a scoped operator cannot force a named lock either", func(t *testing.T) {
		locks := &recordingLockStore{}
		svc := New(&mockStorageWithApplyStores{locks: locks}, scopedWriteConfig(), nil, logger)
		operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}
		rec := scopedDenialRequest(t, svc.handleLockRelease, operator, http.MethodDelete, "/api/locks",
			`{"database":"payments","database_type":"mysql","force":true,"id":7}`)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "schema-admins", "the denial names the write groups that may force")
		assert.False(t, locks.forceReleased, "the handler must not reach storage on a denied force release")
	})

	t.Run("a deployment write-group member may force", func(t *testing.T) {
		locks := &recordingLockStore{}
		svc := New(&mockStorageWithApplyStores{locks: locks}, scopedWriteConfig(), nil, logger)
		admin := &auth.User{Subject: "alice", Groups: []string{"schema-admins"}}
		rec := scopedDenialRequest(t, svc.handleLockRelease, admin, http.MethodDelete, "/api/locks", body)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, locks.forceReleased)
	})

	t.Run("a scoped operator's normal release of their group's lock proceeds", func(t *testing.T) {
		locks := &memoryLockStore{lock: paymentsLock(1, "bob",
			&storage.LockAcquirer{Subject: "bob", OperatorGroups: []string{"payments-team"}})}
		svc := New(&mockStorageWithApplyStores{locks: locks}, scopedWriteConfig(), nil, logger)
		operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}
		rec := scopedDenialRequest(t, svc.handleLockRelease, operator, http.MethodDelete, "/api/locks",
			`{"database":"payments","database_type":"mysql","owner":"bob"}`)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Nil(t, locks.lock, "the ownership-checked release path serves the operator grant")
	})
}

// controlConfig is scopedWriteConfig with a control grant: payments-control may
// run the control commands on the payments database in any environment.
func controlConfig() *ServerConfig {
	cfg := scopedWriteConfig()
	db := cfg.Databases["payments"]
	db.ControlGroups = []string{"payments-control"}
	cfg.Databases["payments"] = db
	return cfg
}

func TestServerConfig_ValidateControlScoping(t *testing.T) {
	t.Run("a control grant needs no operator environments", func(t *testing.T) {
		cfg := controlConfig()
		db := cfg.Databases["payments"]
		db.OperatorGroups = nil
		cfg.Databases["payments"] = db
		cfg.Auth.ForwardAuth.OperatorEnvironments = nil
		require.NoError(t, cfg.Validate())
	})

	t.Run("requires forward_auth", func(t *testing.T) {
		cfg := controlConfig()
		db := cfg.Databases["payments"]
		db.OperatorGroups = nil
		cfg.Databases["payments"] = db
		cfg.Auth = AuthConfig{Type: "none"}
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "databases.payments.control_groups requires auth type forward_auth")
	})

	t.Run("duplicate control groups are rejected", func(t *testing.T) {
		cfg := controlConfig()
		db := cfg.Databases["payments"]
		db.ControlGroups = []string{"payments-control", " payments-control "}
		cfg.Databases["payments"] = db
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "databases.payments.control_groups")
	})
}

func TestServerConfig_ControlGroupUnion(t *testing.T) {
	cfg := controlConfig()
	db := cfg.Databases["orders"]
	db.ControlGroups = []string{"orders-control", "payments-control"}
	cfg.Databases["orders"] = db
	assert.Equal(t, []string{"orders-control", "payments-control"}, cfg.ControlGroupUnion())
}

func TestAuthorizeDirectControl(t *testing.T) {
	cfg := controlConfig()
	controller := &auth.User{Subject: "carol", Groups: []string{"payments-control"}}
	operator := &auth.User{Subject: "bob", Groups: []string{"payments-team"}}

	t.Run("a control member controls their database in every environment", func(t *testing.T) {
		for _, env := range []string{"staging", "production"} {
			result := cfg.AuthorizeDirectControl(controller, true, "payments", env)
			assert.True(t, result.Allowed, env)
			assert.Equal(t, DirectWriteReasonControlAllow, result.Reason, env)
			assert.Equal(t, "payments-control", result.MatchedPrincipal, env)
		}
	})

	t.Run("a control member cannot plan or apply", func(t *testing.T) {
		result := cfg.AuthorizeDirectWrite(controller, "payments", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonNotDatabaseOperator, result.Reason)
	})

	t.Run("a control member is denied on another team's database", func(t *testing.T) {
		result := cfg.AuthorizeDirectControl(controller, true, "orders", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonNotDatabaseOperator, result.Reason)
	})

	t.Run("an unverified control member is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectControl(controller, false, "payments", "production")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonControlUnverified, result.Reason)
	})

	t.Run("an operator keeps their environment scope", func(t *testing.T) {
		assert.True(t, cfg.AuthorizeDirectControl(operator, true, "payments", "staging").Allowed)
		result := cfg.AuthorizeDirectControl(operator, true, "payments", "production")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonEnvironmentNotAllowed, result.Reason)
	})

	t.Run("one group can write in operator environments and control everywhere", func(t *testing.T) {
		both := controlConfig()
		db := both.Databases["payments"]
		db.ControlGroups = []string{"payments-team"}
		both.Databases["payments"] = db
		require.NoError(t, both.Validate())

		assert.True(t, both.AuthorizeDirectWrite(operator, "payments", "staging").Allowed)
		write := both.AuthorizeDirectWrite(operator, "payments", "production")
		assert.False(t, write.Allowed)
		assert.Equal(t, DirectWriteReasonEnvironmentNotAllowed, write.Reason)

		control := both.AuthorizeDirectControl(operator, true, "payments", "production")
		assert.True(t, control.Allowed)
		assert.Equal(t, DirectWriteReasonControlAllow, control.Reason)
		assert.Equal(t, "payments-team", control.MatchedPrincipal)
	})

	t.Run("missing identity is denied", func(t *testing.T) {
		result := cfg.AuthorizeDirectControl(nil, true, "payments", "staging")
		assert.False(t, result.Allowed)
		assert.Equal(t, DirectWriteReasonMissingIdentity, result.Reason)
	})
}

// A team's control group lets them stop their own production schema change
// from the CLI. The grant stops at the control commands and at their database:
// plan stays refused, another team's apply stays refused, and a caller whose
// identity the proxy did not verify cannot use the grant.
func TestHandlersEnforceControlGrants(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	controller := &auth.User{Subject: "carol", Groups: []string{"payments-control"}}
	stopRequest := `{"apply_id":"apply-1","environment":"production"}`
	storeFor := func(database string) *mockStorageWithApplyStores {
		return &mockStorageWithApplyStores{applies: &staticApplyStore{apply: &storage.Apply{
			ApplyIdentifier: "apply-1",
			Database:        database,
			Environment:     "production",
		}}}
	}

	t.Run("stop on their database passes authorization", func(t *testing.T) {
		svc := New(storeFor("payments"), controlConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleStop, controller, http.MethodPost, "/api/stop", stopRequest)
		// The fixture apply records no deployment, so a request that clears
		// authorization stops at the next step.
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Contains(t, rec.Body.String(), "no deployment recorded for it")
	})

	t.Run("stop on another team's database is denied", func(t *testing.T) {
		svc := New(storeFor("orders"), controlConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleStop, controller, http.MethodPost, "/api/stop", stopRequest)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "orders")
	})

	t.Run("revert stays a write", func(t *testing.T) {
		svc := New(storeFor("payments"), controlConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handleRevert, controller, http.MethodPost, "/api/revert", stopRequest)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.NotContains(t, rec.Body.String(), "payments-control", "control groups do not grant revert")
	})

	t.Run("plan stays refused", func(t *testing.T) {
		svc := New(&mockStorage{}, controlConfig(), nil, logger)
		rec := scopedDenialRequest(t, svc.handlePlan, controller, http.MethodPost, "/api/plan",
			`{"database":"payments","environment":"staging","type":"mysql","schema_files":{"default":{"files":{"t.sql":"CREATE TABLE t (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"}}}}`)
		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("an unverified identity cannot use the grant", func(t *testing.T) {
		svc := New(storeFor("payments"), controlConfig(), nil, logger)
		ctx := auth.WithUser(t.Context(), controller)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/stop", strings.NewReader(stopRequest))
		rec := httptest.NewRecorder()
		svc.handleStop(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "not verified")
	})

	t.Run("a denied stop names the control groups", func(t *testing.T) {
		svc := New(storeFor("payments"), controlConfig(), nil, logger)
		stranger := &auth.User{Subject: "dave", Groups: []string{"orders-team"}}
		rec := scopedDenialRequest(t, svc.handleStop, stranger, http.MethodPost, "/api/stop", stopRequest)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "payments-control")
	})
}
