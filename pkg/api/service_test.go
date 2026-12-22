package api

import (
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

func TestTernConfig_Endpoint_SingleDeployment(t *testing.T) {
	config := TernConfig{
		"default": {
			"staging":    "http://staging:8080",
			"production": "http://production:8080",
		},
	}

	tests := []struct {
		name        string
		deployment  string
		environment string
		want        string
		wantErr     bool
	}{
		{
			name:        "staging endpoint with empty deployment",
			deployment:  "",
			environment: "staging",
			want:        "http://staging:8080",
		},
		{
			name:        "production endpoint with empty deployment",
			deployment:  "",
			environment: "production",
			want:        "http://production:8080",
		},
		{
			name:        "staging endpoint with explicit default deployment",
			deployment:  "default",
			environment: "staging",
			want:        "http://staging:8080",
		},
		{
			name:        "unknown environment",
			deployment:  "",
			environment: "dev",
			wantErr:     true,
		},
		{
			name:        "unknown deployment",
			deployment:  "unknown",
			environment: "staging",
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := config.Endpoint(tt.deployment, tt.environment)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestTernConfig_Endpoint_MultiDeployment(t *testing.T) {
	config := TernConfig{
		"a": {
			"staging":    "http://tern-a-staging:8080",
			"production": "http://tern-a-production:8080",
		},
		"b": {
			"staging":    "http://tern-b-staging:8080",
			"production": "http://tern-b-production:8080",
		},
	}

	tests := []struct {
		name        string
		deployment  string
		environment string
		want        string
		wantErr     bool
	}{
		{
			name:        "deployment a staging",
			deployment:  "a",
			environment: "staging",
			want:        "http://tern-a-staging:8080",
		},
		{
			name:        "deployment a production",
			deployment:  "a",
			environment: "production",
			want:        "http://tern-a-production:8080",
		},
		{
			name:        "deployment b staging",
			deployment:  "b",
			environment: "staging",
			want:        "http://tern-b-staging:8080",
		},
		{
			name:        "deployment b production",
			deployment:  "b",
			environment: "production",
			want:        "http://tern-b-production:8080",
		},
		{
			name:        "unknown deployment",
			deployment:  "unknown",
			environment: "staging",
			wantErr:     true,
		},
		{
			name:        "unknown environment for deployment",
			deployment:  "a",
			environment: "dev",
			wantErr:     true,
		},
		{
			name:        "empty deployment resolves to missing default key",
			deployment:  "",
			environment: "staging",
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := config.Endpoint(tt.deployment, tt.environment)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestService_RoutingTernClientRoutesPlanThroughConfiguredDeployment(t *testing.T) {
	deploymentClient := &mockTernClient{planResp: &ternv1.PlanResponse{PlanId: "plan-1"}}
	service := New(&mockStorageWithApplyStores{
		plans:   &staticPlanStore{},
		applies: &staticApplyStore{},
	}, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"appdb": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{
					"staging": {
						Deployment: "primary",
						Target:     "appdb-target",
					},
				},
			},
		},
	}, map[string]tern.Client{
		"primary/staging": deploymentClient,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	client, err := service.RoutingTernClient()
	require.NoError(t, err)
	again, err := service.RoutingTernClient()
	require.NoError(t, err)
	assert.Same(t, client, again)

	resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{
		Database:    "appdb",
		Environment: "staging",
	})
	require.NoError(t, err)
	assert.Equal(t, "plan-1", resp.PlanId)
	require.NotNil(t, deploymentClient.planReq)
	assert.Equal(t, storage.DatabaseTypeMySQL, deploymentClient.planReq.Type)
	assert.Equal(t, "appdb-target", deploymentClient.planReq.Target)
	assert.Equal(t, "appdb", deploymentClient.planReq.Database)
	assert.Equal(t, "staging", deploymentClient.planReq.Environment)
}

func TestService_RoutingTernClientRoutesApplyThroughStoredPlanTarget(t *testing.T) {
	deploymentClient := &mockTernClient{applyResp: &ternv1.ApplyResponse{Accepted: true, ApplyId: "apply-routed"}}
	service := New(&mockStorageWithApplyStores{
		plans: &staticPlanStore{plan: &storage.Plan{
			PlanIdentifier: "plan-1",
			Database:       "appdb",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Deployment:     "primary",
			Target:         "appdb-target",
			Environment:    "staging",
		}},
		applies: &staticApplyStore{},
	}, &ServerConfig{}, map[string]tern.Client{
		"primary/staging": deploymentClient,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	client, err := service.RoutingTernClient()
	require.NoError(t, err)
	resp, err := client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:      "plan-1",
		Environment: "staging",
	})

	require.NoError(t, err)
	assert.True(t, resp.Accepted)
	assert.Equal(t, "apply-routed", resp.ApplyId)
	require.NotNil(t, deploymentClient.applyReq)
	assert.Equal(t, "appdb", deploymentClient.applyReq.Database)
	assert.Equal(t, storage.DatabaseTypeMySQL, deploymentClient.applyReq.Type)
	assert.Equal(t, "appdb-target", deploymentClient.applyReq.Target)
	assert.Equal(t, "staging", deploymentClient.applyReq.Environment)
	assert.Equal(t, "appdb-target", deploymentClient.applyReq.Options["target"])
}

// A configured default client (e.g. a TargetRouter) serves any deployment and
// environment that has no static or registered client, so the operator can
// resume dynamically-routed applies without a per-deployment registration. A
// registered client still takes precedence, and without a default the lookup
// fails closed.
func TestService_TernClientFallsBackToDefaultClient(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}
	svc := New(store, &ServerConfig{}, nil, logger)

	// No static config and no default client → fail closed.
	_, err := svc.TernClient("unconfigured", "staging")
	require.Error(t, err)

	// Default client serves any deployment/environment otherwise unresolved.
	def := &mockTernClient{}
	svc.SetDefaultTernClient(def)
	got, err := svc.TernClient("unconfigured", "staging")
	require.NoError(t, err)
	assert.Same(t, def, got)

	// A registered client takes precedence over the default.
	registered := &mockTernClient{}
	svc.RegisterTernClient("primary", "staging", registered)
	got, err = svc.TernClient("primary", "staging")
	require.NoError(t, err)
	assert.Same(t, registered, got)
}

func TestService_TernClientPrefersConfiguredEndpointOverDefault(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}
	cfg := &ServerConfig{
		TernDeployments: TernConfig{
			"primary":       {"staging": "localhost:9090"},
			"misconfigured": {"staging": ""}, // present but empty endpoint
		},
	}
	svc := New(store, cfg, nil, logger)
	svc.SetDefaultTernClient(&mockTernClient{})

	// An explicitly configured gRPC endpoint takes precedence over the default client.
	got, err := svc.TernClient("primary", "staging")
	require.NoError(t, err)
	grpcClient, ok := got.(*tern.GRPCClient)
	require.True(t, ok, "expected a gRPC client for a configured endpoint, got %T", got)
	assert.Equal(t, "localhost:9090", grpcClient.Endpoint())

	// A configured-but-misconfigured endpoint fails closed even when a default exists.
	_, err = svc.TernClient("misconfigured", "staging")
	require.Error(t, err)
	assert.False(t, errors.Is(err, errTernDeploymentNotConfigured),
		"misconfigured endpoint must not be treated as unconfigured")
}

// A deployment or environment that is absent from the server configuration is
// reported as not configured, including the default deployment, so callers can
// tell it apart from a client that exists in configuration but cannot be built.
func TestService_TernClientNotConfiguredMiss(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := &mockStorageWithApplyStores{plans: &staticPlanStore{}, applies: &staticApplyStore{}}
	cfg := &ServerConfig{
		TernDeployments: TernConfig{
			"primary": {"staging": "localhost:9090"},
		},
	}
	svc := New(store, cfg, nil, logger)

	_, err := svc.TernClient("", "staging")
	require.Error(t, err)
	assert.ErrorIs(t, err, errTernDeploymentNotConfigured, "the default deployment is absent from the configuration")
	assert.Contains(t, err.Error(), "not found in server configuration")

	_, err = svc.TernClient("unconfigured", "staging")
	require.Error(t, err)
	assert.ErrorIs(t, err, errTernDeploymentNotConfigured)

	_, err = svc.TernClient("primary", "production")
	require.Error(t, err)
	assert.ErrorIs(t, err, errTernDeploymentNotConfigured)
}

func TestTernConfig_Endpoint_EmptyEndpoint(t *testing.T) {
	config := TernConfig{
		"default": {
			"staging":    "http://staging:8080",
			"production": "", // empty endpoint
		},
	}

	_, err := config.Endpoint("", "production")
	assert.Error(t, err)
}

func TestServiceDeploymentForDatabaseEnvironment(t *testing.T) {
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"localdb": {
				Type: "mysql",
				Environments: map[string]EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost:3306)/localdb"},
				},
			},
			"remotedb": {
				Type: "mysql",
				Environments: map[string]EnvironmentConfig{
					"staging": {Target: "remote-target-001", Deployment: "tenant-a"},
				},
			},
		},
		TernDeployments: TernConfig{
			"tenant-a": {"staging": "localhost:9090"},
		},
	}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	localDeployment, err := service.deploymentForDatabaseEnvironment("localdb", "", "staging")
	require.NoError(t, err)
	assert.Equal(t, "localdb", localDeployment)

	remoteDeployment, err := service.deploymentForDatabaseEnvironment("remotedb", "", "staging")
	require.NoError(t, err)
	assert.Equal(t, "tenant-a", remoteDeployment)

	storedDeployment, err := service.deploymentForDatabaseEnvironment("remotedb", "stored-route", "staging")
	require.NoError(t, err)
	assert.Equal(t, "stored-route", storedDeployment)

	_, err = service.deploymentForDatabaseEnvironment("missing", "", "staging")
	require.Error(t, err)
}

type fakeRegisteredEngine struct{ engine.Engine }

// A database type with no built-in engine fails closed until an embedding
// service registers one; once registered, the service builds the local client
// with the supplied engine.
func TestServiceRegisterEngineSuppliesLocalClientEngine(t *testing.T) {
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"customdb": {
				Type: "strata",
				Environments: map[string]EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost:3306)/customdb"},
				},
			},
		},
	}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	_, err := service.TernClient("customdb", "staging")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no engine registered")
	assert.ErrorIs(t, err, errTernClientConfig, "no retry builds a client until an engine is registered")

	require.NoError(t, service.RegisterEngine("strata", func(tern.LocalConfig, *slog.Logger) (engine.Engine, error) {
		return &fakeRegisteredEngine{}, nil
	}))
	client, err := service.TernClient("customdb", "staging")
	require.NoError(t, err)
	require.NotNil(t, client)
}

// RegisterEngine validates its inputs so a misconfiguration fails fast at setup.
func TestServiceRegisterEngineValidates(t *testing.T) {
	service := New(nil, &ServerConfig{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	require.Error(t, service.RegisterEngine("", func(tern.LocalConfig, *slog.Logger) (engine.Engine, error) {
		return &fakeRegisteredEngine{}, nil
	}))
	require.Error(t, service.RegisterEngine("strata", nil))

	// A type whose dialect has no statement parser could plan but never pass
	// the drift gate, so registration rejects it at setup rather than letting
	// every schema change against it block downstream.
	err := service.RegisterEngine("customengine", func(tern.LocalConfig, *slog.Logger) (engine.Engine, error) {
		return &fakeRegisteredEngine{}, nil
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no statement parser registered for dialect")
	assert.Contains(t, err.Error(), "customengine")
}

// A PlanetScale token configured as a literal (the secrets resolver returns
// unprefixed values as-is) that lacks the name:value separator is rejected when
// building the local client. The literal is the raw credential, so the error
// redacts it and identifies the environment by its config key instead.
func TestNewLocalTernClient_RejectsMalformedLiteralTokenWithoutLeakingValue(t *testing.T) {
	cfg := &ServerConfig{}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	const secretLiteral = "pscale_tkn_supersecretvalue"
	envConfig := EnvironmentConfig{
		DSN:            "root@tcp(localhost:3306)/mydb",
		Organization:   "acme",
		TokenSecretRef: secretLiteral,
	}

	_, err := service.newLocalTernClient("vitessdb-staging", "vitessdb", "vitess", envConfig)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "vitessdb-staging")
	assert.Contains(t, err.Error(), "literal value redacted")
	assert.Contains(t, err.Error(), "name:value format")
	assert.NotContains(t, err.Error(), secretLiteral)
}

// A literal PlanetScale token with the name:value separator present but an empty
// name or value is also redacted: the whole literal is the credential, so the
// error never echoes it. Each case carries a distinctive secret fragment that
// must be absent from the error.
func TestNewLocalTernClient_RejectsLiteralTokenWithEmptyPartsWithoutLeakingValue(t *testing.T) {
	cfg := &ServerConfig{}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	cases := []struct {
		ref      string
		fragment string // distinctive credential text that must not appear in the error
	}{
		{ref: ":supersecretvalue", fragment: "supersecretvalue"},
		{ref: "supersecretname:", fragment: "supersecretname"},
		{ref: "  :  ", fragment: "  :  "},
	}
	for _, tc := range cases {
		t.Run(tc.ref, func(t *testing.T) {
			envConfig := EnvironmentConfig{
				DSN:            "root@tcp(localhost:3306)/mydb",
				Organization:   "acme",
				TokenSecretRef: tc.ref,
			}

			_, err := service.newLocalTernClient("vitessdb-staging", "vitessdb", "vitess", envConfig)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "vitessdb-staging")
			assert.Contains(t, err.Error(), "literal value redacted")
			assert.Contains(t, err.Error(), "non-empty name and value")
			assert.NotContains(t, err.Error(), tc.fragment)
		})
	}
}

// A token configured as a real reference indirection (e.g. env:VAR) that
// resolves to a malformed value is rejected with the reference echoed: the
// reference names where the credential lives, not the credential itself, so it
// is safe to surface for triage while the resolved secret value stays hidden.
func TestNewLocalTernClient_RejectsMalformedTokenReferenceEchoingTheReference(t *testing.T) {
	cfg := &ServerConfig{}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	const secretValue = "no-separator-secret-value"
	t.Setenv("SCHEMABOT_TEST_TOKEN", secretValue)

	envConfig := EnvironmentConfig{
		DSN:            "root@tcp(localhost:3306)/mydb",
		Organization:   "acme",
		TokenSecretRef: "env:SCHEMABOT_TEST_TOKEN",
	}

	_, err := service.newLocalTernClient("vitessdb-staging", "vitessdb", "vitess", envConfig)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "vitessdb-staging")
	assert.Contains(t, err.Error(), `"env:SCHEMABOT_TEST_TOKEN"`)
	assert.Contains(t, err.Error(), "name:value format")
	assert.NotContains(t, err.Error(), secretValue)
}

// A PlanetScale token reference that resolves to a well-formed name:value pair
// is accepted when building the local client.
func TestNewLocalTernClient_AcceptsWellFormedTokenReference(t *testing.T) {
	cfg := &ServerConfig{}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	envConfig := EnvironmentConfig{
		DSN:            "root@tcp(localhost:3306)/mydb",
		Organization:   "acme",
		TokenSecretRef: "name:value",
	}

	client, err := service.newLocalTernClient("vitessdb-staging", "vitessdb", "vitess", envConfig)
	require.NoError(t, err)
	assert.NotNil(t, client)
}

// The server-level postgres ceiling reaches the engine of every local client
// the control plane builds, so a configured value governs native-safe DDL
// instead of silently reverting to the default.
func TestNewLocalTernClient_ConfiguresPostgresTableSizeLimit(t *testing.T) {
	limit := int64(4 << 30)
	cfg := &ServerConfig{Postgres: PostgresConfig{NativeSafeTableSizeLimitBytes: &limit}}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	envConfig := EnvironmentConfig{DSN: "postgres://localhost:5432/orders"}
	client, err := service.newLocalTernClient("orders-staging", "orders", storage.DatabaseTypePostgres, envConfig)
	require.NoError(t, err)

	lc, ok := client.(*tern.LocalClient)
	require.True(t, ok)
	eng, ok := lc.Engine().(*postgresengine.Engine)
	require.True(t, ok)
	assert.Equal(t, limit, eng.TableSizeLimit())
}

// The server-level concurrent index and validation bounds reach the engine of every local
// client the control plane builds, so a configured value governs concurrent
// builds instead of silently reverting to the default.
func TestNewLocalTernClient_ConfiguresPostgresConcurrentIndexMaxDuration(t *testing.T) {
	cfg := &ServerConfig{Postgres: PostgresConfig{ConcurrentIndexMaxDuration: "36h", ValidateMaxDuration: "12h"}}
	service := New(nil, cfg, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	envConfig := EnvironmentConfig{DSN: "postgres://localhost:5432/orders"}
	client, err := service.newLocalTernClient("orders-staging", "orders", storage.DatabaseTypePostgres, envConfig)
	require.NoError(t, err)

	lc, ok := client.(*tern.LocalClient)
	require.True(t, ok)
	eng, ok := lc.Engine().(*postgresengine.Engine)
	require.True(t, ok)
	assert.Equal(t, 36*time.Hour, eng.ConcurrentIndexMaxDuration())
	assert.Equal(t, 12*time.Hour, eng.ValidateMaxDuration())
}

// namedProgressObserver gives each test observer its own identity so the
// pending-observer slot can tell two commands' observers apart.
type namedProgressObserver struct{ name string }

func (namedProgressObserver) OnProgress(*storage.Apply, []*storage.Task) {}

func (namedProgressObserver) OnTerminal(*storage.Apply, []*storage.Task) {}

// sliceProgressObserver is not comparable: an interface holding one panics on
// ==, so the slot must never compare observer values.
type sliceProgressObserver struct{ seen []string }

func (sliceProgressObserver) OnProgress(*storage.Apply, []*storage.Task) {}

func (sliceProgressObserver) OnTerminal(*storage.Apply, []*storage.Task) {}

// Two commands on the same target can each store a pending observer before
// either apply request has been decided. The command whose request is
// rejected withdraws only its own registration: when a competing command has
// stored a newer one since, that observer stays for the competing apply to
// consume, so the surviving apply keeps its progress and terminal reporting.
func TestClearPendingObserverWithdrawsOnlyTheCallersObserver(t *testing.T) {
	svc := New(nil, &ServerConfig{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	loser := namedProgressObserver{name: "loser"}
	winner := namedProgressObserver{name: "winner"}

	t.Run("own registration is withdrawn", func(t *testing.T) {
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", loser)
		svc.ClearPendingObserver(handle)
		assert.Nil(t, svc.consumePendingObserver("orders", "orders-staging", "staging"))
	})

	t.Run("a later registration for the same target is left in place", func(t *testing.T) {
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", loser)
		svc.SetPendingObserver("orders", "orders-staging", "staging", winner)
		svc.ClearPendingObserver(handle)
		assert.Equal(t, winner, svc.consumePendingObserver("orders", "orders-staging", "staging"))
	})

	// The same observer value registered twice is two registrations: a
	// competing command that happens to build an equal observer must not have
	// its registration withdrawn by the first command's clear.
	t.Run("an equal observer registered later is a different registration", func(t *testing.T) {
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", loser)
		svc.SetPendingObserver("orders", "orders-staging", "staging", namedProgressObserver{name: "loser"})
		svc.ClearPendingObserver(handle)
		assert.Equal(t, loser, svc.consumePendingObserver("orders", "orders-staging", "staging"),
			"the later, equal registration must survive the earlier handle's clear")
	})

	t.Run("a registration already consumed by an apply is not cleared twice", func(t *testing.T) {
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", loser)
		assert.Equal(t, loser, svc.consumePendingObserver("orders", "orders-staging", "staging"))
		svc.SetPendingObserver("orders", "orders-staging", "staging", winner)
		svc.ClearPendingObserver(handle)
		assert.Equal(t, winner, svc.consumePendingObserver("orders", "orders-staging", "staging"))
	})

	t.Run("other targets are untouched", func(t *testing.T) {
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", loser)
		svc.SetPendingObserver("orders", "orders-production", "production", winner)
		svc.ClearPendingObserver(handle)
		assert.Equal(t, winner, svc.consumePendingObserver("orders", "orders-production", "production"))
	})

	t.Run("a non-comparable observer registers and clears without panicking", func(t *testing.T) {
		observer := sliceProgressObserver{seen: []string{"progress"}}
		handle := svc.SetPendingObserver("orders", "orders-staging", "staging", observer)
		svc.SetPendingObserver("orders", "orders-staging", "staging", sliceProgressObserver{})
		assert.NotPanics(t, func() { svc.ClearPendingObserver(handle) })
		assert.NotNil(t, svc.consumePendingObserver("orders", "orders-staging", "staging"),
			"the later registration survives the earlier handle's clear")
	})

	t.Run("the zero handle clears nothing", func(t *testing.T) {
		svc.SetPendingObserver("orders", "orders-staging", "staging", winner)
		assert.NotPanics(t, func() { svc.ClearPendingObserver(PendingObserverHandle{}) })
		assert.Equal(t, winner, svc.consumePendingObserver("orders", "orders-staging", "staging"))
	})
}
