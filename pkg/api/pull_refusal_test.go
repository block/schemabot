package api

import (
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
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/spirit/pkg/utils"
)

// Every 400 from POST /api/pull carries error_code invalid_request, so a client
// can tell a request it must correct from a pull that failed on the server by
// matching the code alone, whichever refusal it hit. The message each refusal
// carries is part of the contract too: it tells the caller what to change.
func TestPullSchemaHandlerAnswersEveryRefusalAsInvalidRequest(t *testing.T) {
	appScoped := func(t *testing.T) *Service {
		return newAppScopedPullService(t, map[string]string{"orders": "commerce"}, &mockTernClient{})
	}
	typed := func(databaseType string, client *mockTernClient) func(t *testing.T) *Service {
		return func(t *testing.T) *Service {
			return newTypeVocabularyService(t, &mockStorageWithApplyStores{
				plans:   &staticPlanStore{},
				applies: &staticApplyStore{},
			}, client, "orders", databaseType, "primary")
		}
	}
	tests := []struct {
		name      string
		service   func(t *testing.T) *Service
		body      string
		wantError string
	}{
		{
			name:      "unknown request field",
			service:   appScoped,
			body:      `{"database":"orders","environment":"production","env":"production"}`,
			wantError: `invalid request body: json: unknown field "env"`,
		},
		{
			name:      "database and app both set",
			service:   appScoped,
			body:      `{"database":"orders","app":"commerce","environment":"production"}`,
			wantError: "database and app both select the database; set exactly one",
		},
		{
			name:      "neither database nor app set",
			service:   appScoped,
			body:      `{"environment":"production"}`,
			wantError: "database or app is required",
		},
		{
			name:      "no environment",
			service:   appScoped,
			body:      `{"database":"orders"}`,
			wantError: "environment is required",
		},
		{
			name:      "unknown catalog detail",
			service:   appScoped,
			body:      `{"database":"orders","environment":"production","catalog_detail":"full"}`,
			wantError: `catalog_detail "full" must be basic or detailed`,
		},
		{
			name:      "app no database declares",
			service:   appScoped,
			body:      `{"app":"nosuch","environment":"production"}`,
			wantError: `app "nosuch" has no configured databases`,
		},
		{
			name:      "type disagrees with server config",
			service:   typed("cockroach", &mockTernClient{}),
			body:      `{"database":"orders","environment":"production","type":"mysql"}`,
			wantError: `database "orders" type "mysql" does not match server config type "cockroach"`,
		},
		{
			name:      "environment not configured",
			service:   typed(storage.DatabaseTypeMySQL, &mockTernClient{}),
			body:      `{"database":"orders","environment":"sandbox"}`,
			wantError: `resolve target for orders/sandbox: database "orders" environment "sandbox" is not configured on this server`,
		},
		{
			name: "namespace no targets entry selects",
			service: func(t *testing.T) *Service {
				return namespaceSelectionService(t, &mockTernClient{isRemote: true}, &capturingPlanStore{})
			},
			body:      `{"database":"orders","environment":"production","namespaces":["ns_l"]}`,
			wantError: `database "orders" environment "production" has no targets entry selecting namespaces [ns_l]; the selectable namespaces are [ns_0, ns_1, ns_2]`,
		},
		{
			name:      "namespace that is a schema directory placeholder",
			service:   typed(storage.DatabaseTypeMySQL, &mockTernClient{}),
			body:      `{"database":"orders","environment":"production","namespaces":["{env}"]}`,
			wantError: `pull schema failed: pull namespace "{env}" must be a concrete live namespace; resolve {env} or $ENV before calling pull`,
		},
		{
			name:      "lint on a dialect without a schema audit",
			service:   typed("cockroach", &mockTernClient{}),
			body:      `{"database":"orders","environment":"production","lint":true}`,
			wantError: "schema linting on pull is not supported for cockroach databases",
		},
		{
			name: "lint on a pulled table that is not a CREATE TABLE",
			service: typed(storage.DatabaseTypeMySQL, &mockTernClient{
				pullSchemaResp: &ternv1.PullSchemaResponse{
					Database:    "orders",
					Type:        storage.DatabaseTypeMySQL,
					Environment: "production",
					Namespaces: map[string]*ternv1.PulledNamespace{
						"orders": {Tables: map[string]string{"users": "DROP TABLE `users`;\n"}},
					},
					TableCount: 1,
				},
			}),
			body:      `{"database":"orders","environment":"production","lint":true}`,
			wantError: `lint pulled schema for database "orders" namespace "orders": table "users" is a DROP TABLE statement, expected CREATE TABLE`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			tt.service(t).ConfigureRoutes(mux)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pull", strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)

			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			var resp apitypes.ErrorResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			assert.Equal(t, apitypes.ErrCodeInvalidRequest, resp.ErrorCode)
			assert.Equal(t, tt.wantError, resp.Error)
		})
	}
}

// A pull that fails inside SchemaBot, or that the engine cannot run, is not
// the caller's to correct, so it never carries invalid_request: a client that
// stops retrying on that code keeps retrying these.
func TestPullSchemaHandlerKeepsServerFailuresOutOfInvalidRequest(t *testing.T) {
	tests := []struct {
		name       string
		service    func(t *testing.T) *Service
		wantStatus int
	}{
		{
			name: "pull fails inside SchemaBot",
			service: func(t *testing.T) *Service {
				return newAppScopedPullService(t, map[string]string{"orders": "commerce"}, &mockTernClient{pullSchemaErr: errors.New("backend failure")})
			},
			wantStatus: http.StatusInternalServerError,
		},
		{
			name: "engine does not support pull",
			service: func(t *testing.T) *Service {
				client := &mockTernClient{pullSchemaErr: fmt.Errorf("engine does not support schema pull: %w", tern.ErrPullSchemaUnsupportedType)}
				return newTypeVocabularyService(t, &mockStorage{}, client, "orders", "cockroach", "primary")
			},
			wantStatus: http.StatusNotImplemented,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := postJSON(t, tt.service(t).handlePullSchema, "/api/pull", apitypes.PullSchemaRequest{Database: "orders", Environment: "production"})

			require.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
			assert.Empty(t, decodeErrorResponse(t, rec).ErrorCode, "a server-side pull failure carries no error code")
		})
	}
}

// A PostgreSQL target whose schema override maps one namespace serves only
// that one, so a pull of any other namespace, such as a typo, is answered as a
// namespace the target does not have: 404 not_found naming the namespace the
// target serves, rather than an internal error the caller is told to retry.
// The physical schema stays server configuration.
func TestPullSchemaHandlerAnswersANamespaceTheSchemaOverridesDoNotMapAsNotFound(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	client, err := tern.NewLocalClient(tern.LocalConfig{
		Database:        "orders",
		Type:            storage.DatabaseTypePostgres,
		TargetDSN:       "postgres://schemabot@127.0.0.1:1/orders",
		SchemaOverrides: map[string]string{"app": "app_production"},
	}, &mockStorage{}, logger)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(client) })
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"orders": {
				Type:         storage.DatabaseTypePostgres,
				Environments: map[string]EnvironmentConfig{"production": {Target: "orders-production", Deployment: "primary"}},
			},
		},
		TernDeployments: TernConfig{"primary": {"production": "tern.example.com:80"}},
	}
	svc := New(&mockStorage{}, cfg, map[string]tern.Client{"primary/production": client}, logger)
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pull",
		strings.NewReader(`{"database":"orders","environment":"production","namespaces":["appp"]}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
	assert.Equal(t, "Namespace `appp` doesn't exist in `orders`. Namespaces: `app`.", resp.Error)
	assert.NotContains(t, resp.Error, "_production", "the physical schemas stay server configuration")
}

// A namespace the target does not have is answered 404 not_found with the
// namespaces it does have, sorted and bounded, and never as a failure to
// retry. The refusal reaches the handler through whatever wraps it on the way,
// as it does from a remote data plane.
func TestPullSchemaHandlerAnswersAMissingNamespaceAsNotFound(t *testing.T) {
	many := make([]string, 0, 12)
	for i := 12; i >= 1; i-- {
		many = append(many, fmt.Sprintf("ns%02d", i))
	}
	tests := []struct {
		name      string
		missing   *engine.MissingNamespaceError
		wantError string
	}{
		{
			name:      "namespaces are listed in name order",
			missing:   &engine.MissingNamespaceError{Namespace: "nope", Available: []string{"public", "billing", "app"}},
			wantError: "Namespace `nope` doesn't exist in `orders`. Namespaces: `app`, `billing`, `public`.",
		},
		{
			name:      "a long list is bounded and counts the rest",
			missing:   &engine.MissingNamespaceError{Namespace: "nope", Available: many},
			wantError: "Namespace `nope` doesn't exist in `orders`. Namespaces: `ns01`, `ns02`, `ns03`, `ns04`, `ns05`, `ns06`, `ns07`, `ns08`, `ns09`, `ns10`, and 2 more.",
		},
		{
			name:      "a target that could not list its namespaces",
			missing:   &engine.MissingNamespaceError{Namespace: "nope"},
			wantError: "Namespace `nope` doesn't exist in `orders`.",
		},
		{
			name:      "control characters in the requested namespace are escaped",
			missing:   &engine.MissingNamespaceError{Namespace: "no\npe\x1b[2J"},
			wantError: `Namespace "no\npe\x1b[2J" doesn't exist in ` + "`orders`.",
		},
		{
			name:      "control characters in a listed namespace are escaped and distinct from a plain name",
			missing:   &engine.MissingNamespaceError{Namespace: "nope", Available: []string{"a\nb", "c\x1b[2Jd", "ab", "plain"}},
			wantError: "Namespace `nope` doesn't exist in `orders`. Namespaces: " + `"a\nb"` + ", `ab`, " + `"c\x1b[2Jd"` + ", `plain`.",
		},
		{
			name:      "a backtick in a namespace is escaped so it cannot end the code span",
			missing:   &engine.MissingNamespaceError{Namespace: "x`y", Available: []string{"p`q"}},
			wantError: `Namespace "x` + "`" + `y" doesn't exist in ` + "`orders`. Namespaces: " + `"p` + "`" + `q".`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &mockTernClient{pullSchemaErr: fmt.Errorf("remote data plane has no namespace: %w", tt.missing)}
			svc := newTypeVocabularyService(t, &mockStorage{}, client, "orders", storage.DatabaseTypePostgres, "primary")

			rec := postJSON(t, svc.handlePullSchema, "/api/pull",
				apitypes.PullSchemaRequest{Database: "orders", Environment: "production", Namespaces: []string{"nope"}})

			require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
			resp := decodeErrorResponse(t, rec)
			assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
			assert.Equal(t, tt.wantError, resp.Error)
			assert.NotContains(t, resp.Error, "Retry", "a missing namespace is not a failure to retry")
			assert.NotContains(t, resp.Error, "\x1b", "no raw escape byte reaches the message")
			assert.NotContains(t, resp.Error, "\n", "no raw newline reaches the message")
		})
	}
}

// A pull of the whole database reads the namespaces each target's entry selects.
// When one of them is missing on its target, the caller named nothing to
// correct, so the answer is a 400 that sends the operator to the server config
// rather than a 404 that tells the caller to ask for another namespace. A
// caller who names that namespace still gets the 404.
func TestPullSchemaHandlerAnswersAMissingSelectedNamespaceAsConfiguration(t *testing.T) {
	missing := &engine.MissingNamespaceError{Namespace: "ns_0", Available: []string{"ns_1"}}
	tests := []struct {
		name       string
		namespaces []string
		wantStatus int
		wantCode   string
		wantError  string
	}{
		{
			name:       "the server config selected the namespace",
			wantStatus: http.StatusBadRequest,
			wantCode:   apitypes.ErrCodeInvalidRequest,
			wantError: "pull schema failed: namespace `ns_0` is selected for `orders` in the server config but doesn't exist on the target. " +
				"Create it on the target, or remove it from the target's namespaces in the server config. The server log names the target",
		},
		{
			name:       "the caller named the namespace",
			namespaces: []string{"ns_0"},
			wantStatus: http.StatusNotFound,
			wantCode:   apitypes.ErrCodeNotFound,
			wantError:  "Namespace `ns_0` doesn't exist in `orders`. Namespaces: `ns_1`.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &mockTernClient{isRemote: true, pullSchemaErr: fmt.Errorf("remote data plane has no namespace: %w", missing)}
			svc := namespaceSelectionService(t, client, &capturingPlanStore{})

			rec := postJSON(t, svc.handlePullSchema, "/api/pull",
				apitypes.PullSchemaRequest{Database: "orders", Environment: "production", Namespaces: tt.namespaces})

			require.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
			resp := decodeErrorResponse(t, rec)
			assert.Equal(t, tt.wantCode, resp.ErrorCode)
			assert.Equal(t, tt.wantError, resp.Error)
		})
	}
}
