package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func TestAuthorizePRCommandActor(t *testing.T) {
	tests := []struct {
		name       string
		config     *api.ServerConfig
		actor      string
		repo       string
		database   string
		wantAllow  bool
		wantReason string
		wantMatch  string
	}{
		{
			name:       "disabled authorization allows without checking principals",
			config:     actorAuthTestConfig(false),
			actor:      "mona",
			database:   "orders",
			wantAllow:  true,
			wantReason: api.ActorAuthReasonDisabled,
		},
		{
			name: "admin user allows any configured database",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
			}),
			actor:      "Mona",
			database:   "orders",
			wantAllow:  true,
			wantReason: api.ActorAuthReasonAllowedAdminUser,
			wantMatch:  "mona",
		},
		{
			name: "database operator user allows that database",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				db := cfg.Databases["orders"]
				db.OperatorUsers = []string{"mona"}
				cfg.Databases["orders"] = db
			}),
			actor:      "mona",
			database:   "orders",
			wantAllow:  true,
			wantReason: api.ActorAuthReasonAllowedOperatorUser,
			wantMatch:  "mona",
		},
		{
			name: "repo admin user allows databases managed through that repository",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/hello-world": {AdminUsers: []string{"mona"}},
				}
			}),
			actor:      "Mona",
			database:   "orders",
			wantAllow:  true,
			wantReason: api.ActorAuthReasonAllowedRepoAdminUser,
			wantMatch:  "mona",
		},
		{
			name: "global admin user takes precedence over repo admin user",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/hello-world": {AdminUsers: []string{"mona"}},
				}
			}),
			actor:      "mona",
			database:   "orders",
			wantAllow:  true,
			wantReason: api.ActorAuthReasonAllowedAdminUser,
			wantMatch:  "mona",
		},
		{
			name: "repo admin of a different repository is not authorized",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/other-repo": {AdminUsers: []string{"mona"}},
				}
				db := cfg.Databases["orders"]
				db.OperatorUsers = []string{"hubot"}
				cfg.Databases["orders"] = db
			}),
			actor:      "mona",
			database:   "orders",
			wantReason: api.ActorAuthReasonNotAuthorized,
		},
		{
			name: "repo admins on a different repository alone leave no principals and fail closed",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/other-repo": {AdminUsers: []string{"mona"}},
				}
			}),
			actor:      "mona",
			database:   "orders",
			wantReason: api.ActorAuthReasonNoConfiguredPrincipal,
		},
		{
			name: "missing actor denies",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
			}),
			database:   "orders",
			wantReason: api.ActorAuthReasonMissingActor,
		},
		{
			name: "missing database config denies",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
			}),
			actor:      "mona",
			database:   "unknown",
			wantReason: api.ActorAuthReasonMissingDatabaseConfig,
		},
		{
			name:       "enabled with no principals denies",
			config:     actorAuthTestConfig(true),
			actor:      "mona",
			database:   "orders",
			wantReason: api.ActorAuthReasonNoConfiguredPrincipal,
		},
		{
			name: "users only denial does not need GitHub",
			config: actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
			}),
			actor:      "mona",
			database:   "orders",
			wantReason: api.ActorAuthReasonNotAuthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := tt.repo
			if repo == "" {
				repo = "octocat/hello-world"
			}
			h := actorAuthTestHandler(tt.config, nil)
			result, err := h.authorizePRCommandActor(t.Context(), nil, tt.actor, repo, tt.database)
			require.NoError(t, err)
			assert.Equal(t, tt.wantAllow, result.Allowed)
			assert.Equal(t, tt.wantReason, result.Reason)
			assert.Equal(t, tt.wantMatch, result.MatchedPrincipal)
		})
	}
}

func TestAuthorizePRCommandActorTeams(t *testing.T) {
	tests := []struct {
		name                  string
		configure             func(*api.ServerConfig)
		teamMembersStatusCode int
		teamMembers           []string
		wantAllow             bool
		wantReason            string
		wantMatch             string
		wantErr               bool
	}{
		{
			name: "admin team allows",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
			},
			teamMembers: []string{"mona"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedAdminTeam,
			wantMatch:   "octocat/schema-admins",
		},
		{
			name: "admin team takes precedence over admin user",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
			},
			teamMembers: []string{"mona"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedAdminTeam,
			wantMatch:   "octocat/schema-admins",
		},
		{
			name: "admin user allows after admin team non-member",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
				cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
			},
			teamMembers: []string{"hubot"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedAdminUser,
			wantMatch:   "mona",
		},
		{
			name: "operator team allows",
			configure: func(cfg *api.ServerConfig) {
				db := cfg.Databases["orders"]
				db.OperatorTeams = []string{"octocat/orders-operators"}
				cfg.Databases["orders"] = db
			},
			teamMembers: []string{"mona"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedOperatorTeam,
			wantMatch:   "octocat/orders-operators",
		},
		{
			name: "repo admin team allows",
			configure: func(cfg *api.ServerConfig) {
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/hello-world": {AdminTeams: []string{"octocat/repo-admins"}},
				}
			},
			teamMembers: []string{"mona"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedRepoAdminTeam,
			wantMatch:   "octocat/repo-admins",
		},
		{
			name: "repo admin team takes precedence over operator team",
			configure: func(cfg *api.ServerConfig) {
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/hello-world": {AdminTeams: []string{"octocat/repo-admins"}},
				}
				db := cfg.Databases["orders"]
				db.OperatorTeams = []string{"octocat/orders-operators"}
				cfg.Databases["orders"] = db
			},
			teamMembers: []string{"mona"},
			wantAllow:   true,
			wantReason:  api.ActorAuthReasonAllowedRepoAdminTeam,
			wantMatch:   "octocat/repo-admins",
		},
		{
			name: "not a member denies",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
			},
			teamMembers: []string{"hubot"},
			wantReason:  api.ActorAuthReasonNotAuthorized,
		},
		{
			name: "admin team membership visibility error fails closed",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
			},
			teamMembersStatusCode: http.StatusForbidden,
			wantReason:            api.ActorAuthReasonGitHubError,
			wantErr:               true,
		},
		{
			name: "GitHub error fails closed",
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
			},
			teamMembersStatusCode: http.StatusInternalServerError,
			wantReason:            api.ActorAuthReasonGitHubError,
			wantErr:               true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			teamMembersStatusCode := tt.teamMembersStatusCode
			if teamMembersStatusCode == 0 {
				teamMembersStatusCode = http.StatusOK
			}
			handleTeamMembers(t, mux, "octocat", "schema-admins", teamMembersStatusCode, tt.teamMembers...)
			handleTeamMembers(t, mux, "octocat", "repo-admins", teamMembersStatusCode, tt.teamMembers...)
			handleTeamMembers(t, mux, "octocat", "orders-operators", teamMembersStatusCode, tt.teamMembers...)
			installClient := ghclient.NewInstallationClient(client, testLogger())

			cfg := actorAuthTestConfig(true, tt.configure)
			h := actorAuthTestHandler(cfg, installClient)
			result, err := h.authorizePRCommandActor(t.Context(), installClient, "mona", "octocat/hello-world", "orders")
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantAllow, result.Allowed)
			assert.Equal(t, tt.wantReason, result.Reason)
			assert.Equal(t, tt.wantMatch, result.MatchedPrincipal)
		})
	}
}

// A server serving repositories of two organizations lists teams of both. On
// a PR of one organization only that organization's teams can authorize: the
// fake GitHub has no route for the acme teams, so reading one would fail
// the check. When every listed team belongs to another organization, nobody
// is configured for the PR and the command is denied.
func TestAuthorizePRCommandActorReadsOnlyThePROrganizationsTeams(t *testing.T) {
	tests := map[string]struct {
		configure  func(*api.ServerConfig)
		wantReason string
		wantMatch  string
	}{
		"the PR organization's operator team allows": {
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"acme/schema-admins"}
				cfg.Repos = map[string]api.RepoConfig{
					"octocat/hello-world": {AdminTeams: []string{"acme/repo-admins"}},
				}
				db := cfg.Databases["orders"]
				db.OperatorTeams = []string{"acme/orders-operators", "octocat/orders-operators"}
				cfg.Databases["orders"] = db
			},
			wantReason: api.ActorAuthReasonAllowedOperatorTeam,
			wantMatch:  "octocat/orders-operators",
		},
		"only another organization's teams deny": {
			configure: func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"acme/schema-admins"}
			},
			wantReason: api.ActorAuthReasonNoTeamInRepoOrg,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			handleTeamMembers(t, mux, "octocat", "orders-operators", http.StatusOK, "mona")
			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := actorAuthTestHandler(actorAuthTestConfig(true, tt.configure), installClient)

			result, err := h.authorizePRCommandActor(t.Context(), installClient, "mona", "octocat/hello-world", "orders")

			require.NoError(t, err)
			assert.Equal(t, tt.wantMatch != "", result.Allowed)
			assert.Equal(t, tt.wantReason, result.Reason)
			assert.Equal(t, tt.wantMatch, result.MatchedPrincipal)
		})
	}
}

func TestAuthorizePRCommandActorUsersOnlyDoesNotCallGitHub(t *testing.T) {
	client, mux := setupGitHubServer(t)
	var teamCalls atomic.Int32
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		teamCalls.Add(1)
		http.NotFound(w, r)
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())

	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	result, err := h.authorizePRCommandActor(t.Context(), installClient, "mona", "octocat/hello-world", "orders")
	require.NoError(t, err)
	assert.False(t, result.Allowed)
	assert.Equal(t, api.ActorAuthReasonNotAuthorized, result.Reason)
	assert.Equal(t, int32(0), teamCalls.Load(), "users-only config should not query GitHub team membership")
}

func TestAuthorizePRCommandActorMissingServiceFailsClosed(t *testing.T) {
	h := &Handler{logger: testLogger()}
	result, err := h.authorizePRCommandActor(t.Context(), nil, "mona", "octocat/hello-world", "orders")
	require.Error(t, err)
	assert.False(t, result.Allowed)
	assert.Equal(t, api.ActorAuthReasonMissingServerConfig, result.Reason)
}

func TestEnforcePRCommandActorAuthorizationComments(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked, err := h.enforcePRCommandActorAuthorization(t.Context(), installClient, "octocat/hello-world", 1, 12345, "mona", "orders", storage.DatabaseTypeMySQL, "staging", action.Apply, CommandResult{})
	require.NoError(t, err)
	assert.True(t, blocked)

	body := requireComment(t, comments, "authorization comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
	assert.Contains(t, body, "`schemabot apply`")
}

// A mutating PR command targeting a database that is not configured on this
// instance fails closed, but the comment distinguishes the missing-database
// case from a plain access denial so operators do not retry assuming an
// authorization problem.
func TestEnforcePRCommandActorAuthorizationUnconfiguredDatabaseComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked, err := h.enforcePRCommandActorAuthorization(t.Context(), installClient, "octocat/hello-world", 1, 12345, "mona", "payments", storage.DatabaseTypeMySQL, "", action.Unlock, CommandResult{})
	require.NoError(t, err)
	assert.True(t, blocked)

	body := requireComment(t, comments, "unconfigured-database authorization comment")
	assert.Contains(t, body, "database `payments` is not configured on this SchemaBot instance")
	assert.NotContains(t, body, "is not authorized")
}

func TestEnforcePRCommandActorAuthorizationTeamLookupErrorComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusForbidden)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked, err := h.enforcePRCommandActorAuthorization(t.Context(), installClient, "octocat/hello-world", 1, 12345, "mona", "orders", storage.DatabaseTypeMySQL, "staging", action.Apply, CommandResult{})
	require.Error(t, err)
	assert.False(t, blocked)

	body := requireComment(t, comments, "authorization failure comment")
	assert.Contains(t, body, "SchemaBot Authorization Check Failed")
	assert.Contains(t, body, "could not verify authorization")
	assert.Contains(t, body, "No schema change was started")
	assert.Contains(t, body, "GitHub App can read organization members")
	assert.NotContains(t, body, "is not authorized")
}

func TestEnforcePRCommandActorAuthorizationDurableAttemptSuppressesErrorComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusForbidden)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked, err := h.enforcePRCommandActorAuthorization(t.Context(), installClient, "octocat/hello-world", 1, 12345, "mona", "orders", storage.DatabaseTypeMySQL, "staging", action.Apply, CommandResult{SuppressRetryComments: true})
	require.Error(t, err)
	assert.False(t, blocked)
	assert.Empty(t, comments, "a durable attempt must not post per-retry evaluation-failure comments")
}

// TestHandleApplyCommandBlocksUnauthorizedActorBeforePlanning exercises the
// PR apply flow through schema discovery and actor authorization. An actor who
// is not a configured admin/operator should receive a denial comment before
// SchemaBot reconciles checks, creates a plan, or acquires a lock.
func TestHandleApplyCommandBlocksUnauthorizedActorBeforePlanning(t *testing.T) {
	client, mux := setupGitHubServer(t)
	registerApplyDiscoveryEndpoints(t, mux, "orders")

	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	_, _ = h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "mona", CommandResult{Action: action.Apply})

	body := requireComment(t, comments, "unauthorized apply comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
}

// TestHandleApplyCommandResolvesMixedCaseConsumerDatabase proves that a
// consumer schemabot.yaml declaring the database in a different case than the
// server key still resolves to the configured database. The command reaches
// actor authorization (and is denied for an unauthorized actor) instead of
// being reported as an unconfigured database.
func TestHandleApplyCommandResolvesMixedCaseConsumerDatabase(t *testing.T) {
	client, mux := setupGitHubServer(t)
	registerApplyDiscoveryEndpointsDeclaring(t, mux, "orders", "Orders")

	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	_, _ = h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "mona", CommandResult{Action: action.Apply})

	body := requireComment(t, comments, "mixed-case consumer database apply comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
	assert.NotContains(t, body, "is not configured on this server")
}

// Apply-scoped control commands are mutating PR comments, so the full webhook
// path uses the same configured admin/operator authorization as apply before
// recording durable operator intent.
func TestWebhookApplyScopedControlCommandBlocksUnauthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	reactions := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 1}))
	})

	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply_abcd1234",
		Database:        "orders",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      "orders",
	}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	service := api.New(&actorAuthStorage{apply: apply, locks: &actorAuthLockStore{}}, cfg, nil, testLogger())
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	for _, command := range []string{action.Stop, action.Cancel, action.Start} {
		t.Run(command, func(t *testing.T) {
			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment:   "schemabot " + command + " " + apply.ApplyIdentifier + " -e staging",
				userLogin: "mona",
				isPR:      true,
			}, nil)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			require.Equal(t, http.StatusOK, rr.Code)
			assert.Contains(t, rr.Body.String(), command+" started")

			select {
			case reaction := <-reactions:
				assert.Equal(t, "eyes", reaction)
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for "+command+" acknowledgement reaction")
			}

			body := requireComment(t, comments, "unauthorized "+command+" comment")
			assert.Contains(t, body, "SchemaBot Command Not Authorized")
			assert.Contains(t, body, "@mona is not authorized")
			assert.Contains(t, body, "`schemabot "+command+"`")
		})
	}
}

// TestHandleRollbackCommandBlocksUnauthorizedActor exercises the PR rollback
// flow with actor authorization enabled. Rollback executes DDL against the
// target database, so an actor who is not a configured admin/operator receives
// a denial comment before SchemaBot generates a rollback plan or acquires a
// lock. A conflicting lock is seeded so the test also proves the authorization
// gate runs before the lock-conflict probe: an unauthorized actor must not be
// able to learn lock ownership by probing apply IDs.
func TestHandleRollbackCommandBlocksUnauthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "octocat/other-repo#9",
		Repository:   "octocat/other-repo",
		PullRequest:  9,
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{apply: actorAuthRollbackApply(), locks: locks}, installClient)

	_, _ = h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", CommandResult{Action: action.Rollback, ApplyID: "apply_abcd1234", Environment: "staging"})

	body := requireComment(t, comments, "unauthorized rollback comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
	assert.Contains(t, body, "`schemabot rollback`")
	assert.NotContains(t, body, "Rollback Blocked", "denied rollback must not leak lock-conflict detail")
	assert.NotContains(t, body, "octocat/other-repo#9", "denied rollback must not reveal the conflicting lock owner")
	assert.Empty(t, locks.acquired, "denied rollback must not acquire a lock")
}

// TestHandleRollbackCommandAllowsAuthorizedActor verifies that a configured
// admin proceeds past the actor authorization gate for rollback: the command
// reaches the lock check and reports the conflicting lock owner.
func TestHandleRollbackCommandAllowsAuthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "octocat/other-repo#9",
		Repository:   "octocat/other-repo",
		PullRequest:  9,
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{apply: actorAuthRollbackApply(), locks: locks}, installClient)

	_, _ = h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "hubot", CommandResult{Action: action.Rollback, ApplyID: "apply_abcd1234", Environment: "staging"})

	body := requireComment(t, comments, "rollback blocked-by-lock comment")
	assert.Contains(t, body, "Rollback Blocked")
	assert.Contains(t, body, "octocat/other-repo#9")
	assert.NotContains(t, body, "is not authorized")
}

// TestHandleRollbackConfirmCommandBlocksUnauthorizedActor exercises the PR
// rollback-confirm flow with actor authorization enabled. Rollback-confirm
// executes DDL with unsafe changes allowed, so an actor who is not a
// configured admin/operator receives a denial comment before SchemaBot releases
// the PR-owned rollback lock or executes the rollback.
func TestHandleRollbackConfirmCommandBlocksUnauthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName:  "orders",
		DatabaseType:  storage.DatabaseTypeMySQL,
		Owner:         "octocat/hello-world#1",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		PendingPlanID: rollbackPendingPlanID("rollback-plan-auth"),
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{locks: locks, plan: rollbackAuthPlan()}, installClient)

	_, _ = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "mona", CommandResult{Action: action.RollbackConfirm})

	body := requireComment(t, comments, "unauthorized rollback-confirm comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
	assert.Contains(t, body, "`schemabot rollback-confirm`")
	assert.Empty(t, locks.released, "denied rollback-confirm must not release the lock")
	assert.Empty(t, locks.releasedIfPending, "denied rollback-confirm must not release the pinned rollback lock")
}

// TestHandleRollbackConfirmCommandAllowsAuthorizedActor verifies that a
// configured admin proceeds past the actor authorization gate for
// rollback-confirm: the command reports that this PR has no pending rollback
// plan without relying on current PR schema-file discovery.
func TestHandleRollbackConfirmCommandAllowsAuthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{locks: &actorAuthLockStore{}}, installClient)

	_, _ = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot", CommandResult{Action: action.RollbackConfirm})

	body := requireComment(t, comments, "rollback-confirm no-lock comment")
	assert.Contains(t, body, "No Lock Found")
	assert.Contains(t, body, "No rollback plan is pending for this PR")
	assert.NotContains(t, body, "is not authorized")
}

func rollbackAuthPlan() *storage.Plan {
	return &storage.Plan{
		PlanIdentifier: "rollback-plan-auth",
		Database:       "orders",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		Deployment:     "orders",
		Namespaces: map[string]*storage.NamespacePlanData{
			"orders": {
				Tables: []storage.TableChange{{Table: "users", Operation: "drop", DDL: "DROP TABLE `users`"}},
			},
		},
	}
}

// TestHandleUnlockCommandBlocksUnauthorizedActor exercises the PR force-unlock
// flow with actor authorization enabled. Unlock releases lock state — with
// --force it can clear locks owned by CLI sessions — so an actor who is not a
// configured admin/operator receives a denial comment and every lock stays
// held.
func TestHandleUnlockCommandBlocksUnauthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "cli:dev@workstation",
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{locks: locks}, installClient)

	_, _ = h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "mona", CommandResult{Action: action.Unlock, Force: true, Database: "orders"})

	body := requireComment(t, comments, "unauthorized unlock comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
	assert.Contains(t, body, "`schemabot unlock`")
	assert.Empty(t, locks.releasedByID, "denied unlock must not release any lock")
}

// TestHandleUnlockCommandAllowsAuthorizedActor verifies that a configured
// admin proceeds past the actor authorization gate for force unlock: the
// CLI-owned lock is force-released and a release comment is posted.
func TestHandleUnlockCommandAllowsAuthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "cli:dev@workstation",
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{locks: locks}, installClient)

	_, _ = h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "hubot", CommandResult{Action: action.Unlock, Force: true, Database: "orders"})

	body := requireComment(t, comments, "unlock success comment")
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "@hubot")
	assert.Equal(t, []string{"orders"}, locks.releasedByID)
}

// TestHandleUnlockCommandUnconfiguredDatabaseHint exercises the PR force-unlock
// flow against a database that is not configured on this SchemaBot instance.
// The actor authorization gate fails closed and no lock is released, but the
// operator-facing comment differentiates the missing-database case from a plain
// access denial so the operator does not assume an authorization problem.
func TestHandleUnlockCommandUnconfiguredDatabaseHint(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "payments",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "cli:dev@workstation",
	}}}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthStorageTestHandler(cfg, &actorAuthStorage{locks: locks}, installClient)

	_, _ = h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "hubot", CommandResult{Action: action.Unlock, Force: true, Database: "payments"})

	body := requireComment(t, comments, "unconfigured-database unlock comment")
	assert.Contains(t, body, "database `payments` is not configured on this SchemaBot instance")
	assert.NotContains(t, body, "is not authorized", "unconfigured database must not render a plain access denial")
	assert.Empty(t, locks.releasedByID, "unconfigured database unlock must not release any lock")
}

func actorAuthRollbackApply() *storage.Apply {
	completedAt := time.Now()
	return &storage.Apply{
		ID:              42,
		PlanID:          24,
		ApplyIdentifier: "apply_abcd1234",
		Database:        "orders",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      "orders",
		State:           state.Apply.Completed,
		CompletedAt:     &completedAt,
	}
}

// actorAuthStorage backs actor authorization handler tests with a stored apply
// and a lock store that records mutations, so tests can assert that denied
// commands have no lock side effects.
type actorAuthStorage struct {
	emptyStorage
	apply  *storage.Apply
	plan   *storage.Plan
	locks  *actorAuthLockStore
	events storage.WebhookEventStore
}

func (s *actorAuthStorage) WebhookEvents() storage.WebhookEventStore {
	return s.events
}

func (s *actorAuthStorage) Applies() storage.ApplyStore {
	return &actorAuthApplyStore{apply: s.apply}
}

func (s *actorAuthStorage) Locks() storage.LockStore {
	return s.locks
}

func (s *actorAuthStorage) Plans() storage.PlanStore {
	return &actorAuthPlanStore{apply: s.apply, plan: s.plan}
}

func (s *actorAuthStorage) Tasks() storage.TaskStore {
	return &actorAuthTaskStore{apply: s.apply}
}

type actorAuthApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
}

func (s *actorAuthApplyStore) GetByApplyIdentifier(_ context.Context, applyIdentifier string) (*storage.Apply, error) {
	if s.apply == nil || s.apply.ApplyIdentifier != applyIdentifier {
		return nil, nil
	}
	return s.apply, nil
}

func (s *actorAuthApplyStore) GetByDatabase(_ context.Context, _, _, _ string) ([]*storage.Apply, error) {
	return nil, nil
}

// GetByPlan serves the rollback-confirm already-ran check with the one apply
// this store holds, when that apply was created from the requested plan.
func (s *actorAuthApplyStore) GetByPlan(_ context.Context, planID int64) (*storage.Apply, error) {
	if s.apply == nil || s.apply.PlanID != planID {
		return nil, nil
	}
	return s.apply, nil
}

type actorAuthPlanStore struct {
	storage.PlanStore
	apply *storage.Apply
	plan  *storage.Plan
}

func (s *actorAuthPlanStore) Get(_ context.Context, identifier string) (*storage.Plan, error) {
	if s.plan == nil || s.plan.PlanIdentifier != identifier {
		return nil, nil
	}
	return s.plan, nil
}

func (s *actorAuthPlanStore) GetByID(_ context.Context, id int64) (*storage.Plan, error) {
	if s.plan != nil && s.plan.ID == id {
		return s.plan, nil
	}
	if s.apply == nil || s.apply.PlanID != id {
		return nil, nil
	}
	return &storage.Plan{
		ID:           s.apply.PlanID,
		Database:     s.apply.Database,
		DatabaseType: s.apply.DatabaseType,
		Environment:  s.apply.Environment,
		Namespaces: map[string]*storage.NamespacePlanData{
			s.apply.Database: {
				OriginalFiles:         map[string]string{"users.sql": "CREATE TABLE `users` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
				OriginalFilesCaptured: true,
			},
		},
	}, nil
}

type actorAuthTaskStore struct {
	storage.TaskStore
	apply *storage.Apply
}

func (s *actorAuthTaskStore) GetByDatabase(_ context.Context, database string) ([]*storage.Task, error) {
	if s.apply == nil || s.apply.Database != database {
		return nil, nil
	}
	return []*storage.Task{{
		ApplyID:      s.apply.ID,
		PlanID:       s.apply.PlanID,
		Database:     s.apply.Database,
		DatabaseType: s.apply.DatabaseType,
		Repository:   s.apply.Repository,
		PullRequest:  s.apply.PullRequest,
		Environment:  s.apply.Environment,
		State:        state.Task.Completed,
		CompletedAt:  s.apply.CompletedAt,
		CreatedAt:    s.apply.CreatedAt,
	}}, nil
}

// actorAuthLockStore serves locks from a fixed set and records every lock
// mutation so tests can assert which releases and acquisitions happened.
// Setting getErr makes every Get call fail with that error, simulating a
// storage outage during the lock lookup; setting releaseErr does the same for
// every release method, simulating an outage during lock release.
type actorAuthLockStore struct {
	storage.LockStore
	locks             []*storage.Lock
	getErr            error
	acquired          []*storage.Lock
	released          []string
	releasedIfPending []string
	releasedByID      []string
	cleared           []string
	releaseErr        error
}

func (s *actorAuthLockStore) Get(_ context.Context, database, dbType string) (*storage.Lock, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	for _, lock := range s.locks {
		if lock.DatabaseName == database && lock.DatabaseType == dbType {
			return lock, nil
		}
	}
	return nil, nil
}

func (s *actorAuthLockStore) GetByPR(_ context.Context, repo string, pr int) ([]*storage.Lock, error) {
	var matches []*storage.Lock
	for _, lock := range s.locks {
		if lock.Repository == repo && lock.PullRequest == pr {
			matches = append(matches, lock)
		}
	}
	return matches, nil
}

func (s *actorAuthLockStore) List(_ context.Context) ([]*storage.Lock, error) {
	return s.locks, nil
}

func (s *actorAuthLockStore) Acquire(_ context.Context, lock *storage.Lock) error {
	s.acquired = append(s.acquired, lock)
	return nil
}

func (s *actorAuthLockStore) Release(_ context.Context, database, _, _ string) error {
	if s.releaseErr != nil {
		return s.releaseErr
	}
	s.released = append(s.released, database)
	return nil
}

func (s *actorAuthLockStore) ReleaseIfPendingPlanID(_ context.Context, _, _, _, pendingPlanID string) (bool, error) {
	if s.releaseErr != nil {
		return false, s.releaseErr
	}
	s.releasedIfPending = append(s.releasedIfPending, pendingPlanID)
	return true, nil
}

func (s *actorAuthLockStore) ClearPendingPlanID(_ context.Context, observed *storage.Lock, _ *storage.WebhookEventLease) (bool, error) {
	if s.releaseErr != nil {
		return false, s.releaseErr
	}
	s.cleared = append(s.cleared, observed.PendingPlanID)
	return true, nil
}

func (s *actorAuthLockStore) ReleaseByIDIfUnused(_ context.Context, _ int64, database, _, _, _ string) error {
	if s.releaseErr != nil {
		return s.releaseErr
	}
	s.releasedByID = append(s.releasedByID, database)
	return nil
}

func actorAuthTestConfig(enabled bool, opts ...func(*api.ServerConfig)) *api.ServerConfig {
	cfg := &api.ServerConfig{
		PRCommandAuthorization: api.PRCommandAuthorizationConfig{Enabled: enabled},
		Databases: map[string]api.DatabaseConfig{
			"orders": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]api.EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost)/orders"},
				},
			},
		},
	}
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}

func actorAuthTestHandler(cfg *api.ServerConfig, installClient *ghclient.InstallationClient) *Handler {
	return actorAuthStorageTestHandler(cfg, nil, installClient)
}

func actorAuthStorageTestHandler(cfg *api.ServerConfig, store storage.Storage, installClient *ghclient.InstallationClient) *Handler {
	service := api.New(store, cfg, nil, testLogger())
	return &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                            testLogger(),
	}
}

// commentRecorder returns a mux handler that captures posted PR comment bodies
// on the given channel and responds like the GitHub create-comment API.
// A user-issued plan reads the resolved database's live schema, so an actor
// who is neither an admin nor one of that database's operators is blocked
// with a rejection that lists who can run the command.
func TestPlanForResolvedDatabaseBlocksUnauthorizedActor(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked := h.planForResolvedDatabaseBlocked(t.Context(), nil, "octocat/hello-world", 1, 12345, "mona", trustedCommenter, "orders", "")

	assert.True(t, blocked)
	body := requireComment(t, comments, "unauthorized plan comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
}

// The database's configured operator users satisfy the plan gate: planning
// requires the same access the database's mutating commands do.
func TestPlanForResolvedDatabaseAllowsDatabaseOperator(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.OperatorUsers = []string{"mona"}
		cfg.Databases["orders"] = db
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked := h.planForResolvedDatabaseBlocked(t.Context(), nil, "octocat/hello-world", 1, 12345, "mona", trustedCommenter, "orders", "")

	assert.False(t, blocked)
	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("no comment should be posted for an authorized operator, got %q", body))
	default:
	}
}

// The plan comment lists who can apply only to a reader the apply gate would
// deny. A reader the gate admits sees nothing, since applying is their happy
// path, and so does everyone when PR command authorization is off. A reader the
// gate denies for not being listed is named as unable to run the apply. Any
// other denial, such as a database this deployment does not configure, which
// the gate refuses to everyone on the list too, and a reader whose
// authorization cannot be checked, see the list without being named: it stays
// true and names whom to ask.
func TestApplyAuthorizationForPlanComment(t *testing.T) {
	listed := &templates.ApplyAuthorizationData{
		OperatorPrincipals: []string{"octocat/orders-operators", "mona"},
		OtherPrincipals:    []string{"octocat/schema-admins"},
	}
	denied := *listed
	denied.DeniedReader = "hubot"
	unconfigured := &templates.ApplyAuthorizationData{OtherPrincipals: []string{"octocat/schema-admins"}}
	tests := []struct {
		name       string
		enabled    bool
		reader     string
		database   string
		teamStatus int
		want       *templates.ApplyAuthorizationData
	}{
		{name: "operator user sees nothing", enabled: true, reader: "mona", teamStatus: http.StatusOK},
		{name: "admin team member sees nothing", enabled: true, reader: "octo-admin", teamStatus: http.StatusOK},
		{name: "unlisted reader is told they cannot apply", enabled: true, reader: "hubot", teamStatus: http.StatusOK, want: &denied},
		{name: "reader that cannot be checked sees the list", enabled: true, reader: "hubot", teamStatus: http.StatusInternalServerError, want: listed},
		{name: "missing reader sees the list", enabled: true, reader: "", teamStatus: http.StatusOK, want: listed},
		{name: "authorization off shows nothing", enabled: false, reader: "hubot", teamStatus: http.StatusOK},
		{name: "reader denied for a database this deployment does not configure is not named", enabled: true, reader: "hubot", database: "someone-elses-db", teamStatus: http.StatusOK, want: unconfigured},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			handleTeamMembers(t, mux, "octocat", "schema-admins", tt.teamStatus, "octo-admin")
			handleTeamMembers(t, mux, "octocat", "orders-operators", tt.teamStatus)
			installClient := ghclient.NewInstallationClient(client, testLogger())
			cfg := actorAuthTestConfig(tt.enabled, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
				db := cfg.Databases["orders"]
				db.OperatorTeams = []string{"octocat/orders-operators"}
				db.OperatorUsers = []string{"mona"}
				cfg.Databases["orders"] = db
			})
			h := actorAuthTestHandler(cfg, installClient)

			database := tt.database
			if database == "" {
				database = "orders"
			}
			assert.Equal(t, tt.want, h.applyAuthorizationForPlanComment(t.Context(), installClient, "octocat/hello-world", 1, database, tt.reader))
		})
	}
}

// A commented plan checks its requester twice: once at the plan gate and once
// for the comment's who-can-apply list. Within one delivery the second check
// answers from the first one's membership reads, so the list costs no extra
// GitHub request.
func TestPlanGateAndPlanCommentShareTeamReads(t *testing.T) {
	client, mux := setupGitHubServer(t)
	reads := countTeamReads(t, mux, map[string][]string{
		"schema-admins":    {"octo-admin"},
		"orders-operators": {"mona"},
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthTestHandler(whoCanApplyCostTestConfig(), installClient)
	delivery := ghclient.WithPRInfoCache(t.Context())

	require.False(t, h.planForResolvedDatabaseBlocked(delivery, nil, "octocat/hello-world", 1, 12345, "mona", trustedCommenter, "orders", ""))
	assert.Nil(t, h.applyAuthorizationForPlanComment(delivery, installClient, "octocat/hello-world", 1, "orders", "mona"))

	assert.Equal(t, map[string]int{
		"/orgs/octocat/teams/schema-admins/memberships/mona":    1,
		"/orgs/octocat/teams/schema-admins":                     1,
		"/orgs/octocat/teams/orders-operators/memberships/mona": 1,
	}, reads.snapshot())
}

// An auto-plan's comment checks the PR author with no gate read to reuse. It
// reads the author's membership of each configured team, one request per team
// whatever the team's size, and stops at the first team that includes them.
func TestPlanCommentReadsOneMembershipPerTeam(t *testing.T) {
	tests := []struct {
		name   string
		reader string
		want   []string
	}{
		{name: "admin team member", reader: "octo-admin", want: []string{
			"/orgs/octocat/teams/schema-admins/memberships/octo-admin",
		}},
		{name: "operator team member", reader: "mona", want: []string{
			"/orgs/octocat/teams/schema-admins/memberships/mona",
			"/orgs/octocat/teams/schema-admins",
			"/orgs/octocat/teams/orders-operators/memberships/mona",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			reads := countTeamReads(t, mux, map[string][]string{
				"schema-admins":    {"octo-admin"},
				"orders-operators": {"mona"},
			})
			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := actorAuthTestHandler(whoCanApplyCostTestConfig(), installClient)

			assert.Nil(t, h.applyAuthorizationForPlanComment(ghclient.WithPRInfoCache(t.Context()), installClient, "octocat/hello-world", 1, "orders", tt.reader))

			want := map[string]int{}
			for _, path := range tt.want {
				want[path] = 1
			}
			assert.Equal(t, want, reads.snapshot())
		})
	}
}

func whoCanApplyCostTestConfig() *api.ServerConfig {
	return actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
		db := cfg.Databases["orders"]
		db.OperatorTeams = []string{"octocat/orders-operators"}
		cfg.Databases["orders"] = db
	})
}

// teamReadCounts counts the requests a test's GitHub server receives for
// octocat's teams, by path.
type teamReadCounts struct {
	mu    sync.Mutex
	reads map[string]int
}

func (c *teamReadCounts) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.reads)
}

// countTeamReads serves each octocat team in teams, with its members, as
// handleTeamMembers does, and counts every request.
func countTeamReads(t *testing.T, mux *http.ServeMux, teams map[string][]string) *teamReadCounts {
	t.Helper()
	counts := &teamReadCounts{reads: map[string]int{}}
	teamsMux := http.NewServeMux()
	for slug, members := range teams {
		handleTeamMembers(t, teamsMux, "octocat", slug, http.StatusOK, members...)
	}
	mux.HandleFunc("GET /orgs/octocat/teams/", func(w http.ResponseWriter, r *http.Request) {
		counts.mu.Lock()
		counts.reads[r.URL.Path]++
		counts.mu.Unlock()
		teamsMux.ServeHTTP(w, r)
	})
	return counts
}

// A commented plan answers its requester. An auto-plan has no requester, so it
// answers the PR author, who is the one expected to run the apply.
func TestPlanCommentReader(t *testing.T) {
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "open",
			"head":  map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base":  map[string]any{"sha": "def456", "ref": "main"},
			"user":  map[string]any{"login": "pr-author"},
		}))
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthTestHandler(actorAuthTestConfig(true), installClient)

	assert.Equal(t, "mona", h.planCommentReader(t.Context(), installClient, "octocat/hello-world", 1, "mona"))
	assert.Equal(t, "pr-author", h.planCommentReader(t.Context(), installClient, "octocat/hello-world", 1, ""))
	assert.Empty(t, h.planCommentReader(t.Context(), installClient, "octocat/hello-world", 2, ""), "an unreadable PR leaves no reader to check")
}

// The plan comment's list and the command gate are built separately, so this
// pins them together: for every tier that can grant a command, the principal
// that grants it is listed, and an actor granted by nothing listed is denied.
func TestApplyAuthorizationForPlanCommentMatchesGate(t *testing.T) {
	tiers := []struct {
		name      string
		principal string
		configure func(cfg *api.ServerConfig)
	}{
		{"deployment admin team", "octocat/schema-admins", func(cfg *api.ServerConfig) {
			cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
		}},
		{"deployment admin user", "mona", func(cfg *api.ServerConfig) {
			cfg.PRCommandAuthorization.AdminUsers = []string{"mona"}
		}},
		{"repository admin team", "octocat/repo-admins", func(cfg *api.ServerConfig) {
			cfg.Repos = map[string]api.RepoConfig{"octocat/hello-world": {AdminTeams: []string{"octocat/repo-admins"}}}
		}},
		{"repository admin user", "mona", func(cfg *api.ServerConfig) {
			cfg.Repos = map[string]api.RepoConfig{"octocat/hello-world": {AdminUsers: []string{"mona"}}}
		}},
		{"database operator team", "octocat/orders-operators", func(cfg *api.ServerConfig) {
			db := cfg.Databases["orders"]
			db.OperatorTeams = []string{"octocat/orders-operators"}
			cfg.Databases["orders"] = db
		}},
		{"database operator user", "mona", func(cfg *api.ServerConfig) {
			db := cfg.Databases["orders"]
			db.OperatorUsers = []string{"mona"}
			cfg.Databases["orders"] = db
		}},
	}
	for _, tier := range tiers {
		t.Run(tier.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			for _, slug := range []string{"schema-admins", "repo-admins", "orders-operators"} {
				handleTeamMembers(t, mux, "octocat", slug, http.StatusOK, "mona")
			}
			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := actorAuthTestHandler(actorAuthTestConfig(true, tier.configure), installClient)

			result, err := h.authorizePRCommandActor(t.Context(), installClient, "mona", "octocat/hello-world", "orders")
			require.NoError(t, err)
			assert.True(t, result.Allowed, "the gate admits mona through the %s", tier.name)

			assert.Nil(t, h.applyAuthorizationForPlanComment(t.Context(), installClient, "octocat/hello-world", 1, "orders", "mona"),
				"a reader the gate admits sees no list")

			denied, err := h.authorizePRCommandActor(t.Context(), installClient, "hubot", "octocat/hello-world", "orders")
			require.NoError(t, err)
			assert.False(t, denied.Allowed, "an actor outside the listed %s is denied", tier.principal)

			auth := h.applyAuthorizationForPlanComment(t.Context(), installClient, "octocat/hello-world", 1, "orders", "hubot")
			require.NotNil(t, auth, "a reader the gate denies sees the list")
			listed := append(append([]string{}, auth.OperatorPrincipals...), auth.OtherPrincipals...)
			assert.Equal(t, []string{tier.principal}, listed)
		})
	}
}

// With PR command authorization disabled, plan keeps its ungated behavior.
func TestPlanForResolvedDatabaseUngatedWhenAuthorizationDisabled(t *testing.T) {
	client, _ := setupGitHubServer(t)

	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := actorAuthTestHandler(actorAuthTestConfig(false), installClient)

	blocked := h.planForResolvedDatabaseBlocked(t.Context(), nil, "octocat/hello-world", 1, 12345, "mona", trustedCommenter, "orders", "")

	assert.False(t, blocked)
}

// A database not configured on this deployment defers to the downstream
// ownership handling, so fan-out deployments stay silent instead of posting
// authorization rejections for databases they do not manage.
func TestPlanForResolvedDatabaseSkipsGateForUnconfiguredDatabase(t *testing.T) {
	client, _ := setupGitHubServer(t)

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthTestHandler(cfg, installClient)

	blocked := h.planForResolvedDatabaseBlocked(t.Context(), nil, "octocat/hello-world", 1, 12345, "mona", trustedCommenter, "someone-elses-db", "")

	assert.False(t, blocked)
}

// The full plan command path authorizes the actor once discovery resolves
// the database — even when the PR itself touches that database's schema,
// planning it requires the database's configured principals.
func TestHandleMultiEnvPlanBlocksUnauthorizedActorAfterDiscovery(t *testing.T) {
	client, mux := setupGitHubServer(t)
	registerApplyDiscoveryEndpoints(t, mux, "orders")
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthStorageTestHandler(cfg, &emptyStorage{}, installClient)

	h.handleMultiEnvPlan("octocat/hello-world", 1, "orders", "", 12345, "mona", trustedCommenter, false, 0, true, 0, nil, prSchemaAdmission{})

	body := requireComment(t, comments, "unauthorized plan comment")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.Contains(t, body, "@mona is not authorized")
}

func commentRecorder(t *testing.T, comments chan<- string) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
	}
}

// requireComment waits for the next captured PR comment and fails the test if
// none arrives before the deadline.
func requireComment(t *testing.T, comments <-chan string, failureContext string) string {
	t.Helper()
	select {
	case body := <-comments:
		return body
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment", failureContext)
		return ""
	}
}

// handleTeamMembers serves GitHub's team membership and team reads for
// org/slug the way GitHub answers them: with statusCode 200, a listed member
// reads as an active membership, anyone else as a 404 on a readable team; any
// other statusCode is what both reads return, as for a team the App cannot see.
func handleTeamMembers(t *testing.T, mux *http.ServeMux, org, slug string, statusCode int, members ...string) {
	t.Helper()
	writeStatus := func(w http.ResponseWriter, status int) {
		w.WriteHeader(status)
		_, err := fmt.Fprint(w, http.StatusText(status))
		require.NoError(t, err)
	}
	mux.HandleFunc(fmt.Sprintf("GET /orgs/%s/teams/%s/memberships/{username}", org, slug), func(w http.ResponseWriter, r *http.Request) {
		if statusCode != http.StatusOK {
			writeStatus(w, statusCode)
			return
		}
		for _, member := range members {
			if strings.EqualFold(member, r.PathValue("username")) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]string{"state": "active", "role": "member"}))
				return
			}
		}
		writeStatus(w, http.StatusNotFound)
	})
	mux.HandleFunc(fmt.Sprintf("GET /orgs/%s/teams/%s", org, slug), func(w http.ResponseWriter, _ *http.Request) {
		if statusCode != http.StatusOK {
			writeStatus(w, statusCode)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 1, "slug": slug}))
	})
}

func registerApplyDiscoveryEndpoints(t *testing.T, mux *http.ServeMux, database string) {
	t.Helper()
	registerApplyDiscoveryEndpointsDeclaring(t, mux, database, database)
}

// registerApplyDiscoveryEndpointsDeclaring serves a schema directory named
// database whose schemabot.yaml declares declaredDatabase, so tests can vary
// the author's spelling independently of the directory layout.
func registerApplyDiscoveryEndpointsDeclaring(t *testing.T, mux *http.ServeMux, database, declaredDatabase string) {
	t.Helper()

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", declaredDatabase)
	schemaSQL := "CREATE TABLE `users` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`))"

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "open",
			"head":  map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base":  map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user":  map[string]any{"login": "testuser"}, "author_association": "MEMBER",
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]string{{
			"filename": "schema/" + database + "/users.sql",
			"status":   "added",
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/"+database+"/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
			"content":  base64.StdEncoding.EncodeToString([]byte(schemabotConfig)),
			"encoding": "base64",
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"tree": []map[string]any{{
				"path": "schema/" + database + "/users.sql",
				"mode": "100644",
				"type": "blob",
				"sha":  "userssha",
				"size": len(schemaSQL),
			}},
			"truncated": false,
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/userssha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
			"content":  base64.StdEncoding.EncodeToString([]byte(schemaSQL)),
			"encoding": "base64",
		}))
	})
}

// failFirstClientFactory fails its first ForInstallation call and serves its
// client afterwards, the way an installation token fetch that clears a moment
// later behaves: the authorization client cannot be created, yet a comment
// posted right after it lands on the PR.
type failFirstClientFactory struct {
	fakeClientFactory
	calls atomic.Int32
}

func (f *failFirstClientFactory) ForInstallation(installationID int64) (*ghclient.InstallationClient, error) {
	if f.calls.Add(1) == 1 {
		return nil, errors.New("installation token unavailable")
	}
	return f.fakeClientFactory.ForInstallation(installationID)
}

// A transient failure to create the authorization client is retryable. A
// durable attempt withholds the authorization-unavailable comment, because
// the driver re-drives the command and posts one terminal answer if every
// attempt fails; synchronous handling has no driver, so the comment is the
// command's answer. Either way the command fails closed and is retryable.
func TestTransientAuthorizationClientFailureCommentsOnlyWithoutDurableRetry(t *testing.T) {
	cores := []struct {
		name string
		run  func(t *testing.T, ghClients ghclient.ClientSet, suppress bool) (bool, error)
	}{
		{
			name: "unlock",
			run: func(t *testing.T, ghClients ghclient.ClientSet, suppress bool) (bool, error) {
				lockStore := &unlockTestLockStore{locks: []*storage.Lock{prOwnedOrdersLock()}}
				st := &unlockTestStorage{locks: lockStore, applies: &noActiveAppliesStore{}}
				h := actorAuthClientSetTestHandler(t, st, ghClients)
				retry, err := h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "testuser",
					CommandResult{Action: action.Unlock, SuppressRetryComments: suppress})
				assert.Zero(t, lockStore.releaseCalls, "no lock may be released when the authorization gate cannot run")
				return retry, err
			},
		},
		{
			name: "rollback",
			run: func(t *testing.T, ghClients ghclient.ClientSet, suppress bool) (bool, error) {
				st := &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: completedSourceApply()}}
				h := actorAuthClientSetTestHandler(t, st, ghClients)
				result := rollbackCommand()
				result.SuppressRetryComments = suppress
				return h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", result)
			},
		},
		{
			name: "stop",
			run: func(t *testing.T, ghClients ghclient.ClientSet, suppress bool) (bool, error) {
				st := &planControlStorage{applies: &planControlApplyStore{apply: controlOperationTestApply("spirit")}}
				h := actorAuthClientSetTestHandler(t, st, ghClients)
				result := planControlCommandResult()
				result.SuppressRetryComments = suppress
				return h.stopCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", result)
			},
		},
	}
	for _, core := range cores {
		t.Run(core.name, func(t *testing.T) {
			for _, durable := range []bool{true, false} {
				t.Run(fmt.Sprintf("durable=%t", durable), func(t *testing.T) {
					client, mux := setupGitHubServer(t)
					comments := recordComments(t, mux)
					factory := &failFirstClientFactory{fakeClientFactory: fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}}

					retry, err := core.run(t, ghclient.NewSingleClientSet(defaultAppName, factory), durable)

					require.Error(t, err)
					assert.NotErrorIs(t, err, errGitHubAppResolution)
					assert.True(t, retry, "a transient authorization client-creation failure must stay retryable")
					if durable {
						assert.Len(t, comments, 0, "a durable attempt must leave the answer to the driver's terminal comment")
						return
					}
					body := requireComment(t, comments, "authorization-unavailable comment")
					assert.Contains(t, body, "SchemaBot Authorization Check Failed")
					assert.Contains(t, body, "No schema change was started")
				})
			}
		})
	}
}
