package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

type emptyStorage struct {
	storage.Storage
}

func (s *emptyStorage) Close() error {
	return nil
}

func (s *emptyStorage) Checks() storage.CheckStore {
	return &emptyCheckStore{}
}

// emptyStorageWriteCutoff is the write cutoff every emptyStorage reports. Its
// fake rows carry no updated_at, so all of them were written before it.
var emptyStorageWriteCutoff = time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)

func (s *emptyStorage) WriteCutoff(context.Context) (time.Time, error) {
	return emptyStorageWriteCutoff, nil
}

func (s *emptyStorage) Applies() storage.ApplyStore {
	return &emptyApplyStore{}
}

func (s *emptyStorage) Locks() storage.LockStore {
	return &emptyLockStore{}
}

func (s *emptyStorage) PlanComments() storage.PlanCommentStore {
	return &emptyPlanCommentStore{}
}

func (s *emptyStorage) MergeGateRequests() storage.MergeGateRequestStore {
	return &emptyMergeGateRequestStore{}
}

// emptyMergeGateRequestStore has no merge gate requests, so every plan is
// planned through request zero.
type emptyMergeGateRequestStore struct {
	storage.MergeGateRequestStore
}

func (s *emptyMergeGateRequestStore) LatestIDForTarget(context.Context, string, string, string) (int64, error) {
	return 0, nil
}

type emptyPlanCommentStore struct {
	storage.PlanCommentStore
}

func (s *emptyPlanCommentStore) ListUnretiredForRepoPR(ctx context.Context, repo string, pr int) ([]*storage.PlanComment, error) {
	return nil, nil
}

type emptyLockStore struct {
	storage.LockStore
}

func (s *emptyLockStore) Get(ctx context.Context, database, dbType string) (*storage.Lock, error) {
	return nil, nil
}

func (s *emptyLockStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Lock, error) {
	return nil, nil
}

type emptyCheckStore struct {
	storage.CheckStore
}

func (s *emptyCheckStore) Get(ctx context.Context, repo string, pr int, environment, dbType, database string) (*storage.Check, error) {
	return nil, nil
}

func (s *emptyCheckStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Check, error) {
	return nil, nil
}

type emptyApplyStore struct {
	storage.ApplyStore
}

func (s *emptyApplyStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Apply, error) {
	return nil, nil
}

func (s *emptyApplyStore) GetByApplyIdentifier(ctx context.Context, applyIdentifier string) (*storage.Apply, error) {
	return nil, nil
}

func (s *emptyApplyStore) GetByPlan(context.Context, int64) (*storage.Apply, error) {
	return nil, nil
}

func (s *emptyApplyStore) FindMissingSummaryComment(context.Context, time.Duration, int) ([]*storage.Apply, error) {
	return nil, nil
}

func (s *emptyApplyStore) FindTerminalWithInProgressCheck(context.Context, int) ([]*storage.Apply, error) {
	return nil, nil
}

func (s *emptyApplyStore) FindTerminalWithUnpublishedCheck(context.Context, time.Duration, int64, int) ([]*storage.Apply, error) {
	return nil, nil
}

type failingStorage struct {
	emptyStorage
}

func (s *failingStorage) Checks() storage.CheckStore {
	return &failingCheckStore{}
}

type failingCheckStore struct {
	storage.CheckStore
}

func (s *failingCheckStore) Get(ctx context.Context, repo string, pr int, environment, dbType, database string) (*storage.Check, error) {
	return nil, errors.New("storage read failed")
}

type sequenceStorage struct {
	emptyStorage
	checks *sequenceCheckStore
}

func (s *sequenceStorage) Checks() storage.CheckStore {
	return s.checks
}

type sequenceCheckStore struct {
	storage.CheckStore
	results []*storage.Check
	calls   int
}

func (s *sequenceCheckStore) Get(ctx context.Context, repo string, pr int, environment, dbType, database string) (*storage.Check, error) {
	s.calls++
	if len(s.results) == 0 {
		return nil, nil
	}
	check := s.results[0]
	s.results = s.results[1:]
	return check, nil
}

func TestWebhookEnvironmentFiltering(t *testing.T) {
	t.Run("non-allowed environment ignored with explicit response", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(&emptyStorage{}, &api.ServerConfig{
			AllowedEnvironments: []string{"staging"},
			Repos:               map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		// Plan targeting production should be ignored by this instance because
		// only staging is in allowed_environments.
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot plan -e production",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "environment handled by another instance")
	})

	t.Run("allowed environment proceeds", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(&emptyStorage{}, &api.ServerConfig{
			AllowedEnvironments: []string{"staging"},
			Repos:               map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		// Plan for staging should proceed past the environment filter. It will fail
		// downstream because there's no schema config on GitHub, but the response
		// proves the environment filter did not block it.
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot plan -e staging",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		// The plan command gets past the environment filter and enters the plan handler.
		// With no service/storage wired up fully, it responds with "plan started".
		assert.NotContains(t, rr.Body.String(), "environment handled by another instance")
	})

	t.Run("empty config allows all environments", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(&emptyStorage{}, &api.ServerConfig{
			Repos: map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		// Plan for production with no allowed_environments config should proceed
		// (empty config allows all environments).
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot plan -e production",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.NotContains(t, rr.Body.String(), "environment handled by another instance")
	})
}

func TestTenantScopedWorkCommandRouting(t *testing.T) {
	t.Run("tenant deployment skips unscoped plan command", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			Tenant: "alpha",
			Repos:  map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot plan -e staging",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "tenant target required")
	})

	t.Run("tenant deployment skips unscoped apply command", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			Tenant: "alpha",
			Repos:  map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot apply -e staging",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "tenant target required")
	})

	t.Run("tenant deployment handles matching plan command", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(&emptyStorage{}, &api.ServerConfig{
			Tenant: "alpha",
			Repos:  map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot plan -e staging -t alpha",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.NotContains(t, rr.Body.String(), "tenant target required")
		assert.NotContains(t, rr.Body.String(), "tenant handled by another instance")
	})

	t.Run("tenant deployment still uses respond_to_unscoped for help", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{
			Tenant: "alpha",
			Repos:  map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "help posted")
	})

	// A participant fans out unscoped rollback and control ops like any other
	// work command: every deployment checks its own storage for the target
	// apply and only the owner acts. A participant whose storage does not hold
	// the apply dispatches the command and then stays silent — it must not post
	// "apply not found" for an apply stored on another tenant's deployment.
	t.Run("participant fans out rollback and control ops and stays silent as a non-owner", func(t *testing.T) {
		for _, tc := range []struct{ comment, dispatched string }{
			{"schemabot rollback apply_a1b2c3 -e staging", "rollback started"},
			{"schemabot stop apply_a1b2c3 -e staging", "stop started"},
			{"schemabot cancel apply_a1b2c3 -e staging", "cancel started"},
		} {
			client, mux := setupGitHubServer(t)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(http.ResponseWriter, *http.Request) {
				assert.Fail(t, fmt.Sprintf("participant must not post a comment for unscoped %q on an unowned apply", tc.comment))
			})
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(http.ResponseWriter, *http.Request) {
				assert.Fail(t, fmt.Sprintf("participant must not react to unscoped %q on an unowned apply", tc.comment))
			})
			factory := &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}

			service := api.New(&emptyStorage{}, &api.ServerConfig{
				Tenant: "alpha",
				Repos: map[string]api.RepoConfig{
					"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
				},
			}, nil, testLogger())

			h := &Handler{
				insecureSkipSignatureVerification: true,
				service:                           service,
				ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
				logger:                            testLogger(),
			}

			req := buildWebhookRequest(t, webhookPayloadOpts{comment: tc.comment, isPR: true}, nil)
			rr := httpResponseRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)
			assert.Contains(t, rr.Body.String(), tc.dispatched,
				"unscoped %q must dispatch on a participant", tc.comment)
			assert.NotContains(t, rr.Body.String(), "tenant target required")
		}
	})

	// A rollback without an apply ID is a usage error every deployment can
	// detect from the comment text alone; an unscoped fan-out participant
	// defers the reply so the leader posts it exactly once.
	t.Run("participant defers rollback missing-apply-id usage error to the leader", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			Tenant: "alpha",
			Repos: map[string]api.RepoConfig{
				"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
			},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot rollback -e staging", isPR: true}, nil)
		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "usage error deferred to leader")
	})
}

//go:fix inline
func TestRespondToUnscoped(t *testing.T) {
	falseVal := false
	trueVal := true
	t.Run("help skipped when respond_to_unscoped is false", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unscoped command skipped")
	})

	t.Run("invalid command skipped when respond_to_unscoped is false", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot foobar",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unscoped command skipped")
	})

	t.Run("invalid environment value skipped when respond_to_unscoped is false", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot apply -e production--allow-unsafe",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unscoped command skipped")
	})

	t.Run("missing environment skipped when respond_to_unscoped is false", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot apply",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unscoped command skipped")
	})

	t.Run("unknown environment skipped when respond_to_unscoped is false", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped:   &falseVal,
			AllowedEnvironments: []string{"staging"},
			Repos:               map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot apply -e prodction",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unscoped command skipped")
	})

	t.Run("targeted command skipped by non-matching tenant", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			Tenant:            "alpha",
			RespondToUnscoped: &trueVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help --tenant beta",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "tenant handled by another instance")
	})

	t.Run("invalid tenant flag is ignored before reactions or comments", func(t *testing.T) {
		service := api.New(nil, &api.ServerConfig{
			Tenant:            "alpha",
			RespondToUnscoped: &trueVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help --tenant alpha@example",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "invalid tenant flag")
	})

	t.Run("targeted help bypasses respond_to_unscoped", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{
			Tenant:            "alpha",
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help -t alpha",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "help posted")
	})

	t.Run("targeted invalid command bypasses respond_to_unscoped", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{
			Tenant:            "alpha",
			RespondToUnscoped: &falseVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot wat -t alpha",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "invalid command")
	})

	t.Run("short tenant flag routes to matching deployment", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{
			Tenant:            "alpha",
			RespondToUnscoped: &trueVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help -t alpha",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "help posted")
	})

	t.Run("help responds when respond_to_unscoped is true", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{
			RespondToUnscoped: &trueVal,
			Repos:             map[string]api.RepoConfig{},
		}, nil, testLogger())

		h := &Handler{
			insecureSkipSignatureVerification: true,
			service:                           service,
			ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                            testLogger(),
		}

		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help",
			isPR:    true,
		}, nil)

		rr := httpResponseRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "help posted")
	})
}

// httpResponseRecorder creates an httptest.ResponseRecorder.
func httpResponseRecorder() *httptest.ResponseRecorder {
	return httptest.NewRecorder()
}

// The message stored on a check a rollback left blocking says what happened
// and points at changing the PR to match the target, the same direction the
// block's remedy gives. It never suggests applying the PR's change again, which
// would undo the rollback.
func TestRollbackCompletedBlockMessagePointsAtChangingThePR(t *testing.T) {
	message := rollbackCompletedBlock.message

	assert.Contains(t, message, "Schema changes were rolled back in this environment, so the target no longer has what this PR asks for.")
	assert.Contains(t, message, "Change the PR to match the target before this check can pass.")
	assert.NotContains(t, message, "apply the PR schema changes again")
	assert.NotContains(t, message, "schemabot plan", "the plan command is the remedy's to give")
}
