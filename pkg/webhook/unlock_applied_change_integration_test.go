//go:build integration

package webhook

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// holderPR is what GitHub answers about octocat/hello-world#1 during an
// unlock: open, merged, or no answer at all.
type holderPR int

const (
	holderOpen holderPR = iota
	holderMerged
	holderUnreadable
)

// unlockPRAndReadComment comments `schemabot unlock` on octocat/hello-world#1
// and returns the comment SchemaBot answers with.
func unlockPRAndReadComment(t *testing.T, svc *api.Service, holder holderPR) string {
	t.Helper()
	mux := http.NewServeMux()
	if holder != holderUnreadable {
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
			merged := holder == holderMerged
			prState := "open"
			if merged {
				prState = "closed"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number": 1, "state": prState, "merged": merged,
				"head": map[string]any{"sha": "abc123", "ref": "feature"},
				"base": map[string]any{"ref": "main"},
			})
		})
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	h := NewHandler(svc, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}, nil, logger, WithInsecureSkipSignatureVerification())
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot unlock", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case body := <-comments:
		return body
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for unlock comment")
		return ""
	}
}

func seedCompletedApply(t *testing.T, svc *api.Service, dbName, environment, applyID string, options storage.ApplyOptions) {
	t.Helper()
	_, err := svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: applyID,
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     environment,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Completed,
		Options:         storage.MarshalApplyOptions(options),
	})
	require.NoError(t, err)
}

// A PR applied its schema change and has not merged, so it still holds the
// database's lock. Unlocking it releases the lock, and the confirmation says
// that until the PR merges other PRs plan to undo the change it applied,
// instead of calling the database free for schema changes.
func TestE2EUnlockNamesTheChangeThePRApplied(t *testing.T) {
	dbName := "webhook_unlock_applied"
	svc := setupE2EService(t, dbName)
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
	seedCompletedApply(t, svc, dbName, "staging", "apply-3602d097c562499d", storage.ApplyOptions{})

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "⚠️ This PR applied `apply-3602d097c562499d` in staging to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.")
	assert.NotContains(t, body, "now available for schema changes")
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "the warning does not keep the lock")
}

// A PR that applied its change and then rolled it back has nothing on the
// database for other PRs to undo, so unlocking it confirms as usual.
func TestE2EUnlockAfterARollbackConfirmsAsUsual(t *testing.T) {
	dbName := "webhook_unlock_rolled_back"
	svc := setupE2EService(t, dbName)
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
	seedCompletedApply(t, svc, dbName, "staging", "apply-3602d097c562499d", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "staging", "apply-7c1d2e3f4a5b6c7d", storage.ApplyOptions{Rollback: true})

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "The database is now available for schema changes.")
	assert.NotContains(t, body, "⚠️")
}

// lockHelloWorld gives octocat/hello-world#1 the database's lock.
func lockHelloWorld(t *testing.T, svc *api.Service, dbName string) {
	t.Helper()
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
}

// A PR that added an index, dropped it in a second apply, and rolled back only
// the second still has the index on the database: the rollback restored the
// schema from before the drop. The confirmation names the first apply.
func TestE2EUnlockAfterRollingBackALaterApplyNamesTheOneStillStanding(t *testing.T) {
	dbName := "webhook_unlock_partial_rollback"
	svc := setupE2EService(t, dbName)
	lockHelloWorld(t, svc, dbName)
	seedCompletedApply(t, svc, dbName, "staging", "apply-1a2b3c4d5e6f7a8b", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "staging", "apply-2b3c4d5e6f7a8b9c", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "staging", "apply-3c4d5e6f7a8b9c0d", storage.ApplyOptions{Rollback: true})

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "⚠️ This PR applied `apply-1a2b3c4d5e6f7a8b` in staging to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.")
	assert.NotContains(t, body, "now available for schema changes")
}

// Locks are not environment-scoped. A PR that applied in staging and
// production and rolled back only staging still has its change in production,
// so the confirmation names the production apply alone.
func TestE2EUnlockJudgesEachEnvironmentOnItsOwn(t *testing.T) {
	dbName := "webhook_unlock_per_environment"
	svc := setupE2EService(t, dbName)
	lockHelloWorld(t, svc, dbName)
	seedCompletedApply(t, svc, dbName, "staging", "apply-4d5e6f7a8b9c0d1e", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "production", "apply-5e6f7a8b9c0d1e2f", storage.ApplyOptions{})
	seedCompletedApply(t, svc, dbName, "staging", "apply-6f7a8b9c0d1e2f3a", storage.ApplyOptions{Rollback: true})

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "⚠️ This PR applied `apply-5e6f7a8b9c0d1e2f` in production to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.")
	assert.NotContains(t, body, "apply-4d5e6f7a8b9c0d1e")
}

// A merged PR's change is on the default branch, so unlocking it after a merge
// confirms as usual.
func TestE2EUnlockAfterTheHolderMergedConfirmsAsUsual(t *testing.T) {
	dbName := "webhook_unlock_merged_holder"
	svc := setupE2EService(t, dbName)
	lockHelloWorld(t, svc, dbName)
	seedCompletedApply(t, svc, dbName, "staging", "apply-7a8b9c0d1e2f3a4b", storage.ApplyOptions{})

	body := unlockPRAndReadComment(t, svc, holderMerged)
	assert.Contains(t, body, "The database is now available for schema changes.")
	assert.NotContains(t, body, "⚠️")
}

// When GitHub does not say whether the holder merged, the confirmation still
// names the applied change but does not claim the PR has not merged.
func TestE2EUnlockWithoutTheHoldersMergeStateDoesNotClaimItIsOpen(t *testing.T) {
	dbName := "webhook_unlock_unknown_merge"
	svc := setupE2EService(t, dbName)
	lockHelloWorld(t, svc, dbName)
	seedCompletedApply(t, svc, dbName, "staging", "apply-8b9c0d1e2f3a4b5c", storage.ApplyOptions{})

	body := unlockPRAndReadComment(t, svc, holderUnreadable)
	assert.Contains(t, body, "⚠️ This PR applied `apply-8b9c0d1e2f3a4b5c` in staging to this database. If it has not merged, other PRs plan to undo that change until it does, so merge it before another PR applies here.")
}

// seedPostgresApplyWithPlan stores a completed PostgreSQL apply by
// octocat/hello-world#1, with a stored plan of changes when changes is not
// nil, and returns nothing: the unlock reads both back.
func seedPostgresApplyWithPlan(t *testing.T, svc *api.Service, dbName, applyID string, options storage.ApplyOptions, changes []storage.TableChange) {
	t.Helper()
	var planID int64
	if changes != nil {
		var err error
		planID, err = svc.Storage().Plans().Create(t.Context(), &storage.Plan{
			PlanIdentifier: "plan-" + applyID,
			Database:       dbName,
			DatabaseType:   storage.DatabaseTypePostgres,
			Repository:     "octocat/hello-world",
			PullRequest:    1,
			Environment:    "staging",
			HeadSHA:        "abc123",
			CreatedAt:      time.Now(),
			Namespaces:     map[string]*storage.NamespacePlanData{"public": {Tables: changes}},
		})
		require.NoError(t, err)
	}
	_, err := svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: applyID,
		PlanID:          planID,
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypePostgres,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          storage.EnginePostgres,
		State:           state.Apply.Completed,
		Options:         storage.MarshalApplyOptions(options),
	})
	require.NoError(t, err)
}

// lockHelloWorldPostgres gives octocat/hello-world#1 the PostgreSQL
// database's lock.
func lockHelloWorldPostgres(t *testing.T, svc *api.Service, dbName string) {
	t.Helper()
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName, DatabaseType: storage.DatabaseTypePostgres, Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	})
}

// A PostgreSQL PR added an enum label and a column in one apply, then rolled
// it back. The rollback dropped the column but kept the label, since a
// rollback reverses table changes only, so the PR's change is still on the
// database and the confirmation names the apply and what its rollback kept.
func TestE2EUnlockAfterAPostgresRollbackThatKeptATypeNamesTheApply(t *testing.T) {
	dbName := "webhook_unlock_rollback_kept_type"
	svc := setupE2EService(t, dbName)
	lockHelloWorldPostgres(t, svc, dbName)
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-9c0d1e2f3a4b5c6d", storage.ApplyOptions{}, []storage.TableChange{
		{Table: "order_status", Operation: "alter_type", DDL: "ALTER TYPE public.order_status ADD VALUE 'refunded'"},
		{Table: "orders", Operation: "alter", DDL: "ALTER TABLE public.orders ADD COLUMN note text"},
	})
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-0d1e2f3a4b5c6d7e", storage.ApplyOptions{Rollback: true}, nil)

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "⚠️ This PR applied `apply-9c0d1e2f3a4b5c6d` in staging (its rollback kept the PostgreSQL types it changed) to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.")
	assert.NotContains(t, body, "now available for schema changes")
}

// A PostgreSQL apply that changed tables only is fully undone by its
// rollback, so unlocking afterwards confirms as usual.
func TestE2EUnlockAfterAPostgresRollbackOfTablesOnlyConfirmsAsUsual(t *testing.T) {
	dbName := "webhook_unlock_rollback_tables_only"
	svc := setupE2EService(t, dbName)
	lockHelloWorldPostgres(t, svc, dbName)
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-1e2f3a4b5c6d7e8f", storage.ApplyOptions{}, []storage.TableChange{
		{Table: "orders", Operation: "alter", DDL: "ALTER TABLE public.orders ADD COLUMN note text"},
	})
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-2f3a4b5c6d7e8f9a", storage.ApplyOptions{Rollback: true}, nil)

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "The database is now available for schema changes.")
	assert.NotContains(t, body, "⚠️")
}

// When the plan of a rolled-back PostgreSQL apply cannot be read, the
// confirmation cannot tell whether the rollback kept a type, so it names the
// apply and says so rather than calling the database free.
func TestE2EUnlockAfterAPostgresRollbackWithoutItsPlanSaysItCouldNotCheck(t *testing.T) {
	dbName := "webhook_unlock_rollback_unread_plan"
	svc := setupE2EService(t, dbName)
	lockHelloWorldPostgres(t, svc, dbName)
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-3a4b5c6d7e8f9a0b", storage.ApplyOptions{}, nil)
	seedPostgresApplyWithPlan(t, svc, dbName, "apply-4b5c6d7e8f9a0b1c", storage.ApplyOptions{Rollback: true}, nil)

	body := unlockPRAndReadComment(t, svc, holderOpen)
	assert.Contains(t, body, "⚠️ This PR applied `apply-3a4b5c6d7e8f9a0b` in staging (SchemaBot could not read what its rollback kept) to this database.")
	assert.NotContains(t, body, "now available for schema changes")
}
