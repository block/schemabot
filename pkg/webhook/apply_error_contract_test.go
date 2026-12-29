package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/action"
)

// applyCommandCore returns a durability disposition (retry, err) that a future
// durable issue_comment driver consumes. The synchronous goSafe wrapper discards
// it, so these tests pin the contract directly on the core.

// A command bootstrap failure (here, the per-installation GitHub client cannot be
// created) is a transient infrastructure failure the same delivery could clear on
// a later attempt, so the core must report it as retryable with a non-nil error.
func TestApplyCommandCoreBootstrapFailureIsRetryable(t *testing.T) {
	h := &Handler{
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{
			forInstallationErr: errors.New("installation token unavailable"),
		}),
		logger: testLogger(),
	}

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "a command bootstrap failure is a transient infra failure a durable driver should re-drive")
}

// A GitHub App resolution failure inside the bootstrap is deterministic per
// deployment config — the same repo resolves to the same missing App on every
// attempt — so the core must report it as terminal rather than re-driving a
// delivery that can only fail until an operator fixes the config. The command
// never ran and no PR comment could be posted, so the core also returns the
// error: the delivery is recorded as failed (its only triage trail) rather
// than completed.
func TestApplyCommandCoreAppResolutionFailureIsTerminal(t *testing.T) {
	h := &Handler{
		ghClients: ghclient.NewClientSet(nil),
		logger:    testLogger(),
	}

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.ErrorIs(t, err, errGitHubAppResolution)
	assert.False(t, retry, "a deterministic GitHub App resolution failure must not be re-driven; recovery is fixing the deployment config")
}

// Terminal outcomes are the command's answer — a static skip or a config-shape
// rejection the same input will always produce — so the core reports them as
// (retry=false, err=nil): a durable driver must not re-drive them.
func TestApplyCommandCoreTerminalDispositions(t *testing.T) {
	// An unscoped fan-out apply for a database this deployment does not own is a
	// deliberate silent no-op, not a failure.
	t.Run("unowned unscoped fan-out is terminal and silent", func(t *testing.T) {
		h, mux, comments := newFanOutSkipHandler(t, aggregateParticipantConfig())
		serveSchemaConfigForDatabase(t, mux, "orders")

		retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

		require.NoError(t, err)
		assert.False(t, retry, "a non-owning fan-out skip is the command's terminal answer, not a retryable failure")
		assert.Empty(t, comments, "the terminal skip must stay silent")
	})

	// The aggregate leader answers for a database its registry lacks, and
	// that answer is as terminal as the silent skip: the same config stays
	// unregistered until an operator registers the database, so re-driving
	// would only re-post the comment.
	t.Run("leader answer for an unregistered database is terminal", func(t *testing.T) {
		h, mux, comments := newFanOutSkipHandler(t, aggregateLeaderConfig())
		serveSchemaConfigForDatabase(t, mux, "orders")

		retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

		require.NoError(t, err)
		assert.False(t, retry, "the leader's answer is the command's terminal answer, not a retryable failure")
		body := requireComment(t, comments, "database-not-registered answer")
		assert.Contains(t, body, "Database Not Registered")
		assert.Contains(t, body, "`orders`")
	})

	// A schema-request rejection (database not configured on this server) posts
	// the command's answer as a PR comment; re-driving would only re-post it, so
	// it is terminal despite the visible error comment.
	t.Run("schema request rejection is terminal", func(t *testing.T) {
		h, mux, comments := newFanOutSkipHandler(t, nonAggregateConfig())
		serveSchemaConfigForDatabase(t, mux, "orders")

		retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

		require.NoError(t, err)
		assert.False(t, retry, "a config-shape rejection is the command's answer, not a transient failure")
		body := requireComment(t, comments, "database-not-configured apply error")
		assert.Contains(t, body, "Database Not Configured")
		assert.Contains(t, body, "`orders`")
	})

	// Requesting an environment the database does not configure is a targeting
	// rejection the same command will always reproduce, so it is terminal even
	// though it surfaces through the generic schema-request error comment.
	t.Run("environment rejection is terminal", func(t *testing.T) {
		cfg := nonAggregateConfig()
		cfg.Databases = map[string]api.DatabaseConfig{
			"orders": {Environments: map[string]api.EnvironmentConfig{"production": {}}},
		}
		h, mux, comments := newFanOutSkipHandler(t, cfg)
		serveSchemaConfigForDatabase(t, mux, "orders")

		retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

		require.NoError(t, err)
		assert.False(t, retry, "an unconfigured-environment rejection is the command's answer, not a transient failure")
		body := requireComment(t, comments, "environment-not-configured apply error")
		assert.Contains(t, body, "database `orders` environment `staging` is not configured on this server")
	})
}

// An aggregate participant that cannot enumerate a truncated repository does
// not know whether it owns the changed schema — it might be the owner and
// simply unable to prove it. A silent defer here could drop a command with no
// deployment answering, so the failure surfaces fail-closed and stays
// retryable for a durable driver.
func TestApplyCommandCoreParticipantTruncatedDiscoverySurfaces(t *testing.T) {
	h, mux, comments := newFanOutSkipHandler(t, aggregateParticipantConfig())
	serveTruncatedRepoWithChangedSchemaFile(t, mux)

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "production", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "incomplete discovery is not the command's answer, so it must stay retryable")
	body := requireComment(t, comments, "participant truncated-discovery error")
	assert.Contains(t, body, "truncated repository tree")
}

// A GitHub read failure during config discovery (here, fetching the changed
// schemabot.yaml returns a server error) is a transient infrastructure failure:
// the same delivery could succeed once GitHub recovers, so the core must report
// it as retryable rather than treating the posted error comment as terminal.
func TestApplyCommandCoreTransientConfigReadFailureIsRetryable(t *testing.T) {
	h, mux, _ := newFanOutSkipHandler(t, nonAggregateConfig())
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]string{{
			"filename": "schemabot.yaml",
			"status":   "modified",
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "a transient GitHub config read failure must stay retryable for a durable driver")
}

// A checks read failure leaves the gate unevaluated, so the apply remains
// retryable and can be safely re-driven once GitHub recovers.
func TestApplyCommandCoreChecksGateEvaluationFailureIsRetryable(t *testing.T) {
	h, mux, _ := newApplyGateContractHandler(t, &emptyStorage{})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "an unevaluated checks gate must be retried")
}

// A storage failure while reading the database's lock stays retryable, and the
// PR comment names the database and the next step without the storage error,
// whose host and driver text stay in the server log.
func TestApplyCommandCoreLockCheckFailureHidesTheCause(t *testing.T) {
	const rawCause = "dial tcp 10.1.2.3:3306: connect: connection refused"
	h, mux, comments := newApplyGateContractHandler(t, &lockStoreStorage{locks: &actorAuthLockStore{getErr: errors.New(rawCause)}})
	registerCheckStatusRESTHandlers(mux, nil)

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "an unreadable lock is a transient storage failure a durable driver should re-drive")
	body := requireComment(t, comments, "lock check failure comment")
	assert.Contains(t, body, "SchemaBot could not check the lock for `orders`, so the apply did not start. Run the command again. If it fails again, the SchemaBot server logs have the cause.")
	assert.NotContains(t, body, "dial tcp")
	assert.NotContains(t, body, "connection refused")
}

// A GitHub failure while reading the PR's changed files stays retryable, and
// the PR comment carries the fixed line instead of the request URL and status
// the GitHub client reports.
func TestApplyCommandCorePRChangesCheckFailureHidesTheCause(t *testing.T) {
	h, mux, comments := newFanOutSkipHandler(t, nonAggregateConfig())
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "an unreadable changed-file list is a transient GitHub failure a durable driver should re-drive")
	body := requireComment(t, comments, "PR changes check failure comment")
	assert.Contains(t, body, "SchemaBot could not check the schema changes in this PR for `staging`, so the apply did not start. Run the command again. If it fails again, the SchemaBot server logs have the cause.")
	assert.NotContains(t, body, "github unavailable")
	assert.NotContains(t, body, "/repos/octocat/hello-world/pulls/1/files")
}

// prFileCapApplyLine is the comment line an apply or apply-confirm on a pull
// request past GitHub's changed-file cap gets, the same line as every other
// command.
const prFileCapApplyLine = "SchemaBot could not complete this command. " +
	"This pull request changes more files than GitHub will report for a single pull request, so the changed-file list SchemaBot reads is incomplete. " +
	"Running the command again returns the same list. " +
	"Split this pull request so GitHub reports the full changed-file list. If it carries schema changes, move them into their own smaller pull request."

// applyCommandCores runs each apply command's core with the same arguments.
var applyCommandCores = []struct {
	action string
	run    func(*Handler, *testing.T, string) (bool, error)
}{
	{action.Apply, func(h *Handler, t *testing.T, repo string) (bool, error) {
		return h.applyCommandCore(t.Context(), repo, 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})
	}},
	{action.ApplyConfirm, func(h *Handler, t *testing.T, repo string) (bool, error) {
		return h.applyConfirmCommandCore(t.Context(), repo, 1, "staging", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})
	}},
}

// An apply or apply-confirm on a pull request past GitHub's changed-file cap
// fails the same way on every attempt, so the comment says to split the pull
// request instead of advising another run.
func TestApplyCommandCorePRPastFileCapNamesTheCap(t *testing.T) {
	for _, core := range applyCommandCores {
		t.Run(core.action, func(t *testing.T) {
			h, mux, comments := newFanOutSkipHandler(t, nonAggregateConfig())
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
					"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
					"user": map[string]any{"login": "testuser"},
				}))
			})
			var pages atomic.Int64
			servePRFileListPastCap(t, mux, 1, &pages, "")

			_, err := core.run(h, t, "octocat/hello-world")

			require.ErrorIs(t, err, ghclient.ErrPRFilesIncomplete)
			body := requireComment(t, comments, "file cap apply comment")
			assert.Contains(t, body, prFileCapApplyLine)
			assert.NotContains(t, body, planControlRetryLine)
		})
	}
}

// With the PR database limit on, the limit's own read of the changed files is
// the first to hit GitHub's cap, so that check's comment says to split the
// pull request too rather than to retry.
func TestApplyCommandCoreAdmissionPastFileCapNamesTheCap(t *testing.T) {
	for _, core := range applyCommandCores {
		t.Run(core.action, func(t *testing.T) {
			f := newSchemaCapTestFixture(t, 0, 0, api.PRSchemaCapConfig{Label: schemaCapTestLabel}, nil)
			f.truncated.Store(true)

			_, err := core.run(f.Handler, t, schemaCapTestRepo)

			require.ErrorIs(t, err, ghclient.ErrPRFilesIncomplete)
			body := requireComment(t, f.comments, "admission file cap comment")
			assert.Contains(t, body, prFileCapApplyLine)
			assert.NotContains(t, body, "Retry the command")
		})
	}
}

// An apply whose read of the pull request's changed files is refused by the
// quota reserve says when the reserve lifts instead of advising another run,
// which the same reserve would refuse again. The refusal's own text, which
// names the refused read and the quota figures, stays in the log.
func TestApplyCommandCoreRefusedByQuotaReserveNamesTheReset(t *testing.T) {
	plain, mux := setupGitHubServer(t)
	reserve := &refuseSchemaReadsOutsidePublication{}
	client := newGitHubClient(t, gh.WithTransport(reserve), gh.WithURLs(new(plain.BaseURL()), nil))
	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	h := &Handler{
		service:   api.New(&emptyStorage{}, nonAggregateConfig(), nil, testLogger()),
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    testLogger(),
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "open",
			"user":  map[string]any{"login": "author"},
			"head":  map[string]any{"sha": "abc123", "ref": "topic"},
			"base":  map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		// A one-line file can be a symlink to a schema file. The diff shows
		// it is one, so listing the changed files reads its target from the
		// tree, and the reserve refuses that read.
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]any{{"filename": "docs/current", "status": "added", "additions": 1}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"default_branch":"main"}`)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"object":{"sha":"def456"}}`)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			writeCommitFilesDiff(t, w, []*gh.CommitFile{{Filename: new("docs/current"), Status: new("added")}}, "docs/current")
			return
		}
		_, _ = fmt.Fprint(w, `{"merge_base_commit":{"sha":"def456"}}`)
	})
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	_, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	_, refused := errors.AsType[*ghclient.QuotaReservedError](err)
	require.True(t, refused, "the apply's read of the changed files is refused by the reserve: %v", err)
	body := requireComment(t, comments, "quota reserve apply comment")
	assert.Regexp(t, `SchemaBot could not complete this command because it is holding back its remaining GitHub API quota for check runs\. `+
		`Comment the command again after the quota resets at \d{2}:\d{2} UTC\.`, body)
	assert.NotContains(t, body, planControlRetryLine)
	assert.NotContains(t, body, "/git/trees/")
}

// A remote deployment that stays unreachable through the plan retries leaves the
// apply retryable. The PR comment names the deployment and target the operator
// configured and carries neither the host nor the transport text.
func TestApplyCommandCorePlanRemoteUnavailableHidesTheCause(t *testing.T) {
	const rawCause = "connection error: dial tcp 10.1.2.3:9090: connect: connection refused"
	cfg := actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.Environments["staging"] = api.EnvironmentConfig{Deployment: "remote", Target: "orders-target"}
		cfg.Databases["orders"] = db
		cfg.TernDeployments = api.TernConfig{"remote": {"staging": "remote:9090"}}
	})
	store := &lockStoreStorage{locks: &actorAuthLockStore{}}
	h, mux, comments := newApplyGateContractHandlerWithConfig(t, cfg, store)
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)
	remote := &flakyPlanTernClient{failPlans: 100, planErr: grpcstatus.Error(grpccodes.Unavailable, rawCause)}
	h.service = api.New(store, cfg, map[string]tern.Client{"remote/staging": remote}, testLogger())
	h.transientPlanRetryDelay = time.Millisecond

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.Error(t, err)
	assert.True(t, retry, "an unreachable remote deployment is transient, so a durable driver should re-drive")
	assert.Positive(t, remote.calls(), "the apply must have reached the plan request")
	body := requireComment(t, comments, "remote unavailable plan failure comment")
	assert.Contains(t, body, "SchemaBot could not reach the remote deployment `remote` for target `orders-target`, so the apply did not start. Run the command again once that deployment is healthy. If it fails again, the SchemaBot server logs have the cause.")
	assert.NotContains(t, body, "dial tcp")
	assert.NotContains(t, body, "connection refused")
	assert.NotContains(t, body, "Raw error")
}

// A failing required check is a verified gate decision, so the apply is
// terminal for this command delivery rather than retrying the same block.
func TestApplyCommandCoreChecksGateMeritBlockIsTerminal(t *testing.T) {
	h, mux, _ := newApplyGateContractHandler(t, &emptyStorage{})
	registerCheckStatusRESTHandlers(mux, []checkStatusNode{{
		Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "failure", AppSlug: "github-actions",
	}})

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.NoError(t, err)
	assert.False(t, retry, "a verified checks gate block is terminal")
}

// Base-freshness uncertainty is retryable and preserves the pending lock so a
// later confirmation can still execute the plan the user reviewed.
func TestApplyConfirmCommandCoreBaseFreshnessFailureIsRetryableAndKeepsPendingLock(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	h, mux, _ := newApplyGateContractHandler(t, newApplyConfirmContractStorage(locks))
	registerCheckStatusRESTHandlers(mux, nil)
	registerBaseFreshnessRef(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...abc123", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})

	require.Error(t, err)
	assert.True(t, retry, "base-freshness uncertainty must be retried")
	assert.Empty(t, locks.released, "verification failure must not release the pending lock")
	assert.Empty(t, locks.releasedIfPending, "verification failure must not conditionally release the pending lock")
}

// A verified base-schema change makes the confirmation stale and terminal.
// The PR keeps its lock and the pending confirmation, so confirming again is
// rejected again and a fresh apply re-pins the lock to a fresh plan.
func TestApplyConfirmCommandCoreStaleBaseIsTerminalAndKeepsPendingLock(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	h, mux, _ := newApplyGateContractHandler(t, newApplyConfirmContractStorage(locks))
	registerCheckStatusRESTHandlers(mux, nil)
	registerBaseFreshnessRef(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"merge_base_commit": map[string]string{"sha": "merge-base-sha"},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/merge-base-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []map[string]string{{"path": "schema", "type": "tree", "sha": "schema-old"}}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/base-tip-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []map[string]string{{"path": "schema", "type": "tree", "sha": "schema-new"}}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/schema-old", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []map[string]string{{"path": "orders", "type": "tree", "sha": "orders-old"}}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/schema-new", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []map[string]string{{"path": "orders", "type": "tree", "sha": "orders-new"}}}))
	})

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})

	require.NoError(t, err)
	assert.False(t, retry, "a verified stale base is terminal")
	assert.Empty(t, locks.released, "a stale confirmation keeps the PR's lock")
	assert.Empty(t, locks.releasedIfPending, "a stale confirmation keeps the PR's lock")
	assert.Empty(t, locks.cleared, "a stale confirmation stays pinned")
}

// A pending lock without a loadable plan cannot attest which environment the
// operator reviewed. The confirmation fails closed and leaves the intent pinned
// so an operator can inspect or replace it explicitly.
func TestApplyConfirmCommandCoreMissingPlanIsTerminalAndKeepsPendingLock(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	h, mux, comments := newApplyGateContractHandler(t, &actorAuthStorage{locks: locks})
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})

	require.NoError(t, err)
	assert.False(t, retry, "an unverifiable pending confirmation is a terminal rejection")
	assert.Empty(t, locks.releasedIfPending, "the unverifiable pending intent must stay pinned")
	body := requireComment(t, comments, "unverifiable-plan apply-confirm comment")
	assert.Contains(t, body, "Apply-confirm Refused — Staging")
	assert.Contains(t, body, "could not verify which environment")
	assert.Contains(t, body, "Nothing was applied")
	assert.Contains(t, body, "To replace that confirmation with a fresh plan and apply it in one step")
	assert.Contains(t, body, "```\nschemabot apply -e staging\n```")
	assert.Contains(t, body, "_Requested by @hubot_")
}

// The rejection posted for a pending confirmation with no loadable plan carries
// the rejected command's -d scope, tenant, and option flags, so the recovery
// command it recommends can be pasted as-is.
func TestApplyConfirmCommandCoreMissingPlanRecoveryCommandKeepsOperatorFlags(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	h, mux, comments := newApplyGateContractHandler(t, &actorAuthStorage{locks: locks})
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "orders", 12345, "hubot",
		CommandResult{Action: action.ApplyConfirm, Database: "orders", Tenant: "acme", DeferCutover: true})

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, comments, "unverifiable-plan apply-confirm comment")
	assert.Contains(t, body, "**Database**: `orders`")
	assert.Contains(t, body, "To replace that confirmation with a fresh plan and apply it in one step, subject to the environment ordering gate and pausing for `apply-confirm` only if its plan needs it:\n\n```\nschemabot apply -e staging -d orders --tenant acme --defer-cutover\n```")
}

// A prior environment with pending changes blocks the confirm as a terminal
// answer: the durable delivery must not re-drive it, and the primary plan stays
// pinned for when the prior environment is clean again.
func TestApplyConfirmCommandCorePriorEnvironmentBlockIsTerminalAndKeepsPendingLock(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	store := newApplyConfirmContractStorage(locks)
	store.plan.Environment = "production"
	store.checks = &sequenceCheckStore{results: []*storage.Check{{
		Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders", HeadSHA: "abc123",
		Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true,
	}}}
	h, mux, comments := newApplyGateContractHandlerWithConfig(t, promotionOrderedContractConfig(), store)
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "production", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})

	require.NoError(t, err)
	assert.False(t, retry, "a prior environment with pending changes is the command's answer, not a transient failure")
	assert.Empty(t, locks.released, "an ordering block must not release the pending lock")
	assert.Empty(t, locks.releasedIfPending, "an ordering block must not conditionally release the pending lock")
	assert.Equal(t, "plan_confirm123", locks.locks[0].PendingPlanID)
	assert.Contains(t, requireComment(t, comments, "prior environment block comment"), "schemabot apply -e staging -d orders")
}

// Failure to read a prior environment leaves promotion ordering unevaluated,
// so the durable delivery retries while preserving the exact primary plan.
func TestApplyConfirmCommandCorePriorEnvironmentReadFailureIsRetryableAndKeepsPendingLock(t *testing.T) {
	locks := newApplyConfirmContractLockStore()
	store := newApplyConfirmContractStorage(locks)
	store.plan.Environment = "production"
	store.checks = &applyConfirmErrorCheckStore{err: errors.New("check storage unavailable")}
	h, mux, _ := newApplyGateContractHandlerWithConfig(t, promotionOrderedContractConfig(), store)
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)

	retry, err := h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "production", "", 12345, "hubot", CommandResult{Action: action.ApplyConfirm})

	require.Error(t, err)
	assert.True(t, retry, "an unevaluated promotion gate must be re-driven")
	assert.Empty(t, locks.released, "a gate read failure must not release the pending lock")
	assert.Empty(t, locks.releasedIfPending, "a gate read failure must not conditionally release the pending lock")
	assert.Equal(t, "plan_confirm123", locks.locks[0].PendingPlanID)
}

// promotionOrderedContractConfig adds a production environment behind staging
// so the confirm-time environment ordering gate has a prior environment to
// consult.
func promotionOrderedContractConfig() *api.ServerConfig {
	return actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.Environments["production"] = api.EnvironmentConfig{DSN: "root@tcp(localhost)/orders"}
		cfg.Databases["orders"] = db
		cfg.EnvironmentOrder = []string{"staging", "production"}
	})
}

// lockStoreStorage is empty storage that serves its own lock store.
type lockStoreStorage struct {
	emptyStorage
	locks storage.LockStore
}

func (s *lockStoreStorage) Locks() storage.LockStore { return s.locks }

func newApplyGateContractHandler(t *testing.T, store storage.Storage) (*Handler, *http.ServeMux, <-chan string) {
	return newApplyGateContractHandlerWithConfig(t, actorAuthTestConfig(false), store)
}

func newApplyGateContractHandlerWithConfig(t *testing.T, cfg *api.ServerConfig, store storage.Storage) (*Handler, *http.ServeMux, <-chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	registerApplyDiscoveryEndpoints(t, mux, "orders")
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	h := actorAuthStorageTestHandler(cfg, store, ghclient.NewInstallationClient(client, testLogger()))
	return h, mux, comments
}

type applyConfirmContractStorage struct {
	*actorAuthStorage
	checks storage.CheckStore
}

func (s *applyConfirmContractStorage) Checks() storage.CheckStore {
	if s.checks != nil {
		return s.checks
	}
	return s.actorAuthStorage.Checks()
}

type applyConfirmErrorCheckStore struct {
	storage.CheckStore
	err error
}

func (s *applyConfirmErrorCheckStore) Get(_ context.Context, _ string, _ int, _, _, _ string) (*storage.Check, error) {
	return nil, s.err
}

func newApplyConfirmContractStorage(locks *actorAuthLockStore) *applyConfirmContractStorage {
	return &applyConfirmContractStorage{actorAuthStorage: &actorAuthStorage{
		locks: locks,
		plan: &storage.Plan{
			PlanIdentifier: "plan_confirm123",
			Database:       "orders",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Environment:    "staging",
			HeadSHA:        "abc123",
		},
	}}
}

func newApplyConfirmContractLockStore() *actorAuthLockStore {
	return &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL,
		Owner: "octocat/hello-world#1", Repository: "octocat/hello-world", PullRequest: 1,
		PendingPlanID: "plan_confirm123",
	}}}
}

func registerBaseFreshnessRef(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"ref": "refs/heads/main", "object": map[string]string{"type": "commit", "sha": "base-tip-sha"},
		}))
	})
}

// An apply plans before it runs anything, so a plan the target refuses answers
// the way the plan command does: headed as a plan failure, not an apply
// failure, since nothing was applied. The answer is the command's, so the
// apply is not retried.
func TestApplyCommandCorePlanFailureIsHeadedAsAPlanFailure(t *testing.T) {
	cfg := actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.Environments["staging"] = api.EnvironmentConfig{Deployment: "remote", Target: "orders-target"}
		cfg.Databases["orders"] = db
		cfg.TernDeployments = api.TernConfig{"remote": {"staging": "remote:9090"}}
	})
	store := &lockStoreStorage{locks: &actorAuthLockStore{}}
	h, mux, comments := newApplyGateContractHandlerWithConfig(t, cfg, store)
	registerCheckStatusRESTHandlers(mux, nil)
	registerCurrentBaseSchema(t, mux)
	remote := &flakyPlanTernClient{failPlans: 100, planErr: grpcstatus.Error(grpccodes.InvalidArgument, "functions in index expression must be marked IMMUTABLE")}
	h.service = api.New(store, cfg, map[string]tern.Client{"remote/staging": remote}, testLogger())

	retry, err := h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", CommandResult{Action: action.Apply})

	require.NoError(t, err)
	assert.False(t, retry, "the plan failure is the command's answer")
	body := requireComment(t, comments, "plan failure comment")
	assert.Contains(t, body, "Plan Failed")
	assert.NotContains(t, body, "Apply Failed")
}

// An apply-confirm plans again before it runs anything, so a plan the target
// refuses at that point answers the way the plan command does: headed as a
// plan failure, not an apply failure, since nothing was applied.
func TestApplyConfirmPlanFailureIsHeadedAsAPlanFailure(t *testing.T) {
	cfg := actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.Environments["staging"] = api.EnvironmentConfig{Deployment: "remote", Target: "orders-target"}
		cfg.Databases["orders"] = db
		cfg.TernDeployments = api.TernConfig{"remote": {"staging": "remote:9090"}}
	})
	store := &lockStoreStorage{locks: &actorAuthLockStore{}}
	h, _, comments := newApplyGateContractHandlerWithConfig(t, cfg, store)
	remote := &flakyPlanTernClient{failPlans: 100, planErr: grpcstatus.Error(grpccodes.InvalidArgument, "functions in index expression must be marked IMMUTABLE")}
	h.service = api.New(store, cfg, map[string]tern.Client{"remote/staging": remote}, testLogger())
	client, err := h.clientForRepo("octocat/hello-world", 12345)
	require.NoError(t, err)
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders",
		HeadSHA: "abc123", SchemaFiles: planRetryTestRequest().SchemaFiles}

	_, _, answerErr := h.executeApply(t.Context(), client, "octocat/hello-world", 1, schema, nil, "staging", 12345, "hubot",
		CommandResult{Action: action.ApplyConfirm}, nil, nil, "plan_confirm123", nil, nil)
	require.NoError(t, answerErr)

	body := requireComment(t, comments, "apply-confirm plan failure comment")
	assert.Contains(t, body, "Plan Failed")
	assert.NotContains(t, body, "Apply Failed")
}
