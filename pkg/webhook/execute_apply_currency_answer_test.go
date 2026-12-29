package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// serveHeadPullRequest serves the PR as open and ready, at head, on main, for
// the final read after the re-plan.
func serveHeadPullRequest(mux *http.ServeMux, head string) {
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"number":1,"state":"open","merged":false,"draft":false,"head":{"sha":%q,"ref":"topic"},`+
			`"base":{"ref":"main","repo":{"default_branch":"main"}},"user":{"login":"hubot"}}`, head)
	})
}

// serveBaseBranchWithNewerSchema serves a base branch whose tip changed the
// schema directory the PR was branched from.
func serveBaseBranchWithNewerSchema(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(&gh.Reference{Ref: new("refs/heads/main"), Object: &gh.GitObject{SHA: new("base-tip-sha"), Type: new("commit")}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...abc123", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")}}))
	})
	for commit, schemaTree := range map[string]string{"merge-base-sha": "orders-old", "base-tip-sha": "orders-new"} {
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+commit, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
				{Path: new("orders"), Type: new("tree"), SHA: new(schemaTree)},
			}}))
		})
	}
}

// executeApplyCurrencySites are the refusals executeApply gives when the PR's
// schema is no longer the schema it planned from, with the heading of the
// comment that carries each.
var executeApplyCurrencySites = map[string]executeApplyAnswerSite{
	"the branch has new commits since discovery": {
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveHeadPullRequest(mux, "def789")
			return func(*Handler) {}
		},
		comment: "new commits since discovery",
	},
	"the base branch has newer schema changes": {
		prepare: func(t *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveHeadPullRequest(mux, "abc123")
			serveBaseBranchWithNewerSchema(t, mux)
			return func(*Handler) {}
		},
		comment: "Apply rejected — base schema is newer",
	},
}

// A durable apply that stops because the PR's schema is stale settles on the
// refusal its first attempt decided. GitHub answers the post with a 503, so the
// delivery stays retryable and the lock is put back the way the command found
// it, once. The author may push before the driver re-drives it, so the re-drive
// posts the refusal the first attempt recorded on the delivery instead of
// running the command again, exactly once, and the apply is never dispatched.
// This holds for an apply-confirm and for an automatic apply.
func TestExecuteApplyStaleSchemaRefusalIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	for site, siteCase := range executeApplyCurrencySites {
		for _, automatic := range []bool{false, true} {
			name := site + ", an apply-confirm"
			if automatic {
				name = site + ", an automatic apply"
			}
			t.Run(name, func(t *testing.T) {
				run := newExecuteApplyAnswerRun(t, siteCase, 1, false)
				events := &answerRecordingEvents{}
				run.store.events = events
				run.delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
				executions := &atomic.Int32{}
				core := func(context.Context, *Handler, durableCommand) (bool, error) {
					executions.Add(1)
					_, retry, err := run.execute(t, true, automatic)
					return retry, err
				}
				command := CommandResult{Action: "apply-confirm", SuppressRetryComments: true, Delivery: run.delivery, DeliveryID: "delivery-1"}
				c := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "hubot", result: command}

				retry, err := run.h.runDurableCommandCore(t.Context(), core, c)

				require.ErrorIs(t, err, errAnswerNotPosted)
				assert.True(t, retry, "GitHub failed to take the refusal, so the delivery stays retryable")
				require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")
				assert.Contains(t, events.recorded[0], siteCase.comment)
				assert.Empty(t, run.comments)

				retry, err = run.h.runDurableCommandCore(t.Context(), core, c)

				require.NoError(t, err)
				assert.False(t, retry, "the refusal landed, so the delivery is done")
				body := requireComment(t, run.comments, "re-driven refusal")
				assert.Equal(t, events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
				assert.Empty(t, run.comments, "the refusal posts once")
				assert.EqualValues(t, 2, run.posts.Load())
				assert.EqualValues(t, 1, executions.Load(), "the re-drive does not run the command again")
				assert.Empty(t, run.store.locks.acquired, "the apply was never dispatched")
				run.requireLockRestoredOnce(t, automatic, siteCase)
			})
		}
	}
}

// A stale schema refusal that a run posts at once ends the command as a refusal
// does anywhere else: a listen-only repository, which SchemaBot never writes to,
// is done without a retry, and a run that is not durable posts once with
// nothing to re-drive it.
func TestExecuteApplyStaleSchemaRefusalEndsTheCommandWhenNothingCanRetryIt(t *testing.T) {
	for site, siteCase := range executeApplyCurrencySites {
		t.Run(site+", a listen-only repository", func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, siteCase, 0, true)

			interrupted, retry, err := run.execute(t, true, false)

			assert.False(t, interrupted)
			assert.False(t, retry)
			require.NoError(t, err)
			assert.Empty(t, run.comments)
		})
		t.Run(site+", a synchronous run", func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, siteCase, 1, false)

			interrupted, retry, err := run.execute(t, false, false)

			assert.False(t, interrupted)
			assert.False(t, retry)
			require.NoError(t, err)
			assert.EqualValues(t, 1, run.posts.Load())
		})
	}
}
