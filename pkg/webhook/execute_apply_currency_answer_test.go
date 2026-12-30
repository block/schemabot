package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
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

// lockOrderEvents records each answer a command writes on its delivery,
// together with the releases the lock store had taken when it was written.
type lockOrderEvents struct {
	answerRecordingEvents
	locks                *actorAuthLockStore
	releasedBeforeRecord [][]string
}

func (s *lockOrderEvents) RecordCommandAnswer(ctx context.Context, id int64, token, answer string) error {
	s.releasedBeforeRecord = append(s.releasedBeforeRecord, slices.Clone(s.locks.releasedIfPending))
	return s.answerRecordingEvents.RecordCommandAnswer(ctx, id, token, answer)
}

// A stale schema refusal puts the lock back before it is recorded. Once the
// refusal is recorded, a re-drive posts it without running the command, so
// nothing after the record runs again: a run that stopped between the record
// and the release would leave the automatic apply's plan pinned on a lock no
// later attempt puts back, and the PR would read a refusal while the lock
// still holds the plan it refused.
func TestExecuteApplyStaleSchemaRefusalPutsTheLockBackBeforeRecordingIt(t *testing.T) {
	for site, siteCase := range executeApplyCurrencySites {
		t.Run(site, func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, siteCase, 1, false)
			events := &lockOrderEvents{locks: run.store.locks}
			run.store.events = events
			run.delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}

			_, retry, err := run.execute(t, true, true)

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry)
			require.Len(t, events.recorded, 1)
			assert.Equal(t, [][]string{{"plan_confirm123"}}, events.releasedBeforeRecord,
				"the automatic apply's pin is released before the refusal is recorded")
		})
	}
}

// A durable apply whose final base schema freshness check cannot read the
// base branch stops without applying and puts the lock back the way the
// command found it. GitHub also fails the comment saying so with a 503, so the
// PR has nothing yet. The delivery stays retryable, and nothing is recorded on
// it, so the re-drive decides the command again: an apply-confirm checks
// freshness again, and an automatic apply answers from the plan its delivery
// recorded. A synchronous run, which nothing re-drives, posts the comment once
// and puts the lock back, as it always has.
func TestExecuteApplyBaseSchemaVerificationFailureKeepsTheDeliveryRetryable(t *testing.T) {
	unreadableBase := executeApplyAnswerSite{
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveHeadPullRequest(mux, "abc123")
			mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			})
			return func(*Handler) {}
		},
		comment: "could not verify whether this PR includes the current base branch's schema changes",
	}
	for _, automatic := range []bool{false, true} {
		name := "an apply-confirm"
		if automatic {
			name = "an automatic apply"
		}
		t.Run("a durable run, "+name, func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, unreadableBase, 1, false)
			events := &answerRecordingEvents{}
			run.store.events = events
			run.delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}

			interrupted, retry, err := run.execute(t, true, automatic)

			assert.False(t, interrupted)
			assert.True(t, retry, "freshness could not be verified, so the delivery stays retryable")
			require.Error(t, err)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, run.comments, "GitHub failed the post, so the PR has nothing")
			assert.EqualValues(t, 1, run.posts.Load())
			assert.Empty(t, events.recorded, "the re-drive decides the command again")
			assert.Empty(t, run.store.locks.acquired, "the apply was never dispatched")
			run.requireLockRestoredOnce(t, automatic, unreadableBase)
		})
		t.Run("a synchronous run, "+name, func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, unreadableBase, 0, false)

			interrupted, _, err := run.execute(t, false, automatic)

			assert.False(t, interrupted)
			require.Error(t, err, "nothing re-drives a synchronous run, which discards the disposition")
			assert.Contains(t, requireComment(t, run.comments, "verification failure"), unreadableBase.comment)
			assert.EqualValues(t, 1, run.posts.Load(), "the comment posts once")
			assert.Empty(t, run.store.locks.acquired, "the apply was never dispatched")
			run.requireLockRestoredOnce(t, automatic, unreadableBase)
		})
	}
}
