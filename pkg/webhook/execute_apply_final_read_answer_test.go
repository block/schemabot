package webhook

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// atomicString is the base branch a served PR targets, held where a test can
// change it.
func atomicString(value string) *atomic.Value {
	v := &atomic.Value{}
	v.Store(value)
	return v
}

// serveFinalReadPullRequest serves the PR as open, closed or merged, and as a
// draft or not, for the final read after the re-plan.
func serveFinalReadPullRequest(mux *http.ServeMux, state string, merged, draft bool) {
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"number":1,"state":%q,"merged":%t,"draft":%t,"head":{"sha":"abc123","ref":"topic"},`+
			`"base":{"ref":"main","repo":{"default_branch":"main"}},"user":{"login":"hubot"}}`, state, merged, draft)
	})
}

// executeApplyFinalReadSites are the refusals executeApply gives after its
// final read of the PR that depend on state the author can change, with the
// heading of the comment that carries each.
var executeApplyFinalReadSites = map[string]executeApplyAnswerSite{
	"the PR is a draft": {
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveFinalReadPullRequest(mux, "open", false, true)
			return func(*Handler) {}
		},
		comment: "Apply Blocked: PR Is a Draft",
	},
	"the PR is closed": {
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveFinalReadPullRequest(mux, "closed", false, false)
			return func(*Handler) {}
		},
		comment: "Apply Blocked: PR Is Closed",
	},
	"the PR is merged": {
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			serveFinalReadPullRequest(mux, "closed", true, false)
			return func(*Handler) {}
		},
		comment: "Apply Blocked: PR Is Merged",
	},
	"the PR targets an excluded branch": {
		prepare: func(t *testing.T, mux *http.ServeMux, cfg *api.ServerConfig) func(*Handler) {
			cfg.SkipUnrequiredBranches = true
			serveMutablePRTarget(t, mux, atomicString("parent"))
			serveUnrequiredTarget(t, mux)
			return func(*Handler) {}
		},
		comment: "where SchemaBot plans and applies are disabled",
	},
}

// A durable apply that stops on a refusal after its final read of the PR
// settles on the refusal its first attempt decided. GitHub answers the post
// with a 503, so the delivery stays retryable and the lock is put back the way
// the command found it, once. The author may make the PR pass before the driver
// re-drives it, so the re-drive posts the refusal the first attempt recorded on
// the delivery instead of running the command again, exactly once, and the
// apply is never dispatched. This holds for an apply-confirm and for an
// automatic apply, because the driver posts a recorded answer before it picks
// how to resume either.
func TestExecuteApplyFinalReadRefusalIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	for site, siteCase := range executeApplyFinalReadSites {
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

// requireLockRestoredOnce checks what the refusal did to the lock. A PR that is
// no longer ready puts the lock back the way the command found it: an automatic
// apply found none, so its pin is released once, and an apply-confirm found the
// plan already pinned, so the lock stays. An excluded target keeps the pending
// confirmation for the retry the refusal asks for.
func (r *executeApplyAnswerRun) requireLockRestoredOnce(t *testing.T, automatic bool, site executeApplyAnswerSite) {
	t.Helper()
	locks := r.store.locks
	if automatic && site.comment != "where SchemaBot plans and applies are disabled" {
		assert.Equal(t, []string{"plan_confirm123"}, locks.releasedIfPending, "the lock is released once, whether or not the post landed")
	} else {
		assert.Empty(t, locks.releasedIfPending)
	}
	assert.Empty(t, locks.released)
	assert.Empty(t, locks.cleared)
}

// A refusal after the final read that a durable attempt posts at once ends the
// command as a refusal does anywhere else: a listen-only repository, which
// SchemaBot never writes to, is done without a retry, and a run that is not
// durable posts once with nothing to re-drive it.
func TestExecuteApplyFinalReadRefusalEndsTheCommandWhenNothingCanRetryIt(t *testing.T) {
	for site, siteCase := range executeApplyFinalReadSites {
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
