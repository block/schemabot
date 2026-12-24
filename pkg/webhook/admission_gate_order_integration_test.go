//go:build integration

package webhook

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/require"
)

// A production apply from a PR that fails every admission gate at once is
// answered by the first gate in order: the PR is a draft, it comes from a
// fork, nobody authorized has approved it, a CI check fails, and staging has
// not applied it. Each step clears the gate that answered, so the next
// command is answered by the gate after it. Apply-confirm runs the same gates
// before it reads the lock, in the same order; the prior environment gate
// runs after the lock there, so its walk ends at the checks gate.
func TestAdmissionGatesAnswerInOrder(t *testing.T) {
	gates := []struct {
		refusal string
		clear   func(*gateOrderFixture)
	}{
		{"Apply Blocked: PR Is a Draft", func(f *gateOrderFixture) { f.PRDraft.Store(false) }},
		{"Apply Blocked: PR Is From a Fork", func(f *gateOrderFixture) { f.ForkAuthorAssociation.Store(nil) }},
		{"Review Required", func(f *gateOrderFixture) { f.approved.Store(true) }},
		{"ci/lint", func(f *gateOrderFixture) { f.checksPass.Store(true) }},
		{"schemabot apply -e staging", func(*gateOrderFixture) {}},
	}
	for _, tc := range []struct {
		command string
		gates   int
	}{
		{"apply", len(gates)},
		{"apply-confirm", len(gates) - 1},
	} {
		t.Run(tc.command, func(t *testing.T) {
			f := newGateOrderFixture(t, "webhook_gate_order_"+strings.ReplaceAll(tc.command, "-", "_"))
			for _, gate := range gates[:tc.gates] {
				require.Contains(t, f.answer(t, "schemabot "+tc.command+" -e production"), gate.refusal)
				gate.clear(f)
			}
		})
	}
}

type gateOrderFixture struct {
	*planFlowResult
	approved, checksPass atomic.Bool
	handler              http.Handler
}

func newGateOrderFixture(t *testing.T, dbName string) *gateOrderFixture {
	t.Helper()
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")
	enableReviewPolicy(t, svc, dbName, []string{"bob"}, nil)
	seedCheck(t, svc, dbName, "staging", "action_required")

	mux, client := newFakeGitHub(t)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	f := &gateOrderFixture{planFlowResult: setupFakeGitHubForPlan(t, mux, schemaFiles, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)}
	f.PRDraft.Store(true)
	f.ForkAuthorAssociation.Store(new("CONTRIBUTOR"))
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/reviews", func(w http.ResponseWriter, _ *http.Request) {
		var reviews []*gh.PullRequestReview
		if f.approved.Load() {
			review := approvedReview("bob")
			review.CommitID = new("abc123")
			reviews = append(reviews, review)
		}
		_ = json.NewEncoder(w).Encode(reviews)
	})
	checks := func() []checkStatusNode {
		if f.checksPass.Load() {
			return nil
		}
		return []checkStatusNode{{Typename: "CheckRun", Name: "ci/lint", Status: "completed", Conclusion: "failure", AppSlug: "ci-bot"}}
	}
	f.CheckStatusNodes.Store(&checks)
	f.handler = newSluglessE2EHandler(t, svc, client)
	return f
}

// answer sends comment and returns the first comment the command posts.
func (f *gateOrderFixture) answer(t *testing.T, comment string) string {
	t.Helper()
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: comment, isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case body := <-f.comments:
		return body
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the answer to "+comment)
		return ""
	}
}
