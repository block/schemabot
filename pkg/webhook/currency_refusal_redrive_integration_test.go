//go:build integration

package webhook

import (
	"encoding/json"
	"net/http"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/webhook/action"
)

// currencyRefusalSites are the ways a production command finds that the PR's
// schema is no longer what the command planned from. Each stales the PR before
// the first attempt, and settle puts it right again, as an author's push or a
// merge does while the delivery waits to be re-driven.
var currencyRefusalSites = []struct {
	name string
	// short is the suffix of the database each case of the site uses.
	short string
	// commands are the commands that can reach the refusal.
	commands []string
	// stale makes the PR stale, and settle makes it current again.
	stale, settle func(t *testing.T, r *refusedRedrive)
	// comment is text the refusal carries.
	comment string
}{
	{
		name:     "the base branch gained schema changes",
		short:    "base",
		commands: []string{action.Apply, action.ApplyConfirm},
		stale: func(t *testing.T, r *refusedRedrive) {
			registerStaleBaseSchemaComparison(t, r.mux, r.result)
		},
		settle: func(_ *testing.T, r *refusedRedrive) {
			r.result.BaseTip.Store(nil)
		},
		comment: "Apply rejected — base schema is newer",
	},
	{
		name:     "the PR head moved after the command was discovered",
		short:    "head",
		commands: []string{action.Apply, action.ApplyConfirm},
		stale: func(_ *testing.T, r *refusedRedrive) {
			// The eligibility read and discovery see the same commit, and
			// every read after them sees the push.
			r.result.HeadSHAs = []string{"abc123", "abc123", "newsha456"}
		},
		settle: func(_ *testing.T, r *refusedRedrive) {
			r.result.HeadSHAs = []string{"abc123"}
		},
		comment: "new commits since discovery",
	},
	{
		name:     "the confirmed plan was made for an older head",
		short:    "plan",
		commands: []string{action.ApplyConfirm},
		stale: func(t *testing.T, r *refusedRedrive) {
			// The base branch has not moved, so the pushed head merges with it
			// where the PR branched.
			r.mux.HandleFunc("GET /repos/octocat/hello-world/compare/def456...newsha456", func(w http.ResponseWriter, _ *http.Request) {
				assert.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{MergeBaseCommit: &gh.RepositoryCommit{SHA: new("def456")}}))
			})
			r.result.MovedHeadSHA.Store(new("newsha456"))
		},
		settle: func(_ *testing.T, r *refusedRedrive) {
			r.result.MovedHeadSHA.Store(new("abc123"))
		},
		comment: "the plan you confirmed is stale",
	},
}

// A production command finds the PR's schema stale and refuses it, and GitHub
// answers the refusal with a 503. The refusal says the schema is out of date, so
// the author fixes it before the durable driver retries, and the PR is current
// again. The first attempt recorded its refusal on the delivery, so the retry
// posts that refusal once and starts no production apply: the command was
// refused, and a later comment is what runs it against the current schema
// (AV-7).
func TestE2EStaleSchemaProductionCommandIsRefusedOnceOnRedrive(t *testing.T) {
	for _, site := range currencyRefusalSites {
		for _, command := range site.commands {
			t.Run(site.name+", "+command, func(t *testing.T) {
				dbName := "currency_redrive_" + map[string]string{action.Apply: "apply", action.ApplyConfirm: "confirm"}[command] + "_" + site.short
				r := newRefusedRedrive(t, command, dbName, func(svc *api.Service) {
					seedCheck(t, svc, dbName, "staging", "success")
					seedCheck(t, svc, dbName, "production", "action_required")
				})
				if command == action.Apply {
					t.Cleanup(func() { _ = r.svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql") })
				}
				site.stale(t, r)

				r.refuseFirst(t, command, dbName)
				site.settle(t, r)
				r.redriveAfterRepin(t, command, dbName, site.comment)
			})
		}
	}
}
