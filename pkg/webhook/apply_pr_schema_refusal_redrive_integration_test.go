//go:build integration

package webhook

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/webhook/action"
)

// A production apply or apply-confirm reads a PR that a push moves while the
// PR database limit check plans, so the check refuses the command and tells it
// to run again. GitHub answers the refusal with a 503. The push is withdrawn
// before the durable driver retries. The first attempt recorded its refusal on
// the delivery, so the retry posts that refusal and starts no production apply:
// a command refused because the PR moved under the person who asked must not
// run on a PR they never saw (AV-7).
func TestE2EApplyRefusedByAMovedPRDoesNotApplyOnRedrive(t *testing.T) {
	for command := range refusedProductionCommandCores {
		t.Run(command, func(t *testing.T) {
			dbName := "pr_moved_redrive_" + map[string]string{action.Apply: "apply", action.ApplyConfirm: "confirm"}[command]
			r := newRefusedRedrive(t, command, dbName, func(svc *api.Service) {
				svc.Config().Repos = map[string]api.RepoConfig{"octocat/hello-world": {PRSchemaCap: &api.PRSchemaCapConfig{}}}
			})
			// The push lands once discovery has listed the PR's files, which the
			// check does between its two reads of the PR.
			var pushing atomic.Bool
			pushing.Store(true)
			push := func() {
				if pushing.Load() && r.result.prFilesRequests.Load() > 0 {
					r.result.MovedHeadSHA.Store(new("pushed"))
				}
			}
			r.result.BeforePRRead.Store(&push)

			r.refuseFirst(t, command, dbName)
			require.NotNil(t, r.result.MovedHeadSHA.Load(), "the first attempt saw the push")
			pushing.Store(false)
			r.result.MovedHeadSHA.Store(nil)
			r.redriveAfterRepin(t, command, dbName, "Run the command again.")
		})
	}
}
