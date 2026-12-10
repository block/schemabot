package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
)

// A discovery that runs past its run's deadline fails the aggregate closed and
// says it ran out of time, not that GitHub was unavailable: GitHub answered,
// slowly, and an operator triaging the check should look at the size of the
// repository's comparison rather than at GitHub's status. A single request
// that times out while the run still has time is still GitHub being
// unavailable.
func TestConfigDiscoveryThatRunsOutOfTimeSaysSo(t *testing.T) {
	deadlineErr := fmt.Errorf("fetch git tree level: %w: %w", ghclient.ErrGitHubUnavailable, context.DeadlineExceeded)
	for _, tc := range []struct {
		name    string
		expired bool
		block   checkBlockReason
	}{
		{name: "the run's deadline passed", expired: true, block: configDiscoveryTimedOutBlock},
		{name: "one request timed out", expired: false, block: githubConfigDiscoveryUnavailableBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &foldCheckStore{}
			h, mux, client := newFoldHandler(t, nonAggregateConfig(), store)
			serveHeadSHA(t, mux, "abc123")
			type checkRun struct {
				Conclusion string `json:"conclusion"`
				Output     struct {
					Summary string `json:"summary"`
				} `json:"output"`
			}
			checkRuns := make(chan checkRun, 1)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var posted checkRun
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&posted))
				checkRuns <- posted
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprint(w, `{"id":39}`)
			})
			// The run's context, as an auto-plan run builds it: its own
			// deadline over the context the run started from.
			deadline := time.Now().Add(30 * time.Second)
			if tc.expired {
				deadline = time.Now().Add(-time.Second)
			}
			ctx, cancel := context.WithDeadline(withRunParent(t.Context()), deadline)
			defer cancel()

			h.postConfigDiscoveryFailure(ctx, client, "octocat/hello-world", 1, "abc123", deadlineErr, quotaResetQueuesReplan)

			require.Len(t, checkRuns, 1)
			posted := <-checkRuns
			assert.Equal(t, checkConclusionFailure, posted.Conclusion)
			assert.Equal(t, tc.block.message, posted.Output.Summary)
			require.Len(t, store.upserted, 1)
			assert.Equal(t, tc.block.blockingReason, store.upserted[0].BlockingReason)
		})
	}
}
