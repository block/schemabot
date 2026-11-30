package webhook

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// panickingClientFactory panics on every call, standing in for any defect
// deep in one sibling PR's re-plan.
type panickingClientFactory struct{}

func (panickingClientFactory) ForInstallation(int64) (*ghclient.InstallationClient, error) {
	panic("client factory defect")
}

func (panickingClientFactory) InstallationIDForRepo(context.Context, string) (int64, error) {
	panic("client factory defect")
}

// A panic while re-planning one sibling PR is contained on that PR's own
// goroutine and comes back as a retryable error naming the PR and the apply,
// so a poison PR cannot crash the server.
func TestSafeRefreshPRPlanForTargetRecoversPanic(t *testing.T) {
	h := &Handler{
		logger:    slog.New(slog.DiscardHandler),
		ghClients: ghclient.NewSingleClientSet(defaultAppName, panickingClientFactory{}),
	}
	req := &storage.MergeGateRequest{
		ApplyIdentifier: "apply_panic",
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    "orders",
	}
	check := &storage.Check{Repository: "octocat/hello-world", PullRequest: 7, Status: checkStatusCompleted}

	var err error
	require.NotPanics(t, func() { err = h.safeRefreshPRPlanForTarget(t.Context(), req, check, true, false, nil) })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panic re-planning octocat/hello-world#7 for merge gate of apply apply_panic: client factory defect")
}
