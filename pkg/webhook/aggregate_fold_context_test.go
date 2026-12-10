package webhook

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A participant re-fold, the fold of a PR with no managed schema, or the
// stale-check cleanup's fold can spend its whole work deadline on config
// discovery. The failing aggregate it must
// then post runs on its own budget and its reads succeed, instead of failing
// on the ended deadline and leaving the required check without the failure
// (MG-1, MG-2).
func TestAggregateFoldContextLeavesAFailingPostItsOwnBudget(t *testing.T) {
	h, client := newClosedPRTestHandler(t, "open", false)
	foldCtx, cancelFold := aggregateFoldContext()
	defer cancelFold()
	_, bounded := runParent(foldCtx)
	require.True(t, bounded, "the fold records the context it started from")

	// Discovery used the whole work deadline.
	spentCtx, cancelSpent := context.WithDeadline(foldCtx, time.Now())
	defer cancelSpent()
	<-spentCtx.Done()
	_, err := h.verifyHeadSHACurrency(spentCtx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")
	require.ErrorIs(t, err, context.DeadlineExceeded, "a read on the spent deadline cannot succeed")

	postCtx, cancelPost := h.failClosedPostContext(spentCtx, "octocat/hello-world", 1, "abc123")
	defer cancelPost()

	deadline, ok := postCtx.Deadline()
	require.True(t, ok)
	assert.Greater(t, time.Until(deadline), failClosedPostTimeout/2, "the post has its own budget")
	current, err := h.verifyHeadSHACurrency(postCtx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")
	require.NoError(t, err, "the read the failing post makes first has budget")
	assert.True(t, current)
}
