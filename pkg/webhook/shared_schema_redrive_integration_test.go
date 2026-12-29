//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// An apply of the sharded database's production environment is refused because
// the unsharded database, which shares shard 0's schema there, does not ignore
// the table the pull request adds. GitHub answers the refusal's comment with a
// 503, so the durable delivery stays retryable. The durable driver claims it
// again, the refusal lands exactly once, and no apply or lock is created.
func TestE2EApplyRefusedBySharedSchemaPostsTheRefusalAgainWhenGitHubCouldNotTakeIt(t *testing.T) {
	p := newSharedSchemaHarness(t, sharedSchemaUnshardedConfig, map[string]string{
		"shop_sharded/shop_0/refunds.sql": sharedSchemaTable("refunds"),
	}, sharedSchemaBaseFiles)
	refusal := "Add `refunds` to ignore_tables in schema/shop/schemabot.yaml"
	p.github.FailCommentPostContaining.Store(&refusal)

	// The inbox is shared across this package's tests, so leftover rows would
	// otherwise be claimed ahead of this delivery.
	schemabot, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabot) })
	_, err = schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)
	events := p.store.WebhookEvents()
	event := durableIssueCommentEvent("schemabot apply -e production -d " + sharedSchemaShardedDB)
	event.DeliveryID = "shared-schema-redrive-apply"
	inserted, err := events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)

	attempt := func() (*storage.WebhookEvent, bool, error) {
		claimed, err := events.FindNext(t.Context(), "shared-schema-redrive/webhook-driver-0", time.Minute)
		require.NoError(t, err)
		require.NotNil(t, claimed)
		retry, err := p.handler.runDurableCommandCore(t.Context(), func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
			return h.applyCommandCore(ctx, c.repo, c.pr, "production", sharedSchemaShardedDB, c.installationID, c.requestedBy, c.result)
		}, durableCommand{
			repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "mona",
			result: CommandResult{Action: action.Apply, Environment: "production", CommentID: 42,
				DeliveryID: claimed.DeliveryID, Delivery: claimed, RequestedAt: time.Now(), SuppressRetryComments: true},
		})
		return claimed, retry, err
	}

	first, retry, err := attempt()
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "a refusal GitHub did not take keeps the delivery retryable")
	p.commentContaining(t, refusal)
	requireNoApplies(t, p.handler.service, sharedSchemaShardedDB)

	p.github.FailCommentPostContaining.Store(nil)
	require.NoError(t, events.Release(t.Context(), first.ID, first.LeaseToken))
	_, retry, err = attempt()
	require.NoError(t, err)
	assert.False(t, retry, "the refusal landed, so the delivery is done")

	posted := awaitAcceptedComment(t, p.github, refusal)
	refusals := 0
	for _, comment := range posted {
		if strings.Contains(comment.Body, refusal) {
			refusals++
		}
	}
	assert.Equal(t, 1, refusals, "the re-driven refusal is posted exactly once")
	requireNoApplies(t, p.handler.service, sharedSchemaShardedDB)
	requireNoApplyLock(t, p.handler.service, sharedSchemaShardedDB)
}
