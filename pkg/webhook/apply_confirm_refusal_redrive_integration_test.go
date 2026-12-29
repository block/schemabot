//go:build integration

package webhook

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// An operator confirms production and SchemaBot refuses, because the pending
// confirmation is missing, pins a plan it cannot load, or was planned for
// staging. GitHub answers the refusal with a 503, and meanwhile a later apply
// pins a newer production plan on the lock, with staging clean. The first
// attempt recorded its refusal on the delivery, so the durable driver's retry
// posts that refusal once and starts no production apply: nobody confirmed the
// newer plan (AV-7).
func TestE2EApplyConfirmRefusalIsPostedOnRedriveAndStartsNoApply(t *testing.T) {
	cases := []struct {
		name string
		// pin leaves the lock as the refusal needs it, replacing the pending
		// confirmation the harness seeded for production.
		pin  func(t *testing.T, svc *api.Service, dbName string)
		want string
	}{
		{
			name: "no pending confirmation",
			pin:  func(*testing.T, *api.Service, string) {},
			want: "No apply lock is held for this database.",
		},
		{
			name: "a plan that cannot be loaded",
			pin: func(t *testing.T, svc *api.Service, dbName string) {
				acquireConfirmationLock(t, svc, dbName, dbName+"_missing_plan")
			},
			want: "not backed by a plan SchemaBot can load",
		},
		{
			name: "a plan made for another environment",
			pin: func(t *testing.T, svc *api.Service, dbName string) {
				seedConfirmationPlan(t, svc, dbName, dbName+"_staging_plan", "staging")
				acquireConfirmationLock(t, svc, dbName, dbName+"_staging_plan")
			},
			want: "The pending confirmation is for `staging`, not `production`.",
		},
	}
	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbName := "confirm_refusal_redrive_" + string(rune('a'+index))
			r := newRefusedRedrive(t, action.ApplyConfirm, dbName, func(svc *api.Service) {
				seedCheck(t, svc, dbName, "staging", "success")
				seedCheck(t, svc, dbName, "production", "action_required")
			})
			require.NoError(t, r.svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql"))
			tc.pin(t, r.svc, dbName)

			r.refuseFirst(t, action.ApplyConfirm, dbName)

			// A later apply pins a newer production plan, replacing whatever
			// the refusal described.
			seedConfirmationPlan(t, r.svc, dbName, dbName+"_p2", "production")
			err := r.svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql")
			if !errors.Is(err, storage.ErrLockNotFound) {
				require.NoError(t, err)
			}
			acquireConfirmationLock(t, r.svc, dbName, dbName+"_p2")
			require.NoError(t, r.events.Release(t.Context(), r.first.ID, r.first.LeaseToken))

			second := r.claim(t)
			require.NotEmpty(t, second.CommandAnswer, "the first attempt recorded its refusal on the delivery")
			retry, err := r.attempt(t, action.ApplyConfirm, second)

			require.NoError(t, err)
			assert.False(t, retry, "the refusal landed, so the delivery is done")
			assert.Empty(t, appliesForDatabase(t, r.svc, dbName), "the retry of a refused command started a production apply")
			assert.EqualValues(t, 2, r.posts.Load(), "the retry posts only the recorded refusal")
			assert.Equal(t, second.CommandAnswer, awaitCommentContaining(t, r.result, tc.want), "the retry posts the refusal the first attempt decided")
		})
	}
}

// acquireConfirmationLock pins planID on this PR's lock for dbName, as an apply
// that stopped for confirmation does.
func acquireConfirmationLock(t *testing.T, svc *api.Service, dbName, planID string) {
	t.Helper()
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world",
		PullRequest: 1, Owner: "octocat/hello-world#1", PendingPlanID: planID,
	}))
}
