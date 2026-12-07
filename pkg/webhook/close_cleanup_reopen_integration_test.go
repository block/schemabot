//go:build integration

package webhook

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// reopenDuringAppliesRead runs reopen once, right after close cleanup reads
// the PR's applies, standing in for a PR that reopens after cleanup read it as
// closed and before cleanup lists the PR's check state and locks.
type reopenDuringAppliesRead struct {
	storage.ApplyStore
	reopen func(ctx context.Context)
}

func (s *reopenDuringAppliesRead) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Apply, error) {
	applies, err := s.ApplyStore.GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, err
	}
	if s.reopen != nil {
		reopen := s.reopen
		s.reopen = nil
		reopen(ctx)
	}
	return applies, nil
}

type reopenDuringAppliesReadStorage struct {
	storage.Storage
	applies *reopenDuringAppliesRead
}

func (s *reopenDuringAppliesReadStorage) Applies() storage.ApplyStore { return s.applies }

// A PR closes without merging, and close cleanup reads it as closed. The PR
// then reopens while the same cleanup pass is still running: its auto-plan
// stores plan check state for a database, and an `apply` takes that
// database's lock, either as a new lock row or by pinning its plan on the lock
// the PR held before the close. Everything the reopened PR wrote was written
// after the pass began, so the pass keeps the lock and every stored check row,
// including the row of a database nobody touched, and returns an error so the
// durable retry starts from a fresh live read of the PR.
//
// In the lock-only cases the reopened PR takes the lock without storing new
// check state, so every stored check row predates the pass and only the lock
// shows the reopen: the pass must still release nothing and delete nothing.
func TestE2EPRCloseCleanupKeepsLockWhenPRReopensMidCleanup(t *testing.T) {
	tests := []struct {
		name           string
		dbName         string
		heldAtClose    bool
		closePlanOnPin string
		lockOnly       bool
	}{
		{name: "apply takes a free lock", dbName: "webhook_close_reopen_new_lock"},
		{name: "apply pins the lock held at close", dbName: "webhook_close_reopen_repin", heldAtClose: true, closePlanOnPin: "plan-before-close"},
		{name: "lock only, apply takes a free lock", dbName: "webhook_close_reopen_lock_only_new", lockOnly: true},
		{name: "lock only, apply pins the lock held at close", dbName: "webhook_close_reopen_lock_only_repin", heldAtClose: true, closePlanOnPin: "plan-before-close", lockOnly: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			otherDB := tc.dbName + "_untouched"
			wrapper := &reopenDuringAppliesRead{}
			svc := setupE2EServiceOpts(t, tc.dbName, e2eServiceOpts{
				skipOperator: true,
				wrapStorage: func(st storage.Storage) storage.Storage {
					wrapper.ApplyStore = st.Applies()
					return &reopenDuringAppliesReadStorage{Storage: st, applies: wrapper}
				},
			})
			planCheck := func(database string, checkRunID int64) *storage.Check {
				return &storage.Check{
					Repository:   "octocat/hello-world",
					PullRequest:  1,
					HeadSHA:      "abc123",
					Environment:  "staging",
					DatabaseType: storage.DatabaseTypeMySQL,
					DatabaseName: database,
					CheckRunID:   checkRunID,
					HasChanges:   true,
					Status:       checkStatusCompleted,
					Conclusion:   checkConclusionActionRequired,
				}
			}
			require.NoError(t, svc.Storage().Checks().Upsert(ctx, planCheck(tc.dbName, 42)))
			require.NoError(t, svc.Storage().Checks().Upsert(ctx, planCheck(otherDB, 43)))
			if tc.heldAtClose {
				held := lockRaceTestLock(tc.dbName)
				held.PendingPlanID = tc.closePlanOnPin
				require.NoError(t, svc.Storage().Locks().Acquire(ctx, held))
			}

			wantCheckRunID := int64(77)
			wantErr := "stored check rows for closed PR octocat/hello-world#1 were written since close cleanup began; nothing is released or deleted"
			if tc.lockOnly {
				wantCheckRunID = 42
				wantErr = "locks of closed PR octocat/hello-world#1 were written since close cleanup began; no lock is released"
			}
			wrapper.reopen = func(ctx context.Context) {
				if !tc.lockOnly {
					require.NoError(t, svc.Storage().Checks().Upsert(ctx, planCheck(tc.dbName, 77)))
				}
				reacquired := lockRaceTestLock(tc.dbName)
				reacquired.PendingPlanID = "plan-after-reopen"
				require.NoError(t, svc.Storage().Locks().Acquire(ctx, reacquired))
			}

			factory, fetches := prClosedGitHub(t, "closed", 0)
			h := NewHandler(svc, factory, nil, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
			drainWebhookWorkOnCleanup(t, h)

			ran, err := h.runPRCloseCleanup(ctx, "octocat/hello-world", 1, 12345, false)
			require.Error(t, err, "state the reopened PR wrote during the pass must fail the pass so a retry re-reads the live PR")
			assert.ErrorContains(t, err, wantErr)
			assert.False(t, ran)
			assert.Equal(t, int32(1), fetches.Load(), "the pass reads the live PR once")

			lock, err := svc.Storage().Locks().Get(ctx, tc.dbName, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, lock, "the lock the reopened PR's apply took must stay held")
			assert.Equal(t, "plan-after-reopen", lock.PendingPlanID)
			assert.Equal(t, "octocat/hello-world#1", lock.Owner)

			check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, tc.dbName)
			require.NoError(t, err)
			require.NotNil(t, check, "the database's plan check state must survive")
			assert.Equal(t, wantCheckRunID, check.CheckRunID)
			assert.Equal(t, checkConclusionActionRequired, check.Conclusion)

			untouched, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, otherDB)
			require.NoError(t, err)
			require.NotNil(t, untouched, "a pass that found state written after it began deletes nothing")
			assert.Equal(t, int64(43), untouched.CheckRunID)
		})
	}
}
