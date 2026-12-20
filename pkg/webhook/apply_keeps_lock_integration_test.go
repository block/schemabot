//go:build integration

package webhook

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// seedHeldLock gives the test pull request a lock on dbName pinned to a plan
// for another environment, with the copies that plan's comment disclosed, the
// way an apply in an earlier environment leaves it. It returns the stored row.
func seedHeldLock(t *testing.T, svc *api.Service, dbName string) *storage.Lock {
	t.Helper()
	planID := "plan-earlier-" + dbName
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:    dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Owner:           "octocat/hello-world#1",
		PendingPlanID:   planID,
		DisclosedCopies: []storage.DisclosedCopy{{Target: "us", Tables: []string{"users"}, Statement: "ALTER TABLE `users` ADD COLUMN `age` int"}},
	}))
	t.Cleanup(func() {
		if err := svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql"); !errors.Is(err, storage.ErrLockNotFound) {
			assert.NoError(t, err, "release the seeded lock for %s", dbName)
		}
	})
	seedConfirmationPlan(t, svc, dbName, planID, "staging")
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock)
	return lock
}

// requireLockAsSeeded asserts that the pull request still holds the lock it
// held before the command, as the same row with the same pending plan and
// disclosed copies.
func requireLockAsSeeded(t *testing.T, svc *api.Service, seeded *storage.Lock) {
	t.Helper()
	lock, err := svc.Storage().Locks().Get(t.Context(), seeded.DatabaseName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the pull request keeps its lock")
	assert.Equal(t, seeded.ID, lock.ID, "the lock is the same row")
	assert.Equal(t, seeded.Owner, lock.Owner)
	assert.Equal(t, seeded.PendingPlanID, lock.PendingPlanID, "the lock carries the plan it carried before")
	assert.Equal(t, seeded.DisclosedCopies, lock.DisclosedCopies, "the lock records the copies it recorded before")
}

// A pull request applied in an earlier environment holds the database lock.
// An apply in the next environment that a freeze refuses before it pins its
// own plan leaves that lock as it was, so no other pull request can take the
// database while this one is still on its way through the environments.
func TestE2EApplyRefusedByAFreezeKeepsThePullRequestsLock(t *testing.T) {
	dbName := "webhook_apply_frozen_keeps_lock"
	svc := setupE2ERolloutService(t, dbName, []deploymentSpec{
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent)
	seeded := seedHeldLock(t, svc, dbName)
	freezeDatabase(t, svc, dbName, driftEnv, "incident 50")

	apply := runRolloutCommand(t, svc, dbName, "schemabot apply -e "+driftEnv)
	awaitCommentContaining(t, apply, "## ❄️ Apply Blocked by a Freeze\n")

	requireNoApplies(t, svc, dbName)
	requireLockAsSeeded(t, svc, seeded)
}

// The same pull request's apply is refused by a freeze that starts after the
// apply pinned its own plan on the lock and announced itself. The refusal puts
// back the plan and copies the lock carried before, on the same row, and the
// announcing comment, edited to say the apply did not run, does not claim the
// lock was released.
func TestE2EApplyRefusedAfterItPinnedItsPlanKeepsThePullRequestsLock(t *testing.T) {
	dbName := "webhook_apply_late_frozen_keeps_lock"
	svc := setupE2ERolloutServiceWithStorage(t, dbName, []deploymentSpec{
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent, startFreezesAfterTheCheck)
	seeded := seedHeldLock(t, svc, dbName)
	freezeDatabase(t, svc, dbName, driftEnv, "incident 51")

	var edits <-chan gateRefusalEdit
	apply := runRolloutWebhookWithFiles(t, svc, dbName,
		buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e " + driftEnv, isPR: true}, nil),
		map[string]string{"users.sql": usersWithEmailSchema},
		func(mux *http.ServeMux, result *planFlowResult) {
			edits = recordCommentEdits(mux, result, http.StatusOK)
		})

	awaitCommentContaining(t, apply, "**Applying now**")
	awaitCommentContaining(t, apply, "## ❄️ Apply Blocked by a Freeze\n")
	edit := awaitCapture(t, edits, "the announcing comment to be edited", func(gateRefusalEdit) bool { return true })
	assert.Contains(t, edit.Body, "**Not applied** — see the comment below for why.\n")
	assert.NotContains(t, edit.Body, "Lock released", "the pull request keeps its lock")

	requireNoApplies(t, svc, dbName)
	requireLockAsSeeded(t, svc, seeded)
}

// plansFailAfterTheFirst fails every plan store after the first once armed,
// as a storage outage that begins while an apply is on its way would: the
// apply's first plan is stored, and the re-plan it makes before running fails.
type plansFailAfterTheFirst struct {
	storage.Storage
	armed  *atomic.Bool
	stored *atomic.Int32
}

func (s plansFailAfterTheFirst) Plans() storage.PlanStore {
	return failingPlanCreates{PlanStore: s.Storage.Plans(), armed: s.armed, stored: s.stored}
}

type failingPlanCreates struct {
	storage.PlanStore
	armed  *atomic.Bool
	stored *atomic.Int32
}

func (p failingPlanCreates) Create(ctx context.Context, plan *storage.Plan) (int64, error) {
	if p.armed.Load() && p.stored.Add(1) > 1 {
		return 0, errors.New("plan store unavailable")
	}
	return p.PlanStore.Create(ctx, plan)
}

// The same pull request's apply pins its plan on the lock, announces itself,
// and then cannot plan again before it runs. Nothing ran, so the lock goes
// back to the plan and copies it carried before, on the same row.
func TestE2EApplyWhoseReplanFailsKeepsThePullRequestsLock(t *testing.T) {
	dbName := "webhook_apply_replan_fails_keeps_lock"
	armed := &atomic.Bool{}
	svc := setupE2ERolloutServiceWithStorage(t, dbName, []deploymentSpec{
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent, func(st storage.Storage) storage.Storage {
		return plansFailAfterTheFirst{Storage: st, armed: armed, stored: &atomic.Int32{}}
	})
	seeded := seedHeldLock(t, svc, dbName)
	armed.Store(true)

	apply := runRolloutCommandWithFiles(t, svc, dbName, "schemabot apply -e "+driftEnv,
		map[string]string{"users.sql": usersWithEmailSchema})
	awaitCommentContaining(t, apply, "**Applying now**")
	awaitCommentContaining(t, apply, "## ❌ Plan Failed")

	requireNoApplies(t, svc, dbName)
	requireLockAsSeeded(t, svc, seeded)
}

// unlockedWhilePlanning releases the lock, as `schemabot unlock` would, just
// before the apply pins the plan it built.
type unlockedWhilePlanning struct {
	storage.Storage
}

func (s unlockedWhilePlanning) Locks() storage.LockStore {
	return unlockBeforeThePin{LockStore: s.Storage.Locks()}
}

type unlockBeforeThePin struct {
	storage.LockStore
}

func (l unlockBeforeThePin) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observedPendingPlanID string) error {
	if err := l.ForceRelease(ctx, lock.DatabaseName, lock.DatabaseType); err != nil && !errors.Is(err, storage.ErrLockNotFound) {
		return err
	}
	return l.LockStore.AcquireIfPendingPlanID(ctx, lock, observedPendingPlanID)
}

// The pull request holds the lock with no plan pinned, and an operator unlocks
// the database while the PR's apply plans. The apply re-pins only the lock it
// found, so it is refused rather than taking the database back, and the unlock
// stands.
func TestE2EApplyDoesNotRetakeALockUnlockedWhileItPlanned(t *testing.T) {
	dbName := "webhook_apply_unlocked_while_planning"
	svc := setupE2ERolloutServiceWithStorage(t, dbName, []deploymentSpec{
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent, func(st storage.Storage) storage.Storage { return unlockedWhilePlanning{Storage: st} })
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world",
		PullRequest: 1, Owner: "octocat/hello-world#1",
	}))

	apply := runRolloutCommandWithFiles(t, svc, dbName, "schemabot apply -e "+driftEnv,
		map[string]string{"users.sql": usersWithEmailSchema})
	awaitCommentContaining(t, apply, "changed the lock on")

	requireNoApplies(t, svc, dbName)
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "the unlock stands")
}
