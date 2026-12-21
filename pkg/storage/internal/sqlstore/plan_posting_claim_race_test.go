//go:build integration

package sqlstore

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestPlanPostingClaimWaitsForANewerPlanBeginningToPostMySQL runs the
// posting-claim race against MySQL; the READ COMMITTED variant and
// TestPostgresStorageParity run the same scenario on the other isolation level
// and on PostgreSQL.
func TestPlanPostingClaimWaitsForANewerPlanBeginningToPostMySQL(t *testing.T) {
	testPlanPostingClaimWaitsForANewerPlanBeginningToPost(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	}, mysqlLockWaiter(testDB))
}

func TestPlanPostingClaimWaitsForANewerPlanBeginningToPostUnderReadCommittedMySQL(t *testing.T) {
	readCommitted := openReadCommittedMySQL(t)
	testPlanPostingClaimWaitsForANewerPlanBeginningToPost(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(readCommitted)
	}, mysqlLockWaiter(testDB))
}

// testPlanPostingClaimWaitsForANewerPlanBeginningToPost pins that a claim for
// an older plan's comment cannot miss a newer plan of the same scope that is
// beginning to post. The newer plan's stamp is applied but left uncommitted
// while the claim runs, so the claim's statement snapshot still shows the
// newer plan as not posting. The claim must wait on the newer plan's row,
// refuse once the stamp commits, and stamp nothing; a claim that decided from
// its snapshot would stamp the obsolete plan and let its comment post after
// the newer one.
func testPlanPostingClaimWaitsForANewerPlanBeginningToPost(t *testing.T, newStore func(t *testing.T) *Storage, waiting lockWaiter) {
	ctx := t.Context()
	store := newStore(t)
	create := func(identifier string, hiddenDrops []string) *storage.Plan {
		t.Helper()
		plan := &storage.Plan{
			PlanIdentifier: identifier, Database: "orders", DatabaseType: storage.DatabaseTypeMySQL,
			Repository: "octocat/hello-world", PullRequest: 7, Environment: "staging",
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		if len(hiddenDrops) > 0 {
			plan.Namespaces = map[string]*storage.NamespacePlanData{"orders": {DropHiddenTables: hiddenDrops}}
		}
		id, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)
		plan.ID = id
		return plan
	}
	older := create("plan_race_older", nil)
	create("plan_race_newer", nil)
	preview := create("plan_race_preview", []string{"_orders_old"})
	require.NoError(t, store.Plans().MarkPosting(ctx, []string{preview.PlanIdentifier}))

	var newerPlan string
	err := writeDuringUncommittedSteal(t, store, waiting, "plan_identifier, posting_at",
		func() error {
			var err error
			newerPlan, err = store.Plans().MarkPostingUnlessNewerPosting(claimContext(t), []string{older.PlanIdentifier}, older)
			return err
		},
		`UPDATE plans SET posting_at = ? WHERE plan_identifier = ?`, time.Now().UTC(), "plan_race_newer")
	require.NoError(t, err)
	assert.Equal(t, "plan_race_newer", newerPlan, "the claim sees the newer plan that began posting")

	stored, err := store.Plans().Get(ctx, older.PlanIdentifier)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Nil(t, stored.PostingAt, "a refused claim stamps nothing")
}

// concurrentPlanPostingClaimRounds is how many times two claims race. The
// window in which two claims can wait on each other is narrow, so one round
// rarely hits it.
const concurrentPlanPostingClaimRounds = 100

// testConcurrentPlanPostingClaimsDoNotDeadlock pins that the claims of an
// older plan and a newer plan of one scope, running at once with plans stored
// after both, serialize rather than wait on each other. The newer plan's
// comment is the one the PR must end up showing, so its claim never errors and
// never refuses: no plan stored after it posts. The older plan's claim either
// claims first, as the newer plan's comment then posts after it, or is refused
// because the newer plan already began posting.
func testConcurrentPlanPostingClaimsDoNotDeadlock(t *testing.T, newStore func(t *testing.T) *Storage) {
	ctx := t.Context()
	store := newStore(t)
	create := func(identifier string) *storage.Plan {
		t.Helper()
		plan := &storage.Plan{
			PlanIdentifier: identifier, Database: "orders", DatabaseType: storage.DatabaseTypeMySQL,
			Repository: "octocat/hello-world", PullRequest: 7, Environment: "staging",
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		id, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)
		plan.ID = id
		return plan
	}
	older := create("plan_race_older")
	newer := create("plan_race_newer")
	for _, identifier := range []string{"plan_race_after_1", "plan_race_after_2", "plan_race_after_3"} {
		create(identifier)
	}

	claim := func(plan *storage.Plan) (string, error) {
		return store.Plans().MarkPostingUnlessNewerPosting(claimContext(t), []string{plan.PlanIdentifier}, plan)
	}
	postingOf := func(plan *storage.Plan) *time.Time {
		t.Helper()
		stored, err := store.Plans().Get(ctx, plan.PlanIdentifier)
		require.NoError(t, err)
		require.NotNil(t, stored)
		return stored.PostingAt
	}

	var refused, olderFirst int
	for round := range concurrentPlanPostingClaimRounds {
		_, err := store.db.ExecContext(ctx, `UPDATE plans SET posting_at = NULL WHERE plan_identifier IN (?, ?)`, older.PlanIdentifier, newer.PlanIdentifier)
		require.NoError(t, err)

		var olderNewerPosting, newerNewerPosting string
		var olderErr, newerErr error
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			olderNewerPosting, olderErr = claim(older)
		})
		wg.Go(func() {
			<-start
			newerNewerPosting, newerErr = claim(newer)
		})
		close(start)
		wg.Wait()

		require.NoError(t, olderErr, "round %d: the older plan's claim must not fail", round)
		require.NoError(t, newerErr, "round %d: the newer plan's claim must not fail", round)
		require.Empty(t, newerNewerPosting, "round %d: no plan stored after the newer plan has begun posting", round)
		newerPostingAt := postingOf(newer)
		require.NotNil(t, newerPostingAt, "round %d: the newer plan's comment is always the one allowed to post", round)

		olderPostingAt := postingOf(older)
		if olderNewerPosting != "" {
			refused++
			require.Equal(t, newer.PlanIdentifier, olderNewerPosting, "round %d", round)
			require.Nil(t, olderPostingAt, "round %d: a refused claim stamps nothing", round)
			continue
		}
		olderFirst++
		require.NotNil(t, olderPostingAt, "round %d: a claim that was not refused stamps the plan", round)
		require.False(t, olderPostingAt.After(*newerPostingAt), "round %d: the older plan claimed first, so it began posting first", round)
	}
	t.Logf("older plan's claim refused in %d rounds and claimed first in %d", refused, olderFirst)
}

func TestConcurrentPlanPostingClaimsDoNotDeadlockMySQL(t *testing.T) {
	testConcurrentPlanPostingClaimsDoNotDeadlock(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	})
}

func TestConcurrentPlanPostingClaimsDoNotDeadlockUnderReadCommittedMySQL(t *testing.T) {
	readCommitted := openReadCommittedMySQL(t)
	testConcurrentPlanPostingClaimsDoNotDeadlock(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(readCommitted)
	})
}
