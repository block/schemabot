//go:build integration

package sqlstore

import (
	"context"
	"database/sql"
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
	create("plan_race_newer")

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

// postingLockWaiter reports whether a session is waiting for a plan posting
// scope lock.
type postingLockWaiter func(t *testing.T) bool

// mysqlPostingLockWaiter reads performance_schema for a thread waiting in
// GET_LOCK, which InnoDB's lock tables do not show.
func mysqlPostingLockWaiter(db *sql.DB) postingLockWaiter {
	return func(t *testing.T) bool {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), leaseFenceProbeDeadline)
		defer cancel()
		var waiting int
		require.NoError(t, db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM performance_schema.threads
			WHERE PROCESSLIST_STATE = 'User lock' AND PROCESSLIST_INFO LIKE '%GET_LOCK%'
		`).Scan(&waiting))
		return waiting > 0
	}
}

// postgresPostingLockWaiter reads pg_stat_activity for a backend waiting in
// pg_advisory_lock.
func postgresPostingLockWaiter(db *sql.DB) postingLockWaiter {
	waiting := postgresLockWaiter(db)
	return func(t *testing.T) bool {
		t.Helper()
		return waiting(t, "pg_advisory_lock")
	}
}

func TestPlanPostingWaitsForAnOpenClaimOfItsScopeMySQL(t *testing.T) {
	testPlanPostingWaitsForAnOpenClaimOfItsScope(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	}, mysqlLockWaiter(testDB), mysqlPostingLockWaiter(testDB))
}

func TestPlanPostingWaitsForAnOpenClaimOfItsScopeUnderReadCommittedMySQL(t *testing.T) {
	readCommitted := openReadCommittedMySQL(t)
	testPlanPostingWaitsForAnOpenClaimOfItsScope(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(readCommitted)
	}, mysqlLockWaiter(testDB), mysqlPostingLockWaiter(testDB))
}

// testPlanPostingWaitsForAnOpenClaimOfItsScope pins that a newer plan stored
// while an older plan's claim is open, after the claim read its scope, is
// recorded as posting only once the claim has stamped, and later than it. The
// claim's comment also renders a plan of another environment, whose row the
// test holds, so the claim stays open between its read and its stamp. A newer
// plan stamped meanwhile would be missed by the claim, both comments would
// post, and the older one could post last and retire the newer one.
func testPlanPostingWaitsForAnOpenClaimOfItsScope(t *testing.T, newStore func(t *testing.T) *Storage, claimWaiting lockWaiter, postingWaiting postingLockWaiter) {
	ctx := t.Context()
	store := newStore(t)
	create := func(identifier, environment string) *storage.Plan {
		t.Helper()
		plan := &storage.Plan{
			PlanIdentifier: identifier, Database: "orders", DatabaseType: storage.DatabaseTypeMySQL,
			Repository: "octocat/hello-world", PullRequest: 7, Environment: environment,
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		id, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)
		plan.ID = id
		return plan
	}
	older := create("plan_scope_older", "staging")
	other := create("plan_scope_other_environment", "production")

	holder, err := store.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { rollbackTx(context.WithoutCancel(ctx), holder, "hold the other environment's plan") })
	_, err = holder.ExecContext(ctx, `SELECT id FROM plans WHERE plan_identifier = ? FOR UPDATE`, other.PlanIdentifier)
	require.NoError(t, err)

	type claimResult struct {
		newerPlan string
		err       error
	}
	claimed := make(chan claimResult, 1)
	go func() {
		newerPlan, err := store.Plans().MarkPostingUnlessNewerPosting(claimContext(t), []string{older.PlanIdentifier, other.PlanIdentifier}, older)
		claimed <- claimResult{newerPlan, err}
	}()
	waitUntil(t, func() bool { return claimWaiting(t, "SET posting_at") }, claimed, "the claim never reached its stamp")

	newer := create("plan_scope_newer", "staging")
	posted := make(chan error, 1)
	go func() { posted <- store.Plans().MarkPosting(claimContext(t), []string{newer.PlanIdentifier}) }()
	waitUntil(t, func() bool { return postingWaiting(t) }, posted, "the newer plan was recorded as posting while the older plan's claim was open")

	require.NoError(t, holder.Commit())
	result := <-claimed
	require.NoError(t, result.err)
	assert.Empty(t, result.newerPlan, "no newer plan had begun posting when the claim read its scope")
	require.NoError(t, <-posted)

	olderPostingAt, newerPostingAt := postingAtOf(t, store, older), postingAtOf(t, store, newer)
	require.NotNil(t, olderPostingAt, "the claim stamps the older plan")
	require.NotNil(t, newerPostingAt, "the newer plan is stamped once the claim is done")
	assert.True(t, newerPostingAt.After(*olderPostingAt), "the newer plan began posting after the claim, so posting_at %s must be after the claim's %s", newerPostingAt, olderPostingAt)
}

// waitUntil polls until done reports true, failing the test when returned
// receives first, since the call it carries finished without waiting.
func waitUntil[T any](t *testing.T, done func() bool, returned <-chan T, failure string) {
	t.Helper()
	deadline := time.Now().Add(leaseStealRaceDeadline)
	for !done() {
		select {
		case result := <-returned:
			require.FailNow(t, failure, "the call returned %+v", result)
		default:
		}
		require.True(t, time.Now().Before(deadline), "%s: timed out", failure)
		time.Sleep(10 * time.Millisecond)
	}
}

// postingAtOf reads a plan's posting_at.
func postingAtOf(t *testing.T, store *Storage, plan *storage.Plan) *time.Time {
	t.Helper()
	stored, err := store.Plans().Get(t.Context(), plan.PlanIdentifier)
	require.NoError(t, err)
	require.NotNil(t, stored)
	return stored.PostingAt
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
