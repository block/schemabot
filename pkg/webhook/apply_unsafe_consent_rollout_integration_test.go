//go:build integration

package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// rolloutUnsafeConsentFixture is a rollout of two independently planned
// targets, eu (the primary) and us, each seeded with its own live schema.
type rolloutUnsafeConsentFixture struct {
	svc    *api.Service
	hooked *afterLockStorage
	dbName string
}

func newRolloutUnsafeConsentFixture(t *testing.T, dbName, euLive, usLive string) *rolloutUnsafeConsentFixture {
	t.Helper()
	f := &rolloutUnsafeConsentFixture{dbName: dbName}
	f.svc = setupE2ERolloutServiceWithStorage(t, dbName, []deploymentSpec{
		{name: "eu", liveSchema: euLive},
		{name: "us", liveSchema: usLive},
	}, api.PlanIndependent, func(st storage.Storage) storage.Storage {
		f.hooked = &afterLockStorage{Storage: st}
		return f.hooked
	})
	t.Cleanup(func() {
		_ = f.svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})
	return f
}

// narrowEmailColumn adds `email` to the target's physical database as a
// narrower column than the PR declares, so the target's plan turns into a
// safe `MODIFY COLUMN`.
func narrowEmailColumn(t *testing.T, physicalDB string) {
	t.Helper()
	_, err := openDriftDB(t, driftDSN(t, physicalDB)).ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `email` varchar(16) DEFAULT NULL")
	require.NoError(t, err)
}

// The primary target (eu) already has the PR's `email` column and us does not.
// The operator runs `apply --allow-unsafe` and the apply posts us's plan,
// which has nothing unsafe. Before the apply
// re-plans, us gains a `legacy` column out of band, so its re-plan also drops
// that column. The primary target (eu) is unchanged, but the apply stops for
// confirmation, names the drop under us as not in the plan the apply was
// started from, and offers an apply-confirm without --allow-unsafe.
func TestE2EPausedRolloutApplyAsksForUnsafeConsentAgainWhenAnotherTargetGainsADrop(t *testing.T) {
	const dbName = "webhook_rollout_member_gained_drop"
	f := newRolloutUnsafeConsentFixture(t, dbName, usersWithEmailSchema, usersBaseSchema)
	f.hooked.onAcquire = func(*storage.Lock) {
		_, err := openDriftDB(t, driftDSN(t, dbName+"_us")).ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `legacy` varchar(64) DEFAULT NULL")
		require.NoError(t, err)
	}

	apply := runRolloutCommand(t, f.svc, dbName, "schemabot apply -e "+driftEnv+" --allow-unsafe")
	paused := awaitCommentContaining(t, apply, "Confirmation required")
	assert.Contains(t, paused, "The plan for target `us` changed before this apply could start")
	assert.Contains(t, paused, "⚠️ **Not in the plan this apply was started from**: 1 unsafe change\n1. `users` on target `us`: ",
		"the stop names the drop under the target that gained it")
	assert.Contains(t, paused, "listed under **Not in the plan this apply was started from**, so the command below leaves it out.")
	assert.Contains(t, paused, "schemabot apply-confirm -e "+driftEnv+"\n")
	assert.NotContains(t, paused, "schemabot apply-confirm -e "+driftEnv+" --allow-unsafe", "a drop only another target's re-plan has must ask for the flag again")
	requireNoApplies(t, f.svc, dbName)
}

// The operator runs `apply --allow-unsafe` on a rollout whose us target
// drops a column of its own, a change the apply's plan already shows. Before
// the apply re-plans, eu gains a narrower `email` column, so eu's re-plan is a
// different statement and the apply stops for confirmation. No target has an
// unsafe change the started plan lacked, so the apply-confirm it offers
// carries the flag.
func TestE2EPausedRolloutApplyCarriesUnsafeConsentWhenNoTargetGainsAnUnsafeChange(t *testing.T) {
	const dbName = "webhook_rollout_unsafe_unchanged"
	f := newRolloutUnsafeConsentFixture(t, dbName, usersBaseSchema, usersWithLegacySchema)
	f.hooked.onAcquire = func(*storage.Lock) { narrowEmailColumn(t, dbName+"_eu") }

	apply := runRolloutCommand(t, f.svc, dbName, "schemabot apply -e "+driftEnv+" --allow-unsafe")
	paused := awaitCommentContaining(t, apply, "Confirmation required")
	assert.Contains(t, paused, "The plan for target `eu` changed before this apply could start")
	assert.NotContains(t, paused, "Not in the plan this apply was started from", "no target gained an unsafe change")
	assert.Contains(t, paused, "schemabot apply-confirm -e "+driftEnv+" --allow-unsafe", "the earlier consent covers every unsafe change the re-plan has")
	requireNoApplies(t, f.svc, dbName)
}

// The operator runs `apply --allow-unsafe` on a rollout whose us target drops
// a column of its own. Before the apply re-plans, the plan the round stored
// for us is lost, so the re-plan's unsafe change on us has no plan of the
// started round to be held against. The apply stops for confirmation without
// comparing, and its apply-confirm leaves the flag out.
func TestE2EPausedRolloutApplyLeavesUnsafeConsentOutWhenATargetsStartedPlanIsMissing(t *testing.T) {
	const dbName = "webhook_rollout_unsafe_pair_missing"
	f := newRolloutUnsafeConsentFixture(t, dbName, usersWithEmailSchema, usersWithLegacySchema)
	f.hooked.onAcquire = func(*storage.Lock) {
		plans, err := f.svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
		require.NoError(t, err)
		var deleted int
		for _, plan := range plans {
			if plan.Database == dbName && plan.PrimaryPlanIdentifier != "" && plan.Deployment == "us" {
				require.NoError(t, f.svc.Storage().Plans().Delete(t.Context(), plan.ID))
				deleted++
			}
		}
		require.Equal(t, 1, deleted, "the apply command stored one plan for us")
	}

	apply := runRolloutCommand(t, f.svc, dbName, "schemabot apply -e "+driftEnv+" --allow-unsafe")
	paused := awaitCommentContaining(t, apply, "Confirmation required")
	assert.NotContains(t, paused, "Not in the plan", "nothing was compared, so nothing is named as new")
	assert.Contains(t, paused, couldNotCompareUnsafeConsent)
	assert.NotContains(t, paused, "schemabot apply-confirm -e "+driftEnv+" --allow-unsafe", "an unknown comparison never carries the earlier consent")
	requireNoApplies(t, f.svc, dbName)
}
