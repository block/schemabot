//go:build integration

package webhook

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	gh "github.com/google/go-github/v86/github"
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
	assert.Contains(t, paused, "The `--allow-unsafe` on this apply was given before target `us` was planned, and that target has unsafe changes, so the command below leaves it out.",
		"the footer names the target the flag never covered")
	assert.NotContains(t, paused, "schemabot apply-confirm -e "+driftEnv+" --allow-unsafe", "an unknown comparison never carries the earlier consent")
	requireNoApplies(t, f.svc, dbName)
}

// The primary target (eu) already has the PR's `email` column and us does not,
// so the PR's plan comment shows only us adding it. Before the operator runs
// `apply --allow-unsafe`, us gains a `legacy` column out of band, so us's plan
// now also drops it while eu's plan is unchanged. The apply pauses because
// the database changed since the PR's plan, names the drop under us as not in
// the plan the PR showed, and offers an apply-confirm without --allow-unsafe.
func TestE2EPausedRolloutApplyAsksForUnsafeConsentAgainWhenOnlyAnotherTargetChangedSinceThePRPlan(t *testing.T) {
	const dbName = "webhook_rollout_member_changed_since_pr_plan"
	f := newRolloutUnsafeConsentFixture(t, dbName, usersWithEmailSchema, usersBaseSchema)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersWithEmailSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	handler := newE2EHandler(t, f.svc, client)
	comment := func(command string) {
		t.Helper()
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
	}

	comment("schemabot plan -e " + driftEnv)
	planned := awaitCommentContaining(t, result, "ADD COLUMN `email`")
	require.NotContains(t, planned, "DROP COLUMN", "the PR's plan drops no column")

	_, err = openDriftDB(t, driftDSN(t, dbName+"_us")).ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `legacy` varchar(64) DEFAULT NULL")
	require.NoError(t, err)

	comment("schemabot apply -e " + driftEnv + " --allow-unsafe")
	paused := awaitCommentContaining(t, result, "Confirmation required")
	assert.Contains(t, paused, "**The database changed since this PR's plan at ", "a change on a target other than the primary pauses the apply")
	assert.Contains(t, paused, "⚠️ **Not in the plan this PR showed**: 1 unsafe change\n1. `users` on target `us`: ",
		"the pause names the drop under the target that gained it")
	assert.Contains(t, paused, "schemabot apply-confirm -e "+driftEnv+"\n")
	assert.NotContains(t, paused, "schemabot apply-confirm -e "+driftEnv+" --allow-unsafe", "a drop the PR's plan never showed must ask for the flag again")
	requireNoApplies(t, f.svc, dbName)
}

// Both targets start without the PR's `email` column, and the PR is planned
// twice: once as is, and once after both targets gain a `legacy` column, so
// the second round drops it on each. Comparing the two rounds names each
// target's drop under that target, the primary's included. A round that runs
// the primary's plan on every target cannot be compared with one that planned
// each target, a target with no plan in the earlier round is named so the
// comment can say the flag never covered it, and a primary that moved to
// another target is never compared.
func TestRoundUnsafeChangesNotShownComparesEveryTargetOfTheRound(t *testing.T) {
	const dbName = "webhook_rollout_round_unsafe_compare"
	f := newRolloutUnsafeConsentFixture(t, dbName, usersBaseSchema, usersBaseSchema)
	ctx := t.Context()
	rounds := func() []*storage.Plan {
		t.Helper()
		plans, err := f.svc.Storage().Plans().GetByPR(ctx, "octocat/hello-world", 1)
		require.NoError(t, err)
		var primaries []*storage.Plan
		for _, plan := range plans {
			if plan.Database == dbName && plan.PrimaryPlanIdentifier == "" {
				primaries = append(primaries, plan)
			}
		}
		slices.SortFunc(primaries, func(a, b *storage.Plan) int { return cmp.Compare(a.ID, b.ID) })
		return primaries
	}

	runRolloutCommand(t, f.svc, dbName, "schemabot plan -e "+driftEnv)
	for _, target := range []string{"_eu", "_us"} {
		_, err := openDriftDB(t, driftDSN(t, dbName+target)).ExecContext(ctx, "ALTER TABLE `users` ADD COLUMN `legacy` varchar(64) DEFAULT NULL")
		require.NoError(t, err)
	}
	runRolloutCommand(t, f.svc, dbName, "schemabot plan -e "+driftEnv)
	planned := rounds()
	require.Len(t, planned, 2, "each plan command stores one primary plan")
	before, after := planned[0], planned[1]
	h := &Handler{service: f.svc, logger: testLogger()}

	changes, err := h.roundUnsafeChangesNotShown(ctx, before, after, driftEnv)
	require.NoError(t, err)
	require.Len(t, changes, 2, "each target gained one drop")
	assert.Equal(t, []string{"eu"}, changes[0].Targets, "the primary's drop is named once another target's is")
	assert.Equal(t, []string{"us"}, changes[1].Targets)
	for _, change := range changes {
		assert.Equal(t, "users", change.Table)
		assert.Contains(t, change.DDL, "DROP COLUMN `legacy`")
	}

	changes, err = h.roundUnsafeChangesNotShown(ctx, after, after, driftEnv)
	require.NoError(t, err)
	assert.Empty(t, changes, "a round compared with itself has nothing new")

	mirrored := *after
	mirrored.PlanIdentifier = "plan-mirrored-round"
	_, err = h.roundUnsafeChangesNotShown(ctx, before, &mirrored, driftEnv)
	require.ErrorContains(t, err, "runs the primary target's plan on every target")
	assert.Nil(t, unsafeConsentUnplannedTargets(err))

	primaryOnly := *before
	primaryOnly.PlanIdentifier = "plan-primary-only-round"
	_, err = h.roundUnsafeChangesNotShown(ctx, &primaryOnly, after, driftEnv)
	require.Error(t, err)
	assert.Equal(t, []string{"us"}, unsafeConsentUnplannedTargets(err), "us had no plan to show its drop")
	changes, err = h.roundUnsafeChangesNotShown(ctx, &primaryOnly, before, driftEnv)
	require.NoError(t, err, "a target with nothing unsafe needs no earlier plan")
	assert.Empty(t, changes)

	moved := *after
	moved.Deployment = "us"
	_, err = h.roundUnsafeChangesNotShown(ctx, before, &moved, driftEnv)
	require.ErrorContains(t, err, "not the target of plan")
}
