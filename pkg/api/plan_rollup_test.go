package api

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/tern"
)

func rollupAlterUsers(ddl string) *ternv1.SchemaChange {
	return &ternv1.SchemaChange{
		Namespace: "testapp",
		TableChanges: []*ternv1.TableChange{{
			TableName:  "users",
			Ddl:        ddl,
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
			Namespace:  "testapp",
		}},
	}
}

func rollupDeployment(name string, changes ...*ternv1.SchemaChange) DeploymentPlanDiff {
	return rollupMember(name, name, changes...)
}

// rollupMember builds a diff for one rollout member, for cases where the
// deployment and target differ.
func rollupMember(deployment, target string, changes ...*ternv1.SchemaChange) DeploymentPlanDiff {
	return DeploymentPlanDiff{
		DatabaseType: "vitess",
		Deployment:   deployment,
		Target:       target,
		Changes:      changes,
	}
}

// rollupMembers returns the rollout members of diffs in order, the expected
// member contract PlanDeploymentDiffs would produce for them.
func rollupMembers(diffs []DeploymentPlanDiff) []routing.ExecutionTarget {
	members := make([]routing.ExecutionTarget, len(diffs))
	for i, d := range diffs {
		members[i] = routing.ExecutionTarget{Deployment: d.Deployment, Target: d.Target}
	}
	return members
}

// rollupMemberList builds an expected member set from "deployment/target"
// pairs, for contract cases that deliberately disagree with the diffs.
func rollupMemberList(pairs ...[2]string) []routing.ExecutionTarget {
	members := make([]routing.ExecutionTarget, len(pairs))
	for i, p := range pairs {
		members[i] = routing.ExecutionTarget{Deployment: p[0], Target: p[1]}
	}
	return members
}

// When every deployment would plan exactly the primary plan's changes, the rollup is
// clean and every entry classifies as a match.
func TestRollupDeploymentDiffs_AllMatchIsClean(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(change)),
		rollupDeployment("au", rollupAlterUsers(change)),
		rollupDeployment("us", rollupAlterUsers(change)),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.True(t, rollup.Clean)
	require.Len(t, rollup.Entries, 3)
	for _, e := range rollup.Entries {
		assert.Equal(t, DeploymentMatch, e.Class, "deployment %q", e.Deployment)
	}
}

// A mirrored rollup reports the drop_tables entries every member listed as
// naming no table. A member that could not be planned keeps none, even when
// its diff arrived with a list, so the rollup reports nothing rather than an
// entry that member's table may still need.
func TestRollupDeploymentDiffs_MirroredUnmatchedDropTables(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	member := func(name string, unmatched ...string) DeploymentPlanDiff {
		d := rollupDeployment(name, rollupAlterUsers(change))
		d.UnmatchedDropTables = unmatched
		return d
	}

	t.Run("listed by every member", func(t *testing.T) {
		diffs := []DeploymentPlanDiff{member("eu", "legacy_jobs", "legacy_orders"), member("us", "legacy_jobs")}
		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		require.True(t, rollup.Clean)
		assert.Equal(t, []string{"legacy_jobs"}, rollup.UnmatchedDropTables())
	})

	t.Run("errored member that reported a list", func(t *testing.T) {
		broken := member("us", "legacy_jobs")
		broken.Err = assert.AnError
		diffs := []DeploymentPlanDiff{member("eu", "legacy_jobs"), broken}
		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.False(t, rollup.Clean)
		assert.Empty(t, rollup.UnmatchedDropTables())
	})
}

func TestRollupDeploymentDiffs_BlockedCountsDoNotAffectDrift(t *testing.T) {
	const statement = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	change := func(blocked bool) *ternv1.SchemaChange {
		result := rollupAlterUsers(statement)
		if blocked {
			result.TableChanges[0].ExecutionMode = engine.ExecutionModeBlocked
		}
		return result
	}

	t.Run("secondary blocked", func(t *testing.T) {
		secondary := change(true)
		secondary.TableChanges = append(secondary.TableChanges, &ternv1.TableChange{
			TableName:     "users",
			Ddl:           statement,
			ChangeType:    ternv1.ChangeType_CHANGE_TYPE_ALTER,
			Namespace:     "testapp",
			ExecutionMode: engine.ExecutionModeBlocked,
		})
		primary := change(false)
		primary.TableChanges = append(primary.TableChanges, rollupAlterUsers(statement).TableChanges[0])
		diffs := []DeploymentPlanDiff{
			rollupDeployment("eu", primary),
			rollupDeployment("au", secondary),
		}

		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.True(t, rollup.Clean)
		assert.Equal(t, 0, rollup.Entries[0].Blocked)
		assert.Equal(t, 2, rollup.Entries[1].Blocked)
	})

	// A sharded namespace is carried twice by the plan: once collapsed on
	// Changes and once per shard on Shards. The count must agree with the number
	// of changes the drift comparison sees in the same set, so the expectation
	// is derived from CompareChangeSets rather than fixed by hand.
	t.Run("sharded namespace counted once per shard", func(t *testing.T) {
		table := func(mode string) *ternv1.TableChange {
			return &ternv1.TableChange{
				TableName: "users", Ddl: statement, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Namespace: "testapp", ExecutionMode: mode,
			}
		}
		sharded := func(mode string) DeploymentPlanDiff {
			d := rollupDeployment("", &ternv1.SchemaChange{Namespace: "testapp", TableChanges: []*ternv1.TableChange{table(mode)}})
			d.Shards = []*ternv1.ShardPlan{
				{Namespace: "testapp", Shard: "-80", Changes: []*ternv1.TableChange{table(mode)}},
				{Namespace: "testapp", Shard: "80-", Changes: []*ternv1.TableChange{table(mode)}},
			}
			return d
		}
		diffs := []DeploymentPlanDiff{sharded(""), sharded(engine.ExecutionModeBlocked)}
		diffs[0].Deployment, diffs[0].Target = "eu", "eu"
		diffs[1].Deployment, diffs[1].Target = "au", "au"

		drift, err := tern.CompareChangeSets(schema.DialectForDatabaseType("vitess"),
			tern.ChangeSet{Changes: diffs[1].Changes, Shards: diffs[1].Shards}, tern.ChangeSet{})
		require.NoError(t, err)
		require.Len(t, drift.MissingFromCandidate, 2, "drift counts one change per shard")

		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.True(t, rollup.Clean)
		assert.Equal(t, 0, rollup.Entries[0].Blocked)
		assert.Equal(t, len(drift.MissingFromCandidate), rollup.Entries[1].Blocked)
	})

	// An errored deployment's plan is the one the rollup declared unusable, so
	// no count is published from it.
	t.Run("errored deployment publishes no count", func(t *testing.T) {
		errored := rollupDeployment("au", change(true))
		errored.Err = fmt.Errorf("deployment unreachable")
		diffs := []DeploymentPlanDiff{rollupDeployment("eu", change(false)), errored}

		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.False(t, rollup.Clean)
		assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
		assert.Equal(t, 0, rollup.Entries[1].Blocked)
	})

	// A diverged deployment's own plan was computed, so its refusal count is
	// still reported beside the divergence.
	t.Run("diverged deployment keeps its count", func(t *testing.T) {
		diverged := rollupDeployment("au", change(true))
		diverged.Changes[0].TableChanges[0].Ddl = "ALTER TABLE `users` ADD COLUMN `phone` varchar(255)"
		diffs := []DeploymentPlanDiff{rollupDeployment("eu", change(false)), diverged}

		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.False(t, rollup.Clean)
		assert.Equal(t, DeploymentDiverged, rollup.Entries[1].Class)
		assert.Equal(t, 1, rollup.Entries[1].Blocked)
	})

	t.Run("primary blocked", func(t *testing.T) {
		diffs := []DeploymentPlanDiff{
			rollupDeployment("eu", change(true)),
			rollupDeployment("au", change(false)),
		}

		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.True(t, rollup.Clean)
		assert.Equal(t, 1, rollup.Entries[0].Blocked)
		assert.Equal(t, 0, rollup.Entries[1].Blocked)
	})
}

// A deployment that would plan different DDL than was reviewed is diverged, and
// the rollup fails closed.
func TestRollupDeploymentDiffs_DivergenceBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
		rollupDeployment("au", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `phone` varchar(255)")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentMatch, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentDiverged, rollup.Entries[1].Class)
	assert.False(t, rollup.Entries[1].Diff.Empty())
}

// A deployment whose diff could not be computed is errored, and the rollup fails
// closed without hiding the healthy deployments.
func TestRollupDeploymentDiffs_ProducerErrorBlocks(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	errored := rollupDeployment("au")
	errored.Err = fmt.Errorf("deployment unreachable")
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(change)),
		errored,
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentMatch, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
}

// Malformed comparison input (unparseable DDL) classifies the deployment as
// errored rather than silently matching.
func TestRollupDeploymentDiffs_ComparisonErrorBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
		rollupDeployment("au", rollupAlterUsers("not valid sql")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
}

// If the primary target baseline itself errored, no deployment can be
// confirmed to match, so all non-primary deployments block.
func TestRollupDeploymentDiffs_UnusablePrimaryBlocksAll(t *testing.T) {
	primary := rollupDeployment("eu")
	primary.Err = fmt.Errorf("primary target's plan reported errors")
	diffs := []DeploymentPlanDiff{
		primary,
		rollupDeployment("au", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentErrored, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
}

// An empty result set is a fail-closed error: there is nothing to prove the
// deployments agree.
func TestRollupDeploymentDiffs_EmptyErrors(t *testing.T) {
	_, err := RollupDeploymentDiffs(nil, nil, PlanMirrored)
	require.Error(t, err)
}

// A single-deployment database rolls up clean: the primary matches itself.
func TestRollupDeploymentDiffs_SingleDeploymentClean(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.True(t, rollup.Clean)
	require.Len(t, rollup.Entries, 1)
	assert.Equal(t, DeploymentMatch, rollup.Entries[0].Class)
}

// A single-deployment rollup whose primary baseline carries unparseable DDL
// fails closed: the primary is errored and the rollup blocks, rather than
// matching itself without a trustworthy comparison ever running.
func TestRollupDeploymentDiffs_MalformedSingleDeploymentBaselineBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("not valid sql")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	require.Len(t, rollup.Entries, 1)
	assert.Equal(t, DeploymentErrored, rollup.Entries[0].Class)
	require.Error(t, rollup.Entries[0].Err)
}

// rollupPostgresDeployment is rollupDeployment for a PostgreSQL deployment.
func rollupPostgresDeployment(name string, changes ...*ternv1.SchemaChange) DeploymentPlanDiff {
	d := rollupDeployment(name, changes...)
	d.DatabaseType = "postgres"
	return d
}

// A PostgreSQL database's deployments are compared under the PostgreSQL
// grammar: DDL the MySQL parser cannot read still rolls up clean when every
// deployment would plan the same changes.
func TestRollupDeploymentDiffs_PostgresDialectClean(t *testing.T) {
	change := func() *ternv1.SchemaChange {
		return &ternv1.SchemaChange{
			Namespace: "testapp",
			TableChanges: []*ternv1.TableChange{{
				TableName:  "users",
				Ddl:        "CREATE TABLE users (id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now())",
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE,
				Namespace:  "testapp",
			}},
		}
	}
	diffs := []DeploymentPlanDiff{
		rollupPostgresDeployment("eu", change()),
		rollupPostgresDeployment("us", change()),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.True(t, rollup.Clean)
	require.Len(t, rollup.Entries, 2)
	for _, e := range rollup.Entries {
		assert.Equal(t, DeploymentMatch, e.Class, "deployment %q", e.Deployment)
	}
}

// A primary whose database type maps to no registered grammar cannot anchor
// any comparison: the baseline self-comparison fails, so the rollup fails
// closed rather than parsing the primary plan by a guess.
func TestRollupDeploymentDiffs_UnregisteredPrimaryDialectBlocks(t *testing.T) {
	primary := rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"))
	primary.DatabaseType = "oracle"
	diffs := []DeploymentPlanDiff{primary}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	require.Len(t, rollup.Entries, 1)
	assert.Equal(t, DeploymentErrored, rollup.Entries[0].Class)
	require.Error(t, rollup.Entries[0].Err)
	assert.Contains(t, rollup.Entries[0].Err.Error(), `no statement parser registered for dialect "oracle"`)
}

// Deployments whose database types differ but share a grammar — vitess and
// mysql are both the MySQL dialect — compare normally: the dialect guard
// compares dialects, not raw type strings.
func TestRollupDeploymentDiffs_MySQLFamilyTypesShareDialect(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	mysqlDeployment := rollupDeployment("us", rollupAlterUsers(change))
	mysqlDeployment.DatabaseType = "mysql"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(change)),
		mysqlDeployment,
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.True(t, rollup.Clean)
	require.Len(t, rollup.Entries, 2)
	for _, e := range rollup.Entries {
		assert.Equal(t, DeploymentMatch, e.Class, "deployment %q", e.Deployment)
	}
}

// A deployment whose dialect differs from the primary target's cannot be
// compared meaningfully, so it classifies as errored and the rollup fails
// closed rather than judging one dialect's DDL under another's grammar.
func TestRollupDeploymentDiffs_MixedDialectBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
		rollupPostgresDeployment("us", rollupAlterUsers("ALTER TABLE users ADD COLUMN email varchar(255)")),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentMatch, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
	assert.Contains(t, rollup.Entries[1].Err.Error(), "change sets cannot be compared across dialects")
}

// The rollup enforces the producer contract positionally: a result whose
// deployments do not match the expected rollout order (wrong primary, wrong
// order, or a missing deployment) is rejected rather than risking a false clean.
func TestRollupDeploymentDiffs_ContractMismatchErrors(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(change)),
		rollupDeployment("au", rollupAlterUsers(change)),
	}

	t.Run("wrong primary", func(t *testing.T) {
		_, err := RollupDeploymentDiffs(diffs, rollupMemberList([2]string{"au", "au"}, [2]string{"eu", "eu"}), PlanMirrored)
		require.Error(t, err)
	})
	t.Run("missing member", func(t *testing.T) {
		_, err := RollupDeploymentDiffs(diffs, rollupMemberList([2]string{"eu", "eu"}, [2]string{"au", "au"}, [2]string{"us", "us"}), PlanMirrored)
		require.Error(t, err)
	})
	t.Run("extra diff", func(t *testing.T) {
		_, err := RollupDeploymentDiffs(diffs, rollupMemberList([2]string{"eu", "eu"}), PlanMirrored)
		require.Error(t, err)
	})
}

// Members of one deployment are distinguished by their target, so a result
// carrying the right deployments against the wrong targets is a contract
// mismatch rather than a silent pass. Without the target half of the member
// identity these two entries would be indistinguishable.
func TestRollupDeploymentDiffs_SameDeploymentDifferentTargets(t *testing.T) {
	change := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers(change)),
		rollupMember("cake", "orders-002", rollupAlterUsers(change)),
	}

	t.Run("matching members roll up clean", func(t *testing.T) {
		rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
		require.NoError(t, err)
		assert.True(t, rollup.Clean)
		require.Len(t, rollup.Entries, 2)
		assert.Equal(t, "orders-001", rollup.Entries[0].Target)
		assert.Equal(t, "orders-002", rollup.Entries[1].Target)
	})

	t.Run("swapped targets are a contract mismatch", func(t *testing.T) {
		_, err := RollupDeploymentDiffs(diffs, rollupMemberList([2]string{"cake", "orders-002"}, [2]string{"cake", "orders-001"}), PlanMirrored)
		require.Error(t, err)
		assert.ErrorContains(t, err, "cake/orders-001")
	})
}

// An environment whose members are distinct targets plans each one against its
// own live schema, so members that would run different changes are ordinary
// rather than drift. The rollup stays clean and every member classifies as
// planned — the same change sets under mirrored planning would block.
func TestRollupDeploymentDiffs_IndependentMembersDoNotBlockOnDifference(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers("ALTER TABLE users ADD COLUMN email VARCHAR(255)")),
		rollupMember("cake", "orders-002", rollupAlterUsers("ALTER TABLE users ADD COLUMN phone VARCHAR(32)")),
		rollupMember("cake", "orders-003"),
	}
	members := rollupMembers(diffs)

	independent, err := RollupDeploymentDiffs(diffs, members, PlanIndependent)
	require.NoError(t, err)
	assert.True(t, independent.Clean, "targets planned on their own do not drift against each other")
	require.Len(t, independent.Entries, 3)
	for i, entry := range independent.Entries {
		assert.Equal(t, DeploymentPlanned, entry.Class, "entry %d", i)
		assert.NoError(t, entry.Err, "entry %d", i)
	}

	mirrored, err := RollupDeploymentDiffs(diffs, members, PlanMirrored)
	require.NoError(t, err)
	assert.False(t, mirrored.Clean, "the same change sets are drift when members are expected to match")
	assert.Equal(t, DeploymentDiverged, mirrored.Entries[1].Class)
}

// Independent planning removes the comparison between members, not the
// requirement that each member be plannable: a member the producer could not
// diff still blocks the review closed.
func TestRollupDeploymentDiffs_IndependentMemberErrorBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers("ALTER TABLE users ADD COLUMN email VARCHAR(255)")),
		rollupMember("cake", "orders-002"),
	}
	diffs[1].Err = fmt.Errorf("target unreachable")

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentPlanned, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
	assert.Contains(t, rollup.Entries[1].Err.Error(), "target unreachable")
}

// A member whose change content will not parse under its own grammar has no
// usable plan, so it blocks even though nothing is compared against it.
func TestRollupDeploymentDiffs_IndependentUnparseableMemberBlocks(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers("ALTER TABLE users ADD COLUMN email VARCHAR(255)")),
		rollupMember("cake", "orders-002", rollupAlterUsers("this is not valid DDL at all")),
	}

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	assert.False(t, rollup.Clean)
	assert.Equal(t, DeploymentPlanned, rollup.Entries[0].Class)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	require.Error(t, rollup.Entries[1].Err)
	assert.Contains(t, rollup.Entries[1].Err.Error(), "not usable")
}

// Every member that classified carries the plan it would run and a key for it,
// so a reader can render the member's DDL and group members by the work they
// share. Members planning the same changes share the key; a member planning
// different work does not.
func TestRollupDeploymentDiffs_ClassifiedMembersCarryTheirPlan(t *testing.T) {
	email := "ALTER TABLE users ADD COLUMN email VARCHAR(255)"
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers(email)),
		rollupMember("cake", "orders-002", rollupAlterUsers(email)),
		rollupMember("cake", "orders-003", rollupAlterUsers("ALTER TABLE users ADD COLUMN phone VARCHAR(32)")),
	}

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 3)
	for i, entry := range rollup.Entries {
		assert.Equal(t, DeploymentPlanned, entry.Class, "entry %d", i)
		require.NotEmpty(t, entry.PlanFingerprint, "entry %d", i)
		require.Len(t, entry.ChangeSet.Changes, 1, "entry %d", i)
		assert.Equal(t, diffs[i].Changes[0].TableChanges[0].Ddl, entry.ChangeSet.Changes[0].TableChanges[0].Ddl, "entry %d", i)
	}
	assert.Equal(t, rollup.Entries[0].PlanFingerprint, rollup.Entries[1].PlanFingerprint,
		"members planning the same changes group together")
	assert.NotEqual(t, rollup.Entries[0].PlanFingerprint, rollup.Entries[2].PlanFingerprint,
		"a member planning different changes is its own group")
}

// A member already at the desired schema plans nothing, which is work of its own
// and keys to a group of its own: the members with nothing to run are rendered
// together, and never folded in with the members that would change a table.
func TestRollupDeploymentDiffs_MembersWithNothingToRunGroupTogether(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001", rollupAlterUsers("ALTER TABLE users ADD COLUMN email VARCHAR(255)")),
		rollupMember("cake", "orders-002"),
		rollupMember("cake", "orders-003"),
	}

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 3)
	assert.Equal(t, rollup.Entries[1].PlanFingerprint, rollup.Entries[2].PlanFingerprint)
	assert.NotEqual(t, rollup.Entries[0].PlanFingerprint, rollup.Entries[1].PlanFingerprint)
	assert.Empty(t, rollup.Entries[1].ChangeSet.Changes)
}

// Mirrored members carry their plans too, and a diverged member carries the plan
// it would actually run rather than the primary plan — the divergence is the
// difference between them, so rendering the primary plan against a diverged
// member would show work that member will not do.
func TestRollupDeploymentDiffs_DivergedMemberCarriesItsOwnPlan(t *testing.T) {
	reviewed := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diverged := "ALTER TABLE `users` ADD COLUMN `phone` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(reviewed)),
		rollupDeployment("au", rollupAlterUsers(diverged)),
	}

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 2)
	assert.Equal(t, DeploymentDiverged, rollup.Entries[1].Class)
	require.Len(t, rollup.Entries[1].ChangeSet.Changes, 1)
	assert.Equal(t, diverged, rollup.Entries[1].ChangeSet.Changes[0].TableChanges[0].Ddl)
	assert.NotEqual(t, rollup.Entries[0].PlanFingerprint, rollup.Entries[1].PlanFingerprint)
}

// A member that could not be planned has no plan to carry and no group to join,
// and keeps the cause it blocked on. Keying it would mean grouping it with
// members it was never compared against.
func TestRollupDeploymentDiffs_ErroredMemberCarriesNoPlan(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")),
		rollupDeployment("au"),
	}
	diffs[1].Err = fmt.Errorf("deployment unreachable")

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanMirrored)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 2)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	assert.Empty(t, rollup.Entries[1].PlanFingerprint)
	assert.Empty(t, rollup.Entries[1].ChangeSet.Changes)
	assert.ErrorContains(t, rollup.Entries[1].Err, "deployment unreachable")
}

// A member's plan is stored after the rollup has already classified and keyed
// it, so a storage failure reclassifies an entry that is by then carrying a
// change set and a grouping key. That plan describes work which will now never
// run — the member has no stored plan for an apply to dispatch — so the entry
// sheds it along with the classification. An entry that kept its key would be
// collected by a reader grouping on the raw value and rendered as a member
// agreeing on a plan it cannot run.
func TestPersistMemberPlans_StoreFailureLeavesTheMemberCarryingNoPlan(t *testing.T) {
	alter := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(alter)),
		rollupDeployment("au", rollupAlterUsers(alter)),
	}

	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 2)
	require.Equal(t, DeploymentPlanned, rollup.Entries[1].Class)
	require.NotEmpty(t, rollup.Entries[1].PlanFingerprint, "the member must be carrying a plan for the clearing to be worth asserting")
	require.True(t, rollup.Clean)

	// A null change is refused while the plan is being converted for storage,
	// which fails the store on its own without a storage that has to be made to
	// fail.
	diffs[1].Changes = []*ternv1.SchemaChange{nil}

	s := &Service{logger: slog.New(slog.DiscardHandler)}
	require.NoError(t, s.persistMemberPlans(t.Context(),
		PlanRequest{Database: "testdb", Environment: "production"}, PlanIndependent, "plan-primary", diffs, &rollup))

	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class)
	assert.Empty(t, rollup.Entries[1].PlanFingerprint)
	assert.Empty(t, rollup.Entries[1].ChangeSet.Changes)
	assert.Empty(t, rollup.Entries[1].PlanIdentifier)
	assert.False(t, rollup.Clean, "a member with no stored plan must block the review")
	assert.ErrorContains(t, rollup.Entries[1].Err, "store plan for rollout member")
}

// The primary runs the primary plan, which is already stored, so member plans
// are stored for every other member and the primary is left without an
// identifier of its own. Every member's plan here fails to store, so a store
// attempted for the primary would reclassify it as the second member is.
func TestPersistMemberPlans_StoresNoPlanForThePrimary(t *testing.T) {
	alter := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(alter)),
		rollupDeployment("au", rollupAlterUsers(alter)),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 2)
	require.Equal(t, DeploymentPlanned, rollup.Entries[0].Class)
	require.Equal(t, DeploymentPlanned, rollup.Entries[1].Class)

	for i := range diffs {
		diffs[i].Changes = []*ternv1.SchemaChange{nil}
	}

	s := &Service{logger: slog.New(slog.DiscardHandler)}
	require.NoError(t, s.persistMemberPlans(t.Context(),
		PlanRequest{Database: "testdb", Environment: "production"}, PlanIndependent, "plan-primary", diffs, &rollup))

	assert.Equal(t, DeploymentPlanned, rollup.Entries[0].Class, "no member plan is stored for the primary")
	assert.NoError(t, rollup.Entries[0].Err)
	assert.Empty(t, rollup.Entries[0].PlanIdentifier)
	assert.Equal(t, DeploymentErrored, rollup.Entries[1].Class, "the second member's store was attempted")
}

// The member contract is enforced whatever the planning: independent planning
// stops members being compared to each other, it does not stop a missing or
// misidentified member from failing the rollup closed.
func TestRollupDeploymentDiffs_IndependentEnforcesMemberContract(t *testing.T) {
	diffs := []DeploymentPlanDiff{
		rollupMember("cake", "orders-001"),
		rollupMember("cake", "orders-002"),
	}

	_, err := RollupDeploymentDiffs(diffs, rollupMemberList([2]string{"cake", "orders-002"}, [2]string{"cake", "orders-001"}), PlanIndependent)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cake/orders-002")
}

// Every classification the rollup can produce has to be recorded under its own
// metric label. RecordReviewDrift relabels one it does not recognize as
// "unknown", which is reserved for a coding gap — so a classification added
// here and not there turns a routine outcome into a permanent false gap signal,
// and nothing fails to say so. The walk stops on String()'s own out-of-range
// form, which covers whatever the enum holds rather than a list kept in step by
// hand.
func TestDeploymentClassificationsAreKnownToTheDriftMetric(t *testing.T) {
	var walked []string
	for c := DeploymentMatch; c.String() != fmt.Sprintf("unknown(%d)", int(c)); c++ {
		assert.True(t, metrics.KnownReviewDriftClassification(c.String()),
			"classification %q would be recorded as \"unknown\"", c.String())
		walked = append(walked, c.String())
	}
	// Naming them pins the walk itself: a String() that stopped early would
	// otherwise pass by covering nothing.
	assert.Equal(t, []string{"match", "diverged", "errored", "planned"}, walked)
}

// A planner can record the blocked verdict in any case. The rollup counts it
// the way apply admission and the plan comment's per-target disclosure read it,
// so a target whose apply is refused never folds as quiet.
func TestCountBlockedChanges_ReadsTheVerdictInAnyCase(t *testing.T) {
	cs := tern.ChangeSet{Changes: []*ternv1.SchemaChange{{
		Namespace: "testapp",
		TableChanges: []*ternv1.TableChange{
			{Namespace: "testapp", TableName: "users", ExecutionMode: "BLOCKED"},
			{Namespace: "testapp", TableName: "orders", ExecutionMode: engine.ExecutionModeBlocked},
			{Namespace: "testapp", TableName: "refunds", ExecutionMode: engine.ExecutionModeDirect},
		},
	}}}

	assert.Equal(t, 2, countBlockedChanges(cs))
}

// A plan whose caller has left stores no member plans: every store would fail
// on the same ended context and log an error per member. It fails once, and
// the caller reports the stop.
func TestPersistMemberPlans_StoppedPlanStoresNothing(t *testing.T) {
	alter := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	diffs := []DeploymentPlanDiff{
		rollupDeployment("eu", rollupAlterUsers(alter)),
		rollupDeployment("au", rollupAlterUsers(alter)),
	}
	rollup, err := RollupDeploymentDiffs(diffs, rollupMembers(diffs), PlanIndependent)
	require.NoError(t, err)
	require.Len(t, rollup.Entries, 2)
	require.Equal(t, DeploymentPlanned, rollup.Entries[1].Class)

	ctx, leave := context.WithCancel(t.Context())
	leave()
	logs := &levelRecorder{}
	s := &Service{logger: slog.New(logs)}
	err = s.persistMemberPlans(ctx,
		PlanRequest{Database: "testdb", Environment: "production"}, PlanIndependent, "plan-primary", diffs, &rollup)
	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "persist member plans for testdb/production stopped before rollout member au")
	assert.Empty(t, rollup.Entries[1].PlanIdentifier, "no member plan is stored once the plan has stopped")
	assert.Empty(t, logs.atOrAbove(slog.LevelWarn))
}
