package api

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

func runningApply(applyState string) *storage.Apply {
	return &storage.Apply{
		ID: 3, ApplyIdentifier: "apply-running", Database: "payments", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", Deployment: DefaultDeployment, State: applyState,
	}
}

func planRunningApplyFixture(applies *recentApplyStore) (*Service, PlanRequest, *apitypes.PlanResponse) {
	svc := dropTablesService(&capturingPlanStore{}, applies, nil, &mockTernClient{})
	req := PlanRequest{Database: "payments", Environment: "staging", Type: storage.DatabaseTypeMySQL}
	resp := &apitypes.PlanResponse{PlanID: "plan-new", Deployment: DefaultDeployment, Target: "payments-staging-target"}
	return svc, req, resp
}

// While an apply holds the database, the plan names it with its state. The
// holder is read as the status list reads active applies, so a plan of the
// whole rollout asks about the database and environment, and a plan narrowed
// to one member asks about that member's deployment.
func TestPlanRunningApplyNamesTheHolder(t *testing.T) {
	applies := &recentApplyStore{applies: []*storage.Apply{runningApply(state.Apply.Running)}}
	svc, req, resp := planRunningApplyFixture(applies)

	running := svc.planRunningApply(t.Context(), req, resp)

	require.NotNil(t, running)
	assert.Equal(t, "apply-running", running.ApplyID)
	assert.Equal(t, state.Apply.Running, running.State)
	require.Len(t, applies.filters, 1)
	assert.True(t, applies.filters[0].ActiveOnly, "only an apply that has not ended holds the database")
	assert.Equal(t, "payments", applies.filters[0].Database)
	assert.Equal(t, "staging", applies.filters[0].Environment)
	assert.Empty(t, applies.filters[0].Deployment, "a plan of the whole rollout asks about the whole database")

	resp.NarrowedTo = DefaultDeployment + "/payments-staging-target"
	require.NotNil(t, svc.planRunningApply(t.Context(), req, resp))
	require.Len(t, applies.filters, 2)
	assert.Equal(t, DefaultDeployment, applies.filters[1].Deployment, "a narrowed plan asks about its member's deployment")
}

// A database no apply holds has nothing to name, an apply on another database
// type is not the holder, and a read that fails leaves the plan without the
// notice instead of failing it: an apply of the plan is refused regardless.
func TestPlanRunningApplyNamesNothingWithoutAHolder(t *testing.T) {
	otherType := runningApply(state.Apply.Running)
	otherType.DatabaseType = storage.DatabaseTypePostgres
	for name, applies := range map[string]*recentApplyStore{
		"no active apply":                     {},
		"an active apply of another database": {applies: []*storage.Apply{otherType}},
		"the read fails":                      {err: errors.New("connection refused")},
	} {
		t.Run(name, func(t *testing.T) {
			svc, req, resp := planRunningApplyFixture(applies)

			assert.Nil(t, svc.planRunningApply(t.Context(), req, resp))
		})
	}
}

// The invalid-index rebuild note is dropped from every change of a plan that
// names a running apply, the apply's own build of the index reading as
// invalid, and stays on a plan that names none. Other notes stay.
func TestAnnotatePlanRunningApplyDropsInvalidIndexRebuildNotes(t *testing.T) {
	const keep = "Takes a lock on the table."
	rebuild := engine.InvalidIndexRebuildNoteHeading("public.dq_w_idx") + "\nOnce no build is running on it, the apply drops the invalid copy and builds it again."
	change := func() *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{TableName: "dq", Notes: []string{rebuild, keep}}
	}
	namespaced := func() []*apitypes.SchemaChangeResponse {
		return []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{change()}}}
	}
	sharded := func(shard string) []*apitypes.ShardPlanResponse {
		return []*apitypes.ShardPlanResponse{{Shard: shard, Changes: []*apitypes.TableChangeResponse{change()}}}
	}
	plan := func() *apitypes.PlanResponse {
		return &apitypes.PlanResponse{
			PlanID: "plan-new", Deployment: DefaultDeployment, Target: "payments-staging-target",
			Changes: namespaced(), Shards: sharded("-80"),
			Rollout: &apitypes.PlanRolloutResponse{Groups: []*apitypes.PlanMemberGroupResponse{{Changes: namespaced(), Shards: sharded("80-")}}},
		}
	}
	notesOf := func(resp *apitypes.PlanResponse) [][]string {
		group := resp.Rollout.Groups[0]
		return [][]string{
			resp.Changes[0].TableChanges[0].Notes, resp.Shards[0].Changes[0].Notes,
			group.Changes[0].TableChanges[0].Notes, group.Shards[0].Changes[0].Notes,
		}
	}
	annotate := func(applies *recentApplyStore) *apitypes.PlanResponse {
		svc, req, _ := planRunningApplyFixture(applies)
		resp := plan()
		svc.AnnotatePlanRunningApply(t.Context(), req, resp)
		return resp
	}

	resp := annotate(&recentApplyStore{applies: []*storage.Apply{runningApply(state.Apply.Running)}})
	require.NotNil(t, resp.RunningApply)
	for _, notes := range notesOf(resp) {
		assert.Equal(t, []string{keep}, notes)
	}

	resp = annotate(&recentApplyStore{})
	assert.Nil(t, resp.RunningApply)
	for _, notes := range notesOf(resp) {
		assert.Equal(t, []string{rebuild, keep}, notes)
	}
}

// A rollup the comment draws the other deployments' plans from carries no
// invalid-index rebuild note on any member, namespace or shard change, while the
// messages it was built from keep theirs.
func TestPlanRollupWithoutInvalidIndexRebuildNotes(t *testing.T) {
	const keep = "Takes a lock on the table."
	rebuild := engine.InvalidIndexRebuildNoteHeading("public.dq_w_idx") + "\nOnce no build is running on it, the apply drops the invalid copy and builds it again."
	changes := []*ternv1.SchemaChange{{Namespace: "public", TableChanges: []*ternv1.TableChange{{TableName: "dq", Notes: []string{rebuild, keep}}}}}
	shards := []*ternv1.ShardPlan{{Namespace: "public", Shard: "-80", Changes: []*ternv1.TableChange{{TableName: "dq", Notes: []string{rebuild}}}}}
	rollup := PlanRollup{Entries: []DeploymentRollupEntry{{Deployment: "primary", ChangeSet: tern.ChangeSet{Changes: changes, Shards: shards}}}}

	cleared := rollup.WithoutInvalidIndexRebuildNotes()

	cs := cleared.Entries[0].ChangeSet
	assert.Equal(t, []string{keep}, cs.Changes[0].TableChanges[0].Notes)
	assert.Empty(t, cs.Shards[0].Changes[0].Notes)
	assert.Equal(t, []string{rebuild, keep}, changes[0].TableChanges[0].Notes)
	assert.Equal(t, []string{rebuild}, shards[0].Changes[0].Notes)
}
