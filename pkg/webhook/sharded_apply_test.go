package webhook

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A sharded apply comment renders the attribution from the username, not the raw
// structured caller (which produced a malformed "@github:morgo@…#…" line).
func TestFormatApplyStatusComment_ShardedAttributionFromCaller(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running,
		Caller: "github:morgo@block/example#11890",
	}
	var ops []*storage.ApplyOperation
	var tasks []*storage.Task
	for i, shard := range []string{"-80", "80-"} {
		oid := int64(i + 1)
		ops = append(ops, &storage.ApplyOperation{ID: oid, ApplyID: 1, Deployment: "cake", OperationKey: "cdb_resolute_sharded/" + shard + "/mutes", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt})
		tasks = append(tasks, &storage.Task{ID: oid, ApplyID: 1, ApplyOperationID: &oid, Namespace: "cdb_resolute_sharded", TableName: "mutes", Shard: shard, DDL: "ALTER TABLE `mutes` ADD INDEX a"})
	}

	out := formatApplyStatusComment(apply, ops, false, tasks, nil, nil, nil, "", "", nil, 0, 0)

	assert.Contains(t, out, "by @morgo at", "attribution shows the clean username")
	assert.NotContains(t, out, "github:", "the raw structured caller is not rendered")
}

func TestIsShardedApply(t *testing.T) {
	shardOp := func(shard string) *storage.ApplyOperation {
		return &storage.ApplyOperation{Deployment: "cake", OperationKey: "ks/" + shard + "/mutes"}
	}
	finalizer := &storage.ApplyOperation{Deployment: "cake", OperationKey: "ks/group_finalizer"}

	assert.True(t, isShardedApply([]*storage.ApplyOperation{shardOp("-40"), shardOp("80-"), finalizer}),
		"shard work + finalizer in one deployment is sharded")
	assert.False(t, isShardedApply([]*storage.ApplyOperation{finalizer}), "a finalizer alone has no shard work")
	assert.False(t, isShardedApply([]*storage.ApplyOperation{
		{Deployment: "cake", OperationKey: ""}, {Deployment: "eu", OperationKey: ""},
	}), "empty keys are a non-sharded multi-deployment apply")
	assert.False(t, isShardedApply([]*storage.ApplyOperation{
		{Deployment: "cake", OperationKey: "ks/-40/mutes"}, {Deployment: "eu", OperationKey: "ks/80-/mutes"},
	}), "shards spanning deployments fall back to the deployment layout")
	assert.True(t, isShardedApply([]*storage.ApplyOperation{
		{Deployment: "cake", OperationKey: "ks1/-40/mutes"}, {Deployment: "cake", OperationKey: "ks2/-40/mutes"},
	}), "shard work across multiple keyspaces in one deployment is sharded")
}

// The failed sharded apply must render the shard-unit layout AND surface the
// failed shard's error — the bug was that the deployment-keyed layout collided
// per-shard details and dropped the error.
func TestFormatApplyStatusComment_ShardedFailedSurfacesError(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	started := time.Unix(1700000000, 0).UTC()
	apply := &storage.Apply{
		ApplyIdentifier: "apply-f5701ad9", Database: "cdb_resolute", Environment: "staging",
		State: state.Apply.Failed, Caller: "morgo", StartedAt: &started,
	}
	op := func(id int64, shard, opState, errMsg string) *storage.ApplyOperation {
		return &storage.ApplyOperation{
			ID: id, ApplyID: 1, Deployment: "cake",
			OperationKey: "cdb_resolute_sharded/" + shard + "/mutes",
			State:        opState, ErrorMessage: errMsg,
			CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
		}
	}
	// Resolved order: the failed shard first, so the rest derive as halted by it.
	ops := []*storage.ApplyOperation{
		op(1, "-40", state.ApplyOperation.Failed, failErr),
		op(2, "40-80", state.ApplyOperation.Pending, ""),
		op(3, "80-c0", state.ApplyOperation.Pending, ""),
		op(4, "c0-", state.ApplyOperation.Pending, ""),
	}
	task := func(id int64, opID int64, shard string) *storage.Task {
		oid := opID
		return &storage.Task{
			ID: id, ApplyID: 1, ApplyOperationID: &oid, Shard: shard,
			Namespace: "cdb_resolute_sharded", TableName: "mutes",
			DDL: "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`);",
		}
	}
	tasks := []*storage.Task{task(1, 1, "-40"), task(2, 2, "40-80"), task(3, 3, "80-c0"), task(4, 4, "c0-")}

	out := formatApplyStatusComment(apply, ops, false, tasks, nil, nil, nil, "", "", nil, 0, 0)

	assert.Contains(t, out, "## Schema Change Status", "uses the stable in-place status headline")
	assert.Contains(t, out, "**Shards**:", "counts shards, not deployments")
	assert.NotContains(t, out, "**Deployments**:", "must not use the deployment-unit layout")
	assert.Contains(t, out, failErr, "the failed shard's error is surfaced (the bug fix)")
	assert.Contains(t, out, "First failure:", "the failure is lifted to the top")
	for _, shard := range []string{"-40", "40-80", "80-c0", "c0-"} {
		assert.Contains(t, out, "`"+shard+"`", "shard %s is shown", shard)
	}
}

// A remote failure records the error on the operation's task, and the operator
// may not stamp it onto the operation row. The apply comment must still surface
// it (falling back to the task error) rather than going silent — the gap that
// forced digging through Datadog.
func TestFormatApplyStatusComment_ShardedFailureFallsBackToTaskError(t *testing.T) {
	const gotZero = "strata work operation expected exactly one target shard, got 0"
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Failed}
	op := &storage.ApplyOperation{
		ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "cdb_resolute_sharded/-40/mutes",
		State: state.ApplyOperation.Failed, ErrorMessage: "", // operation row carries no error
		CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
	}
	oid := int64(1)
	tasks := []*storage.Task{{ID: 1, ApplyID: 1, ApplyOperationID: &oid, Namespace: "cdb_resolute_sharded", TableName: "mutes", Shard: "-40", DDL: "ALTER ...", ErrorMessage: gotZero}}

	out := formatApplyStatusComment(apply, []*storage.ApplyOperation{op}, false, tasks, nil, nil, nil, "", "", nil, 0, 0)

	assert.Contains(t, out, gotZero, "the task error is surfaced when the operation row has none")
}

// A divergent sharded apply groups shards by change signature and keeps each
// table's DDL once; the keyspace and cells come from the operation keys/tasks.
func TestBuildShardedApplyData_DivergentGroupsByTable(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}
	mk := func(id int64, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: state.ApplyOperation.Pending, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "ks/-40/mutes"),
		mk(2, "ks/40-80/mutes"),
		mk(3, "ks/40-80/blocks"), // 40-80 diverges: it also changes blocks
	}
	tk := func(id, opID int64, table string) *storage.Task {
		oid := opID
		return &storage.Task{ID: id, ApplyID: 1, ApplyOperationID: &oid, Namespace: "ks", TableName: table, DDL: "ALTER `" + table + "`"}
	}
	tasks := []*storage.Task{tk(1, 1, "mutes"), tk(2, 2, "mutes"), tk(3, 3, "blocks")}

	data := buildShardedApplyData(apply, ops, false, tasks, nil, "")

	require.Len(t, data.Keyspaces, 1)
	ks := data.Keyspaces[0]
	assert.Equal(t, "ks", ks.Keyspace)
	require.Len(t, ks.Cells, 3)
	require.Len(t, ks.Shards, 2, "two distinct shards, each shown once")
	assert.Equal(t, "-40", ks.Shards[0].Shard)
	assert.Equal(t, "40-80", ks.Shards[1].Shard)
}

// Defensive: in practice a (shard, table) operation has a single task — multiple
// statements for one table are combined into one ALTER upstream — but if more
// than one task ever shows up, every non-empty DDL is joined in deterministic id
// order rather than dropping all but the first.
func TestBuildShardedApplyData_JoinsMultiTaskDDL(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}
	op := &storage.ApplyOperation{ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "ks/-40/mutes", State: state.ApplyOperation.Pending, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	oid := int64(1)
	tasks := []*storage.Task{
		{ID: 1, ApplyID: 1, ApplyOperationID: &oid, Namespace: "ks", TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX a"},
		{ID: 2, ApplyID: 1, ApplyOperationID: &oid, Namespace: "ks", TableName: "mutes", DDL: ""}, // empty is skipped
		{ID: 3, ApplyID: 1, ApplyOperationID: &oid, Namespace: "ks", TableName: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX b"},
	}

	data := buildShardedApplyData(apply, []*storage.ApplyOperation{op}, false, tasks, nil, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Cells, 1)
	assert.Equal(t, []string{"ALTER TABLE `mutes` ADD INDEX a", "ALTER TABLE `mutes` ADD INDEX b"}, data.Keyspaces[0].Cells[0].Statements,
		"all non-empty task DDLs are kept in order")
}

// A sharded apply's finalizer operations are its keyspace VSchema changes:
// each one surfaces as a VSchema change whose keyspace comes from the
// operation key, whose display status tracks the operation state, and whose
// diff comes from the stored plan's per-namespace diffs, so the PR comment
// shows the finalizer's progress — and the approved change — alongside the
// shard rollout.
func TestBuildShardedApplyData_FinalizerBecomesVSchemaChange(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "ks/-40/mutes", state.ApplyOperation.Completed),
		mk(2, "ks/80-/mutes", state.ApplyOperation.Completed),
		mk(3, "ks/group_finalizer", state.ApplyOperation.Running),
	}

	data := buildShardedApplyData(apply, ops, false, nil, &shardedPlanView{vschemaDiffs: map[string]string{"ks": "+ vindex hash"}}, "")

	require.Len(t, data.VSchemaChanges, 1)
	assert.Equal(t, "ks", data.VSchemaChanges[0].Namespace)
	assert.Equal(t, "applying", data.VSchemaChanges[0].Status)
	assert.Equal(t, "+ vindex hash", data.VSchemaChanges[0].Diff, "the stored plan's diff rides on the keyspace's entry")
	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Shards, 2, "the finalizer is not a shard row")

	data = buildShardedApplyData(apply, ops, false, nil, nil, "")
	require.Len(t, data.VSchemaChanges, 1)
	assert.Empty(t, data.VSchemaChanges[0].Diff, "a stored plan without diffs renders the status-only entry")
}

// A sharded apply adds refunds to commerce, whose engine asked to finalize the
// keyspace once the table exists, with no VSchema change in the plan. That
// finalize is an engine step with nothing for the operator to review, so it is
// not listed as a VSchema change the plan never carried. payments, which does
// change its VSchema, still renders as one.
func TestBuildShardedApplyData_FinalizeOnlyKeyspaceIsNotAVSchemaChange(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.Running}
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "commerce/-80/refunds", state.ApplyOperation.Completed),
		mk(2, "commerce/80-/refunds", state.ApplyOperation.Completed),
		mk(3, "commerce/group_finalizer", state.ApplyOperation.Running),
		mk(4, "payments/group_finalizer", state.ApplyOperation.Pending),
	}
	view := &shardedPlanView{finalizeOnly: map[string]bool{"commerce": true}}

	data := buildShardedApplyData(apply, ops, false, nil, view, "")

	require.Len(t, data.VSchemaChanges, 1)
	assert.Equal(t, "payments", data.VSchemaChanges[0].Namespace)
	body := templates.RenderShardedApplyComment(data)
	assert.Contains(t, body, "### VSchema\n\n**`payments`**: Pending\n")
	assert.NotContains(t, body, "### Finalize", "a keyspace's finalize is not listed as its own step")

	apply.State = state.Apply.Completed
	for _, op := range ops {
		op.State = state.ApplyOperation.Completed
	}
	summary := templates.RenderShardedApplySummaryComment(buildShardedApplyData(apply, ops, false, nil, view, ""))
	assert.Contains(t, summary, "### VSchema\n\n**`payments`**: Applied\n")
	assert.NotContains(t, summary, "### Finalize", "a keyspace's finalize is not listed as its own step")
}

// A sharded apply copies refunds onto both of commerce's shards, then its
// engine's finalize of the keyspace fails and the apply fails. The finalize is
// not listed on its own, so the status comment and the summary both name the
// keyspace in the failure callout, whatever the finalize error says: with its
// error, with no error at all, and alongside an apply-level error that differs
// from it.
func TestShardedCommentsNameAFailedFinalize(t *testing.T) {
	const finalizeErr = "publish routing rules: target is read-only"
	const named = "\n> ❌ **Failure:** finalizing keyspace <code>commerce</code>"
	mk := func(id int64, key, opState, errMsg string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, ErrorMessage: errMsg, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	for _, tc := range []struct {
		name, applyErr, finalizerErr string
		want                         []string
	}{
		{name: "finalize error", finalizerErr: finalizeErr, want: []string{named + " — " + finalizeErr + "\n"}},
		{name: "no error text", want: []string{named + "\n"}},
		{
			name: "apply error differs", applyErr: "apply deadline exceeded", finalizerErr: finalizeErr,
			want: []string{named + " — " + finalizeErr + "\n", "\n> ❌ **Failure:** apply deadline exceeded\n"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.Failed, ErrorMessage: tc.applyErr}
			ops := []*storage.ApplyOperation{
				mk(1, "commerce/-80/refunds", state.ApplyOperation.Completed, ""),
				mk(2, "commerce/80-/refunds", state.ApplyOperation.Completed, ""),
				mk(3, "commerce/group_finalizer", state.ApplyOperation.Failed, tc.finalizerErr),
			}
			data := buildShardedApplyData(apply, ops, false, nil, finalizesOnly("commerce"), "")
			status := templates.RenderShardedApplyComment(data)
			summary := templates.RenderShardedApplySummaryComment(data)
			for _, want := range tc.want {
				assert.Equal(t, 1, strings.Count(status, want), "status comment:\n%s", status)
				assert.Equal(t, 1, strings.Count(summary, want), "summary comment:\n%s", summary)
			}
			assert.NotContains(t, summary, "**Failure:** "+finalizeErr, "the finalize error appears once, under its keyspace")
		})
	}
}

// A sharded apply spans two keyspaces. commerce's shards finish and its
// finalize fails, while payments still copies, so the apply keeps running.
// The finalize is not listed on its own, so the status comment's failure
// callout names the keyspace and its error before the apply settles; a
// finalize that SchemaBot is still retrying reads as an attention, not a
// failure.
func TestShardedStatusCommentNamesAFailedFinalizeWhileOtherKeyspacesRun(t *testing.T) {
	const finalizeErr = "apply VSchema for commerce: keyspace not found"
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.RunningDegraded}
	mk := func(id int64, key, opState, errMsg string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, ErrorMessage: errMsg, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	for _, tc := range []struct {
		name, finalizerState, glyph string
	}{
		{"failed", state.ApplyOperation.Failed, "❌"},
		{"retrying", state.ApplyOperation.FailedRetryable, "⚠️"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				mk(1, "commerce/-80/refunds", state.ApplyOperation.Completed, ""),
				mk(2, "commerce/80-/refunds", state.ApplyOperation.Completed, ""),
				mk(3, "commerce/group_finalizer", tc.finalizerState, finalizeErr),
				mk(4, "payments/-/ledger", state.ApplyOperation.Running, ""),
			}
			data := buildShardedApplyData(apply, ops, false, nil, finalizesOnly("commerce"), "")

			assert.Contains(t, templates.RenderShardedApplyComment(data),
				"\n> "+tc.glyph+" **Failure:** finalizing keyspace <code>commerce</code> — "+finalizeErr+"\n")
		})
	}
}

// stubPlanStorage serves one stored plan (or a load error) for resolver tests.
// Every store other than Plans() panics if touched, so a test that must not
// read storage can pass a zero-valued stub and rely on the panic.
type stubPlanStorage struct {
	storage.Storage
	plan *storage.Plan
	err  error
}

func (s *stubPlanStorage) Plans() storage.PlanStore {
	return &stubPlanStore{plan: s.plan, err: s.err}
}

type stubPlanStore struct {
	storage.PlanStore
	plan *storage.Plan
	err  error
}

func (s *stubPlanStore) GetByID(_ context.Context, _ int64) (*storage.Plan, error) {
	return s.plan, s.err
}

// The sharded comment's VSchema diffs come from the stored plan: the resolver
// reads each namespace's persisted diff so the comment shows the change the
// operator approved at plan time, and the namespaces finalized without a
// VSchema change. Degraded storage (a load error or a missing plan row) must
// render the comment without either rather than blocking it, older stored
// plans without diffs contribute none, and an apply that does not render a
// sharded layout must not read storage at all. Each table's planned size is
// read too, so a sharded apply without a finalizer still reads the plan.
func TestResolveShardedPlanView(t *testing.T) {
	shardOp := &storage.ApplyOperation{OperationKey: "ks/-40/mutes"}
	finalizerOp := &storage.ApplyOperation{OperationKey: "ks/group_finalizer"}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", PlanID: 7}
	ops := []*storage.ApplyOperation{shardOp, finalizerOp}

	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"ks":    {Metadata: map[string]string{storage.PlanMetadataVSchemaChanged: "true", storage.PlanMetadataVSchemaDiff: "+ vindex hash"}},
		"other": {Metadata: map[string]string{storage.PlanMetadataVSchemaChanged: "true"}},
		"both": {
			Metadata:  map[string]string{storage.PlanMetadataVSchemaChanged: "true"},
			Artifacts: map[string]string{storage.VSchemaArtifactName: `{"tables":{}}`},
			Finalize:  true,
		},
		"pay": {Finalize: true, Tables: []storage.TableChange{
			{Table: "mutes", EstimatedBytes: new(int64(23_400_000_000)), ShardCount: 4},
			{Table: "outcomes"},
		}},
	}}
	view := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: plan}, apply, ops)
	require.NotNil(t, view)
	assert.Equal(t, map[string]string{"ks": "+ vindex hash"}, view.vschemaDiffs,
		"only namespaces with a persisted diff contribute")
	assert.Equal(t, map[string]bool{"pay": true}, view.finalizeOnly,
		"only a namespace finalized without a VSchema change is finalize-only")
	bytes, shards := view.plannedSize("pay", "mutes")
	require.NotNil(t, bytes)
	assert.Equal(t, int64(23_400_000_000), *bytes)
	assert.Equal(t, 4, shards, "the size carries the plan's shard count")
	bytes, _ = view.plannedSize("pay", "outcomes")
	assert.Nil(t, bytes, "a table without an estimate has no size")
	bytes, _ = view.plannedSize("ks", "mutes")
	assert.Nil(t, bytes, "sizes are keyed by namespace")

	assert.Nil(t, resolveShardedPlanView(t.Context(), &stubPlanStorage{err: errors.New("storage down")}, apply, ops),
		"a plan load failure degrades to no diffs")
	assert.Nil(t, resolveShardedPlanView(t.Context(), &stubPlanStorage{}, apply, ops),
		"a missing plan row degrades to no diffs")
	empty := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: &storage.Plan{}}, apply, ops)
	assert.Empty(t, empty.vschemaDiff("ks"), "a stored plan without diff metadata contributes no diffs")

	// A sharded apply without a finalizer still reads the plan for its
	// tables' sizes.
	shardOnly := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: plan}, apply, []*storage.ApplyOperation{shardOp})
	require.NotNil(t, shardOnly)
	bytes, _ = shardOnly.plannedSize("pay", "mutes")
	assert.NotNil(t, bytes)

	// A shape that is not the sharded layout — here a two-deployment apply —
	// discards the diffs downstream, so the resolver must not pay the
	// stored-plan read for it: the nil Storage would panic on any read.
	multiDeployment := []*storage.ApplyOperation{
		{OperationKey: "ks/-40/mutes", Deployment: "cake"},
		{OperationKey: "ks/group_finalizer", Deployment: "ski"},
	}
	assert.Nil(t, resolveShardedPlanView(t.Context(), nil, apply, multiDeployment))
}

// The stored-plan diff must reach a real PR comment through the production
// observer path: the observer resolves the diffs from storage and threads
// them into the comment body, so a sharded apply's progress comment shows the
// change the operator approved at plan time.
func TestCommentObserverResolvedDiffReachesShardedComment(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running, PlanID: 7}
	mk := func(id int64, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{mk(1, "ks/-40/mutes"), mk(2, "ks/80-/mutes"), mk(3, "ks/group_finalizer")}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"ks": {Metadata: map[string]string{storage.PlanMetadataVSchemaChanged: "true", storage.PlanMetadataVSchemaDiff: "+ vindex hash"}},
	}}

	o := &CommentObserver{stor: &stubPlanStorage{plan: plan}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	body := formatApplyStatusComment(apply, ops, false, nil, nil, nil, o.resolveShardedPlan(apply, ops), "", "", nil, 0, 0)

	assert.Contains(t, body, "#### Keyspace `ks`")
	assert.Contains(t, body, "**VSchema**: Applying...")
	assert.Contains(t, body, "```diff\n+ vindex hash\n```",
		"the stored plan's diff renders in the observer-built comment body")
}

// A finalizer failure is operation-scoped: it does not write the parent
// apply's error. When the apply row carries no cause of its own, the failed
// finalizer's error stands in so the failure callout still names the cause —
// but an apply-level error, when present, wins.
func TestBuildShardedApplyData_FailedFinalizerErrorFallsBack(t *testing.T) {
	mk := func(id int64, key, opState, errMsg string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, ErrorMessage: errMsg, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "ks/-40/mutes", state.ApplyOperation.Completed, ""),
		mk(2, "ks/group_finalizer", state.ApplyOperation.Failed, "finalize vschema: apply vschema to keyspace: context deadline exceeded"),
	}

	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Failed}
	data := buildShardedApplyData(apply, ops, false, nil, nil, "")
	assert.Equal(t, "finalize vschema: apply vschema to keyspace: context deadline exceeded", data.ErrorMessage,
		"the failed finalizer's error stands in when the apply row carries none")
	require.Len(t, data.VSchemaChanges, 1)
	assert.Equal(t, "failed", data.VSchemaChanges[0].Status)

	apply.ErrorMessage = "apply-level cause"
	data = buildShardedApplyData(apply, ops, false, nil, nil, "")
	assert.Equal(t, "apply-level cause", data.ErrorMessage, "the apply row's own error wins when present")
}

// An auto-retrying finalizer carries an operator-facing error just like a
// terminal failure: it renders as failed with its error surfaced, so the
// operator sees the cause while the retry is still in flight.
func TestBuildShardedApplyData_RetryingFinalizerSurfacesError(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "ks/-40/mutes", State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{ID: 2, ApplyID: 1, Deployment: "cake", OperationKey: "ks/group_finalizer", State: state.ApplyOperation.FailedRetryable, ErrorMessage: "finalize vschema: transient topo error", CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")
	require.Len(t, data.VSchemaChanges, 1)
	assert.Equal(t, "failed", data.VSchemaChanges[0].Status)
	assert.Equal(t, "finalize vschema: transient topo error", data.ErrorMessage)
}

// A finalizer that failed, retried, and completed keeps its last error on the
// operation row; a completed finalizer's stale error must not become the
// apply's failure callout.
func TestBuildShardedApplyData_CompletedFinalizerStaleErrorIgnored(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "ks/-40/mutes", State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{ID: 2, ApplyID: 1, Deployment: "cake", OperationKey: "ks/group_finalizer", State: state.ApplyOperation.Completed, ErrorMessage: "finalize vschema: transient topo error", CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Completed}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")
	require.Len(t, data.VSchemaChanges, 1)
	assert.Equal(t, "applied", data.VSchemaChanges[0].Status)
	assert.Empty(t, data.ErrorMessage, "a completed finalizer's stale error is not a failure cause")
}

// When more than one finalizer failed, the surfaced cause is the first failed
// finalizer's error in operation order — deterministic across comment edits,
// never flipping between causes from one render to the next.
func TestBuildShardedApplyData_FirstFailedFinalizerErrorWins(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "ks_a/group_finalizer", State: state.ApplyOperation.Failed, ErrorMessage: "finalize ks_a: first cause", CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{ID: 2, ApplyID: 1, Deployment: "cake", OperationKey: "ks_b/group_finalizer", State: state.ApplyOperation.Failed, ErrorMessage: "finalize ks_b: second cause", CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Failed}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")
	assert.Equal(t, "finalize ks_a: first cause", data.ErrorMessage)
}

// A Strata apply that fans out across several keyspaces of one deployment —
// unsharded siblings contribute a single "-" shard each — renders the sharded
// layout with one section per keyspace, so the operator reads the rollout by
// keyspace rather than a flat per-operation list keyed by the deployment name.
func TestFormatApplyStatusComment_MultiKeyspaceRendersKeyspaceSections(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_contacts", Environment: "staging", State: state.Apply.Running, Caller: "morgo"}
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "contacts/-/entries", state.ApplyOperation.Completed),
		mk(2, "contacts_lookup/-/entries_lookup", state.ApplyOperation.Running),
		mk(3, "contacts_sharded/-40/entries_index", state.ApplyOperation.Pending),
		mk(4, "contacts_sharded/40-/entries_index", state.ApplyOperation.Pending),
		mk(5, "contacts_sharded/group_finalizer", state.ApplyOperation.Pending),
	}

	out := formatApplyStatusComment(apply, ops, false, nil, nil, nil, nil, "", "", nil, 0, 0)

	assert.NotContains(t, out, "**Deployments**:", "must not fall back to the deployment-unit layout")
	assert.Contains(t, out, "#### Keyspace `contacts`")
	assert.Contains(t, out, "#### Keyspace `contacts_lookup`")
	assert.Contains(t, out, "#### Keyspace `contacts_sharded`")
	assert.Contains(t, out, "**Shards**:", "the histogram spans every keyspace's shards")
	assert.Contains(t, out, "**Status**: In Progress — 1 of 4 changes applied",
		"three table units plus the VSchema update make four changes, one landed")
	assert.Contains(t, out, "**`entries`**: ✅ Complete", "each keyspace section renders its tables")
	assert.Contains(t, out, "**`entries_lookup`**: 🔄 Row copy in progress")
	assert.Contains(t, out, "**`entries_index`**: ⏳ Queued")
	assert.NotContains(t, out, "| Shard | Status |", "healthy uniform keyspaces render no per-shard tables")
	assert.Contains(t, out, "**`entries_index`**: ⏳ Queued\n\n**VSchema**: Pending",
		"the finalizer renders as its keyspace's VSchema line, not as a shard")
}

// eightShards are the shards of a keyspace split eight ways.
var eightShards = []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}

// The shards of one target copy in parallel, and only the apply's driver cap
// holds the rest back, so the PR comment counts the shards still to start as
// queued, as the CLI does, rather than as waiting for the first shard.
func TestBuildShardedApplyData_CountsShardsTheDriverCapHoldsBackAsQueued(t *testing.T) {
	ops := make([]*storage.ApplyOperation, 0, len(eightShards))
	for i, shard := range eightShards {
		opState := state.ApplyOperation.Pending
		if i < 2 {
			opState = state.ApplyOperation.Running
		}
		ops = append(ops, &storage.ApplyOperation{
			ID: int64(i + 1), ApplyID: 1, Deployment: "default", OperationKey: "commerce/" + shard + "/orders",
			State: opState, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt,
		})
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "commerce", Environment: "staging", State: state.Apply.Running}

	out := templates.RenderShardedApplyComment(buildShardedApplyData(apply, ops, false, nil, nil, ""))

	assert.Contains(t, out, "**Shards**: 2 running table copy, 6 queued")
	assert.NotContains(t, out, "waiting for")
}

// When the apply spans keyspaces and rollout members, a shard's ordering label
// names its blocker with the keyspace-qualified shard — every unsharded
// keyspace's shard is "-", so a bare name would be ambiguous — while the
// status row itself keeps the plain shard name under its keyspace heading.
func TestBuildShardedApplyData_MultiKeyspaceQualifiesOrderingLabels(t *testing.T) {
	mk := func(id int64, deployment, key, opState, errMsg string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: deployment, OperationKey: key, State: opState, ErrorMessage: errMsg, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "us", "contacts/-/entries", state.ApplyOperation.Failed, "boom"),
		mk(2, "eu", "contacts_lookup/-/entries_lookup", state.ApplyOperation.Pending, ""),
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_contacts", Environment: "staging", State: state.Apply.Failed}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")

	require.Len(t, data.Keyspaces, 2)
	require.Len(t, data.Keyspaces[1].Shards, 1)
	halted := data.Keyspaces[1].Shards[0]
	assert.Equal(t, "-", halted.Shard, "the status row keeps the plain shard name")
	assert.Contains(t, halted.Label, "contacts/-", "the blocker is named with its keyspace-qualified shard")
}

// A terminal sharded apply's summary comment renders the verdict-titled
// shard-unit summary — not the status snapshot the progress comment shows — so
// the last word on the PR states the outcome, with every shard's final state.
func TestFormatApplySummaryComment_ShardedRendersVerdict(t *testing.T) {
	started := time.Unix(1700000000, 0).UTC()
	completed := started.Add(28 * time.Minute)
	apply := &storage.Apply{
		ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging",
		State: state.Apply.Completed, Caller: "morgo", StartedAt: &started, CompletedAt: &completed,
	}
	op := func(id int64, shard string) *storage.ApplyOperation {
		return &storage.ApplyOperation{
			ID: id, ApplyID: 1, Deployment: "cake",
			OperationKey:  "cdb_resolute_sharded/" + shard + "/mutes",
			State:         state.ApplyOperation.Completed,
			CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
		}
	}
	ops := []*storage.ApplyOperation{op(1, "-40"), op(2, "80-")}
	task := func(id, opID int64, shard string) *storage.Task {
		oid := opID
		return &storage.Task{
			ID: id, ApplyID: 1, ApplyOperationID: &oid, Shard: shard,
			Namespace: "cdb_resolute_sharded", TableName: "mutes",
			DDL: "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`);",
		}
	}
	tasks := []*storage.Task{task(1, 1, "-40"), task(2, 2, "80-")}

	out := formatApplySummaryComment(apply, ops, false, tasks, nil, nil, nil, "", "", nil)

	assert.Contains(t, out, "## ✅ Schema Change Applied — Staging")
	assert.NotContains(t, out, "Schema Change Status", "the summary is a verdict, not a status snapshot")
	assert.Contains(t, out, "**Shards**: 2 completed")
	assert.Contains(t, out, "**Duration**: 28m")
	assert.Contains(t, out, "**`mutes`**: ✅ Complete (2 shards)")
	assert.NotContains(t, out, "| Shard | Status |", "a fully completed keyspace renders no per-shard table")
	assert.NotContains(t, out, "**Deployments**:", "must not use the deployment-unit layout")
}

// A completed sharded apply with a finalizer operation renders the applied
// VSchema change in the terminal summary, end to end from the operation rows.
func TestFormatApplySummaryComment_ShardedVSchemaSection(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging",
		State: state.Apply.Completed, Caller: "morgo",
	}
	mk := func(id int64, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "cdb_resolute_sharded/-40/mutes"),
		mk(2, "cdb_resolute_sharded/80-/mutes"),
		mk(3, "cdb_resolute_sharded/group_finalizer"),
	}

	out := formatApplySummaryComment(apply, ops, false, nil, nil, nil, nil, "", "", nil)

	assert.Contains(t, out, "## ✅ Schema Change Applied — Staging")
	assert.Contains(t, out, "#### Keyspace `cdb_resolute_sharded`\n\n**`mutes`**: ✅ Complete (2 shards)\n\n**VSchema**: Applied",
		"the VSchema update renders inside its keyspace's section")
	assert.Contains(t, out, "your schema changes are live!", "a table change plus a VSchema update reads as plural")
	assert.Contains(t, out, "**Shards**: 2 completed", "the finalizer is not counted as a shard")
}

// A sharded apply that fails outside shard work (e.g. its finalizer operation)
// records the cause on the apply row, not on any shard operation. The terminal
// summary must carry that apply-level error through to the failure callout so
// the failed verdict names its cause.
func TestFormatApplySummaryComment_ShardedApplyLevelErrorSurfaced(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging",
		State: state.Apply.Failed, Caller: "morgo",
		ErrorMessage: "finalize vschema: apply vschema to keyspace: context deadline exceeded",
	}
	op := func(id int64, shard string) *storage.ApplyOperation {
		return &storage.ApplyOperation{
			ID: id, ApplyID: 1, Deployment: "cake",
			OperationKey:  "cdb_resolute_sharded/" + shard + "/mutes",
			State:         state.ApplyOperation.Completed,
			CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
		}
	}
	ops := []*storage.ApplyOperation{op(1, "-40"), op(2, "80-")}

	out := formatApplySummaryComment(apply, ops, false, nil, nil, nil, nil, "", "", nil)

	assert.Contains(t, out, "## ❌ Schema Change Failed — Staging")
	assert.Contains(t, out, "> ❌ **Failure:** finalize vschema: apply vschema to keyspace: context deadline exceeded",
		"the apply row's error reaches the callout when no shard carries the failure")
	assert.NotContains(t, out, "First failure:", "no shard failed, so there is no shard failure callout")
}

// The keyspace section's table rollup is derived from the tasks: each shard's
// entry carries its task's live state and copy percent, and the table's
// aggregate is its most attention-worthy shard state — so a table with one
// copying shard reads as copying even while the other shards are done or
// queued. An operation whose task has not been created yet contributes its
// operation state instead, so early dispatch waves still render.
func TestBuildShardedApplyData_TableRollupFromTasks(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "cdb_resolute_sharded/-40/mutes", state.ApplyOperation.Completed),
		mk(2, "cdb_resolute_sharded/40-80/mutes", state.ApplyOperation.Running),
		mk(3, "cdb_resolute_sharded/80-/mutes", state.ApplyOperation.Pending),
	}
	task := func(id, opID int64, shard, taskState string, percent int, copied, total int64, eta int) *storage.Task {
		oid := opID
		return &storage.Task{
			ID: id, ApplyID: 1, ApplyOperationID: &oid, Shard: shard,
			Namespace: "cdb_resolute_sharded", TableName: "mutes",
			State: taskState, ProgressPercent: percent,
			RowsCopied: copied, RowsTotal: total, ETASeconds: eta,
		}
	}
	tasks := []*storage.Task{
		task(1, 1, "-40", state.Task.Completed, 100, 500000, 500000, 0),
		task(2, 2, "40-80", state.Task.Running, 37, 185000, 500000, 240),
		// The 80- operation has no task yet: dispatch creates tasks when the
		// shard's wave starts, so its operation state stands in.
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}

	data := buildShardedApplyData(apply, ops, false, tasks, nil, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 1)
	table := data.Keyspaces[0].Tables[0]
	assert.Equal(t, "mutes", table.Table)
	assert.Equal(t, state.Task.Running, table.Status, "the copying shard is the most attention-worthy")
	require.Len(t, table.Shards, 3)
	assert.Equal(t, templates.ShardProgressData{Shard: "-40", Status: state.Task.Completed, PercentComplete: 100, RowsCopied: 500000, RowsTotal: 500000}, table.Shards[0])
	assert.Equal(t, templates.ShardProgressData{Shard: "40-80", Status: state.Task.Running, PercentComplete: 37, RowsCopied: 185000, RowsTotal: 500000}, table.Shards[1])
	assert.Equal(t, templates.ShardProgressData{Shard: "80-", Status: state.ApplyOperation.Pending, PercentComplete: 0}, table.Shards[2],
		"an operation without a task contributes its operation state")
	assert.Equal(t, int64(685000), table.RowsCopied, "rows sum across the shards that have reported")
	assert.Equal(t, int64(1000000), table.RowsTotal, "the taskless shard contributes no rows yet")
	assert.Equal(t, int64(240), table.ETASeconds, "the ETA is the slowest reporting shard's")
	assert.Equal(t, 2, table.ShardsReporting, "the taskless shard is not counted as reporting")
}

// Each table's planned size comes from the stored plan view, keyed by its
// namespace and carrying the plan's shard count, since a shard task carries no
// size of its own. Without a view the table renders without a size.
func TestBuildShardedApplyData_TableSizeFromStoredPlan(t *testing.T) {
	mk := func(id int64, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "cdb_resolute_sharded/-80/mutes"),
		mk(2, "cdb_resolute_sharded/80-/mutes"),
		mk(3, "cdb_resolute_sharded/-80/outcomes"),
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}
	view := &shardedPlanView{tableSizes: map[shardedTableKey]plannedTableSize{
		{"cdb_resolute_sharded", "mutes"}: {bytes: 23_400_000_000, shards: 4},
		{"other", "outcomes"}:             {bytes: 1_000, shards: 4},
	}}

	data := buildShardedApplyData(apply, ops, false, nil, view, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 2)
	mutes, outcomes := data.Keyspaces[0].Tables[0], data.Keyspaces[0].Tables[1]
	assert.Equal(t, "mutes", mutes.Table)
	require.NotNil(t, mutes.EstimatedBytes)
	assert.Equal(t, int64(23_400_000_000), *mutes.EstimatedBytes)
	assert.Equal(t, 4, mutes.PlannedShards,
		"the size's shard span is the plan's, not the two shard operations attached so far")
	assert.Equal(t, "outcomes", outcomes.Table)
	assert.Nil(t, outcomes.EstimatedBytes, "a size planned for another namespace's table is not this one's")

	withoutView := buildShardedApplyData(apply, ops, false, nil, nil, "")
	assert.Nil(t, withoutView.Keyspaces[0].Tables[0].EstimatedBytes)
}

// A table copying on one shard while the next waits its turn reads its total
// from the reported shard plus the plan's estimate for the waiting one, which
// the comment reads from each shard's own planned change. The total spans the
// whole table, so the comment shows the table's percent and an approximate
// total rather than the reported shard's figures alone.
func TestBuildShardedApplyData_CountsThePlannedRowsOfShardsStillToCopy(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "shop_sharded/-80/orders", state.ApplyOperation.Running),
		mk(2, "shop_sharded/80-/orders", state.ApplyOperation.Pending),
	}
	opID := int64(1)
	tasks := []*storage.Task{{ID: 1, ApplyID: 1, ApplyOperationID: &opID, Shard: "-80", Namespace: "shop_sharded", TableName: "orders",
		DDLAction: "alter", State: state.Task.Running, RowsCopied: 620, RowsTotal: 1_000, ETASeconds: 60}}
	shardChange := func(rows int64) []storage.TableChange {
		return []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(rows)}}
	}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_sharded": {
		Tables: []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(int64(2_200)), ShardCount: 2}},
		Shards: []storage.ShardPlan{
			{Shard: "-80", Namespace: "shop_sharded", Changes: shardChange(1_000)},
			{Shard: "80-", Namespace: "shop_sharded", Changes: shardChange(1_200)},
		},
	}}}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.Running, PlanID: 7}
	view := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: plan}, apply, ops)

	data := buildShardedApplyData(apply, ops, false, tasks, view, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 1)
	orders := data.Keyspaces[0].Tables[0]
	assert.Equal(t, int64(620), orders.RowsCopied)
	assert.Equal(t, int64(2_200), orders.RowsTotal, "the reported shard's total plus the waiting shard's estimate")
	assert.True(t, orders.RowsTotalPlanned)
	assert.Contains(t, templates.RenderShardedApplyComment(data), "- Rows: 620 / ~2.2k · ETA: ≥ 1m")

	withoutView := buildShardedApplyData(apply, ops, false, tasks, nil, "")
	assert.Equal(t, int64(1_000), withoutView.Keyspaces[0].Tables[0].RowsTotal, "without the plan the total covers the reported shard")
	assert.False(t, withoutView.Keyspaces[0].Tables[0].RowsTotalPlanned)
}

// The comment adds the plan's estimates for shards still to copy only when
// every shard the plan spans has an operation listed. A plan that recorded no
// shard count, or one spanning more shards than have operations attached so
// far, leaves the total at the reporting shard's figure, never planned.
func TestBuildShardedApplyData_CountsNoPlannedRowsUnlessEveryPlannedShardIsListed(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "shop_sharded/-80/orders", state.ApplyOperation.Running),
		mk(2, "shop_sharded/80-/orders", state.ApplyOperation.Pending),
	}
	opID := int64(1)
	tasks := []*storage.Task{{ID: 1, ApplyID: 1, ApplyOperationID: &opID, Shard: "-80", Namespace: "shop_sharded", TableName: "orders",
		DDLAction: "alter", State: state.Task.Running, RowsCopied: 620, RowsTotal: 1_000, ETASeconds: 60}}
	shardChange := func(rows int64) []storage.TableChange {
		return []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(rows)}}
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "shop", Environment: "staging", State: state.Apply.Running, PlanID: 7}

	for _, tc := range []struct {
		name       string
		shardCount int
	}{
		{name: "no shard count", shardCount: 0},
		{name: "more planned shards than operations", shardCount: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_sharded": {
				Tables: []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(int64(2_200)), ShardCount: tc.shardCount}},
				Shards: []storage.ShardPlan{
					{Shard: "-80", Namespace: "shop_sharded", Changes: shardChange(1_000)},
					{Shard: "80-", Namespace: "shop_sharded", Changes: shardChange(1_200)},
				},
			}}}
			view := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: plan}, apply, ops)

			data := buildShardedApplyData(apply, ops, false, tasks, view, "")

			require.Len(t, data.Keyspaces, 1)
			require.Len(t, data.Keyspaces[0].Tables, 1)
			orders := data.Keyspaces[0].Tables[0]
			assert.Equal(t, int64(620), orders.RowsCopied)
			assert.Equal(t, int64(1_000), orders.RowsTotal, "only the reported shard's total")
			assert.False(t, orders.RowsTotalPlanned)
		})
	}
}

// A sharded apply that renders as one change on one database runs on the
// shard covering the whole keyrange, so the table's planned size is its own
// and reaches the single-deployment progress line.
func TestBuildSingleShardApplyCommentData_TableSizeFromStoredPlan(t *testing.T) {
	opID := int64(1)
	ops := []*storage.ApplyOperation{{ID: opID, ApplyID: 1, Deployment: "default", OperationKey: "ks/-/mutes", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}}
	tasks := []*storage.Task{{ID: 1, ApplyID: 1, ApplyOperationID: &opID, Shard: "-", Namespace: "ks", TableName: "mutes",
		State: state.Task.Running, ProgressPercent: 40, RowsCopied: 400, RowsTotal: 1000, ETASeconds: 60}}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}
	view := &shardedPlanView{tableSizes: map[shardedTableKey]plannedTableSize{{"ks", "mutes"}: {bytes: 1_130_000_000, shards: 1}}}

	data := buildSingleShardApplyCommentData(apply, ops, tasks, nil, view, "")

	require.Len(t, data.Tables, 1)
	require.NotNil(t, data.Tables[0].EstimatedBytes)
	assert.Equal(t, int64(1_130_000_000), *data.Tables[0].EstimatedBytes)
	assert.Contains(t, templates.RenderApplyStatusComment(data), "- Rows: 400 / 1,000 · ~1.1 GB · ETA: 1m")
}

// A keyspace's only shard deferred its cutover across two tables, and users
// failed while mutes waited at the cutover, so SchemaBot stopped mutes and
// failed it for users. mutes comes first and ties users on state, yet the
// comment names users' error as the failure, and notes that mutes stopped at
// the cutover with its copy saved.
func TestBuildSingleShardApplyCommentData_StoppedAtCutoverNamesTheFailedTable(t *testing.T) {
	mutesID, usersID := int64(1), int64(2)
	ops := []*storage.ApplyOperation{
		{ID: mutesID, ApplyID: 1, Deployment: "default", OperationKey: "ks/-/mutes", State: state.ApplyOperation.Failed, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt, EndedByOperationID: usersID},
		{ID: usersID, ApplyID: 1, Deployment: "default", OperationKey: "ks/-/users", State: state.ApplyOperation.Failed, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt, ErrorMessage: "lock wait timeout exceeded"},
	}
	tasks := []*storage.Task{
		{ID: 1, ApplyID: 1, ApplyOperationID: &mutesID, Shard: "-", Namespace: "ks", TableName: "mutes", State: state.Task.Stopped, RowsCopied: 1000, RowsTotal: 1000, ProgressPercent: 100},
		{ID: 2, ApplyID: 1, ApplyOperationID: &usersID, Shard: "-", Namespace: "ks", TableName: "users", State: state.Task.Failed, RowsCopied: 400, RowsTotal: 1000, ProgressPercent: 40},
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "commerce", Environment: "staging", State: state.Apply.Failed}

	data := buildSingleShardApplyCommentData(apply, ops, tasks, nil, &shardedPlanView{}, "")

	assert.Equal(t, "lock wait timeout exceeded", data.ErrorMessage)
	assert.Equal(t, presentation.StoppedAtCutover{Count: 1, EndedBy: "users"}, data.StoppedAtCutover)
	body := templates.RenderApplyStatusComment(data)
	assert.Contains(t, body, "**Error:** lock wait timeout exceeded")
	assert.Contains(t, body, "> ⏹️ 1 table stopped at the cutover because <code>users</code> failed. Its copy is saved, so applying again resumes it.")
}

// A shard reporting copied rows without a row total has no denominator to
// aggregate against, so its rows stay out of the table's fraction instead of
// inflating the numerator alone. Its ETA still counts: the table finishes when
// its slowest shard does, whether or not that shard has reported a total.
func TestBuildShardedApplyData_CopiedRowsWithoutTotalNotAggregated(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "cdb_resolute_sharded/-40/mutes", state.ApplyOperation.Running),
		mk(2, "cdb_resolute_sharded/40-/mutes", state.ApplyOperation.Running),
	}
	opID1, opID2 := int64(1), int64(2)
	tasks := []*storage.Task{
		{ID: 1, ApplyID: 1, ApplyOperationID: &opID1, Shard: "-40", Namespace: "cdb_resolute_sharded", TableName: "mutes",
			State: state.Task.Running, ProgressPercent: 37, RowsCopied: 185000, RowsTotal: 500000, ETASeconds: 240},
		{ID: 2, ApplyID: 1, ApplyOperationID: &opID2, Shard: "40-", Namespace: "cdb_resolute_sharded", TableName: "mutes",
			State: state.Task.Running, RowsCopied: 90000, ETASeconds: 900},
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}

	data := buildShardedApplyData(apply, ops, false, tasks, nil, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 1)
	table := data.Keyspaces[0].Tables[0]
	assert.Equal(t, int64(185000), table.RowsCopied, "copied rows without a total stay out of the numerator")
	assert.Equal(t, int64(500000), table.RowsTotal)
	assert.Equal(t, int64(900), table.ETASeconds, "the slowest shard's ETA counts even without a row total")
	assert.Equal(t, 1, table.ShardsReporting, "a shard without a row total is not reporting")
}

// A shard whose table failed makes the whole table read failed, and each
// keyspace's tables keep resolved order even when their operations interleave
// with another keyspace's.
func TestBuildShardedApplyData_TableAggregateAndOrder(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "contacts_sharded/-40/entries", state.ApplyOperation.Completed),
		mk(2, "contacts/-/aliases", state.ApplyOperation.Pending),
		mk(3, "contacts_sharded/-40/blocks", state.ApplyOperation.Completed),
		mk(4, "contacts_sharded/40-/entries", state.ApplyOperation.Failed),
		mk(5, "contacts_sharded/40-/blocks", state.ApplyOperation.Pending),
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_contacts", Environment: "staging", State: state.Apply.Failed}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")

	require.Len(t, data.Keyspaces, 2)
	require.Len(t, data.Keyspaces[0].Tables, 2)
	assert.Equal(t, "entries", data.Keyspaces[0].Tables[0].Table, "tables keep resolved order within their keyspace")
	assert.Equal(t, state.Task.Failed, data.Keyspaces[0].Tables[0].Status, "one failed shard makes the table read failed")
	assert.Equal(t, "blocks", data.Keyspaces[0].Tables[1].Table)
	assert.Equal(t, state.Task.Pending, data.Keyspaces[0].Tables[1].Status, "a queued shard outranks completed siblings")
	require.Len(t, data.Keyspaces[1].Tables, 1)
	assert.Equal(t, "aliases", data.Keyspaces[1].Tables[0].Table)
}

// Under wave dispatch, landed shards hold in their revert window while later
// waves are still queued. The table aggregate surfaces the queued work — the
// table still has a whole copy ahead of it — not the landed shards' hold
// state, so a mid-rollout table never reads as complete.
func TestBuildShardedApplyData_PendingOutranksRevertWindow(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "contacts_sharded/-40/entries", state.ApplyOperation.RevertWindow),
		mk(2, "contacts_sharded/40-/entries", state.ApplyOperation.Pending),
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_contacts", Environment: "staging", State: state.Apply.Running}

	data := buildShardedApplyData(apply, ops, false, nil, nil, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 1)
	assert.Equal(t, state.Task.Pending, data.Keyspaces[0].Tables[0].Status,
		"an undispatched shard outranks a sibling holding in its revert window")
}

// A sharded Strata apply creates a table whose VSchema entry the engine
// generates from the DDL. The plan comment showed the keyspace as finalized
// after its DDL, with no VSchema section, so the apply progress comment shows
// it the same way rather than as a VSchema change with no diff.
func TestShardedCommentShowsGeneratedVSchemaChangeAsFinalize(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "payments", Environment: "staging", State: state.Apply.Running, PlanID: 7}
	mk := func(id int64, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{mk(1, "ks/-40/refund_notes"), mk(2, "ks/40-/refund_notes"), mk(3, "ks/group_finalizer")}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"ks": {
			Metadata:  map[string]string{storage.PlanMetadataVSchemaChanged: "true", storage.PlanMetadataVSchemaGeneratedOnly: "true"},
			Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded": true}`},
			Finalize:  true,
		},
	}}

	o := &CommentObserver{stor: &stubPlanStorage{plan: plan}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	view := o.resolveShardedPlan(apply, ops)
	require.NotNil(t, view)
	assert.Equal(t, map[string]bool{"ks": true}, view.finalizeOnly)

	body := formatApplyStatusComment(apply, ops, false, nil, nil, nil, view, "", "", nil, 0, 0)
	assert.NotContains(t, body, "VSchema")
}

// singleShardStrataApply is a Strata apply of one CREATE TABLE on a keyspace
// with one shard, which the engine finalizes beside the DDL: one shard work
// operation and one finalizer operation, as the data plane fans it out.
func singleShardStrataApply(applyState, workState, finalizerState string) (*storage.Apply, []*storage.ApplyOperation, []*storage.Task) {
	started := time.Unix(1700000000, 0).UTC()
	apply := &storage.Apply{
		ApplyIdentifier: "apply-s1", Database: "shop", Environment: "staging", Engine: storage.EngineStrata,
		DatabaseType: storage.DatabaseTypeStrata, State: applyState, Caller: "octocat", StartedAt: &started,
	}
	ops := []*storage.ApplyOperation{
		{ID: 1, ApplyID: 1, Deployment: "cake", OperationKey: "shop_001/-/orders", State: workState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{ID: 2, ApplyID: 1, Deployment: "cake", OperationKey: "shop_001/group_finalizer", State: finalizerState, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	oid := int64(1)
	taskState := state.Task.Running
	if state.IsState(workState, state.ApplyOperation.Completed) {
		taskState = state.Task.Completed
	}
	tasks := []*storage.Task{{
		ID: 1, ApplyID: 1, ApplyOperationID: &oid, Namespace: "shop_001", TableName: "orders", Shard: "-",
		DDL: "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))", State: taskState,
	}}
	return apply, ops, tasks
}

// finalizesOnly is the stored plan's verdict that the keyspace's finalize has
// no VSchema change to show.
func finalizesOnly(keyspace string) *shardedPlanView {
	return &shardedPlanView{vschemaDiffs: map[string]string{}, finalizeOnly: map[string]bool{keyspace: true}}
}

// A Strata apply on a keyspace with one shard and no VSchema change to show
// reads like a MySQL apply: its status comment shows the table's progress and
// DDL under its keyspace, and its summary lists the applied DDL, with no shard
// counts and no finalize section.
func TestFormatApplyComment_SingleShardStrataReadsLikeMySQL(t *testing.T) {
	apply, ops, tasks := singleShardStrataApply(state.Apply.Running, state.ApplyOperation.Running, state.ApplyOperation.Pending)
	status := formatApplyStatusComment(apply, ops, false, tasks, nil, nil, finalizesOnly("shop_001"), "", "", nil, 0, 0)
	assert.Contains(t, status, "**Keyspace `shop_001`**")
	assert.Contains(t, status, "CREATE TABLE `orders`")
	assert.NotContains(t, status, "**Shards**:")
	assert.NotContains(t, status, "Finalize")

	apply, ops, tasks = singleShardStrataApply(state.Apply.Completed, state.ApplyOperation.Completed, state.ApplyOperation.Completed)
	summary := formatApplySummaryComment(apply, ops, false, tasks, nil, nil, finalizesOnly("shop_001"), "", "", nil)
	assert.Contains(t, summary, "Apply details (1 table)")
	assert.Contains(t, summary, "CREATE TABLE `orders`")
	assert.NotContains(t, summary, "**Shards**:")
	assert.NotContains(t, summary, "Finalize")
}

// A finalize is not shown beside the keyspace's DDL, but when it fails it is
// what failed the apply, so the single-shard comment still names its error.
func TestFormatApplySummaryComment_SingleShardStrataShowsAFailedFinalize(t *testing.T) {
	const finalizeErr = "apply VSchema for shop_001: keyspace not found"
	apply, ops, tasks := singleShardStrataApply(state.Apply.Failed, state.ApplyOperation.Completed, state.ApplyOperation.Failed)
	ops[1].ErrorMessage = finalizeErr

	out := formatApplySummaryComment(apply, ops, false, tasks, nil, nil, finalizesOnly("shop_001"), "", "", nil)

	assert.Contains(t, out, finalizeErr)
	assert.Contains(t, out, "CREATE TABLE `orders`")
	assert.NotContains(t, out, "**Shards**:")
}

// Only an apply whose every keyspace runs on one shard, with each finalize
// sitting beside that keyspace's DDL and no VSchema change to show, renders
// like a MySQL apply. Anything the single-deployment layout cannot render
// keeps the shard layout.
func TestRendersAsSingleShard(t *testing.T) {
	work := func(key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{Deployment: "cake", OperationKey: key}
	}
	cases := []struct {
		name string
		ops  []*storage.ApplyOperation
		view *shardedPlanView
		want bool
	}{
		{"one shard beside its finalize", []*storage.ApplyOperation{work("ks/-/orders"), work("ks/group_finalizer")}, finalizesOnly("ks"), true},
		{"one shard, several tables", []*storage.ApplyOperation{work("ks/-/orders"), work("ks/-/users")}, nil, true},
		{"one shard in each of two keyspaces", []*storage.ApplyOperation{work("ks1/-/orders"), work("ks2/-/users")}, nil, true},
		{"a keyspace across two shards", []*storage.ApplyOperation{work("ks/-80/orders"), work("ks/80-/orders")}, nil, false},
		{"one changing shard of several", []*storage.ApplyOperation{work("ks/80-/orders")}, nil, false},
		{"a VSchema change to show", []*storage.ApplyOperation{work("ks/-/orders"), work("ks/group_finalizer")}, &shardedPlanView{}, false},
		{"an unreadable stored plan", []*storage.ApplyOperation{work("ks/-/orders"), work("ks/group_finalizer")}, nil, false},
		{"a keyspace whose only work is its finalize", []*storage.ApplyOperation{work("ks1/-/orders"), work("ks2/group_finalizer")}, finalizesOnly("ks2"), false},
		{"no shard work", nil, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rendersAsSingleShard(nil, tc.ops, tc.view))
		})
	}

	// An apply whose operations are still attaching is judged by every
	// operation it declared, so its layout does not change as siblings attach.
	attaching := &storage.Apply{ExpectedOperationKeys: []string{"ks/-/orders", "ks/group_finalizer"}}
	onlyWork := []*storage.ApplyOperation{work("ks/-/orders")}
	assert.False(t, rendersAsSingleShard(attaching, onlyWork, &shardedPlanView{}),
		"a declared finalizer with a VSchema change keeps the shard layout before it attaches")
	assert.True(t, rendersAsSingleShard(attaching, onlyWork, finalizesOnly("ks")),
		"a declared finalize-only finalizer takes the single-deployment layout before it attaches")
	widening := &storage.Apply{ExpectedOperationKeys: []string{"ks/-80/orders", "ks/80-/orders"}}
	assert.False(t, rendersAsSingleShard(widening, []*storage.ApplyOperation{work("ks/-80/orders")}, nil),
		"a declared sibling shard keeps the shard layout before it attaches")
}

// A finalizer the apply declared but has not attached yet still needs the
// stored plan, so the first comment already knows whether it carries a VSchema
// change.
func TestResolveShardedPlanViewReadsTheDeclaredFinalizer(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", PlanID: 7, ExpectedOperationKeys: []string{"ks/-/orders", "ks/group_finalizer"}}
	ops := []*storage.ApplyOperation{{OperationKey: "ks/-/orders"}}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"ks": {Finalize: true}}}

	view := resolveShardedPlanView(t.Context(), &stubPlanStorage{plan: plan}, apply, ops)
	require.NotNil(t, view, "the declared finalizer reads the stored plan")
	assert.True(t, view.finalizesOnly("ks"))
}

// Every comment render of an apply shares its handler's sharded plan cache.
// The aggregate terminal observer is built fresh when the apply settles, so
// when its own plan read fails it still takes the layout the progress comments
// used rather than switching the final edit and summary to the shard rollup.
func TestShardedPlanCacheIsSharedAcrossObservers(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply-x", PlanID: 7}
	ops := []*storage.ApplyOperation{
		{OperationKey: "shop_001/-/orders"},
		{OperationKey: "shop_001/group_finalizer"},
	}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {Finalize: true}}}
	failing := &stubPlanStorage{err: errors.New("storage down")}
	cache := newShardedPlanCache()

	progress := NewCommentObserver(CommentObserverConfig{Storage: failing, shardedPlans: cache})
	assert.Nil(t, progress.resolveShardedPlan(apply, ops), "a failed read has no plan to show")

	progress.stor = &stubPlanStorage{plan: plan}
	first := progress.resolveShardedPlan(apply, ops)
	require.NotNil(t, first, "a read after a failed one tries storage again")
	assert.True(t, first.finalizesOnly("shop_001"))

	progress.stor = failing
	assert.Same(t, first, progress.resolveShardedPlan(apply, ops), "a failed read after a successful one keeps the plan already read")

	terminal := NewAggregateTerminalCommentObserver(CommentObserverConfig{Storage: failing, shardedPlans: cache})
	assert.Same(t, first, terminal.resolveShardedPlan(apply, ops), "a new observer sharing the cache keeps the plan another observer read")
	assert.True(t, rendersAsSingleShard(apply, ops, terminal.resolveShardedPlan(apply, ops)))

	other := &storage.Apply{ApplyIdentifier: "apply-y", PlanID: 8}
	assert.Nil(t, terminal.resolveShardedPlan(other, ops), "the cache answers only for the plan it read")

	separate := NewCommentObserver(CommentObserverConfig{Storage: failing})
	assert.Nil(t, separate.resolveShardedPlan(apply, ops), "an observer given no cache starts with its own")
}

// A full sharded plan cache evicts the plan rendered longest ago, so an apply
// still in flight keeps its plan while a newer apply's plan is added.
func TestShardedPlanCacheEvictsThePlanRenderedLongestAgo(t *testing.T) {
	cache := newShardedPlanCache()
	ops := []*storage.ApplyOperation{{OperationKey: "shop_001/-/orders"}, {OperationKey: "shop_001/group_finalizer"}}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {Finalize: true}}}
	readable := &stubPlanStorage{plan: plan}
	failing := &stubPlanStorage{err: errors.New("storage down")}
	applyFor := func(planID int64) *storage.Apply {
		return &storage.Apply{ApplyIdentifier: fmt.Sprintf("apply-%d", planID), PlanID: planID}
	}

	for id := int64(1); id <= shardedPlanCacheLimit; id++ {
		require.NotNil(t, cache.resolve(t.Context(), readable, applyFor(id), ops))
	}
	inFlight := cache.resolve(t.Context(), failing, applyFor(1), ops)
	require.NotNil(t, inFlight, "the first plan is still cached")

	require.NotNil(t, cache.resolve(t.Context(), readable, applyFor(shardedPlanCacheLimit+1), ops))
	assert.Equal(t, shardedPlanCacheLimit, cache.recent.Len())
	assert.Len(t, cache.byPlan, shardedPlanCacheLimit)
	assert.Same(t, inFlight, cache.resolve(t.Context(), failing, applyFor(1), ops), "a plan rendered recently stays cached")
	assert.Nil(t, cache.resolve(t.Context(), failing, applyFor(2), ops), "the plan rendered longest ago is evicted")
	assert.NotNil(t, cache.resolve(t.Context(), failing, applyFor(shardedPlanCacheLimit+1), ops), "the newest plan is cached")
}

// Every comment observer the package builds shares its handler's finalizer
// plan cache, and only the cache reads the stored plan for a comment. An
// observer config that omits the cache gets a private one, so its renders
// would forget the plan the others read and could switch an apply's comments
// between layouts; a direct plan read would bypass the cache the same way.
//
// The observer configs and plan reads are found by parsing the package rather
// than listed here, so one added later is held to the same rule.
func TestCommentRendersShareTheShardedPlanCache(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	fset := token.NewFileSet()
	configs, reads := 0, 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		require.NoError(t, parseErr, path)

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			inCache := isShardedPlanCacheMethod(fn)
			ast.Inspect(fn, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CompositeLit:
					if ident, ok := n.Type.(*ast.Ident); ok && ident.Name == "CommentObserverConfig" {
						configs++
						assert.True(t, litSetsField(n, "shardedPlans"),
							"%s builds a CommentObserverConfig without shardedPlans; its observer would not share the handler's sharded plan cache",
							fset.Position(n.Pos()))
					}
				case *ast.CallExpr:
					if ident, ok := n.Fun.(*ast.Ident); ok && ident.Name == "resolveShardedPlanView" {
						reads++
						assert.True(t, inCache,
							"%s reads the stored plan directly; read it through shardedPlanCache.resolve so every render shares the result",
							fset.Position(n.Pos()))
					}
				}
				return true
			})
		}
	}
	require.NotZero(t, configs, "found no CommentObserverConfig literals to check")
	require.NotZero(t, reads, "found no stored plan reads to check")
}

// isShardedPlanCacheMethod reports whether fn is a method on
// *shardedPlanCache.
func isShardedPlanCacheMethod(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return false
	}
	star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	ident, ok := star.X.(*ast.Ident)
	return ok && ident.Name == "shardedPlanCache"
}

// A shard's stored copy and verify figures reach the comment's shard list, so
// a checksumming shard says how far its verify has got rather than only that
// it is checksumming.
func TestShardedTableStatusesByKeyspaceCarriesEachShardsCopyAndVerifyFigures(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, OperationKey: "ks/-80/orders", State: state.ApplyOperation.Running},
		{ID: 2, OperationKey: "ks/80-/orders", State: state.ApplyOperation.Running},
	}
	tasksByOp := map[int64][]*storage.Task{
		1: {{State: state.Task.Checksumming, ProgressPercent: 100, RowsCopied: 1000, RowsTotal: 1000, ChecksumRowsChecked: 250, ChecksumRowsTotal: 1000}},
		2: {{State: state.Task.Running, ProgressPercent: 50, RowsCopied: 500, RowsTotal: 1000}},
	}

	tables := shardedTableStatusesByKeyspace(ops, tasksByOp, nil)["ks"]

	require.Len(t, tables, 1)
	assert.Equal(t, []templates.ShardProgressData{
		{Shard: "-80", Status: state.Task.Checksumming, PercentComplete: 100, RowsCopied: 1000, RowsTotal: 1000, ChecksumRowsChecked: 250, ChecksumRowsTotal: 1000},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 50, RowsCopied: 500, RowsTotal: 1000},
	}, tables[0].Shards)
}

// A sharded CREATE TABLE is part-way through: one shard has landed and the
// other is dispatched, its operation running while its task row still says
// pending until the next progress poll. The comment reads the table as
// applying across its shards, never as queued or as a row copy, and counts the
// dispatched shard as applying.
func TestBuildShardedApplyData_DispatchedCreateReadsAsApplying(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "cdb_resolute_sharded/-80/mutes", state.ApplyOperation.Completed),
		mk(2, "cdb_resolute_sharded/80-/mutes", state.ApplyOperation.Running),
	}
	task := func(id, opID int64, shard, taskState string) *storage.Task {
		oid := opID
		return &storage.Task{
			ID: id, ApplyID: 1, ApplyOperationID: &oid, Shard: shard,
			Namespace: "cdb_resolute_sharded", TableName: "mutes", DDLAction: "create", State: taskState,
		}
	}
	tasks := []*storage.Task{
		task(1, 1, "-80", state.Task.Completed),
		task(2, 2, "80-", state.Task.Pending),
	}
	apply := &storage.Apply{ApplyIdentifier: "apply-x", Database: "cdb_resolute", Environment: "staging", State: state.Apply.Running}

	data := buildShardedApplyData(apply, ops, false, tasks, nil, "")

	require.Len(t, data.Keyspaces, 1)
	require.Len(t, data.Keyspaces[0].Tables, 1)
	table := data.Keyspaces[0].Tables[0]
	assert.Equal(t, state.Task.Running, table.Status, "a dispatched shard is under way, not queued")
	assert.True(t, table.CopiesNoRows, "a CREATE TABLE copies no rows")
	require.Len(t, table.Shards, 2)
	assert.Equal(t, state.ApplyOperation.Running, table.Shards[1].Status)
	require.Len(t, data.Keyspaces[0].Shards, 2)
	assert.Equal(t, "applying", data.Keyspaces[0].Shards[1].Label)

	out := templates.RenderShardedApplyComment(data)
	assert.Contains(t, out, "**`mutes`**: 🔄 Applying\n")
	assert.Contains(t, out, "**Shards**: 1 completed, 1 applying")
	assert.Contains(t, out, "- Shards: 2 (1 applying, 1 complete)\n")
	assert.NotContains(t, out, "Queued")
	assert.NotContains(t, out, "running table copy")
	assert.NotContains(t, out, "copying")
}

// A sharded table reads by the shards that have recorded their changes, and
// by the stored plan only while none has. -80 has no tasks yet and 80- runs an
// instant ALTER, so `orders` copies no rows. No shard of `mutes` has a task
// yet and the plan creates it, so it copies no rows either. The CLI reads both
// tables by the same rule (presentation.ShardedTableCopiesNoRows).
func TestShardedTableStatusesReadATableFromItsReportedShardsThenItsPlan(t *testing.T) {
	mk := func(id int64, key, opState string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 1, Deployment: "default", OperationKey: key, State: opState}
	}
	ops := []*storage.ApplyOperation{
		mk(1, "ks/-80/orders", state.ApplyOperation.Pending),
		mk(2, "ks/80-/orders", state.ApplyOperation.Running),
		mk(3, "ks/-80/mutes", state.ApplyOperation.Running),
		mk(4, "ks/80-/mutes", state.ApplyOperation.Pending),
	}
	tasksByOp := map[int64][]*storage.Task{
		2: {{State: state.Task.Running, DDLAction: "alter", IsInstant: true}},
	}
	view := &shardedPlanView{plannedChanges: map[shardedTableKey]presentation.TableChange{
		{namespace: "ks", table: "orders"}: {DDLAction: "alter"},
		{namespace: "ks", table: "mutes"}:  {DDLAction: "create"},
	}}

	tables := shardedTableStatusesByKeyspace(ops, tasksByOp, view)["ks"]

	require.Len(t, tables, 2)
	assert.Equal(t, "orders", tables[0].Table)
	assert.True(t, tables[0].CopiesNoRows, "the shard without tasks does not outvote the instant ALTER")
	assert.Equal(t, "mutes", tables[1].Table)
	assert.True(t, tables[1].CopiesNoRows, "with no tasks yet, the planned CREATE TABLE decides")
}

// A single-shard apply parked at a deferred cutover reads like a MySQL apply,
// footer included: while a freeze holds the cutover, its command carries the
// --override placeholder.
func TestFormatApplyComment_SingleShardOffersTheOverrideWhileAFreezeHoldsTheCutover(t *testing.T) {
	apply, ops, tasks := singleShardStrataApply(state.Apply.WaitingForCutover, state.ApplyOperation.WaitingForCutover, state.ApplyOperation.Pending)
	apply.SetOptions(storage.ApplyOptions{DeferCutover: true})
	tasks[0].State = state.Task.WaitingForCutover
	freezes := &applyFreezeFacts{Cutover: templates.CutoverFreeze{Held: true, OverrideOnReason: true}}
	status := formatApplyStatusComment(apply, ops, false, tasks, nil, nil, finalizesOnly("shop_001"), "", "", freezes, 0, 0)
	assert.Contains(t, status, "A freeze holds this cutover. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
		"```\nschemabot cutover apply-s1 -e staging --override \"<why it can't wait>\"\n```", status)
}
