package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// preservedCopyFixture is an apply altering orders whose cancel preserved the
// shadow table `_orders_new` under its own drop.
type preservedCopyFixture struct {
	*settleCopiesFixture
	alter     *storage.Task
	shadow    engine.MovedCopy
	artifacts *namespaceArtifacts
	result    *engine.ReleaseArtifactsResult
}

func newPreservedCopyFixture(alterState string) *preservedCopyFixture {
	f := &preservedCopyFixture{settleCopiesFixture: newSettleCopiesFixture()}
	f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true, MarkPreservedCopies: true})
	f.alter = &storage.Task{
		ID: 24, ApplyID: f.apply.ID, TaskIdentifier: "task-alter-orders",
		Database: "testdb", Namespace: "testdb", TableName: "orders",
		DDLAction: "alter", State: alterState,
	}
	metadata := f.client.config.Metadata
	f.client = newMySQLControlTestClient(f.apply, append(f.tasks(), f.alter), f.eng.controlCaptureEngine)
	f.client.spiritEngine = f.eng
	f.client.config.Metadata = metadata
	f.shadow = engine.MovedCopy{
		SourceSchema: "testdb", SourceTable: "_orders_new",
		QuarantineSchema: "_schemabot_pending_drops", QuarantineTable: "_orders_new_q", DropID: "drop-orders-new",
	}
	f.eng.results["_orders_new"] = &engine.SettlePendingDropResult{Outcome: engine.PendingDropSettleMoved, Copy: engine.PendingDrop{
		QuarantineSchema: f.shadow.QuarantineSchema, Table: f.shadow.QuarantineTable,
		DropID: f.shadow.DropID, SourceSchema: "testdb", SourceTable: "_orders_new",
		ApplyIdentifier: f.apply.ApplyIdentifier,
	}}
	f.artifacts = &namespaceArtifacts{tables: []string{"orders"}, tableTasks: map[string]*storage.Task{"orders": f.alter}}
	f.result = &engine.ReleaseArtifactsResult{Preserved: []engine.PreservedArtifact{{
		Source: "_orders_new", Destination: "_schemabot_pending_drops._orders_new_q",
		DropID: f.shadow.DropID, Table: "orders", Copy: f.shadow,
	}}}
	return f
}

// A release that runs after the cancel ended the ALTER task puts the shadow
// table's copy on that task and marks it at once, so the plane that admitted
// the apply records it and the cleaners skip it. A second release of the same
// copy adds nothing.
func TestRecordPreservedCopiesMarksTheCopyOfAnEndedTask(t *testing.T) {
	f := newPreservedCopyFixture(state.Task.Cancelled)

	f.client.recordPreservedCopies(t.Context(), f.apply, f.artifacts, f.result)
	f.client.recordPreservedCopies(t.Context(), f.apply, f.artifacts, f.result)

	assert.Equal(t, []engine.MovedCopy{f.shadow}, f.alter.MovedCopies)
	req := f.eng.settled(t, "_orders_new")
	assert.Equal(t, engine.PendingDropSettleResume, req.Mode)
	assert.True(t, req.Record)
	assert.Equal(t, f.shadow.DropID, req.DropID)
	assert.Equal(t, 1, f.eng.recordedSettles("_orders_new"), "the copy is marked once")
}

// A release that runs while the ALTER task is still open puts the copy on the
// task but leaves it unmarked: the plane that admitted the apply records it
// only once the task ends, and the cancel that ends the task marks it.
func TestRecordPreservedCopiesLeavesAnOpenTasksCopyToItsEnd(t *testing.T) {
	f := newPreservedCopyFixture(state.Task.Running)

	f.client.recordPreservedCopies(t.Context(), f.apply, f.artifacts, f.result)
	assert.Equal(t, []engine.MovedCopy{f.shadow}, f.alter.MovedCopies)
	assert.Zero(t, f.eng.recordedSettles("_orders_new"), "an open task's copy stays unmarked")

	cancel := f.client.quarantineCopiesFor(f.apply)
	require.NoError(t, cancel.recordOn(t.Context(), f.alter, state.Task.Cancelled))
	require.NoError(t, f.client.persistTaskStateTransition(t.Context(), f.alter, 0, state.Task.Cancelled, ""))
	require.NoError(t, cancel.afterWrite(t.Context(), f.alter))
	assert.Equal(t, 1, f.eng.recordedSettles("_orders_new"), "the cancel that ends the task marks the copy")
}

// A copy with no drop ID, or whose table no task of the release changes, has
// no task to record it, so it stays unmarked, with the cleaners.
func TestRecordPreservedCopiesSkipsACopyNoTaskCanRecord(t *testing.T) {
	f := newPreservedCopyFixture(state.Task.Cancelled)
	unnamed := f.result.Preserved[0]
	unnamed.Copy.DropID = ""
	orphan := f.result.Preserved[0]
	orphan.Table = "sessions"
	f.result.Preserved = []engine.PreservedArtifact{unnamed, orphan}

	f.client.recordPreservedCopies(t.Context(), f.apply, f.artifacts, f.result)

	assert.Empty(t, f.alter.MovedCopies)
	assert.Empty(t, f.eng.settles)
}

// An apply admitted by a plane that marks dropped tables' copies but does not
// record preserved ones leaves its preserved copies off its tasks and
// unmarked, so the cleaners still expire them.
func TestRecordPreservedCopiesLeavesThemToTheCleanersUnlessTheAdmittingPlaneRecordsThem(t *testing.T) {
	f := newPreservedCopyFixture(state.Task.Cancelled)
	f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true})

	f.client.recordPreservedCopies(t.Context(), f.apply, f.artifacts, f.result)

	assert.Empty(t, f.alter.MovedCopies)
	assert.Empty(t, f.eng.settles)
}
