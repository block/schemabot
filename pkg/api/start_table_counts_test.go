package api

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// A start counts tables, not tasks: a staged table with one completed step
// and stopped steps behind it is one table resumed, never also skipped, and
// a table whose every step finished is one table left alone.
func TestStartTableCountsCountsTables(t *testing.T) {
	started, skipped := startTableCounts([]storage.TableStep{
		{Namespace: "public", Table: "orders", ID: "1", Terminal: true},
		{Namespace: "public", Table: "orders", ID: "2", Resumable: true},
		{Namespace: "public", Table: "orders", ID: "3", Resumable: true},
		{Namespace: "public", Table: "orders", ID: "4", Resumable: true},
		{Namespace: "public", Table: "users", ID: "5", Terminal: true},
		{Namespace: "public", Table: "users", ID: "6", Terminal: true},
		{Namespace: "app", Table: "orders", ID: "7", Resumable: true},
	})
	assert.Equal(t, int64(2), started, "public.orders and app.orders resume")
	assert.Equal(t, int64(1), skipped, "public.users already finished")
}

// A task that names no table covers several at once, so each such task is a
// unit of its own rather than one shared table named "".
func TestStartTableCountsCountsEachTablelessTask(t *testing.T) {
	started, skipped := startTableCounts([]storage.TableStep{
		{ID: "1", Resumable: true},
		{ID: "2", Resumable: true},
		{ID: "3", Terminal: true},
	})
	assert.Equal(t, int64(2), started)
	assert.Equal(t, int64(1), skipped)
}

// A table with a step still running and none stopped is neither resumed nor
// left alone as finished.
func TestStartTableCountsLeavesOutATableStillRunning(t *testing.T) {
	started, skipped := startTableCounts([]storage.TableStep{
		{Namespace: "public", Table: "orders", ID: "1", Terminal: true},
		{Namespace: "public", Table: "orders", ID: "2"},
	})
	assert.Zero(t, started)
	assert.Zero(t, skipped)
}

// The remote path reads the same counts from the data plane's per-task
// progress.
func TestRemoteStoppedApplyStartCountsCountsTables(t *testing.T) {
	started, skipped := remoteStoppedApplyStartCounts([]*ternv1.TableProgress{
		{TaskId: "a", Namespace: "public", TableName: "orders", Status: "completed"},
		{TaskId: "b", Namespace: "public", TableName: "orders", Status: "stopped"},
		{TaskId: "c", Namespace: "public", TableName: "orders", Status: "stopped"},
		{TaskId: "d", Namespace: "public", TableName: "users", Status: "completed"},
	})
	assert.Equal(t, int64(1), started)
	assert.Equal(t, int64(1), skipped)
}
