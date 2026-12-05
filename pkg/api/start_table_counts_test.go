package api

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/proto/ternv1"
)

// A start counts tables, not tasks: a staged table with one completed step
// and stopped steps behind it is one table resumed, never also skipped, and
// a table whose every step finished is one table left alone.
func TestStartTableCountsCountsTables(t *testing.T) {
	started, skipped := startTableCounts([]startStep{
		{namespace: "public", table: "orders", id: "1", terminal: true},
		{namespace: "public", table: "orders", id: "2", resumable: true},
		{namespace: "public", table: "orders", id: "3", resumable: true},
		{namespace: "public", table: "orders", id: "4", resumable: true},
		{namespace: "public", table: "users", id: "5", terminal: true},
		{namespace: "public", table: "users", id: "6", terminal: true},
		{namespace: "app", table: "orders", id: "7", resumable: true},
	})
	assert.Equal(t, int64(2), started, "public.orders and app.orders resume")
	assert.Equal(t, int64(1), skipped, "public.users already finished")
}

// A task that names no table covers several at once, so each such task is a
// unit of its own rather than one shared table named "".
func TestStartTableCountsCountsEachTablelessTask(t *testing.T) {
	started, skipped := startTableCounts([]startStep{
		{id: "1", resumable: true},
		{id: "2", resumable: true},
		{id: "3", terminal: true},
	})
	assert.Equal(t, int64(2), started)
	assert.Equal(t, int64(1), skipped)
}

// A table with a step still running and none stopped is neither resumed nor
// left alone as finished.
func TestStartTableCountsLeavesOutATableStillRunning(t *testing.T) {
	started, skipped := startTableCounts([]startStep{
		{namespace: "public", table: "orders", id: "1", terminal: true},
		{namespace: "public", table: "orders", id: "2"},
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
