package storagetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestPendingDrops runs the behavioral parity suite for
// storage.PendingDropStore.
func TestPendingDrops(t *testing.T, h Harness) {
	movedAt := time.Date(2026, 12, 3, 14, 5, 9, 0, time.UTC)
	dropped := func(dropID string, applyID int64, at time.Time) *storage.PendingDrop {
		return &storage.PendingDrop{
			DropIdentifier: dropID, ApplyID: applyID,
			Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", Deployment: "primary", Target: "shop-staging",
			QuarantineTable: "20261203140509_shop_refunds", SourceSchema: "shop", SourceTable: "refunds",
			Reason: "drop", QuarantinedAt: at,
		}
	}

	// A drop ID names one move, so the first record of it is kept and a
	// second report of the same ID changes nothing. Get finds the row by
	// its ID alone, with what a restore needs to find the target.
	t.Run("RecordKeepsTheFirstRecordOfADropID", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()

		recorded, err := drops.Record(ctx, dropped("drop-3e9b0c7d21a4f586", 41, movedAt))
		require.NoError(t, err)
		assert.True(t, recorded)
		again := dropped("drop-3e9b0c7d21a4f586", 41, movedAt.Add(time.Hour))
		again.Deployment = "replica-set-2"
		recorded, err = drops.Record(ctx, again)
		require.NoError(t, err)
		assert.False(t, recorded, "the drop ID already has a row")

		got, err := drops.Get(ctx, "drop-3e9b0c7d21a4f586")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "drop-3e9b0c7d21a4f586", got.DropIdentifier)
		assert.Equal(t, int64(41), got.ApplyID)
		assert.Equal(t, "shop", got.Database)
		assert.Equal(t, storage.DatabaseTypeMySQL, got.DatabaseType)
		assert.Equal(t, "staging", got.Environment)
		assert.Equal(t, "primary", got.Deployment, "the second record changed nothing")
		assert.Equal(t, "shop-staging", got.Target)
		assert.Equal(t, "20261203140509_shop_refunds", got.QuarantineTable)
		assert.Equal(t, "shop", got.SourceSchema)
		assert.Equal(t, "refunds", got.SourceTable)
		assert.Equal(t, "drop", got.Reason)
		assert.Equal(t, storage.PendingDropQuarantined, got.State)
		assert.WithinDuration(t, movedAt, got.QuarantinedAt, time.Second)
		assert.Nil(t, got.RestoredAt)
		assert.Empty(t, got.RestoredBy)
	})

	t.Run("GetReturnsNilForAnUnknownDropID", func(t *testing.T) {
		got, err := h.NewStorage(t).PendingDrops().Get(t.Context(), "drop-0000000000000000")
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	// A record that could not find or restore the table is refused rather
	// than stored half-filled.
	t.Run("RecordRefusesAnIncompleteRow", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		for name, mutate := range map[string]func(*storage.PendingDrop){
			"no drop ID":       func(d *storage.PendingDrop) { d.DropIdentifier = "" },
			"no apply":         func(d *storage.PendingDrop) { d.ApplyID = 0 },
			"no environment":   func(d *storage.PendingDrop) { d.Environment = "" },
			"no target":        func(d *storage.PendingDrop) { d.Target = "" },
			"no source table":  func(d *storage.PendingDrop) { d.SourceTable = "" },
			"no reason":        func(d *storage.PendingDrop) { d.Reason = "" },
			"no quarantine at": func(d *storage.PendingDrop) { d.QuarantinedAt = time.Time{} },
		} {
			drop := dropped("drop-1111111111111111", 41, movedAt)
			mutate(drop)
			recorded, err := drops.Record(ctx, drop)
			require.Error(t, err, name)
			assert.False(t, recorded, name)
		}
		got, err := drops.Get(ctx, "drop-1111111111111111")
		require.NoError(t, err)
		assert.Nil(t, got, "no refused record was stored")
	})

	// An apply's moves list in the order they were moved, and another
	// apply's are not among them.
	t.Run("ListByApplyReturnsTheApplysMovesInOrder", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		later := dropped("drop-bbbbbbbbbbbbbbbb", 41, movedAt.Add(time.Minute))
		later.SourceTable = "refund_notes"
		later.QuarantineTable = "20261203140609_shop_refund_notes"
		cancelled := dropped("drop-cccccccccccccccc", 42, movedAt)
		cancelled.Reason = "cancel"
		for _, drop := range []*storage.PendingDrop{later, dropped("drop-aaaaaaaaaaaaaaaa", 41, movedAt), cancelled} {
			recorded, err := drops.Record(ctx, drop)
			require.NoError(t, err)
			require.True(t, recorded)
		}

		list, err := drops.ListByApply(ctx, 41)
		require.NoError(t, err)
		require.Len(t, list, 2)
		assert.Equal(t, "drop-aaaaaaaaaaaaaaaa", list[0].DropIdentifier)
		assert.Equal(t, "drop-bbbbbbbbbbbbbbbb", list[1].DropIdentifier)
		assert.Equal(t, "refund_notes", list[1].SourceTable)

		list, err = drops.ListByApply(ctx, 42)
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, "cancel", list[0].Reason)
	})

	// A restore moves the row to restored once, with who restored it. A
	// second restore of the same ID, or one of an ID with no row, changes
	// nothing.
	t.Run("MarkRestoredMovesAQuarantinedRowOnce", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		recorded, err := drops.Record(ctx, dropped("drop-3e9b0c7d21a4f586", 41, movedAt))
		require.NoError(t, err)
		require.True(t, recorded)

		restored, err := drops.MarkRestored(ctx, "drop-3e9b0c7d21a4f586", "octocat")
		require.NoError(t, err)
		assert.True(t, restored)
		restored, err = drops.MarkRestored(ctx, "drop-3e9b0c7d21a4f586", "hubot")
		require.NoError(t, err)
		assert.False(t, restored, "the row is no longer quarantined")
		restored, err = drops.MarkRestored(ctx, "drop-0000000000000000", "octocat")
		require.NoError(t, err)
		assert.False(t, restored, "no row has the ID")

		got, err := drops.Get(ctx, "drop-3e9b0c7d21a4f586")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, storage.PendingDropRestored, got.State)
		assert.Equal(t, "octocat", got.RestoredBy)
		require.NotNil(t, got.RestoredAt)
	})

	// A sweep can read the target after a restore renamed the copy back and
	// mark its row missing before the restore records it. The restore the
	// target confirmed wins, with who restored it. A dropped row stays
	// dropped.
	t.Run("MarkRestoredRecordsARestoreOfARowMarkedMissing", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		for _, id := range []string{"drop-aaaaaaaaaaaaaaaa", "drop-bbbbbbbbbbbbbbbb"} {
			recorded, err := drops.Record(ctx, dropped(id, 41, movedAt))
			require.NoError(t, err)
			require.True(t, recorded)
		}
		marked, err := drops.MarkMissing(ctx, "drop-aaaaaaaaaaaaaaaa")
		require.NoError(t, err)
		require.True(t, marked)
		marked, err = drops.MarkDropped(ctx, "drop-bbbbbbbbbbbbbbbb")
		require.NoError(t, err)
		require.True(t, marked)

		restored, err := drops.MarkRestored(ctx, "drop-aaaaaaaaaaaaaaaa", "octocat")
		require.NoError(t, err)
		assert.True(t, restored)
		restored, err = drops.MarkRestored(ctx, "drop-bbbbbbbbbbbbbbbb", "octocat")
		require.NoError(t, err)
		assert.False(t, restored, "a dropped copy cannot have been restored")

		got, err := drops.Get(ctx, "drop-aaaaaaaaaaaaaaaa")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, storage.PendingDropRestored, got.State)
		assert.Equal(t, "octocat", got.RestoredBy)
		require.NotNil(t, got.RestoredAt)
		got, err = drops.Get(ctx, "drop-bbbbbbbbbbbbbbbb")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, storage.PendingDropDropped, got.State)
	})

	// The sweep lists what the index holds as quarantined on one server, so
	// it can mark the rows whose copy the server no longer holds. Rows of
	// another target, another environment, or that already left the
	// quarantine are not among them.
	t.Run("ListQuarantinedOnTargetReturnsOneServersQuarantinedRows", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		otherTarget := dropped("drop-bbbbbbbbbbbbbbbb", 41, movedAt)
		otherTarget.Target = "shop-staging-2"
		otherEnv := dropped("drop-cccccccccccccccc", 41, movedAt)
		otherEnv.Environment = "production"
		restored := dropped("drop-dddddddddddddddd", 41, movedAt)
		later := dropped("drop-eeeeeeeeeeeeeeee", 42, movedAt.Add(time.Minute))
		for _, drop := range []*storage.PendingDrop{later, dropped("drop-aaaaaaaaaaaaaaaa", 41, movedAt), otherTarget, otherEnv, restored} {
			recorded, err := drops.Record(ctx, drop)
			require.NoError(t, err)
			require.True(t, recorded)
		}
		marked, err := drops.MarkRestored(ctx, "drop-dddddddddddddddd", "octocat")
		require.NoError(t, err)
		require.True(t, marked)

		list, err := drops.ListQuarantinedOnTarget(ctx, "staging", "primary", "shop-staging")
		require.NoError(t, err)
		require.Len(t, list, 2)
		assert.Equal(t, "drop-aaaaaaaaaaaaaaaa", list[0].DropIdentifier)
		assert.Equal(t, "drop-eeeeeeeeeeeeeeee", list[1].DropIdentifier)

		list, err = drops.ListQuarantinedOnTarget(ctx, "staging", "primary", "shop-staging-2")
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, "drop-bbbbbbbbbbbbbbbb", list[0].DropIdentifier)
	})

	// Identity strings are stored folded, so a lookup finds a row whatever
	// spelling the caller that recorded it used.
	t.Run("RecordFoldsIdentityStrings", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		drop := dropped("drop-ffffffffffffffff", 41, movedAt)
		drop.Database = "Shop"
		drop.DatabaseType = "MySQL"
		drop.Environment = "Staging"
		drop.Deployment = "Primary"
		recorded, err := drops.Record(ctx, drop)
		require.NoError(t, err)
		require.True(t, recorded)

		list, err := drops.ListQuarantinedOnTarget(ctx, "STAGING", "primary", "shop-staging")
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, "shop", list[0].Database)
		assert.Equal(t, "mysql", list[0].DatabaseType)
		assert.Equal(t, "staging", list[0].Environment)
		assert.Equal(t, "primary", list[0].Deployment)
	})

	// A copy leaves the quarantine once. Dropping or losing a row that is
	// no longer quarantined changes nothing, so a restored row never reads
	// as dropped.
	t.Run("MarkDroppedAndMarkMissingMoveAQuarantinedRowOnce", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()
		for _, id := range []string{"drop-aaaaaaaaaaaaaaaa", "drop-bbbbbbbbbbbbbbbb", "drop-cccccccccccccccc"} {
			recorded, err := drops.Record(ctx, dropped(id, 41, movedAt))
			require.NoError(t, err)
			require.True(t, recorded)
		}

		marked, err := drops.MarkDropped(ctx, "drop-aaaaaaaaaaaaaaaa")
		require.NoError(t, err)
		assert.True(t, marked)
		marked, err = drops.MarkMissing(ctx, "drop-aaaaaaaaaaaaaaaa")
		require.NoError(t, err)
		assert.False(t, marked, "a dropped row is no longer quarantined")

		marked, err = drops.MarkMissing(ctx, "drop-bbbbbbbbbbbbbbbb")
		require.NoError(t, err)
		assert.True(t, marked)

		marked, err = drops.MarkRestored(ctx, "drop-cccccccccccccccc", "octocat")
		require.NoError(t, err)
		require.True(t, marked)
		marked, err = drops.MarkDropped(ctx, "drop-cccccccccccccccc")
		require.NoError(t, err)
		assert.False(t, marked, "a restored row is no longer quarantined")

		marked, err = drops.MarkDropped(ctx, "drop-0000000000000000")
		require.NoError(t, err)
		assert.False(t, marked, "no row has the ID")

		for id, want := range map[string]storage.PendingDropState{
			"drop-aaaaaaaaaaaaaaaa": storage.PendingDropDropped,
			"drop-bbbbbbbbbbbbbbbb": storage.PendingDropMissing,
			"drop-cccccccccccccccc": storage.PendingDropRestored,
		} {
			got, err := drops.Get(ctx, id)
			require.NoError(t, err)
			require.NotNil(t, got, id)
			assert.Equal(t, want, got.State, id)
		}
	})

	// One instance sweeps at a time. A second sweep while the first runs is
	// refused without running, and the lock is free again once the first
	// returns, whatever it returned.
	t.Run("SweepElectsOneInstanceAtATime", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewStorage(t).PendingDrops()

		var nestedRan bool
		err := drops.Sweep(ctx, func(ctx context.Context) error {
			err := drops.Sweep(ctx, func(context.Context) error {
				nestedRan = true
				return nil
			})
			assert.ErrorIs(t, err, storage.ErrPendingDropsSweepBusy)
			return errors.New("the pass failed")
		})
		require.EqualError(t, err, "the pass failed", "the pass's own error is returned")
		assert.False(t, nestedRan, "the second sweep did not run while the first held the lock")

		var ran bool
		require.NoError(t, drops.Sweep(ctx, func(context.Context) error {
			ran = true
			return nil
		}))
		assert.True(t, ran, "the lock was released after the first sweep returned")
	})

	// A storage failure is an error, never an empty answer a restore could
	// read as "no such table".
	t.Run("UnreachableStorageReturnsErrors", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewUnreachableStorage(t).PendingDrops()
		_, err := drops.Record(ctx, dropped("drop-3e9b0c7d21a4f586", 41, movedAt))
		require.Error(t, err)
		_, err = drops.Get(ctx, "drop-3e9b0c7d21a4f586")
		require.Error(t, err)
		_, err = drops.ListByApply(ctx, 41)
		require.Error(t, err)
		_, err = drops.MarkRestored(ctx, "drop-3e9b0c7d21a4f586", "octocat")
		require.Error(t, err)
		_, err = drops.ListQuarantinedOnTarget(ctx, "staging", "primary", "shop-staging")
		require.Error(t, err)
		_, err = drops.MarkDropped(ctx, "drop-3e9b0c7d21a4f586")
		require.Error(t, err)
		_, err = drops.MarkMissing(ctx, "drop-3e9b0c7d21a4f586")
		require.Error(t, err)
		require.Error(t, drops.Sweep(ctx, func(context.Context) error { return nil }))
	})
}
