package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func TestLatestApplyByCheckKey(t *testing.T) {
	applies := []*storage.Apply{
		{
			ID:           1,
			Database:     "orders",
			DatabaseType: "mysql",
			Environment:  "staging",
			State:        state.Apply.Completed,
		},
		{
			ID:           2,
			Database:     "orders",
			DatabaseType: "mysql",
			Environment:  "staging",
			State:        state.Apply.Running,
		},
		{
			ID:           3,
			Database:     "orders",
			DatabaseType: "vitess",
			Environment:  "staging",
			State:        state.Apply.Completed,
		},
		{
			ID:           5,
			Database:     "users",
			DatabaseType: "mysql",
			Environment:  "staging",
			State:        state.Apply.Failed,
		},
		{
			ID:           4,
			Database:     "users",
			DatabaseType: "mysql",
			Environment:  "staging",
			State:        state.Apply.Completed,
		},
	}

	latest := latestApplyByCheckKey(applies)

	mysqlOrders := latest[applyCheckKey{environment: "staging", databaseType: "mysql", databaseName: "orders"}]
	require.NotNil(t, mysqlOrders)
	assert.Equal(t, state.Apply.Running, mysqlOrders.State)

	vitessOrders := latest[applyCheckKey{environment: "staging", databaseType: "vitess", databaseName: "orders"}]
	require.NotNil(t, vitessOrders)
	assert.Equal(t, state.Apply.Completed, vitessOrders.State)

	mysqlUsers := latest[applyCheckKey{environment: "staging", databaseType: "mysql", databaseName: "users"}]
	require.NotNil(t, mysqlUsers)
	assert.Equal(t, int64(5), mysqlUsers.ID)
	assert.Equal(t, state.Apply.Failed, mysqlUsers.State)
}

// A skip line about stored check state names the apply that owns the row by
// the same string identifier as the apply_id beside it, so an operator can see
// which apply holds the check without translating an internal row id.
func TestCheckOwnerApplyIDNamesTheOwnerByItsIdentifier(t *testing.T) {
	owner := &storage.Apply{ID: 41, ApplyIdentifier: "apply-owner"}

	t.Run("resolves from the applies already loaded without a lookup", func(t *testing.T) {
		st := newActiveApplyStorage(nil)
		h, _, _ := newTestHandlerWithStorage(t, st)
		got := h.checkOwnerApplyID(t.Context(), &storage.Check{ApplyID: 41}, []*storage.Apply{{ID: 7, ApplyIdentifier: "apply-other"}, owner})
		assert.Equal(t, "apply-owner", got)
		assert.Equal(t, 0, st.applyReads())
	})

	t.Run("looks the owner up when no loaded apply matches", func(t *testing.T) {
		st := newActiveApplyStorage(owner)
		h, _, _ := newTestHandlerWithStorage(t, st)
		got := h.checkOwnerApplyID(t.Context(), &storage.Check{ApplyID: 41}, []*storage.Apply{{ID: 7, ApplyIdentifier: "apply-other"}})
		assert.Equal(t, "apply-owner", got)
		assert.Equal(t, 1, st.applyReads())
	})

	t.Run("names the owner unknown when its row is gone", func(t *testing.T) {
		st := newActiveApplyStorage(nil)
		h, _, _ := newTestHandlerWithStorage(t, st)
		assert.Equal(t, checkOwnerUnknown, h.checkOwnerApplyID(t.Context(), &storage.Check{ApplyID: 41}, nil))
	})

	t.Run("names no owner for a row no apply holds", func(t *testing.T) {
		st := newActiveApplyStorage(owner)
		h, _, _ := newTestHandlerWithStorage(t, st)
		assert.Empty(t, h.checkOwnerApplyID(t.Context(), &storage.Check{}, nil))
		assert.Equal(t, 0, st.applyReads())
	})
}
