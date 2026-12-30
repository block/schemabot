//go:build integration

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

func TestMySQLMergeGateClaimsDoNotSerialize(t *testing.T) {
	clearTables(t)
	testMergeGateClaimsDoNotSerialize(t, NewMySQL(testDB))
}

func TestPostgresMergeGateClaimsDoNotSerialize(t *testing.T) {
	db, _, _ := startStoragePostgres(t, "merge_gate_claim_contention")
	applyPostgresTestSchema(t, db)
	testMergeGateClaimsDoNotSerialize(t, NewPostgres(db))
}

// Two SchemaBot instances claim merge gate requests while several are queued.
// The first instance's claim still holds its transaction open when the second
// claims, so the second must skip only the row the first locked and take the
// next oldest one. A claim that locks every claimable row before LIMIT 1
// applies leaves the second instance with nothing, and merge gate work runs
// one request at a time across the whole fleet.
func testMergeGateClaimsDoNotSerialize(t *testing.T, store *Storage) {
	const queued = 5
	ids := make([]int64, 0, queued)
	for applyID := int64(1); applyID <= queued; applyID++ {
		ids = append(ids, recordQueuedMergeGateRequest(t, store, applyID))
	}

	held := holdMergeGateClaim(t, store)
	assert.Equal(t, ids[0], held, "the first claim takes the oldest request")

	claimed, err := store.MergeGateRequests().ClaimNext(claimContext(t), "instance-b", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed, "a second claim while the first is open must find the next queued request, not nothing")
	assert.Equal(t, ids[1], claimed.ID, "the second claim takes the next oldest request")
	assert.Equal(t, "instance-b", claimed.LeaseOwner)
}

// recordQueuedMergeGateRequest records one pending request for a synthetic
// apply id and returns its row id.
func recordQueuedMergeGateRequest(t *testing.T, store *Storage, applyID int64) int64 {
	t.Helper()
	req := &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: "apply_claim_contention",
		Environment:     "staging",
		DatabaseType:    storage.DatabaseTypeMySQL,
		DatabaseName:    "testdb",
		Repository:      "org/repo",
	}
	recorded, err := store.MergeGateRequests().Record(t.Context(), req)
	require.NoError(t, err)
	require.True(t, recorded)
	return req.ID
}

// holdMergeGateClaim runs ClaimNext's claim query in a transaction it leaves
// open until the test ends, the way an instance holds its claim between the
// lock and the commit, and returns the id it locked.
func holdMergeGateClaim(t *testing.T, store *Storage) int64 {
	t.Helper()
	claims := store.mergeGateRequests
	tx, err := claims.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := tx.Rollback()
		if errors.Is(err, sql.ErrTxDone) || errors.Is(err, context.Canceled) {
			return
		}
		assert.NoError(t, err, "roll back the transaction holding the claim")
	})
	var id int64
	require.NoError(t, tx.QueryRowContext(claimContext(t), claims.claimNextQuery(), mergeGateClaimableArgs()...).Scan(&id))
	return id
}
