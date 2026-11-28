package commands

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
)

// lockReplacedRefusal is the answer a server gives a forced release that named a
// lock when a different lock holds the database.
var lockReplacedRefusal = apitypes.ErrorResponse{
	Error:     `lock on database "orders" is no longer the lock this release named: lock 4 holds it now, not lock 3`,
	ErrorCode: apitypes.ErrCodeLockReplaced,
}

// replacementLock is the lock that holds orders (mysql) after another owner
// took it in place of anotherOwnersLock.
func replacementLock() *client.LockInfo {
	replacement := anotherOwnersLock()
	replacement.ID = 4
	replacement.Owner = "octo-org/orders#9"
	return replacement
}

// A forced unlock under -y names the lock it looked up, so the server removes
// that lock and no other.
func TestUnlockCmdForceWithYesNamesTheLockItShowed(t *testing.T) {
	srv := &lockTestServer{held: anotherOwnersLock(), releaseStatus: http.StatusOK, releaseBody: map[string]any{}}
	endpoint := srv.start(t)

	out, err := runApprovedForceUnlockCmd(endpoint)
	require.NoError(t, err)
	assert.Contains(t, out, "Force released lock for orders (mysql)\n   Previous owner: octo-org/orders#7\n")
	assert.Equal(t, []map[string]any{{
		"database": "orders", "database_type": "mysql", "force": true, "id": float64(3),
	}}, srv.releases)
}

// Another lock took the database after the operator was shown the lock. The
// server refuses the release, so the command exits non-zero naming the lock held
// now, releases nothing, and does not send the release again.
func TestUnlockCmdForceStopsWhenTheLockChangedSinceItWasShown(t *testing.T) {
	srv := &lockTestServer{
		held: anotherOwnersLock(), heldLater: replacementLock(),
		releaseStatus: http.StatusConflict, releaseBody: lockReplacedRefusal,
	}
	endpoint := srv.start(t)

	out, err := runApprovedForceUnlockCmd(endpoint)
	require.Error(t, err)
	assert.Equal(t, 1, ExitCodeFor(err))
	assert.Equal(t, "the lock on orders (mysql) is now held by octo-org/orders#9, a lock you were not shown, "+
		"so nothing was changed; run the command again to review it", err.Error())
	assert.NotContains(t, out, "Force released")
	require.Len(t, srv.releases, 1, "a refused release must not be repeated, with or without the ID")
	assert.Equal(t, float64(3), srv.releases[0]["id"])
}

// The same refusal holds after the operator answered the prompt: the lock the
// prompt named is the one the release names, and a different lock is left held.
func TestUnlockCmdForceConfirmedStopsWhenTheLockChangedAfterTheAnswer(t *testing.T) {
	// The first two lookups, before and after the prompt, find the lock shown;
	// the lookup after the refusal finds the lock held now.
	srv := &lockTestServer{
		held: anotherOwnersLock(), heldLater: replacementLock(), heldLaterFrom: 3,
		releaseStatus: http.StatusConflict, releaseBody: lockReplacedRefusal,
	}
	endpoint := srv.start(t)
	answerAtTerminal(t, "yes\n")

	out, err := runUnlockCmd(endpoint, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is now held by octo-org/orders#9")
	assert.NotContains(t, out, "Force released")
	require.Len(t, srv.releases, 1)
}

// When the lock held now cannot be read after the refusal, the command still
// reports that nothing was released, without naming a holder it does not know.
func TestUnlockCmdForceLockChangedWithHolderUnknown(t *testing.T) {
	for name, tt := range map[string]struct {
		laterStatus int
		want        string
	}{
		"the lock is gone": {
			laterStatus: http.StatusNotFound,
			want:        "the lock on orders (mysql) changed after you were shown it and is no longer held, so nothing was released",
		},
		"the lookup fails": {
			laterStatus: http.StatusInternalServerError,
			want: "the lock on orders (mysql) changed after you were shown it, so nothing was released; " +
				"run the command again to review the lock held now",
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := &lockTestServer{
				held: anotherOwnersLock(), laterLookupStatus: tt.laterStatus,
				releaseStatus: http.StatusConflict, releaseBody: lockReplacedRefusal,
			}
			endpoint := srv.start(t)

			out, err := runApprovedForceUnlockCmd(endpoint)
			require.Error(t, err)
			assert.Equal(t, 1, ExitCodeFor(err))
			assert.Equal(t, tt.want, err.Error())
			assert.NotContains(t, out, "Force released")
			require.Len(t, srv.releases, 1, "a refused release must not be repeated")
		})
	}
}

// A server that predates releasing a lock by its ID answers the release 400. The
// command does not repeat it without the ID, which would remove whichever lock
// is held, and tells the operator to upgrade the server.
func TestUnlockCmdForceIsRefusedByAServerThatCannotReleaseByID(t *testing.T) {
	srv := &lockTestServer{
		held: anotherOwnersLock(), releaseStatus: http.StatusBadRequest,
		releaseBody: apitypes.ErrorResponse{Error: "id cannot be combined with force: a forced release removes whichever lock is held"},
	}
	endpoint := srv.start(t)

	out, err := runApprovedForceUnlockCmd(endpoint)
	require.Error(t, err)
	assert.Equal(t, 1, ExitCodeFor(err))
	assert.Equal(t, "this SchemaBot server cannot release a lock by its ID, so the lock on orders (mysql) was not released; "+
		"upgrade the server to release it with --force", err.Error())
	assert.NotContains(t, out, "Force released")
	require.Len(t, srv.releases, 1, "the release must not be repeated without the ID")
	assert.Equal(t, float64(3), srv.releases[0]["id"])
}

// A server that reports no lock IDs leaves nothing to name, so a forced unlock
// under -y releases without an ID, as it did before locks carried one.
func TestUnlockCmdForceWithYesReleasesWithoutAnIDWhenTheServerReportsNone(t *testing.T) {
	held := anotherOwnersLock()
	held.ID = 0
	srv := &lockTestServer{held: held, releaseStatus: http.StatusOK, releaseBody: map[string]any{}}
	endpoint := srv.start(t)

	_, err := runApprovedForceUnlockCmd(endpoint)
	require.NoError(t, err)
	assert.Equal(t, []map[string]any{{"database": "orders", "database_type": "mysql", "force": true}}, srv.releases)
}
