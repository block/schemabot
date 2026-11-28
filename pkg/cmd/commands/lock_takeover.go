package commands

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ui"
)

// stdinIsTerminal reports whether a person can answer a prompt. It is a
// variable so tests can stand in for a terminal.
var stdinIsTerminal = func() bool { return ui.IsTerminal(os.Stdin) }

// heldByAnotherOwner reports whether a lock exists and its owner is not the
// given owner. A lock this command's owner already holds, and no lock at all,
// are not taken from anyone.
func heldByAnotherOwner(lock *client.LockInfo, owner string) bool {
	return lock != nil && lock.Owner != owner
}

// sameLockHeld reports whether two lookups found the same lock: the same
// owner, and the same lock row when the server reports one. A lock released and
// taken again between the lookups is a different lock.
func sameLockHeld(a, b *client.LockInfo) bool {
	return a != nil && b != nil && a.Owner == b.Owner && a.ID == b.ID
}

// lockHolderData is the lock record as the takeover warning shows it.
func lockHolderData(database, dbType string, lock *client.LockInfo) templates.LockConflictData {
	return templates.LockConflictData{
		Database:     database,
		DatabaseType: dbType,
		Owner:        lock.Owner,
		Repository:   lock.Repository,
		PullRequest:  lock.PullRequest,
		CreatedAt:    lock.CreatedAt,
	}
}

// errLockTakeoverUnidentified is the refusal for a forced command that would
// ask before taking another owner's lock from a server that does not report
// which lock row it read. Without the row, a lock released and taken again by
// the same owner reads the same as the one the prompt named, so the answer
// could not be held to the lock it was given for.
func errLockTakeoverUnidentified(database, dbType string, lock *client.LockInfo, notDone, instead string) error {
	return fmt.Errorf("the lock on %s (%s) is held by %s, and this SchemaBot server does not report lock IDs, "+
		"so the lock released could not be checked against the one you approve; %s. Add -y to %s without asking, "+
		"or upgrade the server", database, dbType, ui.TerminalSafeLine(lock.Owner), notDone, instead)
}

// errLockChangedSincePrompt is the refusal for a forced command whose lock is
// no longer the one the prompt named when it goes to release it.
func errLockChangedSincePrompt(database, dbType string, lock *client.LockInfo) error {
	return fmt.Errorf("the lock on %s (%s) is now held by %s, a lock you were not shown, so nothing was changed; run the command again to review it",
		database, dbType, ui.TerminalSafeLine(lock.Owner))
}

// errForceReleaseByIDUnsupported is the refusal for a forced release that named
// the lock it showed to a server that cannot release a lock by its ID. The
// release is not repeated without the ID, since that would remove whichever lock
// is held when it arrives.
func errForceReleaseByIDUnsupported(database, dbType string) error {
	return fmt.Errorf("this SchemaBot server cannot release a lock by its ID, so the lock on %s (%s) was not released; "+
		"upgrade the server to release it with --force", database, dbType)
}

// forceReleaseReplacedError is the refusal for a forced release the server
// answered with a different lock held than the one named. It reads the lock held
// now so the operator is told who holds it, and says what is true without it
// when the read fails.
func forceReleaseReplacedError(ep, database, dbType string) error {
	var current *client.LockInfo
	err := withLoading("Checking database lock...", true, func() error {
		var lockErr error
		current, lockErr = client.GetLock(ep, database, dbType)
		return lockErr
	})
	switch {
	case err != nil:
		slog.Debug("could not read the lock held now after a forced release was refused", "database", database, "database_type", dbType, "error", err)
		return fmt.Errorf("the lock on %s (%s) changed after you were shown it, so nothing was released; run the command again to review the lock held now",
			database, dbType)
	case current == nil:
		return fmt.Errorf("the lock on %s (%s) changed after you were shown it and is no longer held, so nothing was released",
			database, dbType)
	default:
		return errLockChangedSincePrompt(database, dbType, current)
	}
}

// errLockTakeoverNeedsApproval is the refusal for a forced command that would
// take a lock from another owner when nothing can ask the operator. The holder
// is whatever the caller that took the lock named itself, so its control runes
// are removed. notDone says what the command left undone.
func errLockTakeoverNeedsApproval(database, dbType string, lock *client.LockInfo, notDone, instead string) error {
	return fmt.Errorf("the lock on %s (%s) is held by %s and there is no terminal to ask you on, so %s; add -y to %s without asking",
		database, dbType, ui.TerminalSafeLine(lock.Owner), notDone, instead)
}
