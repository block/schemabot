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
		"so the lock released could not be checked against the one you approve, and %s. Add -y to %s without asking, "+
		"or upgrade the server", database, dbType, ui.TerminalSafeLine(lock.Owner), notDone, instead)
}

// errLockChangedSincePrompt is the refusal for a forced command whose lock is
// no longer the one the prompt named when it goes to release it.
func errLockChangedSincePrompt(database, dbType string, lock *client.LockInfo) error {
	return fmt.Errorf("the lock on %s (%s) is now held by %s, a lock you were not shown, so nothing was changed; run the command again to review it",
		database, dbType, ui.TerminalSafeLine(lock.Owner))
}

// errLockReplacedSinceChecked is the refusal for a force release whose lock
// was released and taken again after the command checked it. The server left
// the lock held now as it is, so the refusal reads it and names who holds it,
// and says what is true without the holder when that read fails. notDone says
// what the command left undone, showLoading whether to show a spinner while
// reading, and cause is the server's refusal, kept so --json reports its
// error code.
func errLockReplacedSinceChecked(ep, database, dbType, notDone string, showLoading bool, cause error) error {
	var current *client.LockInfo
	err := withLoading("Checking database lock...", showLoading, func() error {
		var lockErr error
		current, lockErr = client.GetLock(ep, database, dbType)
		return lockErr
	})
	var text string
	switch {
	case err != nil:
		slog.Warn("could not read the lock held now after a forced release was refused because the lock was taken again; the refusal will not name the holder",
			"database", database, "database_type", dbType, "error", err)
		text = fmt.Sprintf("the lock on %s (%s) was released and taken again after it was checked, so %s; run the command again to review the lock held now",
			database, dbType, notDone)
	case current == nil:
		text = fmt.Sprintf("the lock on %s (%s) was released and taken again after it was checked, and no lock is held on it now, so %s; run the command again if you still need to",
			database, dbType, notDone)
	default:
		text = fmt.Sprintf("the lock on %s (%s) was released and taken again after it was checked and is now held by %s, so %s; run the command again to review it",
			database, dbType, ui.TerminalSafeLine(current.Owner), notDone)
	}
	return &refusalError{text: text, cause: cause}
}

// errLockTakeoverNeedsApproval is the refusal for a forced command that would
// take a lock from another owner when nothing can ask the operator. The holder
// is whatever the caller that took the lock named itself, so its control runes
// are removed. notDone says what the command left undone.
func errLockTakeoverNeedsApproval(database, dbType string, lock *client.LockInfo, notDone, instead string) error {
	return fmt.Errorf("the lock on %s (%s) is held by %s and there is no terminal to ask you on, so %s; add -y to %s without asking",
		database, dbType, ui.TerminalSafeLine(lock.Owner), notDone, instead)
}
