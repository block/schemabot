package commands

import (
	"errors"
	"fmt"
	"os"

	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// UnlockCmd releases a database lock.
type UnlockCmd struct {
	Database string `short:"d" required:"" help:"Database name"`
	Type     string `short:"t" help:"Database type registered with the server" default:"mysql"`
	Force    bool   `help:"Force release lock (bypass ownership check). Asks for confirmation before releasing another owner's lock"`
	// AutoApprove answers the confirmation --force asks before it releases a
	// lock another owner holds.
	AutoApprove bool `short:"y" help:"Skip confirmation prompt" name:"auto-approve"`
	JSON        bool `help:"Print one JSON acknowledgement instead of text. Releasing another owner's lock then requires --auto-approve"`
}

// Unlock outcomes reported by --json.
const (
	// unlockOutcomeReleased means the lock was released.
	unlockOutcomeReleased = "released"
	// unlockOutcomeNoLock means no lock was held under the requested database
	// type, so nothing was released.
	unlockOutcomeNoLock = "no_lock"
)

// unlockAck is the document unlock prints with --json. A lock belongs to a
// database rather than an apply, so it names the database and type. A
// refusal, such as a lock held by another owner without --force, prints
// nothing to stdout and exits non-zero.
type unlockAck struct {
	Operation    string `json:"operation"`
	Database     string `json:"database"`
	DatabaseType string `json:"database_type"`
	Outcome      string `json:"outcome"`
	// PreviousOwner is the owner of another owner's lock --force released,
	// and empty when the lock released was this command's own.
	PreviousOwner string `json:"previous_owner,omitempty"`
	// LockedAsType is the database type a lock on this database is held
	// under, when no lock was found under the requested type.
	LockedAsType string `json:"locked_as_type,omitempty"`
}

// Run executes the unlock command.
func (cmd *UnlockCmd) Run(g *Globals) error {
	// Lock records are keyed canonically, so every message below echoes the
	// stored identity of the lock rather than the flag spelling.
	database := storage.CanonicalKey(cmd.Database)
	dbType := storage.CanonicalKey(cmd.Type)

	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}

	owner := client.GenerateCLIOwner()

	if cmd.Force {
		// Force release - get lock info first to show previous owner
		var existingLock *client.LockInfo
		err := withLoading("Checking database lock...", !cmd.JSON, func() error {
			var lockErr error
			existingLock, lockErr = client.GetLock(ep, database, dbType)
			return lockErr
		})
		if err != nil {
			return fmt.Errorf("check lock: %w", err)
		}
		if existingLock == nil {
			return reportNoLockFound(ep, database, dbType, cmd.JSON)
		}

		// Taking over another owner's lock is asked about before anything is
		// sent to the server. A lock this command's owner holds is released
		// without a question, as an owned release is.
		if heldByAnotherOwner(existingLock, owner) && !cmd.AutoApprove {
			if cmd.JSON {
				return fmt.Errorf("the lock on %s (%s) is held by %s and --json cannot ask for confirmation, so it was not released. Add -y to release it without asking",
					database, dbType, ui.TerminalSafeLine(existingLock.Owner))
			}
			if !stdinIsTerminal() {
				return errLockTakeoverNeedsApproval(database, dbType, existingLock, "it was not released", "release it")
			}
			if existingLock.ID < 1 {
				return errLockTakeoverUnidentified(database, dbType, existingLock, "it was not released", "release it")
			}
			templates.WriteLockTakeoverWarning(lockHolderData(database, dbType, existingLock), templates.UnlockTakeoverConsequence)
			confirmed, err := confirmAction(templates.UnlockTakeoverPrompt, "\nLock not changed.")
			if err != nil {
				return err
			}
			if !confirmed {
				return nil
			}
			// The answer covers the lock the prompt named. A lock released or
			// taken again while the prompt was open is not that lock.
			var current *client.LockInfo
			if err := withLoading("Checking database lock...", !cmd.JSON, func() error {
				var lockErr error
				current, lockErr = client.GetLock(ep, database, dbType)
				return lockErr
			}); err != nil {
				return fmt.Errorf("check lock: %w", err)
			}
			if current == nil {
				return reportNoLockFound(ep, database, dbType, cmd.JSON)
			}
			if !sameLockHeld(existingLock, current) {
				return errLockChangedSincePrompt(database, dbType, current)
			}
		}

		err = withLoading("Releasing database lock...", !cmd.JSON, func() error {
			return client.ForceReleaseLock(ep, database, dbType, existingLock.ID)
		})
		if errors.Is(err, client.ErrLockNotFound) {
			return reportNoLockFound(ep, database, dbType, cmd.JSON)
		}
		if errors.Is(err, client.ErrLockReplaced) {
			return errLockReplacedSinceChecked(ep, database, dbType, "nothing was released", !cmd.JSON, err)
		}
		if err != nil {
			return fmt.Errorf("force release lock: %w", err)
		}
		if cmd.JSON {
			ack := unlockAck{Operation: "unlock", Database: database, DatabaseType: dbType, Outcome: unlockOutcomeReleased}
			if heldByAnotherOwner(existingLock, owner) {
				ack.PreviousOwner = existingLock.Owner
			}
			return writeJSON(ack)
		}
		templates.WriteLockForceReleased(database, dbType, existingLock.Owner)
		return nil
	}

	// Normal release - ownership required
	err = withLoading("Releasing database lock...", !cmd.JSON, func() error {
		return client.ReleaseLock(ep, database, dbType, owner)
	})
	if errors.Is(err, client.ErrLockNotFound) {
		return reportNoLockFound(ep, database, dbType, cmd.JSON)
	}
	if errors.Is(err, client.ErrLockNotOwned) {
		// Show current owner
		var existingLock *client.LockInfo
		getErr := withLoading("Checking database lock...", !cmd.JSON, func() error {
			var lockErr error
			existingLock, lockErr = client.GetLock(ep, database, dbType)
			return lockErr
		})
		if getErr != nil || existingLock == nil {
			return err
		}
		if cmd.JSON {
			return &refusalError{
				text: fmt.Sprintf("the lock on %s (%s) is held by %s, so it was not released. Only its owner can release it, unless you pass --force",
					database, dbType, ui.TerminalSafeLine(existingLock.Owner)),
				cause: err,
			}
		}
		templates.WriteUnlockNotOwned(database, dbType, existingLock.Owner)
		return ErrSilent
	}
	if err != nil {
		return fmt.Errorf("release lock: %w", err)
	}

	if cmd.JSON {
		return writeJSON(unlockAck{Operation: "unlock", Database: database, DatabaseType: dbType, Outcome: unlockOutcomeReleased})
	}
	templates.WriteLockReleased(database, dbType)
	return nil
}

// reportNoLockFound explains a missing lock. Lock lookups are keyed by
// (database, type) and the type flag defaults to mysql, so an operator
// releasing a vitess (or strata/postgres) database lock without -t searches
// the wrong namespace. When the database is locked under a different type,
// name that lock and the command that targets it instead of reporting a bare
// miss. With asJSON it prints the no_lock acknowledgement, naming the other
// type in locked_as_type, and a failed scan goes to stderr.
func reportNoLockFound(ep, database, dbType string, asJSON bool) error {
	var locks []*client.LockInfo
	err := withLoading("Checking database locks...", !asJSON, func() error {
		var listErr error
		locks, listErr = client.ListLocks(ep)
		return listErr
	})
	ack := unlockAck{Operation: "unlock", Database: database, DatabaseType: dbType, Outcome: unlockOutcomeNoLock}
	if err != nil {
		if asJSON {
			fmt.Fprintf(os.Stderr, "Could not check for locks under other database types: %s\n", ui.TerminalSafeInline(err.Error()))
			return writeJSON(ack)
		}
		templates.WriteNoLockFound(database, dbType)
		templates.WriteLockTypeScanFailed(err)
		return nil
	}
	if other := lockUnderOtherType(locks, database, dbType); other != nil {
		if asJSON {
			ack.LockedAsType = storage.CanonicalKey(other.DatabaseType)
			return writeJSON(ack)
		}
		templates.WriteLockExistsUnderOtherType(database, dbType, storage.CanonicalKey(other.DatabaseType))
		return nil
	}
	if asJSON {
		return writeJSON(ack)
	}
	templates.WriteNoLockFound(database, dbType)
	return nil
}

// lockUnderOtherType returns a lock held on the database under a database
// type other than the requested one, or nil if none exists. Both sides are
// compared canonically: locks have no expiry, so a row written before the
// server folded lock keys can still be listed in its original spelling.
func lockUnderOtherType(locks []*client.LockInfo, database, dbType string) *client.LockInfo {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	for _, lock := range locks {
		if storage.CanonicalKey(lock.Database) == database && storage.CanonicalKey(lock.DatabaseType) != dbType {
			return lock
		}
	}
	return nil
}
