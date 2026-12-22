package api

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/storage"
)

// ConfirmationPin is the pending confirmation a pull request's apply lock
// carries: the plan whose comment the operator reviewed, which apply-confirm
// loads rather than whatever plan is newest, and the copies that comment says
// are destroyed, so a discard they agreed to can be told from one that
// appeared after they were asked.
type ConfirmationPin struct {
	Database        string
	DatabaseType    string
	Repository      string
	PullRequest     int
	PlanID          string
	DisclosedCopies []storage.DisclosedCopy
}

// PinConfirmation pins c on the pull request's apply lock, but only while the
// lock is as the caller observed it: free when observed is nil, or this pull
// request's lock with observed's pending plan, and only observed's row when it
// names one. A rollback or another apply can pin the lock meanwhile, and its
// pin is never replaced by a plan the operator did not see alongside it, nor
// is a released lock re-created: both return storage.ErrLockIntentChanged, and
// another owner's lock storage.ErrLockHeld. An observed lock with neither a
// row nor a pending plan cannot be told from a free one, so it is refused.
// It returns the lock it wrote.
func (s *Service) PinConfirmation(ctx context.Context, c ConfirmationPin, observed *storage.Lock) (*storage.Lock, error) {
	lock := &storage.Lock{
		DatabaseName:    c.Database,
		DatabaseType:    c.DatabaseType,
		Owner:           fmt.Sprintf("%s#%d", c.Repository, c.PullRequest),
		Repository:      c.Repository,
		PullRequest:     c.PullRequest,
		PendingPlanID:   c.PlanID,
		DisclosedCopies: c.DisclosedCopies,
	}
	observedPlanID := ""
	if observed != nil {
		if observed.ID == 0 && observed.PendingPlanID == "" {
			return nil, fmt.Errorf("pin plan %s on the apply lock of %s (%s): the lock observed carries no pending confirmation to move",
				c.PlanID, c.Database, c.DatabaseType)
		}
		lock.ID, observedPlanID = observed.ID, observed.PendingPlanID
	}
	if err := s.storage.Locks().AcquireIfPendingPlanID(ctx, lock, observedPlanID); err != nil {
		return nil, fmt.Errorf("pin plan %s on the apply lock of %s (%s) observed with pending plan %q: %w",
			c.PlanID, c.Database, c.DatabaseType, observedPlanID, err)
	}
	return lock, nil
}
