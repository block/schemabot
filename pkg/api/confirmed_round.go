package api

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
)

// ApplyConfirm names the plans an apply-confirm is judged by: PinnedPlanID,
// the plan its pending confirmation was given against, and CurrentPlanID, the
// plan stored for its confirm-time re-plan in Environment.
type ApplyConfirm struct{ PinnedPlanID, CurrentPlanID, Environment string }

// ConvergedRoundRefusal is why an apply-confirm whose primary target has
// changes is refused against the comment it acts on, when that comment showed
// the primary target already at the desired schema.
type ConvergedRoundRefusal int

const (
	// ConvergedRoundAccepts means the confirmed comment showed the primary
	// target's own plan, so the gates that hold the re-plan to that plan decide.
	ConvergedRoundAccepts ConvergedRoundRefusal = iota
	// ConvergedRoundPrimaryMoved means the primary target is not the member the
	// confirmed comment showed as converged: the changes it has now are another
	// target's, which the comment may well have shown, but under that target.
	ConvergedRoundPrimaryMoved
	// ConvergedRoundPrimaryGainedWork means the primary target the comment
	// showed as converged has gained changes of its own since.
	ConvergedRoundPrimaryGainedWork
)

// ConfirmedConvergedTargetRound judges the pending confirmation an
// apply-confirm acts on when the primary target has changes, against the
// comment an apply posts when the primary target is already at the desired
// schema and other targets still have work. That comment pins the primary
// target's empty plan and renders the plans the review round stored for the
// other targets, so both are read from storage: an empty pinned plan alone is
// not that comment, since a database with one target has no round of other
// targets' plans for it to have shown. Having found that comment, the
// confirm-time plan, stored as confirm.CurrentPlanID, tells whether the primary target
// with changes is still the member the comment showed as converged, or another
// one that leads the rollout now. A pinned or confirm-time plan that no longer
// loads is an error: what the comment showed, or what the apply would run,
// cannot be told.
//
// A refusal comes with the name of the primary target it is about, as the
// comment named the targets of its round: the converged target when it gained
// changes, and the target that leads the rollout now when that moved.
func (s *Service) ConfirmedConvergedTargetRound(ctx context.Context, confirm ApplyConfirm) (ConvergedRoundRefusal, string, error) {
	pinned, err := s.StoredPlan(ctx, confirm.PinnedPlanID, "confirmed plan")
	if err != nil {
		return ConvergedRoundAccepts, "", err
	}
	if pinned.HasWork() {
		s.logger.Debug("apply-confirm: the confirmed plan has work on the primary target, so its comment was not a converged-target confirmation",
			"database", pinned.Database, "environment", confirm.Environment, "pending_plan_id", confirm.PinnedPlanID)
		return ConvergedRoundAccepts, "", nil
	}
	members, err := s.MemberPlansForReviewRound(ctx, pinned, confirm.Environment)
	if err != nil {
		return ConvergedRoundAccepts, "", fmt.Errorf("load member plans of the confirmed round %s: %w", confirm.PinnedPlanID, err)
	}
	if !RoundHasWork(members) {
		s.logger.Debug("apply-confirm: the confirmed round planned no other target with work, so its comment was not a converged-target confirmation",
			"database", pinned.Database, "environment", confirm.Environment, "pending_plan_id", confirm.PinnedPlanID, "member_plans", len(members))
		return ConvergedRoundAccepts, "", nil
	}
	current, err := s.StoredPlan(ctx, confirm.CurrentPlanID, "confirm-time plan")
	if err != nil {
		return ConvergedRoundAccepts, "", err
	}
	if pinned.MemberID() != current.MemberID() {
		s.logConfirmedPrimaryTargetChanged(pinned, current, confirm.Environment)
		return ConvergedRoundPrimaryMoved, RoundMemberName(current, members), nil
	}
	return ConvergedRoundPrimaryGainedWork, RoundMemberName(pinned, members), nil
}

// ConfirmationCoversPrimaryTarget reports how the primary target's
// confirm-time re-plan, stored as confirm.CurrentPlanID, differs from the plan the
// pending confirmation was given against, when that confirmation was given on a
// rollout's comment. WorkUnchanged means the confirmation covers the re-plan.
//
// Whether it was is read from the confirmed round as well as from the rollout
// at confirm: rolloutAtConfirm says the environment still has several targets,
// and a confirmed round that stored plans for other targets was a rollout's
// even when the topology has since shrunk to the primary target alone. A
// confirmation that neither marks as a rollout's was given for a single target,
// whose re-plan runs under the single-target gates only while it still addresses
// the reviewed member and each statement the confirmed plan also ran still acts
// on the objects that plan recorded. A pinned or confirm-time
// plan that no longer loads is an error: what the comment showed, or what the
// apply would run, cannot be told. tables is set only with WorkObjects: it
// names the tables whose reviewed statements now act on objects the confirmed
// plan did not record, so a refusal over those objects can name them.
func (s *Service) ConfirmationCoversPrimaryTarget(ctx context.Context, confirm ApplyConfirm, rolloutAtConfirm bool) (difference WorkDifference, tables []string, err error) {
	pinned, err := s.StoredPlan(ctx, confirm.PinnedPlanID, "confirmed plan")
	if err != nil {
		return WorkUnchanged, nil, err
	}
	current, err := s.StoredPlan(ctx, confirm.CurrentPlanID, "confirm-time plan")
	if err != nil {
		return WorkUnchanged, nil, err
	}
	if pinned.MemberID() != current.MemberID() {
		s.logConfirmedPrimaryTargetChanged(pinned, current, confirm.Environment)
		return WorkTarget, nil, nil
	}
	if !rolloutAtConfirm {
		confirmedRound, err := s.MemberPlansForReviewRound(ctx, pinned, confirm.Environment)
		if err != nil {
			return WorkUnchanged, nil, fmt.Errorf("load member plans of the confirmed round %s: %w", confirm.PinnedPlanID, err)
		}
		if len(confirmedRound) == 0 {
			if tables := ObjectsChangedSinceReview(pinned, current); len(tables) > 0 {
				s.logger.Info("apply-confirm refused: a reviewed statement now acts on objects the confirmed plan did not record",
					"database", pinned.Database, "environment", confirm.Environment, "pending_plan_id", confirm.PinnedPlanID, "plan_id", confirm.CurrentPlanID, "tables", tables)
				return WorkObjects, tables, nil
			}
			s.logger.Debug("apply-confirm: the confirmed plan was reviewed for a single target, so its re-plan runs under the single-target gates",
				"database", pinned.Database, "environment", confirm.Environment, "pending_plan_id", confirm.PinnedPlanID, "plan_id", confirm.CurrentPlanID)
			return WorkUnchanged, nil, nil
		}
		s.logger.Info("apply-confirm: the confirmed round planned other targets that the rollout no longer has; comparing the primary target's re-plan with the confirmed plan",
			"database", pinned.Database, "environment", confirm.Environment, "pending_plan_id", confirm.PinnedPlanID, "plan_id", confirm.CurrentPlanID, "confirmed_member_plans", len(confirmedRound))
	}
	difference, tables = memberWorkDifferenceAndTables(pinned, current)
	return difference, tables, nil
}

// ConfirmationCoversMemberWork judges whether the comment behind an apply was
// posted with the member work it is about to run. confirm.PinnedPlanID is the
// plan the lock pins: on apply-confirm, the one the confirmation was given
// against, and on an automatic apply, the one the apply command just posted.
//
// A pinned plan covers another target's work only through the rollout round
// stored with it. The apply command runs that round before pinning, and
// whenever another target has work the comment it posts renders every target's
// plan, so a round whose members have work is one whose plans the operator was
// shown. A pin without such a round covers no other target's work.
//
// The targets are planned again before the apply runs, and a schema can change
// in between, so the primary target, when it still has work, and each member
// with work now must run the work the confirmed round planned for it.
func (s *Service) ConfirmationCoversMemberWork(ctx context.Context, confirm ApplyConfirm) (UncoveredWork, error) {
	pinned, err := s.storage.Plans().Get(ctx, confirm.PinnedPlanID)
	if err != nil {
		return UncoveredWork{}, fmt.Errorf("load confirmed plan %s: %w", confirm.PinnedPlanID, err)
	}
	// Unlike StoredPlan, a missing pinned plan refuses the apply rather than failing it.
	if pinned == nil {
		return UncoveredWork{ConfirmedPlanMissing: true}, nil
	}
	current, err := s.StoredPlan(ctx, confirm.CurrentPlanID, "confirm-time plan")
	if err != nil {
		return UncoveredWork{}, err
	}
	// The two plans alone settle the primary member's identity, so a changed
	// primary is refused before the member plans are read: a read that fails
	// afterwards would keep a confirmation already known not to cover the work.
	if pinned.MemberID() != current.MemberID() {
		s.logConfirmedPrimaryTargetChanged(pinned, current, confirm.Environment)
		return UncoveredWork{Difference: WorkTarget}, nil
	}
	confirmed, err := s.MemberPlansForReviewRound(ctx, pinned, confirm.Environment)
	if err != nil {
		return UncoveredWork{}, fmt.Errorf("load member plans of the confirmed round: %w", err)
	}
	now, err := s.MemberPlansForReviewRound(ctx, current, confirm.Environment)
	if err != nil {
		return UncoveredWork{}, fmt.Errorf("load member plans of the confirm-time round: %w", err)
	}
	return RoundCoversWork(pinned, current, confirmed, now), nil
}

// logConfirmedPrimaryTargetChanged logs an apply-confirm refused because the
// rollout is led by another member than the one the confirmation was given under.
func (s *Service) logConfirmedPrimaryTargetChanged(pinned, current *storage.Plan, environment string) {
	s.logger.Info("apply-confirm refused: the primary member changed; a fresh apply must review the current targets",
		"repo", current.Repository, "pr", current.PullRequest, "head_sha", current.HeadSHA,
		"database", current.Database, "database_type", current.DatabaseType, "environment", environment,
		"pending_plan_id", pinned.PlanIdentifier, "plan_id", current.PlanIdentifier,
		"confirmed_deployment", pinned.Deployment, "confirmed_target", pinned.Target,
		"current_deployment", current.Deployment, "current_target", current.Target)
}

// RoundHasWork reports whether any target's plan in a review round has work.
func RoundHasWork(members map[string]*storage.Plan) bool {
	for _, member := range members {
		if member.HasWork() {
			return true
		}
	}
	return false
}

// RoundMemberName names target the way the comment of its review round named
// it: by its deployment, qualified with the target when another member of the
// round routes through the same deployment.
func RoundMemberName(target *storage.Plan, round map[string]*storage.Plan) string {
	named := routing.ExecutionTarget{Deployment: target.Deployment, Target: target.Target}
	members := []routing.ExecutionTarget{named}
	for _, member := range round {
		other := routing.ExecutionTarget{Deployment: member.Deployment, Target: member.Target}
		if other.MemberID() == named.MemberID() {
			continue
		}
		members = append(members, other)
	}
	return routing.DisplayNames(members)[0]
}
