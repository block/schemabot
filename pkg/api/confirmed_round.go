package api

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
)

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
// confirm-time plan, stored as currentPlanID, tells whether the primary target
// with changes is still the member the comment showed as converged, or another
// one that leads the rollout now. A pinned or confirm-time plan that no longer
// loads is an error: what the comment showed, or what the apply would run,
// cannot be told.
//
// A refusal comes with the name of the primary target it is about, as the
// comment named the targets of its round: the converged target when it gained
// changes, and the target that leads the rollout now when that moved.
func (s *Service) ConfirmedConvergedTargetRound(ctx context.Context, pinnedPlanID, currentPlanID, environment string) (ConvergedRoundRefusal, string, error) {
	pinned, err := s.storedPlan(ctx, pinnedPlanID, "confirmed plan")
	if err != nil {
		return ConvergedRoundAccepts, "", err
	}
	if pinned.HasWork() {
		s.logger.Debug("apply-confirm: the confirmed plan has work on the primary target, so its comment was not a converged-target confirmation",
			"database", pinned.Database, "environment", environment, "pending_plan_id", pinnedPlanID)
		return ConvergedRoundAccepts, "", nil
	}
	members, err := s.MemberPlansForReviewRound(ctx, pinned, environment)
	if err != nil {
		return ConvergedRoundAccepts, "", fmt.Errorf("load member plans of the confirmed round %s: %w", pinnedPlanID, err)
	}
	if !RoundHasWork(members) {
		s.logger.Debug("apply-confirm: the confirmed round planned no other target with work, so its comment was not a converged-target confirmation",
			"database", pinned.Database, "environment", environment, "pending_plan_id", pinnedPlanID, "member_plans", len(members))
		return ConvergedRoundAccepts, "", nil
	}
	current, err := s.storedPlan(ctx, currentPlanID, "confirm-time plan")
	if err != nil {
		return ConvergedRoundAccepts, "", err
	}
	if pinned.MemberID() != current.MemberID() {
		s.LogConfirmedPrimaryTargetChanged(pinned, current, environment)
		return ConvergedRoundPrimaryMoved, RoundMemberName(current, members), nil
	}
	return ConvergedRoundPrimaryGainedWork, RoundMemberName(pinned, members), nil
}

// LogConfirmedPrimaryTargetChanged logs an apply-confirm refused because the
// rollout is led by another member than the one the confirmation was given under.
func (s *Service) LogConfirmedPrimaryTargetChanged(pinned, current *storage.Plan, environment string) {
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
