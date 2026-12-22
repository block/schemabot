package api

import (
	"context"
	"errors"
	"slices"
	"strings"
)

// ErrApprovalNotComparable marks an approval on an earlier commit that the
// code host cannot compare with the head, so it does not count.
var ErrApprovalNotComparable = errors.New("an approval on an earlier commit cannot be compared with the head")

// Approval is one approving review that still stands on a pull request.
type Approval struct {
	Reviewer string
	// CommitSHA is the commit the reviewer approved, or empty when the code
	// host recorded none.
	CommitSHA string
}

// ApprovalCoverage is whether an approval on an earlier commit still
// describes the pull request's schema change at the head.
type ApprovalCoverage struct {
	Covers bool
	// ChangedPath is the first schema input whose change differs at the head,
	// when the approval does not cover it.
	ChangedPath string
	// BaseOnly reports that ChangedPath has the same content at both commits
	// and differs only in the base branch content each was built on.
	BaseOnly bool
}

// ApprovalFacts are what a code host knows about a pull request's approvers.
// The review gate asks only what its decision needs, in order, so a code host
// reads no more than that.
type ApprovalFacts interface {
	// IsCommandApp reports whether the reviewer is an App that runs commands.
	// Its approval never counts.
	IsCommandApp(reviewer string) bool
	// Authorized reports whether the reviewer may approve the database, and
	// the configured principal that matched.
	Authorized(ctx context.Context, reviewer string) (bool, string, error)
	// Coverage compares an approval on an earlier commit with the head. An
	// error wrapping ErrApprovalNotComparable means the two cannot be
	// compared; any other error means the answer is unknown.
	Coverage(ctx context.Context, approval Approval) (ApprovalCoverage, error)
}

// ApprovalVerdict is the review gate's answer, with the reason each approval
// it checked does not count.
type ApprovalVerdict struct {
	// Approval is the approval that lets the apply proceed, and Principal the
	// principal its reviewer matched. Approval is nil when the gate blocks.
	Approval  *Approval
	Principal string
	// ChangedApprovers approved an earlier commit whose schema change differs
	// at the head. ChangedPaths and ChangedBasePaths name what differs, and
	// StaleApprovals are the approvals whose own change to a ChangedPath
	// differs, so the DDL that changed can be shown.
	ChangedApprovers []string
	ChangedPaths     []string
	ChangedBasePaths []string
	StaleApprovals   []Approval
	// UncomparedApprovers approved an earlier commit that cannot be compared
	// with the head.
	UncomparedApprovers []string
	// UnauthorizedApprovers may not approve the database.
	// UnauthorizedEarlierApprovers are those who approved an earlier commit
	// while re-approval is required, so joining a reviewer team alone would
	// not make their approval count.
	UnauthorizedApprovers        []string
	UnauthorizedEarlierApprovers []string
	// CommandAppApprovers are command Apps, whose approval never counts and
	// which no reviewer setting can make eligible.
	CommandAppApprovers []string
}

// ApprovalRequest is a pull request's standing approvals, judged against its
// head commit.
type ApprovalRequest struct {
	Approvals         []Approval
	Author, HeadSHA   string
	RequireReapproval bool
}

// JudgeApprovals decides whether a pull request's approvals let an apply
// proceed. The author's approval never counts. Without re-approval an
// authorized approval counts on any commit; with it, an earlier one counts only
// when facts proves the schema change is the same at the head. An error from
// facts other than ErrApprovalNotComparable leaves the answer unknown.
func JudgeApprovals(ctx context.Context, request ApprovalRequest, facts ApprovalFacts) (ApprovalVerdict, error) {
	if request.HeadSHA == "" {
		// An approval with no recorded commit would match it and count unchecked.
		return ApprovalVerdict{}, errors.New("judge approvals: the pull request has no head commit")
	}
	var verdict ApprovalVerdict
	for _, approval := range request.headFirst() {
		mustCover := request.RequireReapproval && approval.CommitSHA != request.HeadSHA
		counts, err := verdict.judge(ctx, approval, mustCover, facts)
		if err != nil {
			return ApprovalVerdict{}, err
		}
		if counts {
			verdict.Approval = &approval
			return verdict, nil
		}
	}
	return verdict, nil
}

// headFirst returns the approvals that can count, those of the head first,
// since they need no comparison.
func (r ApprovalRequest) headFirst() []Approval {
	var head, earlier []Approval
	for _, approval := range r.Approvals {
		if strings.EqualFold(approval.Reviewer, r.Author) {
			continue
		}
		if approval.CommitSHA == r.HeadSHA {
			head = append(head, approval)
		} else {
			earlier = append(earlier, approval)
		}
	}
	return slices.Concat(head, earlier)
}

// judge reports whether one approval counts. mustCover is set when it counts
// only if it covers the head.
func (v *ApprovalVerdict) judge(ctx context.Context, approval Approval, mustCover bool, facts ApprovalFacts) (bool, error) {
	admitted, principal, err := v.admits(ctx, approval.Reviewer, mustCover, facts)
	if err != nil {
		return false, err
	}
	if !admitted {
		return false, nil
	}
	if mustCover {
		covers, err := v.covers(ctx, approval, facts)
		if err != nil {
			return false, err
		}
		if !covers {
			return false, nil
		}
	}
	v.Principal = principal
	return true, nil
}

// admits reports whether the reviewer may approve the database at all, with
// the principal they matched, and records why when they may not.
func (v *ApprovalVerdict) admits(ctx context.Context, reviewer string, mustCover bool, facts ApprovalFacts) (bool, string, error) {
	if facts.IsCommandApp(reviewer) {
		v.CommandAppApprovers = append(v.CommandAppApprovers, reviewer)
		return false, "", nil
	}
	authorized, principal, err := facts.Authorized(ctx, reviewer)
	if err != nil {
		return false, "", err
	}
	if !authorized {
		v.UnauthorizedApprovers = append(v.UnauthorizedApprovers, reviewer)
	}
	if !authorized && mustCover {
		v.UnauthorizedEarlierApprovers = append(v.UnauthorizedEarlierApprovers, reviewer)
	}
	return authorized, principal, nil
}

// covers reports whether an authorized approval of an earlier commit covers
// the head, and records why when it does not.
func (v *ApprovalVerdict) covers(ctx context.Context, approval Approval, facts ApprovalFacts) (bool, error) {
	coverage, err := facts.Coverage(ctx, approval)
	if errors.Is(err, ErrApprovalNotComparable) {
		v.UncomparedApprovers = append(v.UncomparedApprovers, approval.Reviewer)
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if coverage.Covers {
		return true, nil
	}
	v.ChangedApprovers = append(v.ChangedApprovers, approval.Reviewer)
	if coverage.BaseOnly {
		v.ChangedBasePaths = appendNew(v.ChangedBasePaths, coverage.ChangedPath)
	} else if coverage.ChangedPath != "" {
		v.ChangedPaths = appendNew(v.ChangedPaths, coverage.ChangedPath)
		v.StaleApprovals = append(v.StaleApprovals, approval)
	}
	return false, nil
}

// appendNew appends value unless values already holds it, ignoring case.
func appendNew(values []string, value string) []string {
	if slices.ContainsFunc(values, func(v string) bool { return strings.EqualFold(v, value) }) {
		return values
	}
	return append(values, value)
}
