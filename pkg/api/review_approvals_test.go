package api

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeApprovalFacts authorizes the reviewers in principals, and covers or
// changes each earlier commit as coverage says. A commit missing from coverage
// cannot be compared, and "down" cannot be read at all.
type fakeApprovalFacts struct{ compared []string }

var (
	reviewPrincipals = map[string]string{"alice": "user:alice", "bob": "user:bob", "carol": "user:carol", "dave": "team:admins"}
	reviewCoverage   = map[string]ApprovalCoverage{
		"same":    {Covers: true},
		"changed": {ChangedPath: "schema/orders/orders.sql"},
		"rebased": {ChangedPath: "schema/orders/users.sql", BaseOnly: true},
	}
)

func (f *fakeApprovalFacts) IsCommandApp(reviewer string) bool { return reviewer == "deploy-app[bot]" }

func (f *fakeApprovalFacts) Authorized(_ context.Context, reviewer string) (bool, string, error) {
	principal, ok := reviewPrincipals[reviewer]
	return ok, principal, nil
}

func (f *fakeApprovalFacts) Coverage(_ context.Context, approval Approval) (ApprovalCoverage, error) {
	f.compared = append(f.compared, approval.CommitSHA)
	if approval.CommitSHA == "down" {
		return ApprovalCoverage{}, errors.New("github unavailable")
	}
	covered, ok := reviewCoverage[approval.CommitSHA]
	if !ok {
		return ApprovalCoverage{}, fmt.Errorf("commit %s: %w", approval.CommitSHA, ErrApprovalNotComparable)
	}
	return covered, nil
}

// The PR is alice's and its head is "head". bob and carol operate the
// database; dave is an admin; mallory may not approve it.
func TestJudgeApprovals(t *testing.T) {
	approve := func(reviewer, commit string) Approval { return Approval{Reviewer: reviewer, CommitSHA: commit} }
	for _, tt := range []struct {
		name         string
		approvals    []Approval
		reapproval   bool
		want         ApprovalVerdict
		wantCompared []string
	}{
		{
			name:      "the author and a command App never count",
			approvals: []Approval{approve("Alice", "head"), approve("deploy-app[bot]", "head")},
			want:      ApprovalVerdict{CommandAppApprovers: []string{"deploy-app[bot]"}},
		},
		{
			name:      "without re-approval an earlier approval counts",
			approvals: []Approval{approve("mallory", "head"), approve("bob", "changed")},
			want: ApprovalVerdict{Approval: new(approve("bob", "changed")), Principal: "user:bob",
				UnauthorizedApprovers: []string{"mallory"}},
		},
		{
			name:       "a head approval is checked before earlier ones and needs no comparison",
			approvals:  []Approval{approve("bob", "changed"), approve("mallory", "head"), approve("dave", "head")},
			reapproval: true,
			want: ApprovalVerdict{Approval: new(approve("dave", "head")), Principal: "team:admins",
				UnauthorizedApprovers: []string{"mallory"}},
		},
		{
			name:         "an approval that cannot be compared defers to one that covers the head",
			approvals:    []Approval{approve("bob", ""), approve("carol", "same")},
			reapproval:   true,
			want:         ApprovalVerdict{Approval: new(approve("carol", "same")), Principal: "user:carol", UncomparedApprovers: []string{"bob"}},
			wantCompared: []string{"", "same"},
		},
		{
			name:       "with re-approval every earlier approval is ruled out by name",
			approvals:  []Approval{approve("mallory", "changed"), approve("bob", "changed"), approve("carol", "changed"), approve("dave", "rebased")},
			reapproval: true,
			want: ApprovalVerdict{
				ChangedApprovers:             []string{"bob", "carol", "dave"},
				ChangedPaths:                 []string{"schema/orders/orders.sql"},
				ChangedBasePaths:             []string{"schema/orders/users.sql"},
				StaleApprovals:               []Approval{approve("bob", "changed"), approve("carol", "changed")},
				UnauthorizedApprovers:        []string{"mallory"},
				UnauthorizedEarlierApprovers: []string{"mallory"},
			},
			wantCompared: []string{"changed", "changed", "rebased"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			facts := &fakeApprovalFacts{}
			got, err := JudgeApprovals(t.Context(), ApprovalRequest{Approvals: tt.approvals, Author: "alice", HeadSHA: "head", RequireReapproval: tt.reapproval}, facts)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantCompared, facts.compared)
		})
	}

	t.Run("a comparison the code host cannot answer is an error", func(t *testing.T) {
		_, err := JudgeApprovals(t.Context(), ApprovalRequest{Approvals: []Approval{approve("bob", "down"), approve("carol", "same")}, HeadSHA: "head", RequireReapproval: true}, &fakeApprovalFacts{})
		require.EqualError(t, err, "github unavailable")
	})

	t.Run("a pull request with no head commit is an error", func(t *testing.T) {
		_, err := JudgeApprovals(t.Context(), ApprovalRequest{Approvals: []Approval{approve("bob", "")}}, &fakeApprovalFacts{})
		require.EqualError(t, err, "judge approvals: the pull request has no head commit")
	})
}
