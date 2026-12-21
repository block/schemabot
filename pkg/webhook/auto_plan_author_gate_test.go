package webhook

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// trustedCommenter is the author_association of a plan command from an owner,
// member, or collaborator, which plans any PR. Tests of the plan path that are
// not about where the PR comes from pass it.
const trustedCommenter = "MEMBER"

// Auto-plan trusts a PR whose head branch lives in the repository it targets,
// whoever wrote it, and a PR from a fork only when GitHub reports its author as
// an owner, member, or collaborator. A fork that has been deleted has no head
// repository, so only its author's association can make it trusted.
func TestPRFromTrustedSource(t *testing.T) {
	const repo = "octocat/hello-world"
	cases := []struct {
		name        string
		headRepo    string
		association string
		want        bool
	}{
		{name: "same repository, member", headRepo: repo, association: "MEMBER", want: true},
		{name: "same repository, outside contributor", headRepo: repo, association: "CONTRIBUTOR", want: true},
		{name: "same repository named in another case", headRepo: "Octocat/Hello-World", association: "NONE", want: true},
		{name: "fork, owner", headRepo: "stranger/hello-world", association: "OWNER", want: true},
		{name: "fork, member", headRepo: "stranger/hello-world", association: "MEMBER", want: true},
		{name: "fork, collaborator", headRepo: "stranger/hello-world", association: "COLLABORATOR", want: true},
		{name: "fork, contributor", headRepo: "stranger/hello-world", association: "CONTRIBUTOR", want: false},
		{name: "fork, first-time contributor", headRepo: "stranger/hello-world", association: "FIRST_TIME_CONTRIBUTOR", want: false},
		{name: "fork, no association", headRepo: "stranger/hello-world", association: "NONE", want: false},
		{name: "fork, association missing", headRepo: "stranger/hello-world", association: "", want: false},
		{name: "deleted fork, member", headRepo: "", association: "MEMBER", want: true},
		{name: "deleted fork, contributor", headRepo: "", association: "CONTRIBUTOR", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info := &ghclient.PullRequestInfo{HeadRepo: tc.headRepo, BaseRepo: repo, AuthorAssociation: tc.association}
			assert.Equal(t, tc.want, pullRequestFacts(info).FromTrustedSource())
		})
	}
}

// An apply a maintainer started on a fork PR settles after the fork's author
// pushed a new commit. That commit is one no one the repository trusts asked to
// plan, so SchemaBot does not re-plan it on its own: the row recorded for the
// apply's commit keeps the check blocking until a maintainer comments
// `schemabot plan`.
func TestReplanAfterTerminalApplySkipsAnUntrustedForkHead(t *testing.T) {
	var logs bytes.Buffer
	h := &Handler{logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	apply := &storage.Apply{ApplyIdentifier: "apply-1", Repository: "octocat/hello-world", PullRequest: 7, Database: "users", Environment: "staging"}
	check := &storage.Check{HeadSHA: "apply-sha"}
	prInfo := &ghclient.PullRequestInfo{
		HeadSHA:           "fork-push-sha",
		State:             "open",
		User:              "stranger",
		AuthorAssociation: "CONTRIBUTOR",
		HeadRepo:          "stranger/hello-world",
		BaseRepo:          "octocat/hello-world",
	}
	require.True(t, replanOwedAfterTerminalApply(check, prInfo), "the re-plan must be owed for this test to reach the author gate")

	h.replanAfterTerminalApply(apply, check, prInfo)

	assert.Empty(t, h.terminalReplans, "no re-plan is claimed for an untrusted fork head")
	assert.Contains(t, logs.String(), "no re-plan after terminal apply: the PR comes from a fork whose author is not an owner, member, or collaborator of the repository")
	assert.Contains(t, logs.String(), `"author_association":"CONTRIBUTOR"`)
	assert.Contains(t, logs.String(), `"head_repo":"stranger/hello-world"`)
}

// The fork gate tells a placeholder from a plan's result by the row's shape
// and the stored plans, never by its summary text.
func TestHasPlanResultAtHead(t *testing.T) {
	placeholder := func(summary string) *storage.Check {
		return &storage.Check{HeadSHA: "head", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, ChangeSummary: summary}
	}
	tests := map[string]struct {
		row           *storage.Check
		plannedAtHead bool
		want          bool
	}{
		"no row":                           {row: nil, want: false},
		"row at an earlier head":           {row: &storage.Check{HeadSHA: "earlier", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}, want: false},
		"placeholder with any summary":     {row: placeholder("2 tables changed"), want: false},
		"plan awaiting apply at the head":  {row: placeholder("2 tables changed"), plannedAtHead: true, want: true},
		"passing plan at the head":         {row: &storage.Check{HeadSHA: "head", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}, want: true},
		"failed plan at the head":          {row: &storage.Check{HeadSHA: "head", Status: checkStatusCompleted, Conclusion: checkConclusionFailure}, want: true},
		"merge gate block at the head":     {row: &storage.Check{HeadSHA: "head", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, BlockingReason: untrustedForkReplanDeferredBlock.blockingReason}, want: true},
		"placeholder text on a passed row": {row: &storage.Check{HeadSHA: "head", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess, ChangeSummary: untrustedForkPendingSummary}, want: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, hasPlanResultAtHead(tc.row, "head", tc.plannedAtHead))
		})
	}
}

// A plan stored under one spelling of an environment, engine, or database
// matches the check row stored under another.
func TestPlannedSlotIsCanonical(t *testing.T) {
	assert.Equal(t, newPlannedSlot("staging", "mysql", "orders"), newPlannedSlot("Staging", "MySQL", "Orders"))
}
