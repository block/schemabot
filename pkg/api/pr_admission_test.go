package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNotReadyToApply(t *testing.T) {
	cases := map[PRNotReady]PullRequest{
		PRReady:  {},
		PRDraft:  {Draft: true},
		PRClosed: {Closed: true, Draft: true},
		PRMerged: {Closed: true, Merged: true},
	}
	for want, pr := range cases {
		assert.Equal(t, want, pr.NotReadyToApply(), "%+v", pr)
	}
}

// A PR whose head branch lives in the repository it targets is trusted,
// whoever wrote it. A PR from a fork is trusted only when its author is. A fork
// that has been deleted has no head repository, so only its author counts.
func TestFromTrustedSource(t *testing.T) {
	cases := map[PullRequest]bool{
		{HeadRepo: "octocat/hello-world", BaseRepo: "octocat/hello-world"}:                       true,
		{HeadRepo: "Octocat/Hello-World", BaseRepo: "octocat/hello-world"}:                       true,
		{HeadRepo: "stranger/hello-world", BaseRepo: "octocat/hello-world", AuthorTrusted: true}: true,
		{HeadRepo: "stranger/hello-world", BaseRepo: "octocat/hello-world"}:                      false,
		{BaseRepo: "octocat/hello-world", AuthorTrusted: true}:                                   true,
		{BaseRepo: "octocat/hello-world"}:                                                        false,
	}
	for pr, want := range cases {
		assert.Equal(t, want, pr.FromTrustedSource(), "%+v", pr)
	}
}
