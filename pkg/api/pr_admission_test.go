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
