package postgres

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blocking a refused new table blocks its referrers, and the new ones among
// them block theirs in turn. A refused table the target already holds blocks
// nothing, and a referrer already refused for its own reason keeps that
// refusal instead of gaining a second one.
func TestRefusedReferrersBlockTransitivelyThroughNewTables(t *testing.T) {
	referrers := map[string][]string{
		"posts":    {"comments", "accounts"},
		"comments": {"replies"},
		"accounts": {"sessions"},
		"users":    {"profiles"},
	}
	created := map[string]bool{"posts": true, "comments": true, "replies": true}
	r := newRefusedReferrers(referrers, created)
	assert.Empty(t, r.block("public", []string{"replies"}), "a refused table nothing references blocks nothing")

	blocked := r.block("public", []string{"posts", "users"})

	assert.Equal(t, map[string]bool{"comments": true, "accounts": true}, blocked,
		"replies keeps its own refusal; accounts is not new, so sessions keeps its key to it; users is not new, so profiles keeps its key")
	var refused []string
	for _, err := range r.refusals {
		refusal, ok := errors.AsType[*refusedReferenceError](err)
		require.True(t, ok, "each refusal is a refusedReferenceError: %v", err)
		refused = append(refused, refusal.table)
	}
	assert.Equal(t, []string{"accounts", "comments"}, refused)
	assert.Equal(t, "`comments` has a foreign key to `posts`, which can't apply in this change, so it waits. Do what the entry for `posts` says, then plan again.", r.refusals[1].Error())
	assert.Equal(t, "`orders` has foreign keys to `customers` and `posts`, which can't apply in this change, so it waits. Do what the entries for `customers` and `posts` say, then plan again.",
		(&refusedReferenceError{table: "orders", referenced: []string{"customers", "posts"}}).Error())
}

// A table further along a chain of keys names the table whose own refusal
// holds the chain back, whichever order the planner found the chain's
// tables in, so its entry sends the operator straight to the fix.
func TestRefusedReferrersNameTheRootOfAChain(t *testing.T) {
	referrers := map[string][]string{"documents": {"comments"}, "comments": {"replies"}, "replies": {"threads"}}
	created := map[string]bool{"documents": true, "comments": true, "replies": true, "threads": true}
	r := newRefusedReferrers(referrers, created)
	replies := &refusedReferenceError{table: "replies", referenced: []string{"comments"}}
	comments := &refusedReferenceError{table: "comments", referenced: []string{"documents"}}

	blocked, err := r.blockRefused("public", []error{replies, &newEnumTypeUseError{table: "documents", types: []string{"doc_state"}}, comments})

	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"threads": true}, blocked)
	assert.Equal(t, "`comments` has a foreign key to `documents`, which can't apply in this change, so it waits. Do what the entry for `documents` says, then plan again.", comments.Error())
	assert.Equal(t, "`replies` has a foreign key to `comments`, which waits on `documents`, so it waits too. Do what the entry for `documents` says, then plan again.", replies.Error())
	require.Len(t, r.refusals, 1)
	assert.Equal(t, "`threads` has a foreign key to `replies`, which waits on `documents`, so it waits too. Do what the entry for `documents` says, then plan again.", r.refusals[0].Error())
}
