package usermsg

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

type speaker struct{ message string }

func (s speaker) Error() string       { return "speaker: " + s.message }
func (s speaker) UserMessage() string { return s.message }

// The outermost error in the chain that speaks wins, whatever wraps it, and an
// implementer that declines hands the whole chain back to the caller.
func TestOfFindsTheOutermostMessage(t *testing.T) {
	inner := speaker{message: "inner sentence."}
	outer := speaker{message: "outer sentence."}

	message, ok := Of(fmt.Errorf("get: %w", fmt.Errorf("resolve: %w", inner)))
	assert.True(t, ok)
	assert.Equal(t, "inner sentence.", message)

	message, ok = Of(fmt.Errorf("get: %w", errors.Join(outer)))
	assert.True(t, ok, "a join of one error is that error")
	assert.Equal(t, "outer sentence.", message)

	_, ok = Of(fmt.Errorf("get: %w", speaker{}))
	assert.False(t, ok, "an empty message declines")
	_, ok = Of(errors.New("plain"))
	assert.False(t, ok)
	_, ok = Of(nil)
	assert.False(t, ok)
}

// An error that reports several failures together is printed whole, whichever
// member speaks: the refusal's sentence alone would hide that the clean-up
// after it failed too. A join below the speaker does not matter, since the
// speaker is already the outermost.
func TestOfDeclinesWhenAJoinReportsSeveralFailures(t *testing.T) {
	refusal := speaker{message: "refusal sentence."}
	release := fmt.Errorf("release lock for orders: %w", errors.New("connection reset"))

	_, ok := Of(errors.Join(refusal, release))
	assert.False(t, ok, "the refusal is a member of a join with another failure")
	_, ok = Of(fmt.Errorf("apply: %w", errors.Join(release, refusal)))
	assert.False(t, ok, "the order of the members does not matter")
	_, ok = Of(fmt.Errorf("apply: %w", errors.Join(errors.New("other"), refusal)))
	assert.False(t, ok, "a member that does not speak still makes the join several failures")

	message, ok := Of(speaker{message: "outer sentence."})
	assert.True(t, ok)
	assert.Equal(t, "outer sentence.", message)
	outerOverJoin := wrapper{err: errors.Join(refusal, release), message: "outer sentence."}
	message, ok = Of(outerOverJoin)
	assert.True(t, ok, "a speaker above the join is the whole message")
	assert.Equal(t, "outer sentence.", message)
}

// wrapper is a speaker that wraps another error.
type wrapper struct {
	err     error
	message string
}

func (w wrapper) Error() string       { return w.message + ": " + w.err.Error() }
func (w wrapper) Unwrap() error       { return w.err }
func (w wrapper) UserMessage() string { return w.message }

func TestEndSentence(t *testing.T) {
	assert.Equal(t, "Wait for it to finish.", EndSentence("Wait for it to finish"))
	assert.Equal(t, "Wait for it to finish.", EndSentence("Wait for it to finish.\n"))
	assert.Equal(t, "Done?", EndSentence("Done?"))
	assert.Empty(t, EndSentence(" \n"))
}
