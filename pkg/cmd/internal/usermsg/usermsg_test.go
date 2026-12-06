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

	message, ok = Of(fmt.Errorf("get: %w", errors.Join(errors.New("other"), outer)))
	assert.True(t, ok)
	assert.Equal(t, "outer sentence.", message)

	_, ok = Of(fmt.Errorf("get: %w", speaker{}))
	assert.False(t, ok, "an empty message declines")
	_, ok = Of(errors.New("plain"))
	assert.False(t, ok)
	_, ok = Of(nil)
	assert.False(t, ok)
}

func TestEndSentence(t *testing.T) {
	assert.Equal(t, "Wait for it to finish.", EndSentence("Wait for it to finish"))
	assert.Equal(t, "Wait for it to finish.", EndSentence("Wait for it to finish.\n"))
	assert.Equal(t, "Done?", EndSentence("Done?"))
	assert.Empty(t, EndSentence(" \n"))
}
