package commands

import (
	"bytes"
	"os"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// promptStdin points the confirmation prompt at a pipe for the length of the
// test, writes answer to it, and closes it when closeAfter is set. It returns
// the channel the test sends on to deliver a Ctrl-C to the waiting prompt.
func promptStdin(t *testing.T, answer string, closeAfter bool) chan<- os.Signal {
	t.Helper()
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	original := os.Stdin
	os.Stdin = reader
	interrupts := make(chan os.Signal, 1)
	originalNotify := notifyPromptInterrupt
	notifyPromptInterrupt = func() (<-chan os.Signal, func()) { return interrupts, func() {} }
	t.Cleanup(func() {
		os.Stdin = original
		notifyPromptInterrupt = originalNotify
		// The prompt's reader may still be blocked on the pipe after an
		// interrupt, and closing the pipe here is what releases that read.
		if !closeAfter {
			utils.CloseAndLog(writer)
		}
		utils.CloseAndLog(reader)
	})
	if answer != "" {
		_, err := writer.WriteString(answer)
		require.NoError(t, err)
	}
	if closeAfter {
		require.NoError(t, writer.Close())
	}
	return interrupts
}

// A Ctrl-C while the apply prompt waits for an answer ends the command before
// anything is sent. It prints the prompt's cancellation line and exits 130, so
// a script or agent that interrupted the apply does not read it as success.
func TestConfirmActionOn_CtrlCAtThePromptExitsInterrupted(t *testing.T) {
	interrupts := promptStdin(t, "", false)
	interrupts <- os.Interrupt
	var out bytes.Buffer

	confirmed, err := confirmActionOn(&out, "Apply? ", "\nApply cancelled.")

	assert.False(t, confirmed)
	require.ErrorIs(t, err, ErrSilent)
	assert.Equal(t, ExitInterrupted, ExitCodeFor(err))
	assert.Equal(t, "Apply? \nApply cancelled.\n", out.String())
}

// Any answer other than "yes", and a stdin closed with no answer, decline the
// prompt. A decline is the operator's choice rather than an interrupt, so the
// command ends with status 0. Only "yes" confirms.
func TestConfirmActionOn_AnswersDeclineOrConfirmWithoutAnError(t *testing.T) {
	tests := []struct {
		name          string
		answer        string
		wantConfirmed bool
		wantOutput    string
	}{
		{name: "yes confirms", answer: "yes\n", wantConfirmed: true, wantOutput: "Apply? "},
		{name: "yes without a newline confirms", answer: "yes", wantConfirmed: true, wantOutput: "Apply? "},
		{name: "no declines", answer: "no\n", wantOutput: "Apply? \nApply cancelled.\n"},
		{name: "closed stdin declines", answer: "", wantOutput: "Apply? \nApply cancelled.\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			promptStdin(t, tt.answer, true)
			var out bytes.Buffer

			confirmed, err := confirmActionOn(&out, "Apply? ", "\nApply cancelled.")

			require.NoError(t, err)
			assert.Equal(t, tt.wantConfirmed, confirmed)
			assert.Equal(t, tt.wantOutput, out.String())
		})
	}
}
