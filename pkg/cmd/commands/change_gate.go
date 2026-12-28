package commands

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
)

// reportChangeGate renders the server's change gate answers to an apply, start
// or cutover and passes every other error through. A freeze refusal is printed
// once as the refusal template, and the error it returns is silent so main does
// not print a second line. A refusal is a failure, not a retry: the same
// request is refused again until the freeze ends or an approver acts.
//
// quiet keeps stdout to one document for a caller parsing it (-o json): the
// refusal then travels in the error, which main writes to stdout as the JSON
// error with the server's code.
func reportChangeGate(err error, environment, operation string, overrideAsked, quiet bool) error {
	apiErr, ok := errors.AsType[*client.APIError](err)
	if !ok {
		return err
	}
	switch {
	case apiErr.Status == http.StatusConflict && apiErr.ErrorCode == apitypes.ErrCodeChangeGateRefused:
		data := templates.ChangeGateRefusedData{
			Environment:          environment,
			Operation:            operation,
			Blockers:             apiErr.Blockers,
			OverrideRequest:      apiErr.OverrideRequest,
			OverrideAsked:        overrideAsked,
			Message:              apiErr.Message,
			OverrideNotPermitted: apiErr.OverrideNotPermitted,
		}
		if quiet {
			return &refusalError{text: oneLine(templates.ChangeGateRefusedText(data)), cause: err}
		}
		templates.WriteChangeGateRefused(data)
		return fmt.Errorf("%w: %w", ErrSilent, err)
	case apiErr.ErrorCode == apitypes.ErrCodeChangeGateUnavailable:
		return authored("SchemaBot could not check the freezes, so nothing started. Try again in a moment", err)
	}
	return err
}

// oneLine joins lines a template lays out for the terminal into one line of
// text. It trims only the ASCII indentation the layout adds at each line's
// ends and leaves the inside of a line as written, so a quoted argument in a
// suggested command, such as a profile name with a non-breaking space, still
// selects what it names when copied.
func oneLine(lines []string) string {
	parts := make([]string, 0, len(lines))
	for _, line := range lines {
		if trimmed := strings.Trim(line, " \t"); trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	return strings.Join(parts, " ")
}

// refusalError is a server refusal the CLI words itself. Its text is the
// CLI's, which keeps server strings terminal-safe and names commands with the
// route this CLI was invoked with. The API error stays reachable through
// Unwrap, so lock cleanup still sees it and a --json failure still carries the
// server's error code, but its message is never printed.
type refusalError struct {
	text  string
	cause error
}

func (e *refusalError) Error() string { return e.text }
func (e *refusalError) Unwrap() error { return e.cause }

// UserMessage is the CLI's wording of the refusal.
func (e *refusalError) UserMessage() string { return usermsg.EndSentence(e.text) }

// authoredError is a failure that opens with a sentence SchemaBot wrote and
// keeps what went wrong underneath. The sentence is the operator's whole
// message, and the cause stays reachable through Unwrap and Error for logs
// and for callers that match it.
type authoredError struct {
	text  string
	cause error
}

// authored wraps cause under text, a sentence that ends in the operator's
// next action.
func authored(text string, cause error) error {
	return &authoredError{text: text, cause: cause}
}

func (e *authoredError) Error() string { return e.text + ": " + e.cause.Error() }
func (e *authoredError) Unwrap() error { return e.cause }

// UserMessage is the sentence the CLI wrote, without the cause beneath it.
func (e *authoredError) UserMessage() string { return usermsg.EndSentence(e.text) }
